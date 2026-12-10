/*
 * Copyright (c) 2025, Alibaba Group Holding Limited;
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <urma_api.h>
#include <urma_ubagg.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "asio/dispatch.hpp"
#include "ylt/coro_io/rpc_perf.hpp"
#include "asio/ip/address.hpp"
#include "asio/ip/tcp.hpp"
#include "asio/posix/stream_descriptor.hpp"
#include "asio/steady_timer.hpp"
#include "async_simple/Future.h"
#include "async_simple/Promise.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/Lazy.h"
#include "async_simple/util/move_only_function.h"
#include "ylt/coro_io/coro_io.hpp"
#include "ylt/coro_io/data_view.hpp"
#include "ylt/coro_io/detail/circle_buffer.hpp"
#include "ylt/coro_io/urma/urma_benchmark_profile.hpp"
#include "ylt/coro_io/urma/urma_buffer.hpp"
#include "ylt/coro_io/urma/urma_device.hpp"
#include "ylt/coro_io/urma/urma_jfc_group.hpp"
#include "ylt/easylog.hpp"
#include "ylt/struct_pack.hpp"

namespace coro_io {
namespace detail {

struct urma_recv_buffer_owner {
  urma_recv_buffer_owner(std::shared_ptr<urma_buffer_pool_t> pool,
                         urma_buffer_t buffer)
      : pool(std::move(pool)), buffer(std::move(buffer)) {}
  ~urma_recv_buffer_owner() {
    if (pool && buffer)
      pool->return_buffer(buffer);
  }

  std::shared_ptr<urma_buffer_pool_t> pool;
  urma_buffer_t buffer;
};

inline std::error_code make_urma_error(int status) {
  if (status == URMA_SUCCESS)
    return {};
  return std::error_code(std::abs(status), std::generic_category());
}

// Linux kernel-internal errno surfaced by the URMA wait path; glibc does not
// define it (urma_api.h documents it as "ERESTARTSYS(512)" and requires callers
// to retry the wait instead of treating it as an error).
inline constexpr int kUrmaErestartsys = 512;

// Spin-mode I/O share, expressed as a percentage of the reactor loop's time.
//
// One poll round is a userspace udma_u_poll_jfc (~0.2us); one yield costs an
// io_context iteration (epoll_wait(0) + ready handlers, ~1.5us), roughly
// kPollRoundsPerYieldCost poll rounds. To spend P% of the loop in polling with
// S poll rounds per yield:
//
//   S*Tp / (S*Tp + Ty) = P/100   with Ty = k*Tp
//   => S = k * P / (100 - P)
//
// So the percentage is a real time share up to that cost ratio; the raw round
// count stays available when the estimate does not fit the machine.
inline constexpr uint32_t kPollRoundsPerYieldCost = 8;
inline constexpr uint32_t kMinPollRounds = 1;
inline constexpr uint32_t kMaxPollRounds = 1024;

inline uint32_t poll_rounds_from_io_rate(uint32_t percent) noexcept {
  if (percent < 1)
    percent = 1;
  if (percent > 99)
    percent = 99;  // 100% would never yield and starve accept/fd/timer handling
  const uint64_t rounds = static_cast<uint64_t>(kPollRoundsPerYieldCost) *
                          percent / (100 - percent);
  return static_cast<uint32_t>(std::clamp<uint64_t>(
      rounds == 0 ? 1 : rounds, kMinPollRounds, kMaxPollRounds));
}

struct urma_deleter {
  void operator()(urma_jfc_t* value) const {
    if (value)
      urma_delete_jfc(value);
  }
  void operator()(urma_jfr_t* value) const {
    if (value)
      urma_delete_jfr(value);
  }
  void operator()(urma_jetty_t* value) const {
    if (value)
      urma_delete_jetty(value);
  }
  void operator()(urma_jfce_t* value) const {
    if (value)
      urma_delete_jfce(value);
  }
  void operator()(urma_target_jetty_t* value) const {
    if (value)
      urma_unimport_jetty(value);
  }
  void operator()(urma_target_seg_t* value) const {
    if (value)
      urma_unimport_seg(value);
  }
};

using urma_seg_ctx_ptr = std::unique_ptr<urma_seg_t, decltype(&std::free)>;

struct urma_socket_shared_state_t
    : std::enable_shared_from_this<urma_socket_shared_state_t>,
      public jfc_group_socket {
  using callback_t = async_simple::util::move_only_function<void(
      std::pair<std::error_code, std::size_t>)>;
#ifdef YLT_RPC_PERF_ENABLED
  using PerfKey = ylt::rpc_perf::Key;
  using PerfLevel = ylt::rpc_perf::Level;
#endif

  struct pending_send {
    urma_buffer_t buffer;
    std::size_t length;
    callback_t callback;
#ifdef YLT_RPC_PERF_ENABLED
    ylt::rpc_perf::SlotHandle completion;
#endif
  };

  struct pending_recv {
    std::pair<std::error_code, std::size_t> result;
    urma_buffer_t buffer;
  };

  urma_socket_shared_state_t(std::shared_ptr<urma_device_wrapper_t> device,
                             ExecutorWrapper<>* executor,
                             std::size_t recv_buffer_cnt,
                             std::size_t send_buffer_cnt, std::size_t cq_size)
      : executor_(executor),
        device_(std::move(device)),
        buffer_pool_(device_->get_buffer_pool()),
        socket_(executor->get_asio_executor()),
        poll_timer_(executor->get_asio_executor()),
        drain_timer_(executor->get_asio_executor()),
        recv_buffer_cnt_(recv_buffer_cnt),
        recv_queue_(recv_buffer_cnt + 1),
        recv_result_(cq_size),
        send_callbacks_(send_buffer_cnt + 2) {
#ifdef YLT_RPC_PERF_ENABLED
    try {
      perf_send_slots_ = std::make_unique<ylt::rpc_perf::Slot[]>(send_buffer_cnt + 2);
      perf_send_capacity_ = send_buffer_cnt + 2;
    } catch (...) {
      // A socket remains usable without per-WR diagnostics.
    }
#endif
  }

  ~urma_socket_shared_state_t() { release_resources(); }

  // The JFC this socket completes on: its own, or the group's shared one.
  urma_jfc_t* jfc() const noexcept {
    return group_ ? group_->jfc() : jfc_.get();
  }

  bool shared_jfc() const noexcept { return static_cast<bool>(group_); }

  static void resume(std::pair<std::error_code, std::size_t> result,
                     callback_t&& callback) {
    if (callback) {
      auto cb = std::move(callback);
      cb(std::move(result));
    }
  }

  static std::optional<uint8_t> get_priority(const urma_device_attr_t& attr,
                                             uint8_t requested_priority,
                                             urma_tp_type_t tp_type) {
    constexpr uint8_t max_priority = 15;
    const auto& priority_info = attr.dev_cap.priority_info;
    if (requested_priority > max_priority)
      return std::nullopt;
    const auto supports_tp = [tp_type](const auto& info) {
      switch (tp_type) {
        case URMA_RTP:
          return info.tp_type.bs.rtp != 0;
        case URMA_CTP:
          return info.tp_type.bs.ctp != 0;
        case URMA_UTP:
          return info.tp_type.bs.utp != 0;
      }
      return false;
    };
    bool has_priority_info = false;
    for (uint8_t priority = 0; priority <= max_priority; ++priority) {
      has_priority_info |= priority_info[priority].tp_type.value != 0;
    }
    if (!has_priority_info || supports_tp(priority_info[requested_priority])) {
      return requested_priority;
    }
    for (uint8_t priority = 0; priority <= max_priority; ++priority) {
      if (supports_tp(priority_info[priority]))
        return priority;
    }
    return std::nullopt;
  }

  bool init(std::size_t cq_size, std::size_t send_buffer_cnt, bool event_mode,
            uint8_t jfs_priority, urma_tp_type_t tp_type) {
    const auto& cap = device_->attr().dev_cap;
    auto priority = get_priority(device_->attr(), jfs_priority, tp_type);
    if (!priority) {
      ELOG_ERROR << "URMA device has no priority supporting transport type "
                 << static_cast<unsigned>(tp_type);
      return false;
    }
    if (*priority != jfs_priority) {
      ELOG_WARN << "URMA priority " << static_cast<unsigned>(jfs_priority)
                << " does not support transport type "
                << static_cast<unsigned>(tp_type) << "; use priority "
                << static_cast<unsigned>(*priority);
      jfs_priority = *priority;
    }
    ELOG_INFO << "URMA resource init: device=" << device_->name()
              << ", eid=" << device_->eid_string()
              << ", eid_index=" << device_->eid_index()
              << ", uasid=" << device_->uasid() << ", jfc_depth=" << cq_size
              << ", jfr_depth=" << recv_buffer_cnt_ + 1
              << ", jfs_depth=" << send_buffer_cnt + 2
              << ", max_jfc_depth=" << cap.max_jfc_depth
              << ", max_jfr_depth=" << cap.max_jfr_depth
              << ", max_jfs_depth=" << cap.max_jfs_depth
              << ", event_mode=" << event_mode
              << ", jfs_priority=" << static_cast<unsigned>(jfs_priority);

    // Shared JFC: one completion queue per io_context, poll mode only. The
    // event-driven path keeps its per-socket jfce, so sharing is disabled
    // there.
    if (shared_jfc_ && event_mode) {
      ELOG_WARN << "URMA shared JFC is only supported in poll mode "
                   "(MC_YLT_URMA_EVENT_MODE=0); using a per-socket JFC";
      shared_jfc_ = false;
    }
    if (shared_jfc_) {
      const auto wr_reserve =
          static_cast<uint32_t>(recv_buffer_cnt_ + send_buffer_cnt + 4);
      int sid = -1;
      // get() returns a group with room or adds one; a concurrent attach can
      // still fill it first (-2), and the second get() then adds a group.
      for (int attempt = 0; attempt < 2 && sid < 0; ++attempt) {
        urma_jfc_group::options opts;
        opts.cq_size = group_cq_size_;
        opts.max_cq_depth = cap.max_jfc_depth;
        opts.io_rate = io_rate_;
        opts.wr_reserve = wr_reserve;
        opts.idle_wait = shared_jfc_idle_wait_;
        opts.async_events = device_->async_events();
        group_ = urma_jfc_group::get(executor_, device_->context(), opts);
        if (!group_ || !group_->valid())
          break;
        sid = group_->attach(shared_from_this(), wr_reserve);
        if (sid != -2)
          break;
      }
      if (sid < 0) {
        ELOG_WARN << "URMA shared JFC unavailable (sid=" << sid
                  << "): JFC creation failed, group failed, or CQ depth too "
                     "small (depth="
                  << (group_ ? group_->cq_size() : 0)
                  << ", requested=" << wr_reserve
                  << "); using a per-socket JFC";
        group_.reset();
        shared_jfc_ = false;
      }
      else {
        group_sid_.store(sid);
      }
    }

    if (group_) {
      event_mode_enabled_ = false;
      send_slots_ =
          std::make_unique<seq_slot_ring<pending_send>>(send_buffer_cnt + 2);
      if (group_->io_rate() != io_rate_) {
        ELOG_WARN << "URMA shared JFC: group polls " << group_->io_rate()
                  << " rounds per tick (set by its first socket); this "
                     "socket's io_rate rounds="
                  << io_rate_ << " is ignored";
      }
      ELOG_INFO << "URMA using shared JFC: sid=" << group_sid_.load()
                << ", jfc_depth=" << group_->cq_size()
                << ", sockets=" << group_->socket_count();
    }
    else {
      // Create JFCE first so it can be bound to the JFC at creation time.
      if (event_mode) {
        errno = 0;
        jfce_.reset(urma_create_jfce(device_->context()));
        if (!jfce_) {
          ELOG_WARN << "urma_create_jfce failed: errno=" << errno
                    << ", event_mode disabled, fall back to busy polling";
          event_mode_enabled_ = false;
        }
        else {
          ELOG_INFO << "urma_create_jfce succeeded: fd=" << jfce_->fd;
          event_mode_enabled_ = true;
        }
      }
      else {
        event_mode_enabled_ = false;
      }

      urma_jfc_cfg_t jfc_cfg{};
      jfc_cfg.depth = static_cast<uint32_t>(cq_size);
      if (event_mode_enabled_)
        jfc_cfg.jfce = jfce_.get();
      errno = 0;
      jfc_.reset(urma_create_jfc(device_->context(), &jfc_cfg));
      if (!jfc_) {
        set_init_error("urma_create_jfc", errno);
        ELOG_ERROR << "urma_create_jfc failed: depth=" << jfc_cfg.depth
                   << ", context=" << device_->context()
                   << ", errno=" << init_error_.value()
                   << ", error=" << init_error_.message();
        return false;
      }
      ELOG_INFO << "urma_create_jfc succeeded: jfc_id=" << jfc_->jfc_id.id
                << ", depth=" << jfc_cfg.depth
                << ", jfce=" << (event_mode_enabled_ ? "bound" : "null");
    }

    urma_jfr_cfg_t jfr_cfg{};
    jfr_cfg.depth = static_cast<uint32_t>(recv_buffer_cnt_ + 1);
    jfr_cfg.trans_mode = URMA_TM_RM;
    jfr_cfg.max_sge = 1;
    jfr_cfg.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
    jfr_cfg.token_value.token = kUrmaTokenValue;
    jfr_cfg.jfc = jfc();
    errno = 0;
    jfr_.reset(urma_create_jfr(device_->context(), &jfr_cfg));
    if (!jfr_) {
      set_init_error("urma_create_jfr", errno);
      ELOG_ERROR << "urma_create_jfr failed: depth=" << jfr_cfg.depth
                 << ", trans_mode=" << static_cast<int>(jfr_cfg.trans_mode)
                 << ", max_sge=" << static_cast<unsigned>(jfr_cfg.max_sge)
                 << ", jfc=" << jfr_cfg.jfc << ", errno=" << init_error_.value()
                 << ", error=" << init_error_.message();
      return false;
    }
    ELOG_INFO << "urma_create_jfr succeeded: jfr_id=" << jfr_->jfr_id.id
              << ", depth=" << jfr_cfg.depth;

    urma_jetty_cfg_t jetty_cfg{};
    jetty_cfg.flag.bs.share_jfr = 1;
    jetty_cfg.jfs_cfg.depth = static_cast<uint32_t>(send_buffer_cnt + 2);
    jetty_cfg.jfs_cfg.trans_mode = URMA_TM_RM;
    jetty_cfg.jfs_cfg.priority = jfs_priority;
    jetty_cfg.jfs_cfg.max_sge = 1;
    jetty_cfg.jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
    jetty_cfg.jfs_cfg.err_timeout = URMA_TYPICAL_ERR_TIMEOUT;
    jetty_cfg.jfs_cfg.jfc = jfc();
    jetty_cfg.shared.jfr = jfr_.get();
    jetty_cfg.shared.jfc = jfc();
    errno = 0;
    jetty_.reset(urma_create_jetty(device_->context(), &jetty_cfg));
    if (!jetty_) {
      set_init_error("urma_create_jetty", errno);
      ELOG_ERROR << "urma_create_jetty failed: jfs_depth="
                 << jetty_cfg.jfs_cfg.depth << ", trans_mode="
                 << static_cast<int>(jetty_cfg.jfs_cfg.trans_mode)
                 << ", priority="
                 << static_cast<unsigned>(jetty_cfg.jfs_cfg.priority)
                 << ", shared_jfr=" << jetty_cfg.shared.jfr
                 << ", jfc=" << jetty_cfg.jfs_cfg.jfc
                 << ", errno=" << init_error_.value()
                 << ", error=" << init_error_.message();
      return false;
    }
    ELOG_INFO << "urma_create_jetty succeeded: jetty_id=" << jetty_->jetty_id.id
              << ", uasid=" << jetty_->jetty_id.uasid;
    // Cached: the jetty is deleted as soon as it drains after close(), while
    // the socket object (and its accessors) may live on.
    local_jetty_id_ = jetty_->jetty_id.id;
    local_jetty_uasid_ = jetty_->jetty_id.uasid;
    if (group_ && !group_->bind_jetty(group_sid_.load(), local_jetty_id_)) {
      ELOG_WARN << "URMA shared JFC: cannot bind jetty " << local_jetty_id_
                << " to sid " << group_sid_.load()
                << "; its FLUSH_ERR_DONE cannot be routed and close() will "
                   "wait for the drain deadline";
    }
    subscribe_async_events();
    return true;
  }

  // Jetty / JFR / own-JFC error events close the socket. The shared JFC is
  // subscribed by its group.
  void subscribe_async_events() {
    auto hub = device_->async_events();
    if (!hub)
      return;
    std::weak_ptr<urma_socket_shared_state_t> weak = weak_from_this();
    auto executor = executor_->get_asio_executor();
    auto handler = [weak, executor](urma_async_event_type_t type) {
      // Watcher thread: hop to the socket's io_context.
      asio::post(executor, [weak, type] {
        if (auto self = weak.lock())
          self->on_async_event(type);
      });
    };
    hub->subscribe(jetty_.get(), weak, handler);
    hub->subscribe(jfr_.get(), weak, handler);
    if (jfc_)
      hub->subscribe(jfc_.get(), weak, handler);
  }

  void unsubscribe_async_event(const void* object) {
    if (object)
      if (auto hub = device_->async_events())
        hub->unsubscribe(object);
  }

  void on_async_event(urma_async_event_type_t type) {
    if (has_close_)
      return;  // already closing; the drain deadline bounds the wait
    ELOG_ERROR << "URMA async error event " << static_cast<int>(type)
               << " on jetty " << local_jetty_id_ << "; closing the socket";
    fail_on_error_completion(std::make_error_code(std::errc::io_error));
  }

  void set_init_error(std::string_view stage, int error) {
    init_stage_ = stage;
    init_error_ = error != 0 ? std::error_code(error, std::generic_category())
                             : std::make_error_code(std::errc::io_error);
  }

  std::error_code post_recv(urma_buffer_t buffer) {
    urma_sge_t sge{reinterpret_cast<uint64_t>(buffer.addr),
                   static_cast<uint32_t>(buffer.length),
                   static_cast<urma_target_seg_t*>(buffer.seg), nullptr};
    urma_sg_t sg{&sge, 1};
    const uint64_t user_ctx =
        group_ ? encode_ctx(urma_ctx_op::recv, group_sid_.load(), ++recv_seq_)
               : 0;
    urma_jfr_wr_t wr{sg, user_ctx, nullptr};
    urma_jfr_wr_t* bad_wr = nullptr;
    auto ec = make_urma_error(urma_post_jfr_wr(jfr_.get(), &wr, &bad_wr));
    if (ec) {
      if (buffer)
        buffer_pool_->return_buffer(buffer);
      return ec;
    }
    recv_queue_.push(std::move(buffer));
    return ec;
  }

  std::error_code fill_recv_queue() {
    // A handshake can resume after close(): the jfr may already be in drain or
    // deleted, and a buffer posted now would never be returned.
    if (has_close_ || !jfr_)
      return std::make_error_code(std::errc::not_connected);
    while (recv_queue_.size() < recv_buffer_cnt_) {
      auto buffer = buffer_pool_->get_buffer();
      if (!buffer)
        return std::make_error_code(std::errc::no_buffer_space);
      auto ec = post_recv(std::move(buffer));
      if (ec)
        return ec;
    }
    return {};
  }

  void post_send(urma_buffer_t buffer, std::size_t length,
                 callback_t&& callback) {
    if (has_close_ || !remote_jetty_) {
      if (buffer)
        buffer_pool_->return_buffer(buffer);
      resume({std::make_error_code(std::errc::not_connected), 0},
             std::move(callback));
      return;
    }

#ifdef YLT_RPC_PERF_ENABLED
    auto slots = std::span(perf_send_slots_.get(), perf_send_capacity_);
    auto completion = ylt::rpc_perf::SlotHandle::acquire(slots);
    auto* cq_point = completion.get();
    ylt::rpc_perf::Point wr_prepare(
        perf_server_ ? PerfKey::YLT_URMA_S_SEND_WR_PREP
                     : PerfKey::YLT_URMA_C_SEND_WR_PREP,
        PerfLevel::MODULE);
#endif
    urma_sge_t sge{reinterpret_cast<uint64_t>(buffer.addr),
                   static_cast<uint32_t>(length),
                   static_cast<urma_target_seg_t*>(buffer.seg), nullptr};
    urma_sg_t sg{length ? &sge : nullptr, length ? 1u : 0u};
    urma_send_wr_t send_wr{};
    send_wr.src = sg;
    urma_jfs_wr_t wr{};
    wr.opcode = URMA_OPC_SEND;
    wr.flag.bs.complete_enable = 1;
    wr.tjetty = remote_jetty_.get();
    uint32_t seq = 0;
    std::optional<pending_send> reserved;
    if (group_) {
      // Shared JFC: reserve the sequence slot BEFORE posting. Once the post
      // succeeds the NIC owns the buffer, so a buffer must never be returned
      // after this point; reserving first also makes the window check
      // authoritative instead of racing with the post.
      if (!send_slots_) {
#ifdef YLT_RPC_PERF_ENABLED
        wr_prepare.end(false);
#endif
        if (buffer)
          buffer_pool_->return_buffer(buffer);
        resume({std::make_error_code(std::errc::no_buffer_space), 0},
               std::move(callback));
        return;
      }
      // seq 0 with sid 0 would encode to user_ctx == 0, which the group treats
      // as "driver did not fill user_ctx"; skip it on wraparound.
      if (++send_seq_ == 0)
        ++send_seq_;
      seq = send_seq_;
      reserved.emplace(pending_send{std::move(buffer), length, std::move(callback)
#ifdef YLT_RPC_PERF_ENABLED
                                    , std::move(completion)
#endif
      });
      if (!send_slots_->push(seq, std::move(*reserved))) {
#ifdef YLT_RPC_PERF_ENABLED
        wr_prepare.end(false);
#endif
        // Slot still occupied (in-flight window exhausted or a seq hole
        // collision): push leaves the value untouched, so settle it here.
        if (reserved->buffer)
          buffer_pool_->return_buffer(reserved->buffer);
        resume({std::make_error_code(std::errc::no_buffer_space), 0},
               std::move(reserved->callback));
        return;
      }
      wr.user_ctx = encode_ctx(urma_ctx_op::send, group_sid_.load(), seq);
    }
    else {
      wr.user_ctx = 1;
    }
    wr.send = send_wr;
    urma_jfs_wr_t* bad_wr = nullptr;
#ifdef YLT_RPC_PERF_ENABLED
    wr_prepare.end(true);
    ylt::rpc_perf::Point post(
        perf_server_ ? PerfKey::YLT_URMA_S_SEND_POST
                     : PerfKey::YLT_URMA_C_SEND_POST,
        PerfLevel::MODULE);
#endif
    auto ec =
        make_urma_error(urma_post_jetty_send_wr(jetty_.get(), &wr, &bad_wr));
#ifdef YLT_RPC_PERF_ENABLED
    post.end(!ec);
    if (!ec && cq_point) {
      cq_point->start(perf_server_ ? PerfKey::YLT_URMA_S_SEND_CQ_WAIT
                                    : PerfKey::YLT_URMA_C_SEND_CQ_WAIT,
                      PerfLevel::DEBUG, true);
    }
#endif
    if (ec) {
      if (group_) {
        // Release the reservation; the post never reached the hardware.
        auto pending = send_slots_->take(seq);
        if (pending) {
          if (pending->buffer)
            buffer_pool_->return_buffer(pending->buffer);
          resume({ec, 0}, std::move(pending->callback));
        }
        return;
      }
      if (buffer)
        buffer_pool_->return_buffer(buffer);
      resume({ec, 0}, std::move(callback));
      return;
    }
    if (group_)
      return;  // already reserved above
    send_callbacks_.push(pending_send{std::move(buffer), length, std::move(callback)
#ifdef YLT_RPC_PERF_ENABLED
                                     , std::move(completion)
#endif
    });
  }

  void async_receive(callback_t&& callback) {
    if (!recv_result_.empty()) {
      auto pending = recv_result_.pop();
      recv_buffer_ = std::move(pending.buffer);
      resume(std::move(pending.result), std::move(callback));
    }
    else if (has_close_) {
      resume({std::make_error_code(std::errc::operation_canceled), 0},
             std::move(callback));
    }
    else {
      recv_callback_ = std::move(callback);
    }
  }

  std::pair<std::error_code, std::size_t> poll_completion() {
    // With a shared JFC the group owns polling; a single socket must not drain
    // completions that belong to its peers.
    if (group_)
      return {{}, 0};
    std::array<urma_cr_t, 16> completions{};
    int count = 0;
    std::size_t polled = 0;
    do {
      // A completion handler may close the socket (protocol error, peer close,
      // recv queue exhaustion): stop draining this batch instead of dispatching
      // the remaining CQEs to a closed socket.
      if (has_close_.load())
        return {{}, polled};
      count = urma_poll_jfc(jfc(), static_cast<int>(completions.size()),
                            completions.data());
      if (count < 0)
        return {std::make_error_code(std::errc::io_error), polled};
      polled += static_cast<std::size_t>(count);
      for (int i = 0; i < count; ++i) {
        // A hardware-constructed record does not complete any posted WR:
        // matching it would pop an unrelated pending send / recv buffer.
        if (is_hw_constructed_cr(completions[i])) {
          if (is_own_jetty_record(completions[i]))
            on_hw_constructed_completion(completions[i]);
          else
            log_hw_constructed_cr(completions[i]);
          continue;
        }
        if (completions[i].flag.bs.s_r == 0)
          on_send_completion(completions[i]);
        else
          on_recv_completion(completions[i]);
      }
    } while (count == static_cast<int>(completions.size()));
    return {{}, polled};
  }

  static void log_completion_error(const urma_cr_t& cr) {
    ELOG_ERROR << "URMA completion failed: status="
               << static_cast<int>(cr.status)
               << ", direction=" << (cr.flag.bs.s_r ? "recv" : "send")
               << ", opcode=" << static_cast<int>(cr.opcode)
               << ", completion_len=" << cr.completion_len
               << ", user_ctx=" << cr.user_ctx << ", local_id=" << cr.local_id;
  }

  static void log_hw_constructed_cr(const urma_cr_t& cr) {
    ELOG_WARN << "URMA dropped hardware-constructed completion: status="
              << static_cast<int>(cr.status)
              << ", direction=" << (cr.flag.bs.s_r ? "recv" : "send")
              << ", local_id=" << cr.local_id;
  }

  // A hardware-constructed record carries this jetty's id in local_id when
  // flag.jetty is set (otherwise local_id is a JFS / JFR id).
  bool is_own_jetty_record(const urma_cr_t& cr) const noexcept {
    return cr.flag.bs.jetty != 0 && jetty_ && cr.local_id == local_jetty_id_;
  }

  void on_hw_constructed_completion(const urma_cr_t& cr) override {
    if (cr.status != URMA_CR_WR_FLUSH_ERR_DONE) {
      // SUSPEND_DONE: this socket never suspends its jetty on purpose; a TP
      // error that suspends it surfaces as error completions / JETTY_ERR.
      log_hw_constructed_cr(cr);
      return;
    }
    if (draining_) {
      finish_drain(/*confirmed=*/true);
      return;
    }
    if (drained_)
      return;
    // The hardware moved the jetty to ERROR on its own and has already flushed
    // every outstanding WR: close, and skip the drain wait.
    ELOG_WARN << "URMA jetty " << local_jetty_id_
              << " was flushed by the hardware; closing the socket";
    hw_flushed_ = true;
    fail_on_error_completion(std::make_error_code(std::errc::io_error));
  }

  // An error completion means the jetty (or its transport) has failed: every
  // later WR would only flush. Fail all pending work and close instead of
  // re-posting into the failed jetty.
  void fail_on_error_completion(std::error_code ec) {
    fail_pending(ec);
    close();
  }

  void on_send_completion(const urma_cr_t& cr) override {
    // close() already settled every pending send; a completion that arrives
    // afterwards (e.g. later in the same poll batch) has nothing to match.
    if (has_close_)
      return;
    const auto ec = cr.status == URMA_CR_SUCCESS
                        ? std::error_code{}
                        : std::make_error_code(std::errc::io_error);
    if (ec)
      log_completion_error(cr);
    if (!group_) {
      if (send_callbacks_.empty())
        return;
      auto pending = send_callbacks_.pop();
#ifdef YLT_RPC_PERF_ENABLED
      pending.completion.end(!ec);
#endif
      if (pending.buffer)
        buffer_pool_->return_buffer(pending.buffer);
      resume({ec, pending.length}, std::move(pending.callback));
      if (ec) {
        fail_on_error_completion(ec);
        return;
      }
      wake_writer(ec);
      return;
    }
    // Shared JFC: completions from different sockets interleave, so match the
    // pending send by its sequence instead of by queue order.
    const auto ctx = decode_ctx(cr.user_ctx);
    auto pending = send_slots_ ? send_slots_->take(ctx.seq) : std::nullopt;
    if (!pending) {
      ELOG_ERROR << "URMA send completion without a matching slot: seq="
                 << ctx.seq << ", sid=" << ctx.sid
                 << ", user_ctx=" << cr.user_ctx;
      if (ec)
        fail_on_error_completion(ec);
      return;
    }
#ifdef YLT_RPC_PERF_ENABLED
    pending->completion.end(!ec);
#endif
    if (pending->buffer)
      buffer_pool_->return_buffer(pending->buffer);
    resume({ec, pending->length}, std::move(pending->callback));
    if (ec) {
      fail_on_error_completion(ec);
      return;
    }
    wake_writer(ec);
  }

  void on_recv_completion(const urma_cr_t& cr) override {
    // close() already failed the pending receive; posted buffers still in
    // recv_queue_ are returned by release_resources().
    if (has_close_)
      return;
#ifdef YLT_RPC_PERF_ENABLED
    ylt::rpc_perf::Point recv(
        perf_server_ ? PerfKey::YLT_URMA_S_RECV_PROCESS
                     : PerfKey::YLT_URMA_C_RECV_PROCESS,
        PerfLevel::KEY_MODULE);
#endif
    if (recv_queue_.empty()) {
#ifdef YLT_RPC_PERF_ENABLED
      recv.end(false);
#endif
      fail_pending(std::make_error_code(std::errc::protocol_error));
      close();
      return;
    }
    if (cr.status != URMA_CR_SUCCESS) {
      // Check the status before completion_len: an error record usually has
      // completion_len == 0 and used to be mistaken for a peer close, and an
      // error record with a length used to refill the queue, re-posting into a
      // failed jfr and producing another flush record.
      log_completion_error(cr);
      // The record completed (flushed) the oldest posted buffer, so the
      // hardware no longer owns it.
      auto flushed = recv_queue_.pop();
      buffer_pool_->return_buffer(flushed);
#ifdef YLT_RPC_PERF_ENABLED
      recv.end(false);
#endif
      fail_on_error_completion(std::make_error_code(std::errc::io_error));
      return;
    }
    const std::error_code ec{};
    if (cr.completion_len == 0) {
      peer_close_ = true;
      // The zero-length completion consumed one posted recv buffer: give it
      // back so the in-flight accounting stays consistent until
      // release_resources().
      if (!recv_queue_.empty()) {
        auto buffer = recv_queue_.pop();
        buffer_pool_->return_buffer(buffer);
      }
#ifdef YLT_RPC_PERF_ENABLED
      recv.end(false);
#endif
      if (recv_callback_) {
        resume({std::make_error_code(std::errc::connection_reset), 0},
               std::move(recv_callback_));
      }
      // Go through close() so the socket detaches from its group and settles
      // its pending sends (setting has_close_ directly used to skip both).
      close();
      return;
    }
    auto completed_buffer = recv_queue_.pop();
    auto refill_ec = fill_recv_queue();
    if (refill_ec) {
      ELOG_ERROR << "URMA refill recv queue failed: " << refill_ec.message()
                 << ", recv_queue_size=" << recv_queue_.size()
                 << ", recv_buffer_cnt=" << recv_buffer_cnt_;
    }
    if (recv_callback_) {
      recv_buffer_ = std::move(completed_buffer);
#ifdef YLT_RPC_PERF_ENABLED
      recv.end(!refill_ec);
#endif
      resume({ec, cr.completion_len}, std::move(recv_callback_));
      return;
    }
    if (recv_result_.full()) {
      ELOG_ERROR << "URMA recv result queue is full; cannot cache "
                    "completed recv buffer";
      buffer_pool_->return_buffer(completed_buffer);
#ifdef YLT_RPC_PERF_ENABLED
      recv.end(false);
#endif
      fail_pending(std::make_error_code(std::errc::no_buffer_space));
      close();
      return;
    }
    recv_result_.push(
        pending_recv{{ec, cr.completion_len}, std::move(completed_buffer)});
#ifdef YLT_RPC_PERF_ENABLED
    recv.end(!refill_ec);
#endif
  }

  void on_group_error(std::error_code ec) override {
    fail_pending(ec);
    close();
  }

  // Timer-mode sleep path (only used when poll_spin_ is false).
  void start_polling() {
    if (group_)
      return;  // the shared-JFC group drives polling
    auto self = shared_from_this();
    poll_timer_.expires_after(idle_poll_interval_);
    poll_timer_.async_wait([self](const std::error_code& ec) {
      if (ec || self->has_close_)
        return;
      self->poll_once();
    });
  }

  void poll_once() {
    if (group_)
      return;  // the shared-JFC group drives polling
    if (has_close_)
      return;
    // A poll round is a userspace udma_u_poll_jfc, while a timer tick costs two
    // timerfd_settime plus an epoll wake-up (~3.5us of CPU for 5us of wall
    // time, per socket). In spin mode keep polling inline for io_rate_ rounds
    // (Netty ioRatio analogue: more rounds spend more time in I/O polling, so
    // completion latency drops while handlers/fds/timers are serviced later)
    // and then yield to the io_context once. The cost is one busy core per
    // reactor thread owning a socket: bound it with --rpc_thread_num on the
    // server, or set MC_YLT_URMA_POLL_SPIN=0 to get the timer cadence back.
    const std::size_t inline_rounds =
        poll_spin_ ? static_cast<std::size_t>(std::max<uint32_t>(io_rate_, 1u))
                   : 1;
    for (std::size_t round = 0; round < inline_rounds; ++round) {
      if (has_close_)
        return;
      auto [poll_ec, completion_count] = poll_completion();
      if (poll_ec) {
        fail_pending(poll_ec);
        close();
        return;
      }
      if (poll_spin_)
        continue;
      // Timer cadence (MC_YLT_URMA_POLL_SPIN=0): after an active burst, or when
      // idle, hand the thread back to the reactor for poll_interval.
      if (completion_count == 0 || active_poll_budget_ == 0) {
        active_poll_budget_ = max_active_poll_budget_;
        start_polling();
        return;
      }
      --active_poll_budget_;
    }
    auto self = shared_from_this();
    asio::post(executor_->get_asio_executor(), [self] {
      if (self->has_close_)
        return;
      self->poll_once();
    });
  }

  // Wrap jfce_->fd in an asio stream_descriptor for async event waiting.
  bool init_event_fd() {
    if (!event_mode_enabled_ || !jfce_ || jfce_->fd < 0)
      return false;
    int flags = fcntl(jfce_->fd, F_GETFL);
    if (flags < 0) {
      ELOG_WARN << "fcntl(F_GETFL) on jfce fd=" << jfce_->fd
                << " failed: errno=" << errno << ", fall back to busy polling";
      event_mode_enabled_ = false;
      return false;
    }
    if (fcntl(jfce_->fd, F_SETFL, flags | O_NONBLOCK) < 0) {
      ELOG_WARN << "fcntl(F_SETFL, O_NONBLOCK) on jfce fd=" << jfce_->fd
                << " failed: errno=" << errno << ", fall back to busy polling";
      event_mode_enabled_ = false;
      return false;
    }
    try {
      event_fd_ = std::make_unique<asio::posix::stream_descriptor>(
          executor_->get_asio_executor(), jfce_->fd);
    } catch (const std::exception& e) {
      ELOG_WARN << "create stream_descriptor for jfce fd=" << jfce_->fd
                << " failed: " << e.what() << ", fall back to busy polling";
      event_mode_enabled_ = false;
      return false;
    }
    return true;
  }

  // Tune CQ event moderation for the event-driven path. Must run only after
  // init_event_fd() succeeded: a socket that falls back to the timer poller
  // never rearms/acks its jfce, so asking the driver for one event per CQE
  // there would only accumulate events nobody consumes.
  //
  // With the driver default the jfce fires after moderate_count CQEs or
  // moderate_period microseconds, which is the 50-300us wake-up latency that
  // makes the event loop unusable for a 13-20us RTT target. A field set to -1
  // keeps that part of the driver default (A/B control arm).
  //
  // YLT_URMA_NO_JFC_MODERATION (defined without a value) compiles this out for
  // UMDK releases that predate urma_modify_jfc/urma_jfc_attr_t; cmake probes
  // for those symbols and defines the macro automatically when missing.
  void apply_jfc_moderation() {
    if (!event_mode_enabled_)
      return;
    if (jfc_moderate_count_ < 0 && jfc_moderate_period_ < 0)
      return;
    if (group_)
      return;  // event-mode only; shared JFC is poll-only
#ifndef YLT_URMA_NO_JFC_MODERATION
    urma_jfc_attr_t attr{};
    if (jfc_moderate_count_ >= 0) {
      attr.mask |= JFC_MODERATE_COUNT;
      attr.moderate_count =
          static_cast<uint16_t>(std::min(jfc_moderate_count_, 0xFFFF));
    }
    if (jfc_moderate_period_ >= 0) {
      attr.mask |= JFC_MODERATE_PERIOD;
      attr.moderate_period =
          static_cast<uint16_t>(std::min(jfc_moderate_period_, 0xFFFF));
    }
    errno = 0;
    if (urma_modify_jfc(jfc(), &attr) != URMA_SUCCESS) {
      ELOG_WARN << "urma_modify_jfc failed: errno=" << errno
                << ", moderate_count=" << jfc_moderate_count_
                << ", moderate_period_us=" << jfc_moderate_period_
                << "; keep driver default CQ moderation";
    }
    else {
      ELOG_INFO << "URMA JFC event moderation applied: count="
                << jfc_moderate_count_
                << ", period_us=" << jfc_moderate_period_;
    }
#else
    static std::atomic_bool moderation_warned{false};
    bool expected = false;
    if (moderation_warned.compare_exchange_strong(expected, true)) {
      ELOG_WARN << "URMA JFC event moderation tuning is compiled out "
                   "(YLT_URMA_NO_JFC_MODERATION); driver default applies";
    }
#endif
  }

  // Event-driven completion loop: rearm -> wait -> ack -> drain -> rearm.
  // After the jfce fd wakes us up, the only work left is to drain the CQEs of
  // that event: polling more cannot discover a completion earlier than the fd
  // would have, it only holds this reactor thread, so the default is to drain
  // to empty and go straight back to rearm+wait. Bursts are drained in bounded
  // rounds so a pipelined peer cannot monopolize the thread.
  async_simple::coro::Lazy<void> event_loop() {
    auto self = shared_from_this();
    std::error_code ec;
    int consecutive_rearm_failures = 0;
    while (!has_close_) {
      if (urma_rearm_jfc(jfc(), false) != URMA_SUCCESS) {
        auto [drain_ec, drained] = poll_completion();
        if (drain_ec) {
          fail_pending(drain_ec);
          close();
          break;
        }
        if (urma_rearm_jfc(jfc(), false) != URMA_SUCCESS) {
          if (++consecutive_rearm_failures > 16) {
            ELOG_WARN << "URMA rearm_jfc keeps failing after drain; yielding";
            consecutive_rearm_failures = 0;
            coro_io::callback_awaitor<void> yield_awaitor;
            co_await yield_awaitor.await_resume([&self](auto handler) {
              asio::post(self->executor_->get_asio_executor(),
                         [handler]() mutable {
                           handler.resume();
                         });
            });
          }
          continue;
        }
        consecutive_rearm_failures = 0;
      }
      coro_io::callback_awaitor<std::error_code> awaitor;
      ec = co_await awaitor.await_resume([&self](auto handler) {
        self->event_fd_->async_wait(
            asio::posix::stream_descriptor::wait_read,
            [handler](const std::error_code& wait_ec) mutable {
              handler.set_value_then_resume(wait_ec);
            });
      });
      if (has_close_)
        break;
      if (ec) {
        ELOG_INFO << "URMA event fd wait ended with error: " << ec.message();
        break;
      }
      urma_jfc_t* ev_jfc = nullptr;
      // time_out == 0 is a non-blocking "collect the event that woke the fd".
      errno = 0;
      int ev_cnt = urma_wait_jfc(jfce_.get(), 1, 0, &ev_jfc);
      if (ev_cnt == 0 && errno == kUrmaErestartsys) {
        // Vendor contract: a signal-interrupted wait must be retried, and the
        // event must not be acked (it was not consumed). One non-blocking retry
        // is enough here: the jfce fd is already readable, so either the event
        // is available now or the driver has nothing to hand us.
        errno = 0;
        ev_cnt = urma_wait_jfc(jfce_.get(), 1, 0, &ev_jfc);
      }
      if (ev_cnt > 0 && ev_jfc) {
        uint32_t ack_cnt = 1;
        urma_ack_jfc(&ev_jfc, &ack_cnt, 1);
      }
      else if (ev_cnt < 0) {
        ELOG_WARN << "urma_wait_jfc failed: errno=" << errno
                  << ", falling back to draining the jfc";
      }
      else {
        ELOG_DEBUG << "urma_wait_jfc reported no event after fd readiness: "
                      "errno="
                   << errno << "; draining the jfc anyway";
      }
      // The jfce fd already woke this coroutine; all that is left is to drain
      // the CQEs of that event. Spinning here cannot discover a completion any
      // earlier than the fd would have, but it does hold this reactor thread,
      // so the default is: drain to empty, then go straight back to
      // rearm+wait. pending_poll_budget_ > 0 is only for burst-catching
      // experiments. The budget is re-evaluated every iteration because
      // resumed callbacks can post new sends/recvs.
      std::size_t idle_spins = 0;
      std::size_t drain_rounds = 0;
      bool delivered_any = false;
      while (!has_close_) {
        const bool has_pending = !send_callbacks_.empty() || recv_callback_;
        auto [poll_ec, n] = poll_completion();
        if (poll_ec) {
          fail_pending(poll_ec);
          close();
          goto loop_end;
        }
        if (n > 0) {
          delivered_any = true;
          idle_spins = 0;
          // Bounded drain: on a pipelined peer the CQ can stay non-empty
          // indefinitely; stop after kMaxDrainRounds and let the io_context run
          // other ready handlers. Remaining CQEs stay queued and the next rearm
          // fires an event immediately.
          if (++drain_rounds >= kMaxDrainRounds)
            break;
          continue;
        }
        // A productive event (>=1 CQE delivered) needs no further polling: the
        // fd already fired and its burst was drained above. Only a wake-up that
        // delivered nothing spends the idle budget chasing a trailing burst.
        const std::size_t spin_budget =
            has_pending ? pending_poll_budget_
                        : (delivered_any ? 0 : busy_poll_budget_);
        if (++idle_spins > spin_budget)
          break;
      }
    }
  loop_end:;
  }

  // Start the completion watcher; event-driven loop or legacy busy poll.
  // URMA has no connection state: a peer that exits, crashes or loses its
  // host is never reported, and its sockets here would stay open (and, in
  // poll mode, keep spinning) forever. The TCP connection of the handshake is
  // therefore kept as the liveness channel. Nothing is sent on it after the
  // handshake: the kernel closes it when the peer process ends in any way,
  // close() closes ours, and keepalive covers a host that disappears.
  //
  // Older peers close it right after the handshake. An EOF within
  // kLegacyPeerCloseWindow of the handshake is taken as such a peer: the
  // connection stays up, without exit detection, as before.
  void start_tcp_liveness() {
    handshake_done_ = std::chrono::steady_clock::now();
    enable_tcp_keepalive();
    watch_tcp_liveness();
  }

  void enable_tcp_keepalive() {
    std::error_code ec;
    socket_.set_option(asio::socket_base::keep_alive(true), ec);
    if (ec) {
      ELOG_WARN << "URMA liveness: SO_KEEPALIVE failed: " << ec.message();
      return;
    }
    const int fd = socket_.native_handle();
    const int idle = kKeepaliveIdleSeconds,
              interval = kKeepaliveIntervalSeconds, count = kKeepaliveProbes;
    if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle)) != 0 ||
        ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval,
                     sizeof(interval)) != 0 ||
        ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof(count)) !=
            0) {
      ELOG_WARN << "URMA liveness: TCP keepalive tuning failed: errno=" << errno
                << "; the system defaults apply";
    }
  }

  void watch_tcp_liveness() {
    std::weak_ptr<urma_socket_shared_state_t> weak = weak_from_this();
    socket_.async_read_some(asio::buffer(tcp_probe_),
                            [weak](const std::error_code& ec, std::size_t n) {
                              if (auto self = weak.lock())
                                self->on_tcp_liveness(ec, n);
                            });
  }

  void on_tcp_liveness(const std::error_code& ec, std::size_t n) {
    if (has_close_)
      return;  // our own close() cancelled the read
    if (!ec && n > 0) {
      // The protocol sends nothing after the handshake: ignore and go on.
      watch_tcp_liveness();
      return;
    }
    std::error_code ignored;
    if (std::chrono::steady_clock::now() - handshake_done_ <
        kLegacyPeerCloseWindow) {
      ELOG_INFO << "URMA peer of jetty " << local_jetty_id_
                << " closed the handshake TCP connection right after the "
                   "handshake (peer without TCP liveness); its exit will not "
                   "be detected";
      socket_.close(ignored);
      return;
    }
    ELOG_INFO << "URMA peer of jetty " << local_jetty_id_
              << " is gone (handshake TCP connection: "
              << (ec ? ec.message() : std::string("end of stream"))
              << "); closing the socket";
    peer_close_ = true;
    fail_pending(std::make_error_code(std::errc::connection_reset));
    close();
  }

  void start_completion_watch() {
    if (group_) {
      ELOG_INFO << "URMA completion detection: mode=shared-jfc-poll"
                << ", sid=" << group_sid_.load()
                << ", jfc_depth=" << group_->cq_size()
                << ", io_rate_rounds=" << io_rate_;
      group_->ensure_polling();
      return;
    }
    // init_event_fd() has side effects (it may disable event mode), so decide
    // once and log the mode that is actually going to run.
    const bool use_event = event_mode_enabled_ && init_event_fd();
    ELOG_INFO << "URMA completion detection: mode="
              << (use_event ? "event" : "timer-poll")
              << ", pending_poll_budget=" << pending_poll_budget_
              << ", idle_busy_poll_budget=" << busy_poll_budget_
              << ", idle_poll_interval_us=" << idle_poll_interval_.count()
              << ", timer_poll=" << (poll_spin_ ? "spin" : "timer")
              << ", io_rate_rounds=" << io_rate_;
    if (use_event) {
      // Tune moderation only once the jfce is actually consumed by this loop.
      apply_jfc_moderation();
      ELOG_INFO << "URMA starting event-driven completion loop (jfce fd="
                << jfce_->fd << ")";
      auto self = shared_from_this();
      event_loop().start([self](auto&&) {
        ELOG_INFO << "URMA event_loop exited";
      });
    }
    else {
      ELOG_INFO << "URMA starting timer-based busy poller (fallback)";
      poll_once();
    }
  }

  async_simple::coro::Lazy<std::error_code> wait_for_send_slot(
      std::size_t limit) {
    if (in_flight_sends() < limit)
      co_return std::error_code{};
#ifdef YLT_RPC_PERF_ENABLED
    perf_window_wait_.start(PerfKey::YLT_URMA_C_SEND_WINDOW_WAIT,
                            PerfLevel::DEBUG, true);
#endif
    write_promise_.emplace();
    co_return co_await write_promise_->getFuture();
  }

  void wake_writer(std::error_code ec) {
    if (!write_promise_)
      return;
    auto promise = std::move(*write_promise_);
    write_promise_.reset();
#ifdef YLT_RPC_PERF_ENABLED
    perf_window_wait_.end(!ec);
#endif
    promise.setValue(ec);
  }

  // Settles every pending callback. The send buffers of those WRs were posted
  // and have not completed, so the hardware may still read them: they are
  // quarantined until the jetty drains instead of going back to the shared
  // pool, where another socket could reuse them under an in-flight DMA.
  void fail_pending(std::error_code ec) {
    if (recv_callback_)
      resume({ec, 0}, std::move(recv_callback_));
    while (!send_callbacks_.empty()) {
      auto pending = send_callbacks_.pop();
#ifdef YLT_RPC_PERF_ENABLED
      pending.completion.end(false);
#endif
      quarantine(pending.buffer);
      resume({ec, 0}, std::move(pending.callback));
    }
    if (send_slots_) {
      // Shared JFC: drain_each visits every live slot, so sequence holes
      // cannot strand an entry.
      send_slots_->drain_each([this, ec](pending_send&& pending) {
#ifdef YLT_RPC_PERF_ENABLED
        pending.completion.end(false);
#endif
        quarantine(pending.buffer);
        resume({ec, 0}, std::move(pending.callback));
      });
    }
    wake_writer(ec);
  }

  void quarantine(urma_buffer_t& buffer) {
    if (!buffer)
      return;
    quarantined_.push_back(buffer);
    buffer = {};
  }

  // In-flight send window: the shared path accounts by the seq slot ring, the
  // per-socket path by the callback FIFO.
  std::size_t in_flight_sends() const noexcept {
    if (group_)
      return send_slots_ ? send_slots_->in_flight() : 0;
    return send_callbacks_.size();
  }

  // Every path that ends a connection goes through close(): user close, peer
  // close, error completions, group failure, async events and the destructor.
  // It settles all callbacks at once and starts the jetty drain; the hardware
  // resources and buffers are released by finish_drain().
  void close() {
    if (has_close_.exchange(true))
      return;
    std::error_code ignored;
    poll_timer_.cancel();
    if (event_fd_)
      event_fd_->cancel(ignored);
    socket_.cancel(ignored);
    socket_.close(ignored);
    fail_pending(std::make_error_code(std::errc::operation_canceled));
    begin_drain();
  }

  // Close protocol, per the UMDK flush rules: move the jetty to ERROR and wait
  // for FLUSH_ERR_DONE, which the hardware reports only once every outstanding
  // tx/rx WR of the jetty has completed. Until then it may still DMA from the
  // quarantined send buffers and into the posted recv buffers, and its flush
  // records still land in the JFC, so the jetty, the buffers and the shared-JFC
  // reservation are all kept. kDrainTimeout bounds the wait when the record
  // never comes (no route, failed modify, failed group).
  void begin_drain() {
    if (draining_ || drained_)
      return;
    // Null when close() runs from the destructor: nothing can wait any more.
    auto self = weak_from_this().lock();
    if (!self || !jetty_ || hw_flushed_) {
      finish_drain(/*confirmed=*/!jetty_ || hw_flushed_);
      return;
    }
    urma_jetty_attr_t attr{};
    attr.mask = JETTY_STATE;
    attr.state = URMA_JETTY_STATE_ERROR;
    errno = 0;
    if (urma_modify_jetty(jetty_.get(), &attr) != URMA_SUCCESS) {
      ELOG_WARN << "urma_modify_jetty(ERROR) failed for jetty "
                << local_jetty_id_ << ": errno=" << errno
                << "; waiting for the drain deadline before releasing it";
    }
    draining_ = true;
    if (group_)
      group_->pin(group_sid_.load(), self);  // the registry is weak otherwise
    else
      drain_poll(self, 0);
    if (draining_)
      arm_drain_deadline(std::move(self));
  }

  void arm_drain_deadline(std::shared_ptr<urma_socket_shared_state_t> self) {
    drain_timer_.expires_after(kDrainTimeout);
    drain_timer_.async_wait([self](const std::error_code& ec) {
      if (!ec)
        self->finish_drain(/*confirmed=*/false);
    });
  }

  // Per-socket JFC: nothing else polls it after close(), so look for the
  // FLUSH_ERR_DONE here. Other records are flushes of WRs whose callbacks
  // close() already settled. Spins for a few rounds (the record normally
  // arrives within microseconds), then backs off to a timer so a drain that
  // never completes costs no CPU until the deadline.
  void drain_poll(std::shared_ptr<urma_socket_shared_state_t> self,
                  std::size_t empty_rounds) {
    if (!draining_)
      return;
    ack_pending_jfc_events();
    std::array<urma_cr_t, 16> crs{};
    const int count =
        urma_poll_jfc(jfc_.get(), static_cast<int>(crs.size()), crs.data());
    if (count < 0) {
      finish_drain(/*confirmed=*/false);  // the JFC itself failed
      return;
    }
    for (int i = 0; i < count && draining_; ++i) {
      if (crs[i].status == URMA_CR_WR_FLUSH_ERR_DONE &&
          is_own_jetty_record(crs[i]))
        finish_drain(/*confirmed=*/true);
    }
    if (!draining_)
      return;
    empty_rounds = count > 0 ? 0 : empty_rounds + 1;
    if (empty_rounds < kDrainSpinRounds) {
      asio::post(executor_->get_asio_executor(), [self, empty_rounds] {
        self->drain_poll(self, empty_rounds);
      });
      return;
    }
    poll_timer_.expires_after(kDrainPollInterval);
    poll_timer_.async_wait([self](const std::error_code& ec) {
      if (!ec)
        self->drain_poll(self, kDrainSpinRounds);
    });
  }

  // An event-mode JFC counts its completion events and urma_delete_jfc waits
  // until each one is acked. The event loop may have re-armed the JFC right
  // before close(), and the drain's flush records then raise an event nobody
  // waits for: collect and ack it (time_out 0 never blocks). An armed JFC
  // raises at most one event, and nothing re-arms it after close().
  void ack_pending_jfc_events() {
    if (!jfce_ || !jfc_)
      return;
    urma_jfc_t* ev_jfc = nullptr;
    if (urma_wait_jfc(jfce_.get(), 1, 0, &ev_jfc) > 0 && ev_jfc) {
      uint32_t ack_cnt = 1;
      urma_ack_jfc(&ev_jfc, &ack_cnt, 1);
    }
  }

  // Releases the jetty and everything the hardware may have been using, in the
  // only safe order: delete the jetty, then its shared jfr, then return the
  // buffers, then give the shared-JFC reservation back.
  void finish_drain(bool confirmed) {
    if (drained_)
      return;
    drained_ = true;
    draining_ = false;
    // detach() below may drop the group's pin, the last strong reference:
    // stay alive until return. Null on the destructor path, which is fine.
    auto self = weak_from_this().lock();
    drain_timer_.cancel();
    poll_timer_.cancel();
    if (!confirmed) {
      ELOG_WARN << "URMA jetty " << local_jetty_id_ << " saw no FLUSH_ERR_DONE"
                << " within " << kDrainTimeout.count()
                << "ms of close(); deleting it before releasing its buffers";
    }
    unsubscribe_async_event(jetty_.get());
    unsubscribe_async_event(jfr_.get());
    jetty_.reset();
    jfr_.reset();
    for (auto& buffer : quarantined_) buffer_pool_->return_buffer(buffer);
    quarantined_.clear();
    while (!recv_queue_.empty()) {
      auto buffer = recv_queue_.pop();
      buffer_pool_->return_buffer(buffer);
    }
    const int sid = group_sid_.exchange(-1);
    if (group_ && sid >= 0)
      group_->detach(sid);
  }

  void release_resources() {
    close();
    // close() could not wait here (no owner left): release synchronously.
    finish_drain(/*confirmed=*/!jetty_);
    if (recv_buffer_)
      buffer_pool_->return_buffer(recv_buffer_);
    while (!recv_result_.empty()) {
      auto pending = recv_result_.pop();
      if (pending.buffer)
        buffer_pool_->return_buffer(pending.buffer);
    }
    // Release stream_descriptor ownership before deleting the jfce fd.
    if (event_fd_)
      event_fd_->release();
    remote_seg_.reset();
    remote_seg_ctx_.reset();
    remote_jetty_.reset();
    ack_pending_jfc_events();  // urma_delete_jfc waits for unacked events
    unsubscribe_async_event(jfc_.get());
    jfc_.reset();
    jfce_.reset();
    // Last: the group's JFC must outlive the jetties that feed it.
    group_.reset();
  }

#ifdef YLT_RPC_PERF_ENABLED
  // Slots must outlive both pending-send containers.
  std::unique_ptr<ylt::rpc_perf::Slot[]> perf_send_slots_;
  std::size_t perf_send_capacity_ = 0;
  ylt::rpc_perf::Point perf_window_wait_;
  bool perf_server_ = false;
#endif
  // Shared-JFC state (MC_YLT_URMA_SHARED_JFC=1, poll mode only). group_ is
  // reset last in release_resources(), after jetty_/jfr_, so the group's
  // JFC is destroyed after the jetties that feed it.
  std::shared_ptr<urma_jfc_group> group_;
  std::atomic<int> group_sid_{-1};
  bool shared_jfc_ = false;
  uint32_t group_cq_size_ = 2048;
  std::chrono::microseconds shared_jfc_idle_wait_{1000};
  uint32_t send_seq_ = 0;
  uint32_t recv_seq_ = 0;
  std::unique_ptr<seq_slot_ring<pending_send>> send_slots_;

  // Close/drain state (see begin_drain()). All of it is touched on the
  // executor thread only, or from the destructor once nothing else can run.
  static constexpr std::chrono::milliseconds kDrainTimeout{1000};
  static constexpr std::chrono::milliseconds kDrainPollInterval{1};
  static constexpr std::size_t kDrainSpinRounds = 32;
  bool draining_ = false;
  bool drained_ = false;
  // The hardware already reported FLUSH_ERR_DONE before close(): no wait.
  bool hw_flushed_ = false;
  // Send buffers of WRs settled by close() but possibly still read by the
  // hardware; returned to the pool by finish_drain().
  std::vector<urma_buffer_t> quarantined_;
  uint32_t local_jetty_id_ = 0;
  uint32_t local_jetty_uasid_ = 0;

  ExecutorWrapper<>* executor_;
  std::shared_ptr<urma_device_wrapper_t> device_;
  std::shared_ptr<urma_buffer_pool_t> buffer_pool_;
  asio::ip::tcp::socket socket_;
  asio::steady_timer poll_timer_;
  asio::steady_timer drain_timer_;
  std::unique_ptr<urma_jfc_t, urma_deleter> jfc_;
  std::unique_ptr<urma_jfr_t, urma_deleter> jfr_;
  std::unique_ptr<urma_jetty_t, urma_deleter> jetty_;
  std::unique_ptr<urma_jfce_t, urma_deleter> jfce_;
  std::unique_ptr<asio::posix::stream_descriptor> event_fd_;
  std::unique_ptr<urma_target_jetty_t, urma_deleter> remote_jetty_;
  // Keep the import input alive until remote_seg_ has been unimported.
  urma_seg_ctx_ptr remote_seg_ctx_{nullptr, &std::free};
  std::unique_ptr<urma_target_seg_t, urma_deleter> remote_seg_;
  std::size_t recv_buffer_cnt_;
  circle_buffer<urma_buffer_t> recv_queue_;
  circle_buffer<pending_recv> recv_result_;
  circle_buffer<pending_send> send_callbacks_;
  callback_t recv_callback_;
  urma_buffer_t recv_buffer_;
  std::optional<async_simple::Promise<std::error_code>> write_promise_;
  std::atomic<bool> has_close_{false};
  bool peer_close_ = false;
  // TCP liveness channel (see start_tcp_liveness()).
  static constexpr std::chrono::seconds kLegacyPeerCloseWindow{2};
  static constexpr int kKeepaliveIdleSeconds = 10;
  static constexpr int kKeepaliveIntervalSeconds = 5;
  static constexpr int kKeepaliveProbes = 3;
  std::array<char, 1> tcp_probe_{};
  std::chrono::steady_clock::time_point handshake_done_{};
  bool event_mode_enabled_ = false;
  std::size_t busy_poll_budget_ = 16;
  std::size_t pending_poll_budget_ = 1;
  int jfc_moderate_count_ = 1;
  int jfc_moderate_period_ = -1;
  std::chrono::microseconds idle_poll_interval_{5};
  bool poll_spin_ = true;
  static constexpr std::size_t max_active_poll_budget_ = 64;
  // Poll rounds executed inline before yielding to the io_context in spin mode.
  static constexpr std::size_t kPollInlineBatch = 8;
  // Configurable version of kPollInlineBatch (MC_YLT_URMA_IO_RATE).
  uint32_t io_rate_ = kPollInlineBatch;
  // Upper bound on consecutive non-empty drain rounds per jfce event.
  static constexpr std::size_t kMaxDrainRounds = 64;
  std::size_t active_poll_budget_ = max_active_poll_budget_;
  std::string init_stage_;
  std::error_code init_error_;
};

}  // namespace detail

class urma_socket_t {
  // The RPC server uses this layout only to identify legacy connections.
  struct legacy_urma_socket_info {
    uint8_t eid[16];
    uint32_t uasid;
    uint32_t jetty_id;
    uint32_t buffer_size;
    uint16_t recv_buffer_cnt;
    uint8_t tp_type;
    uint8_t seg_eid[16];
    uint32_t seg_uasid;
    uint64_t seg_va;
    uint64_t seg_len;
    uint32_t seg_token_id;
    constexpr static auto struct_pack_config = struct_pack::DISABLE_TYPE_INFO;
  };

 public:
  struct config_t {
    uint32_t cq_size = 128;
    uint16_t recv_buffer_cnt = 8;
    uint16_t send_buffer_cnt = 4;
    uint32_t buffer_size = 4 * 1024;
    uint64_t max_memory_usage = 256ull * 1024 * 1024;
    std::string device_name;
    int eid_index = 0;
    urma_tp_type_t tp_type = URMA_CTP;
    uint8_t jfs_priority = 15;
    bool event_mode = true;
    std::size_t busy_poll_budget = 16;
    // Event mode only: empty-poll budget spent after a jfce event wake-up while
    // there are still pending send/recv callbacks. The implementation performs
    // budget + 1 empty polls, and 0 would still drain the event once. 1 is the
    // default: it covers the "CQE lands between the last drain and the rearm"
    // window at ~0.1us of CPU. Raise it only for burst-catching experiments; it
    // cannot lower completion latency because the jfce fd already signalled.
    std::size_t pending_poll_budget = 1;
    // JFC completion-event moderation (event mode only). A driver default of
    // moderation batches CQEs and lifts jfce wake-up latency to the
    // moderate_period scale (measured 50-300us), which swamps a 13-20us RTT
    // target, so the default asks for one event per CQE (count=1) while leaving
    // the period to the driver (-1). Set either field to -1 to keep that part
    // of the driver default (A/B control arm). Throughput note: with count=1
    // the number of jfce events grows linearly with CQEs; very high-throughput
    // users can set e.g. count=16/period=10 or -1/-1 to restore batching.
    int jfc_moderate_count = 1;
    int jfc_moderate_period = -1;
    std::chrono::microseconds poll_interval{5};
    // Timer-mode only (event_mode=false). true polls the CQ continuously from
    // the reactor thread instead of arming an asio steady_timer every
    // poll_interval: one poll round is a userspace udma_u_poll_jfc, while a
    // timer tick costs two timerfd_settime plus an epoll wake-up. This removes
    // the per-socket timerfd storm and cuts completion latency to one poll
    // round, at the cost of one busy core per reactor thread that owns a
    // timer-mode socket. Set MC_YLT_URMA_POLL_SPIN=0 to restore the timer
    // cadence.
    bool poll_spin = true;
    // Spin mode only: share of the reactor loop's time spent polling the CQ,
    // in percent (1..99). Converted to poll rounds per io_context yield with
    // poll_rounds_from_io_rate(): 50% == 8 rounds (the previous default), 80%
    // == 32, 90% == 72, 95% == 152. 100% is clamped to 99 because the loop must
    // still yield to service accept/fd/timer handlers.
    uint32_t io_rate = 50;
    // Raw override for advanced tuning: poll rounds per yield (1..1024).
    // 0 = derive from io_rate. Takes precedence over io_rate when non-zero.
    uint32_t poll_rounds = 0;
    // Share one JFC between all URMA sockets of an io_context (poll mode only).
    // One poll loop then drains the group's CQEs and dispatches them inline on
    // the owning reactor thread. Off by default: it needs UMDK/driver support
    // for several jetties on one JFC.
    bool shared_jfc = false;
    // Depth of the shared JFC. Must cover the in-flight work requests of every
    // socket in the group: roughly sockets * (recv_buffer_cnt +
    // send_buffer_cnt + slack). Clamped to the device max_jfc_depth. A full
    // group spills new sockets into another group (another JFC).
    uint32_t group_cq_size = 2048;
    // Shared JFC only: after this many microseconds without a completion the
    // group's poll loop arms the JFC and sleeps on its completion event
    // instead of spinning; the next completion wakes it. 0 = always spin
    // (one busy core per reactor thread even with no traffic).
    uint32_t shared_jfc_idle_us = 1000;
    // Keep the handshake TCP connection open as a liveness channel, so that a
    // peer that exits or crashes closes its sockets here (see
    // start_tcp_liveness()). false restores the old behavior: the TCP
    // connection is closed after the handshake and a vanished peer is never
    // noticed. Costs one fd per connection.
    bool tcp_liveness = true;
  };

  enum io_type { recv = 0, send = 1 };
  using callback_t = detail::urma_socket_shared_state_t::callback_t;

  struct urma_socket_info {
    uint8_t eid[16];
    uint32_t uasid;
    uint32_t jetty_id;
    uint32_t buffer_size;
    uint16_t recv_buffer_cnt;
    uint8_t tp_type;
    uint32_t seg_ctx_size;
    constexpr static auto struct_pack_config = struct_pack::DISABLE_TYPE_INFO;
  };

  urma_socket_t(ExecutorWrapper<>* executor, const config_t& config)
      : executor_(executor) {
    init(config);
  }
  explicit urma_socket_t(
      ExecutorWrapper<>* executor = coro_io::get_global_executor())
      : executor_(executor) {
    init(config_t{});
  }
  explicit urma_socket_t(const config_t& config)
      : executor_(coro_io::get_global_executor()) {
    init(config);
  }
  urma_socket_t(urma_socket_t&&) = default;
  urma_socket_t& operator=(urma_socket_t&& other) {
    if (this == &other)
      return *this;
    close();
    executor_ = other.executor_;
    conf_ = std::move(other.conf_);
    state_ = std::move(other.state_);
    remote_address_ = std::move(other.remote_address_);
    handshake_remote_address_ = std::move(other.handshake_remote_address_);
    handshake_local_address_ = std::move(other.handshake_local_address_);
    remote_jetty_id_ = other.remote_jetty_id_;
    handshake_remote_port_ = other.handshake_remote_port_;
    handshake_local_port_ = other.handshake_local_port_;
    buffer_size_ = other.buffer_size_;
    send_window_size_ = other.send_window_size_;
    remain_data_ = other.remain_data_;
    return *this;
  }
  ~urma_socket_t() { close(); }

  bool is_open() const noexcept {
    return state_ && !state_->has_close_ && state_->remote_jetty_;
  }
  auto get_executor() const { return executor_->get_asio_executor(); }
  auto get_coro_executor() const { return executor_; }
  const config_t& get_config() const noexcept { return conf_; }
  uint32_t get_buffer_size() const noexcept { return buffer_size_; }
  std::shared_ptr<urma_buffer_pool_t> buffer_pool() const {
    return state_->buffer_pool_;
  }

  async_simple::coro::Lazy<std::error_code> connect(
      const std::string& host, const std::string& port) noexcept {
    auto tcp_begin = coro_io::urma_benchmark_profile::enabled()
                         ? coro_io::urma_benchmark_profile::now_ns()
                         : 0;
    auto ec =
        co_await coro_io::async_connect(executor_, state_->socket_, host, port);
    coro_io::urma_benchmark_profile::record_since_with_size(
        coro_io::urma_benchmark_profile::stage::client_connect_tcp, tcp_begin,
        0);
    if (!ec)
      ec = co_await connect_impl();
    if (ec)
      close();
    co_return ec;
  }

  template <typename EndPointSeq>
  async_simple::coro::Lazy<std::error_code> connect(
      const EndPointSeq& endpoint) noexcept {
    auto tcp_begin = coro_io::urma_benchmark_profile::enabled()
                         ? coro_io::urma_benchmark_profile::now_ns()
                         : 0;
    auto ec = co_await coro_io::async_connect(state_->socket_, endpoint);
    coro_io::urma_benchmark_profile::record_since_with_size(
        coro_io::urma_benchmark_profile::stage::client_connect_tcp, tcp_begin,
        0);
    if (!ec)
      ec = co_await connect_impl();
    if (ec)
      close();
    co_return ec;
  }

  async_simple::coro::Lazy<std::error_code> accept(
      std::string_view magic = "") noexcept {
#ifdef YLT_RPC_PERF_ENABLED
    state_->perf_server_ = true;
#endif
    urma_socket_info peer_info{};
    std::vector<uint8_t> seg_ctx;
    auto ec = co_await read_handshake(peer_info, seg_ctx, magic);
    if (ec)
      co_return ec;

    ec = import_peer(peer_info, seg_ctx);
    if (ec)
      co_return ec;
    ec = state_->fill_recv_queue();
    if (ec)
      co_return ec;

    ec = co_await write_handshake();
    if (ec)
      co_return ec;
    record_handshake_endpoints();
    finish_handshake_socket();
    state_->start_completion_watch();
    co_return std::error_code{};
  }

  async_simple::coro::Lazy<std::error_code> accept(
      asio::ip::tcp::socket socket) noexcept {
    prepare_accept(std::move(socket));
    return accept();
  }

  void prepare_accept(asio::ip::tcp::socket socket) noexcept {
    state_->socket_ = std::move(socket);
  }

  void close() const noexcept {
    if (!state_)
      return;
    asio::dispatch(executor_->get_asio_executor(), [state = state_] {
      state->close();
    });
  }

  auto cancel() const {
    close();
    return std::error_code{};
  }

  void post_recv(callback_t&& callback) {
    state_->async_receive(std::move(callback));
  }

  void post_send(urma_buffer_t buffer, std::size_t length,
                 callback_t&& callback) {
    state_->post_send(std::move(buffer), length, std::move(callback));
  }

#ifdef YLT_RPC_PERF_ENABLED
  bool perf_is_server() const noexcept { return state_->perf_server_; }
#endif

  async_simple::coro::Lazy<std::error_code> waiting_write_over() {
    return state_->wait_for_send_slot(send_window_size_);
  }

  void poll_completion_once() { state_->poll_completion(); }

  std::size_t sent_request_count() const noexcept {
    return state_->in_flight_sends();
  }

  std::size_t get_send_window_size() const noexcept {
    return send_window_size_;
  }

  urma_buffer_t get_send_buffer() { return buffer_pool()->get_buffer(); }

  urma_sge_t get_recv_buffer() const {
    return {reinterpret_cast<uint64_t>(state_->recv_buffer_.addr),
            static_cast<uint32_t>(state_->recv_buffer_.length),
            static_cast<urma_target_seg_t*>(state_->recv_buffer_.seg), nullptr};
  }

  std::size_t consume(char* destination, std::size_t size) {
    auto length = std::min(size, remain_data_.size());
    std::memcpy(destination, remain_data_.data(), length);
    remain_data_.remove_prefix(length);
    if (remain_data_.empty())
      release_recv_buffer();
    return length;
  }

  std::size_t remain_read_buffer_size() const { return remain_data_.size(); }

  owned_data_view detach_remain_data_view() {
    if (remain_data_.empty() || !state_->recv_buffer_)
      return {};
    // urma_buffer_t is a POD: std::move would leave the address in
    // state_->recv_buffer_, and release_resources() would return the same
    // buffer a second time. Transfer it explicitly and clear the source.
    auto buffer = state_->recv_buffer_;
    state_->recv_buffer_ = {};
    auto owner =
        std::make_shared<detail::urma_recv_buffer_owner>(buffer_pool(), buffer);
    owned_data_view view{data_view{remain_data_, -1}, std::move(owner)};
    remain_data_ = {};
    return view;
  }

  owned_data_view detach_recv_buffer_view(std::size_t length) {
    if (!state_->recv_buffer_ || length == 0)
      return {};
    auto size = std::min<std::size_t>(length, state_->recv_buffer_.length);
    auto data = data_view{state_->recv_buffer_.addr, size, -1};
    auto buffer = state_->recv_buffer_;
    state_->recv_buffer_ = {};
    auto owner =
        std::make_shared<detail::urma_recv_buffer_owner>(buffer_pool(), buffer);
    return owned_data_view{data, std::move(owner)};
  }

  void set_read_buffer_len(std::size_t consumed, std::size_t remaining) {
    remain_data_ = std::string_view(
        static_cast<char*>(state_->recv_buffer_.addr) + consumed, remaining);
    if (remaining == 0)
      release_recv_buffer();
  }

  asio::ip::address get_remote_address() const noexcept {
    return handshake_remote_port_ != 0 ? handshake_remote_address_
                                       : remote_address_;
  }
  uint32_t get_remote_qp_num() const noexcept {
    return handshake_remote_port_ != 0 ? handshake_remote_port_
                                       : remote_jetty_id_;
  }
  asio::ip::address get_local_address() const noexcept {
    return handshake_local_port_ != 0 ? handshake_local_address_
                                      : state_->device_->gid_address();
  }
  uint32_t get_local_qp_num() const noexcept {
    return handshake_local_port_ != 0 ? handshake_local_port_
                                      : state_->local_jetty_id_;
  }

  // Port zero means that the corresponding handshake endpoint was unavailable.
  std::pair<asio::ip::tcp::endpoint, asio::ip::tcp::endpoint>
  handshake_tcp_endpoints() const noexcept {
    return {{handshake_local_address_,
             static_cast<uint16_t>(handshake_local_port_)},
            {handshake_remote_address_,
             static_cast<uint16_t>(handshake_remote_port_)}};
  }

  constexpr static uint32_t urma_md5_header =
      struct_pack::get_type_code<urma_socket_info>();
  constexpr static char urma_md5_first_header =
      static_cast<char>(urma_md5_header & 0xff);
  constexpr static char legacy_urma_md5_first_header = static_cast<char>(
      struct_pack::get_type_code<legacy_urma_socket_info>() & 0xff);
  static_assert(urma_md5_first_header != legacy_urma_md5_first_header,
                "URMA Context handshake must use a distinct dispatch byte");

 private:
  // Wire format: dispatch byte, version, fixed struct_pack header, raw Context.
  constexpr static char kUrmaHandshakeVersion = 2;
  constexpr static std::array<char, 2> kUrmaHandshakePrefix{
      urma_md5_first_header, kUrmaHandshakeVersion};
  constexpr static auto kUrmaSocketInfoSize =
      struct_pack::get_needed_size(urma_socket_info{});
  constexpr static auto kUrmaHandshakeHeaderSize =
      kUrmaHandshakePrefix.size() + kUrmaSocketInfoSize.size();

  void init(config_t config) {
    ELOG_INFO << "URMA socket init requested: device=" << config.device_name
              << ", eid_index=" << config.eid_index
              << ", tp_type=" << static_cast<int>(config.tp_type)
              << ", cq_size=" << config.cq_size
              << ", recv_buffer_cnt=" << config.recv_buffer_cnt
              << ", send_buffer_cnt=" << config.send_buffer_cnt
              << ", buffer_size=" << config.buffer_size
              << ", max_memory_usage=" << config.max_memory_usage
              << ", executor=" << executor_;
    constexpr uint32_t ctp_max_send_size = 4 * 1024;
    if (config.tp_type == URMA_CTP && config.buffer_size > ctp_max_send_size) {
      ELOG_WARN << "URMA CTP buffer_size " << config.buffer_size
                << " is larger than the documented bonding CTP max send packet "
                   "size; clamp to "
                << ctp_max_send_size;
      config.buffer_size = ctp_max_send_size;
    }
    config.recv_buffer_cnt = std::max<uint16_t>(config.recv_buffer_cnt, 1);
    config.send_buffer_cnt = std::max<uint16_t>(config.send_buffer_cnt, 1);
    config.cq_size = std::max<uint32_t>(
        config.cq_size, config.recv_buffer_cnt + config.send_buffer_cnt + 2);
    conf_ = std::move(config);
    auto device = get_global_urma_device(
        {.dev_name = conf_.device_name,
         .buffer_pool_config = {.buffer_size = conf_.buffer_size,
                                .max_memory_usage = conf_.max_memory_usage},
         .eid_index = conf_.eid_index});
    if (!device || !device->is_valid() || !device->get_buffer_pool())
      throw std::system_error(std::make_error_code(std::errc::no_such_device));
    const auto& cap = device->attr().dev_cap;
    ELOG_INFO << "URMA device capabilities: device=" << device->name()
              << ", rm_tp_cap=" << cap.rm_tp_cap.value
              << ", rtp=" << cap.rm_tp_cap.bs.rtp
              << ", ctp=" << cap.rm_tp_cap.bs.ctp
              << ", ctp_en=" << cap.feature.bs.ctp_en
              << ", trans_mode=" << cap.trans_mode
              << ", max_jfc=" << cap.max_jfc << ", max_jfr=" << cap.max_jfr
              << ", max_jetty=" << cap.max_jetty;
    if (conf_.tp_type == URMA_CTP && !device->supports_rm_ctp()) {
      ELOG_WARN << "URMA device capability does not report RM CTP support; "
                   "continuing because some providers expose CTP through "
                   "feature.ctp_en or resource creation";
    }
    if (conf_.tp_type == URMA_RTP && !device->supports_rm_rtp()) {
      ELOG_WARN << "URMA device capability does not report RM RTP support; "
                   "continuing and relying on resource creation";
    }
    state_ = std::make_shared<detail::urma_socket_shared_state_t>(
        std::move(device), executor_, conf_.recv_buffer_cnt,
        conf_.send_buffer_cnt, conf_.cq_size);
    buffer_size_ = std::min<uint32_t>(conf_.buffer_size,
                                      state_->buffer_pool_->buffer_size());
    state_->busy_poll_budget_ = conf_.busy_poll_budget;
    state_->pending_poll_budget_ = conf_.pending_poll_budget;
    state_->jfc_moderate_count_ = conf_.jfc_moderate_count;
    state_->jfc_moderate_period_ = conf_.jfc_moderate_period;
    state_->idle_poll_interval_ = conf_.poll_interval;
    state_->poll_spin_ = conf_.poll_spin;
    state_->io_rate_ =
        conf_.poll_rounds
            ? std::clamp(conf_.poll_rounds, detail::kMinPollRounds,
                         detail::kMaxPollRounds)
            : detail::poll_rounds_from_io_rate(conf_.io_rate);
    state_->shared_jfc_ = conf_.shared_jfc;
    state_->group_cq_size_ = conf_.group_cq_size;
    state_->shared_jfc_idle_wait_ =
        std::chrono::microseconds(conf_.shared_jfc_idle_us);
    if (!state_->init(conf_.cq_size, conf_.send_buffer_cnt, conf_.event_mode,
                      conf_.jfs_priority, conf_.tp_type)) {
      auto stage = state_->init_stage_;
      auto error = state_->init_error_;
      ELOG_ERROR << "URMA socket resource initialization failed: stage="
                 << stage << ", errno=" << error.value()
                 << ", error=" << error.message();
      state_.reset();
      throw std::system_error(error, stage);
    }
    ELOG_INFO << "URMA socket init succeeded: device="
              << state_->device_->name()
              << ", jetty_id=" << state_->jetty_->jetty_id.id;
  }

  urma_socket_info make_local_info() const {
    urma_socket_info info{};
    std::memcpy(info.eid, state_->device_->eid().raw, sizeof(info.eid));
    info.uasid = state_->local_jetty_uasid_;
    info.jetty_id = state_->local_jetty_id_;
    info.buffer_size = buffer_pool()->buffer_size();
    info.recv_buffer_cnt = conf_.recv_buffer_cnt;
    info.tp_type = static_cast<uint8_t>(conf_.tp_type);
    return info;
  }

  async_simple::coro::Lazy<std::error_code> write_handshake() {
    std::vector<uint8_t> seg_ctx;
    if (!buffer_pool()->export_seg_ctx(seg_ctx))
      co_return std::make_error_code(std::errc::io_error);
    auto info = make_local_info();
    info.seg_ctx_size = static_cast<uint32_t>(seg_ctx.size());

    std::array<char, kUrmaHandshakeHeaderSize> bytes{};
    std::copy(kUrmaHandshakePrefix.begin(), kUrmaHandshakePrefix.end(),
              bytes.begin());
    struct_pack::serialize_to(bytes.data() + kUrmaHandshakePrefix.size(),
                              kUrmaSocketInfoSize, info);
    const std::array<asio::const_buffer, 2> buffers{
        asio::buffer(bytes), asio::buffer(seg_ctx)};
    auto [ec, ignored] = co_await coro_io::async_write(state_->socket_, buffers);
    co_return ec;
  }

  async_simple::coro::Lazy<std::error_code> read_handshake(
      urma_socket_info& peer, std::vector<uint8_t>& seg_ctx,
      std::string_view magic = {}) {
    std::array<char, kUrmaHandshakeHeaderSize> bytes{};
    if (magic.size() >= bytes.size() ||
        (!magic.empty() && magic.front() != urma_md5_first_header))
      co_return std::make_error_code(std::errc::protocol_error);
    if (!magic.empty())
      std::memcpy(bytes.data(), magic.data(), magic.size());
    auto bytes_read = magic.size();
    if (bytes_read < kUrmaHandshakePrefix.size()) {
      auto [prefix_ec, ignored_prefix] = co_await coro_io::async_read(
          state_->socket_, asio::buffer(bytes.data() + bytes_read,
                                        kUrmaHandshakePrefix.size() - bytes_read));
      if (prefix_ec)
        co_return prefix_ec;
      bytes_read = kUrmaHandshakePrefix.size();
    }
    if (!std::equal(kUrmaHandshakePrefix.begin(), kUrmaHandshakePrefix.end(),
                    bytes.begin())) {
      ELOG_WARN << "Invalid URMA handshake magic or protocol version";
      co_return std::make_error_code(std::errc::protocol_error);
    }
    auto [header_ec, ignored_header] = co_await coro_io::async_read(
        state_->socket_,
        asio::buffer(bytes.data() + bytes_read, bytes.size() - bytes_read));
    if (header_ec)
      co_return header_ec;
    const auto header = std::span{bytes}.subspan(kUrmaHandshakePrefix.size());
    if (struct_pack::deserialize_to(peer, header))
      co_return std::make_error_code(std::errc::protocol_error);
    if (peer.seg_ctx_size < sizeof(urma_seg_t) ||
        peer.seg_ctx_size > detail::kMaxUrmaSegCtxSize) {
      ELOG_WARN << "Invalid URMA Segment Context size: " << peer.seg_ctx_size
                << ", peer_eid=" << eid_to_address(peer.eid).to_string();
      co_return std::make_error_code(std::errc::protocol_error);
    }
    try {
      seg_ctx.resize(peer.seg_ctx_size);
    } catch (const std::bad_alloc&) {
      co_return std::make_error_code(std::errc::not_enough_memory);
    }
    auto [payload_ec, ignored_payload] =
        co_await coro_io::async_read(state_->socket_, asio::buffer(seg_ctx));
    co_return payload_ec;
  }

  std::error_code import_peer(const urma_socket_info& peer,
                              const std::vector<uint8_t>& seg_ctx) {
    // The handshake may resume after close(), when the local jetty is already
    // draining or deleted (the bonding import below needs it).
    if (state_->has_close_ || !state_->jetty_)
      return std::make_error_code(std::errc::not_connected);
    urma_rjetty_t remote{};
    std::memcpy(remote.jetty_id.eid.raw, peer.eid, sizeof(peer.eid));
    remote.jetty_id.uasid = peer.uasid;
    remote.jetty_id.id = peer.jetty_id;
    remote.trans_mode = URMA_TM_RM;
    remote.type = URMA_JETTY;
    if (peer.tp_type > static_cast<uint8_t>(URMA_UTP)) {
      ELOG_ERROR << "invalid remote URMA TP type: "
                 << static_cast<unsigned>(peer.tp_type);
      return std::make_error_code(std::errc::protocol_error);
    }
    remote.tp_type = static_cast<urma_tp_type_t>(peer.tp_type);

    // Import the peer's buffer pool segment BEFORE importing the jetty.
    // The URMA perftest reference implementation calls urma_import_seg
    // before urma_import_jetty/urma_import_jetty_ex.  Without this step,
    // the kernel may not establish the transport path (TP) routing for
    // the remote EID, causing the first SEND to be immediately rejected
    // by hardware with URMA_CR_RNR_RETRY_CNT_EXC_ERR (status=10).
    urma_token_t seg_token{};
    seg_token.token = kUrmaTokenValue;
    urma_import_seg_flag_t seg_flag{};
    seg_flag.bs.cacheable = URMA_NON_CACHEABLE;
    seg_flag.bs.access =
        URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    seg_flag.bs.mapping = URMA_SEG_NOMAP;
    static_assert(alignof(urma_seg_t) <= alignof(std::max_align_t));
    detail::urma_seg_ctx_ptr context(
        static_cast<urma_seg_t*>(std::malloc(seg_ctx.size())), &std::free);
    if (!context) {
      ELOG_ERROR << "Cannot allocate URMA Segment Context: size="
                 << seg_ctx.size()
                 << ", peer_eid=" << eid_to_address(peer.eid).to_string();
      return std::make_error_code(std::errc::not_enough_memory);
    }
    // The SDK owns the format of the provider-specific Context bytes.
    std::memcpy(context.get(), seg_ctx.data(), seg_ctx.size());
    errno = 0;
    auto* imported_seg = urma_import_seg(
        state_->device_->context(), context.get(), &seg_token, 0, seg_flag);
    const int import_seg_errno = errno;

    if (!imported_seg) {
      context.reset();
      state_->remote_seg_.reset();
      state_->remote_seg_ctx_.reset();
      ELOG_WARN << "urma_import_seg failed: errno=" << import_seg_errno
                << ", error="
                << (import_seg_errno != 0 ? std::strerror(import_seg_errno)
                                          : "errno not set")
                << ", peer_eid=" << eid_to_address(peer.eid).to_string()
                << ", context_size=" << seg_ctx.size()
                << ", continuing with urma_import_jetty";
    }
    else {
      // Unimport any previous segment before replacing its Context.
      state_->remote_seg_.reset(imported_seg);
      state_->remote_seg_ctx_ = std::move(context);
      ELOG_INFO << "urma_import_seg succeeded for peer EID="
                << eid_to_address(peer.eid).to_string()
                << ", context_size=" << seg_ctx.size();
    }

    urma_token_t token{};
    token.token = kUrmaTokenValue;
    errno = 0;
    state_->remote_jetty_.reset(
        urma_import_jetty(state_->device_->context(), &remote, &token));
    // If plain import fails on a bonding device, retry with the bonding
    // extension (has_drv_ext=1 + local jetty).
    if (!state_->remote_jetty_ &&
        state_->device_->name().compare(0, 7, "bonding") == 0 &&
        remote.trans_mode == URMA_TM_RM) {
      ELOG_WARN << "plain urma_import_jetty failed: errno=" << errno
                << ", retrying with bonding extension";
      bondp_rjetty_t bondp_rjetty{};
      bondp_rjetty.base = remote;
      bondp_rjetty.base.flag.bs.has_drv_ext = 1;
      bondp_rjetty.jetty = state_->jetty_.get();
      errno = 0;
      state_->remote_jetty_.reset(urma_import_jetty(
          state_->device_->context(), &bondp_rjetty.base, &token));
    }
    if (!state_->remote_jetty_) {
      auto error = errno != 0
                       ? std::error_code(errno, std::generic_category())
                       : std::make_error_code(std::errc::connection_refused);
      ELOG_ERROR << "urma_import_jetty failed: " << error.message()
                 << ", errno=" << errno
                 << ", remote_eid=" << eid_to_address(peer.eid).to_string()
                 << ", remote_uasid=" << peer.uasid
                 << ", remote_jetty_id=" << peer.jetty_id
                 << ", trans_mode=" << remote.trans_mode
                 << ", tp_type=" << remote.tp_type;
      return error;
    }
    remote_jetty_id_ = peer.jetty_id;
    buffer_size_ =
        std::min<uint32_t>(peer.buffer_size, buffer_pool()->buffer_size());
    const auto remote_recv_capacity =
        std::max<std::size_t>(peer.recv_buffer_cnt, 1);
    send_window_size_ = std::min<std::size_t>(
        conf_.send_buffer_cnt,
        remote_recv_capacity > 1 ? remote_recv_capacity - 1 : 1);
    ELOG_INFO << "URMA peer imported: remote_recv_buffer_cnt="
              << peer.recv_buffer_cnt
              << ", local_send_buffer_cnt=" << conf_.send_buffer_cnt
              << ", effective_send_window=" << send_window_size_;
    remote_address_ = eid_to_address(peer.eid);
    return {};
  }

  async_simple::coro::Lazy<std::error_code> connect_impl() {
    auto handshake_begin = coro_io::urma_benchmark_profile::enabled()
                               ? coro_io::urma_benchmark_profile::now_ns()
                               : 0;
    auto ec = state_->fill_recv_queue();
    if (ec)
      co_return ec;
    ec = co_await write_handshake();
    if (ec)
      co_return ec;
    urma_socket_info peer{};
    std::vector<uint8_t> seg_ctx;
    ec = co_await read_handshake(peer, seg_ctx);
    if (ec)
      co_return ec;
    ec = import_peer(peer, seg_ctx);
    if (ec)
      co_return ec;
    record_handshake_endpoints();
    finish_handshake_socket();
    coro_io::urma_benchmark_profile::record_since_with_size(
        coro_io::urma_benchmark_profile::stage::client_connect_handshake,
        handshake_begin, 0);
    state_->start_completion_watch();
    co_return std::error_code{};
  }

  void record_handshake_endpoints() {
    std::error_code remote_ec;
    auto remote_ep = state_->socket_.remote_endpoint(remote_ec);
    if (!remote_ec) {
      handshake_remote_address_ = remote_ep.address();
      handshake_remote_port_ = remote_ep.port();
    }
    std::error_code local_ec;
    auto local_ep = state_->socket_.local_endpoint(local_ec);
    if (!local_ec) {
      handshake_local_address_ = local_ep.address();
      handshake_local_port_ = local_ep.port();
    }
    ELOG_INFO << "URMA handshake TCP endpoint: remote="
              << handshake_remote_address_.to_string() << ":"
              << handshake_remote_port_
              << ", local=" << handshake_local_address_.to_string() << ":"
              << handshake_local_port_
              << ", remote_jetty_id=" << remote_jetty_id_
              << ", local_jetty_id=" << state_->local_jetty_id_;
  }

  void release_recv_buffer() {
    // return_buffer() clears its argument, and urma_buffer_t is a POD, so pass
    // the member by reference instead of moving a copy: a std::move would leave
    // the address behind and release_resources() would return it twice.
    if (!state_->recv_buffer_)
      return;
    state_->buffer_pool_->return_buffer(state_->recv_buffer_);
  }

  void finish_handshake_socket() {
    if (conf_.tcp_liveness)
      state_->start_tcp_liveness();
    else
      close_handshake_socket();
  }

  void close_handshake_socket() {
    std::error_code ignored;
    state_->socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
    state_->socket_.close(ignored);
  }

  static asio::ip::address eid_to_address(const uint8_t* eid) {
    asio::ip::address_v6::bytes_type bytes{};
    std::memcpy(bytes.data(), eid, bytes.size());
    return asio::ip::address_v6(bytes);
  }

  ExecutorWrapper<>* executor_;
  config_t conf_;
  std::shared_ptr<detail::urma_socket_shared_state_t> state_;
  asio::ip::address remote_address_;
  asio::ip::address handshake_remote_address_;
  asio::ip::address handshake_local_address_;
  uint32_t remote_jetty_id_ = 0;
  uint32_t handshake_remote_port_ = 0;
  uint32_t handshake_local_port_ = 0;
  uint32_t buffer_size_ = 0;
  std::size_t send_window_size_ = 1;
  std::string_view remain_data_;
};

template <typename EndPointSeq>
inline async_simple::coro::Lazy<std::error_code> async_connect(
    urma_socket_t& socket, const EndPointSeq& endpoint) noexcept {
  return socket.connect(endpoint);
}

inline async_simple::coro::Lazy<std::error_code> async_connect(
    urma_socket_t& socket, const std::string& host,
    const std::string& port) noexcept {
  return socket.connect(host, port);
}

}  // namespace coro_io
