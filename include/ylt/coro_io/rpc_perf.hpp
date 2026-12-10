#pragma once

#if defined(YLT_ENABLE_URMA) && defined(YLT_RPC_PERF_PROVIDER) && \
    !defined(SPDIAG_DISABLE)
#define YLT_RPC_PERF_ENABLED 1
#include YLT_RPC_PERF_PROVIDER

#include <atomic>
#include <exception>
#include <memory>
#include <utility>

namespace ylt::rpc_perf {

// Only the synchronous route uses this scope. It never survives a co_await.
inline thread_local bool in_urma_handler = false;

class UrmaHandlerScope {
 public:
  explicit UrmaHandlerScope(bool urma) noexcept
      : previous_(std::exchange(in_urma_handler, urma)) {}
  ~UrmaHandlerScope() { in_urma_handler = previous_; }

 private:
  bool previous_;
};

struct Slot {
  Point point;
  std::atomic<bool> in_use{false};
};

// Handles move through the existing queues without moving the SDK object.
// Deferred replies can retain the diagnostic storage independently of a
// connection that the response callback observes through a weak pointer.
class SlotHandle {
 public:
  SlotHandle() = default;
  SlotHandle(SlotHandle&& other) noexcept
      : slot_(std::exchange(other.slot_, nullptr)),
        owner_(std::move(other.owner_)),
        exceptions_at_acquire_(other.exceptions_at_acquire_) {}
  SlotHandle& operator=(SlotHandle&& other) noexcept {
    release();
    slot_ = std::exchange(other.slot_, nullptr);
    owner_ = std::move(other.owner_);
    exceptions_at_acquire_ = other.exceptions_at_acquire_;
    return *this;
  }
  ~SlotHandle() { release(); }

  static SlotHandle acquire(auto& slots,
                            const std::shared_ptr<void>& owner = {}) noexcept {
    for (auto& slot : slots) {
      if (!slot.in_use.load(std::memory_order_relaxed) &&
          !slot.in_use.exchange(true, std::memory_order_acquire)) {
        return SlotHandle(&slot, owner);
      }
    }
    return {};
  }

  Point* get() const noexcept { return slot_ ? &slot_->point : nullptr; }

  void end(bool success) noexcept {
    if (slot_) {
      slot_->point.end(success);
      free_slot();
    }
  }

 private:
  explicit SlotHandle(Slot* slot, const std::shared_ptr<void>& owner) noexcept
      : slot_(slot), owner_(owner),
        exceptions_at_acquire_(std::uncaught_exceptions()) {}

  void release() noexcept {
    if (slot_) {
      if (std::uncaught_exceptions() > exceptions_at_acquire_) {
        slot_->point.end(false);
      } else {
        slot_->point.abandon();
      }
      free_slot();
    }
  }

  void free_slot() noexcept {
    slot_->in_use.store(false, std::memory_order_release);
    slot_ = nullptr;
    owner_.reset();
  }

  Slot* slot_ = nullptr;
  std::shared_ptr<void> owner_;
  int exceptions_at_acquire_ = 0;
};

}  // namespace ylt::rpc_perf
#endif
