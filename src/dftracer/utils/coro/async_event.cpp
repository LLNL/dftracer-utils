// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/detail/wake_batch.h>
#include <dftracer/utils/coro/executor.h>

namespace dftracer::utils::coro {

AsyncEvent::WaitAwaitable::~WaitAwaitable() {
    if (park_) executor_->unpark(park_);
    if (!queued_) return;
    std::lock_guard<std::mutex> lock(event_.mutex_);
    event_.remove_locked(this);
}

bool AsyncEvent::WaitAwaitable::suspend(std::coroutine_handle<> h,
                                        Executor* executor) {
    std::lock_guard<std::mutex> lock(event_.mutex_);
    if (event_.is_set()) return false;
    handle_ = h;
    executor_ = executor;
    detail::fifo_push<&WaitAwaitable::next_>(event_.head_, event_.tail_, this);
    queued_ = true;
    if (executor_) park_ = executor_->park(this, &cancel_thunk);
    return true;
}

void AsyncEvent::WaitAwaitable::await_resume() {
    if (park_) {
        executor_->unpark(park_);
        park_ = nullptr;
    }
    queued_ = false;
    if (cancelled_) detail::cancelled_unstoppable("event wait");
}

bool AsyncEvent::WaitAwaitable::cancel_thunk(void* self) noexcept {
    auto* waiter = static_cast<WaitAwaitable*>(self);
    {
        std::unique_lock<std::mutex> lock(waiter->event_.mutex_,
                                          std::try_to_lock);
        if (!lock) return true;
        if (!waiter->event_.remove_locked(waiter)) return false;
        waiter->cancelled_ = true;
    }
    detail::stop_or_resume(waiter->executor_, waiter->park_, waiter->handle_);
    return false;
}

void AsyncEvent::set() {
    detail::WakeBatch wakes;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        set_.store(true, std::memory_order_release);
        for (WaitAwaitable* waiter = head_; waiter;) {
            WaitAwaitable* next = waiter->next_;
            wakes.add(waiter->handle_, waiter->executor_);
            waiter->next_ = nullptr;
            waiter = next;
        }
        head_ = nullptr;
        tail_ = nullptr;
    }
    wakes.post();
}

void AsyncEvent::reset() noexcept {
    std::lock_guard<std::mutex> lock(mutex_);
    set_.store(false, std::memory_order_release);
}

bool AsyncEvent::remove_locked(WaitAwaitable* waiter) noexcept {
    return detail::fifo_remove<&WaitAwaitable::next_>(head_, tail_, waiter);
}

}  // namespace dftracer::utils::coro
