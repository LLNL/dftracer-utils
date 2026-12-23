// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CORO_RESERVE_ASYNC_H
#define DFTRACER_UTILS_CORO_RESERVE_ASYNC_H

#include <dftracer/utils/coro/detail/parked.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <memory>
#include <utility>

namespace dftracer::utils::coro {

namespace detail {

// Lives off the frame as the node's resume context. `self` keeps it alive while
// a grant may still call on_grant, and only the party that moves the node out
// of Waiting resets it. The timers hold it weakly. Resume is noexcept, so an
// enqueue that fails for lack of memory terminates.
struct ReserveWaitState {
    dstd::SharedPtr<ReserveWaitState> self;
    std::coroutine_handle<> handle;
    Executor* executor = nullptr;
    TimerService* timers = nullptr;
    memory::detail::ReserveWait* node = nullptr;
    std::atomic<TimerService::TimerId> timer{0};
    // Set once the node is listed. Before that, a shutdown cancel is skipped
    // and the next round finds the waiter.
    std::atomic<bool> listed{false};
    // Set when shutdown, not a deadline, ended the wait.
    std::atomic<bool> cancelled{false};
    // The repeating look at a wait for cap room. Written before the node is
    // listed, then only by the party that moves the node out of Waiting.
    TimerService::TimerId retry = TimerService::NO_TIMER;

    ReserveWaitState(std::coroutine_handle<> h, Executor* exec) noexcept
        : handle(h), executor(exec) {}
    ReserveWaitState(const ReserveWaitState&) = delete;
    ReserveWaitState& operator=(const ReserveWaitState&) = delete;
    ~ReserveWaitState() {
        if (node != nullptr) node->drop();
    }

    // Before the frame is posted, which can end the timers' owner.
    void end_retry() noexcept {
        const TimerService::TimerId id =
            std::exchange(retry, TimerService::NO_TIMER);
        if (id != TimerService::NO_TIMER) timers->cancel_timeout(id);
    }

    // Runs inside the grant pass.
    static void on_grant(void* context) noexcept {
        auto* state = static_cast<ReserveWaitState*>(context);
        dstd::SharedPtr<ReserveWaitState> keep = std::move(state->self);
        state->end_retry();
        state->executor->post(state->handle);
    }

    void on_timeout() {
        if (!node->cancel()) return;
        dstd::SharedPtr<ReserveWaitState> keep = std::move(self);
        end_retry();
        executor->post(handle);
    }

    void on_cancel() {
        if (!node->cancel()) return;
        cancelled.store(true, std::memory_order_release);
        dstd::SharedPtr<ReserveWaitState> keep = std::move(self);
        end_retry();
        executor->post(handle);
    }

    void cancel_timer() {
        TimerService::TimerId id = timer.exchange(0, std::memory_order_acq_rel);
        if (id != 0) timers->cancel_timeout(id);
    }

    // Backing that goes back to the hard cap wakes no one, so each wait looks
    // for cap room from time to time.
    static memory::Status start_retry(
        const dstd::SharedPtr<ReserveWaitState>& state) noexcept;
};

// The callback of the repeating look, inline in its timer block.
struct CapRetry {
    dstd::WeakPtr<ReserveWaitState> wait;
    std::chrono::milliseconds delay{
        memory::detail::constants::CAP_RETRY_MIN_MS};

    dstd::Optional<std::chrono::nanoseconds> operator()() {
        const dstd::SharedPtr<ReserveWaitState> state = wait.lock();
        if (!state ||
            state->node->state() != memory::detail::WaitState::Waiting)
            return dstd::nullopt;
        memory::detail::retry_cap_wait();
        delay = std::min(delay * 2,
                         std::chrono::milliseconds(
                             memory::detail::constants::CAP_RETRY_MAX_MS));
        return delay;
    }
};
static_assert(sizeof(CapRetry) <= TimerService::RepeatingCallback::BUFFER_SIZE);

// Starts the look on the timers of the wait's executor. Not Ok when nothing
// would run it: the refusal of its memory, Cancelled when the executor shuts
// down, else OverBudget. An executor with no timers never waits, as no other
// timer is sure to last as long as it.
inline memory::Status ReserveWaitState::start_retry(
    const dstd::SharedPtr<ReserveWaitState>& state) noexcept {
    TimerService* found = state->executor->timers();
    if (found == nullptr) return memory::Status::OverBudget;
    const auto id = found->try_register_repeating(
        std::chrono::milliseconds(memory::detail::constants::CAP_RETRY_MIN_MS),
        CapRetry{state});
    if (!id) return id.error();
    if (*id == TimerService::NO_TIMER || !found->running()) {
        if (*id != TimerService::NO_TIMER) found->cancel_timeout(*id);
        const auto stopping = state->executor->shutdown_token();
        return stopping && stopping->load(std::memory_order_acquire)
                   ? memory::Status::Cancelled
                   : memory::Status::OverBudget;
    }
    state->timers = found;
    state->retry = *id;
    return memory::Status::Ok;
}

// The one block of a wait state and its shared count, with room for any
// standard library's count.
inline constexpr std::size_t WAIT_STATE_BLOCK =
    sizeof(ReserveWaitState) + 8 * sizeof(void*);

// Hands allocate_shared a block mapped fallibly before it asks, so a refused
// block is a status of the wait and never ends the process.
template <class T>
struct PreparedAllocator {
    using value_type = T;

    explicit PreparedAllocator(void** prepared) noexcept : block(prepared) {}
    template <class U>
    PreparedAllocator(const PreparedAllocator<U>& other) noexcept
        : block(other.block) {}

    T* allocate(std::size_t n) {
        void* p = *block;
        if (p == nullptr || n > WAIT_STATE_BLOCK / sizeof(T) ||
            alignof(T) > alignof(std::max_align_t)) {
            memory::detail::abort_with(
                "dftracer-utils coro: the wait state does not fit its block\n");
        }
        *block = nullptr;
        return static_cast<T*>(p);
    }
    void deallocate(T* p, std::size_t) noexcept {
        memory::detail::deallocate(p, WAIT_STATE_BLOCK);
    }
    template <class U>
    bool operator==(const PreparedAllocator<U>&) const noexcept {
        return true;
    }

    // Read only by allocate(), inside allocate_shared.
    void** block;
};

}  // namespace detail

/**
 * @brief The awaitable of reserve_async(). Await it once.
 * Yields the reservation, or the status when there is none: Cancelled at
 * executor shutdown, OverBudget when the request can never fit, the deadline
 * passed or the executor runs no timers, OverCap when it is past the whole hard
 * cap (at once with no wait, or once a lower cap is set while it waits), the
 * cap refused the memory of its wait or the cap stayed full for CAP_STALL_MS
 * with no reservation open or given back, else the Pool::reserve status when
 * the call did not wait.
 */
class ReserveAsync {
   public:
    using Clock = std::chrono::steady_clock;
    using Result = dstd::Expected<memory::Reservation, memory::Status>;

    ReserveAsync(memory::Pool& pool, std::size_t bytes,
                 Clock::time_point deadline) noexcept
        : pool_(&pool), bytes_(bytes), deadline_(deadline) {}
    ReserveAsync(ReserveAsync&&) noexcept = default;
    ReserveAsync& operator=(ReserveAsync&&) = delete;
    ReserveAsync(const ReserveAsync&) = delete;
    ReserveAsync& operator=(const ReserveAsync&) = delete;

    // A frame destroyed while it waits cancels its node here, so no grant
    // and no timer resumes it later. One destroyed after a grant or a timeout
    // already won is resumed anyway, as with any awaitable.
    // The unpark comes last: after it a shutdown can end the timers' owner.
    ~ReserveAsync() {
        if (state_) {
            if (state_->node->cancel()) {
                state_->end_retry();
                state_->self.reset();
            }
            state_->cancel_timer();
        }
        if (park_) park_executor_->unpark(park_);
    }

    bool await_ready() noexcept {
        reserved_ = memory::detail::PoolAccess::reserve(*pool_, bytes_);
        if (reserved_) return true;
        // Pool::reserve says OverCap only for a request past the whole cap,
        // under the cap it read: that ends before anything is allocated for
        // its wait. A cap refusal a release can end is Pending and waits.
        if (reserved_.status() == memory::Status::OverCap) return true;
        Executor* exec = Executor::current();
        return exec == nullptr || !exec->runs_remote_wakeups() ||
               dstd::steady_now() >= deadline_;
    }

    bool await_suspend(std::coroutine_handle<> h) {
        Executor* exec = Executor::current();
        const Clock::time_point deadline = deadline_;
        // On the general pool: a timer can keep it past the task's pool.
        // Every block of the wait is fallible, so a cap set since
        // await_ready() refuses the wait with the status of the allocation
        // it refused.
        memory::Status refusal = memory::Status::Ok;
        void* block = memory::detail::try_allocate_at(
            detail::WAIT_STATE_BLOCK, alignof(std::max_align_t),
            memory::detail::Manager::get().general(), nullptr, refusal);
        if (block == nullptr) {
            setup_ = refusal;
            return false;
        }
        auto state = std::allocate_shared<detail::ReserveWaitState>(
            detail::PreparedAllocator<detail::ReserveWaitState>(&block), h,
            exec);
        state->node = memory::detail::ReserveWait::create(
            *pool_, bytes_, &detail::ReserveWaitState::on_grant, state.get(),
            &refusal);
        if (state->node == nullptr) {
            setup_ = refusal;
            return false;
        }
        // Before the node is listed, so no listed wait goes without its look.
        refusal = detail::ReserveWaitState::start_retry(state);
        if (refusal != memory::Status::Ok) {
            setup_ = refusal;
            return false;
        }
        state_ = state;
        state->self = state;
        park_executor_ = exec;
        if (exec)
            park_ =
                exec->park(this, &detail::cancel_parked_thunk<ReserveAsync>);
        // From the push on, a grant may resume the frame on another thread,
        // so only the local `state` is touched below.
        memory::Status pushed = state->node->push();
        if (pushed != memory::Status::Pending) {
            state->end_retry();
            state->self.reset();
            if (park_) exec->unpark(park_);
            park_ = nullptr;
            return false;
        }
        state->listed.store(true, std::memory_order_release);
        if (deadline == Clock::time_point::max()) return true;
        dstd::WeakPtr<detail::ReserveWaitState> weak = state;
        auto id = state->timers->try_register_timeout(
            deadline - dstd::steady_now(), [weak] {
                if (auto s = weak.lock()) s->on_timeout();
            });
        if (!id) {
            // Listed: a grant or a shutdown that moved the node first resumes
            // the frame, and then the wait is theirs.
            if (!state->node->cancel()) return true;
            state->end_retry();
            state->self.reset();
            setup_ = id.error();
            if (park_) exec->unpark(park_);
            park_ = nullptr;
            return false;
        }
        state->timer.store(*id, std::memory_order_release);
        if (state->node->state() != memory::detail::WaitState::Waiting) {
            state->cancel_timer();
        }
        return true;
    }

    bool cancel_parked() noexcept {
        // Registered, and await_suspend() lists the wait next or leaves.
        if (!state_->listed.load(std::memory_order_acquire)) return true;
        state_->on_cancel();
        return false;
    }

    Result await_resume() {
        // Off its timers first: the unpark can end the timers' owner.
        if (state_) state_->cancel_timer();
        if (park_) {
            park_executor_->unpark(park_);
            park_ = nullptr;
        }
        if (reserved_) return std::move(reserved_);
        if (setup_ != memory::Status::Ok) return dstd::Unexpected(setup_);
        if (!state_) return dstd::Unexpected(reserved_.status());
        memory::Reservation granted = state_->node->take();
        if (granted) return granted;
        if (granted.status() == memory::Status::OverCap)
            return dstd::Unexpected(memory::Status::OverCap);
        return dstd::Unexpected(
            state_->cancelled.load(std::memory_order_acquire)
                ? memory::Status::Cancelled
                : memory::Status::OverBudget);
    }

   private:
    dstd::SharedPtr<detail::ReserveWaitState> state_;
    Executor* park_executor_ = nullptr;
    detail::ParkNode* park_ = nullptr;
    memory::Pool* pool_;
    std::size_t bytes_;
    Clock::time_point deadline_;
    memory::Reservation reserved_;
    // Not Ok when the memory of the wait was refused in await_suspend().
    memory::Status setup_ = memory::Status::Ok;
};

/**
 * Reserves @p bytes in @p pool, waiting for a release until @p deadline
 * (Clock::time_point::max() means none). Resumes on its executor, never inline
 * on the releasing thread. Does not wait off an executor or past the deadline.
 * The pool must stay open until the reservation is released.
 */
inline ReserveAsync reserve_async(memory::Pool& pool, std::size_t bytes,
                                  ReserveAsync::Clock::time_point deadline) {
    return ReserveAsync(pool, bytes, deadline);
}

}  // namespace dftracer::utils::coro

#endif  // DFTRACER_UTILS_CORO_RESERVE_ASYNC_H
