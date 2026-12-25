// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <new>
#include <utility>

namespace dftracer::utils::coro {

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace {
std::atomic<TimerService::ProbeHook> g_probe{nullptr};
}  // namespace

void TimerService::at_probe(Probe point) noexcept {
    if (ProbeHook hook = g_probe.load(std::memory_order_acquire)) hook(point);
}

void TimerService::set_probe(ProbeHook hook) noexcept {
    g_probe.store(hook, std::memory_order_release);
}
#define DFTRACER_UTILS_TIMER_PROBE(point) at_probe(Probe::point)
#else
#define DFTRACER_UTILS_TIMER_PROBE(point) static_cast<void>(0)
#endif

namespace {

// The service whose loop this thread runs, and the fork count at its start: in
// the child of a fork the loop made, the mark names no service.
struct LoopMark {
    const TimerService* service = nullptr;
    std::uint32_t forks = 0;
};
thread_local LoopMark t_loop;

}  // namespace

bool TimerService::on_loop() const noexcept {
    return t_loop.service == this &&
           t_loop.forks == memory::detail::fork_count();
}

TimerService::Timer::Timer(TimerId timer_id, TimePoint when, Callback&& fn,
                           bool again) noexcept
    : id(timer_id), expiry(when), callback(std::move(fn)), repeats(again) {}

TimerService::RepeatingTimer::RepeatingTimer(TimerId timer_id, TimePoint when,
                                             RepeatingCallback&& fn) noexcept
    : Timer(timer_id, when, Callback{}, true), next_delay(std::move(fn)) {}

TimerService::~TimerService() { stop(); }

dstd::Result<void> TimerService::start() {
    if (started_.load(std::memory_order_acquire)) return {};
    // The thread runs, and a wait here would hold up a stop that joins it.
    if (on_loop()) return {};
    if (retired_.load(std::memory_order_acquire)) return {};
    DFTRACER_UTILS_TIMER_PROBE(Checked);
    StartWait wait;
    bool waits = false;
    {
        std::lock_guard<std::mutex> lock(outcome_mutex_);
        waits = attempting_;
        if (waits) {
            wait.next = start_waits_;
            start_waits_ = &wait;
        }
        attempting_ = true;
    }
    if (waits) {
        DFTRACER_UTILS_TIMER_PROBE(Waiting);
        std::unique_lock<std::mutex> lock(outcome_mutex_);
        outcome_cv_.wait(lock, [&wait] { return wait.done; });
        return std::move(wait.outcome);
    }
    // The attempt holds the start lock until its waiters have its outcome,
    // so a stop never lands between the two and no later start joins it.
    std::lock_guard<std::mutex> start_lock(start_mutex_);
    dstd::Result<void> outcome = attempt_start();
    DFTRACER_UTILS_TIMER_PROBE(Attempted);
    end_attempt(outcome);
    return outcome;
}

dstd::Result<void> TimerService::attempt_start() {
    // A retire or a start that ran before this attempt keeps its state.
    if (retired_.load(std::memory_order_acquire)) return {};
    if (started_.load(std::memory_order_relaxed)) return {};
    bool was_stopped = false;
    {
        std::lock_guard<std::mutex> lock(wake_mutex_);
        was_stopped = stopped_;
        stopped_ = false;
        running_.store(true, std::memory_order_release);
    }
    DFTRACER_UTILS_TIMER_PROBE(Starting);
    // The thread's block can outlive the pool of the first caller.
    memory::detail::Scope general{memory::detail::Manager::get().general(),
                                  nullptr};
    auto thread = dstd::Thread::try_start([this]() { timer_loop(); });
    if (!thread) {
        {
            std::lock_guard<std::mutex> lock(wake_mutex_);
            stopped_ = was_stopped;
            running_.store(false, std::memory_order_release);
        }
        return dstd::Unexpected(thread.error());
    }
    timer_thread_ = std::move(*thread);
    DFTRACER_UTILS_TIMER_PROBE(Threaded);
    std::lock_guard<std::mutex> lock(wake_mutex_);
    started_.store(true, std::memory_order_release);
    return {};
}

void TimerService::end_attempt(const dstd::Result<void>& outcome) noexcept {
    std::lock_guard<std::mutex> lock(outcome_mutex_);
    attempting_ = false;
    for (StartWait* wait = start_waits_; wait != nullptr;) {
        StartWait* next = wait->next;
        wait->outcome = outcome;
        wait->done = true;
        wait = next;
    }
    start_waits_ = nullptr;
    // Under the lock, so no waiter returns before the wake is sent.
    outcome_cv_.notify_all();
}

void TimerService::stop() {
    std::unique_lock<std::mutex> start_lock(start_mutex_, std::try_to_lock);
    if (!start_lock.owns_lock()) {
        DFTRACER_UTILS_TIMER_PROBE(StopWaits);
        start_lock.lock();
    }
    {
        std::lock_guard<std::mutex> lock(wake_mutex_);
        started_.store(false, std::memory_order_release);
        stopped_ = true;
        running_.store(false, std::memory_order_release);
    }
    wake_cv_.notify_all();

    if (timer_thread_.joinable()) timer_thread_.join();

    // Timers left over would never fire, and their memory is counted.
    free_all();
}

void TimerService::retire() {
    retired_.store(true, std::memory_order_release);
    stop();
}

// Built over the old members, which a dead thread can have locked. The ids go
// on, so an id from before the fork names no new timeout.
void TimerService::renew_after_fork() noexcept {
    const bool retired = retired_.load(std::memory_order_relaxed);
    const TimerId next = next_id_.load(std::memory_order_relaxed);
    auto* renewed = new (static_cast<void*>(this)) TimerService();
    renewed->retired_.store(retired, std::memory_order_relaxed);
    renewed->next_id_.store(next, std::memory_order_relaxed);
}

TimerService::TimerId TimerService::register_at(TimePoint expiry,
                                                Callback&& callback) {
    // Nothing would fire it, so the caller waits without a timeout.
    if (retired_.load(std::memory_order_acquire)) return NO_TIMER;
    // On the general pool: the timer keeps it past the caller's pool.
    void* raw =
        memory::detail::allocate(sizeof(Timer), alignof(Timer),
                                 memory::detail::Manager::get().general());
    return add(new (raw) Timer(take_id(), expiry, std::move(callback)));
}

namespace {

// Gives `add` a block for one T from the general pool and returns its id, or
// why the block was refused. NO_TIMER once `retired`.
template <class T, class Add>
dstd::Expected<TimerService::TimerId, memory::Status> add_in_block(
    const std::atomic<bool>& retired, const Add& add) noexcept {
    if (retired.load(std::memory_order_acquire)) return TimerService::NO_TIMER;
    memory::Status refusal = memory::Status::Ok;
    void* raw = memory::detail::try_allocate_at(
        sizeof(T), alignof(T), memory::detail::Manager::get().general(),
        nullptr, refusal);
    if (raw == nullptr) return dstd::Unexpected(refusal);
    return add(raw);
}

}  // namespace

dstd::Expected<TimerService::TimerId, memory::Status>
TimerService::try_register_at(TimePoint expiry, Callback&& callback) noexcept {
    return add_in_block<Timer>(retired_, [&](void* raw) {
        return add(new (raw) Timer(take_id(), expiry, std::move(callback)));
    });
}

dstd::Expected<TimerService::TimerId, memory::Status>
TimerService::try_register_repeating_at(TimePoint expiry,
                                        RepeatingCallback&& callback) noexcept {
    if (!started_.load(std::memory_order_acquire)) return NO_TIMER;
    return add_in_block<RepeatingTimer>(retired_, [&](void* raw) {
        return add(new (raw)
                       RepeatingTimer(take_id(), expiry, std::move(callback)));
    });
}

void TimerService::cancel_timeout(TimerId id) {
    {
        std::lock_guard<std::mutex> lock(tokens_mutex_);
        for (Timer* t = buckets_[id % BUCKETS]; t != nullptr;
             t = t->bucket_next) {
            if (t->id == id) {
                t->cancelled.store(true, std::memory_order_release);
                break;
            }
        }
    }
    wake_cv_.notify_one();
}

// Both links go in under wake_mutex_, which stop() holds when it marks the
// service stopped, so a stop either frees the timer through both or refuses it.
TimerService::TimerId TimerService::add(Timer* timer) noexcept {
    const TimerId id = timer->id;
    DFTRACER_UTILS_TIMER_PROBE(Adding);
    {
        std::lock_guard<std::mutex> wake(wake_mutex_);
        if (!stopped_ &&
            (!timer->repeats || started_.load(std::memory_order_relaxed))) {
            {
                std::lock_guard<std::mutex> tokens(tokens_mutex_);
                Timer*& head = buckets_[id % BUCKETS];
                timer->bucket_next = head;
                head = timer;
            }
            timer->pending_next = pending_;
            pending_ = timer;
            has_new_timers_.store(true, std::memory_order_release);
            timer = nullptr;
        }
    }
    if (timer != nullptr) {
        destroy(timer);
        return NO_TIMER;
    }
    wake_cv_.notify_one();
    return id;
}

void TimerService::destroy(Timer* timer) noexcept {
    if (timer->repeats) {
        auto* repeating = static_cast<RepeatingTimer*>(timer);
        repeating->~RepeatingTimer();
        memory::detail::deallocate(repeating, sizeof(RepeatingTimer));
        return;
    }
    timer->~Timer();
    memory::detail::deallocate(timer, sizeof(Timer));
}

// With the timer thread stopped: every timer is still in its bucket. A
// callback goes with no lock held, as what it owns can cancel a timeout.
void TimerService::free_all() noexcept {
    {
        std::lock_guard<std::mutex> lock(wake_mutex_);
        pending_ = nullptr;
        has_new_timers_.store(false, std::memory_order_relaxed);
    }
    heap_ = nullptr;
    for (Timer*& head : buckets_) {
        Timer* left = nullptr;
        {
            std::lock_guard<std::mutex> lock(tokens_mutex_);
            left = std::exchange(head, nullptr);
        }
        while (Timer* t = left) {
            left = t->bucket_next;
            destroy(t);
        }
    }
}

// True when a cancel_timeout() came first. The timer leaves its bucket, so a
// later cancel finds nothing.
bool TimerService::unlink_cancelled(Timer* timer) noexcept {
    std::lock_guard<std::mutex> lock(tokens_mutex_);
    unlink(timer);
    return timer->cancelled.load(std::memory_order_acquire);
}

// Under tokens_mutex_.
void TimerService::unlink(Timer* timer) noexcept {
    Timer** link = &buckets_[timer->id % BUCKETS];
    while (*link != timer) link = &(*link)->bucket_next;
    *link = timer->bucket_next;
}

TimerService::Timer* TimerService::meld(Timer* a, Timer* b) noexcept {
    if (a == nullptr) return b;
    if (b == nullptr) return a;
    if (b->expiry < a->expiry) std::swap(a, b);
    b->sibling = a->child;
    a->child = b;
    return a;
}

// The heap without its root: its children paired left to right, then melded
// right to left.
TimerService::Timer* TimerService::pop_root(Timer* root) noexcept {
    Timer* pairs = nullptr;
    Timer* c = root->child;
    root->child = nullptr;
    while (c != nullptr) {
        Timer* a = c;
        Timer* b = a->sibling;
        c = b != nullptr ? b->sibling : nullptr;
        a->sibling = nullptr;
        if (b != nullptr) b->sibling = nullptr;
        Timer* m = meld(a, b);
        m->sibling = pairs;
        pairs = m;
    }
    Timer* out = nullptr;
    while (pairs != nullptr) {
        Timer* next = pairs->sibling;
        pairs->sibling = nullptr;
        out = meld(out, pairs);
        pairs = next;
    }
    return out;
}

// Whether the timer runs, or runs again, is settled under the lock of
// cancel_timeout(), so after a cancel no run begins. False takes it out of its
// bucket.
bool TimerService::keep_repeating(RepeatingTimer* timer, bool wanted) noexcept {
    std::lock_guard<std::mutex> lock(tokens_mutex_);
    if (wanted && !timer->cancelled.load(std::memory_order_relaxed) &&
        running_.load(std::memory_order_acquire))
        return true;
    unlink(timer);
    return false;
}

void TimerService::run_repeating(RepeatingTimer* timer) {
    if (keep_repeating(timer, true)) {
        const auto delay = timer->next_delay();
        // No bucket of a child that the callback forked holds the timer.
        if (on_loop() && keep_repeating(timer, delay.has_value())) {
            timer->expiry = dstd::steady_now() + *delay;
            heap_ = meld(heap_, timer);
            return;
        }
    }
    destroy(timer);
}

void TimerService::run(Timer* timer) {
    if (timer->repeats)
        return run_repeating(static_cast<RepeatingTimer*>(timer));
    if (!unlink_cancelled(timer) && timer->callback) timer->callback();
    destroy(timer);
}

void TimerService::timer_loop() {
    t_loop = {this, memory::detail::fork_count()};
    while (running_.load(std::memory_order_acquire)) {
        process_pending_timers();

        auto now = dstd::steady_now();

        if (heap_ == nullptr) {
            std::unique_lock<std::mutex> lock(wake_mutex_);
            wake_cv_.wait(lock, [this] {
                return !running_.load(std::memory_order_acquire) ||
                       has_new_timers_.load(std::memory_order_acquire);
            });
            continue;
        }

        Timer* next_timer = heap_;

        if (next_timer->expiry <= now) {
            heap_ = pop_root(next_timer);
            run(next_timer);
            // In a forked child the service has, or gets, a thread of its own.
            if (!on_loop()) return;
        } else {
            std::unique_lock<std::mutex> lock(wake_mutex_);
            wake_cv_.wait_until(lock, next_timer->expiry, [this] {
                return !running_.load(std::memory_order_acquire) ||
                       has_new_timers_.load(std::memory_order_acquire);
            });
        }
    }
}

void TimerService::process_pending_timers() {
    while (has_new_timers_.exchange(false, std::memory_order_acq_rel)) {
        Timer* batch = nullptr;
        {
            std::lock_guard<std::mutex> lock(wake_mutex_);
            batch = pending_;
            pending_ = nullptr;
        }
        while (batch != nullptr) {
            Timer* next = batch->pending_next;
            batch->pending_next = nullptr;
            heap_ = meld(heap_, batch);
            batch = next;
        }
    }
}

}  // namespace dftracer::utils::coro
