// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CORO_TIMER_SERVICE_H
#define DFTRACER_UTILS_CORO_TIMER_SERVICE_H

#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/concurrent_queue.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <new>

namespace dftracer::utils::coro {

/**
 * @brief Runs each callback when it is due, on one thread of its own.
 *
 * A callback may call start() and process_timers(), register and cancel
 * timeouts and fork. It must not stop, retire or destroy its service, which
 * waits on this thread, and what it owns must not start it either. In the child
 * of a fork in either, this thread leaves the service after both.
 */
class TimerService {
   public:
    using Callback = dstd::Function<void()>;
    /// Runs again after the delay it returns, and never again after none.
    using RepeatingCallback =
        dstd::Function<dstd::Optional<std::chrono::nanoseconds>()>;
    using TimerId = std::uint64_t;
    using TimePoint = std::chrono::steady_clock::time_point;

    /// The id of a timeout that was not registered, so nothing fires it.
    static constexpr TimerId NO_TIMER = 0;

   private:
    // One block per timeout, from its registration until it fires or the
    // service stops; it holds every link the service keeps for it.
    struct Timer {
        TimerId id;
        TimePoint expiry;
        Callback callback;
        std::atomic<bool> cancelled{false};
        // It is a RepeatingTimer, and `callback` is empty.
        const bool repeats;
        // In buckets_, under tokens_mutex_.
        Timer* bucket_next = nullptr;
        // In pending_, under wake_mutex_.
        Timer* pending_next = nullptr;
        // In heap_, a pairing heap the timer thread owns.
        Timer* child = nullptr;
        Timer* sibling = nullptr;

        Timer(TimerId timer_id, TimePoint when, Callback&& fn,
              bool again = false) noexcept;
    };
    // Stays in its bucket while it runs, so a cancel finds it there, and goes
    // back into heap_ with no new block.
    struct RepeatingTimer : Timer {
        RepeatingCallback next_delay;

        RepeatingTimer(TimerId timer_id, TimePoint when,
                       RepeatingCallback&& fn) noexcept;
    };

    static constexpr std::size_t BUCKETS = 64;

    Timer* buckets_[BUCKETS] = {};     ///< Every live timer, by id.
    mutable std::mutex tokens_mutex_;  ///< Protects buckets_ and cancelled.
    Timer* pending_ = nullptr;
    Timer* heap_ = nullptr;
    dstd::Thread timer_thread_;
    std::mutex wake_mutex_;
    std::condition_variable wake_cv_;
    std::atomic<bool> running_{false};
    // Set by stop() and cleared by a start, both under wake_mutex_. A timer
    // added while it is set is refused.
    bool stopped_ = false;
    // Set while there is a thread. Changed under start_mutex_ and wake_mutex_.
    std::atomic<bool> started_{false};
    // Held by an attempt until its waiters have its outcome, and by stop().
    std::mutex start_mutex_;
    // A start that comes while an attempt runs waits on its own record, and
    // the attempt fills it with its outcome.
    struct StartWait {
        StartWait* next = nullptr;
        bool done = false;
        dstd::Result<void> outcome;
    };
    // Protects attempting_, start_waits_ and each record's fields. Taken
    // after start_mutex_ or alone; a waiter never holds start_mutex_.
    std::mutex outcome_mutex_;
    std::condition_variable outcome_cv_;
    bool attempting_ = false;
    StartWait* start_waits_ = nullptr;
    std::atomic<bool> retired_{false};
    std::atomic<bool> has_new_timers_{false};
    std::atomic<TimerId> next_id_{1};

    dstd::Result<void> attempt_start();
    void end_attempt(const dstd::Result<void>& outcome) noexcept;
    bool on_loop() const noexcept;

   public:
    TimerService() = default;
    ~TimerService();

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    /// Points where a test runs code to force a schedule.
    enum class Probe : std::uint8_t {
        /// A start found the service stopped and takes its lock next.
        Checked,
        /// A start marked the service running and makes its thread next.
        Starting,
        /// A start has its thread and says so next.
        Threaded,
        /// A start found another one in progress and waits for its outcome.
        Waiting,
        /// A start made its attempt and has not given its outcome out yet.
        Attempted,
        /// A stop found a start attempt in progress and waits for it.
        StopWaits,
        /// A registration made its timer and links it next.
        Adding,
        /// The first use of the process timers adds their shutdown hook next.
        FirstUse,
        /// A fork waits for that first use to end.
        ForkWaits,
    };
    using ProbeHook = void (*)(Probe point) noexcept;
    /// Null removes the hook.
    static void set_probe(ProbeHook hook) noexcept;
    static void at_probe(Probe point) noexcept;
    /// The bytes of the one block of a repeating timeout.
    static constexpr std::size_t REPEATING_BLOCK = sizeof(RepeatingTimer);
#endif

    TimerService(const TimerService&) = delete;
    TimerService& operator=(const TimerService&) = delete;
    TimerService(TimerService&&) = delete;
    TimerService& operator=(TimerService&&) = delete;

    /// Starts the timer thread. An error when the thread or its memory cannot
    /// be had, and then the service stays stopped. A caller that comes while
    /// another attempt runs gets the outcome of that attempt; a later call
    /// tries again. Does nothing once retired.
    dstd::Result<void> start();

    /// Stops the timer thread and frees the timers left, started or not. They
    /// never fire.
    /// A timeout registered after it is refused until the next start().
    void stop();

    /// Stops the timer thread for good. A later start() does nothing.
    void retire();

    /// Whether the timer thread is running.
    bool running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    /// NO_TIMER when the service is retired or stopped, and then nothing
    /// fires @p callback.
    template <typename Duration>
    TimerId register_timeout(Duration duration, Callback callback) {
        return register_at(dstd::steady_now() + duration, std::move(callback));
    }

    /**
     * @brief register_timeout() that returns the refusal of its memory, the
     * timer and every link it needs, instead of ending the process.
     *
     * NO_TIMER when the service is retired or stopped, as register_timeout().
     * The refusal is OverCap under the hard cap its allocation read, else
     * OverBudget. @p callback must not allocate when it is moved.
     */
    template <typename Duration>
    dstd::Expected<TimerId, memory::Status> try_register_timeout(
        Duration duration, Callback callback) noexcept {
        return try_register_at(dstd::steady_now() + duration,
                               std::move(callback));
    }

    /**
     * @brief try_register_timeout() of a timeout that runs again and again.
     *
     * The first run comes after @p first, and each later one after the delay
     * @p callback returned. No run allocates, so a full cap refuses only the
     * registration. Runs never overlap. It ends when @p callback returns none,
     * at cancel_timeout() or when the service stops. NO_TIMER also when no
     * start() has succeeded yet, as nothing is sure to run it.
     */
    template <typename Duration>
    dstd::Expected<TimerId, memory::Status> try_register_repeating(
        Duration first, RepeatingCallback callback) noexcept {
        return try_register_repeating_at(dstd::steady_now() + first,
                                         std::move(callback));
    }

    /// No run of the timeout begins after this returns. One that has begun
    /// goes on, and its callback may call this too.
    void cancel_timeout(TimerId id);

    /**
     * @brief Makes the copy of a service that a forked child has a new one.
     *
     * Call only in the child of a fork, before it uses the service. Its thread
     * is not in the child, or runs the callback that forked and then leaves, so
     * nothing of it is joined or freed: the timeouts it held never fire, and
     * their blocks stay. A retired service stays retired.
     */
    void renew_after_fork() noexcept;

   private:
    TimerId register_at(TimePoint expiry, Callback&& callback);
    dstd::Expected<TimerId, memory::Status> try_register_at(
        TimePoint expiry, Callback&& callback) noexcept;
    dstd::Expected<TimerId, memory::Status> try_register_repeating_at(
        TimePoint expiry, RepeatingCallback&& callback) noexcept;
    TimerId take_id() noexcept {
        return next_id_.fetch_add(1, std::memory_order_relaxed);
    }
    TimerId add(Timer* timer) noexcept;
    void run(Timer* timer);
    void run_repeating(RepeatingTimer* timer);
    bool keep_repeating(RepeatingTimer* timer, bool wanted) noexcept;
    void unlink(Timer* timer) noexcept;
    static void destroy(Timer* timer) noexcept;
    static Timer* meld(Timer* a, Timer* b) noexcept;
    static Timer* pop_root(Timer* root) noexcept;
    void free_all() noexcept;
    bool unlink_cancelled(Timer* timer) noexcept;
    void timer_loop();
    void process_pending_timers();
};

/// The process-wide timers, made and started on first use, and stopped at
/// shutdown after the runtime. An executor that names no timers of its own
/// uses these. They stay stopped once shutdown began, and a timeout registered
/// then returns TimerService::NO_TIMER. Ends the process when the timer thread
/// cannot start: try_process_timers() returns that error instead. A forked
/// child has its own, which stay stopped when the fork met the shutdown.
TimerService& process_timers();

/// process_timers() that returns the start failure. A later call tries to
/// start the thread again.
dstd::Result<TimerService*> try_process_timers() noexcept;

}  // namespace dftracer::utils::coro

#endif  // DFTRACER_UTILS_CORO_TIMER_SERVICE_H
