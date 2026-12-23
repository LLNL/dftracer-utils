// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/stopped.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/async_latch.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/combinators.h>
#include <dftracer/utils/coro/detail/resumption_helper.h>
#include <dftracer/utils/coro/retry.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/time.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace std::chrono_literals;

namespace {

CoroTask<int> value_after(int value, std::chrono::milliseconds delay) {
    co_await sleep(delay);
    co_return value;
}

CoroTask<int> value_nested(int value, std::chrono::milliseconds delay) {
    const int inner = co_await value_after(value, delay);
    co_return inner + 1;
}

CoroTask<void> fail_with_message(dstd::String message) {
    dstd::Error error{dstd::Condition::Unknown, message};
    auto failure = fail_with(std::move(error));
    co_await failure;
}

CoroTask<int> fails_after(std::chrono::milliseconds delay) {
    co_await sleep(delay);
    co_await fail_with_message("planned failure");
    co_return 0;
}

CoroTask<void> nothing_after(std::chrono::milliseconds delay) {
    co_await sleep(delay);
}

CoroTask<void> failing_void(std::chrono::milliseconds delay) {
    co_await sleep(delay);
    co_await fail_with_message("planned failure");
}

CoroTask<void> count_after(std::atomic<int>& finished,
                           std::chrono::milliseconds delay) {
    co_await sleep(delay);
    finished.fetch_add(1);
}

CoroTask<void> nested_scopes() {
    co_await with_scope([](Scope& outer) -> CoroTask<void> {
        outer.spawn([]() -> CoroTask<void> {
            co_await with_scope([](Scope& inner) -> CoroTask<void> {
                inner.spawn(nothing_after(30s));
                co_return;
            });
        });
        co_return;
    });
}

CoroTask<void> latch_arrive(AsyncLatch& latch) {
    co_await sleep(1ms);
    latch.count_down();
}

CoroTask<void> latch_wait(AsyncLatch& latch, std::atomic<int>& released) {
    co_await latch.wait();
    released.fetch_add(1);
}

CoroTask<void> event_wait(AsyncEvent& event, std::atomic<int>& released) {
    co_await event.wait();
    released.fetch_add(1);
}

CoroTask<int> tracked_job(int value, std::atomic<int>& running,
                          std::atomic<int>& peak) {
    const int now = running.fetch_add(1) + 1;
    int seen = peak.load();
    while (now > seen && !peak.compare_exchange_weak(seen, now)) {
    }
    co_await sleep(2ms);
    running.fetch_sub(1);
    co_return value * 2;
}

struct DoubleJob {
    std::atomic<int>* running;
    std::atomic<int>* peak;
    CoroTask<int> operator()(int value) const {
        return tracked_job(value, *running, *peak);
    }
};

}  // namespace

namespace {

template <typename R>
bool timed_out(const R& result) {
    return !result.has_value() &&
           result.error().condition() == dstd::Condition::Timeout;
}

/// Runs @p task under a short timeout, which must end it long before it would
/// end by itself.
template <class T>
void check_times_out(CoroTask<T> task) {
    Runtime runtime(2);
    const auto start = dstd::steady_now();
    auto result = runtime.block_on(with_timeout(std::move(task), 10ms));
    REQUIRE_FALSE(result);
    CHECK(result.error().condition() == dstd::Condition::Timeout);
    CHECK(dstd::steady_now() - start < 10s);
}

dstd::Vector<CoroTask<int>> two_slow_tasks() {
    dstd::Vector<CoroTask<int>> tasks;
    tasks.push_back(value_after(1, 30s));
    tasks.push_back(value_after(2, 30s));
    return tasks;
}

}  // namespace

TEST_CASE("sleep waits at least its duration and does not raise") {
    Runtime runtime(2);
    const auto start = dstd::steady_now();
    dftu_utils_test::ok(runtime.block_on(nothing_after(20ms)));
    CHECK(dstd::steady_now() - start >= 20ms);
}

TEST_CASE("with_timeout gives the value of a task that ends in time") {
    Runtime runtime(2);
    auto result = runtime.block_on(with_timeout(value_after(7, 1ms), 5s));
    REQUIRE(result);
    CHECK(*result == 7);
}

TEST_CASE("with_timeout gives a timeout error and cancels a slow task") {
    check_times_out(value_after(7, 30s));
}

TEST_CASE("with_timeout wakes a parked wait in a nested task") {
    check_times_out(value_nested(7, 30s));
}

TEST_CASE("with_timeout cancels a task that holds the only worker") {
    Runtime runtime(1);
    // A query computes on the worker and only polls the cancel. Its first read
    // can finish without a wait, so it may never suspend.
    bool waits_first = false;
    SUBCASE("after one wait") { waits_first = true; }
    SUBCASE("with no wait at all") { waits_first = false; }
    std::atomic<bool> started{false};
    std::atomic<bool> saw_cancel{false};
    auto busy = [&]() -> CoroTask<int> {
        if (waits_first) co_await yield();
        started.store(true);
        const CancelView view = co_await this_coro::cancel_view;
        const auto until = dstd::steady_now() + 5s;
        while (!view.requested() && dstd::steady_now() < until)
            std::this_thread::sleep_for(1ms);
        saw_cancel.store(view.requested());
        co_return 7;
    };
    const auto start = dstd::steady_now();
    auto result = runtime.block_on(with_timeout(busy(), 200ms));
    REQUIRE_FALSE(result);
    CHECK(result.error().condition() == dstd::Condition::Timeout);
    // On a busy machine the time can pass before the task starts.
    CHECK(saw_cancel.load() == started.load());
    CHECK(dstd::steady_now() - start < 2s);
}

TEST_CASE("with_timeout of no time keeps a value that is ready") {
    Runtime runtime(2);
    auto ready = []() -> CoroTask<int> { co_return 7; };
    for (int round = 0; round < 200; ++round) {
        auto result = runtime.block_on(with_timeout(ready(), 0ms));
        REQUIRE(result);
        CHECK(*result == 7);
    }
}

TEST_CASE("with_timeout wakes a task parked on a channel, event or semaphore") {
    Runtime runtime(2);
    Channel<int> channel(1);
    AsyncEvent event;
    AsyncSemaphore semaphore(1);
    semaphore.try_acquire(1);
    auto on_channel = [&]() -> CoroTask<void> {
        auto item = co_await channel.receive();
        CHECK(!item);
    };
    auto on_event = [&]() -> CoroTask<void> { co_await event.wait(); };
    auto on_semaphore = [&]() -> CoroTask<void> {
        co_await semaphore.acquire(1);
    };
    const auto start = dstd::steady_now();
    CHECK(timed_out(runtime.block_on(with_timeout(on_channel(), 5ms))));
    CHECK(timed_out(runtime.block_on(with_timeout(on_event(), 5ms))));
    CHECK(timed_out(runtime.block_on(with_timeout(on_semaphore(), 5ms))));
    CHECK(dstd::steady_now() - start < 10s);
    semaphore.release(1);
}

TEST_CASE("a cancel that lands before the wait parks is not lost") {
    Runtime runtime(4);
    for (int round = 0; round < 200; ++round) {
        AsyncEvent event;
        std::atomic<bool> go{false};
        auto waiter = [&]() -> CoroTask<void> {
            while (!go.load()) co_await yield();
            co_await event.wait();
        };
        dstd::Vector<CoroTask<void>> tasks;
        tasks.push_back(waiter());
        go.store(true);
        CHECK(timed_out(
            runtime.block_on(with_timeout(std::move(tasks[0]), 1us))));
    }
}

namespace {

// A wait whose lock is busy when the cancel comes: the holder keeps it until
// the cancel callback was refused once.
struct BusyWait {
    std::mutex mutex;
    std::atomic<bool> parked{false};
    std::atomic<bool> held{false};
    std::atomic<bool> refused{false};
    std::atomic<bool> given_up{false};
    std::atomic<bool> woken{false};
    Executor* executor{nullptr};
    coro::detail::ParkNode* park{nullptr};
    std::coroutine_handle<> handle;

    static bool cancel(void* self) noexcept {
        auto& w = *static_cast<BusyWait*>(self);
        {
            std::unique_lock<std::mutex> lock(w.mutex, std::try_to_lock);
            if (!lock) {
                w.refused.store(true);
                return true;
            }
            if (w.woken.exchange(true)) return false;
        }
        coro::detail::stop_or_resume(w.executor, w.park, w.handle);
        return false;
    }

    // The caller holds the lock.
    void hold_until_refused() {
        held.store(true);
        while (!refused.load() && !given_up.load()) std::this_thread::yield();
    }

    // Wakes the waiter once no holder is left.
    void wake_lost() {
        given_up.store(true);
        {
            std::lock_guard<std::mutex> lock(mutex);
        }
        coro::detail::post_resumption(executor, handle);
    }
};

struct BusyWaitAwaiter {
    BusyWait& w;
    bool in_park;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) {
        BusyWait& wait = w;
        const bool hold = in_park;
        std::lock_guard<std::mutex> lock(wait.mutex);
        wait.handle = h;
        wait.executor = Executor::current();
        wait.park = wait.executor->park(&wait, &BusyWait::cancel);
        wait.parked.store(true);
        if (hold) wait.hold_until_refused();
    }
    void await_resume() {
        coro::detail::end_parked_wait(w.executor, w.park, "busy wait");
    }
};

}  // namespace

TEST_CASE("a cancel that finds a waiter's lock busy is not lost") {
    bool in_park = false;
    SUBCASE("the parking worker holds it") { in_park = true; }
    SUBCASE("another thread holds it") {}
    BusyWait wait;
    Runtime runtime(4);
    bool lost = false;
    auto waiter = [&]() -> CoroTask<void> {
        BusyWaitAwaiter awaiter{wait, in_park};
        co_await awaiter;
    };
    auto holder = [&]() -> CoroTask<void> {
        std::lock_guard<std::mutex> lock(wait.mutex);
        wait.hold_until_refused();
        co_return;
    };
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        auto waiting = scope.spawn_future(waiter());
        while (!wait.parked.load()) co_await sleep(1ms);
        if (!in_park) scope.spawn(holder());
        while (!wait.held.load()) co_await sleep(1ms);
        waiting.cancel();
        const auto until = dstd::steady_now() + 2s;
        while (!wait.woken.load() && dstd::steady_now() < until)
            co_await sleep(1ms);
        lost = !wait.woken.exchange(true);
        // The wake of a lost cancel, so the test fails and does not hang.
        if (lost) wait.wake_lost();
        auto settled = co_await settle_in_place(waiting);
        CHECK(!settled.error);
        co_await scope.join();
    }()));
    CHECK(wait.refused.load());
    CHECK_FALSE(lost);
}

namespace {

// A wait that cancels its own task after it registers and before it is ready
// to be woken, as a provider that calls a failure hook while it sets up.
struct SelfCancelWait {
    std::atomic<SpawnFuture<void>*> task{nullptr};
    std::atomic<bool> ready{false};
    std::atomic<bool> woken{false};
    Executor* executor{nullptr};
    coro::detail::ParkNode* park{nullptr};
    std::coroutine_handle<> handle;

    static bool cancel(void* self) noexcept {
        auto& w = *static_cast<SelfCancelWait*>(self);
        if (!w.ready.load()) return true;
        if (w.woken.exchange(true)) return false;
        coro::detail::stop_or_resume(w.executor, w.park, w.handle);
        return false;
    }
};

struct SelfCancelAwaiter {
    SelfCancelWait& w;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) {
        SelfCancelWait& wait = w;
        wait.handle = h;
        wait.executor = Executor::current();
        wait.park = wait.executor->park(&wait, &SelfCancelWait::cancel);
        wait.task.load()->cancel();
        wait.ready.store(true);
    }
    void await_resume() {
        coro::detail::end_parked_wait(w.executor, w.park, "self cancel wait");
    }
};

}  // namespace

TEST_CASE("a cancel from the thread that parks its waiter does not hang") {
    Runtime runtime(1);
    SelfCancelWait wait;
    auto waiter = [&]() -> CoroTask<void> {
        while (wait.task.load() == nullptr) co_await yield();
        SelfCancelAwaiter awaiter{wait};
        co_await awaiter;
    };
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        auto waiting = scope.spawn_future(waiter());
        wait.task.store(&waiting);
        auto settled = co_await settle_in_place(waiting);
        CHECK(!settled.error);
        co_await scope.join();
    }()));
    CHECK(wait.woken.load());
}

TEST_CASE("a cancelled timeout leaves no wait that names its freed frame") {
    Runtime runtime(4);
    // Busy past the cancels, so the when_any state and its timeout outlive
    // the frame that waited on the timeout.
    auto busy = []() -> CoroTask<int> {
        co_await sleep(1ms);
        std::this_thread::sleep_for(400ms);
        co_return 1;
    };
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        auto waiting = scope.spawn_future(with_timeout(busy(), 60s));
        co_await sleep(100ms);
        waiting.cancel();
        co_await sleep(100ms);
        // Sweeps the parked waits again while the timeout is still alive.
        waiting.cancel();
        auto settled = co_await settle_in_place(waiting);
        CHECK(!settled.error);
        co_await scope.join();
    }()));
}

TEST_CASE("a timeout that ends as its task starts is a timeout") {
    Runtime runtime(4);
    std::atomic<int> ended{0};
    auto task = [&]() -> CoroTask<int> {
        co_await sleep(30s);
        ended.fetch_add(1);
        co_return 1;
    };
    for (int round = 0; round < 2000; ++round) {
        const auto wait = std::chrono::nanoseconds(round % 50 * 200);
        REQUIRE(timed_out(runtime.block_on(with_timeout(task(), wait))));
    }
    CHECK(ended.load() == 0);
}

TEST_CASE("with_deadline in the past times out a waiting task") {
    Runtime runtime(2);
    auto result = runtime.block_on(
        with_deadline(value_after(1, 30s), dstd::steady_now() - 1s));
    REQUIRE_FALSE(result);
    CHECK(result.error().condition() == dstd::Condition::Timeout);
}

TEST_CASE("retry runs until success and stops at max_attempts") {
    Runtime runtime(2);
    int calls = 0;
    auto flaky = [&]() -> CoroTask<int> {
        ++calls;
        if (calls < 3) {
            co_await fail_with_message("flaky");
        }
        co_return 42;
    };
    RetryPolicy policy;
    policy.max_attempts = 5;
    policy.initial_backoff = 1ms;
    CHECK(dftu_utils_test::ok(
              runtime.block_on(retry(flaky, std::move(policy)))) == 42);
    CHECK(calls == 3);

    int failures = 0;
    auto always = [&]() -> CoroTask<void> {
        ++failures;
        co_await fail_with_message("always");
    };
    RetryPolicy limited;
    limited.initial_backoff = 1ms;
    limited.max_attempts = 4;
    const auto exhausted = runtime.block_on(retry(always, std::move(limited)));
    REQUIRE_FALSE(exhausted.has_value());
    CHECK(dstd::String(exhausted.error().message()) == "always");
    CHECK(failures == 4);
}

TEST_CASE("retry obeys the predicate and never retries a stop") {
    Runtime runtime(2);
    int calls = 0;
    auto failing = [&]() -> CoroTask<int> {
        ++calls;
        co_await fail_with_message("no");
        co_return 0;
    };
    RetryPolicy policy;
    policy.initial_backoff = 1ms;
    policy.should_retry = [](const dstd::Error&) { return false; };
    const auto refused = runtime.block_on(retry(failing, std::move(policy)));
    REQUIRE_FALSE(refused.has_value());
    CHECK(dstd::String(refused.error().message()) == "no");
    CHECK(calls == 1);

    int stopped_calls = 0;
    auto stopping = [&]() -> CoroTask<int> {
        ++stopped_calls;
        co_await stop_here();
        co_return 0;
    };
    RetryPolicy plain;
    plain.initial_backoff = 1ms;
    CHECK(dftu_utils_test::ok(runtime.block_on(
        coro_test::ended_stopped(retry(stopping, std::move(plain))))));
    CHECK(stopped_calls == 1);
}

TEST_CASE("retry backoff grows by the multiplier up to the cap") {
    RetryPolicy policy;
    policy.initial_backoff = 10ms;
    policy.multiplier = 2.0;
    policy.max_backoff = 25ms;
    CHECK(coro::detail::retry_backoff(policy, 1) == 10ms);
    CHECK(coro::detail::retry_backoff(policy, 2) == 20ms);
    CHECK(coro::detail::retry_backoff(policy, 3) == 25ms);
    policy.jitter = 0.5;
    for (int i = 0; i < 100; ++i) {
        const auto waited = coro::detail::retry_backoff(policy, 1);
        CHECK(waited >= 10ms);
        CHECK(waited <= 15ms);
    }
}

TEST_CASE("when_all_settled gives each outcome in task order") {
    Runtime runtime(2);
    dstd::Vector<CoroTask<int>> tasks;
    tasks.push_back(value_after(1, 5ms));
    tasks.push_back(fails_after(1ms));
    tasks.push_back(value_after(3, 1ms));
    auto outcomes = dftu_utils_test::ok(
        runtime.block_on(when_all_settled(std::move(tasks))));
    REQUIRE(outcomes.size() == 3);
    REQUIRE(outcomes[0].has_value());
    CHECK(*outcomes[0] == 1);
    REQUIRE_FALSE(outcomes[1].has_value());
    CHECK(outcomes[1].error().condition() == dstd::Condition::Unknown);
    CHECK(dstd::String(outcomes[1].error().c_str()) == "planned failure");
    REQUIRE(outcomes[2].has_value());
    CHECK(*outcomes[2] == 3);
}

TEST_CASE("when_all_settled takes void tasks") {
    Runtime runtime(2);
    dstd::Vector<CoroTask<void>> tasks;
    tasks.push_back(nothing_after(1ms));
    auto outcomes = dftu_utils_test::ok(
        runtime.block_on(when_all_settled(std::move(tasks))));
    REQUIRE(outcomes.size() == 1);
    CHECK(outcomes[0].has_value());
}

TEST_CASE("first_success skips failures and cancels the slow loser") {
    Runtime runtime(2);
    dstd::Vector<CoroTask<int>> tasks;
    tasks.push_back(fails_after(1ms));
    tasks.push_back(value_after(9, 5ms));
    tasks.push_back(value_after(1, 30s));
    const auto start = dstd::steady_now();
    CHECK(dftu_utils_test::ok(
              runtime.block_on(first_success(std::move(tasks)))) == 9);
    CHECK(dstd::steady_now() - start < 10s);
}

TEST_CASE("first_success ends with the last error when all fail") {
    Runtime runtime(2);
    dstd::Vector<CoroTask<int>> tasks;
    tasks.push_back(fails_after(1ms));
    tasks.push_back(fails_after(2ms));
    const auto result = runtime.block_on(first_success(std::move(tasks)));
    REQUIRE_FALSE(result.has_value());
    CHECK(dstd::String(result.error().message()) == "planned failure");
}

TEST_CASE("first_success cancelled mid-wait cancels its tasks and joins") {
    check_times_out(first_success(two_slow_tasks()));
}

TEST_CASE("when_all_settled cancelled mid-wait cancels its tasks and joins") {
    check_times_out(when_all_settled(two_slow_tasks()));
}

TEST_CASE("parallel_map keeps item order and the in-flight limit") {
    Runtime runtime(8);
    std::atomic<int> running{0};
    std::atomic<int> peak{0};
    dstd::Vector<int> items;
    for (int i = 0; i < 40; ++i) items.push_back(i);
    ParallelOptions options;
    options.max_in_flight = 3;
    auto results = dftu_utils_test::ok(runtime.block_on(
        parallel_map(std::move(items), DoubleJob{&running, &peak}, options)));
    REQUIRE(results.size() == 40);
    for (int i = 0; i < 40; ++i) CHECK(results[i] == i * 2);
    CHECK(peak.load() <= 3);
    CHECK(peak.load() >= 2);
}

TEST_CASE("parallel_map fails fast and does not start later jobs") {
    Runtime runtime(2);
    std::atomic<int> started{0};
    dstd::Vector<int> items;
    for (int i = 0; i < 1000; ++i) items.push_back(i);
    ParallelOptions options;
    options.max_in_flight = 2;
    auto job = [&](int) -> CoroTask<void> {
        started.fetch_add(1);
        co_await sleep(1ms);
        co_await fail_with_message("stop here");
    };
    const auto result =
        runtime.block_on(parallel_map(std::move(items), job, options));
    REQUIRE_FALSE(result.has_value());
    CHECK(dstd::String(result.error().message()) == "stop here");
    CHECK(started.load() < 100);
}

TEST_CASE("parallel_map takes an empty list") {
    Runtime runtime(2);
    std::atomic<int> running{0};
    std::atomic<int> peak{0};
    auto results = dftu_utils_test::ok(runtime.block_on(
        parallel_map(dstd::Vector<int>{}, DoubleJob{&running, &peak})));
    CHECK(results.empty());
}

TEST_CASE("parallel_map_unordered yields every result once") {
    Runtime runtime(4);
    std::atomic<int> running{0};
    std::atomic<int> peak{0};
    dstd::Vector<int> items;
    for (int i = 0; i < 50; ++i) items.push_back(i);
    ParallelOptions options;
    options.max_in_flight = 4;
    dstd::Vector<int> seen;
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        auto stream = parallel_map_unordered(
            std::move(items), DoubleJob{&running, &peak}, options);
        for (;;) {
            auto value = co_await stream.next();
            if (!value) break;
            seen.push_back(*value);
        }
    }()));
    std::sort(seen.begin(), seen.end());
    REQUIRE(seen.size() == 50);
    for (int i = 0; i < 50; ++i) CHECK(seen[i] == i * 2);
    CHECK(peak.load() <= 4);
}

TEST_CASE("parallel_map_unordered survives a reader that stops early") {
    Runtime runtime(4);
    std::atomic<int> running{0};
    std::atomic<int> peak{0};
    dstd::Vector<int> items;
    for (int i = 0; i < 1000; ++i) items.push_back(i);
    ParallelOptions options;
    options.max_in_flight = 2;
    int first = -1;
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        auto stream = parallel_map_unordered(
            std::move(items), DoubleJob{&running, &peak}, options);
        auto value = co_await stream.next();
        first = *value;
    }()));
    CHECK(first >= 0);
    dftu_utils_test::ok(runtime.block_on(nothing_after(50ms)));
    CHECK(running.load() == 0);
}

TEST_CASE("parallel_map_unordered ends the reader with a job error") {
    Runtime runtime(2);
    dstd::Vector<int> items;
    items.push_back(1);
    auto job = [](int) -> CoroTask<int> {
        co_await sleep(1ms);
        co_await fail_with_message("bad job");
        co_return 0;
    };
    const auto result = runtime.block_on([&]() -> CoroTask<void> {
        auto stream = parallel_map_unordered(std::move(items), job);
        auto value = co_await stream.next();
        CHECK(!value);
    }());
    REQUIRE_FALSE(result.has_value());
    CHECK(dstd::String(result.error().message()) == "bad job");
}

TEST_CASE("a child error wakes a parked sibling and join gives that error") {
    Runtime runtime(2);
    const auto start = dstd::steady_now();
    const auto result =
        runtime.block_on(with_scope([](Scope& scope) -> CoroTask<void> {
            scope.spawn(nothing_after(30s));
            scope.spawn(nothing_after(30s));
            scope.spawn(failing_void(1ms));
            co_return;
        }));
    REQUIRE_FALSE(result.has_value());
    CHECK(dstd::String(result.error().message()) == "planned failure");
    CHECK(dstd::steady_now() - start < 10s);
}

TEST_CASE("a child that only stopped does not stop its siblings") {
    Runtime runtime(2);
    std::atomic<int> finished{0};
    const bool stopped =
        dftu_utils_test::ok(runtime.block_on(coro_test::ended_stopped(
            with_scope([&](Scope& scope) -> CoroTask<void> {
                scope.spawn([]() -> CoroTask<void> {
                    co_await sleep(1ms);
                    co_await stop_here();
                });
                scope.spawn(count_after(finished, 30ms));
                co_return;
            }))));
    CHECK(stopped);
    CHECK(finished.load() == 1);
}

TEST_CASE("a supervisor scope lets siblings finish and gives the first error") {
    Runtime runtime(2);
    std::atomic<int> finished{0};
    const auto result = runtime.block_on(with_scope(
        [&](Scope& scope) -> CoroTask<void> {
            scope.spawn(failing_void(1ms));
            scope.spawn(count_after(finished, 30ms));
            co_return;
        },
        ScopeMode::Supervisor));
    REQUIRE_FALSE(result.has_value());
    CHECK(dstd::String(result.error().message()) == "planned failure");
    CHECK(finished.load() == 1);
}

TEST_CASE("request_stop ends parked children and join gives no error") {
    Runtime runtime(2);
    const auto start = dstd::steady_now();
    dftu_utils_test::ok(
        runtime.block_on(with_scope([](Scope& scope) -> CoroTask<void> {
            scope.spawn(nothing_after(30s));
            co_await sleep(1ms);
            scope.request_stop();
        })));
    CHECK(dstd::steady_now() - start < 10s);
}

TEST_CASE("cancelling a task reaches the scopes nested under it") {
    Runtime runtime(2);
    const auto start = dstd::steady_now();
    CHECK(timed_out(runtime.block_on(with_timeout(nested_scopes(), 10ms))));
    CHECK(dstd::steady_now() - start < 10s);
}

TEST_CASE("cancelling parallel_map wakes its running jobs") {
    Runtime runtime(2);
    dstd::Vector<int> items;
    for (int i = 0; i < 8; ++i) items.push_back(i);
    auto job = [](int) -> CoroTask<void> { co_await sleep(30s); };
    const auto start = dstd::steady_now();
    CHECK(timed_out(runtime.block_on(
        with_timeout(parallel_map(std::move(items), job), 10ms))));
    CHECK(dstd::steady_now() - start < 10s);
}

TEST_CASE("a cancelled parallel_map with no results still reports the cancel") {
    Runtime runtime(2);
    dstd::Vector<int> items;
    for (int i = 0; i < 4000; ++i) items.push_back(i);
    ParallelOptions options;
    options.max_in_flight = 1;
    auto job = [](int) -> CoroTask<void> { co_await sleep(1ms); };
    CHECK(timed_out(runtime.block_on(
        with_timeout(parallel_map(std::move(items), job, options), 5ms))));
}

TEST_CASE("a dropped child source does not stay in its parent") {
    StopSource parent;
    for (int i = 0; i < 1000; ++i) {
        StopSource child(parent.token());
        CHECK_FALSE(child.token().stop_requested());
    }
    StopSource kept(parent.token());
    parent.request_stop();
    CHECK(kept.token().stop_requested());
}

TEST_CASE("a stop token stops a linked task and every source below it") {
    Runtime runtime(2);
    StopSource root;
    StopSource child(root.token());
    StopSource late(root.token());
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        auto waiting = scope.spawn_future(
            with_stop_token(nothing_after(30s), child.token()));
        co_await sleep(5ms);
        CHECK_FALSE(child.token().stop_requested());
        root.request_stop();
        auto settled = co_await settle_in_place(waiting);
        CHECK(settled.stopped);
        co_await scope.join();
    }()));
    CHECK(late.token().stop_requested());
    StopSource after_stop(root.token());
    CHECK(after_stop.token().stop_requested());
    CHECK_FALSE(StopToken{}.stop_requested());
}

TEST_CASE("this_coro::stop_requested lets a computing task see the stop") {
    Runtime runtime(2);
    std::atomic<std::uint64_t> spins{0};
    auto spin = [&]() -> CoroTask<void> {
        for (;;) {
            const bool stop = co_await this_coro::stop_requested;
            if (stop) co_return;
            spins.fetch_add(1);
        }
    };
    dftu_utils_test::ok(
        runtime.block_on(with_scope([&](Scope& scope) -> CoroTask<void> {
            scope.spawn(spin());
            // A loaded machine may start the spin late: stop it only once it
            // computes, so the stop is seen from inside the loop.
            while (spins.load() == 0) co_await sleep(1ms);
            scope.request_stop();
        })));
    CHECK(spins.load() > 0);
}

TEST_CASE("AsyncEvent wakes every waiter and later waits pass at once") {
    Runtime runtime(4);
    AsyncEvent event;
    std::atomic<int> released{0};
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        for (int i = 0; i < 64; ++i) scope.spawn(event_wait(event, released));
        co_await sleep(5ms);
        CHECK(released.load() == 0);
        event.set();
        co_await scope.join();
        co_await event.wait();
    }()));
    CHECK(released.load() == 64);
    CHECK(event.is_set());
    event.reset();
    CHECK_FALSE(event.is_set());
}

TEST_CASE("AsyncLatch releases waiters at zero") {
    Runtime runtime(4);
    AsyncLatch latch(16);
    std::atomic<int> released{0};
    CHECK_FALSE(latch.try_wait());
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        Scope scope;
        for (int i = 0; i < 8; ++i) scope.spawn(latch_wait(latch, released));
        for (int i = 0; i < 16; ++i) scope.spawn(latch_arrive(latch));
        co_await scope.join();
    }()));
    CHECK(released.load() == 8);
    CHECK(latch.try_wait());
    AsyncLatch zero(0);
    CHECK(zero.try_wait());
}

TEST_CASE("AsyncSemaphore permit gives its units back on destruction") {
    Runtime runtime(2);
    AsyncSemaphore semaphore(2);
    dftu_utils_test::ok(runtime.block_on([&]() -> CoroTask<void> {
        {
            auto permit = co_await semaphore.permit(2);
            CHECK_FALSE(semaphore.try_acquire(1));
        }
        CHECK(semaphore.try_acquire(2));
        semaphore.release(2);
    }()));
}
