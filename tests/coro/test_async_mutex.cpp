// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <vector>

using namespace dftracer::utils;

namespace {

struct StackSpan {
    std::uintptr_t lowest = UINTPTR_MAX;
    std::uintptr_t highest = 0;
    void record(std::uintptr_t a) {
        lowest = std::min(lowest, a);
        highest = std::max(highest, a);
    }
};

// An address on the current thread's stack. GCC keeps every local of a
// coroutine in its heap frame, so a local of the waiter itself would measure
// how far apart the frames are, not the stack depth.
[[gnu::noinline]] std::uintptr_t stack_address() {
    return reinterpret_cast<std::uintptr_t>(__builtin_frame_address(0));
}

coro::CoroTask<void> waiter(coro::AsyncMutex& mutex, StackSpan& span,
                            std::size_t& acquired) {
    co_await mutex.lock();
    span.record(stack_address());
    ++acquired;
    mutex.unlock();
}

coro::CoroTask<void> releaser(coro::AsyncMutex& mutex) {
    mutex.unlock();
    co_return;
}

/// Takes the lock again and again until `is_done` or `turn_count` reaches
/// `max_turns`. Two of these keep a waiter in the queue at each unlock.
coro::CoroTask<void> contender(coro::AsyncMutex& mutex, const bool& is_done,
                               std::size_t& start_count,
                               std::size_t& turn_count, std::size_t max_turns) {
    ++start_count;
    while (!is_done && turn_count < max_turns) {
        co_await mutex.lock();
        ++turn_count;
        mutex.unlock();
    }
}

}  // namespace

TEST_SUITE("AsyncMutex") {
    TEST_CASE(
        "an unlock hands off to many same-executor waiters at a fixed "
        "stack depth") {
        // One thread, so every waiter shares the unlocker's executor and the
        // hand-off takes the same-executor path that once resumed each waiter
        // inside the previous one's unlock.
        constexpr std::size_t WAITERS = 20000;
        constexpr std::uintptr_t MAX_SPAN = 64 * 1024;

        coro::AsyncMutex mutex;
        StackSpan span;
        std::size_t acquired = 0;

        Runtime rt(1);
        auto body = [&](coro::Scope&) -> coro::CoroTask<void> {
            co_await mutex.lock();
            // Every waiter queues before the releaser, which starts last.
            dstd::Vector<coro::CoroTask<void>> tasks;
            tasks.reserve(WAITERS + 1);
            for (std::size_t i = 0; i < WAITERS; ++i) {
                tasks.push_back(waiter(mutex, span, acquired));
            }
            tasks.push_back(releaser(mutex));
            co_await coro::when_all(std::move(tasks));
        };
        dftu_utils_test::ok(
            rt.submit(coro::with_scope(body), "MutexChain").wait());
        rt.shutdown();

        CHECK(acquired == WAITERS);
        CHECK(span.highest - span.lowest < MAX_SPAN);
    }

    TEST_CASE("waiters with no executor get the lock in the order they came") {
        coro::AsyncMutex mutex;
        dstd::Vector<int> order;
        const auto hold = [&]() -> coro::detail::Coro {
            co_await mutex.lock();
        };
        const auto take = [&](int id) -> coro::detail::Coro {
            co_await mutex.lock();
            order.push_back(id);
            mutex.unlock();
        };
        dstd::Vector<coro::detail::Coro> tasks;
        tasks.push_back(hold());
        for (int id = 0; id < 3; ++id) tasks.push_back(take(id));
        for (const auto& task : tasks) task.handle().resume();
        REQUIRE(order.empty());
        mutex.unlock();
        CHECK(order == dstd::Vector<int>{0, 1, 2});
    }

    TEST_CASE("an unlock returns while waiters keep taking the lock again") {
        constexpr std::size_t MAX_TURNS = 10000;

        coro::AsyncMutex mutex;
        bool is_done = false;
        std::size_t start_count = 0;
        std::size_t waiter_count = 0;
        std::size_t turn_count = 0;
        std::size_t turns_in_unlock = 0;

        // One thread, so the unlocker resumes the first waiter itself.
        Runtime rt(1);
        auto unlock_once = [&]() -> coro::CoroTask<void> {
            waiter_count = start_count;
            mutex.unlock();
            turns_in_unlock = turn_count;
            is_done = true;
            co_return;
        };
        auto body = [&](coro::Scope&) -> coro::CoroTask<void> {
            co_await mutex.lock();
            // Both contenders queue before the unlocker starts.
            dstd::Vector<coro::CoroTask<void>> tasks;
            tasks.push_back(
                contender(mutex, is_done, start_count, turn_count, MAX_TURNS));
            tasks.push_back(
                contender(mutex, is_done, start_count, turn_count, MAX_TURNS));
            tasks.push_back(unlock_once());
            co_await coro::when_all(std::move(tasks));
        };
        dftu_utils_test::ok(
            rt.submit(coro::with_scope(body), "MutexTurns").wait());
        rt.shutdown();

        REQUIRE(waiter_count == 2);
        CHECK(turns_in_unlock < MAX_TURNS);
    }
}
