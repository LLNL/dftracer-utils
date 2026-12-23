// SPDX-License-Identifier: MIT
// Permit-based blocking handoff: re-entrant block_on() must release the
// caller's run slot, keep the pool making progress, and conserve permits. Run
// under asan/tsan for the real value: worker churn and permit park/unpark while
// nested scopes drain. No deadlock, no stranded work, exact permit accounting.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/future.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/scheduler/thread_pool_executor.h>
#include <dftracer/utils/runtime/spawn_detached.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <chrono>
#include <thread>

using namespace dftracer::utils;

namespace {

// True once all permits are back and no worker is mid-handoff, observed within
// the deadline. Assert the return, not a re-read: an idle worker briefly takes
// a permit to re-check for work, so a bare available_permits() read races that
// cycle; a real leak never lets it observe cap, so it still returns false.
bool settle(ThreadPoolExecutor* exec, std::size_t cap) {
    auto deadline = dstd::steady_now() + std::chrono::seconds(5);
    while (dstd::steady_now() < deadline) {
        if (exec->available_permits() == static_cast<std::ptrdiff_t>(cap) &&
            exec->blocked_workers() == 0) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return false;
}

// Synchronously waits, on a worker thread, on an inner scope.
coro::CoroTask<void> outer_task(Runtime& rt, std::atomic<int>& inner_done) {
    dftu_utils_test::ok(rt.block_on(coro::named(
        "inner", coro::with_scope([&](coro::Scope& is) -> coro::CoroTask<void> {
            is.spawn([&]() -> coro::CoroTask<void> {
                inner_done.fetch_add(1, std::memory_order_relaxed);
                co_return;
            });
            co_return;
        }))));
    co_return;
}

}  // namespace

TEST_SUITE("BlockingHandoff") {
    TEST_CASE("re-entrant run_blocking conserves permits and strands nothing") {
        const std::size_t cap = 4;
        Runtime rt(cap);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        // Workers grab a permit on startup then release it when they find no
        // work; the cap invariant holds once that settles.
        REQUIRE(settle(exec, cap));

        std::atomic<int> inner_done{0};
        const int N = 300;

        // Each outer task, on a worker thread, synchronously waits on an inner
        // scope via block_on. That parks the worker, so without a handoff a
        // burst of these would starve the pool of runners.
        for (int i = 0; i < N; ++i) {
            rt.submit(outer_task(rt, inner_done), "outer");
        }
        rt.wait_all();

        CHECK(inner_done.load() == N);  // every nested scope ran, no deadlock

        // Permit conservation: every enter_blocking release is matched by an
        // exit_blocking acquire, and idle workers release, so all permits come
        // back and no worker is left mid-handoff.
        CHECK(settle(exec, cap));
        // Live may have grown past the cap for the handoff, but never
        // unbounded.
        CHECK(exec->live_workers() >= cap);
        CHECK(exec->live_workers() <= cap + 256);
    }

    TEST_CASE("deeply nested run_blocking does not deadlock a small pool") {
        // Floor risk: each nesting level parks a worker; the handoff must spawn
        // replacements so the innermost work still finds a runner.
        Runtime rt(2);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());

        std::atomic<int> reached{0};
        const int DEPTH = 8;

        auto root = [&]() -> coro::CoroTask<void> {
            dstd::Function<void(int)> nest = [&](int d) {
                if (d == 0) {
                    reached.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                dftu_utils_test::ok(rt.block_on(coro::named(
                    "level", coro::with_scope([&, d](coro::Scope& s)
                                                  -> coro::CoroTask<void> {
                        s.spawn([&, d]() -> coro::CoroTask<void> {
                            nest(d - 1);
                            co_return;
                        });
                        co_return;
                    }))));
            };
            nest(DEPTH);
            co_return;
        };
        dftu_utils_test::ok(rt.block_on(coro::named("root", root())));

        CHECK(reached.load() == 1);
        CHECK(settle(exec, 2));
    }

    TEST_CASE("a worker that waits for every task lets those tasks run") {
        // Before `rt`, which joins the worker that still uses them.
        std::atomic<bool> inner_ran{false};
        dstd::Promise<void> ended;
        Runtime rt(1);
        REQUIRE(rt.threads() == 1);
        auto inner = [&]() -> coro::CoroTask<void> {
            inner_ran.store(true);
            co_return;
        };
        // Not tracked by `rt`, so its wait does not wait for itself.
        auto outer = [&]() -> coro::CoroTask<void> {
            rt.submit(inner(), "inner");
            rt.wait_all();
            ended.set_value();
            co_return;
        };
        REQUIRE(spawn_detached(rt.executor(), outer()));
        ended.get_future().wait();
        CHECK(inner_ran.load());
    }
}
