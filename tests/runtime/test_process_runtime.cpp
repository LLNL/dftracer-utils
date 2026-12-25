// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <thread>

using namespace dftracer::utils;

namespace {

struct Concurrency {
    std::atomic<int> now{0};
    std::atomic<int> most{0};
};

coro::CoroTask<void> busy(Concurrency* c, std::chrono::milliseconds hold) {
    const int running = c->now.fetch_add(1) + 1;
    int seen = c->most.load();
    while (running > seen && !c->most.compare_exchange_weak(seen, running)) {
    }
    std::this_thread::sleep_for(hold);
    c->now.fetch_sub(1);
    co_return;
}

int most_at_once(int tasks) {
    Concurrency c;
    dstd::Vector<TaskHandle> handles;
    for (int i = 0; i < tasks; ++i)
        handles.push_back(default_runtime().submit(
            busy(&c, std::chrono::milliseconds(50)), "busy"));
    for (auto& h : handles) dftu_utils_test::ok(h.wait());
    return c.most.load();
}

coro::CoroTask<void> tiny() { co_return; }

std::chrono::microseconds cpu_time() {
    rusage usage{};
    ::getrusage(RUSAGE_SELF, &usage);
    const auto us = [](const timeval& t) {
        return std::chrono::seconds(t.tv_sec) +
               std::chrono::microseconds(t.tv_usec);
    };
    return std::chrono::duration_cast<std::chrono::microseconds>(
        us(usage.ru_utime) + us(usage.ru_stime));
}

coro::CoroTask<void> wait_for(std::atomic<bool>* go, std::atomic<bool>* done) {
    while (!go->load())
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    done->store(true);
    co_return;
}

}  // namespace

TEST_SUITE("ProcessRuntime") {
    TEST_CASE("threads that ask at once all get one runtime") {
        dstd::Vector<dstd::SharedPtr<Runtime>> got(16);
        dstd::Vector<dstd::Thread> threads;
        for (std::size_t i = 0; i < got.size(); ++i)
            threads.emplace_back([&, i] { got[i] = default_runtime_shared(); });
        for (auto& t : threads) t.join();
        for (const auto& rt : got) CHECK(rt.get() == got.front().get());
    }

    TEST_CASE("configure from many threads at once keeps one runtime") {
        Runtime* before = &default_runtime();
        dstd::Vector<Runtime*> got(8);
        dstd::Vector<dstd::Thread> threads;
        for (std::size_t i = 0; i < got.size(); ++i)
            threads.emplace_back([&, i] {
                got[i] = &configure_default_runtime({.threads = i + 1});
            });
        for (auto& t : threads) t.join();
        for (Runtime* rt : got) CHECK(rt == before);
        CHECK(default_runtime().threads() >= 1);
        CHECK(default_runtime().threads() <= got.size());
    }

    TEST_CASE("work started before a configure runs on the same runtime") {
        configure_default_runtime({.threads = 2});
        Runtime* before = &default_runtime();
        std::atomic<bool> go{false};
        std::atomic<bool> done{false};
        auto handle = default_runtime().submit(wait_for(&go, &done), "early");
        Runtime& after = configure_default_runtime({.threads = 3});
        go = true;
        dftu_utils_test::ok(handle.wait());
        CHECK(done.load());
        CHECK(&after == before);
        CHECK(after.threads() == dftu_utils_test::pool_width(3));
    }

    TEST_CASE("a configure moves the running cap up and down") {
        configure_default_runtime({.threads = 1, .eager = true});
        CHECK(most_at_once(4) == 1);
        configure_default_runtime({.threads = 4});
        CHECK(most_at_once(4) > 1);
        configure_default_runtime({.threads = 1});
        // A worker that looked at the cap before it shrank may still take one
        // task.
        most_at_once(4);
        CHECK(most_at_once(4) == 1);
        configure_default_runtime({.threads = 2, .eager = false});
        CHECK(most_at_once(4) <= 2);
    }

    TEST_CASE(
        "workers wait, not spin, after a shrink below the running tasks") {
        if (dftu_utils_test::pool_width(3) < 3) {
            MESSAGE("skipped: three tasks cannot run at once in a pool of "
                    << dftu_utils_test::pool_width(3));
            return;
        }
        configure_default_runtime({.threads = 8, .eager = true});
        Concurrency held;
        dstd::Vector<TaskHandle> long_tasks;
        for (int i = 0; i < 3; ++i)
            long_tasks.push_back(default_runtime().submit(
                busy(&held, std::chrono::milliseconds(600)), "long"));
        while (held.now.load() < 3)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        // Three tasks hold permits of a cap of two: no permit is free until
        // two of them end.
        configure_default_runtime({.threads = 2});
        dstd::Vector<TaskHandle> waiting;
        for (int i = 0; i < 4; ++i)
            waiting.push_back(default_runtime().submit(tiny(), "tiny"));
        const auto before = cpu_time();
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        const auto used = cpu_time() - before;
        for (auto& h : long_tasks) dftu_utils_test::ok(h.wait());
        for (auto& h : waiting) dftu_utils_test::ok(h.wait());
        MESSAGE("cpu while waiting: " << used.count() << " us");
        CHECK(used < std::chrono::milliseconds(150));
    }

    TEST_CASE("an elastic pool of one stays elastic when it grows") {
        configure_default_runtime({.threads = 1, .eager = false});
        // Let the pool retire down to its floor of one.
        const auto deadline = dstd::steady_now() + std::chrono::seconds(5);
        while (default_runtime().progress().workers.size() > 1 &&
               dstd::steady_now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        REQUIRE(default_runtime().progress().workers.size() == 1);
        configure_default_runtime({.threads = 8});
        CHECK(default_runtime().progress().workers.size() < 8);
    }

    TEST_CASE("shutdown of the process runtime leaves it running") {
        default_runtime().shutdown();
        CHECK(most_at_once(1) == 1);
    }

    TEST_CASE("the child of a fork makes its own runtime") {
#ifdef DFTRACER_UTILS_TSAN_ENABLED
        // ThreadSanitizer stops a child of a multi-threaded fork that starts
        // a thread, which this child must.
        MESSAGE("not run under ThreadSanitizer");
        return;
#endif
        CHECK(most_at_once(1) == 1);
        const pid_t child = ::fork();
        REQUIRE(child >= 0);
        if (child == 0) {
            const bool ok = most_at_once(2) >= 1;
            ::_exit(ok ? 0 : 1);
        }
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        CHECK(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
    }

    TEST_CASE("the child of a fork after the shutdown" * doctest::skip()) {
        memory::detail::set_exit_check(false);
        fresh_process::announce();
        CHECK(most_at_once(1) == 1);
        dstd::shutdown();
        CHECK_FALSE(default_runtime().submit(tiny(), "after").wait());
        CHECK(default_runtime().progress().tasks_queued == 0);
        const pid_t child = ::fork();
        REQUIRE(child >= 0);
        if (child == 0) {
            // Nothing stops a runtime of the child, so only a caller that asks
            // for one makes it.
            tiny().get().discard();
            if (peek_default_runtime()) ::_exit(2);
            const bool ran =
                default_runtime().submit(tiny(), "child").wait().has_value();
            ::_exit(ran ? 0 : 1);
        }
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        CHECK(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
    }

    TEST_CASE("the child of a fork after the shutdown makes its own runtime") {
#ifdef DFTRACER_UTILS_TSAN_ENABLED
        // As above.
        MESSAGE("not run under ThreadSanitizer");
        return;
#endif
        CHECK(
            fresh_process::run("the child of a fork after the shutdown", 60000)
                .ok());
    }

    TEST_CASE("a task refused after the stop leaves a posted frame alone") {
        Runtime rt(1);
        rt.executor()->shutdown();
        bool freed = false;
        struct Mark {
            bool* freed;
            ~Mark() { *freed = true; }
        };
        const auto body = [](Mark) -> coro::detail::Coro { co_return; };
        // Its owner frees it, as a thread inside a blocking get() does.
        coro::detail::Coro owned = body(Mark{&freed});
        freed = false;
        rt.executor()->post(owned.handle());
        CHECK_FALSE(rt.submit(tiny(), "late").wait());
        CHECK_FALSE(freed);
    }

    TEST_CASE("a blocking task sees that its runtime stops") {
        Runtime rt(1);
        std::atomic<bool> started{false};
        bool saw_stop = false;
        auto poll = [&]() -> coro::CoroTask<void> {
            coro::BlockingRegion block;
            started = true;
            const auto end = dstd::steady_now() + std::chrono::seconds(5);
            while (!saw_stop && dstd::steady_now() < end) {
                saw_stop = !rt.executor()->is_running();
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            co_return;
        };
        rt.submit(poll(), "poll");
        while (!started) std::this_thread::yield();
        rt.shutdown();
        CHECK(saw_stop);
    }

    // The runtime of such a thread is never freed, which the exit check of this
    // process would report.
    TEST_CASE(
        "a thread that goes on after the shutdown gets a stopped runtime" *
        doctest::skip()) {
        memory::detail::set_exit_check(false);
        fresh_process::announce();
        // A thread inside a query holds this reference across the shutdown.
        Runtime& held = default_runtime();
        dstd::shutdown();
        dstd::Thread outside([&held] {
            Runtime& after = default_runtime();
            CHECK(&after == &held);
            CHECK(&after == &default_runtime());
            CHECK(&after == &configure_default_runtime({}));
            CHECK_FALSE(after.executor()->is_running());
            CHECK_FALSE(after.submit(tiny(), "after").wait().has_value());
            std::int64_t sum = 0;
            const auto ran = after.parallel_for(
                4, 1, [&](std::int64_t begin, std::int64_t end) {
                    for (; begin < end; ++begin) sum += begin;
                });
            CHECK(ran.has_value());
            CHECK(sum == 6);
        });
        outside.join();
    }

    TEST_CASE("work asked for after the shutdown is refused") {
        CHECK(fresh_process::run("a thread that goes on after the shutdown "
                                 "gets a stopped runtime",
                                 60000)
                  .ok());
    }

    // Last in the file: a process shuts down once.
    TEST_CASE("a task that runs at the shutdown gets no second runtime") {
        const Runtime* before = &default_runtime();
        std::atomic<bool> started{false};
        std::atomic<const Runtime*> seen{nullptr};
        std::atomic<bool> is_shown_outside{true};
        bool is_cancelled = false;
        auto late = [&]() -> coro::CoroTask<void> {
            started = true;
            while (!coro::Executor::current()->shutdown_token()->load())
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            seen = &default_runtime();
            // Another thread must not post to a pool that stops.
            dstd::Thread other(
                [&] { is_shown_outside = peek_default_runtime() != nullptr; });
            other.join();
            const auto ran = default_runtime().submit(tiny(), "late").wait();
            is_cancelled = !ran.has_value();
            co_return;
        };
        default_runtime().submit(late(), "at shutdown");
        while (!started) std::this_thread::yield();
        dstd::shutdown();
        CHECK(seen.load() == before);
        CHECK_FALSE(is_shown_outside.load());
        CHECK(is_cancelled);
    }
}
