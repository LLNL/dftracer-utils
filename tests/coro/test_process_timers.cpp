// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;

namespace {

constexpr int OK = 0;
constexpr int RESTARTED = 10;
constexpr int NOT_STARTED_BEFORE = 11;
constexpr int REGISTERED_AFTER_STOP = 12;
constexpr int STARTED_AFTER_SHUTDOWN = 13;
constexpr int NEVER_FIRED = 14;

/// Runs `body` in a forked child so the shutdown it causes does not reach
/// this process. Returns the child's exit code.
template <typename Body>
int in_child(Body body) {
    const pid_t pid = fork();
    if (pid == 0) _exit(body());
    int status = 0;
    waitpid(pid, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

/// Whether a timeout on the process timers fires.
bool fires() {
    std::atomic<bool> fired{false};
    coro::process_timers().register_timeout(std::chrono::milliseconds(1),
                                            [&] { fired.store(true); });
    const auto end = dstd::steady_now() + std::chrono::seconds(10);
    while (!fired.load() && dstd::steady_now() < end)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return fired.load();
}

#ifdef DFTRACER_UTILS_MEMORY_ASAN
std::atomic<bool> g_no_leak_check{false};
void no_leak_check() { g_no_leak_check.store(true); }
#else
void no_leak_check() {}
#endif

/// A child of a process whose timers run ends through exit(), which runs the
/// shutdown hooks. A hang there ends by the alarm.
template <typename Body>
int exits_in_child(Body body) {
    return in_child([&]() -> int {
        ::alarm(30);
        // The blocks of the parent's timer thread stay live in the child.
        no_leak_check();
        memory::detail::set_exit_check(false);
        std::exit(body());
    });
}

}  // namespace

#ifdef DFTRACER_UTILS_MEMORY_ASAN
// LeakSanitizer asks this as it checks at exit.
int __lsan_is_turned_off() { return g_no_leak_check.load() ? 1 : 0; }
#endif

TEST_SUITE("ProcessTimers") {
    // Both cases fork before this process uses the timers, so the child owns
    // the first use.
    TEST_CASE("the timer thread stays stopped once shutdown stopped it") {
        const int code = in_child([] {
            auto& timers = coro::process_timers();
            if (!timers.running()) return NOT_STARTED_BEFORE;
            dstd::shutdown();
            auto& again = coro::process_timers();
            if (again.running()) return RESTARTED;
            const auto id =
                again.register_timeout(std::chrono::milliseconds(1), [] {});
            if (id != 0) return REGISTERED_AFTER_STOP;
            return OK;
        });
        CHECK(code == OK);
    }

    TEST_CASE("first use after shutdown starts nothing") {
        const int code = in_child([] {
            dstd::shutdown();
            auto& timers = coro::process_timers();
            if (timers.running()) return STARTED_AFTER_SHUTDOWN;
            const auto id =
                timers.register_timeout(std::chrono::milliseconds(1), [] {});
            if (id != 0) return REGISTERED_AFTER_STOP;
            return OK;
        });
        CHECK(code == OK);
    }

    // Last, as this process uses the timers from here on.
    TEST_CASE("a forked child's process timers fire and stop") {
        REQUIRE(fires());
        // One that is due in the child too: only the parent fires it.
        std::atomic<bool> late{false};
        const auto id = coro::process_timers().register_timeout(
            std::chrono::hours(1), [&] { late.store(true); });
        CHECK(exits_in_child([] { return OK; }) == OK);
#ifndef DFTRACER_UTILS_TSAN_ENABLED
        // ThreadSanitizer stops a child of a multi-threaded fork that starts
        // a thread, which this child must.
        CHECK(exits_in_child([&] {
                  if (!fires()) return NEVER_FIRED;
                  coro::process_timers().cancel_timeout(id);
                  return fires() ? OK : NEVER_FIRED;
              }) == OK);
#endif
        CHECK(fires());
        coro::process_timers().cancel_timeout(id);
    }
}
