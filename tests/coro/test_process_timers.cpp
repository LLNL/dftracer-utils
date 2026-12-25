// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

// The exit codes of a child.
enum Code : int {
    Ok = 0,
    Restarted = 10,
    NotStartedBefore = 11,
    RegisteredAfterStop = 12,
    StartedAfterShutdown = 13,
    NeverFired = 14,
    FiredInherited = 15,
    ForkDidNotWait = 16,
    RanAgain = 17,
    NotReached = 18,
};

/// Runs `body` in a forked child so the shutdown it causes does not reach
/// this process. Returns the child's exit code. A hang there ends by the alarm.
template <typename Body>
int in_child(Body body) {
    const pid_t pid = fork();
    if (pid == 0) {
        ::alarm(30);
        _exit(body());
    }
    int status = 0;
    waitpid(pid, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

template <class Fn>
bool eventually(Fn done) {
    const auto end = dstd::steady_now() + std::chrono::seconds(10);
    while (!done() && dstd::steady_now() < end)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return done();
}

/// Whether a timeout on the process timers fires. The callback owns the flag,
/// as it can run after this gave up.
bool fires() {
    auto fired = dstd::make_shared<std::atomic<bool>>(false);
    coro::process_timers().register_timeout(std::chrono::milliseconds(1),
                                            [fired] { fired->store(true); });
    return eventually([&] { return fired->load(); });
}

#ifdef DFTRACER_UTILS_MEMORY_ASAN
std::atomic<bool> g_no_leak_check{false};
void no_leak_check() { g_no_leak_check.store(true); }
#else
void no_leak_check() {}
#endif

// The blocks of the parent's timer thread stay live in the child.
void allow_inherited_blocks() {
    no_leak_check();
    memory::detail::set_exit_check(false);
}

/// Ok when the process timers neither run nor take a timeout.
int stay_stopped(Code when_running) {
    auto& timers = coro::process_timers();
    if (timers.running()) return when_running;
    const auto id =
        timers.register_timeout(std::chrono::milliseconds(1), [] {});
    return id == coro::TimerService::NO_TIMER ? Ok : RegisteredAfterStop;
}

/// A child of a process whose timers run ends through exit(), which runs the
/// shutdown hooks.
template <typename Body>
int exits_in_child(Body body) {
    return in_child([&]() -> int {
        allow_inherited_blocks();
        std::exit(body());
    });
}

#ifndef DFTRACER_UTILS_TSAN_ENABLED
// Set when the thread that touched t_leaves is gone.
std::atomic<bool> g_left{false};
struct Leaves {
    bool touched = false;
    ~Leaves() { g_left.store(true); }
};
thread_local Leaves t_leaves;

struct AtEnd {
    dstd::Function<void()> run = [] {};
    ~AtEnd() { run(); }
};

/// Forks inside a callback of the process timers, or @p at_end of what it owns,
/// which then returns in both. The child's code tells whether its timers fire
/// after the old thread left.
int fork_in_callback(bool repeats, bool at_end) {
    std::atomic<pid_t> child{0};
    const auto body = [&child] {
        if (t_leaves.touched) _exit(RanAgain);
        const pid_t pid = fork();
        if (pid != 0) {
            child.store(pid);
            return;
        }
        ::alarm(30);
        allow_inherited_blocks();
        t_leaves.touched = true;
        // The service of the child runs before this callback returns.
        if (!fires()) _exit(NeverFired);
        dstd::Thread([] {
            while (!g_left.load())
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            _exit(fires() ? Ok : NeverFired);
        }).detach();
    };
    auto owned = dstd::make_shared<AtEnd>();
    if (at_end) owned->run = body;
    auto once = [body, at_end, owned = std::move(owned)] {
        if (!at_end) body();
    };
    using Delay = std::chrono::nanoseconds;
    if (repeats) {
        REQUIRE(coro::process_timers().try_register_repeating(
            Delay(0), [once = std::move(once)]() -> dstd::Optional<Delay> {
                once();
                if (!t_leaves.touched) return dstd::nullopt;
                return Delay(0);
            }));
    } else {
        coro::process_timers().register_timeout(Delay(0), std::move(once));
    }
    REQUIRE(eventually([&] { return child.load() != 0; }));
    int status = 0;
    waitpid(child.load(), &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}
#endif

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
using Probe = coro::TimerService::Probe;

std::atomic<bool> g_reached{false};

void shut_down_at_first_use(Probe point) noexcept {
    if (point != Probe::FirstUse || g_reached.exchange(true)) return;
    dstd::shutdown();
}

#ifndef DFTRACER_UTILS_TSAN_ENABLED
std::atomic<bool> g_fork_waits{false};

// The first use goes on once the other thread's fork waits for it.
void hold_first_use(Probe point) noexcept {
    if (point == Probe::ForkWaits) g_fork_waits.store(true);
    if (point != Probe::FirstUse || g_reached.exchange(true)) return;
    static_cast<void>(eventually([] { return g_fork_waits.load(); }));
}
#endif
#endif

}  // namespace

#ifdef DFTRACER_UTILS_MEMORY_ASAN
// LeakSanitizer asks this as it checks at exit.
int __lsan_is_turned_off() { return g_no_leak_check.load() ? 1 : 0; }
#endif

TEST_SUITE("ProcessTimers") {
    // The cases up to the last two fork before this process uses the timers, so
    // the child owns the first use.
    TEST_CASE("the timer thread stays stopped once shutdown stopped it") {
        const int code = in_child([]() -> int {
            if (!coro::process_timers().running()) return NotStartedBefore;
            dstd::shutdown();
            return stay_stopped(Restarted);
        });
        CHECK(code == Ok);
    }

    TEST_CASE("first use after shutdown starts nothing") {
        const int code = in_child([] {
            dstd::shutdown();
            return stay_stopped(StartedAfterShutdown);
        });
        CHECK(code == Ok);
    }

    TEST_CASE("a fork during the shutdown leaves the child stopped timers") {
        const int code = in_child([]() -> int {
            static std::atomic<bool> in_hook{false};
            static std::atomic<bool> go{false};
            if (!coro::process_timers().running()) return NotStartedBefore;
            dstd::add_shutdown_hook(
                dstd::ShutdownStage::CloseStores, []() noexcept {
                    in_hook.store(true);
                    static_cast<void>(eventually([] { return go.load(); }));
                });
            dstd::Thread stops([] { dstd::shutdown(); });
            if (!eventually([] { return in_hook.load(); })) return NotReached;
            const int child = in_child([] { return stay_stopped(Restarted); });
            go.store(true);
            stops.join();
            return child;
        });
        CHECK(code == Ok);
    }

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a shutdown inside the first use leaves the timers stopped") {
        const int code = in_child([] {
            coro::TimerService::set_probe(shut_down_at_first_use);
            auto& timers = coro::process_timers();
            if (!g_reached.load()) return NotReached;
            return timers.running() ? StartedAfterShutdown : Ok;
        });
        CHECK(code == Ok);
    }

#ifndef DFTRACER_UTILS_TSAN_ENABLED
    TEST_CASE("a fork beside the first use leaves the child its own timers") {
        const int code = in_child([]() -> int {
            coro::TimerService::set_probe(hold_first_use);
            dstd::Thread first([] { coro::process_timers(); });
            if (!eventually([] { return g_reached.load(); })) return NotReached;
            const pid_t pid = fork();
            if (pid == 0) {
                ::alarm(20);
                _exit(fires() ? Ok : NeverFired);
            }
            int status = 0;
            waitpid(pid, &status, 0);
            first.join();
            if (!WIFEXITED(status)) return NeverFired;
            if (!g_fork_waits.load()) return ForkDidNotWait;
            return WEXITSTATUS(status);
        });
        CHECK(code == Ok);
    }
#endif
#endif

    // This process uses the timers from here on.
    TEST_CASE("a forked child's process timers fire and stop") {
        REQUIRE(fires());
        // One that is due before the fork and waits for the timer thread: only
        // the parent fires it.
        std::atomic<bool> held{false};
        std::atomic<bool> go{false};
        std::atomic<bool> late{false};
        coro::process_timers().register_timeout(
            std::chrono::milliseconds(0), [&] {
                held.store(true);
                static_cast<void>(eventually([&] { return go.load(); }));
            });
        REQUIRE(eventually([&] { return held.load(); }));
        [[maybe_unused]] const auto id =
            coro::process_timers().register_timeout(
                std::chrono::milliseconds(0), [&] { late.store(true); });
        CHECK(exits_in_child([] { return Ok; }) == Ok);
#ifndef DFTRACER_UTILS_TSAN_ENABLED
        // ThreadSanitizer stops a child of a multi-threaded fork that starts
        // a thread, which this child must.
        CHECK(exits_in_child([&] {
                  if (!fires()) return NeverFired;
                  if (late.load()) return FiredInherited;
                  coro::process_timers().cancel_timeout(id);
                  if (!fires()) return NeverFired;
                  return late.load() ? FiredInherited : Ok;
              }) == Ok);
#endif
        CHECK_FALSE(late.load());
        go.store(true);
        CHECK(eventually([&] { return late.load(); }));
        CHECK(fires());
    }

#ifndef DFTRACER_UTILS_TSAN_ENABLED
    TEST_CASE("a fork inside a callback leaves the child its own timers") {
        CHECK(fork_in_callback(false, false) == Ok);
        CHECK(fork_in_callback(false, true) == Ok);
        CHECK(fork_in_callback(true, false) == Ok);
        CHECK(fork_in_callback(true, true) == Ok);
        CHECK(fires());
    }
#endif
}
