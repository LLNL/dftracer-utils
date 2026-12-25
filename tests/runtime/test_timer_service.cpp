// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/thread_probe.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <mutex>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

// Only a hang reaches this. A slow machine just runs fewer rounds.
constexpr auto DEADLINE = std::chrono::seconds(60);
constexpr auto RUN_FOR = std::chrono::seconds(3);

// A lost wakeup leaves the timer thread parked for good, so a failure would
// otherwise hang the test instead of reporting.
template <typename Fn>
void run_with_deadline(dstd::StringView what, Fn fn) {
    auto done = std::async(std::launch::async, std::move(fn));
    if (done.wait_for(DEADLINE) != std::future_status::ready) {
        std::fprintf(stderr, "%.*s did not finish within the deadline\n",
                     static_cast<int>(what.size()), what.data());
        std::_Exit(1);
    }
    done.get();
}

}  // namespace

TEST_CASE("each timer registered on an idle timer thread fires") {
    int rounds = 0;
    int fired_rounds = 0;
    run_with_deadline("timer rounds", [&] {
        coro::TimerService timers;
        REQUIRE(timers.start().has_value());
        std::mutex m;
        std::condition_variable cv;
        const auto until = dstd::steady_now() + RUN_FOR;
        while (dstd::steady_now() < until) {
            ++rounds;
            bool fired = false;
            timers.register_timeout(std::chrono::microseconds(0), [&] {
                std::lock_guard lock(m);
                fired = true;
                cv.notify_one();
            });
            std::unique_lock lock(m);
            if (!cv.wait_for(lock, std::chrono::seconds(2),
                             [&] { return fired; }))
                break;
            ++fired_rounds;
        }
        timers.stop();
    });
    MESSAGE("rounds: " << rounds);
    CHECK(rounds > 0);
    CHECK(fired_rounds == rounds);
}

TEST_CASE("stop wakes an idle timer thread") {
    run_with_deadline("start and stop", [] {
        const auto until = dstd::steady_now() + RUN_FOR;
        while (dstd::steady_now() < until) {
            coro::TimerService timers;
            CHECK(timers.start().has_value());
            timers.stop();
        }
    });
}

TEST_CASE("a thread start whose block the cap refuses is an error") {
    using namespace dftracer::utils::memory::detail;
    trim(Mode::All);
    const std::size_t old_cap = hard_cap();
    // The block holds the body, so a large body needs fresh backing.
    std::array<char, 256 * 1024> big{};
    big[0] = 1;
    // Plus one: a cap of zero is no cap, and nothing may be backed yet.
    set_hard_cap(backed_total() + 1);
    note_refused(Refused::No);
    auto thread = dstd::Thread::try_start([big] { (void)big[0]; });
    const Refused why = last_refused();
    set_hard_cap(old_cap);
    REQUIRE_FALSE(thread.has_value());
    // The error says what failed, and making it keeps the heap's reason.
    CHECK(thread.error().is(dstd::Condition::OutOfMemory));
    CHECK(thread.error().message() == "cannot create a thread: out of memory");
    CHECK(why == Refused::Cap);
}

TEST_CASE("a first start inside a pool leaves no block in it") {
    using namespace dftracer::utils::memory;
    coro::TimerService timers;
    PoolHandle pool = detail::Manager::get().root().child("first_start");
    REQUIRE(pool);
    {
        detail::Scope inside{*pool};
        REQUIRE(timers.start());
    }
    CHECK(pool->blocks() == 0);
    CHECK(pool->live() == 0);
    pool = PoolHandle{};
    CHECK(timers.running());
    CHECK_FALSE(detail::Manager::get().leaked());
}

namespace {

using RepeatDelay = dstd::Optional<std::chrono::nanoseconds>;

template <class Fn>
bool eventually(Fn done) {
    const auto end = dstd::steady_now() + DEADLINE;
    while (!done()) {
        if (dstd::steady_now() > end) return false;
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    return true;
}

coro::TimerService::TimerId repeat(coro::TimerService& timers,
                                   std::chrono::nanoseconds first,
                                   coro::TimerService::RepeatingCallback fn) {
    const auto id = timers.try_register_repeating(first, std::move(fn));
    REQUIRE(id);
    REQUIRE(*id != coro::TimerService::NO_TIMER);
    return *id;
}

}  // namespace

TEST_CASE("a repeating timeout runs after each delay until it ends itself") {
    coro::TimerService timers;
    REQUIRE(timers.start());
    std::atomic<int> runs{0};
    std::atomic<int> early{0};
    const auto start = dstd::steady_now();
    repeat(timers, std::chrono::milliseconds(1), [&]() -> RepeatDelay {
        // Run n comes 1 + 2 + .. + n ms after the start at the soonest.
        const int n = runs.load() + 1;
        if (dstd::steady_now() - start <
            std::chrono::milliseconds(n * (n + 1) / 2))
            early.fetch_add(1);
        runs.store(n);
        if (n == 5) return dstd::nullopt;
        return std::chrono::milliseconds(n + 1);
    });
    CHECK(eventually([&] { return runs.load() == 5; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    CHECK(runs.load() == 5);
    CHECK(early.load() == 0);
    timers.stop();
}

TEST_CASE("a full cap refuses a repeating timeout only at its registration") {
    using namespace dftracer::utils::memory::detail;
    coro::TimerService timers;
    REQUIRE(timers.start());
    std::atomic<int> runs{0};
    const auto id =
        repeat(timers, std::chrono::milliseconds(1), [&]() -> RepeatDelay {
            runs.fetch_add(1);
            return std::chrono::milliseconds(1);
        });
    CHECK(eventually([&] { return runs.load() >= 3; }));
    dftracer::utils::memory::Pool& general = Manager::get().general();
    trim(Mode::All);
    const std::size_t old_cap = hard_cap();
    const std::size_t blocks = general.blocks();
    const std::size_t live = general.live();
    // No byte more may be backed.
    set_hard_cap(1);
    const int seen = runs.load();
    const bool goes_on = eventually([&] { return runs.load() >= seen + 20; });
    const std::size_t blocks_after = general.blocks();
    const std::size_t live_after = general.live();
    set_hard_cap(old_cap);
    CHECK(goes_on);
    CHECK(blocks_after == blocks);
    CHECK(live_after == live);
    timers.cancel_timeout(id);
    timers.stop();
}

TEST_CASE("a cancel ends a repeating timeout between two runs") {
    coro::TimerService timers;
    REQUIRE(timers.start());
    std::atomic<int> runs{0};
    const auto id =
        repeat(timers, std::chrono::milliseconds(0), [&]() -> RepeatDelay {
            runs.fetch_add(1);
            return std::chrono::milliseconds(20);
        });
    CHECK(eventually([&] { return runs.load() == 1; }));
    timers.cancel_timeout(id);
    const int seen = runs.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    CHECK(runs.load() == seen);
    timers.stop();
}

namespace {

// Says when it runs and waits there until it is let go.
struct HeldRun {
    std::atomic<int> runs{0};
    std::atomic<bool> go{false};
    std::atomic<int> gone{0};

    struct Owned {
        HeldRun* run;
        explicit Owned(HeldRun* r) : run(r) {}
        Owned(Owned&& other) noexcept
            : run(std::exchange(other.run, nullptr)) {}
        ~Owned() {
            if (run != nullptr) run->gone.fetch_add(1);
        }
    };
    auto callback() {
        return [owned = Owned(this)]() -> RepeatDelay {
            HeldRun& self = *owned.run;
            self.runs.fetch_add(1);
            static_cast<void>(eventually([&] { return self.go.load(); }));
            return std::chrono::milliseconds(0);
        };
    }
};

}  // namespace

TEST_CASE("a cancel during a run of a repeating timeout is its last run") {
    coro::TimerService timers;
    REQUIRE(timers.start());
    HeldRun held;
    const auto id =
        repeat(timers, std::chrono::milliseconds(0), held.callback());
    REQUIRE(eventually([&] { return held.runs.load() == 1; }));
    timers.cancel_timeout(id);
    held.go.store(true);
    CHECK(eventually([&] { return held.gone.load() == 1; }));
    CHECK(held.runs.load() == 1);
    // Its own cancel, from inside a run, ends it too.
    std::atomic<int> runs{0};
    std::atomic<coro::TimerService::TimerId> self{0};
    self = repeat(timers, std::chrono::milliseconds(1), [&]() -> RepeatDelay {
        static_cast<void>(eventually([&] { return self.load() != 0; }));
        runs.fetch_add(1);
        timers.cancel_timeout(self.load());
        return std::chrono::milliseconds(0);
    });
    CHECK(eventually([&] { return runs.load() == 1; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    CHECK(runs.load() == 1);
    timers.stop();
}

TEST_CASE("a stop during a run of a repeating timeout frees it") {
    coro::TimerService timers;
    REQUIRE(timers.start());
    HeldRun held;
    repeat(timers, std::chrono::milliseconds(0), held.callback());
    REQUIRE(eventually([&] { return held.runs.load() == 1; }));
    dstd::Thread late([&] {
        static_cast<void>(eventually([&] { return !timers.running(); }));
        held.go.store(true);
    });
    timers.stop();
    CHECK(held.runs.load() == 1);
    CHECK(held.gone.load() == 1);
    // A stopped service takes none.
    const auto none = timers.try_register_repeating(
        std::chrono::milliseconds(0), []() -> RepeatDelay { return {}; });
    REQUIRE(none);
    CHECK(*none == coro::TimerService::NO_TIMER);
}

TEST_CASE("repeating and one-shot timeouts run in the order they are due") {
    coro::TimerService timers;
    REQUIRE(timers.start());
    std::mutex m;
    dstd::Vector<int> order;
    const auto note = [&](int what) {
        std::lock_guard lock(m);
        order.push_back(what);
    };
    // A run that is due at once again and again starves no other timeout.
    std::atomic<int> busy{0};
    const auto id =
        repeat(timers, std::chrono::milliseconds(0), [&]() -> RepeatDelay {
            busy.fetch_add(1);
            return std::chrono::nanoseconds(0);
        });
    // One wait for the thread lets every timeout below be due when it goes on.
    timers.register_timeout(std::chrono::milliseconds(0), [] {
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    timers.register_timeout(std::chrono::milliseconds(30), [&] { note(3); });
    repeat(timers, std::chrono::milliseconds(20), [&]() -> RepeatDelay {
        note(2);
        return dstd::nullopt;
    });
    timers.register_timeout(std::chrono::milliseconds(10), [&] { note(1); });
    CHECK(eventually([&] {
        std::lock_guard lock(m);
        return order.size() == 3;
    }));
    timers.cancel_timeout(id);
    timers.stop();
    CHECK(busy.load() > 0);
    CHECK(order == dstd::Vector<int>{1, 2, 3});
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

namespace {

using Probe = coro::TimerService::Probe;

constexpr int NO_PAUSE = -1;

std::atomic<int> g_pause_at{NO_PAUSE};
std::atomic<bool> g_paused{false};
std::atomic<bool> g_waiting{false};
std::atomic<bool> g_go{false};
std::atomic<int> g_begin{0};

bool wait_flag(const std::atomic<bool>& flag) {
    const auto end = dstd::steady_now() + DEADLINE;
    while (!flag.load(std::memory_order_acquire)) {
        if (dstd::steady_now() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

// The first call that reaches the chosen point pauses there until the test
// says go; a start that waits on another tells the test it found it.
void pause_once(Probe point) noexcept {
    int at = static_cast<int>(point);
    if (g_pause_at.compare_exchange_strong(at, NO_PAUSE)) {
        g_paused.store(true, std::memory_order_release);
        static_cast<void>(wait_flag(g_go));
    } else if (point == Probe::Waiting) {
        g_waiting.store(true, std::memory_order_release);
    }
}

// Sets the hook to pause at @p point and clears it when the case ends.
struct PauseAt {
    explicit PauseAt(Probe point) {
        g_paused.store(false);
        g_waiting.store(false);
        g_go.store(false);
        g_begin.store(0);
        g_pause_at.store(static_cast<int>(point));
        coro::TimerService::set_probe(pause_once);
    }
    ~PauseAt() {
        g_go.store(true, std::memory_order_release);
        coro::TimerService::set_probe(nullptr);
        g_pause_at.store(NO_PAUSE);
    }
    PauseAt(const PauseAt&) = delete;
    PauseAt& operator=(const PauseAt&) = delete;
};

struct Counted {
    std::atomic<int>* live;
    explicit Counted(std::atomic<int>* count) : live(count) { ++*live; }
    Counted(const Counted& other) : live(other.live) { ++*live; }
    ~Counted() { --*live; }
};

}  // namespace

TEST_CASE("a start that waits on a failed start gets its failure") {
    coro::TimerService timers;
    dstd::Result<void> first;
    dstd::Result<void> second;
    PauseAt pause(Probe::Starting);
    // Both threads exist before thread creates fail; each starts the
    // service only when told.
    dstd::Thread a([&] {
        while (g_begin.load(std::memory_order_acquire) < 1)
            std::this_thread::yield();
        first = timers.start();
    });
    dstd::Thread b([&] {
        while (g_begin.load(std::memory_order_acquire) < 2)
            std::this_thread::yield();
        second = timers.start();
    });
    // Only the first attempt fails: a second attempt by the waiter would
    // start the thread.
    dstd::detail::fail_thread_creates(1);
    g_begin.store(1, std::memory_order_release);
    REQUIRE(wait_flag(g_paused));
    g_begin.store(2, std::memory_order_release);
    const bool waited = wait_flag(g_waiting);
    g_go.store(true, std::memory_order_release);
    a.join();
    b.join();
    dstd::detail::fail_thread_creates(0);
    REQUIRE(waited);
    CHECK_FALSE(first.has_value());
    CHECK_FALSE(second.has_value());
    CHECK_FALSE(timers.running());
    // A later start tries again.
    CHECK(timers.start().has_value());
    CHECK(timers.running());
}

namespace {

// The first start holds at Starting and the waiter at Waiting, each until the
// test lets it go.
thread_local int t_role = 0;
std::atomic<bool> g_first_held{false};
std::atomic<bool> g_first_go{false};
std::atomic<bool> g_waiter_held{false};
std::atomic<bool> g_waiter_go{false};

void hold_roles(Probe point) noexcept {
    if (point == Probe::Starting && t_role == 1) {
        t_role = 0;
        g_first_held.store(true, std::memory_order_release);
        static_cast<void>(wait_flag(g_first_go));
    } else if (point == Probe::Waiting && t_role == 2) {
        t_role = 0;
        g_waiter_held.store(true, std::memory_order_release);
        static_cast<void>(wait_flag(g_waiter_go));
    }
}

// A fails its start while B waits on it; @p between runs after A ended and
// before B reads its outcome. Returns B's outcome.
template <class Between>
dstd::Result<void> waiter_outcome(coro::TimerService& timers,
                                  dstd::Result<void>& first, Between between) {
    g_first_held.store(false);
    g_first_go.store(false);
    g_waiter_held.store(false);
    g_waiter_go.store(false);
    g_begin.store(0);
    dstd::Result<void> second;
    // Both threads exist before thread creates fail.
    dstd::Thread a([&] {
        while (g_begin.load(std::memory_order_acquire) < 1)
            std::this_thread::yield();
        t_role = 1;
        first = timers.start();
    });
    dstd::Thread b([&] {
        while (g_begin.load(std::memory_order_acquire) < 2)
            std::this_thread::yield();
        t_role = 2;
        second = timers.start();
    });
    coro::TimerService::set_probe(hold_roles);
    dstd::detail::fail_thread_creates(1);
    g_begin.store(1, std::memory_order_release);
    const bool first_held = wait_flag(g_first_held);
    g_begin.store(2, std::memory_order_release);
    const bool waiter_held = wait_flag(g_waiter_held);
    g_first_go.store(true, std::memory_order_release);
    a.join();
    between();
    g_waiter_go.store(true, std::memory_order_release);
    b.join();
    coro::TimerService::set_probe(nullptr);
    dstd::detail::fail_thread_creates(0);
    CHECK(first_held);
    CHECK(waiter_held);
    return second;
}

}  // namespace

TEST_CASE("a waiter keeps its attempt's failure when a later start succeeds") {
    coro::TimerService timers;
    dstd::Result<void> first;
    dstd::Result<void> third;
    const dstd::Result<void> second =
        waiter_outcome(timers, first, [&] { third = timers.start(); });
    CHECK_FALSE(first.has_value());
    CHECK(third.has_value());
    CHECK_FALSE(second.has_value());
    CHECK(timers.running());
}

TEST_CASE("a waiter keeps its attempt's failure across a stop") {
    coro::TimerService timers;
    dstd::Result<void> first;
    const dstd::Result<void> second =
        waiter_outcome(timers, first, [&] { timers.stop(); });
    CHECK_FALSE(first.has_value());
    CHECK_FALSE(second.has_value());
    CHECK_FALSE(timers.running());
}

namespace {

// A holds after its attempt and before its waiters get the outcome. B's stop
// that waits for A, or B's start that joins A's attempt, lets A go.
std::atomic<bool> g_attempt_held{false};
std::atomic<bool> g_attempt_go{false};

void hold_attempt(Probe point) noexcept {
    if (point == Probe::Attempted && t_role == 1) {
        t_role = 0;
        g_attempt_held.store(true, std::memory_order_release);
        static_cast<void>(wait_flag(g_attempt_go));
    } else if ((point == Probe::StopWaits || point == Probe::Waiting) &&
               t_role == 2) {
        t_role = 0;
        g_attempt_go.store(true, std::memory_order_release);
    }
}

}  // namespace

TEST_CASE("a start after a stop runs an attempt of its own") {
    coro::TimerService timers;
    dstd::Result<void> first;
    dstd::Result<void> again;
    bool running_after = false;
    g_attempt_held.store(false);
    g_attempt_go.store(false);
    coro::TimerService::set_probe(hold_attempt);
    dstd::Thread a([&] {
        t_role = 1;
        first = timers.start();
    });
    REQUIRE(wait_flag(g_attempt_held));
    dstd::Thread b([&] {
        t_role = 2;
        timers.stop();
        again = timers.start();
        running_after = timers.running();
    });
    b.join();
    a.join();
    coro::TimerService::set_probe(nullptr);
    CHECK(first.has_value());
    CHECK(again.has_value());
    CHECK(running_after);
    CHECK(timers.running());
    timers.stop();
}

TEST_CASE("a start that a retire overtakes starts nothing") {
    coro::TimerService timers;
    dstd::Result<void> started;
    PauseAt pause(Probe::Checked);
    dstd::Thread a([&] { started = timers.start(); });
    REQUIRE(wait_flag(g_paused));
    // The start passed its first checks and has not taken its lock.
    timers.retire();
    g_go.store(true, std::memory_order_release);
    a.join();
    CHECK(started.has_value());
    CHECK_FALSE(timers.running());
    CHECK(timers.register_timeout(std::chrono::milliseconds(1), [] {}) ==
          coro::TimerService::NO_TIMER);
}

TEST_CASE("a repeating timeout added while the start fails is refused") {
    coro::TimerService timers;
    dstd::Result<void> started;
    PauseAt pause(Probe::Starting);
    dstd::Thread a([&] {
        static_cast<void>(eventually([&] { return g_begin.load() != 0; }));
        started = timers.start();
    });
    dstd::detail::fail_thread_creates(1);
    g_begin.store(1);
    REQUIRE(wait_flag(g_paused));
    // The service says it runs, and it has no thread yet.
    CHECK(timers.running());
    const auto id = timers.try_register_repeating(
        std::chrono::milliseconds(0), []() -> RepeatDelay { return {}; });
    g_go.store(true, std::memory_order_release);
    a.join();
    CHECK_FALSE(started.has_value());
    REQUIRE(id);
    CHECK(*id == coro::TimerService::NO_TIMER);
}

TEST_CASE("a service that never started takes no repeating timeout") {
    static std::atomic<int> made{0};
    coro::TimerService timers;
    const auto add = [&] {
        const auto id = timers.try_register_repeating(
            std::chrono::hours(1), []() -> RepeatDelay { return {}; });
        REQUIRE(id);
        return *id;
    };
    coro::TimerService::set_probe([](Probe point) noexcept {
        if (point == Probe::Adding) ++made;
    });
    CHECK(add() == coro::TimerService::NO_TIMER);
    dstd::detail::fail_thread_creates(1);
    CHECK_FALSE(timers.start());
    CHECK(add() == coro::TimerService::NO_TIMER);
    CHECK(made.load() == 0);
    CHECK(timers.start());
    CHECK(add() != coro::TimerService::NO_TIMER);
    CHECK(made.load() == 1);
    coro::TimerService::set_probe(nullptr);
}

TEST_CASE("a stop discards the timers of a service that never ran") {
    for (const int failed_starts : {0, 1}) {
        coro::TimerService timers;
        std::atomic<int> live{0};
        timers.register_timeout(std::chrono::milliseconds(0),
                                [held = Counted(&live)] { (void)held; });
        CHECK(live.load() == 1);
        dstd::detail::fail_thread_creates(failed_starts);
        if (failed_starts != 0) CHECK_FALSE(timers.start());
        timers.stop();
        CHECK(live.load() == 0);
    }
}

TEST_CASE("a start in a callback never waits on the stop that joins it") {
    run_with_deadline("a stop beside a start in a callback", [] {
        coro::TimerService timers;
        REQUIRE(timers.start());
        std::atomic<bool> runs{false};
        std::atomic<bool> started{false};
        timers.register_timeout(std::chrono::milliseconds(0), [&] {
            runs.store(true);
            if (eventually([&] { return !timers.running(); }))
                started.store(timers.start().has_value());
        });
        REQUIRE(wait_flag(runs));
        timers.stop();
        CHECK(started.load());
    });
}

TEST_CASE("a start in a callback never waits on the start of its thread") {
    coro::TimerService timers;
    std::atomic<bool> started{false};
    timers.register_timeout(std::chrono::milliseconds(0),
                            [&] { started.store(timers.start().has_value()); });
    PauseAt pause(Probe::Threaded);
    dstd::Thread a([&] { CHECK(timers.start()); });
    REQUIRE(wait_flag(g_paused));
    // One that waits here can meet a retire that joins its thread.
    CHECK(eventually([&] { return started.load() || g_waiting.load(); }));
    CHECK_FALSE(g_waiting.load());
    g_go.store(true, std::memory_order_release);
    a.join();
}

TEST_CASE("a timer added while the service stops is refused") {
    coro::TimerService timers;
    REQUIRE(timers.start().has_value());
    std::atomic<int> live{0};
    coro::TimerService::TimerId id = 1;
    {
        PauseAt pause(Probe::Adding);
        dstd::Thread a([&] {
            Counted held(&live);
            id = timers.register_timeout(std::chrono::hours(1),
                                         [held] { (void)held; });
        });
        REQUIRE(wait_flag(g_paused));
        // The timer is made and not linked: the stop frees what it finds.
        timers.stop();
        g_go.store(true, std::memory_order_release);
        a.join();
    }
    CHECK(id == coro::TimerService::NO_TIMER);
    CHECK(live.load() == 0);
    // After a new start a timer goes in and fires.
    REQUIRE(timers.start().has_value());
    std::atomic<bool> fired{false};
    CHECK(timers.register_timeout(std::chrono::microseconds(0), [&] {
        fired.store(true, std::memory_order_release);
    }) != coro::TimerService::NO_TIMER);
    CHECK(wait_flag(fired));
    timers.stop();
}

#endif
