// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/reserve_async.h>
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/thread_probe.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <random>
#include <string_view>
#include <thread>
#include <utility>

#if DFTRACER_UTILS_TEST_PROBES
#include <runtime/cap_wait.h>
#endif

using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace std::chrono_literals;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
// Past the per-thread batching bound, so it reaches the pool counters at once.
constexpr std::size_t BIG_BLOCK = std::size_t{3} << 19;
constexpr std::size_t ALIGN = 16;

using Clock = std::chrono::steady_clock;

// Construct it after the Runtime: the first Runtime applies the memory
// configuration from the environment.
struct Budget {
    explicit Budget(std::size_t bytes) {
        memory::Config c;
        c.budget = bytes;
        memory::configure(c);
    }
    ~Budget() { memory::configure(memory::Config{}); }
};

memory::Pool& root() { return memory::detail::Manager::get().root(); }

memory::PoolHandle open_pool(dstd::StringView name) {
    memory::PoolHandle pool = root().child(name);
    REQUIRE(pool);
    return pool;
}

template <typename Make>
auto under(memory::Pool& pool, Make make) {
    memory::detail::Scope scope{pool};
    return make();
}

struct Outcome {
    memory::Status status = memory::Status::Pending;
    std::size_t bytes = 0;
    coro::Executor* resumed_on = nullptr;
    dstd::Thread::Id thread;
    Clock::duration waited{};
    void* block = nullptr;
};

CoroTask<void> wait_for(memory::Pool* pool, std::size_t bytes,
                        Clock::time_point deadline, Outcome* out,
                        std::atomic<bool>* about_to_wait) {
    if (about_to_wait != nullptr) {
        about_to_wait->store(true, std::memory_order_release);
    }
    const Clock::time_point start = dstd::steady_now();
    ReserveAsync::Result r = co_await reserve_async(*pool, bytes, deadline);
    out->waited = dstd::steady_now() - start;
    out->resumed_on = coro::Executor::current();
    out->thread = dstd::Thread::current_id();
    if (r) {
        out->status = memory::Status::Ok;
        out->bytes = r->bytes();
        out->block = memory::detail::allocate(BIG_BLOCK, ALIGN);
    } else {
        out->status = r.error();
    }
}

CoroTask<void> release_later(memory::Reservation* held,
                             std::atomic<bool>* about_to_wait) {
    while (!about_to_wait->load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(20ms);
    held->release();
    co_return;
}

struct Bare {
    struct promise_type {
        Bare get_return_object() {
            return Bare{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
    std::coroutine_handle<promise_type> handle;
};

struct Alive {
    std::atomic<int>* count;
    explicit Alive(std::atomic<int>* c) : count(c) { count->fetch_add(1); }
    ~Alive() { count->fetch_sub(1); }
};

Bare wait_in_bare(memory::Pool* pool, std::size_t bytes,
                  Clock::time_point deadline, std::atomic<int>* alive,
                  std::atomic<bool>* resumed) {
    Alive guard{alive};
    ReserveAsync::Result r = co_await reserve_async(*pool, bytes, deadline);
    resumed->store(true);
    r.discard();
}

CoroTask<void> start_and_destroy(memory::Pool* pool, std::size_t bytes,
                                 Clock::time_point deadline,
                                 std::atomic<int>* alive,
                                 std::atomic<bool>* resumed, bool* suspended) {
    Bare bare = wait_in_bare(pool, bytes, deadline, alive, resumed);
    *suspended = !bare.handle.done();
    bare.handle.destroy();
    co_return;
}

/// A runtime of two threads, a budget of 64 MiB that the pool "holds" has
/// reserved in full, and the pool "task" to wait in.
struct Crowded {
    Crowded() { REQUIRE(held); }

    Runtime rt{2};
    Budget budget{64 * MIB};
    memory::PoolHandle holds = open_pool("holds");
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation held =
        memory::detail::PoolAccess::reserve(*holds, 64 * MIB);
};

// A budget with room for the request and a hard cap with room for only
// @p room more bytes. Construct it after the Runtime, as Budget.
struct CapWithoutRoom {
    explicit CapWithoutRoom(std::size_t room) {
        memory::detail::set_fallible_reserve_max(0);
        memory::Config c;
        c.budget = 256 * MIB;
        c.hard_cap = memory::detail::backed_total() + room;
        memory::configure(c);
    }
    ~CapWithoutRoom() {
        memory::configure(memory::Config{});
        memory::detail::set_fallible_reserve_max(64 * MIB);
    }
    CapWithoutRoom(const CapWithoutRoom&) = delete;
    CapWithoutRoom& operator=(const CapWithoutRoom&) = delete;
};

struct ReadyOutcome {
    bool on_executor = false;
    bool ready = false;
    memory::Status status = memory::Status::Pending;
};

// Drives the awaitable by hand: a ready result never reaches await_suspend,
// so nothing is allocated or parked for the wait.
CoroTask<void> ready_at_cap(memory::Pool* pool, std::size_t bytes,
                            ReadyOutcome* out) {
    out->on_executor = coro::Executor::current() != nullptr &&
                       coro::Executor::current()->runs_remote_wakeups();
    ReserveAsync wait = reserve_async(*pool, bytes, Clock::time_point::max());
    out->ready = wait.await_ready();
    if (!out->ready) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

struct SetupOutcome {
    bool ready = true;
    bool suspended = true;
    memory::Status status = memory::Status::Pending;
};

CoroTask<void> map_cache() {
    memory::detail::deallocate(
        memory::detail::allocate(64, alignof(std::max_align_t)));
    co_return;
}

// One worker, with its cache page mapped before the cap: a second worker
// could map its page or give back credit while the cap is set.
void warm_worker(Runtime& rt) {
    dftu_utils_test::ok(rt.submit(map_cache()).get());
}

// Drives the awaitable by hand: a hard cap with @p room left is set after
// await_ready() found no room and before await_suspend() builds the wait.
CoroTask<void> cap_before_suspend(memory::Pool* pool, std::size_t bytes,
                                  std::size_t room, SetupOutcome* out) {
    ReserveAsync wait = reserve_async(*pool, bytes, Clock::time_point::max());
    out->ready = wait.await_ready();
    if (out->ready) co_return;
    memory::detail::set_fallible_reserve_max(0);
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() + room);
    out->suspended = wait.await_suspend(std::noop_coroutine());
    memory::detail::set_hard_cap(0);
    memory::detail::set_fallible_reserve_max(64 * MIB);
    if (out->suspended) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

void check_cap_before_suspend(std::size_t room) {
    Runtime rt(1);
    warm_worker(rt);
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation full = pool->try_reserve(48 * MIB);
    REQUIRE(full);
    SetupOutcome out;
    dftu_utils_test::ok(
        rt.submit(cap_before_suspend(pool.get(), 32 * MIB, room, &out)).get());
    CHECK_FALSE(out.ready);
    if (memory::detail::active_backend() == memory::Backend::System) {
        // Every block meets the cap: the wait's memory is refused.
        CHECK_FALSE(out.suspended);
        CHECK(out.status == memory::Status::OverCap);
    } else {
        // A small block may reuse a backed page; the budget then keeps the
        // waiter listed. Either way nothing ends the process.
        CHECK((out.suspended || out.status == memory::Status::OverCap));
    }
    full.release();
    CHECK(root().reserved() == 0);
}

#if DFTRACER_UTILS_TEST_PROBES
// The bytes a system block of @p size backs under the cap.
constexpr std::size_t system_block(std::size_t size, std::size_t align) {
    return (align > memory::detail::SYSTEM_HEADER_SIZE
                ? align
                : memory::detail::SYSTEM_HEADER_SIZE) +
           size;
}

// Room for the wait state and the node of a wait, not for its repeating look.
constexpr std::size_t WAIT_WITHOUT_RETRY =
    system_block(coro::detail::WAIT_STATE_BLOCK, alignof(std::max_align_t)) +
    system_block(sizeof(memory::detail::ReserveWait),
                 alignof(memory::detail::ReserveWait));

// Room for every block of a timed wait but its deadline timer: those, the look
// and the park entry.
constexpr std::size_t WAIT_WITHOUT_TIMER =
    WAIT_WITHOUT_RETRY +
    system_block(TimerService::REPEATING_BLOCK, alignof(std::max_align_t)) +
    system_block(sizeof(coro::detail::ParkNode),
                 __STDCPP_DEFAULT_NEW_ALIGNMENT__);

// Counts the cap reads of this thread. At read t_clear_at, after its
// allocation took the cap, it clears the cap.
thread_local int t_reads = 0;
thread_local int t_clear_at = 0;

void count_reads(memory::detail::CapProbe point) noexcept {
    if (point != memory::detail::CapProbe::CapRead) return;
    if (++t_reads == t_clear_at) memory::detail::set_hard_cap(0);
}

struct TimedOutcome {
    bool timers = false;
    bool ready = true;
    bool suspended = true;
    int reads = 0;
    memory::Status status = memory::Status::Pending;
};

// Drives a wait with a deadline by hand: a hard cap with @p room left is set
// after await_ready() found no room, and read @p clear_at of the wait's
// blocks clears it.
CoroTask<void> timed_at_cap(memory::Pool* pool, std::size_t bytes,
                            std::size_t room, int clear_at, TimedOutcome* out) {
    Executor* exec = Executor::current();
    TimerService& timers =
        exec->timers() != nullptr ? *exec->timers() : process_timers();
    // The timer thread starts before the cap, so only the blocks of the timers
    // meet it.
    out->timers = static_cast<bool>(timers.start());
    ReserveAsync wait = reserve_async(*pool, bytes, dstd::steady_now() + 60s);
    out->ready = wait.await_ready();
    if (out->ready) co_return;
    memory::detail::set_fallible_reserve_max(0);
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() + room);
    t_reads = 0;
    t_clear_at = clear_at;
    memory::detail::set_cap_probe(count_reads);
    out->suspended = wait.await_suspend(std::noop_coroutine());
    memory::detail::set_cap_probe(nullptr);
    out->reads = t_reads;
    t_clear_at = 0;
    memory::detail::set_hard_cap(0);
    memory::detail::set_fallible_reserve_max(64 * MIB);
    if (out->suspended) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

// Drives the awaitable by hand: a hard cap with @p room beside the backed
// bytes and the open reservations is set on the worker before await_ready().
CoroTask<void> ready_with_room(memory::Pool* pool, std::size_t bytes,
                               std::size_t room, ReadyOutcome* out) {
    out->on_executor = coro::Executor::current() != nullptr &&
                       coro::Executor::current()->runs_remote_wakeups();
    ReserveAsync wait = reserve_async(*pool, bytes, Clock::time_point::max());
    memory::detail::set_fallible_reserve_max(0);
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() +
                                 memory::detail::admitted_reservations() +
                                 room);
    out->ready = wait.await_ready();
    memory::detail::set_hard_cap(0);
    memory::detail::set_fallible_reserve_max(64 * MIB);
    if (!out->ready) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

// Drives the awaitable by hand: a hard cap with 1 MiB of room and a request
// one byte past the cap that fallible requests meet.
CoroTask<void> ready_past_cap(memory::Pool* pool, ReadyOutcome* out) {
    out->on_executor = coro::Executor::current() != nullptr &&
                       coro::Executor::current()->runs_remote_wakeups();
    memory::detail::set_fallible_reserve_max(0);
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() +
                                 memory::detail::admitted_reservations() + MIB);
    ReserveAsync wait = reserve_async(
        *pool, memory::detail::reservation_cap() + 1, Clock::time_point::max());
    out->ready = wait.await_ready();
    memory::detail::set_hard_cap(0);
    memory::detail::set_fallible_reserve_max(64 * MIB);
    if (!out->ready) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

// As ready_past_cap(), with a budget the request passes as well.
CoroTask<void> ready_past_cap_and_budget(memory::Pool* pool,
                                         ReadyOutcome* out) {
    out->on_executor = coro::Executor::current() != nullptr &&
                       coro::Executor::current()->runs_remote_wakeups();
    memory::detail::set_fallible_reserve_max(0);
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() +
                                 memory::detail::admitted_reservations() + MIB);
    const std::size_t cap = memory::detail::reservation_cap();
    memory::detail::Manager& m = memory::detail::Manager::get();
    const std::size_t budget0 = m.budget();
    m.set_budget(cap);
    ReserveAsync wait = reserve_async(*pool, cap + 1, Clock::time_point::max());
    out->ready = wait.await_ready();
    m.set_budget(budget0);
    memory::detail::set_hard_cap(0);
    memory::detail::set_fallible_reserve_max(64 * MIB);
    if (!out->ready) co_return;
    ReserveAsync::Result r = wait.await_resume();
    out->status = r ? memory::Status::Ok : r.error();
}

TimedOutcome check_timed_at_cap(std::size_t room, int clear_at) {
    Runtime rt(1);
    warm_worker(rt);
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation full = pool->try_reserve(48 * MIB);
    REQUIRE(full);
    TimedOutcome out;
    dftu_utils_test::ok(
        rt.submit(timed_at_cap(pool.get(), 32 * MIB, room, clear_at, &out))
            .get());
    CHECK(out.timers);
    CHECK_FALSE(out.ready);
    if (memory::detail::active_backend() == memory::Backend::System) {
        CHECK_FALSE(out.suspended);
        CHECK(out.status == memory::Status::OverCap);
    } else {
        // A small block may reuse a backed page. Either way nothing ends the
        // process.
        CHECK((out.suspended || out.status == memory::Status::OverCap));
    }
    full.release();
    CHECK(root().reserved() == 0);
    return out;
}
#endif

}  // namespace

TEST_CASE("a cap set before the wait is built refuses its memory") {
    check_cap_before_suspend(0);
}

TEST_CASE("a refused wait node keeps its own refusal") {
    // Room for the wait state's block, not for the node after it.
    check_cap_before_suspend(memory::detail::active_backend() ==
                                     memory::Backend::System
                                 ? memory::detail::SYSTEM_HEADER_SIZE +
                                       coro::detail::WAIT_STATE_BLOCK
                                 : 0);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a timer that does not fit the cap ends the wait with its refusal") {
    const TimedOutcome out = check_timed_at_cap(WAIT_WITHOUT_TIMER, 0);
    if (memory::detail::active_backend() == memory::Backend::System) {
        // The wait state, the node, the look, the park entry and the timer
        // each read the cap once, so the timer's block was the one refused.
        CHECK(out.reads >= 5);
    }
}

TEST_CASE("a look that does not fit the cap refuses the wait unlisted") {
    const TimedOutcome out = check_timed_at_cap(WAIT_WITHOUT_RETRY, 0);
    if (memory::detail::active_backend() == memory::Backend::System)
        CHECK(out.reads == 3);
}

TEST_CASE("a refused block keeps the cap it read when the cap clears after") {
    // The wait state's block, then the node's.
    check_timed_at_cap(0, 1);
    check_timed_at_cap(
        system_block(coro::detail::WAIT_STATE_BLOCK, alignof(std::max_align_t)),
        2);
}

TEST_CASE("a refused timer keeps the cap it read when the cap clears after") {
    const TimedOutcome first = check_timed_at_cap(WAIT_WITHOUT_TIMER, 0);
    if (memory::detail::active_backend() != memory::Backend::System) return;
    // The last read is the timer's.
    check_timed_at_cap(WAIT_WITHOUT_TIMER, first.reads);
}

TEST_CASE("a request past the whole cap ends the wait at once") {
    Runtime rt(1);
    warm_worker(rt);
    memory::PoolHandle pool = open_pool("task");
    ReadyOutcome out;
    dftu_utils_test::ok(rt.submit(ready_past_cap(pool.get(), &out)).get());
    CHECK(out.on_executor);
    CHECK(out.ready);
    CHECK(out.status == memory::Status::OverCap);
    CHECK(root().reserved() == 0);
}

TEST_CASE("a request past the whole cap and the budget ends the wait at once") {
    Runtime rt(1);
    warm_worker(rt);
    memory::PoolHandle pool = open_pool("task");
    ReadyOutcome out;
    dftu_utils_test::ok(
        rt.submit(ready_past_cap_and_budget(pool.get(), &out)).get());
    // The cap is named before the budget, so nothing is set up to wait.
    CHECK(out.on_executor);
    CHECK(out.ready);
    CHECK(out.status == memory::Status::OverCap);
    CHECK(root().reserved() == 0);
}

TEST_CASE("a cap refusal inside its pool's rounding waits for room") {
    Runtime rt(1);
    warm_worker(rt);
    memory::PoolHandle parent =
        root().child("full", memory::PoolKind::Scratch, {MIB});
    REQUIRE(parent);
    memory::PoolHandle pool = parent->child("task");
    REQUIRE(pool);
    // One byte rounds the pool to 1 MiB, the whole parent limit: half a MiB
    // more fits the rounding, so only the cap refuses it.
    memory::Reservation one = pool->try_reserve(1);
    REQUIRE(one);
    REQUIRE(parent->reserved() == MIB);
    // Its cap room keeps the cap above the request, so a release can fit it.
    memory::Reservation filler = root().try_reserve(MIB);
    REQUIRE(filler);
    ReadyOutcome out;
    dftu_utils_test::ok(
        rt.submit(ready_with_room(pool.get(), MIB / 2, MIB / 16, &out)).get());
    // A release can give the cap room back, so the request waits.
    CHECK(out.on_executor);
    CHECK_FALSE(out.ready);
    filler.release();
    one.release();
    CHECK(root().reserved() == 0);
}
#endif

TEST_CASE("a waiter with room gets its bytes without waiting") {
    Runtime rt(2);
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    Outcome out;
    dftu_utils_test::ok(
        rt.submit(wait_for(pool.get(), 8 * MIB, dstd::steady_now() + 10s, &out,
                           nullptr))
            .get());
    CHECK(out.status == memory::Status::Ok);
    CHECK(out.bytes == 8 * MIB);
    CHECK(root().reserved() == 0);
    memory::detail::deallocate(out.block, BIG_BLOCK);
}

TEST_CASE("a request that can never fit fails at once") {
    Runtime rt(2);
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    Outcome out;
    auto start = dstd::steady_now();
    dftu_utils_test::ok(
        rt.submit(wait_for(pool.get(), 128 * MIB, dstd::steady_now() + 10s,
                           &out, nullptr))
            .get());
    CHECK(out.status == memory::Status::OverBudget);
    CHECK(dstd::steady_now() - start < 5s);
}

TEST_CASE("a waiter resumes on its executor when another task releases") {
    Crowded crowded;
    auto& [rt, budget, holds, pool, held] = crowded;

    Outcome out;
    std::atomic<bool> about_to_wait{false};
    CoroTask<void> waiter = under(*pool, [&] {
        return wait_for(pool.get(), 32 * MIB, Clock::time_point::max(), &out,
                        &about_to_wait);
    });
    TaskHandle w = rt.submit(std::move(waiter));
    CoroTask<void> releaser =
        under(*holds, [&] { return release_later(&held, &about_to_wait); });
    dftu_utils_test::ok(rt.submit(std::move(releaser)).get());
    dftu_utils_test::ok(w.get());

    CHECK(out.status == memory::Status::Ok);
    CHECK(out.bytes == 32 * MIB);
    CHECK(out.waited >= 10ms);
    CHECK(out.resumed_on == rt.executor());
    CHECK(pool->blocks() == 1);
    CHECK(holds->blocks() == 0);
    CHECK(root().reserved() == 0);
    memory::detail::deallocate(out.block, BIG_BLOCK);
}

TEST_CASE("a release from a plain thread does not resume the waiter inline") {
    Crowded crowded;
    auto& [rt, budget, holds, pool, held] = crowded;

    Outcome out;
    std::atomic<bool> about_to_wait{false};
    TaskHandle w = rt.submit(wait_for(
        pool.get(), 16 * MIB, dstd::steady_now() + 30s, &out, &about_to_wait));
    dstd::Thread::Id releaser;
    dstd::Thread t([&] {
        releaser = dstd::Thread::current_id();
        while (!about_to_wait.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(20ms);
        held.release();
    });
    t.join();
    dftu_utils_test::ok(w.get());

    CHECK(out.status == memory::Status::Ok);
    CHECK(out.waited >= 10ms);
    CHECK(out.resumed_on == rt.executor());
    CHECK(out.thread != releaser);
    memory::detail::deallocate(out.block, BIG_BLOCK);
}

TEST_CASE("a waiter times out and the later release skips it") {
    Crowded crowded;
    auto& [rt, budget, holds, pool, held] = crowded;

    Outcome out;
    auto start = dstd::steady_now();
    dftu_utils_test::ok(
        rt.submit(wait_for(pool.get(), 32 * MIB, dstd::steady_now() + 50ms,
                           &out, nullptr))
            .get());
    CHECK(out.status == memory::Status::OverBudget);
    CHECK(dstd::steady_now() - start >= 50ms);
    CHECK(out.resumed_on == rt.executor());

    held.release();
    CHECK(root().reserved() == 0);
    CHECK(pool->reserved() == 0);
}

TEST_CASE("a blocking get() on its own run loop does not wait") {
    Budget budget(64 * MIB);
    memory::PoolHandle holds = open_pool("holds");
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation held =
        memory::detail::PoolAccess::reserve(*holds, 64 * MIB);
    REQUIRE(held);

    Outcome out;
    CoroTask<void> task =
        wait_for(pool.get(), 32 * MIB, dstd::steady_now() + 10s, &out, nullptr);
    CHECK_NOTHROW(dftu_utils_test::run_here(std::move(task)));
    CHECK(out.status != memory::Status::Ok);
    CHECK(out.waited < 5s);
    CHECK(root().reserved() == 64 * MIB);
}

TEST_CASE("a frame destroyed while it waits leaks nothing") {
    Runtime rt(ExecutorConfig{.thread_count = 2, .task_history = 0}, false);
    Budget budget(64 * MIB);
    memory::PoolHandle holds = open_pool("holds");
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation held =
        memory::detail::PoolAccess::reserve(*holds, 64 * MIB);
    REQUIRE(held);

    std::atomic<int> alive{0};
    std::atomic<bool> resumed{false};
    bool suspended = false;
    memory::Pool& general = memory::detail::Manager::get().general();
    std::atomic<bool> warm{false};
    dftu_utils_test::ok(
        rt.submit(start_and_destroy(pool.get(), 0, dstd::steady_now() + 50ms,
                                    &alive, &warm, &suspended))
            .get());
    REQUIRE(warm.load());
    // The warm-up task's last frees run on a worker after get() returns, so
    // the count is taken once two reads 50 ms apart agree.
    std::size_t before = general.blocks();
    const auto steady = dstd::steady_now() + 2s;
    for (std::size_t next = before; dstd::steady_now() < steady;
         before = next) {
        std::this_thread::sleep_for(50ms);
        next = general.blocks();
        if (next == before) break;
    }
    dftu_utils_test::ok(
        rt.submit(start_and_destroy(pool.get(), 32 * MIB,
                                    dstd::steady_now() + 50ms, &alive, &resumed,
                                    &suspended))
            .get());
    CHECK(suspended);
    CHECK(alive.load() == 0);

    held.release();
    std::this_thread::sleep_for(100ms);
    CHECK(!resumed.load());
    CHECK(root().reserved() == 0);
    // A leaked block never comes back, while one another thread frees late
    // does. The check reads the same value that ended the wait.
    const auto settle = dstd::steady_now() + 5s;
    std::size_t after = general.blocks();
    while (after > before && dstd::steady_now() < settle) {
        std::this_thread::sleep_for(10ms);
        after = general.blocks();
    }
    CHECK(after <= before);
}

TEST_CASE("many waiters on several workers end exact") {
    constexpr int TASKS = 32;
    constexpr int ROUNDS = 20;
    constexpr std::size_t SIZES[] = {8 * MIB, 16 * MIB, 32 * MIB, 48 * MIB};
    Runtime rt(4);
    Budget budget(64 * MIB);
    dstd::Vector<memory::PoolHandle> pools;
    for (int i = 0; i < TASKS; ++i) pools.push_back(open_pool("t"));

    std::atomic<int> granted{0};
    std::atomic<int> timed_out{0};
    std::atomic<int> bad{0};
    auto worker = [&](memory::Pool* pool, unsigned seed) -> CoroTask<void> {
        std::mt19937_64 rng(seed);
        for (int i = 0; i < ROUNDS; ++i) {
            std::size_t size = SIZES[rng() % 4];
            Clock::time_point deadline =
                rng() % 4 == 0 ? Clock::time_point::max()
                               : dstd::steady_now() +
                                     std::chrono::milliseconds(1 + rng() % 5);
            ReserveAsync::Result r =
                co_await reserve_async(*pool, size, deadline);
            if (coro::Executor::current() == nullptr) {
                bad.fetch_add(1, std::memory_order_relaxed);
            }
            if (r) {
                if (r->bytes() != size) {
                    bad.fetch_add(1, std::memory_order_relaxed);
                }
                granted.fetch_add(1, std::memory_order_relaxed);
                std::this_thread::sleep_for(200us);
                co_await yield();
            } else if (r.error() == memory::Status::OverBudget) {
                timed_out.fetch_add(1, std::memory_order_relaxed);
            } else {
                bad.fetch_add(1, std::memory_order_relaxed);
            }
        }
    };
    dstd::Vector<TaskHandle> handles;
    for (int i = 0; i < TASKS; ++i) {
        handles.push_back(
            rt.submit(worker(pools[static_cast<std::size_t>(i)].get(),
                             static_cast<unsigned>(100 + i))));
    }
    for (TaskHandle& h : handles) dftu_utils_test::ok(h.get());

    CHECK(bad.load() == 0);
    CHECK(granted.load() + timed_out.load() == TASKS * ROUNDS);
    CHECK(granted.load() > 0);
    CHECK(timed_out.load() > 0);
    CHECK(root().reserved() == 0);
}

TEST_CASE("a cap refusal ends the wait before it suspends") {
    Runtime rt(2);
    CapWithoutRoom cap(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    ReadyOutcome out;
    dftu_utils_test::ok(
        rt.submit(ready_at_cap(pool.get(), 128 * MIB, &out)).get());
    CHECK(out.on_executor);
    CHECK(out.ready);
    CHECK(out.status == memory::Status::OverCap);
    CHECK(root().reserved() == 0);
}

TEST_CASE("a waiter with no deadline gets the cap refusal at once") {
    Runtime rt(2);
    CapWithoutRoom cap(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    Outcome out;
    auto start = dstd::steady_now();
    dftu_utils_test::ok(
        rt.submit(wait_for(pool.get(), 128 * MIB, Clock::time_point::max(),
                           &out, nullptr))
            .get());
    CHECK(out.status == memory::Status::OverCap);
    CHECK(dstd::steady_now() - start < 5s);
    CHECK(root().reserved() == 0);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

// Wakes remote waiters and has timers, which a test starts. The test resumes
// the posted frame by hand.
struct ColdExecutor final : Executor {
    std::atomic<int> posted{0};
    TimerService service;
    TimerService* own = &service;
    dstd::SharedPtr<std::atomic<bool>> stopping;

    void post(std::coroutine_handle<>) noexcept override {
        posted.fetch_add(1, std::memory_order_acq_rel);
    }
    TimerService* timers() noexcept override { return own; }
    dstd::SharedPtr<std::atomic<bool>> shutdown_token() const override {
        return stopping;
    }
};

// The status of a wait that never lists its node, else Pending.
memory::Status unlisted_status(memory::Pool& pool, std::size_t bytes,
                               Clock::time_point deadline) {
    ReserveAsync wait = reserve_async(pool, bytes, deadline);
    if (wait.await_ready() || wait.await_suspend(std::noop_coroutine()))
        return memory::Status::Pending;
    ReserveAsync::Result none = wait.await_resume();
    return none ? memory::Status::Ok : none.error();
}

}  // namespace

TEST_CASE("a wait that no timer would look at is never listed") {
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    memory::Reservation full = pool->try_reserve(48 * MIB);
    REQUIRE(full);
    ColdExecutor exec;
    CurrentScope bind(exec);
    const auto check = [&](memory::Status want) {
        for (const Clock::time_point deadline :
             {Clock::time_point::max(), dstd::steady_now() + 60s})
            CHECK(unlisted_status(*pool, 32 * MIB, deadline) == want);
    };
    // No timers at all, timers that never started, and stopped ones.
    exec.own = nullptr;
    check(memory::Status::OverBudget);
    exec.own = &exec.service;
    check(memory::Status::OverBudget);
    REQUIRE(exec.service.start());
    exec.service.stop();
    check(memory::Status::OverBudget);
    CHECK_FALSE(exec.service.running());
    // As the executor shuts down, that is why.
    exec.stopping = dstd::make_shared<std::atomic<bool>>(true);
    check(memory::Status::Cancelled);
    exec.service.retire();
    check(memory::Status::Cancelled);
    CHECK(exec.posted.load() == 0);
    full.release();
    CHECK(exec.posted.load() == 0);
    CHECK(root().reserved() == 0);
}

// In a fresh process, so no timer thread runs yet.
TEST_CASE("cold executor: a wait with no timer thread ends" * doctest::skip()) {
    fresh_process::announce();
    memory::Config c;
    c.budget = 64 * MIB;
    memory::configure(c);
    {
        memory::PoolHandle pool = open_pool("task");
        memory::Reservation full = pool->try_reserve(48 * MIB);
        REQUIRE(full);
        ColdExecutor exec;
        CurrentScope bind(exec);
        // With no thread for its timers the wait ends with a status, with no
        // deadline and with one, and the process goes on.
        dstd::detail::fail_thread_creates(1);
        CHECK_FALSE(exec.service.start());
        for (const Clock::time_point deadline :
             {Clock::time_point::max(), dstd::steady_now() + 60s})
            CHECK(unlisted_status(*pool, 32 * MIB, deadline) ==
                  memory::Status::OverBudget);
        CHECK(exec.posted.load() == 0);

        // Once they run, a wait is listed.
        dstd::detail::fail_thread_creates(0);
        REQUIRE(exec.service.start());
        ReserveAsync endless =
            reserve_async(*pool, 32 * MIB, Clock::time_point::max());
        REQUIRE_FALSE(endless.await_ready());
        REQUIRE(endless.await_suspend(std::noop_coroutine()));
        full.release();
        CHECK(exec.posted.load() == 1);
        ReserveAsync::Result granted = endless.await_resume();
        REQUIRE(granted);
        // 32 MiB held: 48 MiB more does not fit.
        full = std::move(*granted);

        ReserveAsync timed =
            reserve_async(*pool, 48 * MIB, dstd::steady_now() + 50ms);
        REQUIRE_FALSE(timed.await_ready());
        CHECK(timed.await_suspend(std::noop_coroutine()));
        CHECK(cap_wait::until([&] { return exec.posted.load() == 2; }));
        ReserveAsync::Result late = timed.await_resume();
        REQUIRE_FALSE(late);
        CHECK(late.error() == memory::Status::OverBudget);
        full.release();
    }
    memory::configure(memory::Config{});
}

TEST_CASE("a cold executor waits with and without a deadline") {
    CHECK(fresh_process::run("cold executor: a wait with no timer thread ends",
                             60000)
              .ok());
}

namespace {

// Its unpark lets the owner of the timers go and gives room to every waiter.
struct EndsAtUnpark final : Executor {
    dstd::UniquePtr<TimerService> service;
    memory::Reservation held;
    int parked = 0;
    int posted = 0;

    EndsAtUnpark() : service(dstd::make_unique<TimerService>()) {}
    void post(std::coroutine_handle<>) noexcept override { ++posted; }
    TimerService* timers() noexcept override { return service.get(); }
    coro::detail::ParkNode* park(void*,
                                 coro::detail::ParkCancelFn) noexcept override {
        ++parked;
        return reinterpret_cast<coro::detail::ParkNode*>(this);
    }
    void unpark(coro::detail::ParkNode*) noexcept override {
        --parked;
        held.release();
        service.reset();
    }
};

}  // namespace

TEST_CASE("a destroyed wait is off its timers before it is unparked") {
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    EndsAtUnpark exec;
    CurrentScope bind(exec);
    REQUIRE(exec.service->start());
    exec.held = pool->try_reserve(48 * MIB);
    REQUIRE(exec.held);
    {
        ReserveAsync wait =
            reserve_async(*pool, 32 * MIB, dstd::steady_now() + 60s);
        REQUIRE_FALSE(wait.await_ready());
        REQUIRE(wait.await_suspend(std::noop_coroutine()));
        CHECK(exec.parked == 1);
    }
    CHECK(exec.parked == 0);
    CHECK_FALSE(exec.service);
    // Nothing granted a wait whose frame is gone.
    CHECK(exec.posted == 0);
    CHECK(root().reserved() == 0);
}

TEST_CASE("a granted wait is off its timers before it is unparked") {
    Budget budget(64 * MIB);
    memory::PoolHandle pool = open_pool("task");
    EndsAtUnpark exec;
    CurrentScope bind(exec);
    REQUIRE(exec.service->start());
    exec.held = pool->try_reserve(48 * MIB);
    REQUIRE(exec.held);
    ReserveAsync wait =
        reserve_async(*pool, 32 * MIB, dstd::steady_now() + 60s);
    REQUIRE_FALSE(wait.await_ready());
    REQUIRE(wait.await_suspend(std::noop_coroutine()));
    exec.held.release();
    REQUIRE(exec.posted == 1);
    ReserveAsync::Result got = wait.await_resume();
    CHECK(got);
    CHECK(exec.parked == 0);
    CHECK_FALSE(exec.service);
}

namespace {

using cap_wait::Blocks;
using cap_wait::CapRoom;
using cap_wait::KIB;
using cap_wait::StepThread;
using cap_wait::until;

// What a wait with no deadline ended with. It gives its bytes back at once.
struct CapWaiter {
    std::atomic<bool> done{false};
    std::atomic<memory::Status> status{memory::Status::Pending};

    bool ends() const {
        return until([this] { return done.load(std::memory_order_acquire); },
                     10s);
    }
};

CoroTask<void> wait_at_cap(memory::Pool* pool, std::size_t bytes,
                           const std::atomic<bool>* go, CapWaiter* out) {
    while (go != nullptr && !go->load(std::memory_order_acquire))
        std::this_thread::yield();
    {
        ReserveAsync::Result r =
            co_await reserve_async(*pool, bytes, Clock::time_point::max());
        out->status.store(r ? memory::Status::Ok : r.error());
    }
    out->done.store(true, std::memory_order_release);
}

bool head_waits_at_cap() {
    return until([] { return memory::detail::cap_wait_parked(); });
}

bool on_page_heap() {
    return memory::detail::active_backend() == memory::Backend::PageHeap;
}

// The frames, threads and caches of a wait exist before a tight cap.
void warm_waits(Runtime& rt, memory::Pool& pool) {
    CapWaiter warm;
    dftu_utils_test::ok(
        rt.submit(wait_at_cap(&pool, MIB, nullptr, &warm)).get());
    CHECK(warm.status.load() == memory::Status::Ok);
}

CoroTask<void> on_worker(dstd::Function<void()> step) {
    step();
    co_return;
}

// An executor whose timers run before a test sets its cap.
struct Alone {
    ColdExecutor exec;
    Alone() { REQUIRE(exec.service.start()); }
};

// A wait driven by hand with no runtime, so no worker trims or frees for it.
class LoneWait {
   public:
    LoneWait(Alone& alone, memory::Pool& pool, std::size_t bytes)
        : exec_(alone.exec),
          bind_(exec_),
          wait_(reserve_async(pool, bytes, Clock::time_point::max())) {
        listed_ =
            !wait_.await_ready() && wait_.await_suspend(std::noop_coroutine());
    }
    // Listed behind the cap, and still so after some looks.
    bool waits() {
        std::this_thread::sleep_for(20ms);
        return listed_ && memory::detail::cap_wait_parked() &&
               exec_.posted.load() == 0;
    }
    // The status the wait ended with, Pending when it did not end.
    memory::Status end() {
        if (!until([this] { return exec_.posted.load() == 1; }, 10s))
            return memory::Status::Pending;
        ReserveAsync::Result r = wait_.await_resume();
        return r ? memory::Status::Ok : r.error();
    }

   private:
    ColdExecutor& exec_;
    CurrentScope bind_;
    ReserveAsync wait_;
    bool listed_ = false;
};

}  // namespace

TEST_CASE("a freed block's backing wakes a waiter the cap stops") {
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("task");
    StepThread holder;
    Blocks block;
    holder.run([&] { block.add(1, 16 * MIB); });
    CapWaiter out;
    TaskHandle task;
    {
        CapRoom cap(8 * MIB);
        task = rt.submit(wait_at_cap(pool.get(), 12 * MIB, nullptr, &out));
        CHECK(head_waits_at_cap());
        CHECK_FALSE(out.done.load());
        // No reservation is released and no setting changes.
        holder.run([&] { block.free_all(); });
        CHECK(out.ends());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
}

TEST_CASE("small-block frees alone let a cap waiter through") {
    memory::PoolHandle pool = open_pool("task");
    StepThread holder;
    Blocks blocks;
    holder.run([&] { blocks.add(10 * KIB, 4 * KIB); });
    Alone alone;
    CapRoom cap(MIB);
    LoneWait wait(alone, *pool, 8 * MIB);
    REQUIRE(wait.waits());
    holder.run([&] { blocks.free_all(); });
    CHECK(wait.end() == memory::Status::Ok);
}

TEST_CASE("mapped bytes given back let a cap waiter through") {
    memory::PoolHandle pool = open_pool("task");
    REQUIRE(memory::detail::try_charge_mapped(8 * MIB));
    Alone alone;
    CapRoom cap(2 * MIB);
    LoneWait wait(alone, *pool, 6 * MIB);
    REQUIRE(wait.waits());
    memory::detail::uncharge_mapped(8 * MIB);
    CHECK(wait.end() == memory::Status::Ok);
}

TEST_CASE("a purge inside an allocation lets a cap waiter through") {
    // Only the page heap keeps freed runs a later allocation purges.
    if (!on_page_heap()) return;
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("task");
    StepThread holder;
    Blocks idle;
    Blocks live;
    Blocks large;
    holder.run([&] {
        cap_wait::fill_spans(idle, live);
        idle.free_all();
    });
    CapWaiter out;
    TaskHandle task;
    {
        CapRoom cap(4 * MIB);
        task = rt.submit(wait_at_cap(pool.get(), 9 * MIB / 2, nullptr, &out));
        CHECK(head_waits_at_cap());
        // The freed runs pass their decay time, and no thread may purge them
        // but their own.
        std::this_thread::sleep_for(
            std::chrono::milliseconds(memory::detail::decay_ms() + 50));
        CHECK_FALSE(out.done.load());
        holder.run([&] { large.add(1, 2 * MIB); });
        CHECK(out.ends());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
    holder.run([&] {
        large.free_all();
        live.free_all();
    });
}

TEST_CASE("a page-heap thread's exit lets a cap waiter through") {
    if (!on_page_heap()) return;
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("task");
    Blocks idle;
    Blocks live;
    dstd::Optional<StepThread> holder;
    holder.emplace();
    holder->run([&] {
        cap_wait::fill_spans(idle, live);
        idle.free_all();
    });
    CapWaiter out;
    TaskHandle task;
    {
        CapRoom cap(MIB);
        task = rt.submit(wait_at_cap(pool.get(), 16 * MIB, nullptr, &out));
        CHECK(head_waits_at_cap());
        std::this_thread::sleep_for(20ms);
        CHECK_FALSE(out.done.load());
        holder.reset();
        CHECK(out.ends());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
}

TEST_CASE("a system-heap thread's exit lets a cap waiter through") {
    // Only the system backend keeps credit per thread.
    if (on_page_heap()) return;
    memory::PoolHandle pool = open_pool("task");
    dstd::Optional<StepThread> holder;
    holder.emplace();
    holder->run([] {
        Blocks blocks;
        blocks.add(64, 4 * KIB);
    });
    memory::detail::return_thread_credit();
    // The thread keeps at least a chunk of 64 KiB as credit.
    Alone alone;
    CapRoom cap(16 * KIB);
    LoneWait wait(alone, *pool, 72 * KIB);
    REQUIRE(wait.waits());
    holder.reset();
    CHECK(wait.end() == memory::Status::Ok);
}

TEST_CASE("credit a refused chunk gives back lets a cap waiter through") {
    if (on_page_heap()) return;
    Runtime rt(1);
    memory::PoolHandle pool = open_pool("task");
    warm_waits(rt, *pool);
    StepThread holder;
    Blocks live;
    // One chunk of 64 KiB less both blocks leaves about 26 KiB of credit,
    // less than the next block needs.
    holder.run([&] {
        memory::detail::return_thread_credit();
        live.add(1, 8 * KIB);
        live.add(1, 30 * KIB);
    });
    CapWaiter out;
    std::atomic<bool> go{false};
    TaskHandle task = rt.submit(wait_at_cap(pool.get(), 16 * KIB, &go, &out));
    {
        CapRoom cap(4000);
        go.store(true, std::memory_order_release);
        CHECK(head_waits_at_cap());
        std::this_thread::sleep_for(20ms);
        CHECK_FALSE(out.done.load());
        void* refused = &out;
        holder.run(
            [&] { refused = memory::detail::try_allocate(30 * KIB, ALIGN); });
        CHECK(refused == nullptr);
        CHECK(out.ends());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
    holder.run([&] { live.free_all(); });
}

TEST_CASE("a worker idle for a moment gives its freed runs to a cap waiter") {
    Runtime rt(1);
    memory::PoolHandle pool = open_pool("task");
    Blocks idle;
    Blocks live;
    dftu_utils_test::ok(
        rt.submit(on_worker([&] { cap_wait::fill_spans(idle, live); })).get());
    CapWaiter out;
    TaskHandle task;
    {
        CapRoom cap(MIB);
        task = rt.submit(wait_at_cap(pool.get(), 16 * MIB, nullptr, &out));
        CHECK(head_waits_at_cap());
        dftu_utils_test::ok(
            rt.submit(on_worker([&] { idle.free_all(); })).get());
        // Small tasks keep the worker from the long idle time after which it
        // purges its heap in any case.
        const auto end = dstd::steady_now() + 5s;
        while (!out.done.load() && dstd::steady_now() < end) {
            dftu_utils_test::ok(rt.submit(on_worker([] {})).get());
            std::this_thread::sleep_for(5ms);
        }
        CHECK(out.done.load());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
    live.free_all();
}

TEST_CASE("a worker that drives a nested wait gives its freed runs back") {
    Runtime rt(1);
    memory::PoolHandle pool = open_pool("task");
    Blocks idle;
    Blocks live;
    CapWaiter out;
    bool ended = false;
    auto body = [&] {
        cap_wait::fill_spans(idle, live);
        // Held to the end, so no stall window ends the wait.
        memory::Reservation own = root().try_reserve(1);
        CHECK(own);
        TaskHandle inner;
        {
            CapRoom cap(MIB);
            inner = rt.submit(wait_at_cap(pool.get(), 16 * MIB, nullptr, &out));
            coro::Executor* self = coro::Executor::current();
            self->drive_until([] { return memory::detail::cap_wait_parked(); });
            // Freed only once the wait is listed, so it did not trim them.
            idle.free_all();
            const auto end = dstd::steady_now() + 5s;
            self->drive_until([&] {
                return out.done.load(std::memory_order_acquire) ||
                       dstd::steady_now() > end;
            });
            ended = out.done.load();
        }
        dftu_utils_test::ok(inner.get());
        live.free_all();
    };
    dftu_utils_test::ok(rt.submit(on_worker(body)).get());
    CHECK(ended);
    CHECK(out.status.load() == memory::Status::Ok);
}

TEST_CASE("a wait only a blocked thread's freed runs hold up ends typed") {
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("task");
    StepThread holder;
    Blocks idle;
    Blocks live;
    holder.run([&] { cap_wait::fill_spans(idle, live); });
    CapWaiter out;
    CapWaiter next;
    TaskHandle task;
    TaskHandle behind;
    {
        cap_wait::StallWindow window(300ms);
        CapRoom cap(MIB);
        const std::size_t limit = memory::detail::hard_cap();
        task = rt.submit(wait_at_cap(pool.get(), 16 * MIB, nullptr, &out));
        CHECK(head_waits_at_cap());
        behind = rt.submit(wait_at_cap(pool.get(), 64 * KIB, nullptr, &next));
        holder.run([&] { idle.free_all(); });
        CHECK(out.ends());
        // The runs stay in the heap of a thread that never runs again. The
        // system backend keeps no freed run.
        CHECK(out.status.load() ==
              (on_page_heap() ? memory::Status::OverCap : memory::Status::Ok));
        CHECK(next.ends());
        CHECK(next.status.load() == memory::Status::Ok);
        CHECK(memory::detail::backed_total() <= limit);
    }
    dftu_utils_test::ok(task.get());
    dftu_utils_test::ok(behind.get());
    holder.run([&] { live.free_all(); });
}

namespace {

constexpr std::size_t MAPPED = 16 * MIB;
// More than CapRoom(4 MiB) leaves, less than it and MAPPED.
constexpr std::size_t PAST_ROOM = 8 * MIB;

// Mapped bytes: giving them back wakes no one and frees no block.
struct Mapped {
    Mapped() { REQUIRE(memory::detail::try_charge_mapped(MAPPED)); }
    ~Mapped() { give_back(); }
    Mapped(const Mapped&) = delete;
    Mapped& operator=(const Mapped&) = delete;
    void give_back() {
        if (std::exchange(held_, false))
            memory::detail::uncharge_mapped(MAPPED);
    }

   private:
    bool held_ = true;
};

struct Tally {
    std::atomic<int> started{0};
    std::atomic<int> granted{0};
    std::atomic<int> cancelled{0};
    std::atomic<int> other{0};
    int ended() const {
        return granted.load() + cancelled.load() + other.load();
    }
};

CoroTask<void> wait_once(memory::Pool* pool, std::size_t bytes, Tally* tally) {
    tally->started.fetch_add(1);
    auto r = co_await reserve_async(*pool, bytes, Clock::time_point::max());
    if (r) {
        tally->granted.fetch_add(1);
    } else if (r.error() == memory::Status::Cancelled) {
        tally->cancelled.fetch_add(1);
    } else {
        tally->other.fetch_add(1);
    }
}

// Counts the grant passes and times the longest. It can hold one pass that
// begins until the test lets it go.
std::atomic<int> g_passes{0};
std::atomic<std::int64_t> g_longest_ns{0};
std::atomic<bool> g_hold{false};
std::atomic<bool> g_held{false};
std::atomic<bool> g_go{false};
thread_local Clock::time_point t_pass_start;

void pass_probe(memory::detail::CapProbe point) noexcept {
    if (point == memory::detail::CapProbe::GrantPassed) {
        const std::int64_t took = (dstd::steady_now() - t_pass_start).count();
        std::int64_t seen = g_longest_ns.load();
        while (seen < took && !g_longest_ns.compare_exchange_weak(seen, took)) {
        }
        return;
    }
    if (point != memory::detail::CapProbe::GrantPass) return;
    g_passes.fetch_add(1);
    t_pass_start = dstd::steady_now();
    if (!g_hold.exchange(false)) return;
    g_held.store(true);
    static_cast<void>(until([] { return g_go.load(); }));
}

struct PassProbe {
    PassProbe() {
        g_passes.store(0);
        g_longest_ns.store(0);
        g_held.store(false);
        g_go.store(false);
        memory::detail::set_cap_probe(pass_probe);
    }
    ~PassProbe() {
        g_hold.store(false);
        g_go.store(true);
        memory::detail::set_cap_probe(nullptr);
    }
    PassProbe(const PassProbe&) = delete;
    PassProbe& operator=(const PassProbe&) = delete;
};

}  // namespace

TEST_CASE("many cap waiters cost no more grant passes than one a step") {
    constexpr int WAITS = 200;
    Runtime rt(4);
    memory::PoolHandle pool = open_pool("many");
    warm_waits(rt, *pool);
    Mapped mapped;
    Tally tally;
    dstd::Vector<TaskHandle> tasks;
    {
        CapRoom cap(4 * MIB);
        for (int i = 0; i < WAITS; ++i)
            tasks.push_back(
                rt.submit(wait_once(pool.get(), PAST_ROOM, &tally)));
        CHECK(until([&] { return tally.started.load() == WAITS; }));
        CHECK(head_waits_at_cap());
        // The last ones list, and the first look of each comes and goes.
        std::this_thread::sleep_for(200ms);
        {
            PassProbe probe;
            const auto start = dstd::steady_now();
            std::this_thread::sleep_for(500ms);
            const int passes = g_passes.load();
            const auto ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    dstd::steady_now() - start)
                    .count();
            // Without the shared step it is a pass for each look, near 2000.
            CHECK(passes >= 1);
            CHECK(passes <=
                  ms / static_cast<int>(
                           memory::detail::constants::CAP_RETRY_MIN_MS) +
                      2);
            MESSAGE("passes " << passes << " in " << ms << " ms, longest "
                              << g_longest_ns.load() / 1000 << " us");
        }
        CHECK(tally.ended() == 0);
        mapped.give_back();
        CHECK(until([&] { return tally.ended() == WAITS; }));
        CHECK(tally.granted.load() == WAITS);
    }
    for (TaskHandle& t : tasks) dftu_utils_test::ok(t.get());
    CHECK(root().reserved() == 0);
}

TEST_CASE("a budget wait gets no grant pass from its timer") {
    Runtime rt(2);
    memory::PoolHandle pool =
        root().child("budget_only", memory::PoolKind::Scratch, {MIB});
    REQUIRE(pool);
    memory::Reservation full = pool->try_reserve(MIB);
    REQUIRE(full);
    Tally tally;
    TaskHandle task = rt.submit(wait_once(pool.get(), MIB, &tally));
    CHECK(until([&] { return tally.started.load() == 1; }));
    std::this_thread::sleep_for(50ms);
    {
        PassProbe probe;
        std::this_thread::sleep_for(150ms);
        CHECK(g_passes.load() == 0);
    }
    CHECK(tally.ended() == 0);
    full.release();
    dftu_utils_test::ok(task.get());
    CHECK(tally.granted.load() == 1);
}

TEST_CASE("a shutdown while a timer's grant pass runs cancels the waits") {
    constexpr int WAITS = 4;
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("stops");
    warm_waits(rt, *pool);
    Mapped mapped;
    Tally tally;
    {
        CapRoom cap(4 * MIB);
        for (int i = 0; i < WAITS; ++i)
            rt.submit(wait_once(pool.get(), PAST_ROOM, &tally));
        CHECK(until([&] { return tally.started.load() == WAITS; }));
        CHECK(head_waits_at_cap());
        std::this_thread::sleep_for(50ms);
        PassProbe probe;
        g_hold.store(true);
        // Only a timer starts a pass now.
        REQUIRE(until([] { return g_held.load(); }));
        // Room comes too, so the held pass finds waits that fit and have
        // ended. It goes on once the timers stop.
        mapped.give_back();
        dstd::Thread late([&] {
            static_cast<void>(until([&] { return tally.ended() == WAITS; }));
            std::this_thread::sleep_for(20ms);
            g_go.store(true);
        });
        rt.shutdown();
        CHECK(tally.cancelled.load() == WAITS);
        CHECK(tally.ended() == WAITS);
    }
    CHECK_FALSE(memory::detail::cap_wait_parked());
    CHECK(root().reserved() == 0);
}

TEST_CASE("local runtime past the process shutdown" * doctest::skip()) {
    fresh_process::announce();
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("outlives");
    warm_waits(rt, *pool);
    Mapped mapped;
    CapRoom cap(4 * MIB);
    CapWaiter before;
    rt.submit(wait_at_cap(pool.get(), PAST_ROOM, nullptr, &before));
    REQUIRE(head_waits_at_cap());
    dstd::shutdown();
    std::this_thread::sleep_for(20ms);
    CHECK_FALSE(before.done.load());
    mapped.give_back();
    CHECK(before.ends());
    CHECK(before.status.load() == memory::Status::Ok);
    // One listed after it waits too, until its own executor stops.
    REQUIRE(memory::detail::try_charge_mapped(MAPPED));
    CapWaiter after;
    rt.submit(wait_at_cap(pool.get(), PAST_ROOM, nullptr, &after));
    CHECK(head_waits_at_cap());
    CHECK_FALSE(after.done.load());
    rt.shutdown();
    CHECK(after.done.load());
    CHECK(after.status.load() == memory::Status::Cancelled);
    memory::detail::uncharge_mapped(MAPPED);
}

TEST_CASE("a local runtime's waits do not end with the process shutdown") {
    CHECK(fresh_process::run("local runtime past the process shutdown", 60000)
              .ok());
}

#ifndef DFTRACER_UTILS_TSAN_ENABLED
namespace {

// A cap wait on a runtime of its own that a give-back of mapped bytes, and
// nothing else, lets through.
bool cap_wait_round() {
    Runtime rt(2);
    memory::PoolHandle pool = root().child("round");
    if (!pool) return false;
    CapWaiter warm;
    dftu_utils_test::ok(
        rt.submit(wait_at_cap(pool.get(), MIB, nullptr, &warm)).get());
    Mapped mapped;
    CapRoom cap(4 * MIB);
    CapWaiter out;
    TaskHandle task =
        rt.submit(wait_at_cap(pool.get(), PAST_ROOM, nullptr, &out));
    if (!head_waits_at_cap() || out.done.load()) return false;
    mapped.give_back();
    if (!out.ends() || out.status.load() != memory::Status::Ok) return false;
    dftu_utils_test::ok(task.get());
    return true;
}

void round_in_child() {
    ::alarm(40);
    // The cap the parent set leaves the round no room.
    memory::configure(memory::Config{});
    ::_exit(cap_wait_round() ? 0 : 1);
}

void check_child_round() {
    int status = memory_test::run_in_child(round_in_child);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

}  // namespace

// ThreadSanitizer stops a child of a multi-threaded fork that starts a thread,
// which this child must.
TEST_CASE("a forked child's cap wait is looked at by its own timers") {
    REQUIRE(cap_wait_round());
    // Right after the wait, and once every timer of it is long gone.
    check_child_round();
    std::this_thread::sleep_for(150ms);
    check_child_round();
}

TEST_CASE("a fork beside a listed cap wait leaves the child its own waits") {
    Runtime rt(2);
    memory::PoolHandle pool = open_pool("listed");
    warm_waits(rt, *pool);
    CapWaiter out;
    TaskHandle task;
    Mapped mapped;
    {
        CapRoom cap(4 * MIB);
        task = rt.submit(wait_at_cap(pool.get(), PAST_ROOM, nullptr, &out));
        CHECK(head_waits_at_cap());
        check_child_round();
        CHECK_FALSE(out.done.load());
        mapped.give_back();
        CHECK(out.ends());
        CHECK(out.status.load() == memory::Status::Ok);
    }
    dftu_utils_test::ok(task.get());
}
#endif
#endif
