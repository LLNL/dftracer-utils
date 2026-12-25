// SPDX-License-Identifier: MIT
// The hard cap meets one counter, backed_total(), and each backed byte is
// charged once, before use. A reservation meets the room the counter leaves
// and is not counted in it. Probes force the thread schedules a check before
// the charge let through. Runs on the page heap.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/arena.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <thread>
#include <utility>
#include <vector>

using namespace dftracer::utils;
using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

// The defaults with no hard cap, as the process starts.
Config no_cap() {
    Config c;
    c.hard_cap = NO_HARD_CAP;
    return c;
}

// A hard cap, with the whole cap open to fallible requests; NO_HARD_CAP is
// none. No cap after.
struct CapSettings {
    explicit CapSettings(std::size_t hard_cap) {
        set_fallible_reserve_max(0);
        Config c;
        c.hard_cap = hard_cap;
        configure(c);
    }
    ~CapSettings() {
        configure(no_cap());
        set_fallible_reserve_max(64 * MIB);
    }
    CapSettings(const CapSettings&) = delete;
    CapSettings& operator=(const CapSettings&) = delete;
};

// A budget wide enough for reservations past 48 bits, with or without a cap.
struct WideSettings {
    explicit WideSettings(std::size_t hard_cap) {
        set_fallible_reserve_max(0);
        Config c;
        c.budget = WIDE_BUDGET;
        c.hard_cap = hard_cap;
        configure(c);
    }
    ~WideSettings() {
        configure(no_cap());
        set_fallible_reserve_max(64 * MIB);
    }
    WideSettings(const WideSettings&) = delete;
    WideSettings& operator=(const WideSettings&) = delete;

    static constexpr std::size_t WIDE_BUDGET = std::size_t{1} << 50;
};

// A hard cap whose fallible cap is the backed bytes now: no fallible room,
// and the fatal room under the hard cap. No cap after.
struct FallibleFull {
    FallibleFull() {
        constexpr std::size_t FATAL_ROOM = 4 * MIB;
        set_fallible_reserve_max(FATAL_ROOM);
        const std::size_t backed = backed_total();
        // The fatal room shrinks with a small cap: lower the cap until the
        // fallible cap meets the backed bytes.
        std::size_t cap = backed + FATAL_ROOM;
        for (int step = 0; step < 64; ++step) {
            const std::size_t fallible = fallible_cap_for(cap);
            if (fallible <= backed) break;
            cap -= fallible - backed;
        }
        Config c;
        c.hard_cap = cap;
        configure(c);
    }
    ~FallibleFull() {
        configure(no_cap());
        set_fallible_reserve_max(64 * MIB);
    }
    FallibleFull(const FallibleFull&) = delete;
    FallibleFull& operator=(const FallibleFull&) = delete;
};

// One byte past what a 48-bit field holds.
constexpr std::size_t WIDE = (std::size_t{1} << 48) + 1;

Pool& root() { return Manager::get().root(); }
Pool& general() { return Manager::get().general(); }

void touch(void* p, std::size_t bytes) {
    auto* c = static_cast<char*>(p);
    for (std::size_t i = 0; i < bytes; i += 4096) c[i] = 1;
}

// Waits for a flag without a sleep; gives up after a long bound so a probe
// that never fires fails the test instead of hanging it.
bool wait_for(const std::atomic<bool>& flag) {
    const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
    while (!flag.load(std::memory_order_acquire)) {
        if (dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

// At a point where no thread allocates, the hard cap's counter is the page
// heap's backed bytes, and the open reservations are @p reserved.
void check_exact(std::size_t reserved) {
    CHECK(backed_total() == page_reserved());
    CHECK(root().reserved() == reserved);
}

// A blocking call's cap refusal of @p bytes: OverCap past the whole cap, else
// a cap wait that a release or a free can end.
bool cap_refused(const Reservation& r, std::size_t bytes) {
    const bool past = bytes > reservation_cap();
    return !r && r.status() == (past ? Status::OverCap : Status::Pending) &&
           last_reserve_cap_wait() == !past;
}

TEST_CASE("a rounded block beside an open reservation is backed once") {
    trim(Mode::All);
    CapSettings settings(backed_total() + 64 * MIB);
    const std::size_t reserved0 = root().reserved();
    Reservation other = root().try_reserve(8 * MIB);
    REQUIRE(other);
    // Two pages back a block one byte past a page.
    const std::size_t size = HEAP_PAGE_SIZE + 1;
    Reservation r = root().try_reserve(size);
    REQUIRE(r);
    // A reservation backs nothing.
    check_exact(reserved0 + 8 * MIB + size);
    void* p = try_allocate_at(size, 16, general(), nullptr);
    REQUIRE(p != nullptr);
    touch(p, size);
    check_exact(reserved0 + 8 * MIB + size);
    // Releasing a reservation gives back its pool bytes only.
    const std::size_t after = backed_total();
    r.release();
    other.release();
    CHECK(backed_total() == after);
    deallocate(p);
    check_exact(reserved0);
}

TEST_CASE("a free that leaves pages backed keeps them charged") {
    trim(Mode::All);
    CapSettings settings(backed_total() + 64 * MIB);
    const std::size_t reserved0 = root().reserved();
    const std::size_t size = 3 * HEAP_PAGE_SIZE;
    void* p = allocate(size, 16);
    touch(p, size);
    const std::size_t backed = backed_total();
    deallocate(p);
    // The freed pages are idle and still backed.
    REQUIRE(page_reserved() == backed);
    CHECK(backed_total() == backed);
    check_exact(reserved0);
    trim(Mode::All);
    CHECK(backed_total() < backed);
    check_exact(reserved0);
}

TEST_CASE(
    "reservations, blocks and rollback in many threads never under-count") {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 400;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t cap = backed_total() + 96 * MIB;
    std::atomic<std::size_t> worst{0};
    std::atomic<bool> over{false};
    {
        CapSettings settings(cap);
        // Room under the cap for the fatal blocks of the test itself.
        set_fallible_reserve_max(8 * MIB);
        std::vector<std::thread> threads;
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([t, cap, &worst, &over] {
                std::uint64_t x = dstd::hash::GOLDEN_RATIO * (t + 1);
                for (int i = 0; i < ROUNDS; ++i) {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    const std::size_t size = std::size_t{4096}
                                             << (x % 12);  // 4 KiB .. 8 MiB
                    Reservation r = root().try_reserve(size);
                    void* p = nullptr;
                    switch (x % 3) {
                        case 0:
                            // The block the reservation pays for.
                            if (r) p = try_allocate(size, 16);
                            break;
                        case 1:
                            r.release();
                            break;
                        default:
                            p = try_allocate(size, 16);
                            r.release();
                            break;
                    }
                    if (p != nullptr) touch(p, size);
                    const std::size_t seen = page_reserved();
                    std::size_t cur = worst.load();
                    while (seen > cur &&
                           !worst.compare_exchange_weak(cur, seen)) {
                    }
                    if (backed_total() > cap) over.store(true);
                    deallocate(p);
                }
            });
        }
        for (auto& th : threads) th.join();
    }
    CHECK_FALSE(over.load());
    CHECK(worst.load() <= cap);
    check_exact(reserved0);
}

TEST_CASE("a blocking reservation counts against a later reservation") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    CapSettings settings(backed_total() + reserved0 + 16 * MIB);
    Reservation held = PoolAccess::reserve(root(), 12 * MIB);
    REQUIRE(held);
    // Not in the backed bytes, so not in the cap's counter.
    check_exact(reserved0 + 12 * MIB);
    // The next one meets the room the open reservation leaves, which its
    // release gives back: a cap wait.
    Reservation more = PoolAccess::reserve(root(), 8 * MIB);
    CHECK_FALSE(more);
    CHECK(more.status() == Status::Pending);
    CHECK(last_reserve_cap_wait());
    more = PoolAccess::reserve(root(), 4 * MIB);
    CHECK(more);
    more.release();
    held.release();
    more = PoolAccess::reserve(root(), 16 * MIB);
    CHECK(more);
    more.release();
    Reservation past = PoolAccess::reserve(root(), 17 * MIB);
    CHECK(cap_refused(past, 17 * MIB));
    past = PoolAccess::reserve(root(), reservation_cap() + 1);
    CHECK_FALSE(past);
    CHECK(past.status() == Status::OverCap);
    CHECK_FALSE(last_reserve_cap_wait());
    check_exact(reserved0);
}

TEST_CASE("a blocking reservation meets the cap beside a backed block") {
    // A size no other case here uses, so no cached run serves it.
    constexpr std::size_t BLOCK = 12 * MIB + 3;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    CapSettings settings(backed_total() + 16 * MIB);
    void* block = allocate(BLOCK, 16);
    touch(block, BLOCK);
    // The block's free can end the blocking call's refusal.
    Reservation more = PoolAccess::reserve(root(), 8 * MIB);
    CHECK_FALSE(more);
    CHECK(more.status() == Status::Pending);
    CHECK(last_reserve_cap_wait());
    CHECK(root().try_reserve(8 * MIB).status() == Status::OverCap);
    check_exact(reserved0);
    deallocate(block);
    trim(Mode::All);
    more = PoolAccess::reserve(root(), 8 * MIB);
    CHECK(more);
    more.release();
    check_exact(reserved0);
}

TEST_CASE("an infallible block never meets the open reservations") {
    // Sizes no other case here uses, so no cached run serves them.
    constexpr std::size_t PROMISED = 24 * MIB;
    constexpr std::size_t BLOCK = 20 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t cap = backed_total() + 32 * MIB;
    CapSettings settings(cap);
    Reservation r = root().try_reserve(PROMISED);
    REQUIRE(r);
    // The block meets the backed bytes only, so the reservation does not end
    // the process.
    void* p = allocate(BLOCK, 16);
    REQUIRE(p != nullptr);
    touch(p, BLOCK);
    CHECK(page_reserved() <= cap);
    // The room the block left is too small for a fallible block of 12 MiB.
    CHECK(try_allocate(12 * MIB + 1, 16) == nullptr);
    CHECK(last_refused() == Refused::Cap);
    check_exact(reserved0 + PROMISED);
    deallocate(p);
    r.release();
    check_exact(reserved0);
}

struct Waiter {
    ReserveWait* node = nullptr;
    std::atomic<bool> resumed{false};

    Waiter(Pool& pool, std::size_t bytes) {
        node = ReserveWait::create(pool, bytes, on_resume, &resumed);
        REQUIRE(node != nullptr);
    }
    ~Waiter() {
        if (node != nullptr) node->drop();
    }
    Waiter(const Waiter&) = delete;
    Waiter& operator=(const Waiter&) = delete;

    static void on_resume(void* flag) noexcept {
        static_cast<std::atomic<bool>*>(flag)->store(true);
    }
};

TEST_CASE("a granted waiter holds its room until take") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t cap = backed_total() + reserved0 + 32 * MIB;
    CapSettings settings(cap);
    PoolHandle pool = root().child("waiters", PoolKind::Scratch, {8 * MIB});
    REQUIRE(pool);
    Reservation full = pool->try_reserve(8 * MIB);
    REQUIRE(full);
    {
        Waiter w(*pool, 8 * MIB);
        REQUIRE(w.node->push() == Status::Pending);
        full.release();
        REQUIRE(w.node->state() == WaitState::Granted);
        CHECK(w.resumed.load());
        // Granted, not taken: its pool bytes count, so a later reservation
        // finds less than 24 MiB of the cap's 32 (the pool and the node are
        // small blocks of their own).
        CHECK(pool->reserved() == 8 * MIB);
        Reservation beside = root().try_reserve(25 * MIB);
        CHECK_FALSE(beside);
        CHECK(beside.status() == Status::OverCap);
        beside = root().try_reserve(16 * MIB);
        CHECK(beside);
        beside.release();
        Reservation taken = w.node->take();
        REQUIRE(taken);
        CHECK(taken.bytes() == 8 * MIB);
        CHECK(pool->reserved() == 8 * MIB);
        full = std::move(taken);
    }
    {
        // A grant dropped untaken gives its pool bytes back.
        Waiter w(*pool, 8 * MIB);
        REQUIRE(w.node->push() == Status::Pending);
        full.release();
        REQUIRE(w.node->state() == WaitState::Granted);
    }
    CHECK(pool->reserved() == 0);
    check_exact(reserved0);
}

TEST_CASE("a waiter the cap stops waits for the room a release frees") {
    // A size no other case here uses, so no cached run serves it.
    constexpr std::size_t BLOCK = 28 * MIB + 5;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t cap = backed_total() + 32 * MIB;
    CapSettings settings(cap);
    PoolHandle pool = root().child("waiters", PoolKind::Scratch, {8 * MIB});
    PoolHandle other = root().child("waiters_other");
    REQUIRE(pool);
    REQUIRE(other);
    Reservation full = pool->try_reserve(8 * MIB);
    REQUIRE(full);
    Waiter w(*pool, 8 * MIB);
    REQUIRE(w.node->push() == Status::Pending);
    // The cap room goes to an infallible block before the pool room frees.
    void* block = allocate(BLOCK, 16);
    touch(block, BLOCK);
    full.release();
    // The request fits the cap once the block goes: it waits, not refused.
    CHECK(w.node->state() == WaitState::Waiting);
    CHECK_FALSE(w.resumed.load());
    CHECK(pool->reserved() == 0);
    deallocate(block);
    trim(Mode::All);
    // The next release wakes the queue; the waiter gets its room.
    Reservation one = other->try_reserve(1);
    REQUIRE(one);
    one.release();
    CHECK(w.node->state() == WaitState::Granted);
    CHECK(w.resumed.load());
    Reservation taken = w.node->take();
    CHECK(taken);
    taken.release();
    check_exact(reserved0);
}

// Detaches the heaps exited threads left, so the next new thread maps one.
// Returns the threads that hold them; they exit when @p done is set.
std::vector<std::thread> hold_free_heaps(std::atomic<bool>& done) {
    std::vector<std::thread> holders;
    for (int i = 0; i < 4096; ++i) {
        const std::size_t heaps = page_heap_count();
        std::atomic<bool> attached{false};
        holders.emplace_back([&attached, &done] {
            deallocate(allocate(64, 16));
            attached.store(true, std::memory_order_release);
            static_cast<void>(wait_for(done));
        });
        REQUIRE(wait_for(attached));
        if (page_heap_count() > heaps) return holders;
    }
    FAIL("no thread mapped a new heap");
    return holders;
}

TEST_CASE("a cold thread with no room for its heap page gets null") {
    std::atomic<bool> done{false};
    std::vector<std::thread> holders = hold_free_heaps(done);
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t cap = backed_total() + HEAP_PAGE_SIZE / 2;
    void* got = reinterpret_cast<void*>(1);
    std::size_t backed_after = 0;
    {
        CapSettings settings(cap);
        std::thread cold([&] {
            got = try_allocate(64, 16);
            backed_after = backed_total();
        });
        cold.join();
    }
    CHECK(got == nullptr);
    CHECK(backed_after <= cap);
    done.store(true, std::memory_order_release);
    for (auto& th : holders) th.join();
    check_exact(reserved0);
}

TEST_CASE("a grant pass trims idle pages before it refuses a waiter") {
    // A size no other case here uses, so its freed run stays idle and backed.
    constexpr std::size_t IDLE = 6 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t backed0 = backed_total();
    const std::size_t cap = backed0 + 12 * MIB;
    CapSettings settings(cap);
    PoolHandle pool = root().child("waiters", PoolKind::Scratch, {8 * MIB});
    REQUIRE(pool);
    Reservation full = pool->try_reserve(8 * MIB);
    REQUIRE(full);
    Waiter w(*pool, 8 * MIB);
    REQUIRE(w.node->push() == Status::Pending);
    void* idle = allocate(IDLE, 16);
    touch(idle, IDLE);
    deallocate(idle);
    // The freed run is still backed: without a trim the waiter's bytes pass
    // the cap.
    REQUIRE(backed_total() >= backed0 + IDLE);
    full.release();
    CHECK(w.node->state() == WaitState::Granted);
    CHECK(w.resumed.load());
    Reservation taken = w.node->take();
    CHECK(taken);
    taken.release();
    check_exact(reserved0);
}

TEST_CASE("a cold thread's free spends no fatal room on a heap page") {
    std::atomic<bool> done{false};
    std::vector<std::thread> holders = hold_free_heaps(done);
    void* block = allocate(64, 16);
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    std::size_t backed_before = 0;
    std::size_t backed_after = 0;
    {
        // The fallible room is gone; the hard cap has room for a heap page.
        FallibleFull settings;
        REQUIRE(fallible_cap() <= backed_total());
        REQUIRE(backed_total() + HEAP_PAGE_SIZE <= hard_cap());
        std::thread cold([&] {
            backed_before = backed_total();
            deallocate(block);
            backed_after = backed_total();
        });
        cold.join();
    }
    CHECK(backed_after == backed_before);
    done.store(true, std::memory_order_release);
    for (auto& th : holders) th.join();
    check_exact(reserved0);
}

TEST_CASE("cold infallible block at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
    std::thread cold([] { deallocate(allocate(64, 16)); });
    cold.join();
}

TEST_CASE("an infallible block on a cold thread at a full hard cap aborts") {
    auto result =
        fresh_process::run("cold infallible block at a full hard cap", 60000);
    // The message names the request, not the heap page it needed.
    CHECK(result.aborted_with("out of memory allocating 64 bytes"));
}

TEST_CASE("cold reallocate at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    void* block = allocate(64, 16);
    trim(Mode::All);
    CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
    std::thread cold([block] { deallocate(reallocate(block, 64, 4096, 16)); });
    cold.join();
}

TEST_CASE("a reallocate on a cold thread at a full hard cap names its size") {
    auto result =
        fresh_process::run("cold reallocate at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 4096 bytes"));
}

TEST_CASE("an arena request past the address space is a size refusal") {
    trim(Mode::All);
    {
        FallibleFull full;
        CHECK(try_allocate(MIB, 16) == nullptr);
        CHECK(last_refused() == Refused::Cap);
    }
    Arena arena("overflow");
    CHECK(arena.try_allocate(std::numeric_limits<std::size_t>::max() - 8, 16) ==
          nullptr);
    CHECK(last_refused() == Refused::Size);
    CHECK(last_refused_cap() == 0);
}

TEST_CASE("cold debug thread fallible requests" * doctest::skip()) {
    fresh_process::announce();
    REQUIRE(debug_enabled());
    deallocate(allocate(64, 16));
    trim(Mode::All);
    void* at = reinterpret_cast<void*>(1);
    {
        CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
        std::thread cold(
            [&] { at = try_allocate_at(64, 16, general(), nullptr); });
        cold.join();
    }
    CHECK(at == nullptr);
}

TEST_CASE("a fallible request on a cold debug thread gets null") {
    ::setenv(constants::DEBUG_ENV, "1", 1);
    auto result =
        fresh_process::run("cold debug thread fallible requests", 60000);
    ::unsetenv(constants::DEBUG_ENV);
    CHECK(result.ok());
}

TEST_CASE("cold debug reallocate at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    REQUIRE(debug_enabled());
    void* block = allocate(64, 16);
    trim(Mode::All);
    CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
    std::thread cold([block] { deallocate(reallocate(block, 64, 4096, 16)); });
    cold.join();
}

TEST_CASE("a debug reallocate on a cold thread at a full cap names its size") {
    ::setenv(constants::DEBUG_ENV, "1", 1);
    auto result =
        fresh_process::run("cold debug reallocate at a full hard cap", 60000);
    ::unsetenv(constants::DEBUG_ENV);
    CHECK(result.aborted_with("out of memory allocating 4096 bytes"));
}

TEST_CASE("cold debug reallocate to zero at a full hard cap" *
          doctest::skip()) {
    fresh_process::announce_abort();
    REQUIRE(debug_enabled());
    void* block = allocate(64, 16);
    trim(Mode::All);
    CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
    std::thread cold([block] { deallocate(reallocate(block, 64, 0, 16)); });
    cold.join();
}

TEST_CASE("a debug reallocate to zero on a cold thread names 0") {
    ::setenv(constants::DEBUG_ENV, "1", 1);
    auto result = fresh_process::run(
        "cold debug reallocate to zero at a full hard cap", 60000);
    ::unsetenv(constants::DEBUG_ENV);
    CHECK(result.aborted_with("out of memory allocating 0 bytes"));
}

TEST_CASE("cold zero-byte pool block at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    CapSettings settings(backed_total() + HEAP_PAGE_SIZE / 2);
    std::thread cold([] { deallocate(allocate(0, 16, general())); });
    cold.join();
}

TEST_CASE("a zero-byte pool block on a cold page heap thread names 0") {
    auto result = fresh_process::run(
        "cold zero-byte pool block at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 0 bytes"));
}

TEST_CASE("a reservation past 48 bits is counted in full") {
    WideSettings settings(NO_HARD_CAP);
    const std::size_t reserved0 = root().reserved();
    Reservation r = root().try_reserve(WIDE);
    REQUIRE(r);
    CHECK(r.bytes() == WIDE);
    CHECK(root().reserved() == reserved0 + WIDE);
    r.release();
    CHECK(root().reserved() == reserved0);
    Reservation blocking = PoolAccess::reserve(root(), WIDE);
    REQUIRE(blocking);
    CHECK(root().reserved() == reserved0 + WIDE);
    blocking.release();
    Reservation grown = root().try_reserve(MIB);
    REQUIRE(grown);
    REQUIRE(PoolAccess::try_grow(grown, WIDE) == Status::Ok);
    CHECK(grown.bytes() == MIB + WIDE);
    REQUIRE(PoolAccess::grow(grown, WIDE) == Status::Ok);
    CHECK(root().reserved() == reserved0 + MIB + 2 * WIDE);
    grown.release();
    PoolHandle pool = root().child("wide");
    REQUIRE(pool);
    {
        Waiter w(*pool, WIDE);
        REQUIRE(w.node->push() == Status::Ok);
        Reservation taken = w.node->take();
        REQUIRE(taken);
        CHECK(taken.bytes() == WIDE);
        CHECK(pool->reserved() >= WIDE);
    }
    CHECK(pool->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("the cap admits its exact room and refuses one byte more") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    WideSettings settings(backed_total() + reserved0 + WIDE);
    REQUIRE(fallible_cap() == hard_cap());
    {
        Reservation exact = root().try_reserve(WIDE);
        CHECK(exact);
        Reservation over = root().try_reserve(WIDE + 1);
        CHECK(over.status() == Status::OverCap);
    }
    {
        Reservation exact = PoolAccess::reserve(root(), WIDE);
        CHECK(exact);
        Reservation over = PoolAccess::reserve(root(), WIDE + 1);
        CHECK(cap_refused(over, WIDE + 1));
    }
    {
        // A growth meets the room its own open bytes leave.
        Reservation grown = root().try_reserve(MIB);
        REQUIRE(grown);
        CHECK(PoolAccess::try_grow(grown, WIDE - MIB + 1) == Status::OverCap);
        CHECK(PoolAccess::grow(grown, WIDE - MIB + 1) == Status::Pending);
        CHECK(last_reserve_cap_wait());
        CHECK(grown.bytes() == MIB);
        CHECK(PoolAccess::try_grow(grown, WIDE - MIB) == Status::Ok);
        CHECK(grown.bytes() == WIDE);
    }
    PoolHandle pool = root().child("wide");
    REQUIRE(pool);
    {
        Waiter over(*pool, WIDE + 1);
        Waiter exact(*pool, WIDE);
        // The pool and the nodes are blocks of their own: the room is set
        // again once they exist.
        set_hard_cap(backed_total() + reserved0 + WIDE);
        REQUIRE(fallible_cap() == hard_cap());
        CHECK(exact.node->push() == Status::Ok);
        Reservation taken = exact.node->take();
        CHECK(taken.bytes() == WIDE);
        // One byte past the room fits the cap once a holder releases: it
        // waits for that release.
        CHECK(over.node->push() == Status::Pending);
        CHECK(over.node->state() == WaitState::Waiting);
        CHECK(over.node->cancel());
    }
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a cap lowered below what is held refuses until enough is freed") {
    constexpr std::size_t HELD = 8 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    void* held = allocate(HELD, 16);
    touch(held, HELD);
    const std::size_t backed = backed_total();
    {
        CapSettings settings(backed - 4 * MIB);
        // The cap frees nothing: the block stays backed and counted.
        CHECK(backed_total() == backed);
        CHECK(root().try_reserve(MIB).status() == Status::OverCap);
        CHECK(try_allocate(4 * MIB + 1, 16) == nullptr);
        static_cast<char*>(held)[HELD - 1] = 2;
        deallocate(held);
        trim(Mode::All);
        Reservation after = root().try_reserve(MIB);
        CHECK(after);
    }
    check_exact(reserved0);
}

TEST_CASE("moves between reservations keep their pool bytes") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t backed0 = backed_total();
    CapSettings settings(backed0 + 64 * MIB);
    Reservation open = root().try_reserve(2 * MIB);
    REQUIRE(open);
    Reservation moved;
    CHECK(PoolAccess::take_from(moved, open, MIB) == MIB);
    CHECK(moved.bytes() == MIB);
    CHECK(open.bytes() == MIB);
    CHECK(PoolAccess::take_from(open, moved, MIB / 2) == MIB / 2);
    CHECK(open.bytes() == MIB + MIB / 2);
    CHECK(moved.bytes() == MIB / 2);
    check_exact(reserved0 + 2 * MIB);
    // A growth adds pool bytes and backs nothing.
    CHECK(PoolAccess::try_grow(open, MIB) == Status::Ok);
    CHECK(open.bytes() == 2 * MIB + MIB / 2);
    check_exact(reserved0 + 3 * MIB);
    CHECK(backed_total() == backed0);
    open.release();
    moved.release();
    check_exact(reserved0);
}

// The whole signed range of a pool total, with no cap.
struct MaxBudget {
    MaxBudget() {
        Config c = no_cap();
        c.budget = ~std::size_t{0};
        configure(c);
    }
    ~MaxBudget() { configure(no_cap()); }
    MaxBudget(const MaxBudget&) = delete;
    MaxBudget& operator=(const MaxBudget&) = delete;
};

TEST_CASE("a pool total refuses at its bound and one byte past it") {
    constexpr auto HALF =
        static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max()) /
        2;
    MaxBudget settings;
    const std::size_t reserved0 = root().reserved();
    Reservation half = root().try_reserve(HALF);
    REQUIRE(half);
    {
        // Two halves pass the bound: refused, never wrapped.
        Reservation second = root().try_reserve(HALF);
        CHECK(second.status() == Status::OverBudget);
        CHECK(PoolAccess::reserve(root(), HALF).status() == Status::OverBudget);
    }
    const std::size_t room = MAX_RESERVED - root().reserved();
    REQUIRE(room < HALF);
    {
        Reservation over = root().try_reserve(room + 1);
        CHECK(over.status() == Status::OverBudget);
        Reservation exact = root().try_reserve(room);
        CHECK(exact);
        CHECK(root().reserved() == MAX_RESERVED);
    }
    {
        Reservation over = PoolAccess::reserve(root(), room + 1);
        CHECK(over.status() == Status::OverBudget);
        Reservation exact = PoolAccess::reserve(root(), room);
        CHECK(exact);
    }
    {
        Reservation grown = root().try_reserve(1);
        REQUIRE(grown);
        CHECK(PoolAccess::try_grow(grown, room) == Status::OverBudget);
        CHECK(PoolAccess::grow(grown, room) == Status::OverBudget);
        CHECK(grown.bytes() == 1);
        CHECK(PoolAccess::try_grow(grown, room - 1) == Status::Ok);
        CHECK(root().reserved() == MAX_RESERVED);
    }
    {
        Waiter exact(root(), room);
        CHECK(exact.node->push() == Status::Ok);
        Reservation taken = exact.node->take();
        CHECK(taken);
    }
    {
        // A child's total is rounded up before its parent is charged: the
        // rounded charge meets the parent's bound.
        PoolHandle child = root().child("bound");
        REQUIRE(child);
        const std::size_t whole =
            room / RESERVE_QUANTUM_MAX * RESERVE_QUANTUM_MAX;
        REQUIRE(whole != 0);
        Reservation over = child->try_reserve(whole + 1);
        CHECK(over.status() == Status::OverBudget);
        Reservation fits = child->try_reserve(whole);
        CHECK(fits);
        CHECK(root().reserved() <= MAX_RESERVED);
    }
    half.release();
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a waiter past the bound waits for the release that brings it in") {
    constexpr auto HALF =
        static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max()) /
        2;
    MaxBudget settings;
    const std::size_t reserved0 = root().reserved();
    Reservation half = root().try_reserve(HALF);
    REQUIRE(half);
    const std::size_t room = MAX_RESERVED - root().reserved();
    // Past the bound beside the half, inside it on an empty tree: the
    // release of the half can fit it, so it waits.
    Waiter over(root(), room + 1);
    CHECK(over.node->push() == Status::Pending);
    CHECK(over.node->state() == WaitState::Waiting);
    CHECK(root().reserved() == reserved0 + HALF);
    half.release();
    CHECK(over.node->state() == WaitState::Granted);
    CHECK(over.resumed.load());
    Reservation taken = over.node->take();
    CHECK(taken);
    CHECK(taken.bytes() == room + 1);
    taken.release();
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a waiter past the bound on an empty tree is refused at once") {
    MaxBudget settings;
    const std::size_t reserved0 = root().reserved();
    // No release brings a total past the bound back under it, so a waiter
    // past it gets the typed refusal instead of a wait.
    Waiter over(root(), MAX_RESERVED + 1);
    CHECK(over.node->push() == Status::OverBudget);
    CHECK_FALSE(over.resumed.load());
    CHECK(root().try_reserve(MAX_RESERVED + 1).status() == Status::OverBudget);
    CHECK(PoolAccess::reserve(root(), MAX_RESERVED + 1).status() ==
          Status::OverBudget);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("counted external bytes past the address space refuse every byte") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    Config c = no_cap();
    c.budget = reserved0 + 64 * MIB;
    configure(c);
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    {
        ExternalSlot top = attach_external("wrap_top");
        REQUIRE(top);
        top.set(ALL);
        CHECK(root().try_reserve(1).status() == Status::OverBudget);
        CHECK(PoolAccess::reserve(root(), 1).status() == Status::OverBudget);
    }
    {
        // Two slots whose sum wraps to zero.
        ExternalSlot a = attach_external("wrap_a");
        ExternalSlot b = attach_external("wrap_b");
        REQUIRE(a);
        REQUIRE(b);
        a.set(ALL / 2 + 1);
        b.set(ALL / 2 + 1);
        CHECK(root().try_reserve(1).status() == Status::OverBudget);
    }
    Reservation fits = root().try_reserve(1);
    CHECK(fits);
    fits.release();
    CHECK(root().reserved() == reserved0);
    configure(no_cap());
}

// In a fresh process no configure() has run.
TEST_CASE("default cap before configure" * doctest::skip()) {
    fresh_process::announce();
    const std::size_t cap = default_hard_cap();
    REQUIRE(cap > 0);
    CHECK(hard_cap() == cap);
    // Taken from the machine, not from what is free while a test runs.
    CHECK(read_physical_memory() > read_free_memory());
    if (read_process_limit() == 0)
        CHECK(cap == read_physical_memory() / 100 *
                         constants::DEFAULT_HARD_CAP_PERCENT);
    // The thread's heap is in place before anything is measured.
    deallocate(allocate(64, 16));
    CHECK(config().hard_cap == 0);
    CHECK(explicit_hard_cap() == 0);
    // In force for the first fallible block, which the cap refuses before it
    // maps anything.
    const std::size_t backed = backed_total();
    CHECK(try_allocate(cap + MIB, 16) == nullptr);
    CHECK(last_refused() == Refused::Cap);
    CHECK(backed_total() == backed);
}

TEST_CASE("the default cap is in force before any configure") {
    CHECK(fresh_process::run("default cap before configure", 60000).ok());
}

TEST_CASE("cap off kept by save and restore" * doctest::skip()) {
    fresh_process::announce();
    configure(no_cap());
    CHECK(hard_cap() == 0);
    const Config saved = config();
    CHECK(saved.hard_cap == NO_HARD_CAP);
    CHECK(explicit_hard_cap() == 0);
    // The saved value turns the cap off again, not back to the default.
    configure(saved);
    CHECK(hard_cap() == 0);
    CHECK(config().hard_cap == NO_HARD_CAP);
    // An explicit cap reads back as given; zero is the default again.
    Config set;
    set.hard_cap = 3 * 1024 * MIB;
    configure(set);
    CHECK(hard_cap() == 3 * 1024 * MIB);
    CHECK(config().hard_cap == 3 * 1024 * MIB);
    CHECK(explicit_hard_cap() == 3 * 1024 * MIB);
    configure(Config{});
    CHECK(hard_cap() == default_hard_cap());
    CHECK(config().hard_cap == 0);
    CHECK(explicit_hard_cap() == 0);
}

TEST_CASE("a cap turned off stays off after a save and restore") {
    CHECK(fresh_process::run("cap off kept by save and restore", 60000).ok());
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

TEST_CASE("a cold thread whose first heap map fails gets null") {
    std::atomic<bool> done{false};
    std::vector<std::thread> holders = hold_free_heaps(done);
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t backed = backed_total();
    void* first = reinterpret_cast<void*>(1);
    void* second = nullptr;
    std::size_t backed_after = 0;
    {
        CapSettings settings(backed + 64 * MIB);
        std::thread cold([&] {
            fail_next_map();
            first = try_allocate(64, 16);
            backed_after = backed_total();
            second = try_allocate(64, 16);
            deallocate(second);
        });
        cold.join();
    }
    CHECK(first == nullptr);
    CHECK(backed_after == backed);
    CHECK(second != nullptr);
    done.store(true, std::memory_order_release);
    for (auto& th : holders) th.join();
    check_exact(reserved0);
}

TEST_CASE("a backing that fails gives its charge back and is not OverCap") {
    // A size class no other case here uses, so no cached run serves it.
    constexpr std::size_t SIZE = 40 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    CapSettings settings(backed_total() + 128 * MIB);
    const std::size_t backed = backed_total();
    // The cap passed the charge; the map failed after it.
    fail_next_map();
    Status why = Status::Ok;
    CHECK(try_allocate_at(SIZE, 16, general(), nullptr, why) == nullptr);
    CHECK(why == Status::OverBudget);
    CHECK(last_refused() == Refused::Map);
    CHECK(last_refused_cap() == 0);
    CHECK(backed_total() == backed);
    fail_next_map();
    CHECK(try_allocate(SIZE, 16) == nullptr);
    CHECK(backed_total() == backed);
    void* p = try_allocate(SIZE, 16);
    REQUIRE(p != nullptr);
    check_exact(reserved0);
    deallocate(p);
    check_exact(reserved0);
}

TEST_CASE("a refusal names the cause of its own allocation") {
    trim(Mode::All);
    CapSettings settings(backed_total() + 16 * MIB);
    Status why = Status::Ok;
    // The cap refuses: OverCap, with the cap it read.
    CHECK(try_allocate_at(32 * MIB, 16, general(), nullptr, why) == nullptr);
    CHECK(why == Status::OverCap);
    CHECK(last_refused() == Refused::Cap);
    CHECK(last_refused_cap() == hard_cap());
    // A size past the address space returns before any charge, and does not
    // keep the earlier cap.
    why = Status::Ok;
    CHECK(try_allocate_at(std::numeric_limits<std::size_t>::max() - 8, 16,
                          general(), nullptr, why) == nullptr);
    CHECK(why == Status::OverBudget);
    CHECK(last_refused() == Refused::Size);
    CHECK(last_refused_cap() == 0);
}

TEST_CASE("fatal map failure after a cap refusal" * doctest::skip()) {
    fresh_process::announce_abort();
    {
        CapSettings settings(backed_total() + 16 * MIB);
        CHECK(try_allocate(32 * MIB, 16) == nullptr);
    }
    // No cap now: the abort below is the map's, and names no cap.
    fail_next_map();
    allocate(40 * MIB + 7, 16);
}

TEST_CASE("an abort after a cap refusal names only its own cause") {
    auto result =
        fresh_process::run("fatal map failure after a cap refusal", 60000);
    CHECK(result.aborted_with("out of memory allocating 41943047 bytes\n"));
    CHECK_FALSE(result.aborted_with(constants::HARD_LIMIT_ENV));
}

// The thread that pauses at a probe point; the others pass through.
thread_local bool t_pause = false;
std::atomic<bool> g_paused{false};
std::atomic<bool> g_resume{false};
CapProbe g_pause_at = CapProbe::CapRead;

void reset_pause(CapProbe point) {
    g_pause_at = point;
    g_paused.store(false);
    g_resume.store(false);
}

void pause_once(CapProbe point) noexcept {
    if (point != g_pause_at || !t_pause) return;
    t_pause = false;
    g_paused.store(true, std::memory_order_release);
    static_cast<void>(wait_for(g_resume));
}

// Waits until the paused thread reached its probe or ended without it.
bool paused_or_done(const std::atomic<bool>& done) {
    const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
    while (!g_paused.load(std::memory_order_acquire) &&
           !done.load(std::memory_order_acquire)) {
        if (dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

thread_local bool t_first = false;
std::atomic<bool> g_first_checked{false};
std::atomic<bool> g_second_done{false};

// The first thread stops after it passed the cap and before it backs its
// pages, until the second thread's allocation has finished.
void hold_first_after_check(CapProbe point) noexcept {
    if (point != CapProbe::BackChecked || !t_first) return;
    t_first = false;
    g_first_checked.store(true, std::memory_order_release);
    static_cast<void>(wait_for(g_second_done));
}

TEST_CASE("two threads racing for the last backing bytes: one wins") {
    constexpr std::size_t S = 16 * MIB;
    std::atomic<bool> warm_a{false};
    std::atomic<bool> warm_b{false};
    std::atomic<bool> start{false};
    void* got_a = nullptr;
    void* got_b = nullptr;
    g_first_checked.store(false);
    g_second_done.store(false);
    std::thread a([&] {
        deallocate(allocate(64, 16));
        warm_a.store(true, std::memory_order_release);
        if (!wait_for(start)) return;
        t_first = true;
        got_a = try_allocate(S, 16);
        t_first = false;
    });
    std::thread b([&] {
        deallocate(allocate(64, 16));
        warm_b.store(true, std::memory_order_release);
        if (!wait_for(g_first_checked)) return;
        got_b = try_allocate(S, 16);
        g_second_done.store(true, std::memory_order_release);
    });
    REQUIRE(wait_for(warm_a));
    REQUIRE(wait_for(warm_b));
    trim(Mode::All);
    const std::size_t base = page_reserved();
    const std::size_t cap = base + S + S / 2;
    std::size_t backed = 0;
    {
        CapSettings settings(cap);
        set_cap_probe(hold_first_after_check);
        start.store(true, std::memory_order_release);
        a.join();
        b.join();
        set_cap_probe(nullptr);
        backed = page_reserved();
    }
    CHECK(g_first_checked.load());
    CHECK((got_a == nullptr) != (got_b == nullptr));
    CHECK(backed <= cap);
    deallocate(got_a);
    deallocate(got_b);
}

TEST_CASE("a backing between another backing's read and swap is seen by it") {
    // Sizes no other case here uses, so no cached run serves them.
    constexpr std::size_t PROMISED = 16 * MIB + 3;
    constexpr std::size_t BLOCK = 12 * MIB + 1;
    trim(Mode::All);
    const std::size_t base = page_reserved();
    // Room for the block and one of the two others.
    const std::size_t cap = base + BLOCK + PROMISED + 6 * MIB;
    void* first = nullptr;
    void* second = nullptr;
    void* block = nullptr;
    std::size_t backed_after = 0;
    {
        CapSettings settings(cap);
        std::atomic<bool> warm{false};
        std::atomic<bool> start{false};
        std::atomic<bool> done{false};
        // Warm before the cap fills, so its backing is only the block.
        std::thread other([&] {
            deallocate(allocate(64, 16));
            warm.store(true, std::memory_order_release);
            if (!wait_for(start)) return;
            t_pause = true;
            second = try_allocate(PROMISED, 16);
            t_pause = false;
            done.store(true, std::memory_order_release);
        });
        REQUIRE(wait_for(warm));
        block = allocate(BLOCK, 16);
        touch(block, BLOCK);
        reset_pause(CapProbe::BackRead);
        set_cap_probe(pause_once);
        start.store(true, std::memory_order_release);
        // The first backing runs while the other one holds a stale read.
        REQUIRE(paused_or_done(done));
        first = try_allocate(PROMISED, 16);
        g_resume.store(true, std::memory_order_release);
        other.join();
        set_cap_probe(nullptr);
        CHECK(g_paused.load());
        backed_after = page_reserved();
        CHECK(first != nullptr);
        CHECK(second == nullptr);
    }
    CHECK(backed_after <= cap);
    deallocate(first);
    deallocate(second);
    deallocate(block);
}

void* g_freed_block = nullptr;
std::size_t g_refill_bytes = 0;
void* g_refill_block = nullptr;

// While an infallible backing holds a stale read: a block goes back and a
// fallible block of the same size takes its run.
void free_then_refill(CapProbe point) noexcept {
    if (point != CapProbe::BackRead || !t_pause) return;
    t_pause = false;
    deallocate(g_freed_block);
    g_freed_block = nullptr;
    g_refill_block = try_allocate(g_refill_bytes, 16);
}

TEST_CASE("a free and a refill between a backing's read and swap") {
    constexpr std::size_t CACHED = 6 * MIB;
    constexpr std::size_t REFILL = 16 * MIB;
    constexpr std::size_t BLOCK = 12 * MIB + 1;
    // The thread's heap is in place before anything is measured.
    deallocate(allocate(64, 16));
    trim(Mode::All);
    const std::size_t empty = page_reserved();
    // The refill reuses the run the free gives back, so the counter reads the
    // same before and after the two.
    void* held = allocate(REFILL, 16);
    touch(held, REFILL);
    const std::size_t promised = page_reserved() - empty;
    const std::size_t base = page_reserved();
    // Idle backed pages the backing can purge to make room.
    void* idle = allocate(CACHED + 1, 16);
    touch(idle, CACHED + 1);
    deallocate(idle);
    REQUIRE(page_reserved() >= base + CACHED);
    const std::size_t cap = base + BLOCK + 3 * MIB;
    void* block = nullptr;
    std::size_t backed_after = 0;
    {
        CapSettings settings(cap);
        g_freed_block = held;
        g_refill_bytes = REFILL;
        g_refill_block = nullptr;
        set_cap_probe(free_then_refill);
        t_pause = true;
        block = allocate(BLOCK, 16);
        t_pause = false;
        set_cap_probe(nullptr);
        REQUIRE(block != nullptr);
        // Measured before any trim: the backing purged what it needed.
        backed_after = page_reserved();
        CHECK(g_refill_block != nullptr);
    }
    CHECK(promised > 0);
    CHECK(backed_after <= cap);
    deallocate(block);
    deallocate(g_refill_block);
}

// Runs @p body on a new thread that pauses at the first cap read it makes,
// and runs @p change while it is paused.
template <class Body, class Change>
void cap_change_during(Body body, Change change) {
    std::atomic<bool> warm{false};
    std::atomic<bool> start{false};
    std::atomic<bool> done{false};
    reset_pause(CapProbe::CapRead);
    std::thread worker([&] {
        deallocate(allocate(64, 16));
        warm.store(true, std::memory_order_release);
        if (!wait_for(start)) return;
        t_pause = true;
        body();
        t_pause = false;
        done.store(true, std::memory_order_release);
    });
    REQUIRE(wait_for(warm));
    set_cap_probe(pause_once);
    start.store(true, std::memory_order_release);
    REQUIRE(paused_or_done(done));
    CHECK(g_paused.load());
    change();
    g_resume.store(true, std::memory_order_release);
    worker.join();
    set_cap_probe(nullptr);
}

TEST_CASE("an infallible backing keeps the cap it read when it is cleared") {
    constexpr std::size_t BLOCK = 10 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    void* block = nullptr;
    {
        CapSettings settings(backed_total() + 32 * MIB);
        cap_change_during([&] { block = allocate(BLOCK, 16); },
                          [] { configure(no_cap()); });
    }
    REQUIRE(block != nullptr);
    touch(block, BLOCK);
    deallocate(block);
    check_exact(reserved0);
}

TEST_CASE("an infallible backing keeps the cap it read when it is lowered") {
    constexpr std::size_t BLOCK = 10 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    void* block = nullptr;
    {
        CapSettings settings(backed_total() + 32 * MIB);
        cap_change_during([&] { block = allocate(BLOCK, 16); },
                          [] { set_hard_cap(backed_total()); });
    }
    REQUIRE(block != nullptr);
    touch(block, BLOCK);
    deallocate(block);
    check_exact(reserved0);
}

TEST_CASE("a backing that read no cap stays counted when one is set") {
    constexpr std::size_t BLOCK = 10 * MIB + 1;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t backed0 = backed_total();
    void* block = nullptr;
    {
        CapSettings settings(NO_HARD_CAP);
        cap_change_during([&] { block = allocate(BLOCK, 16); },
                          [&] {
                              Config c;
                              c.hard_cap = backed0 + 16 * MIB;
                              configure(c);
                          });
        REQUIRE(block != nullptr);
        check_exact(reserved0);
        // The block takes 10 of the cap's 16 MiB.
        CHECK(root().try_reserve(8 * MIB).status() == Status::OverCap);
        CHECK(root().try_reserve(4 * MIB));
    }
    deallocate(block);
    check_exact(reserved0);
}

TEST_CASE("a reservation keeps the cap it read when it is cleared") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    bool admitted = false;
    {
        CapSettings settings(backed_total() + 32 * MIB);
        cap_change_during(
            [&] {
                Reservation r = root().try_reserve(8 * MIB);
                admitted = static_cast<bool>(r);
            },
            [] { configure(no_cap()); });
    }
    CHECK(admitted);
    check_exact(reserved0);
}

TEST_CASE("a reservation keeps the cap it read when it is lowered") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    const std::size_t base = backed_total();
    bool admitted = false;
    {
        CapSettings settings(base + 32 * MIB);
        cap_change_during(
            [&] {
                Reservation r = root().try_reserve(8 * MIB);
                admitted = static_cast<bool>(r);
            },
            [&] {
                Config c;
                c.hard_cap = base + MIB;
                configure(c);
            });
        // The lower cap meets every reservation that starts after it.
        CHECK(root().try_reserve(8 * MIB).status() == Status::OverCap);
    }
    CHECK(admitted);
    check_exact(reserved0);
}

// Threads marked t_hold stop at their cap read until g_go; g_held counts them.
thread_local bool t_hold = false;
std::atomic<int> g_held{0};
std::atomic<bool> g_go{false};

void hold_at_cap_read(CapProbe point) noexcept {
    if (point != CapProbe::CapRead || !t_hold) return;
    t_hold = false;
    g_held.fetch_add(1, std::memory_order_acq_rel);
    static_cast<void>(wait_for(g_go));
}

bool wait_held(int n) {
    const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
    while (g_held.load(std::memory_order_acquire) < n) {
        if (dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

TEST_CASE("two reservations that read the cap at once: only one fits") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    PoolHandle a = root().child("cap_a", PoolKind::Scratch, {16 * MIB});
    PoolHandle b = root().child("cap_b", PoolKind::Scratch, {16 * MIB});
    REQUIRE(a);
    REQUIRE(b);
    Reservation got[2];
    std::atomic<int> warm{0};
    std::atomic<bool> start{false};
    Pool* pools[2] = {a.get(), b.get()};
    std::vector<std::thread> threads;
    for (int i = 0; i < 2; ++i) {
        threads.emplace_back([&, i] {
            deallocate(allocate(64, 16));
            warm.fetch_add(1, std::memory_order_acq_rel);
            if (!wait_for(start)) return;
            t_hold = true;
            got[i] = pools[i]->try_reserve(8 * MIB);
            t_hold = false;
        });
    }
    while (warm.load(std::memory_order_acquire) < 2) std::this_thread::yield();
    {
        CapSettings settings(backed_total() + reserved0 + 12 * MIB);
        g_held.store(0);
        g_go.store(false);
        set_cap_probe(hold_at_cap_read);
        start.store(true, std::memory_order_release);
        CHECK(wait_held(2));
        g_go.store(true, std::memory_order_release);
        for (std::thread& t : threads) t.join();
        set_cap_probe(nullptr);
        CHECK(static_cast<bool>(got[0]) != static_cast<bool>(got[1]));
        const Reservation& lost = got[0] ? got[1] : got[0];
        CHECK(lost.status() == Status::OverCap);
        CHECK(root().reserved() <= reserved0 + 12 * MIB);
    }
    got[0].release();
    got[1].release();
    check_exact(reserved0);
}

std::atomic<bool> g_resolving{false};
std::atomic<bool> g_resolve_go{false};
thread_local bool t_resolver = false;

void hold_resolver(CapProbe point) noexcept {
    if (point != CapProbe::CapResolve || !t_resolver) return;
    t_resolver = false;
    g_resolving.store(true, std::memory_order_release);
    static_cast<void>(wait_for(g_resolve_go));
}

// A forked child reads the cap; true when it is @p want.
bool child_reads_cap(std::size_t want) {
    const pid_t pid = ::fork();
    if (pid == 0) ::_exit(hard_cap() == want ? 0 : 1);
    int status = -1;
    return pid > 0 && ::waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
           WEXITSTATUS(status) == 0;
}

TEST_CASE("cap resolve beside a paused resolver" * doctest::skip()) {
    fresh_process::announce();
    const std::size_t want = default_hard_cap();
    // A machine whose memory limit cannot be read has no default cap.
    if (want == 0) return;
    unresolve_hard_cap();
    set_cap_probe(hold_resolver);
    std::size_t first = 0;
    std::thread resolver([&] {
        t_resolver = true;
        first = hard_cap();
    });
    const bool paused = wait_for(g_resolving);
    // While the first reader waits, a fork child and a second reader each
    // get the default, never no cap.
    const bool child_ok = paused && child_reads_cap(want);
    const std::size_t second = hard_cap();
    g_resolve_go.store(true, std::memory_order_release);
    resolver.join();
    set_cap_probe(nullptr);
    REQUIRE(paused);
    CHECK(child_ok);
    CHECK(second == want);
    CHECK(first == want);
    CHECK(hard_cap() == want);
    CHECK(config().hard_cap == 0);
    CHECK(child_reads_cap(want));
}

TEST_CASE("no reader or fork child sees the cap off while it resolves") {
    CHECK(
        fresh_process::run("cap resolve beside a paused resolver", 60000).ok());
}

TEST_CASE("a waiter and a direct reservation never both take the last room") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    PoolHandle a = root().child("cap_wait", PoolKind::Scratch, {8 * MIB});
    PoolHandle b = root().child("cap_direct", PoolKind::Scratch, {16 * MIB});
    REQUIRE(a);
    REQUIRE(b);
    Reservation direct;
    std::atomic<bool> warm{false};
    std::atomic<bool> start{false};
    std::thread d([&] {
        deallocate(allocate(64, 16));
        warm.store(true, std::memory_order_release);
        if (!wait_for(start)) return;
        t_hold = true;
        direct = b->try_reserve(8 * MIB);
        t_hold = false;
    });
    REQUIRE(wait_for(warm));
    {
        CapSettings settings(backed_total() + reserved0 + 20 * MIB);
        Reservation full = a->try_reserve(8 * MIB);
        REQUIRE(full);
        Waiter w(*a, 8 * MIB);
        REQUIRE(w.node->push() == Status::Pending);
        g_held.store(0);
        g_go.store(false);
        set_cap_probe(hold_at_cap_read);
        start.store(true, std::memory_order_release);
        REQUIRE(wait_held(1));
        // The waiter takes 8 of the 12 MiB left while the direct one waits
        // after its cap read.
        PoolAccess::raise_limit(*a, 8 * MIB);
        CHECK(w.node->state() == WaitState::Granted);
        g_go.store(true, std::memory_order_release);
        d.join();
        set_cap_probe(nullptr);
        CHECK_FALSE(direct);
        CHECK(direct.status() == Status::OverCap);
        CHECK(root().reserved() <= reserved0 + 20 * MIB);
        Reservation taken = w.node->take();
        CHECK(taken);
        taken.release();
        full.release();
    }
    direct.release();
    check_exact(reserved0);
}

struct Actor;
thread_local Actor* t_actor = nullptr;

// A test thread that stops at its at-th hit of one probe point until it is let
// go, and says when it waits on a pool lock another thread holds. A thread
// stopped inside a pool update holds that pool's lock, so every other step of
// a forced schedule runs on an actor of its own, never inline.
struct Actor {
    static constexpr int RUNNING = 0;
    static constexpr int PAUSED = 1;
    static constexpr int BLOCKED = 2;
    static constexpr int DONE = 3;

    CapProbe point = CapProbe::PoolCharged;
    int at = 0;
    int seen = 0;
    std::atomic<int> state{RUNNING};
    std::atomic<bool> go{false};
    std::thread thread;

    Actor() = default;
    Actor(const Actor&) = delete;
    Actor& operator=(const Actor&) = delete;
    ~Actor() { finish(); }

    // Runs @p fn on a new thread that stops at its @p hit-th @p stop (never
    // for 0), and waits until it stops, waits on a lock or ends.
    template <class Fn>
    void start(CapProbe stop, int hit, Fn fn) {
        point = stop;
        at = hit;
        thread = std::thread([this, fn] {
            t_actor = this;
            fn();
            t_actor = nullptr;
            state.store(DONE, std::memory_order_release);
        });
        CHECK(settled());
    }
    bool is(int s) const { return state.load(std::memory_order_acquire) == s; }
    bool settled() const {
        const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
        while (is(RUNNING)) {
            if (dstd::steady_now_ns() > end) return false;
            std::this_thread::yield();
        }
        return true;
    }
    // Lets a stopped thread go on and waits until it stops again, waits on a
    // lock or ends.
    void resume() {
        state.store(RUNNING, std::memory_order_release);
        go.store(true, std::memory_order_release);
        CHECK(settled());
    }
    bool done() const {
        const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
        while (!is(DONE)) {
            if (dstd::steady_now_ns() > end) return false;
            std::this_thread::yield();
        }
        return true;
    }
    void finish() {
        go.store(true, std::memory_order_release);
        if (thread.joinable()) thread.join();
    }
};

void actor_probe(CapProbe point) noexcept {
    Actor* a = t_actor;
    if (a == nullptr) return;
    if (point == CapProbe::PoolLockWait) {
        a->state.store(Actor::BLOCKED, std::memory_order_release);
        return;
    }
    if (point != a->point || a->at == 0 || ++a->seen != a->at) return;
    a->state.store(Actor::PAUSED, std::memory_order_release);
    static_cast<void>(wait_for(a->go));
}

// Runs @p first on a thread that stops at its @p at-th PoolCharged, then
// @p second on another thread until it ends or waits on a lock, then lets
// the first go on. True when the first stopped.
template <class First, class Second>
bool second_during_charge(int at, First first, Second second) {
    set_cap_probe(actor_probe);
    bool paused = false;
    {
        Actor a;
        a.start(CapProbe::PoolCharged, at, first);
        paused = a.is(Actor::PAUSED);
        Actor b;
        b.start(CapProbe::PoolCharged, 0, second);
        a.finish();
        b.finish();
    }
    set_cap_probe(nullptr);
    return paused;
}

// The rounded charge a child pool of @p total passes to its parent.
std::size_t rounded(std::size_t total) {
    if (total == 0) return 0;
    const std::size_t step = total < 16 * MIB   ? MIB
                             : total < 64 * MIB ? 4 * MIB
                                                : RESERVE_QUANTUM_MAX;
    return (total + step - 1) / step * step;
}

// An open child pool's charge in its parent is its rounded total.
void check_charge(const Pool& p) {
    CHECK(static_cast<std::size_t>(pool_charged(p)) == rounded(p.reserved()));
}

constexpr std::size_t HALF_MIB = MIB / 2;
// Room for one HALF_MIB request and not for two, nor for the 1 MiB a pool
// rounds two of them to.
constexpr std::size_t LAST_ROOM = 3 * MIB / 4;

// A hard cap that leaves @p room beside the backed bytes and @p admitted, read
// after a trim so no freed page adds room later.
void set_room(std::size_t admitted, std::size_t room) {
    trim(Mode::All);
    set_hard_cap(backed_total() + admitted + room);
}

TEST_CASE("a reservation never fits on a pool charge its parent lacks") {
    trim(Mode::All);
    const std::size_t admitted0 = admitted_reservations();
    PoolHandle p = root().child("cap_one", PoolKind::Scratch, {16 * MIB});
    REQUIRE(p);
    Reservation first;
    Reservation second;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, LAST_ROOM);
        // The first rounds the pool to 1 MiB and stops before the pool
        // commits it; the second fits that rounding but not the cap.
        CHECK(second_during_charge(
            1, [&] { first = p->try_reserve(HALF_MIB); },
            [&] { second = p->try_reserve(HALF_MIB); }));
        CHECK(first);
        CHECK_FALSE(second);
        CHECK(second.status() == Status::OverCap);
        CHECK(admitted_reservations() <= admitted0 + LAST_ROOM);
    }
    first.release();
    CHECK(admitted_reservations() == admitted0);
}

TEST_CASE("two sibling pools never share a parent charge past the cap") {
    trim(Mode::All);
    PoolHandle q = root().child("cap_parent");
    REQUIRE(q);
    PoolHandle held = q->child("cap_held");
    PoolHandle s1 = q->child("cap_s1");
    PoolHandle s2 = q->child("cap_s2");
    REQUIRE(held);
    REQUIRE(s1);
    REQUIRE(s2);
    // 16 MiB at the parent rounds it by 4 MiB: 1 MiB more from one sibling
    // raises it to 20 MiB, and 1 MiB from the other fits that rounding.
    Reservation base = held->try_reserve(16 * MIB);
    REQUIRE(base);
    const std::size_t admitted0 = admitted_reservations();
    Reservation first;
    Reservation second;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, LAST_ROOM);
        CHECK(second_during_charge(
            2, [&] { first = s1->try_reserve(HALF_MIB); },
            [&] { second = s2->try_reserve(HALF_MIB); }));
        CHECK(first);
        CHECK_FALSE(second);
        CHECK(second.status() == Status::OverCap);
        CHECK(admitted_reservations() <= admitted0 + LAST_ROOM);
    }
    first.release();
    base.release();
    CHECK(admitted_reservations() == admitted0 - 16 * MIB);
}

TEST_CASE("many reservations on one pool admit the room and no byte more") {
    constexpr int THREADS = 8;
    constexpr std::size_t ROOM = 3 * MIB;
    trim(Mode::All);
    PoolHandle p = root().child("cap_many", PoolKind::Scratch, {64 * MIB});
    REQUIRE(p);
    Reservation got[THREADS];
    std::atomic<int> warm{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> threads;
    for (int i = 0; i < THREADS; ++i) {
        threads.emplace_back([&, i] {
            deallocate(allocate(64, 16));
            warm.fetch_add(1, std::memory_order_acq_rel);
            if (!wait_for(start)) return;
            t_hold = true;
            got[i] = p->try_reserve(HALF_MIB);
            t_hold = false;
        });
    }
    while (warm.load(std::memory_order_acquire) < THREADS)
        std::this_thread::yield();
    const std::size_t admitted0 = admitted_reservations();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, ROOM);
        g_held.store(0);
        g_go.store(false);
        set_cap_probe(hold_at_cap_read);
        start.store(true, std::memory_order_release);
        CHECK(wait_held(THREADS));
        g_go.store(true, std::memory_order_release);
        for (std::thread& t : threads) t.join();
        set_cap_probe(nullptr);
        int admitted = 0;
        for (const Reservation& r : got) {
            if (r) {
                ++admitted;
            } else {
                CHECK(r.status() == Status::OverCap);
            }
        }
        // A refusal trims idle pages, which can add room; the backed bytes
        // and the admitted ones never pass the cap.
        CHECK(admitted >= static_cast<int>(ROOM / HALF_MIB));
        CHECK(admitted_reservations() ==
              admitted0 + static_cast<std::size_t>(admitted) * HALF_MIB);
        CHECK(backed_total() + admitted_reservations() <= hard_cap());
    }
    for (Reservation& r : got) r.release();
    CHECK(admitted_reservations() == admitted0);
}

TEST_CASE("a reservation a pool refuses gives back the room it was admitted") {
    trim(Mode::All);
    PoolHandle full = root().child("cap_full", PoolKind::Scratch, {MIB});
    PoolHandle p = root().child("cap_open", PoolKind::Scratch, {16 * MIB});
    REQUIRE(full);
    REQUIRE(p);
    Reservation fill = full->try_reserve(MIB);
    REQUIRE(fill);
    const std::size_t admitted0 = admitted_reservations();
    constexpr std::size_t ROOM = 4 * MIB;
    Reservation first;
    Reservation refused;
    Reservation rest;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, ROOM);
        // The pool refuses past the cap's admission while another
        // reservation is inside its pool's update; the refusal leaves the
        // room as it found it.
        CHECK(second_during_charge(
            1, [&] { first = p->try_reserve(HALF_MIB); },
            [&] {
                refused = full->try_reserve(MIB);
                CHECK(refused.status() == Status::OverBudget);
                CHECK(admitted_reservations() == admitted0 + HALF_MIB);
            }));
        REQUIRE(first);
        rest = root().try_reserve(ROOM - HALF_MIB);
        CHECK(rest);
        CHECK(root().try_reserve(1).status() == Status::OverCap);
        CHECK(admitted_reservations() == admitted0 + ROOM);
    }
    first.release();
    rest.release();
    CHECK(admitted_reservations() == admitted0);
    fill.release();
}

struct Giver : Reclaimer {
    explicit Giver(std::size_t initial) : bytes(initial) {}
    std::size_t reclaimable() const override { return bytes; }
    std::size_t reclaim(std::size_t target) override {
        const std::size_t given = target < bytes ? target : bytes;
        bytes -= given;
        return given;
    }
    std::size_t bytes;
};

// At this thread's second cap read, the retry after a reclaim request, the
// pool room frees and a filler takes the whole cap room before the retry is
// admitted.
thread_local int t_reads = 0;
thread_local bool t_fill = false;
Reservation g_filler;
Reservation g_pool_held;
std::size_t g_fill_bytes = 0;

void fill_at_retry(CapProbe point) noexcept {
    if (point != CapProbe::CapRead || !t_fill || ++t_reads != 2) return;
    t_fill = false;
    g_pool_held.release();
    g_filler = root().try_reserve(g_fill_bytes);
}

TEST_CASE("a reclaim retry the cap refuses is a cap wait") {
    trim(Mode::All);
    PoolHandle a = root().child("cap_reclaim", PoolKind::Scratch, {8 * MIB});
    REQUIRE(a);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*a, giver);
    REQUIRE(slot);
    g_pool_held = PoolAccess::reserve(*a, 8 * MIB);
    REQUIRE(g_pool_held);
    const std::size_t admitted0 = admitted_reservations();
    constexpr std::size_t ROOM = 12 * MIB;
    Reservation over;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, ROOM);
        g_fill_bytes = ROOM + 8 * MIB;
        t_reads = 0;
        t_fill = true;
        set_cap_probe(fill_at_retry);
        // The first try fits the cap and meets the pool limit, which posts a
        // reclaim request; the retry finds pool room and meets the cap the
        // filler took.
        over = PoolAccess::reserve(*a, 4 * MIB);
        set_cap_probe(nullptr);
        t_fill = false;
        CHECK(g_filler);
        CHECK_FALSE(over);
        CHECK(over.status() == Status::Pending);
        CHECK(last_reserve_cap_wait());
        CHECK(slot.take_request() == 4 * MIB);
    }
    g_filler.release();
    CHECK(admitted_reservations() == admitted0 - 8 * MIB);
}

TEST_CASE("a cap refusal inside a pool's rounding under a full parent waits") {
    trim(Mode::All);
    PoolHandle q = root().child("cap_full_parent", PoolKind::Scratch, {MIB});
    REQUIRE(q);
    PoolHandle p = q->child("cap_rounded");
    REQUIRE(p);
    // One byte rounds the pool to 1 MiB, the whole parent limit.
    Reservation one = p->try_reserve(1);
    REQUIRE(one);
    REQUIRE(q->reserved() == MIB);
    // Its cap room keeps the cap above the waiter's request.
    Reservation filler = root().try_reserve(MIB);
    REQUIRE(filler);
    Waiter w(*p, HALF_MIB);
    const std::size_t admitted0 = admitted_reservations();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, HALF_MIB / 8);
        REQUIRE(HALF_MIB <= reservation_cap());
        // The pool tree takes HALF_MIB inside the rounding with no change at
        // the parent; only the cap refuses. The direct calls say so; the
        // blocking call and the waiter fit the cap once it has room, so they
        // wait.
        CHECK(p->try_reserve(HALF_MIB).status() == Status::OverCap);
        CHECK(PoolAccess::reserve(*p, HALF_MIB).status() == Status::Pending);
        CHECK(last_reserve_cap_wait());
        CHECK(w.node->push() == Status::Pending);
        CHECK(w.node->state() == WaitState::Waiting);
        CHECK(admitted_reservations() == admitted0);
        // The filler's release gives the cap room back and wakes the queue.
        filler.release();
        CHECK(w.node->state() == WaitState::Granted);
        CHECK(w.resumed.load());
    }
    Reservation taken = w.node->take();
    CHECK(taken);
    taken.release();
    Reservation fits = p->try_reserve(HALF_MIB);
    CHECK(fits);
    fits.release();
    one.release();
    CHECK(admitted_reservations() == admitted0 - 1 - MIB);
}

TEST_CASE("a cap refusal whose pool rounding passes a parent limit waits") {
    trim(Mode::All);
    PoolHandle q =
        root().child("cap_part_parent", PoolKind::Scratch, {MIB + HALF_MIB});
    REQUIRE(q);
    PoolHandle s = q->child("cap_sibling");
    PoolHandle c = q->child("cap_empty");
    REQUIRE(s);
    REQUIRE(c);
    Reservation held = s->try_reserve(1);
    REQUIRE(held);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*s, giver);
    REQUIRE(slot);
    const std::size_t admitted0 = admitted_reservations();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, 0);
        // One byte rounds the empty pool to 1 MiB, which passes the parent's
        // limit by HALF_MIB: the pool's refusal, with the rounded shortfall.
        CHECK(c->try_reserve(1).status() == Status::OverBudget);
        CHECK_FALSE(PoolAccess::reserve(*c, 1));
        CHECK(slot.take_request() == HALF_MIB);
        CHECK(admitted_reservations() == admitted0);
    }
    // The write path with no cap gives the same verdict and shortfall.
    CHECK(c->try_reserve(1).status() == Status::OverBudget);
    CHECK_FALSE(PoolAccess::reserve(*c, 1));
    CHECK(slot.take_request() == HALF_MIB);
    // The rounding fits the empty parent, so a release can fit it.
    Waiter w(*c, 1);
    CHECK(w.node->push() == Status::Pending);
    held.release();
    CHECK(w.node->state() == WaitState::Granted);
    CHECK(w.resumed.load());
    Reservation granted = w.node->take();
    CHECK(granted);
    granted.release();
    CHECK(admitted_reservations() == admitted0 - 1);
}

TEST_CASE("a request whose rounding passes an empty parent never waits") {
    trim(Mode::All);
    PoolHandle q =
        root().child("cap_half_parent", PoolKind::Scratch, {HALF_MIB});
    REQUIRE(q);
    PoolHandle c = q->child("cap_unlimited");
    PoolHandle other = root().child("cap_behind");
    REQUIRE(c);
    REQUIRE(other);
    Reservation full = q->try_reserve(HALF_MIB);
    REQUIRE(full);
    Waiter first(*q, HALF_MIB);
    REQUIRE(first.node->push() == Status::Pending);
    // One byte rounds the child to 1 MiB, past the whole parent limit: no
    // release can fit it, so it is refused at once and never heads the queue.
    Waiter never(*c, 1);
    CHECK(never.node->push() == Status::OverBudget);
    CHECK(c->try_reserve(1).status() == Status::OverBudget);
    CHECK(PoolAccess::reserve(*c, 1).status() == Status::OverBudget);
    Waiter behind(*other, 1);
    CHECK(behind.node->push() == Status::Pending);
    full.release();
    CHECK(first.node->state() == WaitState::Granted);
    CHECK(behind.node->state() == WaitState::Granted);
    CHECK(behind.resumed.load());
    Reservation a = first.node->take();
    Reservation b = behind.node->take();
    CHECK(a);
    CHECK(b);
    a.release();
    b.release();
    CHECK(q->reserved() == 0);
    CHECK(c->reserved() == 0);
}

TEST_CASE("a release during a growth's parent update refuses no request") {
    trim(Mode::All);
    PoolHandle q = root().child("neg_parent", PoolKind::Scratch, {32 * MIB});
    REQUIRE(q);
    PoolHandle grows = q->child("neg_grows");
    PoolHandle next = q->child("neg_next");
    PoolHandle capped = q->child("neg_capped");
    REQUIRE(grows);
    REQUIRE(next);
    REQUIRE(capped);
    Reservation small = grows->try_reserve(1);
    REQUIRE(small);
    REQUIRE(q->reserved() == MIB);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*grows, giver);
    REQUIRE(slot);
    Reservation grown;
    Reservation beside;
    // The growth raises its pool's charge from 1 to 20 MiB and stops inside
    // the parent's update. The release of the first byte meets the pool the
    // growth holds and goes on after it.
    CHECK(second_during_charge(
        1, [&] { grown = grows->try_reserve(16 * MIB); },
        [&] {
            small.release();
            beside = next->try_reserve(1);
            CHECK(beside);
            CapSettings settings(NO_HARD_CAP);
            set_room(admitted_reservations(), 0);
            // Only the cap refuses: no false pool refusal, no reclaim ask.
            CHECK(capped->try_reserve(1).status() == Status::OverCap);
            CHECK(PoolAccess::reserve(*capped, 1).status() == Status::Pending);
            CHECK(last_reserve_cap_wait());
            CHECK(slot.take_request() == 0);
        }));
    CHECK(grown);
    // The parent holds each child's rounded charge: 16 MiB and 1 MiB.
    CHECK(q->reserved() == 17 * MIB);
    grown.release();
    beside.release();
    CHECK(q->reserved() == 0);
}

TEST_CASE("a growth refused at a full parent leaves every level exact") {
    trim(Mode::All);
    PoolHandle q = root().child("owe_parent", PoolKind::Scratch, {16 * MIB});
    REQUIRE(q);
    PoolHandle grows = q->child("owe_grows");
    PoolHandle sibling = q->child("owe_sibling");
    REQUIRE(grows);
    REQUIRE(sibling);
    const std::size_t root0 = root().reserved();
    Reservation small = grows->try_reserve(1);
    REQUIRE(small);
    REQUIRE(q->reserved() == MIB);
    Reservation grown;
    Reservation beside;
    Reservation direct;
    // The growth raises its pool's rounded total from 1 to 20 MiB, past the
    // parent's limit. A release, a sibling and a direct reservation run beside
    // it: no level may pass its limit, and each level holds the rounded
    // charges of what is live below it.
    second_during_charge(
        1, [&] { grown = grows->try_reserve(16 * MIB); },
        [&] {
            small.release();
            beside = sibling->try_reserve(1);
            CHECK(beside);
            direct = q->try_reserve(16 * MIB);
        });
    CHECK_FALSE(grown);
    CHECK(grown.status() == Status::OverBudget);
    CHECK(grows->reserved() == 0);
    CHECK(q->reserved() <= 16 * MIB);
    check_charge(*grows);
    check_charge(*sibling);
    check_charge(*q);
    CHECK(q->reserved() == static_cast<std::size_t>(pool_charged(*grows) +
                                                    pool_charged(*sibling)) +
                               direct.bytes());
    CHECK(root().reserved() ==
          root0 + static_cast<std::size_t>(pool_charged(*q)));
    beside.release();
    direct.release();
    CHECK(q->reserved() == 0);
    CHECK(root().reserved() == root0);
    // The whole limit is free again and no byte more.
    Reservation over = q->try_reserve(16 * MIB + 1);
    CHECK(over.status() == Status::OverBudget);
    Reservation full = grows->try_reserve(16 * MIB);
    CHECK(full);
    full.release();
    CHECK(q->reserved() == 0);
    CHECK(root().reserved() == root0);
}

// A budget of the root's reservations plus @p room, no hard cap and
// @p headroom of reclaim slack. The defaults with no cap after.
struct SlackSettings {
    SlackSettings(std::size_t room, std::size_t headroom) {
        Config c = no_cap();
        c.budget = root().reserved() + room;
        c.spill_headroom = headroom;
        configure(c);
    }
    ~SlackSettings() { configure(no_cap()); }
    SlackSettings(const SlackSettings&) = delete;
    SlackSettings& operator=(const SlackSettings&) = delete;
};

TEST_CASE(
    "a request that fits the reclaim headroom is admitted while it runs") {
    trim(Mode::All);
    PoolHandle c = root().child("slack_child");
    REQUIRE(c);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*c, giver);
    REQUIRE(slot);
    // With no other reservation the root charge of 17 MiB rounds to 20 MiB,
    // past the budget by 3 MiB and inside the headroom.
    REQUIRE(root().reserved() < 3 * MIB);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(17 * MIB, 4 * MIB);
    {
        ReclaimGuard guard = slot.begin_reclaim();
        Reservation direct = c->try_reserve(17 * MIB);
        CHECK(direct);
        direct.release();
        Reservation blocking = PoolAccess::reserve(*c, 17 * MIB);
        CHECK(blocking);
        blocking.release();
    }
    // With no reclaim running the headroom is gone and no release can fit it.
    CHECK(c->try_reserve(17 * MIB).status() == Status::OverBudget);
    Waiter w(*c, 17 * MIB);
    CHECK(w.node->push() == Status::OverBudget);
    CHECK(slot.take_request() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE(
    "a waiter that fits only the headroom waits while it runs and no longer") {
    trim(Mode::All);
    PoolHandle c = root().child("slack_park");
    PoolHandle other = root().child("slack_holder");
    REQUIRE(c);
    REQUIRE(other);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*c, giver);
    REQUIRE(slot);
    REQUIRE(root().reserved() < 3 * MIB);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(17 * MIB, 4 * MIB);
    Reservation held = other->try_reserve(4 * MIB);
    REQUIRE(held);
    {
        // The headroom admits it on an empty tree but not beside the holder:
        // it waits, and the holder's release during the reclaim lets it in.
        Waiter w(*c, 17 * MIB);
        ReclaimGuard guard = slot.begin_reclaim();
        CHECK(w.node->push() == Status::Pending);
        CHECK(w.node->state() == WaitState::Waiting);
        held.release();
        CHECK(w.node->state() == WaitState::Granted);
        CHECK(w.resumed.load());
        Reservation taken = w.node->take();
        CHECK(taken);
    }
    held = other->try_reserve(4 * MIB);
    REQUIRE(held);
    {
        // Once the reclaim ends no release can fit it: the end of the guard
        // refuses it.
        Waiter w(*c, 17 * MIB);
        {
            ReclaimGuard guard = slot.begin_reclaim();
            CHECK(w.node->push() == Status::Pending);
            CHECK(w.node->state() == WaitState::Waiting);
        }
        CHECK(w.node->state() == WaitState::Refused);
        CHECK(w.resumed.load());
        CHECK(w.node->take().status() == Status::OverBudget);
    }
    held.release();
    CHECK(root().reserved() == reserved0);
}

// At this thread's second cap read, the retry after a reclaim request, the
// budget drops below the request.
thread_local int t_drop_reads = 0;
thread_local bool t_drop = false;
std::size_t g_drop_to = 0;

void drop_budget_at_retry(CapProbe point) noexcept {
    if (point != CapProbe::CapRead || !t_drop || ++t_drop_reads != 2) return;
    t_drop = false;
    Manager::get().set_budget(g_drop_to);
}

TEST_CASE("a reclaim retry under a budget that dropped below it is refused") {
    trim(Mode::All);
    PoolHandle a = root().child("drop_budget");
    REQUIRE(a);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*a, giver);
    REQUIRE(slot);
    const std::size_t reserved0 = root().reserved();
    {
        SlackSettings settings(MIB, 0);
        Reservation held = a->try_reserve(MIB);
        REQUIRE(held);
        g_drop_to = HALF_MIB;
        t_drop_reads = 0;
        t_drop = true;
        set_cap_probe(drop_budget_at_retry);
        // The first try meets the budget and posts a reclaim request; before
        // the retry the budget drops below the request, so no release can
        // fit it: the typed refusal, not a wait.
        Reservation r = PoolAccess::reserve(*a, MIB);
        set_cap_probe(nullptr);
        t_drop = false;
        CHECK(t_drop_reads >= 2);
        CHECK_FALSE(r);
        CHECK(r.status() == Status::OverBudget);
        CHECK(slot.take_request() == MIB);
    }
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a head the cap stops waits and the next waits behind it") {
    constexpr std::size_t QUARTER_MIB = MIB / 4;
    trim(Mode::All);
    PoolHandle q = root().child("cap_pass_parent", PoolKind::Scratch, {MIB});
    REQUIRE(q);
    PoolHandle c = q->child("cap_pass", PoolKind::Scratch, {HALF_MIB});
    REQUIRE(c);
    Reservation full = c->try_reserve(HALF_MIB);
    REQUIRE(full);
    REQUIRE(q->reserved() == MIB);
    Waiter head(*c, QUARTER_MIB);
    Waiter next(*c, 1);
    // Both wait on the pool's own limit, in arrival order.
    REQUIRE(head.node->push() == Status::Pending);
    REQUIRE(next.node->push() == Status::Pending);
    const std::size_t admitted0 = admitted_reservations();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, QUARTER_MIB / 2);
        // The raise lets the pool tree take both inside the pool's rounding
        // with the parent full; the cap stops the head, which fits it once a
        // holder releases, so it waits and the next waits behind it.
        PoolAccess::raise_limit(*c, HALF_MIB);
        CHECK(head.node->state() == WaitState::Waiting);
        CHECK_FALSE(head.resumed.load());
        CHECK(next.node->state() == WaitState::Waiting);
        CHECK_FALSE(next.resumed.load());
    }
    // The settings that end the cap grant both, in arrival order.
    CHECK(head.node->state() == WaitState::Granted);
    CHECK(head.resumed.load());
    CHECK(next.node->state() == WaitState::Granted);
    CHECK(next.resumed.load());
    Reservation first = head.node->take();
    Reservation taken = next.node->take();
    CHECK(first);
    CHECK(taken);
    first.release();
    taken.release();
    full.release();
    CHECK(admitted_reservations() == admitted0 - HALF_MIB);
}

TEST_CASE("a grant pass refuses a head past the whole cap, grants the next") {
    trim(Mode::All);
    PoolHandle c = root().child("cap_past", PoolKind::Scratch, {HALF_MIB});
    REQUIRE(c);
    Reservation full = c->try_reserve(HALF_MIB);
    REQUIRE(full);
    const std::size_t admitted0 = admitted_reservations();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, 2 * MIB);
        const std::size_t past = reservation_cap() + 1;
        PoolAccess::raise_limit(*c, past);
        Reservation more = c->try_reserve(HALF_MIB);
        REQUIRE(more);
        Waiter head(*c, past);
        Waiter next(*c, 1);
        // A request past the whole cap fits no release: refused at once,
        // never listed, and the next request is not held behind it.
        CHECK(head.node->push() == Status::OverCap);
        CHECK(head.node->state() == WaitState::Refused);
        CHECK(head.node->take().status() == Status::OverCap);
        CHECK(c->try_reserve(past).status() == Status::OverCap);
        CHECK(PoolAccess::reserve(*c, past).status() == Status::OverCap);
        CHECK(admitted_reservations() == admitted0 + HALF_MIB);
        CHECK(next.node->push() == Status::Ok);
        Reservation taken = next.node->take();
        CHECK(taken);
    }
    full.release();
    CHECK(admitted_reservations() == admitted0 - HALF_MIB);
}

// Runs @p body on a new thread that pauses at its first cap read, and runs
// @p change while it is paused. With hold_free_heaps() that read is the map of
// the thread's own heap page.
template <class Body, class Change>
void cold_cap_change_during(Body body, Change change) {
    std::atomic<bool> done{false};
    reset_pause(CapProbe::CapRead);
    set_cap_probe(pause_once);
    std::thread worker([&] {
        t_pause = true;
        body();
        t_pause = false;
        done.store(true, std::memory_order_release);
    });
    REQUIRE(paused_or_done(done));
    CHECK(g_paused.load());
    change();
    g_resume.store(true, std::memory_order_release);
    worker.join();
    set_cap_probe(nullptr);
}

TEST_CASE("a cold thread's heap page and block meet one cap: raised") {
    constexpr std::size_t BLOCK = 2 * MIB + 1;
    std::atomic<bool> held{false};
    std::vector<std::thread> holders = hold_free_heaps(held);
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    void* got = nullptr;
    {
        // Room for the heap page, not for the block.
        CapSettings settings(backed_total() + HEAP_PAGE_SIZE + MIB);
        cold_cap_change_during([&] { got = try_allocate(BLOCK, 16); },
                               [] { set_hard_cap(std::size_t{1} << 60); });
    }
    CHECK(got == nullptr);
    deallocate(got);
    held.store(true, std::memory_order_release);
    for (auto& th : holders) th.join();
    trim(Mode::All);
    check_exact(reserved0);
}

TEST_CASE("a cold thread's heap page and block meet one cap: lowered") {
    constexpr std::size_t BLOCK = 2 * MIB + 1;
    std::atomic<bool> held{false};
    std::vector<std::thread> holders = hold_free_heaps(held);
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    void* got = nullptr;
    {
        CapSettings settings(backed_total() + HEAP_PAGE_SIZE + 8 * MIB);
        cold_cap_change_during([&] { got = try_allocate(BLOCK, 16); },
                               [] { set_hard_cap(backed_total()); });
    }
    CHECK(got != nullptr);
    if (got != nullptr) touch(got, BLOCK);
    deallocate(got);
    held.store(true, std::memory_order_release);
    for (auto& th : holders) th.join();
    trim(Mode::All);
    check_exact(reserved0);
}

thread_local bool t_count = false;
std::atomic<int> g_back_reads{0};

// Each backing reads backed_total() once before it swaps it.
void pause_and_count(CapProbe point) noexcept {
    if (point == CapProbe::BackRead && t_count) g_back_reads.fetch_add(1);
    pause_once(point);
}

// A warm thread with no free 1 MiB run in its span asks for one more. In a new
// process no empty span is cached, so it backs a new span's header page and
// the run. It pauses at its first cap read with room for the header page and
// @p extra bytes, and @p change runs then. Returns the block or null.
template <class Change>
void* warm_header_and_run(std::size_t extra, Change change) {
    constexpr std::size_t RUN = MIB;
    std::atomic<bool> warm{false};
    std::atomic<bool> start{false};
    std::atomic<bool> done{false};
    void* held[3] = {};
    void* got = nullptr;
    std::thread worker([&] {
        deallocate(allocate(64, 16));
        for (void*& p : held) p = allocate(RUN, 16);
        warm.store(true, std::memory_order_release);
        if (!wait_for(start)) return;
        t_pause = true;
        t_count = true;
        got = try_allocate(RUN, 16);
        t_pause = false;
        t_count = false;
        done.store(true, std::memory_order_release);
    });
    REQUIRE(wait_for(warm));
    trim(Mode::All);
    {
        CapSettings settings(backed_total() + HEAP_PAGE_SIZE + extra);
        reset_pause(CapProbe::CapRead);
        g_back_reads.store(0);
        set_cap_probe(pause_and_count);
        start.store(true, std::memory_order_release);
        REQUIRE(paused_or_done(done));
        CHECK(g_paused.load());
        change();
        g_resume.store(true, std::memory_order_release);
        worker.join();
        set_cap_probe(nullptr);
    }
    // The header page and the run each met the cap in this allocation.
    CHECK(g_back_reads.load() >= 2);
    for (void* p : held) deallocate(p);
    return got;
}

TEST_CASE("warm span header and run under one cap: raised" * doctest::skip()) {
    fresh_process::announce();
    void* got = warm_header_and_run(MIB / 2,
                                    [] { set_hard_cap(std::size_t{1} << 60); });
    CHECK(got == nullptr);
    deallocate(got);
}

TEST_CASE("warm span header and run under one cap: lowered" * doctest::skip()) {
    fresh_process::announce();
    void* got =
        warm_header_and_run(2 * MIB, [] { set_hard_cap(backed_total()); });
    CHECK(got != nullptr);
    if (got != nullptr) touch(got, MIB);
    deallocate(got);
}

TEST_CASE("a warm heap's span header and run meet one cap: raised") {
    auto result = fresh_process::run(
        "warm span header and run under one cap: raised", 60000);
    CHECK(result.ok());
}

TEST_CASE("a warm heap's span header and run meet one cap: lowered") {
    auto result = fresh_process::run(
        "warm span header and run under one cap: lowered", 60000);
    CHECK(result.ok());
}

TEST_CASE("a growth is never Ok on a charge its parent has not admitted") {
    trim(Mode::All);
    PoolHandle c = root().child("early_ok");
    REQUIRE(c);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(16 * MIB, 0);
    const std::size_t budget = Manager::get().budget();
    Reservation fill = root().try_reserve(16 * MIB);
    REQUIRE(fill);
    std::vector<Reservation> kept;
    set_cap_probe(actor_probe);
    for (int round = 0; round < 2; ++round) {
        Reservation got_b;
        Reservation got_a;
        {
            // B passes its pool's own limit and stops before the root sees
            // it; A's growth then covers B's bytes with its rounded charge.
            Actor b;
            b.start(CapProbe::PoolAdmit, 1,
                    [&] { got_b = c->try_reserve(8 * MIB); });
            CHECK(b.is(Actor::PAUSED));
            Actor a;
            a.start(CapProbe::PoolCharged, 1,
                    [&] { got_a = c->try_reserve(8 * MIB); });
            b.resume();
            CHECK(b.done());
            a.finish();
        }
        // The root is full: nothing more fits it, and each level counts
        // exactly what is live below it.
        CHECK(root().reserved() <= budget);
        check_charge(*c);
        std::size_t live = got_a.bytes() + got_b.bytes();
        for (const Reservation& r : kept) live += r.bytes();
        CHECK(c->reserved() == live);
        CHECK(root().reserved() ==
              reserved0 + 16 * MIB +
                  static_cast<std::size_t>(pool_charged(*c)));
        if (got_b) kept.push_back(std::move(got_b));
        if (got_a) kept.push_back(std::move(got_a));
    }
    set_cap_probe(nullptr);
    kept.clear();
    fill.release();
    CHECK(c->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a release that raises its parent's rounding keeps it exact") {
    trim(Mode::All);
    PoolHandle p = root().child("drop_parent");
    REQUIRE(p);
    PoolHandle leaf = p->child("drop_leaf");
    REQUIRE(leaf);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(8 * MIB, 0);
    const std::size_t budget = Manager::get().budget();
    Reservation direct = root().try_reserve(7 * MIB);
    REQUIRE(direct);
    Reservation held = leaf->try_reserve(MIB);
    REQUIRE(held);
    Reservation got_b;
    set_cap_probe(actor_probe);
    {
        // B adds 2 MiB to the parent and stops before the root sees it. The
        // leaf's release then moves the parent's rounding while B is open.
        Actor b;
        b.start(CapProbe::PoolAdmit, 1,
                [&] { got_b = p->try_reserve(2 * MIB); });
        CHECK(b.is(Actor::PAUSED));
        Actor l;
        l.start(CapProbe::PoolCharged, 1, [&] { held.release(); });
        b.resume();
        CHECK(b.done());
        l.finish();
    }
    set_cap_probe(nullptr);
    CHECK(root().reserved() <= budget);
    check_charge(*leaf);
    check_charge(*p);
    CHECK(leaf->reserved() == 0);
    CHECK(p->reserved() == got_b.bytes());
    CHECK(root().reserved() ==
          reserved0 + 7 * MIB + static_cast<std::size_t>(pool_charged(*p)));
    got_b.release();
    direct.release();
    CHECK(p->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a full parent's limit holds against growths that share a charge") {
    trim(Mode::All);
    PoolHandle q = root().child("share_parent", PoolKind::Scratch, {16 * MIB});
    REQUIRE(q);
    PoolHandle a = q->child("share_child");
    REQUIRE(a);
    Reservation fill = q->try_reserve(16 * MIB);
    REQUIRE(fill);
    std::vector<Reservation> kept;
    set_cap_probe(actor_probe);
    for (int round = 0; round < 2; ++round) {
        Reservation big;
        Reservation byte;
        {
            Actor t2;
            t2.start(CapProbe::PoolAdmit, 1,
                     [&] { big = a->try_reserve(16 * MIB); });
            CHECK(t2.is(Actor::PAUSED));
            Actor t1;
            t1.start(CapProbe::PoolCharged, 1,
                     [&] { byte = a->try_reserve(1); });
            t2.resume();
            CHECK(t2.done());
            t1.finish();
        }
        CHECK(q->reserved() <= 16 * MIB);
        check_charge(*a);
        std::size_t live = big.bytes() + byte.bytes();
        for (const Reservation& r : kept) live += r.bytes();
        CHECK(a->reserved() == live);
        CHECK(q->reserved() ==
              16 * MIB + static_cast<std::size_t>(pool_charged(*a)));
        if (big) kept.push_back(std::move(big));
        if (byte) kept.push_back(std::move(byte));
    }
    set_cap_probe(nullptr);
    kept.clear();
    fill.release();
    CHECK(q->reserved() == 0);
}

// A reservation a stress thread holds, with the pool it was made in.
struct Held {
    Pool* pool = nullptr;
    Reservation r;
};

TEST_CASE("many threads on a three-level tree keep every level exact") {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 1500;
    constexpr std::size_t HOLD = 4;
    constexpr int POOLS = 5;
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(32 * MIB, 0);
    const std::size_t budget = Manager::get().budget();
    PoolHandle a = root().child("st_a", PoolKind::Scratch, {24 * MIB});
    PoolHandle b = root().child("st_b", PoolKind::Scratch, {16 * MIB});
    REQUIRE(a);
    REQUIRE(b);
    PoolHandle a1 = a->child("st_a1", PoolKind::Scratch, {12 * MIB});
    PoolHandle a2 = a->child("st_a2", PoolKind::Scratch, {12 * MIB});
    PoolHandle b1 = b->child("st_b1", PoolKind::Scratch, {12 * MIB});
    REQUIRE(a1);
    REQUIRE(a2);
    REQUIRE(b1);
    Pool* pools[POOLS] = {a.get(), b.get(), a1.get(), a2.get(), b1.get()};
    const std::size_t limits[POOLS] = {24 * MIB, 16 * MIB, 12 * MIB, 12 * MIB,
                                       12 * MIB};
    std::atomic<bool> stop{false};
    std::atomic<int> over{0};
    // No level is ever past its limit and the root stays within budget.
    std::thread sampler([&] {
        while (!stop.load(std::memory_order_acquire)) {
            if (root().reserved() > budget) over.fetch_add(1);
            for (int i = 0; i < POOLS; ++i) {
                if (pools[i]->reserved() > limits[i]) over.fetch_add(1);
            }
        }
    });
    std::vector<std::vector<Held>> held(THREADS);
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            std::vector<Held>& mine = held[static_cast<std::size_t>(t)];
            std::uint64_t x = dstd::hash::GOLDEN_RATIO * (t + 7);
            for (int i = 0; i < ROUNDS; ++i) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                Pool* p = pools[(x >> 8) % POOLS];
                const std::size_t size =
                    (std::size_t{64} << (10 + (x >> 16) % 7)) +
                    (x >> 40) % 4096;
                const std::size_t pick =
                    mine.empty() ? 0 : (x >> 24) % mine.size();
                switch (x % 8) {
                    case 0:
                    case 1:
                    case 2:
                        if (mine.size() < HOLD) {
                            Reservation r = p->try_reserve(size);
                            if (r) mine.push_back({p, std::move(r)});
                        }
                        break;
                    case 3:
                        if (mine.size() < HOLD) {
                            Reservation r = PoolAccess::reserve(*p, size);
                            if (r) mine.push_back({p, std::move(r)});
                        }
                        break;
                    case 4:
                        if (!mine.empty()) {
                            static_cast<void>(
                                PoolAccess::try_grow(mine[pick].r, size / 4));
                        }
                        break;
                    default:
                        if (!mine.empty()) {
                            mine[pick].r.release();
                            mine.erase(mine.begin() +
                                       static_cast<std::ptrdiff_t>(pick));
                        }
                        break;
                }
            }
        });
    }
    for (std::thread& th : threads) th.join();
    stop.store(true, std::memory_order_release);
    sampler.join();
    CHECK(over.load() == 0);
    auto direct = [&held](const Pool& pool) {
        std::size_t sum = 0;
        for (const std::vector<Held>& mine : held) {
            for (const Held& h : mine) {
                if (h.pool == &pool) sum += h.r.bytes();
            }
        }
        return sum;
    };
    // At rest each level holds its direct reservations and the rounded
    // charges of its children, so refused calls left nothing.
    for (Pool* p : pools) check_charge(*p);
    CHECK(a1->reserved() == direct(*a1));
    CHECK(a2->reserved() == direct(*a2));
    CHECK(b1->reserved() == direct(*b1));
    CHECK(a->reserved() ==
          direct(*a) +
              static_cast<std::size_t>(pool_charged(*a1) + pool_charged(*a2)));
    CHECK(b->reserved() ==
          direct(*b) + static_cast<std::size_t>(pool_charged(*b1)));
    CHECK(root().reserved() ==
          reserved0 +
              static_cast<std::size_t>(pool_charged(*a) + pool_charged(*b)));
    held.clear();
    for (Pool* p : pools) CHECK(p->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

std::atomic<int> g_fast{0};

void count_fast(CapProbe point) noexcept {
    if (point == CapProbe::PoolFast) g_fast.fetch_add(1);
}

TEST_CASE("an update inside a pool's rounding takes no lock") {
    PoolHandle c = root().child("fast_pool");
    REQUIRE(c);
    const std::size_t reserved0 = root().reserved();
    Reservation base = c->try_reserve(MIB / 4);
    REQUIRE(base);
    g_fast.store(0);
    set_cap_probe(count_fast);
    Reservation more = c->try_reserve(MIB / 4);
    CHECK(more);
    more.release();
    set_cap_probe(nullptr);
    // A growth and a release inside the pool's 1 MiB charge, each one swap.
    CHECK(g_fast.load() == 2);
    CHECK(c->reserved() == MIB / 4);
    check_charge(*c);
    // A growth past the charge goes to the parent.
    g_fast.store(0);
    set_cap_probe(count_fast);
    Reservation big = c->try_reserve(MIB);
    set_cap_probe(nullptr);
    CHECK(big);
    CHECK(g_fast.load() == 0);
    check_charge(*c);
    CHECK(root().reserved() ==
          reserved0 + static_cast<std::size_t>(pool_charged(*c)));
    big.release();
    base.release();
    CHECK(c->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a waiter the cap stops on a request about to be refused waits") {
    trim(Mode::All);
    PoolHandle q = root().child("debit_parent", PoolKind::Scratch, {MIB});
    REQUIRE(q);
    PoolHandle s = q->child("debit_full");
    PoolHandle a = q->child("debit_refused");
    PoolHandle b = root().child("debit_waits");
    REQUIRE(s);
    REQUIRE(a);
    REQUIRE(b);
    Reservation fill = s->try_reserve(MIB);
    REQUIRE(fill);
    Waiter w(*b, HALF_MIB);
    const std::size_t admitted0 = admitted_reservations();
    Reservation refused;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, LAST_ROOM);
        set_cap_probe(actor_probe);
        // A takes cap room and stops before its full parent refuses it.
        Actor first;
        first.start(CapProbe::PoolAdmit, 1,
                    [&] { refused = a->try_reserve(HALF_MIB); });
        CHECK(first.is(Actor::PAUSED));
        // The waiter fits its own tree; only A's cap room stops it, and A's
        // refusal gives that room back, so it waits instead of a refusal.
        CHECK(w.node->push() == Status::Pending);
        CHECK(w.node->state() == WaitState::Waiting);
        first.finish();
        set_cap_probe(nullptr);
        CHECK_FALSE(refused);
        CHECK(refused.status() == Status::OverBudget);
        // A's refusal woke the queue.
        CHECK(w.node->state() == WaitState::Granted);
        CHECK(w.resumed.load());
        Reservation taken = w.node->take();
        CHECK(taken);
    }
    fill.release();
    CHECK(admitted_reservations() == admitted0 - MIB);
}

TEST_CASE("a blocking reservation tries a cap refusal once more") {
    trim(Mode::All);
    PoolHandle q = root().child("retry_parent", PoolKind::Scratch, {MIB});
    REQUIRE(q);
    PoolHandle s = q->child("retry_full");
    PoolHandle a = q->child("retry_refused");
    PoolHandle b = root().child("retry_blocking");
    REQUIRE(s);
    REQUIRE(a);
    REQUIRE(b);
    Reservation fill = s->try_reserve(MIB);
    REQUIRE(fill);
    const std::size_t admitted0 = admitted_reservations();
    Reservation refused;
    Reservation got;
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, LAST_ROOM);
        set_cap_probe(actor_probe);
        Actor first;
        first.start(CapProbe::PoolAdmit, 1,
                    [&] { refused = a->try_reserve(HALF_MIB); });
        CHECK(first.is(Actor::PAUSED));
        // One try the cap refuses makes `reads` cap reads; it never stops.
        Actor probe;
        Reservation once;
        probe.start(CapProbe::CapRead, 1 << 20,
                    [&] { once = b->try_reserve(HALF_MIB); });
        CHECK(probe.done());
        CHECK(once.status() == Status::OverCap);
        const int reads = probe.seen;
        REQUIRE(reads > 0);
        // The blocking call meets A's cap room, then stops at the first cap
        // read of its second try until A's refusal gives the room back.
        Actor second;
        second.start(CapProbe::CapRead, reads + 1,
                     [&] { got = PoolAccess::reserve(*b, HALF_MIB); });
        CHECK(second.is(Actor::PAUSED));
        first.finish();
        second.finish();
        set_cap_probe(nullptr);
        CHECK_FALSE(refused);
        CHECK(got);
        got.release();
    }
    CHECK(admitted_reservations() == admitted0);
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, LAST_ROOM);
        set_cap_probe(actor_probe);
        // A holds the cap room through both tries: the call says to try
        // again, since A's refusal gives the room back.
        Actor first;
        first.start(CapProbe::PoolAdmit, 1,
                    [&] { refused = a->try_reserve(HALF_MIB); });
        CHECK(first.is(Actor::PAUSED));
        Reservation retry = PoolAccess::reserve(*b, HALF_MIB);
        CHECK_FALSE(retry);
        CHECK(retry.status() == Status::Pending);
        CHECK(admitted_reservations() == admitted0 + HALF_MIB);
        first.finish();
        set_cap_probe(nullptr);
        CHECK_FALSE(refused);
        CHECK(admitted_reservations() == admitted0);
        Reservation later = PoolAccess::reserve(*b, HALF_MIB);
        CHECK(later);
        later.release();
    }
    fill.release();
    CHECK(admitted_reservations() == admitted0 - MIB);
}

TEST_CASE("a budget drop refuses a waiter behind the head it now never fits") {
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    SlackSettings settings(16 * MIB, 0);
    Reservation fill = root().try_reserve(16 * MIB);
    REQUIRE(fill);
    Waiter head(root(), MIB);
    Waiter tail(root(), reserved0 + 12 * MIB);
    REQUIRE(head.node->push() == Status::Pending);
    REQUIRE(tail.node->push() == Status::Pending);
    // The head still fits a release; the one behind it no longer fits the
    // empty tree.
    Manager::get().set_budget(reserved0 + 8 * MIB);
    CHECK(head.node->state() == WaitState::Waiting);
    CHECK(tail.node->state() == WaitState::Refused);
    CHECK(tail.resumed.load());
    CHECK(tail.node->take().status() == Status::OverBudget);
    fill.release();
    CHECK(head.node->state() == WaitState::Granted);
    Reservation taken = head.node->take();
    CHECK(taken);
    taken.release();
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a cap drop refuses a waiter behind the head it now never fits") {
    trim(Mode::All);
    PoolHandle c = root().child("drop_cap_full", PoolKind::Scratch, {MIB});
    PoolHandle other = root().child("drop_cap_tail");
    REQUIRE(c);
    REQUIRE(other);
    Reservation fill = c->try_reserve(MIB);
    REQUIRE(fill);
    const std::size_t admitted0 = admitted_reservations();
    const std::size_t big = backed_total() + admitted0 + 64 * MIB;
    Waiter head(*c, MIB);
    Waiter tail(*other, big);
    REQUIRE(head.node->push() == Status::Pending);
    REQUIRE(tail.node->push() == Status::Pending);
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, MIB);
        REQUIRE(big > reservation_cap());
        // A wake rechecks the queue: the head waits on its pool, the tail is
        // past the whole cap now.
        Manager::get().set_budget(Manager::get().budget());
        CHECK(head.node->state() == WaitState::Waiting);
        CHECK(tail.node->state() == WaitState::Refused);
        CHECK(tail.resumed.load());
        CHECK(tail.node->take().status() == Status::OverCap);
    }
    fill.release();
    CHECK(head.node->state() == WaitState::Granted);
    Reservation taken = head.node->take();
    CHECK(taken);
}

TEST_CASE("counted external bytes keep their carry beside a reclaim headroom") {
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(root(), giver);
    REQUIRE(slot);
    Config c = no_cap();
    c.budget = ALL;
    c.spill_headroom = reserved0 + 1;
    configure(c);
    {
        ExternalSlot top = attach_external("carry_top");
        ExternalSlot one = attach_external("carry_one");
        REQUIRE(top);
        REQUIRE(one);
        top.set(ALL);
        one.set(1);
        ReclaimGuard guard = slot.begin_reclaim();
        // The external bytes pass the budget by 1 and the root's total by
        // reserved0 + 1 more: 2 past the headroom.
        CHECK(root().try_reserve(1).status() == Status::OverBudget);
        CHECK(PoolAccess::reserve(root(), 1).status() == Status::OverBudget);
        CHECK(Manager::get().under_pressure());
    }
    configure(no_cap());
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("an external slot and its readouts saturate instead of wrapping") {
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    Config c = no_cap();
    c.budget = reserved0 + 64 * MIB;
    configure(c);
    {
        ExternalSlot top = attach_external("sat_top");
        REQUIRE(top);
        top.set(ALL);
        top.add(1, ExternalSlot::Kind::Counted);
        CHECK(top.bytes() == ALL);
        CHECK(root().try_reserve(1).status() == Status::OverBudget);
        top.add(1, ExternalSlot::Kind::Reported);
        CHECK(top.bytes() == ALL);
        bool listed = false;
        for (const ExternalStats& e : external_stats()) {
            if (e.name == "sat_top") {
                listed = true;
                CHECK(e.bytes == ALL);
            }
        }
        CHECK(listed);
        CHECK(Manager::get().stats().external == ALL);
        // A give-back past what was added stops at zero.
        top.set(5);
        top.add(std::numeric_limits<std::ptrdiff_t>::min(),
                ExternalSlot::Kind::Counted);
        top.add(-7, ExternalSlot::Kind::Reported);
        CHECK(top.bytes() == 0);
    }
    Reservation fits = root().try_reserve(1);
    CHECK(fits);
    fits.release();
    configure(no_cap());
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a closed pool's slot is reused only after its last release ends") {
    trim(Mode::All);
    PoolHandle q = root().child("reuse_parent");
    REQUIRE(q);
    PoolHandle p = q->child("reuse_child");
    REQUIRE(p);
    Reservation r = p->try_reserve(MIB);
    REQUIRE(r);
    const std::uint16_t id = PoolAccess::id(*p);
    Reservation hold;
    set_cap_probe(actor_probe);
    {
        // A growth of the parent holds the parent's lock; the release of the
        // child's last bytes then waits on it with the child locked.
        Actor parent;
        parent.start(CapProbe::PoolAdmit, 1,
                     [&] { hold = q->try_reserve(2 * MIB); });
        CHECK(parent.is(Actor::PAUSED));
        Actor releaser;
        releaser.start(CapProbe::PoolAdmit, 0, [&] { r.release(); });
        CHECK(releaser.is(Actor::BLOCKED));
        CHECK(p->reserved() == 0);
        // The close finds both counts at zero and still waits for the
        // release, so no new pool takes the slot while the release runs.
        Actor closer;
        closer.start(CapProbe::PoolAdmit, 0, [&] { p.close(); });
        CHECK(closer.is(Actor::BLOCKED));
        PoolHandle fresh = root().child("reuse_fresh");
        REQUIRE(fresh);
        CHECK(PoolAccess::id(*fresh) != id);
        parent.finish();
        releaser.finish();
        closer.finish();
    }
    set_cap_probe(nullptr);
    CHECK(hold);
    CHECK(q->reserved() == hold.bytes());
    hold.release();
    CHECK(q->reserved() == 0);
    PoolHandle again = q->child("reuse_again");
    REQUIRE(again);
    CHECK(again->reserved() == 0);
    CHECK(pool_charged(*again) == 0);
}

Pool* g_fork_pool = nullptr;

// Runs in a child forked while another thread held g_fork_pool's lock.
void reserve_after_fork() {
    // A lock the fork kept would hang the child; the alarm ends it instead.
    ::alarm(20);
    Reservation r = g_fork_pool->try_reserve(2 * MIB);
    if (!r) ::_exit(3);
    r.release();
    if (g_fork_pool->reserved() != 0) ::_exit(4);
    ::_exit(0);
}

TEST_CASE("a fork during a pool update leaves the child free to reserve") {
    trim(Mode::All);
    PoolHandle c = root().child("fork_pool");
    REQUIRE(c);
    g_fork_pool = c.get();
    const std::size_t reserved0 = root().reserved();
    Reservation held;
    set_cap_probe(actor_probe);
    {
        Actor a;
        a.start(CapProbe::PoolAdmit, 1, [&] { held = c->try_reserve(MIB); });
        CHECK(a.is(Actor::PAUSED));
        int status = memory_test::run_in_child(reserve_after_fork);
        CHECK(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
        a.finish();
    }
    set_cap_probe(nullptr);
    CHECK(held);
    held.release();
    CHECK(c->reserved() == 0);
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("first use fork" * doctest::skip()) {
    fresh_process::announce();
    set_cap_probe(actor_probe);
    PoolHandle c;
    Reservation held;
    {
        // The first use stops once the manager is published, and a second
        // thread then holds a pool's lock while the process forks.
        Actor made;
        made.start(CapProbe::ManagerMade, 1, [] { Manager::get(); });
        REQUIRE(made.is(Actor::PAUSED));
        Actor holder;
        holder.start(CapProbe::PoolAdmit, 1, [&] {
            c = root().child("first_fork");
            g_fork_pool = c.get();
            held = c->try_reserve(MIB);
        });
        REQUIRE(holder.is(Actor::PAUSED));
        int status = memory_test::run_in_child(reserve_after_fork);
        CHECK(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
        holder.finish();
        made.finish();
    }
    set_cap_probe(nullptr);
    CHECK(held);
    held.release();
    CHECK(c->reserved() == 0);
}

TEST_CASE("a fork at the first use leaves the child free to reserve") {
    CHECK(fresh_process::run("first use fork", 60000).ok());
}

// Every slot is an open pool but one, a closed pool with nothing left, so the
// next claim has to reap that one.
struct FullTable {
    std::vector<PoolHandle> open;
    std::uint16_t target = 0;

    FullTable() {
        while (true) {
            PoolHandle h = root().child("full_table");
            if (!h) {
                REQUIRE(h.status() == Status::PoolTableFull);
                break;
            }
            open.push_back(std::move(h));
        }
        REQUIRE_FALSE(open.empty());
        PoolHandle& last = open.back();
        target = PoolAccess::id(*last);
        // A reservation keeps the slot through the close.
        Reservation r = last->try_reserve(1);
        REQUIRE(r);
        last.close();
        r.release();
        open.pop_back();
    }
};

thread_local int t_reaper = 0;
std::atomic<bool> g_loser_checked{false};
std::atomic<bool> g_winner_took{false};
std::atomic<bool> g_loser_locked{false};
std::atomic<bool> g_winner_waits{false};

// The winner (1) takes the slot and stops before it sets it up; the loser (2)
// passed its checks before that, takes the lock after it and holds it until
// the winner waits on it or ends.
void reap_race_probe(CapProbe point) noexcept {
    if (t_reaper == 2 && point == CapProbe::ReapChecked &&
        !g_loser_checked.load()) {
        g_loser_checked.store(true);
        static_cast<void>(wait_for(g_winner_took));
    } else if (t_reaper == 2 && point == CapProbe::ReapLocked &&
               g_winner_took.load() && !g_loser_locked.load()) {
        g_loser_locked.store(true);
        static_cast<void>(wait_for(g_winner_waits));
    } else if (t_reaper == 1 && point == CapProbe::SlotTaken) {
        g_winner_took.store(true);
        static_cast<void>(wait_for(g_loser_locked));
    } else if (t_reaper == 1 && point == CapProbe::PoolLockWait) {
        g_winner_waits.store(true);
    }
}

TEST_CASE("two reapers of one slot" * doctest::skip()) {
    fresh_process::announce();
    FullTable table;
    set_cap_probe(reap_race_probe);
    PoolHandle won;
    PoolHandle lost;
    std::thread loser([&] {
        t_reaper = 2;
        lost = root().child("reaper_two");
    });
    REQUIRE(wait_for(g_loser_checked));
    std::thread winner([&] {
        t_reaper = 1;
        won = root().child("reaper_one");
        g_winner_waits.store(true);
    });
    winner.join();
    loser.join();
    set_cap_probe(nullptr);
    CHECK(g_loser_locked.load());
    // One claim gets the slot, the other finds the table full.
    REQUIRE(won);
    CHECK(PoolAccess::id(*won) == table.target);
    CHECK(won->reserved() == 0);
    CHECK(pool_charged(*won) == 0);
    CHECK_FALSE(lost);
    CHECK(lost.status() == Status::PoolTableFull);
}

TEST_CASE("two reapers racing for one closed slot leave one winner") {
    CHECK(fresh_process::run("two reapers of one slot", 120000).ok());
}

thread_local bool t_stale = false;
std::atomic<bool> g_stale_checked{false};
std::atomic<bool> g_stale_go{false};

void stale_reap_probe(CapProbe point) noexcept {
    if (!t_stale || point != CapProbe::ReapChecked || g_stale_checked.load())
        return;
    g_stale_checked.store(true);
    static_cast<void>(wait_for(g_stale_go));
}

TEST_CASE("a stale reaper of a reused slot" * doctest::skip()) {
    fresh_process::announce();
    FullTable table;
    set_cap_probe(stale_reap_probe);
    PoolHandle late;
    std::thread stale([&] {
        t_stale = true;
        late = root().child("stale_reaper");
    });
    REQUIRE(wait_for(g_stale_checked));
    // While the first reaper waits, the slot goes to a later pool, which
    // closes with a live block in it.
    PoolHandle next = root().child("next_owner", PoolKind::Results);
    REQUIRE(next);
    CHECK(PoolAccess::id(*next) == table.target);
    void* block = allocate(MIB, 16, *next);
    touch(block, MIB);
    next.close();
    g_stale_go.store(true);
    stale.join();
    set_cap_probe(nullptr);
    // The first reaper's checks were for the earlier pool: it takes nothing.
    CHECK_FALSE(late);
    CHECK(late.status() == Status::PoolTableFull);
    deallocate(block);
}

TEST_CASE("a reaper never takes a later pool of the slot it checked") {
    CHECK(fresh_process::run("a stale reaper of a reused slot", 120000).ok());
}

// A cap waiter with nothing reserved: a held block of 16 MiB leaves 8 MiB.
struct FullOfBlock {
    static constexpr std::size_t BLOCK = 16 * MIB;
    static constexpr std::size_t WANT = 12 * MIB;

    FullOfBlock() {
        trim(Mode::All);
        block = allocate(BLOCK, 16);
        touch(block, BLOCK);
        settings.emplace(NO_HARD_CAP);
        set_room(admitted_reservations(), 8 * MIB);
    }
    ~FullOfBlock() {
        set_cap_stall_ms(0);
        settings.reset();
        deallocate(block);
    }
    FullOfBlock(const FullOfBlock&) = delete;
    FullOfBlock& operator=(const FullOfBlock&) = delete;

    void* block = nullptr;
    dstd::Optional<CapSettings> settings;
};

void sleep_ms(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

TEST_CASE("cap waiters end after a stall window with nothing reserved") {
    PoolHandle c = root().child("stalled");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    set_cap_stall_ms(50);
    Waiter head(*c, FullOfBlock::WANT);
    Waiter second(*c, FullOfBlock::WANT);
    Waiter third(*c, FullOfBlock::WANT);
    Waiter fits(*c, MIB);
    REQUIRE(head.node->push() == Status::Pending);
    CHECK(cap_wait_parked());
    REQUIRE(second.node->push() == Status::Pending);
    REQUIRE(third.node->push() == Status::Pending);
    REQUIRE(fits.node->push() == Status::Pending);
    sleep_ms(60);
    wake_reservations();
    CHECK(head.node->state() == WaitState::Refused);
    CHECK(head.resumed.load());
    CHECK(head.node->take().status() == Status::OverCap);
    // The others were listed with it and end with it. The one that fits then
    // gets its turn.
    CHECK(second.node->state() == WaitState::Refused);
    CHECK(second.node->take().status() == Status::OverCap);
    CHECK(third.node->state() == WaitState::Refused);
    CHECK(third.node->take().status() == Status::OverCap);
    CHECK(fits.node->state() == WaitState::Granted);
    CHECK_FALSE(cap_wait_parked());
    CHECK(backed_total() <= hard_cap());
    Reservation taken = fits.node->take();
    CHECK(taken);
}

TEST_CASE("a late cap waiter gets a full stall window of its own") {
    PoolHandle c = root().child("stalled_late");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    constexpr std::uint64_t WINDOW_MS = 1000;
    set_cap_stall_ms(WINDOW_MS);
    Waiter head(*c, FullOfBlock::WANT);
    REQUIRE(head.node->push() == Status::Pending);
    sleep_ms(700);
    const std::uint64_t listed = dstd::steady_now_ns();
    Waiter late(*c, FullOfBlock::WANT);
    REQUIRE(late.node->push() == Status::Pending);
    sleep_ms(400);
    wake_reservations();
    const WaitState state = late.node->state();
    CHECK(head.node->state() == WaitState::Refused);
    // A thread that slept too long proves nothing.
    if (dstd::steady_now_ns() - listed < WINDOW_MS * 1'000'000ULL)
        CHECK(state == WaitState::Waiting);
    sleep_ms(1100);
    wake_reservations();
    CHECK(late.node->state() == WaitState::Refused);
}

TEST_CASE("a cap wait beside an open reservation has no time limit") {
    PoolHandle c = root().child("held_beside");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    set_cap_stall_ms(20);
    Reservation held = root().try_reserve(1);
    REQUIRE(held);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    for (int i = 0; i < 5; ++i) {
        sleep_ms(25);
        wake_reservations();
    }
    CHECK(w.node->state() == WaitState::Waiting);
    // The release opens the window, so the wait does not end with it.
    held.release();
    CHECK(w.node->state() == WaitState::Waiting);
    sleep_ms(30);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
}

TEST_CASE("a reservation that came and went starts a new stall window") {
    PoolHandle c = root().child("came_and_went");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    constexpr std::uint64_t WINDOW_MS = 1000;
    set_cap_stall_ms(WINDOW_MS);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(700);
    const std::uint64_t reserved = dstd::steady_now_ns();
    {
        Reservation brief = root().try_reserve(1);
        CHECK(brief);
    }
    sleep_ms(400);
    wake_reservations();
    const WaitState state = w.node->state();
    // Past the first window and inside the second one. A thread that slept too
    // long proves nothing.
    if (dstd::steady_now_ns() - reserved < WINDOW_MS * 1'000'000ULL)
        CHECK(state == WaitState::Waiting);
    sleep_ms(1100);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
}

TEST_CASE("short reservations no pass sees open keep a cap wait") {
    PoolHandle c = root().child("short_beside");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    constexpr std::uint64_t WINDOW_MS = 500;
    set_cap_stall_ms(WINDOW_MS);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    const std::uint64_t opened = dstd::steady_now_ns();
    std::uint64_t last = opened;
    std::uint64_t longest = 0;
    WaitState state = w.node->state();
    while (last - opened < 3 * WINDOW_MS * 1'000'000ULL &&
           state == WaitState::Waiting) {
        {
            Reservation brief = root().try_reserve(1);
            CHECK(brief);
            sleep_ms(1);
        }
        // Each look comes with none open.
        wake_reservations();
        state = w.node->state();
        const std::uint64_t now = dstd::steady_now_ns();
        longest = std::max(longest, now - last);
        last = now;
    }
    // A thread that slept too long proves nothing.
    if (longest < WINDOW_MS * 1'000'000ULL) CHECK(state == WaitState::Waiting);
    sleep_ms(WINDOW_MS + 50);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
    CHECK(w.node->take().status() == Status::OverCap);
}

// The thread of the test stops the first stall verdict it reaches and runs
// g_at_verdict there.
void (*g_at_verdict)() = nullptr;

void verdict_probe(CapProbe point) noexcept {
    if (point != CapProbe::CapStalled) return;
    if (void (*step)() = std::exchange(g_at_verdict, nullptr)) step();
}

constexpr std::size_t MAPPED = 16 * MIB;

// Mapped bytes the test holds leave a waiter of 12 MiB 8 MiB of cap room.
struct FullOfMapped {
    FullOfMapped() {
        trim(Mode::All);
        REQUIRE(try_charge_mapped(MAPPED));
        held = true;
        settings.emplace(NO_HARD_CAP);
        set_room(admitted_reservations(), 8 * MIB);
    }
    ~FullOfMapped() {
        set_cap_probe(nullptr);
        set_cap_stall_ms(0);
        settings.reset();
        give_back();
    }
    FullOfMapped(const FullOfMapped&) = delete;
    FullOfMapped& operator=(const FullOfMapped&) = delete;
    static void give_back() {
        if (std::exchange(held, false)) uncharge_mapped(MAPPED);
    }

    static inline bool held = false;
    dstd::Optional<CapSettings> settings;
};

TEST_CASE("room that comes back before the stall verdict grants the head") {
    PoolHandle c = root().child("room_at_verdict");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    // The last try failed and the window ended, then the mapping goes.
    g_at_verdict = &FullOfMapped::give_back;
    set_cap_probe(verdict_probe);
    wake_reservations();
    set_cap_probe(nullptr);
    CHECK(g_at_verdict == nullptr);
    CHECK_FALSE(FullOfMapped::held);
    CHECK(w.node->state() == WaitState::Granted);
    Reservation taken = w.node->take();
    CHECK(taken);
}

std::atomic<bool> g_in_verdict{false};

// Between the verdict's read of the cap and its use, a higher cap comes with
// backing that fits only under it.
void raise_cap_probe(CapProbe point) noexcept {
    if (point == CapProbe::CapStalled) {
        FullOfMapped::give_back();
        g_in_verdict.store(true);
    } else if (point == CapProbe::CapRead && g_in_verdict.exchange(false)) {
        set_hard_cap(hard_cap() + 2 * MAPPED);
        FullOfMapped::held = try_charge_mapped(MAPPED);
        CHECK(FullOfMapped::held);
    }
}

TEST_CASE("a cap raised during the stall verdict keeps the wait") {
    PoolHandle c = root().child("cap_at_verdict");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    set_cap_probe(raise_cap_probe);
    wake_reservations();
    set_cap_probe(nullptr);
    CHECK(FullOfMapped::held);
    CHECK(w.node->state() == WaitState::Waiting);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Granted);
    Reservation taken = w.node->take();
    CHECK(taken);
}

TEST_CASE("bytes seen backed show what their thread read before them") {
    for (const std::size_t cap : {NO_HARD_CAP, backed_total() + 4 * MAPPED}) {
        const CapSettings settings(cap);
        const std::size_t before = backed_total();
        // ThreadSanitizer reports this one when the bytes carry no order.
        int plain = 0;
        std::thread backs([&] {
            plain = 1;
            CHECK(try_charge_mapped(MAPPED));
        });
        while (backed_total() < before + MAPPED / 2) std::this_thread::yield();
        CHECK(plain == 1);
        backs.join();
        uncharge_mapped(MAPPED);
    }
}

TEST_CASE("a release the stall verdict overtakes keeps the wait") {
    PoolHandle c = root().child("release_at_verdict");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    // No pass sees it open.
    Reservation brief = root().try_reserve(1);
    REQUIRE(brief);
    set_cap_probe(actor_probe);
    {
        Actor a;
        a.start(CapProbe::Released, 1, [&] { brief.release(); });
        CHECK(a.is(Actor::PAUSED));
        CHECK(root().reserved() == 0);
        wake_reservations();
        CHECK(w.node->state() == WaitState::Waiting);
        a.finish();
    }
    set_cap_probe(nullptr);
    sleep_ms(30);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
}

TEST_CASE("a reservation seen at the stall verdict keeps the wait") {
    PoolHandle c = root().child("reserved_at_verdict");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    static Reservation late;
    g_at_verdict = [] { late = root().try_reserve(1); };
    set_cap_probe(verdict_probe);
    wake_reservations();
    set_cap_probe(nullptr);
    CHECK(late);
    CHECK(w.node->state() == WaitState::Waiting);
    // Its release starts a window of its own.
    late.release();
    CHECK(w.node->state() == WaitState::Waiting);
    sleep_ms(30);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
    CHECK(w.node->take().status() == Status::OverCap);
}

TEST_CASE("a reservation that comes and goes at the stall verdict keeps it") {
    PoolHandle c = root().child("brief_at_verdict");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    g_at_verdict = [] { CHECK(root().try_reserve(1)); };
    set_cap_probe(verdict_probe);
    wake_reservations();
    set_cap_probe(nullptr);
    CHECK(g_at_verdict == nullptr);
    CHECK(w.node->state() == WaitState::Waiting);
    sleep_ms(30);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
}

// A pool whose waiter may use the reclaim headroom, beside counted external
// bytes that leave every other pool less than TRY of the budget.
struct FailingTries {
    static constexpr std::size_t TRY = 4 * MIB;

    explicit FailingTries(Pool& waits)
        : slot(PoolAccess::attach(waits, giver)) {
        REQUIRE(slot);
        REQUIRE(tries);
        REQUIRE(external);
        guard.emplace(slot.begin_reclaim());
        Manager::get().set_budget(64 * MIB);
        external.set(62 * MIB);
        set_cap_probe(actor_probe);
    }
    ~FailingTries() { set_cap_probe(nullptr); }

    // Stops a try once it holds its cap room, runs @p step and lets it fail.
    template <class Fn>
    void during_one(Fn step) {
        Actor a;
        Status got = Status::Ok;
        a.start(CapProbe::PoolAdmit, 1,
                [&] { got = tries->try_reserve(TRY).status(); });
        CHECK(a.is(Actor::PAUSED));
        CHECK(admitted_reservations() >= TRY);
        step();
        a.finish();
        CHECK(got == Status::OverBudget);
    }

    Giver giver{8 * MIB};
    PoolHandle tries = root().child("failing_tries");
    ExternalSlot external = attach_external("failing_tries");
    ReclaimSlot slot;
    dstd::Optional<ReclaimGuard> guard;
};

TEST_CASE("tries that fail do not start the stall window again") {
    PoolHandle c = root().child("failing_beside");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    REQUIRE(root().reserved() == 0);
    FullOfMapped full;
    constexpr std::uint64_t WINDOW_MS = 200;
    set_cap_stall_ms(WINDOW_MS);
    FailingTries failing(*c);
    Waiter w(*c, FullOfBlock::WANT);
    REQUIRE(w.node->push() == Status::Pending);
    CHECK(cap_wait_parked());
    const std::uint64_t opened = dstd::steady_now_ns();
    // A pass sees the cap room of a failing try many times in the window.
    while (dstd::steady_now_ns() - opened < (WINDOW_MS + 20) * 1'000'000ULL) {
        failing.during_one([] { wake_reservations(); });
        sleep_ms(5);
    }
    wake_reservations();
    CHECK(w.node->state() == WaitState::Refused);
    CHECK(w.node->take().status() == Status::OverCap);
}

TEST_CASE("cap room a failing try holds refuses no head that fits") {
    PoolHandle c = root().child("fits_after_try");
    REQUIRE(c);
    REQUIRE(admitted_reservations() == 0);
    REQUIRE(root().reserved() == 0);
    FullOfMapped full;
    set_cap_stall_ms(20);
    FailingTries failing(*c);
    // 24 MiB of cap room once the mapping goes, less 4 MiB while a try runs.
    Waiter w(*c, 22 * MIB);
    REQUIRE(w.node->push() == Status::Pending);
    sleep_ms(30);
    failing.during_one([&] {
        FullOfMapped::give_back();
        wake_reservations();
        CHECK(w.node->state() == WaitState::Waiting);
    });
    wake_reservations();
    CHECK(w.node->state() == WaitState::Granted);
    Reservation taken = w.node->take();
    CHECK(taken);
}

Pool* g_child_waits = nullptr;

// In a forked child: a wait of @p bytes as it is after its push.
ReserveWait* push_in_child(std::size_t bytes, Status want) {
    ::alarm(20);
    if (cap_wait_parked()) ::_exit(3);
    static std::atomic<bool> resumed{false};
    ReserveWait* node = ReserveWait::create(*g_child_waits, bytes,
                                            &Waiter::on_resume, &resumed);
    if (node == nullptr) ::_exit(4);
    if (node->push() != want) ::_exit(5);
    return node;
}

void take_in_child(ReserveWait* node) {
    if (node->state() == WaitState::Waiting) ::_exit(6);
    Reservation got = node->take();
    if (!got) ::_exit(7);
    got.release();
    node->drop();
}

void wait_after_fork() {
    take_in_child(push_in_child(MIB, Status::Ok));
    ::_exit(0);
}

constexpr int CHILD_WINDOW_MS = 100;

void cap_wait_after_fork_granted() {
    ReserveWait* node = push_in_child(FullOfBlock::WANT, Status::Pending);
    FullOfMapped::give_back();
    wake_reservations();
    take_in_child(node);
    ::_exit(0);
}

void cap_wait_after_fork_refused() {
    ReserveWait* node = push_in_child(FullOfBlock::WANT, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Refused) ::_exit(8);
    if (node->take().status() != Status::OverCap) ::_exit(9);
    node->drop();
    // A reservation of the child itself keeps a wait as in any process.
    Reservation own = root().try_reserve(1);
    if (!own) ::_exit(10);
    node = push_in_child(FullOfBlock::WANT, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Waiting) ::_exit(11);
    ::_exit(0);
}

// The backed bytes leave room, and only the parent's reservation is in the way.
void dead_bytes_wait_after_fork() {
    FullOfMapped::give_back();
    ReserveWait* node = push_in_child(22 * MIB, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Refused) ::_exit(8);
    ::_exit(0);
}

Reservation* g_parents = nullptr;

// The child's own bytes keep a wait that they alone hold up, and their release
// grants it.
void own_bytes_wait_after_fork(Reservation& own) {
    FullOfMapped::give_back();
    ReserveWait* node = push_in_child(22 * MIB, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Waiting) ::_exit(12);
    own.release();
    take_in_child(node);
    // None is open now, so a wait that no release can end is refused.
    if (!try_charge_mapped(MAPPED)) ::_exit(13);
    node = push_in_child(FullOfBlock::WANT, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Refused) ::_exit(8);
    ::_exit(0);
}

void reserve_then_give_back_after_fork() {
    Reservation own = root().try_reserve(3 * MIB);
    if (!own) ::_exit(10);
    g_parents->release();
    own_bytes_wait_after_fork(own);
}

void give_back_then_reserve_after_fork() {
    g_parents->release();
    Reservation own = root().try_reserve(3 * MIB);
    if (!own) ::_exit(10);
    own_bytes_wait_after_fork(own);
}

void grow_after_fork() {
    if (PoolAccess::try_grow(*g_parents, MIB) != Status::Ok) ::_exit(10);
    own_bytes_wait_after_fork(*g_parents);
}

// Its rounding hides the child's small one from the root.
void reserve_in_rounding_after_fork() {
    const std::size_t before = root().reserved();
    Reservation own = g_child_waits->try_reserve(MIB / 4);
    if (!own || root().reserved() != before) ::_exit(10);
    ReserveWait* node = push_in_child(FullOfBlock::WANT, Status::Pending);
    sleep_ms(CHILD_WINDOW_MS + 20);
    wake_reservations();
    if (node->state() != WaitState::Waiting) ::_exit(12);
    ::_exit(0);
}

// Runs @p body in the last child of @p forks more forks in a chain.
void after_forks(int forks, void (*body)()) {
    while (forks-- > 0) {
        const pid_t pid = ::fork();
        if (pid == 0) continue;
        int status = 0;
        ::waitpid(pid, &status, 0);
        ::_exit(WIFEXITED(status) ? WEXITSTATUS(status) : 14);
    }
    body();
}

// 7 forks later the mark of a reservation repeats.
void repeated_mark_after_forks() {
    static Reservation first = root().try_reserve(3 * MIB);
    if (!first) ::_exit(10);
    after_forks(7, [] {
        first.release();
        cap_wait_after_fork_refused();
    });
}

bool child_ok(void (*body)()) {
    int status = memory_test::run_in_child(body);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

TEST_CASE("a forked child's cap wait ignores the parent's waits and bytes") {
    REQUIRE(admitted_reservations() == 0);
    PoolHandle own = root().child("fork_cap");
    REQUIRE(own);
    g_child_waits = own.get();
    FullOfMapped full;
    set_cap_stall_ms(CHILD_WINDOW_MS);
    Reservation live = root().try_reserve(4 * MIB);
    REQUIRE(live);
    Waiter listed(*own, FullOfBlock::WANT);
    REQUIRE(listed.node->push() == Status::Pending);
    REQUIRE(cap_wait_parked());
    CHECK(child_ok(cap_wait_after_fork_granted));
    CHECK(child_ok(cap_wait_after_fork_refused));
    CHECK(child_ok(dead_bytes_wait_after_fork));
    // The parent's wait goes on.
    CHECK(listed.node->state() == WaitState::Waiting);
    FullOfMapped::give_back();
    wake_reservations();
    CHECK(listed.node->state() == WaitState::Granted);
    Reservation taken = listed.node->take();
    CHECK(taken);
}

TEST_CASE("a forked child's own reservations keep its cap wait") {
    REQUIRE(admitted_reservations() == 0);
    PoolHandle own = root().child("fork_own_bytes");
    REQUIRE(own);
    g_child_waits = own.get();
    FullOfMapped full;
    set_cap_stall_ms(CHILD_WINDOW_MS);
    Reservation live = own->try_reserve(3 * MIB + MIB / 2);
    REQUIRE(live);
    g_parents = &live;
    CHECK(child_ok(reserve_then_give_back_after_fork));
    CHECK(child_ok(give_back_then_reserve_after_fork));
    CHECK(child_ok(grow_after_fork));
    CHECK(child_ok(reserve_in_rounding_after_fork));
    CHECK(child_ok([] { after_forks(7, reserve_then_give_back_after_fork); }));
    CHECK(child_ok(repeated_mark_after_forks));
    g_parents = nullptr;
}

TEST_CASE("a wait in a forked child is not behind the parent's waiters") {
    REQUIRE(admitted_reservations() == 0);
    PoolHandle full = root().child("fork_full", PoolKind::Scratch, {4 * MIB});
    PoolHandle own = root().child("fork_own");
    REQUIRE(full);
    REQUIRE(own);
    g_child_waits = own.get();
    Reservation held = full->try_reserve(3 * MIB);
    REQUIRE(held);
    Waiter listed(*full, 2 * MIB);
    REQUIRE(listed.node->push() == Status::Pending);
    CHECK(child_ok(wait_after_fork));
    {
        // The fork cuts a pass of another thread short.
        set_cap_probe(actor_probe);
        Actor pass;
        pass.start(CapProbe::GrantPass, 1, [] { wake_reservations(); });
        CHECK(pass.is(Actor::PAUSED));
        CHECK(child_ok(wait_after_fork));
        pass.finish();
        set_cap_probe(nullptr);
    }
    // The parent keeps its own waiter.
    CHECK(listed.node->state() == WaitState::Waiting);
    held.release();
    CHECK(listed.node->state() == WaitState::Granted);
    Reservation taken = listed.node->take();
    CHECK(taken);
}

TEST_CASE("a budget wait has no stall window") {
    REQUIRE(admitted_reservations() == 0);
    FullOfBlock full;
    set_cap_stall_ms(20);
    PoolHandle c = root().child("budget_wait", PoolKind::Scratch, {4 * MIB});
    REQUIRE(c);
    Reservation held = c->try_reserve(3 * MIB);
    REQUIRE(held);
    Waiter w(*c, 2 * MIB);
    REQUIRE(w.node->push() == Status::Pending);
    CHECK_FALSE(cap_wait_parked());
    sleep_ms(30);
    wake_reservations();
    CHECK(w.node->state() == WaitState::Waiting);
    held.release();
    CHECK(w.node->state() == WaitState::Granted);
}

TEST_CASE("first settings read beside a change" * doctest::skip()) {
    fresh_process::announce();
    set_hard_cap(0);
    PoolHandle c = root().child("lazy_budget");
    REQUIRE(c);
    Giver giver(MIB);
    ReclaimSlot slot = PoolAccess::attach(*c, giver);
    REQUIRE(slot);
    ReclaimGuard guard = slot.begin_reclaim();
    set_cap_probe(actor_probe);
    Reservation r;
    {
        // No budget is resolved yet: the reader stops there, and a change
        // stores a budget and a headroom.
        Actor reader;
        reader.start(CapProbe::BudgetUnset, 1,
                     [&] { r = c->try_reserve(60 * MIB); });
        CHECK(reader.is(Actor::PAUSED));
        Config after = no_cap();
        after.budget = 16 * MIB;
        after.spill_headroom = 64 * MIB;
        configure(after);
        reader.finish();
    }
    set_cap_probe(nullptr);
    // 60 MiB fits the 80 MiB of the change, not its budget beside the headroom
    // from before it.
    CHECK(r);
    CHECK(r.status() == Status::Ok);
}

TEST_CASE("the first settings read takes both values from one state") {
    CHECK(
        fresh_process::run("first settings read beside a change", 60000).ok());
}

TEST_CASE("a waiter is never refused on a mix of old and new settings") {
    trim(Mode::All);
    PoolHandle c = root().child("mixed_settings");
    REQUIRE(c);
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*c, giver);
    REQUIRE(slot);
    // 17 MiB rounds to 20 MiB at the root, which fits 20 + 1 MiB and 16 + 5
    // MiB of budget and headroom, and not 16 + 1 MiB.
    REQUIRE(root().reserved() < 3 * MIB);
    const std::size_t reserved0 = root().reserved();
    Config before = no_cap();
    before.budget = reserved0 + 20 * MIB;
    before.spill_headroom = MIB;
    configure(before);
    {
        ReclaimGuard guard = slot.begin_reclaim();
        Reservation fill = root().try_reserve(4 * MIB);
        REQUIRE(fill);
        Waiter w(*c, 17 * MIB);
        REQUIRE(w.node->push() == Status::Pending);
        set_cap_probe(actor_probe);
        Actor change;
        change.start(CapProbe::SettingsBudget, 1, [&] {
            Config after = no_cap();
            after.budget = reserved0 + 16 * MIB;
            after.spill_headroom = 5 * MIB;
            configure(after);
        });
        CHECK(change.is(Actor::PAUSED));
        // A grant pass during the change meets the new budget and the old
        // headroom: it must not refuse the waiter on that mix.
        fill.release();
        CHECK(w.node->state() == WaitState::Waiting);
        change.finish();
        set_cap_probe(nullptr);
        CHECK(w.node->state() == WaitState::Granted);
        Reservation taken = w.node->take();
        CHECK(taken);
    }
    configure(no_cap());
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a request past the whole cap and the budget is the cap's") {
    trim(Mode::All);
    const std::size_t admitted0 = admitted_reservations();
    const std::size_t reserved0 = root().reserved();
    {
        CapSettings settings(NO_HARD_CAP);
        set_room(admitted0, 4 * MIB);
        const std::size_t cap = reservation_cap();
        Manager::get().set_budget(cap);
        // Past the budget on an empty tree and past the whole cap: no
        // release can fit it, and the cap is named first.
        const std::size_t past = cap + MIB;
        CHECK(root().try_reserve(past).status() == Status::OverCap);
        CHECK(PoolAccess::reserve(root(), past).status() == Status::OverCap);
        Waiter w(root(), past);
        CHECK(w.node->push() == Status::OverCap);
        CHECK(w.node->state() == WaitState::Refused);
        CHECK(w.node->take().status() == Status::OverCap);
    }
    {
        // A head that waits under the old settings meets both drops at once.
        CapSettings settings(NO_HARD_CAP);
        Reservation fill = root().try_reserve(MIB);
        REQUIRE(fill);
        const std::size_t want =
            backed_total() + admitted_reservations() + 64 * MIB;
        Manager::get().set_budget(want);
        Waiter head(root(), want);
        REQUIRE(head.node->push() == Status::Pending);
        set_room(admitted_reservations(), MIB);
        REQUIRE(want > reservation_cap());
        Manager::get().set_budget(want - MIB);
        CHECK(head.node->state() == WaitState::Refused);
        CHECK(head.node->take().status() == Status::OverCap);
    }
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("an excess past the whole range never fits the largest headroom") {
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    trim(Mode::All);
    const std::size_t reserved0 = root().reserved();
    Giver giver(8 * MIB);
    ReclaimSlot slot = PoolAccess::attach(root(), giver);
    REQUIRE(slot);
    Config c = no_cap();
    c.budget = 1;
    c.spill_headroom = ALL;
    configure(c);
    {
        ExternalSlot top = attach_external("range_top");
        ExternalSlot next = attach_external("range_next");
        REQUIRE(top);
        REQUIRE(next);
        top.set(ALL);
        next.set(ALL);
        ReclaimGuard guard = slot.begin_reclaim();
        // The excess is past the whole range, so even the largest headroom
        // does not cover it.
        CHECK(root().try_reserve(1).status() == Status::OverBudget);
        CHECK(PoolAccess::reserve(root(), 1).status() == Status::OverBudget);
    }
    configure(no_cap());
    CHECK(root().reserved() == reserved0);
}

TEST_CASE("a cap drop refuses a parked head past it and grants the next") {
    trim(Mode::All);
    const std::size_t head_bytes =
        backed_total() + admitted_reservations() + 64 * MIB;
    PoolHandle c = root().child("drop_head", PoolKind::Scratch, {head_bytes});
    PoolHandle other = root().child("drop_head_next");
    REQUIRE(c);
    REQUIRE(other);
    Reservation fill = c->try_reserve(MIB);
    REQUIRE(fill);
    Waiter head(*c, head_bytes);
    Waiter next(*other, 1);
    // The head waits on its pool, and the next waits behind it.
    REQUIRE(head.node->push() == Status::Pending);
    REQUIRE(next.node->push() == Status::Pending);
    {
        // configure() lowers the cap below the head and wakes the queue.
        CapSettings settings(backed_total() + admitted_reservations() +
                             2 * MIB);
        REQUIRE(head_bytes > reservation_cap());
        CHECK(head.node->state() == WaitState::Refused);
        CHECK(head.resumed.load());
        CHECK(head.node->take().status() == Status::OverCap);
        CHECK(next.node->state() == WaitState::Granted);
        CHECK(next.resumed.load());
        Reservation taken = next.node->take();
        CHECK(taken);
    }
    fill.release();
}

// A way that backed bytes go back to the system: hold() leaves them backed,
// and give() gives them back.
struct GiveBackWay {
    const char* name;
    void (*hold)();
    void (*give)();
};

// Large runs, a huge block and a run of pages, of sizes no other case uses.
constexpr std::size_t GIVEN_RUN = 14 * MIB + 5;
constexpr std::size_t GIVEN_HUGE = LARGE_MAX + 3 * MIB;
constexpr std::size_t GIVEN_PAGES = 15 * HEAP_PAGE_SIZE;
void* g_given = nullptr;

void hold_block(std::size_t bytes) { g_given = allocate(bytes, 16); }
void hold_idle_run() {
    hold_block(GIVEN_RUN);
    deallocate(g_given);
}

const GiveBackWay GIVE_BY_DECAY = {
    "decay",
    [] {
        hold_idle_run();
        std::this_thread::sleep_for(
            std::chrono::milliseconds(decay_ms() + 100));
    },
    [] { page_trim(Mode::Decayed); }};
const GiveBackWay GIVE_BY_TRIM = {"trim", hold_idle_run,
                                  [] { page_trim(Mode::All); }};
const GiveBackWay GIVERS[] = {
    GIVE_BY_DECAY,
    GIVE_BY_TRIM,
    {"lower idle cap", hold_idle_run, [] { page_set_idle_cap(0); }},
    {"another request", hold_idle_run,
     [] { deallocate(try_allocate(GIVEN_RUN / 2, 16)); }},
    {"free past the idle cap",
     [] {
         hold_block(GIVEN_RUN);
         page_set_idle_cap(0);
     },
     [] { deallocate(g_given); }},
    {"free of a huge block", [] { hold_block(GIVEN_HUGE); },
     [] { deallocate(g_given); }},
    {"trim of its own pages",
     [] {
         hold_block(GIVEN_PAGES);
         deallocate(g_given);
     },
     [] { page_trim_thread(); }},
    {"trim of an exited thread's heap",
     [] {
         // This thread's own heap first, or its free adopts the other one.
         deallocate(allocate(64, 16));
         std::thread([] { hold_block(GIVEN_PAGES); }).join();
         deallocate(g_given);
         page_trim_thread();
     },
     [] { page_trim(Mode::All); }},
};

// A thread stopped while it gives bytes back, at a cap those bytes fill up to
// @p slack. Runs in a forked child: a refused infallible request ends it.
struct GivingAtFullCap {
    std::size_t cap = 0;
    dstd::Optional<CapSettings> settings;
    Actor giver;

    explicit GivingAtFullCap(const GiveBackWay& g,
                             CapProbe at = CapProbe::GiveBack,
                             std::size_t slack = 0) {
        ::alarm(60);
        trim(Mode::All);
        giver.start(at, 1, [this, &g, slack] {
            Actor* self = t_actor;
            t_actor = nullptr;
            g.hold();
            cap = backed_total() + slack;
            settings.emplace(cap);
            t_actor = self;
            g.give();
        });
        if (!giver.is(Actor::PAUSED)) ::_exit(2);
        if (backed_total() + slack != cap) ::_exit(8);
    }
};

const GiveBackWay* g_giver = nullptr;
std::atomic<bool> g_leave{false};

// The child's exit code: 0 when the asker stopped at @p stop, beside the giver
// stopped at @p at, and got its block once the giver was done.
void ask_beside_giver(CapProbe at, CapProbe stop) {
    std::atomic<bool> done{false};
    std::vector<std::thread> holders = hold_free_heaps(done);
    set_cap_probe(actor_probe);
    GivingAtFullCap full(*g_giver, at);
    void* got = nullptr;
    Actor asker;
    // A cold thread's first heap page.
    asker.start(stop, 1, [&] { got = allocate(64, 16); });
    if (!asker.is(Actor::PAUSED)) ::_exit(3);
    full.giver.resume();
    asker.finish();
    g_leave.store(true);
    full.giver.finish();
    if (got == nullptr) ::_exit(4);
    if (backed_total() > full.cap) ::_exit(5);
    if (backed_total() != page_reserved()) ::_exit(6);
    ::_exit(0);
}

int exit_code(int status) {
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

bool aborted(int status) {
    return WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT;
}

TEST_CASE("a cold thread at a full cap waits for bytes on their way out") {
    for (const GiveBackWay& g : GIVERS) {
        CAPTURE(doctest::String(g.name));
        g_giver = &g;
        const int status = memory_test::run_in_child(
            [] { ask_beside_giver(CapProbe::GiveBack, CapProbe::RoomWait); });
        CHECK(exit_code(status) == 0);
    }
}

TEST_CASE("a request finds the young entries a decay pass moves to old") {
    // The free ages its class. The run is not old enough to purge, so the pass
    // itself gives no byte back.
    static const GiveBackWay age = {"free", [] { hold_block(GIVEN_RUN); },
                                    [] {
                                        deallocate(g_given);
                                        // Keeps its heap, or the request would
                                        // take it and look again.
                                        t_actor->state.store(Actor::BLOCKED);
                                        static_cast<void>(wait_for(g_leave));
                                    }};
    g_giver = &age;
    const int status = memory_test::run_in_child(
        [] { ask_beside_giver(CapProbe::AgeMove, CapProbe::RoomWait); });
    CHECK(exit_code(status) == 0);
}

// The pages of room for the asker once the trim is done; less than 0 is past
// the cap.
int g_heap_room = 0;

TEST_CASE("a cold thread takes the free heap that a trim held") {
    const auto take_held_heap = [] {
        std::atomic<bool> done{false};
        std::vector<std::thread> holders = hold_free_heaps(done);
        set_cap_probe(actor_probe);
        // Each heap that comes free keeps a page with free small blocks.
        static const GiveBackWay heap = {
            "heap",
            [] {
                static_cast<void>(allocate(64, 16));
                std::thread([] {
                    static_cast<void>(allocate(64, 16));
                    hold_block(GIVEN_PAGES);
                }).join();
                deallocate(g_given);
                // Its own pages go first, so the trim stops at that heap.
                page_trim_thread();
            },
            [] { page_trim(Mode::All); }};
        GivingAtFullCap full(heap);
        Config c;
        c.hard_cap = full.cap - GIVEN_PAGES +
                     static_cast<std::size_t>(g_heap_room) * HEAP_PAGE_SIZE;
        configure(c);
        const std::size_t heaps = page_heap_count();
        void* got = nullptr;
        Actor asker;
        asker.start(CapProbe::RoomWait, 1, [&] { got = allocate(64, 16); });
        if (!asker.is(Actor::PAUSED)) ::_exit(3);
        full.giver.finish();
        asker.finish();
        if (backed_total() != page_reserved()) ::_exit(6);
        ::_exit(got != nullptr && page_heap_count() == heaps ? 0 : 4);
    };
    // No room for a new heap page, and room for that page but not for a block
    // beside it.
    for (int room : {-1, 1}) {
        CAPTURE(room);
        g_heap_room = room;
        CHECK(exit_code(memory_test::run_in_child(take_held_heap)) == 0);
    }
}

// The bytes free beside the run that the asker waits for.
std::size_t g_run_slack = 0;

TEST_CASE("a request takes the cached run that a purge held") {
    const auto take_held_run = [] {
        std::atomic<bool> done{false};
        std::vector<std::thread> holders = hold_free_heaps(done);
        set_cap_probe(actor_probe);
        // One page more, for the asker's heap.
        GivingAtFullCap full(GIVE_BY_TRIM, CapProbe::GiveBack,
                             HEAP_PAGE_SIZE + g_run_slack);
        void* got = nullptr;
        Actor asker;
        asker.start(CapProbe::RoomWait, 1,
                    [&] { got = allocate(GIVEN_RUN, 16); });
        if (!asker.is(Actor::PAUSED)) ::_exit(3);
        full.giver.finish();
        asker.finish();
        if (got != g_given) ::_exit(4);
        if (backed_total() != full.cap - g_run_slack) ::_exit(5);
        ::_exit(backed_total() == page_reserved() ? 0 : 6);
    };
    // Room for the run alone, and for a new map of it with its header.
    for (std::size_t slack : {std::size_t{0}, HEAP_PAGE_SIZE}) {
        CAPTURE(slack);
        g_run_slack = slack;
        CHECK(exit_code(memory_test::run_in_child(take_held_run)) == 0);
    }
}

// Leaves one purged run of GIVEN_RUN bytes in the cache. Returns the bytes that
// are backed while that run is in use.
std::size_t hold_purged_run() {
    ::alarm(60);
    // An exited thread's heap, for the actor.
    std::thread([] { deallocate(allocate(64, 16)); }).join();
    trim(Mode::All);
    hold_block(GIVEN_RUN);
    const std::size_t in_use = backed_total();
    deallocate(g_given);
    page_trim(Mode::All);
    set_cap_probe(actor_probe);
    return in_use;
}

TEST_CASE("a refused request never hides the cached run from another") {
    const int status = memory_test::run_in_child([] {
        // Room for the run and not for a new map of it. The fallible cap is
        // below that.
        Config c;
        c.hard_cap = hold_purged_run();
        set_fallible_reserve_max(HEAP_PAGE_SIZE);
        configure(c);
        bool refused = false;
        Actor fallible;
        fallible.start(CapProbe::RoomScan, 1, [&] {
            refused = try_allocate(GIVEN_RUN, 16) == nullptr;
        });
        if (!fallible.is(Actor::PAUSED)) ::_exit(3);
        void* got = allocate(GIVEN_RUN, 16);
        fallible.finish();
        if (got != g_given) ::_exit(4);
        if (!refused) ::_exit(5);
        ::_exit(backed_total() == page_reserved() ? 0 : 6);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a charge for a cached run that another took is given back") {
    const int status = memory_test::run_in_child([] {
        const std::size_t in_use = hold_purged_run();
        // Room for the run and a new map of it.
        CapSettings settings(2 * in_use);
        void* second = nullptr;
        Actor late;
        late.start(CapProbe::BackChecked, 1,
                   [&] { second = allocate(GIVEN_RUN, 16); });
        if (!late.is(Actor::PAUSED)) ::_exit(3);
        if (allocate(GIVEN_RUN, 16) != g_given) ::_exit(4);
        late.finish();
        if (second == nullptr || second == g_given) ::_exit(5);
        ::_exit(backed_total() == page_reserved() ? 0 : 6);
    });
    CHECK(exit_code(status) == 0);
}

// Runs each step on a thread of its own while the asker is at the probe point.
thread_local int t_race_step = -1;
void lost_run_probe(CapProbe point) noexcept {
    if (t_race_step == 0 && point == CapProbe::RoomScan) {
        t_race_step = 1;
        std::thread([] {
            deallocate(g_given);
            page_trim(Mode::All);
        }).join();
    } else if (t_race_step == 1 && point == CapProbe::BackChecked) {
        t_race_step = 2;
        std::thread([] {
            if (allocate(GIVEN_RUN, 16) != g_given) ::_exit(3);
        }).join();
    }
}

TEST_CASE("a refused request that loses the cached run names the cap") {
    const int status = memory_test::run_in_child([] {
        // Room for the run and not for a new map of it. The hard cap has room
        // for a second charge of the run.
        constexpr std::size_t RESERVE = 2 * GIVEN_RUN;
        static_cast<void>(allocate(8 * RESERVE, 16));
        const std::size_t in_use = hold_purged_run();
        if (allocate(GIVEN_RUN, 16) != g_given) ::_exit(4);
        // Heaps for the asker and the thread of a step.
        std::thread([] {
            deallocate(allocate(64, 16));
            std::thread([] { deallocate(allocate(64, 16)); }).join();
        }).join();
        page_trim(Mode::All);
        set_fallible_reserve_max(RESERVE);
        Config c;
        c.hard_cap = std::max(in_use, backed_total()) + RESERVE;
        configure(c);
        set_cap_probe(lost_run_probe);
        std::thread([] {
            t_race_step = 0;
            if (try_allocate(GIVEN_RUN, 16) != nullptr) ::_exit(5);
            if (t_race_step != 2) ::_exit(6);
            if (last_refused() != Refused::Cap) ::_exit(7);
        }).join();
        ::_exit(backed_total() == page_reserved() ? 0 : 8);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("cached span that a purge held" * doctest::skip()) {
    fresh_process::announce();
    set_cap_probe(actor_probe);
    static const GiveBackWay span = {
        "span",
        [] {
            // One span full, so one page more starts a second span.
            for (int i = 0; i < 3; ++i) static_cast<void>(allocate(MIB, 16));
            void* rest = allocate(GIVEN_PAGES, 16);
            hold_block(HEAP_PAGE_SIZE);
            deallocate(rest);
            deallocate(g_given);
            page_trim_thread();
        },
        [] { page_trim(Mode::All); }};
    // One page more, for the asker's heap.
    GivingAtFullCap full(span, CapProbe::GiveBack, HEAP_PAGE_SIZE);
    const std::size_t held = backed_total();
    void* got = nullptr;
    Actor asker;
    asker.start(CapProbe::RoomWait, 1, [&] { got = allocate(64, 16); });
    if (!asker.is(Actor::PAUSED)) ::_exit(3);
    full.giver.finish();
    // The purge gives back one page: a second header and no block.
    if (backed_total() != held) ::_exit(7);
    asker.finish();
    if (got == nullptr) ::_exit(4);
    if (backed_total() != full.cap) ::_exit(5);
    ::_exit(backed_total() == page_reserved() ? 0 : 6);
}

TEST_CASE("a request takes the cached span that a purge held") {
    // In a new process no other empty span is cached.
    CHECK(fresh_process::run("cached span that a purge held", 60000).ok());
}

TEST_CASE("a purged run that another thread takes at once is counted once") {
    const int status = memory_test::run_in_child([] {
        ::alarm(60);
        trim(Mode::All);
        hold_idle_run();
        const std::size_t backed = backed_total();
        const std::size_t purged = page_budget_purged();
        // Any map passes this budget and purges the idle run.
        Config c = no_cap();
        c.budget = backed;
        configure(c);
        set_cap_probe(actor_probe);
        Actor purger;
        purger.start(CapProbe::Relisted, 1,
                     [] { static_cast<void>(allocate(GIVEN_HUGE, 16)); });
        if (!purger.is(Actor::PAUSED)) ::_exit(3);
        const std::size_t freed = backed - backed_total();
        if (freed < GIVEN_RUN) ::_exit(4);
        // Backs the run again before the purger goes on.
        if (allocate(GIVEN_RUN, 16) != g_given) ::_exit(5);
        purger.finish();
        ::_exit(page_budget_purged() - purged == freed ? 0 : 6);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a run freed by a thread with no heap stays mapped") {
    const int status = memory_test::run_in_child([] {
        ::alarm(60);
        std::atomic<bool> done{false};
        std::vector<std::thread> holders = hold_free_heaps(done);
        // This thread's own heap page comes before the count.
        deallocate(allocate(64, 16));
        trim(Mode::All);
        const std::size_t before = backed_total();
        hold_block(GIVEN_RUN);
        // No fallible room, so the free gets no heap page.
        FallibleFull settings;
        const std::size_t heaps = page_heap_count();
        std::thread([] { deallocate(g_given); }).join();
        if (page_heap_count() != heaps) ::_exit(3);
        // Its header page stays, for a thread that still looks at the run.
        if (backed_total() != before + HEAP_PAGE_SIZE) ::_exit(4);
        ::_exit(backed_total() == page_reserved() ? 0 : 6);
    });
    CHECK(exit_code(status) == 0);
}

// How a give-back lies to the attempt of a request that it can not serve.
enum class Give { Inside, FromBefore, Past };

std::atomic<CapProbe> g_give_end{CapProbe::RoomMissed};
Actor* g_ending = nullptr;

void give_run() {
    deallocate(g_given);
    page_trim(Mode::All);
}

// Ends the give-back at g_give_end, and starts it there when it did not run.
void end_give_back(CapProbe point) noexcept {
    if (t_actor == nullptr && point == g_give_end && g_ending != nullptr) {
        Actor* giver = std::exchange(g_ending, nullptr);
        if (!giver->thread.joinable())
            giver->start(CapProbe::GiveBack, 0, give_run);
        giver->finish();
    }
    actor_probe(point);
}

// No other thread owns a heap, so only the count of give-backs tells the
// request to try again.
void take_beside(Give give) {
    trim(Mode::All);
    hold_block(GIVEN_RUN);
    page_trim_thread();
    const std::size_t cap = backed_total();
    const std::size_t heaps = page_heap_count();
    CapSettings settings(cap);
    set_cap_probe(end_give_back);
    g_give_end = give == Give::Past ? CapProbe::RoomWait : CapProbe::RoomMissed;
    Actor giver;
    if (give != Give::Inside) {
        giver.start(CapProbe::GiveBack, 1, give_run);
        if (!giver.is(Actor::PAUSED)) ::_exit(3);
    }
    g_ending = &giver;
    void* got = allocate(GIVEN_PAGES, 16);
    set_cap_probe(nullptr);
    if (g_ending != nullptr) ::_exit(4);
    if (page_heap_count() != heaps) ::_exit(5);
    if (backed_total() > cap || backed_total() != page_reserved()) ::_exit(6);
    deallocate(got);
}

TEST_CASE("give-backs beside one attempt" * doctest::skip()) {
    fresh_process::announce();
    static Give give;
    for (const Give each : {Give::Inside, Give::FromBefore, Give::Past}) {
        give = each;
        CAPTURE(static_cast<int>(each));
        const int status = memory_test::run_in_child([] {
            ::alarm(60);
            take_beside(give);
        });
        CHECK(exit_code(status) == 0);
    }
}

TEST_CASE("a give-back that starts or ends inside one attempt is seen") {
    // In a new process no heap of an ended thread is free.
    CHECK(fresh_process::run("give-backs beside one attempt", 60000).ok());
}

// Ends the process at a wait: the request must be refused without one.
void no_wait_probe(CapProbe point) noexcept {
    if (point == CapProbe::RoomWait) ::_exit(7);
    actor_probe(point);
}

TEST_CASE("a fallible request never waits for bytes on their way out") {
    const int status = memory_test::run_in_child([] {
        set_cap_probe(no_wait_probe);
        GivingAtFullCap full(GIVE_BY_TRIM);
        void* got = &full;
        std::thread([&] { got = try_allocate(64, 16); }).join();
        ::_exit(got == nullptr && backed_total() == full.cap ? 0 : 3);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a request past a lowered cap is refused without a wait") {
    const int status = memory_test::run_in_child([] {
        // A warm thread: its heap page fits the cap and could wait.
        deallocate(allocate(64, 16));
        set_cap_probe(no_wait_probe);
        GivingAtFullCap full(GIVE_BY_TRIM);
        Config c;
        c.hard_cap = GIVEN_RUN / 2;
        configure(c);
        allocate(GIVEN_RUN, 16);
        ::_exit(3);
    });
    CHECK(aborted(status));
}

TEST_CASE("a request with no other thread is refused without a wait") {
    const int status = memory_test::run_in_child([] {
        trim(Mode::All);
        // The purged run of the asked class has no room, and each look at it
        // counts as bytes on their way out.
        void* kept = allocate(GIVEN_RUN + 4 * MIB, 16);
        hold_idle_run();
        page_trim(Mode::All);
        set_cap_probe(no_wait_probe);
        CapSettings settings(backed_total());
        allocate(GIVEN_RUN, 16);
        ::_exit(kept != nullptr ? 3 : 4);
    });
    CHECK(aborted(status));
}

std::atomic<bool> g_should_lower{false};

// Lowers the cap once a request has read it and before it is refused, to less
// than what stays backed, so a new read of it would refuse for ever.
void lower_after_read(CapProbe point) noexcept {
    if (point == CapProbe::RoomScan && g_should_lower.exchange(false))
        set_hard_cap(HEAP_PAGE_SIZE);
    actor_probe(point);
}

TEST_CASE("a request that waits keeps the cap it read when it is lowered") {
    const int status = memory_test::run_in_child([] {
        set_cap_probe(lower_after_read);
        // Room for the asker's heap, its first span and its first block.
        GivingAtFullCap full(GIVE_BY_TRIM, CapProbe::GiveBack,
                             4 * HEAP_PAGE_SIZE);
        void* got = nullptr;
        Actor asker;
        asker.start(CapProbe::RoomWait, 1, [&] {
            deallocate(allocate(64, 16));
            g_should_lower.store(true);
            got = allocate(GIVEN_PAGES, 16);
        });
        if (!asker.is(Actor::PAUSED)) ::_exit(4);
        if (hard_cap() != HEAP_PAGE_SIZE) ::_exit(6);
        full.giver.finish();
        asker.finish();
        ::_exit(got != nullptr ? 0 : 5);
    });
    CHECK(exit_code(status) == 0);
}

std::thread* g_leaver = nullptr;
std::atomic<bool> g_can_leave{false};

// Lets the other thread end once a request was refused beside it.
void end_other_thread(CapProbe point) noexcept {
    if (point != CapProbe::RoomRefused || g_leaver == nullptr) return;
    std::thread* leaver = std::exchange(g_leaver, nullptr);
    g_can_leave.store(true, std::memory_order_release);
    leaver->join();
}

TEST_CASE("a refused request takes the room of a thread that just ended") {
    const int status = memory_test::run_in_child([] {
        ::alarm(60);
        trim(Mode::All);
        deallocate(allocate(64, 16));
        std::atomic<bool> has_idle{false};
        std::thread leaver([&] {
            // Idle pages that only this thread may purge.
            deallocate(allocate(GIVEN_PAGES, 16));
            has_idle.store(true, std::memory_order_release);
            static_cast<void>(wait_for(g_can_leave));
        });
        static_cast<void>(wait_for(has_idle));
        page_trim_thread();
        CapSettings settings(backed_total());
        g_leaver = &leaver;
        set_cap_probe(end_other_thread);
        void* got = allocate(GIVEN_PAGES, 16);
        if (g_leaver != nullptr) ::_exit(4);
        ::_exit(got != nullptr ? 0 : 5);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a purge that never ends does not hold a request for ever") {
    const std::uint64_t start = dstd::steady_now_ns();
    const int status = memory_test::run_in_child([] {
        set_cap_probe(actor_probe);
        GivingAtFullCap full(GIVE_BY_TRIM);
        std::thread([] { allocate(64, 16); }).join();
        ::_exit(3);
    });
    CHECK(aborted(status));
    CHECK(dstd::steady_now_ns() - start < 15'000'000'000ULL);
}

std::atomic<int> g_waits{0};

void count_waits(CapProbe point) noexcept {
    if (point == CapProbe::RoomWait) g_waits.fetch_add(1);
    actor_probe(point);
}

TEST_CASE("a large request waits once") {
    const int status = memory_test::run_in_child([] {
        ::signal(SIGABRT, [](int) { ::_exit(g_waits.load() == 1 ? 0 : 5); });
        // The purged run of the asked class has no room either, before the wait
        // of the map and after it.
        hold_idle_run();
        page_trim(Mode::All);
        static const GiveBackWay other = {"other class",
                                          [] {
                                              hold_block(GIVEN_RUN + 4 * MIB);
                                              deallocate(g_given);
                                          },
                                          [] { page_trim(Mode::All); }};
        set_cap_probe(count_waits);
        GivingAtFullCap full(other);
        allocate(GIVEN_RUN, 16);
        ::_exit(3);
    });
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a fork during a purge leaves the child nothing to wait for") {
    const int status = memory_test::run_in_child([] {
        set_cap_probe(no_wait_probe);
        GivingAtFullCap full(GIVE_BY_TRIM);
        const int child = memory_test::run_in_child([] {
            t_actor = nullptr;
            allocate(GIVEN_PAGES, 16);
        });
        ::_exit(aborted(child) ? 0 : 3);
    });
    CHECK(exit_code(status) == 0);
}

std::atomic<int> g_nested{0};

// Allocates inside the first purge of the thread that set t_pause.
void allocate_in_purge(CapProbe point) noexcept {
    if (point == CapProbe::RoomWait) ::_exit(7);
    if (point != CapProbe::GiveBack || !t_pause) return;
    t_pause = false;
    g_nested.store(allocate(GIVEN_PAGES, 16) != nullptr ? 1 : 2);
}

TEST_CASE("an allocation inside a purge never waits for that purge") {
    // With room in a second run it succeeds, else it is refused at once.
    const int with_room = memory_test::run_in_child([] {
        ::alarm(60);
        trim(Mode::All);
        hold_block(8 * MIB + 9);
        void* first = g_given;
        hold_block(GIVEN_RUN);
        deallocate(first);
        deallocate(g_given);
        CapSettings settings(backed_total());
        set_cap_probe(allocate_in_purge);
        t_pause = true;
        page_trim(Mode::All);
        ::_exit(g_nested.load() == 1 && backed_total() == page_reserved() ? 0
                                                                          : 3);
    });
    CHECK(exit_code(with_room) == 0);
    const int without = memory_test::run_in_child([] {
        ::alarm(60);
        trim(Mode::All);
        hold_idle_run();
        CapSettings settings(backed_total());
        set_cap_probe(allocate_in_purge);
        t_pause = true;
        page_trim(Mode::All);
        ::_exit(3);
    });
    CHECK(aborted(without));
}

std::atomic<int> g_winners{0};
std::size_t g_two_cap = 0;

// The loser's abort: one winner, and the cap holds.
void on_loser_abort(int) {
    const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
    while (g_winners.load() == 0 && dstd::steady_now_ns() < end) {
    }
    ::_exit(g_winners.load() == 1 && backed_total() <= g_two_cap ? 0 : 5);
}

TEST_CASE("two requests that wait for room for one: one gets it") {
    const int status = memory_test::run_in_child([] {
        ::signal(SIGABRT, on_loser_abort);
        set_cap_probe(actor_probe);
        // The slack backs the threads' heap pages, and no second block.
        GivingAtFullCap full(GIVE_BY_TRIM, CapProbe::GiveBack, MIB);
        g_two_cap = full.cap;
        const auto ask = [] {
            if (allocate(10 * MIB + 1, 16) == nullptr) ::_exit(6);
            if (g_winners.fetch_add(1) != 0) ::_exit(4);
            // Stays until the loser ends the process.
            while (true) ::pause();
        };
        Actor a;
        Actor b;
        a.start(CapProbe::RoomWait, 1, ask);
        b.start(CapProbe::RoomWait, 1, ask);
        if (!a.is(Actor::PAUSED) || !b.is(Actor::PAUSED)) ::_exit(3);
        full.giver.finish();
        a.go.store(true);
        b.go.store(true);
        a.finish();
        b.finish();
    });
    CHECK(exit_code(status) == 0);
}

#endif

}  // namespace
