// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>
#include <thread>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

struct Settings {
    explicit Settings(std::size_t budget, std::size_t hard_cap = 0) {
        Config c;
        c.budget = budget;
        c.hard_cap = hard_cap;
        configure(c);
    }
    ~Settings() { configure(Config{}); }
};

Pool& root() { return Manager::get().root(); }

void touch(char* p, std::size_t bytes) {
    for (std::size_t i = 0; i < bytes; i += 4096)
        p[i] = static_cast<char>(i | 1);
    p[bytes - 1] = 1;
}

// The near-limit signal reads the machine. A test of the budget signal needs
// it off, so it runs only where the process is far from its limit.
bool far_from_limit() {
    Stats s = Manager::get().stats();
    return s.limit > Manager::get().limit_headroom() &&
           s.limit_used + Manager::get().limit_headroom() < s.limit;
}

void* g_kept = nullptr;

void free_kept() noexcept {
    deallocate(g_kept, 64);
    g_kept = nullptr;
}

}  // namespace

TEST_CASE("measured grows after touching 64 MiB of plain malloc memory") {
    Manager& m = Manager::get();
    Stats before = m.stats();
    REQUIRE(before.measured > 0);
    auto* p = static_cast<char*>(std::malloc(64 * MIB));
    REQUIRE(p != nullptr);
    touch(p, 64 * MIB);
    Stats after = m.stats();
    CHECK(after.measured >= before.measured + 48 * MIB);
    CHECK(after.reserved == before.reserved);
    CHECK(after.unattributed >= before.unattributed + 48 * MIB);
    std::free(p);
}

TEST_CASE("measured is this process while another process allocates") {
    Manager& m = Manager::get();
    int ready[2];
    int done[2];
    REQUIRE(::pipe(ready) == 0);
    REQUIRE(::pipe(done) == 0);
    const Stats before = m.stats();
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        auto* p = static_cast<char*>(std::malloc(64 * MIB));
        if (p != nullptr) touch(p, 64 * MIB);
        char byte = 1;
        ssize_t n = ::write(ready[1], &byte, 1);
        n = ::read(done[0], &byte, 1);
        (void)n;
        ::_exit(p != nullptr ? 0 : 1);
    }
    char byte = 0;
    REQUIRE(::read(ready[0], &byte, 1) == 1);
    const Stats after = m.stats();
    CHECK(after.measured < before.measured + 16 * MIB);
    CHECK(after.unattributed < before.unattributed + 16 * MIB);
    if (after.limit > 0) CHECK(after.limit_used >= after.measured);
    REQUIRE(::write(done[1], &byte, 1) == 1);
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    for (int fd : {ready[0], ready[1], done[0], done[1]}) ::close(fd);
}

TEST_CASE("unattributed is measured minus ours") {
    Manager& m = Manager::get();
    Stats none = m.stats();
    std::size_t ours = none.reserved + none.external;
    CHECK(none.unattributed ==
          (none.measured > ours ? none.measured - ours : 0));

    detail::ExternalSlot external = attach_external("test");
    external.set(5 * MIB);
    Stats s = m.stats();
    CHECK(s.external == none.external + 5 * MIB);
    ours = s.reserved + s.external;
    CHECK(s.unattributed == (s.measured > ours ? s.measured - ours : 0));
}

TEST_CASE("under_pressure turns on past the budget and off after release") {
    Settings settings(256 * MIB);
    Manager& m = Manager::get();
    if (!far_from_limit()) {
        MESSAGE("measured memory is near the process limit; test not run");
        return;
    }
    PoolHandle pool = root().child("pressure");
    CHECK(!m.under_pressure());
    {
        Reservation r = PoolAccess::reserve(*pool, 200 * MIB);
        REQUIRE(r);
        CHECK(!m.under_pressure());
        ExternalSlot external = attach_external("test");
        external.set(100 * MIB);
        CHECK(m.under_pressure());
        external.set(0);
        CHECK(!m.under_pressure());
    }
    CHECK(!m.under_pressure());

    ExternalSlot external = attach_external("test");
    external.set(257 * MIB);
    CHECK(m.under_pressure());
    external.detach();
    CHECK(!m.under_pressure());
}

TEST_CASE("under_pressure follows a new budget") {
    Settings settings(256 * MIB);
    Manager& m = Manager::get();
    if (!far_from_limit()) {
        MESSAGE("measured memory is near the process limit; test not run");
        return;
    }
    ExternalSlot external = attach_external("test");
    external.set(100 * MIB);
    CHECK(!m.under_pressure());
    m.set_budget(64 * MIB);
    CHECK(m.under_pressure());
}

TEST_CASE("external bytes count toward the budget") {
    Settings settings(64 * MIB);
    PoolHandle pool = root().child("external");
    ExternalSlot external = attach_external("test");
    external.set(40 * MIB);
    Reservation over = PoolAccess::reserve(*pool, 30 * MIB);
    CHECK(!over);
    CHECK(over.status() == Status::OverBudget);
    Reservation fits = PoolAccess::reserve(*pool, 20 * MIB);
    CHECK(fits);
    external.set(0);
    Reservation more = PoolAccess::reserve(*pool, 30 * MIB);
    CHECK(more);
}

TEST_CASE("reported external bytes show in stats but not in the budget") {
    Settings settings(64 * MIB);
    PoolHandle pool = root().child("reported");
    const std::size_t before = Manager::get().stats().external;
    ExternalSlot external = attach_external("test");
    external.add(static_cast<std::ptrdiff_t>(100 * MIB),
                 ExternalSlot::Kind::Reported);
    CHECK(external.bytes() == 100 * MIB);
    CHECK(Manager::get().stats().external == before + 100 * MIB);
    Reservation fits = PoolAccess::reserve(*pool, 30 * MIB);
    CHECK(fits);
    external.add(static_cast<std::ptrdiff_t>(30 * MIB),
                 ExternalSlot::Kind::Counted);
    Reservation over = PoolAccess::reserve(*pool, 10 * MIB);
    CHECK(over.status() == Status::OverBudget);
    external.add(-static_cast<std::ptrdiff_t>(30 * MIB),
                 ExternalSlot::Kind::Counted);
    external.add(-static_cast<std::ptrdiff_t>(100 * MIB),
                 ExternalSlot::Kind::Reported);
    CHECK(external.bytes() == 0);
    CHECK(Manager::get().stats().external == before);
}

TEST_CASE("concurrent external adds lose no bytes") {
    ExternalSlot external = attach_external("test");
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 10000;
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t)
        threads.emplace_back([&external, t] {
            const auto kind = t % 2 == 0 ? ExternalSlot::Kind::Counted
                                         : ExternalSlot::Kind::Reported;
            for (int i = 0; i < ROUNDS; ++i) {
                external.add(3, kind);
                external.add(-1, kind);
            }
        });
    for (std::thread& t : threads) t.join();
    CHECK(external.bytes() == std::size_t{2} * THREADS * ROUNDS);
}

TEST_CASE("external slots are listed by name and freed on detach") {
    ExternalSlot a = attach_external("index memtables");
    ExternalSlot b = attach_external(std::string(100, 'x'));
    a.set(3);
    b.set(4);
    std::size_t seen = 0;
    for (const ExternalStats& e : external_stats()) {
        if (e.name == "index memtables") {
            CHECK(e.bytes == 3);
            ++seen;
        } else if (e.name == std::string(47, 'x')) {
            CHECK(e.bytes == 4);
            ++seen;
        }
    }
    CHECK(seen == 2);
    a.detach();
    CHECK(a.bytes() == 0);
    for (const ExternalStats& e : external_stats()) {
        CHECK(e.name != "index memtables");
    }
}

TEST_CASE("the external table fills and frees") {
    std::vector<ExternalSlot> slots;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        slots.push_back(attach_external("slot"));
        REQUIRE(slots.back());
    }
    ExternalSlot none = attach_external("none");
    CHECK(!none);
    CHECK(none.status() == Status::SlotTableFull);
    none.set(7);
    CHECK(none.bytes() == 0);
}

TEST_CASE("the hard cap makes try_allocate return null") {
    Settings settings(0, 64 * MIB);
    CHECK(try_allocate(128 * MIB, 16) == nullptr);

    std::vector<void*> blocks;
    while (void* p = try_allocate(8 * MIB, 16)) {
        blocks.push_back(p);
        REQUIRE(blocks.size() <= 8);
    }
    REQUIRE(!blocks.empty());

    // A refusal charges nothing: the counter reads the same after it, before
    // any block goes back. The trim first leaves the refusal no idle memory
    // to give back on its own.
    trim(Mode::All);
    const std::size_t backed = backed_total();
    void* refused = try_allocate(8 * MIB, 16);
    const std::size_t backed_after = backed_total();
    CHECK(refused == nullptr);
    CHECK(backed_after == backed);
    if (refused != nullptr) deallocate(refused);

    // The room the refusal leaves can be anything below a block, even none,
    // so one block goes back first.
    deallocate(blocks.back());
    blocks.pop_back();
    void* small = try_allocate(64, 16);
    CHECK(small != nullptr);
    deallocate(small);
    for (void* p : blocks) deallocate(p);

    void* again = try_allocate(8 * MIB, 16);
    CHECK(again != nullptr);
    deallocate(again);
}

TEST_CASE("allocate past the hard cap ends the process" * doctest::skip()) {
    fresh_process::announce_abort();
    Settings settings(0, 64 * MIB);
    allocate(128 * MIB, 16);
}

TEST_CASE("allocate past the hard cap names the limit and the size") {
    auto result =
        fresh_process::run("allocate past the hard cap ends the process");
    CHECK(result.aborted_with("DFTRACER_UTILS_MEM_HARD_LIMIT"));
    CHECK(result.aborted_with("allocating 134217728 bytes"));
}

TEST_CASE("allocate with the cap spent by live blocks ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    Settings settings(0, 64 * MIB);
    std::vector<void*> blocks;
    while (void* p = try_allocate(8 * MIB, 16)) blocks.push_back(p);
    // The fatal path keeps the reserve below the cap, then ends.
    for (;;) blocks.push_back(allocate(8 * MIB, 16));
}

TEST_CASE("a fallible block leaves a reserve under the hard cap") {
    Settings settings(0, 64 * MIB);
    std::vector<void*> blocks;
    while (void* p = try_allocate(8 * MIB, 16)) blocks.push_back(p);
    CHECK(blocks.size() * 8 * MIB <= 64 * MIB - 8 * MIB);
    // A fatal block of the reserve's size still fits.
    void* small = allocate(4 * MIB, 16);
    CHECK(small != nullptr);
    deallocate(small);
    for (void* p : blocks) deallocate(p);
}

TEST_CASE("allocate with the cap spent by live blocks aborts") {
    auto result = fresh_process::run(
        "allocate with the cap spent by live blocks ends the process");
    CHECK(result.aborted_with("out of memory allocating 8388608 bytes"));
}

TEST_CASE("a reservation past the fallible cap is refused") {
    trim(Mode::All);
    const std::size_t base = Manager::get().stats().reserved;
    // The fallible cap is the cap less an eighth of it, here at most 8 MiB:
    // the room for every thread heap would grow with the processors.
    set_fallible_reserve_max(8 * MIB);
    Settings settings(0, base + 64 * MIB);
    Reservation big = root().try_reserve(60 * MIB);
    CHECK_FALSE(big);
    CHECK(big.status() == Status::OverCap);
    Reservation fits = root().try_reserve(16 * MIB);
    CHECK(fits);
    // An open reservation counts: the next one sees it.
    Reservation more = root().try_reserve(48 * MIB);
    CHECK_FALSE(more);
    fits.release();
    // Backed blocks count: the room left beside them is refused past.
    void* block = allocate(40 * MIB, 16);
    touch(static_cast<char*>(block), 40 * MIB);
    Reservation past = root().try_reserve(48 * MIB);
    CHECK_FALSE(past);
    CHECK(past.status() == Status::OverCap);
    deallocate(block);
    trim(Mode::All);
    Reservation after = root().try_reserve(48 * MIB);
    CHECK(after);
    set_fallible_reserve_max(64 * MIB);
}

TEST_CASE("a reservation leaves room for each thread heap") {
    // Each thread heap backs pages for the fatal allocations no reservation
    // admits. With many heaps that room is more than an eighth of the cap.
    constexpr int THREADS = 48;
    // All alive at once, so none takes another's returned heap.
    std::atomic<int> ready{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < THREADS; ++i)
        threads.emplace_back([&ready] {
            void* p = allocate(1024, 16);
            ready.fetch_add(1);
            while (ready.load() < THREADS) std::this_thread::yield();
            deallocate(p);
        });
    for (auto& t : threads) t.join();
    // The system backend has no thread heaps.
    if (page_heap_count() == 0) return;
    REQUIRE(page_heap_count() >= static_cast<std::size_t>(THREADS));
    trim(Mode::All);
    const std::size_t base = Manager::get().stats().reserved;
    const std::size_t cap = base + 64 * MIB;
    Settings settings(0, cap);
    const std::size_t heaps =
        page_heap_count() * HEAP_FATAL_PAGES * HEAP_PAGE_SIZE;
    REQUIRE(heaps > cap / 8);
    CHECK(cap - fallible_cap() >= heaps);
    const std::size_t room = fallible_cap() - base;
    Reservation past = root().try_reserve(room + 8 * MIB);
    CHECK_FALSE(past);
    Reservation within = root().try_reserve(room - 8 * MIB);
    CHECK(within);
}

TEST_CASE("a block at the hard cap first gives back cached runs") {
    trim(Mode::All);
    const std::size_t base = Manager::get().stats().reserved;
    Settings settings(0, base + 64 * MIB);
    // A freed run stays cached and backed; a block of another size then
    // needs the room it holds.
    void* first = allocate(40 * MIB, 16);
    touch(static_cast<char*>(first), 40 * MIB);
    deallocate(first);
    void* second = allocate(44 * MIB, 16);
    CHECK(second != nullptr);
    deallocate(second);
}

TEST_CASE("no hard cap means large blocks are served") {
    Settings settings(0, 0);
    void* p = try_allocate(128 * MIB, 16);
    REQUIRE(p != nullptr);
    deallocate(p);
}

TEST_CASE("configure sets what config reports and zero selects the default") {
    Config c;
    c.budget = 1024 * MIB;
    c.hard_cap = 3 * 1024 * MIB;
    c.limit_headroom = 10 * MIB;
    c.spill_headroom = 5 * MIB;
    configure(c);
    Config got = config();
    CHECK(got.budget == 1024 * MIB);
    CHECK(got.hard_cap == 3 * 1024 * MIB);
    CHECK(got.limit_headroom == 10 * MIB);
    CHECK(got.spill_headroom == 5 * MIB);

    c.limit_headroom = 0;
    c.spill_headroom = 0;
    configure(c);
    got = config();
    CHECK(got.spill_headroom == 32 * MIB);
    CHECK(got.limit_headroom >= 256 * MIB);

    c.budget = 8192 * MIB;
    configure(c);
    CHECK(config().spill_headroom == 8192 * MIB / 100 * 2);

    configure(Config{});
    got = config();
    CHECK(got.hard_cap == 0);
    CHECK(got.budget > 0);
}

TEST_CASE("a block kept to exit fails the exit check" * doctest::skip()) {
    fresh_process::announce();
    set_exit_check(true);
    g_kept = allocate(64, 16);
}

TEST_CASE("a block a hook frees passes the exit check" * doctest::skip()) {
    fresh_process::announce();
    set_exit_check(true);
    g_kept = allocate(64, 16);
    add_exit_hook(&free_kept);
}

TEST_CASE("exit hooks run before the exit check") {
    auto kept = fresh_process::run("a block kept to exit fails the exit check");
    REQUIRE(kept.announced);
    CHECK(WIFEXITED(kept.status));
    CHECK(WEXITSTATUS(kept.status) == constants::EXIT_CHECK_STATUS);
    auto freed =
        fresh_process::run("a block a hook frees passes the exit check");
    CHECK(freed.ok());
}
