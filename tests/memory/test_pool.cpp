// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

using namespace dftracer::utils;

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t POOL_SLOTS = 65535;

std::string g_reports;
int g_report_count = 0;

void capture(dstd::StringView text) noexcept {
    g_reports.append(text.data(), text.size());
    ++g_report_count;
}

struct CaptureReports {
    CaptureReports() {
        g_reports.clear();
        g_report_count = 0;
        previous = detail::set_reporter(capture);
    }
    ~CaptureReports() { set_reporter(previous); }
    Reporter previous;
};

struct BudgetGuard {
    explicit BudgetGuard(std::size_t bytes) {
        Manager::get().set_budget(bytes);
    }
    ~BudgetGuard() { Manager::get().set_budget(0); }
};

Pool& root() { return Manager::get().root(); }

PoolStats find(std::uint16_t id) {
    for (const PoolStats& s : pool_stats()) {
        if (s.id == id) return s;
    }
    FAIL("pool is not open: " << id);
    return {};
}

// General is id 1; blocks allocated with no scope are charged to it.
std::size_t general_live() { return find(1).live; }

// Closes the pool of @p old and opens a pool in the same slot.
PoolHandle reuse_slot(PoolHandle& old) {
    const std::uint16_t id = PoolAccess::id(*old);
    old.close();
    PoolHandle next = root().child("next");
    REQUIRE(next);
    REQUIRE(PoolAccess::id(*next) == id);
    return next;
}

}  // namespace

TEST_CASE("the root and general pools are open at the start") {
    std::vector<PoolStats> all = pool_stats();
    REQUIRE(all.size() >= 2);
    CHECK(all[0].id == 0);
    CHECK(all[0].path == "root");
    CHECK(all[1].id == 1);
    CHECK(all[1].parent == 0);
    CHECK(all[1].path == "root/general");
}

TEST_CASE("a scope charges the pool and restores the previous one") {
    PoolHandle outer = root().child("outer");
    PoolHandle inner = outer->child("inner");
    REQUIRE(outer);
    REQUIRE(inner);
    CHECK(inner->path() == "root/outer/inner");

    std::size_t general = general_live();
    void* a = nullptr;
    void* b = nullptr;
    void* c = nullptr;
    {
        Scope s1{*outer};
        a = allocate(100, 16);
        {
            Scope s2{*inner};
            b = allocate(200, 16);
        }
        c = allocate(300, 16);
    }
    void* d = allocate(400, 16);

    CHECK(inner->blocks() == 1);
    CHECK(inner->live() >= 200);
    CHECK(outer->blocks() == 3);
    CHECK(outer->live() >= 600);
    CHECK(outer->live() > inner->live());
    CHECK(general_live() >= general + 400);
    CHECK(root().blocks() >= 4);

    deallocate(a);
    deallocate(b);
    deallocate(c);
    deallocate(d);
    CHECK(outer->blocks() == 0);
    CHECK(outer->live() == 0);
    CHECK(inner->live() == 0);
    CHECK(general_live() == general);
}

TEST_CASE("a free credits the pool that was charged, not the scope") {
    PoolHandle owner = root().child("owner");
    PoolHandle other = root().child("other");
    std::size_t before = root().live();
    void* p;
    {
        Scope s{*owner};
        p = allocate(1000, 16);
    }
    std::size_t held = owner->live();
    CHECK(held >= 1000);
    {
        Scope s{*other};
        deallocate(p);
        CHECK(other->live() == 0);
        CHECK(other->blocks() == 0);
    }
    CHECK(owner->live() == 0);
    CHECK(owner->blocks() == 0);
    CHECK(root().live() == before);
}

TEST_CASE("every size tier is charged and credited to its pool") {
    PoolHandle pool = root().child("tiers");
    const std::size_t sizes[] = {1,       100,     4096,
                                 32768,   40000,   MIB,
                                 MIB + 1, 3 * MIB, (std::size_t{64} << 20) + 1};
    for (std::size_t size : sizes) {
        void* p;
        {
            Scope s{*pool};
            p = allocate(size, 16);
        }
        CAPTURE(size);
        CHECK(pool->blocks() == 1);
        CHECK(pool->live() >= size);
        deallocate(p);
        CHECK(pool->blocks() == 0);
        CHECK(pool->live() == 0);
    }
}

TEST_CASE("a pool the first thread frees into stays exact across entries") {
    // Pool ids 16 apart share an entry in the per-thread cache.
    std::vector<PoolHandle> pools;
    for (int i = 0; i < 40; ++i) pools.push_back(root().child("many"));
    std::vector<void*> blocks;
    for (PoolHandle& p : pools) {
        Scope s{*p};
        blocks.push_back(allocate(64, 16));
    }
    for (PoolHandle& p : pools) CHECK(p->blocks() == 1);
    for (void* b : blocks) deallocate(b);
    for (PoolHandle& p : pools) {
        CHECK(p->blocks() == 0);
        CHECK(p->live() == 0);
    }
}

TEST_CASE("closing a results pool hands its live bytes to the parent") {
    CaptureReports capture_reports;
    PoolHandle parent = root().child("parent");
    PoolHandle results = parent->child("results", PoolKind::Results);
    void* p;
    {
        Scope s{*results};
        p = allocate(5000, 16);
    }
    std::size_t held = results->live();
    REQUIRE(held >= 5000);
    CHECK(PoolAccess::adopted(*parent) == 0);

    results.close();
    CHECK(g_report_count == 0);
    CHECK(PoolAccess::adopted(*parent) == held);
    CHECK(parent->live() == held);
    CHECK(PoolAccess::adopted(root()) == 0);
    bool found_closed = false;
    for (const PoolStats& s : pool_stats()) {
        if (s.path == "root/parent/results") found_closed = true;
    }
    CHECK_FALSE(found_closed);

    deallocate(p);
    CHECK(PoolAccess::adopted(*parent) == 0);
    CHECK(parent->live() == 0);
}

TEST_CASE("closing a scratch pool with live bytes reports its path") {
    CaptureReports capture_reports;
    PoolHandle outer = root().child("outer");
    PoolHandle leaky = outer->child("leaky");
    void* p;
    {
        Scope s{*leaky};
        p = allocate(777, 16);
    }
    leaky.close();
    CHECK(g_report_count == 1);
    CHECK(g_reports.find("root/outer/leaky") != std::string::npos);
    CHECK(g_reports.find("1 blocks") != std::string::npos);
    CHECK(g_reports.back() == '\n');
    CHECK(Manager::get().leaked());
    deallocate(p);
}

TEST_CASE("closing a pool with an open child reports the child count") {
    CaptureReports capture_reports;
    PoolHandle outer = root().child("holder");
    PoolHandle kept = outer->child("kept");
    outer.close();
    CHECK(g_report_count == 1);
    CHECK(g_reports.find("root/holder") != std::string::npos);
    CHECK(g_reports.find("1 open children") != std::string::npos);
}

TEST_CASE("closing a clean scratch pool reports nothing") {
    CaptureReports capture_reports;
    PoolHandle pool = root().child("clean");
    void* p;
    {
        Scope s{*pool};
        p = allocate(64, 16);
    }
    deallocate(p);
    pool.close();
    CHECK(g_report_count == 0);
}

TEST_CASE("a slot is not reused while a block still names it") {
    CaptureReports capture_reports;
    PoolHandle results = root().child("kept-alive", PoolKind::Results);
    std::uint16_t id = PoolAccess::id(*results);
    void* p;
    {
        Scope s{*results};
        p = allocate(100, 16);
    }
    results.close();

    for (int i = 0; i < 200; ++i) {
        PoolHandle fresh = root().child("short");
        REQUIRE(fresh);
        CHECK(PoolAccess::id(*fresh) != id);
    }
    deallocate(p);
}

TEST_CASE("a clean closed slot is reused with a new generation") {
    PoolHandle first = root().child("first");
    std::uint16_t id = PoolAccess::id(*first);
    first.close();
    PoolHandle second = root().child("second");
    CHECK(PoolAccess::id(*second) == id);
    CHECK(second->name() == "second");
    CHECK(second->live() == 0);
    PoolHandle third = root().child("third");
    CHECK(PoolAccess::id(*third) != id);
}

TEST_CASE("a name over 47 bytes is cut") {
    PoolHandle pool = root().child(std::string(100, 'n'));
    CHECK(pool->name().size() == 47);
}

TEST_CASE("reservations reach the root in quanta") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle pool = root().child("quanta");
    std::size_t base = root().reserved();

    Reservation a = PoolAccess::reserve(*pool, 100);
    REQUIRE(a);
    CHECK(pool->reserved() == 100);
    CHECK(root().reserved() == base + MIB);
    Reservation b = PoolAccess::reserve(*pool, 100);
    CHECK(pool->reserved() == 200);
    CHECK(root().reserved() == base + MIB);
    Reservation c = PoolAccess::reserve(*pool, MIB);
    CHECK(root().reserved() == base + 2 * MIB);

    c.release();
    CHECK(root().reserved() == base + MIB);
    b.release();
    a.release();
    CHECK(pool->reserved() == 0);
    CHECK(root().reserved() == base);

    Reservation big = PoolAccess::reserve(*pool, 17 * MIB);
    CHECK(root().reserved() == base + 20 * MIB);
    Reservation huge = PoolAccess::reserve(*pool, 60 * MIB);
    CHECK(root().reserved() == base + 80 * MIB);
    big.release();
    huge.release();
    CHECK(root().reserved() == base);
}

TEST_CASE("a moved reservation releases once") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle pool = root().child("moved");
    Reservation a = PoolAccess::reserve(*pool, 10);
    Reservation b = std::move(a);
    CHECK_FALSE(a);
    CHECK(b);
    CHECK(pool->reserved() == 10);
    b = Reservation{};
    CHECK(pool->reserved() == 0);
}

TEST_CASE("a reservation grows in its pool and keeps its bytes on failure") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle pool = root().child("grow", PoolKind::Scratch, {2 * MIB});
    {
        Reservation r = PoolAccess::reserve(*pool, MIB);
        CHECK(PoolAccess::grow(r, MIB / 2) == Status::Ok);
        CHECK(r.bytes() == MIB + MIB / 2);
        CHECK(pool->reserved() == MIB + MIB / 2);
        CHECK(PoolAccess::grow(r, MIB) == Status::OverBudget);
        CHECK(r.bytes() == MIB + MIB / 2);
        CHECK(pool->reserved() == MIB + MIB / 2);
    }
    CHECK(pool->reserved() == 0);
    Reservation empty;
    CHECK(PoolAccess::grow(empty, 10) == Status::OverBudget);
    CHECK(empty.bytes() == 0);
}

TEST_CASE("a pool limit refuses a reservation and leaves the totals alone") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle limited =
        root().child("limited", PoolKind::Scratch, Limits{4 * MIB});
    std::size_t base = root().reserved();
    Reservation fits = PoolAccess::reserve(*limited, 3 * MIB);
    REQUIRE(fits);
    Reservation over = PoolAccess::reserve(*limited, 2 * MIB);
    CHECK_FALSE(over);
    CHECK(over.status() == Status::OverBudget);
    CHECK(limited->reserved() == 3 * MIB);
    CHECK(root().reserved() == base + 3 * MIB);
    Reservation exact = PoolAccess::reserve(*limited, MIB);
    CHECK(exact);
}

TEST_CASE("a raised limit admits what the old one refused") {
    PoolHandle p = Manager::get().root().child("raise", PoolKind::Scratch,
                                               Limits{2 * MIB});
    Reservation a = PoolAccess::reserve(*p, 2 * MIB);
    REQUIRE(a);
    CHECK(PoolAccess::try_grow(a, MIB) == Status::OverBudget);
    PoolAccess::raise_limit(*p, MIB);
    CHECK(p->limit() == 3 * MIB);
    CHECK(PoolAccess::try_grow(a, MIB) == Status::Ok);
    CHECK(a.bytes() == 3 * MIB);
    CHECK(PoolAccess::try_grow(a, 1) == Status::OverBudget);

    PoolHandle open = Manager::get().root().child("no limit");
    PoolAccess::raise_limit(*open, MIB);
    CHECK(open->limit() == 0);
}

TEST_CASE("try_reserve refuses without asking holders for bytes") {
    struct Holder : Reclaimer {
        std::size_t reclaimable() const override { return 64 * MIB; }
        std::size_t reclaim(std::size_t) override { return 0; }
    } holder;
    BudgetGuard budget(64 * MIB);
    PoolHandle holds = Manager::get().root().child("holds");
    ReclaimSlot slot = PoolAccess::attach(*holds, holder);
    Reservation held = PoolAccess::reserve(*holds, 32 * MIB);
    REQUIRE(held);
    PoolHandle other = Manager::get().root().child("other");

    Reservation quiet = other->try_reserve(48 * MIB);
    CHECK_FALSE(quiet);
    CHECK(quiet.status() == Status::OverBudget);
    CHECK(slot.take_request() == 0);

    Reservation loud = PoolAccess::reserve(*other, 48 * MIB);
    CHECK(loud.status() == Status::Pending);
    CHECK(slot.take_request() > 0);
}

TEST_CASE("take_from moves bytes between reservations of one pool") {
    PoolHandle p = Manager::get().root().child("take");
    Reservation a = PoolAccess::reserve(*p, 3 * MIB);
    Reservation b;
    CHECK(PoolAccess::take_from(b, a, 2 * MIB) == 2 * MIB);
    CHECK(a.bytes() == MIB);
    CHECK(b.bytes() == 2 * MIB);
    CHECK(PoolAccess::take_from(b, a, 5 * MIB) == MIB);
    CHECK(a.bytes() == 0);
    CHECK(p->reserved() == 3 * MIB);
    b.release();
    CHECK(p->reserved() == 0);
}

TEST_CASE("a limit on an ancestor refuses a reservation below it") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle parent =
        root().child("capped", PoolKind::Scratch, Limits{2 * MIB});
    PoolHandle leaf = parent->child("leaf");
    std::size_t base = root().reserved();
    Reservation over = PoolAccess::reserve(*leaf, 3 * MIB);
    CHECK(over.status() == Status::OverBudget);
    CHECK(leaf->reserved() == 0);
    CHECK(parent->reserved() == 0);
    CHECK(root().reserved() == base);
    Reservation fits = PoolAccess::reserve(*leaf, MIB);
    CHECK(fits);
    CHECK(parent->reserved() == MIB);
}

TEST_CASE("the budget refuses a reservation and a request larger than it") {
    BudgetGuard budget{8 * MIB};
    CHECK(Manager::get().budget() == 8 * MIB);
    PoolHandle one = root().child("one");
    PoolHandle two = root().child("two");
    std::size_t base = root().reserved();
    Reservation first = PoolAccess::reserve(*one, 6 * MIB);
    REQUIRE(first);
    Reservation second = PoolAccess::reserve(*two, 3 * MIB);
    CHECK(second.status() == Status::OverBudget);
    CHECK(two->reserved() == 0);
    CHECK(root().reserved() == base + 6 * MIB);
    Reservation huge = PoolAccess::reserve(*two, 9 * MIB);
    CHECK(huge.status() == Status::OverBudget);
    first.release();
    Reservation retry = PoolAccess::reserve(*two, 3 * MIB);
    CHECK(retry);
}

TEST_CASE("stats report the root totals") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle pool = root().child("stats");
    Stats before = Manager::get().stats();
    void* p;
    {
        Scope s{*pool};
        p = allocate(1000, 16);
    }
    Reservation r = PoolAccess::reserve(*pool, 5);
    Stats during = Manager::get().stats();
    CHECK(during.live >= before.live + 1000);
    CHECK(during.blocks == before.blocks + 1);
    CHECK(during.pool_reserved == before.pool_reserved + MIB);
    CHECK(during.peak >= during.live);
    CHECK(during.budget == (std::size_t{1} << 30));
    CHECK(during.reserved > 0);
    deallocate(p);
}

TEST_CASE("exported bytes are counted on their pool") {
    PoolHandle pool = root().child("exports");
    PoolAccess::add_exported(*pool, 300);
    CHECK(PoolAccess::exported(*pool) == 300);
    CHECK(find(PoolAccess::id(*pool)).exported == 300);
    PoolAccess::sub_exported(*pool, 300);
    CHECK(PoolAccess::exported(*pool) == 0);
}

TEST_CASE("the table is full after 65,535 slots") {
    auto result = fresh_process::run("pool table full scenario");
    CHECK(result.ok());
}

TEST_CASE("pool table full scenario" * doctest::skip()) {
    fresh_process::announce();
    std::vector<PoolHandle> pools;
    pools.reserve(POOL_SLOTS);
    while (true) {
        PoolHandle h = root().child("slot");
        if (!h) {
            CHECK(h.status() == Status::PoolTableFull);
            break;
        }
        pools.push_back(std::move(h));
    }
    CHECK(pools.size() == POOL_SLOTS - 2);

    std::uint16_t last = PoolAccess::id(*(pools.back()));
    pools.back().close();
    PoolHandle again = root().child("again");
    REQUIRE(again);
    CHECK(PoolAccess::id(*again) == last);
    PoolHandle none = root().child("none");
    CHECK_FALSE(none);
    CHECK(none.status() == Status::PoolTableFull);
}

TEST_CASE("a tag follows the scope and goes stale when its slot is reused") {
    PoolTag first;
    std::uint16_t id = 0;
    {
        PoolHandle a = root().child("tag a");
        REQUIRE(a);
        id = PoolAccess::id(*a);
        Scope scope{*a};
        first = current_pool_tag();
        CHECK(first.id == id);
    }
    PoolHandle b = root().child("tag b");
    REQUIRE(b);
    PoolTag second;
    {
        Scope scope{*b};
        second = current_pool_tag();
        CHECK(second.id == PoolAccess::id(*b));
    }
    if (PoolAccess::id(*b) != id) return;
    CHECK(second.generation != first.generation);
    Scope outer{Manager::get().general()};
    enter_pool(first);
    CHECK(PoolAccess::id(current_pool()) ==
          PoolAccess::id(Manager::get().general()));
    enter_pool(second);
    CHECK(PoolAccess::id(current_pool()) == PoolAccess::id(*b));
}

TEST_CASE("a stale tag leaves the slot the thread is in") {
    PoolHandle old = root().child("old");
    REQUIRE(old);
    TaskTag stale;
    {
        Scope scope{*old};
        stale = current_task();
    }
    PoolHandle next = reuse_slot(old);
    const std::uint16_t general = PoolAccess::id(Manager::get().general());
    {
        Scope scope{*next};
        enter_task(stale);
        CHECK(PoolAccess::id(current_pool()) == general);
        CHECK(current_pool_tag().id == general);
    }
    {
        Scope scope{*next};
        enter_pool(stale.pool);
        CHECK(PoolAccess::id(current_pool()) == general);
    }
}

TEST_CASE("a thread left in a reused slot takes the tag of the new pool") {
    PoolHandle old = root().child("old");
    REQUIRE(old);
    Scope outer{Manager::get().general()};
    PoolTag stale;
    {
        Scope scope{*old};
        stale = current_pool_tag();
    }
    enter_pool(stale);
    CHECK(current_pool_tag().generation == stale.generation);
    PoolHandle next = reuse_slot(old);
    PoolTag tag;
    {
        Scope scope{*next};
        tag = current_pool_tag();
        CHECK(tag.generation == PoolAccess::generation(*next));
    }
    // The scope ended, so the thread is the old pool's again.
    CHECK(current_pool_tag().generation == stale.generation);
    enter_pool(tag);
    CHECK(current_pool_tag().generation == tag.generation);
}

TEST_CASE("root_pool is the manager root") {
    CHECK(&root_pool() == &Manager::get().root());
}

TEST_CASE("a child of root_pool reserves, counts a container and closes") {
    BudgetGuard budget{std::size_t{1} << 30};
    PoolHandle handle = root_pool().child("public example", PoolKind::Scratch,
                                          Limits{64 * MIB});
    REQUIRE(handle);
    constexpr std::size_t N = 1'000'000;
    Reservation room = handle->try_reserve(N * sizeof(int));
    REQUIRE(room);
    CHECK(room.bytes() >= N * sizeof(int));
    Reservation too_much = handle->try_reserve(64 * MIB);
    CHECK_FALSE(too_much);
    CHECK(too_much.status() == Status::OverBudget);
    CHECK(handle->live() == 0);
    {
        std::vector<int, PoolAllocator<int>> values{
            PoolAllocator<int>(*handle)};
        values.resize(N);
        CHECK(handle->live() >= N * sizeof(int));
        CHECK(handle->blocks() > 0);
    }
    CHECK(handle->live() == 0);
    CHECK(handle->peak() >= N * sizeof(int));
    room.release();
    CHECK_FALSE(room);
    Reservation again = handle->try_reserve(64 * MIB);
    CHECK(again);
    again.release();
    handle.close();
    CHECK_FALSE(handle);
}
