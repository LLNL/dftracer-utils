// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/query_budget.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <thread>

using namespace dftracer::utils;
using common::Charge;
using common::Grant;
using common::Progress;
using common::QueryBudget;
using common::Refusal;
using common::ScratchSpec;

namespace {

constexpr std::uint64_t KIB = std::uint64_t{1} << 10;
constexpr std::uint64_t MIB = std::uint64_t{1} << 20;

// Shared state is a vector whose cells all carry one version; a spill
// rewrites every cell. A reader that sees two versions read a torn state.
class TestOp final : public common::Spillable {
   public:
    explicit TestOp(std::size_t cells = 64) : cells_(cells, 0) {}
    std::uint64_t spillable_bytes() const override { return 0; }
    dstd::Result<std::uint64_t> spill_shared(const common::QuiescentLock&,
                                             std::uint64_t) override {
        if (inside.load(std::memory_order_acquire) != 0) ++overlaps_;
        ++version_;
        for (auto& c : cells_) c = version_;
        ++spills_;
        return std::uint64_t{0};
    }
    bool consistent() const {
        for (auto c : cells_)
            if (c != cells_[0]) return false;
        return true;
    }
    std::uint64_t spills() const { return spills_; }
    std::uint64_t overlaps() const { return overlaps_; }
    // Threads past their guard; the guard counts are also bumped by a thread
    // that backs off at a closed gate.
    std::atomic<int> inside{0};

   private:
    dstd::Vector<std::uint64_t> cells_;
    std::uint64_t version_ = 0;
    std::uint64_t spills_ = 0;
    std::uint64_t overlaps_ = 0;
};

dstd::SharedPtr<QueryBudget> open_budget(std::uint64_t limit,
                                         std::uint32_t threads) {
    auto b = QueryBudget::open(limit, threads);
    REQUIRE(b.has_value());
    return *std::move(b);
}

dstd::UniquePtr<Grant> make_grant(QueryBudget& b, common::Spillable* owner,
                                  ScratchSpec scratch = {}) {
    auto g = b.grant("op", owner, scratch);
    REQUIRE(g.has_value());
    return *std::move(g);
}

// Admit and keep @p bytes for worker @p w; false on a refusal.
bool grow(Grant::Worker& w, std::uint64_t bytes) {
    auto r = w.try_grow(bytes);
    if (!r) return false;
    r->keep();
    return true;
}

bool grow_shared(Grant& g, std::uint64_t bytes) {
    auto r = g.try_grow_shared(bytes);
    if (!r) return false;
    r->keep();
    return true;
}

// The refusal of a growth of @p bytes for worker @p w, which must refuse.
Refusal refusal_of(Grant::Worker& w, std::uint64_t bytes) {
    auto r = w.try_grow(bytes);
    REQUIRE_FALSE(r.has_value());
    return r.error();
}

TEST_CASE(
    "two operators split the budget and one leaving gives its share back") {
    auto budget = open_budget(64 * MIB, 2);
    TestOp a_op, b_op;
    auto a = make_grant(*budget, &a_op);
    auto b = make_grant(*budget, &b_op);
    CHECK(budget->active_operators() == 0);
    CHECK(grow(a->worker(0), 40 * MIB));
    CHECK(budget->active_operators() == 1);
    CHECK(grow(b->worker(0), 1 * MIB));
    CHECK(budget->active_operators() == 2);
    CHECK(budget->fair_share() == 32 * MIB);
    CHECK(a->worker(0).must_spill());
    CHECK(refusal_of(a->worker(0), 1 * MIB) == Refusal::Share);
    CHECK(grow(b->worker(0), 23 * MIB));
    CHECK(budget->total() == 64 * MIB);
    // Under its share, but the budget limit is reached.
    CHECK(refusal_of(b->worker(0), 1 * MIB) == Refusal::QueryLimit);
    a->worker(0).shrink(40 * MIB);
    CHECK(budget->active_operators() == 1);
    CHECK(budget->fair_share() == 64 * MIB);
    CHECK(grow(b->worker(0), 40 * MIB));
    b->worker(0).shrink(64 * MIB);
    CHECK(budget->total() == 0);
    CHECK(budget->active_operators() == 0);
}

TEST_CASE("an unspillable grant shrinks every fair share") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp op;
    auto fixed = make_grant(*budget, nullptr);
    auto spill = make_grant(*budget, &op);
    CHECK(grow_shared(*fixed, 16 * MIB));
    CHECK(budget->unspillable() == 16 * MIB);
    CHECK(budget->fair_share() == 48 * MIB);
    CHECK_FALSE(grow(spill->worker(0), 49 * MIB));
    CHECK(grow(spill->worker(0), 48 * MIB));
    fixed->shrink_shared(16 * MIB);
    spill->worker(0).shrink(48 * MIB);
    CHECK(budget->total() == 0);
}

TEST_CASE("workers joining and leaving change each worker's part") {
    auto budget = open_budget(64 * MIB, 4);
    TestOp op;
    auto g = make_grant(*budget, &op);
    auto& w0 = g->worker(0);
    auto& w1 = g->worker(1);
    auto& w2 = g->worker(2);
    auto& w3 = g->worker(3);
    CHECK(grow(w0, 30 * MIB));
    CHECK(g->active_workers() == 1);
    CHECK(grow(w1, 1 * MIB));
    CHECK(g->active_workers() == 2);
    CHECK_FALSE(w0.must_spill());
    CHECK(grow(w2, 1 * MIB));
    CHECK(g->active_workers() == 3);
    CHECK(w0.must_spill());
    CHECK_FALSE(grow(w0, 1 * MIB));
    // A worker refused on its first growth does not stay registered.
    CHECK_FALSE(grow(w3, 60 * MIB));
    CHECK(g->active_workers() == 3);
    // w1 drops out when it holds nothing; w0's part grows back.
    w1.shrink(1 * MIB);
    CHECK(g->active_workers() == 2);
    CHECK_FALSE(w0.must_spill());
    CHECK(grow(w0, 1 * MIB));
    w0.shrink(31 * MIB);
    w2.shrink(1 * MIB);
    CHECK(g->active_workers() == 0);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}

// A toy operator: each row adds a fixed-state entry and a record. It reserves
// both before it publishes either, so a refusal leaves the row unapplied and
// a retry at the committed row applies it once.
struct RowOp {
    Grant::Worker* w;
    dstd::Vector<std::int64_t> state;    // rows in memory
    dstd::Vector<std::int64_t> spilled;  // rows written out
    std::uint64_t held = 0;

    Progress process(std::int64_t first, std::int64_t rows) {
        Progress p;
        for (std::int64_t r = first; r < rows; ++r) {
            auto fixed = w->try_grow(2 * KIB);
            if (!fixed) return {p.rows_done, true};
            auto record = w->try_grow(1 * KIB);
            // The fixed charge rolls back with it.
            if (!record) return {p.rows_done, true};
            fixed->keep();
            record->keep();
            held += 3 * KIB;
            state.push_back(r);
            ++p.rows_done;
        }
        return p;
    }

    void spill() {
        for (auto r : state) spilled.push_back(r);
        state.clear();
        w->shrink(held);
        held = 0;
    }
};

TEST_CASE("a growth refused mid-morsel resumes at the committed row") {
    // 64 KiB per thread is the floor; 100 KiB fits 33 rows of 3 KiB.
    auto budget = open_budget(100 * KIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    RowOp row_op{&g->worker(0), {}, {}, 0};
    constexpr std::int64_t ROWS = 200;
    std::int64_t committed = 0;
    int refusals = 0;
    while (committed < ROWS) {
        const Progress p = row_op.process(committed, ROWS);
        committed += p.rows_done;
        if (!p.refused) break;
        ++refusals;
        // At a refusal the budget holds only kept rows and the worker's
        // step cache: no half row.
        CHECK(budget->total() == row_op.held + g->worker(0).cached());
        CHECK(g->worker(0).held() == row_op.held);
        row_op.spill();
    }
    row_op.spill();
    CHECK(committed == ROWS);
    CHECK(refusals > 1);
    REQUIRE(row_op.spilled.size() == static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r) CHECK(row_op.spilled[r] == r);
    CHECK(budget->total() == 0);
}

TEST_CASE("a charge that is not kept rolls back every byte") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    {
        auto r = g->worker(0).try_grow(4 * MIB);
        REQUIRE(r.has_value());
        CHECK(r->bytes() == 4 * MIB);
        CHECK(budget->total() == 4 * MIB);
        CHECK(g->active_workers() == 1);
    }
    CHECK(budget->total() == 0);
    CHECK(g->held() == 0);
    CHECK(g->active_workers() == 0);
    // A moved charge goes with the block it pays for, and its end gives the
    // bytes back.
    auto r = g->worker(0).try_grow(1 * MIB);
    REQUIRE(r.has_value());
    auto p = r->allocate(64);
    REQUIRE(p.has_value());
    REQUIRE(*p != nullptr);
    std::memset(*p, 1, 1 * MIB);
    Charge moved = std::move(*r);
    CHECK(r->bytes() == 0);
    CHECK(moved.bytes() == 1 * MIB);
    CHECK(budget->total() == 1 * MIB);
    memory::detail::deallocate(*p, 1 * MIB);
    moved.release();
    CHECK(budget->total() == 0);
    // Kept bytes stay with the worker until it shrinks.
    auto kept = g->worker(0).try_grow(1 * MIB);
    REQUIRE(kept.has_value());
    kept->keep();
    CHECK(kept->bytes() == 0);
    CHECK(g->worker(0).held() == 1 * MIB);
    g->worker(0).shrink(1 * MIB);
    CHECK(budget->total() == 0);
}

TEST_CASE("the cap refuses an allocation after its admission") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    // Old state the refusal must leave alone.
    auto old = g->worker(0).try_grow(2 * MIB);
    REQUIRE(old.has_value());
    auto old_block = old->allocate(64);
    REQUIRE(old_block.has_value());
    std::memset(*old_block, 7, 2 * MIB);
    old->keep();
    auto r = g->worker(0).try_grow(4 * MIB);
    REQUIRE(r.has_value());
    CHECK(budget->total() == 6 * MIB);
    // The cap comes after the admission and before the block.
    const std::size_t old_cap = memory::detail::hard_cap();
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() + 1);
    auto p = r->allocate(64);
    memory::detail::set_hard_cap(old_cap);
    REQUIRE_FALSE(p.has_value());
    CHECK(p.error() == Refusal::ProcessCap);
    // The grant rolled the new charge back and kept the old state.
    CHECK(r->bytes() == 0);
    CHECK(g->worker(0).held() == 2 * MIB);
    CHECK(budget->total() == 2 * MIB + g->worker(0).cached());
    const auto* bytes = static_cast<const unsigned char*>(*old_block);
    CHECK(bytes[0] == 7);
    CHECK(bytes[2 * MIB - 1] == 7);
    memory::detail::deallocate(*old_block, 2 * MIB);
    g->worker(0).shrink(2 * MIB);
    CHECK(budget->total() == 0);
}

TEST_CASE(
    "repeat spills at the limit and overlapping replays all get scratch") {
    auto budget = open_budget(16 * MIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op, ScratchSpec{256 * KIB, 3});
    CHECK(budget->scratch() == 768 * KIB);
    CHECK(budget->total() == 768 * KIB);
    // Fill the rest of the budget: a fresh charge now fails.
    CHECK(grow(g->worker(0), 16 * MIB - 768 * KIB));
    CHECK_FALSE(grow(g->worker(0), 1));
    for (int spill = 0; spill < 100; ++spill) {
        auto lease = g->lease_scratch();
        REQUIRE(lease.has_value());
        auto s = lease->slot(0);
        CHECK(s.size() == 256 * KIB);
        std::memset(s.data(), spill, s.size());
    }
    // Two replay readers at once, then a third.
    auto r1 = g->lease_scratch();
    auto r2 = g->lease_scratch();
    auto r3 = g->lease_scratch();
    REQUIRE(r1.has_value());
    REQUIRE(r2.has_value());
    REQUIRE(r3.has_value());
    CHECK(r1->slot(0).data() != r2->slot(0).data());
    CHECK(r2->slot(0).data() != r3->slot(0).data());
    // A fourth reader is refused at once instead of charging anew.
    CHECK_FALSE(g->lease_scratch().has_value());
    r2.reset();
    CHECK(g->lease_scratch().has_value());
    CHECK(budget->total() == 16 * MIB);
    g->worker(0).shrink(16 * MIB - 768 * KIB);
}

TEST_CASE("a combined lease takes the slots a finish reader needs at once") {
    auto budget = open_budget(16 * MIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op, ScratchSpec{64 * KIB, 3});
    CHECK_FALSE(g->lease_scratch(4).has_value());
    auto all = g->lease_scratch(3);
    REQUIRE(all.has_value());
    CHECK(all->slots() == 3);
    for (std::uint32_t i = 0; i < 3; ++i) {
        CHECK(all->slot(i).size() == 64 * KIB);
        std::memset(all->slot(i).data(), static_cast<int>(i),
                    all->slot(i).size());
    }
    CHECK(all->slot(0).data() != all->slot(2).data());
    CHECK_FALSE(g->lease_scratch(1).has_value());
    all.reset();
    // Partly taken: the combined lease waits for all three, never part.
    auto one = g->lease_scratch(1);
    REQUIRE(one.has_value());
    CHECK_FALSE(g->lease_scratch(3).has_value());
    one.reset();
    CHECK(g->lease_scratch(3).has_value());
}

TEST_CASE("scratch that does not fit the budget is a typed error") {
    auto budget = open_budget(1 * MIB, 1);
    TestOp op;
    auto g = budget->grant("op", &op, ScratchSpec{1 * MIB, 2});
    REQUIRE_FALSE(g.has_value());
    CHECK(common::errorcode_of(g.error()) ==
          common::ErrorCode::MemoryBudgetExceeded);
    CHECK(budget->total() == 0);
    CHECK_FALSE(budget->grant("op", &op, ScratchSpec{1, 65}).has_value());
}

TEST_CASE("a nested plan is refused at once while the downstream is paused") {
    auto budget = open_budget(8 * MIB, 2);
    TestOp down_op, sub_op;
    auto down = make_grant(*budget, &down_op);
    // The downstream holds most of the budget and is paused: no worker of it
    // runs and nothing will free memory until it resumes.
    CHECK(grow(down->worker(0), 7 * MIB));
    QueryBudget& sub = budget->nested();
    CHECK(&sub == budget.get());
    auto inner = make_grant(sub, &sub_op);
    CHECK_FALSE(grow(inner->worker(1), 2 * MIB));
    CHECK(grow(inner->worker(1), 1 * MIB));
    CHECK(budget->total() == 8 * MIB);
    inner->worker(1).shrink(1 * MIB);
    down->worker(0).shrink(7 * MIB);
}

TEST_CASE("cancel turns every later growth into a Cancelled error") {
    auto budget = open_budget(8 * MIB, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    auto open = g->worker(0).try_grow(1 * MIB);
    REQUIRE(open.has_value());
    budget->cancel();
    CHECK(refusal_of(g->worker(0), 1) == Refusal::Cancelled);
    auto s = g->try_grow_shared(1);
    REQUIRE_FALSE(s.has_value());
    CHECK(s.error() == Refusal::Cancelled);
    // A charge open before the cancel still rolls back cleanly.
    open->release();
    CHECK(budget->total() == 0);
}

TEST_CASE("a budget below the working set of its threads is a typed error") {
    auto b = QueryBudget::open(4 * common::QUERY_MIN_WORKER_BYTES - 1, 4);
    REQUIRE_FALSE(b.has_value());
    CHECK(common::errorcode_of(b.error()) ==
          common::ErrorCode::MemoryBudgetExceeded);
    CHECK(QueryBudget::open(4 * common::QUERY_MIN_WORKER_BYTES, 4).has_value());
    CHECK(QueryBudget::open(0, 4).has_value());
}

TEST_CASE("all threads stay eligible under a small budget") {
    const auto threads =
        static_cast<std::uint32_t>(common::hardware_concurrency());
    const std::uint64_t limit = threads * common::QUERY_MIN_WORKER_BYTES * 4;
    auto budget = open_budget(limit, threads);
    TestOp op;
    auto g = make_grant(*budget, &op);
    dstd::Vector<std::uint64_t> got(threads, 0);
    std::atomic<bool> over{false};
    std::atomic<std::uint32_t> ready{0};
    {
        dstd::Vector<dstd::Thread> pool;
        for (std::uint32_t t = 0; t < threads; ++t) {
            pool.emplace_back([&, t] {
                auto& w = g->worker(t);
                ready.fetch_add(1);
                while (ready.load() < threads) std::this_thread::yield();
                for (int round = 0; round < 50; ++round) {
                    std::uint64_t mine = 0;
                    for (;;) {
                        auto r = w.try_grow(4 * KIB);
                        if (!r) break;
                        r->keep();
                        mine += 4 * KIB;
                        if (budget->total() > limit) over.store(true);
                    }
                    got[t] = std::max(got[t], mine);
                    w.shrink(mine);
                    std::this_thread::yield();
                }
            });
        }
    }
    CHECK_FALSE(over.load());
    for (std::uint32_t t = 0; t < threads; ++t) CHECK(got[t] > 0);
    CHECK(budget->total() == 0);
    CHECK(g->active_workers() == 0);
}

TEST_CASE("a zero-byte growth admits nothing and counts nothing") {
    auto budget = open_budget(8 * MIB, 2);
    TestOp op;
    auto g = make_grant(*budget, &op);
    {
        auto r = g->worker(0).try_grow(0);
        REQUIRE(r.has_value());
        CHECK(r->bytes() == 0);
        CHECK(g->active_workers() == 0);
        CHECK(budget->active_operators() == 0);
        auto s = g->try_grow_shared(0);
        REQUIRE(s.has_value());
        CHECK(s->bytes() == 0);
        CHECK(budget->active_operators() == 0);
        s->keep();
    }
    CHECK(g->active_workers() == 0);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
    // A worker that grew zero bytes takes no part of another's share.
    CHECK(grow(g->worker(1), 8 * MIB));
    g->worker(1).shrink(8 * MIB);
}

TEST_CASE("the first shared growth meets the share that counts it") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp a_op, b_op;
    auto a = make_grant(*budget, &a_op);
    auto b = make_grant(*budget, &b_op);
    CHECK(grow(a->worker(0), 16 * MIB));
    CHECK(budget->active_operators() == 1);
    // As the second active operator, b's share is 32 MiB, not 64.
    CHECK_FALSE(grow_shared(*b, 48 * MIB));
    CHECK(budget->active_operators() == 1);
    CHECK(grow_shared(*b, 32 * MIB));
    CHECK(budget->active_operators() == 2);
    CHECK(grow_shared(*b, 0));
    CHECK(budget->active_operators() == 2);
    b->shrink_shared(32 * MIB);
    CHECK(budget->active_operators() == 1);
    a->worker(0).shrink(16 * MIB);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}

TEST_CASE("a pool limit above the budget refuses its room as PoolFailure") {
    // A pool of two room steps stands in for the process budget; the query
    // budget itself has no limit.
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::PoolHandle limited = root.child(
        "limited", memory::PoolKind::Scratch, {2 * common::QUERY_ROOM_STEP});
    REQUIRE(limited);
    {
        memory::detail::Scope scope(*limited);
        auto budget = open_budget(0, 1);
        CHECK(budget->room() == common::QUERY_ROOM_STEP);
        CHECK(limited->reserved() == common::QUERY_ROOM_STEP);
        TestOp op;
        // Scratch counts in the room for as long as the grant lives.
        auto g = make_grant(*budget, &op, ScratchSpec{1 * MIB, 32});
        CHECK(budget->total() == 32 * MIB);
        CHECK(grow(g->worker(0), 80 * MIB));
        CHECK(budget->room() == 2 * common::QUERY_ROOM_STEP);
        CHECK(refusal_of(g->worker(0), 32 * MIB) == Refusal::PoolFailure);
        // The refusal charged nothing and left the old state.
        CHECK(budget->total() == 112 * MIB);
        CHECK(g->worker(0).held() == 80 * MIB);
        // A shrink gives the step past the total back.
        g->worker(0).shrink(80 * MIB);
        CHECK(budget->total() == 32 * MIB);
        CHECK(budget->room() == common::QUERY_ROOM_STEP);
        CHECK(limited->reserved() == common::QUERY_ROOM_STEP);
    }
    CHECK(limited->reserved() == 0);
    // No room for one step: the budget opens with the room its thread needs.
    memory::PoolHandle small =
        root.child("small", memory::PoolKind::Scratch, {8 * MIB});
    REQUIRE(small);
    {
        memory::detail::Scope scope(*small);
        auto budget = open_budget(0, 1);
        CHECK(budget->room() == common::QUERY_MIN_WORKER_BYTES);
        CHECK(small->reserved() == 1 * MIB);
    }
    CHECK(small->reserved() == 0);
    // No room for that either: the budget is refused at open.
    memory::PoolHandle tiny = root.child("tiny", memory::PoolKind::Scratch,
                                         {common::QUERY_MIN_WORKER_BYTES / 2});
    REQUIRE(tiny);
    memory::detail::Scope scope(*tiny);
    auto refused = QueryBudget::open(0, 1);
    REQUIRE_FALSE(refused.has_value());
    CHECK(common::errorcode_of(refused.error()) ==
          common::ErrorCode::MemoryBudgetExceeded);
    CHECK(tiny->reserved() == 0);
}

#if DFTRACER_UTILS_TEST_PROBES
// A hard cap that leaves @p room for reservations beside the backed bytes and
// the admitted ones, all of it open to fallible requests. The old cap after.
struct CapRoom {
    explicit CapRoom(std::size_t room) : old(memory::detail::hard_cap()) {
        memory::detail::set_fallible_reserve_max(0);
        memory::detail::trim(memory::detail::Mode::All);
        memory::detail::set_hard_cap(memory::detail::backed_total() +
                                     memory::detail::admitted_reservations() +
                                     room);
    }
    ~CapRoom() {
        memory::detail::set_hard_cap(old);
        memory::detail::set_fallible_reserve_max(64 * MIB);
    }
    CapRoom(const CapRoom&) = delete;
    CapRoom& operator=(const CapRoom&) = delete;
    std::size_t old;
};

TEST_CASE("a cap with less than a room step left opens a budget that fits") {
    CapRoom cap(8 * MIB);
    auto opened = QueryBudget::open(0, 1);
    REQUIRE(opened.has_value());
    const auto& budget = *opened;
    CHECK(budget->room() == common::QUERY_MIN_WORKER_BYTES);
    TestOp op;
    auto g = make_grant(*budget, &op);
    const bool grew = grow(g->worker(0), 1 * MIB);
    CHECK(grew);
    CHECK(budget->room() == 1 * MIB);
    if (grew) g->worker(0).shrink(1 * MIB);
    CHECK(budget->total() == 0);
}

TEST_CASE("a room step the cap refuses grows by the exact need") {
    auto budget = open_budget(0, 1);
    REQUIRE(budget->room() == common::QUERY_ROOM_STEP);
    auto g = make_grant(*budget, nullptr);
    REQUIRE(grow_shared(*g, common::QUERY_ROOM_STEP));
    bool grew = false;
    {
        CapRoom cap(8 * MIB);
        grew = grow_shared(*g, 1 * MIB);
        CHECK(grew);
        CHECK(budget->room() == common::QUERY_ROOM_STEP + 1 * MIB);
        // Past the cap's room the exact need is refused too.
        auto r = g->try_grow_shared(16 * MIB);
        REQUIRE_FALSE(r.has_value());
        CHECK(r.error() == Refusal::ProcessCap);
        CHECK(budget->room() == common::QUERY_ROOM_STEP + 1 * MIB);
    }
    g->shrink_shared(common::QUERY_ROOM_STEP + (grew ? 1 * MIB : 0));
    CHECK(budget->total() == 0);
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
}

TEST_CASE("fresh process budget under a small cap" * doctest::skip()) {
    fresh_process::announce();
    CapRoom cap(8 * MIB);
    QueryBudget& p = QueryBudget::process();
    REQUIRE(p.room() == 0);
    TestOp op;
    auto g = make_grant(p, &op);
    const bool grew = grow(g->worker(0), 1 * MIB);
    CHECK(grew);
    CHECK(p.room() == 1 * MIB);
    if (grew) g->worker(0).shrink(1 * MIB);
    CHECK(p.total() == 0);
}

TEST_CASE("the process budget's first charge fits a cap below a room step") {
    CHECK(fresh_process::run("fresh process budget under a small cap", 60000)
              .ok());
}
#endif

TEST_CASE("the hard cap refuses a budget's room as ProcessCap") {
    auto budget = open_budget(0, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    const std::size_t old_cap = memory::detail::hard_cap();
    memory::detail::trim(memory::detail::Mode::All);
    memory::detail::set_hard_cap(memory::detail::backed_total() + 1 * MIB);
    // Past the first step: the second step meets the cap.
    auto r = g->worker(0).try_grow(common::QUERY_ROOM_STEP + 1 * MIB);
    memory::detail::set_hard_cap(old_cap);
    REQUIRE_FALSE(r.has_value());
    CHECK(r.error() == Refusal::ProcessCap);
    CHECK(budget->total() == 0);
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
    CHECK(g->active_workers() == 0);
    // With the cap gone the same growth fits.
    CHECK(grow(g->worker(0), common::QUERY_ROOM_STEP + 1 * MIB));
    CHECK(budget->room() == 2 * common::QUERY_ROOM_STEP);
    g->worker(0).shrink(common::QUERY_ROOM_STEP + 1 * MIB);
    CHECK(budget->total() == 0);
}

TEST_CASE("scratch whose size passes the address space is a typed error") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp op;
    auto g =
        budget->grant("op", &op, ScratchSpec{(std::uint64_t{1} << 63) + 32, 2});
    REQUIRE_FALSE(g.has_value());
    CHECK(common::errorcode_of(g.error()) ==
          common::ErrorCode::MemoryBudgetExceeded);
    CHECK(budget->total() == 0);
    CHECK(budget->scratch() == 0);
}

TEST_CASE("a request or a lock of another operator is refused") {
    TestOp a, b;
    auto request_a = a.request_quiesce();
    CHECK_FALSE(b.try_lock_quiescent(request_a).has_value());
    auto lock_a = a.try_lock_quiescent(request_a);
    REQUIRE(lock_a.has_value());
    auto wrong = b.spill(*lock_a, 0);
    REQUIRE_FALSE(wrong.has_value());
    CHECK(common::errorcode_of(wrong.error()) ==
          common::ErrorCode::InvalidArgument);
    CHECK(b.spills() == 0);
    CHECK(a.spill(*lock_a, 0).has_value());
    CHECK(a.spills() == 1);
}

TEST_CASE("the process budget has no limit of its own") {
    QueryBudget& p = QueryBudget::process();
    CHECK(p.limit() == 0);
    CHECK(&p == &QueryBudget::process());
    TestOp op;
    auto g = make_grant(p, &op);
    CHECK(grow(g->worker(0), 1 * MIB));
    g->worker(0).shrink(1 * MIB);
    CHECK(p.total() == 0);
}

TEST_CASE("a quiescent reclaim never overlaps an active reader") {
    TestOp op(256);
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> torn{0};
    std::atomic<std::uint64_t> reads{0};
    {
        dstd::Vector<dstd::Thread> readers;
        for (int t = 0; t < 4; ++t) {
            readers.emplace_back([&] {
                while (!stop.load(std::memory_order_acquire)) {
                    auto guard = op.enter_reading();
                    op.inside.fetch_add(1);
                    if (!op.consistent()) torn.fetch_add(1);
                    reads.fetch_add(1);
                    op.inside.fetch_sub(1);
                }
            });
        }
        for (int k = 0; k < 200; ++k) {
            // Readers run between two spills, so each spill meets them.
            const std::uint64_t seen = reads.load();
            while (reads.load() < seen + 4) std::this_thread::yield();
            auto req = op.request_quiesce();
            for (;;) {
                auto lock = op.try_lock_quiescent(req);
                if (!lock) {
                    std::this_thread::yield();
                    continue;
                }
                CHECK(op.spill(*lock, 0).has_value());
                break;
            }
        }
        stop.store(true, std::memory_order_release);
    }
    CHECK(torn.load() == 0);
    CHECK(op.overlaps() == 0);
    CHECK(op.spills() == 200);
    CHECK(reads.load() > 0);
}

TEST_CASE("a blocked worker gets shared state spilled while others run") {
    TestOp op;
    constexpr int WORKERS = 4;
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> steps{0};
    {
        dstd::Vector<dstd::Thread> pool;
        for (int t = 0; t < WORKERS; ++t) {
            pool.emplace_back([&] {
                while (!stop.load(std::memory_order_acquire)) {
                    {
                        auto guard = op.enter_active();
                        op.inside.fetch_add(1);
                        steps.fetch_add(1);
                        op.inside.fetch_sub(1);
                    }
                    // Local work outside the guard.
                    std::this_thread::yield();
                }
            });
        }
        while (steps.load() < 1000) std::this_thread::yield();
        // The blocked worker holds no guard and asks for the lock.
        std::uint64_t tries = 0;
        {
            auto req = op.request_quiesce();
            for (;;) {
                auto lock = op.try_lock_quiescent(req);
                if (!lock) {
                    ++tries;
                    std::this_thread::yield();
                    REQUIRE(tries < 100000000);
                    continue;
                }
                CHECK(op.spill(*lock, 0).has_value());
                break;
            }
        }
        const std::uint64_t after_lock = steps.load();
        while (steps.load() < after_lock + 1000) std::this_thread::yield();
        stop.store(true, std::memory_order_release);
    }
    CHECK(op.spills() == 1);
    CHECK(op.overlaps() == 0);
}

#if DFTRACER_UTILS_TEST_PROBES
thread_local bool t_entrant = false;
std::atomic<bool> g_entrant_looked{false};
std::atomic<bool> g_lock_taken{false};
std::atomic<bool> g_backed_off{false};

// Bounded, so a schedule that never comes fails the test instead of hanging.
bool spin_until(const std::atomic<bool>& flag) {
    for (std::uint64_t i = 0; i < 200000000; ++i) {
        if (flag.load(std::memory_order_acquire)) return true;
        std::this_thread::yield();
    }
    return false;
}

void hold_entrant(common::GuardProbe point) noexcept {
    if (!t_entrant) return;
    if (point == common::GuardProbe::BackedOff) {
        g_backed_off.store(true, std::memory_order_release);
        return;
    }
    if (point != common::GuardProbe::GateSeenOpen) return;
    g_entrant_looked.store(true, std::memory_order_release);
    static_cast<void>(spin_until(g_lock_taken));
}

TEST_CASE(
    "an entrant that saw the gate open backs off from a lock taken before it "
    "counted in") {
    for (bool reading : {true, false}) {
        CAPTURE(reading);
        TestOp op;
        g_entrant_looked.store(false);
        g_lock_taken.store(false);
        g_backed_off.store(false);
        std::atomic<bool> entered{false};
        common::set_guard_probe(hold_entrant);
        dstd::Thread entrant([&] {
            t_entrant = true;
            auto inside = [&] {
                op.inside.fetch_add(1);
                entered.store(true, std::memory_order_release);
                op.inside.fetch_sub(1);
            };
            if (reading) {
                auto guard = op.enter_reading();
                inside();
            } else {
                auto guard = op.enter_active();
                inside();
            }
            t_entrant = false;
        });
        REQUIRE(spin_until(g_entrant_looked));
        {
            auto req = op.request_quiesce();
            auto lock = op.try_lock_quiescent(req);
            REQUIRE(lock.has_value());
            g_lock_taken.store(true, std::memory_order_release);
            // Right: the entrant counts in, sees the lock and backs off.
            // Wrong: it walks in while the lock is held.
            std::atomic<bool> either{false};
            for (std::uint64_t i = 0; i < 200000000 && !either.load(); ++i) {
                if (g_backed_off.load() || entered.load()) either.store(true);
                std::this_thread::yield();
            }
            CHECK(g_backed_off.load());
            CHECK_FALSE(entered.load());
            CHECK(op.spill(*lock, 0).has_value());
            CHECK(op.overlaps() == 0);
        }
        entrant.join();
        CHECK(entered.load());
        common::set_guard_probe(nullptr);
    }
}

std::atomic<int> g_closed_seen{0};

void count_closed(common::GuardProbe point) noexcept {
    if (t_entrant && point == common::GuardProbe::GateSeenClosed)
        g_closed_seen.fetch_add(1, std::memory_order_acq_rel);
}

// Takes a request, waits until the entrant found the gate closed, then fails
// before it spills. The request is dropped as the function returns; @p gone
// is set just before that.
dstd::Result<void> spill_then_fail(common::Spillable& op,
                                   std::atomic<bool>& requested,
                                   std::atomic<bool>& gone) {
    auto req = op.request_quiesce();
    requested.store(true, std::memory_order_release);
    while (g_closed_seen.load(std::memory_order_acquire) == 0)
        std::this_thread::yield();
    gone.store(true, std::memory_order_release);
    return common::make_error<"the spill failed">(common::ErrorCode::Io);
}

TEST_CASE(
    "a quiesce request ended by an error or a cancel never stalls others") {
    TestOp op;
    common::set_guard_probe(count_closed);
    for (bool by_cancel : {false, true}) {
        CAPTURE(by_cancel);
        g_closed_seen.store(0);
        std::atomic<bool> requested{false};
        std::atomic<bool> entered{false};
        std::atomic<bool> entered_early{false};
        std::atomic<bool> request_gone{false};
        dstd::Thread waiter([&] {
            while (!requested.load(std::memory_order_acquire))
                std::this_thread::yield();
            t_entrant = true;
            auto guard = op.enter_active();
            t_entrant = false;
            if (!request_gone.load(std::memory_order_acquire))
                entered_early.store(true);
            entered.store(true, std::memory_order_release);
        });
        if (by_cancel) {
            auto budget = open_budget(8 * MIB, 1);
            auto g = make_grant(*budget, &op);
            auto req = op.request_quiesce();
            requested.store(true, std::memory_order_release);
            while (g_closed_seen.load(std::memory_order_acquire) == 0)
                std::this_thread::yield();
            budget->cancel();
            auto r = g->worker(0).try_grow(1);
            CHECK_FALSE(r.has_value());
            request_gone.store(true, std::memory_order_release);
            // The cancelled task unwinds here and drops its request.
        } else {
            auto failed = spill_then_fail(op, requested, request_gone);
            CHECK_FALSE(failed.has_value());
        }
        waiter.join();
        CHECK(g_closed_seen.load() >= 1);
        CHECK(entered.load());
        CHECK_FALSE(entered_early.load());
    }
    common::set_guard_probe(nullptr);
}

TEST_CASE("a failed lock try does not wake the waiters of an open request") {
    TestOp op;
    common::set_guard_probe(count_closed);
    g_closed_seen.store(0);
    std::atomic<bool> reader_in{false};
    std::atomic<bool> reader_out{false};
    std::atomic<bool> go{false};
    std::atomic<bool> entered{false};
    dstd::Thread reader([&] {
        auto guard = op.enter_reading();
        reader_in.store(true, std::memory_order_release);
        while (!reader_out.load(std::memory_order_acquire))
            std::this_thread::yield();
    });
    REQUIRE(spin_until(reader_in));
    dstd::Thread entrant([&] {
        while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
        t_entrant = true;
        auto guard = op.enter_active();
        t_entrant = false;
        entered.store(true, std::memory_order_release);
    });
    {
        auto req = op.request_quiesce();
        go.store(true, std::memory_order_release);
        while (g_closed_seen.load(std::memory_order_acquire) == 0)
            std::this_thread::yield();
        // The reader is inside, so each try fails; none may wake the entrant.
        for (int i = 0; i < 1000; ++i) {
            CHECK_FALSE(op.try_lock_quiescent(req).has_value());
            std::this_thread::yield();
        }
        CHECK(g_closed_seen.load() == 1);
        CHECK_FALSE(entered.load());
        reader_out.store(true, std::memory_order_release);
        reader.join();
        {
            auto lock = op.try_lock_quiescent(req);
            REQUIRE(lock.has_value());
            CHECK(op.spill(*lock, 0).has_value());
        }
        CHECK_FALSE(entered.load());
    }
    entrant.join();
    CHECK(entered.load());
    common::set_guard_probe(nullptr);
}

Charge* g_rollback = nullptr;
thread_local bool t_admitting = false;

// Rolls back another worker's reservation while an admission holds a read of
// the budget total.
void rollback_during_admission(common::GuardProbe point) noexcept {
    if (point != common::GuardProbe::BudgetRead || !t_admitting ||
        g_rollback == nullptr)
        return;
    g_rollback->release();
    g_rollback = nullptr;
}

TEST_CASE("a rollback during an admission never under-counts") {
    auto budget = open_budget(8 * MIB, 2);
    auto g = make_grant(*budget, nullptr);
    auto open = g->worker(0).try_grow(3 * MIB);
    REQUIRE(open.has_value());
    g_rollback = &*open;
    common::set_guard_probe(rollback_during_admission);
    t_admitting = true;
    // 3 + 4 fits 8 when the admission checks; the rollback changes the total
    // before its swap, so the swap fails and the retry reads the new total.
    auto r = g->worker(1).try_grow(4 * MIB);
    t_admitting = false;
    common::set_guard_probe(nullptr);
    CHECK(g_rollback == nullptr);
    REQUIRE(r.has_value());
    CHECK(budget->total() == 4 * MIB);
    CHECK(g->held() == budget->total());
    r->keep();
    g->worker(1).shrink(4 * MIB);
    CHECK(budget->total() == 0);
    CHECK(g->held() == 0);
}

Grant* g_trim_grant = nullptr;
std::atomic<bool> g_trim_paused{false};
thread_local bool t_trimming = false;

// While a trim holds its read of the total, another thread admits 256 MiB
// against the room the trim is about to cut.
void grow_during_trim(common::GuardProbe point) noexcept {
    if (point != common::GuardProbe::TrimRead || !t_trimming) return;
    t_trimming = false;
    g_trim_paused.store(true, std::memory_order_release);
    dstd::Thread other([] {
        auto r = g_trim_grant->try_grow_shared(256 * MIB);
        if (r) r->keep();
    });
    other.join();
}

std::atomic<int> g_shared_writes{0};
thread_local bool t_counting = false;
// At the first budget read of the counted growth, another thread grows
// g_limit_racer by g_limit_race_bytes.
thread_local bool t_race = false;
Grant* g_limit_racer = nullptr;
std::uint64_t g_limit_race_bytes = 0;

void count_shared_writes(common::GuardProbe point) noexcept {
    if (point == common::GuardProbe::SharedWrite && t_counting)
        g_shared_writes.fetch_add(1, std::memory_order_relaxed);
    if (point == common::GuardProbe::BudgetRead && t_race) {
        t_race = false;
        dstd::Thread other([] {
            auto r = g_limit_racer->try_grow_shared(g_limit_race_bytes);
            if (r) r->keep();
        });
        other.join();
    }
}

// The shared counter writes, rollbacks included, of the growth @p grow makes
// on this thread, which it keeps.
template <class Growth>
int shared_writes_of(Growth grow) {
    g_shared_writes.store(0);
    common::set_guard_probe(count_shared_writes);
    t_counting = true;
    auto r = grow();
    t_counting = false;
    t_race = false;
    common::set_guard_probe(nullptr);
    REQUIRE(r.has_value());
    r->keep();
    return g_shared_writes.load();
}

TEST_CASE("a growth past its first writes at most three shared counters") {
    auto budget = open_budget(0, 2);
    TestOp op;
    auto spill = make_grant(*budget, &op);
    auto fixed = make_grant(*budget, nullptr);
    // The first growths count the users and make the room.
    REQUIRE(grow(spill->worker(0), 1));
    REQUIRE(grow(fixed->worker(0), 1));
    REQUIRE(grow_shared(*spill, 1));
    Grant::Worker& w = spill->worker(0);
    Grant::Worker& u = fixed->worker(0);
    CHECK(shared_writes_of([&] { return w.try_grow(1); }) == 0);
    // The grant's held bytes and the budget total.
    CHECK(shared_writes_of(
              [&] { return w.try_grow(2 * common::WORKER_STEP); }) == 2);
    // Also the unspillable bytes.
    CHECK(shared_writes_of(
              [&] { return u.try_grow(2 * common::WORKER_STEP); }) == 3);
    // The operator's shared bytes, the grant's held bytes and the total.
    CHECK(shared_writes_of([&] { return spill->try_grow_shared(KIB); }) == 3);
    // The grant's held bytes, the total and the unspillable bytes.
    CHECK(shared_writes_of([&] { return fixed->try_grow_shared(KIB); }) == 3);
    CHECK(budget->room() >= budget->total());
}

TEST_CASE("a growth whose size wraps an unlimited total is refused") {
    auto budget = open_budget(0, 1);
    auto g = make_grant(*budget, nullptr);
    REQUIRE(grow_shared(*g, 1));
    REQUIRE(grow(g->worker(0), 1));
    const std::uint64_t total = budget->total();
    const std::uint64_t room = budget->room();
    const std::uint64_t held = g->held();
    constexpr std::uint64_t ALL = std::numeric_limits<std::uint64_t>::max();
    auto shared = g->try_grow_shared(ALL);
    REQUIRE_FALSE(shared.has_value());
    CHECK(shared.error() == Refusal::QueryLimit);
    auto worker = g->worker(0).try_grow(ALL);
    REQUIRE_FALSE(worker.has_value());
    CHECK(worker.error() == Refusal::QueryLimit);
    // The refusals leave the charge and the room as they were.
    CHECK(budget->total() == total);
    CHECK(g->held() == held);
    CHECK(budget->unspillable() == total);
    CHECK(budget->room() == room);
    CHECK(budget->room() >= budget->total());
    g->shrink_shared(1);
    g->worker(0).shrink(1);
    CHECK(budget->total() == 0);
}

TEST_CASE("a refill the query limit refuses writes only its exact draw") {
    constexpr std::uint64_t LIMIT = 8 * MIB;
    auto budget = open_budget(LIMIT, 2);
    auto fixed = make_grant(*budget, nullptr);
    Grant::Worker& u = fixed->worker(0);
    REQUIRE(grow(u, 1));
    const std::uint64_t cache = u.cached();
    // 32 KiB stay under the limit: a whole step does not fit, the exact
    // need does.
    REQUIRE(grow_shared(*fixed, LIMIT - budget->total() - 32 * KIB));
    REQUIRE(budget->room() >= LIMIT);
    // The worker draws its exact need, not a step it reads cannot fit: the
    // grant's held bytes, the total and the unspillable bytes.
    CHECK(shared_writes_of([&] { return u.try_grow(cache + 1); }) == 3);
    CHECK(budget->total() == LIMIT - 32 * KIB + 1);
    CHECK(u.cached() == 0);
    CHECK(shared_writes_of([&] { return u.try_grow(KIB); }) == 3);
    CHECK(budget->total() == LIMIT - 31 * KIB + 1);
    CHECK(fixed->held() == budget->total());
}

TEST_CASE("a refill that loses the last room to a race counts its rollback") {
    constexpr std::uint64_t LIMIT = 8 * MIB;
    auto budget = open_budget(LIMIT, 2);
    auto fixed = make_grant(*budget, nullptr);
    auto other = make_grant(*budget, nullptr);
    Grant::Worker& u = fixed->worker(0);
    REQUIRE(grow(u, 1));
    const std::uint64_t cache = u.cached();
    REQUIRE(grow_shared(*other, LIMIT - budget->total() - 128 * KIB));
    REQUIRE(budget->room() >= LIMIT);
    // The step fits when the worker reads the total; a racing growth then
    // leaves 32 KiB. The step's held bytes go back and the exact need fits:
    // three writes and two for the step and its rollback.
    g_limit_racer = other.get();
    g_limit_race_bytes = 96 * KIB;
    t_race = true;
    CHECK(shared_writes_of([&] { return u.try_grow(cache + 1); }) == 5);
    CHECK(budget->total() == LIMIT - 32 * KIB + 1);
    CHECK(fixed->held() + other->held() == budget->total());
}

TEST_CASE("a refill whose step needs more room draws its exact need") {
    // A pool of one room step stands in for a process budget the room fills;
    // the query budget itself has no limit.
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::PoolHandle limited = root.child(
        "one_room", memory::PoolKind::Scratch, {common::QUERY_ROOM_STEP});
    REQUIRE(limited);
    memory::detail::Scope scope(*limited);
    auto budget = open_budget(0, 2);
    REQUIRE(budget->room() == common::QUERY_ROOM_STEP);
    auto fixed = make_grant(*budget, nullptr);
    Grant::Worker& u = fixed->worker(0);
    REQUIRE(grow(u, 1));
    const std::uint64_t cache = u.cached();
    // 32 KiB stay in the room: a whole step needs more room, which the pool
    // refuses, and the exact need fits.
    REQUIRE(grow_shared(*fixed, budget->room() - budget->total() - 32 * KIB));
    // The grant's held bytes, the total and the unspillable bytes, with no
    // step to take back.
    CHECK(shared_writes_of([&] { return u.try_grow(cache + 1); }) == 3);
    CHECK(budget->total() == common::QUERY_ROOM_STEP - 32 * KIB + 1);
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
    CHECK(u.cached() == 0);
    CHECK(fixed->held() == budget->total());
}

TEST_CASE("a shared growth whose size wraps the held bytes writes nothing") {
    auto budget = open_budget(0, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    REQUIRE(grow_shared(*g, 1));
    REQUIRE(budget->active_operators() == 1);
    const std::uint64_t total = budget->total();
    auto wrapped =
        g->try_grow_shared(std::numeric_limits<std::uint64_t>::max());
    REQUIRE_FALSE(wrapped.has_value());
    CHECK(wrapped.error() == Refusal::QueryLimit);
    // The refusal joined nothing: the held bytes, the total and the operator
    // count are as they were.
    CHECK(budget->total() == total);
    CHECK(g->held() == total);
    CHECK(budget->active_operators() == 1);
    REQUIRE(grow_shared(*g, 16));
    CHECK(budget->total() == total + 16);
    CHECK(budget->active_operators() == 1);
    g->shrink_shared(1);
    CHECK(budget->active_operators() == 1);
    g->shrink_shared(16);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}

// The first shared growth on the thread marked t_publisher stops before it
// publishes its bytes, and a join on the thread marked t_joiner stops after
// its swap, each until it is let go.
thread_local bool t_publisher = false;
thread_local bool t_joiner = false;
std::atomic<bool> g_publish_held{false};
std::atomic<bool> g_publish_go{false};
std::atomic<bool> g_join_held{false};
std::atomic<bool> g_join_go{false};

void hold_shared_order(common::GuardProbe point) noexcept {
    if (point == common::GuardProbe::SharedPublish && t_publisher) {
        t_publisher = false;
        g_publish_held.store(true, std::memory_order_release);
        static_cast<void>(spin_until(g_publish_go));
    } else if (point == common::GuardProbe::SharedWrite && t_joiner) {
        t_joiner = false;
        g_join_held.store(true, std::memory_order_release);
        static_cast<void>(spin_until(g_join_go));
    }
}

TEST_CASE(
    "a late shared publication that would wrap the held bytes is refused") {
    constexpr std::uint64_t ALL = std::numeric_limits<std::uint64_t>::max();
    auto budget = open_budget(0, 1);
    TestOp op;
    auto g = make_grant(*budget, &op);
    g_publish_held.store(false);
    g_publish_go.store(false);
    g_join_held.store(false);
    g_join_go.store(false);
    common::set_guard_probe(hold_shared_order);
    dstd::Optional<dstd::Expected<Charge, Refusal>> a;
    dstd::Optional<dstd::Expected<Charge, Refusal>> c;
    // A charges its byte and stops before it publishes it.
    dstd::Thread ta([&] {
        t_publisher = true;
        a.emplace(g->try_grow_shared(1));
        t_publisher = false;
    });
    REQUIRE(spin_until(g_publish_held));
    // B finds no bytes held, publishes first and keeps its user.
    auto b = g->try_grow_shared(1);
    REQUIRE(b.has_value());
    // C joins B's byte with a size that fills the count, and stops there.
    dstd::Thread tc([&] {
        t_joiner = true;
        c.emplace(g->try_grow_shared(ALL - 1));
        t_joiner = false;
    });
    REQUIRE(spin_until(g_join_held));
    g_publish_go.store(true, std::memory_order_release);
    ta.join();
    // D comes while C holds the full count.
    auto d = g->try_grow_shared(16);
    g_join_go.store(true, std::memory_order_release);
    tc.join();
    common::set_guard_probe(nullptr);
    REQUIRE(a.has_value());
    REQUIRE(c.has_value());
    CHECK_FALSE(a->has_value());
    if (!a->has_value()) CHECK(a->error() == Refusal::QueryLimit);
    CHECK_FALSE(c->has_value());
    CHECK_FALSE(d.has_value());
    if (a->has_value()) (*a)->release();
    b->release();
    if (d.has_value()) d->release();
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
    CHECK(g->held() == 0);
    // The held count is back at zero: a new growth counts the operator again.
    REQUIRE(grow_shared(*g, 1));
    CHECK(budget->active_operators() == 1);
    g->shrink_shared(1);
    CHECK(budget->active_operators() == 0);
}

// The shared counter writes, rollbacks included, of a growth @p grow makes on
// this thread, which must refuse.
template <class Growth>
int refused_writes_of(Growth grow) {
    g_shared_writes.store(0);
    common::set_guard_probe(count_shared_writes);
    t_counting = true;
    auto r = grow();
    t_counting = false;
    common::set_guard_probe(nullptr);
    REQUIRE_FALSE(r.has_value());
    return g_shared_writes.load();
}

TEST_CASE("a worker's first growth also writes the counters that register it") {
    auto budget = open_budget(0, 2);
    TestOp op;
    auto spill = make_grant(*budget, &op);
    auto fixed = make_grant(*budget, nullptr);
    // The worker count, the user count, the grant's held bytes, the total and
    // the unspillable bytes.
    CHECK(shared_writes_of([&] { return fixed->worker(0).try_grow(1); }) == 5);
    // The worker count, the user claim, the operator count, the published
    // user, the grant's held bytes and the total.
    CHECK(shared_writes_of([&] { return spill->worker(0).try_grow(1); }) == 6);
    CHECK(budget->active_operators() == 1);
}

TEST_CASE("a refill whose draws both need room the pool refuses writes each") {
    // A pool of one room step stands in for a process budget the room fills;
    // the query budget itself has no limit.
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::PoolHandle limited = root.child(
        "full_room", memory::PoolKind::Scratch, {common::QUERY_ROOM_STEP});
    REQUIRE(limited);
    memory::detail::Scope scope(*limited);
    auto budget = open_budget(0, 2);
    auto fixed = make_grant(*budget, nullptr);
    Grant::Worker& u = fixed->worker(0);
    REQUIRE(grow(u, 1));
    const std::uint64_t cache = u.cached();
    REQUIRE(grow_shared(*fixed, budget->room() - budget->total()));
    REQUIRE(budget->total() == common::QUERY_ROOM_STEP);
    // The step and then the exact need each write the grant's held bytes and
    // the total and take both back: the pool has no room for either.
    CHECK(refused_writes_of([&] { return u.try_grow(cache + 1); }) == 8);
    CHECK(refusal_of(u, cache + 1) == Refusal::PoolFailure);
    CHECK(budget->total() == common::QUERY_ROOM_STEP);
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
    CHECK(fixed->held() == budget->total());
}

TEST_CASE("a refill whose step the cap refuses and whose need fits writes 7") {
    auto budget = open_budget(0, 2);
    auto fixed = make_grant(*budget, nullptr);
    Grant::Worker& u = fixed->worker(0);
    REQUIRE(grow(u, 1));
    const std::uint64_t cache = u.cached();
    const std::uint64_t filled = budget->room() - budget->total();
    REQUIRE(grow_shared(*fixed, filled));
    REQUIRE(budget->total() == budget->room());
    const std::uint64_t room = budget->room();
    {
        CapRoom cap(KIB);
        // One thread, no race: the step writes the grant's held bytes and
        // the total and takes both back, as the cap has room for neither its
        // step nor its exact room; the 1-byte need then fits its exact room
        // and writes the held bytes, the total and the unspillable bytes.
        CHECK(shared_writes_of([&] { return u.try_grow(cache + 1); }) == 7);
        CHECK(budget->room() == room + 1);
    }
    u.shrink(u.held());
    fixed->shrink_shared(filled);
    CHECK(budget->total() == 0);
    CHECK(fixed->held() == 0);
}

// The thread marked t_room_hold stops once its charge finds the room too
// small, until g_room_go.
thread_local bool t_room_hold = false;
std::atomic<bool> g_room_paused{false};
std::atomic<bool> g_room_go{false};

void hold_at_room_read(common::GuardProbe point) noexcept {
    if (point != common::GuardProbe::RoomRead || !t_room_hold) return;
    t_room_hold = false;
    g_room_paused.store(true, std::memory_order_release);
    static_cast<void>(spin_until(g_room_go));
}

TEST_CASE("a room growth asks the live need after other grants released") {
    // A pool of one room step stands in for a process budget the room fills;
    // the query budget itself has no limit.
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::PoolHandle limited = root.child(
        "live_need", memory::PoolKind::Scratch, {common::QUERY_ROOM_STEP});
    REQUIRE(limited);
    memory::detail::Scope scope(*limited);
    auto budget = open_budget(0, 2);
    REQUIRE(budget->room() == common::QUERY_ROOM_STEP);
    auto fill = make_grant(*budget, nullptr);
    auto late = make_grant(*budget, nullptr);
    REQUIRE(grow_shared(*fill, common::QUERY_ROOM_STEP));
    g_room_paused.store(false);
    g_room_go.store(false);
    common::set_guard_probe(hold_at_room_read);
    bool grew = false;
    // The late charge passes the room by 1 MiB and stops; the fill releases
    // its whole room step, so the query needs 1 MiB and holds 64 MiB.
    dstd::Thread charger([&] {
        t_room_hold = true;
        grew = grow_shared(*late, 1 * MIB);
        t_room_hold = false;
    });
    CHECK(spin_until(g_room_paused));
    fill->shrink_shared(common::QUERY_ROOM_STEP);
    g_room_go.store(true, std::memory_order_release);
    charger.join();
    common::set_guard_probe(nullptr);
    CHECK(grew);
    CHECK(budget->total() == (grew ? 1 * MIB : 0));
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
    CHECK(limited->reserved() == common::QUERY_ROOM_STEP);
    if (grew) late->shrink_shared(1 * MIB);
    CHECK(budget->total() == 0);
    CHECK(late->held() == 0);
}

// The thread marked t_room_hold stops once its room growth finds no room for
// its target, until the query total is g_room_total.
common::QueryBudget* g_room_budget = nullptr;
std::atomic<std::uint64_t> g_room_total{0};

void release_at_room_refused(common::GuardProbe point) noexcept {
    if (point != common::GuardProbe::RoomRefused || !t_room_hold) return;
    t_room_hold = false;
    g_room_paused.store(true, std::memory_order_release);
    for (std::uint64_t i = 0; i < 200000000; ++i) {
        if (g_room_budget->total() == g_room_total.load()) return;
        std::this_thread::yield();
    }
}

// A charge of @p late bytes on a full room of one step, in a pool of
// @p limit, while another grant releases @p released bytes after the growth
// found no room. Returns whether the charge was admitted.
bool charge_across_release(std::uint64_t limit, std::uint64_t late_bytes,
                           std::uint64_t released) {
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::PoolHandle limited =
        root.child("refused_room", memory::PoolKind::Scratch, {limit});
    REQUIRE(limited);
    memory::detail::Scope scope(*limited);
    auto budget = open_budget(0, 2);
    REQUIRE(budget->room() == common::QUERY_ROOM_STEP);
    auto fill = make_grant(*budget, nullptr);
    auto late = make_grant(*budget, nullptr);
    REQUIRE(grow_shared(*fill, common::QUERY_ROOM_STEP));
    g_room_budget = budget.get();
    g_room_total.store(common::QUERY_ROOM_STEP - released + late_bytes);
    g_room_paused.store(false);
    common::set_guard_probe(release_at_room_refused);
    bool grew = false;
    dstd::Thread charger([&] {
        t_room_hold = true;
        grew = grow_shared(*late, late_bytes);
        t_room_hold = false;
    });
    CHECK(spin_until(g_room_paused));
    // The release runs on its own thread: a room trim it starts waits for
    // the room lock the stopped growth holds.
    dstd::Thread releaser([&] { fill->shrink_shared(released); });
    charger.join();
    releaser.join();
    common::set_guard_probe(nullptr);
    g_room_budget = nullptr;
    const std::uint64_t total = common::QUERY_ROOM_STEP - released;
    CHECK(budget->total() == (grew ? total + late_bytes : total));
    CHECK(budget->room() >= budget->total());
    // The room's pool is charged its rounded room, within the limit.
    CHECK(limited->reserved() >= budget->room());
    CHECK(limited->reserved() <= limit);
    if (grew) late->shrink_shared(late_bytes);
    if (released < common::QUERY_ROOM_STEP)
        fill->shrink_shared(common::QUERY_ROOM_STEP - released);
    CHECK(budget->total() == 0);
    CHECK(late->held() == 0);
    return grew;
}

TEST_CASE("a live room growth refused before a release takes the room left") {
    // The fill's whole step goes, so the late 1 MiB fits the room it holds.
    CHECK(charge_across_release(common::QUERY_ROOM_STEP, 1 * MIB,
                                common::QUERY_ROOM_STEP));
}

TEST_CASE("a live room growth refused before a release grows to the total") {
    // The room pool rounds to 8 MiB steps past one room step: a need of
    // 73 MiB passes the 72 MiB limit. 2 MiB go, so the room grows to the
    // 71 MiB total, short of the need that failed.
    CHECK(charge_across_release(common::QUERY_ROOM_STEP + 8 * MIB, 9 * MIB,
                                2 * MIB));
}

TEST_CASE("a trim never leaves the room below an admission that raced it") {
    auto budget = open_budget(0, 2);
    auto g = make_grant(*budget, nullptr);
    REQUIRE(grow_shared(*g, 256 * MIB));
    CHECK(budget->room() == 256 * MIB);
    g_trim_grant = g.get();
    g_trim_paused.store(false);
    common::set_guard_probe(grow_during_trim);
    t_trimming = true;
    // The total drops to zero, so the trim's first read wants one step.
    g->shrink_shared(256 * MIB);
    t_trimming = false;
    common::set_guard_probe(nullptr);
    CHECK(g_trim_paused.load());
    CHECK(budget->total() == 256 * MIB);
    CHECK(budget->room() >= budget->total());
    g->shrink_shared(256 * MIB);
    CHECK(budget->total() == 0);
    CHECK(budget->room() == common::QUERY_ROOM_STEP);
}

// Private state per worker; shared state only under the quiescent lock.
class SpillOp final : public common::Spillable {
   public:
    SpillOp(Grant*& grant, std::uint64_t shared)
        : grant_(grant), shared_(shared) {}
    std::uint64_t spillable_bytes() const override { return 0; }
    dstd::Result<std::uint64_t> spill_worker(std::uint32_t w,
                                             std::uint64_t) override {
        const std::uint64_t mine = local_[w];
        grant_->worker(w).shrink(mine);
        local_[w] = 0;
        worker_spills.fetch_add(1);
        return mine;
    }
    void add_local(std::uint32_t w, std::uint64_t bytes) { local_[w] += bytes; }
    std::atomic<int> worker_spills{0};
    std::atomic<int> shared_spills{0};
    std::atomic<int> inside{0};
    std::atomic<int> overlaps{0};

   protected:
    dstd::Result<std::uint64_t> spill_shared(const common::QuiescentLock&,
                                             std::uint64_t) override {
        if (inside.load() != 0) overlaps.fetch_add(1);
        const std::uint64_t freed = shared_;
        grant_->shrink_shared(freed);
        shared_ = 0;
        shared_spills.fetch_add(1);
        return freed;
    }

   private:
    Grant*& grant_;
    std::uint64_t shared_;
    std::uint64_t local_[4] = {0, 0, 0, 0};
};

TEST_CASE(
    "a denied worker spills its own state, then asks for a shared spill "
    "without its guard") {
    constexpr std::uint32_t WORKERS = 4;
    auto budget = open_budget(16 * MIB, WORKERS);
    Grant* grant = nullptr;
    SpillOp op(grant, 10 * MIB);
    auto g = make_grant(*budget, &op);
    grant = g.get();
    CHECK(grow_shared(*g, 10 * MIB));
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> steps{0};
    bool grew = false;
    {
        dstd::Vector<dstd::Thread> others;
        for (std::uint32_t t = 1; t < WORKERS; ++t) {
            others.emplace_back([&] {
                while (!stop.load(std::memory_order_acquire)) {
                    {
                        auto guard = op.enter_active();
                        op.inside.fetch_add(1);
                        steps.fetch_add(1);
                        op.inside.fetch_sub(1);
                    }
                    std::this_thread::yield();
                }
            });
        }
        while (steps.load() < 100) std::this_thread::yield();
        auto& w = g->worker(0);
        {
            auto guard = op.enter_active();
            CHECK(grow(w, 4 * MIB));
            op.add_local(0, 4 * MIB);
            // 10 shared + 4 private + 4 more passes 16.
            CHECK_FALSE(grow(w, 4 * MIB));
            CHECK(op.spill_worker(0, 4 * MIB).has_value());
            // 10 shared + 7 passes 16: the worker needs a shared spill.
            CHECK_FALSE(grow(w, 7 * MIB));
        }
        // No guard held from here: request, lock, spill, enter again.
        {
            auto req = op.request_quiesce();
            for (;;) {
                auto lock = op.try_lock_quiescent(req);
                if (!lock) {
                    std::this_thread::yield();
                    continue;
                }
                CHECK(op.spill(*lock, 0).has_value());
                break;
            }
        }
        {
            auto guard = op.enter_active();
            grew = grow(w, 7 * MIB);
        }
        const std::uint64_t after = steps.load();
        while (steps.load() < after + 100) std::this_thread::yield();
        stop.store(true, std::memory_order_release);
    }
    CHECK(grew);
    CHECK(op.worker_spills.load() == 1);
    CHECK(op.shared_spills.load() == 1);
    CHECK(op.overlaps.load() == 0);
    g->worker(0).shrink(7 * MIB);
    CHECK(budget->total() == 0);
}

Grant* g_racer = nullptr;
std::uint64_t g_race_bytes = 0;
thread_local bool t_first = false;
std::atomic<bool> g_racer_waits{false};
std::atomic<bool> g_racer_done{false};
dstd::Optional<dstd::Expected<Charge, Refusal>> g_raced;
dstd::Optional<dstd::Thread> g_race_thread;

// A growth of the same operator on another thread starts while the first user
// has counted the operator and has not published itself. The first user goes
// on once that growth waits for it or has ended.
void race_first_user(common::GuardProbe point) noexcept {
    if (point == common::GuardProbe::FirstUserWait && !t_first) {
        g_racer_waits.store(true, std::memory_order_release);
        return;
    }
    if (point != common::GuardProbe::FirstUserCounted || !t_first ||
        g_racer == nullptr)
        return;
    Grant* racer = g_racer;
    g_racer = nullptr;
    g_race_thread.emplace([racer] {
        g_raced.emplace(racer->try_grow_shared(g_race_bytes));
        g_racer_done.store(true, std::memory_order_release);
    });
    while (!g_racer_waits.load(std::memory_order_acquire) &&
           !g_racer_done.load(std::memory_order_acquire))
        std::this_thread::yield();
}

// Grows @p b's shared state by 8 MiB while another growth of @p b asks for
// @p race_bytes during its first user's publication.
bool race_first_growth(Grant& b, std::uint64_t race_bytes) {
    g_racer = &b;
    g_race_bytes = race_bytes;
    g_racer_waits.store(false);
    g_racer_done.store(false);
    common::set_guard_probe(race_first_user);
    t_first = true;
    const bool first = grow_shared(b, 8 * MIB);
    t_first = false;
    REQUIRE(g_race_thread.has_value());
    g_race_thread->join();
    g_race_thread.reset();
    common::set_guard_probe(nullptr);
    CHECK(g_racer == nullptr);
    return first;
}

TEST_CASE("a growth that races the first user meets the share that counts it") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp a_op, b_op;
    auto a = make_grant(*budget, &a_op);
    auto b = make_grant(*budget, &b_op);
    CHECK(grow(a->worker(0), 16 * MIB));
    CHECK(budget->active_operators() == 1);
    const bool first = race_first_growth(*b, 48 * MIB);
    REQUIRE(g_raced.has_value());
    // Two operators are active, so b's share is 32 MiB, not 64.
    REQUIRE_FALSE(g_raced->has_value());
    CHECK(g_raced->error() == Refusal::Share);
    g_raced.reset();
    CHECK(first);
    CHECK(budget->active_operators() == 2);
    if (first) b->shrink_shared(8 * MIB);
    a->worker(0).shrink(16 * MIB);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}

TEST_CASE("a growth that races the first user counts its operator once") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp a_op, b_op;
    auto a = make_grant(*budget, &a_op);
    auto b = make_grant(*budget, &b_op);
    CHECK(grow(a->worker(0), 16 * MIB));
    // 22 MiB fits the two-operator share of 32 MiB beside the first 8 MiB,
    // and not a three-operator share of 21 MiB.
    const bool first = race_first_growth(*b, 22 * MIB);
    REQUIRE(g_raced.has_value());
    CHECK(g_raced->has_value());
    CHECK(first);
    CHECK(budget->active_operators() == 2);
    g_raced.reset();
    if (first) b->shrink_shared(8 * MIB);
    a->worker(0).shrink(16 * MIB);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}

// The last user of the racer's grant has uncounted the operator and has not
// published zero users when another growth of that grant starts. The last
// user goes on once that growth waits for it or has ended.
void race_last_user(common::GuardProbe point) noexcept {
    if (point == common::GuardProbe::FirstUserWait && !t_first) {
        g_racer_waits.store(true, std::memory_order_release);
        return;
    }
    if (point != common::GuardProbe::LastUserUncounted || !t_first ||
        g_racer == nullptr)
        return;
    Grant* racer = g_racer;
    g_racer = nullptr;
    g_race_thread.emplace([racer] {
        g_raced.emplace(racer->try_grow_shared(g_race_bytes));
        g_racer_done.store(true, std::memory_order_release);
    });
    while (!g_racer_waits.load(std::memory_order_acquire) &&
           !g_racer_done.load(std::memory_order_acquire))
        std::this_thread::yield();
}

TEST_CASE("a growth that races the last user counts its operator once") {
    auto budget = open_budget(64 * MIB, 1);
    TestOp a_op, b_op;
    auto a = make_grant(*budget, &a_op);
    auto b = make_grant(*budget, &b_op);
    CHECK(grow(a->worker(0), 16 * MIB));
    REQUIRE(grow_shared(*b, 8 * MIB));
    CHECK(budget->active_operators() == 2);
    g_racer = b.get();
    // 24 MiB fits the two-operator share of 32 MiB, and not a three-operator
    // share of 21 MiB.
    g_race_bytes = 24 * MIB;
    g_racer_waits.store(false);
    g_racer_done.store(false);
    common::set_guard_probe(race_last_user);
    t_first = true;
    b->shrink_shared(8 * MIB);
    t_first = false;
    REQUIRE(g_race_thread.has_value());
    g_race_thread->join();
    g_race_thread.reset();
    common::set_guard_probe(nullptr);
    CHECK(g_racer == nullptr);
    REQUIRE(g_raced.has_value());
    CHECK(g_raced->has_value());
    CHECK(budget->active_operators() == 2);
    g_raced.reset();
    a->worker(0).shrink(16 * MIB);
    CHECK(budget->active_operators() == 0);
    CHECK(budget->total() == 0);
}
#endif

}  // namespace
