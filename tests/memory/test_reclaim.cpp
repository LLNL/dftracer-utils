// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

struct Holder : Reclaimer {
    explicit Holder(std::size_t initial) : bytes(initial) {}
    std::size_t reclaimable() const override { return bytes; }
    std::size_t reclaim(std::size_t target) override {
        std::size_t given = target < bytes ? target : bytes;
        bytes -= given;
        return given;
    }
    std::size_t bytes;
};

struct Budget {
    explicit Budget(std::size_t bytes, std::size_t spill_headroom = 0) {
        Config c;
        c.budget = bytes;
        c.spill_headroom = spill_headroom;
        configure(c);
    }
    ~Budget() { configure(Config{}); }
};

Pool& root() { return Manager::get().root(); }

/// A budget of 64 MiB, a child of the root with the limit @p limit (zero for
/// none) and a holder of @p reclaimable bytes attached to it.
struct Attached {
    explicit Attached(std::size_t reclaimable, std::size_t limit = 0)
        : a(root().child("a", PoolKind::Scratch, Limits{limit})),
          holder(reclaimable),
          slot(PoolAccess::attach(*a, holder)) {}

    /// Reserves @p first bytes in the pool, then @p second more, which must
    /// wait for the holder.
    void crowd(std::size_t first, std::size_t second) {
        held = PoolAccess::reserve(*a, first);
        over = PoolAccess::reserve(*a, second);
        CHECK(over.status() == Status::Pending);
    }

    Budget budget{64 * MIB};
    PoolHandle a;
    Holder holder;
    ReclaimSlot slot;
    Reservation held;
    Reservation over;
};

/// A budget of 64 MiB, children "a" and "b" of the root and a holder attached
/// to each.
struct TwoHolders {
    TwoHolders(std::size_t first_bytes, std::size_t second_bytes)
        : first(first_bytes),
          second(second_bytes),
          s_first(PoolAccess::attach(*a, first)),
          s_second(PoolAccess::attach(*b, second)) {}

    Budget budget{64 * MIB};
    PoolHandle a = root().child("a");
    PoolHandle b = root().child("b");
    Holder first;
    Holder second;
    ReclaimSlot s_first;
    ReclaimSlot s_second;
};

}  // namespace

TEST_CASE("over budget posts to the largest reclaimable slot first") {
    Budget budget(64 * MIB);
    PoolHandle a = root().child("a");
    PoolHandle b = root().child("b");
    PoolHandle c = root().child("c");
    Holder small(10 * MIB), medium(30 * MIB), large(50 * MIB);
    ReclaimSlot s_small = PoolAccess::attach(*a, small);
    ReclaimSlot s_medium = PoolAccess::attach(*a, medium);
    ReclaimSlot s_large = PoolAccess::attach(*b, large);

    Reservation held = PoolAccess::reserve(*b, 40 * MIB);
    REQUIRE(held);
    Reservation over = PoolAccess::reserve(*c, 40 * MIB);
    CHECK(!over);
    CHECK(over.status() == Status::Pending);
    CHECK(s_large.take_request() == 16 * MIB);
    CHECK(s_medium.take_request() == 0);
    CHECK(s_small.take_request() == 0);
}

TEST_CASE("slots under the same child of the root come first") {
    TwoHolders two(30 * MIB, 50 * MIB);
    PoolHandle inner = two.a->child("inner");

    Reservation held = PoolAccess::reserve(*two.b, 40 * MIB);
    REQUIRE(held);
    Reservation over = PoolAccess::reserve(*inner, 40 * MIB);
    CHECK(over.status() == Status::Pending);
    CHECK(two.s_first.take_request() == 16 * MIB);
    CHECK(two.s_second.take_request() == 0);
}

TEST_CASE("a shortfall larger than one slot spills over to the next") {
    TwoHolders two(10 * MIB, 30 * MIB);

    Reservation held = PoolAccess::reserve(*two.b, 60 * MIB);
    REQUIRE(held);
    Reservation over = PoolAccess::reserve(*two.a, 20 * MIB);
    CHECK(over.status() == Status::Pending);
    CHECK(two.s_first.take_request() == 10 * MIB);
    CHECK(two.s_second.take_request() == 6 * MIB);
}

TEST_CASE("a grow counts what its own slot gives and asks it for nothing") {
    TwoHolders two(10 * MIB, 30 * MIB);
    Reservation held = PoolAccess::reserve(*two.b, 60 * MIB);
    REQUIRE(held);
    Reservation mine = PoolAccess::reserve(*two.a, 0);

    SUBCASE("the rest is asked of the others") {
        CHECK(PoolAccess::grow(mine, 20 * MIB, two.s_first) == Status::Pending);
        CHECK(two.s_second.take_request() == 6 * MIB);
    }
    SUBCASE("less what was asked of it before") {
        CHECK(PoolAccess::reserve(*two.a, 8 * MIB).status() == Status::Pending);
        CHECK(PoolAccess::grow(mine, 20 * MIB, two.s_first) == Status::Pending);
        CHECK(two.s_second.take_request() == 10 * MIB);
        CHECK(two.s_first.take_request() == 4 * MIB);
    }
    SUBCASE("none is asked when its own covers all") {
        CHECK(PoolAccess::grow(mine, 12 * MIB, two.s_first) == Status::Pending);
        CHECK(two.s_second.take_request() == 0);
    }
    CHECK(two.s_first.take_request() == 0);
}

TEST_CASE("a request is taken once") {
    Attached attached(30 * MIB);
    attached.crowd(40 * MIB, 40 * MIB);
    REQUIRE(attached.held);
    CHECK(attached.slot.take_request() == 16 * MIB);
    CHECK(attached.slot.take_request() == 0);
}

TEST_CASE("the first reclaimable value is read at attach") {
    Attached attached(30 * MIB);
    attached.crowd(40 * MIB, 40 * MIB);
    CHECK(attached.slot.take_request() == 16 * MIB);

    attached.slot.set_reclaimable(0);
    Reservation again = PoolAccess::reserve(*attached.a, 40 * MIB);
    CHECK(again.status() == Status::OverBudget);
    CHECK(attached.slot.take_request() == 0);
}

TEST_CASE("a pending request is not asked for twice") {
    Attached attached(16 * MIB);
    attached.crowd(40 * MIB, 40 * MIB);
    Reservation second = PoolAccess::reserve(*attached.a, 40 * MIB);
    CHECK(second.status() == Status::OverBudget);
    CHECK(attached.slot.take_request() == 16 * MIB);
}

TEST_CASE("a reclaiming pool reserves within the headroom") {
    Budget budget(64 * MIB, 32 * MIB);
    PoolHandle busy = root().child("busy");
    PoolHandle spill = root().child("spill");
    Holder other(50 * MIB), own(50 * MIB);
    ReclaimSlot s_other = PoolAccess::attach(*busy, other);
    ReclaimSlot s_own = PoolAccess::attach(*spill, own);

    Reservation held = PoolAccess::reserve(*busy, 64 * MIB);
    REQUIRE(held);
    CHECK(PoolAccess::reserve(*spill, MIB).status() == Status::Pending);
    s_other.take_request();
    s_own.take_request();

    ReclaimGuard guard = s_own.begin_reclaim();
    Reservation within = PoolAccess::reserve(*spill, 20 * MIB);
    CHECK(within);
    Reservation past = PoolAccess::reserve(*spill, 20 * MIB);
    CHECK(!past);
    CHECK(past.status() == Status::OverBudget);
    CHECK(s_other.take_request() == 0);
    CHECK(s_own.take_request() == 0);
}

TEST_CASE("the headroom ends with the guard") {
    Budget budget(64 * MIB, 32 * MIB);
    PoolHandle busy = root().child("busy");
    PoolHandle spill = root().child("spill");
    Holder own(50 * MIB);
    ReclaimSlot slot = PoolAccess::attach(*spill, own);
    Reservation held = PoolAccess::reserve(*busy, 64 * MIB);
    REQUIRE(held);
    {
        ReclaimGuard guard = slot.begin_reclaim();
        Reservation within = PoolAccess::reserve(*spill, 8 * MIB);
        CHECK(within);
    }
    Reservation after = PoolAccess::reserve(*spill, 8 * MIB);
    CHECK(after.status() == Status::Pending);
}

TEST_CASE("nothing reclaimable gives over budget") {
    Budget budget(64 * MIB);
    PoolHandle a = root().child("a");
    PoolHandle b = root().child("b");
    Reservation held = PoolAccess::reserve(*a, 40 * MIB);
    REQUIRE(held);
    CHECK(PoolAccess::reserve(*b, 40 * MIB).status() == Status::OverBudget);

    Holder empty(0);
    ReclaimSlot slot = PoolAccess::attach(*b, empty);
    CHECK(PoolAccess::reserve(*b, 40 * MIB).status() == Status::OverBudget);
    CHECK(slot.take_request() == 0);
}

TEST_CASE("a detached slot is never posted to") {
    Budget budget(64 * MIB);
    PoolHandle a = root().child("a");
    PoolHandle b = root().child("b");
    Holder gone(50 * MIB);
    {
        ReclaimSlot slot = PoolAccess::attach(*a, gone);
        REQUIRE(slot);
    }
    Reservation held = PoolAccess::reserve(*a, 40 * MIB);
    REQUIRE(held);
    CHECK(PoolAccess::reserve(*b, 40 * MIB).status() == Status::OverBudget);

    Holder next(0);
    ReclaimSlot reused = PoolAccess::attach(*b, next);
    CHECK(reused.take_request() == 0);
}

TEST_CASE("a request larger than the budget posts nothing") {
    Attached attached(50 * MIB);
    Reservation r = PoolAccess::reserve(*attached.a, 65 * MIB);
    CHECK(!r);
    CHECK(r.status() == Status::OverBudget);
    CHECK(attached.slot.take_request() == 0);
}

TEST_CASE("a request larger than a pool limit posts nothing") {
    Attached attached(50 * MIB, 8 * MIB);
    Reservation r = PoolAccess::reserve(*attached.a, 9 * MIB);
    CHECK(r.status() == Status::OverBudget);
    CHECK(attached.slot.take_request() == 0);
}

TEST_CASE("a pool at its limit asks the holders") {
    Attached attached(6 * MIB, 8 * MIB);
    attached.crowd(6 * MIB, 4 * MIB);
    REQUIRE(attached.held);
    CHECK(attached.slot.take_request() == 2 * MIB);
}

TEST_CASE("the reclaimer table fills and frees") {
    PoolHandle a = root().child("a");
    Holder holder(MIB);
    std::vector<ReclaimSlot> slots;
    for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
        slots.push_back(PoolAccess::attach(*a, holder));
        REQUIRE(slots.back());
    }
    ReclaimSlot none = PoolAccess::attach(*a, holder);
    CHECK(!none);
    CHECK(none.status() == Status::SlotTableFull);
    CHECK(none.take_request() == 0);
    slots.pop_back();
    ReclaimSlot again = PoolAccess::attach(*a, holder);
    CHECK(again);
}
