// SPDX-License-Identifier: MIT
// A client built against an older pool.h: tests/memory/old_abi holds a copy
// of the header that released clients were built against, and the build puts
// that folder first on the include path. Every Reservation member this client
// calls out of line runs the current library, so the library must keep the
// layout and never read or write the bytes the old layout leaves as padding.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>
#include <utility>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

template <typename T, typename = void>
struct HasUnlanded : std::false_type {};
template <typename T>
struct HasUnlanded<T,
                   std::void_t<decltype(std::declval<const T&>().unlanded())>>
    : std::true_type {};

static_assert(!HasUnlanded<Reservation>::value,
              "this test must compile against the old pool.h");
static_assert(sizeof(Reservation) == 3 * sizeof(void*));

constexpr std::size_t KIB = std::size_t{1} << 10;
constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr unsigned char GARBAGE = 0xA5;
constexpr std::uint32_t TAG = 0x5A5A5A5Au;

// A derived member that an old client may place in the base's tail padding.
struct Tagged : Reservation {
    std::uint32_t tag = TAG;
};

#if !defined(_MSC_VER)
// The Itanium C++ ABI reuses the tail padding of a non-POD base, so the tag
// lives inside sizeof(Reservation).
static_assert(sizeof(Tagged) == sizeof(Reservation));
#endif

template <typename T>
struct Garbage {
    Garbage() { std::memset(bytes, GARBAGE, sizeof(bytes)); }
    T* make() { return ::new (static_cast<void*>(bytes)) T; }
    T* make(T&& from) {
        return ::new (static_cast<void*>(bytes)) T(std::move(from));
    }

    alignas(T) unsigned char bytes[sizeof(T)];
};

struct OldPool {
    OldPool() : handle(root_pool().child("old_abi_client")) { REQUIRE(handle); }
    Pool& get() { return *handle; }

    PoolHandle handle;
};

}  // namespace

TEST_CASE("an empty old reservation over garbage destroys cleanly") {
    OldPool pool;
    const std::size_t pending = pool.get().reserved();
    const std::size_t backed = backed_total();

    Garbage<Reservation> a;
    Reservation* r = a.make();
    CHECK_FALSE(*r);
    CHECK(r->bytes() == 0);
    r->~Reservation();

    Garbage<Reservation> b;
    Garbage<Reservation> c;
    Reservation* from = b.make();
    Reservation* to = c.make(std::move(*from));
    *from = std::move(*to);
    to->~Reservation();
    from->~Reservation();

    CHECK(pool.get().reserved() == pending);
    CHECK(backed_total() == backed);
}

TEST_CASE("an old reservation over garbage moves and keeps the counters") {
    OldPool pool;
    const std::size_t pending = pool.get().reserved();
    const std::size_t backed = backed_total();

    Garbage<Reservation> a;
    Reservation* r = a.make();
    *r = pool.get().try_reserve(MIB);
    REQUIRE(*r);
    const std::size_t held = r->bytes();
    CHECK(held >= MIB);
    CHECK(pool.get().reserved() == pending + held);
    // A reservation backs nothing.
    CHECK(backed_total() == backed);

    Garbage<Reservation> b;
    Reservation* moved = b.make(std::move(*r));
    CHECK_FALSE(*r);
    CHECK(moved->bytes() == held);
    CHECK(pool.get().reserved() == pending + held);

    // Assign a nonempty reservation over another nonempty one.
    Garbage<Reservation> c;
    Reservation* other = c.make();
    *other = pool.get().try_reserve(MIB);
    REQUIRE(*other);
    const std::size_t other_held = other->bytes();
    CHECK(pool.get().reserved() == pending + held + other_held);
    *other = std::move(*moved);
    CHECK(other->bytes() == held);
    CHECK(pool.get().reserved() == pending + held);

    r->~Reservation();
    moved->~Reservation();
    CHECK(pool.get().reserved() == pending + held);
    other->~Reservation();
    CHECK(pool.get().reserved() == pending);
    CHECK(backed_total() == backed);
}

TEST_CASE("a derived member in the old padding survives the library") {
    OldPool pool;
    const std::size_t pending = pool.get().reserved();
    const std::size_t backed = backed_total();

    Garbage<Tagged> a;
    Tagged* t = a.make();
    CHECK(t->tag == TAG);
    static_cast<Reservation&>(*t) = pool.get().try_reserve(MIB);
    REQUIRE(*t);
    CHECK(t->tag == TAG);
    const std::size_t held = t->bytes();
    CHECK(pool.get().reserved() == pending + held);

    // The client writes its member after the library filled the base.
    t->tag = ~TAG;

    Garbage<Tagged> b;
    Tagged* u = b.make();
    static_cast<Reservation&>(*u) = std::move(static_cast<Reservation&>(*t));
    CHECK(u->tag == TAG);
    CHECK(t->tag == ~TAG);
    CHECK(u->bytes() == held);
    CHECK(pool.get().reserved() == pending + held);

    u->tag = ~TAG;
    u->release();
    CHECK(u->tag == ~TAG);
    CHECK(pool.get().reserved() == pending);

    t->~Tagged();
    u->~Tagged();
    CHECK(pool.get().reserved() == pending);
    CHECK(backed_total() == backed);
}

TEST_CASE("an old client's reservation and blocks count once") {
    OldPool pool;
    const std::size_t reserved = pool.get().reserved();

    Garbage<Tagged> a;
    Tagged* t = a.make();
    static_cast<Reservation&>(*t) = pool.get().try_reserve(MIB);
    REQUIRE(*t);
    const std::size_t held = t->bytes();
    CHECK(pool.get().reserved() == reserved + held);

    // A block in the pool counts in its live bytes and in the backed bytes,
    // and never in the reservation.
    const std::size_t live = pool.get().live();
    PoolAllocator<unsigned char> alloc(pool.get());
    unsigned char* block = alloc.allocate(256 * KIB);
    REQUIRE(block != nullptr);
    std::memset(block, 1, 256 * KIB);
    CHECK(pool.get().live() >= live + 256 * KIB);
    CHECK(pool.get().reserved() == reserved + held);
    CHECK(t->bytes() == held);

    t->tag = ~TAG;
    t->release();
    CHECK(t->tag == ~TAG);
    CHECK_FALSE(*t);
    CHECK(pool.get().reserved() == reserved);
    alloc.deallocate(block, 256 * KIB);
    CHECK(pool.get().live() == live);
    t->~Tagged();
}
