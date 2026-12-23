// SPDX-License-Identifier: MIT
// The hard cap counts the memory of an io_uring ring of our own and of a
// provided buffer ring, by whole pages, from the map until the release.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>
#include <runtime/kernel_version.h>

#ifdef DFTRACER_UTILS_HAVE_IO_URING

#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/io/io_uring_register.h>
#include <dftracer/utils/runtime/io/io_uring_wrapper.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>

using namespace dftracer::utils;
using dftu_runtime_test::kernel_at_least;
using namespace dftracer::utils::runtime::io::uring;
using memory::detail::backed_total;

namespace {

constexpr unsigned RING_ENTRIES = 8;
constexpr std::size_t MIB = 1024 * 1024;

std::size_t page_bytes() {
    return static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
}

// A hard cap with the whole cap open to fallible requests, as a mapped ring
// is one; the cap goes back to none after.
class CapSettings {
   public:
    explicit CapSettings(std::size_t hard_cap) {
        memory::detail::set_fallible_reserve_max(0);
        memory::Config c;
        c.hard_cap = hard_cap;
        memory::configure(c);
    }
    ~CapSettings() {
        memory::Config c;
        c.hard_cap = memory::NO_HARD_CAP;
        memory::configure(c);
        memory::detail::set_fallible_reserve_max(64 * MIB);
    }
    CapSettings(const CapSettings&) = delete;
    CapSettings& operator=(const CapSettings&) = delete;
};

bool has_io_uring() {
    Ring base;
    if (base.init(RING_ENTRIES)) return true;
    MESSAGE("skipped: no io_uring");
    return false;
}

RingOptions own_memory() {
    RingOptions options;
    options.flags = IORING_SETUP_NO_MMAP;
    return options;
}

// The two regions of a small ring of our own each fit one page.
constexpr std::size_t OWN_PAGES = 2;

}  // namespace

TEST_CASE("ring charge: a ring of our own is charged until it is destroyed") {
    if (!has_io_uring()) return;
    const std::size_t before = backed_total();
    Ring ring;
    if (!ring.init(RING_ENTRIES, own_memory())) {
        CHECK(backed_total() == before);
        if (kernel_at_least(6, 5)) FAIL_CHECK("a 6.5 kernel refused NO_MMAP");
        return;
    }
    CHECK(backed_total() == before + OWN_PAGES * page_bytes());
    ring.destroy();
    CHECK(backed_total() == before);
    // A second destroy gives nothing back twice.
    ring.destroy();
    CHECK(backed_total() == before);
}

TEST_CASE("ring charge: a refused region gives back the regions before it") {
    if (!has_io_uring()) return;
    const std::size_t before = backed_total();
    for (std::size_t room = 0; room < OWN_PAGES; ++room) {
        CAPTURE(room);
        // A cap of 0 is the default cap, so no room at all is one byte.
        CapSettings settings(
            std::max<std::size_t>(before + room * page_bytes(), 1));
        Ring ring;
        CHECK_FALSE(ring.init(RING_ENTRIES, own_memory()));
        CHECK(backed_total() == before);
    }
}

TEST_CASE("ring charge: a ring the kernel refuses gives back its regions") {
    if (!has_io_uring()) return;
    const std::size_t before = backed_total();
    Ring ring;
    RingOptions options = own_memory();
    // A flag no kernel knows, so the setup call fails after the map.
    options.flags |= 1U << 31;
    CHECK_FALSE(ring.init(RING_ENTRIES, options));
    CHECK(backed_total() == before);
}

TEST_CASE("ring charge: a provided buffer ring is charged by the page") {
    if (!has_io_uring()) return;
    Ring ring;
    REQUIRE(ring.init(RING_ENTRIES));
    const std::size_t before = backed_total();
    {
        BufRing buf_ring;
        const int setup = buf_ring.setup(ring, 4, 1);
        if (setup == -EINVAL || setup == -ENOSYS || setup == -EOPNOTSUPP) {
            CHECK(backed_total() == before);
            if (kernel_at_least(5, 19) &&
                (!kernel_at_least(6, 8) || kernel_at_least(6, 9))) {
                FAIL_CHECK("a 5.19 kernel refused a provided buffer ring");
            }
            return;
        }
        REQUIRE(setup == 0);
        // Four entries are 64 bytes, and the ring maps a whole page.
        CHECK(backed_total() == before + page_bytes());
        buf_ring.release();
        CHECK(backed_total() == before);
        buf_ring.release();
        CHECK(backed_total() == before);
    }
    CHECK(backed_total() == before);
}

TEST_CASE("ring charge: a refused buffer ring gives back its page") {
    if (!has_io_uring()) return;
    Ring ring;
    REQUIRE(ring.init(RING_ENTRIES));
    const std::size_t before = backed_total();
    {
        // Room for less than the page.
        CapSettings settings(before + page_bytes() - 1);
        BufRing buf_ring;
        CHECK(buf_ring.setup(ring, 4, 1) == -ENOMEM);
        CHECK(backed_total() == before);
    }
    BufRing first;
    const int setup = first.setup(ring, 4, 2);
    if (setup != 0) {
        CHECK(backed_total() == before);
        return;
    }
    // A second ring for the same group fails in the kernel after the map.
    BufRing second;
    CHECK(second.setup(ring, 4, 2) < 0);
    CHECK(backed_total() == before + page_bytes());
    first.release();
    CHECK(backed_total() == before);
}

#else

TEST_CASE("ring charge: this platform has no io_uring") {}

#endif
