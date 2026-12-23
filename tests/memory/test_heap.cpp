// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <random>
#include <set>
#include <thread>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;
using memory_test::run_in_child;

namespace {

// A check here needs idle pages still backed after a free, so the delay must
// outlast any pause of a loaded machine. Read once, before the first
// allocation.
const int DECAY_SET = ::setenv(constants::DECAY_MS_ENV, "1000", 0);

constexpr std::size_t KIB = 1024;
constexpr std::size_t MIB = 1024 * KIB;
// Past LARGE_MAX, so it is mapped alone and unmapped when freed.
constexpr std::size_t HUGE_RUN = LARGE_MAX + 36 * MIB;

std::size_t live() { return page_stats().live; }
std::size_t reserved() { return page_stats().reserved; }

std::size_t expected_class_size(std::size_t idx) {
    if (idx < 4) return (idx + 1) * 16;
    std::size_t octave = 64;
    std::size_t left = idx - 4;
    while (left >= 4) {
        octave *= 2;
        left -= 4;
    }
    return octave + (left + 1) * octave / 4;
}

std::size_t round_up(std::size_t n, std::size_t to) {
    return (n + to - 1) / to * to;
}

// Eight classes per doubling: a size in (2^k, 2^(k+1)] rounds up to a
// multiple of 2^k / 8.
std::size_t large_run(std::size_t size) {
    if (size <= MIB) return MIB;
    std::size_t k = MIB;
    while (2 * k < size) k *= 2;
    return round_up(size, k / 8);
}

std::size_t huge_bytes(std::size_t size) {
    return round_up(size + detail::HEAP_PAGE_SIZE, detail::HEAP_PAGE_SIZE);
}

void touch(void* p, std::size_t size) {
    if (size == 0) return;
    auto* b = static_cast<unsigned char*>(p);
    if (size <= MIB) {
        std::memset(b, 0xab, size);
    } else {
        b[0] = 0xab;
        b[size - 1] = 0xab;
    }
    CHECK(b[0] == 0xab);
    CHECK(b[size - 1] == 0xab);
}

bool aborted(int status) {
    return WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT;
}

bool exited_cleanly(int status) {
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

}  // namespace

TEST_CASE("live and reserved counters are exact in a fresh process") {
    // Exact reserved counts need no idle page purged, and a loaded machine can
    // pause longer than the file's decay time, so the child gets a day.
    ::setenv(constants::DECAY_MS_ENV, "86400000", 1);
    fresh_process::Result result = fresh_process::run("counters scenario");
    ::setenv(constants::DECAY_MS_ENV, "1000", 1);
    CHECK(result.ok());
}

TEST_CASE("counters scenario" * doctest::skip()) {
    fresh_process::announce();
    std::vector<PageStats> seen;
    std::thread worker([&seen] {
        auto snap = [&seen] { seen.push_back(page_stats()); };
        snap();
        void* a = detail::page_allocate(100, 16);
        snap();
        void* b = detail::page_allocate(100, 16);
        snap();
        void* m = detail::page_allocate(100000, 16);
        snap();
        void* l = detail::page_allocate(2 * MIB, 16);
        snap();
        void* h = detail::page_allocate(HUGE_RUN, 16);
        snap();
        detail::page_deallocate(h, HUGE_RUN);
        snap();
        detail::page_deallocate(m, 100000);
        snap();
        detail::page_deallocate(l, 2 * MIB);
        snap();
        detail::page_deallocate(a, 100);
        detail::page_deallocate(b);
        snap();
        std::vector<void*> runs;
        for (int i = 0; i < 4; ++i)
            runs.push_back(detail::page_allocate(MIB, 16));
        snap();
        for (void* p : runs) detail::page_deallocate(p, MIB);
        snap();
    });
    worker.join();

    REQUIRE(seen.size() == 12);
    auto expect = [&](std::size_t i, std::size_t l, std::size_t r) {
        CAPTURE(i);
        CHECK(seen[i].live - seen[0].live == l);
        CHECK(seen[i].reserved - seen[0].reserved == r);
    };
    const std::size_t page = HEAP_PAGE_SIZE;
    const std::size_t big = huge_bytes(HUGE_RUN);
    const std::size_t run = 2 * MIB;
    const std::size_t mapped = run + page;
    // Reserved counts backed pages: the heap page, a span header and the
    // class page, then the two pages of the medium block.
    const std::size_t first = 3 * page;
    const std::size_t small = 224 + 2 * page;
    const std::size_t held = first + 2 * page + mapped;
    // Four runs of 16 pages reuse the two freed medium pages, and the last
    // needs a second span header.
    const std::size_t runs = (4 * 16 - 2 + 1) * page;
    // Every growth here stays within the retention goal, so none purges.
    expect(1, 112, first);
    expect(2, 224, first);
    expect(3, small, first + 2 * page);
    expect(4, small + run, held);
    expect(5, small + run + HUGE_RUN, held + big);
    expect(6, small + run, held);
    expect(7, 224 + run, held);
    expect(8, 224, held);
    expect(9, 0, held);
    expect(10, 4 * MIB, held + runs);
    expect(11, 0, held + runs);
}

TEST_CASE("the class table has four classes per power of two") {
    REQUIRE(page_class_count() == 40);
    std::size_t worst_waste = 0;
    for (std::size_t i = 0; i < page_class_count(); ++i) {
        CAPTURE(i);
        std::size_t size = page_class_size(i);
        CHECK(size == expected_class_size(i));
        CHECK(size % 16 == 0);
        if (i > 0) CHECK(size > page_class_size(i - 1));
        std::size_t per_page = HEAP_PAGE_SIZE / size;
        CHECK(per_page >= 2);
        worst_waste = std::max(worst_waste, HEAP_PAGE_SIZE - per_page * size);
    }
    CHECK(page_class_size(0) == 16);
    CHECK(page_class_size(page_class_count() - 1) == SMALL_MAX);
    CHECK(worst_waste * 4 <= HEAP_PAGE_SIZE);
}

TEST_CASE("every small class boundary lands in its class") {
    std::size_t base = live();
    for (std::size_t i = 0; i < page_class_count(); ++i) {
        CAPTURE(i);
        std::size_t size = page_class_size(i);

        void* exact = page_allocate(size, 16);
        CHECK(live() - base == size);
        page_deallocate(exact, size);

        void* over = page_allocate(size + 1, 16);
        std::size_t over_block = i + 1 < page_class_count()
                                     ? page_class_size(i + 1)
                                     : HEAP_PAGE_SIZE;
        CHECK(live() - base == over_block);
        page_deallocate(over, size + 1);
        CHECK(live() == base);
    }
    for (std::size_t size : {std::size_t{0}, std::size_t{1}, std::size_t{16}}) {
        void* p = page_allocate(size, 16);
        CHECK(live() - base == 16);
        page_deallocate(p, size);
    }
}

TEST_CASE("the tier boundaries pick small, medium, large and huge") {
    std::size_t base_live = live();

    void* small = page_allocate(SMALL_MAX, 16);
    CHECK(live() - base_live == SMALL_MAX);
    page_deallocate(small, SMALL_MAX);

    void* medium = page_allocate(SMALL_MAX + 1, 16);
    CHECK(live() - base_live == HEAP_PAGE_SIZE);
    page_deallocate(medium, SMALL_MAX + 1);

    void* medium_top = page_allocate(MEDIUM_MAX, 16);
    CHECK(live() - base_live == MEDIUM_MAX);
    page_deallocate(medium_top, MEDIUM_MAX);

    // A freed run is cached, and still counted below LARGE_PURGE_SIZE. Trim
    // purges it and keeps only its header page. Trimming first makes the
    // bytes exact.
    for (std::size_t size : {MEDIUM_MAX + 1, LARGE_MAX}) {
        CAPTURE(size);
        std::size_t run = large_run(size);
        page_trim(Mode::All);
        std::size_t before = reserved();
        void* large = page_allocate(size, 16);
        std::size_t allocated = reserved();
        CHECK(live() - base_live == run);
        CHECK(allocated - before >= run);
        page_deallocate(large, size);
        CHECK(reserved() ==
              (run >= LARGE_PURGE_SIZE ? allocated - run : allocated));
        page_trim(Mode::All);
        CHECK(allocated - reserved() == run);
        CHECK(reserved() - before <= HEAP_PAGE_SIZE);
    }
    CHECK(large_run(MEDIUM_MAX + 1) == MIB + 128 * KIB);
    CHECK(large_run(LARGE_MAX) == LARGE_MAX);

    std::size_t before_huge = reserved();
    void* huge = page_allocate(LARGE_MAX + 1, 16);
    CHECK(live() - base_live == huge_bytes(LARGE_MAX + 1) - HEAP_PAGE_SIZE);
    CHECK(reserved() - before_huge == huge_bytes(LARGE_MAX + 1));
    page_deallocate(huge, LARGE_MAX + 1);

    CHECK(live() == base_live);
}

TEST_CASE("every alignment from 1 to 2 MiB at every size") {
    const std::vector<std::size_t> sizes = {0,
                                            1,
                                            15,
                                            16,
                                            17,
                                            64,
                                            65,
                                            100,
                                            4 * KIB,
                                            SMALL_MAX,
                                            SMALL_MAX + 1,
                                            64 * KIB,
                                            MEDIUM_MAX,
                                            MEDIUM_MAX + 1,
                                            5 * MIB,
                                            LARGE_MAX,
                                            LARGE_MAX + 1};
    std::size_t base = live();
    for (std::size_t align = 1; align <= MAX_ALIGN; align *= 2) {
        for (std::size_t size : sizes) {
            CAPTURE(align);
            CAPTURE(size);
            void* p = page_allocate(size, align);
            REQUIRE(p != nullptr);
            CHECK(reinterpret_cast<std::uintptr_t>(p) % align == 0);
            touch(p, size);
            if (size % 2 == 0) {
                page_deallocate(p, size);
            } else {
                page_deallocate(p);
            }
            CHECK(live() == base);
        }
    }
}

TEST_CASE("a small class is aligned to its size up to 64 bytes") {
    std::vector<void*> blocks;
    for (std::size_t align : {16, 32, 64}) {
        for (int i = 0; i < 200; ++i) {
            void* p = page_allocate(100, align);
            CHECK(reinterpret_cast<std::uintptr_t>(p) % align == 0);
            blocks.push_back(p);
        }
    }
    for (void* p : blocks) page_deallocate(p, 100);
}

TEST_CASE("a freed block is reused") {
    for (std::size_t size : {std::size_t{24}, std::size_t{4000}, SMALL_MAX,
                             std::size_t{200 * KIB}, MEDIUM_MAX}) {
        CAPTURE(size);
        void* a = page_allocate(size, 16);
        page_deallocate(a, size);
        void* b = page_allocate(size, 16);
        CHECK(a == b);
        page_deallocate(b, size);
    }
}

TEST_CASE("live blocks never overlap and survive mixed frees") {
    std::mt19937_64 rng(42);
    std::size_t base = live();
    struct Block {
        unsigned char* p;
        std::size_t size;
        unsigned char tag;
    };
    std::vector<Block> blocks;
    for (int i = 0; i < 4000; ++i) {
        std::size_t size = 1 + rng() % (rng() % 8 == 0 ? 300 * KIB : 3000);
        auto tag = static_cast<unsigned char>(i);
        auto* p = static_cast<unsigned char*>(page_allocate(size, 16));
        std::memset(p, tag, size);
        blocks.push_back({p, size, tag});
    }
    std::shuffle(blocks.begin(), blocks.end(), rng);
    for (std::size_t i = 0; i < blocks.size(); ++i) {
        const Block& b = blocks[i];
        bool intact = true;
        for (std::size_t k = 0; k < b.size; ++k) intact &= b.p[k] == b.tag;
        CHECK(intact);
        page_deallocate(b.p, b.size);
        if (i % 3 == 0) {
            auto* q = static_cast<unsigned char*>(page_allocate(64, 16));
            std::memset(q, 0x5a, 64);
            page_deallocate(q, 64);
        }
    }
    CHECK(live() == base);
}

TEST_CASE("an emptied page serves another class") {
    std::size_t base = live();
    std::vector<void*> a;
    for (int i = 0; i < 1000; ++i) a.push_back(page_allocate(48, 16));
    for (void* p : a) page_deallocate(p, 48);
    std::vector<void*> b;
    for (int i = 0; i < 500; ++i) b.push_back(page_allocate(2000, 16));
    std::set<void*> distinct(b.begin(), b.end());
    CHECK(distinct.size() == b.size());
    for (void* p : b) page_deallocate(p, 2000);
    CHECK(live() == base);
}

TEST_CASE("a huge block grows and keeps its contents") {
    std::size_t base_live = live();
    std::size_t base_reserved = reserved();
    std::size_t old_size = HUGE_RUN;
    std::size_t new_size = 2 * HUGE_RUN;
    auto* p = static_cast<unsigned char*>(page_allocate(old_size, 64));
    for (std::size_t i = 0; i < old_size; i += 1 * MIB) p[i] = 0x11;
    p[old_size - 1] = 0x22;

    p = static_cast<unsigned char*>(page_grow_huge(p, new_size, 64));
    CHECK(reinterpret_cast<std::uintptr_t>(p) % 64 == 0);
    bool intact = p[old_size - 1] == 0x22;
    for (std::size_t i = 0; i < old_size; i += 1 * MIB) intact &= p[i] == 0x11;
    CHECK(intact);
    p[new_size - 1] = 0x33;
    CHECK(live() - base_live == huge_bytes(new_size) - HEAP_PAGE_SIZE);
    CHECK(reserved() - base_reserved == huge_bytes(new_size));

    page_deallocate(p, new_size);
    CHECK(live() == base_live);
    CHECK(reserved() == base_reserved);
}

TEST_CASE("a sized free with the wrong size aborts in a checked build") {
    struct Case {
        std::size_t size;
        std::size_t wrong;
    };
    static Case current;
    const std::vector<Case> cases = {{100, 5000},
                                     {5000, 100},
                                     {40 * KIB, 200 * KIB},
                                     {2 * MIB, 3 * MIB},
                                     {100 * MIB, 101 * MIB}};
    for (const Case& c : cases) {
        CAPTURE(c.size);
        CAPTURE(c.wrong);
        current = c;
        int status = run_in_child([] {
            void* p = page_allocate(current.size, 16);
            page_deallocate(p, current.wrong);
        });
        if (page_checks_enabled()) {
            CHECK(aborted(status));
        } else {
            CHECK(exited_cleanly(status));
        }
    }
}

TEST_CASE("a sized free with the right size and an unsized free do not abort") {
    int status = run_in_child([] {
        void* a = page_allocate(100, 64);
        page_deallocate(a, 100);
        void* b = page_allocate(5000, 16);
        page_deallocate(b);
        void* c = page_allocate(0, 16);
        page_deallocate(c, 0);
    });
    CHECK(exited_cleanly(status));
}

TEST_CASE("a block freed by another thread is accepted") {
    std::size_t base = live();
    for (std::size_t size :
         {std::size_t{64}, std::size_t{200 * KIB}, std::size_t{2 * MIB}}) {
        void* p = page_allocate(size, 16);
        std::thread([p, size] { page_deallocate(p, size); }).join();
        CHECK(live() == base);
    }
}

TEST_CASE("an alignment that is not served aborts") {
    CHECK(aborted(run_in_child([] { page_allocate(8, 3); })));
    CHECK(aborted(run_in_child([] { page_allocate(8, 0); })));
    CHECK(aborted(run_in_child([] { page_allocate(8, 2 * MAX_ALIGN); })));
}

TEST_CASE("null frees are no-ops") {
    page_deallocate(nullptr);
    page_deallocate(nullptr, 0);
}

// Run only by the ctest memory_asan_page_heap_overrun, which expects ASan to
// report it.
TEST_CASE("planted page heap overrun" * doctest::skip()) {
    REQUIRE(config().backend == Backend::PageHeap);
    constexpr std::size_t size = 24;
    auto* p = static_cast<volatile char*>(allocate(size, 16));
    p[size] = 1;
    deallocate(const_cast<char*>(p), size);
}

namespace {

constexpr std::size_t PLANTED_LEAK_BYTES = 777;

// Drops the only pointer in a frame that scrub_stack then overwrites, so
// Valgrind finds no pointer to the block.
__attribute__((noinline)) void plant_leak() {
    void* p = allocate(PLANTED_LEAK_BYTES, 16);
    std::memset(p, 1, PLANTED_LEAK_BYTES);
    asm volatile("" : : "r"(p) : "memory");
}

__attribute__((noinline)) void scrub_stack() {
    volatile char junk[16 * KIB];
    for (std::size_t i = 0; i < sizeof(junk); ++i) junk[i] = 0;
}

}  // namespace

// Run only by the ctest memory_valgrind_planted_leak, which runs Valgrind on it
// and expects the block to be reported as definitely lost.
TEST_CASE("planted page heap leak" * doctest::skip()) {
    REQUIRE(config().backend == Backend::PageHeap);
    plant_leak();
    scrub_stack();
}

#ifdef DFTRACER_UTILS_MEMORY_ASAN
namespace {
bool poisoned(const void* p) { return __asan_address_is_poisoned(p) != 0; }
}  // namespace

TEST_CASE("the page heap poisons slack, free blocks and purged pages") {
    constexpr std::size_t small = 100;
    auto* s = static_cast<char*>(page_allocate(small, 16));
    std::size_t cls = page_class_size(page_class_for(small, 16));
    std::memset(s, 1, small);
    CHECK_FALSE(poisoned(s + small - 1));
    CHECK(poisoned(s + small));
    CHECK(poisoned(s + cls - 1));
    page_deallocate(s, small);
    CHECK(poisoned(s));
    CHECK(poisoned(s + cls - 1));

    constexpr std::size_t medium = HEAP_PAGE_SIZE + 5000;
    auto* m = static_cast<char*>(page_allocate(medium, 16));
    std::memset(m, 1, medium);
    CHECK_FALSE(poisoned(m + medium - 1));
    CHECK(poisoned(m + medium));
    CHECK(poisoned(m + 2 * HEAP_PAGE_SIZE - 1));
    page_deallocate(m, medium);
    CHECK(poisoned(m));
    page_trim(Mode::All);
    CHECK(poisoned(m));
    CHECK(poisoned(m + HEAP_PAGE_SIZE));

    constexpr std::size_t large = 3 * MIB - 100 * KIB;
    auto* l = static_cast<char*>(page_allocate(large, 16));
    std::memset(l, 1, large);
    CHECK_FALSE(poisoned(l + large - 1));
    CHECK(poisoned(l + large));
    CHECK(poisoned(l + large_run(large) - 1));
    page_deallocate(l, large);
    CHECK(poisoned(l));
    page_trim(Mode::All);
    CHECK(poisoned(l + MIB));

    constexpr std::size_t huge = 70 * MIB + 13;
    auto* h = static_cast<char*>(page_allocate(huge, 16));
    h[huge - 1] = 1;
    CHECK_FALSE(poisoned(h + huge - 1));
    CHECK(poisoned(h + huge + 8));
    page_deallocate(h, huge);
}
#endif

TEST_CASE("a large block is charged at most an eighth above its size") {
    // The page_heap run of this file covers the case.
    if (config().backend != Backend::PageHeap) return;
    PoolHandle pool = Manager::get().root().child("large_classes");
    REQUIRE(pool);
    Scope scope{*pool};
    for (std::size_t size : {MIB + 1, 3 * MIB, 33 * MIB, 64 * MIB}) {
        CAPTURE(size);
        void* p = page_allocate(size, 16);
        CHECK(pool->live() >= size);
        CHECK(pool->live() <= round_up(size * 9 / 8, HEAP_PAGE_SIZE));
        page_deallocate(p, size);
        CHECK(pool->live() == 0);
    }
}

TEST_CASE("heap_peak keeps the most mapped bytes") {
    if (config().backend != Backend::PageHeap) return;
    constexpr std::size_t BYTES = 64 * MIB;
    auto* p = static_cast<char*>(page_allocate(BYTES, 16));
    for (std::size_t i = 0; i < BYTES; i += 4096) p[i] = 1;
    page_deallocate(p, BYTES);
    page_trim(Mode::All);
    CHECK(page_reserved_peak() >= BYTES);
    CHECK(page_reserved() < BYTES);
}

TEST_CASE("used_peak keeps the most live bytes, not the mapped ones") {
    if (config().backend != Backend::PageHeap) return;
    constexpr std::size_t BYTES = 256 * MIB;
    auto* p = static_cast<char*>(page_allocate(BYTES, 16));
    for (std::size_t i = 0; i < BYTES; i += 4096) p[i] = 1;
    // Mapping past each 64 MiB step samples the live bytes.
    CHECK(page_used_peak() >= BYTES / 2);
    CHECK(page_used_peak() <= page_reserved_peak());
    page_deallocate(p, BYTES);
    page_trim(Mode::All);
    CHECK(page_used_peak() >= BYTES / 2);
}

TEST_CASE("a cached large run is reused only for its own class") {
    void* a = page_allocate(3 * MIB, 16);
    page_deallocate(a, 3 * MIB);
    void* same = page_allocate(3 * MIB - 200 * KIB, 16);
    CHECK(same == a);
    page_deallocate(same, 3 * MIB - 200 * KIB);
    void* other = page_allocate(3 * MIB + 300 * KIB, 16);
    CHECK(other != a);
    page_deallocate(other, 3 * MIB + 300 * KIB);
}

TEST_CASE("reallocate across large classes keeps the bytes") {
    auto fill = [](void* p, std::size_t n) {
        auto* b = static_cast<unsigned char*>(p);
        for (std::size_t i = 0; i < n; i += 4093)
            b[i] = static_cast<unsigned char>(i * 31);
    };
    auto holds = [](const void* p, std::size_t n) {
        const auto* b = static_cast<const unsigned char*>(p);
        bool ok = true;
        for (std::size_t i = 0; i < n; i += 4093)
            ok &= b[i] == static_cast<unsigned char>(i * 31);
        return ok;
    };
    void* p = page_allocate(3 * MIB, 16);
    fill(p, 3 * MIB);
    void* grown = page_reallocate(p, 3 * MIB, 5 * MIB, 16);
    CHECK(holds(grown, 3 * MIB));
    void* shrunk = page_reallocate(grown, 5 * MIB, 3 * MIB / 2, 16);
    CHECK(holds(shrunk, 3 * MIB / 2));
    void* same =
        page_reallocate(shrunk, 3 * MIB / 2, 3 * MIB / 2 - 10 * KIB, 16);
    CHECK(same == shrunk);
    CHECK(holds(same, 3 * MIB / 2 - 10 * KIB));
    page_deallocate(same, 3 * MIB / 2 - 10 * KIB);
}

namespace {

std::size_t run_mapped(std::size_t size) {
    return large_run(size) + HEAP_PAGE_SIZE;
}

// Allocates and frees 5 MiB runs until more than @p bytes are cached.
void make_warm_idle(std::size_t bytes) {
    std::vector<void*> runs;
    for (std::size_t got = 0; got <= bytes; got += run_mapped(5 * MIB))
        runs.push_back(page_allocate(5 * MIB, 16));
    for (void* p : runs) page_deallocate(p, 5 * MIB);
}

}  // namespace

TEST_CASE("a cached run is reused for its own class") {
    CHECK(fresh_process::run("warm reuse scenario").ok());
}

TEST_CASE("warm reuse scenario" * doctest::skip()) {
    fresh_process::announce();
    void* a = page_allocate(3 * MIB, 16);
    void* c = page_allocate(5 * MIB, 16);
    page_deallocate(a, 3 * MIB);
    page_deallocate(c, 5 * MIB);
    const std::size_t reserved_before = reserved();
    void* again = page_allocate(3 * MIB - 100 * KIB, 16);
    CHECK(again == a);
    CHECK(reserved() == reserved_before);
    page_deallocate(again, 3 * MIB - 100 * KIB);
    CHECK(reserved() == reserved_before);
}

TEST_CASE("a cold run of the own class is reused when nothing warm fits") {
    CHECK(fresh_process::run("cold reuse scenario").ok());
}

TEST_CASE("cold reuse scenario" * doctest::skip()) {
    fresh_process::announce();
    void* keep = page_allocate(2 * MIB, 16);
    void* a = page_allocate(3 * MIB, 16);
    page_deallocate(a, 3 * MIB);
    page_trim(Mode::All);
    // 5 MiB is more than two classes above 3 MiB, so it is no candidate.
    make_warm_idle(12 * MIB);
    // The cold run is backed again and nothing else is purged.
    const std::size_t reserved_before = reserved();
    void* again = page_allocate(3 * MIB, 16);
    CHECK(again == a);
    CHECK(reserved() == reserved_before + large_run(3 * MIB));
    page_deallocate(again, 3 * MIB);
    page_deallocate(keep, 2 * MIB);
}

TEST_CASE(
    "a freed run at or above the purge size leaves the resident set at once") {
    CHECK(fresh_process::run("purge size scenario").ok());
}

TEST_CASE("purge size scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t BIG = LARGE_PURGE_SIZE;
    constexpr std::size_t SMALL = LARGE_PURGE_SIZE / 2;
    void* big = page_allocate(BIG, 16);
    void* small = page_allocate(SMALL, 16);
    touch(big, BIG);
    touch(small, SMALL);

    const std::size_t before = reserved();
    page_deallocate(big, BIG);
    CHECK(reserved() == before - large_run(BIG));

    const std::size_t backed = reserved();
    page_deallocate(small, SMALL);
    if (decay_ms() > 0) {
        page_trim(Mode::Decayed);
        CHECK(reserved() == backed);
        std::this_thread::sleep_for(std::chrono::milliseconds(decay_ms() + 50));
    }
    page_trim(Mode::Decayed);
    CHECK(reserved() <= backed - large_run(SMALL));

    const std::size_t purged = reserved();
    void* again = page_allocate(BIG, 16);
    CHECK(again == big);
    CHECK(reserved() == purged + large_run(BIG));
    touch(again, BIG);
    page_deallocate(again, BIG);
}

TEST_CASE("a medium block takes backed free pages before purged ones") {
    CHECK(fresh_process::run("backed run first scenario").ok());
}

TEST_CASE("backed run first scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t BLOCK = MIB / 2;
    void* hold = page_allocate(100, 16);
    void* purged = page_allocate(BLOCK, 16);
    void* backed = page_allocate(BLOCK, 16);
    void* tail = page_allocate(BLOCK, 16);
    REQUIRE(purged < backed);
    page_deallocate(purged, BLOCK);
    page_trim(Mode::All);
    page_deallocate(backed, BLOCK);
    const std::size_t before = reserved();
    void* again = page_allocate(BLOCK, 16);
    CHECK(again == backed);
    CHECK(reserved() == before);
    page_deallocate(again, BLOCK);
    page_deallocate(tail, BLOCK);
    page_deallocate(hold, 100);
}

TEST_CASE("a large block takes a warm larger run before a cold own run") {
    CHECK(fresh_process::run("warm larger run scenario").ok());
}

TEST_CASE("warm larger run scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t OWN = 3 * MIB;
    constexpr std::size_t LARGER = 3 * MIB + 300 * KIB;
    PoolHandle pool = Manager::get().root().child("warm_larger");
    REQUIRE(pool);
    Scope scope{*pool};
    void* cold = page_allocate(OWN, 16);
    void* warm = page_allocate(LARGER, 16);
    page_deallocate(cold, OWN);
    page_trim(Mode::All);
    page_deallocate(warm, LARGER);
    const std::size_t before = reserved();
    constexpr std::size_t REQUEST = OWN - 100 * KIB;
    auto* p = static_cast<unsigned char*>(page_allocate(REQUEST, 16));
    CHECK(p == warm);
    CHECK(reserved() == before);
    // The run keeps its own size: the pool is charged its usable bytes. Pool
    // counters sum the active backend's heaps.
    const bool page_backend = config().backend == Backend::PageHeap;
    if (page_backend) CHECK(pool->live() == large_run(LARGER));
    for (std::size_t i = 0; i < REQUEST; i += 4096) p[i] = 0x5A;
    auto* q =
        static_cast<unsigned char*>(page_reallocate(p, REQUEST, 4 * MIB, 16));
    bool kept = true;
    for (std::size_t i = 0; i < REQUEST; i += 4096) kept &= q[i] == 0x5A;
    CHECK(kept);
    page_deallocate(q, 4 * MIB);
    if (page_backend) CHECK(pool->live() == 0);
}

TEST_CASE("mapping past the budget purges cached pages first") {
    CHECK(fresh_process::run("budget purge scenario").ok());
}

TEST_CASE("budget purge scenario" * doctest::skip()) {
    fresh_process::announce();
    // Runs below the purge size stay backed when freed, so the budget check
    // is what purges them.
    constexpr std::size_t RUN = 4 * MIB;
    constexpr std::size_t CACHED = 32 * MIB;
    constexpr std::size_t NEXT = 8 * MIB;
    std::vector<void*> runs;
    for (std::size_t got = 0; got < CACHED; got += RUN) {
        runs.push_back(page_allocate(RUN, 16));
        touch(runs.back(), RUN);
    }
    for (void* p : runs) page_deallocate(p, RUN);
    const std::size_t budget = reserved() + MIB;
    Config c;
    c.budget = budget;
    configure(c);
    const std::size_t purged_before = page_budget_purged();

    // The cached runs are a class below 8 MiB, so the map is new.
    void* next = page_allocate(NEXT, 16);
    CHECK(page_budget_purged() > purged_before);
    CHECK(reserved() <= budget);
    CHECK(reserved() <= budget + large_run(NEXT));
    page_deallocate(next, NEXT);
    configure(Config{});
}

TEST_CASE("freed large runs stay backed only under their cap") {
    // No decay may purge a cached run while the child runs.
    ::setenv(constants::DECAY_MS_ENV, "86400000", 1);
    fresh_process::Result result = fresh_process::run("large idle scenario");
    ::setenv(constants::DECAY_MS_ENV, "1000", 1);
    CHECK(result.ok());
}

TEST_CASE("large idle scenario" * doctest::skip()) {
    fresh_process::announce();
    // A whole size class, so a cached run holds exactly RUN backed bytes.
    constexpr std::size_t RUN = 32 * MIB;
    constexpr std::size_t FIT = LARGE_IDLE_CAP / RUN;
    REQUIRE(large_run(RUN) == RUN);
    REQUIRE(RUN < LARGE_PURGE_SIZE);
    // No heap block is freed between the reads, so only the runs move the sum.
    void* runs[FIT + 2];
    const std::size_t base = page_idle_backed();
    auto idle = [&] { return page_idle_backed() - base; };
    auto fill = [&runs](std::size_t count) {
        for (std::size_t i = 0; i < count; ++i) {
            runs[i] = page_allocate(RUN, 16);
            touch(runs[i], RUN);
        }
        for (std::size_t i = 0; i < count; ++i) page_deallocate(runs[i], RUN);
    };
    // Two runs past the cap are purged when freed.
    fill(FIT + 2);
    CHECK(idle() == FIT * RUN);
    // A run taken from the cache is no longer idle, and comes back. A warm
    // run is the same mapping, and taking it backs no new page.
    const std::size_t held = reserved();
    void* p = page_allocate(RUN, 16);
    CHECK(idle() == (FIT - 1) * RUN);
    CHECK(reserved() == held);
    bool cached = false;
    for (void* r : runs) cached |= r == p;
    CHECK(cached);
    page_deallocate(p, RUN);
    CHECK(idle() == FIT * RUN);
    CHECK(reserved() == held);
    // A lower cap purges the cached runs past it at once, and keeps only what
    // fits under it after.
    page_set_idle_cap(RUN);
    CHECK(idle() == RUN);
    fill(FIT + 2);
    CHECK(idle() == RUN);
    page_set_idle_cap(LARGE_IDLE_CAP);
    // A job budget caps them at a quarter of it, from the scope's start.
    fill(FIT);
    CHECK(idle() == FIT * RUN);
    {
        const dftracer::utils::memory::JobBudgetScope job(4 * RUN);
        CHECK(idle() == RUN);
    }
    // Trim purges the cached runs and their count.
    page_trim(Mode::All);
    CHECK(page_idle_backed() <= base);
}

TEST_CASE("a cold cached run passes the hard cap as a new map does") {
    CHECK(fresh_process::run("cold run cap scenario").ok());
}

TEST_CASE("cold run cap scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t RUN = 32 * MIB;
    REQUIRE(large_run(RUN) == RUN);
    void* p = page_allocate(RUN, 16);
    touch(p, RUN);
    page_deallocate(p, RUN);
    // The trim leaves the run cached cold, with its header page backed.
    page_trim(Mode::All);
    Config c;
    c.hard_cap = reserved() + RUN / 2;
    configure(c);
    CHECK(page_try_allocate(RUN, 16) == nullptr);
    CHECK(reserved() <= c.hard_cap);
    configure(Config{});
    void* q = page_allocate(RUN, 16);
    CHECK(q == p);
    page_deallocate(q, RUN);
}

TEST_CASE("a new thread frees under a full hard cap without an abort") {
    CHECK(fresh_process::run("full cap thread scenario").ok());
}

TEST_CASE("full cap thread scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t BIG = 4 * MIB;
    void* p = page_allocate(64, 16);
    void* big = page_allocate(BIG, 16);
    touch(big, BIG);
    Config c;
    c.hard_cap = reserved();
    configure(c);
    const std::size_t before = reserved();
    // The thread's first act is a free while the cap leaves no room for its
    // heap page: the blocks go back with no page backed for them, and the
    // big one is unmapped.
    std::thread([p, big] {
        page_deallocate(p, 64);
        page_deallocate(big, BIG);
    }).join();
    CHECK(reserved() + BIG <= before);
    CHECK(page_try_allocate(HEAP_SPAN_SIZE, 16) == nullptr);
    configure(Config{});
}

TEST_CASE("small blocks on many threads fit a cap far below a span a thread") {
    CHECK(fresh_process::run("small blocks cap scenario").ok());
}

TEST_CASE("small blocks cap scenario" * doctest::skip()) {
    fresh_process::announce();
    // A thread backs only the pages it hands out: its heap page, a span header
    // and a page a class. The cap leaves room for that, far below a span each.
    constexpr std::size_t SIZES[] = {16, 112, 320};
    const std::size_t threads =
        std::max<std::size_t>(32, std::thread::hardware_concurrency());
    const std::size_t per_thread = (2 + std::size(SIZES)) * HEAP_PAGE_SIZE;
    Config c;
    c.hard_cap = reserved() + threads * per_thread + 16 * HEAP_PAGE_SIZE;
    REQUIRE(c.hard_cap < threads * HEAP_SPAN_SIZE);
    configure(c);
    std::vector<void*> blocks(threads * std::size(SIZES));
    std::vector<std::thread> workers;
    // Every thread holds its heap until all have allocated: an exited
    // thread's heap would serve the next one.
    std::latch done(static_cast<std::ptrdiff_t>(threads));
    for (std::size_t t = 0; t < threads; ++t) {
        workers.emplace_back([&blocks, &SIZES, &done, t] {
            for (std::size_t i = 0; i < std::size(SIZES); ++i) {
                void* p = page_allocate(SIZES[i], 16);
                std::memset(p, 1, SIZES[i]);
                blocks[t * std::size(SIZES) + i] = p;
            }
            done.arrive_and_wait();
        });
    }
    for (std::thread& t : workers) t.join();
    CHECK(reserved() <= c.hard_cap);
    // Data past the room is still refused, not admitted past the cap.
    CHECK(page_try_allocate(c.hard_cap, 16) == nullptr);
    for (std::size_t i = 0; i < blocks.size(); ++i)
        page_deallocate(blocks[i], SIZES[i % std::size(SIZES)]);
    configure(Config{});
}

TEST_CASE("data that fills the cap first leaves room for every thread's heap") {
    CHECK(fresh_process::run("data first scenario").ok());
}

TEST_CASE("data first scenario" * doctest::skip()) {
    fresh_process::announce();
    // Fallible data takes all it may while one thread runs. A thread a
    // processor then starts and allocates small blocks, which no reservation
    // admits: the room the data left must hold their pages.
    constexpr std::size_t SIZES[] = {16, 112, 320};
    const std::size_t threads = std::thread::hardware_concurrency();
    // Twice the pages of every thread, so data has as much again to take.
    const std::size_t pages = threads * (2 + std::size(SIZES)) * HEAP_PAGE_SIZE;
    Config c;
    c.hard_cap = reserved() + std::max(24 * MIB, 2 * pages);
    configure(c);
    std::vector<void*> data;
    for (void* p = page_try_allocate(HEAP_PAGE_SIZE, 16); p != nullptr;
         p = page_try_allocate(HEAP_PAGE_SIZE, 16)) {
        data.push_back(p);
    }
    std::vector<void*> blocks(threads * std::size(SIZES));
    std::vector<std::thread> workers;
    std::latch done(static_cast<std::ptrdiff_t>(threads));
    for (std::size_t t = 0; t < threads; ++t) {
        workers.emplace_back([&blocks, &SIZES, &done, t] {
            for (std::size_t i = 0; i < std::size(SIZES); ++i) {
                void* p = page_allocate(SIZES[i], 16);
                std::memset(p, 1, SIZES[i]);
                blocks[t * std::size(SIZES) + i] = p;
            }
            done.arrive_and_wait();
        });
    }
    for (std::thread& t : workers) t.join();
    CHECK(reserved() <= c.hard_cap);
    for (std::size_t i = 0; i < blocks.size(); ++i)
        page_deallocate(blocks[i], SIZES[i % std::size(SIZES)]);
    for (void* p : data) page_deallocate(p, HEAP_PAGE_SIZE);
    configure(Config{});
}

TEST_CASE("a lowered hard cap still refuses fallible data") {
    CHECK(fresh_process::run("lowered cap scenario").ok());
}

TEST_CASE("lowered cap scenario" * doctest::skip()) {
    fresh_process::announce();
    void* hold = page_allocate(64, 16);
    for (const std::size_t cap : {64 * MIB, 4 * MIB, 2 * MIB, 1 * MIB}) {
        CAPTURE(cap);
        Config c;
        c.hard_cap = cap;
        configure(c);
        // Zero under a cap leaves no fallible room, not an unlimited one.
        std::vector<void*> data;
        for (int i = 0; i < 10; ++i) {
            void* p = page_try_allocate(MIB, 16);
            if (p == nullptr) break;
            data.push_back(p);
        }
        CHECK((data.empty() || reserved() <= fallible_cap()));
        if (cap <= 4 * MIB) CHECK(data.size() < 4);
        for (void* p : data) page_deallocate(p, MIB);
        page_trim(Mode::All);
    }
    configure(Config{});
    page_deallocate(hold, 64);
}

TEST_CASE("freed small pages serve another class and a medium run at the cap") {
    CHECK(fresh_process::run("freed pages reuse scenario").ok());
}

TEST_CASE("freed pages reuse scenario" * doctest::skip()) {
    fresh_process::announce();
    // Two blocks a page, so freeing the last third empties whole pages.
    constexpr std::size_t BLOCK = 32 * KIB;
    // The room for fatal allocations grows with the processors: a fixed one
    // keeps the data below the same on every machine.
    set_fallible_reserve_max(2 * MIB);
    Config c;
    c.hard_cap = reserved() + 16 * MIB;
    configure(c);
    std::vector<void*> blocks;
    for (void* p = page_try_allocate(BLOCK, 16); p != nullptr;
         p = page_try_allocate(BLOCK, 16)) {
        blocks.push_back(p);
    }
    REQUIRE(blocks.size() > 30);
    // No room is left past the blocks: only freed pages can serve below.
    c.hard_cap = reserved();
    configure(c);
    const std::size_t keep = blocks.size() * 2 / 3;
    for (std::size_t i = keep; i < blocks.size(); ++i)
        page_deallocate(blocks[i], BLOCK);
    blocks.resize(keep);
    void* other = page_allocate(16 * KIB, 16);
    std::memset(other, 3, 16 * KIB);
    void* run = page_allocate(HEAP_PAGE_SIZE, 16);
    std::memset(run, 4, HEAP_PAGE_SIZE);
    void* wide = page_allocate(2 * HEAP_PAGE_SIZE, 16);
    std::memset(wide, 5, 2 * HEAP_PAGE_SIZE);
    CHECK(reserved() <= c.hard_cap);
    page_deallocate(wide, 2 * HEAP_PAGE_SIZE);
    page_deallocate(run, HEAP_PAGE_SIZE);
    page_deallocate(other, 16 * KIB);
    for (void* p : blocks) page_deallocate(p, BLOCK);
    configure(Config{});
}

TEST_CASE("reserved bytes are the backed pages after a purge and a reuse") {
    ::setenv(constants::DECAY_MS_ENV, "86400000", 1);
    fresh_process::Result result = fresh_process::run("backed pages scenario");
    ::setenv(constants::DECAY_MS_ENV, "1000", 1);
    CHECK(result.ok());
}

TEST_CASE("backed pages scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t RUN = 4 * HEAP_PAGE_SIZE;
    std::thread([] {
        const std::size_t base = reserved();
        // The heap page, a span header and one page for the class.
        void* hold = page_allocate(100, 16);
        CHECK(reserved() - base == 3 * HEAP_PAGE_SIZE);
        void* run = page_allocate(RUN, 16);
        CHECK(reserved() - base == 3 * HEAP_PAGE_SIZE + RUN);
        page_deallocate(run, RUN);
        CHECK(reserved() - base == 3 * HEAP_PAGE_SIZE + RUN);
        page_trim_thread();
        CHECK(reserved() - base == 3 * HEAP_PAGE_SIZE);
        void* again = page_allocate(RUN, 16);
        CHECK(again == run);
        CHECK(reserved() - base == 3 * HEAP_PAGE_SIZE + RUN);
        page_deallocate(again, RUN);
        page_deallocate(hold, 100);
    }).join();
}

TEST_CASE("freed small pages past their cap leave warm large runs cached") {
    ::setenv(constants::DECAY_MS_ENV, "86400000", 1);
    fresh_process::Result result = fresh_process::run("small relief scenario");
    ::setenv(constants::DECAY_MS_ENV, "1000", 1);
    CHECK(result.ok());
}

TEST_CASE("small relief scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t RUN = 32 * MIB;
    constexpr std::size_t BLOCK = 512 * KIB;
    constexpr std::size_t BLOCKS = 2 * IDLE_BACKED_CAP / BLOCK;
    void* run = page_allocate(RUN, 16);
    touch(run, RUN);
    page_deallocate(run, RUN);
    REQUIRE(page_idle_backed() >= RUN);
    std::vector<void*> blocks;
    for (std::size_t i = 0; i < BLOCKS; ++i) {
        blocks.push_back(page_allocate(BLOCK, 16));
        touch(blocks.back(), BLOCK);
    }
    // Past the relief age, so a relief pass would purge any cache entry.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    for (void* b : blocks) page_deallocate(b, BLOCK);
    // A warm run leaves the idle count when taken; a purged one is not in it.
    const std::size_t idle = page_idle_backed();
    void* again = page_allocate(RUN, 16);
    CHECK(again == run);
    CHECK(idle - page_idle_backed() == RUN);
    page_deallocate(again, RUN);
}

TEST_CASE("mapping under the budget purges nothing") {
    CHECK(fresh_process::run("budget no purge scenario").ok());
}

TEST_CASE("budget no purge scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t CACHED = 32 * MIB;
    constexpr std::size_t NEXT = 8 * MIB;
    void* big = page_allocate(CACHED, 16);
    touch(big, CACHED);
    page_deallocate(big, CACHED);

    // No budget resolved yet: nothing is compared.
    std::size_t before = reserved();
    void* first = page_allocate(NEXT, 16);
    CHECK(page_budget_purged() == 0);
    CHECK(reserved() == before + HEAP_PAGE_SIZE + large_run(NEXT));
    page_deallocate(first, NEXT);

    Config c;
    c.budget = std::size_t{1} << 40;
    configure(c);
    before = reserved();
    void* second = page_allocate(NEXT * 2, 16);
    CHECK(page_budget_purged() == 0);
    CHECK(reserved() == before + HEAP_PAGE_SIZE + large_run(NEXT * 2));
    page_deallocate(second, NEXT * 2);
    configure(Config{});
}

TEST_CASE("trim_thread gives back the idle pages of the calling thread") {
    if (config().backend != Backend::PageHeap) return;
    constexpr std::size_t medium = HEAP_PAGE_SIZE + 5000;
    constexpr std::size_t count = 64;
    std::size_t backed_after_free = 0;
    std::size_t backed_after_trim = 0;
    std::thread worker([&] {
        std::vector<char*> blocks;
        for (std::size_t i = 0; i < count; ++i) {
            auto* m = static_cast<char*>(page_allocate(medium, 16));
            std::memset(m, 1, medium);
            blocks.push_back(m);
        }
        // Every other block stays live, so its span stays in this heap and the
        // freed runs between them are idle pages of this heap.
        for (std::size_t i = 0; i < count; i += 2)
            page_deallocate(blocks[i], medium);
        backed_after_free = reserved();
        trim_thread();
        backed_after_trim = reserved();
        for (std::size_t i = 1; i < count; i += 2)
            page_deallocate(blocks[i], medium);
    });
    worker.join();
    // The freed pages stay backed for the decay time until the owner trims.
    CHECK(backed_after_free - backed_after_trim >= count / 2 * HEAP_PAGE_SIZE);
}
