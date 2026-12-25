// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/link.h>
#include <dftracer/utils/memory/os_map.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/memory/vg.h>
#include <pthread.h>
#include <sys/mman.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>

namespace dftracer::utils::memory::detail {

thread_local AttribCache* t_page_attrib = nullptr;

namespace {

constexpr std::size_t PAGES_PER_SPAN = HEAP_SPAN_SIZE / HEAP_PAGE_SIZE;
constexpr std::size_t SPAN_MASK = HEAP_SPAN_SIZE - 1;
constexpr std::size_t MIN_ALIGN = 16;
constexpr std::size_t CLASS_COUNT = 40;
constexpr std::uint64_t ALL_PAGES_FREE = ~std::uint64_t{1};
constexpr std::size_t REMOTE_BUFFER = 64;
constexpr std::size_t USABLE_PAGES = PAGES_PER_SPAN - 1;
// Eight large classes per doubling above MEDIUM_MAX. Class 0 is MEDIUM_MAX
// itself, for a smaller block whose alignment sends it here.
constexpr unsigned LARGE_STEPS_LOG = 3;
constexpr unsigned MEDIUM_SHIFT = std::countr_zero(MEDIUM_MAX);
constexpr std::size_t LARGE_CLASS_COUNT =
    1 + ((std::size_t{std::countr_zero(LARGE_MAX)} - MEDIUM_SHIFT)
         << LARGE_STEPS_LOG);
constexpr std::size_t CACHE_COUNT = 1 + LARGE_CLASS_COUNT;
constexpr std::size_t CACHE_ENTRIES_PER_CALL = 4;
constexpr std::size_t PURGE_SPANS_PER_CALL = 4;
constexpr std::size_t UNLIMITED = std::numeric_limits<std::size_t>::max();
constexpr unsigned HEAP_ADDR_SHIFT = 22;
constexpr unsigned HEAP_TAG_SHIFT = 34;
constexpr std::uint64_t HEAP_ADDR_MASK =
    (std::uint64_t{1} << HEAP_TAG_SHIFT) - 1;
static_assert(HEAP_SPAN_SIZE == std::size_t{1} << HEAP_ADDR_SHIFT);

constexpr unsigned large_octave(std::size_t size) noexcept {
    return static_cast<unsigned>(std::bit_width(size - 1)) - 1;
}

constexpr std::size_t large_run(std::size_t size) noexcept {
    if (size <= MEDIUM_MAX) return MEDIUM_MAX;
    unsigned shift = large_octave(size) - LARGE_STEPS_LOG;
    return (((size - 1) >> shift) + 1) << shift;
}

constexpr std::size_t large_class(std::size_t size) noexcept {
    if (size <= MEDIUM_MAX) return 0;
    unsigned k = large_octave(size);
    std::size_t steps = ((size - 1) >> (k - LARGE_STEPS_LOG)) + 1;
    return ((k - MEDIUM_SHIFT) << LARGE_STEPS_LOG) +
           (steps - (std::size_t{1} << LARGE_STEPS_LOG));
}

static_assert(large_run(MEDIUM_MAX + 1) == MEDIUM_MAX + (MEDIUM_MAX >> 3));
static_assert(large_run(2 * MEDIUM_MAX) == 2 * MEDIUM_MAX);
static_assert(large_run(LARGE_MAX) == LARGE_MAX);
static_assert(large_class(MEDIUM_MAX + 1) == 1);
static_assert(large_class(LARGE_MAX) == LARGE_CLASS_COUNT - 1);
static_assert((MEDIUM_MAX >> LARGE_STEPS_LOG) % HEAP_PAGE_SIZE == 0);

constexpr std::size_t class_size_of(std::size_t idx) noexcept {
    if (idx < 4) return (idx + 1) * MIN_ALIGN;
    std::size_t j = idx - 4;
    std::size_t k = 6 + j / 4;
    return (std::size_t{1} << k) + (j % 4 + 1) * (std::size_t{1} << (k - 2));
}

constexpr std::array<std::uint32_t, CLASS_COUNT> make_class_sizes() noexcept {
    std::array<std::uint32_t, CLASS_COUNT> sizes{};
    for (std::size_t i = 0; i < CLASS_COUNT; ++i) {
        sizes[i] = static_cast<std::uint32_t>(class_size_of(i));
    }
    return sizes;
}

constexpr std::array<std::uint32_t, CLASS_COUNT> CLASS_SIZES =
    make_class_sizes();
static_assert(CLASS_SIZES[CLASS_COUNT - 1] == SMALL_MAX);

enum class PageKind : std::uint8_t { Free, Small, MediumHead };
enum class SpanKind : std::uint8_t { Standard, Large, Huge };

struct PageDesc {
    void* free_list;
    std::uint16_t* ids;
    PageDesc* prev;
    PageDesc* next;
    std::atomic<void*> thread_free;
    PageDesc* inbox_next;
    std::size_t size;
    std::uint32_t used;
    std::uint32_t capacity;
    std::uint32_t bump;
    std::uint32_t pages;
    std::uint8_t cls;
    PageKind kind;
    bool listed;
    std::uint16_t pool_id;
};

struct Heap;

// owner and kind are read on every free and sit in one cache line that is not
// the first. Spans are 4 MiB aligned, so the first line would share a cache set
// with the pool ids and the hot heap fields.
struct SpanHeader {
    SpanHeader* prev;
    SpanHeader* next;
    std::size_t map_bytes;
    std::size_t size;
    std::size_t usable;
    std::uint64_t free_mask;
    std::uint64_t purged_mask;
    // Pages freed after use and still backed: the idle bytes g_idle_backed
    // counts. A fresh page is never touched, so it is not counted.
    std::uint64_t dirty_mask;
    std::uint64_t cached_since;
    // The backed bytes of a cached large run that g_large_idle counts.
    std::size_t idle_counted;
    std::atomic<SpanHeader*> cache_next;
    Heap* owner;
    std::uint32_t free_pages;
    SpanKind kind;
    std::uint16_t pool_id;
    std::uint64_t free_since[PAGES_PER_SPAN];
    PageDesc pages[PAGES_PER_SPAN];
};
static_assert(sizeof(SpanHeader) <= (std::size_t{16} << 10));

struct Chain {
    PageDesc* page;
    void* head;
    void* tail;
};

struct Heap {
    PageDesc* avail[CLASS_COUNT];
    SpanHeader* spans;
    SpanHeader* purge_cursor;
    std::atomic<PageDesc*> inbox;
    std::atomic<Heap*> stack_next;
    Heap* all_next;
    std::uint64_t relief_next;
    std::uint32_t remote_count;
    std::uint32_t chain_count;
    bool retiring;
    Chain chains[REMOTE_BUFFER];
    AttribCache attrib;
};
static_assert(sizeof(Heap) <= HEAP_PAGE_SIZE);

thread_local Heap* t_heap = nullptr;

// Low bits are heap address >> 22. High bits are a tag that grows on every push
// and pop, so a stale pop cannot succeed (ABA).
std::atomic<std::uint64_t> g_free_heaps{0};
std::atomic<Heap*> g_all_heaps{nullptr};
std::atomic<std::size_t> g_heap_count{0};

// Index 0 caches idle spans and index 1 + i idle large runs of class i. Pushes
// land on young, a decay pass ages them to old and purged entries go to cold.
// Entries are never unmapped and their header page is never purged, so a pop
// that read a stale head still reads mapped memory and the tag fails its CAS.
struct Cache {
    std::atomic<std::uint64_t> young;
    std::atomic<std::uint64_t> old;
    std::atomic<std::uint64_t> cold;
    std::atomic<bool> busy;
};
Cache g_caches[CACHE_COUNT];
std::atomic<std::uint64_t> g_cache_live{0};
static_assert(CACHE_COUNT <= 64);
std::atomic<std::ptrdiff_t> g_cache_reserved{0};
// Backed bytes the heaps hold: heap pages, span headers, pages handed out or
// freed and not yet purged, and large runs. One counter, so a cap check per
// backed page reads one word instead of walking the heaps.
std::atomic<std::ptrdiff_t> g_heap_reserved{0};
std::atomic<std::size_t> g_budget_purged{0};

// Freed and still backed bytes of every heap and cache. Past g_idle_cap a
// heap that frees purges its own idle pages at once, so retention follows this
// bound instead of the free rate times the decay time, which grows with the
// thread count.
std::atomic<std::ptrdiff_t> g_idle_backed{0};
std::atomic<std::ptrdiff_t> g_idle_cap{
    static_cast<std::ptrdiff_t>(IDLE_BACKED_CAP)};

void idle_add(std::size_t bytes) noexcept {
    g_idle_backed.fetch_add(static_cast<std::ptrdiff_t>(bytes),
                            std::memory_order_relaxed);
}

void idle_sub(std::size_t bytes) noexcept {
    g_idle_backed.fetch_sub(static_cast<std::ptrdiff_t>(bytes),
                            std::memory_order_relaxed);
}

bool idle_over_cap() noexcept {
    return g_idle_backed.load(std::memory_order_relaxed) >
           g_idle_cap.load(std::memory_order_relaxed);
}

// The backed bytes of cached large runs, under their own cap: a freed column
// buffer stays backed for the next op only while it fits.
std::atomic<std::ptrdiff_t> g_large_idle{0};
std::atomic<std::ptrdiff_t> g_large_idle_cap{
    static_cast<std::ptrdiff_t>(LARGE_IDLE_CAP)};

void large_idle_sub(std::size_t bytes) noexcept {
    g_large_idle.fetch_sub(static_cast<std::ptrdiff_t>(bytes),
                           std::memory_order_relaxed);
}

// Counts @p bytes and returns true when they fit under the cap. The cap is
// never passed; a free that races one that is refused may be refused too, and
// its run is then purged.
bool large_idle_take(std::size_t bytes) noexcept {
    const auto b = static_cast<std::ptrdiff_t>(bytes);
    const std::ptrdiff_t now =
        g_large_idle.fetch_add(b, std::memory_order_relaxed);
    if (now + b <= g_large_idle_cap.load(std::memory_order_relaxed))
        return true;
    large_idle_sub(bytes);
    return false;
}

bool large_idle_over_cap() noexcept {
    return g_large_idle.load(std::memory_order_relaxed) >
           g_large_idle_cap.load(std::memory_order_relaxed);
}
pthread_key_t g_key;
pthread_once_t g_once = PTHREAD_ONCE_INIT;

template <class T>
void list_push(T*& head, T* node) noexcept {
    node->prev = nullptr;
    node->next = head;
    if (head != nullptr) head->prev = node;
    head = node;
}

template <class T>
void list_remove(T*& head, T* node) noexcept {
    if (node->prev != nullptr) {
        node->prev->next = node->next;
    } else {
        head = node->next;
    }
    if (node->next != nullptr) node->next->prev = node->prev;
    node->prev = nullptr;
    node->next = nullptr;
}

constexpr std::size_t round_up(std::size_t n, std::size_t to) noexcept {
    return (n + to - 1) & ~(to - 1);
}

constexpr std::size_t PAGE_MASK = HEAP_PAGE_SIZE - 1;

// A class of HEADER_IDS_MIN_BLOCK bytes or more keeps the 16-bit pool ids of
// its blocks in the span's header page. A smaller class keeps them at the start
// of its page, padded to the class alignment.
constexpr std::size_t HEADER_IDS_MIN_BLOCK = 512;
constexpr std::size_t HEADER_IDS_PER_PAGE =
    HEAP_PAGE_SIZE / HEADER_IDS_MIN_BLOCK;
constexpr std::size_t HEADER_IDS_OFFSET = std::size_t{16} << 10;
static_assert(HEADER_IDS_OFFSET + PAGES_PER_SPAN * HEADER_IDS_PER_PAGE * 2 <=
              HEAP_PAGE_SIZE);

struct SmallLayout {
    std::uint32_t capacity;
    std::uint32_t side;
    std::uint32_t magic;
    std::uint32_t delta;
};

// The ids of a page start at `color` bytes, different for each class. At offset
// 0 the ids lines of all classes share one cache set, since pages are 64 KiB
// aligned, and a few classes evict each other on every allocation and free.
constexpr SmallLayout make_small_layout(std::size_t block,
                                        std::size_t color) noexcept {
    bool in_header = block >= HEADER_IDS_MIN_BLOCK;
    std::size_t capacity = HEAP_PAGE_SIZE / block;
    std::size_t side = 0;
    if (!in_header) {
        while (round_up(capacity * 2, SMALL_MAX_ALIGN) + color +
                   capacity * block >
               HEAP_PAGE_SIZE) {
            --capacity;
        }
        side = round_up(capacity * 2, SMALL_MAX_ALIGN) + color;
    }
    // Division by multiply as in jemalloc's div_init (BSD-2-Clause):
    // https://github.com/jemalloc/jemalloc/blob/dev/src/div.c
    std::uint64_t magic = ((std::uint64_t{1} << 32) + block - 1) / block;
    return {static_cast<std::uint32_t>(capacity),
            static_cast<std::uint32_t>(side), static_cast<std::uint32_t>(magic),
            static_cast<std::uint32_t>(attrib_delta(block))};
}

constexpr std::array<SmallLayout, CLASS_COUNT> make_small_layouts() noexcept {
    std::array<SmallLayout, CLASS_COUNT> layouts{};
    for (std::size_t i = 0; i < CLASS_COUNT; ++i) {
        layouts[i] = make_small_layout(CLASS_SIZES[i], ((i * 5) % 16) * 64);
    }
    return layouts;
}

constexpr std::array<SmallLayout, CLASS_COUNT> SMALL_LAYOUTS =
    make_small_layouts();

std::uint16_t* page_ids(SpanHeader* span, std::size_t index,
                        const SmallLayout& layout) noexcept {
    if (layout.side != 0) {
        std::size_t color =
            layout.side - round_up(layout.capacity * 2, SMALL_MAX_ALIGN);
        return reinterpret_cast<std::uint16_t*>(reinterpret_cast<char*>(span) +
                                                index * HEAP_PAGE_SIZE + color);
    }
    return reinterpret_cast<std::uint16_t*>(reinterpret_cast<char*>(span) +
                                            HEADER_IDS_OFFSET) +
           index * HEADER_IDS_PER_PAGE;
}

std::size_t slot_of(const SmallLayout& layout, const void* p) noexcept {
    std::uint64_t offset =
        (reinterpret_cast<std::uintptr_t>(p) & PAGE_MASK) - layout.side;
    // Multiply-shift division by the block size, see make_small_layout.
    return static_cast<std::size_t>((offset * layout.magic) >> 32);
}

std::uintptr_t addr(const void* p) noexcept {
    return reinterpret_cast<std::uintptr_t>(p);
}

SpanHeader* span_of(const void* p) noexcept {
    return reinterpret_cast<SpanHeader*>(addr(p) & ~SPAN_MASK);
}

char* page_base(SpanHeader* span, std::size_t index) noexcept {
    return reinterpret_cast<char*>(addr(span) + index * HEAP_PAGE_SIZE);
}

constexpr std::size_t class_index(std::size_t size) noexcept {
    if (size <= 64) return (size + MIN_ALIGN - 1) / MIN_ALIGN - 1;
    std::size_t k = std::bit_width(size - 1) - 1U;
    std::size_t q = (size - 1 - (std::size_t{1} << k)) >> (k - 2);
    return 4 + (k - 6) * 4 + q;
}

constexpr std::size_t TABLE_MAX = 1024;

constexpr std::array<std::uint8_t, TABLE_MAX / MIN_ALIGN + 1>
make_class_table() noexcept {
    std::array<std::uint8_t, TABLE_MAX / MIN_ALIGN + 1> table{};
    for (std::size_t i = 0; i < table.size(); ++i) {
        table[i] = static_cast<std::uint8_t>(
            class_index(std::max<std::size_t>(i * MIN_ALIGN, 1)));
    }
    return table;
}

constexpr std::array<std::uint8_t, TABLE_MAX / MIN_ALIGN + 1> CLASS_TABLE =
    make_class_table();

std::size_t class_for(std::size_t size, std::size_t align) noexcept {
    std::size_t idx = size <= TABLE_MAX
                          ? CLASS_TABLE[(size + MIN_ALIGN - 1) / MIN_ALIGN]
                          : class_index(size);
    if (align > MIN_ALIGN) {
        while (CLASS_SIZES[idx] % align != 0) ++idx;
    }
    return idx;
}

#ifdef DFTRACER_UTILS_MEMORY_CHECKS
bool small_size_matches(std::size_t cls, std::size_t size) noexcept {
    for (std::size_t align = MIN_ALIGN; align <= SMALL_MAX_ALIGN; align *= 2) {
        if (class_for(size, align) == cls) return true;
    }
    return false;
}

void check_size(bool matches) noexcept {
    if (!matches) {
        abort_with(
            "dftracer-utils memory: sized free does not match the allocated "
            "size\n");
    }
}
#endif

void* map_aligned(std::size_t bytes) noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    if (take_map_failure()) {
        note_refused(Refused::Map);
        return nullptr;
    }
#endif
    std::size_t total = bytes + HEAP_SPAN_SIZE;
    void* raw = os_mmap(nullptr, total, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANON, -1, 0);
    if (raw == MAP_FAILED) {
        note_refused(Refused::Map);
        return nullptr;
    }
    std::uintptr_t start = addr(raw);
    std::uintptr_t base = (start + SPAN_MASK) & ~SPAN_MASK;
    if (base > start) {
        os_munmap(raw, base - start);
    }
    std::uintptr_t tail = start + total - (base + bytes);
    if (tail > 0) {
        os_munmap(reinterpret_cast<void*>(base + bytes), tail);
    }
    return reinterpret_cast<void*>(base);
}

// With transparent huge pages set to "madvise", the common default, Linux
// backs a range with 2 MiB pages only when asked. The advice is a hint: a
// kernel without it, or a full huge page pool, leaves 4 KiB pages.
void advise_huge_pages([[maybe_unused]] void* base,
                       [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__linux__) && defined(MADV_HUGEPAGE)
    os_madvise(base, bytes, MADV_HUGEPAGE);
#endif
}

// The counters charge a span's pages as they are handed out. With transparent
// huge pages set to "always", a touched page could back 2 MiB they never saw.
void advise_small_pages([[maybe_unused]] void* base,
                        [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__linux__) && defined(MADV_NOHUGEPAGE)
    os_madvise(base, bytes, MADV_NOHUGEPAGE);
#endif
}

void charge_reserved(std::size_t n, bool grow) noexcept {
    const auto delta = static_cast<std::ptrdiff_t>(n);
    g_heap_reserved.fetch_add(grow ? delta : -delta, std::memory_order_relaxed);
}

std::atomic<std::size_t> g_reserved_peak{0};
std::atomic<std::size_t> g_used_peak{0};
std::atomic<std::size_t> g_mapped_total{0};
std::atomic<std::size_t> g_next_used_sample{0};

constexpr std::size_t USED_SAMPLE_BYTES = std::size_t{64} << 20;

void raise_peak(std::atomic<std::size_t>& peak, std::size_t value) noexcept {
    std::size_t seen = peak.load(std::memory_order_relaxed);
    while (seen < value && !peak.compare_exchange_weak(
                               seen, value, std::memory_order_relaxed)) {
    }
}

// The live total walks every pool and thread cache, so it is sampled.
void sample_used(std::size_t bytes) noexcept {
    const std::size_t total =
        g_mapped_total.fetch_add(bytes, std::memory_order_relaxed) + bytes;
    std::size_t next = g_next_used_sample.load(std::memory_order_relaxed);
    if (total < next ||
        !g_next_used_sample.compare_exchange_strong(
            next, total + USED_SAMPLE_BYTES, std::memory_order_relaxed))
        return;
    if (const auto live = attrib_live_total_if_ready())
        raise_peak(g_used_peak, static_cast<std::size_t>(
                                    std::max<std::ptrdiff_t>(*live, 0)) +
                                    bytes);
}

// Set while a fallible request runs on this thread, so a map it needs meets
// the fallible cap.
thread_local bool t_fallible = false;

template <bool On>
struct Fallible {};

template <>
struct Fallible<true> {
    Fallible() noexcept : was_(t_fallible) { t_fallible = true; }
    ~Fallible() { t_fallible = was_; }
    Fallible(const Fallible&) = delete;
    Fallible& operator=(const Fallible&) = delete;

   private:
    bool was_;
};

// Charges the bytes against the cap before they are backed, so two threads
// never back the same last bytes.
bool charge_cap(std::size_t bytes, const Limit& limit,
                BackCharge& out) noexcept {
    if (!charge_backing(bytes, limit, out)) return false;
    raise_peak(g_reserved_peak, page_reserved() + bytes);
    sample_used(bytes);
    return true;
}

std::uint64_t pack_heap(Heap* h, std::uint64_t tag) noexcept {
    return (tag << HEAP_TAG_SHIFT) | (addr(h) >> HEAP_ADDR_SHIFT);
}

Heap* heap_of(std::uint64_t packed) noexcept {
    return reinterpret_cast<Heap*>((packed & HEAP_ADDR_MASK)
                                   << HEAP_ADDR_SHIFT);
}

std::uint64_t tag_of(std::uint64_t packed) noexcept {
    return packed >> HEAP_TAG_SHIFT;
}

// Pops the head of a lock-free stack whose head packs a node and an ABA tag.
template <typename Node, typename From, typename Pack, typename NextOf>
Node* tagged_pop(std::atomic<std::uint64_t>& head, From from, Pack pack,
                 NextOf next_of) noexcept {
    std::uint64_t old = head.load(std::memory_order_acquire);
    while (true) {
        Node* n = from(old);
        if (n == nullptr) return nullptr;
        Node* next = next_of(n);
        if (head.compare_exchange_weak(old, pack(next, tag_of(old) + 1),
                                       std::memory_order_acquire,
                                       std::memory_order_acquire)) {
            return n;
        }
    }
}

Heap* pop_free_heap() noexcept {
    return tagged_pop<Heap>(g_free_heaps, heap_of, pack_heap, [](Heap* h) {
        return h->stack_next.load(std::memory_order_relaxed);
    });
}

void push_free_heap(Heap* h) noexcept {
    std::uint64_t old = g_free_heaps.load(std::memory_order_relaxed);
    do {
        h->stack_next.store(heap_of(old), std::memory_order_relaxed);
    } while (!g_free_heaps.compare_exchange_weak(
        old, pack_heap(h, tag_of(old) + 1), std::memory_order_release,
        std::memory_order_relaxed));
}

bool before_map(std::size_t bytes, BackCharge& charge);

// A thread's heap page is allocator bookkeeping, one per live thread and
// reused through g_free_heaps. It meets the cap as the request that needs it
// does: a fallible request gets null, an infallible one the fatal room
// fallible_cap() leaves under the hard cap.
Heap* make_heap() {
    BackCharge charge;
    if (!before_map(HEAP_PAGE_SIZE, charge)) return nullptr;
    void* raw = map_aligned(HEAP_PAGE_SIZE);
    if (raw == nullptr) {
        refund_backing(charge);
        return nullptr;
    }
    if ((addr(raw) >> HEAP_ADDR_SHIFT) > HEAP_ADDR_MASK) {
        abort_with("dftracer-utils memory: address space is above 56 bits\n");
    }
    auto* h = new (raw) Heap{};
    charge_reserved(HEAP_PAGE_SIZE, true);
    attrib_register(h->attrib);
    Heap* head = g_all_heaps.load(std::memory_order_relaxed);
    do {
        h->all_next = head;
    } while (!g_all_heaps.compare_exchange_weak(
        head, h, std::memory_order_release, std::memory_order_relaxed));
    g_heap_count.fetch_add(1, std::memory_order_relaxed);
    return h;
}

void push_chain(const Chain& c) noexcept {
    PageDesc* d = c.page;
    void* old = d->thread_free.load(std::memory_order_relaxed);
    do {
        store_link(c.tail, old);
    } while (!d->thread_free.compare_exchange_weak(
        old, c.head, std::memory_order_acq_rel, std::memory_order_relaxed));
    if (old != nullptr) return;
    // Only the push onto an empty list registers the page, so it is in the
    // inbox at most once.
    Heap* owner = span_of(d)->owner;
    PageDesc* head = owner->inbox.load(std::memory_order_relaxed);
    do {
        d->inbox_next = head;
    } while (!owner->inbox.compare_exchange_weak(
        head, d, std::memory_order_release, std::memory_order_relaxed));
}

void flush_remote(Heap& h) noexcept {
    for (std::uint32_t i = 0; i < h.chain_count; ++i) push_chain(h.chains[i]);
    h.chain_count = 0;
    h.remote_count = 0;
}

void remote_free(Heap& h, PageDesc* d, void* p) noexcept {
    Chain* c = nullptr;
    for (std::uint32_t i = h.chain_count; i-- > 0;) {
        if (h.chains[i].page == d) {
            c = &h.chains[i];
            break;
        }
    }
    if (c == nullptr) {
        c = &h.chains[h.chain_count++];
        *c = Chain{d, nullptr, nullptr};
    }
    store_link(p, c->head);
    c->head = p;
    if (c->tail == nullptr) c->tail = p;
    // A medium run can hold 1 MiB, so 64 of them waiting here on a thread that
    // frees little else keep the owner mapping new spans.
    if (++h.remote_count == REMOTE_BUFFER || d->kind != PageKind::Small) {
        flush_remote(h);
    }
}

void free_small_block(Heap& h, SpanHeader* s, std::size_t index,
                      void* p) noexcept;
void free_medium_run(Heap& h, SpanHeader* s, std::size_t index) noexcept;

bool drain_inbox(Heap& h) noexcept {
    if (h.inbox.load(std::memory_order_relaxed) == nullptr) return false;
    PageDesc* d = h.inbox.exchange(nullptr, std::memory_order_acq_rel);
    bool any = false;
    while (d != nullptr) {
        PageDesc* next = d->inbox_next;
        void* list =
            d->thread_free.exchange(nullptr, std::memory_order_acq_rel);
        SpanHeader* s = span_of(d);
        auto index = static_cast<std::size_t>(d - s->pages);
        while (list != nullptr) {
            void* following = load_link(list);
            if (d->kind == PageKind::Small) {
                free_small_block(h, s, index, list);
            } else {
                free_medium_run(h, s, index);
            }
            list = following;
            any = true;
        }
        d = next;
    }
    return any;
}

bool slow_path(Heap& h) noexcept {
    flush_remote(h);
    return drain_inbox(h);
}

std::uint64_t now_ms() noexcept;
void purge_heap(Heap& h, std::uint64_t now, std::uint64_t delay,
                std::size_t max_spans) noexcept;

void thread_exit(void* arg) {
    auto* h = static_cast<Heap*>(arg);
    flush_remote(*h);
    drain_inbox(*h);
    purge_heap(*h, now_ms(), 0, UNLIMITED);
    attrib_set_scope(h->attrib, GENERAL_POOL_ID);
    t_heap = nullptr;
    t_page_attrib = nullptr;
    push_free_heap(h);
}

// Blocks in the remote buffers of threads that did not survive the fork are
// lost, as are cache entries such a thread had popped and not pushed back. They
// stay mapped and counted in the child.
void after_fork_child() noexcept {
    Heap* own = t_heap;
    g_free_heaps.store(0, std::memory_order_relaxed);
    for (Cache& c : g_caches) c.busy.store(false, std::memory_order_relaxed);
    for (Heap* h = g_all_heaps.load(std::memory_order_acquire); h != nullptr;
         h = h->all_next) {
        if (h == own) continue;
        h->remote_count = 0;
        h->chain_count = 0;
        push_free_heap(h);
    }
}

void process_init() {
    vg_init();
    if (::pthread_key_create(&g_key, thread_exit) != 0 ||
        ::pthread_atfork(nullptr, nullptr, after_fork_child) != 0) {
        abort_with("dftracer-utils memory: cannot register thread hooks\n");
    }
}

// A thread that allocates after its key destructor ran lands here again and the
// destructor runs another round.
Heap* attach_heap() {
    ::pthread_once(&g_once, process_init);
    Heap* h = pop_free_heap();
    if (h == nullptr) h = make_heap();
    if (h == nullptr) return nullptr;
    t_heap = h;
    if (active_backend() == Backend::PageHeap) t_page_attrib = &h->attrib;
    if (::pthread_setspecific(g_key, h) != 0) {
        abort_with("dftracer-utils memory: cannot register thread heap\n");
    }
    drain_inbox(*h);
    return h;
}

Heap* local_heap_or_null() {
    if (t_heap == nullptr) [[unlikely]]
        return attach_heap();
    return t_heap;
}

// @p request is the size the abort names: the caller's request, or the heap
// page when there is none.
[[gnu::noinline]] Heap& attach_heap_or_die(std::size_t request) {
    Heap* h = attach_heap();
    if (h == nullptr) out_of_memory(request);
    return *h;
}

Heap& local_heap(std::size_t request = HEAP_PAGE_SIZE) {
    if (t_heap == nullptr) [[unlikely]]
        return attach_heap_or_die(request);
    return *t_heap;
}

std::uint64_t run_bits(std::size_t index, std::size_t n) noexcept {
    std::uint64_t ones =
        n >= 64 ? ~std::uint64_t{0} : (std::uint64_t{1} << n) - 1;
    return ones << index;
}

std::uint64_t now_ms() noexcept { return dstd::coarse_now_ns() / 1000000ULL; }

bool purge_range(void* p, std::size_t n) noexcept {
#if defined(__APPLE__)
    // MADV_FREE_REUSABLE leaves the pages in the resident size until the
    // kernel is short of memory, so a purge would not lower what the process
    // holds. A fresh mapping over the range frees them now.
    return os_mmap(p, n, PROT_READ | PROT_WRITE,
                   MAP_FIXED | MAP_PRIVATE | MAP_ANON, -1, 0) != MAP_FAILED;
#else
    return os_madvise(p, n, MADV_DONTNEED) == 0;
#endif
}

template <class Fn>
void for_each_page_run(std::uint64_t mask, Fn&& fn) noexcept {
    while (mask != 0) {
        auto first = static_cast<std::size_t>(std::countr_zero(mask));
        std::size_t last = first;
        while (last < PAGES_PER_SPAN && ((mask >> last) & 1) != 0) ++last;
        fn(first, last - first);
        mask &= ~run_bits(first, last - first);
    }
}

std::size_t purge_pages(SpanHeader* s, std::uint64_t mask) noexcept {
    std::size_t purged = 0;
    for_each_page_run(mask, [&](std::size_t first, std::size_t n) {
        if (purge_range(page_base(s, first), n * HEAP_PAGE_SIZE)) {
            const std::uint64_t bits = run_bits(first, n);
            s->purged_mask |= bits;
            idle_sub(
                static_cast<std::size_t>(std::popcount(s->dirty_mask & bits)) *
                HEAP_PAGE_SIZE);
            s->dirty_mask &= ~bits;
            purged += n;
        }
    });
    return purged;
}

// Backs the purged pages of a run about to be handed out. The cap counts a
// page only once it is backed, so here it can refuse the run.
bool back_pages(SpanHeader* s, std::size_t index, std::size_t n) {
    const std::uint64_t mask = run_bits(index, n) & s->purged_mask;
    if (mask == 0) return true;
    const std::size_t bytes =
        static_cast<std::size_t>(std::popcount(mask)) * HEAP_PAGE_SIZE;
    BackCharge charge;
    if (!before_map(bytes, charge)) return false;
    s->purged_mask &= ~mask;
    charge_reserved(bytes, true);
    return true;
}

std::size_t span_backed(const SpanHeader* s) noexcept {
    if (s->kind == SpanKind::Standard) {
        return HEAP_SPAN_SIZE -
               static_cast<std::size_t>(std::popcount(s->purged_mask)) *
                   HEAP_PAGE_SIZE;
    }
    return s->purged_mask != 0 ? HEAP_PAGE_SIZE : s->map_bytes;
}

void span_unlink(Heap& h, SpanHeader* s) noexcept {
    if (h.purge_cursor == s) h.purge_cursor = s->next;
    list_remove(h.spans, s);
}

std::uint64_t pack_span(const SpanHeader* s, std::uint64_t tag) noexcept {
    return (tag << HEAP_TAG_SHIFT) | (addr(s) >> HEAP_ADDR_SHIFT);
}

SpanHeader* span_from(std::uint64_t packed) noexcept {
    return reinterpret_cast<SpanHeader*>((packed & HEAP_ADDR_MASK)
                                         << HEAP_ADDR_SHIFT);
}

SpanHeader* stack_pop(std::atomic<std::uint64_t>& head) noexcept {
    return tagged_pop<SpanHeader>(
        head, span_from, pack_span, [](SpanHeader* s) {
            return s->cache_next.load(std::memory_order_relaxed);
        });
}

void stack_push(std::atomic<std::uint64_t>& head, SpanHeader* s) noexcept {
    std::uint64_t old = head.load(std::memory_order_relaxed);
    do {
        s->cache_next.store(span_from(old), std::memory_order_relaxed);
    } while (!head.compare_exchange_weak(old, pack_span(s, tag_of(old) + 1),
                                         std::memory_order_release,
                                         std::memory_order_relaxed));
}

bool stack_empty(const std::atomic<std::uint64_t>& head) noexcept {
    return span_from(head.load(std::memory_order_relaxed)) == nullptr;
}

SpanHeader* stack_take_all(std::atomic<std::uint64_t>& head) noexcept {
    std::uint64_t old = head.load(std::memory_order_relaxed);
    while (!head.compare_exchange_weak(old, pack_span(nullptr, tag_of(old) + 1),
                                       std::memory_order_acq_rel,
                                       std::memory_order_relaxed)) {
    }
    return span_from(old);
}

void stack_install(std::atomic<std::uint64_t>& head,
                   SpanHeader* list) noexcept {
    std::uint64_t old = head.load(std::memory_order_relaxed);
    while (!head.compare_exchange_weak(old, pack_span(list, tag_of(old) + 1),
                                       std::memory_order_release,
                                       std::memory_order_relaxed)) {
    }
}

SpanHeader* cache_pop(Cache& c) noexcept {
    SpanHeader* s = stack_pop(c.young);
    if (s == nullptr) s = stack_pop(c.old);
    if (s == nullptr) s = stack_pop(c.cold);
    return s;
}

void cache_put(std::size_t index, SpanHeader* s, std::size_t backed) noexcept {
    g_cache_reserved.fetch_add(static_cast<std::ptrdiff_t>(backed),
                               std::memory_order_relaxed);
    s->cached_since = now_ms();
    stack_push(g_caches[index].young, s);
    g_cache_live.fetch_or(std::uint64_t{1} << index, std::memory_order_acq_rel);
}

void cache_put_purged(std::size_t index, SpanHeader* s) noexcept {
    if (!purge_range(page_base(s, 1), s->map_bytes - HEAP_PAGE_SIZE)) {
        // Still backed, so it is counted even past the cap. Decay retries it.
        s->idle_counted = s->map_bytes - HEAP_PAGE_SIZE;
        g_large_idle.fetch_add(static_cast<std::ptrdiff_t>(s->idle_counted),
                               std::memory_order_relaxed);
        cache_put(index, s, s->map_bytes);
        return;
    }
    s->purged_mask = 1;
    g_cache_reserved.fetch_add(static_cast<std::ptrdiff_t>(HEAP_PAGE_SIZE),
                               std::memory_order_relaxed);
    uncharge_backed(s->map_bytes - HEAP_PAGE_SIZE);
    s->cached_since = now_ms();
    stack_push(g_caches[index].cold, s);
}

void cache_take_accounting(std::size_t backed) noexcept {
    g_cache_reserved.fetch_sub(static_cast<std::ptrdiff_t>(backed),
                               std::memory_order_relaxed);
}

void purge_entry(SpanHeader* s) noexcept {
    if (s->kind == SpanKind::Standard) {
        std::size_t n = purge_pages(s, ALL_PAGES_FREE & ~s->purged_mask);
        cache_take_accounting(n * HEAP_PAGE_SIZE);
        uncharge_backed(n * HEAP_PAGE_SIZE);
    } else if (s->purged_mask == 0 &&
               purge_range(page_base(s, 1), s->map_bytes - HEAP_PAGE_SIZE)) {
        s->purged_mask = 1;
        cache_take_accounting(s->map_bytes - HEAP_PAGE_SIZE);
        uncharge_backed(s->map_bytes - HEAP_PAGE_SIZE);
        large_idle_sub(s->idle_counted);
        s->idle_counted = 0;
    }
}

void shrink_large_idle() noexcept;

void decay_cache(std::size_t index, std::uint64_t now, std::uint64_t delay,
                 std::size_t budget) noexcept {
    Cache& c = g_caches[index];
    if (c.busy.exchange(true, std::memory_order_acquire)) return;
    // A put whose bit set lands before the clear has its push seen below.
    const std::uint64_t bit = std::uint64_t{1} << index;
    g_cache_live.fetch_and(~bit, std::memory_order_acq_rel);
    bool flipped = false;
    std::size_t done = 0;
    while (done < budget) {
        SpanHeader* e = stack_pop(c.old);
        if (e == nullptr) {
            if (flipped) break;
            flipped = true;
            SpanHeader* batch = stack_take_all(c.young);
            if (batch == nullptr) break;
            stack_install(c.old, batch);
            continue;
        }
        if (now - e->cached_since < delay) {
            stack_push(c.old, e);
            break;
        }
        purge_entry(e);
        stack_push(c.cold, e);
        ++done;
    }
    if (!stack_empty(c.young) || !stack_empty(c.old))
        g_cache_live.fetch_or(bit, std::memory_order_acq_rel);
    c.busy.store(false, std::memory_order_release);
    // A cap lowered while this class was held skipped it.
    if (index != 0 && large_idle_over_cap()) shrink_large_idle();
}

void decay_live_caches(std::uint64_t now, std::uint64_t delay,
                       std::size_t budget) noexcept {
    std::uint64_t live = g_cache_live.load(std::memory_order_acquire);
    while (live != 0) {
        auto i = static_cast<std::size_t>(std::countr_zero(live));
        live &= live - 1;
        decay_cache(i, now, delay, budget);
    }
}

// Purges warm cached large runs, oldest list first, until they fit their cap.
// A class whose cache another thread decays is left to that thread.
void shrink_large_idle() noexcept {
    for (std::size_t i = 1; i < CACHE_COUNT && large_idle_over_cap(); ++i) {
        Cache& c = g_caches[i];
        if (c.busy.exchange(true, std::memory_order_acquire)) continue;
        while (large_idle_over_cap()) {
            SpanHeader* e = stack_pop(c.old);
            if (e == nullptr) e = stack_pop(c.young);
            if (e == nullptr) break;
            purge_entry(e);
            if (e->purged_mask == 0) {
                // Still backed and counted, so a later pass retries it.
                stack_push(c.old, e);
                break;
            }
            stack_push(c.cold, e);
        }
        c.busy.store(false, std::memory_order_release);
    }
}

void purge_span_pages(SpanHeader* s, std::uint64_t now,
                      std::uint64_t delay) noexcept {
    std::uint64_t idle = s->free_mask & ~s->purged_mask;
    std::uint64_t mask = 0;
    while (idle != 0) {
        auto i = static_cast<std::size_t>(std::countr_zero(idle));
        idle &= idle - 1;
        // A page freed inside this purge can carry a later stamp than now.
        const std::uint64_t since = std::min(now, s->free_since[i]);
        if (now - since >= delay) mask |= std::uint64_t{1} << i;
    }
    if (mask != 0) {
        const std::size_t purged = purge_pages(s, mask) * HEAP_PAGE_SIZE;
        charge_reserved(purged, false);
        uncharge_backed(purged);
    }
}

void give_run(Heap& h, SpanHeader* s, std::size_t index,
              std::size_t n) noexcept;

// A class keeps its last page when the page empties, so a block freed and
// taken again does not move a page each time. Held one per class per heap, such
// pages add up with the thread count, and the idle cap does not see them. A
// page that stays empty from one purge to the next goes to the idle pool, and
// any empty page goes on a trim. Its pages field counts those purges and is
// reset each time the page empties again. A page relisted after it filled can
// sit in front of an empty one, so the whole list is walked. give_run can purge
// again from inside; that purge leaves the lists to this walk.
void retire_empty_pages(Heap& h, bool trim) noexcept {
    if (h.retiring) return;
    h.retiring = true;
    for (std::size_t cls = 0; cls < CLASS_COUNT; ++cls) {
        PageDesc* d = h.avail[cls];
        while (d != nullptr) {
            PageDesc* next = d->next;
            if (d->used == 0 && (trim || ++d->pages >= 2)) {
                list_remove(h.avail[cls], d);
                d->listed = false;
                d->kind = PageKind::Free;
                SpanHeader* s = span_of(d);
                give_run(h, s, static_cast<std::size_t>(d - s->pages), 1);
            }
            d = next;
        }
    }
    h.retiring = false;
}

void purge_heap(Heap& h, std::uint64_t now, std::uint64_t delay,
                std::size_t max_spans) noexcept {
    retire_empty_pages(h, delay == 0);
    SpanHeader* s = max_spans == UNLIMITED || h.purge_cursor == nullptr
                        ? h.spans
                        : h.purge_cursor;
    for (std::size_t visited = 0; s != nullptr && visited < max_spans;
         ++visited) {
        SpanHeader* next = s->next;
        purge_span_pages(s, now, delay);
        s = next;
    }
    h.purge_cursor = s;
}

void decay_step(Heap& h) noexcept {
    std::uint64_t now = now_ms();
    std::uint64_t delay = decay_ms();
    purge_heap(h, now, delay, PURGE_SPANS_PER_CALL);
    decay_live_caches(now, delay, CACHE_ENTRIES_PER_CALL);
}

// Past the cap, purge this heap's idle pages and then every cache entry that
// has sat idle for RELIEF_AGE_MS, at most once per RELIEF_INTERVAL_MS, so pages
// that a busy heap frees and takes again are not purged and faulted back.
// Other heaps purge their own when they next free. A heap that finds a cache
// busy skips it, so the one that holds it purges for all.
void relieve_idle(Heap& h) noexcept {
    std::uint64_t now = now_ms();
    if (now < h.relief_next) return;
    h.relief_next = now + RELIEF_INTERVAL_MS;
    purge_heap(h, now, RELIEF_AGE_MS, UNLIMITED);
    // Cached large runs have their own cap, so only the span cache gives here.
    if (idle_over_cap()) decay_cache(0, now, RELIEF_AGE_MS, UNLIMITED);
}

void stamp_free_pages(SpanHeader* s, std::size_t index, std::size_t n,
                      std::uint64_t now) noexcept {
    for (std::size_t i = index; i < index + n; ++i) s->free_since[i] = now;
}

void adopt_cached_span(Heap& h, SpanHeader* s) noexcept {
    std::size_t backed = span_backed(s);
    cache_take_accounting(backed);
    s->owner = &h;
    stamp_free_pages(s, 1, USABLE_PAGES, now_ms());
    list_push(h.spans, s);
    charge_reserved(backed, true);
}

void cache_empty_span(Heap& h, SpanHeader* s) noexcept {
    span_unlink(h, s);
    std::size_t backed = span_backed(s);
    charge_reserved(backed, false);
    cache_put(0, s, backed);
}

// Warm runs first: the own class, then up to WARM_LARGER_CLASSES larger
// classes, and only then a cold run of the own class. A larger run keeps its
// usable size and class.
constexpr std::size_t WARM_LARGER_CLASSES = 2;

SpanHeader* adopt_cached_run(std::size_t run) noexcept {
    const std::size_t own = large_class(run);
    const std::size_t last =
        std::min(own + WARM_LARGER_CLASSES, LARGE_CLASS_COUNT - 1);
    SpanHeader* s = nullptr;
    for (std::size_t c = own; s == nullptr && c <= last; ++c) {
        s = stack_pop(g_caches[1 + c].young);
        if (s == nullptr) s = stack_pop(g_caches[1 + c].old);
    }
    if (s == nullptr) {
        s = stack_pop(g_caches[1 + own].cold);
        if (s == nullptr) return nullptr;
        // A cold run backs its pages again, so it passes the cap as a map does.
        BackCharge charge;
        if (s->purged_mask != 0 &&
            !before_map(s->map_bytes - HEAP_PAGE_SIZE, charge)) {
            stack_push(g_caches[1 + own].cold, s);
            return nullptr;
        }
    }
    if (s->purged_mask != 0) {
        s->purged_mask = 0;
        cache_take_accounting(HEAP_PAGE_SIZE);
    } else {
        cache_take_accounting(s->map_bytes);
    }
    large_idle_sub(s->idle_counted);
    s->idle_counted = 0;
    charge_reserved(s->map_bytes, true);
    return s;
}

bool run_cacheable(const SpanHeader* s) noexcept {
    return s->kind == SpanKind::Large &&
           s->map_bytes == HEAP_PAGE_SIZE + s->usable;
}

void trim_dormant_heaps(std::uint64_t now) noexcept {
    Heap* held = nullptr;
    for (std::size_t n = page_heap_count(); n > 0; --n) {
        Heap* h = pop_free_heap();
        if (h == nullptr) break;
        h->stack_next.store(held, std::memory_order_relaxed);
        held = h;
    }
    for (Heap* h = held; h != nullptr;
         h = h->stack_next.load(std::memory_order_relaxed)) {
        drain_inbox(*h);
        purge_heap(*h, now, 0, UNLIMITED);
    }
    while (held != nullptr) {
        Heap* next = held->stack_next.load(std::memory_order_relaxed);
        push_free_heap(held);
        held = next;
    }
}

void trim_all(std::uint64_t now) noexcept {
    if (t_heap != nullptr) {
        flush_remote(*t_heap);
        drain_inbox(*t_heap);
        purge_heap(*t_heap, now, 0, UNLIMITED);
    }
    trim_dormant_heaps(now);
    for (Cache& c : g_caches) {
        for (std::atomic<std::uint64_t>* stack : {&c.young, &c.old}) {
            while (SpanHeader* e = stack_pop(*stack)) {
                purge_entry(e);
                stack_push(c.cold, e);
            }
        }
    }
}

void trim_own_heap(std::uint64_t now) noexcept {
    if (t_heap == nullptr) return;
    flush_remote(*t_heap);
    drain_inbox(*t_heap);
    purge_heap(*t_heap, now, 0, UNLIMITED);
}

void trim_decayed(std::uint64_t now) noexcept {
    std::uint64_t delay = decay_ms();
    if (t_heap != nullptr) {
        flush_remote(*t_heap);
        drain_inbox(*t_heap);
        purge_heap(*t_heap, now, delay, UNLIMITED);
    }
    decay_live_caches(now, delay, UNLIMITED);
}

// Purges cached entries, old before young, until `want` backed bytes are gone.
// A cache held by a decay pass is skipped.
std::size_t purge_cached(std::size_t want) noexcept {
    std::size_t freed = 0;
    for (bool young : {false, true}) {
        for (std::size_t i = 0; i < CACHE_COUNT && freed < want; ++i) {
            Cache& c = g_caches[i];
            if (c.busy.exchange(true, std::memory_order_acquire)) continue;
            std::atomic<std::uint64_t>& stack = young ? c.young : c.old;
            while (freed < want) {
                SpanHeader* e = stack_pop(stack);
                if (e == nullptr) break;
                std::size_t backed = span_backed(e);
                purge_entry(e);
                freed += backed - span_backed(e);
                stack_push(c.cold, e);
            }
            c.busy.store(false, std::memory_order_release);
        }
    }
    // A cap lowered while a class was held here skipped it.
    if (large_idle_over_cap()) shrink_large_idle();
    return freed;
}

// Backed bytes are page_reserved(): mapped bytes less purged pages. Purges only
// when the map would pass the budget. On true the bytes are charged; a caller
// whose backing then fails gives @p charge to refund_backing(). @p limit gets
// the caps the backing met, its retry after a purge included.
bool before_map(std::size_t bytes, BackCharge& charge, Limit& limit) {
    limit = limit_for(t_fallible);
    std::size_t budget = map_budget();
    if (budget != 0) {
        std::size_t backed = page_reserved();
        if (backed + bytes > budget) {
            std::size_t freed = purge_cached(backed + bytes - budget);
            g_budget_purged.fetch_add(freed, std::memory_order_relaxed);
        }
    }
    if (!charge_cap(bytes, limit, charge)) {
        // Cached runs no one uses still count as backed: give them back
        // before a map is refused.
        const std::size_t past = past_limit(bytes, limit);
        if (past != 0 && purge_cached(past) == 0) return false;
        if (!charge_cap(bytes, limit, charge)) return false;
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::BackChecked);
#endif
    return true;
}

bool before_map(std::size_t bytes, BackCharge& charge) {
    Limit limit;
    return before_map(bytes, charge, limit);
}

// A fresh span counts only its header page: the other pages are untouched,
// so they start purged and take_run backs them when it hands them out.
SpanHeader* new_span(Heap& h, bool may_map) {
    SpanHeader* s = cache_pop(g_caches[0]);
    if (s != nullptr) {
        adopt_cached_span(h, s);
    } else {
        BackCharge charge;
        Limit limit;
        if (!may_map || !before_map(HEAP_PAGE_SIZE, charge, limit))
            return nullptr;
        void* base = map_aligned(HEAP_SPAN_SIZE);
        if (base == nullptr) {
            refund_backing(charge);
            return nullptr;
        }
        // Huge pages stay on under the default cap, because the advice slows
        // large frames. Only a cap the caller set pays for it, or a job budget
        // so small that 2 MiB per heap would pass it.
        if (explicit_hard_cap() != 0 ||
            g_idle_cap.load(std::memory_order_relaxed) <
                static_cast<std::ptrdiff_t>(IDLE_BACKED_CAP))
            advise_small_pages(base, HEAP_SPAN_SIZE);
        s = new (base) SpanHeader{};
        s->owner = &h;
        s->kind = SpanKind::Standard;
        s->map_bytes = HEAP_SPAN_SIZE;
        s->free_mask = ALL_PAGES_FREE;
        s->purged_mask = ALL_PAGES_FREE;
        s->free_pages = static_cast<std::uint32_t>(USABLE_PAGES);
        stamp_free_pages(s, 1, USABLE_PAGES, now_ms());
        asan_poison(page_base(s, 1), USABLE_PAGES * HEAP_PAGE_SIZE);
        vg_noaccess(page_base(s, 1), USABLE_PAGES * HEAP_PAGE_SIZE);
        list_push(h.spans, s);
        charge_reserved(HEAP_PAGE_SIZE, true);
    }
    decay_step(h);
    return s;
}

struct Run {
    SpanHeader* span;
    std::size_t index;
};

bool find_run(std::uint64_t free_mask, std::size_t n, std::size_t step,
              std::size_t& index) noexcept {
    for (std::size_t i = 0; i + n <= PAGES_PER_SPAN; i += step) {
        std::uint64_t bits = run_bits(i, n);
        if ((free_mask & bits) == bits) {
            index = i;
            return true;
        }
    }
    return false;
}

bool take_run(Heap& h, SpanHeader* s, std::size_t index, std::size_t n) {
    if (!back_pages(s, index, n)) return false;
    const std::uint64_t bits = run_bits(index, n);
    idle_sub(static_cast<std::size_t>(std::popcount(s->dirty_mask & bits)) *
             HEAP_PAGE_SIZE);
    s->dirty_mask &= ~bits;
    s->free_mask &= ~run_bits(index, n);
    s->free_pages -= static_cast<std::uint32_t>(n);
    if (s->free_pages == 0) span_unlink(h, s);
    return true;
}

void give_run(Heap& h, SpanHeader* s, std::size_t index,
              std::size_t n) noexcept {
    s->free_mask |= run_bits(index, n);
    s->dirty_mask |= run_bits(index, n);
    idle_add(n * HEAP_PAGE_SIZE);
    asan_poison(page_base(s, index), n * HEAP_PAGE_SIZE);
    vg_noaccess(page_base(s, index), n * HEAP_PAGE_SIZE);
    stamp_free_pages(s, index, n, now_ms());
    if (s->free_pages == 0) list_push(h.spans, s);
    s->free_pages += static_cast<std::uint32_t>(n);
    if (s->free_pages == USABLE_PAGES) {
        if (h.spans != s || s->next != nullptr) cache_empty_span(h, s);
        decay_step(h);
    }
    if (idle_over_cap()) relieve_idle(h);
}

// Sets `refused` when the cap refused to back a free run that fits.
bool find_in_spans(Heap& h, std::size_t n, std::size_t step, Run& run,
                   bool& refused) {
    std::size_t index = 0;
    for (bool backed : {true, false}) {
        for (SpanHeader* s = h.spans; s != nullptr; s = s->next) {
            if (s->free_pages < n) continue;
            std::uint64_t mask =
                backed ? s->free_mask & ~s->purged_mask : s->free_mask;
            if (!find_run(mask, n, step, index)) continue;
            if (take_run(h, s, index, n)) {
                run = {s, index};
                return true;
            }
            refused = true;
        }
    }
    return false;
}

// A fresh span's header page and the run it hands out meet one limit.
Run acquire_run(Heap& h, std::size_t n, std::size_t step) {
    const CapSnapshot snapshot;
    drain_inbox(h);
    Run run{};
    bool refused = false;
    if (find_in_spans(h, n, step, run, refused)) return run;
    if (slow_path(h) && find_in_spans(h, n, step, run, refused)) return run;
    // A fresh span would back as many pages as the cap just refused.
    SpanHeader* s = new_span(h, !refused);
    if (s == nullptr) return {};
    std::size_t index = 0;
    find_run(s->free_mask, n, step, index);
    if (!take_run(h, s, index, n)) return {};
    return {s, index};
}

PageDesc* new_small_page(Heap& h, std::size_t cls) {
    Run r = acquire_run(h, 1, 1);
    if (r.span == nullptr) return nullptr;
    PageDesc* d = &r.span->pages[r.index];
    d->free_list = nullptr;
    d->used = 0;
    d->bump = 0;
    d->pages = 0;
    d->capacity = SMALL_LAYOUTS[cls].capacity;
    d->ids = page_ids(r.span, r.index, SMALL_LAYOUTS[cls]);
    asan_unpoison(page_base(r.span, r.index), SMALL_LAYOUTS[cls].side);
    vg_define(page_base(r.span, r.index), SMALL_LAYOUTS[cls].side);
    d->cls = static_cast<std::uint8_t>(cls);
    d->kind = PageKind::Small;
    d->listed = true;
    list_push(h.avail[cls], d);
    return d;
}

// Out of line, so the fast path keeps no register for @p size.
template <bool Fatal>
[[gnu::noinline]] PageDesc* refill_small(Heap& h, std::size_t cls,
                                         std::size_t size) {
    slow_path(h);
    PageDesc* d = h.avail[cls];
    if (d == nullptr) d = new_small_page(h, cls);
    if constexpr (Fatal) {
        if (d == nullptr) out_of_memory(size);
    }
    return d;
}

template <bool Fixed, bool Fatal>
void* allocate_small(Heap& h, std::size_t size, std::size_t align,
                     std::uint16_t pool) {
    std::size_t cls = class_for(size, align);
    PageDesc* d = h.avail[cls];
    if (d == nullptr) [[unlikely]] {
        d = refill_small<Fatal>(h, cls, size);
        if (d == nullptr) return nullptr;
        // Read back, so no register keeps the class across the call.
        cls = d->cls;
    }
    const SmallLayout& layout = SMALL_LAYOUTS[cls];
    std::size_t block = layout.delta - ATTRIB_BLOCK;
    void* p;
    std::size_t slot;
    if (d->free_list != nullptr) {
        p = d->free_list;
        d->free_list = load_link(p);
        slot = slot_of(layout, p);
    } else {
        SpanHeader* s = span_of(d);
        std::size_t index = static_cast<std::size_t>(d - s->pages);
        slot = d->bump;
        p = page_base(s, index) + layout.side + slot * block;
        ++d->bump;
    }
    ++d->used;
    if (d->free_list == nullptr && d->bump == d->capacity) {
        list_remove(h.avail[cls], d);
        d->listed = false;
    }
    if constexpr (Fixed) {
        d->ids[slot] = pool;
        attrib_charge_to(h.attrib, pool, layout.delta);
    } else {
        d->ids[slot] = h.attrib.scope;
        attrib_charge(h.attrib, layout.delta);
    }
    asan_unpoison(p, size);
    vg_alloc(p, size, block);
    return p;
}

void free_small_block(Heap& h, SpanHeader* s, std::size_t index,
                      void* p) noexcept {
    PageDesc* d = &s->pages[index];
    std::size_t cls = d->cls;
    store_link(p, d->free_list);
    d->free_list = p;
    --d->used;
    if (!d->listed) {
        list_push(h.avail[cls], d);
        d->listed = true;
    } else if (d->used == 0) {
        if (d->prev == nullptr && d->next == nullptr) {
            d->pages = 0;
            return;
        }
        list_remove(h.avail[cls], d);
        d->listed = false;
        d->kind = PageKind::Free;
        give_run(h, s, index, 1);
    }
}

// Out of line so the small path's code and saved registers stay unchanged.
[[gnu::noinline]] void* allocate_medium(Heap& h, std::size_t size,
                                        std::size_t align) {
    std::size_t n =
        (std::max<std::size_t>(size, 1) + HEAP_PAGE_SIZE - 1) / HEAP_PAGE_SIZE;
    Run r = acquire_run(h, n, std::max<std::size_t>(align / HEAP_PAGE_SIZE, 1));
    if (r.span == nullptr) return nullptr;
    PageDesc* d = &r.span->pages[r.index];
    d->kind = PageKind::MediumHead;
    d->pages = static_cast<std::uint32_t>(n);
    d->size = size;
    d->pool_id = h.attrib.scope;
    attrib_charge(h.attrib, attrib_delta(n * HEAP_PAGE_SIZE));
    char* p = page_base(r.span, r.index);
    asan_unpoison(p, size);
    vg_alloc(p, size, n * HEAP_PAGE_SIZE);
    return p;
}

void free_medium_run(Heap& h, SpanHeader* s, std::size_t index) noexcept {
    PageDesc* d = &s->pages[index];
    std::size_t n = d->pages;
    d->kind = PageKind::Free;
    give_run(h, s, index, n);
}

// A refused cached run and the fresh map after it meet one limit.
[[gnu::noinline]] void* allocate_mapped(Heap& h, std::size_t size,
                                        std::size_t align) {
    const CapSnapshot snapshot;
    std::size_t offset = std::max(HEAP_PAGE_SIZE, align);
    if (size >
        std::numeric_limits<std::size_t>::max() - offset - 2 * HEAP_SPAN_SIZE) {
        note_refused(Refused::Size);
        return nullptr;
    }
    SpanKind kind = size <= LARGE_MAX ? SpanKind::Large : SpanKind::Huge;
    std::size_t run = kind == SpanKind::Large ? large_run(size)
                                              : round_up(size, HEAP_PAGE_SIZE);
    std::size_t bytes = offset + run;
    SpanHeader* s = nullptr;
    if (kind == SpanKind::Large && offset == HEAP_PAGE_SIZE) {
        s = adopt_cached_run(run);
    }
    if (s == nullptr) {
        BackCharge charge;
        if (!before_map(bytes, charge)) return nullptr;
        void* base = map_aligned(bytes);
        if (base == nullptr) {
            refund_backing(charge);
            return nullptr;
        }
        if (run >= HUGE_PAGE_RUN_MIN) advise_huge_pages(base, bytes);
        s = new (base) SpanHeader{};
        s->map_bytes = bytes;
        charge_reserved(bytes, true);
    } else {
        run = s->usable;
    }
    s->owner = &h;
    s->kind = kind;
    s->size = size;
    s->usable = run;
    s->pool_id = h.attrib.scope;
    attrib_direct(s->pool_id, static_cast<std::ptrdiff_t>(run), 1);
    if (kind == SpanKind::Large) decay_step(h);
    char* p = reinterpret_cast<char*>(s) + offset;
    // A huge run can be gigabytes, so only its slack is poisoned.
    std::size_t from = kind == SpanKind::Large ? 0 : (size & ~std::size_t{7});
    asan_poison(p + from, run - from);
    asan_unpoison(p, size);
    vg_alloc(p, size, run);
    return p;
}

// With no heap @p h the run is unmapped, never cached.
[[gnu::noinline]] void free_mapped(Heap* h, SpanHeader* s,
                                   [[maybe_unused]] std::size_t size,
                                   [[maybe_unused]] bool sized) noexcept {
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    if (sized) check_size(s->size == size);
#endif
    attrib_direct(s->pool_id, -static_cast<std::ptrdiff_t>(s->usable), -1);
    charge_reserved(s->map_bytes, false);
    char* user = reinterpret_cast<char*>(s) + (s->map_bytes - s->usable);
    vg_free(user, s->usable);
    if (h != nullptr && run_cacheable(s)) {
        asan_poison(user, s->usable);
        s->purged_mask = 0;
        const std::size_t index = 1 + large_class(s->usable);
        const std::size_t backed = s->map_bytes - HEAP_PAGE_SIZE;
        if (s->usable < LARGE_PURGE_SIZE && large_idle_take(backed)) {
            s->idle_counted = backed;
            cache_put(index, s, s->map_bytes);
            // A cap lowered between the take and the put missed this run.
            if (large_idle_over_cap()) shrink_large_idle();
        } else {
            cache_put_purged(index, s);
        }
        decay_step(*h);
        if (idle_over_cap()) relieve_idle(*h);
        return;
    }
    // Another mapping may land in the range, so its shadow must be clean.
    std::size_t from =
        s->kind == SpanKind::Large ? 0 : (s->size & ~std::size_t{7});
    asan_unpoison(user + from, s->usable - from);
    const std::size_t unmapped = s->map_bytes;
    os_munmap(s, unmapped);
    uncharge_backed(unmapped);
}

void check_align(std::size_t align) noexcept {
    if (align == 0 || (align & (align - 1)) != 0) {
        abort_with("dftracer-utils memory: alignment is not a power of two\n");
    }
    if (align > MAX_ALIGN) {
        abort_with("dftracer-utils memory: alignment is above 2 MiB\n");
    }
}

// With no heap @p me the block goes straight to its owner's inbox and its
// pool is credited directly.
void free_standard(Heap* me, SpanHeader* s, void* p,
                   [[maybe_unused]] std::size_t size,
                   [[maybe_unused]] bool sized) noexcept {
    std::size_t index = (addr(p) - addr(s)) / HEAP_PAGE_SIZE;
    PageDesc* d = &s->pages[index];
    bool small = d->kind == PageKind::Small;
    std::size_t bytes =
        small ? CLASS_SIZES[d->cls] : std::size_t{d->pages} * HEAP_PAGE_SIZE;
    asan_poison(p, bytes);
    vg_free(p, bytes);
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    if (sized) {
        check_size(small ? small_size_matches(d->cls, size) : d->size == size);
    }
#endif
    const std::uint16_t pool =
        small ? d->ids[slot_of(SMALL_LAYOUTS[d->cls], p)] : d->pool_id;
    if (me == nullptr) [[unlikely]] {
        attrib_direct(pool, -static_cast<std::ptrdiff_t>(bytes), -1);
        push_chain(Chain{d, p, p});
        return;
    }
    if (small) {
        attrib_credit(me->attrib, pool, SMALL_LAYOUTS[d->cls].delta);
    } else {
        attrib_credit(me->attrib, pool, attrib_delta(bytes));
    }
    if (s->owner != me) {
        remote_free(*me, d, p);
    } else if (small) {
        free_small_block(*me, s, index, p);
    } else {
        free_medium_run(*me, s, index);
    }
}

// A free never needs a heap page of its own: a cold thread attaches one
// within the fallible cap, and one the cap refuses frees with none.
void release(void* p, std::size_t size, bool sized) noexcept {
    if (p == nullptr) return;
    Heap* me = t_heap;
    if (me == nullptr) [[unlikely]] {
        const Fallible<true> fallible;
        me = attach_heap();
    }
    SpanHeader* s = span_of(p);
    if (s->kind != SpanKind::Standard) {
        free_mapped(me, s, size, sized);
    } else {
        free_standard(me, s, p, size, sized);
    }
}

std::size_t medium_pages(std::size_t size) noexcept {
    return (std::max<std::size_t>(size, 1) + HEAP_PAGE_SIZE - 1) /
           HEAP_PAGE_SIZE;
}

std::uint16_t pool_of(SpanHeader* s, void* p) noexcept {
    if (s->kind != SpanKind::Standard) return s->pool_id;
    PageDesc* d = &s->pages[(addr(p) - addr(s)) / HEAP_PAGE_SIZE];
    if (d->kind == PageKind::Small) {
        return d->ids[slot_of(SMALL_LAYOUTS[d->cls], p)];
    }
    return d->pool_id;
}

bool fits_in_place(SpanHeader* s, void* p, std::size_t size,
                   std::size_t align) noexcept {
    if ((addr(p) & (align - 1)) != 0) return false;
    bool small = size <= SMALL_MAX && align <= SMALL_MAX_ALIGN;
    bool medium = !small && size <= MEDIUM_MAX && align <= MEDIUM_MAX;
    if (s->kind == SpanKind::Standard) {
        PageDesc* d = &s->pages[(addr(p) - addr(s)) / HEAP_PAGE_SIZE];
        if (d->kind == PageKind::Small) {
            return small && class_for(size, align) == d->cls;
        }
        return medium && medium_pages(size) == d->pages;
    }
    if (small || medium) return false;
    if (s->kind == SpanKind::Large) {
        return size <= LARGE_MAX && large_run(size) == s->usable;
    }
    return size > LARGE_MAX && round_up(size, HEAP_PAGE_SIZE) == s->usable;
}

std::size_t capacity_of(SpanHeader* s, void* p) noexcept {
    if (s->kind != SpanKind::Standard) return s->usable;
    PageDesc* d = &s->pages[(addr(p) - addr(s)) / HEAP_PAGE_SIZE];
    return d->kind == PageKind::Small ? CLASS_SIZES[d->cls]
                                      : std::size_t{d->pages} * HEAP_PAGE_SIZE;
}

void resize_in_place(SpanHeader* s, void* p, std::size_t old_size,
                     std::size_t new_size) noexcept {
    if (s->kind != SpanKind::Standard) {
        s->size = new_size;
    } else {
        PageDesc* d = &s->pages[(addr(p) - addr(s)) / HEAP_PAGE_SIZE];
        if (d->kind != PageKind::Small) d->size = new_size;
    }
    std::size_t from = std::min(old_size, new_size) & ~std::size_t{7};
    asan_poison(static_cast<char*>(p) + from,
                round_up(std::max(old_size, new_size), 8) - from);
    asan_unpoison(p, new_size);
    vg_resize(p, old_size, new_size);
}

template <bool Fatal>
void* finish_allocate(void* p, std::size_t size) {
    if constexpr (Fatal) {
        if (p == nullptr) [[unlikely]]
            out_of_memory(size);
    }
    return p;
}

// The calling thread's heap; null only for a fallible call with none.
template <bool Fatal>
Heap* heap_for(std::size_t request) {
    if constexpr (Fatal)
        return &local_heap(request);
    else
        return local_heap_or_null();
}

template <bool Fatal>
void* allocate_on(Heap& h, std::size_t size, std::size_t align) {
    if (size <= SMALL_MAX && align <= SMALL_MAX_ALIGN) {
        return allocate_small<false, Fatal>(h, size, align, 0);
    }
    if (size <= MEDIUM_MAX && align <= MEDIUM_MAX) {
        return finish_allocate<Fatal>(allocate_medium(h, size, align), size);
    }
    return finish_allocate<Fatal>(allocate_mapped(h, size, align), size);
}

template <bool Fatal>
void* allocate_on_to(Heap& h, std::size_t size, std::size_t align,
                     std::uint16_t pool) {
    if (size <= SMALL_MAX && align <= SMALL_MAX_ALIGN) {
        return allocate_small<true, Fatal>(h, size, align, pool);
    }
    ScopeOverride scope{h.attrib, pool};
    if (size <= MEDIUM_MAX && align <= MEDIUM_MAX) {
        return finish_allocate<Fatal>(allocate_medium(h, size, align), size);
    }
    return finish_allocate<Fatal>(allocate_mapped(h, size, align), size);
}

// A cold thread's heap page and its first block meet one cap read.
template <bool Fatal, bool To>
[[gnu::noinline]] void* allocate_cold(std::size_t size, std::size_t align,
                                      std::uint16_t pool) {
    const CapSnapshot snapshot;
    Heap* hp = heap_for<Fatal>(size);
    if (!Fatal && hp == nullptr) return nullptr;
    if constexpr (To) return allocate_on_to<Fatal>(*hp, size, align, pool);
    return allocate_on<Fatal>(*hp, size, align);
}

template <bool Fatal>
void* allocate_in(std::size_t size, std::size_t align) {
    check_align(align);
    [[maybe_unused]] const Fallible<!Fatal> fallible;
    Heap* hp = t_heap;
    if (hp == nullptr) [[unlikely]]
        return allocate_cold<Fatal, false>(size, align, 0);
    return allocate_on<Fatal>(*hp, size, align);
}

template <bool Fatal>
void* allocate_in_to(std::size_t size, std::size_t align, std::uint16_t pool) {
    check_align(align);
    [[maybe_unused]] const Fallible<!Fatal> fallible;
    Heap* hp = t_heap;
    if (hp == nullptr) [[unlikely]]
        return allocate_cold<Fatal, true>(size, align, pool);
    return allocate_on_to<Fatal>(*hp, size, align, pool);
}

}  // namespace

void install_page_fork_hooks() noexcept {
    ::pthread_once(&g_once, process_init);
}

void* page_allocate(std::size_t size, std::size_t align) {
    return allocate_in<true>(size, align);
}

void* page_try_allocate(std::size_t size, std::size_t align) {
    return allocate_in<false>(size, align);
}

void* page_allocate_to(std::size_t size, std::size_t align,
                       std::uint16_t pool) {
    return allocate_in_to<true>(size, align, pool);
}

void* page_try_allocate_to(std::size_t size, std::size_t align,
                           std::uint16_t pool) {
    return allocate_in_to<false>(size, align, pool);
}

void page_deallocate(void* p) noexcept { release(p, 0, false); }

void page_deallocate(void* p, std::size_t size) noexcept {
    release(p, size, true);
}

void page_trim_thread() noexcept {
    const std::uint64_t now = now_ms();
    trim_own_heap(now);
    decay_live_caches(now, decay_ms(), UNLIMITED);
}

void page_trim(Mode mode) noexcept {
    std::uint64_t now = now_ms();
    if (mode == Mode::All) {
        trim_all(now);
    } else {
        trim_decayed(now);
    }
}

void* page_grow_huge(void* p, std::size_t size, std::size_t align) {
    check_align(align);
    SpanHeader* s = span_of(p);
    if (s->kind != SpanKind::Huge || size <= s->size) {
        abort_with(
            "dftracer-utils memory: block cannot grow as a huge block\n");
    }
#ifdef __linux__
    std::size_t offset = addr(p) - addr(s);
    if (size >
        std::numeric_limits<std::size_t>::max() - offset - 2 * HEAP_SPAN_SIZE) {
        note_refused(Refused::Size);
        return nullptr;
    }
    std::size_t old_bytes = s->map_bytes;
    std::size_t old_usable = s->usable;
    std::size_t old_size = s->size;
    std::size_t bytes = round_up(offset + size, HEAP_PAGE_SIZE);
    BackCharge charge;
    if (!before_map(bytes - old_bytes, charge)) return nullptr;
    asan_unpoison(p, old_usable);
    vg_free(p, old_usable);
    auto restore = [&] {
        asan_poison(static_cast<char*>(p) + round_up(old_size, 8),
                    old_usable - round_up(old_size, 8));
        vg_alloc(p, old_size, old_usable);
        vg_define(p, old_size);
    };
    void* moved = ::mremap(s, old_bytes, bytes, 0);
    if (moved == MAP_FAILED) {
        void* target = map_aligned(bytes);
        if (target == nullptr) {
            restore();
            refund_backing(charge);
            return nullptr;
        }
        moved = ::mremap(s, old_bytes, old_bytes, MREMAP_MAYMOVE | MREMAP_FIXED,
                         target);
        if (moved == MAP_FAILED) {
            os_munmap(target, bytes);
            restore();
            refund_backing(charge);
            note_refused(Refused::Map);
            return nullptr;
        }
    }
    auto* grown = static_cast<SpanHeader*>(moved);
    grown->map_bytes = bytes;
    grown->size = size;
    grown->usable = bytes - offset;
    asan_poison(reinterpret_cast<char*>(moved) + offset + round_up(size, 8),
                grown->usable - round_up(size, 8));
    charge_reserved(bytes - old_bytes, true);
    attrib_direct(grown->pool_id,
                  static_cast<std::ptrdiff_t>(grown->usable - old_usable), 0);
    char* user = reinterpret_cast<char*>(moved) + offset;
    vg_alloc(user, size, grown->usable);
    vg_define(user, old_size);
    return user;
#else
    void* grown;
    {
        const CapSnapshot snapshot;
        ScopeOverride scope{local_heap(size).attrib, s->pool_id};
        grown = page_try_allocate(size, align);
    }
    if (grown == nullptr) return nullptr;
    std::memcpy(grown, p, s->size);
    page_deallocate(p);
    return grown;
#endif
}

void* page_reallocate(void* p, std::size_t old_size, std::size_t new_size,
                      std::size_t align) {
    check_align(align);
    if (p == nullptr) return page_allocate(new_size, align);
    SpanHeader* s = span_of(p);
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    if (s->kind != SpanKind::Standard) {
        check_size(s->size == old_size);
    } else {
        PageDesc* d = &s->pages[(addr(p) - addr(s)) / HEAP_PAGE_SIZE];
        check_size(d->kind == PageKind::Small
                       ? small_size_matches(d->cls, old_size)
                       : d->size == old_size);
    }
#endif
    if (fits_in_place(s, p, new_size, align)) {
        resize_in_place(s, p, old_size, new_size);
        return p;
    }
    if (s->kind == SpanKind::Huge && new_size > s->size &&
        (addr(p) & (align - 1)) == 0) {
        void* grown = page_grow_huge(p, new_size, align);
        if (grown == nullptr) [[unlikely]]
            out_of_memory(new_size);
        return grown;
    }
    void* moved;
    {
        // A cold thread's heap page and the moved block meet one limit.
        const CapSnapshot snapshot;
        ScopeOverride scope{local_heap(new_size).attrib, pool_of(s, p)};
        moved = page_allocate(new_size, align);
    }
    // An unchecked build cannot trust old_size.
    std::memcpy(moved, p, std::min({old_size, new_size, capacity_of(s, p)}));
    page_deallocate(p, old_size);
    return moved;
}

std::size_t page_reserved() noexcept {
    const std::ptrdiff_t reserved =
        g_heap_reserved.load(std::memory_order_relaxed) +
        g_cache_reserved.load(std::memory_order_relaxed);
    return static_cast<std::size_t>(std::max<std::ptrdiff_t>(reserved, 0));
}

std::size_t page_reserved_peak() noexcept {
    return g_reserved_peak.load(std::memory_order_relaxed);
}

std::size_t page_used_peak() noexcept {
    return g_used_peak.load(std::memory_order_relaxed);
}

PageStats page_stats() noexcept {
    std::ptrdiff_t live = attrib_live_total();
    return {static_cast<std::size_t>(std::max<std::ptrdiff_t>(live, 0)),
            page_reserved()};
}

void page_set_idle_cap(std::size_t bytes) noexcept {
    g_idle_cap.store(static_cast<std::ptrdiff_t>(
                         std::clamp(bytes, IDLE_BACKED_MIN, IDLE_BACKED_CAP)),
                     std::memory_order_relaxed);
    // No floor: a large run purged at free costs one madvise, not a churn.
    g_large_idle_cap.store(
        static_cast<std::ptrdiff_t>(std::min(bytes, LARGE_IDLE_CAP)),
        std::memory_order_relaxed);
    shrink_large_idle();
}

std::size_t page_idle_backed() noexcept {
    return static_cast<std::size_t>(std::max<std::ptrdiff_t>(
        g_idle_backed.load(std::memory_order_relaxed) +
            g_large_idle.load(std::memory_order_relaxed),
        0));
}

std::size_t page_budget_purged() noexcept {
    return g_budget_purged.load(std::memory_order_relaxed);
}

std::size_t page_heap_count() noexcept {
    return g_heap_count.load(std::memory_order_relaxed);
}

void page_flush_remote() noexcept {
    if (t_heap != nullptr) flush_remote(*t_heap);
}

bool page_checks_enabled() noexcept {
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    return true;
#else
    return false;
#endif
}

AttribCache& page_attrib() { return local_heap().attrib; }

AttribCache& page_attrib(std::size_t request) {
    return local_heap(request).attrib;
}

AttribCache* page_try_attrib() noexcept {
    const Fallible<true> fallible;
    Heap* h = local_heap_or_null();
    return h == nullptr ? nullptr : &h->attrib;
}

std::size_t page_class_count() noexcept { return CLASS_COUNT; }

std::size_t page_class_size(std::size_t cls) noexcept {
    return CLASS_SIZES[cls];
}

std::size_t page_class_for(std::size_t size, std::size_t align) noexcept {
    return class_for(size, align);
}

}  // namespace dftracer::utils::memory::detail
