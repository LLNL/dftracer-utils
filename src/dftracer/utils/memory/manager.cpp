// SPDX-License-Identifier: MIT
#include <cxxabi.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/debug.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/os_map.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/settings.h>
#include <dlfcn.h>
#include <pthread.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <utility>

#if defined(__SANITIZE_THREAD__)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#endif
#endif

namespace dftracer::utils::memory::detail {

namespace {

#if defined(DFTRACER_UTILS_MEMORY_TSAN)
// TSan does not model fences, so under TSan a seq_cst RMW on one shared word
// stands in for each fence.
std::atomic<std::uint32_t> fence_word{0};
#endif

inline void full_fence() noexcept {
#if defined(DFTRACER_UTILS_MEMORY_TSAN)
    fence_word.fetch_add(0, std::memory_order_seq_cst);
#else
    std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
}

constexpr std::uint32_t STATE_FREE = 0;
constexpr std::uint32_t STATE_OPEN = 1;
constexpr std::uint32_t STATE_CLOSED = 2;
constexpr std::uint32_t STATE_BUSY = 3;
// Its close still reads the slot, so no other pool may get it.
constexpr std::uint32_t STATE_CLOSING = 4;
// Open since before the fork that made this process.
constexpr std::uint32_t STATE_INHERITED = 5;

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t PATH_DEPTH = 64;
constexpr std::size_t REPORT_BYTES = 1024;
constexpr std::size_t TABLE_ALIGN = std::size_t{16} << 10;
constexpr std::size_t MAX_POSTS = 64;
constexpr std::size_t NAME_MAX_BYTES = 47;
constexpr std::uint64_t NO_WAITER = ~std::uint64_t{0};

constexpr std::uint32_t ENTRY_FREE = 0;
constexpr std::uint32_t ENTRY_BUSY = 1;
constexpr std::uint32_t ENTRY_ATTACHED = 2;

struct Admit {
    Status status;
    std::size_t shortfall;
    // An OverCap the pool tree would admit: other requests hold the cap room,
    // and a release gives it back.
    bool transient = false;
};

constexpr std::size_t POOL_LOCK = std::size_t{1} << 63;
static_assert(MAX_RESERVED < POOL_LOCK);
constexpr int LOCK_SPINS = 64;

// One past the highest external slot ever claimed; root_over() reads no slot
// above it.
std::atomic<std::size_t> g_external_fresh{0};

// Odd while a settings change stores the budget and the headrooms, so a
// reader takes both from one change.
std::atomic<std::uint64_t> g_settings_seq{0};

// Whether this thread's last failed Pool::reserve was a cap refusal that a
// release can end.
thread_local bool t_cap_wait = false;

// Whether the head of the wait queue waits for cap room. Only the grant pass
// writes it.
alignas(64) std::atomic<bool> g_cap_parked{false};

// The steady time before which retry_cap_wait() starts no pass. Never more
// than CAP_RETRY_MIN_MS past the clock, so a lost or old value, such as one a
// fork copied, skips at most one look of a waiter.
std::atomic<std::uint64_t> g_next_retry_ns{0};

// Since when every grant pass found no committed reservation and none was given
// back. The holder of the grant protocol owns it.
struct EmptyTree {
    bool open = false;
    std::uint64_t since_ms = 0;
};
EmptyTree g_empty_tree;

// Set by the release of a committed reservation while waiters are listed, so
// one that came and went between two passes counts as seen.
alignas(64) std::atomic<bool> g_released{false};

// The forks between the first process and this one.
std::atomic<std::uint32_t> g_forks{0};

// The low bits of the pool_ of a reservation name the process that made it, as
// its padding belongs to old clients. 0 is a process that was never forked, and
// the others repeat after 7 forks in a chain.
constexpr std::uintptr_t FORK_TAG = alignof(Pool) - 1;
std::uintptr_t fork_tag() noexcept {
    const std::uint32_t n = fork_count();
    return n == 0 ? 0 : 1 + (n - 1) % FORK_TAG;
}
Pool* untagged(Pool* held) noexcept {
    return reinterpret_cast<Pool*>(reinterpret_cast<std::uintptr_t>(held) &
                                   ~FORK_TAG);
}
Pool* tagged(Pool* held) noexcept {
    return reinterpret_cast<Pool*>(
        reinterpret_cast<std::uintptr_t>(untagged(held)) | fork_tag());
}

// Set in waiters_ in a forked child whose reservations g_own counts, so a
// release has one word to look at.
constexpr std::uint32_t FORKED = std::uint32_t{1} << 31;

// In a forked process, the cap bytes from before the fork that no one gave
// back, and the bytes of the reservations made or grown since. Mostly the
// first belong to threads it does not have, so no release gives them back.
std::atomic<std::size_t> g_inherited{0};
alignas(64) std::atomic<std::size_t> g_own{0};

// Never below 0: a tag that repeats takes inherited bytes for the child's own.
void sub_own(std::size_t bytes) noexcept {
    std::size_t own = g_own.load(std::memory_order_relaxed);
    while (!g_own.compare_exchange_weak(own, own - std::min(own, bytes),
                                        std::memory_order_relaxed)) {
    }
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_cap_stall_ms{constants::CAP_STALL_MS};
std::uint64_t cap_stall_ms() noexcept {
    return g_cap_stall_ms.load(std::memory_order_relaxed);
}
#else
constexpr std::uint64_t cap_stall_ms() noexcept {
    return constants::CAP_STALL_MS;
}
#endif

alignas(64) std::atomic<Manager*> g_manager{nullptr};
std::atomic<AttribCache*> g_attrib_caches{nullptr};
std::atomic<Reporter> g_reporter{nullptr};
std::atomic<bool> g_exit_check{false};
std::atomic<bool> g_exit_report{false};
std::atomic<std::uint16_t> g_exit_exempt{0};
std::atomic<bool> g_exit_hook{false};
std::atomic<bool> g_exit_ran{false};
constexpr std::size_t EXIT_HOOK_SLOTS = 8;
std::atomic<void (*)() noexcept> g_exit_hooks[EXIT_HOOK_SLOTS];
std::atomic<std::size_t> g_exit_hook_count{0};
constexpr std::size_t FORK_HOOK_SLOTS = 8;
std::atomic<void (*)() noexcept> g_fork_hooks[FORK_HOOK_SLOTS];
std::atomic<std::size_t> g_fork_hook_count{0};

void write_report(std::string_view text) noexcept {
    const char* data = text.data();
    std::size_t left = text.size();
    while (left > 0) {
        ssize_t n = ::write(STDERR_FILENO, data, left);
        if (n <= 0) break;
        data += n;
        left -= static_cast<std::size_t>(n);
    }
}

void report(std::string_view text) noexcept {
    Reporter reporter = g_reporter.load(std::memory_order_acquire);
    if (reporter == nullptr) {
        write_report(text);
    } else {
        reporter(text);
    }
}

// Nondecreasing in @p total, which the update with no lock inside one step
// relies on.
constexpr std::size_t quantize(std::size_t total) noexcept {
    if (total == 0) return 0;
    const std::size_t q = total < 16 * MIB   ? MIB
                          : total < 64 * MIB ? 4 * MIB
                                             : RESERVE_QUANTUM_MAX;
    // Rounds up to the power-of-two step with no sum past the result, so a
    // total at the bound is safe.
    return ((total - 1) | (q - 1)) + 1;
}
static_assert((RESERVE_QUANTUM_MAX & (RESERVE_QUANTUM_MAX - 1)) == 0);
static_assert(quantize(MAX_RESERVED) == MAX_RESERVED);

void raise(std::atomic<std::ptrdiff_t>& peak, std::ptrdiff_t value) noexcept {
    std::ptrdiff_t seen = peak.load(std::memory_order_relaxed);
    while (seen < value && !peak.compare_exchange_weak(
                               seen, value, std::memory_order_relaxed)) {
    }
}

constexpr std::size_t clamp_size(std::ptrdiff_t n) noexcept {
    return n > 0 ? static_cast<std::size_t>(n) : 0;
}

// The sum, or the largest size when it does not fit.
constexpr std::size_t add_sat(std::size_t a, std::size_t b) noexcept {
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    return b > ALL - a ? ALL : a + b;
}

struct Counts {
    std::ptrdiff_t bytes = 0;
    std::ptrdiff_t blocks = 0;

    static Counts from_word(std::int64_t word) noexcept {
        return {attrib_bytes(word), attrib_blocks(word)};
    }
    bool is_zero() const noexcept { return bytes == 0 && blocks == 0; }
    Counts& operator+=(Counts other) noexcept {
        bytes += other.bytes;
        blocks += other.blocks;
        return *this;
    }
};

// One count from a read before and a read after the walk over the places its
// parts can move to or come from. A part that moved during the walk then adds
// too few bytes or too many blocks, as attrib_move states.
constexpr Counts settle(Counts before, Counts after) noexcept {
    return {std::min(before.bytes, after.bytes),
            std::max(before.blocks, after.blocks)};
}

void count_read_probe() noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountRead);
#endif
}

// Calls @p fn with a pool id and the Counts of each entry of each thread. The
// caller settles the pools' own counters around it. A scope switch moves counts
// from the hot entry to another one, so the hot entry is read on both sides. A
// scope met only by the second read adds no bytes, because a free that the
// thread made before them can be in an entry the walk has passed.
template <class Fn>
void for_each_count(Fn&& fn) noexcept {
    const auto read = [](const AttribEntry& e) {
        const std::uint32_t id = e.id.load(std::memory_order_acquire);
        return std::pair{
            id, Counts::from_word(e.word.load(std::memory_order_acquire))};
    };
    count_read_probe();
    for (AttribCache* c = g_attrib_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->next.load(std::memory_order_relaxed)) {
        const auto [id, before] = read(c->hot);
        count_read_probe();
        for (const AttribEntry& e : c->entries) {
            const auto [entry_id, counts] = read(e);
            fn(entry_id, counts);
        }
        count_read_probe();
        const auto [now, after] = read(c->hot);
        if (now == id) {
            fn(id, settle(before, after));
        } else {
            fn(id, settle(before, {}));
            fn(now, settle({}, after));
        }
    }
    count_read_probe();
}

// A sum past the range counts as the whole range.
template <class Get>
std::size_t sum_slots(Get&& get) noexcept {
    std::size_t total = 0;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i)
        total = add_sat(total, get(i));
    return total;
}

std::size_t read_limit() noexcept {
    const std::size_t limit = read_process_limit();
    return limit != 0 ? limit : read_free_memory();
}

// True when the backed bytes, @p open admitted bytes and @p bytes more fit
// @p cap.
bool fits_beside_backed(std::size_t open, std::size_t bytes,
                        std::size_t cap) noexcept {
    const std::size_t backed = backed_total();
    return backed <= cap && open <= cap - backed &&
           bytes <= cap - backed - open;
}

}  // namespace

struct alignas(64) ReclaimEntry {
    std::atomic<std::uint32_t> state;
    std::atomic<std::uint32_t> generation;
    std::atomic<std::uint16_t> pool_id;
    std::atomic<std::size_t> reclaimable;
    std::atomic<std::size_t> requested;
};

struct alignas(64) ExternalEntry {
    std::atomic<std::uint32_t> state;
    std::atomic<std::size_t> counted;
    std::atomic<std::size_t> reported;
    std::uint8_t name_size;
    char name[NAME_MAX_BYTES + 1];
};

struct ManagerAccess {
    static Pool& slot(Manager& m, std::size_t id) noexcept {
        return m.table_[id];
    }
    // A constructor would write the atomics while a counter read walks them.
    static Pool* init_slot(Manager& m, std::size_t id) noexcept {
        Pool* p = &m.table_[id];
        p->id_ = static_cast<std::uint16_t>(id);
        return p;
    }
    static std::size_t slot_count(const Manager& m) noexcept {
        return m.fresh_.load(std::memory_order_acquire);
    }
    static std::size_t admitted(const Manager& m) noexcept {
        return m.admitted_.load(std::memory_order_relaxed);
    }
    static void mark_dirty(Manager& m) noexcept {
        if (!m.dirty_.load(std::memory_order_relaxed)) {
            m.dirty_.store(true, std::memory_order_relaxed);
        }
    }
    static const ExternalEntry& external_at(const Manager& m,
                                            std::size_t i) noexcept {
        return m.externals_[i];
    }
    static std::size_t counted_total(const Manager& m) noexcept;
    static std::size_t reported_total(const Manager& m) noexcept;
    static std::size_t root_over(const Manager& m, std::size_t budget,
                                 std::size_t extra, bool& past) noexcept;
    static std::size_t resolved_budget() noexcept;
    static void store_budget(Manager& m, std::size_t bytes) noexcept;
    // The budget and the spill headroom of one settings change.
    struct Settings {
        std::size_t budget = 0;
        std::size_t spill_headroom = 0;
    };
    static std::size_t headroom_of(std::size_t budget,
                                   std::size_t configured) noexcept;
    static bool read_settings(Manager& m, Settings& out) noexcept;
    static Settings settings(Manager& m) noexcept;
    static std::uint64_t begin_settings() noexcept;
    static void end_settings(std::uint64_t seq) noexcept;
    static std::size_t limit(Manager& m) noexcept;
    static void refresh(Manager& m, bool read_process) noexcept;
    static void apply(Manager& m, const Config& config) noexcept;
    static std::uint16_t top_of(Manager& m, std::uint16_t id) noexcept;
    static std::size_t post_requests(Manager& m, const Pool& caller,
                                     std::size_t shortfall,
                                     const ReclaimEntry* own) noexcept;
    static ReclaimEntry* claim_reclaimer(Manager& m) noexcept;
    static ExternalEntry* claim_external(Manager& m) noexcept;
    static std::uint16_t pop_free(Manager& m) noexcept;
    static void push_free(Manager& m, Pool& p) noexcept;
    static void repair_slots(Manager& m) noexcept;
    static Pool* claim(Manager& m) noexcept;
    static Pool* reap(Manager& m) noexcept;
    static Manager* create() noexcept;
    static std::ptrdiff_t exported_total(Manager& m) noexcept;
    static void exit_check() noexcept;
    static void report_sites(Manager& m, std::uint16_t pool) noexcept;
    static Status push_wait(Manager& m, ReserveWait& w) noexcept;
    static void wake(Manager& m) noexcept;
    static Status grant(Manager& m, std::uint64_t self) noexcept;
    static void grant_pass(Manager& m, std::uint64_t self,
                           Status& self_status) noexcept;
    static Status impossible(Manager& m, const ReserveWait& w, std::size_t cap,
                             const Settings& s) noexcept;
    static void refuse(Manager& m, ReserveWait& w, Status why,
                       std::uint64_t self, Status& self_status) noexcept;
    static bool forked(const Manager& m) noexcept {
        return (m.waiters_.load(std::memory_order_relaxed) & FORKED) != 0;
    }
    static bool reservation_open(const Manager& m) noexcept;
    static bool tree_empty(Manager& m) noexcept;
    static bool cap_stalled(Manager& m, const ReserveWait& w) noexcept;
    static Admit last_try(Manager& m, ReserveWait& w, Settings& s) noexcept;
    static void forget_waits(Manager& m) noexcept;
    static ReserveWait* merge_arrivals(ReserveWait* a, ReserveWait* b) noexcept;
    static ReserveWait* sort_arrivals(ReserveWait* list) noexcept;
};

struct PoolInternals {
    struct Snapshot {
        std::vector<std::ptrdiff_t> own_bytes;
        std::vector<std::ptrdiff_t> own_blocks;
        std::vector<std::ptrdiff_t> sub_bytes;
        std::vector<std::ptrdiff_t> sub_blocks;
    };

    static Snapshot snapshot(Manager& m);
    static void credit(Pool& p, std::ptrdiff_t bytes,
                       std::ptrdiff_t blocks) noexcept {
        p.live_.fetch_add(bytes, std::memory_order_release);
        p.blocks_.fetch_add(blocks, std::memory_order_release);
    }
    static Counts counters(const Pool& p) noexcept {
        return {p.live_.load(std::memory_order_acquire),
                p.blocks_.load(std::memory_order_acquire)};
    }
    static bool is_open(const Pool& p) noexcept {
        const std::uint32_t state = p.state_.load(std::memory_order_acquire);
        return state == STATE_OPEN || state == STATE_INHERITED;
    }
    static std::size_t peak_of(const Pool& p) noexcept {
        return clamp_size(p.peak_.load(std::memory_order_relaxed));
    }
    static std::vector<std::size_t> adopted_by(Manager& m, const Snapshot& s);
    // What one level of the pool tree meets besides its own limit: at the
    // root, the budget, beside the counted external bytes when `external`.
    struct Bound {
        bool is_root = false;
        std::size_t budget = 0;
        bool external = true;
    };
    static Status level_fits(Manager& m, const Pool& p, const Bound& bound,
                             std::size_t cur, std::size_t n, std::size_t slack,
                             std::size_t& shortfall) noexcept;
    static std::size_t lock(Pool& p) noexcept;
    static void unlock(Pool& p, std::size_t reserved) noexcept;
    static Admit grow(Manager& m, Pool& p, std::size_t n, std::size_t budget,
                      std::size_t slack) noexcept;
    static void shrink(Manager& m, Pool& p, std::size_t n) noexcept;
    static bool never_fits(Manager& m, const Pool& p, std::size_t bytes,
                           std::size_t budget, std::size_t slack) noexcept;
    static std::size_t slack_of(const Pool& p,
                                const ManagerAccess::Settings& s) noexcept {
        return p.reclaiming_.load(std::memory_order_relaxed) != 0
                   ? s.spill_headroom
                   : 0;
    }
    static Status admit_cap(Manager& m, std::size_t bytes,
                            std::size_t cap) noexcept;
    static Admit pool_verdict(Manager& m, const Pool& p, std::size_t bytes,
                              std::size_t budget, std::size_t slack) noexcept;
    static Admit add_capped(Manager& m, Pool& p, std::size_t bytes,
                            std::size_t cap, std::size_t budget,
                            std::size_t slack) noexcept;
    static Admit attempt(Manager& m, Pool& p, std::size_t bytes,
                         std::size_t cap,
                         const ManagerAccess::Settings& s) noexcept;
    static Admit attempt(Manager& m, Pool& p, std::size_t bytes) noexcept;
    static Admit reserve(Manager& m, Pool& p, std::size_t bytes,
                         const ReclaimEntry* own) noexcept;
    static void uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept;
    static std::ptrdiff_t charged(const Pool& p) noexcept {
        return p.charged_.load(std::memory_order_relaxed);
    }
    // The pool_ of a new reservation of @p bytes at @p p.
    static Pool* claim(Manager& m, Pool* p, std::size_t bytes) noexcept {
        if (!ManagerAccess::forked(m)) [[likely]]
            return p;
        return claim_forked(p, bytes);
    }
    static Pool* claim_forked(Pool* p, std::size_t bytes) noexcept;
    static void own_inherited(Pool*& held, std::size_t bytes) noexcept;
    static void sub_marked(Manager& m, Pool* held, std::size_t bytes,
                           std::uint32_t waiters) noexcept;
    static void sub_reserved(Pool* held, std::size_t bytes) noexcept;
    static Counts own_totals(Manager& m, std::uint16_t id) noexcept;
    static bool reapable(Manager& m, Pool& p) noexcept;
    static bool take_closed(Manager& m, Pool& p) noexcept;
    static void retire(Manager& m, Pool& p) noexcept;
    static void unlock_after_fork() noexcept;
    static void close(Pool& p, std::uint32_t generation) noexcept;
    static void report_leak(Manager& m, const Pool& p) noexcept;
    static std::size_t path(Manager& m, std::uint16_t id, char* out,
                            std::size_t capacity) noexcept;
};

PoolInternals::Snapshot PoolInternals::snapshot(Manager& m) {
    std::size_t n = ManagerAccess::slot_count(m);
    Snapshot s;
    s.own_bytes.assign(n, 0);
    s.own_blocks.assign(n, 0);
    s.sub_bytes.assign(n, 0);
    s.sub_blocks.assign(n, 0);
    // The sums hold the first read of the counters until the walk ends, because
    // an array of its own can be memory that this read counts.
    for (std::size_t i = 0; i < n; ++i) {
        const Counts before = counters(ManagerAccess::slot(m, i));
        s.sub_bytes[i] = before.bytes;
        s.sub_blocks[i] = before.blocks;
    }
    const auto add = [&](std::size_t id, Counts counts) {
        if (id >= n) return;
        s.own_bytes[id] += counts.bytes;
        s.own_blocks[id] += counts.blocks;
    };
    for_each_count(add);
    for (std::size_t i = 0; i < n; ++i) {
        add(i, settle({std::exchange(s.sub_bytes[i], 0),
                       std::exchange(s.sub_blocks[i], 0)},
                      counters(ManagerAccess::slot(m, i))));
    }
    for (std::size_t i = 0; i < n; ++i) {
        if (s.own_bytes[i] == 0 && s.own_blocks[i] == 0) continue;
        std::size_t a = i;
        for (std::size_t depth = 0; depth <= n; ++depth) {
            s.sub_bytes[a] += s.own_bytes[i];
            s.sub_blocks[a] += s.own_blocks[i];
            if (a == ROOT_POOL_ID) break;
            a = ManagerAccess::slot(m, a).parent_;
        }
    }
    for (std::size_t i = 0; i < n; ++i) {
        if (s.sub_bytes[i] > 0) {
            raise(ManagerAccess::slot(m, i).peak_, s.sub_bytes[i]);
        }
    }
    return s;
}

std::uint16_t ManagerAccess::pop_free(Manager& m) noexcept {
    std::uint64_t old = m.free_head_.load(std::memory_order_acquire);
    while (true) {
        auto id = static_cast<std::uint16_t>(old & 0xffff);
        if (id == 0) return 0;
        std::uint16_t next =
            m.table_[id].next_free_.load(std::memory_order_relaxed);
        std::uint64_t tag = (old >> 16) + 1;
        if (m.free_head_.compare_exchange_weak(old, (tag << 16) | next,
                                               std::memory_order_acquire,
                                               std::memory_order_acquire)) {
            return id;
        }
    }
}

void ManagerAccess::push_free(Manager& m, Pool& p) noexcept {
    std::uint64_t old = m.free_head_.load(std::memory_order_relaxed);
    do {
        p.next_free_.store(static_cast<std::uint16_t>(old & 0xffff),
                           std::memory_order_relaxed);
    } while (!m.free_head_.compare_exchange_weak(
        old, (((old >> 16) + 1) << 16) | p.id_, std::memory_order_release,
        std::memory_order_relaxed));
}

// In a forked child, which has one thread. Another thread of the parent can
// have held the lock of a slot, or been halfway through a claim, a close or a
// reuse of one, and nobody ends that here. The states that are left give the
// free slots and the children of each pool.
void ManagerAccess::repair_slots(Manager& m) noexcept {
    const auto add_one = [](std::atomic<std::uint32_t>& count) {
        count.store(count.load(std::memory_order_relaxed) + 1,
                    std::memory_order_relaxed);
    };
    const std::size_t n = slot_count(m);
    for (std::size_t i = 0; i < n; ++i) {
        Pool& p = m.table_[i];
        p.reserved_.store(
            p.reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK,
            std::memory_order_relaxed);
        p.children_.store(0, std::memory_order_relaxed);
        p.open_children_.store(0, std::memory_order_relaxed);
    }
    m.free_head_.fetch_and(~std::uint64_t{0xffff}, std::memory_order_relaxed);
    for (std::size_t i = n; i-- > GENERAL_POOL_ID;) {
        Pool& p = m.table_[i];
        const std::uint32_t state = p.state_.load(std::memory_order_relaxed);
        if (state == STATE_FREE || state == STATE_BUSY) {
            p.state_.store(STATE_FREE, std::memory_order_relaxed);
            push_free(m, *init_slot(m, i));
            continue;
        }
        Pool& parent = m.table_[p.parent_];
        add_one(parent.children_);
        if (state == STATE_CLOSING) {
            p.state_.store(STATE_CLOSED, std::memory_order_relaxed);
        } else if (state != STATE_CLOSED) {
            p.state_.store(STATE_INHERITED, std::memory_order_relaxed);
            add_one(parent.open_children_);
        }
    }
}

Pool* ManagerAccess::reap(Manager& m) noexcept {
    std::size_t n = slot_count(m);
    for (std::size_t i = GENERAL_POOL_ID + 1; i < n; ++i) {
        Pool& p = m.table_[i];
        if (p.state_.load(std::memory_order_relaxed) != STATE_CLOSED) continue;
        if (PoolInternals::take_closed(m, p)) return &p;
    }
    return nullptr;
}

Pool* ManagerAccess::claim(Manager& m) noexcept {
    if (std::uint16_t id = pop_free(m); id != 0) return &m.table_[id];
    std::uint32_t n = m.fresh_.load(std::memory_order_relaxed);
    while (n < POOL_SLOTS) {
        if (m.fresh_.compare_exchange_weak(n, n + 1,
                                           std::memory_order_acq_rel)) {
            return init_slot(m, n);
        }
    }
    return reap(m);
}

std::ptrdiff_t ManagerAccess::exported_total(Manager& m) noexcept {
    std::ptrdiff_t total = 0;
    std::size_t n = slot_count(m);
    for (std::size_t i = 0; i < n; ++i) {
        total += m.table_[i].exported_.load(std::memory_order_relaxed);
    }
    return total;
}

void ManagerAccess::report_sites(Manager& m, std::uint16_t pool) noexcept {
    struct Context {
        Manager* manager;
    } context{&m};
    debug_for_each_site(
        pool,
        [](void* raw, const DebugSite& group) noexcept {
            Manager& manager = *static_cast<Context*>(raw)->manager;
            char text[REPORT_BYTES];
            char where[REPORT_BYTES / 2];
            int n;
            if (group.site == 0) {
                n = std::snprintf(text, sizeof(text),
                                  "dftracer-utils memory: leak: other sites "
                                  "hold %zu bytes in %zu blocks\n",
                                  group.bytes, group.blocks);
            } else {
                std::size_t size = PoolInternals::path(
                    manager, group.pool, where, sizeof(where) - 1);
                where[size] = '\0';
                n = std::snprintf(text, sizeof(text),
                                  "dftracer-utils memory: leak: pool %s site "
                                  "0x%llx holds %zu bytes in %zu blocks\n",
                                  where,
                                  static_cast<unsigned long long>(group.site),
                                  group.bytes, group.blocks);
            }
            report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                                sizeof(text) - 1)});
        },
        &context);
}

constexpr std::size_t TOP_SITES = 20;
constexpr std::size_t TOP_PEAK_SITES = 25;

static void describe_site(std::uintptr_t site, char* out,
                          std::size_t capacity) {
    Dl_info info{};
    void* address = reinterpret_cast<void*>(site);
    if (::dladdr(address, &info) == 0) {
        std::snprintf(out, capacity, "0x%llx",
                      static_cast<unsigned long long>(site));
        return;
    }
    if (info.dli_sname != nullptr) {
        int status = 0;
        char* name =
            abi::__cxa_demangle(info.dli_sname, nullptr, nullptr, &status);
        std::snprintf(
            out, capacity, "%s+0x%llx",
            status == 0 && name != nullptr ? name : info.dli_sname,
            static_cast<unsigned long long>(
                site - reinterpret_cast<std::uintptr_t>(info.dli_saddr)));
        std::free(name);
        return;
    }
    std::snprintf(out, capacity, "%s+0x%llx",
                  info.dli_fname != nullptr ? info.dli_fname : "?",
                  static_cast<unsigned long long>(
                      site - reinterpret_cast<std::uintptr_t>(info.dli_fbase)));
}

static void report_top_sites(DebugRank rank) noexcept {
    const char* order = rank == DebugRank::Live   ? "live bytes"
                        : rank == DebugRank::Peak ? "peak bytes"
                                                  : "allocations";
    char text[REPORT_BYTES];
    int n = std::snprintf(
        text, sizeof(text),
        "dftracer-utils memory: top %zu sites by %s, allocations=%llu\n",
        TOP_SITES, order,
        static_cast<unsigned long long>(debug_allocation_count()));
    report({text, static_cast<std::size_t>(n)});
    debug_top_sites(
        TOP_SITES, rank,
        [](void*, const DebugSiteTotal& total) noexcept {
            char where[REPORT_BYTES / 2];
            describe_site(total.site, where, sizeof(where));
            char line[REPORT_BYTES];
            int len =
                std::snprintf(line, sizeof(line),
                              "dftracer-utils memory: site live=%zu peak=%zu "
                              "allocations=%zu %s\n",
                              total.live, total.peak, total.allocations, where);
            report({line, std::min<std::size_t>(static_cast<std::size_t>(len),
                                                sizeof(line) - 1)});
        },
        nullptr);
}

static void report_peak_sites() noexcept {
    struct Sum {
        std::size_t covered = 0;
    } sum;
    char lines[TOP_PEAK_SITES][REPORT_BYTES];
    std::size_t count = 0;
    struct Context {
        Sum* sum;
        char (*lines)[REPORT_BYTES];
        std::size_t* count;
    } context{&sum, lines, &count};
    DebugPeak peak = debug_top_sites_at_peak(
        TOP_PEAK_SITES,
        [](void* raw, const DebugSiteTotal& total) noexcept {
            auto& c = *static_cast<Context*>(raw);
            c.sum->covered += total.live;
            char where[REPORT_BYTES / 2];
            describe_site(total.site, where, sizeof(where));
            std::snprintf(c.lines[*c.count], REPORT_BYTES,
                          "dftracer-utils memory: peak site live=%zu "
                          "allocations=%zu %s\n",
                          total.live, total.allocations, where);
            ++*c.count;
        },
        &context);
    char text[REPORT_BYTES];
    int n = std::snprintf(
        text, sizeof(text),
        "dftracer-utils memory: at the process peak %zu live bytes, the top "
        "%zu sites hold %zu, blocks above 1 MiB hold %zu\n",
        peak.total, count, sum.covered, peak.big);
    report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                        sizeof(text) - 1)});
    for (std::size_t i = 0; i < count; ++i) {
        report(lines[i]);
    }
}

void ManagerAccess::exit_check() noexcept {
    if (g_exit_ran.exchange(true, std::memory_order_relaxed)) return;
    const bool check = g_exit_check.load(std::memory_order_relaxed);
    const bool summary = g_exit_report.load(std::memory_order_relaxed);
    const bool sites = debug_enabled();
    if (!check && !summary && !sites) return;
    std::size_t hooks = std::min(
        g_exit_hook_count.load(std::memory_order_acquire), EXIT_HOOK_SLOTS);
    while (hooks > 0) {
        void (*hook)() noexcept =
            g_exit_hooks[--hooks].load(std::memory_order_acquire);
        if (hook != nullptr) hook();
    }
    Manager& m = Manager::get();
    if (summary) {
        Stats st = m.stats();
        char line[REPORT_BYTES];
        int len = std::snprintf(
            line, sizeof(line),
            "dftracer-utils memory: peak=%zu live=%zu measured=%zu "
            "limit=%zu heap_peak=%zu used_peak=%zu idle_backed=%zu heaps=%zu\n",
            st.peak, st.live, st.measured, st.limit,
            active_backend() == Backend::PageHeap ? page_reserved_peak() : 0,
            active_backend() == Backend::PageHeap ? page_used_peak() : 0,
            active_backend() == Backend::PageHeap ? page_idle_backed() : 0,
            active_backend() == Backend::PageHeap ? page_heap_count() : 0);
        report({line, std::min<std::size_t>(static_cast<std::size_t>(len),
                                            sizeof(line) - 1)});
    }
    if (sites) {
        report_top_sites(DebugRank::Live);
        report_top_sites(DebugRank::Peak);
        report_top_sites(DebugRank::Allocations);
        report_peak_sites();
    }
    if (!check) return;
    debug_drain();
    debug_drain_held(DEBUG_ALL_POOLS);
    // A debug free can leave the calling thread system credit.
    if (active_backend() == Backend::System) system_return_credit();
    const std::uint16_t exempt = g_exit_exempt.load(std::memory_order_relaxed);
    std::ptrdiff_t live = attrib_live_total() - exported_total(m);
    if (exempt != 0) live -= PoolInternals::own_totals(m, exempt).bytes;
    bool leaked = m.leaked_.load(std::memory_order_relaxed);
    if (live == 0 && !leaked) return;
    char text[REPORT_BYTES];
    int n = std::snprintf(text, sizeof(text),
                          "dftracer-utils memory: exit check failed: %lld "
                          "live bytes not exported, pool leak flag %d\n",
                          static_cast<long long>(live), leaked ? 1 : 0);
    report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                        sizeof(text) - 1)});
    std::size_t slots = slot_count(m);
    for (std::size_t i = 0; i < slots; ++i) {
        const Counts held =
            PoolInternals::own_totals(m, static_cast<std::uint16_t>(i));
        if (held.is_zero() || i == exempt) continue;
        char where[REPORT_BYTES / 2];
        std::size_t size = PoolInternals::path(m, static_cast<std::uint16_t>(i),
                                               where, sizeof(where) - 1);
        where[size] = '\0';
        n = std::snprintf(text, sizeof(text),
                          "dftracer-utils memory: leak: pool %s holds %lld "
                          "bytes in %lld blocks\n",
                          where, static_cast<long long>(held.bytes),
                          static_cast<long long>(held.blocks));
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
    if (debug_enabled()) report_sites(m, DEBUG_ALL_POOLS);
    ::_Exit(constants::EXIT_CHECK_STATUS);
}

static void register_exit_hook() noexcept {
    if (!g_exit_hook.exchange(true, std::memory_order_relaxed)) {
        if (std::atexit([] { ManagerAccess::exit_check(); }) != 0) {
            abort_with("dftracer-utils memory: cannot register exit hook\n");
        }
    }
}

void set_exit_check(bool enabled) noexcept {
    g_exit_check.store(enabled, std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

bool exit_check_enabled() noexcept {
    return g_exit_check.load(std::memory_order_relaxed);
}

void rearm_exit_check() noexcept {
    if (std::atexit([] { ManagerAccess::exit_check(); }) != 0) {
        abort_with("dftracer-utils memory: cannot register exit hook\n");
    }
}

void exempt_from_exit_check(Pool& pool) noexcept {
    g_exit_exempt.store(PoolAccess::id(pool), std::memory_order_relaxed);
}

void set_exit_report(bool enabled) noexcept {
    g_exit_report.store(enabled, std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

std::uint32_t fork_count() noexcept {
    return g_forks.load(std::memory_order_relaxed);
}

void add_exit_hook(void (*hook)() noexcept) noexcept {
    std::size_t slot =
        g_exit_hook_count.fetch_add(1, std::memory_order_acq_rel);
    if (slot >= EXIT_HOOK_SLOTS) {
        abort_with("dftracer-utils memory: too many exit hooks\n");
    }
    g_exit_hooks[slot].store(hook, std::memory_order_release);
}

void add_fork_hook(void (*hook)() noexcept) noexcept {
    const std::size_t slot =
        g_fork_hook_count.fetch_add(1, std::memory_order_acq_rel);
    if (slot >= FORK_HOOK_SLOTS) {
        abort_with("dftracer-utils memory: too many fork hooks\n");
    }
    g_fork_hooks[slot].store(hook, std::memory_order_release);
}

namespace {

pthread_once_t g_fork_once = PTHREAD_ONCE_INIT;

void register_fork_hook() noexcept {
    if (::pthread_atfork(nullptr, nullptr, PoolInternals::unlock_after_fork) !=
        0) {
        abort_with("dftracer-utils memory: cannot register the fork hook\n");
    }
}

}  // namespace

void install_fork_hooks() noexcept {
    install_system_fork_hooks();
    install_page_fork_hooks();
    ::pthread_once(&g_fork_once, register_fork_hook);
}

// The fork hook is in place before the manager is published, so no fork can
// copy a pool lock that the child keeps. With no manager the hook does
// nothing.
Manager* ManagerAccess::create() noexcept {
    ::pthread_once(&g_fork_once, register_fork_hook);
    constexpr std::size_t entry_align = alignof(ReclaimEntry);
    std::size_t header =
        (sizeof(Manager) + TABLE_ALIGN - 1) & ~(TABLE_ALIGN - 1);
    std::size_t pools =
        (POOL_SLOTS * sizeof(Pool) + entry_align - 1) & ~(entry_align - 1);
    std::size_t bytes = header + pools +
                        RECLAIMER_SLOTS * sizeof(ReclaimEntry) +
                        EXTERNAL_SLOTS * sizeof(ExternalEntry);
    void* raw = os_mmap(nullptr, bytes, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANON, -1, 0);
    if (raw == MAP_FAILED) {
        abort_with("dftracer-utils memory: cannot map the pool table\n");
    }
    auto* m = new (raw) Manager;
    m->table_ = reinterpret_cast<Pool*>(static_cast<char*>(raw) + header);
    m->reclaimers_ = reinterpret_cast<ReclaimEntry*>(static_cast<char*>(raw) +
                                                     header + pools);
    m->externals_ = reinterpret_cast<ExternalEntry*>(
        reinterpret_cast<char*>(m->reclaimers_) +
        RECLAIMER_SLOTS * sizeof(ReclaimEntry));
    Pool* root = init_slot(*m, ROOT_POOL_ID);
    std::memcpy(root->name_, "root", 4);
    root->name_size_ = 4;
    root->generation_.store(1, std::memory_order_relaxed);
    root->state_.store(STATE_OPEN, std::memory_order_relaxed);
    Pool* general = init_slot(*m, GENERAL_POOL_ID);
    std::memcpy(general->name_, "general", 7);
    general->name_size_ = 7;
    general->parent_ = ROOT_POOL_ID;
    general->generation_.store(1, std::memory_order_relaxed);
    general->state_.store(STATE_OPEN, std::memory_order_relaxed);
    root->children_.store(1, std::memory_order_relaxed);
    root->open_children_.store(1, std::memory_order_relaxed);
    m->fresh_.store(GENERAL_POOL_ID + 1, std::memory_order_relaxed);

    Manager* expected = nullptr;
    if (!g_manager.compare_exchange_strong(expected, m,
                                           std::memory_order_acq_rel)) {
        os_munmap(raw, bytes);
        return expected;
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ManagerMade);
#endif
    if (exit_check_env()) set_exit_check(true);
    if (debug_enabled()) register_exit_hook();
    return m;
}

void attrib_register(AttribCache& cache) noexcept {
    AttribCache* head = g_attrib_caches.load(std::memory_order_relaxed);
    do {
        cache.next.store(head, std::memory_order_relaxed);
    } while (!g_attrib_caches.compare_exchange_weak(
        head, &cache, std::memory_order_release, std::memory_order_relaxed));
}

// Moves the counts @p word of @p from to where @p add puts them. A read during
// the move may show too few bytes or too many blocks, never the opposite: too
// many bytes refuse work that fits, and too few blocks give away the slot of a
// pool that still holds one. So new bytes and freed blocks leave the old place
// first, and the others leave it last.
template <class Add>
static void attrib_move(AttribEntry& from, std::int64_t word,
                        Add add) noexcept {
    const std::int64_t last =
        std::min<std::int64_t>(attrib_bytes(word), 0) +
        std::max<std::int64_t>(attrib_blocks(word), 0) * ATTRIB_BLOCK;
    from.word.store(last, std::memory_order_release);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountMoving);
#endif
    add();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountMoving);
#endif
    from.word.store(0, std::memory_order_release);
}

void attrib_flush(AttribEntry& entry) noexcept {
    std::int64_t word = entry.word.load(std::memory_order_relaxed);
    if (word == 0) return;
    Pool& p = ManagerAccess::slot(Manager::get(),
                                  entry.id.load(std::memory_order_relaxed));
    attrib_move(entry, word, [&] {
        PoolInternals::credit(p, attrib_bytes(word), attrib_blocks(word));
    });
}

void attrib_direct(std::uint16_t id, std::ptrdiff_t bytes,
                   std::ptrdiff_t blocks) noexcept {
    PoolInternals::credit(ManagerAccess::slot(Manager::get(), id), bytes,
                          blocks);
}

void attrib_switch(AttribEntry& entry, std::uint16_t id) noexcept {
    attrib_flush(entry);
    entry.id.store(id, std::memory_order_release);
}

// Pools whose ids share a home slot, such as a task pool and general, must not
// evict each other on every resume.
static AttribEntry& attrib_park_entry(AttribCache& cache,
                                      std::uint16_t id) noexcept {
    AttribEntry* empty = nullptr;
    for (std::size_t i = 0; i < ATTRIB_ENTRIES; ++i) {
        AttribEntry& e = cache.entries[(id + i) % ATTRIB_ENTRIES];
        if (e.id.load(std::memory_order_relaxed) == id) return e;
        if (!empty && e.word.load(std::memory_order_relaxed) == 0) empty = &e;
    }
    return empty ? *empty : cache.entries[id % ATTRIB_ENTRIES];
}

// Parks the hot counts in the leaving pool's entry instead of flushing, so a
// switch on the resume path does no atomic read-modify-write.
void attrib_set_scope(AttribCache& cache, std::uint16_t id) noexcept {
    AttribEntry& hot = cache.hot;
    std::int64_t word = hot.word.load(std::memory_order_relaxed);
    if (word != 0) {
        auto leaving =
            static_cast<std::uint16_t>(hot.id.load(std::memory_order_relaxed));
        AttribEntry& park = attrib_park_entry(cache, leaving);
        if (park.id.load(std::memory_order_relaxed) != leaving)
            attrib_switch(park, leaving);
        std::int64_t parked = park.word.load(std::memory_order_relaxed) + word;
        attrib_move(hot, word, [&] {
            park.word.store(parked, std::memory_order_release);
        });
        std::int64_t bytes = attrib_bytes(parked);
        if (bytes >= ATTRIB_FLUSH_BYTES || bytes <= -ATTRIB_FLUSH_BYTES)
            attrib_flush(park);
    }
    hot.id.store(id, std::memory_order_release);
    cache.scope = id;
    cache.tag_id = 0xffff;
}

std::optional<std::ptrdiff_t> attrib_live_total_if_ready() noexcept {
    if (g_manager.load(std::memory_order_acquire) == nullptr)
        return std::nullopt;
    return attrib_live_total();
}

std::ptrdiff_t attrib_live_total() noexcept {
    Manager& m = Manager::get();
    const std::size_t n = ManagerAccess::slot_count(m);
    const auto pools = [&] {
        Counts total;
        for (std::size_t i = 0; i < n; ++i)
            total += PoolInternals::counters(ManagerAccess::slot(m, i));
        return total;
    };
    const Counts before = pools();
    Counts cached;
    for_each_count([&](std::uint32_t, Counts counts) { cached += counts; });
    return cached.bytes + settle(before, pools()).bytes;
}

Manager& Manager::get() noexcept {
    Manager* m = g_manager.load(std::memory_order_acquire);
    if (m == nullptr) [[unlikely]]
        m = ManagerAccess::create();
    return *m;
}

Pool& Manager::root() noexcept { return table_[ROOT_POOL_ID]; }

Pool& Manager::general() noexcept { return table_[GENERAL_POOL_ID]; }

std::size_t ManagerAccess::resolved_budget() noexcept {
    const std::uint64_t resolved = resolve_spill_budget(0);
    return resolved >= std::numeric_limits<std::size_t>::max()
               ? std::numeric_limits<std::size_t>::max()
               : static_cast<std::size_t>(resolved);
}

// Inside begin_settings() and end_settings(). The caller resolves a zero
// before, so no reader sees a zero budget and no file is read in the change.
void ManagerAccess::store_budget(Manager& m, std::size_t bytes) noexcept {
    m.budget_.store(bytes, std::memory_order_release);
    set_map_budget(bytes);
}

std::size_t ManagerAccess::headroom_of(std::size_t budget,
                                       std::size_t configured) noexcept {
    if (configured != 0) return configured;
    std::uint64_t share = static_cast<std::uint64_t>(budget) / 100 *
                          constants::SPILL_HEADROOM_PERCENT;
    return static_cast<std::size_t>(
        std::max(share, constants::SPILL_HEADROOM_MIN_BYTES));
}

// False only when a change runs. A zero budget is resolved before the count is
// read, so both values come from one state. The data loads acquire the release
// stores of a change, so a load that sees a change's value makes the second
// count read see the change begin.
bool ManagerAccess::read_settings(Manager& m, Settings& out) noexcept {
    if (m.budget_.load(std::memory_order_relaxed) == 0) [[unlikely]] {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::BudgetUnset);
#endif
        m.budget();
    }
    const std::uint64_t seq = g_settings_seq.load(std::memory_order_acquire);
    if ((seq & 1) != 0) return false;
    const std::size_t budget = m.budget_.load(std::memory_order_acquire);
    const std::size_t headroom =
        m.spill_headroom_.load(std::memory_order_acquire);
    if (g_settings_seq.load(std::memory_order_relaxed) != seq) return false;
    out = {budget, headroom_of(budget, headroom)};
    return true;
}

// A change stores a few words and runs no call that waits, so the wait is
// short.
ManagerAccess::Settings ManagerAccess::settings(Manager& m) noexcept {
    Settings s;
    while (!read_settings(m, s)) ::sched_yield();
    return s;
}

// One change at a time: the count goes odd only from even.
std::uint64_t ManagerAccess::begin_settings() noexcept {
    std::uint64_t seq = g_settings_seq.load(std::memory_order_relaxed);
    while (true) {
        if ((seq & 1) != 0) {
            ::sched_yield();
            seq = g_settings_seq.load(std::memory_order_relaxed);
            continue;
        }
        if (g_settings_seq.compare_exchange_weak(seq, seq + 1,
                                                 std::memory_order_acquire,
                                                 std::memory_order_relaxed)) {
            return seq + 1;
        }
    }
}

void ManagerAccess::end_settings(std::uint64_t seq) noexcept {
    g_settings_seq.store(seq + 1, std::memory_order_release);
}

std::size_t Manager::budget() noexcept {
    std::size_t b = budget_.load(std::memory_order_relaxed);
    if (b != 0) return b;
    b = ManagerAccess::resolved_budget();
    std::size_t expected = 0;
    budget_.compare_exchange_strong(expected, b, std::memory_order_relaxed);
    b = budget_.load(std::memory_order_relaxed);
    set_map_budget(b);
    return b;
}

void Manager::set_budget(std::size_t bytes) noexcept {
    const std::size_t b = bytes != 0 ? bytes : ManagerAccess::resolved_budget();
    const std::uint64_t seq = ManagerAccess::begin_settings();
    ManagerAccess::store_budget(*this, b);
    ManagerAccess::end_settings(seq);
    ManagerAccess::mark_dirty(*this);
    ManagerAccess::wake(*this);
}

std::size_t Manager::limit_headroom() noexcept {
    std::size_t configured = limit_headroom_.load(std::memory_order_relaxed);
    if (configured != 0) return configured;
    std::uint64_t share =
        static_cast<std::uint64_t>(ManagerAccess::limit(*this)) / 100 *
        constants::LIMIT_HEADROOM_PERCENT;
    return static_cast<std::size_t>(
        std::max(share, constants::LIMIT_HEADROOM_MIN_BYTES));
}

std::size_t Manager::spill_headroom() noexcept {
    return ManagerAccess::settings(*this).spill_headroom;
}

std::size_t ManagerAccess::limit(Manager& m) noexcept {
    std::size_t limit = m.limit_.load(std::memory_order_relaxed);
    if (limit != 0) return limit;
    limit = read_limit();
    m.limit_.store(limit, std::memory_order_relaxed);
    return limit;
}

// Allocates nothing through this library, so the first hard_cap() read can
// resolve the default from any allocation. The memory of the machine, not the
// free part: what is free at one moment says little about what the process may
// need, and the cap ends a process that passes it.
std::size_t default_hard_cap() noexcept {
    std::size_t limit = read_process_limit();
    if (limit == 0) limit = read_physical_memory();
    if (limit == 0) limit = read_free_memory();
    return limit / 100 * constants::DEFAULT_HARD_CAP_PERCENT;
}

std::size_t ManagerAccess::counted_total(const Manager& m) noexcept {
    return sum_slots([&](std::size_t i) {
        return m.externals_[i].counted.load(std::memory_order_relaxed);
    });
}

std::size_t ManagerAccess::reported_total(const Manager& m) noexcept {
    return sum_slots([&](std::size_t i) {
        return m.externals_[i].reported.load(std::memory_order_relaxed);
    });
}

// What the counted external bytes and @p extra, the root's own total, pass
// @p budget by. Each term meets the room the ones before it left, so no sum
// wraps. The excess saturates, and @p past says it passed the whole range,
// so no headroom covers it.
std::size_t ManagerAccess::root_over(const Manager& m, std::size_t budget,
                                     std::size_t extra, bool& past) noexcept {
    std::size_t room = budget;
    std::size_t over = 0;
    past = false;
    auto take = [&](std::size_t x) {
        if (x <= room) {
            room -= x;
            return;
        }
        const std::size_t more = x - room;
        if (over > std::numeric_limits<std::size_t>::max() - more) past = true;
        over = add_sat(over, more);
        room = 0;
    };
    const std::size_t used = g_external_fresh.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < used; ++i) {
        take(m.externals_[i].counted.load(std::memory_order_relaxed));
    }
    take(extra);
    return over;
}

namespace {

std::uint64_t now_ms() noexcept { return dstd::steady_now_ns() / 1000000ULL; }

std::size_t heap_reserved() noexcept {
    return active_backend() == Backend::PageHeap
               ? page_reserved()
               : clamp_size(attrib_live_total());
}

}  // namespace

// The dirty flag goes down before the terms are read, so a change that lands
// meanwhile raises it again.
void ManagerAccess::refresh(Manager& m, bool read_process) noexcept {
    std::uint64_t now = now_ms();
    if (read_process ||
        now >= m.next_sample_ms_.load(std::memory_order_relaxed)) {
        m.measured_.store(read_process_memory(), std::memory_order_relaxed);
        m.limit_used_.store(read_limit_memory(), std::memory_order_relaxed);
        m.next_sample_ms_.store(now + constants::PRESSURE_SAMPLE_MS,
                                std::memory_order_relaxed);
    }
    m.dirty_.store(false, std::memory_order_relaxed);
    const std::size_t pools = std::max(heap_reserved(), m.root().reserved());
    bool past = false;
    const bool over_budget = root_over(m, m.budget(), pools, past) > 0;
    std::size_t limit = ManagerAccess::limit(m);
    std::size_t headroom = m.limit_headroom();
    bool near_limit =
        limit > headroom &&
        m.limit_used_.load(std::memory_order_relaxed) > limit - headroom;
    m.pressure_.store(over_budget || near_limit, std::memory_order_relaxed);
}

bool Manager::under_pressure() noexcept {
    if (dirty_.load(std::memory_order_relaxed) ||
        now_ms() >= next_sample_ms_.load(std::memory_order_relaxed)) {
        ManagerAccess::refresh(*this, false);
    }
    return pressure_.load(std::memory_order_relaxed);
}

Stats Manager::stats() {
    PoolInternals::Snapshot s = PoolInternals::snapshot(*this);
    ManagerAccess::refresh(*this, true);
    Stats out{};
    out.live = clamp_size(s.sub_bytes[ROOT_POOL_ID]);
    out.blocks = clamp_size(s.sub_blocks[ROOT_POOL_ID]);
    out.peak = PoolInternals::peak_of(table_[ROOT_POOL_ID]);
    out.reserved =
        active_backend() == Backend::PageHeap ? page_reserved() : out.live;
    out.pool_reserved = table_[ROOT_POOL_ID].reserved();
    out.budget = budget();
    const std::size_t counted = ManagerAccess::counted_total(*this);
    out.external = add_sat(counted, ManagerAccess::reported_total(*this));
    out.measured = measured_.load(std::memory_order_relaxed);
    out.limit_used = limit_used_.load(std::memory_order_relaxed);
    const std::size_t ours = add_sat(out.reserved, counted);
    out.unattributed = out.measured > ours ? out.measured - ours : 0;
    out.limit = ManagerAccess::limit(*this);
    return out;
}

// The budget and the headrooms are one change that readers take whole, and
// every setting is stored before the one wake. The files the budget and the
// limit come from are read before the change.
void ManagerAccess::apply(Manager& m, const Config& config) noexcept {
    const std::size_t budget =
        config.budget != 0 ? config.budget : resolved_budget();
    m.limit_.store(0, std::memory_order_relaxed);
    limit(m);
    if (config.hard_cap == NO_HARD_CAP) {
        set_hard_cap(0);
    } else if (config.hard_cap != 0) {
        set_hard_cap(config.hard_cap);
    } else {
        set_default_hard_cap(default_hard_cap());
    }
    set_configured_hard_cap(config.hard_cap);
    const std::uint64_t seq = begin_settings();
    store_budget(m, budget);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::SettingsBudget);
#endif
    m.limit_headroom_.store(config.limit_headroom, std::memory_order_relaxed);
    m.spill_headroom_.store(config.spill_headroom, std::memory_order_release);
    end_settings(seq);
    mark_dirty(m);
    wake(m);
}

void Manager::trim(Mode mode) noexcept { detail::trim(mode); }

Reporter set_reporter(Reporter reporter) noexcept {
    return g_reporter.exchange(reporter, std::memory_order_acq_rel);
}

Pool& current_pool() {
    return ManagerAccess::slot(Manager::get(), attrib_fast().scope);
}

Scope::Scope(Pool& pool) noexcept
    : cache_(&attrib_fast()),
      previous_user_(cache_->user),
      previous_(cache_->scope),
      previous_tag_id_(cache_->tag_id),
      previous_generation_(cache_->tag_generation) {
    if (PoolAccess::id(pool) != previous_) {
        attrib_set_scope(*cache_, PoolAccess::id(pool));
    } else {
        // The cached generation can be of an older pool of this slot.
        cache_->tag_id = 0xffff;
    }
}

Scope::Scope(Pool& pool, void* user) noexcept : Scope(pool) {
    cache_->user = user;
}

Scope::~Scope() {
    cache_->user = previous_user_;
    if (cache_->scope != previous_) attrib_set_scope(*cache_, previous_);
    cache_->tag_id = previous_tag_id_;
    cache_->tag_generation = previous_generation_;
}

PoolTag current_pool_tag() noexcept {
    AttribCache& cache = attrib_fast();
    std::uint16_t id = cache.scope;
    if (cache.tag_id != id) [[unlikely]] {
        cache.tag_generation =
            PoolAccess::generation(ManagerAccess::slot(Manager::get(), id));
        cache.tag_id = id;
    }
    return PoolTag{cache.tag_generation, id};
}

TaskTag current_task() noexcept {
    AttribCache& cache = attrib_fast();
    std::uint16_t id = cache.scope;
    if (cache.tag_id != id) [[unlikely]] {
        cache.tag_generation =
            PoolAccess::generation(ManagerAccess::slot(Manager::get(), id));
        cache.tag_id = id;
    }
    return TaskTag{PoolTag{cache.tag_generation, id}, cache.user};
}

// A thread already in the slot is checked too: the pool of the tag can have
// closed and a newer one can have its slot. The cache keeps the generation it
// found, so the next child task does not read it.
static void enter_tag(AttribCache& cache, PoolTag tag) noexcept {
    // The general pool never closes.
    if (tag.id == GENERAL_POOL_ID && cache.scope == tag.id) return;
    Manager& m = Manager::get();
    if (tag.id < ManagerAccess::slot_count(m)) {
        const Pool& p = ManagerAccess::slot(m, tag.id);
        // The acquire of the open state orders the generation read after it.
        if (PoolInternals::is_open(p) &&
            PoolAccess::generation(p) == tag.generation) {
            if (cache.scope != tag.id) attrib_set_scope(cache, tag.id);
            cache.tag_generation = tag.generation;
            cache.tag_id = tag.id;
            return;
        }
    }
    if (cache.scope != GENERAL_POOL_ID)
        attrib_set_scope(cache, GENERAL_POOL_ID);
}

void enter_task(TaskTag tag) noexcept {
    AttribCache& cache = attrib_fast();
    cache.user = tag.user;
    enter_tag(cache, tag.pool);
}

void* task_user() noexcept { return attrib_fast().user; }

void set_task_user(void* user) noexcept { attrib_fast().user = user; }

void enter_pool(PoolTag tag) noexcept { enter_tag(attrib_fast(), tag); }

// The one rule of a level: @p n more bytes on @p cur reserved at @p p. The
// width bound comes before the sum, so a sum never passes MAX_RESERVED and
// never reaches the lock bit.
Status PoolInternals::level_fits(Manager& m, const Pool& p, const Bound& bound,
                                 std::size_t cur, std::size_t n,
                                 std::size_t slack,
                                 std::size_t& shortfall) noexcept {
    // The excess is the shortfall: a release can end it. A request no release
    // can end fails never_fits() first.
    if (cur > MAX_RESERVED || n > MAX_RESERVED - cur) {
        shortfall = cur > MAX_RESERVED ? n : n - (MAX_RESERVED - cur);
        return Status::OverBudget;
    }
    const std::size_t next = cur + n;
    // The root has no limit, as no call sets one: its bound is the budget.
    if (!bound.is_root) {
        const std::size_t limit = p.limit_.load(std::memory_order_relaxed);
        if (limit != 0 && next > limit) {
            shortfall = next - limit;
            return Status::OverBudget;
        }
        return Status::Ok;
    }
    std::size_t over = 0;
    bool past = false;
    if (bound.external) {
        over = ManagerAccess::root_over(m, bound.budget, next, past);
    } else if (next > bound.budget) {
        over = next - bound.budget;
    }
    if (!past && over <= slack) return Status::Ok;
    shortfall = over;
    return Status::OverBudget;
}

// The room a reservation meets: the fallible cap it read once, or NO_CAP.
std::size_t reservation_cap() noexcept {
    const Limit limit = limit_for(true);
    return limit.hard == 0 ? NO_CAP : std::min(limit.hard, limit.fallible);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::ptrdiff_t pool_charged(const Pool& pool) noexcept {
    return PoolInternals::charged(pool);
}
#endif

/// Bit 63 of a non-root pool's reserved_ is its lock; the pool's charge in its
/// parent changes only under it. The root takes no lock. Lock order: the grant
/// protocol (granting_, again_), a pool, its parent. Under a pool lock nothing
/// wakes or grants waiters, trims pages, meets the cap, posts reclaim requests,
/// runs resume callbacks or reads the budget. Only reservations, releases and
/// the reuse of a closed slot take it, never an allocation.
std::size_t PoolInternals::lock(Pool& p) noexcept {
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    bool waited = false;
#endif
    while (true) {
        if ((cur & POOL_LOCK) == 0) {
            if (p.reserved_.compare_exchange_weak(cur, cur | POOL_LOCK,
                                                  std::memory_order_acquire,
                                                  std::memory_order_relaxed)) {
                return cur;
            }
            continue;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        if (!waited) {
            waited = true;
            cap_probe(CapProbe::PoolLockWait);
        }
#endif
        for (int i = 0; i < LOCK_SPINS && (cur & POOL_LOCK) != 0; ++i)
            cur = p.reserved_.load(std::memory_order_relaxed);
        if ((cur & POOL_LOCK) != 0) {
            ::sched_yield();
            cur = p.reserved_.load(std::memory_order_relaxed);
        }
    }
}

void PoolInternals::unlock(Pool& p, std::size_t reserved) noexcept {
    p.reserved_.store(reserved, std::memory_order_release);
}

// Parent first: the parent admits the rounded change while the pool holds its
// lock, and a refusal anywhere leaves every level as it was. A change inside
// one rounding step swaps the whole word with no lock, which is exact because
// quantize() is nondecreasing and the charge stays quantize(reserved).
Admit PoolInternals::grow(Manager& m, Pool& p, std::size_t n,
                          std::size_t budget, std::size_t slack) noexcept {
    std::size_t shortfall = 0;
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
    if (p.id_ == ROOT_POOL_ID) {
        do {
            if (Status fits = level_fits(m, p, Bound{true, budget}, cur, n,
                                         slack, shortfall);
                fits != Status::Ok)
                return {fits, shortfall};
        } while (!p.reserved_.compare_exchange_weak(cur, cur + n,
                                                    std::memory_order_relaxed));
        return {Status::Ok, 0};
    }
    while ((cur & POOL_LOCK) == 0 &&
           level_fits(m, p, Bound{}, cur, n, slack, shortfall) == Status::Ok &&
           quantize(cur + n) == quantize(cur)) {
        if (p.reserved_.compare_exchange_weak(cur, cur + n,
                                              std::memory_order_relaxed)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::PoolFast);
#endif
            return {Status::Ok, 0};
        }
    }
    cur = lock(p);
    if (Status fits = level_fits(m, p, Bound{}, cur, n, slack, shortfall);
        fits != Status::Ok) {
        unlock(p, cur);
        return {fits, shortfall};
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::PoolAdmit);
#endif
    const std::size_t next = cur + n;
    const std::size_t want = quantize(next);
    const auto charged =
        static_cast<std::size_t>(p.charged_.load(std::memory_order_relaxed));
    if (want > charged) {
        const Admit up = grow(m, ManagerAccess::slot(m, p.parent_),
                              want - charged, budget, slack);
        if (up.status != Status::Ok) {
            unlock(p, cur);
            return up;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::PoolCharged);
#endif
        p.charged_.store(static_cast<std::ptrdiff_t>(want),
                         std::memory_order_relaxed);
    }
    unlock(p, next);
    return {Status::Ok, 0};
}

// A give-back meets no bound. The pool shows its own total first, then the
// parent drops the rounded change, so a reader sees at most an over-count.
void PoolInternals::shrink(Manager& m, Pool& p, std::size_t n) noexcept {
    if (p.id_ == ROOT_POOL_ID) {
        p.reserved_.fetch_sub(n, std::memory_order_relaxed);
        return;
    }
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
    while ((cur & POOL_LOCK) == 0 && quantize(cur - n) == quantize(cur)) {
        if (p.reserved_.compare_exchange_weak(cur, cur - n,
                                              std::memory_order_relaxed)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::PoolFast);
#endif
            return;
        }
    }
    cur = lock(p);
    const std::size_t next = cur - n;
    const std::size_t want = quantize(next);
    const auto charged =
        static_cast<std::size_t>(p.charged_.load(std::memory_order_relaxed));
    if (charged > want) {
        p.charged_.store(static_cast<std::ptrdiff_t>(want),
                         std::memory_order_relaxed);
        p.reserved_.store(next | POOL_LOCK, std::memory_order_relaxed);
        shrink(m, ManagerAccess::slot(m, p.parent_), charged - want);
    }
    unlock(p, next);
}

// The one level rule on an empty tree: the rounded charge each level passes
// up against every limit, the width and the root budget with @p slack, the
// slack the caller's write path may use. External bytes can go, so the root
// meets the budget alone. A request that fails it waits for no release.
bool PoolInternals::never_fits(Manager& m, const Pool& p, std::size_t bytes,
                               std::size_t budget, std::size_t slack) noexcept {
    if (bytes > static_cast<std::size_t>(
                    std::numeric_limits<std::ptrdiff_t>::max() / 2)) {
        return true;
    }
    std::size_t n = bytes;
    for (const Pool* a = &p;; a = &ManagerAccess::slot(m, a->parent_)) {
        const bool is_root = a->id_ == ROOT_POOL_ID;
        std::size_t shortfall = 0;
        if (level_fits(m, *a, Bound{is_root, budget, false}, 0, n, slack,
                       shortfall) != Status::Ok)
            return true;
        if (is_root) return false;
        n = quantize(n);
    }
}

// The exact bytes of every open reservation, beside the backed bytes, meet
// @p cap in one swap; pool rounding never counts here. A backing drawn
// between the backed read and the swap can pass the cap by the draws in
// flight; each draw still meets the hard cap itself.
Status PoolInternals::admit_cap(Manager& m, std::size_t bytes,
                                std::size_t cap) noexcept {
    std::size_t cur = m.admitted_.load(std::memory_order_relaxed);
    do {
        if (cur > std::numeric_limits<std::size_t>::max() - bytes)
            return Status::OverBudget;
        if (cap != NO_CAP && !fits_beside_backed(cur, bytes, cap))
            return Status::OverCap;
    } while (!m.admitted_.compare_exchange_weak(cur, cur + bytes,
                                                std::memory_order_relaxed));
    return Status::Ok;
}

// The verdict grow() would give @p bytes as the tree stands, read with no
// lock: each level meets the change in rounding the level below passes up,
// and a zero change ends the walk. It picks the cause of a cap refusal.
Admit PoolInternals::pool_verdict(Manager& m, const Pool& p, std::size_t bytes,
                                  std::size_t budget,
                                  std::size_t slack) noexcept {
    std::size_t n = bytes;
    for (const Pool* a = &p;; a = &ManagerAccess::slot(m, a->parent_)) {
        const std::size_t cur =
            a->reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK;
        const bool is_root = a->id_ == ROOT_POOL_ID;
        std::size_t shortfall = 0;
        if (Status fits = level_fits(m, *a, Bound{is_root, budget}, cur, n,
                                     slack, shortfall);
            fits != Status::Ok)
            return {fits, shortfall};
        if (is_root) return {Status::Ok, 0};
        n = quantize(cur + n) - quantize(cur);
        if (n == 0) return {Status::Ok, 0};
    }
}

// The caller read @p cap and @p budget, before any pool lock, and ruled out a
// request past the whole cap and never_fits(). A cap refusal the pool tree
// would admit is transient. A pool refusal gives the cap bytes back; the
// caller, outside the grant protocol, wakes.
Admit PoolInternals::add_capped(Manager& m, Pool& p, std::size_t bytes,
                                std::size_t cap, std::size_t budget,
                                std::size_t slack) noexcept {
    Status admitted = admit_cap(m, bytes, cap);
    if (admitted == Status::OverCap && active_backend() == Backend::PageHeap) {
        page_trim(Mode::All);
        admitted = admit_cap(m, bytes, cap);
    }
    if (admitted == Status::OverCap) {
        const Admit pool = pool_verdict(m, p, bytes, budget, slack);
        if (pool.status != Status::Ok) return pool;
        return {Status::OverCap, 0, true};
    }
    if (admitted != Status::Ok) return {admitted, 0};
    const Admit admit = grow(m, p, bytes, budget, slack);
    if (admit.status != Status::Ok)
        m.admitted_.fetch_sub(bytes, std::memory_order_relaxed);
    return admit;
}

// One try of @p bytes at @p p with the cap @p cap and the settings @p s, each
// read once for it. The whole cap comes first, then the pool tree on an empty
// tree, so a request no release can fit names the cap when it passes both.
Admit PoolInternals::attempt(Manager& m, Pool& p, std::size_t bytes,
                             std::size_t cap,
                             const ManagerAccess::Settings& s) noexcept {
    if (cap != NO_CAP && bytes > cap) return {Status::OverCap, 0};
    const std::size_t slack = slack_of(p, s);
    if (never_fits(m, p, bytes, s.budget, slack))
        return {Status::OverBudget, 0};
    return add_capped(m, p, bytes, cap, s.budget, slack);
}

// The cap, then the settings: a settings change between the two reads is in
// the verdict.
Admit PoolInternals::attempt(Manager& m, Pool& p, std::size_t bytes) noexcept {
    const std::size_t cap = reservation_cap();
    return attempt(m, p, bytes, cap, ManagerAccess::settings(m));
}

// A refusal a release can end tries once more. A cap refusal that holds
// through both tries comes back transient: other requests hold the cap room,
// and their release or refusal wakes.
Admit PoolInternals::reserve(Manager& m, Pool& p, std::size_t bytes,
                             const ReclaimEntry* own) noexcept {
    const bool reclaiming = p.reclaiming_.load(std::memory_order_relaxed) != 0;
    Admit admit = attempt(m, p, bytes);
    if (admit.status == Status::Ok ||
        !(admit.transient || (admit.shortfall != 0 && !reclaiming))) {
        return admit;
    }
    std::size_t posted = 0;
    if (admit.shortfall != 0 && !reclaiming)
        posted = ManagerAccess::post_requests(m, p, admit.shortfall, own);
    m.trim(Mode::All);
    admit = attempt(m, p, bytes);
    if (admit.status != Status::Ok && admit.shortfall != 0 && posted != 0)
        admit.status = Status::Pending;
    return admit;
}

std::vector<std::size_t> PoolInternals::adopted_by(Manager& m,
                                                   const Snapshot& s) {
    std::vector<std::size_t> adopted(s.sub_bytes.size(), 0);
    for (std::size_t i = GENERAL_POOL_ID + 1; i < s.sub_bytes.size(); ++i) {
        const Pool& c = ManagerAccess::slot(m, i);
        if (c.state_.load(std::memory_order_acquire) == STATE_CLOSED &&
            c.kind_ == PoolKind::Results) {
            adopted[c.parent_] += clamp_size(s.sub_bytes[i]);
        }
    }
    return adopted;
}

// The exact bytes leave the cap's count once, after the pool tree.
void PoolInternals::uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept {
    shrink(m, p, bytes);
    m.admitted_.fetch_sub(bytes, std::memory_order_relaxed);
    ManagerAccess::mark_dirty(m);
}

[[gnu::noinline]] Pool* PoolInternals::claim_forked(
    Pool* p, std::size_t bytes) noexcept {
    g_own.fetch_add(bytes, std::memory_order_relaxed);
    return tagged(p);
}

// The holder of a reservation from before a fork is alive in the child when it
// changes it, so its bytes count as the child's own from then on.
void PoolInternals::own_inherited(Pool*& held, std::size_t bytes) noexcept {
    if (held == nullptr || held == tagged(held)) return;
    held = tagged(held);
    g_own.fetch_add(bytes, std::memory_order_relaxed);
    g_inherited.fetch_sub(bytes, std::memory_order_relaxed);
}

// Marks a release before its bytes go: a pass that finds them gone sees the
// mark. @p waiters is the word the caller read.
[[gnu::noinline]] void PoolInternals::sub_marked(
    Manager& m, Pool* held, std::size_t bytes, std::uint32_t waiters) noexcept {
    const bool forked = (waiters & FORKED) != 0;
    if (forked) own_inherited(held, bytes);
    if ((waiters & ~FORKED) != 0) {
        g_released.store(true, std::memory_order_relaxed);
        full_fence();
    }
    if (forked) sub_own(bytes);
    uncharge(m, *untagged(held), bytes);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::Released);
#endif
    ManagerAccess::wake(m);
}

void PoolInternals::sub_reserved(Pool* held, std::size_t bytes) noexcept {
    Manager& m = Manager::get();
    // Not 0 with waiters listed or in a forked child.
    const std::uint32_t waiters = m.waiters_.load(std::memory_order_relaxed);
    if (waiters != 0) [[unlikely]]
        return sub_marked(m, held, bytes, waiters);
    uncharge(m, *held, bytes);
    ManagerAccess::wake(m);
}

// A thread counts a pool in its hot entry while the pool is its scope and in
// one mapped entry, each below ATTRIB_FLUSH_BYTES.
static_assert(PoolAccess::UNFLUSHED_PER_THREAD == 2 * ATTRIB_FLUSH_BYTES);

std::ptrdiff_t PoolAccess::own_bytes(const Pool& p) noexcept {
    return PoolInternals::own_totals(Manager::get(), p.id_).bytes;
}

Counts PoolInternals::own_totals(Manager& m, std::uint16_t id) noexcept {
    const Pool& p = ManagerAccess::slot(m, id);
    const Counts before = counters(p);
    Counts total;
    for_each_count([&](std::uint32_t entry_id, Counts counts) {
        if (entry_id == id) total += counts;
    });
    total += settle(before, counters(p));
    return total;
}

// A slot is reused only when no block, reservation, child or export names it.
// One count that moves during a read never hides a block. Two that move on
// different threads can, so two reads in a row must agree on zero.
bool PoolInternals::reapable(Manager& m, Pool& p) noexcept {
    if (p.children_.load(std::memory_order_seq_cst) != 0 ||
        (p.reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK) != 0 ||
        p.reclaiming_.load(std::memory_order_relaxed) != 0 ||
        p.exported_.load(std::memory_order_relaxed) != 0) {
        return false;
    }
    for (int read = 0; read < 2; ++read) {
        if (!own_totals(m, p.id_).is_zero()) return false;
        full_fence();
    }
    return true;
}

// Under the pool's lock, so a release still in the pool's parents ends
// before the slot can be reused. The checks before the lock can be for an
// earlier pool of the slot, so under the lock the slot must still be that
// closed pool and still reapable. The parent is touched after the unlock.
bool PoolInternals::take_closed(Manager& m, Pool& p) noexcept {
    if (p.state_.load(std::memory_order_acquire) != STATE_CLOSED) return false;
    const std::uint32_t generation =
        p.generation_.load(std::memory_order_acquire);
    if (!reapable(m, p)) return false;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapChecked);
#endif
    const std::size_t cur = lock(p);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapLocked);
#endif
    bool taken = cur == 0 && p.charged_.load(std::memory_order_relaxed) == 0 &&
                 p.generation_.load(std::memory_order_acquire) == generation &&
                 p.state_.load(std::memory_order_acquire) == STATE_CLOSED &&
                 reapable(m, p);
    if (taken) {
        std::uint32_t expected = STATE_CLOSED;
        taken = p.state_.compare_exchange_strong(expected, STATE_BUSY,
                                                 std::memory_order_acq_rel);
    }
    unlock(p, cur);
    if (!taken) return false;
    ManagerAccess::slot(m, p.parent_)
        .children_.fetch_sub(1, std::memory_order_seq_cst);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapTaken);
#endif
    return true;
}

// A fork copies only the calling thread, so a pool lock another thread held
// stays held in the child. Clearing it leaves at most an over-count in that
// pool's parents from a growth admitted there and never committed.
// A settings change cut short by the fork ends too, or a reader waits on it
// forever.
void PoolInternals::unlock_after_fork() noexcept {
    const std::uint64_t seq = g_settings_seq.load(std::memory_order_relaxed);
    if ((seq & 1) != 0)
        g_settings_seq.store(seq + 1, std::memory_order_relaxed);
    Manager* m = g_manager.load(std::memory_order_acquire);
    if (m == nullptr) return;
    // Counted only where forget_waits() sets FORKED: a tag needs both.
    g_forks.fetch_add(1, std::memory_order_relaxed);
    ManagerAccess::repair_slots(*m);
    ManagerAccess::forget_waits(*m);
    for (auto& slot : g_fork_hooks) {
        void (*hook)() noexcept = slot.load(std::memory_order_acquire);
        if (hook != nullptr) hook();
    }
}

std::size_t PoolInternals::path(Manager& m, std::uint16_t id, char* out,
                                std::size_t capacity) noexcept {
    std::uint16_t chain[PATH_DEPTH];
    std::size_t depth = 0;
    for (std::uint16_t a = id; depth < PATH_DEPTH;) {
        chain[depth++] = a;
        if (a == ROOT_POOL_ID) break;
        a = ManagerAccess::slot(m, a).parent_;
    }
    std::size_t n = 0;
    for (std::size_t i = depth; i-- > 0;) {
        const Pool& p = ManagerAccess::slot(m, chain[i]);
        if (n > 0 && n < capacity) out[n++] = '/';
        std::size_t take = std::min<std::size_t>(p.name_size_, capacity - n);
        std::memcpy(out + n, p.name_, take);
        n += take;
    }
    return n;
}

namespace {
constexpr int CLOSE_READS = 200;
constexpr timespec CLOSE_READ_WAIT{0, 500000};
}  // namespace

// STATE_CLOSING keeps the slot, and through its child count the pools above it,
// until the report is done. After STATE_CLOSED another thread can take it.
void PoolInternals::close(Pool& p, std::uint32_t generation) noexcept {
    if (p.generation_.load(std::memory_order_relaxed) != generation) return;
    if (!is_open(p)) return;
    const bool inherited =
        p.state_.load(std::memory_order_relaxed) == STATE_INHERITED;
    // No other thread writes the state of an open pool.
    p.state_.store(STATE_CLOSING, std::memory_order_relaxed);
    Manager& m = Manager::get();
    ManagerAccess::slot(m, p.parent_)
        .open_children_.fetch_sub(1, std::memory_order_relaxed);

    debug_drain();
    debug_drain_held(p.id_);
    // Threads that a forked child does not have can hold the blocks and the
    // children of an inherited pool, so they are no leak there.
    if (!inherited) report_leak(m, p);
    // seq_cst, as the child count and the state read in retire(): this thread
    // sees the last child gone, or the one that retires it sees this pool
    // closed.
    p.state_.exchange(STATE_CLOSED, std::memory_order_seq_cst);
    if (take_closed(m, p)) retire(m, p);
}

void PoolInternals::report_leak(Manager& m, const Pool& p) noexcept {
    char text[REPORT_BYTES];
    char where[REPORT_BYTES / 2];
    std::size_t where_size = path(m, p.id_, where, sizeof(where) - 1);
    where[where_size] = '\0';
    Counts held = own_totals(m, p.id_);
    // A thread stopped inside a flush or a scope switch shows a charge twice or
    // not at all for as long as it stays stopped, so equal reads prove nothing.
    // A real leak always shows its blocks. Its bytes can be zero, or below it
    // while a larger free moves.
    // Only a scratch pool reports a leak; other pools may close holding blocks.
    for (int read = 0;
         p.kind_ == PoolKind::Scratch && read < CLOSE_READS && !held.is_zero();
         ++read) {
        ::nanosleep(&CLOSE_READ_WAIT, nullptr);
        full_fence();
        held = own_totals(m, p.id_);
    }
    if (p.kind_ == PoolKind::Scratch && held.blocks > 0) {
        int n = std::snprintf(
            text, sizeof(text),
            "dftracer-utils memory: leak: pool %s closed with %lld live "
            "bytes in %lld blocks\n",
            where,
            static_cast<long long>(std::max<std::ptrdiff_t>(held.bytes, 0)),
            static_cast<long long>(held.blocks));
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
        if (debug_enabled()) ManagerAccess::report_sites(m, p.id_);
    }
    std::uint32_t open = p.open_children_.load(std::memory_order_relaxed);
    if (open != 0) {
        int n = std::snprintf(text, sizeof(text),
                              "dftracer-utils memory: leak: pool %s closed "
                              "with %u open children\n",
                              where, open);
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
}

void PoolInternals::retire(Manager& m, Pool& p) noexcept {
    Pool& parent = ManagerAccess::slot(m, p.parent_);
    p.state_.store(STATE_FREE, std::memory_order_release);
    ManagerAccess::push_free(m, p);
    if (parent.id_ > GENERAL_POOL_ID &&
        parent.state_.load(std::memory_order_seq_cst) == STATE_CLOSED &&
        take_closed(m, parent)) {
        retire(m, parent);
    }
}

ReserveWait* ReserveWait::create(Pool& pool, std::size_t bytes, Resume resume,
                                 void* context, Status* refusal) noexcept {
    Status why = Status::Ok;
    void* raw = try_allocate_at(sizeof(ReserveWait), alignof(ReserveWait),
                                Manager::get().general(),
                                __builtin_return_address(0), why);
    if (raw == nullptr) {
        if (refusal != nullptr) *refusal = why;
        return nullptr;
    }
    return new (raw) ReserveWait(pool, bytes, resume, context);
}

void ReserveWait::retain() noexcept {
    refs_.fetch_add(1, std::memory_order_relaxed);
}

void ReserveWait::drop() noexcept {
    if (refs_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
    if (state_.load(std::memory_order_relaxed) == WaitState::Granted &&
        !taken_) {
        PoolInternals::sub_reserved(pool_, bytes_);
    }
    this->~ReserveWait();
    deallocate(this, sizeof(ReserveWait));
}

// A request no release can fit is refused here, never listed.
Status ReserveWait::push() noexcept {
    Manager& m = Manager::get();
    const std::size_t cap = reservation_cap();
    const Status why =
        ManagerAccess::impossible(m, *this, cap, ManagerAccess::settings(m));
    if (why != Status::Ok) {
        refusal_ = why;
        state_.store(WaitState::Refused, std::memory_order_release);
        return why;
    }
    return ManagerAccess::push_wait(m, *this);
}

// Whether no release can fit @p w: the whole cap @p cap first, then the pool
// tree under @p s with the slack its pool has now.
Status ManagerAccess::impossible(Manager& m, const ReserveWait& w,
                                 std::size_t cap, const Settings& s) noexcept {
    const Pool& p = *w.pool_;
    if (cap != NO_CAP && w.bytes_ > cap) return Status::OverCap;
    if (PoolInternals::never_fits(m, p, w.bytes_, s.budget,
                                  PoolInternals::slack_of(p, s)))
        return Status::OverBudget;
    return Status::Ok;
}

// Takes an unlisted @p w out of the wait count and resumes it with @p why.
void ManagerAccess::refuse(Manager& m, ReserveWait& w, Status why,
                           std::uint64_t self, Status& self_status) noexcept {
    m.waiters_.fetch_sub(1, std::memory_order_relaxed);
    w.refusal_ = why;
    WaitState expected = WaitState::Waiting;
    if (w.state_.compare_exchange_strong(expected, WaitState::Refused,
                                         std::memory_order_acq_rel)) {
        if (w.arrival_ == self) {
            self_status = why;
        } else {
            w.resume_(w.context_);
        }
    }
    w.drop();
}

bool ReserveWait::cancel() noexcept {
    WaitState expected = WaitState::Waiting;
    if (!state_.compare_exchange_strong(expected, WaitState::Cancelled,
                                        std::memory_order_acq_rel)) {
        return false;
    }
    ManagerAccess::wake(Manager::get());
    return true;
}

Reservation ReserveWait::take() noexcept {
    if (taken_) return Reservation{};
    const WaitState s = state();
    if (s == WaitState::Refused) {
        taken_ = true;
        return Reservation{nullptr, 0, refusal_};
    }
    if (s != WaitState::Granted) return Reservation{};
    taken_ = true;
    return Reservation{pool_, bytes_, Status::Ok};
}

// The seq_cst fence pairs with the one in wake(), so either the releaser sees
// this waiter or the grant pass sees the released bytes. The pusher names its
// node by arrival, never by address, since a listed node can be granted, freed
// and its block reused.
Status ManagerAccess::push_wait(Manager& m, ReserveWait& w) noexcept {
    w.refs_.fetch_add(1, std::memory_order_relaxed);
    std::uint64_t arrival =
        m.wait_arrivals_.fetch_add(1, std::memory_order_relaxed);
    w.arrival_ = arrival;
    m.waiters_.fetch_add(1, std::memory_order_relaxed);
    ReserveWait* head = m.wait_head_.load(std::memory_order_relaxed);
    do {
        w.next_ = head;
    } while (!m.wait_head_.compare_exchange_weak(
        head, &w, std::memory_order_release, std::memory_order_relaxed));
    full_fence();
    return grant(m, arrival);
}

void ManagerAccess::wake(Manager& m) noexcept {
    full_fence();
    if ((m.waiters_.load(std::memory_order_relaxed) & ~FORKED) == 0) return;
    grant(m, NO_WAITER);
}

bool cap_wait_parked() noexcept {
    return g_cap_parked.load(std::memory_order_relaxed);
}

bool cap_room_wanted() noexcept {
    return cap_wait_parked() || page_room_asked();
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void set_cap_stall_ms(std::uint64_t ms) noexcept {
    g_cap_stall_ms.store(ms != 0 ? ms : constants::CAP_STALL_MS,
                         std::memory_order_relaxed);
}
#endif

void wake_reservations() noexcept {
    if (Manager* m = g_manager.load(std::memory_order_acquire))
        ManagerAccess::wake(*m);
}

void retry_cap_wait() noexcept {
    if (!cap_wait_parked()) return;
    const std::uint64_t now = dstd::steady_now_ns();
    std::uint64_t next = g_next_retry_ns.load(std::memory_order_relaxed);
    if (now < next || !g_next_retry_ns.compare_exchange_strong(
                          next, now + constants::CAP_RETRY_MIN_MS * 1000000ULL,
                          std::memory_order_relaxed))
        return;
    wake_reservations();
}

// In a forked child. The waiters it inherited belong to threads it does not
// have, and one at the head, or a pass cut short, would hold up every wait of
// the child. Their nodes stay allocated, as their frames do.
void ManagerAccess::forget_waits(Manager& m) noexcept {
    m.wait_head_.store(nullptr, std::memory_order_relaxed);
    m.wait_held_ = nullptr;
    m.waiters_.store(FORKED, std::memory_order_relaxed);
    m.granting_.store(false, std::memory_order_relaxed);
    m.again_.store(false, std::memory_order_relaxed);
    g_cap_parked.store(false, std::memory_order_relaxed);
    g_empty_tree = {};
    g_released.store(false, std::memory_order_relaxed);
    g_inherited.store(m.admitted_.load(std::memory_order_relaxed),
                      std::memory_order_relaxed);
    g_own.store(0, std::memory_order_relaxed);
}

// `again` is raised before `granting` is tried and the holder re-reads it after
// lowering `granting`, so a caller that loses the flag is served by the holder.
// Every write to `again` is a read-modify-write, so the holder synchronizes
// with each caller that raised it.
[[gnu::noinline]] Status ManagerAccess::grant(Manager& m,
                                              std::uint64_t self) noexcept {
    Status self_status = Status::Pending;
    m.again_.exchange(true, std::memory_order_seq_cst);
    while (true) {
        if (m.granting_.exchange(true, std::memory_order_seq_cst)) {
            return self_status;
        }
        while (m.again_.exchange(false, std::memory_order_seq_cst)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::GrantPass);
#endif
            grant_pass(m, self, self_status);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::GrantPassed);
#endif
        }
        m.granting_.store(false, std::memory_order_seq_cst);
        if (!m.again_.load(std::memory_order_seq_cst)) return self_status;
    }
}

// Whether a reservation is committed that a release can end. Only a growth that
// passed every level changes the bytes read here, so a try that fails never
// counts. Bytes inherited at a fork never count.
bool ManagerAccess::reservation_open(const Manager& m) noexcept {
    const auto& bytes = forked(m) ? g_own : m.table_[ROOT_POOL_ID].reserved_;
    return bytes.load(std::memory_order_acquire) != 0;
}

// Whether none is open, noted for the stall rule. A release marks before its
// bytes go, so a mark can show with them still open: hence the second look.
bool ManagerAccess::tree_empty(Manager& m) noexcept {
    bool open = reservation_open(m);
    if (!open && g_released.load(std::memory_order_relaxed)) {
        g_released.exchange(false, std::memory_order_acq_rel);
        g_empty_tree.open = false;
        open = reservation_open(m);
    }
    if (open) {
        g_empty_tree.open = false;
        return false;
    }
    if (!g_empty_tree.open) g_empty_tree = {true, now_ms()};
    return true;
}

// Whether the head @p w was listed for a full stall window in which no
// reservation was seen open or given back, so no release can end its wait for
// cap room.
bool ManagerAccess::cap_stalled(Manager& m, const ReserveWait& w) noexcept {
    if (!tree_empty(m)) return false;
    const std::uint64_t since = std::max(g_empty_tree.since_ms, w.listed_ms_);
    return now_ms() - since >= cap_stall_ms();
}

// The verdict on a head whose stall window ended, on a new read of the cap and
// the settings. A refusal is final when the head is still stalled and does not
// fit beside the backed bytes alone, as cap room another try holds comes back.
// A change of the cap or the settings meanwhile keeps the wait, as a later pass
// sees it.
Admit ManagerAccess::last_try(Manager& m, ReserveWait& w,
                              Settings& s) noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CapStalled);
#endif
    const std::size_t cap = reservation_cap();
    if (!read_settings(m, s)) return {Status::OverCap, 0, true};
    const Admit last = PoolInternals::attempt(m, *w.pool_, w.bytes_, cap, s);
    if (!last.transient || !cap_stalled(m, w)) return last;
    // The cap comes second, so bytes a higher cap let in show that cap.
    if (fits_beside_backed(g_inherited.load(std::memory_order_relaxed),
                           w.bytes_, cap) ||
        reservation_cap() != cap)
        return last;
    return {Status::OverCap, 0};
}

// Runs only while `granting` is held, which owns wait_held_, in arrival order.
// A head a release can help stops the pass; a waiter no release can fit, at the
// head or behind it, turns Refused and is resumed. Inside a settings change it
// does nothing: the change wakes later.
void ManagerAccess::grant_pass(Manager& m, std::uint64_t self,
                               Status& self_status) noexcept {
    Settings s;
    if (!read_settings(m, s)) return;
    tree_empty(m);
    bool cap_parked = false;
    ReserveWait* taken =
        m.wait_head_.exchange(nullptr, std::memory_order_acquire);
    if (taken != nullptr) {
        const std::uint64_t now = now_ms();
        for (ReserveWait* w = taken; w != nullptr; w = w->next_)
            w->listed_ms_ = now;
        m.wait_held_ = merge_arrivals(m.wait_held_, sort_arrivals(taken));
    }
    ReserveWait** link = &m.wait_held_;
    while (ReserveWait* w = *link) {
        if (w->state_.load(std::memory_order_acquire) == WaitState::Cancelled) {
            *link = w->next_;
            m.waiters_.fetch_sub(1, std::memory_order_relaxed);
            w->drop();
            continue;
        }
        Pool& p = *w->pool_;
        Admit added =
            PoolInternals::attempt(m, p, w->bytes_, reservation_cap(), s);
        if (added.transient && cap_stalled(m, *w)) added = last_try(m, *w, s);
        if (added.status != Status::Ok &&
            (added.shortfall != 0 || added.transient)) {
            cap_parked = added.transient;
            const std::size_t cap = reservation_cap();
            ReserveWait** behind = &w->next_;
            while (ReserveWait* t = *behind) {
                const bool cancelled =
                    t->state_.load(std::memory_order_acquire) ==
                    WaitState::Cancelled;
                const Status why =
                    cancelled ? Status::Ok : impossible(m, *t, cap, s);
                if (!cancelled && why == Status::Ok) {
                    behind = &t->next_;
                    continue;
                }
                *behind = t->next_;
                if (cancelled) {
                    m.waiters_.fetch_sub(1, std::memory_order_relaxed);
                    t->drop();
                } else {
                    refuse(m, *t, why, self, self_status);
                }
            }
            break;
        }
        *link = w->next_;
        if (added.status != Status::Ok) {
            refuse(m, *w, added.status, self, self_status);
            continue;
        }
        m.waiters_.fetch_sub(1, std::memory_order_relaxed);
        w->pool_ = PoolInternals::claim(m, &p, w->bytes_);
        WaitState expected = WaitState::Waiting;
        if (w->state_.compare_exchange_strong(expected, WaitState::Granted,
                                              std::memory_order_acq_rel)) {
            mark_dirty(m);
            if (w->arrival_ == self) {
                self_status = Status::Ok;
            } else {
                w->resume_(w->context_);
            }
        } else {
            PoolInternals::uncharge(m, p, w->bytes_);
            if (forked(m)) sub_own(w->bytes_);
        }
        w->drop();
    }
    if (g_cap_parked.load(std::memory_order_relaxed) != cap_parked)
        g_cap_parked.store(cap_parked, std::memory_order_relaxed);
}

ReserveWait* ManagerAccess::merge_arrivals(ReserveWait* a,
                                           ReserveWait* b) noexcept {
    ReserveWait* out = nullptr;
    ReserveWait** tail = &out;
    while (a != nullptr && b != nullptr) {
        ReserveWait*& pick = a->arrival_ < b->arrival_ ? a : b;
        *tail = pick;
        tail = &pick->next_;
        pick = pick->next_;
    }
    *tail = a != nullptr ? a : b;
    return out;
}

ReserveWait* ManagerAccess::sort_arrivals(ReserveWait* list) noexcept {
    if (list == nullptr || list->next_ == nullptr) return list;
    ReserveWait* slow = list;
    for (ReserveWait* fast = list->next_;
         fast != nullptr && fast->next_ != nullptr; fast = fast->next_->next_) {
        slow = slow->next_;
    }
    ReserveWait* second = slow->next_;
    slow->next_ = nullptr;
    return merge_arrivals(sort_arrivals(list), sort_arrivals(second));
}

std::vector<PoolStats> pool_stats() {
    Manager& m = Manager::get();
    PoolInternals::Snapshot s = PoolInternals::snapshot(m);
    std::vector<std::size_t> adopted = PoolInternals::adopted_by(m, s);
    std::vector<PoolStats> out;
    for (std::size_t i = 0; i < s.sub_bytes.size(); ++i) {
        const Pool& p = ManagerAccess::slot(m, i);
        if (!PoolInternals::is_open(p)) continue;
        PoolStats st{};
        st.id = PoolAccess::id(p);
        st.parent = PoolAccess::parent(p);
        st.kind = p.kind();
        st.path = p.path();
        st.live = clamp_size(s.sub_bytes[i]);
        st.blocks = clamp_size(s.sub_blocks[i]);
        st.reserved = p.reserved();
        st.peak = PoolInternals::peak_of(p);
        st.adopted = adopted[i];
        st.exported = PoolAccess::exported(p);
        out.push_back(std::move(st));
    }
    return out;
}

std::uint16_t ManagerAccess::top_of(Manager& m, std::uint16_t id) noexcept {
    for (std::size_t depth = 0; id != ROOT_POOL_ID && depth < PATH_DEPTH;
         ++depth) {
        std::uint16_t parent = m.table_[id].parent_;
        if (parent == ROOT_POOL_ID) return id;
        id = parent;
    }
    return ROOT_POOL_ID;
}

// The bytes @p own, the caller's slot, can give are part of the result, and
// nothing is asked of it.
std::size_t ManagerAccess::post_requests(Manager& m, const Pool& caller,
                                         std::size_t shortfall,
                                         const ReclaimEntry* own) noexcept {
    const auto give_of = [](const ReclaimEntry& e) noexcept {
        // Pairs with request(), answer() and detach(): who sees a request
        // lowered sees the offer that was lowered before it.
        const std::size_t asked = e.requested.load(std::memory_order_acquire);
        const std::size_t have = e.reclaimable.load(std::memory_order_relaxed);
        return have > asked ? have - asked : 0;
    };
    std::uint16_t home = top_of(m, caller.id_);
    std::uint64_t picked[RECLAIMER_SLOTS / 64] = {};
    std::size_t posted =
        own != nullptr ? std::min(give_of(*own), shortfall) : 0;
    for (std::size_t round = 0; round < MAX_POSTS && posted < shortfall;
         ++round) {
        std::size_t best = RECLAIMER_SLOTS;
        std::size_t best_give = 0;
        bool best_home = false;
        for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
            if ((picked[i / 64] >> (i % 64)) & 1) continue;
            ReclaimEntry& e = m.reclaimers_[i];
            if (&e == own ||
                e.state.load(std::memory_order_acquire) != ENTRY_ATTACHED) {
                continue;
            }
            const std::size_t give = give_of(e);
            if (give == 0) continue;
            bool is_home =
                top_of(m, e.pool_id.load(std::memory_order_relaxed)) == home;
            if (best == RECLAIMER_SLOTS || (is_home && !best_home) ||
                (is_home == best_home && give > best_give)) {
                best = i;
                best_give = give;
                best_home = is_home;
            }
        }
        if (best == RECLAIMER_SLOTS) break;
        picked[best / 64] |= std::uint64_t{1} << (best % 64);
        std::size_t take = std::min(best_give, shortfall - posted);
        m.reclaimers_[best].requested.fetch_add(take,
                                                std::memory_order_relaxed);
        posted += take;
    }
    return posted;
}

ReclaimEntry* ManagerAccess::claim_reclaimer(Manager& m) noexcept {
    for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
        std::uint32_t expected = ENTRY_FREE;
        if (m.reclaimers_[i].state.compare_exchange_strong(
                expected, ENTRY_BUSY, std::memory_order_acquire)) {
            return &m.reclaimers_[i];
        }
    }
    return nullptr;
}

ExternalEntry* ManagerAccess::claim_external(Manager& m) noexcept {
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        std::uint32_t expected = ENTRY_FREE;
        if (m.externals_[i].state.compare_exchange_strong(
                expected, ENTRY_BUSY, std::memory_order_acquire)) {
            std::size_t fresh =
                g_external_fresh.load(std::memory_order_relaxed);
            while (fresh <= i && !g_external_fresh.compare_exchange_weak(
                                     fresh, i + 1, std::memory_order_release,
                                     std::memory_order_relaxed)) {
            }
            return &m.externals_[i];
        }
    }
    return nullptr;
}

ReclaimSlot::ReclaimSlot(ReclaimSlot&& other) noexcept
    : entry_(other.entry_),
      pool_(other.pool_),
      generation_(other.generation_),
      status_(other.status_) {
    other.entry_ = nullptr;
}

ReclaimSlot& ReclaimSlot::operator=(ReclaimSlot&& other) noexcept {
    if (this != &other) {
        detach();
        entry_ = other.entry_;
        pool_ = other.pool_;
        generation_ = other.generation_;
        status_ = other.status_;
        other.entry_ = nullptr;
    }
    return *this;
}

ReclaimSlot::~ReclaimSlot() { detach(); }

void ReclaimSlot::set_reclaimable(std::size_t bytes) noexcept {
    if (entry_ != nullptr) {
        entry_->reclaimable.store(bytes, std::memory_order_relaxed);
    }
}

std::size_t ReclaimSlot::take_request() noexcept {
    if (entry_ == nullptr) return 0;
    return entry_->requested.exchange(0, std::memory_order_relaxed);
}

std::size_t ReclaimSlot::request(std::size_t most) noexcept {
    if (entry_ == nullptr) return 0;
    std::size_t asked = entry_->requested.load(std::memory_order_relaxed);
    while (asked > most && !entry_->requested.compare_exchange_weak(
                               asked, most, std::memory_order_release,
                               std::memory_order_relaxed)) {
    }
    return std::min(asked, most);
}

void ReclaimSlot::answer(std::size_t bytes) noexcept {
    if (entry_ == nullptr || bytes == 0) return;
    std::size_t asked = entry_->requested.load(std::memory_order_relaxed);
    while (asked != 0 &&
           !entry_->requested.compare_exchange_weak(
               asked, asked - std::min(asked, bytes), std::memory_order_release,
               std::memory_order_relaxed)) {
    }
}

ReclaimGuard ReclaimSlot::begin_reclaim() noexcept {
    if (entry_ == nullptr) return ReclaimGuard{};
    pool_->reclaiming_.fetch_add(1, std::memory_order_relaxed);
    return ReclaimGuard{pool_};
}

void ReclaimSlot::detach() noexcept {
    if (entry_ == nullptr) return;
    if (entry_->generation.load(std::memory_order_relaxed) == generation_) {
        entry_->reclaimable.store(0, std::memory_order_relaxed);
        entry_->requested.store(0, std::memory_order_release);
        entry_->generation.fetch_add(1, std::memory_order_relaxed);
        entry_->state.store(ENTRY_FREE, std::memory_order_release);
    }
    entry_ = nullptr;
}

// The end of a reclaim takes its slack away, so waiters that fit only with
// it are refused at the wake.
ReclaimGuard& ReclaimGuard::operator=(ReclaimGuard&& other) noexcept {
    if (this != &other) {
        if (pool_ != nullptr) {
            pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
            ManagerAccess::wake(Manager::get());
        }
        pool_ = other.pool_;
        other.pool_ = nullptr;
    }
    return *this;
}

ReclaimGuard::~ReclaimGuard() {
    if (pool_ != nullptr) {
        pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
        ManagerAccess::wake(Manager::get());
    }
}

ExternalSlot attach_external(std::string_view name) {
    Manager& m = Manager::get();
    ExternalEntry* e = ManagerAccess::claim_external(m);
    if (e == nullptr) return ExternalSlot{nullptr, Status::SlotTableFull};
    std::size_t size = std::min<std::size_t>(name.size(), NAME_MAX_BYTES);
    std::memcpy(e->name, name.data(), size);
    e->name_size = static_cast<std::uint8_t>(size);
    e->counted.store(0, std::memory_order_relaxed);
    e->reported.store(0, std::memory_order_relaxed);
    e->state.store(ENTRY_ATTACHED, std::memory_order_release);
    return ExternalSlot{e, Status::Ok};
}

ExternalSlot::ExternalSlot(ExternalSlot&& other) noexcept
    : entry_(other.entry_), status_(other.status_) {
    other.entry_ = nullptr;
}

ExternalSlot& ExternalSlot::operator=(ExternalSlot&& other) noexcept {
    if (this != &other) {
        detach();
        entry_ = other.entry_;
        status_ = other.status_;
        other.entry_ = nullptr;
    }
    return *this;
}

ExternalSlot::~ExternalSlot() { detach(); }

void ExternalSlot::set(std::size_t bytes) noexcept {
    if (entry_ == nullptr) return;
    std::size_t old =
        entry_->counted.exchange(bytes, std::memory_order_relaxed);
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    if (bytes < old) ManagerAccess::wake(m);
}

// Saturates up and stops at zero down. The magnitude of a negative delta is
// taken in unsigned arithmetic, so the most negative one needs no negation.
void ExternalSlot::add(std::ptrdiff_t delta, Kind kind) noexcept {
    if (entry_ == nullptr || delta == 0) return;
    std::atomic<std::size_t>& bytes =
        kind == Kind::Reported ? entry_->reported : entry_->counted;
    const auto magnitude =
        delta > 0 ? static_cast<std::size_t>(delta)
                  : std::size_t{0} - static_cast<std::size_t>(delta);
    std::size_t cur = bytes.load(std::memory_order_relaxed);
    std::size_t next = 0;
    do {
        next = delta > 0         ? add_sat(cur, magnitude)
               : cur > magnitude ? cur - magnitude
                                 : 0;
    } while (
        !bytes.compare_exchange_weak(cur, next, std::memory_order_relaxed));
    if (kind == Kind::Reported) return;
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    if (delta < 0) ManagerAccess::wake(m);
}

std::size_t ExternalSlot::bytes() const noexcept {
    return entry_ == nullptr
               ? 0
               : add_sat(entry_->counted.load(std::memory_order_relaxed),
                         entry_->reported.load(std::memory_order_relaxed));
}

void ExternalSlot::detach() noexcept {
    if (entry_ == nullptr) return;
    entry_->counted.store(0, std::memory_order_relaxed);
    entry_->reported.store(0, std::memory_order_relaxed);
    entry_->state.store(ENTRY_FREE, std::memory_order_release);
    entry_ = nullptr;
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    ManagerAccess::wake(m);
}

std::vector<ExternalStats> external_stats() {
    Manager& m = Manager::get();
    std::vector<ExternalStats> out;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        const ExternalEntry& e = ManagerAccess::external_at(m, i);
        if (e.state.load(std::memory_order_acquire) != ENTRY_ATTACHED) {
            continue;
        }
        out.push_back({std::string(e.name, e.name_size),
                       add_sat(e.counted.load(std::memory_order_relaxed),
                               e.reported.load(std::memory_order_relaxed))});
    }
    return out;
}

}  // namespace dftracer::utils::memory::detail

namespace dftracer::utils::memory {

using namespace detail;

Reservation::Reservation(Reservation&& other) noexcept
    : pool_(other.pool_), bytes_(other.bytes_), status_(other.status_) {
    // The installed layout of a reservation, which inline code of a client
    // built against an older header reads: pool_ at 0, bytes_ at one pointer
    // and status_ at two, and nothing in the padding after status_.
    static_assert(sizeof(Reservation) == 3 * sizeof(void*));
    static_assert(alignof(Reservation) == alignof(void*));
    static_assert(offsetof(Reservation, pool_) == 0);
    static_assert(offsetof(Reservation, bytes_) == sizeof(void*));
    static_assert(offsetof(Reservation, status_) == 2 * sizeof(void*));
    static_assert(sizeof(status_) == 1);
    other.pool_ = nullptr;
    other.bytes_ = 0;
}

Reservation& Reservation::operator=(Reservation&& other) noexcept {
    if (this != &other) {
        release();
        pool_ = other.pool_;
        bytes_ = other.bytes_;
        status_ = other.status_;
        other.pool_ = nullptr;
        other.bytes_ = 0;
    }
    return *this;
}

Reservation::~Reservation() { release(); }

Status Reservation::grow(std::size_t bytes) noexcept {
    return grow(bytes, detail::ReclaimSlot{});
}

Status Reservation::grow(std::size_t bytes,
                         const detail::ReclaimSlot& own) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = untagged(pool_)->reserve(bytes, own);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

Status Reservation::try_grow(std::size_t bytes) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = untagged(pool_)->try_reserve(bytes);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

std::size_t Reservation::take_from(Reservation& other,
                                   std::size_t bytes) noexcept {
    PoolInternals::own_inherited(pool_, bytes_);
    PoolInternals::own_inherited(other.pool_, other.bytes_);
    const std::size_t moved = std::min(bytes, other.bytes_);
    if (pool_ == nullptr) {
        pool_ = other.pool_;
        status_ = Status::Ok;
    }
    other.bytes_ -= moved;
    bytes_ += moved;
    return moved;
}

void Reservation::release() noexcept {
    if (pool_ != nullptr && bytes_ != 0) {
        PoolInternals::sub_reserved(pool_, bytes_);
    }
    pool_ = nullptr;
    bytes_ = 0;
}

PoolHandle::PoolHandle(PoolHandle&& other) noexcept
    : pool_(other.pool_),
      generation_(other.generation_),
      status_(other.status_) {
    other.pool_ = nullptr;
}

PoolHandle& PoolHandle::operator=(PoolHandle&& other) noexcept {
    if (this != &other) {
        close();
        pool_ = other.pool_;
        generation_ = other.generation_;
        status_ = other.status_;
        other.pool_ = nullptr;
    }
    return *this;
}

PoolHandle::~PoolHandle() { close(); }

void PoolHandle::close() noexcept {
    if (pool_ != nullptr) PoolInternals::close(*pool_, generation_);
    pool_ = nullptr;
}

PoolHandle Pool::child(std::string_view name, PoolKind kind, Limits limits) {
    Manager& m = Manager::get();
    Pool* p = ManagerAccess::claim(m);
    if (p == nullptr) {
        return PoolHandle{nullptr, 0, Status::PoolTableFull};
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::SlotTaken);
#endif
    // A reaper that lost the slot can still hold its lock, so the slot is set
    // up under it. A slot is reused only after its last release: a count here
    // is a bug.
    const std::size_t cur = PoolInternals::lock(*p);
    if (cur != 0 || p->charged_.load(std::memory_order_relaxed) != 0) {
        abort_with("dftracer-utils memory: a reused pool slot holds bytes\n");
    }
    std::size_t size = std::min<std::size_t>(name.size(), NAME_CAPACITY - 1);
    std::memcpy(p->name_, name.data(), size);
    p->name_size_ = static_cast<std::uint8_t>(size);
    p->parent_ = id_;
    p->kind_ = kind;
    p->limit_.store(limits.bytes, std::memory_order_relaxed);
    p->peak_.store(0, std::memory_order_relaxed);
    std::uint32_t generation =
        p->generation_.load(std::memory_order_relaxed) + 1;
    p->generation_.store(generation, std::memory_order_release);
    PoolInternals::unlock(*p, 0);
    children_.fetch_add(1, std::memory_order_relaxed);
    open_children_.fetch_add(1, std::memory_order_relaxed);
    p->state_.store(STATE_OPEN, std::memory_order_release);
    return PoolHandle{p, generation, Status::Ok};
}

// OverCap only for a request past the whole cap. A cap refusal other
// requests hold through both tries is Pending: their release or refusal
// wakes, so the caller can try again.
Reservation Pool::reserve(std::size_t bytes) noexcept {
    return reserve(bytes, detail::ReclaimSlot{});
}

Reservation Pool::reserve(std::size_t bytes,
                          const detail::ReclaimSlot& own) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    const Admit admit = PoolInternals::reserve(m, *this, bytes, own.entry_);
    if (admit.status != Status::Ok) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::ReserveRefused);
#endif
        // A failed attempt that took cap room or a level's charge and gave it
        // back can make a grant pass stop on room that is free again.
        ManagerAccess::wake(m);
        t_cap_wait = admit.transient;
        return Reservation{nullptr, 0,
                           admit.transient ? Status::Pending : admit.status};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{PoolInternals::claim(m, this, bytes), bytes, Status::Ok};
}

bool detail::last_reserve_cap_wait() noexcept { return detail::t_cap_wait; }

Reservation Pool::try_reserve(std::size_t bytes) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    const Admit admit = PoolInternals::attempt(m, *this, bytes);
    if (admit.status != Status::Ok) {
        ManagerAccess::wake(m);
        return Reservation{nullptr, 0, admit.status};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{PoolInternals::claim(m, this, bytes), bytes, Status::Ok};
}

void Pool::raise_limit(std::size_t bytes) noexcept {
    std::size_t cur = limit_.load(std::memory_order_relaxed);
    while (cur != 0 && !limit_.compare_exchange_weak(
                           cur, cur + bytes, std::memory_order_relaxed)) {
    }
    if (cur != 0) ManagerAccess::wake(Manager::get());
}

std::string Pool::path() const {
    char buffer[PATH_DEPTH * (NAME_CAPACITY + 1)];
    std::size_t n =
        PoolInternals::path(Manager::get(), id_, buffer, sizeof(buffer));
    return std::string(buffer, n);
}

std::size_t Pool::live() const {
    return clamp_size(PoolInternals::snapshot(Manager::get()).sub_bytes[id_]);
}

std::size_t Pool::blocks() const {
    return clamp_size(PoolInternals::snapshot(Manager::get()).sub_blocks[id_]);
}

std::size_t Pool::peak() const {
    PoolInternals::snapshot(Manager::get());
    return PoolInternals::peak_of(*this);
}

std::size_t Pool::reserved() const noexcept {
    return reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK;
}

std::size_t Pool::adopted() const {
    Manager& m = Manager::get();
    return PoolInternals::adopted_by(m, PoolInternals::snapshot(m))[id_];
}

std::size_t Pool::exported() const noexcept {
    return clamp_size(exported_.load(std::memory_order_relaxed));
}

void Pool::add_exported(std::size_t bytes) noexcept {
    exported_.fetch_add(static_cast<std::ptrdiff_t>(bytes),
                        std::memory_order_relaxed);
}

void Pool::sub_exported(std::size_t bytes) noexcept {
    exported_.fetch_sub(static_cast<std::ptrdiff_t>(bytes),
                        std::memory_order_relaxed);
}

ReclaimSlot Pool::attach(Reclaimer& reclaimer) {
    std::size_t first = reclaimer.reclaimable();
    Manager& m = Manager::get();
    ReclaimEntry* e = ManagerAccess::claim_reclaimer(m);
    if (e == nullptr)
        return ReclaimSlot{nullptr, this, 0, Status::SlotTableFull};
    e->pool_id.store(id_, std::memory_order_relaxed);
    e->reclaimable.store(first, std::memory_order_relaxed);
    e->requested.store(0, std::memory_order_relaxed);
    std::uint32_t generation = e->generation.load(std::memory_order_relaxed);
    e->state.store(ENTRY_ATTACHED, std::memory_order_release);
    return ReclaimSlot{e, this, generation, Status::Ok};
}

void configure(const Config& config) noexcept {
    detail::ManagerAccess::apply(detail::Manager::get(), config);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::size_t detail::admitted_reservations() noexcept {
    return detail::ManagerAccess::admitted(detail::Manager::get());
}
#endif

Pool& root_pool() noexcept { return detail::Manager::get().root(); }

}  // namespace dftracer::utils::memory
