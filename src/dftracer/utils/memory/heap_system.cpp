// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/os_map.h>
#include <dftracer/utils/memory/settings.h>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>

namespace dftracer::utils::memory::detail {

namespace {
std::atomic<int> g_fatal_fd{STDERR_FILENO};
}  // namespace

int fatal_fd() noexcept { return g_fatal_fd.load(std::memory_order_relaxed); }

void set_fatal_fd(int fd) noexcept {
    g_fatal_fd.store(fd, std::memory_order_relaxed);
}

void abort_with(std::string_view message) noexcept {
    const char* data = message.data();
    std::size_t left = message.size();
    const int fd = fatal_fd();
    while (left > 0) {
        ssize_t n = ::write(fd, data, left);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        data += n;
        left -= static_cast<std::size_t>(n);
    }
    std::abort();
}

namespace {

constexpr std::size_t CREDIT_CHUNK = SYSTEM_CREDIT_CHUNK;
// A block past it is charged and freed exactly, so no block draws a chunk
// it leaves mostly unused.
constexpr std::size_t CREDIT_BLOCK_MAX = CREDIT_CHUNK / 2;
constexpr std::size_t CACHE_LINE = 64;

// One page per thread that allocates or frees through the system backend. A
// cache is never unmapped, so its page stays charged, and the next thread
// takes one an exited thread released.
struct SystemCache {
    AttribCache attrib;
    std::atomic<SystemCache*> list_next{nullptr};
    std::atomic<bool> in_use{true};
    // Bytes in backed_total() that no block uses yet. Only the owner changes
    // it, and a fork child for the threads it lost; the stats sum reads it.
    alignas(CACHE_LINE) std::atomic<std::size_t> credit{0};
    // Set by the owner while it moves bytes between credit and the counter,
    // so a fork never copies a move half done.
    std::atomic<bool> moving{false};
};
static_assert(sizeof(SystemCache) <= 4096);

thread_local SystemCache* t_cache = nullptr;
std::atomic<SystemCache*> g_system_caches{nullptr};
pthread_key_t g_system_key;
pthread_once_t g_system_once = PTHREAD_ONCE_INIT;
// Held by a fork from prepare to parent or child, by a thread exit and by a
// new cache, and by a credit move that met a fork.
pthread_mutex_t g_credit_lock = PTHREAD_MUTEX_INITIALIZER;
// Raised by a fork's prepare under the lock: a move that sees it waits for
// the fork on the lock.
std::atomic<bool> g_fork_pending{false};

// A credit move flags its cache, then reads the fork flag. A fork raises its
// flag, then waits for each cache's flag to drop, so it sees each move whole
// or not at all. A move that meets a fork runs under the lock, after it. A
// spend of owned credit is not a move.
class CreditMove {
   public:
    explicit CreditMove(SystemCache& c) noexcept : c_(c) {
        c.moving.store(true, std::memory_order_seq_cst);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::MoveFlagged);
#endif
        if (g_fork_pending.load(std::memory_order_seq_cst)) [[unlikely]] {
            c.moving.store(false, std::memory_order_release);
            ::pthread_mutex_lock(&g_credit_lock);
            locked_ = true;
        }
    }
    ~CreditMove() {
        if (locked_) {
            ::pthread_mutex_unlock(&g_credit_lock);
        } else {
            c_.moving.store(false, std::memory_order_release);
        }
    }
    CreditMove(const CreditMove&) = delete;
    CreditMove& operator=(const CreditMove&) = delete;

   private:
    SystemCache& c_;
    bool locked_ = false;
};

// Credit goes down before the counter does, so it never falls below the
// blocks it counts.
void drop_credit(SystemCache& c) noexcept {
    const std::size_t left = c.credit.load(std::memory_order_relaxed);
    if (left == 0) return;
    c.credit.store(0, std::memory_order_relaxed);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CreditTaken);
#endif
    uncharge_backed(left);
}

void return_own(SystemCache& c) noexcept {
    if (c.credit.load(std::memory_order_relaxed) == 0) return;
    const CreditMove move(c);
    drop_credit(c);
}

// The owner charges @p bytes. A small block spends credit, or draws a chunk
// within the limit; a refused chunk gives the spare credit back. A large
// block and a refused chunk are charged exactly, into @p exact.
bool charge_block(SystemCache& c, std::size_t bytes, bool fallible,
                  BackCharge& exact) noexcept {
    const bool small = bytes <= CREDIT_BLOCK_MAX;
    const std::size_t have = c.credit.load(std::memory_order_relaxed);
    if (small && have >= bytes) [[likely]] {
        c.credit.store(have - bytes, std::memory_order_relaxed);
        return true;
    }
    const Limit limit = limit_for(fallible);
    if (small) {
        const CreditMove move(c);
        BackCharge chunk;
        if (charge_backing(CREDIT_CHUNK, limit, chunk)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::CreditDrawn);
#endif
            c.credit.store(have + CREDIT_CHUNK - bytes,
                           std::memory_order_relaxed);
            return true;
        }
        drop_credit(c);
    }
    return charge_backing(bytes, limit, exact);
}

// The owner gives back the @p bytes of a block charge_block() charged on
// any thread. Credit past two chunks goes to the counter.
void credit_back(SystemCache& c, std::size_t bytes) noexcept {
    if (bytes > CREDIT_BLOCK_MAX) {
        uncharge_backed(bytes);
        return;
    }
    const std::size_t have = c.credit.load(std::memory_order_relaxed) + bytes;
    if (have <= 2 * CREDIT_CHUNK) {
        c.credit.store(have, std::memory_order_relaxed);
        return;
    }
    const CreditMove move(c);
    c.credit.store(CREDIT_CHUNK, std::memory_order_relaxed);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CreditTaken);
#endif
    uncharge_backed(have - CREDIT_CHUNK);
}

// The lock first, so a move that meets the flag waits on it; then the flag,
// then each cache's move.
void fork_prepare() noexcept {
    ::pthread_mutex_lock(&g_credit_lock);
    g_fork_pending.store(true, std::memory_order_seq_cst);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ForkLocked);
#endif
    for (SystemCache* c = g_system_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->list_next.load(std::memory_order_relaxed)) {
        if (!c->moving.load(std::memory_order_seq_cst)) continue;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::ForkSawMove);
#endif
        while (c->moving.load(std::memory_order_seq_cst)) ::sched_yield();
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ForkScanned);
#endif
}

void fork_parent() noexcept {
    g_fork_pending.store(false, std::memory_order_relaxed);
    ::pthread_mutex_unlock(&g_credit_lock);
}

// The caches of threads that did not survive the fork are free again, and
// their credit goes back to the counter. A move flag a lost thread raised
// after the prepare's wait goes down, or the next fork waits on it forever.
void fork_child() noexcept {
    g_fork_pending.store(false, std::memory_order_relaxed);
    SystemCache* own = t_cache;
    for (SystemCache* c = g_system_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->list_next.load(std::memory_order_relaxed)) {
        if (c == own) continue;
        const std::size_t left = c->credit.load(std::memory_order_relaxed);
        c->credit.store(0, std::memory_order_relaxed);
        if (left != 0) uncharge_backed(left);
        c->moving.store(false, std::memory_order_relaxed);
        c->in_use.store(false, std::memory_order_relaxed);
    }
    ::pthread_mutex_unlock(&g_credit_lock);
}

// The return and the free mark are one step for a fork.
void release_cache(void* arg) {
    auto* c = static_cast<SystemCache*>(arg);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CreditExit);
#endif
    ::pthread_mutex_lock(&g_credit_lock);
    drop_credit(*c);
    attrib_set_scope(c->attrib, GENERAL_POOL_ID);
    t_cache = nullptr;
    c->in_use.store(false, std::memory_order_release);
    ::pthread_mutex_unlock(&g_credit_lock);
}

// Before the first cache, so a fork never misses one.
void system_init() {
    if (::pthread_key_create(&g_system_key, release_cache) != 0 ||
        ::pthread_atfork(fork_prepare, fork_parent, fork_child) != 0) {
        abort_with("dftracer-utils memory: cannot register thread hooks\n");
    }
}

}  // namespace

void install_system_fork_hooks() noexcept {
    ::pthread_once(&g_system_once, system_init);
}

namespace {

std::size_t cache_bytes() noexcept {
    static const auto bytes = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    return bytes;
}

// The page meets @p limit as the request that needs it does: null when the
// cap or the map refuses it. Under the lock, so a fork sees the charge and
// the listed cache together.
SystemCache* new_cache(const Limit& limit) noexcept {
    const std::size_t bytes = cache_bytes();
    ::pthread_mutex_lock(&g_credit_lock);
    BackCharge charge;
    SystemCache* c = nullptr;
    if (charge_backing(bytes, limit, charge)) {
        void* raw = os_mmap(nullptr, bytes, PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANON, -1, 0);
        if (raw == MAP_FAILED) {
            refund_backing(charge);
            note_refused(Refused::Map);
        } else {
            c = new (raw) SystemCache{};
            attrib_register(c->attrib);
            c->list_next.store(g_system_caches.load(std::memory_order_relaxed),
                               std::memory_order_relaxed);
            g_system_caches.store(c, std::memory_order_release);
        }
    }
    ::pthread_mutex_unlock(&g_credit_lock);
    return c;
}

SystemCache* take_cache(const Limit& limit) noexcept {
    for (SystemCache* c = g_system_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->list_next.load(std::memory_order_relaxed)) {
        if (!c->in_use.exchange(true, std::memory_order_acquire)) return c;
    }
    return new_cache(limit);
}

// A thread with no cache takes one, or maps one within @p limit; null when
// that is refused.
[[gnu::noinline]] SystemCache* attach_cache(const Limit& limit) noexcept {
    ::pthread_once(&g_system_once, system_init);
    SystemCache* c = take_cache(limit);
    if (c == nullptr) return nullptr;
    t_cache = c;
    if (::pthread_setspecific(g_system_key, c) != 0) {
        abort_with("dftracer-utils memory: cannot register thread cache\n");
    }
    return c;
}

SystemCache* cache_within(const Limit& limit) noexcept {
    if (t_cache == nullptr) [[unlikely]]
        return attach_cache(limit);
    return t_cache;
}

// An infallible request of @p size bytes whose cache page the cap refuses
// ends the process.
SystemCache& local_cache(const Limit& limit, std::size_t size) {
    SystemCache* c = cache_within(limit);
    if (c == nullptr) [[unlikely]]
        out_of_memory(size);
    return *c;
}

}  // namespace

AttribCache& system_attrib() {
    if (t_cache != nullptr) [[likely]]
        return t_cache->attrib;
    return local_cache(limit_for(false), cache_bytes()).attrib;
}

AttribCache& system_attrib(std::size_t request) {
    if (t_cache != nullptr) [[likely]]
        return t_cache->attrib;
    return local_cache(limit_for(false), request).attrib;
}

AttribCache* system_try_attrib() noexcept {
    if (t_cache != nullptr) [[likely]]
        return &t_cache->attrib;
    SystemCache* c = attach_cache(limit_for(true));
    return c == nullptr ? nullptr : &c->attrib;
}

void system_return_credit() noexcept {
    if (SystemCache* c = t_cache) return_own(*c);
}

std::size_t system_credit_total() noexcept {
    std::size_t total = 0;
    for (SystemCache* c = g_system_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->list_next.load(std::memory_order_relaxed)) {
        total += c->credit.load(std::memory_order_relaxed);
    }
    return total;
}

std::size_t system_thread_credit() noexcept {
    return t_cache == nullptr ? 0
                              : t_cache->credit.load(std::memory_order_relaxed);
}

template <bool Fatal>
void* system_allocate_in(std::size_t size, std::size_t align);

// A cold thread's cache page and its block meet one limit.
template <bool Fatal>
[[gnu::noinline]] void* system_allocate_cold(std::size_t size,
                                             std::size_t align) {
    const CapSnapshot snapshot;
    if constexpr (Fatal) {
        local_cache(limit_for(false), size);
    } else if (attach_cache(limit_for(true)) == nullptr) {
        return nullptr;
    }
    return system_allocate_in<Fatal>(size, align);
}

// posix_memalign, not aligned_alloc: aligned_alloc rounds the size up to the
// alignment, and the slack would hide an overrun from ASan.
template <bool Fatal>
void* system_allocate_in(std::size_t size, std::size_t align) {
    if (align == 0 || (align & (align - 1)) != 0) {
        abort_with("dftracer-utils memory: alignment is not a power of two\n");
    }
    std::size_t offset =
        align > SYSTEM_HEADER_SIZE ? align : SYSTEM_HEADER_SIZE;
    if (offset > std::numeric_limits<std::uint32_t>::max() ||
        size > std::numeric_limits<std::size_t>::max() - offset) {
        if constexpr (Fatal) size_overflow();
        note_refused(Refused::Size);
        return nullptr;
    }
    // The C library backs the whole block, header and alignment prefix
    // included, so that is the backed charge, and it meets the cap as a page
    // backing does.
    const std::size_t total = offset + size;
    SystemCache* cache = t_cache;
    if (cache == nullptr) [[unlikely]]
        return system_allocate_cold<Fatal>(size, align);
    BackCharge exact;
    if (!charge_block(*cache, total, !Fatal, exact)) {
        if constexpr (Fatal) out_of_memory(size);
        return nullptr;
    }
    void* base = nullptr;
    if (::posix_memalign(&base, offset, total) != 0) {
        if (exact.bytes != 0) {
            refund_backing(exact);
        } else {
            credit_back(*cache, total);
        }
        note_refused(Refused::Map);
        if constexpr (Fatal) out_of_memory(size);
        return nullptr;
    }
    void* p = static_cast<char*>(base) + offset;
    AttribCache& attrib = cache->attrib;
    *system_header(p) =
        SystemHeader{static_cast<std::uint64_t>(size),
                     static_cast<std::uint32_t>(offset), attrib.scope};
    attrib_charge_any(attrib, size);
    return p;
}

void* system_allocate(std::size_t size, std::size_t align) {
    return system_allocate_in<true>(size, align);
}

void* system_try_allocate(std::size_t size, std::size_t align) {
    return system_allocate_in<false>(size, align);
}

// A free never needs a cache of its own: a cold thread maps one within the
// fallible cap, and one the cap refuses credits the pool directly and gives
// its bytes straight back to the counters.
void system_deallocate(void* p) noexcept {
    if (p == nullptr) return;
    SystemHeader* header = system_header(p);
    const std::size_t size = header->size;
    const std::size_t total = header->offset + size;
    const std::uint16_t pool = header->pool_id;
    SystemCache* cache = t_cache;
    if (cache == nullptr) [[unlikely]]
        cache = attach_cache(limit_for(true));
    if (cache != nullptr) [[likely]] {
        attrib_credit_any(cache->attrib, pool, size);
    } else {
        attrib_direct(pool, -static_cast<std::ptrdiff_t>(size), -1);
    }
    std::free(static_cast<char*>(p) - header->offset);
    if (cache != nullptr) [[likely]] {
        credit_back(*cache, total);
        return;
    }
    uncharge_backed(total);
}

void system_deallocate(void* p, std::size_t size) noexcept {
    if (p == nullptr) return;
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    if (system_header(p)->size != size) {
        abort_with(
            "dftracer-utils memory: sized free does not match the allocated "
            "size\n");
    }
#else
    (void)size;
#endif
    system_deallocate(p);
}

// A C library block has no size class to grow into, and a block resized in
// place would hide an overrun past the new size from ASan.
void* system_reallocate(void* p, std::size_t old_size, std::size_t new_size,
                        std::size_t align) {
    if (align == 0 || (align & (align - 1)) != 0) {
        abort_with("dftracer-utils memory: alignment is not a power of two\n");
    }
    if (p == nullptr) return system_allocate(new_size, align);
    SystemHeader* header = system_header(p);
#ifdef DFTRACER_UTILS_MEMORY_CHECKS
    if (header->size != old_size) {
        abort_with(
            "dftracer-utils memory: sized free does not match the allocated "
            "size\n");
    }
#endif
    if (new_size == header->size &&
        (reinterpret_cast<std::uintptr_t>(p) & (align - 1)) == 0) {
        return p;
    }
    void* moved;
    {
        // A cold thread's cache and the moved block meet one limit.
        const CapSnapshot snapshot;
        ScopeOverride scope{system_attrib(new_size), header->pool_id};
        moved = system_allocate(new_size, align);
    }
    std::memcpy(moved, p, std::min(old_size, new_size));
    system_deallocate(p);
    return moved;
}

}  // namespace dftracer::utils::memory::detail
