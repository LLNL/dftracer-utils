// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <string>

namespace dftracer::utils::dstd {

namespace {
constexpr std::size_t CHUNK_ALIGN = 8;
// Room for the shared count block and the Chunk in front of the bytes, so a
// chunk block keeps the power-of-two size its heap size class holds.
constexpr std::size_t CHUNK_HEAD_RESERVE = 64;

String id_text(std::uint32_t id) {
    char buf[16];
    const auto r = to_chars(buf, buf + sizeof(buf), id);
    return String(buf, r.ptr);
}

/// The one block of a chunk: the shared count block that holds the Chunk, then
/// the chunk bytes. The bytes start past the whole count block, so nothing
/// depends on where the library puts the Chunk inside it. `allocate` runs
/// before the Chunk is made and tells it where its bytes start and how large
/// the block is.
struct ChunkPlace {
    char* data = nullptr;
    std::size_t block = 0;
};

template <class T>
class ChunkBlockAllocator {
   public:
    using value_type = T;
    using size_type = std::size_t;
    using difference_type = std::ptrdiff_t;
    using propagate_on_container_move_assignment = std::true_type;
    using is_always_equal = std::false_type;

    ChunkBlockAllocator(memory::Pool& pool, std::size_t bytes,
                        ChunkPlace* place) noexcept
        : pool_(&pool), bytes_(bytes), place_(place) {}
    template <class U>
    ChunkBlockAllocator(const ChunkBlockAllocator<U>& other) noexcept
        : pool_(&other.pool()), bytes_(other.bytes()), place_(other.place()) {}

    memory::Pool& pool() const noexcept { return *pool_; }
    std::size_t bytes() const noexcept { return bytes_; }
    ChunkPlace* place() const noexcept { return place_; }

    [[nodiscard]] T* allocate(std::size_t /*n*/) {
        static_assert(HEAD <= CHUNK_HEAD_RESERVE);
        auto* block = static_cast<char*>(
            memory::detail::allocate(HEAD + bytes_, ALIGN, *pool_));
        place_->data = block + HEAD;
        place_->block = HEAD + bytes_;
        return reinterpret_cast<T*>(block);
    }

    void deallocate(T* p, std::size_t /*n*/) noexcept {
        memory::detail::deallocate(p, HEAD + bytes_);
    }

   private:
    static constexpr std::size_t ALIGN = alignof(T) > CHUNK_ALIGN ? alignof(T)
                                                                  : CHUNK_ALIGN;
    static constexpr std::size_t HEAD = (sizeof(T) + ALIGN - 1) & ~(ALIGN - 1);

    memory::Pool* pool_;
    std::size_t bytes_;
    ChunkPlace* place_;
};

std::uint64_t next_identity() noexcept {
    static std::atomic<std::uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

}  // namespace

void StringIntern::release_bytes(void* p, std::size_t bytes) noexcept {
    memory::detail::deallocate(p, bytes);
}

StringIntern::StringIntern(memory::Pool* pool)
    : pool_(pool ? pool : &memory::detail::Manager::get().general()),
      shards_(make_owned<Shard>(SHARDS)),
      identity_(next_identity()) {}

StringIntern::~StringIntern() {
    for (std::size_t s = 0; s < SHARDS; ++s) {
        if (auto* i = shards_[s].index.load(std::memory_order_relaxed))
            delete_index(i);
        for (auto* old = shards_[s].retired; old;) {
            auto* next = old->retired_next;
            delete_index(old);
            old = next;
        }
    }
    free_directory(chunk_dir_, CHUNK_BLOCK_SIZE);
    free_directory(directory_, BLOCK_SIZE);
    free_directory(log_, BLOCK_SIZE);
}

void StringIntern::set_single_writer() noexcept { single_writer_ = true; }

std::uint32_t StringIntern::find(StringView sv) const {
    return lookup(hash(sv), sv);
}

std::uint32_t StringIntern::get_or_insert(StringView sv) {
    const auto h = hash(sv);
    if (auto id = lookup(h, sv); id != NO_ID) return id;

    Shard& sh = shards_[shard_of(h)];
    std::unique_lock lock(sh.mu, std::defer_lock);
    // A single writer races no insert, so the lookup above holds.
    if (!single_writer_) {
        lock.lock();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        detail::g_intern_insert_locks.fetch_add(1, std::memory_order_relaxed);
#endif
        if (auto id = lookup(h, sv); id != NO_ID) return id;
    }

    const char* record = write_record(sh, sv);
    std::uint32_t id;
    // A loaded id holds its slot, so the next free one is taken.
    do {
        id = static_cast<std::uint32_t>(
            next_id_.fetch_add(1, std::memory_order_relaxed));
    } while (!bind_slot(id, record));
    index_insert(sh, h, id);
    return id;
}

StringIntern::InsertStatus StringIntern::insert_at_id(std::uint32_t id,
                                                      StringView sv) {
    if (id >= FAST_CAPACITY) return InsertStatus::OutOfRange;

    const auto h = hash(sv);
    Shard& sh = shards_[shard_of(h)];
    std::lock_guard lock(sh.mu);

    if (slot_value(id) == nullptr) {
        const auto known = lookup(h, sv);
        const char* record =
            known != NO_ID ? slot_value(known) : write_record(sh, sv);
        if (bind_slot(id, record)) {
            if (known == NO_ID) index_insert(sh, h, id);
            return InsertStatus::Ok;
        }
    }
    return record_view(slot_value(id)) == sv ? InsertStatus::Ok
                                             : InsertStatus::Conflict;
}

StringView StringIntern::resolve(std::uint32_t id) const {
    if (id >= FAST_CAPACITY) {
        if (is_value_id(id))
            if (const StringIntern* table = attached_values(value_slot(id)))
                return table->resolve(id & VALUE_ID_MASK);
        fatal("string intern: id is out of range", id_text(id).c_str());
    }
    const auto* p = slot_value(id);
    return p ? record_view(p) : StringView{};
}

StringIntern::Location StringIntern::locate(std::uint32_t id) const {
    if (is_value_id(id)) {
        const StringIntern* table = attached_values(value_slot(id));
        if (!table) return {nullptr, 0, 0, 0};
        Location loc = table->locate(id & VALUE_ID_MASK);
        loc.chunk |= id & ~VALUE_ID_MASK;
        return loc;
    }
    const auto* p = id < FAST_CAPACITY ? slot_value(id) : nullptr;
    if (!p) return {nullptr, 0, 0, 0};
    const auto v = record_view(p);
    const auto c = record_chunk(p);
    return {v.data(), static_cast<std::uint32_t>(v.size()), c,
            static_cast<std::uint32_t>(v.data() - chunk_ref(c)->get()->data())};
}

SharedPtr<StringIntern::Chunk> StringIntern::chunk(std::uint32_t i) const {
    if (is_value_id(i)) {
        const StringIntern* table = attached_values(value_slot(i));
        if (!table) fatal("string intern: a value chunk of no attached table");
        return table->chunk(i & VALUE_ID_MASK);
    }
    return *chunk_ref(i);
}

std::size_t StringIntern::entry_count() const {
    auto n = entry_count_.load(std::memory_order_acquire);
    const auto start = n;
    for (;; ++n) {
        auto* block = log_.load(n >> BLOCK_BITS);
        if (!block ||
            block[n & (BLOCK_SIZE - 1)].load(std::memory_order_acquire) == 0)
            break;
    }
    auto seen = start;
    while (seen < n &&
           !entry_count_.compare_exchange_weak(
               seen, n, std::memory_order_release, std::memory_order_relaxed)) {
    }
    return n;
}

std::uint32_t StringIntern::entry_id(std::size_t n) const {
    auto* block = log_.load(n >> BLOCK_BITS);
    if (!block) return 0;
    const auto v = block[n & (BLOCK_SIZE - 1)].load(std::memory_order_acquire);
    return v == 0 ? 0 : v - 1;
}

StringView StringIntern::intern(StringView sv) {
    return resolve(get_or_insert(sv));
}

const char* StringIntern::slot_value(std::uint32_t id) const {
    if (id >= FAST_CAPACITY) return nullptr;
    auto* block = directory_.load(id >> BLOCK_BITS);
    if (!block) return nullptr;
    return block[id & (BLOCK_SIZE - 1)].load(std::memory_order_acquire);
}

StringView StringIntern::record_view(const void* rec) {
    const auto* bytes = static_cast<const char*>(rec);
    std::uint32_t len;
    std::memcpy(&len, bytes, sizeof len);
    return {bytes + RECORD_HEADER, len};
}

std::uint32_t StringIntern::record_chunk(const void* rec) {
    std::uint32_t c;
    std::memcpy(&c, static_cast<const char*>(rec) + 4, sizeof c);
    return c;
}

/// An entry is written once before any record in its chunk is published, so
/// a reader that saw such a record may read it.
const StringIntern::ChunkRef* StringIntern::chunk_ref(std::uint32_t i) const {
    auto* block = chunk_dir_.load(i >> CHUNK_BLOCK_BITS);
    return &block[i & (CHUNK_BLOCK_SIZE - 1)];
}

std::size_t StringIntern::shard_of(std::size_t h) {
    return (h >> 40) & (SHARDS - 1);
}

std::uint32_t StringIntern::add_chunk(std::size_t bytes) {
    const auto n = chunk_count_.fetch_add(1, std::memory_order_relaxed);
    if (n >= CHUNK_DIRECTORY_SIZE * CHUNK_BLOCK_SIZE) {
        fatal("string intern: exhausted the chunk table");
    }
    auto& dir = entry(chunk_dir_, n >> CHUNK_BLOCK_BITS);
    auto* block = ensure_array(dir, CHUNK_BLOCK_SIZE);
    block[n & (CHUNK_BLOCK_SIZE - 1)] = make_chunk(bytes);
    return static_cast<std::uint32_t>(n);
}

/// Caller holds the shard's mutex. Publish the result through a slot.
const char* StringIntern::write_record(Shard& sh, StringView sv) {
    const std::size_t need = (RECORD_HEADER + sv.size() + 3) & ~std::size_t{3};
    std::uint32_t c;
    std::size_t off;
    if (need > CHUNK_BYTES - CHUNK_HEAD_RESERVE) {
        c = add_chunk(need);
        off = 0;
    } else {
        // cur_size is the whole block; its first CHUNK_HEAD_RESERVE bytes go
        // to the chunk's own header.
        if (!sh.have_cur ||
            sh.cur_used + need > sh.cur_size - CHUNK_HEAD_RESERVE) {
            std::size_t size = sh.have_cur
                                   ? std::min(sh.cur_size * 2, CHUNK_BYTES)
                                   : FIRST_CHUNK_BYTES;
            while (size - CHUNK_HEAD_RESERVE < need) size *= 2;
            sh.cur = add_chunk(size - CHUNK_HEAD_RESERVE);
            sh.cur_size = size;
            sh.have_cur = true;
            sh.cur_used = 0;
        }
        c = sh.cur;
        off = sh.cur_used;
        sh.cur_used += need;
    }
    auto* rec = const_cast<char*>(chunk_ref(c)->get()->data()) + off;
    const auto len = static_cast<std::uint32_t>(sv.size());
    std::memcpy(rec, &len, sizeof len);
    std::memcpy(rec + 4, &c, sizeof c);
    if (!sv.empty()) std::memcpy(rec + RECORD_HEADER, sv.data(), sv.size());
    return rec;
}

StringIntern::Index* StringIntern::make_index(std::size_t slots) {
    const std::size_t bytes = slot_offset() + slots * sizeof(IndexSlot);
    auto* block = static_cast<char*>(memory::detail::allocate(
        bytes, alignof(std::atomic<std::uint64_t>), *pool_));
    allocated_.fetch_add(bytes, std::memory_order_relaxed);
    auto* idx = new (block) Index;
    idx->mask = slots - 1;
    idx->slots = reinterpret_cast<IndexSlot*>(block + slot_offset());
    idx->retired_next = nullptr;
    std::uninitialized_value_construct_n(idx->slots, slots);
    return idx;
}

void StringIntern::delete_index(Index* idx) {
    const std::size_t slots = idx->mask + 1;
    std::destroy_n(idx->slots, slots);
    const std::size_t bytes = slot_offset() + slots * sizeof(IndexSlot);
    memory::detail::deallocate(idx, bytes);
    allocated_.fetch_sub(bytes, std::memory_order_relaxed);
}

std::uint32_t StringIntern::lookup(std::size_t h, StringView sv) const {
    const auto* idx =
        shards_[shard_of(h)].index.load(std::memory_order_acquire);
    if (!idx) return NO_ID;
    const std::uint64_t tag = static_cast<std::uint32_t>(h);
    for (std::size_t i = h & idx->mask;; i = (i + 1) & idx->mask) {
        auto v = idx->slots[i].load(std::memory_order_acquire);
        if (v == 0) return NO_ID;
        if ((v >> 32) != tag) continue;
        const auto id = static_cast<std::uint32_t>(v) - 1;
        const auto* s = slot_value(id);
        if (s && record_view(s) == sv) return id;
    }
}

/// Caller holds the shard's mutex.
void StringIntern::index_insert(Shard& sh, std::size_t h, std::uint32_t id) {
    auto* idx = sh.index.load(std::memory_order_relaxed);
    if (!idx) {
        idx = make_index(INITIAL_INDEX_SLOTS);
        sh.index.store(idx, std::memory_order_release);
    } else if ((sh.index_size + 1) * 4 >= (idx->mask + 1) * 3) {
        idx = grow_index(sh);
    }
    const std::uint64_t v =
        (static_cast<std::uint64_t>(static_cast<std::uint32_t>(h)) << 32) |
        (static_cast<std::uint64_t>(id) + 1);
    for (std::size_t i = h & idx->mask;; i = (i + 1) & idx->mask) {
        if (idx->slots[i].load(std::memory_order_relaxed) == 0) {
            idx->slots[i].store(v, std::memory_order_release);
            break;
        }
    }
    ++sh.index_size;
}

StringIntern::Index* StringIntern::grow_index(Shard& sh) {
    auto* old = sh.index.load(std::memory_order_relaxed);
    auto* fresh = make_index((old->mask + 1) * 2);
    for (std::size_t i = 0; i <= old->mask; ++i) {
        auto v = old->slots[i].load(std::memory_order_relaxed);
        if (v == 0) continue;
        const auto h32 = static_cast<std::size_t>(v >> 32);
        for (std::size_t j = h32 & fresh->mask;; j = (j + 1) & fresh->mask) {
            if (fresh->slots[j].load(std::memory_order_relaxed) == 0) {
                fresh->slots[j].store(v, std::memory_order_relaxed);
                break;
            }
        }
    }
    old->retired_next = sh.retired;
    sh.retired = old;
    sh.index.store(fresh, std::memory_order_release);
    return fresh;
}

/// A slot holds `id + 1`, so a reader stops at the first empty slot and never
/// sees a hole below the count it returns.
void StringIntern::log_entry(std::uint32_t id) {
    const auto n = log_next_.fetch_add(1, std::memory_order_relaxed);
    auto& dir = entry(log_, n >> BLOCK_BITS);
    auto* block = ensure_array(dir, BLOCK_SIZE);
    block[n & (BLOCK_SIZE - 1)].store(id + 1, std::memory_order_release);
}

bool StringIntern::bind_slot(std::uint32_t id, const void* record) {
    if (id >= FAST_CAPACITY) {
        fatal("string intern: exhausted the id space at", id_text(id).c_str());
    }
    auto& dir = entry(directory_, id >> BLOCK_BITS);
    auto* block = ensure_array(dir, BLOCK_SIZE);
    const char* expected = nullptr;
    if (!block[id & (BLOCK_SIZE - 1)].compare_exchange_strong(
            expected, static_cast<const char*>(record),
            std::memory_order_acq_rel))
        return false;
    log_entry(id);
    return true;
}

std::size_t StringIntern::hash(StringView sv) const {
    return static_cast<std::size_t>(hash::xxh3_64(sv));
}

template <class T>
T* StringIntern::make_array(std::size_t n) const {
    void* p = memory::detail::allocate(n * sizeof(T), alignof(T), *pool_);
    allocated_.fetch_add(n * sizeof(T), std::memory_order_relaxed);
    auto* a = static_cast<T*>(p);
    std::uninitialized_value_construct_n(a, n);
    return a;
}

template <class T>
void StringIntern::free_array(T* a, std::size_t n) noexcept {
    if (!a) return;
    std::destroy_n(a, n);
    memory::detail::deallocate(a, n * sizeof(T));
    allocated_.fetch_sub(n * sizeof(T), std::memory_order_relaxed);
}

template <class T>
T* StringIntern::ensure_array(std::atomic<T*>& slot, std::size_t n) {
    T* current = slot.load(std::memory_order_acquire);
    if (current) return current;
    T* fresh = make_array<T>(n);
    if (slot.compare_exchange_strong(current, fresh,
                                     std::memory_order_acq_rel)) {
        return fresh;
    }
    free_array(fresh, n);
    return current;
}

template <class T>
StringIntern::Array<T> StringIntern::make_owned(std::size_t n) const {
    return Array<T>(make_array<T>(n), n);
}

template <class Block, std::size_t N>
typename StringIntern::Directory<Block, N>::Entry& StringIntern::entry(
    Directory<Block, N>& dir, std::size_t i) {
    using D = Directory<Block, N>;
    auto& top = dir.top[i >> D::LEAF_BITS];
    auto* leaf = ensure_array(top, D::LEAF);
    return leaf[i & (D::LEAF - 1)];
}

template <class Block, std::size_t N>
void StringIntern::free_directory(Directory<Block, N>& dir,
                                  std::size_t block_size) noexcept {
    using D = Directory<Block, N>;
    for (auto& top : dir.top) {
        auto* leaf = top.load(std::memory_order_relaxed);
        if (!leaf) continue;
        for (std::size_t i = 0; i < D::LEAF; ++i)
            free_array(leaf[i].load(std::memory_order_relaxed), block_size);
        free_array(leaf, D::LEAF);
    }
}

SharedPtr<StringIntern::Chunk> StringIntern::make_chunk(std::size_t bytes) {
    ChunkPlace place;
    SharedPtr<Chunk> chunk = std::allocate_shared<Chunk>(
        ChunkBlockAllocator<Chunk>(*pool_, bytes, &place), place.data, bytes);
    allocated_.fetch_add(place.block, std::memory_order_relaxed);
    return chunk;
}

}  // namespace dftracer::utils::dstd
