// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_FOLD_EVENT_H
#define DFTRACER_UTILS_TRACE_VIEWS_FOLD_EVENT_H

#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <simdjson.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>
#include <variant>

// The owned event the fold-fusion scan core batches, kept in its own header so
// both the Fold interface and the event accessor depend on the data, not on
// each other.
namespace dftracer::utils::trace::views::detail {

/// Fixed-size chunks the entry lists of many events take their storage from.
/// A block it hands out never moves. reset() hands every block out again.
template <class T>
class ChunkArena {
    static_assert(std::is_trivially_destructible_v<T>);

   public:
    /// The first chunk holds MIN_CHUNK_ENTRIES and each new one twice the one
    /// before, up to CHUNK_ENTRIES, so a buffer of a few events stays small.
    static constexpr std::size_t MIN_CHUNK_ENTRIES = 64;
    static constexpr std::size_t CHUNK_ENTRIES = 4096;
    /// Chunks reset() keeps for the next batch. The rest are freed.
    static constexpr std::size_t RETAIN_CHUNKS = 16;

    T* allocate(std::size_t n) {
        while (current_ < chunks_.size()) {
            Chunk& chunk = chunks_[current_];
            if (chunk.capacity - used_ >= n) {
                T* out = chunk.data.get() + used_;
                used_ += n;
                return out;
            }
            ++current_;
            used_ = 0;
        }
        const std::size_t step =
            chunks_.empty()
                ? MIN_CHUNK_ENTRIES
                : std::min(CHUNK_ENTRIES, chunks_.back().capacity * 2);
        const std::size_t capacity = std::max(n, step);
        chunks_.push_back(Chunk{dstd::make_unique<T[]>(capacity), capacity});
        current_ = chunks_.size() - 1;
        used_ = n;
        return chunks_.back().data.get();
    }
    /// Grows the block `allocate` handed out last from `capacity` to `wanted`
    /// entries in place. False when it is not the last block or the chunk has
    /// no room, and nothing changes.
    bool extend(const T* block, std::size_t capacity, std::size_t wanted) {
        if (current_ >= chunks_.size()) return false;
        Chunk& chunk = chunks_[current_];
        if (block + capacity != chunk.data.get() + used_) return false;
        if (chunk.capacity - used_ < wanted - capacity) return false;
        used_ += wanted - capacity;
        return true;
    }
    void reset() {
        if (chunks_.size() > RETAIN_CHUNKS) chunks_.resize(RETAIN_CHUNKS);
        current_ = 0;
        used_ = 0;
    }
    std::size_t bytes() const {
        std::size_t total = 0;
        for (const Chunk& chunk : chunks_) total += chunk.capacity * sizeof(T);
        return total;
    }

   private:
    struct Chunk {
        dstd::UniquePtr<T[]> data;
        std::size_t capacity = 0;
    };
    dstd::Vector<Chunk> chunks_;
    std::size_t current_ = 0;
    std::size_t used_ = 0;
};

/// A vector of trivially copyable entries that takes its storage from a
/// ChunkArena while bound to one, and from the heap otherwise. A copy owns its
/// entries on the heap, so an event copied out of a batch outlives the batch;
/// a bound list is valid until its arena resets.
template <class T>
class ArenaVec {
    static_assert(std::is_trivially_destructible_v<T>);

   public:
    using value_type = T;
    using iterator = T*;
    using const_iterator = const T*;

    ArenaVec() = default;
    ArenaVec(const ArenaVec& other) { assign(other.data_, other.size_); }
    ArenaVec(ArenaVec&& other) noexcept
        : data_(other.data_),
          size_(other.size_),
          capacity_(other.capacity_),
          arena_(other.arena_) {
        other.data_ = nullptr;
        other.size_ = 0;
        other.capacity_ = 0;
        other.arena_ = nullptr;
    }
    ArenaVec& operator=(const ArenaVec& other) {
        if (this != &other) {
            size_ = 0;
            assign(other.data_, other.size_);
        }
        return *this;
    }
    ArenaVec& operator=(ArenaVec&& other) noexcept {
        if (this != &other) {
            free_owned();
            data_ = other.data_;
            size_ = other.size_;
            capacity_ = other.capacity_;
            arena_ = other.arena_;
            other.data_ = nullptr;
            other.size_ = 0;
            other.capacity_ = 0;
            other.arena_ = nullptr;
        }
        return *this;
    }
    ~ArenaVec() { free_owned(); }

    /// Takes storage from `arena` from here on. Drops what the list held, so
    /// a slot whose arena reset starts empty.
    void bind(ChunkArena<T>* arena) {
        free_owned();
        data_ = nullptr;
        size_ = 0;
        capacity_ = 0;
        arena_ = arena;
    }

    std::size_t size() const { return size_; }
    bool empty() const { return size_ == 0; }
    std::size_t capacity() const { return capacity_; }
    T* data() { return data_; }
    const T* data() const { return data_; }
    T* begin() { return data_; }
    T* end() { return data_ + size_; }
    const T* begin() const { return data_; }
    const T* end() const { return data_ + size_; }
    T& operator[](std::size_t i) { return data_[i]; }
    const T& operator[](std::size_t i) const { return data_[i]; }
    T& front() { return data_[0]; }
    const T& front() const { return data_[0]; }
    T& back() { return data_[size_ - 1]; }
    const T& back() const { return data_[size_ - 1]; }

    void clear() { size_ = 0; }
    void pop_back() { --size_; }
    void reserve(std::size_t n) {
        if (n > capacity_) grow(n);
    }
    void resize(std::size_t n) {
        reserve(n);
        for (std::size_t i = size_; i < n; ++i) data_[i] = T{};
        size_ = static_cast<std::uint32_t>(n);
    }
    void push_back(const T& value) {
        if (size_ == capacity_) grow(size_ + 1);
        data_[size_++] = value;
    }
    template <class... Args>
    T& emplace_back(Args&&... args) {
        if (size_ == capacity_) grow(size_ + 1);
        data_[size_] = T{std::forward<Args>(args)...};
        return data_[size_++];
    }
    T* erase(T* at) {
        std::copy(at + 1, end(), at);
        --size_;
        return at;
    }

    template <class It>
    void assign(It first, It last) {
        size_ = 0;
        reserve(static_cast<std::size_t>(std::distance(first, last)));
        for (; first != last; ++first) data_[size_++] = *first;
    }

    friend bool operator==(const ArenaVec& a, const ArenaVec& b) {
        return std::equal(a.begin(), a.end(), b.begin(), b.end());
    }

   private:
    void grow(std::size_t need) {
        const std::size_t capacity =
            std::max<std::size_t>({need, std::size_t{capacity_} * 2, 4});
        // The list a decoder fills is the last block of its arena, so it grows
        // where it is.
        if (arena_ != nullptr && data_ != nullptr &&
            arena_->extend(data_, capacity_, capacity)) {
            capacity_ = static_cast<std::uint32_t>(capacity);
            return;
        }
        T* fresh =
            arena_ != nullptr
                ? arena_->allocate(capacity)
                : dstd::make_unique_for_overwrite<T[]>(capacity).release();
        std::copy(data_, data_ + size_, fresh);
        free_owned();
        data_ = fresh;
        capacity_ = static_cast<std::uint32_t>(capacity);
    }
    void assign(const T* from, std::size_t n) {
        reserve(n);
        std::copy(from, from + n, data_);
        size_ = static_cast<std::uint32_t>(n);
    }
    void free_owned() {
        if (arena_ == nullptr) dstd::UniquePtr<T[]>(data_).reset();
    }

    T* data_ = nullptr;
    std::uint32_t size_ = 0;
    std::uint32_t capacity_ = 0;
    ChunkArena<T>* arena_ = nullptr;
};

/// An event owned independently of the simdjson parse that produced it: strings
/// are interned to ids, never views into the reused parser buffer, so a whole
/// batch stays valid at once. `args` is filled only for folds that need it,
/// with nested object and array args flattened to dotted keys (`a.b`, `a.0`).
struct FoldEvent {
    std::uint32_t cat_id = 0xFFFFFFFF;
    std::uint32_t name_id = 0xFFFFFFFF;
    std::uint32_t fhash_id = 0xFFFFFFFF;
    std::uint32_t hhash_id = 0xFFFFFFFF;
    std::uint64_t pid = 0;
    std::uint64_t tid = 0;
    std::uint64_t ts = 0;
    std::uint64_t dur = 0;
    RecordPhase phase = RecordPhase::Unknown;
    bool has_dur = false;
    /// A record decoded by exact path (decode_record): every field is in
    /// `args` under its path, and the fixed fields above are unset.
    bool by_path = false;
    /// Bits of @ref trace::LooseAxis.
    std::uint8_t loose = 0;

    /// A metric (double for reals, int64 for exact integers so values above
    /// 2^53 survive, uint64 only above int64's range) or an interned string
    /// id (group dimensions), keyed by the interned arg-name id.
    /// Declared-field values that did not convert and read as null.
    std::uint16_t unconverted = 0;
    using ArgValue =
        dstd::Variant<double, std::int64_t, std::uint32_t, std::uint64_t>;
    using Arg = dstd::Pair<std::uint32_t, ArgValue>;
    ArenaVec<Arg> args;
    /// The values the event root holds of the fields a scan captured, apart
    /// from `args` so neither value of a name both hold is lost. Same encoding
    /// as `args`, nested values flattened too.
    ArenaVec<Arg> top_fields;
    /// The args a scan captured of an event whose args `args` does not hold: a
    /// fold wants none, they are no object, or it is a hash. Keyed below args,
    /// as `args` is.
    ArenaVec<Arg> arg_captures;

    /// What `args` and `top_fields` leave out or widen, for filters: a JSON
    /// null, a bool (also stored there as 0/1), an empty array or object, or
    /// an array or object whose `args` entry is its canonical JSON text (a
    /// declared json field). Of a capture, JsonArray or JsonObject marks a
    /// container whose items the list and the specials of its side hold
    /// flattened.
    enum class Special : std::uint8_t {
        NullValue,
        FalseValue,
        TrueValue,
        EmptyArray,
        EmptyObject,
        JsonArray,
        JsonObject,
    };
    /// The list of an event that holds a value: `args`, `top_fields` or
    /// `arg_captures`.
    enum class Side : std::uint8_t { Args, Root, ArgCapture };
    struct SpecialValue {
        std::uint32_t key;
        Special kind;
        Side side = Side::Args;
    };
    ArenaVec<SpecialValue> specials;

    /// Every scalar or null leaf of the record, arbitrarily nested, as
    /// (interned exact path id -> trace::index::store::PathType, with
    /// trace::index::store::LISTED_WHOLE for an empty object or array):
    /// "args.io.off", "args.hosts.1", a top-level "type". Filled only when the
    /// scan captures schema (the index build); empty otherwise.
    using SchemaLeaf = dstd::Pair<std::uint32_t, std::uint8_t>;
    ArenaVec<SchemaLeaf> schema_leaves;
};

/// The values `ev` holds on `side`.
inline ArenaVec<FoldEvent::Arg>& values_of(FoldEvent& ev,
                                           FoldEvent::Side side) {
    return side == FoldEvent::Side::Args   ? ev.args
           : side == FoldEvent::Side::Root ? ev.top_fields
                                           : ev.arg_captures;
}
inline const ArenaVec<FoldEvent::Arg>& values_of(const FoldEvent& ev,
                                                 FoldEvent::Side side) {
    return values_of(const_cast<FoldEvent&>(ev), side);
}

/// The value `list` holds under `key_id`, or nullptr.
inline const FoldEvent::ArgValue* find_value(
    const ArenaVec<FoldEvent::Arg>& list, std::uint32_t key_id) {
    for (const auto& [k, v] : list)
        if (k == key_id) return &v;
    return nullptr;
}

/// The special `ev` holds under `key_id` on `side`, or nullptr.
inline const FoldEvent::Special* find_special(const FoldEvent& ev,
                                              std::uint32_t key_id,
                                              FoldEvent::Side side) {
    for (const auto& s : ev.specials)
        if (s.key == key_id && s.side == side) return &s.kind;
    return nullptr;
}

/// Whether `ev` holds a value or a special under `key_id` on `side`.
inline bool holds_flat_key(const FoldEvent& ev, std::uint32_t key_id,
                           FoldEvent::Side side) {
    return find_value(values_of(ev, side), key_id) ||
           find_special(ev, key_id, side);
}

/// The keys `ev` holds on `side` when this is made, which a capture of an
/// object added later leaves as they are.
class HeldKeys {
   public:
    HeldKeys(const FoldEvent& ev, FoldEvent::Side side)
        : ev_(ev),
          side_(side),
          value_count_(values_of(ev, side).size()),
          special_count_(ev.specials.size()) {}

    bool contains(std::uint32_t key_id) const {
        const auto& values = values_of(ev_, side_);
        for (std::size_t i = 0; i < value_count_; ++i)
            if (values[i].first == key_id) return true;
        for (std::size_t i = 0; i < special_count_; ++i)
            if (ev_.specials[i].key == key_id && ev_.specials[i].side == side_)
                return true;
        return false;
    }

   private:
    const FoldEvent& ev_;
    FoldEvent::Side side_;
    std::size_t value_count_;
    std::size_t special_count_;
};

/// The value a query reads for a field of flattened key `full` that is `bare`
/// below args. The two are one key when the field does not name an arg: the
/// root is then read first, and a null, empty or nested value there hides the
/// arg.
inline const FoldEvent::ArgValue* find_field(const FoldEvent& ev,
                                             std::uint32_t full,
                                             std::uint32_t bare) {
    if (full == bare) {
        if (const auto* v = find_value(ev.top_fields, full)) return v;
        if (find_special(ev, full, FoldEvent::Side::Root)) return nullptr;
    }
    const auto* v = find_value(ev.args, bare);
    return v ? v : find_value(ev.arg_captures, bare);
}

/// The side a capture of `name` goes to when the event root holds the first
/// step of `name`, or only its args do.
inline FoldEvent::Side capture_side(dstd::StringView name, bool at_root) {
    return at_root && !common::has_args_prefix(name)
               ? FoldEvent::Side::Root
               : FoldEvent::Side::ArgCapture;
}

/// The key `side` holds the capture of `name` under: the flattened key `name`
/// spells, a list step as `.n`, below args on the args' side.
inline dstd::StringView capture_key(dstd::StringView name, FoldEvent::Side side,
                                    dstd::String& scratch) {
    const dstd::StringView key = common::flat_key_view(name, scratch);
    return side == FoldEvent::Side::Root ? key : common::strip_args_prefix(key);
}

/// Whether args a fold decodes can leave out the value of `name`: the hash
/// lanes, which an event holds as ids alone, and a path so long that it can
/// lead below the depth at which a decode keeps the rest as text.
inline bool is_left_out_of_args(dstd::StringView name) {
    const dstd::StringView bare = common::strip_args_prefix(name);
    // Each step of a path has a character at least.
    return bare == "fhash" || bare == "hhash" ||
           bare.size() >= common::constants::reader::MAX_READ_DEPTH;
}

/// Whether the member name `name` holds a dot, tested a word at a time as
/// json::detail::has_backslash tests. The words of a short name overlap, so no
/// name takes a byte loop.
DFTRACER_UTILS_ALWAYS_INLINE inline bool name_has_dot(dstd::StringView name) {
    const char* p = name.data();
    std::size_t size = name.size();
    constexpr std::uint64_t ONES = 0x0101010101010101ULL;
    constexpr std::uint64_t HIGH = 0x8080808080808080ULL;
    const auto dot_in = [](std::uint64_t word) {
        word ^= ONES * static_cast<std::uint64_t>('.');
        return ((word - ONES) & ~word & HIGH) != 0;
    };
    if (size >= 8) {
        std::uint64_t word;
        for (; size > 8; p += 8, size -= 8) {
            std::memcpy(&word, p, 8);
            if (dot_in(word)) return true;
        }
        std::memcpy(&word, p + size - 8, 8);
        return dot_in(word);
    }
    if (size >= 4) {
        std::uint32_t head;
        std::uint32_t tail;
        std::memcpy(&head, p, 4);
        std::memcpy(&tail, p + size - 4, 4);
        return dot_in(head | (static_cast<std::uint64_t>(tail) << 32));
    }
    return size > 0 &&
           (p[0] == '.' || p[size / 2] == '.' || p[size - 1] == '.');
}

/// Keeps one value per flattened key while a decoder fills `args`: the value
/// a path walk such as JsonValue::at_column reaches. The walk tries a shorter
/// member name first and same-named members in line order, so of two values
/// at one key the one whose first differing member has the shorter name, or
/// comes first, wins; a container at the key beats a value that is not
/// nested deeper. A record with no member name that holds a dot pays one test
/// per leaf. A record whose keys and paths repeat those of the last record
/// that kept every value pays one compare per value.
class FlatKeyGuard {
   public:
    /// What the keys of a walk are: the values a decoder adds to `args` and
    /// `specials`, its schema leaves, which a leaf walk names by key, or both.
    enum class Keys : std::uint8_t { Values, Leaves, Both };

    /// Start a walk whose key ids `intern` names. A walk of Keys::Leaves or
    /// Keys::Both holds the schema leaves of `ev` from here on.
    void clear(const dftracer::utils::dstd::StringIntern& intern,
               Keys keys = Keys::Values, const FoldEvent* ev = nullptr) {
        intern_ = &intern;
        keys_ = keys;
        leaf_base_ = ev ? ev->schema_leaves.size() : 0;
        depth_ = 0;
        literals_ = 0;
        next_ = 0;
        entered_literal_ = false;
        last_ = nullptr;
        slot_ = NONE;
        empty_.clear();
        // Only a walk that went active leaves the rest set.
        if (!active_) return;
        active_ = false;
        lost_.clear();
        trail_.clear();
        pos_ = 0;
        at_.clear();
        cur_log_.clear();
        cur_present_ = 0;
        dropped_ = false;
        rejected_ = false;
        held_.clear();
        if (!held_at_.empty()) held_at_.clear();
        containers_.clear();
        if (!containers_at_.empty()) containers_at_.clear();
    }

    /// A member of the path walked: its name spans [begin, end) of the key,
    /// `order` counts the members entered, and `literals` the dotted names up
    /// to it.
    struct Step {
        std::uint32_t begin;
        std::uint32_t end;
        std::uint32_t order;
        std::uint32_t literals;
    };

    /// Enter the member that is the last `key_size` bytes of `path`, the
    /// flattened key so far. Returns the mark that leave() takes back.
    DFTRACER_UTILS_ALWAYS_INLINE std::size_t enter(dstd::StringView path,
                                                   std::size_t key_size) {
        const std::size_t mark = depth_;
        const std::size_t end = path.size();
        const bool dotted = name_has_dot(
            dstd::StringView(path.data() + end - key_size, key_size));
        const std::uint32_t literals =
            (mark ? steps_[mark - 1].literals : 0) + (dotted ? 1 : 0);
        entered_literal_ = entered_literal_ || dotted;
        if (mark == steps_.size()) steps_.resize(mark + 1);
        steps_[mark] = {static_cast<std::uint32_t>(end - key_size),
                        static_cast<std::uint32_t>(end), next_++, literals};
        depth_ = mark + 1;
        literals_ = literals;
        return mark;
    }
    DFTRACER_UTILS_ALWAYS_INLINE void leave(std::size_t mark) {
        depth_ = mark;
        literals_ = mark ? steps_[mark - 1].literals : 0;
    }

    /// Whether the path walked now passes through a member name with a dot.
    DFTRACER_UTILS_ALWAYS_INLINE bool literal() const { return literals_ > 0; }

    /// Whether the walk has entered a member name with a dot since clear().
    /// Until it has, admit() takes every value without its steps.
    bool entered_literal() const { return entered_literal_; }

    /// Whether the value at `key_id` of the path walked now goes in. A stored
    /// value it beats is taken out by finish().
    DFTRACER_UTILS_ALWAYS_INLINE bool admit(FoldEvent& ev,
                                            std::uint32_t key_id) {
        // An inactive guard has no value of note_leaf() to set.
        if (!active_ && !literal()) return true;
        last_ = nullptr;
        slot_ = NONE;
        if (active_ && fast_ && same_as_log(key_id)) {
            take_logged(ev, key_id);
            return true;
        }
        return admit_tracked(ev, key_id);
    }

    /// The `key_size` of an array element, which has no member name.
    static constexpr std::size_t NO_MEMBER = static_cast<std::size_t>(-1);

    /// As enter(), admit() and leave() for the value at `key_id` of the member
    /// that is the last `key_size` bytes of `path`, or of the path walked now
    /// with NO_MEMBER. A plain name before the first dotted one takes no step.
    DFTRACER_UTILS_ALWAYS_INLINE bool admit_member(FoldEvent& ev,
                                                   std::uint32_t key_id,
                                                   dstd::StringView path,
                                                   std::size_t key_size) {
        if (key_size == NO_MEMBER) return admit(ev, key_id);
        if (!active_ && !literal() &&
            !name_has_dot(dstd::StringView(path.data() + path.size() - key_size,
                                           key_size)))
            return true;
        const std::size_t mark = enter(path, key_size);
        const bool in = admit(ev, key_id);
        leave(mark);
        return in;
    }

    /// The members of the path walked now, for admit_at() to take later.
    dstd::Span<const Step> steps() const {
        return dstd::Span<const Step>(steps_.data(), depth_);
    }

    /// As admit(), for a value whose path was walked as `steps`.
    bool admit_at(FoldEvent& ev, std::uint32_t key_id,
                  dstd::Span<const Step> steps) {
        if (steps_.size() < steps.size()) steps_.resize(steps.size());
        for (std::size_t i = 0; i < steps.size(); ++i) steps_[i] = steps[i];
        depth_ = steps.size();
        literals_ = depth_ ? steps_[depth_ - 1].literals : 0;
        return admit(ev, key_id);
    }

    /// The value at `key_id` that admit() let in last left nothing in `args`,
    /// such as one that does not convert; it still holds its key.
    void hold_empty(std::uint32_t key_id) {
        if (!active_) empty_.push_back(key_id);
    }

    /// The schema leaf of the value admit() let in last goes at `at` of the
    /// decoder's leaf list, for finish() or lost() to take out if it loses.
    DFTRACER_UTILS_ALWAYS_INLINE void note_leaf(std::size_t at) {
        if (last_) last_->leaf = at;
        if (slot_ != NONE) at_[slot_].leaf = at;
    }

    /// The key ids and leaf places of the values that lost after they went in.
    struct Lost {
        std::uint32_t id;
        std::size_t leaf;
    };
    dstd::Span<const Lost> lost() const { return lost_; }

    /// Take out the values that lost, once the record is decoded, and their
    /// leaves when they are in `ev.schema_leaves`.
    DFTRACER_UTILS_ALWAYS_INLINE void finish(FoldEvent& ev,
                                             bool own_leaves = true) {
        // Only an active walk logs its record or drops a value.
        if (active_) finish_active(ev, own_leaves);
    }

   private:
    void finish_active(FoldEvent& ev, bool own_leaves) {
        if (!fast_) {
            log_valid_ = !dropped_ && !rejected_;
            if (log_valid_) {
                log_.swap(cur_log_);
                log_steps_.swap(trail_);
                log_intern_ = intern_->identity();
                log_present_ = cur_present_;
            }
        }
        if (!dropped_) return;
        dropped_ = false;
        if (own_leaves) {
            for (const Lost& l : lost_)
                if (l.leaf < ev.schema_leaves.size())
                    ev.schema_leaves[l.leaf].first = NO_ID;
            ev.schema_leaves.resize(static_cast<std::size_t>(
                std::remove_if(ev.schema_leaves.begin(), ev.schema_leaves.end(),
                               [](const FoldEvent::SchemaLeaf& s) {
                                   return s.first == NO_ID;
                               }) -
                ev.schema_leaves.begin()));
        }
        ev.args.resize(static_cast<std::size_t>(
            std::remove_if(
                ev.args.begin(), ev.args.end(),
                [](const FoldEvent::Arg& a) { return a.first == NO_ID; }) -
            ev.args.begin()));
        ev.specials.resize(static_cast<std::size_t>(
            std::remove_if(ev.specials.begin(), ev.specials.end(),
                           [](const FoldEvent::SpecialValue& s) {
                               return s.key == NO_ID;
                           }) -
            ev.specials.begin()));
    }

    static constexpr std::uint32_t NO_ID =
        dftracer::utils::dstd::StringIntern::NO_ID;
    static constexpr std::size_t NONE = static_cast<std::size_t>(-1);

    // The members of a path as a span of trail_. An empty span is a value
    // held before the first dotted name, which no later value beats.
    struct Path {
        std::size_t begin;
        std::size_t size;
    };
    // A value that went in, and where its entries are, when they are there.
    struct Held {
        std::uint32_t id;
        dstd::StringView key;
        Path path;
        std::size_t arg;
        std::size_t special;
        std::size_t leaf;
    };

    // Whether the walk reaches a value through `a` before one through `b`: at
    // the first member where they differ, `a` has the shorter name or, with
    // a name of the same size, comes first.
    bool reached_first(Path a, Path b) const {
        const std::size_t n = std::min(a.size, b.size);
        for (std::size_t i = 0; i < n; ++i) {
            const Step& x = trail_[a.begin + i];
            const Step& y = trail_[b.begin + i];
            if (x.order == y.order) continue;
            if (x.end != y.end) return x.end < y.end;
            return x.order < y.order;
        }
        return a.size < b.size;
    }

    // A value admit() took, with the places of its entries in this record.
    struct At {
        std::uint32_t id;
        std::size_t arg;
        std::size_t special;
        std::size_t leaf;
    };

    At here(const FoldEvent& ev, std::uint32_t id) const {
        const bool values = keys_ != Keys::Leaves;
        return {id, values ? ev.args.size() : NONE,
                values ? ev.specials.size() : NONE, NONE};
    }

    // The key of a value the last kept record held or took, and the span of
    // log_steps_ it was walked as. Ids hold for the intern log_intern_ names.
    struct Logged {
        std::uint32_t id;
        std::size_t steps_at;
        std::size_t steps;
    };

    DFTRACER_UTILS_ALWAYS_INLINE void take_logged(const FoldEvent& ev,
                                                  std::uint32_t key_id) {
        at_.push_back(here(ev, key_id));
        slot_ = at_.size() - 1;
        ++pos_;
    }

    bool admit_tracked(FoldEvent& ev, std::uint32_t key_id) {
        if (!active_) activate(ev);
        if (fast_) {
            if (same_as_log(key_id)) {
                take_logged(ev, key_id);
                return true;
            }
            replay(ev);
        }
        return admit_held(ev, steps(), here(ev, key_id));
    }

    void activate(FoldEvent& ev) {
        active_ = true;
        fast_ = log_valid_ && intern_->identity() == log_intern_;
        present_args_ = ev.args.size();
        present_specials_ = ev.specials.size();
        present_leaves_ = ev.schema_leaves.size();
        if (fast_) {
            std::size_t k = 0;
            bool same = true;
            each_present(ev, [&](std::uint32_t id, std::size_t, std::size_t,
                                 std::size_t) {
                same = same && k < log_present_ && log_[k].id == id;
                ++k;
            });
            if (same && k == log_present_) return;
            fast_ = false;
        }
        each_present(ev, [&](std::uint32_t id, std::size_t arg,
                             std::size_t special, std::size_t leaf) {
            hold_present(id, arg, special, leaf);
        });
    }

    // Calls fn(id, arg, special, leaf) for each value present when the walk
    // first passed a dotted name.
    template <class Fn>
    void each_present(const FoldEvent& ev, Fn&& fn) const {
        if (keys_ != Keys::Leaves) {
            for (std::size_t i = 0; i < present_args_; ++i)
                if (ev.args[i].first != NO_ID)
                    fn(ev.args[i].first, i, NONE, NONE);
            for (std::size_t i = 0; i < present_specials_; ++i)
                if (ev.specials[i].side == FoldEvent::Side::Args &&
                    ev.specials[i].key != NO_ID)
                    fn(ev.specials[i].key, NONE, i, NONE);
        }
        if (keys_ != Keys::Values)
            for (std::size_t i = leaf_base_; i < present_leaves_; ++i)
                if (ev.schema_leaves[i].first != NO_ID)
                    fn(ev.schema_leaves[i].first, NONE, NONE, i);
        for (const std::uint32_t id : empty_) fn(id, NONE, NONE, NONE);
    }

    // Whether the value at `id` of the path walked now is the next value of
    // the log.
    DFTRACER_UTILS_ALWAYS_INLINE bool same_as_log(std::uint32_t id) const {
        const std::size_t k = log_present_ + pos_;
        if (k >= log_.size()) return false;
        const Logged& l = log_[k];
        if (l.id != id || l.steps != depth_) return false;
        // A Step is four 32-bit fields with no padding, two words to compare.
        static_assert(sizeof(Step) == 16);
        const char* a =
            reinterpret_cast<const char*>(log_steps_.data() + l.steps_at);
        const char* b = reinterpret_cast<const char*>(steps_.data());
        for (std::size_t i = 0; i < l.steps * 2; ++i) {
            std::uint64_t x;
            std::uint64_t y;
            std::memcpy(&x, a + i * 8, 8);
            std::memcpy(&y, b + i * 8, 8);
            if (x != y) return false;
        }
        return true;
    }

    // The tracking the values taken through the log would have built.
    void replay(FoldEvent& ev) {
        fast_ = false;
        each_present(ev, [&](std::uint32_t id, std::size_t arg,
                             std::size_t special, std::size_t leaf) {
            hold_present(id, arg, special, leaf);
        });
        for (std::size_t k = 0; k < pos_; ++k) {
            const Logged& l = log_[log_present_ + k];
            admit_held(
                ev,
                dstd::Span<const Step>(log_steps_.data() + l.steps_at, l.steps),
                at_[k]);
        }
        last_ = nullptr;
    }

    void log_key(std::uint32_t id, std::size_t steps_at, std::size_t steps) {
        cur_log_.push_back({id, steps_at, steps});
    }

    void hold_present(std::uint32_t id, std::size_t arg, std::size_t special,
                      std::size_t leaf) {
        if (id == NO_ID) return;
        log_key(id, trail_.size(), 0);
        ++cur_present_;
        if (Held* h = find_held(id)) {
            if (h->arg == NONE) h->arg = arg;
            if (h->special == NONE) h->special = special;
            if (h->leaf == NONE) h->leaf = leaf;
            return;
        }
        const dstd::StringView key = intern_->resolve(id);
        const Path none{trail_.size(), 0};
        add_held({id, key, none, arg, special, leaf});
        note_containers(key, none, nullptr);
    }

    bool admit_held(FoldEvent& ev, dstd::Span<const Step> steps, At at) {
        const std::uint32_t id = at.id;
        const dstd::StringView key = intern_->resolve(id);
        const Path path{trail_.size(), steps.size()};
        for (const Step& s : steps) trail_.push_back(s);
        log_key(id, path.begin, path.size);
        bool in = true;
        if (const Path* container = find_container(key))
            in = !reached_first(*container, path);
        const Held held{id, key, path, at.arg, at.special, at.leaf};
        if (Held* h = find_held(id)) {
            if (!reached_first(path, h->path)) {
                in = false;
            } else if (in) {
                drop(ev, *h);
                *h = held;
            }
        } else if (in) {
            add_held(held);
        }
        note_containers(key, path, &ev);
        // note_containers erases only shorter keys, so this one is there.
        if (in) last_ = find_held(id);
        rejected_ = rejected_ || !in;
        return in;
    }

    // The containers whose path is the part of `key` before a dot that no
    // member name holds. Each takes out a value at its path that it beats.
    void note_containers(dstd::StringView key, Path path, FoldEvent* ev) {
        std::size_t covered = 0;
        for (std::size_t at = 0; at < key.size(); ++at) {
            if (key[at] != '.') continue;
            while (covered < path.size &&
                   trail_[path.begin + covered].end <= at)
                ++covered;
            if (covered < path.size && trail_[path.begin + covered].begin <= at)
                continue;
            const dstd::StringView prefix = key.substr(0, at);
            const Path part{path.begin, covered};
            if (Path* container = find_container(prefix)) {
                if (!reached_first(part, *container)) continue;
                *container = part;
            } else {
                add_container(prefix, part);
            }
            if (!ev) continue;
            Held* held = find_held(prefix);
            if (!held || !reached_first(part, held->path)) continue;
            drop(*ev, *held);
            erase_held(*held);
        }
    }

    // Up to INDEX_AT entries, a scan finds a key faster than a hash does.
    static constexpr std::size_t INDEX_AT = 32;

    Held* find_held(std::uint32_t id) {
        if (!held_at_.empty()) {
            const auto it = held_at_.find(id);
            return it == held_at_.end() ? nullptr : &held_[it->second];
        }
        for (Held& h : held_)
            if (h.id == id) return &h;
        return nullptr;
    }

    Held* find_held(dstd::StringView key) {
        if (!held_at_.empty()) {
            // A held value has an interned key, so a key not interned holds
            // none.
            const std::uint32_t id = intern_->find(key);
            return id == NO_ID ? nullptr : find_held(id);
        }
        for (Held& h : held_)
            if (h.key == key) return &h;
        return nullptr;
    }

    void add_held(const Held& held) {
        held_.push_back(held);
        if (!held_at_.empty()) {
            held_at_.emplace(held.id, held_.size() - 1);
        } else if (held_.size() > INDEX_AT) {
            for (std::size_t i = 0; i < held_.size(); ++i)
                held_at_.emplace(held_[i].id, i);
        }
    }

    void erase_held(Held& held) {
        const auto at = static_cast<std::size_t>(&held - held_.data());
        if (!held_at_.empty()) held_at_.erase(held.id);
        if (at + 1 != held_.size()) {
            held_[at] = held_.back();
            if (!held_at_.empty()) held_at_[held_[at].id] = at;
        }
        held_.pop_back();
    }

    struct Container {
        dstd::StringView key;
        Path path;
    };

    Path* find_container(dstd::StringView key) {
        if (!containers_at_.empty()) {
            const auto it = containers_at_.find(key);
            return it == containers_at_.end() ? nullptr
                                              : &containers_[it->second].path;
        }
        for (Container& c : containers_)
            if (c.key == key) return &c.path;
        return nullptr;
    }

    void add_container(dstd::StringView key, Path path) {
        containers_.push_back({key, path});
        if (!containers_at_.empty()) {
            containers_at_.emplace(key, containers_.size() - 1);
        } else if (containers_.size() > INDEX_AT) {
            for (std::size_t i = 0; i < containers_.size(); ++i)
                containers_at_.emplace(containers_[i].key, i);
        }
    }

    // Mark the entries of `held` for finish() to take out.
    void drop(FoldEvent& ev, const Held& held) {
        if (held.arg < ev.args.size() && ev.args[held.arg].first == held.id)
            ev.args[held.arg].first = NO_ID;
        if (held.special < ev.specials.size() &&
            ev.specials[held.special].key == held.id &&
            ev.specials[held.special].side == FoldEvent::Side::Args)
            ev.specials[held.special].key = NO_ID;
        lost_.push_back({held.id, held.leaf});
        dropped_ = true;
    }

    const dftracer::utils::dstd::StringIntern* intern_ = nullptr;
    Keys keys_ = Keys::Values;
    bool active_ = false;
    bool dropped_ = false;
    bool rejected_ = false;
    std::size_t leaf_base_ = 0;
    std::size_t present_args_ = 0;
    std::size_t present_specials_ = 0;
    std::size_t present_leaves_ = 0;
    std::uint32_t next_ = 0;
    bool entered_literal_ = false;
    Held* last_ = nullptr;
    std::size_t slot_ = NONE;
    // The path walked now is steps_[0, depth_); the rest is spare room.
    std::size_t depth_ = 0;
    // The dotted names on the path walked now.
    std::uint32_t literals_ = 0;
    dstd::Vector<Step> steps_;
    dstd::Vector<Step> trail_;
    dstd::Vector<Lost> lost_;
    // Keys whose value went in before activation and left no value.
    dstd::Vector<std::uint32_t> empty_;
    dstd::Vector<Held> held_;
    dstd::HashMap<std::uint32_t, std::size_t> held_at_;
    dstd::Vector<Container> containers_;
    dstd::HashMap<dstd::StringView, std::size_t> containers_at_;
    // The present values, then the values taken, of the last record that
    // kept every value, and of this one; and whether this one matches it.
    bool log_valid_ = false;
    bool fast_ = false;
    std::size_t pos_ = 0;
    std::size_t log_present_ = 0;
    std::size_t cur_present_ = 0;
    std::uint64_t log_intern_ = 0;
    dstd::Vector<Logged> log_;
    dstd::Vector<Step> log_steps_;
    dstd::Vector<Logged> cur_log_;
    dstd::Vector<At> at_;
};

/// Calls `key` on each interned key id of `ev` (name, category, arg keys,
/// paths) and `value` on each interned value id (string arg and top-level
/// values, fhash, hhash), by reference.
template <class Key, class Value>
inline void visit_ids(FoldEvent& ev, Key&& key, Value&& value) {
    constexpr std::uint32_t NO_ID = dftracer::utils::dstd::StringIntern::NO_ID;
    if (ev.cat_id != NO_ID) key(ev.cat_id);
    if (ev.name_id != NO_ID) key(ev.name_id);
    if (ev.fhash_id != NO_ID) value(ev.fhash_id);
    if (ev.hhash_id != NO_ID) value(ev.hhash_id);
    for (auto* list : {&ev.args, &ev.top_fields, &ev.arg_captures})
        for (auto& [k, v] : *list) {
            key(k);
            if (auto* text = std::get_if<std::uint32_t>(&v)) value(*text);
        }
    for (auto& s : ev.specials) key(s.key);
    for (auto& leaf : ev.schema_leaves) key(leaf.first);
}

/// Rewrite every interned id of `ev` through `map`, indexed by the old id.
inline void remap_ids(FoldEvent& ev, dstd::Span<const std::uint32_t> map) {
    const auto at = [&](std::uint32_t& id) { id = map[id]; };
    visit_ids(ev, at, at);
}

/// remap_ids with the key ids through `keys` and the value ids through
/// `values`.
inline void remap_ids(FoldEvent& ev, dstd::Span<const std::uint32_t> keys,
                      dstd::Span<const std::uint32_t> values) {
    visit_ids(
        ev, [&](std::uint32_t& id) { id = keys[id]; },
        [&](std::uint32_t& id) { id = values[id]; });
}

/// Reset `ev` to a default event, keeping the capacity of its vectors so a
/// reused slot decodes the next record without allocating.
/// Converts to any type, in an unevaluated brace init only.
struct AnyField {
    template <class T>
    operator T() const;
};

/// The number of fields of the aggregate `T`: the most values a brace init of
/// it takes.
template <class T, class... A>
constexpr std::size_t field_count() {
    if constexpr (requires { T{A{}..., AnyField{}}; })
        return field_count<T, A..., AnyField>();
    else
        return sizeof...(A);
}

inline void reset_fold_event(FoldEvent& ev) {
    // Field by field, as a move of a whole event that the compiler leaves out
    // of line costs each record more. A new field needs its reset here.
    static_assert(field_count<FoldEvent>() == 18,
                  "reset_fold_event resets every field of FoldEvent");
    ev.cat_id = 0xFFFFFFFF;
    ev.name_id = 0xFFFFFFFF;
    ev.fhash_id = 0xFFFFFFFF;
    ev.hhash_id = 0xFFFFFFFF;
    ev.pid = 0;
    ev.tid = 0;
    ev.ts = 0;
    ev.dur = 0;
    ev.phase = RecordPhase::Unknown;
    ev.has_dur = false;
    ev.by_path = false;
    ev.loose = 0;
    ev.unconverted = 0;
    ev.args.clear();
    ev.top_fields.clear();
    ev.arg_captures.clear();
    ev.specials.clear();
    ev.schema_leaves.clear();
}

/// FoldEvents a decoding worker reuses from batch to batch. The lists of every
/// event take their entries from arenas of the buffer. clear() hands the chunks
/// out again and cuts a batch of more than RETAIN_SLOTS events back to that
/// many slots.
class FoldEventBuffer {
   public:
    static constexpr std::size_t RETAIN_SLOTS = 16384;

    FoldEventBuffer() = default;
    FoldEventBuffer(const FoldEventBuffer&) = delete;
    FoldEventBuffer& operator=(const FoldEventBuffer&) = delete;

    /// The next slot, in whatever state its last use left it; the decoder
    /// resets it.
    FoldEvent& append() {
        if (live_ == slots_.size()) {
            FoldEvent& ev = slots_.emplace_back();
            bind(ev);
        }
        return slots_[live_++];
    }
    /// Drop the slot append() returned last (a record the caller rejects).
    void discard_last() { --live_; }
    void clear() {
        live_ = 0;
        if (slots_.size() > RETAIN_SLOTS) {
            slots_.resize(RETAIN_SLOTS);
            dstd::shrink_to_fit(slots_);
        }
        for (FoldEvent& ev : slots_) bind(ev);
        args_.reset();
        specials_.reset();
        leaves_.reset();
    }
    bool empty() const { return live_ == 0; }
    std::size_t size() const { return live_; }
    /// Slots allocated, live or idle.
    std::size_t slot_capacity() const { return slots_.capacity(); }
    /// Bytes the buffer holds: its slots and the arenas of their lists.
    std::size_t bytes() const {
        return slots_.capacity() * sizeof(FoldEvent) + args_.bytes() +
               specials_.bytes() + leaves_.bytes();
    }
    const FoldEvent& back() const { return slots_[live_ - 1]; }
    dstd::Span<const FoldEvent> events() const {
        return {slots_.data(), live_};
    }
    dstd::Span<FoldEvent> events_mut() { return {slots_.data(), live_}; }

   private:
    void bind(FoldEvent& ev) {
        ev.args.bind(&args_);
        ev.top_fields.bind(&args_);
        ev.arg_captures.bind(&args_);
        ev.specials.bind(&specials_);
        ev.schema_leaves.bind(&leaves_);
    }

    dstd::Vector<FoldEvent> slots_;
    std::size_t live_ = 0;
    ChunkArena<FoldEvent::Arg> args_;
    ChunkArena<FoldEvent::SpecialValue> specials_;
    ChunkArena<FoldEvent::SchemaLeaf> leaves_;
};

/// A read-only sequence of FoldEvents: all of a span, or the ones a list of
/// indices picks, so a filter can hand the column builders its kept rows
/// without copying a FoldEvent. Borrows both; they must outlive the view.
class EventRows {
   public:
    EventRows(dstd::Span<const FoldEvent> all)
        : base_(all.data()), n_(all.size()) {}
    EventRows(dstd::Span<const FoldEvent> all,
              dstd::Span<const std::uint32_t> pick)
        : base_(all.data()), pick_(pick.data()), n_(pick.size()) {}

    std::size_t size() const { return n_; }
    bool empty() const { return n_ == 0; }
    const FoldEvent& operator[](std::size_t i) const {
        return pick_ ? base_[pick_[i]] : base_[i];
    }

    class iterator {
       public:
        iterator(const EventRows* rows, std::size_t at)
            : rows_(rows), at_(at) {}
        const FoldEvent& operator*() const { return (*rows_)[at_]; }
        iterator& operator++() {
            ++at_;
            return *this;
        }
        bool operator!=(const iterator& o) const { return at_ != o.at_; }

       private:
        const EventRows* rows_;
        std::size_t at_;
    };
    iterator begin() const { return {this, 0}; }
    iterator end() const { return {this, n_}; }

   private:
    const FoldEvent* base_;
    const std::uint32_t* pick_ = nullptr;
    std::size_t n_;
};

/// The fixed top-level fields of the trace schema. A bare reference to one of
/// these resolves to the top-level value, never a same-named args key; reach an
/// args field with the same name through the explicit `args.<name>` path.
inline bool is_schema_field(dstd::StringView f) {
    return f == "name" || f == "cat" || f == "pid" || f == "tid" || f == "ts" ||
           f == "dur" || f == "ph" || f == "id" || f == "type";
}

/// True when `field` addresses a nested value (`a.b`, `a[0]`, `a.0.b`), so it
/// needs path resolution rather than a single object-key lookup.
inline bool is_nested_path(dstd::StringView field) {
    return field.find_first_of(".[") != dstd::StringView::npos;
}

/// Resolve a dotted/bracketed path from `root` (`a.b[0].c`, `a.b.0`); `ok` is
/// false if any segment is missing. Rooted at `root` with no args fallback
/// (capture_extra_field adds it). Delegates to the
/// single path walker (JsonValue::at) so flat dotted member keys resolve here
/// too; on failure `ok` is false and `root` is returned unchanged.
inline simdjson::dom::element resolve_json_path(simdjson::dom::element root,
                                                dstd::StringView path,
                                                bool& ok) {
    json::JsonValue v = json::JsonValue(root).at_column(path);
    ok = v.exists();
    return ok ? v.element() : root;
}

/// Append an unsigned integer under `key_id` as the metric encoding wants it:
/// exact as int64 when it fits, else as uint64.
inline void append_uint_arg(ArenaVec<FoldEvent::Arg>& into,
                            std::uint32_t key_id, std::uint64_t u) {
    if (u <=
        static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
        into.emplace_back(key_id, static_cast<std::int64_t>(u));
    else
        into.emplace_back(key_id, u);
}

/// Append a bool under `key_id` as 0/1 and as a special.
inline void append_bool_arg(ArenaVec<FoldEvent::Arg>& into,
                            ArenaVec<FoldEvent::SpecialValue>& specials,
                            std::uint32_t key_id, bool b,
                            FoldEvent::Side side) {
    using S = FoldEvent::Special;
    into.emplace_back(key_id, static_cast<std::int64_t>(b));
    specials.push_back({key_id, b ? S::TrueValue : S::FalseValue, side});
}

/// Append `v` under `key_id` when it is a scalar: a string interned, an integer
/// exact as int64 (a uint64 above INT64_MAX as double), a bool as 0/1. A null,
/// a bool and an empty array or object also go to `specials`; a non-empty
/// array or object appends nothing.
template <class Intern>
inline void append_scalar_arg(ArenaVec<FoldEvent::Arg>& into,
                              ArenaVec<FoldEvent::SpecialValue>& specials,
                              std::uint32_t key_id, simdjson::dom::element v,
                              Intern& intern,
                              FoldEvent::Side side = FoldEvent::Side::Args) {
    using T = simdjson::dom::element_type;
    using S = FoldEvent::Special;
    switch (v.type()) {
        case T::STRING:
            into.emplace_back(
                key_id, intern.get_or_insert(v.get_string().value_unsafe()));
            break;
        case T::INT64:
            into.emplace_back(key_id, v.get_int64().value_unsafe());
            break;
        case T::UINT64:
            append_uint_arg(into, key_id, v.get_uint64().value_unsafe());
            break;
        case T::DOUBLE:
            into.emplace_back(key_id, v.get_double().value_unsafe());
            break;
        case T::BOOL:
            append_bool_arg(into, specials, key_id, v.get_bool().value_unsafe(),
                            side);
            break;
        case T::NULL_VALUE:
            specials.push_back({key_id, S::NullValue, side});
            break;
        case T::ARRAY:
            if (v.get_array().value_unsafe().size() == 0)
                specials.push_back({key_id, S::EmptyArray, side});
            break;
        case T::OBJECT:
            if (v.get_object().value_unsafe().size() == 0)
                specials.push_back({key_id, S::EmptyObject, side});
            break;
        case T::BIGINT:
            // Wider than 64 bits: kept exact as its digits.
            into.emplace_back(
                key_id, intern.get_or_insert(v.get_bigint().value_unsafe()));
            break;
    }
}

/// Flatten the array or object `v` into `ev.args` under `path` the way
/// dftracer args are flattened (`path.0`, `path.key`).
void flatten_container(FoldEvent& ev, dstd::String path,
                       simdjson::dom::element v,
                       dftracer::utils::dstd::StringIntern& intern);

/// Capture a field the POD does not natively carry (top-level type/ph/id, or a
/// nested a.b/a[0]), JSON type preserved. A name that misses at the event root
/// and is neither `args.`-prefixed nor a bare schema field resolves under
/// `args`, as the query evaluator does. `needs_args` says that `ev.args` holds
/// the args when they are an object, which then need no capture. No-op when the
/// path is absent.
inline void capture_extra_field(FoldEvent& ev, simdjson::dom::element root,
                                dftracer::utils::dstd::StringIntern& intern,
                                dstd::StringView name, bool needs_args) {
    using Side = FoldEvent::Side;
    bool ok = false;
    simdjson::dom::element v = resolve_json_path(root, name, ok);
    const Side side = capture_side(name, ok);
    const bool schema_field = !is_nested_path(name) && is_schema_field(name);
    if (side == Side::ArgCapture) {
        simdjson::dom::element args;
        if (schema_field || root["args"].get(args) != simdjson::SUCCESS ||
            (needs_args && args.is_object() && !is_left_out_of_args(name)))
            return;
        if (!ok && !common::has_args_prefix(name))
            v = resolve_json_path(args, name, ok);
    }
    if (!ok) return;
    static thread_local dstd::String scratch;
    const dstd::StringView key = capture_key(name, side, scratch);
    const std::uint32_t key_id = intern.get_or_insert(key);
    if (holds_flat_key(ev, key_id, side)) return;
    if (!v.is_array() && !v.is_object()) {
        append_scalar_arg(values_of(ev, side), ev.specials, key_id, v, intern,
                          side);
        return;
    }
    const HeldKeys held(ev, side);
    const std::size_t args_from = ev.args.size();
    std::size_t specials_end = ev.specials.size();
    const std::size_t specials_from = specials_end;
    flatten_container(ev, dstd::String(key), v, intern);
    auto& into = values_of(ev, side);
    for (std::size_t i = args_from; i < ev.args.size(); ++i)
        if (!held.contains(ev.args[i].first)) into.push_back(ev.args[i]);
    ev.args.resize(args_from);
    for (std::size_t i = specials_from; i < ev.specials.size(); ++i) {
        if (held.contains(ev.specials[i].key)) continue;
        ev.specials[specials_end] = ev.specials[i];
        ev.specials[specials_end++].side = side;
    }
    ev.specials.resize(specials_end);
    if (!find_special(ev, key_id, side))
        ev.specials.push_back({key_id,
                               v.is_array() ? FoldEvent::Special::JsonArray
                                            : FoldEvent::Special::JsonObject,
                               side});
}

struct DecodeHints;

/// Enumerate every scalar or null leaf of `root` (arbitrarily nested) into
/// ev.schema_leaves by exact path for the index build's path catalog; the
/// axis and structural keys (pid/tid/ts/dur/ph/id) are excluded.
///
/// With `hints`, the path id of a top-level scalar is remembered in `hints`, so
/// a record interns no path string after its first of that key. A flattened
/// key lists one leaf, of the value a decode keeps.
void capture_schema_leaves(FoldEvent& ev, simdjson::dom::element root,
                           dftracer::utils::dstd::StringIntern& intern,
                           bool skip_args = false,
                           DecodeHints* hints = nullptr);

/// What one decoding worker learns from its records, valid for one intern and
/// one record schema: the argument count of the previous record, as the next
/// record's reserve, and the declared field at each leaf path id.
struct DecodeHints {
    static constexpr std::size_t FIELD_CACHE_IDS = std::size_t{1} << 16;

    /// The guards of a reader's args walk and of its leaf walk.
    FlatKeyGuard keys;
    FlatKeyGuard leaf_keys;

    std::size_t args = 0;
    /// The path being walked by decode_record, reused so a record's walk
    /// allocates no path string.
    dstd::String path;
    const dftracer::utils::trace::index::RecordSchema* schema = nullptr;
    dstd::Vector<const dftracer::utils::trace::index::FieldSpec*> fields;
    dstd::Vector<std::uint8_t> known;
    /// Which wanted paths a record has reached, reused per record.
    dstd::Vector<std::uint8_t> reached;
    /// The catalog path id ("args." + key) of each argument key id, by index
    /// below FIELD_CACHE_IDS and by map above.
    dstd::Vector<std::uint32_t> arg_leaf;
    dstd::HashMap<std::uint32_t, std::uint32_t> arg_leaf_far;
    /// The path id of each top-level key whose value is a scalar. `packed`
    /// holds a key of up to 8 bytes, zero padded, so it compares as a word.
    struct TopLeaf {
        dstd::String key;
        std::uint64_t packed;
        std::uint32_t id;
    };
    dstd::Vector<TopLeaf> top_leaf;
    /// The keys of the record being decoded by append_dftracer_record that are
    /// catalog paths, in order, kept from its one walk of the record.
    struct WalkedKey {
        dstd::StringView key;
        simdjson::dom::element value;
    };
    dftracer::utils::dstd::Vector<WalkedKey> walked;
    /// The key at each position of the previous record's args object with its
    /// interned id, and of its leaf keys with their path id.
    struct KeyAt {
        dftracer::utils::dstd::String key;
        std::uint32_t id = dftracer::utils::dstd::StringIntern::NO_ID;
        /// Whether `key` holds a dot, kept only for member names.
        bool dotted = false;
    };
    /// The slots of one object, with a count of slot writes. A record whose
    /// keys all match their slots leaves the count unchanged. `names` says
    /// whether they hold member names, not paths.
    struct KeySlots {
        dftracer::utils::dstd::Vector<KeyAt> at;
        std::uint64_t writes = 0;
        bool names = false;
    };
    KeySlots arg_key_at{.names = true};
    KeySlots top_key_at{.names = true};
    /// The flattened path of each leaf below an args member, in the order the
    /// on-demand walk reaches it, with its interned id.
    KeySlots nested_key_at;
    /// The path of each leaf a decode_record_into walk reaches, in order,
    /// with its interned id.
    KeySlots path_key_at;
    /// Filters of the decode's `paths` by first byte and size, and of the
    /// first bytes of the names that reach a dotted path: from any segment in
    /// `segment_leads`, and from the first in `root_leads` (`root_lead_count`
    /// of them, 3 when more than 2 or when one may follow a closing quote).
    /// Built once for the list at `paths` with `data` and `count`.
    struct PathFilters {
        const void* paths = nullptr;
        const void* data = nullptr;
        std::size_t count = 0;
        std::uint64_t sizes = 0;
        std::uint64_t leads[4] = {};
        std::uint64_t segment_leads[4] = {};
        unsigned char root_leads[2] = {};
        std::uint8_t root_lead_count = 0;
    };
    PathFilters path_filters;
    /// The args object last checked, of `members` members that all matched
    /// `arg_key_at` at `writes` writes: whether two of its members may meet.
    struct ClashMemo {
        std::uint64_t writes = ~std::uint64_t{0};
        std::size_t members = 0;
        bool clash = false;
    };
    ClashMemo args_clash;
    /// The member names of the objects a record walk is inside, reused.
    dftracer::utils::dstd::Vector<dstd::StringView> walk_names;
    /// A leaf of the record being read on demand whose path id waits for the
    /// end of the record, so the paths are interned in the order the DOM
    /// reader interns them. A top-level scalar names its `key`; a leaf under a
    /// nested key holds its path in `deferred_text`; a `resolved` one already
    /// has its `id`. `in_args` marks a leaf below "args", dropped when the
    /// event's own args walk lists it. Its path was walked as the `steps`
    /// members of `deferred_steps` from `steps_at`.
    struct DeferredLeaf {
        dstd::StringView key;
        std::size_t offset = 0;
        std::size_t size = 0;
        std::size_t pos = 0;
        std::size_t steps_at = 0;
        std::size_t steps = 0;
        std::uint32_t id = 0;
        std::uint8_t tag = 0;
        bool composed = false;
        bool resolved = false;
        bool in_args = false;
    };
    dstd::Vector<DeferredLeaf> deferred;
    dstd::String deferred_text;
    dstd::Vector<FlatKeyGuard::Step> deferred_steps;
    /// The member names of the objects an on-demand leaf walk is inside, and
    /// where in `deferred` the leaves of each member begin.
    dstd::Vector<dstd::StringView> deferred_names;
    dstd::Vector<std::size_t> deferred_begins;
};

/// Whether build_fold_event_into, given DecodeHints, walks the record's args
/// into `schema_leaves` itself: only a non-empty args object, which the leaf
/// walk would otherwise visit a second time. An empty or non-object args is
/// left to capture_schema_leaves, which records it.
inline bool args_leaves_in_walk(bool needs_args, bool has_args,
                                simdjson::dom::element args) {
    simdjson::dom::object obj;
    return needs_args && has_args &&
           args.get_object().get(obj) == simdjson::SUCCESS && obj.size() > 0;
}

/// What @ref decode_record_into reads of a record. With `paths` (sorted,
/// borrowed), only those leaves. With `record_schema`, a declared field's
/// value is converted to its type (null when it does not convert) and role
/// fields set ts, dur, pid, tid and name; otherwise the fixed fields are
/// unset. `path_fields`, aligned with `paths`, gives the declared field at
/// each path so no lookup runs per leaf. With `max_children`, an array or
/// object below the root with more children is one leaf: its canonical JSON
/// text at its path. `hints`, when given, is the calling worker's own and is
/// not shared between threads. With `capture_schema` and `skip_never_indexed`,
/// a scalar at a `never_index` path of `record_schema` is listed in
/// `schema_leaves` and its value is not decoded.
struct DecodeOptions {
    bool capture_schema = true;
    const dstd::Vector<dstd::String>* paths = nullptr;
    const dftracer::utils::trace::index::RecordSchema* record_schema = nullptr;
    const dstd::Vector<const dftracer::utils::trace::index::FieldSpec*>*
        path_fields = nullptr;
    std::size_t max_children = 0;
    DecodeHints* hints = nullptr;
    bool skip_never_indexed = false;
};

/// Decode a record of no known trace format into `ev` (reset first), as an
/// owned data event (by_path): every scalar leaf, by exact path ("op",
/// "io.off", "hosts.1"), in `args`, and, with `capture_schema`, every leaf in
/// `schema_leaves`, as `options` says.
void decode_record_into(FoldEvent& ev, simdjson::dom::element root,
                        dftracer::utils::dstd::StringIntern& intern,
                        const DecodeOptions& options = {});

/// Decode the record `record`, an object or array, into `ev` (reset first) as
/// the DOM overload does, in one forward read of its text: no DOM tree is
/// built. On a line the DOM parser accepts it gives the same event for the same
/// arguments. It also keeps a line the DOM parser refuses for a number too
/// large for a double (as signed infinity) or a string with an invalid escape
/// (as the raw text). The canonical text of a json field or of a collapsed
/// array or object is the text of that part as written when it is not valid
/// JSON for the DOM parser. A read error, such as text that is no JSON value in
/// a part the read reaches, marks the line broken and leaves `ev` reset, which
/// no consumer keeps; a part the read does not reach is not checked. With
/// `cache`, bound to `intern`, a string the cache has seen is not looked up in
/// `intern` again.
void decode_record_into(FoldEvent& ev, json::Value& record,
                        dftracer::utils::dstd::StringIntern& intern,
                        const DecodeOptions& options = {},
                        dftracer::utils::dstd::InternCache* cache = nullptr);

/// The max_children an index build decodes with, so a record of huge arrays
/// or maps adds a bounded number of catalog paths and zone keys.
inline constexpr std::size_t INDEX_MAX_CHILDREN = 256;

/// Build `ev` (reset first) as an owned event from already-parsed scalars + the
/// args element, for callers (like the index parse) that have run
/// DFTracerEvent::parse_scalars already. Every string is interned, so the
/// result outlives `args`'s parser. With `leaves` (and `needs_args`), each
/// argument leaf also goes into `schema_leaves` as "args.<key>", in the same
/// walk. With `cache`, bound to `intern`, a string the cache has seen is not
/// looked up in `intern` again. `hints`, the calling worker's own, lets a
/// record reuse what the previous one looked up.
void build_fold_event_into(FoldEvent& ev, const DFTracerEvent& scalars,
                           simdjson::dom::element args, bool has_args,
                           dftracer::utils::dstd::StringIntern& intern,
                           bool needs_args, DecodeHints* leaves = nullptr,
                           dftracer::utils::dstd::InternCache* cache = nullptr,
                           DecodeHints* hints = nullptr);

/// Decode a DFTracer record into the next slot of `batch`. The result equals
/// build_fold_event_into and capture_schema_leaves run on
/// DFTracerEvent::parse_scalars. Returns false, appending no slot, for a record
/// that is not an object or has no phase. `hints` is the calling worker's own.
/// `line`, when given, is the text `root` was parsed from; the record then
/// takes the FlatKeyGuard only when two of its flattened keys may meet. With
/// no line, the guard always runs.
bool append_dftracer_record(FoldEventBuffer& batch, simdjson::dom::element root,
                            dftracer::utils::dstd::StringIntern& intern,
                            bool needs_args, bool capture_schema,
                            DecodeHints& hints,
                            dftracer::utils::dstd::InternCache* cache,
                            dstd::StringView line = {});

/// True for the records the index counts in total_events under the dftracer
/// decoder: an object with a top-level "ph" that is not a metadata phase.
/// Allocates and interns nothing.
bool counts_as_event(simdjson::dom::element root);

/// As above for a record read on demand, for a line the DOM parser refused. The
/// first "ph" counts, as in the other overload. A record that reads badly is
/// marked broken and does not count.
bool counts_as_event(json::Value& record);

/// Parse a DOM object into `ev` (reset first) as an owned event. Every string
/// is interned, so the result stays valid after the parser that produced `root`
/// is reused. Args are captured only when `needs_args`. `extra_fields`, if
/// given, names fields the POD does not natively carry (type/ph, a nested
/// a.b/a[0]) to capture into the event. When `capture_schema`, every scalar
/// leaf (arbitrarily nested) is enumerated into `schema_leaves` for the index
/// build's column harvest. `line`, when given, is the text `root` was parsed
/// from, so a fixed field the DOM holds as a double is read by its digits.
void extract_fold_event_into(
    FoldEvent& ev, simdjson::dom::element root,
    dftracer::utils::dstd::StringIntern& intern, bool needs_args,
    const dstd::Vector<dstd::String>* extra_fields = nullptr,
    bool capture_schema = false, DecodeHints* hints = nullptr,
    dstd::StringView line = {});

/// Read the event `event`, an object, into `ev` (reset first) as an owned
/// event, in one forward walk of its text: no DOM tree is built. On a line the
/// DOM parser accepts, it gives the event the DOM form gives with the same
/// `needs_args`, with no extra fields and no schema capture. It also keeps a
/// line with an invalid string escape, as the raw text, or with a number too
/// large for a double, as signed infinity, which the DOM parser refuses. A read
/// error, such as text that is no JSON value in a part the walk reaches, marks
/// the line broken and leaves `ev` reset, which no consumer keeps. A part the
/// walk does not reach is not checked. With `cache`, bound to `intern`, a
/// string the cache has seen is not looked up in `intern` again. With
/// `nested_captures`, each name is captured into the event as the DOM form
/// captures `extra_fields`; the line is read from its start once more for each
/// name, without a parse.
void extract_fold_event_into(
    FoldEvent& ev, json::Value& event,
    dftracer::utils::dstd::StringIntern& intern, bool needs_args,
    dftracer::utils::dstd::InternCache* cache = nullptr,
    const dstd::Vector<dstd::String>* nested_captures = nullptr,
    bool capture_schema = false, DecodeHints* hints = nullptr);

/// Decode the DFTracer record `record` into the next slot of `batch` in one
/// forward read of its text, as the DOM overload does, with the same
/// `schema_leaves` in the same order. A line the DOM parser refuses for a big
/// number, an invalid escape or a bad byte in a string is kept. Returns false,
/// appending no slot, for a record that is not an object, has no phase or reads
/// badly; the last marks `record` broken. `extra_fields` are captured as
/// @ref extract_fold_event_into captures `nested_captures`. `hints` is the
/// calling worker's own.
bool append_dftracer_record(
    FoldEventBuffer& batch, json::Value& record,
    dftracer::utils::dstd::StringIntern& intern, bool needs_args,
    bool capture_schema, DecodeHints& hints,
    dftracer::utils::dstd::InternCache* cache,
    const dstd::Vector<dstd::String>* extra_fields = nullptr);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_FOLD_EVENT_H
