// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/path_index.h>
#include <dftracer/utils/json/path_walk.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/store/file.h>
#include <dftracer/utils/trace/internal/parse_walks.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::views::detail {

void DynamicPrune::exclude_file(dstd::PathView file_path) {
    std::lock_guard<std::mutex> lk(mu_);
    excluded_files_.insert(file_path);
}

void DynamicPrune::exclude_checkpoints(
    dstd::PathView file_path, dstd::Vector<std::uint64_t> checkpoints) {
    std::lock_guard<std::mutex> lk(mu_);
    auto& set = excluded_checkpoints_[file_path];
    for (std::uint64_t c : checkpoints) set.insert(c);
}

bool DynamicPrune::is_excluded(dstd::PathView file_path,
                               std::uint64_t checkpoint_idx) const {
    std::lock_guard<std::mutex> lk(mu_);
    if (excluded_files_.count(file_path)) return true;
    auto it = excluded_checkpoints_.find(file_path);
    if (it == excluded_checkpoints_.end()) return false;
    return it->second.count(checkpoint_idx) != 0;
}

namespace {

// Interns through `cache` when there is one.
struct Ids {
    dftracer::utils::dstd::StringIntern& intern;
    dftracer::utils::dstd::InternCache* cache;

    std::uint32_t get_or_insert(dstd::StringView sv) {
        return cache ? cache->get_or_insert(sv) : intern.get_or_insert(sv);
    }
};

template <std::size_t N>
bool key_is(dstd::StringView key, const char (&literal)[N]) {
    return key.size() == N - 1 && std::memcmp(key.data(), literal, N - 1) == 0;
}

std::uint32_t intern_string(Ids& ids, simdjson::dom::element val) {
    if (!val.is_string()) return dftracer::utils::dstd::StringIntern::NO_ID;
    return ids.get_or_insert(val.get_string().value_unsafe());
}

std::uint32_t intern_leaf_path(dftracer::utils::dstd::StringIntern& intern,
                               dstd::StringView path) {
#if DFTRACER_UTILS_TEST_PROBES
    dftracer::utils::trace::index::event_cost::g_leaf_path_interns.fetch_add(
        1, std::memory_order_relaxed);
#endif
    return intern.get_or_insert(path);
}

std::uint8_t empty_tag(bool is_array) {
    using dftracer::utils::trace::index::store::PathType;
    return static_cast<std::uint8_t>(is_array ? PathType::Array
                                              : PathType::Object) |
           dftracer::utils::trace::index::store::LISTED_WHOLE;
}

std::uint8_t leaf_type_tag(simdjson::dom::element v) {
    using dftracer::utils::trace::index::store::PathType;
    using T = simdjson::dom::element_type;
    PathType t = PathType::NullValue;
    switch (v.type()) {
        case T::STRING:
            t = PathType::String;
            break;
        case T::INT64:
            t = PathType::Int;
            break;
        case T::UINT64:
            t = v.get_int64().error() == simdjson::SUCCESS ? PathType::Int
                                                           : PathType::Uint;
            break;
        case T::DOUBLE:
            t = PathType::Double;
            break;
        case T::BOOL:
            t = PathType::Bool;
            break;
        case T::ARRAY: {
            const auto array = v.get_array().value_unsafe();
            if (array.begin() == array.end()) return empty_tag(true);
            t = PathType::Array;
            break;
        }
        case T::OBJECT: {
            const auto object = v.get_object().value_unsafe();
            if (object.begin() == object.end()) return empty_tag(false);
            t = PathType::Object;
            break;
        }
        default:
            break;
    }
    return static_cast<std::uint8_t>(t);
}

// A walk with or without a FlatKeyGuard, chosen when the walk is compiled.
template <bool GUARDED>
struct Guarded {
    static constexpr bool value = GUARDED;
};

// Runs `walk` with the guard, out of line so the walk with no guard stays
// small where it is inlined.
template <class Walk>
DFTRACER_UTILS_NOINLINE void walk_guarded(const Walk& walk) {
    trace::internal::parse_walks::guard_walk();
    walk(Guarded<true>{});
}

// Whether the member name `name` holds a dot.
DFTRACER_UTILS_ALWAYS_INLINE inline bool dotted_name(dstd::StringView name) {
    trace::internal::parse_walks::name_read(name.size());
    return name_has_dot(name);
}

// The name of `field`, as json::detail::read_key reads it, and in `dot` whether
// it holds a dot. One pass tests the raw name for a backslash and a dot, eight
// bytes at a time. A load may pass the end of the name into the text after it
// and the parse padding; those bytes are masked off.
DFTRACER_UTILS_ALWAYS_INLINE inline dstd::Optional<dstd::StringView>
read_key_dot(const simdjson::ondemand::field& field, dstd::StringArena& arena,
             bool& dot) {
    constexpr std::uint64_t ONES = 0x0101010101010101ULL;
    constexpr std::uint64_t HIGH = 0x8080808080808080ULL;
    const auto zero_bytes = [](std::uint64_t word) {
        return (word - ONES) & ~word & HIGH;
    };
    const dstd::StringView raw = field.escaped_key();
    trace::internal::parse_walks::name_read(raw.size());
    const char* p = raw.data();
    std::size_t left = raw.size();
    std::uint64_t slashes = 0;
    std::uint64_t dots = 0;
    while (left > 0) {
        std::uint64_t word;
        std::memcpy(&word, p, 8);
        const std::uint64_t mask = left >= 8
                                       ? ~std::uint64_t{0}
                                       : ~std::uint64_t{0} >> (64 - 8 * left);
        slashes |=
            zero_bytes(word ^ (ONES * static_cast<std::uint64_t>('\\'))) & mask;
        dots |=
            zero_bytes(word ^ (ONES * static_cast<std::uint64_t>('.'))) & mask;
        if (left <= 8) break;
        p += 8;
        left -= 8;
    }
    if (slashes == 0) {
        dot = dots != 0;
        return raw;
    }
    const auto name = json::detail::decode_string(raw, arena);
    dot = name && name_has_dot(*name);
    return name;
}

// Past this many members, the names of an object are compared sorted.
constexpr std::size_t SIBLING_SCAN_MAX = 64;

DFTRACER_UTILS_ALWAYS_INLINE inline unsigned char lead_byte(
    dstd::StringView name) {
    return name.empty() ? '.' : static_cast<unsigned char>(name[0]);
}

// One bit of a 64-bit filter for the names whose first byte is `lead` and
// whose size is `size`.
DFTRACER_UTILS_ALWAYS_INLINE inline std::uint64_t lead_size_bit(
    unsigned char lead, std::size_t size) {
    return std::uint64_t{1} << (((lead & 7u) << 3) | (size & 7u));
}

using trace::detail::name_bit;

// The member names of one object, a bit each: an equal name sets a bit twice.
struct NameBits {
    std::uint64_t seen = 0;
    std::uint64_t count = 0;
    // The bits of the names that a dotted name extends at a dot.
    std::uint64_t prefixes = 0;

    DFTRACER_UTILS_ALWAYS_INLINE void add(dstd::StringView name) {
        seen |= name_bit(name);
        ++count;
    }

    /// Whether a bit was set twice, as by two equal names.
    DFTRACER_UTILS_ALWAYS_INLINE bool twice() const {
        return count >
               static_cast<std::uint64_t>(dstd::bits::popcount_u64(seen));
    }

    /// Notes the names that the dotted `name` extends at a dot.
    DFTRACER_UTILS_NOINLINE void add_prefixes(dstd::StringView name) {
        const unsigned lead = static_cast<unsigned char>(name[0]);
        for (std::size_t p = 0; p < name.size(); ++p)
            if (name[p] == '.')
                prefixes |= std::uint64_t{1} << ((lead + (p << 3)) & 63u);
    }

    /// Whether two names may be equal, or one may extend another at a dot.
    DFTRACER_UTILS_ALWAYS_INLINE bool meet() const {
        return twice() || (prefixes & seen) != 0;
    }
};

// Whether two of the `n` member names at `names` are equal, from a sorted
// copy, for an object too large for the filters.
DFTRACER_UTILS_NOINLINE bool sorted_names_repeat(const dstd::StringView* names,
                                                 std::size_t n) {
    static thread_local dftracer::utils::dstd::Vector<dstd::StringView> sorted;
    sorted.assign(names, names + n);
    std::sort(sorted.begin(), sorted.end());
    return std::adjacent_find(sorted.begin(), sorted.end()) != sorted.end();
}

// Whether two of the `n` member names at `names` are equal. A filter by
// first byte and size finds the few names that need a compare.
DFTRACER_UTILS_NOINLINE bool names_repeat(const dstd::StringView* names,
                                          std::size_t n) {
    if (n > SIBLING_SCAN_MAX) return sorted_names_repeat(names, n);
    std::uint64_t seen = 0;
    std::uint64_t twice = 0;
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t bit = name_bit(names[i]);
        twice |= seen & bit;
        seen |= bit;
    }
    if (twice == 0) return false;
    for (std::size_t i = 1; i < n; ++i) {
        if ((twice & name_bit(names[i])) == 0) continue;
        for (std::size_t j = 0; j < i; ++j)
            if (names[j] == names[i]) return true;
    }
    return false;
}

// names_clash() from a sorted copy, for an object too large for the filters.
DFTRACER_UTILS_NOINLINE bool sorted_names_clash(const dstd::StringView* names,
                                                std::size_t n) {
    static thread_local dftracer::utils::dstd::Vector<dstd::StringView> sorted;
    sorted.assign(names, names + n);
    std::sort(sorted.begin(), sorted.end());
    if (std::adjacent_find(sorted.begin(), sorted.end()) != sorted.end())
        return true;
    for (const dstd::StringView name : sorted)
        for (std::size_t p = 0; p < name.size(); ++p)
            if (name[p] == '.' &&
                std::binary_search(sorted.begin(), sorted.end(),
                                   name.substr(0, p)))
                return true;
    return false;
}

// Whether two of the `n` member names at `names` are equal, or one is a
// dot-prefix of the other, so their flattened keys may meet.
// Filters by first byte and size find the few names that need a compare.
DFTRACER_UTILS_NOINLINE bool names_clash(const dstd::StringView* names,
                                         std::size_t n) {
    if (n > SIBLING_SCAN_MAX) return sorted_names_clash(names, n);
    std::uint64_t leads = 0;
    std::uint64_t leads_twice = 0;
    std::uint64_t sizes = 0;
    std::uint64_t sizes_twice = 0;
    for (std::size_t i = 0; i < n; ++i) {
        const unsigned char c = lead_byte(names[i]);
        const std::uint64_t lead = std::uint64_t{1} << (c & 63u);
        leads_twice |= leads & lead;
        leads |= lead;
        const std::uint64_t size = lead_size_bit(c, names[i].size());
        sizes_twice |= sizes & size;
        sizes |= size;
    }
    if (leads_twice == 0) return false;
    for (std::size_t i = 0; i < n; ++i) {
        const dstd::StringView name = names[i];
        const unsigned char c = lead_byte(name);
        if ((leads_twice >> (c & 63u) & 1u) == 0) continue;
        const std::size_t size = name.size();
        bool maybe = (sizes_twice & lead_size_bit(c, size)) != 0 ||
                     (size > 0 && name[0] == '.');
        for (std::size_t p = 1; !maybe && p < size; ++p)
            maybe = name[p] == '.' && (sizes & lead_size_bit(c, p)) != 0;
        if (!maybe) continue;
        for (std::size_t j = 0; j < n; ++j) {
            const dstd::StringView other = names[j];
            const std::size_t m = other.size();
            if (j == i || m > size || lead_byte(other) != c) continue;
            if (m == size ? j > i && other == name
                          : name[m] == '.' &&
                                std::memcmp(other.data(), name.data(), m) == 0)
                return true;
        }
    }
    return false;
}

// Whether a name of the `n` member names at `names`, other than the name at
// `at`, is equal to it or a dot-prefix of it.
DFTRACER_UTILS_NOINLINE bool name_meets(const dstd::StringView* names,
                                        std::size_t n, std::size_t at) {
    const dstd::StringView name = names[at];
    const std::size_t size = name.size();
    const unsigned char c = lead_byte(name);
    for (std::size_t j = 0; j < n; ++j) {
        const dstd::StringView other = names[j];
        const std::size_t m = other.size();
        if (j == at || m > size || lead_byte(other) != c) continue;
        if (m == size ? other == name
                      : name[m] == '.' &&
                            std::memcmp(other.data(), name.data(), m) == 0)
            return true;
    }
    return false;
}

// Whether the member at `at` repeats an earlier one, so a later walk keeps
// not its value but the first.
DFTRACER_UTILS_NOINLINE bool name_before(const dstd::StringView* names,
                                         std::size_t at) {
    const dstd::StringView name = names[at];
    const std::size_t size = name.size();
    const unsigned char c = lead_byte(name);
    for (std::size_t j = 0; j < at; ++j)
        if (names[j].size() == size && lead_byte(names[j]) == c &&
            std::memcmp(names[j].data(), name.data(), size) == 0)
            return true;
    return false;
}

// What a walk with no guard notes to tell whether its record needs the
// guard: the member names of the objects it is inside, and whether the
// members of one object hold names that may meet.
struct ClashScan {
    /// Holds the names from 0 to `used`; its size is the room it has. Null
    /// until the first take(), which finds it with `find`.
    dftracer::utils::dstd::Vector<dstd::StringView>* names = nullptr;
    dftracer::utils::dstd::Vector<dstd::StringView>& (*find)() = nullptr;
    /// The data and size of `names`.
    dstd::StringView* data = nullptr;
    std::size_t room = 0;
    std::size_t used = 0;
    bool found = false;

    /// Use the room `names` has from an earlier walk.
    DFTRACER_UTILS_ALWAYS_INLINE ClashScan& reuse() {
        if (names) {
            data = names->data();
            room = names->size();
        }
        return *this;
    }

    /// Take room for `n` names past `used` and return where they start.
    DFTRACER_UTILS_ALWAYS_INLINE std::size_t take(std::size_t n) {
        const std::size_t start = used;
        used += n;
        if (used > room) grow();
        return start;
    }

    DFTRACER_UTILS_NOINLINE void grow() {
        if (!names) names = &find();
        if (names->size() < used) names->resize(used);
        data = names->data();
        room = names->size();
    }

    /// Note `name` past `used`.
    DFTRACER_UTILS_ALWAYS_INLINE void push(dstd::StringView name) {
        const std::size_t at = take(1);
        data[at] = name;
    }
};

// Lists the first `count` member names of `obj` in room taken from `scan`,
// and returns where they start.
DFTRACER_UTILS_NOINLINE std::size_t list_names(simdjson::dom::object obj,
                                               std::size_t count,
                                               ClashScan& scan) {
    const std::size_t start = scan.take(obj.size());
    std::size_t at = start;
    for (auto member : obj) {
        if (at == start + count) break;
        scan.data[at++] = member.key;
    }
    return start;
}

// Whether the members of `obj` hold names that may meet, as names_clash.
DFTRACER_UTILS_NOINLINE bool siblings_clash(simdjson::dom::object obj,
                                            ClashScan& scan) {
    const std::size_t n = obj.size();
    const std::size_t start = scan.take(n);
    std::size_t at = start;
    for (auto member : obj) scan.data[at++] = member.key;
    scan.used = start;
    return names_clash(scan.data + start, n);
}

// The member names of one object that a walk with no guard lists for
// names_clash, from its first dotted name on.
struct ObjectNames {
    ClashScan* scan;
    NameBits bits = {};
    std::size_t members = 0;
    std::size_t start = 0;
    std::size_t at = 0;
    bool dotted = false;

    // Notes the member `key` of `obj`, which holds a dot when `dot`.
    DFTRACER_UTILS_ALWAYS_INLINE void add(simdjson::dom::object obj,
                                          dstd::StringView key, bool dot) {
        bits.add(key);
        if (dot && !dotted) {
            dotted = true;
            members = obj.size();
            if (members <= SIBLING_SCAN_MAX) {
                start =
                    at == 0 ? scan->take(members) : list_names(obj, at, *scan);
                at += start;
            }
        }
        if (dotted && members <= SIBLING_SCAN_MAX) scan->data[at] = key;
        ++at;
    }

    // Notes in `scan` whether the names of `obj` may meet. With no dotted
    // name, only two equal names may, which the bits rule out mostly.
    DFTRACER_UTILS_ALWAYS_INLINE void finish(simdjson::dom::object obj) {
        if (!dotted) {
            if (bits.twice() && !scan->found)
                scan->found = siblings_clash(obj, *scan);
            return;
        }
        if (members > SIBLING_SCAN_MAX) {
            if (!scan->found) scan->found = siblings_clash(obj, *scan);
            return;
        }
        scan->used = start;
        if (!scan->found)
            scan->found = names_clash(scan->data + start, at - start);
    }
};

// The member names of the objects a walk with the guard is inside. A member
// whose name an earlier member of its object has is skipped: the first member
// of a name is its value.
class SiblingNames {
   public:
    /// Where the names of an object opened now start.
    std::size_t open() const { return names_.size(); }

    /// Whether `name` repeats a name of the object opened at `start`; else it
    /// is noted.
    bool repeat(std::size_t start, dstd::StringView name) {
        const std::size_t count = names_.size() - start;
        const std::uint64_t bit = name_bit(name);
        const std::uint64_t seen = count > 0 ? bits_.back() : 0;
        if (count < WIDE) {
            // Only a name whose bit an earlier sibling set needs a compare.
            if (seen & bit)
                for (std::size_t i = start; i < names_.size(); ++i)
                    if (names_[i] == name) return true;
        } else {
            // A wide object looks its names up, so its walk stays linear.
            if (count == WIDE)
                for (std::size_t i = start; i < names_.size(); ++i)
                    wide_.insert({start, names_[i]});
            if (!wide_.insert({start, name}).second) return true;
        }
        names_.push_back(name);
        bits_.push_back(seen | bit);
        return false;
    }

    /// Drops the names of the object opened at `start`.
    void close(std::size_t start) {
        if (names_.size() - start >= WIDE)
            for (std::size_t i = start; i < names_.size(); ++i)
                wide_.erase({start, names_[i]});
        names_.resize(start);
        bits_.resize(start);
    }

   private:
    static constexpr std::size_t WIDE = 32;
    dftracer::utils::dstd::Vector<dstd::StringView> names_;
    // The name bits of each name's object up to and with it.
    dftracer::utils::dstd::Vector<std::uint64_t> bits_;
    dstd::HashSet<dstd::Pair<std::size_t, dstd::StringView>> wide_;
};

SiblingNames& sibling_names() {
    static thread_local SiblingNames names;
    return names;
}

// The names of one object in `names`, dropped when a walk leaves it, also on
// a read error.
struct SiblingScope {
    SiblingNames* names;
    std::size_t first;

    explicit SiblingScope(SiblingNames* n)
        : names(n), first(n ? n->open() : 0) {}
    ~SiblingScope() {
        if (names) names->close(first);
    }
    SiblingScope(const SiblingScope&) = delete;
    SiblingScope& operator=(const SiblingScope&) = delete;

    /// Whether `name` repeats a name of the object; false with no `names`.
    DFTRACER_UTILS_ALWAYS_INLINE bool repeats(dstd::StringView name) const {
        return names && names->repeat(first, name);
    }
};

// FlatKeyGuard::enter and leave, for a walk that may have no guard.
DFTRACER_UTILS_ALWAYS_INLINE inline std::size_t enter_guard(
    FlatKeyGuard* keys, dstd::StringView path, std::size_t key_size) {
    return keys ? keys->enter(path, key_size) : 0;
}
DFTRACER_UTILS_ALWAYS_INLINE inline void leave_guard(FlatKeyGuard* keys,
                                                     std::size_t mark) {
    if (keys) keys->leave(mark);
}

// Where a walk with no guard and no DecodeHints lists member names.
dftracer::utils::dstd::Vector<dstd::StringView>& clash_names() {
    static thread_local dftracer::utils::dstd::Vector<dstd::StringView> names;
    return names;
}

// The value a decoder keeps under each flattened key of the record it reads.
FlatKeyGuard& flat_key_guard() {
    static thread_local FlatKeyGuard guard;
    return guard;
}

// The most positions of an args object or a record whose keys are remembered.
constexpr std::size_t MAX_KEY_POSITIONS = 64;

// Whether the first and last sizeof(T) bytes of two `n`-byte keys match.
template <class T>
bool same_ends(dstd::StringView first, dstd::StringView second) {
    const char* const a = first.data();
    const char* const b = second.data();
    const std::size_t n = first.size();
    T a0, a1, b0, b1;
    std::memcpy(&a0, a, sizeof(T));
    std::memcpy(&b0, b, sizeof(T));
    std::memcpy(&a1, a + n - sizeof(T), sizeof(T));
    std::memcpy(&b1, b + n - sizeof(T), sizeof(T));
    return ((a0 ^ b0) | (a1 ^ b1)) == 0;
}

// Two overlapping loads cover a key of up to 16 bytes without a library call.
bool same_bytes(dstd::StringView first, dstd::StringView second) {
    const char* const a = first.data();
    const char* const b = second.data();
    const std::size_t n = first.size();
    if (n >= 8) {
        if (n > 16) return std::memcmp(a, b, n) == 0;
        return same_ends<std::uint64_t>(first, second);
    }
    if (n >= 4) return same_ends<std::uint32_t>(first, second);
    for (std::size_t i = 0; i < n; ++i)
        if (a[i] != b[i]) return false;
    return true;
}

// Keep `key` in `slot` of `slots`, with no id and whether it holds a dot.
DFTRACER_UTILS_NOINLINE void hold_key(DecodeHints::KeySlots& slots,
                                      DecodeHints::KeyAt& slot,
                                      dstd::StringView key) {
    slot.id = dftracer::utils::dstd::StringIntern::NO_ID;
    slot.key.assign(key.data(), key.size());
    slot.dotted = slots.names && dotted_name(key);
    ++slots.writes;
}

// Remember `key` in `slot` of `slots` with its id.
template <class Resolve>
DFTRACER_UTILS_NOINLINE void remember_key(DecodeHints::KeySlots& slots,
                                          DecodeHints::KeyAt& slot,
                                          dstd::StringView key,
                                          Resolve& resolve) {
    if (slot.key.size() != key.size() || !same_bytes(slot.key, key))
        hold_key(slots, slot, key);
    slot.id = resolve(key);
}

// Keep `key`, the key at `pos`, in its slot for the next record.
DFTRACER_UTILS_ALWAYS_INLINE inline void key_seen(DecodeHints::KeySlots& slots,
                                                  std::size_t pos,
                                                  dstd::StringView key) {
    if (pos >= MAX_KEY_POSITIONS) return;
    if (pos >= slots.at.size()) slots.at.resize(pos + 1);
    DecodeHints::KeyAt& slot = slots.at[pos];
    if (slot.key.size() != key.size() || !same_bytes(slot.key, key))
        hold_key(slots, slot, key);
}

// The id the previous record had for the same key at `pos`, else
// `resolve(key)`, which is remembered. With `dotted`, it is set when the key
// holds a dot.
template <class Resolve>
DFTRACER_UTILS_ALWAYS_INLINE inline std::uint32_t key_at(
    DecodeHints::KeySlots& slots, std::size_t pos, dstd::StringView key,
    Resolve&& resolve, bool* dotted = nullptr) {
    if (pos >= MAX_KEY_POSITIONS) {
        if (dotted && !*dotted) *dotted = dotted_name(key);
        return resolve(key);
    }
    if (pos >= slots.at.size()) slots.at.resize(pos + 1);
    DecodeHints::KeyAt& slot = slots.at[pos];
    if (slot.id == dftracer::utils::dstd::StringIntern::NO_ID ||
        slot.key.size() != key.size() || !same_bytes(slot.key, key))
        remember_key(slots, slot, key, resolve);
    if (dotted) *dotted = *dotted || slot.dotted;
    return slot.id;
}

// Where a walk of nested values sends its leaves, its guard and its clash
// scan, passed as one so the walk keeps its arguments in registers.
struct NestedWalk {
    dftracer::utils::dstd::StringIntern& intern;
    FoldEvent& ev;
    DecodeHints* leaves = nullptr;
    FlatKeyGuard* keys = nullptr;
    ClashScan* clash = nullptr;
    // With `slots`, the id of the leaf at place `*at` of the walk is kept
    // there for the next record.
    DecodeHints::KeySlots* slots = nullptr;
    std::size_t* at = nullptr;

    std::uint32_t leaf_id(dstd::StringView path) const {
        if (!slots) return intern.get_or_insert(path);
        return key_at(*slots, (*at)++, path, [&](dstd::StringView k) {
            return intern.get_or_insert(k);
        });
    }
};

// The path of a member or element below `path`, as event.h flatten_arg names
// it. Each returns the length to cut `path` back to.
std::size_t enter_key(dstd::String& path, dstd::StringView key) {
    const std::size_t base = path.size();
    path.push_back('.');
    path.append(key);
    return base;
}

std::size_t enter_index(dstd::String& path, std::size_t index) {
    const std::size_t base = path.size();
    path.push_back('.');
    dftracer::utils::trace::detail::append_index(path, index);
    return base;
}

// Walk `v` to every scalar, null or empty container below it, each to `Leaf`
// with its dotted path (a.b.c, a.0.b); `path` is a reused buffer with the
// member's path, and its last `member` bytes name the member that holds `v`.
// With `clash`, it is set when an object below may hold meeting keys.
template <auto Leaf>
void walk_nested(const NestedWalk& w, dstd::String& path,
                 simdjson::dom::element v,
                 std::size_t member = FlatKeyGuard::NO_MEMBER) {
    FlatKeyGuard* const keys = w.keys;
    ClashScan* const clash = w.clash;
    const bool step = keys && member != FlatKeyGuard::NO_MEMBER;
    simdjson::dom::object obj;
    if (v.get_object().get(obj) == simdjson::SUCCESS && obj.size() > 0) {
        const std::size_t mark = step ? keys->enter(path, member) : 0;
        ObjectNames names{clash};
        SiblingNames* const siblings = keys ? &sibling_names() : nullptr;
        const std::size_t first = siblings ? siblings->open() : 0;
        for (auto kv : obj) {
            if (clash)
                names.add(obj, kv.key, !names.dotted && dotted_name(kv.key));
            if (siblings && siblings->repeat(first, kv.key)) continue;
            const std::size_t base = enter_key(path, kv.key);
            walk_nested<Leaf>(w, path, kv.value, kv.key.size());
            path.resize(base);
        }
        if (siblings) siblings->close(first);
        if (step) keys->leave(mark);
        if (clash) names.finish(obj);
        return;
    }
    simdjson::dom::array arr;
    if (v.get_array().get(arr) == simdjson::SUCCESS && arr.size() > 0) {
        const std::size_t mark = step ? keys->enter(path, member) : 0;
        std::size_t i = 0;
        for (auto el : arr) {
            const std::size_t base = enter_index(path, i++);
            walk_nested<Leaf>(w, path, el);
            path.resize(base);
        }
        if (step) keys->leave(mark);
        return;
    }
    Leaf(w, path, v, member);
}

// walk_nested into ev.schema_leaves. With `keys`, a leaf no decode keeps is
// left out.
DFTRACER_UTILS_ALWAYS_INLINE inline void schema_leaf(const NestedWalk& w,
                                                     dstd::StringView path,
                                                     simdjson::dom::element v,
                                                     std::size_t member) {
    if (path.empty()) return;
    const std::uint32_t id = intern_leaf_path(w.intern, path);
    if (w.keys && !w.keys->admit_member(w.ev, id, path, member)) return;
    if (w.keys) w.keys->note_leaf(w.ev.schema_leaves.size());
    w.ev.schema_leaves.emplace_back(id, leaf_type_tag(v));
}

// The leaves a schema walk keeps, one per flattened key, while a decoder's
// own guard is in use.
FlatKeyGuard& flat_leaf_guard() {
    static thread_local FlatKeyGuard guard;
    return guard;
}

// The leaf of the top-level scalar member `key`, at `id`, unless `keys` keeps
// another value of its flattened key.
void top_leaf(FoldEvent& ev, FlatKeyGuard* keys, std::uint32_t id,
              dstd::StringView key, simdjson::dom::element v) {
    if (keys && !keys->admit_member(ev, id, key, key.size())) return;
    if (keys) keys->note_leaf(ev.schema_leaves.size());
    ev.schema_leaves.emplace_back(id, leaf_type_tag(v));
}

std::uint32_t arg_leaf_id(DecodeHints& h,
                          dftracer::utils::dstd::StringIntern& intern,
                          std::uint32_t key_id, dstd::StringView key) {
    auto resolve = [&] {
        dstd::String path("args.");
        path.append(key);
        return intern_leaf_path(intern, path);
    };
    if (key_id < DecodeHints::FIELD_CACHE_IDS) {
        if (key_id >= h.arg_leaf.size())
            h.arg_leaf.resize(key_id + 1,
                              dftracer::utils::dstd::StringIntern::NO_ID);
        std::uint32_t& slot = h.arg_leaf[key_id];
        if (slot == dftracer::utils::dstd::StringIntern::NO_ID)
            slot = resolve();
        return slot;
    }
    auto [it, fresh] = h.arg_leaf_far.try_emplace(key_id, 0);
    if (fresh) it->second = resolve();
    return it->second;
}

std::uint64_t pack_key(dstd::StringView key) {
    std::uint64_t packed = 0;
    std::memcpy(&packed, key.data(), key.size());
    return packed;
}

std::uint32_t top_leaf_id(DecodeHints& h,
                          dftracer::utils::dstd::StringIntern& intern,
                          dstd::StringView key) {
    const bool small = key.size() <= sizeof(std::uint64_t);
    const std::uint64_t packed = small ? pack_key(key) : 0;
    for (const auto& leaf : h.top_leaf)
        if (leaf.key.size() == key.size() &&
            (small ? leaf.packed == packed : leaf.key == key))
            return leaf.id;
    const std::uint32_t id = intern_leaf_path(intern, key);
    h.top_leaf.push_back({dstd::String(key), packed, id});
    return id;
}

// A switch on the length and bytes keeps this to a few byte compares per key.
bool is_axis_key(dstd::StringView k, bool skip_args) {
    const char* p = k.data();
    switch (k.size()) {
        case 2:
            return (p[0] == 'i' && p[1] == 'd') ||
                   (p[0] == 't' && p[1] == 's') || (p[0] == 'p' && p[1] == 'h');
        case 3:
            return (p[0] == 'p' && p[1] == 'i' && p[2] == 'd') ||
                   (p[0] == 't' && p[1] == 'i' && p[2] == 'd') ||
                   (p[0] == 'd' && p[1] == 'u' && p[2] == 'r');
        case 4:
            return skip_args && p[0] == 'a' && p[1] == 'r' && p[2] == 'g' &&
                   p[3] == 's';
        default:
            return false;
    }
}

// The value of the member whose name is the last `member` bytes of `key`.
DFTRACER_UTILS_ALWAYS_INLINE inline void append_arg_leaf(
    FoldEvent& ev, std::uint32_t key_id, dstd::StringView key,
    simdjson::dom::element v, Ids& ids, DecodeHints* leaves,
    FlatKeyGuard* keys = nullptr,
    std::size_t member = FlatKeyGuard::NO_MEMBER) {
    if (keys && !keys->admit_member(ev, key_id, key, member)) return;
    append_scalar_arg(ev.args, ev.specials, key_id, v, ids);
    if (!leaves) return;
    if (keys) keys->note_leaf(ev.schema_leaves.size());
    ev.schema_leaves.emplace_back(arg_leaf_id(*leaves, ids.intern, key_id, key),
                                  leaf_type_tag(v));
}

// The fixed fields of `ev` from `s`, which holds phase, pid, tid, ts, dur,
// has_dur, cat and name. The args are a separate step.
template <class Scalars>
void set_fold_scalars(FoldEvent& ev, const Scalars& s, Ids& ids) {
    ev.phase = s.phase;
    ev.pid = s.pid;
    ev.tid = s.tid;
    ev.ts = s.ts;
    ev.dur = s.dur;
    ev.has_dur = s.has_dur;
    ev.loose = s.loose;
    if (!s.cat.empty()) ev.cat_id = ids.get_or_insert(s.cat);
    if (!s.name.empty()) ev.name_id = ids.get_or_insert(s.name);
}

// The cat and name already interned for an event, so the strings of its args
// follow them as in the DOM form.
struct InternedHead {
    bool done = false;
    dstd::StringView cat;
    dstd::StringView name;
};

// As set_fold_scalars, interning only the cat and name that `head` has not.
template <class Scalars>
void set_fold_scalars(FoldEvent& ev, const Scalars& s, Ids& ids,
                      const InternedHead& head) {
    ev.phase = s.phase;
    ev.pid = s.pid;
    ev.tid = s.tid;
    ev.ts = s.ts;
    ev.dur = s.dur;
    ev.has_dur = s.has_dur;
    ev.loose = s.loose;
    if (!s.cat.empty() && !(head.done && head.cat == s.cat))
        ev.cat_id = ids.get_or_insert(s.cat);
    if (!s.name.empty() && !(head.done && head.name == s.name))
        ev.name_id = ids.get_or_insert(s.name);
}

// walk_nested into scalar args, keyed as event.h flatten_arg names them.
DFTRACER_UTILS_ALWAYS_INLINE inline void nested_arg(const NestedWalk& w,
                                                    dstd::StringView path,
                                                    simdjson::dom::element v,
                                                    std::size_t member) {
    Ids ids{w.intern, nullptr};
    append_arg_leaf(w.ev, w.leaf_id(path), path, v, ids, w.leaves, w.keys,
                    member);
}

}  // namespace

void flatten_container(FoldEvent& ev, dstd::String path,
                       simdjson::dom::element v,
                       dftracer::utils::dstd::StringIntern& intern) {
    walk_nested<nested_arg>(NestedWalk{intern, ev}, path, v);
}

namespace {

// A value rebuilt from flattened keys: a leaf's JSON text, or members.
struct JsonNode {
    dstd::Map<dstd::String, JsonNode, std::less<>> kids;
    dstd::String leaf;
    bool is_leaf = false;
};

void insert_leaf(JsonNode& root, dstd::StringView rel, dstd::String text) {
    JsonNode* n = &root;
    std::size_t start = 0;
    for (;;) {
        const std::size_t dot = rel.find('.', start);
        auto it = n->kids.find(rel.substr(start, dot - start));
        if (it == n->kids.end())
            it = n->kids
                     .emplace(dstd::String(rel.substr(start, dot - start)),
                              JsonNode{})
                     .first;
        n = &it->second;
        if (dot == dstd::StringView::npos) break;
        start = dot + 1;
    }
    n->is_leaf = true;
    n->leaf = std::move(text);
}

// Members keyed 0..n-1 form an array unless `is_object`, anything else an
// object. The keys are distinct canonical indexes, so each item slot is set
// once.
void put_node(dstd::String& out, const JsonNode& n, bool is_object = false) {
    if (n.is_leaf) {
        out += n.leaf;
        return;
    }
    dstd::Vector<const JsonNode*> items(n.kids.size(), nullptr);
    bool is_array = !is_object;
    for (const auto& [k, kid] : n.kids) {
        std::size_t at = 0;
        if (!is_array || !json::detail::read_digit_key(k, at) ||
            at >= items.size()) {
            is_array = false;
            break;
        }
        items[at] = &kid;
    }
    if (is_array) {
        out += '[';
        dstd::fmt_append_join<",">(
            out, items,
            [](dstd::String& o, const auto* item) { put_node(o, *item); });
        out += ']';
        return;
    }
    out += '{';
    bool first = true;
    for (const auto& [k, kid] : n.kids) {
        if (!first) out += ',';
        first = false;
        out += '"';
        dftracer::utils::json::append_json_escaped(out, k);
        out += "\":";
        put_node(out, kid);
    }
    out += '}';
}

dstd::String arg_json(const FoldEvent::ArgValue& v,
                      const dftracer::utils::dstd::StringIntern& intern) {
    dstd::String out;
    if (const auto* id = std::get_if<std::uint32_t>(&v)) {
        out += '"';
        dftracer::utils::json::append_json_escaped(out, intern.resolve(*id));
        out += '"';
    } else if (const auto* i = std::get_if<std::int64_t>(&v)) {
        out = dstd::int_text(*i);
    } else if (const auto* u = std::get_if<std::uint64_t>(&v)) {
        out = dstd::int_text(*u);
    } else {
        out = dstd::double_text(std::get<double>(v));
    }
    return out;
}

dstd::StringView special_json(FoldEvent::Special s) {
    switch (s) {
        case FoldEvent::Special::NullValue:
            return "null";
        case FoldEvent::Special::FalseValue:
            return "false";
        case FoldEvent::Special::TrueValue:
            return "true";
        case FoldEvent::Special::EmptyArray:
            return "[]";
        case FoldEvent::Special::EmptyObject:
            return "{}";
        case FoldEvent::Special::JsonArray:
        case FoldEvent::Special::JsonObject:
            break;
    }
    return "null";
}

// The canonical JSON text a declared json field holds in `args`.
dstd::StringView json_text(const FoldEvent& ev,
                           const dftracer::utils::dstd::StringIntern& intern,
                           std::uint32_t id) {
    for (const auto& [k, v] : ev.args)
        if (k == id)
            if (const auto* text = std::get_if<std::uint32_t>(&v))
                return intern.resolve(*text);
    return "null";
}

bool is_json_text(FoldEvent::Special s) {
    return s == FoldEvent::Special::JsonArray ||
           s == FoldEvent::Special::JsonObject;
}

}  // namespace

dstd::Optional<dstd::String> container_text(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path) {
    using Side = FoldEvent::Side;
    const PodSource src(ev, intern);
    const dstd::StringView prefix = src.below_args(path);
    auto rel = [&](std::uint32_t id) -> dstd::Optional<dstd::StringView> {
        const dstd::StringView name = intern.resolve(id);
        if (name.size() <= prefix.size() || !name.starts_with(prefix) ||
            name[prefix.size()] != '.')
            return dstd::nullopt;
        return name.substr(prefix.size() + 1);
    };
    for (const Side side : src.sides(path)) {
        JsonNode root;
        for (const auto& [id, v] : values_of(ev, side))
            if (const auto r = rel(id))
                insert_leaf(root, *r, arg_json(v, intern));
        for (const auto& s : ev.specials)
            // Of a capture, a list or object is there item by item.
            if (s.side == side && !(side != Side::Args && is_json_text(s.kind)))
                if (const auto r = rel(s.key))
                    insert_leaf(root, *r,
                                dstd::String(is_json_text(s.kind)
                                                 ? json_text(ev, intern, s.key)
                                                 : special_json(s.kind)));
        if (root.kids.empty()) continue;
        dstd::String text;
        put_node(text, root, src.is_object(path, side));
        return text;
    }
    return dstd::nullopt;
}

dstd::Optional<duql::Cell> container_cell(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path) {
    dstd::Optional<dstd::String> text = container_text(ev, intern, path);
    if (!text) return dstd::nullopt;
    const bool array = text->front() == '[';
    return duql::Cell::json(dftracer::utils::json::canonical_json_text(*text),
                            array);
}

void FoldPortBus::publish(std::uint64_t key, const void* data,
                          std::uint32_t len) {
    const std::size_t offset = arena_.size();
    const auto* p = static_cast<const std::byte*>(data);
    arena_.insert(arena_.end(), p, p + len);
    index_[key] = Entry{offset, len};
}

const void* FoldPortBus::consume(std::uint64_t key,
                                 std::uint32_t* out_size) const {
    auto it = index_.find(key);
    if (it == index_.end()) {
        if (out_size) *out_size = 0;
        return nullptr;
    }
    if (out_size) *out_size = it->second.len;
    return arena_.data() + it->second.offset;
}

void FoldPortBus::clear() {
    index_.clear();
    arena_.clear();
    frame.reset();
}

namespace {
void build_args(FoldEvent& ev, simdjson::dom::object args, Ids& ids,
                bool needs_args, DecodeHints* leaves, DecodeHints& hints);
}  // namespace

void build_fold_event_into(FoldEvent& ev, const DFTracerEvent& scalars,
                           simdjson::dom::element args, bool has_args,
                           dftracer::utils::dstd::StringIntern& intern,
                           bool needs_args, DecodeHints* leaves,
                           dftracer::utils::dstd::InternCache* cache,
                           DecodeHints* hints) {
    if (!needs_args) leaves = nullptr;
    Ids ids{intern, cache};
    reset_fold_event(ev);
    set_fold_scalars(ev, scalars, ids);

    if (!has_args) return;

    // fhash/hhash are group dimensions even for folds that want no other args,
    // so they are always harvested; the rest only when a fold asks.
    simdjson::dom::object members;
    if (args.get_object().get(members)) return;
    if (hints) {
        build_args(ev, members, ids, needs_args, leaves, *hints);
        return;
    }
    // A walk with no guard notes in `scan` an object whose members' flattened
    // keys may meet, so the args are walked again with the guard.
    ClashScan scan{nullptr, &clash_names};
    const auto walk = [&](auto guarded) {
        FlatKeyGuard* const keys =
            decltype(guarded)::value ? &flat_key_guard() : nullptr;
        ClashScan* const meet = keys ? nullptr : &scan;
        if (keys) keys->clear(intern);
        bool dotted = false;
        NameBits bits;
        SiblingNames* const siblings = keys ? &sibling_names() : nullptr;
        const std::size_t first = siblings ? siblings->open() : 0;
        bool lanes[2] = {false, false};
        for (auto field : members) {
            dstd::StringView key = field.key;
            if (!keys && !dotted) dotted = dotted_name(key);
            if (!keys) bits.add(key);
            if (siblings && siblings->repeat(first, key)) continue;
            if (key == "fhash" || key == "hhash") {
                // The first member of a name is its value.
                bool& seen = lanes[key[0] == 'h'];
                if (seen) continue;
                seen = true;
                const std::uint32_t id = intern_string(ids, field.value);
                (key == "fhash" ? ev.fhash_id : ev.hhash_id) = id;
                if (leaves)
                    ev.schema_leaves.emplace_back(
                        arg_leaf_id(*leaves, intern, ids.get_or_insert(key),
                                    key),
                        leaf_type_tag(field.value));
            } else if (needs_args) {
                const simdjson::dom::element v = field.value;
                switch (v.type()) {
                    case simdjson::dom::element_type::OBJECT:
                    case simdjson::dom::element_type::ARRAY: {
                        dstd::String path(key);
                        walk_nested<nested_arg>(
                            NestedWalk{intern, ev, leaves, keys, meet}, path, v,
                            key.size());
                        break;
                    }
                    default:
                        append_arg_leaf(ev, ids.get_or_insert(key), key, v, ids,
                                        leaves, keys, key.size());
                }
            }
        }
        if (siblings) siblings->close(first);
        if (keys) {
            keys->finish(ev);
            return;
        }
        if (needs_args && (dotted || bits.twice()) && !scan.found)
            scan.found = siblings_clash(members, scan);
    };
    walk(Guarded<false>{});
    if (!scan.found) return;
    ev.args.clear();
    ev.specials.clear();
    ev.schema_leaves.clear();
    walk_guarded(walk);
}

void extract_fold_event_into(FoldEvent& ev, simdjson::dom::element root,
                             dftracer::utils::dstd::StringIntern& intern,
                             bool needs_args,
                             const dstd::Vector<dstd::String>* extra_fields,
                             bool capture_schema, DecodeHints* hints,
                             dstd::StringView line) {
    DFTracerEvent scalars;
    simdjson::dom::element args;
    bool has_args = false;
    if (!DFTracerEvent::parse_scalars(root, scalars, args, has_args, line)) {
        reset_fold_event(ev);
        return;
    }
    DecodeHints* leaves =
        capture_schema && args_leaves_in_walk(needs_args, has_args, args)
            ? hints
            : nullptr;
    build_fold_event_into(ev, scalars, args, has_args, intern, needs_args,
                          leaves, nullptr, hints);
    if (extra_fields)
        for (const auto& name : *extra_fields)
            capture_extra_field(ev, root, intern, name, needs_args);
    if (capture_schema)
        capture_schema_leaves(ev, root, intern, leaves != nullptr, leaves);
}

namespace {

constexpr std::size_t MAX_READ_DEPTH =
    dftracer::utils::common::constants::reader::MAX_READ_DEPTH;

using OnDemandValue = simdjson::ondemand::value;
using OnDemandType = simdjson::ondemand::json_type;

struct FoldScalars {
    RecordPhase phase = RecordPhase::Unknown;
    std::uint64_t pid = 0;
    std::uint64_t tid = 0;
    std::uint64_t ts = 0;
    std::uint64_t dur = 0;
    bool has_dur = false;
    std::uint8_t loose = 0;
    dstd::StringView cat;
    dstd::StringView name;
};

// A number as the DOM classifies it: an integer that fits int64 is Int, one
// that needs uint64 is Uint, a fraction or exponent is Double, and an integer
// wider than 64 bits is Big, kept as its digits.
struct Number {
    enum class Kind : std::uint8_t { Int, Uint, Double, Big };
    Kind kind = Kind::Int;
    union {
        std::int64_t i;
        std::uint64_t u;
        double d;
    };
    Number() : i(0) {}
};

// Whether simdjson refused an integer wider than 64 bits. It reports one of
// 21 digits or more, or a negative one, as BIGINT_ERROR and a 20-digit one
// above uint64 as NUMBER_ERROR.
bool refused_big_integer(OnDemandValue& v) {
    return json::detail::is_integer_number(
        json::detail::trim_token(v.raw_json_token()));
}

// The double of a fraction or exponent form that simdjson refused for its
// magnitude, as Python's json gives it.
dstd::Optional<double> refused_real(OnDemandValue& v) {
    const dstd::StringView token = json::detail::trim_token(v.raw_json_token());
    if (token.find_first_of(".eE") == dstd::StringView::npos)
        return dstd::nullopt;
    return json::detail::refused_number(token);
}

// False when the text is not a valid number.
bool read_number(OnDemandValue& v, Number& out) {
    simdjson::ondemand::number n;
    const simdjson::error_code code = v.get_number().get(n);
    if (code == simdjson::BIGINT_ERROR) {
        out.kind = Number::Kind::Big;
        return true;
    }
    if (code == simdjson::NUMBER_ERROR) {
        if (refused_big_integer(v)) {
            out.kind = Number::Kind::Big;
            return true;
        }
        const auto refused = refused_real(v);
        if (!refused) return false;
        out.kind = Number::Kind::Double;
        out.d = *refused;
        return true;
    }
    if (code) return false;
    if (n.is_int64()) {
        out.kind = Number::Kind::Int;
        out.i = n.get_int64();
    } else if (n.is_uint64()) {
        out.kind = Number::Kind::Uint;
        out.u = n.get_uint64();
    } else {
        out.kind = Number::Kind::Double;
        out.d = n.get_double();
    }
    return true;
}

// A key of known length, compared without a call into libc.
template <std::size_t N>
bool is_key(dstd::StringView key, const char (&name)[N]) {
    return std::memcmp(key.data(), name, N - 1) == 0;
}

enum class Field : std::uint8_t { Used, Ignored, Error };

// Reads an unsigned integer field, in any spelling of its value such as 7.7e1.
// Anything else is Ignored and leaves `out`.
Field read_unsigned(OnDemandValue& v, std::uint64_t& out) {
    // A failed get_uint64 leaves the value unread for the general path below.
    std::uint64_t plain;
    if (!v.get_uint64().get(plain)) {
        out = plain;
        return Field::Used;
    }
    OnDemandType type;
    if (v.type().get(type) || type == OnDemandType::unknown)
        return Field::Error;
    if (type != OnDemandType::number) return Field::Ignored;
    Number n;
    if (!read_number(v, n)) return Field::Error;
    if (n.kind == Number::Kind::Int && n.i >= 0) {
        out = static_cast<std::uint64_t>(n.i);
        return Field::Used;
    }
    if (n.kind == Number::Kind::Uint) {
        out = n.u;
        return Field::Used;
    }
    if (n.kind == Number::Kind::Double && whole_unsigned(v, out))
        return Field::Used;
    return Field::Ignored;
}

// As read_unsigned, marking `axis` loose on a value it ignores. False on a
// read error.
bool read_axis(OnDemandValue& v, std::uint64_t& out, std::uint8_t& loose,
               LooseAxis axis) {
    const Field read = read_unsigned(v, out);
    if (read == Field::Ignored) mark_loose(loose, axis);
    return read != Field::Error;
}

// A scalar leaf as the DOM classifies it: an integer that fits int64 is Int,
// one that needs uint64 is Uint, and one wider than 64 bits is Big, kept as its
// digits in `text`. A string keeps its decoded text there. A bool is `i`.
struct Leaf {
    enum class Kind : std::uint8_t {
        Null,
        Bool,
        Int,
        Uint,
        Double,
        Big,
        String
    };
    Kind kind = Kind::Null;
    union {
        std::int64_t i;
        std::uint64_t u;
        double d;
    };
    dstd::StringView text;
    Leaf() : i(0) {}
};

bool read_leaf_number(OnDemandValue& v, Leaf& out) {
    // A failed get_uint64 leaves the value unread for the general path.
    std::uint64_t plain;
    if (!v.get_uint64().get(plain)) {
        if (plain <= static_cast<std::uint64_t>(
                         std::numeric_limits<std::int64_t>::max())) {
            out.kind = Leaf::Kind::Int;
            out.i = static_cast<std::int64_t>(plain);
        } else {
            out.kind = Leaf::Kind::Uint;
            out.u = plain;
        }
        return true;
    }
    Number n;
    if (!read_number(v, n)) return false;
    switch (n.kind) {
        case Number::Kind::Int:
            out.kind = Leaf::Kind::Int;
            out.i = n.i;
            break;
        case Number::Kind::Uint:
            out.kind = Leaf::Kind::Uint;
            out.u = n.u;
            break;
        case Number::Kind::Double:
            out.kind = Leaf::Kind::Double;
            out.d = n.d;
            if (!std::isfinite(n.d))
                out.text = json::detail::trim_token(v.raw_json_token());
            break;
        case Number::Kind::Big:
            out.kind = Leaf::Kind::Big;
            out.text = json::detail::trim_token(v.raw_json_token());
            break;
    }
    return true;
}

// The scalar `v` of `type`; false on a read error or a text that is no JSON
// value.
bool read_leaf(OnDemandValue& v, OnDemandType type, dstd::StringArena& arena,
               Leaf& out) {
    switch (type) {
        case OnDemandType::string: {
            const auto text = json::detail::read_string(
                json::detail::trim_token(v.raw_json_token()), arena);
            if (!text) return false;
            out.kind = Leaf::Kind::String;
            out.text = *text;
            return true;
        }
        case OnDemandType::number:
            return read_leaf_number(v, out);
        case OnDemandType::boolean: {
            bool b;
            if (v.get_bool().get(b)) return false;
            out.kind = Leaf::Kind::Bool;
            out.i = b;
            return true;
        }
        case OnDemandType::null: {
            bool is_null;
            if (v.is_null().get(is_null) || !is_null) return false;
            out.kind = Leaf::Kind::Null;
            return true;
        }
        default:
            return false;
    }
}

// The scalar `leaf` as append_scalar_arg appends the DOM element it came from.
template <class Intern>
void append_leaf_arg(ArenaVec<FoldEvent::Arg>& into,
                     ArenaVec<FoldEvent::SpecialValue>& specials,
                     std::uint32_t key_id, const Leaf& leaf, Intern& intern) {
    switch (leaf.kind) {
        case Leaf::Kind::String:
        case Leaf::Kind::Big:
            into.emplace_back(key_id, intern.get_or_insert(leaf.text));
            break;
        case Leaf::Kind::Int:
            into.emplace_back(key_id, leaf.i);
            break;
        case Leaf::Kind::Uint:
            append_uint_arg(into, key_id, leaf.u);
            break;
        case Leaf::Kind::Double:
            into.emplace_back(key_id, leaf.d);
            break;
        case Leaf::Kind::Bool:
            append_bool_arg(into, specials, key_id, leaf.i != 0,
                            FoldEvent::Side::Args);
            break;
        case Leaf::Kind::Null:
            specials.push_back({key_id, FoldEvent::Special::NullValue});
            break;
    }
}

// The PathType of `leaf`, as leaf_type_tag gives it for the DOM element.
std::uint8_t leaf_tag(const Leaf& leaf) {
    using dftracer::utils::trace::index::store::PathType;
    PathType t = PathType::NullValue;
    switch (leaf.kind) {
        case Leaf::Kind::String:
            t = PathType::String;
            break;
        case Leaf::Kind::Int:
            t = PathType::Int;
            break;
        case Leaf::Kind::Uint:
            t = leaf.u <= static_cast<std::uint64_t>(
                              std::numeric_limits<std::int64_t>::max())
                    ? PathType::Int
                    : PathType::Uint;
            break;
        case Leaf::Kind::Double:
            t = PathType::Double;
            break;
        case Leaf::Kind::Bool:
            t = PathType::Bool;
            break;
        case Leaf::Kind::Null:
        case Leaf::Kind::Big:
            break;
    }
    return static_cast<std::uint8_t>(t);
}

std::uint8_t container_tag(OnDemandType type) {
    using dftracer::utils::trace::index::store::PathType;
    return static_cast<std::uint8_t>(
        type == OnDemandType::object ? PathType::Object : PathType::Array);
}

// The PathType of the value `v` of `type` as leaf_type_tag gives the DOM
// element; false on a read error. A container is not read, a string is not
// decoded.
bool value_tag(OnDemandValue& v, OnDemandType type, std::uint8_t& tag) {
    using dftracer::utils::trace::index::store::PathType;
    switch (type) {
        case OnDemandType::object:
        case OnDemandType::array:
            tag = container_tag(type);
            return true;
        case OnDemandType::string:
            tag = static_cast<std::uint8_t>(PathType::String);
            return true;
        case OnDemandType::number: {
            Leaf leaf;
            if (!read_leaf_number(v, leaf)) return false;
            tag = leaf_tag(leaf);
            return true;
        }
        case OnDemandType::boolean: {
            bool b;
            if (v.get_bool().get(b)) return false;
            tag = static_cast<std::uint8_t>(PathType::Bool);
            return true;
        }
        case OnDemandType::null: {
            bool is_null;
            if (v.is_null().get(is_null) || !is_null) return false;
            tag = static_cast<std::uint8_t>(PathType::NullValue);
            return true;
        }
        default:
            return false;
    }
}

// The phase `v` holds; false on a read error. A value that is no phase reads
// as Unknown.
bool read_phase_value(OnDemandValue& v, dstd::StringArena& arena,
                      RecordPhase& out) {
    OnDemandType type;
    if (v.type().get(type) || type == OnDemandType::unknown) return false;
    out = RecordPhase::Unknown;
    if (type == OnDemandType::number) {
        std::uint64_t plain;
        if (!v.get_uint64().get(plain)) {
            out = phase_from_int(plain);
            return true;
        }
        Number n;
        if (!read_number(v, n)) return false;
        if (n.kind == Number::Kind::Int && n.i >= 0)
            out = phase_from_int(static_cast<std::uint64_t>(n.i));
        else if (n.kind == Number::Kind::Uint)
            out = phase_from_int(n.u);
    } else if (type == OnDemandType::string) {
        const auto letter = json::detail::read_string(
            json::detail::trim_token(v.raw_json_token()), arena);
        if (!letter) return false;
        out = phase_from_letter(*letter);
    }
    return true;
}

// Whether the members of `args`, whose keys all went past
// `hints.arg_key_at`, hold names that may meet, kept in `hints.args_clash`.
DFTRACER_UTILS_NOINLINE bool remember_args_clash(DecodeHints& hints,
                                                 simdjson::dom::object args,
                                                 std::size_t members,
                                                 ClashScan& scan) {
    const bool slotted = members <= MAX_KEY_POSITIONS;
    const bool clash = siblings_clash(args, scan);
    hints.args_clash = {slotted ? hints.arg_key_at.writes : ~std::uint64_t{0},
                        members, clash};
    return clash;
}

// As remember_args_clash, from the memo while the slots hold its names.
DFTRACER_UTILS_ALWAYS_INLINE inline bool args_clash(DecodeHints& hints,
                                                    simdjson::dom::object args,
                                                    ClashScan& scan) {
    const DecodeHints::ClashMemo& memo = hints.args_clash;
    const std::size_t members = args.size();
    if (memo.writes == hints.arg_key_at.writes && memo.members == members)
        return memo.clash;
    return remember_args_clash(hints, args, members, scan);
}

// The args walk of a DFTracer record the DOM parser read, with the slots of
// `hints`: with `keys`, under the guard; without, noting in `scan` an object
// whose members' flattened keys may meet.
DFTRACER_UTILS_ALWAYS_INLINE inline void walk_dom_args(
    FoldEvent& ev, simdjson::dom::object args, Ids& ids, bool needs_args,
    DecodeHints* leaves, DecodeHints& hints, FlatKeyGuard* keys,
    ClashScan& scan) {
    dftracer::utils::dstd::StringIntern& intern = ids.intern;
    const auto key_id = [&](dstd::StringView key) {
        return ids.get_or_insert(key);
    };
    ClashScan* const meet = keys ? nullptr : &scan;
    if (keys) keys->clear(intern);
    SiblingNames* const siblings = keys ? &sibling_names() : nullptr;
    const std::size_t first = siblings ? siblings->open() : 0;
    std::size_t pos = 0;
    std::size_t nested_at = 0;
    bool lanes[2] = {false, false};
    for (auto field : args) {
        const dstd::StringView key = field.key;
        const simdjson::dom::element v = field.value;
        const std::size_t at = pos++;
        if (siblings && siblings->repeat(first, key)) continue;
        if (key_is(key, "fhash") || key_is(key, "hhash")) {
            // The first member of a name is its value; a later one keeps
            // its slot.
            bool& seen = lanes[key[0] == 'h'];
            if (seen) {
                if (!keys) key_seen(hints.arg_key_at, at, key);
                continue;
            }
            seen = true;
            const std::uint32_t id = intern_string(ids, v);
            (key[0] == 'f' ? ev.fhash_id : ev.hhash_id) = id;
            if (leaves)
                ev.schema_leaves.emplace_back(
                    arg_leaf_id(*leaves, intern,
                                key_at(hints.arg_key_at, at, key, key_id), key),
                    leaf_type_tag(v));
            else if (!keys)
                key_seen(hints.arg_key_at, at, key);
        } else if (needs_args) {
            switch (v.type()) {
                case simdjson::dom::element_type::OBJECT:
                case simdjson::dom::element_type::ARRAY: {
                    if (!keys) key_seen(hints.arg_key_at, at, key);
                    dstd::String nested(key);
                    walk_nested<nested_arg>(
                        NestedWalk{intern, ev, leaves, keys, meet,
                                   &hints.nested_key_at, &nested_at},
                        nested, v, key.size());
                    break;
                }
                default:
                    append_arg_leaf(ev,
                                    key_at(hints.arg_key_at, at, key, key_id),
                                    key, v, ids, leaves, keys, key.size());
            }
        }
    }
    if (siblings) siblings->close(first);
    if (keys) {
        keys->finish(ev);
        return;
    }
    // Each member's key went past its slot, so slots unchanged since the
    // memo hold the memo's names and this object's.
    if (needs_args && !scan.found) scan.found = args_clash(hints, args, scan);
}

// walk_dom_args() under the guard, out of line as few records need it.
DFTRACER_UTILS_NOINLINE void walk_dom_args_guarded(
    FoldEvent& ev, simdjson::dom::object args, Ids& ids, bool needs_args,
    DecodeHints* leaves, DecodeHints& hints, ClashScan& scan) {
    walk_dom_args(ev, args, ids, needs_args, leaves, hints, &hints.keys, scan);
}

// build_fold_event_into's walk of `args` with `hints`.
void build_args(FoldEvent& ev, simdjson::dom::object args, Ids& ids,
                bool needs_args, DecodeHints* leaves, DecodeHints& hints) {
    ClashScan scan{&hints.walk_names};
    scan.reuse();
    walk_dom_args(ev, args, ids, needs_args, leaves, hints, nullptr, scan);
    if (!scan.found) return;
    ev.args.clear();
    ev.specials.clear();
    ev.schema_leaves.clear();
    walk_dom_args_guarded(ev, args, ids, needs_args, leaves, hints, scan);
}

// Pushes the member names of `object`, read again from its start, onto
// `scan`. False when the object cannot be read.
DFTRACER_UTILS_NOINLINE bool push_object_names(
    simdjson::ondemand::object& object, dstd::StringArena& arena,
    ClashScan& scan) {
    if (object.reset().error()) return false;
    for (auto member : object) {
        simdjson::ondemand::field field;
        if (std::move(member).get(field)) return false;
        const auto key = json::detail::read_key(field, arena);
        if (!key) return false;
        scan.push(*key);
    }
    return true;
}

// As remember_args_clash, for an args object read on demand of `members`
// members whose keys went past `hints.arg_key_at`. The slots hold no names
// past them, so the names of a larger `object` are read from it again.
DFTRACER_UTILS_NOINLINE bool remember_slot_clash(
    DecodeHints& hints, std::size_t members, ClashScan& scan,
    simdjson::ondemand::object& object, dstd::StringArena& arena) {
    const std::size_t start = scan.used;
    const bool slotted = members <= MAX_KEY_POSITIONS;
    if (slotted) {
        scan.take(members);
        for (std::size_t i = 0; i < members; ++i)
            scan.data[start + i] = hints.arg_key_at.at[i].key;
    }
    // An object that cannot be read again takes the guard, which fails too.
    const bool clash = (!slotted && !push_object_names(object, arena, scan)) ||
                       names_clash(scan.data + start, scan.used - start);
    scan.used = start;
    hints.args_clash = {slotted ? hints.arg_key_at.writes : ~std::uint64_t{0},
                        members, clash};
    return clash;
}

// As remember_slot_clash, from the memo while the slots hold its names.
DFTRACER_UTILS_ALWAYS_INLINE inline bool slot_args_clash(
    DecodeHints& hints, std::size_t members, ClashScan& scan,
    simdjson::ondemand::object& object, dstd::StringArena& arena) {
    const DecodeHints::ClashMemo& memo = hints.args_clash;
    if (memo.writes == hints.arg_key_at.writes && memo.members == members)
        return memo.clash;
    return remember_slot_clash(hints, members, scan, object, arena);
}

using enum trace::detail::TopMember;
using trace::detail::first_member;

// Where a reader without DecodeHints of its own keeps the leaves it defers.
DecodeHints& scratch_hints() {
    static thread_local DecodeHints scratch;
    return scratch;
}

// One event read in one forward walk of its text. Strings are views of the
// line or of the document's string arena, and live until the next parse.
class OnDemandReader {
   public:
    // With `capture_schema`, every leaf of the record also goes into
    // schema_leaves in the order the DOM form lists them: those of a non-empty
    // args object first when `hints` is given and the fold wants args, then
    // the other top-level ones.
    OnDemandReader(FoldEvent& ev, dftracer::utils::dstd::StringIntern& intern,
                   dftracer::utils::dstd::InternCache* cache, bool needs_args,
                   dstd::StringView rest, dstd::StringArena& arena,
                   bool capture_schema = false, DecodeHints* hints = nullptr)
        : ev_(ev),
          out_(&ev),
          ids_{intern, cache},
          plain_{intern, nullptr},
          needs_args_(needs_args),
          end_(rest.data() + rest.size()),
          arena_(arena),
          schema_(capture_schema),
          walk_(capture_schema && needs_args && hints != nullptr),
          hints_(hints),
          scratch_(hints ? hints : &scratch_hints()) {}

    // Whether the walk found a phase, which makes the line an event.
    bool has_event() const { return has_event_; }

    // False on a read error. The first member of a top-level name is its
    // value, as in the DOM form.
    bool run(simdjson::ondemand::object& object) {
        FoldScalars s;
        bool has_ph = false;
        std::uint32_t fixed = 0;
        int members = 0;
        std::size_t top_pos = 0;
        NameBits top_bits;
        if (schema_) {
            scratch_->deferred.clear();
            scratch_->deferred_text.clear();
            scratch_->deferred_steps.clear();
            scratch_->deferred_names.clear();
            scratch_->deferred_begins.clear();
            leaf_keys().clear(plain_.intern, FlatKeyGuard::Keys::Leaves);
        }
        for (auto member : object) {
            simdjson::ondemand::field field;
            if (std::move(member).get(field)) return false;
            const auto key = json::detail::read_key(field, arena_);
            if (!key) return false;
            OnDemandValue v = field.value();
            ++members;
            bool leaf = schema_;
            bool counted = schema_;
            bool in_args = false;
            switch (key->size()) {
                case 2:
                    if (is_key(*key, "ph")) {
                        if (!first_member(fixed, TopPh)) continue;
                        if (!read_phase(v, s.phase)) return false;
                        has_ph = true;
                        leaf = counted = false;
                    } else if (is_key(*key, "ts")) {
                        if (!first_member(fixed, TopTs)) continue;
                        if (!read_axis(v, s.ts, s.loose, LooseAxis::Ts))
                            return false;
                        leaf = counted = false;
                    } else if (is_key(*key, "id")) {
                        if (!has_id_) --members;
                        has_id_ = true;
                        leaf = counted = false;
                    }
                    break;
                case 3:
                    if (is_key(*key, "pid")) {
                        if (!first_member(fixed, TopPid)) continue;
                        if (!read_axis(v, s.pid, s.loose, LooseAxis::Pid))
                            return false;
                        leaf = counted = false;
                    } else if (is_key(*key, "tid")) {
                        if (!first_member(fixed, TopTid)) continue;
                        if (!read_axis(v, s.tid, s.loose, LooseAxis::Tid))
                            return false;
                        leaf = counted = false;
                    } else if (is_key(*key, "cat")) {
                        if (!first_member(fixed, TopCat)) continue;
                        if (!read_string_field(v, s.cat)) return false;
                    } else if (is_key(*key, "dur")) {
                        if (!first_member(fixed, TopDur)) continue;
                        std::uint64_t dur;
                        const Field read = read_unsigned(v, dur);
                        if (read == Field::Error) return false;
                        if (read == Field::Used) {
                            s.dur = dur;
                            s.has_dur = true;
                        } else {
                            mark_loose(s.loose, LooseAxis::Dur);
                        }
                        leaf = counted = false;
                    }
                    break;
                case 4:
                    if (is_key(*key, "name")) {
                        if (!first_member(fixed, TopName)) continue;
                        if (!read_string_field(v, s.name)) return false;
                    } else if (is_key(*key, "args")) {
                        if (!first_member(fixed, TopArgs)) continue;
                        OnDemandType type;
                        if (v.type().get(type)) return false;
                        in_args = true;
                        if (type != OnDemandType::object) {
                            has_decoded_args_ = false;
                            break;
                        }
                        trace::internal::parse_walks::args_walk();
                        if (has_ph) intern_head(s);
                        if (schema_) {
                            // Ends the leaves of the member before it.
                            open_member(*key, top_bits);
                            args_deferred_at_ = scratch_->deferred.size();
                        }
                        if (!read_args(v)) return false;
                        leaf = false;
                    }
                    break;
                default:
                    break;
            }
            const std::size_t pos = counted ? top_pos++ : 0;
            if (!leaf) continue;
            open_member(*key, top_bits);
            if (!defer_top(*key, v, in_args, pos)) return false;
        }
        if (schema_) close_members(0, top_bits);
        if (!has_ph) {
            reset_fold_event(ev_);
            return true;
        }
        set_fold_scalars(ev_, s, ids_, head_);
        has_event_ = true;
        has_other_top_ = members > std::popcount(fixed);
        if (schema_) emit_deferred();
        return true;
    }

    // Captures each of `names` as the DOM form does. The names resolve
    // together in one walk of the root and one of args; a name the walk cannot
    // settle on its own is resolved alone, reading `event` from its start
    // again. False on a read error.
    DFTRACER_UTILS_NOINLINE bool capture_all(
        json::Value& event, dstd::Span<const dstd::String> names) {
        for (std::size_t from = 0; from < names.size(); from += BATCH) {
            const std::size_t count = std::min(BATCH, names.size() - from);
            if (std::none_of(names.data() + from, names.data() + from + count,
                             [&](const auto& name) { return can_add(name); }))
                continue;
            if (!capture_batch(event, names.data() + from, count, from))
                return false;
        }
        return true;
    }

   private:
    enum class Step : std::uint8_t { Found, Missing, Error };

    // Whether a capture of `name` can add to what run() read: decoded args
    // hold every arg but the hashes, so only a root member can.
    bool can_add(dstd::StringView name) const {
        if (!has_decoded_args_ || is_left_out_of_args(name)) return true;
        if (common::has_args_prefix(name)) return false;
        const dstd::StringView first = name.substr(0, name.find_first_of(".["));
        if (has_other_top_ || first.empty() ||
            name.find('\\') != dstd::StringView::npos)
            return true;
        if (first == "id") return has_id_;
        return first == "args" || (is_schema_field(first) && first != "type");
    }

    bool open(json::Value& event, OnDemandValue& root) {
        json::detail::ValueWalk walk;
        if (!json::detail::ValueAccess::begin_value(event, walk)) return false;
        root = walk.value;
        return true;
    }

    // The first member of `object` named `key`.
    Step find_key(simdjson::ondemand::object& object, dstd::StringView key,
                  OnDemandValue& out) {
        for (auto member : object) {
            simdjson::ondemand::field field;
            if (std::move(member).get(field)) return Step::Error;
            const auto name = json::detail::read_key(field, arena_);
            if (!name) return Step::Error;
            if (*name == key) {
                out = field.value();
                return Step::Found;
            }
        }
        return Step::Missing;
    }

    // The value at `path` below `start`, as JsonValue::at_column resolves
    // it. With `start_object`, the object cursor of `start` is kept there
    // when the first step opens it, and `opened` says so, so the caller can
    // search it again. A `rest` path is the tail after a first key: its
    // leading dot only ends that key.
    Step resolve(OnDemandValue start, dstd::CStringView path, std::size_t id,
                 OnDemandValue& out,
                 simdjson::ondemand::object* start_object = nullptr,
                 bool* opened = nullptr, bool rest = false) {
        if (path.empty()) {
            out = start;
            return Step::Found;
        }
        const bool plain = json::detail::plain_key(path.view());
        const json::detail::PathKey whole{0, path.size()};
        dstd::StringView joined = path.view();
        dstd::Span<const json::detail::PathKey> keys(&whole, 1);
        if (!plain) {
            const JoinedPath& j = joined_path(path.view(), rest, id);
            if (!j.ok) return Step::Missing;
            joined = j.joined;
            keys = j.keys;
        }
        auto name = [&](simdjson::ondemand::field& field) {
            return json::detail::read_key(field, arena_);
        };
        json::detail::OnDemandPathWalk walk(joined, keys, name,
                                            pending_scratch());
        switch (walk.descend(start, 0, out, start_object, opened)) {
            case json::detail::WalkStep::Found:
                return Step::Found;
            case json::detail::WalkStep::Missing:
                return Step::Missing;
            case json::detail::WalkStep::Error:
                break;
        }
        return Step::Error;
    }

    static constexpr std::size_t BATCH = 32;

    // A run of entries a capture added to the scratch event's args, and the
    // side they go to.
    struct Chunk {
        std::uint32_t args0 = 0, args1 = 0;
        std::uint32_t specials0 = 0, specials1 = 0;
        bool valid = false;
        FoldEvent::Side side = FoldEvent::Side::Root;
    };

    struct Slot {
        // Null for a name that can add nothing.
        const dstd::String* name = nullptr;
        dstd::CStringView path;
        std::size_t seg_size = 0;
        dstd::CStringView path_after_segment() const {
            return dstd::CStringView::unchecked(path.view().substr(seg_size));
        }
        // The args fallback applies to the name.
        bool is_eligible = false;
        // Resolved by the merged walks; else alone.
        bool merged = false;
        bool root_done = false;
        bool root_found = false;
        bool args_done = false;
        bool root_flat = false;
        bool args_flat = false;
        bool in_args = false;
        Chunk root;
        Chunk args;
        Chunk whole;
    };

    static FoldEvent& capture_scratch() {
        static thread_local FoldEvent scratch;
        return scratch;
    }

    // The capture of `found` under `key`, appended to the args of the sink.
    bool emit_found(OnDemandValue& found, dstd::StringView key) {
        const std::uint32_t key_id = ids_.get_or_insert(key);
        OnDemandType type;
        if (found.type().get(type) || type == OnDemandType::unknown)
            return false;
        if (type == OnDemandType::object || type == OnDemandType::array) {
            const std::size_t from = out_->specials.size();
            path_.assign(key);
            if (!flatten<Walk::Plain>(found, type)) return false;
            // An empty container has its special already.
            if (out_->specials.size() != from + 1 ||
                out_->specials[from].key != key_id)
                out_->specials.push_back(
                    {key_id, type == OnDemandType::array
                                 ? FoldEvent::Special::JsonArray
                                 : FoldEvent::Special::JsonObject});
            return true;
        }
        Leaf leaf;
        if (!read_leaf(found, type, arena_, leaf)) return false;
        append_leaf_arg(out_->args, out_->specials, key_id, leaf, ids_);
        return true;
    }

    // emit_found into the scratch event, remembering where. `at_root` says
    // whether the event root holds `found`.
    bool emit_chunk(OnDemandValue& found, Slot& slot, Chunk& chunk,
                    bool at_root) {
        FoldEvent& scratch = capture_scratch();
        chunk.args0 = static_cast<std::uint32_t>(scratch.args.size());
        chunk.specials0 = static_cast<std::uint32_t>(scratch.specials.size());
        FoldEvent* const saved = out_;
        out_ = &scratch;
        chunk.side = capture_side(*slot.name, at_root);
        const bool ok = emit_found(
            found, capture_key(*slot.name, chunk.side, emit_scratch()));
        out_ = saved;
        chunk.args1 = static_cast<std::uint32_t>(scratch.args.size());
        chunk.specials1 = static_cast<std::uint32_t>(scratch.specials.size());
        chunk.valid = true;
        return ok;
    }

    // Where JsonValue::at_column and the args fallback put `name`, for a name
    // resolved alone, on the line read from its start. `at_root` says whether
    // the event root holds it.
    Step locate(json::Value& event, dstd::CStringView name, std::size_t id,
                bool is_eligible, OnDemandValue& found, bool& at_root) {
        OnDemandValue root;
        if (!open(event, root)) return Step::Error;
        simdjson::ondemand::object root_object;
        bool opened = false;
        Step step =
            resolve(root, name.c_str(), id, found, &root_object, &opened);
        at_root = step == Step::Found;
        if (step == Step::Missing && is_eligible) {
            OnDemandValue args;
            if (opened) {
                if (root_object.reset().error()) return Step::Error;
            } else if (!open(event, root) ||
                       root.get_object().get(root_object)) {
                return Step::Error;
            }
            step = find_key(root_object, "args", args);
            if (step == Step::Found)
                step = resolve(args, name.c_str(), id, found);
        }
        return step;
    }

    // Whether `key` is a longer dotted key that JsonValue::at would try for
    // the name of `slot`: its first keys joined by dots, a list step `[n]`
    // read as `.n`.
    static bool dotted_candidate(const Slot& slot, dstd::StringView key) {
        if (key.size() <= slot.seg_size) return false;
        const char* p = slot.path.c_str();
        std::size_t k = 0;
        while (*p && k < key.size()) {
            if (*p == '[') {
                if (key[k++] != '.') return false;
                ++p;
                while (*p >= '0' && *p <= '9' && k < key.size())
                    if (key[k++] != *p++) return false;
                if (*p == ']') ++p;
                continue;
            }
            if (key[k++] != *p++) return false;
        }
        return k == key.size() && (*p == '\0' || *p == '.' || *p == '[');
    }

    static bool is_seg(const Slot& slot, dstd::StringView key) {
        return key.size() == slot.seg_size &&
               std::memcmp(slot.path.c_str(), key.data(), key.size()) == 0;
    }

    // The key and value of an object member; false when either cannot be read.
    template <class Member>
    bool read_member(Member& member, dstd::StringView& key,
                     OnDemandValue& child) {
        simdjson::ondemand::field field;
        if (std::move(member).get(field)) return false;
        const auto read = json::detail::read_key(field, arena_);
        if (!read) return false;
        key = *read;
        child = field.value();
        return true;
    }

    // Reads the path of slot `i` after its first segment from `child` into
    // `chunk`.
    DFTRACER_UTILS_ALWAYS_INLINE Step take_slot(OnDemandValue& child,
                                                Slot& slot, std::size_t i,
                                                Chunk& chunk) {
        OnDemandValue found;
        const Step step = resolve(child, slot.path_after_segment(),
                                  first_id_ + i, found, nullptr, nullptr, true);
        // A longer dotted member may hold it.
        if (step == Step::Missing) slot.merged = false;
        if (step == Step::Found &&
            !emit_chunk(found, slot, chunk, &chunk == &slot.root))
            return Step::Error;
        return step;
    }

    // The members of args, for the slots that need it. A slot that cannot
    // settle here is left to resolve alone.
    bool walk_args(OnDemandValue& args, Slot* slots, std::size_t n) {
        OnDemandType type;
        if (args.type().get(type) || type == OnDemandType::unknown)
            return false;
        std::size_t open = 0;
        for (std::size_t i = 0; i < n; ++i) {
            Slot& slot = slots[i];
            if (!slot.merged || !slot.is_eligible ||
                (slot.root_done && slot.root_found))
                continue;
            if (type != OnDemandType::object) {
                slot.merged = false;
                continue;
            }
            slot.in_args = true;
            ++open;
        }
        if (open == 0) return true;
        simdjson::ondemand::object object;
        if (args.get_object().get(object)) return false;
        for (auto member : object) {
            dstd::StringView key;
            OnDemandValue child;
            if (!read_member(member, key, child)) return false;
            for (std::size_t i = 0; i < n; ++i) {
                Slot& slot = slots[i];
                if (!slot.in_args || slot.args_done) continue;
                if (is_seg(slot, key)) {
                    slot.args_done = true;
                    --open;
                    if (take_slot(child, slot, i, slot.args) == Step::Error)
                        return false;
                } else if (dotted_candidate(slot, key)) {
                    slot.args_flat = true;
                }
            }
            if (open == 0) break;
        }
        return true;
    }

    // Whether the root walk has nothing left to decide.
    static bool settled(const Slot* slots, std::size_t n, bool args_seen) {
        for (std::size_t i = 0; i < n; ++i) {
            const Slot& slot = slots[i];
            if (!slot.merged) continue;
            if (!slot.root_done) return false;
            if (!slot.root_found && slot.is_eligible && !args_seen)
                return false;
        }
        return true;
    }

    bool capture_batch(json::Value& event, const dstd::String* names,
                       std::size_t n, std::size_t first_id) {
        // The place of names[0] in the capture list, which keys the path joins.
        first_id_ = first_id;
        Slot slots[BATCH];
        FoldEvent& scratch = capture_scratch();
        scratch.args.clear();
        scratch.specials.clear();
        bool has_eligible = false;
        for (std::size_t i = 0; i < n; ++i) {
            if (!can_add(names[i])) continue;
            Slot& slot = slots[i];
            slot.name = &names[i];
            slot.path = names[i];
            slot.is_eligible =
                (is_nested_path(names[i]) || !is_schema_field(names[i])) &&
                !common::has_args_prefix(names[i]) &&
                (!has_decoded_args_ || is_left_out_of_args(names[i]));
            has_eligible = has_eligible || slot.is_eligible;
            const char* p = slot.path.c_str();
            while (*p && *p != '.' && *p != '[') ++p;
            slot.seg_size = static_cast<std::size_t>(p - slot.path.c_str());
            // The merged walks compare member names with the path bytes, so a
            // name with an escape is walked alone.
            slot.merged =
                slot.seg_size > 0 && names[i].find('\\') == dstd::String::npos;
        }
        std::size_t merged = 0;
        for (std::size_t i = 0; i < n; ++i) {
            Slot& slot = slots[i];
            if (!slot.merged) continue;
            // The args member is read by the args walk, and one value is read
            // once; a name with the same first segment as an earlier one
            // cannot share it either.
            bool is_taken = has_eligible && slot.seg_size == 4 &&
                            std::memcmp(slot.path.c_str(), "args", 4) == 0;
            for (std::size_t j = 0; j < i && !is_taken; ++j)
                is_taken = slots[j].merged &&
                           slots[j].seg_size == slot.seg_size &&
                           std::memcmp(slots[j].path.c_str(), slot.path.c_str(),
                                       slot.seg_size) == 0;
            slot.merged = !is_taken;
            merged += slot.merged ? 1 : 0;
        }
        if (merged > 0) {
            OnDemandValue root;
            simdjson::ondemand::object object;
            if (!open(event, root) || root.get_object().get(object))
                return false;
            FoldEvent* const saved = out_;
            bool args_seen = false;
            for (auto member : object) {
                dstd::StringView key;
                OnDemandValue child;
                if (!read_member(member, key, child)) return false;
                for (std::size_t i = 0; i < n; ++i) {
                    Slot& slot = slots[i];
                    if (!slot.merged || slot.root_done) continue;
                    if (is_seg(slot, key)) {
                        slot.root_done = true;
                        const Step step = take_slot(child, slot, i, slot.root);
                        if (step == Step::Error) return false;
                        slot.root_found = step == Step::Found;
                    } else if (dotted_candidate(slot, key)) {
                        slot.root_flat = true;
                    }
                }
                if (!args_seen && has_eligible && key.size() == 4 &&
                    std::memcmp(key.data(), "args", 4) == 0) {
                    args_seen = true;
                    if (!walk_args(child, slots, n)) return false;
                }
                if (settled(slots, n, args_seen)) break;
            }
            out_ = saved;
        }
        for (std::size_t i = 0; i < n; ++i) {
            Slot& slot = slots[i];
            if (slot.merged &&
                ((!slot.root_done && slot.root_flat) ||
                 (!slot.root_found && slot.args_flat && !slot.args_done)))
                slot.merged = false;
            if (slot.merged || !slot.name) continue;
            OnDemandValue found;
            bool at_root = false;
            const Step step = locate(event, *slot.name, first_id_ + i,
                                     slot.is_eligible, found, at_root);
            if (step == Step::Error) return false;
            if (step == Step::Found &&
                !emit_chunk(found, slot, slot.whole, at_root))
                return false;
        }
        for (std::size_t i = 0; i < n; ++i) {
            const Slot& slot = slots[i];
            const Chunk& chunk = !slot.merged      ? slot.whole
                                 : slot.root_found ? slot.root
                                                   : slot.args;
            if (!slot.name || !chunk.valid) continue;
            const std::uint32_t key_id = ids_.get_or_insert(
                capture_key(*slot.name, chunk.side, cand_scratch()));
            if (holds_flat_key(ev_, key_id, chunk.side)) continue;
            const HeldKeys held(ev_, chunk.side);
            auto& into = values_of(ev_, chunk.side);
            for (std::uint32_t k = chunk.args0; k < chunk.args1; ++k)
                if (!held.contains(scratch.args[k].first))
                    into.push_back(scratch.args[k]);
            for (std::uint32_t k = chunk.specials0; k < chunk.specials1; ++k) {
                if (held.contains(scratch.specials[k].key)) continue;
                ev_.specials.push_back(scratch.specials[k]);
                ev_.specials.back().side = chunk.side;
            }
        }
        return true;
    }

    // The decoded string at `v`; false on an invalid escape.
    bool read_text(OnDemandValue& v, dstd::StringView& out) {
        const auto text = json::detail::read_string(
            json::detail::trim_token(v.raw_json_token()), arena_);
        if (!text) return false;
        out = *text;
        return true;
    }

    // A string field reads a string value; another type leaves it unset.
    bool read_string_field(OnDemandValue& v, dstd::StringView& out) {
        OnDemandType type;
        if (v.type().get(type) || type == OnDemandType::unknown) return false;
        return type != OnDemandType::string || read_text(v, out);
    }

    bool read_phase(OnDemandValue& v, RecordPhase& out) {
        return read_phase_value(v, arena_, out);
    }

    // How a read of the args treats flattened keys that meet: not at all, by
    // noting the member names for a check (the top-level ones in the key slots
    // of the hints with `Slots`), or with the guard.
    enum class Walk : std::uint8_t { Plain, Scan, Slots, Guarded };

    // What the event holds before its args are read.
    struct ArgsMark {
        std::size_t args;
        std::size_t specials;
        std::size_t leaves;
        std::size_t deferred;
        std::size_t deferred_text;
        std::size_t deferred_steps;
        std::uint32_t fhash_id;
        std::uint32_t hhash_id;
        bool args_walked;
    };

    // fhash/hhash are group dimensions even for folds that want no other args,
    // so they are always harvested; the rest only when a fold asks.
    bool read_args(OnDemandValue& args) {
        simdjson::ondemand::object object;
        if (args.get_object().get(object)) return false;
        // Only the args a fold or a schema reads can hold two values of one
        // flattened key. A first walk with no guard notes whether they may;
        // only then are the args read again with the guard.
        if (!needs_args_ && !schema_)
            return read_arg_members<Walk::Plain>(object);
        const ArgsMark mark = mark_args();
        ClashScan scan{hints_ ? &hints_->walk_names : nullptr, &clash_names};
        clash_ = &scan.reuse();
        const bool ok = hints_ && needs_args_
                            ? read_arg_members<Walk::Slots>(object)
                            : read_arg_members<Walk::Scan>(object);
        clash_ = nullptr;
        if (!ok || !scan.found) return ok;
        return read_args_guarded(object, mark);
    }

    // Reads the args again with the guard, after taking out what the first
    // read added.
    DFTRACER_UTILS_NOINLINE bool read_args_guarded(
        simdjson::ondemand::object& object, const ArgsMark& mark) {
        trace::internal::parse_walks::guard_walk();
        back_to(mark);
        if (object.reset().error()) return false;
        keys_ = &flat_key_guard();
        keys_->clear(plain_.intern);
        const bool ok = read_arg_members<Walk::Guarded>(object);
        keys_->finish(*out_, walk_);
        if (!walk_)
            for (const auto& lost : keys_->lost())
                if (lost.leaf < scratch_->deferred.size())
                    scratch_->deferred[lost.leaf] = DecodeHints::DeferredLeaf{};
        keys_ = nullptr;
        return ok;
    }

    ArgsMark mark_args() const {
        return {ev_.args.size(),
                ev_.specials.size(),
                ev_.schema_leaves.size(),
                scratch_->deferred.size(),
                scratch_->deferred_text.size(),
                scratch_->deferred_steps.size(),
                ev_.fhash_id,
                ev_.hhash_id,
                args_walked_};
    }

    // Takes out what a read of the args added after `mark`.
    DFTRACER_UTILS_NOINLINE void back_to(const ArgsMark& mark) {
        ev_.args.resize(mark.args);
        ev_.specials.resize(mark.specials);
        ev_.schema_leaves.resize(mark.leaves);
        scratch_->deferred.resize(mark.deferred);
        scratch_->deferred_text.resize(mark.deferred_text);
        scratch_->deferred_steps.resize(mark.deferred_steps);
        ev_.fhash_id = mark.fhash_id;
        ev_.hhash_id = mark.hhash_id;
        args_walked_ = mark.args_walked;
    }

    // With `names`, notes the member name `key`, which holds a dot when
    // `dot`.
    DFTRACER_UTILS_ALWAYS_INLINE static void note_name(ClashScan* names,
                                                       dstd::StringView key,
                                                       bool dot,
                                                       NameBits& bits) {
        if (!names) return;
        names->push(key);
        bits.add(key);
        if (dot) bits.add_prefixes(key);
    }

    // Opens `member` as `field` and gives its name, noted in `names`; nothing
    // on a read error.
    template <class Member>
    DFTRACER_UTILS_ALWAYS_INLINE dstd::Optional<dstd::StringView> open_member(
        Member& member, simdjson::ondemand::field& field, ClashScan* names,
        NameBits& bits) {
        if (std::move(member).get(field)) return dstd::nullopt;
        bool dot = false;
        const auto key = names ? read_key_dot(field, arena_, dot)
                               : json::detail::read_key(field, arena_);
        if (key) note_name(names, *key, dot, bits);
        return key;
    }

    // With `names`, notes whether the names of the object from `start` may
    // meet, and drops them. The bits rule out most objects.
    DFTRACER_UTILS_ALWAYS_INLINE static void end_names(ClashScan* names,
                                                       std::size_t start,
                                                       const NameBits& bits) {
        if (!names) return;
        if (bits.meet() && !names->found)
            names->found =
                names_clash(names->data + start, names->used - start);
        names->used = start;
    }

    template <Walk W>
    bool read_arg_members(simdjson::ondemand::object& object) {
        bool any = false;
        std::size_t at = 0;
        FlatKeyGuard* const keys = W == Walk::Guarded ? keys_ : nullptr;
        // With hints, the key slots hold the names of the first walk, so a
        // record with the names of the last one checks nothing.
        DecodeHints* const slots = W == Walk::Slots ? hints_ : nullptr;
        ClashScan* const names = W == Walk::Scan ? clash_ : nullptr;
        const std::size_t start = names ? names->used : 0;
        SiblingNames* const siblings =
            W == Walk::Guarded ? &sibling_names() : nullptr;
        const SiblingScope scope(siblings);
        NameBits bits;
        bool lanes[2] = {false, false};
        for (auto member : object) {
            any = true;
            const std::size_t pos = at++;
            simdjson::ondemand::field field;
            const auto key = open_member(member, field, names, bits);
            if (!key) return false;
            if (scope.repeats(*key)) continue;
            OnDemandValue v = field.value();
            OnDemandType type;
            if (v.type().get(type)) return false;
            if (key->size() == 5 &&
                (is_key(*key, "fhash") || is_key(*key, "hhash"))) {
                // The first member of a name is its value; a later one keeps
                // its slot.
                bool& seen = lanes[(*key)[0] == 'h'];
                if (seen) {
                    if (slots && !walk_) key_seen(slots->arg_key_at, pos, *key);
                    continue;
                }
                seen = true;
                std::uint32_t id = dftracer::utils::dstd::StringIntern::NO_ID;
                if (type == OnDemandType::string) {
                    dstd::StringView text;
                    if (!read_text(v, text)) return false;
                    id = ids_.get_or_insert(text);
                }
                (is_key(*key, "fhash") ? ev_.fhash_id : ev_.hhash_id) = id;
                if (slots && !walk_) key_seen(slots->arg_key_at, pos, *key);
                if (walk_) {
                    std::uint8_t tag;
                    if (!value_tag(v, type, tag)) return false;
                    ev_.schema_leaves.emplace_back(
                        arg_leaf_id(*hints_, plain_.intern, key_id(pos, *key),
                                    *key),
                        tag);
                } else if (schema_ && !enumerate_arg(*key, v, type)) {
                    return false;
                }
            } else if (needs_args_) {
                const std::size_t mark = enter_guard(keys, *key, key->size());
                if (type == OnDemandType::object ||
                    type == OnDemandType::array) {
                    if (slots) key_seen(slots->arg_key_at, pos, *key);
                    path_.assign(*key);
                    if (!flatten < W == Walk::Slots ? Walk::Scan
                                                    : W > (v, type))
                        return false;
                } else {
                    const std::uint32_t id = key_id(pos, *key);
                    std::uint8_t tag;
                    const bool in = admit<W>(id);
                    if (!(in ? read_scalar(id, v, type, ids_, tag)
                             : value_tag(v, type, tag)))
                        return false;
                    if (in) note_leaf(id, *key, tag);
                }
                leave_guard(keys, mark);
            } else if (schema_ && !enumerate_arg(*key, v, type)) {
                return false;
            }
        }
        if (slots) {
            if (!clash_->found)
                clash_->found =
                    slot_args_clash(*slots, at, *clash_, object, arena_);
        } else {
            end_names(names, start, bits);
        }
        if (!schema_) return true;
        if (!any)
            defer_path("args", empty_tag(false), true);
        else if (walk_)
            args_walked_ = true;
        return true;
    }

    // The id of the args key at position `pos`, which the previous record's key
    // at the same position gives without a lookup when it is the same.
    std::uint32_t key_id(std::size_t pos, dstd::StringView key) {
        if (!hints_) return ids_.get_or_insert(key);
        return key_at(hints_->arg_key_at, pos, key, [&](dstd::StringView k) {
            return ids_.get_or_insert(k);
        });
    }

    // A leaf of an argument at `key`, the key of its flattened value: listed
    // at once when the args walk lists the leaves, else deferred as the DOM
    // form lists "args.<key>" among the top-level leaves.
    void note_leaf(std::uint32_t key_id, dstd::StringView key,
                   std::uint8_t tag) {
        if (!schema_ || out_ != &ev_) return;
        if (walk_) {
            if (keys_) keys_->note_leaf(ev_.schema_leaves.size());
            ev_.schema_leaves.emplace_back(
                arg_leaf_id(*hints_, plain_.intern, key_id, key), tag);
            return;
        }
        if (keys_) keys_->note_leaf(scratch_->deferred.size());
        enum_path_.assign("args.");
        enum_path_.append(key);
        defer_path(enum_path_, tag, true);
    }

    void defer_path(dstd::StringView path, std::uint8_t tag, bool in_args) {
        DecodeHints::DeferredLeaf leaf;
        leaf.offset = scratch_->deferred_text.size();
        leaf.size = path.size();
        leaf.tag = tag;
        leaf.composed = true;
        leaf.in_args = in_args;
        scratch_->deferred_text.append(path);
        defer(leaf);
    }

    // Defers `leaf`, walked as the path of the leaf walk now.
    void defer(DecodeHints::DeferredLeaf& leaf) {
        const auto steps = leaf_keys().entered_literal()
                               ? leaf_keys().steps()
                               : dstd::Span<const FlatKeyGuard::Step>();
        leaf.steps_at = scratch_->deferred_steps.size();
        leaf.steps = steps.size();
        scratch_->deferred_steps.insert(scratch_->deferred_steps.end(),
                                        steps.begin(), steps.end());
        scratch_->deferred.push_back(leaf);
    }

    // The leaves of the top-level value `v` at `key`, deferred.
    bool defer_top(dstd::StringView key, OnDemandValue& v, bool in_args,
                   std::size_t pos) {
        OnDemandType type;
        if (v.type().get(type)) return false;
        enum_path_.assign(key);
        const std::size_t mark = leaf_keys().enter(enum_path_, key.size());
        bool ok = true;
        if (type == OnDemandType::object || type == OnDemandType::array) {
            ok = enumerate(v, type, 0, in_args);
        } else {
            DecodeHints::DeferredLeaf leaf;
            ok = value_tag(v, type, leaf.tag);
            leaf.key = key;
            leaf.pos = pos;
            leaf.in_args = in_args;
            if (ok) defer(leaf);
        }
        leaf_keys().leave(mark);
        return ok;
    }

    // The leaves of the argument `key`, deferred as "args.<key>...".
    bool enumerate_arg(dstd::StringView key, OnDemandValue& v,
                       OnDemandType type) {
        enum_path_.assign("args.");
        enum_path_.append(key);
        const std::size_t mark = leaf_keys().enter(enum_path_, key.size());
        const bool ok = enumerate(v, type, 0, true);
        leaf_keys().leave(mark);
        return ok;
    }

    // Defers every leaf of `v` under enum_path_ as schema_leaf lists the
    // DOM element: a non-empty container by its members, anything else, an
    // empty container included, as a leaf of its own. A container below the
    // depth limit is a leaf.
    bool enumerate(OnDemandValue& v, OnDemandType type, std::size_t depth,
                   bool in_args) {
        if (type == OnDemandType::object || type == OnDemandType::array) {
            if (depth >= MAX_READ_DEPTH) {
                defer_path(enum_path_, container_tag(type), in_args);
                return true;
            }
            bool any = false;
            if (type == OnDemandType::object) {
                simdjson::ondemand::object object;
                if (v.get_object().get(object)) return false;
                const std::size_t start = scratch_->deferred_names.size();
                NameBits bits;
                for (auto member : object) {
                    any = true;
                    simdjson::ondemand::field field;
                    if (std::move(member).get(field)) return false;
                    const auto key = json::detail::read_key(field, arena_);
                    if (!key) return false;
                    open_member(*key, bits);
                    OnDemandValue child = field.value();
                    OnDemandType child_type;
                    if (child.type().get(child_type)) return false;
                    const std::size_t base = enum_path_.size();
                    enum_path_.push_back('.');
                    enum_path_.append(*key);
                    const std::size_t mark =
                        leaf_keys().enter(enum_path_, key->size());
                    if (!enumerate(child, child_type, depth + 1, in_args))
                        return false;
                    leaf_keys().leave(mark);
                    enum_path_.resize(base);
                }
                close_members(start, bits);
            } else {
                simdjson::ondemand::array array;
                if (v.get_array().get(array)) return false;
                std::size_t index = 0;
                for (auto element : array) {
                    any = true;
                    OnDemandValue child;
                    if (element.get(child)) return false;
                    OnDemandType child_type;
                    if (child.type().get(child_type)) return false;
                    const std::size_t base = enum_path_.size();
                    enum_path_.push_back('.');
                    dftracer::utils::trace::detail::append_index(enum_path_,
                                                                 index++);
                    if (!enumerate(child, child_type, depth + 1, in_args))
                        return false;
                    enum_path_.resize(base);
                }
            }
            if (any) return true;
            if (!enum_path_.empty())
                defer_path(enum_path_, empty_tag(type == OnDemandType::array),
                           in_args);
            return true;
        }
        std::uint8_t tag;
        if (!value_tag(v, type, tag)) return false;
        if (!enum_path_.empty()) defer_path(enum_path_, tag, in_args);
        return true;
    }

    // Notes that the member `key` defers its leaves from here on.
    DFTRACER_UTILS_ALWAYS_INLINE void open_member(dstd::StringView key,
                                                  NameBits& bits) {
        bits.add(key);
        scratch_->deferred_names.push_back(key);
        scratch_->deferred_begins.push_back(scratch_->deferred.size());
    }

    // Ends the object whose member names begin at `start`. The first member
    // of a name is its value, so each later one defers no leaf.
    DFTRACER_UTILS_ALWAYS_INLINE void close_members(std::size_t start,
                                                    const NameBits& bits) {
        auto& names = scratch_->deferred_names;
        if (bits.twice() &&
            names_repeat(names.data() + start, names.size() - start))
            drop_repeated_members(start);
        names.resize(start);
        scratch_->deferred_begins.resize(start);
    }

    DFTRACER_UTILS_NOINLINE void drop_repeated_members(std::size_t start) {
        const auto& names = scratch_->deferred_names;
        const auto& begins = scratch_->deferred_begins;
        dstd::HashSet<dstd::StringView> seen;
        for (std::size_t i = start; i < names.size(); ++i) {
            if (seen.insert(names[i]).second) continue;
            const std::size_t end = i + 1 < names.size()
                                        ? begins[i + 1]
                                        : scratch_->deferred.size();
            for (std::size_t k = begins[i]; k < end; ++k)
                scratch_->deferred[k] = DecodeHints::DeferredLeaf{};
        }
    }

    // Lists the deferred leaves, interning their paths after everything else
    // the event interned. The leaves under args are dropped when the args walk
    // listed them.
    void emit_deferred() {
        const bool args_listed = walk_ && args_walked_;
        // The leaves the args walk listed hold their keys too, so a top-level
        // `args.a` loses to the arg `a`.
        leaf_keys().clear(plain_.intern, FlatKeyGuard::Keys::Leaves);
        for (const auto& leaf : scratch_->deferred) {
            if (leaf.in_args && args_listed) continue;
            std::uint32_t id;
            if (leaf.resolved) {
                id = leaf.id;
            } else if (leaf.composed) {
                id = intern_leaf_path(
                    plain_.intern,
                    dstd::StringView(
                        scratch_->deferred_text.data() + leaf.offset,
                        leaf.size));
            } else if (leaf.key.empty()) {
                continue;
            } else if (hints_) {
                id = key_at(hints_->top_key_at, leaf.pos, leaf.key,
                            [&](dstd::StringView k) {
                                return top_leaf_id(*hints_, plain_.intern, k);
                            });
            } else {
                id = intern_leaf_path(plain_.intern, leaf.key);
            }
            // One leaf per flattened key, of the value a decode keeps.
            if (!leaf_keys().admit_at(
                    ev_, id,
                    dstd::Span<const FlatKeyGuard::Step>(
                        scratch_->deferred_steps.data() + leaf.steps_at,
                        leaf.steps)))
                continue;
            leaf_keys().note_leaf(ev_.schema_leaves.size());
            ev_.schema_leaves.emplace_back(id, leaf.tag);
        }
        leaf_keys().finish(ev_);
    }

    // Interns the cat and name of the event ahead of its args, as the DOM form
    // does, once the line is known to be an event.
    void intern_head(const FoldScalars& s) {
        if (head_.done) return;
        head_.done = true;
        head_.cat = s.cat;
        head_.name = s.name;
        if (!s.cat.empty()) ev_.cat_id = ids_.get_or_insert(s.cat);
        if (!s.name.empty()) ev_.name_id = ids_.get_or_insert(s.name);
    }

    // The members or elements of `container` under path_, one leaf each. An
    // empty array or object is a leaf of its own.
    template <Walk W>
    bool flatten(OnDemandValue& container, OnDemandType type) {
        bool any = false;
        if (type == OnDemandType::object) {
            simdjson::ondemand::object object;
            if (container.get_object().get(object)) return false;
            FlatKeyGuard* const keys = W == Walk::Guarded ? keys_ : nullptr;
            ClashScan* const names = W == Walk::Scan ? clash_ : nullptr;
            const std::size_t start = names ? names->used : 0;
            SiblingNames* const siblings = keys ? &sibling_names() : nullptr;
            const SiblingScope scope(siblings);
            NameBits bits;
            for (auto member : object) {
                any = true;
                simdjson::ondemand::field field;
                const auto key = open_member(member, field, names, bits);
                if (!key) return false;
                if (scope.repeats(*key)) continue;
                const std::size_t base = enter_key(path_, *key);
                const std::size_t mark = enter_guard(keys, path_, key->size());
                OnDemandValue v = field.value();
                if (!flatten_member<W>(v)) return false;
                leave_guard(keys, mark);
                path_.resize(base);
            }
            end_names(names, start, bits);
        } else {
            simdjson::ondemand::array array;
            if (container.get_array().get(array)) return false;
            std::size_t index = 0;
            for (auto element : array) {
                any = true;
                OnDemandValue v;
                if (element.get(v)) return false;
                const std::size_t base = enter_index(path_, index++);
                if (!flatten_member<W>(v)) return false;
                path_.resize(base);
            }
        }
        if (!any) {
            const std::uint32_t id = plain_.get_or_insert(path_);
            if (!admit<W>(id)) return true;
            out_->specials.push_back(
                {id, type == OnDemandType::object
                         ? FoldEvent::Special::EmptyObject
                         : FoldEvent::Special::EmptyArray});
            note_leaf(id, path_, empty_tag(type == OnDemandType::array));
        }
        return true;
    }

    template <Walk W>
    bool flatten_member(OnDemandValue& v) {
        OnDemandType type;
        if (v.type().get(type)) return false;
        if (type == OnDemandType::object || type == OnDemandType::array) {
            if (depth_ + 1 >= MAX_READ_DEPTH) return keep_raw<W>(v, type);
            ++depth_;
            const bool ok = flatten<W>(v, type);
            --depth_;
            return ok;
        }
        const std::uint32_t id = nested_id();
        std::uint8_t tag;
        const bool in = admit<W>(id);
        if (!(in ? read_scalar(id, v, type, plain_, tag)
                 : value_tag(v, type, tag)))
            return false;
        if (in) note_leaf(id, path_, tag);
        return true;
    }

    // The id of path_, the path of a leaf below an args member, which the
    // previous record's leaf at the same place gives without a lookup.
    std::uint32_t nested_id() {
        if (!hints_) return plain_.get_or_insert(path_);
        return key_at(
            hints_->nested_key_at, nested_at_++, path_,
            [&](dstd::StringView k) { return plain_.get_or_insert(k); });
    }

    // Whether the leaf at `id` goes into the event, as the DOM form keeps one
    // value per flattened key of the args it decodes.
    template <Walk W>
    bool admit(std::uint32_t id) {
        return W != Walk::Guarded || admit_guarded(id);
    }

    DFTRACER_UTILS_NOINLINE bool admit_guarded(std::uint32_t id) {
        return keys_->admit(*out_, id);
    }

    // A container below the depth limit stays under its path as its JSON text.
    template <Walk W>
    bool keep_raw(OnDemandValue& v, OnDemandType type) {
        const std::uint32_t id = plain_.get_or_insert(path_);
        const char* const token = v.raw_json_token().data();
        if (!admit<W>(id)) return true;
        out_->args.emplace_back(
            id,
            plain_.get_or_insert(json::detail::value_extent(dstd::StringView(
                token, static_cast<std::size_t>(end_ - token)))));
        note_leaf(id, path_, container_tag(type));
        return true;
    }

    // Appends the number `v` under `key_id`; false when it is not a number.
    // `tag` is the PathType the DOM gives the number.
    bool read_number_arg(std::uint32_t key_id, OnDemandValue& v, Ids& ids,
                         std::uint8_t& tag) {
        using dftracer::utils::trace::index::store::PathType;
        // A failed get_uint64 leaves the value unread for the general path.
        std::uint64_t plain;
        if (!v.get_uint64().get(plain)) {
            tag = static_cast<std::uint8_t>(PathType::Int);
            if (plain <= static_cast<std::uint64_t>(
                             std::numeric_limits<std::int64_t>::max())) {
                out_->args.emplace_back(key_id,
                                        static_cast<std::int64_t>(plain));
            } else {
                tag = static_cast<std::uint8_t>(PathType::Uint);
                append_uint_arg(out_->args, key_id, plain);
            }
            return true;
        }
        simdjson::ondemand::number n;
        const simdjson::error_code code = v.get_number().get(n);
        if (code == simdjson::BIGINT_ERROR ||
            (code == simdjson::NUMBER_ERROR && refused_big_integer(v))) {
            // Wider than 64 bits: kept exact as its digits.
            tag = static_cast<std::uint8_t>(PathType::NullValue);
            const char* const token = v.raw_json_token().data();
            out_->args.emplace_back(
                key_id,
                ids.get_or_insert(json::detail::value_extent(dstd::StringView(
                    token, static_cast<std::size_t>(end_ - token)))));
            return true;
        }
        if (code == simdjson::NUMBER_ERROR) {
            const auto refused = refused_real(v);
            if (!refused) return false;
            tag = static_cast<std::uint8_t>(PathType::Double);
            out_->args.emplace_back(key_id, *refused);
            return true;
        }
        if (code) return false;
        if (n.is_double()) {
            tag = static_cast<std::uint8_t>(PathType::Double);
            out_->args.emplace_back(key_id, n.get_double());
        } else if (n.is_int64()) {
            tag = static_cast<std::uint8_t>(PathType::Int);
            out_->args.emplace_back(key_id, n.get_int64());
        } else {
            tag = static_cast<std::uint8_t>(PathType::Uint);
            append_uint_arg(out_->args, key_id, n.get_uint64());
        }
        return true;
    }

    // Appends the scalar `v` under `key_id` as append_scalar_arg does; false
    // on a read error or a text that is no JSON value. `tag` is the PathType
    // of the leaf.
    bool read_scalar(std::uint32_t key_id, OnDemandValue& v, OnDemandType type,
                     Ids& ids, std::uint8_t& tag) {
        using dftracer::utils::trace::index::store::PathType;
        switch (type) {
            case OnDemandType::string: {
                dstd::StringView text;
                if (!read_text(v, text)) return false;
                tag = static_cast<std::uint8_t>(PathType::String);
                out_->args.emplace_back(key_id, ids.get_or_insert(text));
                return true;
            }
            case OnDemandType::number:
                return read_number_arg(key_id, v, ids, tag);
            case OnDemandType::boolean: {
                bool b;
                if (v.get_bool().get(b)) return false;
                tag = static_cast<std::uint8_t>(PathType::Bool);
                append_bool_arg(out_->args, out_->specials, key_id, b,
                                FoldEvent::Side::Args);
                return true;
            }
            case OnDemandType::null: {
                bool is_null;
                if (v.is_null().get(is_null) || !is_null) return false;
                tag = static_cast<std::uint8_t>(PathType::NullValue);
                out_->specials.push_back(
                    {key_id, FoldEvent::Special::NullValue});
                return true;
            }
            default:
                return false;
        }
    }

    FoldEvent& ev_;
    // Where the argument readers append: ev_, or the scratch event of a
    // capture.
    FoldEvent* out_;
    Ids ids_;
    Ids plain_;
    bool needs_args_;
    // Whether the event holds its args, if any, decoded.
    bool has_decoded_args_ = needs_args_;
    bool has_event_ = false;
    // What the event root holds beside the fixed fields.
    bool has_id_ = false;
    bool has_other_top_ = false;
    const char* end_;
    dstd::StringArena& arena_;
    dstd::String path_;
    std::size_t depth_ = 0;
    // Set while the args of the event are read, not for a capture: the guard,
    // or for a first read with no guard, the names it notes.
    FlatKeyGuard* keys_ = nullptr;
    ClashScan* clash_ = nullptr;
    // The place of the next leaf below an args member in the walk.
    std::size_t nested_at_ = 0;
    FlatKeyGuard* leaf_keys_ = nullptr;
    FlatKeyGuard& leaf_keys() {
        if (!leaf_keys_) leaf_keys_ = &flat_leaf_guard();
        return *leaf_keys_;
    }
    bool schema_;
    // The leaves of a non-empty args object go straight into schema_leaves.
    bool walk_;
    bool args_walked_ = false;
    std::size_t args_deferred_at_ = 0;
    DecodeHints* hints_;
    DecodeHints* scratch_;
    InternedHead head_;
    std::size_t first_id_ = 0;
    dstd::String enum_path_;
    // Decoded keys of escaped column names. A reader lives for one record, so
    // the buffers live on the thread.
    static dstd::String* key_scratches() {
        static thread_local dstd::String scratches[3];
        return scratches;
    }
    static dstd::String& key_scratch() { return key_scratches()[0]; }
    static dstd::String& cand_scratch() { return key_scratches()[1]; }
    static dstd::String& emit_scratch() { return key_scratches()[2]; }
    // A capture path joined once: the same paths come every record.
    struct JoinedPath {
        dstd::String path;
        bool ok = false;
        dstd::String joined;
        dstd::Vector<json::detail::PathKey> keys;
    };
    // The join of `path`, capture name `id` whole or its `rest`, from the
    // thread's cache, which holds one entry per name and form, so it grows to
    // the longest name list and never evicts. The reference holds until the
    // next call.
    static const JoinedPath& joined_path(dstd::StringView path, bool rest,
                                         std::size_t id) {
        static thread_local dstd::Vector<JoinedPath> paths;
        const std::size_t at = id * 2 + (rest ? 1 : 0);
        if (at >= paths.size()) paths.resize(at + 1);
        JoinedPath& j = paths[at];
        if (j.path == path) return j;
        j.path.assign(path);
        j.ok = json::detail::join_path(path, true, rest, j.joined, j.keys,
                                       key_scratch());
        return j;
    }
    // The members a path walk tries after the shorter names.
    static dstd::Vector<json::detail::PendingMember>& pending_scratch() {
        static thread_local dstd::Vector<json::detail::PendingMember> pending;
        return pending;
    }
};

}  // namespace

namespace {

enum class DftracerRead : std::uint8_t { Event, NotEvent, Broken };

DftracerRead read_dftracer(FoldEvent& ev, json::Value& event,
                           dftracer::utils::dstd::StringIntern& intern,
                           bool needs_args,
                           dftracer::utils::dstd::InternCache* cache,
                           const dstd::Vector<dstd::String>* captures,
                           bool capture_schema, DecodeHints* hints) {
    reset_fold_event(ev);
    json::detail::ObjectWalk walk;
    if (!json::detail::ValueAccess::begin_object(event, walk))
        return DftracerRead::NotEvent;
    trace::internal::parse_walks::record_walk();
    OnDemandReader reader(ev, intern, cache, needs_args, walk.rest,
                          *walk.strings, capture_schema, hints);
    bool ok = reader.run(walk.object);
    if (ok && reader.has_event() && captures && !captures->empty())
        ok = reader.capture_all(event, *captures);
    if (!ok || !json::detail::ValueAccess::end_object(event)) {
        json::detail::ValueAccess::mark_broken(event);
        reset_fold_event(ev);
        return DftracerRead::Broken;
    }
    return reader.has_event() ? DftracerRead::Event : DftracerRead::NotEvent;
}

}  // namespace

void extract_fold_event_into(FoldEvent& ev, json::Value& event,
                             dftracer::utils::dstd::StringIntern& intern,
                             bool needs_args,
                             dftracer::utils::dstd::InternCache* cache,
                             const dstd::Vector<dstd::String>* nested_captures,
                             bool capture_schema, DecodeHints* hints) {
    read_dftracer(ev, event, intern, needs_args, cache, nested_captures,
                  capture_schema, hints);
}

bool append_dftracer_record(FoldEventBuffer& batch, json::Value& record,
                            dftracer::utils::dstd::StringIntern& intern,
                            bool needs_args, bool capture_schema,
                            DecodeHints& hints,
                            dftracer::utils::dstd::InternCache* cache,
                            const dstd::Vector<dstd::String>* extra_fields) {
    FoldEvent& ev = batch.append();
    if (read_dftracer(ev, record, intern, needs_args, cache, extra_fields,
                      capture_schema, &hints) == DftracerRead::Event)
        return true;
    batch.discard_last();
    return false;
}

namespace {

// What a declared field's value set on the event besides its arg.
enum class RoleEffect : std::uint8_t { Ts, Dur, Pid, Tid, Name, Unconverted };

struct RoleEffectAt {
    std::uint32_t id;
    RoleEffect what;
};

dstd::Vector<RoleEffectAt>& role_effects() {
    static thread_local dstd::Vector<RoleEffectAt> effects;
    return effects;
}

// The leaves of `v` under exact path `path`: scalars into ev.args and, with
// `schema`, every leaf, null included, into ev.schema_leaves. With `paths`
// (sorted), only those leaves, descending only toward them and stopping once
// `left` of them remain to find.
// Filters that pass every path.
constexpr DecodeHints::PathFilters PASS_ALL_PATHS{
    .sizes = ~std::uint64_t{0},
    .leads = {~std::uint64_t{0}, ~std::uint64_t{0}, ~std::uint64_t{0},
              ~std::uint64_t{0}},
    .segment_leads = {~std::uint64_t{0}, ~std::uint64_t{0}, ~std::uint64_t{0},
                      ~std::uint64_t{0}},
    .root_lead_count = 3};

struct LeafDecode {
    dftracer::utils::dstd::StringIntern& intern;
    FoldEvent& ev;
    bool schema;
    const dstd::Vector<dstd::String>* paths;
    std::size_t left;
    const dftracer::utils::trace::index::RecordSchema* record_schema;
    // With `paths`, the declared field at each path (null when undeclared).
    const dstd::Vector<const dftracer::utils::trace::index::FieldSpec*>*
        path_fields;
    // Whether a json field can be decoded, so objects and arrays are checked.
    bool json;
    std::size_t max_children;
    DecodeHints* hints;
    bool skip_never;
    // Interns the paths and string values of a record read on demand.
    dftracer::utils::dstd::InternCache* cache;
    // Which of `paths` this record has reached; a dotted key and a list item
    // can share one, so each counts once off `left`.
    dstd::Vector<std::uint8_t>* reached;
    // The guard, or null for a walk with no guard, which notes in `clash` an
    // object whose members' flattened keys may meet and counts in `literals`
    // the dotted member names of the path walked now. `literal_reached` is
    // whether it reached one of `paths` through a dotted name.
    FlatKeyGuard* keys = nullptr;
    dstd::Vector<RoleEffectAt>* effects = nullptr;
    ClashScan* clash = nullptr;
    std::size_t literals = 0;
    bool literal_reached = false;
    // Whether no member after the walk's end can reach a path it reached
    // through a dotted name, so the walk ends there.
    bool rest_clear = false;
    // The values the walk with no guard kept or walked into.
    std::size_t reads = 0;
    // The place of the next leaf of the walk in the path slots of `hints`.
    std::size_t leaf_at = 0;
    // Filters of `paths`, so most paths a record holds and no projection
    // lists need no search.
    const DecodeHints::PathFilters* filters = &PASS_ALL_PATHS;

    dstd::Optional<std::size_t> listed(dstd::StringView path) const;
    // Whether one of the projected paths extends the argument at a dot.
    bool below(dstd::StringView path) const;

    Ids ids() const { return Ids{intern, cache}; }

    // The id of `path`, the path of the leaf the walk reaches now, which the
    // previous record's leaf at the same place gives without a lookup.
    template <class Resolve>
    std::uint32_t path_id(dstd::StringView path, Resolve&& resolve) {
        if (!hints) return resolve(path);
        return key_at(hints->path_key_at, leaf_at++, path, resolve);
    }

    // Whether the value at `id` is kept: one per flattened key. A value that
    // loses takes back the roles it set.
    bool admit(std::uint32_t id) { return !keys || admit_guarded(id); }

    // admit() with the guard, out of line so the walk with no guard stays
    // small.
    DFTRACER_UTILS_NOINLINE bool admit_guarded(std::uint32_t id) {
        const std::size_t lost = keys->lost().size();
        const bool in = keys->admit(ev, id);
        if (keys->lost().size() != lost && !effects->empty())
            take_back(keys->lost().subspan(lost));
        return in;
    }

    // The schema leaf of the value admit() let in last.
    void leaf(std::uint32_t id, std::uint8_t tag) {
        if (!schema) return;
        if (keys) keys->note_leaf(ev.schema_leaves.size());
        ev.schema_leaves.emplace_back(id, tag);
    }

    // leaf() for the DOM value `v`, whose tag is found only with a schema.
    void leaf(std::uint32_t id, simdjson::dom::element v) {
        if (schema) leaf(id, leaf_type_tag(v));
    }

    // What bind_leaf set from the value at `id`.
    void note_effect(std::uint32_t id, RoleEffect what) {
        if (keys) effects->push_back({id, what});
    }

    // The value at `id` that admit() let in last left nothing in `args`.
    void hold_empty(std::uint32_t id) {
        if (keys) keys->hold_empty(id);
    }

    void take_back(dstd::Span<const FlatKeyGuard::Lost> lost) {
        for (const auto& l : lost)
            for (auto& e : *effects) {
                if (e.id != l.id) continue;
                switch (e.what) {
                    case RoleEffect::Ts:
                        ev.ts = 0;
                        break;
                    case RoleEffect::Dur:
                        ev.dur = 0;
                        ev.has_dur = false;
                        break;
                    case RoleEffect::Pid:
                        ev.pid = 0;
                        break;
                    case RoleEffect::Tid:
                        ev.tid = 0;
                        break;
                    case RoleEffect::Name:
                        ev.name_id = dftracer::utils::dstd::StringIntern::NO_ID;
                        break;
                    case RoleEffect::Unconverted:
                        --ev.unconverted;
                        break;
                }
                e.id = dftracer::utils::dstd::StringIntern::NO_ID;
            }
    }

    // A path reached through a dotted member name does not end a walk with
    // the guard: a nested value later in the record beats it. A walk with no
    // guard ends there, then checks every name of the objects it leaves, as
    // a later value reaches the path only through a name that clashes.
    void reach(std::size_t pos) {
        if (keys) {
            if (keys->literal()) return;
        } else if (literals > 0) {
            literal_reached = true;
        }
        if ((*reached)[pos]) return;
        (*reached)[pos] = 1;
        --left;
    }

    // The declared field at `path`, found at `pos` in `paths` when set, or
    // remembered by the leaf's path id in `hints`.
    const dftracer::utils::trace::index::FieldSpec* field(
        dstd::StringView path, std::size_t pos,
        std::uint32_t id = dftracer::utils::dstd::StringIntern::NO_ID) const {
        if (path_fields) return (*path_fields)[pos];
        if (!record_schema) return nullptr;
        if (!hints || id >= DecodeHints::FIELD_CACHE_IDS)
            return record_schema->field_at(path);
        if (hints->schema != record_schema) {
            hints->schema = record_schema;
            hints->fields.clear();
            hints->known.clear();
        }
        if (id >= hints->fields.size()) {
            hints->fields.resize(id + 1, nullptr);
            hints->known.resize(id + 1, 0);
        }
        if (!hints->known[id]) {
            hints->fields[id] = record_schema->field_at(path);
            hints->known[id] = 1;
        }
        return hints->fields[id];
    }

    // Whether `path` is a never_index path whose value is not decoded.
    bool never_indexed(dstd::StringView path) const {
        return skip_never && schema && record_schema &&
               std::binary_search(record_schema->never_index.begin(),
                                  record_schema->never_index.end(), path,
                                  [](const auto& a, const auto& b) {
                                      return dstd::StringView(a) <
                                             dstd::StringView(b);
                                  });
    }

    // The declared json field at `path`, counted off `left`; null when
    // `path` is not one.
    const dftracer::utils::trace::index::FieldSpec* json_field(
        dstd::StringView path);
};

// The position of `path` in the sorted `paths`, or nullopt.
dstd::Optional<std::size_t> position(dstd::Span<const dstd::String> paths,
                                     dstd::StringView path) {
    const auto it = std::lower_bound(paths.begin(), paths.end(), path);
    if (it == paths.end() || *it != path) return dstd::nullopt;
    return static_cast<std::size_t>(it - paths.begin());
}

const dftracer::utils::trace::index::FieldSpec* LeafDecode::json_field(
    dstd::StringView path) {
    std::size_t pos = 0;
    if (paths) {
        const auto at = listed(path);
        if (!at) return nullptr;
        pos = *at;
    }
    const auto* f = field(path, pos);
    if (!f || f->type != dftracer::utils::trace::index::FieldType::Json)
        return nullptr;
    if (paths) reach(pos);
    return f;
}

Leaf leaf_of(simdjson::dom::element v) {
    using T = simdjson::dom::element_type;
    Leaf leaf;
    switch (v.type()) {
        case T::STRING:
            leaf.kind = Leaf::Kind::String;
            leaf.text = v.get_string().value_unsafe();
            break;
        case T::INT64:
            leaf.kind = Leaf::Kind::Int;
            leaf.i = v.get_int64().value_unsafe();
            break;
        case T::UINT64:
            leaf.kind = Leaf::Kind::Uint;
            leaf.u = v.get_uint64().value_unsafe();
            break;
        case T::DOUBLE:
            leaf.kind = Leaf::Kind::Double;
            leaf.d = v.get_double().value_unsafe();
            break;
        case T::BOOL:
            leaf.kind = Leaf::Kind::Bool;
            leaf.i = v.get_bool().value_unsafe();
            break;
        case T::BIGINT:
            leaf.kind = Leaf::Kind::Big;
            leaf.text = v.get_bigint().value_unsafe();
            break;
        default:
            break;
    }
    return leaf;
}

// The canonical JSON text of the scalar `leaf`, as append_canonical_json
// writes it.
void append_leaf_canonical(dstd::String& out, const Leaf& leaf) {
    char buf[32];
    switch (leaf.kind) {
        case Leaf::Kind::String:
            out += '"';
            dftracer::utils::json::append_json_escaped(out, leaf.text);
            out += '"';
            break;
        case Leaf::Kind::Big:
            out += leaf.text;
            break;
        case Leaf::Kind::Int:
            if (char* end = dstd::to_chars_i64(buf, buf + sizeof(buf), leaf.i))
                out.append(buf, end);
            break;
        case Leaf::Kind::Uint:
            if (char* end = dstd::to_chars_u64(buf, buf + sizeof(buf), leaf.u))
                out.append(buf, end);
            break;
        case Leaf::Kind::Double:
            if (!leaf.text.empty())
                out += leaf.text;
            else if (char* end =
                         dstd::to_chars_double(buf, buf + sizeof(buf), leaf.d))
                out.append(buf, end);
            break;
        case Leaf::Kind::Bool:
            out += leaf.i ? "true" : "false";
            break;
        case Leaf::Kind::Null:
            out += "null";
            break;
    }
}

// A declared field's value as its type: integers stay integers, whole doubles
// and integer text become integers, numbers and number text become doubles
// for a float field, and any scalar becomes its JSON text for a string field.
// A value that does not convert is left out, so the column keeps its declared
// type and the value reads as null. Role fields also set the event's time and
// duration in microseconds, its pid (entity), tid (lane) and name; a time may
// also be ISO-8601 text.
void bind_leaf(const dftracer::utils::trace::index::FieldSpec& f,
               std::uint32_t id, const Leaf& v, LeafDecode& d) {
    using K = Leaf::Kind;
    Ids ids = d.ids();
    const bool numeric =
        v.kind == K::Int || v.kind == K::Uint || v.kind == K::Double;
    dstd::Optional<double> num;
    if (numeric)
        num = v.kind == K::Int    ? static_cast<double>(v.i)
              : v.kind == K::Uint ? static_cast<double>(v.u)
                                  : v.d;
    dstd::Optional<duql::Number> text_num;
    if (v.kind == K::String && (f.type == trace::index::FieldType::Int ||
                                f.type == trace::index::FieldType::Float ||
                                f.role == trace::index::Role::Time ||
                                f.role == trace::index::Role::Duration))
        text_num = duql::parse_number(v.text);
    auto keep = [&] { append_leaf_arg(d.ev.args, d.ev.specials, id, v, ids); };
    // A null in the record is null in every type.
    auto unconverted = [&] {
        if (v.kind == K::Null) return;
        d.hold_empty(id);
        ++d.ev.unconverted;
        d.note_effect(id, RoleEffect::Unconverted);
    };
    // False when `n` is not a whole number.
    auto as_int = [&](const duql::Number& n) {
        if (const auto* i = std::get_if<std::int64_t>(&n))
            d.ev.args.emplace_back(id, *i);
        else if (const auto* u = std::get_if<std::uint64_t>(&n))
            d.ev.args.emplace_back(id, *u);
        else if (auto whole = trace::index::whole_int64(std::get<double>(n)))
            d.ev.args.emplace_back(id, *whole);
        else
            return false;
        return true;
    };
    // An ISO-8601 time is its microseconds once decoded.
    if (f.role == trace::index::Role::Time &&
        f.type == trace::index::FieldType::String && v.kind == K::String) {
        if (const auto us = trace::index::iso8601_micros(v.text)) {
            d.ev.args.emplace_back(id, *us);
            if (*us >= 0) {
                d.ev.ts = static_cast<std::uint64_t>(*us);
                d.note_effect(id, RoleEffect::Ts);
            }
        } else {
            d.hold_empty(id);
        }
        return;
    }
    switch (f.type) {
        case trace::index::FieldType::String:
            if (v.kind == K::String || v.kind == K::Null) {
                keep();
            } else {
                dstd::String text;
                append_leaf_canonical(text, v);
                d.ev.args.emplace_back(id, ids.get_or_insert(text));
            }
            break;
        case trace::index::FieldType::Bool:
            if (v.kind != K::Bool) return unconverted();
            keep();
            break;
        case trace::index::FieldType::Float:
            if (numeric) {
                d.ev.args.emplace_back(id, *num);
            } else if (text_num) {
                num = std::visit([](auto x) { return static_cast<double>(x); },
                                 *text_num);
                d.ev.args.emplace_back(id, *num);
            } else {
                return unconverted();
            }
            break;
        case trace::index::FieldType::Json: {
            dstd::String text;
            append_leaf_canonical(text, v);
            d.ev.args.emplace_back(id, ids.get_or_insert(text));
            return;
        }
        case trace::index::FieldType::Int:
            if (v.kind == K::Int || v.kind == K::Uint) {
                keep();
            } else if (const auto n = v.kind == K::Double
                                          ? dstd::Optional<duql::Number>(*num)
                                          : text_num;
                       n && as_int(*n)) {
                num = std::visit([](auto x) { return static_cast<double>(x); },
                                 *n);
            } else {
                return unconverted();
            }
            break;
    }
    if (!num && text_num)
        num = std::visit([](auto x) { return static_cast<double>(x); },
                         *text_num);
    dstd::Optional<double> micros;
    if (num)
        micros = trace::index::micros_per(
                     f.unit.value_or(trace::index::TimeUnit::Us)) *
                 *num;
    switch (f.role) {
        case trace::index::Role::None:
            break;
        case trace::index::Role::Time:
            if (micros && *micros >= 0) {
                d.ev.ts = static_cast<std::uint64_t>(std::llround(*micros));
                d.note_effect(id, RoleEffect::Ts);
            }
            break;
        case trace::index::Role::Duration:
            if (micros && *micros >= 0) {
                d.ev.dur = static_cast<std::uint64_t>(std::llround(*micros));
                d.ev.has_dur = true;
                d.note_effect(id, RoleEffect::Dur);
            }
            break;
        case trace::index::Role::Entity:
        case trace::index::Role::Lane: {
            if (d.ev.args.empty() || d.ev.args.back().first != id) break;
            const auto& value = d.ev.args.back().second;
            std::uint64_t lane = 0;
            if (const auto* i = std::get_if<std::int64_t>(&value))
                lane = static_cast<std::uint64_t>(*i);
            else if (const auto* u = std::get_if<std::uint64_t>(&value))
                lane = *u;
            else if (const auto* sid = std::get_if<std::uint32_t>(&value))
                lane = static_cast<std::uint64_t>(
                    trace::index::entity_id(d.intern.resolve(*sid)));
            const bool entity = f.role == trace::index::Role::Entity;
            (entity ? d.ev.pid : d.ev.tid) = lane;
            d.note_effect(id, entity ? RoleEffect::Pid : RoleEffect::Tid);
            break;
        }
        case trace::index::Role::Name:
            if (!d.ev.args.empty() && d.ev.args.back().first == id)
                if (const auto* sid =
                        std::get_if<std::uint32_t>(&d.ev.args.back().second)) {
                    d.ev.name_id = *sid;
                    d.note_effect(id, RoleEffect::Name);
                }
            break;
    }
}

bool wanted_below(dstd::Span<const dstd::String> paths, dstd::StringView path) {
    auto it = std::lower_bound(paths.begin(), paths.end(), path);
    for (; it != paths.end() && it->starts_with(path); ++it)
        if (it->size() > path.size() && (*it)[path.size()] == '.') return true;
    return false;
}

dstd::Optional<std::size_t> LeafDecode::listed(dstd::StringView path) const {
    if ((filters->sizes & lead_size_bit(lead_byte(path), path.size())) == 0)
        return dstd::nullopt;
    return position(*paths, path);
}

bool LeafDecode::below(dstd::StringView path) const {
    const unsigned char c = lead_byte(path);
    if ((filters->leads[c >> 6] >> (c & 63u) & 1u) == 0) return false;
    return wanted_below(*paths, path);
}

// What capture_json did: the path is no json field, a repeated key kept the
// value out, or the text is in the record.
enum class Captured : std::uint8_t { No, Refused, Held };

// A declared json field at an object or array: its canonical text, keyed by
// the field's path; the leaves below are decoded as well.
Captured capture_json(dstd::StringView path, simdjson::dom::element v,
                      LeafDecode& d) {
    if (!d.json_field(path)) return Captured::No;
    const std::uint32_t id = d.intern.get_or_insert(path);
    if (!d.admit(id)) return Captured::Refused;
    dstd::String text;
    dftracer::utils::json::append_canonical_json(text, v);
    d.ev.args.emplace_back(id, d.intern.get_or_insert(text));
    d.ev.specials.push_back({id, v.is_array()
                                     ? FoldEvent::Special::JsonArray
                                     : FoldEvent::Special::JsonObject});
    return Captured::Held;
}

// An array or object past max_children: one leaf of its canonical text, which
// a declared json field holds already.
void collapse(dstd::StringView path, simdjson::dom::element v, LeafDecode& d,
              Captured captured) {
    if (captured == Captured::Refused) return;
    const std::uint32_t id = d.intern.get_or_insert(path);
    if (captured == Captured::Held) return d.leaf(id, v);
    if (!d.admit(id)) return;
    d.leaf(id, v);
    dstd::String text;
    dftracer::utils::json::append_canonical_json(text, v);
    d.ev.args.emplace_back(id, d.intern.get_or_insert(text));
    d.ev.specials.push_back({id, v.is_array()
                                     ? FoldEvent::Special::JsonArray
                                     : FoldEvent::Special::JsonObject});
}

// An empty array or object at a decoded path, for filters.
void note_empty(dstd::StringView path, simdjson::dom::element v,
                LeafDecode& d) {
    if (path.empty() || (d.paths && !d.listed(path))) return;
    const std::uint32_t id = d.intern.get_or_insert(path);
    if (!d.admit(id)) return;
    d.leaf(id, empty_tag(v.is_array()));
    d.ev.specials.push_back({id, v.is_array()
                                     ? FoldEvent::Special::EmptyArray
                                     : FoldEvent::Special::EmptyObject});
}

// `root` is the record itself; any other value is reached by a key, which may
// be empty. A value at the empty path, a top-level empty key, is no column, as
// no read can name it.
template <bool GUARDED>
void decode_leaves(dstd::String& path, simdjson::dom::element v, LeafDecode& d,
                   bool root = true) {
    if (d.paths && d.left == 0) return;
    const bool container = !root && (v.is_object() || v.is_array());
    // A listed path that holds an array or object: a filter reads all of it,
    // and the pass below captures its json text.
    const auto listed =
        d.paths && container ? d.listed(path) : dstd::Optional<std::size_t>{};
    const Captured captured = d.json && container && !listed
                                  ? capture_json(path, v, d)
                                  : Captured::No;
    if (listed) {
        const auto* paths = std::exchange(d.paths, nullptr);
        const auto* fields = std::exchange(d.path_fields, nullptr);
        decode_leaves<GUARDED>(path, v, d, root);
        d.paths = paths;
        d.path_fields = fields;
        d.reach(*listed);
        return;
    }
    simdjson::dom::object obj;
    if (v.get_object().get(obj) == simdjson::SUCCESS) {
        if (obj.size() == 0) return root ? void() : note_empty(path, v, d);
        if (d.paths && !root && !d.below(path)) return;
        if (d.max_children && !path.empty() && obj.size() > d.max_children)
            return collapse(path, v, d, captured);
        NameBits bits;
        [[maybe_unused]] SiblingNames* const siblings =
            GUARDED ? &sibling_names() : nullptr;
        [[maybe_unused]] std::size_t first = 0;
        if constexpr (GUARDED) first = siblings->open();
        for (auto kv : obj) {
            if constexpr (GUARDED) {
                if (siblings->repeat(first, kv.key)) continue;
            } else {
                bits.add(kv.key);
            }
            const std::size_t base = path.size();
            if (!root) path.push_back('.');
            path.append(kv.key);
            if constexpr (GUARDED) {
                const std::size_t mark = d.keys->enter(path, kv.key.size());
                decode_leaves<GUARDED>(path, kv.value, d, false);
                d.keys->leave(mark);
            } else {
                // A path read in part needs each name's dot for reach().
                const bool dot = dotted_name(kv.key);
                if (dot) bits.add_prefixes(kv.key);
                d.literals += dot;
                decode_leaves<GUARDED>(path, kv.value, d, false);
                d.literals -= dot;
            }
            path.resize(base);
            if (d.paths && d.left == 0) break;
        }
        if constexpr (GUARDED) {
            siblings->close(first);
        } else if ((bits.meet() || d.literal_reached) && !d.clash->found) {
            d.clash->found = siblings_clash(obj, *d.clash);
        }
        return;
    }
    simdjson::dom::array arr;
    if (v.get_array().get(arr) == simdjson::SUCCESS) {
        if (arr.size() == 0) return root ? void() : note_empty(path, v, d);
        if (d.paths && !root && !d.below(path)) return;
        if (d.max_children && !path.empty() && arr.size() > d.max_children)
            return collapse(path, v, d, captured);
        std::size_t i = 0;
        for (auto el : arr) {
            const std::size_t base = path.size();
            if (!root) path.push_back('.');
            dftracer::utils::trace::detail::append_index(path, i++);
            decode_leaves<GUARDED>(path, el, d, false);
            path.resize(base);
            if (d.paths && d.left == 0) return;
        }
        return;
    }
    if (path.empty()) return;
    std::size_t pos = 0;
    if (d.paths) {
        const auto at = d.listed(path);
        if (!at) return;
        pos = *at;
        d.reach(pos);
    }
    const std::uint32_t id = d.path_id(
        path, [&](dstd::StringView k) { return d.intern.get_or_insert(k); });
    if (!d.admit(id)) return;
    d.leaf(id, v);
    if (!v.is_null() && d.never_indexed(path)) return;
    if (v.is_null()) {
        d.ev.specials.push_back({id, FoldEvent::Special::NullValue});
        return;
    }
    if (d.record_schema)
        if (const auto* f = d.field(path, pos, id)) {
            bind_leaf(*f, id, leaf_of(v), d);
            return;
        }
    append_scalar_arg(d.ev.args, d.ev.specials, id, v, d.intern);
}

// Builds `f` for `paths`, which the list at `list` holds.
DFTRACER_UTILS_NOINLINE void fill_path_filters(
    dstd::Span<const dstd::String> paths, const void* list,
    DecodeHints::PathFilters& f) {
    f = DecodeHints::PathFilters{};
    f.paths = list;
    f.data = paths.data();
    f.count = paths.size();
    const auto set = [](std::uint64_t* bits, unsigned char c) {
        bits[c >> 6] |= std::uint64_t{1} << (c & 63u);
    };
    // A byte that may follow a closing quote cannot tell an opening one.
    const auto add_root = [&f](unsigned char c) {
        for (std::uint8_t i = 0; i < f.root_lead_count && i < 2; ++i)
            if (f.root_leads[i] == c) return;
        const bool follows = c == ':' || c == ',' || c == '}' || c == ']' ||
                             c == ' ' || c == '\t' || c == '\n' || c == '\r';
        if (follows) f.root_lead_count = 3;
        if (f.root_lead_count < 2) f.root_leads[f.root_lead_count] = c;
        if (f.root_lead_count < 3) ++f.root_lead_count;
    };
    for (const auto& p : paths) {
        const unsigned char c = lead_byte(p);
        f.sizes |= lead_size_bit(c, p.size());
        set(f.leads, c);
        if (!name_has_dot(p)) continue;
        // A name that starts at an empty segment is empty or starts with
        // a dot; the byte after the quote that opens an empty name is a quote.
        add_root(static_cast<unsigned char>(p[0]));
        if (p[0] == '.') add_root('"');
        for (std::size_t i = 0; i <= p.size(); ++i) {
            if (i > 0 && p[i - 1] != '.') continue;
            if (i == p.size() || p[i] == '.') {
                set(f.segment_leads, '"');
                set(f.segment_leads, '.');
            } else {
                set(f.segment_leads, static_cast<unsigned char>(p[i]));
            }
        }
    }
}

// Sizes `reached` to `n` paths, none of them reached.
DFTRACER_UTILS_ALWAYS_INLINE inline void clear_reached(
    dstd::Vector<std::uint8_t>& reached, std::size_t n) {
    if (reached.size() != n) reached.resize(n);
    if (n != 0) std::memset(reached.data(), 0, n);
}

LeafDecode make_leaf_decode(FoldEvent& ev, dstd::StringIntern& intern,
                            const DecodeOptions& options,
                            dstd::InternCache* cache,
                            dstd::Vector<std::uint8_t>& reached,
                            dstd::Optional<DecodeHints::PathFilters>& scratch,
                            ClashScan* clash = nullptr) {
    const auto* paths = options.paths;
    const auto* record_schema = options.record_schema;
    const auto* fields = paths ? options.path_fields : nullptr;
    bool json = record_schema && record_schema->has_json;
    if (json && fields)
        json = std::any_of(fields->begin(), fields->end(),
                           [](const trace::index::FieldSpec* f) {
                               return f &&
                                      f->type == trace::index::FieldType::Json;
                           });
    LeafDecode d{intern,
                 ev,
                 options.capture_schema,
                 paths,
                 paths ? paths->size() : 0,
                 record_schema,
                 fields,
                 json,
                 options.max_children,
                 options.hints,
                 options.skip_never_indexed,
                 cache,
                 &reached};
    if (paths && paths->size() <= MAX_KEY_POSITIONS) {
        DecodeHints::PathFilters* f = nullptr;
        if (options.hints) {
            f = &options.hints->path_filters;
            if (f->paths != paths || f->data != paths->data() ||
                f->count != paths->size())
                fill_path_filters(*paths, paths, *f);
        } else {
            f = &scratch.emplace();
            fill_path_filters(*paths, paths, *f);
        }
        d.filters = f;
    }
    if (clash) {
        d.clash = clash;
        return d;
    }
    d.effects = &role_effects();
    d.effects->clear();
    d.keys = &flat_key_guard();
    d.keys->clear(intern, FlatKeyGuard::Keys::Both, &ev);
    return d;
}

// decode_leaves over a record that is read once, forward.
class PathReader {
   public:
    PathReader(LeafDecode& d, dstd::String& path, dstd::StringView rest,
               dstd::StringArena& arena)
        : d_(d),
          ids_(d.ids()),
          path_(path),
          begin_(rest.data()),
          end_(rest.data() + rest.size()),
          arena_(arena) {}

    // False on a read error. `path_` holds the path of the container.
    bool members(simdjson::ondemand::object& object) {
        if (d_.keys) return walk_members<true, false>(object);
        return d_.paths ? walk_members<false, true>(object)
                        : walk_members<false, false>(object);
    }

    // members() with the guard or, with no GUARDED, a walk that notes the
    // names of the object in `d_.clash`. PATHS is whether d_.paths is set.
    template <bool GUARDED, bool PATHS>
    bool walk_members(simdjson::ondemand::object& object) {
        bool any = false;
        const std::size_t start = GUARDED ? 0 : d_.clash->used;
        // The names whose values the walk keeps: only those can repeat or
        // meet another name into what it keeps. A walk with no paths keeps
        // all of them, and notes only the dotted ones here.
        Readers readers;
        // With no paths, the names of the object, a bit each.
        NameBits bits;
        const SiblingScope scope(GUARDED ? &sibling_names() : nullptr);
        // After a walk with no guard ends past a path reached through a dotted
        // name, the names left are only noted. The first member of a name is
        // its value, so only the names before them can repeat into what the
        // walk keeps.
        bool names_only = false;
        std::size_t kept = 0;
        for (auto member : object) {
            any = true;
            simdjson::ondemand::field field;
            if (std::move(member).get(field)) return false;
            bool dot = false;
            const auto key = read_key_dot(field, arena_, dot);
            if (!key) return false;
            const std::size_t base = path_.size();
            if constexpr (!GUARDED) {
                if (names_only) {
                    d_.clash->push(*key);
                    if (dot) {
                        enter(*key);
                        if (read(at_))
                            readers.add(d_.clash->used - 1 - start, true);
                        path_.resize(base);
                    }
                    continue;
                }
            }
            if constexpr (GUARDED) {
                if (scope.names->repeat(scope.first, *key)) continue;
            }
            enter(*key);
            OnDemandValue child = field.value();
            if constexpr (GUARDED) {
                if (!guarded_value(child, key->size())) return false;
            } else {
                d_.clash->push(*key);
                const std::size_t reads = d_.reads;
                // A path read in part needs each name's dot for reach().
                if (dot) {
                    ++d_.literals;
                    if (!value(child)) return false;
                    --d_.literals;
                } else if (!value(child)) {
                    return false;
                }
                const std::size_t place = d_.clash->used - 1 - start;
                if constexpr (PATHS) {
                    if ((place != 0 || dot) && d_.reads != reads)
                        readers.add(place, dot);
                } else {
                    bits.add(*key);
                    if (dot) {
                        bits.add_prefixes(*key);
                        readers.add(place, dot);
                    }
                }
            }
            path_.resize(base);
            if (!done()) continue;
            if (GUARDED || !d_.literal_reached || d_.rest_clear) break;
            if (rest_clear(*key)) {
                d_.rest_clear = true;
                break;
            }
            names_only = true;
            kept = d_.clash->used - start;
        }
        if constexpr (!GUARDED) {
            ClashScan& scan = *d_.clash;
            if (scan.found) {
            } else if constexpr (PATHS) {
                if (readers.count)
                    scan.found = readers.found(
                        scan, start, names_only ? kept : scan.used - start);
            } else if (bits.meet()) {
                const std::size_t n = scan.used - start;
                scan.found = (n > 1 && names_repeat(scan.data + start, n)) ||
                             (readers.count && readers.meet(scan, start));
            }
            scan.used = start;
        }
        if (!any && depth_ > 0) {
            at_ = path_;
            note_empty(false);
        }
        return true;
    }

    bool elements(simdjson::ondemand::array& array) {
        bool any = false;
        std::size_t i = 0;
        for (auto element : array) {
            any = true;
            OnDemandValue child;
            if (element.get(child)) return false;
            const std::size_t base = path_.size();
            if (depth_ > 0) path_.push_back('.');
            dftracer::utils::trace::detail::append_index(path_, i++);
            at_ = path_;
            if (!value(child)) return false;
            path_.resize(base);
            if (done()) return true;
        }
        if (!any && depth_ > 0) {
            at_ = path_;
            note_empty(true);
        }
        return true;
    }

   private:
    bool done() const { return d_.paths && d_.left == 0; }

    // Points `at_` at the path of the member `key` of the object whose path
    // `path_` holds. A member of the root is its own path.
    void enter(dstd::StringView key) {
        if (depth_ == 0) {
            at_ = key;
            return;
        }
        path_.push_back('.');
        path_.append(key);
        at_ = path_;
    }

    // Puts the path of the container walked next in `path_`.
    void descend() {
        if (at_.data() != path_.data()) path_.assign(at_.data(), at_.size());
        ++depth_;
    }

    // Whether the walk keeps a value at or below `path`.
    bool read(dstd::StringView path) const {
        return !d_.paths || d_.listed(path) || d_.below(path);
    }

    // The places of the names of one object whose values the walk keeps.
    struct Readers {
        static constexpr std::size_t MAX = 4;
        std::uint32_t at[MAX];
        // Bit i is set when the name at at[i] has a dot.
        std::uint32_t dotted = 0;
        std::size_t count = 0;

        void add(std::size_t place, bool dot) {
            if (count < MAX) {
                at[count] = static_cast<std::uint32_t>(place);
                dotted |= static_cast<std::uint32_t>(dot) << count;
            }
            ++count;
        }

        // Whether one of them repeats a name before it, or with a dot is
        // equal to or extends at a dot another of the names of `scan` from
        // `start`. The first `kept` names are the ones the walk read.
        DFTRACER_UTILS_NOINLINE bool found(const ClashScan& scan,
                                           std::size_t start,
                                           std::size_t kept) const {
            const dstd::StringView* names = scan.data + start;
            const std::size_t n = scan.used - start;
            if (count > MAX) {
                if (names_repeat(names, kept)) return true;
                for (std::size_t i = 0; i < n; ++i)
                    if (name_has_dot(names[i])) return names_clash(names, n);
                return false;
            }
            for (std::size_t i = 0; i < count; ++i) {
                const std::size_t p = at[i];
                if (dotted >> i & 1u ? name_meets(names, n, p)
                                     : name_before(names, p))
                    return true;
            }
            return false;
        }

        // Whether one of them, all dotted, meets another of the names of
        // `scan` from `start`. A filter by first byte and size finds the names
        // that need a compare.
        DFTRACER_UTILS_NOINLINE bool meet(const ClashScan& scan,
                                          std::size_t start) const {
            const dstd::StringView* names = scan.data + start;
            const std::size_t n = scan.used - start;
            if (n > SIBLING_SCAN_MAX || count > MAX)
                return names_clash(names, n);
            std::uint64_t sizes = 0;
            std::uint64_t twice = 0;
            for (std::size_t i = 0; i < n; ++i) {
                const std::uint64_t bit =
                    lead_size_bit(lead_byte(names[i]), names[i].size());
                twice |= sizes & bit;
                sizes |= bit;
            }
            for (std::size_t i = 0; i < count; ++i) {
                const dstd::StringView name = names[at[i]];
                const unsigned char c = lead_byte(name);
                bool maybe = (twice & lead_size_bit(c, name.size())) != 0;
                for (std::size_t p = 0; !maybe && p < name.size(); ++p)
                    maybe =
                        name[p] == '.' && (sizes & lead_size_bit(c, p)) != 0;
                if (maybe && name_meets(names, n, at[i])) return true;
            }
            return false;
        }
    };

    // Whether no later member can reach a path of d_.paths: the text after
    // `key` holds no escape and no quoted name made of whole segments of a
    // path (at the root, of its start). It is read eight bytes at a time; a
    // load may pass the end into the parse padding.
    DFTRACER_UTILS_NOINLINE bool rest_clear(dstd::StringView key) const {
        const char* p = key.data() + key.size();
        if (key.data() < begin_ || p >= end_) return false;
        // Past the closing quote of `key`.
        ++p;
        if (depth_ == 0 && d_.filters->root_lead_count <= 2)
            return root_rest_clear(
                dstd::StringView(p, static_cast<std::size_t>(end_ - p)));
        // Quotes open and close strings in turn, as no escape is left;
        // `inside` is all ones within a string.
        std::uint64_t inside = 0;
        for (; p < end_; p += 8) {
            std::uint64_t word;
            std::memcpy(&word, p, 8);
            const std::uint64_t mask =
                tail_mask(static_cast<std::size_t>(end_ - p));
            if (maybe_zero(word ^ spread('\\')) & mask) return false;
            const std::uint64_t quotes = exact_zero(word ^ spread('"')) & mask;
            if (quotes == 0) continue;
            // The count of quotes up to each byte, odd in bit 0 of the byte.
            std::uint64_t odd = quotes >> 7;
            odd ^= odd << 8;
            odd ^= odd << 16;
            odd ^= odd << 32;
            odd ^= inside;
            inside = (odd >> 56) * ONES;
            for (std::uint64_t opens = quotes & (odd << 7); opens != 0;
                 opens &= opens - 1) {
                const char* const open =
                    p + (dstd::bits::ctz_u64(opens) >> 3) + 1;
                if (open >= end_) return false;
                const auto c = static_cast<unsigned char>(*open);
                if ((d_.filters->segment_leads[c >> 6] >> (c & 63u) & 1u) == 0)
                    continue;
                const auto* close = static_cast<const char*>(std::memchr(
                    open, '"', static_cast<std::size_t>(end_ - open)));
                if (!close) return false;
                const dstd::StringView name(
                    open, static_cast<std::size_t>(close - open));
                for (const auto& path : *d_.paths)
                    if (segment_run(path, name)) return false;
            }
        }
        return true;
    }

    // rest_clear() of the root object for the text `rest`, which ends at
    // `end_`. A quote before one of the root leads of d_.filters opens a
    // string, as no such byte follows a closing one.
    bool root_rest_clear(dstd::StringView rest) const {
        const DecodeHints::PathFilters& f = *d_.filters;
        const char* p = rest.data();
        const std::uint64_t lead0 = spread(f.root_leads[0]);
        const std::uint64_t lead1 =
            spread(f.root_leads[f.root_lead_count > 1 ? 1 : 0]);
        for (; p < end_; p += 8) {
            std::uint64_t word;
            std::uint64_t next;
            std::memcpy(&word, p, 8);
            std::memcpy(&next, p + 1, 8);
            const std::uint64_t mask =
                tail_mask(static_cast<std::size_t>(end_ - p));
            if (maybe_zero(word ^ spread('\\')) & mask) return false;
            std::uint64_t opens =
                maybe_zero(word ^ spread('"')) &
                (maybe_zero(next ^ lead0) | maybe_zero(next ^ lead1)) & mask;
            for (; opens != 0; opens &= opens - 1) {
                const char* const open =
                    p + (dstd::bits::ctz_u64(opens) >> 3) + 1;
                const dstd::StringView name(
                    open, static_cast<std::size_t>(end_ - open));
                for (const auto& path : *d_.paths)
                    if (opens_run(name, path)) return false;
            }
        }
        return true;
    }

    static constexpr std::uint64_t ONES = 0x0101010101010101ULL;
    static constexpr std::uint64_t HIGH = 0x8080808080808080ULL;

    static std::uint64_t spread(unsigned char c) {
        return ONES * static_cast<std::uint64_t>(c);
    }

    // Marks the zero bytes of `word`, and may mark a byte past a zero one.
    static std::uint64_t maybe_zero(std::uint64_t word) {
        return (word - ONES) & ~word & HIGH;
    }

    // Marks exactly the zero bytes of `word`.
    static std::uint64_t exact_zero(std::uint64_t word) {
        return ~(((word & ~HIGH) + ~HIGH) | word) & HIGH;
    }

    // The first `left` bytes of a word of eight.
    static std::uint64_t tail_mask(std::size_t left) {
        return left >= 8 ? ~std::uint64_t{0}
                         : ~std::uint64_t{0} >> (64 - 8 * left);
    }

    // Whether the name that starts `text` may be the first one or more
    // whole segments of `path`. It may be when `text` ends first.
    static bool opens_run(dstd::StringView text, dstd::StringView path) {
        std::size_t k = 0;
        for (; k < path.size(); ++k) {
            if (k >= text.size()) return true;
            if (text[k] != path[k]) break;
        }
        if (k >= text.size()) return true;
        return text[k] == '"' && (k == path.size() || path[k] == '.');
    }

    // Whether `name` is one or more whole segments of the dotted `path`.
    static bool segment_run(dstd::StringView path, dstd::StringView name) {
        if (name.empty())
            return path.empty() || path.front() == '.' || path.back() == '.' ||
                   path.find("..") != dstd::StringView::npos;
        if (name.size() > path.size()) return false;
        for (std::size_t at = path.find(name); at != dstd::StringView::npos;
             at = path.find(name, at + 1)) {
            const std::size_t end = at + name.size();
            if ((at == 0 || path[at - 1] == '.') &&
                (end == path.size() || path[end] == '.'))
                return true;
        }
        return false;
    }

    // value() under the guard, for the member whose name of `size` bytes ends
    // the path.
    DFTRACER_UTILS_NOINLINE bool guarded_value(OnDemandValue& v,
                                               std::size_t size) {
        const std::size_t mark = d_.keys->enter(at_, size);
        if (!value(v)) return false;
        d_.keys->leave(mark);
        return true;
    }

    bool value(OnDemandValue& v) {
        if (done()) return true;
        OnDemandType type;
        if (v.type().get(type) || type == OnDemandType::unknown) return false;
        if (type != OnDemandType::object && type != OnDemandType::array)
            return leaf(v, type);
        const bool is_array = type == OnDemandType::array;
        const bool json_field = d_.json;
        const char* const token =
            json_field || d_.max_children ? v.raw_json_token().data() : nullptr;
        const dstd::StringView start =
            token ? dstd::StringView(token,
                                     static_cast<std::size_t>(end_ - token))
                  : dstd::StringView();
        const auto listed =
            d_.paths ? d_.listed(at_) : dstd::Optional<std::size_t>{};
        const Captured captured = json_field && !listed
                                      ? capture_json(start, is_array)
                                      : Captured::No;
        d_.reads += captured != Captured::No;
        if (listed) {
            ++d_.reads;
            const auto* paths = std::exchange(d_.paths, nullptr);
            const auto* fields = std::exchange(d_.path_fields, nullptr);
            const bool ok = value(v);
            d_.paths = paths;
            d_.path_fields = fields;
            d_.reach(*listed);
            return ok;
        }
        if (d_.paths && !d_.below(at_)) return true;
        ++d_.reads;
        if (depth_ >= MAX_READ_DEPTH) {
            const char* const at = v.raw_json_token().data();
            return collapse(
                dstd::StringView(at, static_cast<std::size_t>(end_ - at)),
                is_array, captured, true);
        }
        const bool counted = d_.max_children && !at_.empty();
        std::size_t count = 0;
        if (is_array) {
            simdjson::ondemand::array array;
            if (v.get_array().get(array)) return false;
            if (counted) {
                if (array.count_elements().get(count)) return false;
                if (count == 0) {
                    note_empty(true);
                    return true;
                }
                if (count > d_.max_children)
                    return collapse(start, true, captured);
            }
            descend();
            const bool ok = elements(array);
            --depth_;
            return ok;
        }
        simdjson::ondemand::object object;
        if (v.get_object().get(object)) return false;
        if (counted) {
            if (object.count_fields().get(count)) return false;
            if (count == 0) {
                note_empty(false);
                return true;
            }
            if (count > d_.max_children)
                return collapse(start, false, captured);
        }
        descend();
        const bool ok = members(object);
        --depth_;
        return ok;
    }

    dstd::String canonical_text(dstd::StringView start) const {
        return dftracer::utils::json::canonical_json_text(
            json::detail::value_extent(start));
    }

    // As the DOM form's capture_json.
    Captured capture_json(dstd::StringView start, bool is_array) {
        if (!d_.json_field(at_)) return Captured::No;
        const std::uint32_t id = ids_.get_or_insert(at_);
        if (!d_.admit(id)) return Captured::Refused;
        const dstd::String text = canonical_text(start);
        d_.ev.args.emplace_back(id, ids_.get_or_insert(text));
        d_.ev.specials.push_back({id, is_array
                                          ? FoldEvent::Special::JsonArray
                                          : FoldEvent::Special::JsonObject});
        return Captured::Held;
    }

    // An array or object past max_children, or below the depth limit: one
    // leaf of its canonical text, or of its text as written when `raw`. A
    // declared json field holds its text already.
    bool collapse(dstd::StringView start, bool is_array, Captured captured,
                  bool raw = false) {
        using dftracer::utils::trace::index::store::PathType;
        if (captured == Captured::Refused) return true;
        const std::uint32_t id = ids_.get_or_insert(at_);
        if (captured == Captured::No && !d_.admit(id)) return true;
        d_.leaf(id, static_cast<std::uint8_t>(is_array ? PathType::Array
                                                       : PathType::Object));
        if (captured == Captured::Held) return true;
        const dstd::String text =
            raw ? dstd::String(json::detail::value_extent(start))
                : canonical_text(start);
        d_.ev.args.emplace_back(id, ids_.get_or_insert(text));
        d_.ev.specials.push_back({id, is_array
                                          ? FoldEvent::Special::JsonArray
                                          : FoldEvent::Special::JsonObject});
        return true;
    }

    // An empty array or object at a decoded path, for filters.
    void note_empty(bool is_array) {
        if (at_.empty() || (d_.paths && !d_.listed(at_))) return;
        const std::uint32_t id = ids_.get_or_insert(at_);
        if (!d_.admit(id)) return;
        d_.leaf(id, empty_tag(is_array));
        d_.ev.specials.push_back({id, is_array
                                          ? FoldEvent::Special::EmptyArray
                                          : FoldEvent::Special::EmptyObject});
    }

    bool leaf(OnDemandValue& v, OnDemandType type) {
        if (at_.empty()) return true;
        std::size_t pos = 0;
        if (d_.paths) {
            const auto at = d_.listed(at_);
            if (!at) return true;
            ++d_.reads;
            pos = *at;
            d_.reach(pos);
        }
        Leaf scalar;
        if (!read_leaf(v, type, arena_, scalar)) return false;
        const std::uint32_t id = d_.path_id(
            at_, [&](dstd::StringView k) { return ids_.get_or_insert(k); });
        if (!d_.admit(id)) return true;
        if (d_.schema) d_.leaf(id, leaf_tag(scalar));
        const bool null = scalar.kind == Leaf::Kind::Null;
        if (!null && d_.never_indexed(at_)) return true;
        if (null) {
            d_.ev.specials.push_back({id, FoldEvent::Special::NullValue});
            return true;
        }
        if (d_.record_schema)
            if (const auto* f = d_.field(at_, pos, id)) {
                bind_leaf(*f, id, scalar, d_);
                return true;
            }
        append_leaf_arg(d_.ev.args, d_.ev.specials, id, scalar, ids_);
        return true;
    }

    LeafDecode& d_;
    Ids ids_;
    // The path of the container walked now; empty at the root.
    dstd::String& path_;
    // The path of the value walked now.
    dstd::StringView at_;
    const char* begin_;
    const char* end_;
    dstd::StringArena& arena_;
    std::size_t depth_ = 0;
};

}  // namespace

namespace {

enum class PathRead { Done, Clash };

// The by-path decode of one record: `read(d, path)` walks it into the decode
// `d` and gives false when the record does not read. With `clash`, the walk
// has no guard, and Clash says that it met an object whose members' flattened
// keys may meet.
template <class Read>
DFTRACER_UTILS_ALWAYS_INLINE inline PathRead decode_by_path(
    FoldEvent& ev, dftracer::utils::dstd::StringIntern& intern,
    const DecodeOptions& options, dftracer::utils::dstd::InternCache* cache,
    ClashScan* clash, Read&& read) {
    ev.phase = RecordPhase::Complete;
    ev.by_path = true;
    DecodeHints* const hints = options.hints;
    dstd::Vector<std::uint8_t> local_reached;
    auto& reached = hints ? hints->reached : local_reached;
    clear_reached(reached, options.paths ? options.paths->size() : 0);
    dstd::Optional<DecodeHints::PathFilters> filters;
    LeafDecode d =
        make_leaf_decode(ev, intern, options, cache, reached, filters, clash);
    if (hints) ev.args.reserve(hints->args);
    dstd::String local_path;
    dstd::String& path = hints ? hints->path : local_path;
    path.clear();
    if (!read(d, path)) return PathRead::Done;
    if (clash && clash->found) return PathRead::Clash;
    if (d.keys) d.keys->finish(ev);
    if (hints) hints->args = ev.args.size();
    return PathRead::Done;
}

PathRead decode_dom_record(FoldEvent& ev, simdjson::dom::element root,
                           dftracer::utils::dstd::StringIntern& intern,
                           const DecodeOptions& options, ClashScan* clash) {
    reset_fold_event(ev);
    return decode_by_path(ev, intern, options, nullptr, clash,
                          [&](LeafDecode& d, dstd::String& path) {
                              if (clash) {
                                  decode_leaves<false>(path, root, d);
                              } else {
                                  trace::internal::parse_walks::guard_walk();
                                  decode_leaves<true>(path, root, d);
                              }
                              return true;
                          });
}

}  // namespace

void decode_record_into(FoldEvent& ev, simdjson::dom::element root,
                        dftracer::utils::dstd::StringIntern& intern,
                        const DecodeOptions& options) {
    // Two flattened keys meet only through members of one object whose
    // names are equal or one a dot-prefix of the other.
    ClashScan scan{options.hints ? &options.hints->walk_names : nullptr,
                   &clash_names};
    scan.reuse();
    if (decode_dom_record(ev, root, intern, options, &scan) == PathRead::Done)
        return;
    decode_dom_record(ev, root, intern, options, nullptr);
}

namespace {

// decode_record_into over a record read on demand, as decode_by_path.
DFTRACER_UTILS_ALWAYS_INLINE inline PathRead read_path_record(
    FoldEvent& ev, json::Value& record,
    dftracer::utils::dstd::StringIntern& intern, const DecodeOptions& options,
    dftracer::utils::dstd::InternCache* cache, ClashScan* clash) {
    reset_fold_event(ev);
    json::detail::ValueWalk walk;
    if (!json::detail::ValueAccess::begin_value(record, walk))
        return PathRead::Done;
    return decode_by_path(
        ev, intern, options, cache, clash,
        [&](LeafDecode& d, dstd::String& path) DFTRACER_UTILS_ALWAYS_INLINE {
            PathReader reader(d, path, walk.rest, *walk.strings);
            bool ok = true;
            OnDemandType type;
            if (walk.value.type().get(type)) {
                ok = false;
            } else if (type == OnDemandType::object) {
                simdjson::ondemand::object object;
                ok = !walk.value.get_object().get(object) &&
                     reader.members(object);
            } else if (type == OnDemandType::array) {
                simdjson::ondemand::array array;
                ok = !walk.value.get_array().get(array) &&
                     reader.elements(array);
            }
            if (ok && json::detail::ValueAccess::end_object(record))
                return true;
            json::detail::ValueAccess::mark_broken(record);
            reset_fold_event(ev);
            return false;
        });
}

// read_path_record() with the guard, out of line as few records need it.
DFTRACER_UTILS_NOINLINE void read_guarded_path_record(
    FoldEvent& ev, json::Value& record,
    dftracer::utils::dstd::StringIntern& intern, const DecodeOptions& options,
    dftracer::utils::dstd::InternCache* cache) {
    trace::internal::parse_walks::guard_walk();
    read_path_record(ev, record, intern, options, cache, nullptr);
}

}  // namespace

void decode_record_into(FoldEvent& ev, json::Value& record,
                        dftracer::utils::dstd::StringIntern& intern,
                        const DecodeOptions& options,
                        dftracer::utils::dstd::InternCache* cache) {
    ClashScan scan{options.hints ? &options.hints->walk_names : nullptr,
                   &clash_names};
    scan.reuse();
    if (read_path_record(ev, record, intern, options, cache, &scan) ==
        PathRead::Clash)
        read_guarded_path_record(ev, record, intern, options, cache);
}

namespace {

// capture_schema_leaves over the members of `obj`, with the guard `keys` or,
// with `clash`, a walk with no guard.
void capture_leaves(FoldEvent& ev, simdjson::dom::object obj,
                    dftracer::utils::dstd::StringIntern& intern, bool skip_args,
                    DecodeHints* hints, FlatKeyGuard* keys, ClashScan* clash) {
    // The axis and structural keys are not catalog paths.
    dstd::String path;
    ObjectNames names{clash};
    const SiblingScope scope(keys ? &sibling_names() : nullptr);
    for (auto kv : obj) {
        const dstd::StringView k = kv.key;
        if (clash) names.add(obj, k, !names.dotted && dotted_name(k));
        if (scope.names && scope.names->repeat(scope.first, k)) continue;
        if (is_axis_key(k, skip_args)) continue;
        const auto type = kv.value.type();
        if (hints && !k.empty() &&
            type != simdjson::dom::element_type::OBJECT &&
            type != simdjson::dom::element_type::ARRAY) {
            top_leaf(ev, keys, top_leaf_id(*hints, intern, k), k, kv.value);
            continue;
        }
        path.assign(k);
        walk_nested<schema_leaf>(NestedWalk{intern, ev, nullptr, keys, clash},
                                 path, kv.value, k.size());
    }
    if (clash) names.finish(obj);
}

}  // namespace

void capture_schema_leaves(FoldEvent& ev, simdjson::dom::element root,
                           dftracer::utils::dstd::StringIntern& intern,
                           bool skip_args, DecodeHints* hints) {
    simdjson::dom::object obj;
    if (root.get_object().get(obj) != simdjson::SUCCESS) return;
    // Most records hold no names that meet, so a walk with no guard lists
    // their leaves; the guard walks again only a record whose names may.
    ClashScan scan{hints ? &hints->walk_names : nullptr, &clash_names};
    scan.reuse();
    const std::size_t mark = ev.schema_leaves.size();
    capture_leaves(ev, obj, intern, skip_args, hints, nullptr, &scan);
    if (!scan.found) return;
    ev.schema_leaves.resize(mark);
    trace::internal::parse_walks::guard_walk();
    FlatKeyGuard& keys = flat_leaf_guard();
    keys.clear(intern, FlatKeyGuard::Keys::Leaves);
    capture_leaves(ev, obj, intern, skip_args, hints, &keys, nullptr);
    keys.finish(ev);
}

namespace {

bool read_uint(simdjson::dom::element v, std::uint64_t& out,
               dstd::StringView line, dstd::StringView key) {
    std::uint64_t n = 0;
    if (v.get_uint64().get(n) != simdjson::SUCCESS)
        return whole_unsigned(v, out, line, key);
    out = n;
    return true;
}

bool read_text(simdjson::dom::element v, dstd::StringView& out) {
    dstd::StringView text;
    if (v.get_string().get(text) != simdjson::SUCCESS) return false;
    out = text;
    return true;
}

}  // namespace

bool counts_as_event(simdjson::dom::element root) {
    simdjson::dom::object top;
    if (root.get_object().get(top) != simdjson::SUCCESS) return false;
    RecordPhase phase = RecordPhase::Unknown;
    bool has_ph = false;
    // The first "ph" counts, as everywhere a record is read.
    for (auto field : top) {
        if (!has_ph && key_is(field.key, "ph")) {
            phase = trace::read_phase(field.value);
            has_ph = true;
        }
    }
    return has_ph && phase != RecordPhase::Metadata;
}

bool counts_as_event(json::Value& record) {
    json::detail::ObjectWalk walk;
    if (!json::detail::ValueAccess::begin_object(record, walk)) return false;
    RecordPhase phase = RecordPhase::Unknown;
    bool has_ph = false;
    bool ok = true;
    for (auto member : walk.object) {
        simdjson::ondemand::field field;
        if (std::move(member).get(field)) {
            ok = false;
            break;
        }
        const auto key = json::detail::read_key(field, *walk.strings);
        if (!key) {
            ok = false;
            break;
        }
        // The first "ph" counts; the walk goes on, so a bad line is still seen.
        if (!has_ph && key->size() == 2 && key_is(*key, "ph")) {
            OnDemandValue v = field.value();
            if (!read_phase_value(v, *walk.strings, phase)) {
                ok = false;
                break;
            }
            has_ph = true;
        }
    }
    if (!ok || !json::detail::ValueAccess::end_object(record)) {
        json::detail::ValueAccess::mark_broken(record);
        return false;
    }
    return has_ph && phase != RecordPhase::Metadata;
}

bool append_dftracer_record(FoldEventBuffer& batch, simdjson::dom::element root,
                            dftracer::utils::dstd::StringIntern& intern,
                            bool needs_args, bool capture_schema,
                            DecodeHints& hints,
                            dftracer::utils::dstd::InternCache* cache,
                            dstd::StringView line) {
    simdjson::dom::object top;
    if (root.get_object().get(top) != simdjson::SUCCESS) return false;
    trace::internal::parse_walks::record_walk();

    RecordPhase phase = RecordPhase::Unknown;
    std::uint64_t pid = 0, tid = 0, ts = 0, dur = 0;
    std::uint8_t loose = 0;
    dstd::StringView cat, name;
    bool has_ph = false;
    bool has_dur = false;
    bool has_args = false;
    simdjson::dom::object args;
    hints.walked.clear();

    // The axis keys are not catalog paths. Every other key is kept, in order,
    // for the leaf pass below. The first member of a name is its value.
    std::uint32_t fixed = 0;
    for (auto field : top) {
        const dstd::StringView key = field.key;
        const simdjson::dom::element val = field.value;
        bool leaf = capture_schema;
        switch (key.size()) {
            case 2:
                if (key_is(key, "ph")) {
                    if (!first_member(fixed, TopPh)) continue;
                    phase = trace::read_phase(val);
                    has_ph = true;
                    leaf = false;
                } else if (key_is(key, "ts")) {
                    if (!first_member(fixed, TopTs)) continue;
                    if (!read_uint(val, ts, line, key))
                        mark_loose(loose, LooseAxis::Ts);
                    leaf = false;
                } else if (key_is(key, "id")) {
                    leaf = false;
                }
                break;
            case 3:
                if (key_is(key, "pid")) {
                    if (!first_member(fixed, TopPid)) continue;
                    if (!read_uint(val, pid, line, key))
                        mark_loose(loose, LooseAxis::Pid);
                    leaf = false;
                } else if (key_is(key, "tid")) {
                    if (!first_member(fixed, TopTid)) continue;
                    if (!read_uint(val, tid, line, key))
                        mark_loose(loose, LooseAxis::Tid);
                    leaf = false;
                } else if (key_is(key, "dur")) {
                    if (!first_member(fixed, TopDur)) continue;
                    if (read_uint(val, dur, line, key))
                        has_dur = true;
                    else
                        mark_loose(loose, LooseAxis::Dur);
                    leaf = false;
                } else if (key_is(key, "cat")) {
                    if (!first_member(fixed, TopCat)) continue;
                    read_text(val, cat);
                }
                break;
            case 4:
                if (key_is(key, "name")) {
                    if (!first_member(fixed, TopName)) continue;
                    read_text(val, name);
                } else if (key_is(key, "args")) {
                    if (!first_member(fixed, TopArgs)) continue;
                    if (val.get_object().get(args) == simdjson::SUCCESS)
                        has_args = true;
                }
                break;
            default:
                break;
        }
        if (leaf) hints.walked.push_back({key, val});
    }
    if (!has_ph) return false;

    FoldEvent& ev = batch.append();
    Ids ids{intern, cache};
    reset_fold_event(ev);
    ev.phase = phase;
    ev.pid = pid;
    ev.tid = tid;
    ev.ts = ts;
    ev.dur = dur;
    ev.has_dur = has_dur;
    ev.loose = loose;
    if (!cat.empty()) ev.cat_id = ids.get_or_insert(cat);
    if (!name.empty()) ev.name_id = ids.get_or_insert(name);

    // A non-empty args object is walked once, for the event and its leaves.
    const bool args_walked = has_args && args.size() > 0;
    if (has_args) trace::internal::parse_walks::args_walk();
    DecodeHints* const leaves =
        needs_args && args_walked && capture_schema ? &hints : nullptr;
    // A walk with no guard notes in `scan` an object whose members' flattened
    // keys may meet, so the record is walked again with the guard.
    ClashScan scan{&hints.walk_names};
    scan.reuse();
    bool& clash = scan.found;
    const auto args_walk = [&](auto guarded) {
        if (!has_args) return;
        walk_dom_args(ev, args, ids, needs_args, leaves, hints,
                      decltype(guarded)::value ? &hints.keys : nullptr, scan);
    };

    // Like capture_schema_leaves with skip_args. Every args key is skipped
    // when the args walk emitted the leaves, else args is a leaf in place.
    const bool args_in_walk = needs_args && args_walked;
    const auto leaf_walk = [&](auto guarded) {
        if (!capture_schema) return;
        FlatKeyGuard* const leaf_keys =
            decltype(guarded)::value ? &hints.leaf_keys : nullptr;
        bool dotted = false;
        bool* const seen = leaf_keys ? nullptr : &dotted;
        ClashScan* const meet = leaf_keys ? nullptr : &scan;
        if (leaf_keys) leaf_keys->clear(intern, FlatKeyGuard::Keys::Leaves);
        NameBits bits;
        SiblingNames* const siblings = leaf_keys ? &sibling_names() : nullptr;
        const std::size_t first = siblings ? siblings->open() : 0;
        std::size_t at = 0;
        for (const auto& [key, val] : hints.walked) {
            const std::size_t pos = at++;
            if (siblings) {
                if (siblings->repeat(first, key)) continue;
            } else {
                bits.add(key);
            }
            if (args_in_walk && key_is(key, "args")) continue;
            const auto type = val.type();
            if (!key.empty() && type != simdjson::dom::element_type::OBJECT &&
                type != simdjson::dom::element_type::ARRAY) {
                top_leaf(ev, leaf_keys,
                         key_at(
                             hints.top_key_at, pos, key,
                             [&](dstd::StringView k) {
                                 return top_leaf_id(hints, intern, k);
                             },
                             seen),
                         key, val);
                continue;
            }
            if (seen && !dotted) dotted = dotted_name(key);
            hints.path.assign(key);
            walk_nested<schema_leaf>(
                NestedWalk{intern, ev, nullptr, leaf_keys, meet}, hints.path,
                val, key.size());
        }
        if (siblings) siblings->close(first);
        if (leaf_keys) leaf_keys->finish(ev);
        if ((dotted || bits.twice()) && !clash)
            clash = siblings_clash(top, scan);
    };
    const auto walk = [&](auto guarded) {
        args_walk(guarded);
        leaf_walk(guarded);
    };
    // Two flattened keys meet only through members of one object whose names
    // are equal or one a dot-prefix of the other. With no line given, the
    // record always takes the guard.
    if (!line.empty()) {
        walk(Guarded<false>{});
        if (!clash) return true;
    }
    ev.args.clear();
    ev.specials.clear();
    ev.schema_leaves.clear();
    walk_guarded(walk);
    return true;
}

dstd::Vector<dstd::String> extra_capture_fields(const ViewPlan& plan) {
    dstd::Vector<dstd::String> reads;
    for (const auto& gk : plan.group_by)
        if (gk.kind == GroupKey::Kind::Field) reads.push_back(gk.arg);
    for (const auto& c : plan.computed)
        reads.insert(reads.end(), c.inputs.begin(), c.inputs.end());
    // An aggregate reads these from other fields.
    const auto add = [&](dstd::StringView f) {
        if (f != "size" && f != "te") reads.emplace_back(f);
    };
    for (const auto& spec : plan.agg) {
        add(spec.field);
        if (spec.op == AggOp::ArgMax) add(spec.by);
    }
    return row_fold_extra_captures(reads);
}

void drop_decoded_args(dstd::Vector<dstd::String>& names) {
    std::erase_if(names, [](dstd::StringView f) {
        const dstd::StringView bare = common::strip_args_prefix(f);
        if (bare == f || is_left_out_of_args(f)) return false;
        const std::size_t end = bare.find_first_not_of("0123456789");
        const bool is_list_step =
            end != 0 && (end == dstd::StringView::npos || bare[end] == '.' ||
                         bare[end] == '[');
        return !is_list_step;
    });
}

void order_captures(dstd::Vector<dstd::String>& names) {
    dstd::stable_sort(names.begin(), names.end(),
                      [](dstd::StringView a, dstd::StringView b) {
                          return common::strip_args_prefix(a).size() >
                                 common::strip_args_prefix(b).size();
                      });
}

void add_query_reads(const dstd::Optional<duql::Query>& query,
                     dstd::Vector<dstd::String>& out) {
    if (!query) return;
    for (dstd::StringView f : query->fields()) out.emplace_back(f);
    out.insert(out.end(), query->any_paths().begin(), query->any_paths().end());
}

namespace {

// Shared, worker-agnostic state for one fuse() run. Reference members point at
// fuse()'s locals, which outlive every worker (with_scope joins before
// fuse returns). Passed by value into fuse_worker so the coroutine frame owns
// its copy of the (trivially copyable) handles.
struct FuseWorkerCtx {
    dstd::Vector<dstd::Vector<dstd::UniquePtr<Fold>>>& fslice;
    const dstd::Vector<ScanUnit>& units;
    std::atomic<std::size_t>& next_unit;
    std::atomic<std::uint64_t>& produced;
    std::uint64_t cap;
    const ViewPlan& plan;
    const ViewDefinition& vdef;
    dftracer::utils::dstd::StringIntern& intern;
    const CoverageSet* covered;
    coro::AsyncSemaphore& budget_sem;
    dstd::Vector<ScanCounts>& counts_v;
    dstd::Vector<CoverageSet>& covered_v;
    const dstd::Vector<dstd::String>& extra_fields;
    bool any_needs_args;
    bool any_wants_raw;
    bool any_wants_fold_event;
    bool any_wants_schema;
    bool all_want_schema;
    bool skip_never_indexed;
    DynamicPrune* dyn_prune;
    coro::AsyncSemaphore* gate;
};

// Runs `hook` on every slice, awaiting the task each one leaves.
template <class Hook>
coro::CoroTask<void> for_slices(dstd::Vector<dstd::UniquePtr<Fold>>& slices,
                                Hook hook) {
    for (auto& s : slices) {
        hook(*s);
        if (auto* t = s->take_pending()) co_await *t;
    }
}

// Tells the caller of `plan` that the scan read a producer aggregate.
void note_call_totals(const ViewPlan& plan,
                      dstd::Span<const FoldEvent> events) {
    if (!plan.saw_call_totals ||
        plan.saw_call_totals->load(std::memory_order_relaxed))
        return;
    if (std::any_of(events.begin(), events.end(), [](const FoldEvent& ev) {
            return ev.phase == RecordPhase::Aggregated;
        }))
        plan.saw_call_totals->store(true, std::memory_order_relaxed);
}

// One fuse worker: drains the shared unit queue, decodes each unit, and pushes
// its batches into worker w's fold slices. Named (not a capturing-lambda
// coroutine) to avoid the GCC 12/13 coroutine-frame miscompile on non-trivial
// frame locals (the scanner/generator/batch below). Behavior is identical to
// the previous inline lambda.
coro::CoroTask<dstd::Result<void>> fuse_worker(FuseWorkerCtx ctx,
                                               std::size_t w) {
    auto& slices = ctx.fslice[w];
    FoldPortBus bus;
    FoldEventBuffer fold_buffer;
    dftracer::utils::dstd::InternCache fold_cache(ctx.intern);
    for (auto& s : slices) s->bind_port_bus(&bus);
    PendingCoverage pending(ctx.covered_v[w]);

    for (;;) {
        if (is_cancelled(ctx.plan)) break;
        if (ctx.produced.load(std::memory_order_relaxed) >= ctx.cap) break;
        if (ctx.gate) co_await ctx.gate->acquire(1);
        std::size_t i = ctx.next_unit.fetch_add(1, std::memory_order_relaxed);
        if (i >= ctx.units.size()) {
            if (ctx.gate) ctx.gate->release(1);
            break;
        }
        const ScanUnit& unit = ctx.units[i];
        // A materialized aggregate already answered this chunk, or a narrow()
        // call mid-scan ruled it out after gather_units listed it.
        const bool covered =
            ctx.covered &&
            ctx.covered->covers(unit.file_path, unit.checkpoint_idx);
        const bool pruned =
            !covered && ctx.dyn_prune &&
            ctx.dyn_prune->is_excluded(unit.file_path, unit.checkpoint_idx);
        if (pruned) ctx.dyn_prune->record_skip();
        if (covered || pruned) {
            co_await for_slices(slices, [&](Fold& s) { s.skip_unit(unit); });
            continue;
        }

        dstd::Optional<coro::AsyncSemaphore::Permit> permit;
        if (!ctx.gate) {
            const auto reserve = unit_reserve_bytes(unit, ctx.all_want_schema);
            co_await ctx.budget_sem.acquire(reserve);
            permit.emplace(ctx.budget_sem, reserve);
        }
        // A narrow() may land while this unit waits for the budget, and with
        // many workers every unit is claimed before the first one runs.
        if (ctx.dyn_prune &&
            ctx.dyn_prune->is_excluded(unit.file_path, unit.checkpoint_idx)) {
            ctx.dyn_prune->record_skip();
            co_await for_slices(slices, [&](Fold& s) { s.skip_unit(unit); });
            continue;
        }

        ViewScannerInput sin =
            make_scanner_input(ctx.units[i], ctx.vdef, ctx.vdef.query);
        // A FoldEvent fold gets the parsed stream; a raw fold parses the lines
        // itself. When both are present, keep both.
        sin.fold_intern = ctx.any_wants_fold_event ? &ctx.intern : nullptr;
        sin.fold_buffer = &fold_buffer;
        sin.fold_cache = &fold_cache;
        sin.fold_needs_args = ctx.any_needs_args;
        sin.fold_keep_raw = ctx.any_wants_raw && ctx.any_wants_fold_event;
        sin.fold_capture_schema = ctx.any_wants_schema;
        if (ctx.all_want_schema)
            sin.with_batch_size(common::constants::scan::SCHEMA_BATCH_BYTES);
        sin.fold_skip_never_indexed = ctx.skip_never_indexed;
        if (!ctx.extra_fields.empty())
            sin.fold_extra_fields = &ctx.extra_fields;
        ViewScannerUtility scanner;
        auto gen = scanner(sin);
        bool complete = true;
        for (;;) {
            auto next = co_await gen.next();
            if (!next) break;
            if (!*next) {
                // The error ends the scan: the others stop claiming units.
                ctx.produced.store(ctx.cap, std::memory_order_relaxed);
                co_return next->error();
            }
            auto batch = std::move(**next);
            auto* b = &batch;
#if DFTRACER_UTILS_TEST_PROBES
            if (auto* probe = g_scan_unit_probe.load()) probe(unit, false);
#endif
            if (is_cancelled(ctx.plan)) {
                complete = false;
                break;
            }
            if (ctx.produced.load(std::memory_order_relaxed) >= ctx.cap) {
                complete = false;
                break;
            }
            ctx.counts_v[w].add(*b);
            if (b->fold_events.empty() && b->events.empty()) continue;
            ctx.produced.fetch_add(b->fold_events.size() + b->events.size(),
                                   std::memory_order_relaxed);
            FoldBatch fb{dstd::Span<const FoldEvent>(b->fold_events),
                         ctx.units[i],
                         dstd::Span<const dstd::StringView>(b->events)};
            note_call_totals(ctx.plan, fb.events);
            bus.clear();
            for (auto& s : slices) {
                if (auto stepped = s->step(fb); !stepped) {
                    ctx.produced.store(ctx.cap, std::memory_order_relaxed);
                    co_return stepped.error();
                }
                // Await an async plugin fold's task before the next step
                // recycles the batch; null for sync folds.
                if (auto* t = s->take_pending()) co_await *t;
            }
        }
        if (!complete) {
            co_await for_slices(slices, [&](Fold& s) { s.drop_unit(unit); });
            break;
        }
        co_await for_slices(slices, [&](Fold& s) { s.seal_unit(unit); });
        pending.mark_complete(ctx.units[i].file_path,
                              ctx.units[i].checkpoint_idx);
        pending.seal();
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_scan_unit_probe.load()) probe(unit, true);
#endif
    }
    co_return dstd::Result<void>{};
}

// Runs one worker and, on its error, stops the scope so siblings parked on the
// gate or the budget wake. A sibling that ends because of that stop returns ok;
// the error is in the future of the worker that failed.
coro::CoroTask<dstd::Result<void>> fuse_worker_guarded(
    FuseWorkerCtx ctx, std::size_t w, coro::Scope& scope,
    std::atomic<bool>& failed) {
    auto task = fuse_worker(ctx, w);
    auto settled = co_await coro::settle(std::move(task));
    if (settled.error) {
        failed.store(true, std::memory_order_relaxed);
        scope.request_stop();
        auto failure = coro::fail_with(std::move(*settled.error));
        co_await failure;
    }
    if (settled.stopped) {
        if (failed.load(std::memory_order_relaxed))
            co_return dstd::Result<void>{};
        co_await coro::stop_here();
    }
    if (!*settled.value) {
        failed.store(true, std::memory_order_relaxed);
        scope.request_stop();
    }
    co_return std::move(*settled.value);
}

}  // namespace

coro::CoroTask<dstd::Result<ExportStats>> fuse(
    const ViewPlan& plan, const ViewDefinition& vdef_in,
    dstd::Span<Fold* const> folds, dftracer::utils::dstd::StringIntern& intern,
    const CoverageSet* covered, std::uint64_t limit, DynamicPrune* dyn_prune,
    coro::AsyncSemaphore* gate) {
    // Folds that all drop metadata records need no chunk read for them.
    ViewDefinition vdef = vdef_in;
    if (std::none_of(folds.begin(), folds.end(),
                     [](const Fold* f) { return f->wants_metadata(); })) {
        vdef.include_metadata = false;
    }
    if (vdef.by_path &&
        std::any_of(folds.begin(), folds.end(),
                    [](const Fold* f) { return f->reads_every_field(); })) {
        vdef.paths.clear();
        vdef.path_fields.clear();
    }
    std::uint64_t skipped = 0;
    auto gathered = co_await gather_units(plan, vdef, skipped);
    if (!gathered) co_return gathered.error();
    auto units = std::move(*gathered);
    const std::uint64_t cap =
        limit > 0 ? limit : std::numeric_limits<std::uint64_t>::max();
    std::atomic<std::uint64_t> produced{0};

    ExportStats st;
    st.chunks_scanned = units.size();
    if (units.empty() || folds.empty()) {
        st.chunks_skipped = skipped;
        const CoverageSet none;
        for (auto* f : folds) {
            auto finished = co_await f->finalize(none);
            if (!finished.has_value()) co_return finished.error();
        }
        co_return counted(plan, st);
    }

    bool any_needs_args = false;
    bool any_wants_raw = false;
    bool any_wants_fold_event = false;
    bool any_wants_schema = false;
    bool all_want_schema = true;
    bool skip_never_indexed = true;
    for (auto* f : folds) {
        any_needs_args |= f->needs_args();
        any_wants_schema |= f->wants_schema();
        all_want_schema &= f->wants_schema();
        skip_never_indexed &= !f->reads_never_indexed();
        if (f->wants_raw())
            any_wants_raw = true;
        else
            any_wants_fold_event = true;
    }

    dstd::Vector<dstd::String> extra_fields = extra_capture_fields(plan);
    // Fold-declared captures (nested fields a fold resolves itself) merged in.
    for (auto* f : folds)
        for (const dstd::String& c : f->extra_captures()) {
            bool seen = false;
            for (const dstd::String& e : extra_fields)
                if (e == c) {
                    seen = true;
                    break;
                }
            if (!seen) extra_fields.push_back(c);
        }
    if (any_needs_args && !vdef.by_path) drop_decoded_args(extra_fields);
    order_captures(extra_fields);

    // Coarse fan-out: one worker coroutine per runtime slot draining the shared
    // unit queue, so under the elastic runtime live threads grow toward the
    // cap.
    auto nworkers =
        std::min<std::size_t>(units.size(), common::available_parallelism());
    // Bound bytes decoded concurrently so a scan cannot OOM the box. Always on:
    // an explicit memory_budget() or a RAM-fraction default. Workers park when
    // full, so a generous budget never throttles.
    const std::size_t scan_budget =
        common::compute_memory_budget(plan.memory_budget);
    // An ordered worker owns a decoder before it takes a sequence number.
    // A later unit cannot take the last decoder from the head.
    if (gate) {
        for (const auto& unit : units) {
            const auto fit =
                scan_budget / unit_reserve_bytes(unit, all_want_schema);
            if (fit < nworkers) nworkers = fit ? fit : 1;
            if (nworkers == 1) break;
        }
    }
    const memory::JobBudgetScope idle_budget(scan_budget);
    coro::AsyncSemaphore budget_sem(scan_budget);
    std::atomic<std::size_t> next_unit{0};
    dstd::Vector<ScanCounts> counts_v(nworkers);
    dstd::Vector<CoverageSet> covered_v(nworkers);
    // Per-worker slice of every fold, owned here so a slice outlives the
    // coroutine that filled it; merged into the shared folds after the join.
    dstd::Vector<dstd::Vector<dstd::UniquePtr<Fold>>> fslice(nworkers);
    for (std::size_t w = 0; w < nworkers; ++w)
        for (auto* f : folds) fslice[w].push_back(f->slice());

    FuseWorkerCtx ctx{fslice,
                      units,
                      next_unit,
                      produced,
                      cap,
                      plan,
                      vdef,
                      intern,
                      covered,
                      budget_sem,
                      counts_v,
                      covered_v,
                      extra_fields,
                      any_needs_args,
                      any_wants_raw,
                      any_wants_fold_event,
                      any_wants_schema,
                      all_want_schema,
                      skip_never_indexed,
                      dyn_prune,
                      gate};
    std::atomic<bool> failed{false};
    auto fused = co_await coro::with_scope(
        [&](coro::Scope& scope) -> coro::CoroTask<dstd::Result<void>> {
            dstd::Vector<coro::SpawnFuture<dstd::Result<void>>> workers;
            workers.reserve(nworkers);
            for (std::size_t w = 0; w < nworkers; ++w)
                workers.push_back(
                    scope.spawn_future([&ctx, &scope, &failed, w]() {
                        return fuse_worker_guarded(ctx, w, scope, failed);
                    }));
            auto results = co_await coro::when_all(std::move(workers));
            std::size_t first_error = results.size();
            for (std::size_t i = 0; i < results.size(); ++i) {
                if (first_error == results.size() && !results[i].has_value())
                    first_error = i;
                else
                    results[i].discard();
            }
            if (first_error != results.size())
                co_return results[first_error].error();
            co_return dstd::Result<void>{};
        });
    if (!fused) co_return fused.error();

    for (std::size_t w = 0; w < nworkers; ++w)
        for (std::size_t k = 0; k < folds.size(); ++k)
            if (auto merged = folds[k]->merge(*fslice[w][k]); !merged)
                co_return merged.error();

    const std::uint64_t dyn_skipped = dyn_prune ? dyn_prune->skipped() : 0;
    st.chunks_skipped = skipped + dyn_skipped;

    CoverageSet scanned;
    for (auto& c : covered_v) scanned.absorb(std::move(c));

    // A file is whole only if nothing was pruned (statically or by a
    // narrow() call mid-scan) and every unit of it sealed.
    if (skipped == 0 && dyn_skipped == 0) scanned.add_whole_files(units);

    for (auto* f : folds) {
        auto finished = co_await f->finalize(scanned);
        if (!finished.has_value()) co_return finished.error();
    }

    for (const auto& c : counts_v) c.add_to(st);
    st.truncated = produced.load(std::memory_order_relaxed) >= cap;
    co_return counted(plan, st);
}

}  // namespace dftracer::utils::trace::views::detail
