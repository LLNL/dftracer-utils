// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/null_row.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/hash_combine.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <numeric>
#include <ranges>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr const char* DEFAULT_SUFFIX = "_right";

bool keeps_unmatched_left(JoinHow how) {
    return how == JoinHow::Left || how == JoinHow::Outer;
}

bool keeps_unmatched_right(JoinHow how) {
    return how == JoinHow::Right || how == JoinHow::Outer;
}

bool left_only(JoinHow how) {
    return how == JoinHow::Semi || how == JoinHow::Anti;
}

bool by_value(JoinHow how) {
    return how == JoinHow::Lookup || how == JoinHow::Nest;
}

bool is_float(TypeId t) {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

// The value key of row `r` over `keys`; false when a part has none.
bool value_key(dstd::String& out, dstd::Span<const Series> keys,
               std::int64_t r) {
    out.clear();
    for (const Series& k : keys)
        if (!dataframe::query::append_cell_key(out, k, r)) return false;
    return true;
}

// Whether each value of `key` that is not null has a value key, and equal keys
// mean equal values.
bool has_value_key(const Series& key) {
    switch (key.type()) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float16:
        case TypeId::Float32:
        case TypeId::Float64:
            return true;
        case TypeId::String:
        case TypeId::LargeString:
            return !key.is_json();
        default:
            return false;
    }
}

// A key column as KeyView reads it: FLAT, or text VIEW kept as it is (a
// frame filter's view of one too).
bool reads_flat(const Series& c) {
    return c.encoding() == Encoding::Flat ||
           (c.encoding() == Encoding::View && is_string_column(*c.handle()));
}

Series flat(const Series& in) {
    const Series c = view_rows(in);
    return reads_flat(c) ? c.share() : materialize(c);
}

template <class Name>
std::int64_t index_of(dstd::Span<const Name> names, dstd::StringView name) {
    for (std::size_t i = 0; i < names.size(); ++i)
        if (dstd::StringView{names[i]} == name)
            return static_cast<std::int64_t>(i);
    return -1;
}

dstd::SharedString shared_name(const dstd::SharedString& name) { return name; }
dstd::SharedString shared_name(dstd::StringView name) {
    return dstd::SharedString{name};
}

std::size_t index_bytes(JoinIndex index, std::size_t rows) {
    return index.slots
               ? index.slots * sizeof(std::int64_t)
               : dstd::hash_map_bytes<std::uint64_t, std::int64_t>(rows);
}

JoinIndex choose_index(dstd::Span<const DataFrame> parts,
                       dstd::Span<const dstd::String> keys, bool nulls_equal,
                       std::size_t rows) {
    if (nulls_equal || keys.size() != 1 || rows == 0) return {};
    const auto limit = dstd::bits::add_sat<std::size_t>(
        dstd::bits::mul_sat<std::size_t>(rows, 4), 1024);
    std::uint64_t lo = ~std::uint64_t{0}, hi = 0;
    TypeId type = TypeId::Unknown;
    for (const DataFrame& part : parts) {
        const auto at = index_of<dstd::SharedString>(part.names, keys[0]);
        if (at < 0) return {};
        const Series& key = part.columns[static_cast<std::size_t>(at)];
        if (type == TypeId::Unknown) type = key.type();
        if (key.type() != type ||
            (type != TypeId::Int64 && type != TypeId::Uint64))
            return {};
        const dftu_series& h = *key.handle();
        const auto* data = key.data<std::uint64_t>();
        for (std::int64_t i = 0; i < h.length; ++i) {
            std::uint64_t value;
            if (data) {
                if (!own_valid(h, i)) continue;
                value = data[i];
            } else {
                dstd::StringView bytes;
                if (!key_at(&h, i, sizeof(value), false, bytes)) continue;
                std::memcpy(&value, bytes.data(), sizeof(value));
            }
            lo = std::min(lo, value);
            hi = std::max(hi, value);
        }
        // Compared before one is added: the bits of -1 and 0 span 2^64.
        if (hi >= lo && hi - lo >= limit) return {};
    }
    if (hi < lo) return {};
    return {lo, static_cast<std::size_t>(hi - lo + 1)};
}

bool can_skip_hashes(JoinIndex index, JoinHow how) {
    // Under a hard cap the direct table can still fall back to a hash map.
    return index.slots == 1 && how != JoinHow::Lookup &&
           memory::explicit_hard_cap() == 0;
}

std::size_t build_row_bytes(std::size_t rows, JoinHow how, JoinIndex index) {
    if (can_skip_hashes(index, how))
        return dstd::bits::mul_sat(
            rows, sizeof(std::int64_t) + keeps_unmatched_right(how));
    // Hash, null flag and chain link. Lookup replaces the first two with
    // one conflict index after the build.
    const std::size_t per_row =
        how == JoinHow::Cross
            ? 0
            : 2 * sizeof(std::int64_t) + 1 + keeps_unmatched_right(how);
    return dstd::bits::mul_sat(rows, per_row);
}

dstd::Vector<KeyView> key_views(dstd::Span<const Series> keys,
                                bool nulls_equal = false) {
    dstd::Vector<KeyView> out;
    out.reserve(keys.size());
    for (const Series& k : keys) {
        out.emplace_back(k);
        out.back().null_safe = nulls_equal;
    }
    return out;
}

bool any_null(dstd::Span<const KeyView> keys, std::int64_t i) {
    for (const KeyView& k : keys)
        if (!k.null_safe && k.is_null(i)) return true;
    return false;
}

std::uint64_t row_hash(dstd::Span<const KeyView> keys, std::int64_t i) {
    if (keys.size() == 1) return keys[0].hash(i);
    std::size_t h = 0;
    for (const KeyView& k : keys)
        dftracer::utils::dstd::hash_combine(
            h, static_cast<std::size_t>(k.hash(i)));
    return h;
}

bool rows_equal(dstd::Span<const KeyView> a, std::int64_t i,
                dstd::Span<const KeyView> b, std::int64_t j) {
    for (std::size_t k = 0; k < a.size(); ++k)
        if (!a[k].equals(i, b[k], j)) return false;
    return true;
}

// The key hash per row, built in parallel; a row with a null key is
// reported through `null_row` and gets no hash.
dstd::Vector<std::uint64_t> build_hashes(dstd::Span<const KeyView> keys,
                                         std::int64_t n,
                                         dstd::Vector<std::uint8_t>& null_row) {
    dstd::Vector<std::uint64_t> out(static_cast<std::size_t>(n));
    null_row.assign(static_cast<std::size_t>(n), 0);
    parallel_for(n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            if (any_null(keys, i)) {
                null_row[static_cast<std::size_t>(i)] = 1;
                continue;
            }
            out[static_cast<std::size_t>(i)] = row_hash(keys, i);
        }
    });
    return out;
}

std::atomic<std::uint64_t> g_probe_pauses{0};

// The most a listed pair takes with 32-bit rows: two in a chunk's lists, which
// can hold twice the pairs that leave, and two in the joined lists. The step
// that grows a list holds its old one instead of the joined lists.
constexpr std::uint64_t PAIR_BYTES = 6 * sizeof(std::int32_t);
// Left rows a probe thread takes at once.
constexpr std::int64_t PROBE_GRAIN = std::int64_t{1} << 15;
// What a text or nested cell takes besides its values: an offset, a view and
// its validity.
constexpr std::size_t VIEW_BYTES = 16;
constexpr std::size_t VARYING_CELL_BYTES = 8 + VIEW_BYTES + 1;

std::size_t null_cell_bytes(const Series& c) {
    const bool fills =
        c.type() == TypeId::Struct || c.type() == TypeId::FixedSizeList;
    return fills ? null_row_bytes(c.data_type()) : 0;
}

// The value bytes of row `r` of `c`, in any layout, once gathered FLAT. None
// for a null that `c` does not hold as a FLAT row.
dstd::Optional<std::size_t> cell_bytes(const dftu_series& c, std::int64_t r) {
    using Bytes = dstd::Optional<std::size_t>;
    auto child_bytes = [](const dftu_series& child, std::int64_t i) {
        if (const auto bytes = cell_bytes(child, i)) return *bytes;
        return null_cell_bytes(Series{dftu_series_share(&child)});
    };
    return at_cell(&c, r, [&](const Series& leaf, std::int64_t i) -> Bytes {
        const dftu_series& h = *leaf.handle();
        if (const auto width = byte_width(h.type, h.fixed_size()))
            return *width;
        const TypeId narrow = narrow_varwidth_type(h.type);
        if (narrow == TypeId::String || narrow == TypeId::Binary)
            return leaf.string_at(i).size();
        std::size_t total = 0;
        if (h.type == TypeId::Struct) {
            for (const dftu_nested& f : h.nested)
                total += VARYING_CELL_BYTES + child_bytes(*f.series, i);
            return total;
        }
        auto piece = nested_whole(h);
        if (!piece || piece->num_children() == 0) return std::size_t{0};
        const dftu_series& child = piece->child(0);
        const ValueRange values = piece->values_of(i);
        const auto width = byte_width(child.type, child.fixed_size());
        if (width)
            return static_cast<std::size_t>(values.hi - values.lo) *
                   (sizeof(std::int64_t) + *width + 1);
        for (std::int64_t v = values.lo; v < values.hi; ++v)
            total += sizeof(std::int64_t) + VARYING_CELL_BYTES +
                     child_bytes(child, v);
        return total;
    });
}

// What the rows of some columns take once gathered FLAT.
struct RowSizer {
    struct Other {
        const dftu_series* column;
        std::size_t null_bytes;
    };
    std::size_t fixed = 0;
    // What a null row takes besides `fixed`.
    std::size_t nulls = 0;
    dstd::Vector<KeyView> text;
    dstd::Vector<Other> others;

    void add(const Series& c) {
        const dftu_series& h = *c.handle();
        // A take through one of these resolves its rows first.
        if (h.encoding == Encoding::Selection ||
            h.encoding == Encoding::Constant)
            fixed += sizeof(std::int64_t);
        if (const auto width = byte_width(h.type, h.fixed_size())) {
            fixed += *width + 1;
            return;
        }
        fixed += VARYING_CELL_BYTES;
        const TypeId narrow = narrow_varwidth_type(h.type);
        if ((narrow == TypeId::String || narrow == TypeId::Binary) &&
            (h.encoding == Encoding::Flat || h.encoding == Encoding::View)) {
            text.emplace_back(c);
            return;
        }
        others.push_back({&h, null_cell_bytes(c)});
        nulls += others.back().null_bytes;
    }
    bool varies() const { return !text.empty() || !others.empty(); }
    bool empty() const { return fixed == 0; }
    // Row `r`, or the null row that -1 gathers.
    std::size_t at(std::int64_t r) const {
        if (r < 0) return fixed + nulls;
        std::size_t total = fixed;
        for (const KeyView& k : text) total += k.bytes(r).size();
        for (const Other& o : others)
            total += cell_bytes(*o.column, r).value_or(o.null_bytes);
        return total;
    }
    std::size_t sum(dstd::Span<const std::int64_t> rows) const {
        if (!varies()) return fixed * rows.size();
        std::size_t total = 0;
        for (const std::int64_t r : rows) total += at(r);
        return total;
    }
    struct Spread {
        std::size_t total = 0;
        std::size_t widest = 0;
    };
    Spread spread(std::int64_t rows) const {
        if (!varies()) return {fixed * static_cast<std::size_t>(rows), fixed};
        return parallel_reduce<Spread>(
            rows, PROBE_GRAIN, Spread{},
            [&](std::int64_t b, std::int64_t e) {
                Spread s;
                for (std::int64_t r = b; r < e; ++r) {
                    const std::size_t one = at(r);
                    s.total += one;
                    s.widest = std::max(s.widest, one);
                }
                return s;
            },
            [](Spread a, Spread b) {
                return Spread{a.total + b.total, std::max(a.widest, b.widest)};
            });
    }
};

// One side of a join output, sized by how it leaves: `copied` when some rows
// leave, or `shared` when all do, in order. A slice copies the nested columns
// only. A shared FLAT column takes nothing, and one in another layout takes
// what the reader of the output makes FLAT.
struct SideSizer {
    RowSizer copied;
    RowSizer shared;
    void add(const Series& c, bool sliced = false) {
        const bool is_flat = c.encoding() == Encoding::Flat;
        if (!sliced || !is_flat || is_nested(c.type())) copied.add(c);
        if (!is_flat) shared.add(c);
    }
};

// Whether `idx` is every one of the rows [0, rows) in order, so that a gather
// shares the column.
template <class Idx>
bool every_row(dstd::Span<const Idx> idx, std::int64_t rows) {
    if (static_cast<std::int64_t>(idx.size()) != rows) return false;
    // A block has no early exit, so its loop runs in SIMD.
    constexpr std::size_t BLOCK = 1024;
    for (std::size_t b = 0; b < idx.size(); b += BLOCK) {
        const std::size_t e = std::min(idx.size(), b + BLOCK);
        Idx off = 0;
        for (std::size_t i = b; i < e; ++i) off |= idx[i] ^ static_cast<Idx>(i);
        if (off != 0) return false;
    }
    return true;
}

// Whether a gather of `idx` reads each chunk once and in turn. A null row, -1,
// does not break the order.
template <class Idx>
bool is_ordered(dstd::Span<const Idx> idx) {
    bool ordered = true;
    Idx last = 0;
    for (const Idx r : idx) {
        ordered &= r < 0 || r >= last;
        last = std::max(last, r);
    }
    return ordered;
}

// A text chunk that a gather reads in place beside chunks of other layouts.
bool is_plain_text(const dftu_series& h) {
    const dftu_series& values =
        h.encoding == Encoding::Dictionary && h.child() ? *h.child() : h;
    return values.encoding == Encoding::Flat ||
           values.encoding == Encoding::View;
}

// About the most that joining the chunks of `c` takes: an expanded chunk and
// the joined column, each with a view or an index a row, and the tables that
// merge dictionaries.
std::size_t chunk_join_bytes(const Series& c) {
    constexpr std::size_t COPIES = 2;
    constexpr std::size_t ROW_BYTES = 16;
    constexpr std::size_t ENTRY_BYTES = 128;
    const auto& chunks = c.handle()->nested;
    const TypeId narrow = narrow_varwidth_type(c.type());
    // Text joins as views, but for value buffers too large for them.
    const bool views = (narrow == TypeId::String || narrow == TypeId::Binary) &&
                       std::ranges::all_of(chunks, [](const dftu_nested& n) {
                           return fits_view(*n.series);
                       });
    const auto entries_of = [](const dftu_nested& n) {
        return n.series->encoding == Encoding::Dictionary
                   ? n.series->child().get()
                   : nullptr;
    };
    const dftu_series* const one =
        chunks.empty() ? nullptr : entries_of(chunks[0]);
    const bool codes_only =
        one && views && narrow == TypeId::String && !c.is_json() &&
        std::ranges::all_of(chunks, [&](const dftu_nested& n) {
            const dftu_series* const entries = entries_of(n);
            return entries && keeps_dictionary(*one, *entries);
        });
    std::size_t need = 0;
    for (const dftu_nested& n : chunks) {
        const auto rows = static_cast<std::size_t>(n.series->length);
        need += COPIES * rows * ROW_BYTES;
        const dftu_series* const h = entries_of(n);
        if (h && codes_only) continue;
        if (h && !views) {
            // Each row takes a copy of its entry. The sizer reads the column
            // that it is given.
            const Series chunk{dftu_series_share(n.series.get())};
            RowSizer sizer;
            sizer.add(chunk);
            need += COPIES * sizer.spread(n.series->length).total;
            if (h->encoding == Encoding::Flat) continue;
        }
        need += COPIES * spill::flat_bytes(
                             Series{dftu_series_share(h ? h : n.series.get())});
        if (h) need += static_cast<std::size_t>(h->length) * ENTRY_BYTES;
    }
    return need;
}

struct Fit {
    std::size_t pairs = 0;
    std::size_t bytes = 0;
};

// The first of `pairs` pairs whose rows take at most `limit` bytes, one pair
// at least. `left_at` gives the left row of a pair.
template <class LeftAt, class Idx>
Fit fit_pairs(const RowSizer& left, const RowSizer& right, LeftAt left_at,
              dstd::Span<const Idx> right_idx, std::size_t pairs,
              std::size_t limit) {
    Fit out;
    if (!left.varies() && !right.varies()) {
        const std::size_t pair = left.fixed + right.fixed;
        out.pairs =
            pair == 0 ? pairs
                      : std::min(pairs, std::max<std::size_t>(limit / pair, 1));
        out.bytes = out.pairs * pair;
        return out;
    }
    std::int64_t row = -1;
    std::size_t row_bytes = 0;
    for (; out.pairs < pairs; ++out.pairs) {
        if (const std::int64_t l = left_at(out.pairs);
            l != row && !left.empty()) {
            row = l;
            row_bytes = left.at(row);
        }
        const std::size_t pair =
            row_bytes + (right.empty() ? 0 : right.at(right_idx[out.pairs]));
        if (out.pairs > 0 && out.bytes + pair > limit) break;
        out.bytes += pair;
    }
    return out;
}

// Asks `bytes` of the run's pool under the hard cap the caller set, and holds
// them in `room`. True when there is no such cap.
bool admit(memory::Reservation& room, std::size_t bytes) {
    if (memory::explicit_hard_cap() == 0) return true;
    room.release();
    room = memory::detail::current_pool().try_reserve(bytes);
    return static_cast<bool>(room);
}

// The bytes one output may gather: `bytes`, or less under a hard cap the caller
// set.
std::uint64_t capped_share(std::uint64_t bytes) {
    const std::size_t cap = memory::explicit_hard_cap();
    return cap == 0 || bytes == memory::NO_SPILL_BUDGET
               ? bytes
               : std::min<std::uint64_t>(bytes, cap / share::OUTPUT);
}

// The pairs to list at most after a probe that gave `gave`: twice that, so
// the work follows the pairs that leave, and it grows again when they fit.
std::int64_t grown_from(std::int64_t gave, std::int64_t most) {
    return gave > 0 ? std::min(most, dstd::bits::mul_sat<std::int64_t>(gave, 2))
                    : most;
}

dstd::Error no_room(std::size_t bytes) {
    return dstd::Error::from_format<"join: no memory for {} bytes of rows">(
        dstd::Condition::OutOfMemory, bytes);
}

dstd::Error no_index_room(std::size_t bytes) {
    return dstd::Error::from_format<
        "join: no memory for {} bytes to index the right rows">(
        dstd::Condition::OutOfMemory, bytes);
}

// What a cast of `h` to the offset width of `type` writes: the offsets, and
// the text of a column that it reads FLAT first.
std::size_t offset_cast_bytes(const dftu_series& h, TypeId type) {
    std::size_t need = 0;
    if (h.is_chunked()) {
        for (const dftu_nested& chunk : h.nested)
            need += offset_cast_bytes(*chunk.series, type);
        return need;
    }
    if (h.is_flat_dictionary()) return offset_cast_bytes(*h.child(), type);
    if (h.encoding != Encoding::Flat)
        need = spill::flat_bytes(Series{dftu_series_share(&h)});
    const std::size_t width =
        is_wide_offset_type(type) ? sizeof(std::int64_t) : sizeof(std::int32_t);
    return dstd::bits::add_sat(
        need, (static_cast<std::size_t>(h.length) + 1) * width);
}

// Whether `h` holds its values in `nested` as they are, and not the chunks or
// the base of another layout.
bool holds_fields(const dftu_series& h) {
    return h.encoding == Encoding::Flat || h.encoding == Encoding::Constant;
}

// The declared types of the columns of a frame or the parts of a column. A name
// that is there twice gives each its own type: its first column takes the first
// field of that name, in any order of the names.
class DeclaredTypes {
   public:
    DeclaredTypes(dstd::Span<const Field> fields, bool by_name)
        : fields_(fields), by_name_(by_name) {}

    // Null when no field of `name` is left.
    const DataType* next(dstd::StringView name) {
        if (!firsts_) {
            if (first_ == fields_.size()) return nullptr;
            if (!by_name_ || fields_[first_].name == name)
                return &fields_[first_++].type;
            list_names();
        }
        const auto it = firsts_->find(name);
        if (it == firsts_->end() || it->second == fields_.size())
            return nullptr;
        const std::size_t i = it->second;
        it->second = later_[i];
        return &fields_[i].type;
    }

   private:
    // From the first column out of order on, so each column is found in one
    // step also beside many absent fields.
    void list_names() {
        firsts_.emplace();
        later_.resize(fields_.size());
        for (std::size_t i = fields_.size(); i-- > first_;) {
            const auto [it, added] = firsts_->try_emplace(fields_[i].name, i);
            later_[i] = added ? fields_.size() : it->second;
            it->second = i;
        }
    }

    dstd::Span<const Field> fields_;
    std::size_t first_ = 0;  // all fields before it are taken
    // The first field of each name that is not taken, and for each field the
    // next one of its name. fields_.size() is none.
    dstd::Optional<dstd::HashMap<dstd::StringView, std::size_t>> firsts_;
    dstd::Vector<std::size_t> later_;
    bool by_name_;
};

// The declared types of the parts of a column of `type`. Only a struct has
// names to go by: Arrow lets a list and the entries of a map name theirs as
// they like.
DeclaredTypes parts_of(const DataType& type, bool map_entries) {
    return {type.fields, type.id == TypeId::Struct && !map_entries};
}

// Whether `h`, or a column inside it, has offsets of another width than `type`.
// `map_entries` when it is the entries of a map.
bool offsets_differ(const dftu_series& h, const DataType& type,
                    bool map_entries = false) {
    if (same_offset_family(h.type, type.id)) return true;
    if (h.type != type.id || type.fields.empty()) return false;
    if (!holds_fields(h))
        return std::ranges::any_of(h.nested, [&](const dftu_nested& part) {
            return offsets_differ(*part.series, type, map_entries);
        });
    DeclaredTypes declared = parts_of(type, map_entries);
    for (const dftu_nested& part : h.nested) {
        const DataType* want = declared.next(part.name);
        if (want != nullptr &&
            offsets_differ(*part.series, *want, type.id == TypeId::Map))
            return true;
    }
    return false;
}

// `c` with the offsets that differ at the widths of `type`, and all else
// shared. `name` is the column that an error names.
dstd::Result<Series> with_offsets_of(const Series& c, const DataType& type,
                                     dstd::StringView name,
                                     bool map_entries = false) {
    const bool capped = memory::explicit_hard_cap() != 0;
    Series out = c.share();
    if (same_offset_family(c.type(), type.id)) {
        auto room =
            join_room(capped ? offset_cast_bytes(*c.handle(), type.id) : 0);
        if (!room) return room.error();
        out = c.cast(type.id);
        if (!out.valid())
            return invalid_argument<
                "join: the text of column '{}' is too large for its {} type; "
                "cast that column to {}">(name, type_name(type.id),
                                          type_name(c.type()));
    }
    if (!offsets_differ(*out.handle(), type, map_entries)) return out;
    if (!holds_fields(*out.handle())) {
        auto room = join_room(capped ? spill::flat_bytes(out) : 0);
        if (!room) return room.error();
        out = out.materialize();
        if (!out.valid() || !holds_fields(*out.handle()))
            return invalid_argument<
                "join: column '{}' cannot take the offsets of its type">(name);
    }
    const bool map = type.id == TypeId::Map;
    DeclaredTypes declared = parts_of(type, map_entries);
    for (dftu_nested& field : out.handle()->nested) {
        const DataType* want = declared.next(field.name);
        if (want == nullptr || !offsets_differ(*field.series, *want, map))
            continue;
        auto typed = with_offsets_of(
            Series{dftu_series_share(field.series.get())}, *want, name, map);
        if (!typed) return typed.error();
        field.series = adopt_series(typed->release());
    }
    return out;
}

using RowsByKey = dstd::StringViewMap<dstd::Vector<std::int64_t>>;

// The rows [0, n) of `keys` by their value key, with room asked for each block
// before it is taken.
dstd::Result<RowsByKey> rows_by_key_in_room(dstd::Span<const Series> keys,
                                            std::int64_t n) {
    // Small blocks share one request.
    constexpr std::size_t STEP = std::size_t{64} << 10;
    constexpr std::size_t BLOCK = 16;
    memory::Reservation room;
    std::size_t left = 0;
    std::size_t asked = 0;
    const auto has_room = [&](std::size_t bytes) {
        if (bytes > left) {
            left = 0;
            asked = std::max(bytes, STEP);
            if (!admit(room, asked)) return false;
            left = asked;
        }
        left -= bytes;
        return true;
    };
    // Grows full `entries` to twice their size, or by less when the old and the
    // new block have no room side by side.
    const auto grow = [&](auto& entries) {
        const std::size_t size = entries.size();
        for (std::size_t more = std::max<std::size_t>(size, 1); more > size / 8;
             more /= 2) {
            const std::size_t to =
                std::min(static_cast<std::size_t>(n), size + more);
            // The buckets of a table grow after its old entries leave, and take
            // less than those did.
            if (!has_room(to * sizeof(*entries.begin()) + BLOCK)) continue;
            entries.reserve(to);
            // A block of its own is taken now and must not count twice.
            if (left == 0) room.release();
            return true;
        }
        return false;
    };
    RowsByKey out;
    const std::size_t inline_key = dstd::String{}.capacity();
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        if (!value_key(key, keys, r)) continue;
        auto it = out.find(key);
        if (it == out.end()) {
            if (out.size() == out.values().capacity() && !grow(out))
                return no_index_room(asked);
            if (key.size() > inline_key && !has_room(key.size() + BLOCK))
                return no_index_room(asked);
            it = out.try_emplace(key).first;
        }
        dstd::Vector<std::int64_t>& rows = it->second;
        if (rows.size() == rows.capacity() && !grow(rows))
            return no_index_room(asked);
        rows.push_back(r);
    }
    return out;
}

// Whether a merge of `parts` keeps the one dictionary under column `c` of each,
// so that only the codes copy.
bool shares_dictionary(dstd::Span<const DataFrame> parts, std::size_t c) {
    const auto entries_of = [&](const DataFrame& f) -> const dftu_series* {
        if (c >= f.columns.size() || f.names[c] != parts.front().names[c])
            return nullptr;
        const dftu_series& h = *f.columns[c].handle();
        const bool joins = h.encoding == Encoding::Dictionary && !h.json();
        return joins && is_string_column(h) ? h.child().get() : nullptr;
    };
    const dftu_series* const one = entries_of(parts.front());
    return one && std::ranges::all_of(parts, [&](const DataFrame& f) {
               const dftu_series* const other = entries_of(f);
               return other && keeps_dictionary(*one, *other);
           });
}

dstd::Vector<Field> fields_of(const DataFrame& f) {
    dstd::Vector<Field> out;
    out.reserve(f.names.size());
    for (std::size_t c = 0; c < f.names.size(); ++c)
        out.push_back(Field{dstd::String{f.names[c].view()},
                            f.columns[c].data_type(), true});
    return out;
}

}  // namespace

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_join_pairs_listed{0};
std::atomic<std::uint64_t> g_join_list_bytes{0};
#endif

dstd::Result<memory::Reservation> join_room(std::size_t bytes) {
    memory::Reservation room;
    if (!admit(room, bytes)) return no_room(bytes);
    return room;
}

dstd::Result<void> match_offsets(DataFrame& frame,
                                 dstd::Span<const Field> fields) {
    DeclaredTypes declared(fields, true);
    for (std::size_t c = 0; c < frame.columns.size(); ++c) {
        const dstd::StringView name = frame.names[c].view();
        const DataType* want = declared.next(name);
        if (want == nullptr ||
            !offsets_differ(*frame.columns[c].handle(), *want))
            continue;
        auto typed = with_offsets_of(frame.columns[c], *want, name);
        if (!typed) return typed.error();
        frame.columns[c] = std::move(*typed);
    }
    return {};
}

std::size_t gathered_bytes(dstd::Span<const Series> columns,
                           dstd::Span<const std::int64_t> picks) {
    RowSizer sizer;
    for (const Series& c : columns) sizer.add(c);
    return sizer.sum(picks);
}

dstd::Vector<std::size_t> gathered_row_bytes(dstd::Span<const Series> columns,
                                             std::int64_t rows) {
    RowSizer sizer;
    for (const Series& c : columns) sizer.add(c);
    dstd::Vector<std::size_t> out(static_cast<std::size_t>(rows), sizer.fixed);
    if (sizer.varies())
        parallel_for(rows, PROBE_GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t r = b; r < e; ++r)
                out[static_cast<std::size_t>(r)] = sizer.at(r);
        });
    return out;
}

std::uint64_t join_probe_pauses() {
    return g_probe_pauses.load(std::memory_order_relaxed);
}

bool valid_join_how(JoinHow how) noexcept {
    switch (how) {
        case JoinHow::Inner:
        case JoinHow::Left:
        case JoinHow::Right:
        case JoinHow::Outer:
        case JoinHow::Semi:
        case JoinHow::Anti:
        case JoinHow::Cross:
        case JoinHow::Lookup:
        case JoinHow::Nest:
            return true;
    }
    return false;
}

std::size_t join_build_peak(dstd::Span<const DataFrame> parts,
                            std::size_t column_bytes,
                            dstd::Span<const Field> left_fields,
                            dstd::Span<const dstd::String> left_on,
                            dstd::Span<const dstd::String> right_on,
                            JoinHow how, bool nulls_equal, JoinIndex& index) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t rows = 0;
    std::size_t copies = 0;
    std::size_t views = 0;
    std::size_t merge = 0;
    bool has_value_index = false;
    bool has_typed_overlap = false;
    std::size_t value_keys = 0;
    // The merge collects the codes and their validity, then copies them.
    constexpr std::size_t CODE_BYTES = 2 * sizeof(std::int32_t) + 1;
    dstd::Vector<bool> keeps_codes;
    for (std::size_t c = 0; parts.size() > 1 && c < parts[0].columns.size();
         ++c)
        keeps_codes.push_back(shares_dictionary(parts, c));
    for (const DataFrame& part : parts) {
        const auto n = static_cast<std::size_t>(part.num_rows());
        rows = add_sat(rows, n);
        if (parts.size() > 1) {
            for (std::size_t i = 0; i < part.columns.size(); ++i) {
                const Series& c = part.columns[i];
                if (is_string_column(*c.handle()) &&
                    c.encoding() != Encoding::Dictionary &&
                    fits_view(*c.handle()))
                    views = add_sat(views, mul_sat(n, VIEW_BYTES));
                else if (i < keeps_codes.size() && keeps_codes[i])
                    merge = add_sat(merge, mul_sat(n, CODE_BYTES));
                else
                    // The parts can share the column that a selection picks
                    // from, and the merge copies only the picked rows.
                    merge = add_sat(merge, c.encoding() == Encoding::Selection
                                               ? spill::flat_bytes(c)
                                               : spill::columns_bytes({&c, 1}));
            }
        }
        for (std::size_t k = 0; k < right_on.size(); ++k) {
            const auto at =
                index_of<dstd::SharedString>(part.names, right_on[k]);
            if (at < 0) continue;
            const Series& key = part.columns[static_cast<std::size_t>(at)];
            const auto& h = *key.handle();
            const bool is_view = h.encoding == Encoding::Selection &&
                                 !h.validity.block() && h.child() &&
                                 h.child()->encoding == Encoding::View;
            const bool needs_flat = !is_view && !reads_flat(key);
            const auto flat =
                needs_flat || by_value(how) ? spill::flat_bytes(key) : 0;
            if (needs_flat) copies = add_sat(copies, flat);
            if (is_view && parts.size() == 1)
                copies = add_sat(copies, mul_sat(n, VIEW_BYTES));
            if (!by_value(how)) continue;
            const auto left = std::find_if(
                left_fields.begin(), left_fields.end(), [&](const Field& f) {
                    return k < left_on.size() && f.name == left_on[k];
                });
            has_value_index = has_value_index || left == left_fields.end() ||
                              is_float(key.type()) ||
                              narrow_varwidth_type(left->type.id) !=
                                  narrow_varwidth_type(key.type());
            has_typed_overlap = has_typed_overlap || !has_value_key(key);
            value_keys = add_sat(value_keys, flat);
        }
    }
    if (!rows) return column_bytes;
    index = choose_index(parts, right_on, nulls_equal, rows);
    const std::size_t table = index_bytes(index, rows);
    std::size_t peak = add_sat(build_row_bytes(rows, how, index), table);
    if (has_value_index) {
        const std::size_t map =
            dstd::hash_map_bytes<dstd::String, dstd::Vector<std::int64_t>>(
                rows);
        // Each value group owns its row list. The typed index can stay
        // beside it for keys that have no value representation.
        const std::size_t lists = mul_sat(rows, 2 * sizeof(std::int64_t));
        std::size_t values = add_sat(add_sat(map, lists), value_keys);
        if (has_typed_overlap)
            values = add_sat(
                values, add_sat(table, mul_sat(rows, sizeof(std::int64_t))));
        if (how == JoinHow::Lookup)
            values = add_sat(values, mul_sat(rows, (has_typed_overlap ? 2 : 1) *
                                                       sizeof(std::int64_t)));
        peak = std::max(peak, values);
    }
    // Text views keep the buffers. Fixed-width copies replace their inputs.
    return add_sat(add_sat(column_bytes, views),
                   std::max(merge, add_sat(copies, peak)));
}

dstd::Result<void> check_join_key(TypeId type) {
    if (is_orderable_type(type)) return {};
    return invalid_argument<
        "join: key column type '{}' has no per-row value to key on">(
        type_name(type));
}

dstd::Result<HashJoin> HashJoin::make(DataFrame right,
                                      dstd::Vector<dstd::String> left_on,
                                      dstd::Vector<dstd::String> right_on,
                                      JoinHow how, dstd::String suffix,
                                      bool nulls_equal,
                                      dstd::Optional<JoinIndex> index) {
    if (!valid_join_how(how))
        return invalid_argument<"join: unknown join kind {}">(
            static_cast<int>(how));
    if (nulls_equal && (how == JoinHow::Cross || how == JoinHow::Lookup ||
                        how == JoinHow::Nest))
        return invalid_argument<
            "join: nulls_equal does not apply to a {} join">(
            how == JoinHow::Cross    ? "cross"
            : how == JoinHow::Lookup ? "lookup"
                                     : "nest");
    if (how == JoinHow::Cross) {
        left_on.clear();
        right_on.clear();
    } else {
        if (left_on.empty()) return invalid_argument<"join: no key columns">();
        if (left_on.size() != right_on.size())
            return invalid_argument<
                "join: left_on and right_on differ in length">();
    }
    if (how == JoinHow::Nest && suffix.empty())
        return invalid_argument<
            "join: a nest join names its list column with `suffix`">();
    for (const dstd::String& k : right_on) {
        const std::int64_t ri = index_of<dstd::SharedString>(right.names, k);
        if (ri < 0) return not_found<"join: no right column named {}">(k);
        DFTRACER_UTILS_TRY_VOID(
            check_join_key(right.columns[static_cast<std::size_t>(ri)].type()));
    }
    HashJoin out(std::move(right), std::move(left_on), std::move(right_on), how,
                 std::move(suffix), nulls_equal);
    if (!index)
        index = choose_index({&out.right_, 1}, out.right_on_, nulls_equal,
                             static_cast<std::size_t>(out.right_.num_rows()));
    auto built = out.build_index(*index);
    if (!built) return built.error();
    return out;
}

HashJoin::HashJoin(DataFrame right, dstd::Vector<dstd::String> left_on,
                   dstd::Vector<dstd::String> right_on, JoinHow how,
                   dstd::String suffix, bool nulls_equal)
    : right_(std::move(right)),
      left_on_(std::move(left_on)),
      right_on_(std::move(right_on)),
      how_(how),
      suffix_(suffix.empty() ? DEFAULT_SUFFIX : suffix),
      nulls_equal_(nulls_equal) {}

dstd::Result<void> HashJoin::build_index(JoinIndex index) {
    const std::int64_t n = right_.num_rows();
    const auto rows = static_cast<std::size_t>(n);
    // Under a hard cap each step asks for the bytes it is sure to take.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        RowSizer copied;
        for (const dstd::String& k : right_on_) {
            const Series c = view_rows(right_.columns[static_cast<std::size_t>(
                index_of<dstd::SharedString>(right_.names, k))]);
            if (!reads_flat(c)) copied.add(c);
        }
        const auto need = dstd::bits::add_sat(
            copied.spread(n).total, build_row_bytes(rows, how_, index));
        if (!admit(room, need)) return no_index_room(need);
    }
    right_keys_.reserve(right_on_.size());
    for (const dstd::String& k : right_on_) {
        const std::int64_t ri = index_of<dstd::SharedString>(right_.names, k);
        right_keys_.push_back(
            flat(right_.columns[static_cast<std::size_t>(ri)]));
    }

    if (keeps_unmatched_right(how_)) {
        right_matched_n_ = rows;
        right_matched_ =
            dstd::make_unique<std::atomic<std::uint8_t>[]>(right_matched_n_);
    }
    if (how_ == JoinHow::Cross) return dstd::Result<void>{};

    const dstd::Vector<KeyView> views = key_views(right_keys_, nulls_equal_);
    next_.assign(rows, -1);
    if (can_skip_hashes(index, how_)) {
        direct_base_ = index.base;
        direct_.assign(1, -1);
        for (std::int64_t i = n - 1; i >= 0; --i)
            if (!views[0].is_null(i))
                next_[static_cast<std::size_t>(i)] =
                    std::exchange(direct_[0], i);
        return {};
    }
    dstd::Vector<std::uint8_t> null_row;
    dstd::Vector<std::uint64_t> hashes = build_hashes(views, n, null_row);
    // These bytes are taken now, so the room for them must not count twice.
    room.release();

    // With no room for the array the hash table serves.
    if (index.slots && !admit(room, index_bytes(index, rows))) index = {};
    if (!index.slots) {
        const auto map_bytes = index_bytes(index, rows);
        if (!admit(room, map_bytes)) return no_index_room(map_bytes);
    }
    if (index.slots) {
        direct_base_ = index.base;
        direct_.assign(index.slots, -1);
        for (std::int64_t i = n - 1; i >= 0; --i) {
            if (null_row[static_cast<std::size_t>(i)]) continue;
            std::int64_t& slot = direct_[static_cast<std::size_t>(
                hashes[static_cast<std::size_t>(i)] - direct_base_)];
            if (slot >= 0) next_[static_cast<std::size_t>(i)] = slot;
            slot = i;
        }
    } else {
        first_.reserve(rows);
        // Insert back to front so each chain lists its rows in ascending
        // order.
        for (std::int64_t i = n - 1; i >= 0; --i) {
            if (null_row[static_cast<std::size_t>(i)]) continue;
            auto [it, inserted] =
                first_.try_emplace(hashes[static_cast<std::size_t>(i)], i);
            if (!inserted) {
                next_[static_cast<std::size_t>(i)] = it->second;
                it->second = i;
            }
        }
    }
    if (how_ == JoinHow::Lookup) {
        // The list takes less than these two.
        hashes = dstd::Vector<std::uint64_t>{};
        null_row = dstd::Vector<std::uint8_t>{};
        const std::size_t need = rows * sizeof(std::int64_t);
        if (!admit(room, need)) return no_index_room(need);
        find_conflicts(true, conflicts_);
    }
    return dstd::Result<void>{};
}

template <class Name>
dstd::Result<dstd::Vector<std::int64_t>> HashJoin::left_key_indices(
    dstd::Span<const Name> left_names) const {
    dstd::Vector<std::int64_t> idx;
    idx.reserve(left_on_.size());
    for (const dstd::String& k : left_on_) {
        const std::int64_t li = index_of(left_names, k);
        if (li < 0) return not_found<"join: no left column named {}">(k);
        idx.push_back(li);
    }
    return idx;
}

template <class Name>
std::int64_t HashJoin::shared_key_of(dstd::Span<const Name> left_names,
                                     std::size_t li) const {
    for (std::size_t p = 0; p < left_on_.size(); ++p)
        if (dstd::StringView{left_on_[p]} == dstd::StringView{left_names[li]} &&
            dstd::StringView{right_on_[p]} == dstd::StringView{left_names[li]})
            return static_cast<std::int64_t>(p);
    return -1;
}

dstd::Result<dstd::Vector<dstd::String>> HashJoin::out_names(
    dstd::Span<const dstd::String> left_names) const {
    return join_out_names<dstd::SharedString>(
        left_names, right_.names, left_on_, right_on_, how_, suffix_);
}

namespace {

template <class LeftName, class RightName>
JoinRightLayout right_layout(dstd::Span<const LeftName> left_names,
                             dstd::Span<const RightName> right_names,
                             dstd::Span<const dstd::String> left_on,
                             dstd::Span<const dstd::String> right_on,
                             JoinHow how, dstd::StringView suffix) {
    JoinRightLayout out;
    if (left_only(how)) return out;
    if (how == JoinHow::Nest) {
        for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
            out.keep.push_back(ri);
            out.names.push_back(shared_name(right_names[ri]));
            out.fills.push_back(-1);
        }
        return out;
    }
    if (how == JoinHow::Lookup) {
        for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
            if (std::find(right_on.begin(), right_on.end(), right_names[ri]) !=
                right_on.end())
                continue;
            out.keep.push_back(ri);
            out.names.push_back(shared_name(right_names[ri]));
            out.fills.push_back(index_of(left_names, right_names[ri]));
        }
        return out;
    }
    const dstd::StringView sfx =
        suffix.empty() ? dstd::StringView(DEFAULT_SUFFIX) : suffix;
    for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
        const dstd::StringView name{right_names[ri]};
        bool shared_key = false;
        for (std::size_t p = 0; p < right_on.size(); ++p)
            if (right_on[p] == name && left_on[p] == name) shared_key = true;
        if (shared_key) continue;
        out.keep.push_back(ri);
        if (index_of(left_names, name) >= 0) {
            dstd::String named{name};
            named += sfx;
            out.names.push_back(dstd::SharedString{std::move(named)});
        } else
            out.names.push_back(shared_name(right_names[ri]));
        out.fills.push_back(-1);
    }
    return out;
}

}  // namespace

template <class LeftName, class RightName>
dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const LeftName> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    if (left_on.size() != right_on.size())
        return invalid_argument<
            "join: left_on and right_on differ in length">();
    return right_layout(left_names, right_names, left_on, right_on, how,
                        suffix);
}

template <class RightName>
dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    for (const dstd::String& k : right_on)
        if (index_of(right_names, k) < 0)
            return not_found<"join: no right column named {}">(k);
    for (const dstd::String& k : left_on)
        if (index_of(left_names, k) < 0)
            return not_found<"join: no left column named {}">(k);
    dstd::Vector<dstd::String> out(left_names.begin(), left_names.end());
    if (how == JoinHow::Nest) {
        if (suffix.empty())
            return invalid_argument<
                "join: a nest join names its list column with `suffix`">();
        out.emplace_back(suffix);
        return out;
    }
    auto layout = join_right_layout(left_names, right_names, left_on, right_on,
                                    how, suffix);
    if (!layout) return layout.error();
    for (std::size_t i = 0; i < layout->names.size(); ++i)
        if (layout->fills[i] < 0) out.emplace_back(layout->names[i].view());
    return out;
}

template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::SharedString>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);

dstd::Result<dstd::Vector<Field>> join_out_fields(
    dstd::Span<const Field> left, dstd::Span<const Field> right,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    dstd::Vector<dstd::String> left_names;
    left_names.reserve(left.size());
    for (const Field& f : left) left_names.push_back(f.name);
    dstd::Vector<dstd::String> right_names;
    right_names.reserve(right.size());
    for (const Field& f : right) right_names.push_back(f.name);
    auto names = join_out_names<dstd::String>(left_names, right_names, left_on,
                                              right_on, how, suffix);
    if (!names) return names.error();
    for (std::size_t i = 0; i < left_on.size() && i < right_on.size(); ++i) {
        const auto& a =
            left[index_of<dstd::String>(left_names, left_on[i])].type;
        const auto& b =
            right[index_of<dstd::String>(right_names, right_on[i])].type;
        if (a.id == b.id && (a.time_unit() != b.time_unit() ||
                             a.timezone_id() != b.timezone_id() ||
                             a.decimal_scale() != b.decimal_scale()))
            return invalid_argument<
                "join: key '{}' has different units, zones or scales">(
                left_on[i]);
    }
    dstd::Vector<Field> out;
    out.reserve(left.size() + right.size());
    for (const Field& f : left) out.push_back(Field{f.name, f.type, true});
    if (how == JoinHow::Nest) {
        dstd::Vector<Field> members;
        for (const Field& f : right)
            members.push_back(Field{f.name, f.type, true});
        out.push_back(Field{dstd::String(suffix),
                            list_of(struct_of(std::move(members))), true});
        return out;
    }
    const JoinRightLayout layout = right_layout<dstd::String, dstd::String>(
        left_names, right_names, left_on, right_on, how, suffix);
    for (std::size_t i = 0; i < layout.keep.size(); ++i) {
        const Field f{dstd::String{layout.names[i].view()},
                      right[layout.keep[i]].type, true};
        if (layout.fills[i] >= 0)
            out[static_cast<std::size_t>(layout.fills[i])] = f;
        else
            out.push_back(f);
    }
    return out;
}

dstd::Result<DataFrame> HashJoin::probe(
    const DataFrame& left, dstd::Vector<std::uint8_t>* left_matched,
    std::int64_t left_base) {
    ProbePlace at;
    return probe_some(left, at, memory::NO_SPILL_BUDGET, left_matched,
                      left_base);
}

const RowSpread& HashJoin::right_spread(
    dstd::Span<const dstd::SharedString> left_names) {
    if (spread_) return *spread_;
    spread_.emplace();
    spread_->columns =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left_names, right_.names, left_on_, right_on_, how_, suffix_)
            .keep;
    RowSizer sizer;
    for (const std::size_t c : spread_->columns) sizer.add(right_.columns[c]);
    const std::int64_t rows = right_.num_rows();
    const RowSizer::Spread s = sizer.spread(rows);
    spread_->widest = std::max(s.widest, sizer.at(-1));
    spread_->mean =
        s.total / static_cast<std::size_t>(std::max<std::int64_t>(rows, 1));
    return *spread_;
}

dstd::Result<DataFrame> HashJoin::probe_some(
    const DataFrame& left, ProbePlace& at, std::uint64_t bytes,
    dstd::Vector<std::uint8_t>* left_matched, std::int64_t left_base) {
    bytes = capped_share(bytes);
    auto indices = left_key_indices<dstd::SharedString>(left.names);
    if (!indices) return indices.error();
    const dstd::Vector<std::int64_t>& key_idx = *indices;
    // A key view strides both sides by the left width.
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left.columns[static_cast<std::size_t>(key_idx[p])];
        const Series& rc = right_keys_[p];
        const std::int32_t lw = lc.handle()->fixed_size();
        const std::int32_t rw = rc.handle()->fixed_size();
        if (lc.type() == rc.type() && lw != rw)
            return invalid_argument<
                "join: key '{}' is {} bytes wide on the left but '{}' is {} "
                "on the right">(left_on_[p], lw, right_on_[p], rw);
    }
    if (by_value(how_)) {
        if (left_matched && how_ == JoinHow::Lookup)
            dstd::fatal("join: a lookup join cannot be probed block by block");
        return probe_values(left, key_idx, at, bytes, left_matched, left_base);
    }
    std::uint8_t* matched =
        left_matched ? left_matched->data() + left_base : nullptr;
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left.columns[static_cast<std::size_t>(key_idx[p])];
        const Series& rc = right_keys_[p];
        // Rows read back from a spill have the narrow type of a wide text.
        if (narrow_varwidth_type(lc.type()) != narrow_varwidth_type(rc.type()))
            return invalid_argument<
                "join: key '{}' is {} on the left but '{}' is {} on the "
                "right">(left_on_[p], type_name(lc.type()), right_on_[p],
                         type_name(rc.type()));
    }
    if (auto kept = keep_keys(left, key_idx, at); !kept) return kept.error();
    const dstd::Vector<Series>& left_keys = at.kept.keys.columns;

    const std::int64_t n = left.num_rows();
    const std::int64_t nright = right_.num_rows();
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const bool resumed = at.left > 0 || at.right >= 0;
    // The left rows from `at`; a probe that goes on takes one thread's share,
    // since a key with many matches fills the lists from its first rows.
    const std::int64_t from = at.left;
    const std::int64_t to = resumed ? std::min(n, from + PROBE_GRAIN) : n;
    // Probed in parallel: each chunk of left rows writes its own pair lists,
    // stitched in chunk order so the output stays in left order.
    const std::int64_t chunks = (to - from + PROBE_GRAIN - 1) / PROBE_GRAIN;
    constexpr std::int64_t FITS32 = std::numeric_limits<std::int32_t>::max();
    // A cross join lists two 64-bit rows once, which takes less.
    const bool narrow =
        how_ == JoinHow::Cross || (n < FITS32 && nright < FITS32);
    // The pairs to list at most: about what fills `bytes`, more when each left
    // row may leave once and share its columns.
    std::int64_t most = std::numeric_limits<std::int64_t>::max();
    memory::Reservation room;
    if (bounded) {
        if (!at.kept.mean)
            at.kept.mean =
                spill::columns_bytes(left.columns) /
                static_cast<std::size_t>(std::max<std::int64_t>(n, 1));
        const std::uint64_t row = right_spread(left.names).mean + *at.kept.mean;
        const std::uint64_t pair = narrow ? PAIR_BYTES : 2 * PAIR_BYTES;
        most = static_cast<std::int64_t>(std::max<std::uint64_t>(
            std::min(bytes / pair, std::max<std::uint64_t>(
                                       bytes / std::max<std::uint64_t>(row, 1),
                                       static_cast<std::uint64_t>(n - from))),
            1));
        most = grown_from(at.kept.gave, most);
        // Each chunk lists one pair at least.
        while (!admit(
            room, static_cast<std::size_t>(std::max(most, chunks) * pair))) {
            if (most <= chunks) return no_room(chunks * pair);
            most /= 2;
        }
    }
    // Where the pairs listed end, `to` when all of them fit.
    struct PairAt {
        std::int64_t left;
        std::int64_t right;
    };
    PairAt end{to, -1};
    // Whether some left row met more than one right row. Else the left rows
    // come out in order, each at most once: a filter of the left frame.
    std::atomic<bool> repeats{false};

    // The pair lists a probe writes, then the gathers over them. The index
    // width is the caller's: 32-bit when both sides fit, since the lists
    // and the gathers are memory-bound and polars' are 32-bit.
    auto probe_into = [&]<class Idx>(dstd::Vector<Idx>& left_idx,
                                     dstd::Vector<Idx>& right_idx) {
        const dstd::Vector<KeyView> lviews = key_views(left_keys, nulls_equal_);
        const dstd::Vector<KeyView> rviews =
            key_views(right_keys_, nulls_equal_);
        constexpr std::int64_t GRAIN = PROBE_GRAIN;
        const std::int64_t rows = to - from;
        const auto chunk_most = static_cast<std::size_t>(
            chunks > 1 && bounded ? std::max<std::int64_t>(most / chunks * 2, 1)
                                  : most);
        // The pair a range stopped before, its left row -1 when it did not.
        dstd::Vector<PairAt> stops(static_cast<std::size_t>(chunks),
                                   PairAt{-1, -1});
        dstd::Vector<dstd::Vector<Idx>> lparts(
            static_cast<std::size_t>(chunks));
        dstd::Vector<dstd::Vector<Idx>> rparts(
            static_cast<std::size_t>(chunks));
        const bool track_right = right_matched_n_ != 0;
        const bool semi = how_ == JoinHow::Semi;
        const bool anti = how_ == JoinHow::Anti;
        const bool emits_unmatched =
            !matched && (anti || keeps_unmatched_left(how_));
        // The row loop over three probes: is the key null, the first
        // candidate row, does candidate r equal row i. Each mode below
        // passes its own three, inlined, so the common single 8-byte key
        // reads one word per row and compares one word per candidate.
        // A chunk's pair lists grow by direct stores through a cursor;
        // push_back is a call per row that the loop cannot afford. A pair has
        // one place in both lists, so one check covers them.
        struct Pairs {
            dstd::Vector<Idx>& lv;
            dstd::Vector<Idx>& rv;
            bool both;
            std::size_t most;
            Idx* l = nullptr;
            Idx* r = nullptr;
            std::size_t held = 0;
            std::size_t n = 0;
            // A resize alone may take more than `to`, which the room asked
            // for the lists does not hold.
            void resize(std::size_t to) {
                lv.reserve(to);
                lv.resize(to);
                if (both) {
                    rv.reserve(to);
                    rv.resize(to);
                }
                l = lv.data();
                r = rv.data();
                held = to;
            }
            // Makes room for more. False at `most`.
            bool grow() {
                if (n >= most) return false;
                resize(std::min(most, held * 2 + 1024));
                return true;
            }
        };
        auto run = [&](auto is_null, auto first_of, auto equal) {
            // The flags are read per row, so each task holds its own copy.
            parallel_for(
                rows, GRAIN,
                [&, matched, semi, anti, emits_unmatched, track_right](
                    std::int64_t b, std::int64_t e) {
                    const auto chunk = static_cast<std::size_t>(b / GRAIN);
                    // A range can span several chunks.
                    const std::size_t limit = std::min(
                        static_cast<std::size_t>(most),
                        dstd::bits::mul_sat(chunk_most,
                                            static_cast<std::size_t>(
                                                (e - b + GRAIN - 1) / GRAIN)));
                    Pairs out{lparts[chunk], rparts[chunk], !left_only(how_),
                              limit};
                    out.resize(
                        std::min(static_cast<std::size_t>(e - b), limit));
                    // The right row the first left row goes on from.
                    std::int64_t next = b == 0 ? at.right : -1;
                    for (std::int64_t i = from + b; i < from + e; ++i) {
                        std::int64_t r = next;
                        next = -1;
                        if (r < 0 && !is_null(i)) {
                            r = first_of(i);
                            // The first chain row whose key really equals; the
                            // rest of the chain is walked below the same way.
                            while (r >= 0 && !equal(i, r))
                                r = next_[static_cast<std::size_t>(r)];
                        }
                        if (r < 0 && !emits_unmatched) continue;
                        if (r >= 0 && matched) matched[i] = 1;
                        if (r < 0 || semi) {
                            if (matched) continue;
                            if (out.n == out.held && !out.grow()) {
                                stops[chunk] = {i, -1};
                                break;
                            }
                            out.l[out.n] = static_cast<Idx>(i);
                            if (out.both) out.r[out.n] = Idx{-1};
                            ++out.n;
                            continue;
                        }
                        if (anti) continue;
                        bool met = false;
                        for (; r >= 0; r = next_[static_cast<std::size_t>(r)]) {
                            if (!equal(i, r)) continue;
                            if (out.n == out.held && !out.grow()) {
                                stops[chunk] = {i, r};
                                break;
                            }
                            if (met)
                                repeats.store(true, std::memory_order_relaxed);
                            met = true;
                            out.l[out.n] = static_cast<Idx>(i);
                            out.r[out.n] = static_cast<Idx>(r);
                            ++out.n;
                            if (track_right)
                                right_matched_[static_cast<std::size_t>(r)]
                                    .store(1, std::memory_order_relaxed);
                        }
                        if (r >= 0) break;
                    }
                    out.resize(out.n);
                });
        };
        const bool one_word = !nulls_equal_ && lviews.size() == 1 &&
                              lviews[0].kind == KeyView::Fixed &&
                              lviews[0].width == 8 &&
                              lviews[0].is_float == rviews[0].is_float;
        if (one_word && lviews[0].is_float) {
            // The one-word probe over canonical bits: -0.0 is 0.0 and every
            // NaN is one value (the build side hashed the same bits).
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) {
                    auto it = first_.find(canonical_f64_bits(lk[i]));
                    return it != first_.end() ? it->second : std::int64_t{-1};
                },
                // The table is keyed by the whole canonical word, so a chain
                // holds only rows that equal it.
                [&](std::int64_t, std::int64_t) { return true; });
        } else if (one_word && !direct_.empty()) {
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const auto* rk =
                reinterpret_cast<const std::uint64_t*>(rviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            const std::uint64_t base = direct_base_;
            const std::uint64_t span = direct_.size();
            const std::int64_t* direct = direct_.data();
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) {
                    const std::uint64_t slot = lk[i] - base;
                    return slot < span ? direct[slot] : std::int64_t{-1};
                },
                [&](std::int64_t i, std::int64_t r) { return lk[i] == rk[r]; });
        } else if (one_word) {
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const auto* rk =
                reinterpret_cast<const std::uint64_t*>(rviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) {
                    auto it = first_.find(lk[i]);
                    return it != first_.end() ? it->second : std::int64_t{-1};
                },
                [&](std::int64_t i, std::int64_t r) { return lk[i] == rk[r]; });
        } else {
            run([&](std::int64_t i) { return any_null(lviews, i); },
                [&](std::int64_t i) {
                    const std::uint64_t h = row_hash(lviews, i);
                    if (!direct_.empty()) {
                        const std::uint64_t slot = h - direct_base_;
                        return slot < direct_.size()
                                   ? direct_[static_cast<std::size_t>(slot)]
                                   : std::int64_t{-1};
                    }
                    auto it = first_.find(h);
                    return it != first_.end() ? it->second : std::int64_t{-1};
                },
                [&](std::int64_t i, std::int64_t r) {
                    return rows_equal(lviews, i, rviews, r);
                });
        }
        dstd::Vector<std::size_t> starts(lparts.size() + 1, 0);
        // The pairs that leave are the first `most` in left order, up to the
        // first chunk that stopped.
        for (std::size_t c = 0; c < lparts.size(); ++c) {
            const std::size_t kept = std::min(
                lparts[c].size(), static_cast<std::size_t>(most) - starts[c]);
            starts[c + 1] = starts[c] + kept;
            const bool cut = kept < lparts[c].size();
            if (!cut && stops[c].left < 0) continue;
            end = cut ? PairAt{lparts[c][kept],
                               rparts[c].empty() ? -1 : rparts[c][kept]}
                      : stops[c];
            starts.resize(c + 2);
            break;
        }
        left_idx.resize(starts.back());
        if (!left_only(how_)) right_idx.resize(starts.back());
#if DFTRACER_UTILS_TEST_PROBES
        std::uint64_t listed = 0;
        std::uint64_t held = left_idx.capacity() + right_idx.capacity();
        for (std::size_t c = 0; c < lparts.size(); ++c) {
            listed += lparts[c].size();
            held += lparts[c].capacity() + rparts[c].capacity();
        }
        g_join_pairs_listed.fetch_add(listed, std::memory_order_relaxed);
        g_join_list_bytes.store(
            std::max(g_join_list_bytes.load(std::memory_order_relaxed),
                     held * sizeof(Idx)),
            std::memory_order_relaxed);
#endif
        parallel_for(
            static_cast<std::int64_t>(starts.size()) - 1, 1,
            [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t c = b; c < e; ++c) {
                    const auto ci = static_cast<std::size_t>(c);
                    const std::size_t kept = starts[ci + 1] - starts[ci];
                    std::copy_n(lparts[ci].begin(), kept,
                                left_idx.begin() +
                                    static_cast<std::ptrdiff_t>(starts[ci]));
                    if (!rparts[ci].empty())
                        std::copy_n(
                            rparts[ci].begin(), kept,
                            right_idx.begin() +
                                static_cast<std::ptrdiff_t>(starts[ci]));
                }
            });
    };
    // Gathers the pairs, as many of the first ones as `bytes` holds, and moves
    // `at` past them.
    auto emit = [&]<class Idx>(
                    dstd::Vector<Idx>& left_idx,
                    dstd::Vector<Idx>& right_idx) -> dstd::Result<DataFrame> {
        room.release();
        // Every left row was seen and leaves at most once: its columns are
        // shared or filtered. Else they are gathered.
        const auto whole = [&] {
            return !resumed && end.left == n && !repeats.load();
        };
        if (bounded && !left_idx.empty()) {
            auto fitted = fit(left, at, dstd::Span<const Idx>(left_idx),
                              dstd::Span<const Idx>(right_idx), bytes, room);
            if (!fitted) return fitted.error();
            if (*fitted < left_idx.size()) {
                end = {left_idx[*fitted],
                       right_idx.empty() ? -1 : right_idx[*fitted]};
                left_idx.resize(*fitted);
                if (!right_idx.empty()) right_idx.resize(*fitted);
            }
        }
        auto gather = [](const Series& c, dstd::Span<const Idx> idx) {
            if constexpr (std::is_same_v<Idx, std::int32_t>)
                return take32(c, idx);
            else
                return take(c, idx);
        };
        DataFrame out;
        out.names = left.names;
        out.columns.reserve(left.columns.size() + right_.columns.size());
        const auto kept = static_cast<std::int64_t>(left_idx.size());
        if (!whole()) {
            for (const Series& c : left.columns)
                out.columns.push_back(gather(c, left_idx));
        } else if (kept == n) {
            // Every left row once, in order: the left columns as they are.
            for (const Series& c : left.columns)
                out.columns.push_back(c.share());
        } else {
            // The kept rows as a mask, a task owning whole bytes of it.
            dstd::Vector<std::uint8_t> bits(
                static_cast<std::size_t>((n + 7) / 8), 0);
            constexpr std::int64_t BYTE_GRAIN = std::int64_t{1} << 13;
            parallel_for(
                (n + 7) / 8, BYTE_GRAIN, [&](std::int64_t b, std::int64_t e) {
                    const Idx* first = left_idx.data();
                    const Idx* last = first + left_idx.size();
                    const Idx* i =
                        std::lower_bound(first, last, static_cast<Idx>(b * 8));
                    for (; i != last && *i < e * 8; ++i)
                        bits[static_cast<std::size_t>(*i >> 3)] |=
                            static_cast<std::uint8_t>(1u << (*i & 7));
                });
            dstd::Vector<Series> kept_cols =
                filter_all(left.columns, bits.data(), n, left_idx.data(), kept);
            for (Series& c : kept_cols) out.columns.push_back(std::move(c));
        }
        JoinRightLayout layout =
            right_layout<dstd::SharedString, dstd::SharedString>(
                left.names, right_.names, left_on_, right_on_, how_, suffix_);
        for (std::size_t i = 0; i < layout.keep.size(); ++i) {
            out.names.push_back(layout.names[i]);
            out.columns.push_back(
                gather(right_.columns[layout.keep[i]], right_idx));
        }
        at.left = end.left;
        at.right = end.right;
        if (kept > 0) at.kept.gave = kept;
        if (at.left < n)
            g_probe_pauses.fetch_add(1, std::memory_order_relaxed);
        else
            at.kept = {};
        return out;
    };

    if (how_ == JoinHow::Cross) {
        if (nright > 1) repeats.store(true);
        dstd::Vector<std::int64_t> left_idx;
        dstd::Vector<std::int64_t> right_idx;
        const std::int64_t skip = std::max<std::int64_t>(at.right, 0);
        const auto pairs = static_cast<std::size_t>(std::min(
            most, dstd::bits::mul_sat<std::int64_t>(n - from, nright) - skip));
        left_idx.resize(pairs);
        right_idx.resize(pairs);
        end = {n, -1};
        std::size_t k = 0;
        std::int64_t r = skip;
        for (std::int64_t i = from; i < n && nright > 0; ++i, r = 0) {
            const std::int64_t stop =
                std::min(nright, r + static_cast<std::int64_t>(pairs - k));
            for (; r < stop; ++r, ++k) {
                left_idx[k] = i;
                right_idx[k] = r;
            }
            if (r < nright) {
                end = {i, r};
                break;
            }
        }
        return emit.template operator()<std::int64_t>(left_idx, right_idx);
    }
    if (narrow) {
        dstd::Vector<std::int32_t> left_idx;
        dstd::Vector<std::int32_t> right_idx;
        probe_into(left_idx, right_idx);
        return emit.template operator()<std::int32_t>(left_idx, right_idx);
    }
    dstd::Vector<std::int64_t> left_idx;
    dstd::Vector<std::int64_t> right_idx;
    probe_into(left_idx, right_idx);
    return emit.template operator()<std::int64_t>(left_idx, right_idx);
}

dstd::Result<void> HashJoin::build_value_index() {
    if (value_index_) return dstd::Result<void>{};
    // This index then serves every left row, unless a key column has values
    // with no value key: left rows of its own type still need the typed one.
    if (std::all_of(right_keys_.begin(), right_keys_.end(), has_value_key)) {
        typed_index_ = false;
        first_ = dstd::HashMap<std::uint64_t, std::int64_t>{};
        direct_ = dstd::Vector<std::int64_t>{};
        next_ = dstd::Vector<std::int64_t>{};
    }
    const std::int64_t n = right_.num_rows();
    if (memory::explicit_hard_cap() == 0) {
        dstd::String key;
        for (std::int64_t r = 0; r < n; ++r)
            if (value_key(key, right_keys_, r)) by_value_[key].push_back(r);
    } else {
        auto index = rows_by_key_in_room(right_keys_, n);
        if (!index) return index.error();
        by_value_ = std::move(*index);
    }
    if (how_ == JoinHow::Lookup && (typed_index_ || !conflicts_given_)) {
        memory::Reservation room;
        const std::size_t need = static_cast<std::size_t>(n) *
                                 sizeof(std::int64_t) *
                                 (conflicts_given_ ? 2 : 1);
        if (typed_index_ && !admit(room, need)) return no_index_room(need);
        find_conflicts(false, typed_index_ ? value_conflicts_ : conflicts_);
        if (conflicts_given_)
            add_conflicts(false, conflicts_, value_conflicts_);
    }
    value_index_ = true;
    return dstd::Result<void>{};
}

void HashJoin::set_lookup_conflicts(dstd::Vector<std::int64_t> per_row) {
    if (how_ != JoinHow::Lookup ||
        per_row.size() != static_cast<std::size_t>(right_.num_rows()))
        dstd::fatal("join: lookup conflicts do not match the right rows");
    add_conflicts(true, per_row, conflicts_);
    conflicts_given_ = true;
}

void HashJoin::add_conflicts(bool typed, dstd::Span<const std::int64_t> given,
                             dstd::Vector<std::int64_t>& out) const {
    const dstd::Vector<std::int64_t> firsts = heads(right_keys_, typed);
    for (std::size_t r = 0; r < firsts.size(); ++r) {
        if (firsts[r] < 0 || given[r] < 0) continue;
        std::int64_t& slot = out[static_cast<std::size_t>(firsts[r])];
        if (slot < 0) slot = given[r];
    }
}

void HashJoin::find_conflicts(bool typed, dstd::Vector<std::int64_t>& out) {
    const std::int64_t n = right_.num_rows();
    out.assign(static_cast<std::size_t>(n), -1);
    dstd::Vector<std::size_t> values;
    for (std::size_t c = 0; c < right_.columns.size(); ++c)
        if (std::find(right_on_.begin(), right_on_.end(), right_.names[c]) ==
            right_on_.end())
            values.push_back(c);
    auto check = [&](std::int64_t head, std::int64_t r) {
        std::int64_t& slot = out[static_cast<std::size_t>(head)];
        if (slot >= 0) return;
        for (const std::size_t c : values)
            if (!dataframe::query::same_cell(right_.columns[c], head,
                                             right_.columns[c], r)) {
                slot = static_cast<std::int64_t>(c);
                return;
            }
    };
    if (!typed) {
        for (const auto& [key, rows] : by_value_)
            for (std::size_t i = 1; i < rows.size(); ++i)
                check(rows.front(), rows[i]);
        return;
    }
    const dstd::Vector<KeyView> views = key_views(right_keys_);
    for (std::int64_t r = 0; r < n; ++r) {
        if (any_null(views, r)) continue;
        std::int64_t head = -1;
        const std::uint64_t h = row_hash(views, r);
        if (!direct_.empty()) {
            head = direct_[static_cast<std::size_t>(h - direct_base_)];
        } else if (auto it = first_.find(h); it != first_.end()) {
            head = it->second;
        }
        while (head >= 0 && !rows_equal(views, r, views, head))
            head = next_[static_cast<std::size_t>(head)];
        if (head >= 0 && head != r) check(head, r);
    }
}

dstd::Vector<std::int64_t> HashJoin::heads(dstd::Span<const Series> left_keys,
                                           bool typed) const {
    const std::int64_t n = left_keys.empty() ? 0 : left_keys.front().length();
    dstd::Vector<std::int64_t> out(static_cast<std::size_t>(n), -1);
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;
    if (!typed) {
        parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            dstd::String key;
            for (std::int64_t i = b; i < e; ++i)
                if (value_key(key, left_keys, i))
                    if (auto it = by_value_.find(key); it != by_value_.end())
                        out[static_cast<std::size_t>(i)] = it->second.front();
        });
        return out;
    }
    const dstd::Vector<KeyView> lviews = key_views(left_keys);
    const dstd::Vector<KeyView> rviews = key_views(right_keys_);
    parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            if (any_null(lviews, i)) continue;
            const std::uint64_t h = row_hash(lviews, i);
            std::int64_t r = -1;
            if (!direct_.empty()) {
                const std::uint64_t at = h - direct_base_;
                if (at < direct_.size())
                    r = direct_[static_cast<std::size_t>(at)];
            } else if (auto it = first_.find(h); it != first_.end()) {
                r = it->second;
            }
            while (r >= 0 && !rows_equal(lviews, i, rviews, r))
                r = next_[static_cast<std::size_t>(r)];
            out[static_cast<std::size_t>(i)] = r;
        }
    });
    return out;
}

std::size_t HashJoin::members(std::int64_t head, bool typed,
                              dstd::Vector<std::int64_t>* out) const {
    if (!typed) {
        dstd::String key;
        value_key(key, right_keys_, head);
        const auto& rows = by_value_.find(key)->second;
        if (out) out->insert(out->end(), rows.begin(), rows.end());
        return rows.size();
    }
    const dstd::Vector<KeyView> views = key_views(right_keys_);
    auto each = [&](auto&& take_row) {
        for (std::int64_t r = head; r >= 0;
             r = next_[static_cast<std::size_t>(r)])
            if (rows_equal(views, head, views, r)) take_row(r);
    };
    std::size_t count = 0;
    if (out) {
        const std::size_t before = out->size();
        each([out](std::int64_t r) { out->push_back(r); });
        count = out->size() - before;
    } else {
        each([&count](std::int64_t) { ++count; });
    }
    return count;
}

dstd::Result<void> HashJoin::keep_keys(const DataFrame& left,
                                       dstd::Span<const std::int64_t> key_idx,
                                       ProbePlace& at) const {
    DataFrame& keys = at.kept.keys;
    if (!keys.columns.empty()) return dstd::Result<void>{};
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        std::size_t need = 0;
        for (const std::int64_t k : key_idx) {
            const Series c =
                view_rows(left.columns[static_cast<std::size_t>(k)]);
            if (!reads_flat(c)) need += spill::flat_bytes(c);
        }
        if (!admit(room, need)) return no_room(need);
    }
    for (const std::int64_t k : key_idx) {
        keys.names.push_back(left.names[static_cast<std::size_t>(k)]);
        keys.columns.push_back(flat(left.columns[static_cast<std::size_t>(k)]));
    }
    return dstd::Result<void>{};
}

template <class Idx>
std::size_t HashJoin::joined_bytes(dstd::Span<const std::size_t> columns,
                                   dstd::Span<const Idx> idx) {
    if (is_ordered(idx)) return 0;
    chunk_joins_.resize(right_.columns.size());
    std::size_t total = 0;
    for (const std::size_t at : columns) {
        const Series& c = right_.columns[at];
        const dftu_series& h = *c.handle();
        if (h.encoding != Encoding::Chunked) continue;
        dstd::Optional<ChunkJoin>& join = chunk_joins_[at];
        if (!join) {
            const auto all = [&](auto fits) {
                return std::ranges::all_of(h.nested, [&](const dftu_nested& n) {
                    return fits(*n.series);
                });
            };
            const auto encoded = [](Encoding e) {
                return [e](const dftu_series& n) { return n.encoding == e; };
            };
            if (h.type == TypeId::String || h.type == TypeId::Binary)
                join = all(is_plain_text) && !all(encoded(Encoding::Dictionary))
                           ? ChunkJoin{0, 0}
                           : ChunkJoin{chunk_join_bytes(c), 0};
            else if (h.type != TypeId::Bool &&
                     byte_width(h.type, h.fixed_size()) &&
                     all(encoded(Encoding::Flat)))
                // Few rows of it are looked up chunk by chunk.
                join = ChunkJoin{chunk_join_bytes(c), c.length() / 4};
            else
                join = ChunkJoin{chunk_join_bytes(c), 0};
        }
        if (static_cast<std::int64_t>(idx.size()) >= join->from_rows)
            total += join->bytes;
    }
    return total;
}

template <class Idx>
dstd::Result<std::size_t> HashJoin::fit(const DataFrame& left, ProbePlace& at,
                                        dstd::Span<const Idx> left_idx,
                                        dstd::Span<const Idx> right_idx,
                                        std::size_t limit,
                                        memory::Reservation& room) {
    const bool capped = memory::explicit_hard_cap() != 0;
    const bool sliced = left_idx.empty();
    const std::int64_t n = left.num_rows();
    const RowSpread& spread = right_spread(left.names);
    std::size_t pairs = sliced ? right_idx.size() : left_idx.size();
    SideSizer lefts;
    for (const Series& c : left.columns) lefts.add(c, sliced);
    SideSizer rights;
    for (const std::size_t c : spread.columns) rights.add(right_.columns[c]);
    // An upper bound for a row in either way to leave.
    auto left_widest = [&](const RowSizer& leaves) {
        if (!leaves.varies()) return leaves.fixed;
        if (!at.kept.widest) at.kept.widest = lefts.copied.spread(n).widest;
        return *at.kept.widest;
    };
    auto left_at = [&](std::size_t k) {
        return sliced ? at.left + static_cast<std::int64_t>(k)
                      : static_cast<std::int64_t>(left_idx[k]);
    };
    auto picked_by = [&](std::size_t k) {
        return right_idx.empty() ? right_idx : right_idx.first(k);
    };
    // Whether the first `k` pairs hold every row of a side, in order.
    auto left_leaves_whole = [&](std::size_t k) {
        return sliced ? at.left == 0 && static_cast<std::int64_t>(k) == n
                      : every_row(left_idx.first(k), n);
    };
    auto right_leaves_whole = [&](std::size_t k) {
        return every_row(picked_by(k), right_.num_rows());
    };
    for (;;) {
        const bool left_whole = left_leaves_whole(pairs);
        const bool right_whole = right_leaves_whole(pairs);
        const dstd::Span<const Idx> picked = picked_by(pairs);
        const RowSizer& l = left_whole ? lefts.shared : lefts.copied;
        const RowSizer& r = right_whole ? rights.shared : rights.copied;
        if (!capped &&
            dstd::bits::mul_sat(
                pairs, left_widest(l) +
                           (r.varies() ? spread.widest : r.at(-1))) <= limit)
            return pairs;
        const Fit f = fit_pairs(l, r, left_at, picked, pairs, limit);
        const bool cut = f.pairs < pairs;
        pairs = f.pairs;
        // A cut that changes how a side leaves counts it again.
        if (cut && (left_whole != left_leaves_whole(pairs) ||
                    right_whole != right_leaves_whole(pairs)))
            continue;
        std::size_t need = f.bytes;
        if (capped) {
            // The mask of a filter of the left rows.
            if (!left_whole && !sliced) need += static_cast<std::size_t>(n / 8);
            if (!right_whole)
                need +=
                    joined_bytes(dstd::Span<const std::size_t>(spread.columns),
                                 picked_by(pairs));
        }
        if (admit(room, need)) return pairs;
        if (pairs == 1) return dstd::Unexpected(no_room(need));
        pairs /= 2;
    }
}

dstd::Result<DataFrame> HashJoin::probe_values(
    const DataFrame& left, dstd::Span<const std::int64_t> key_idx,
    ProbePlace& at, std::uint64_t bytes,
    dstd::Vector<std::uint8_t>* left_matched, std::int64_t left_base) {
    const std::int64_t n = left.num_rows();
    const std::int64_t from = at.left;
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const bool capped = bounded && memory::explicit_hard_cap() != 0;
    bool typed = typed_index_;
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left.columns[static_cast<std::size_t>(key_idx[p])];
        const Series& rc = right_keys_[p];
        typed = typed &&
                narrow_varwidth_type(lc.type()) ==
                    narrow_varwidth_type(rc.type()) &&
                !is_float(lc.type()) && is_orderable_type(lc.type());
    }
    // The index comes before the rows that must fit beside it.
    if (!typed)
        if (auto built = build_value_index(); !built) return built.error();
    // The left rows [from, from + taken) leave.
    std::int64_t taken = n - from;
    if (auto kept = keep_keys(left, key_idx, at); !kept) return kept.error();
    memory::Reservation room;
    if (bounded)
        taken = grown_from(
            at.kept.gave,
            std::min(taken, static_cast<std::int64_t>(std::max<std::uint64_t>(
                                bytes / PAIR_BYTES, 1))));
    while (capped && taken > 0 &&
           !admit(room, static_cast<std::size_t>(taken) * PAIR_BYTES)) {
        if (taken == 1) return no_room(PAIR_BYTES);
        taken /= 2;
    }
    auto leave = [&](DataFrame out) {
        at.left += taken;
        if (taken > 0) at.kept.gave = taken;
        if (at.left < n)
            g_probe_pauses.fetch_add(1, std::memory_order_relaxed);
        else
            at.kept = {};
        return out;
    };
    // The left columns of the rows that leave.
    auto left_rows = [&] {
        if (taken < n) return left.slice(from, taken);
        DataFrame out;
        out.names = left.names;
        for (const Series& c : left.columns) out.columns.push_back(c.share());
        return out;
    };
    DataFrame some_keys;
    if (taken < n) some_keys = at.kept.keys.slice(from, taken);
    dstd::Vector<std::int64_t> hs =
        heads(taken < n ? some_keys.columns : at.kept.keys.columns, typed);

    if (how_ == JoinHow::Nest) {
        const std::int64_t nright = right_.num_rows();
        dstd::Vector<std::size_t> all(right_.columns.size());
        std::iota(all.begin(), all.end(), std::size_t{0});
        SideSizer lefts;
        SideSizer rights;
        if (bounded) {
            for (const Series& c : left.columns) lefts.add(c, !left_matched);
            for (const Series& c : right_.columns) rights.add(c);
        }
        dstd::Vector<std::int32_t> offsets;
        offsets.reserve(static_cast<std::size_t>(taken) + 1);
        offsets.push_back(0);
        dstd::Vector<std::int64_t> rows;
        // The left rows with a list, when not all have one.
        dstd::Vector<std::int64_t> kept;
        if (left_matched) kept.reserve(static_cast<std::size_t>(taken));
        // The rows that leave, as far as they fit.
        struct Fitted {
            std::int64_t left = 0;
            std::size_t right = 0;
            std::size_t bytes = 0;
        } fitted;
        std::size_t left_bytes = 0;
        std::size_t right_bytes = 0;
        dstd::Optional<std::size_t> right_shared;
        // Whether `rows` may still become every right row in order, which is
        // shared and not copied.
        bool in_order = true;
        for (std::int64_t i = 0; i < taken; ++i) {
            const std::int64_t h = hs[static_cast<std::size_t>(i)];
            if (left_matched && h < 0) {
                if (fitted.left == i) fitted.left = i + 1;
                continue;
            }
            const std::size_t before = rows.size();
            if (h >= 0) {
                // A list this long grows its row index to three times that.
                if (capped) {
                    const std::size_t need =
                        (before + members(h, typed, nullptr)) * PAIR_BYTES;
                    if (!admit(room, need)) {
                        if (fitted.left > 0) break;
                        return no_room(need);
                    }
                }
                members(h, typed, &rows);
            }
            offsets.push_back(static_cast<std::int32_t>(rows.size()));
            if (left_matched) kept.push_back(from + i);
            if (!bounded) {
                fitted = {i + 1, rows.size(), 0};
                continue;
            }
            right_bytes += rights.copied.sum(
                dstd::Span<const std::int64_t>(rows).subspan(before));
            for (std::size_t k = before; in_order && k < rows.size(); ++k)
                in_order = rows[k] == static_cast<std::int64_t>(k);
            left_bytes += lefts.copied.at(from + i);
            const bool left_whole =
                from == 0 && static_cast<std::int64_t>(offsets.size()) > n;
            const bool right_whole =
                in_order && static_cast<std::int64_t>(rows.size()) == nright;
            if (right_whole && !right_shared)
                right_shared = rights.shared.spread(nright).total;
            const std::size_t need =
                (left_whole ? lefts.shared.spread(n).total : left_bytes) +
                (right_whole ? *right_shared : right_bytes);
            // One list is one cell, so the first one always leaves whole.
            if (need <= bytes || offsets.size() == 2)
                fitted = {i + 1, rows.size(), need};
            else if ((!in_order && right_bytes > bytes) ||
                     rows.size() * sizeof(std::int64_t) > bytes)
                break;
        }
        taken = fitted.left;
        rows.resize(fitted.right);
        while (!kept.empty() && kept.back() >= from + taken) kept.pop_back();
        offsets.resize(
            (left_matched ? kept.size() : static_cast<std::size_t>(taken)) + 1);
        if (capped) {
            const dstd::Span<const std::int64_t> listed(rows);
            std::size_t need = fitted.bytes;
            if (!every_row(listed, nright))
                need +=
                    joined_bytes(dstd::Span<const std::size_t>(all), listed);
            // Fewer rows when they have no room, down to one.
            if (!admit(room, need)) {
                if (taken <= 1) return no_room(need);
                return probe_values(left, key_idx, at,
                                    std::min<std::uint64_t>(bytes, need) / 2,
                                    left_matched, left_base);
            }
        }
        DataFrame out;
        if (left_matched) {
            out.names = left.names;
            for (const Series& c : left.columns)
                out.columns.push_back(c.take(kept));
            for (const std::int64_t i : kept)
                (*left_matched)[static_cast<std::size_t>(left_base + i)] = 1;
        } else {
            out = left_rows();
        }
        dstd::Vector<Series> parts;
        for (const Series& c : right_.columns) parts.push_back(c.take(rows));
        out.names.push_back(dstd::SharedString{suffix_});
        out.columns.push_back(Series::list(
            offsets,
            Series::structs(dstd::to_strings(right_.names), std::move(parts))));
        return leave(std::move(out));
    }
    if (bounded && taken > 0) {
        auto fitted = fit(left, at, dstd::Span<const std::int64_t>{},
                          dstd::Span<const std::int64_t>(hs), bytes, room);
        if (!fitted) return fitted.error();
        taken = static_cast<std::int64_t>(*fitted);
        hs.resize(*fitted);
    }
    DataFrame out = left_rows();

    const dstd::Vector<std::int64_t>& conflicts =
        typed || value_conflicts_.empty() ? conflicts_ : value_conflicts_;
    for (std::int64_t i = 0; i < taken; ++i) {
        const std::int64_t h = hs[static_cast<std::size_t>(i)];
        if (h < 0 || conflicts[static_cast<std::size_t>(h)] < 0) continue;
        dstd::String key;
        value_key(key, right_keys_, h);
        dstd::String on;
        dstd::fmt_append_join<", ">(on, right_on_);
        return invalid_argument<
            "join: lookup key {} of '{}' has right rows with different "
            "values of '{}'">(duql::key_text(key), on,
                              right_.names[static_cast<std::size_t>(
                                  conflicts[static_cast<std::size_t>(h)])]);
    }
    const JoinRightLayout layout =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left.names, right_.names, left_on_, right_on_, how_, suffix_);
    for (std::size_t k = 0; k < layout.keep.size(); ++k) {
        Series values = right_.columns[layout.keep[k]].take(hs);
        const std::int64_t fill = layout.fills[k];
        if (fill < 0) {
            out.names.push_back(layout.names[k]);
            out.columns.push_back(std::move(values));
            continue;
        }
        if (out.columns[static_cast<std::size_t>(fill)].null_count() != taken)
            return invalid_argument<
                "join: lookup fills '{}', which some left rows already hold">(
                layout.names[k]);
        out.columns[static_cast<std::size_t>(fill)] = std::move(values);
    }
    return leave(std::move(out));
}

dstd::Result<DataFrame> HashJoin::flush(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const Series> left_templates) {
    dstd::Vector<dstd::SharedString> shared;
    shared.reserve(left_names.size());
    for (const dstd::String& n : left_names)
        shared.emplace_back(dstd::StringView{n});
    return flush(shared, left_templates);
}

dstd::Result<DataFrame> HashJoin::flush(
    dstd::Span<const dstd::SharedString> left_names,
    dstd::Span<const Series> left_templates) {
    FlushPlace at;
    return flush_some(left_names, left_templates, at, memory::NO_SPILL_BUDGET);
}

dstd::Result<DataFrame> HashJoin::flush_some(
    dstd::Span<const dstd::SharedString> left_names,
    dstd::Span<const Series> left_templates, FlushPlace& at,
    std::uint64_t bytes) {
    DataFrame out;
    if (!keeps_unmatched_right(how_)) return out;
    if (left_templates.size() != left_names.size())
        dstd::fatal("join: left templates do not match the left column count");
    bytes = capped_share(bytes);
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const auto n = static_cast<std::int64_t>(right_matched_n_);
    const auto is_unmatched = [&](std::int64_t r) {
        return !right_matched_[static_cast<std::size_t>(r)].load(
            std::memory_order_relaxed);
    };
    std::int64_t from = at.right;
    while (from < n && !is_unmatched(from)) ++from;
    if (from >= n) {
        at.right = n;
        return out;
    }
    const JoinRightLayout layout =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left_names, right_.names, left_on_, right_on_, how_, suffix_);
    std::int64_t most = n - from;
    memory::Reservation room;
    SideSizer rights;
    dstd::Vector<std::int64_t> right_idx;
    if (bounded) {
        RowSizer nulled;
        for (std::size_t li = 0; li < left_names.size(); ++li) {
            const std::int64_t p = shared_key_of(left_names, li);
            if (p >= 0)
                rights.add(right_keys_[static_cast<std::size_t>(p)]);
            else
                nulled.add(left_templates[li]);
        }
        for (const std::size_t c : layout.keep) rights.add(right_.columns[c]);
        // Each row is in the list of null rows too.
        const std::size_t each = nulled.at(-1) + sizeof(std::int64_t);
        rights.copied.fixed += each;
        rights.shared.fixed += each;
        most = std::min(
            most, grown_from(at.gave,
                             static_cast<std::int64_t>(std::max<std::uint64_t>(
                                 bytes / rights.copied.fixed, 1))));
        while (!admit(room,
                      static_cast<std::size_t>(most) * sizeof(std::int64_t))) {
            if (most == 1) return no_room(sizeof(std::int64_t));
            most /= 2;
        }
        right_idx.reserve(static_cast<std::size_t>(most));
    }
    for (std::int64_t r = from;
         r < n && static_cast<std::int64_t>(right_idx.size()) < most; ++r)
        if (is_unmatched(r)) right_idx.push_back(r);
    while (bounded) {
        const Fit f = fit_pairs(
            RowSizer{}, rights.copied, [](std::size_t) { return -1; },
            dstd::Span<const std::int64_t>(right_idx), right_idx.size(), bytes);
        right_idx.resize(f.pairs);
        // All right rows at once are shared, not copied.
        const std::size_t need = static_cast<std::int64_t>(f.pairs) == n
                                     ? rights.shared.spread(n).total
                                     : f.bytes;
        if (admit(room, need)) break;
        if (f.pairs == 1) return no_room(need);
        right_idx.resize(f.pairs / 2);
    }
    const dstd::Vector<std::int64_t> nulls(right_idx.size(), -1);

    out.names.assign(left_names.begin(), left_names.end());
    for (std::size_t li = 0; li < left_names.size(); ++li) {
        const std::int64_t p = shared_key_of(left_names, li);
        out.columns.push_back(
            p >= 0 ? take(right_keys_[static_cast<std::size_t>(p)], right_idx)
                   : take(left_templates[li], nulls));
    }
    for (std::size_t i = 0; i < layout.keep.size(); ++i) {
        out.names.push_back(layout.names[i]);
        out.columns.push_back(take(right_.columns[layout.keep[i]], right_idx));
    }
    at.right = right_idx.back() + 1;
    at.gave = static_cast<std::int64_t>(right_idx.size());
    return out;
}

static dstd::Result<DataFrame> join_raw(const DataFrame& left,
                                        const DataFrame& right,
                                        dstd::Span<const dstd::String> left_on,
                                        dstd::Span<const dstd::String> right_on,
                                        JoinHow how, dstd::StringView suffix,
                                        bool nulls_equal) {
    dstd::Vector<Series> shared;
    shared.reserve(right.columns.size());
    for (const Series& c : right.columns) shared.push_back(c.share());
    auto hj = HashJoin::make(
        DataFrame{right.names, std::move(shared)},
        dstd::Vector<dstd::String>(left_on.begin(), left_on.end()),
        dstd::Vector<dstd::String>(right_on.begin(), right_on.end()), how,
        dstd::String(suffix), nulls_equal);
    if (!hj) return hj.error();
    // A cross join has no keys, whatever the caller names.
    if (how == JoinHow::Cross) left_on = right_on = {};
    const auto fields = join_out_fields(fields_of(left), fields_of(right),
                                        left_on, right_on, how, suffix);
    if (!fields) return fields.error();
    auto out = hj->probe(left);
    if (!out) return out.error();
    auto rest = hj->flush(left.names, left.columns);
    if (!rest) return rest.error();
    if (rest->num_rows() > 0) {
        const auto fits = match_offsets(*rest, *fields);
        if (!fits) return fits.error();
        const DataFrame* const parts[] = {&*out, &*rest};
        out = concat(parts);
        if (!out) return out.error();
    }
    // The concat joins text as views of the narrow type.
    const auto typed = match_offsets(*out, *fields);
    if (!typed) return typed.error();
    return out;
}

namespace {

DataFrame prefix_metrics(const DataFrame& b, std::size_t n_key,
                         dstd::StringView prefix) {
    DataFrame out;
    out.names.reserve(b.names.size());
    out.columns.reserve(b.columns.size());
    for (std::size_t i = 0; i < b.names.size(); ++i) {
        out.names.push_back(i < n_key
                                ? b.names[i]
                                : dstd::SharedString{dstd::fmt<"{}{}">(
                                      prefix, dstd::StringView{b.names[i]})});
        out.columns.push_back(b.columns[i].share());
    }
    return out;
}

}  // namespace

static dstd::Result<DataFrame> compare_agg_raw(const DataFrame& base,
                                               const DataFrame& variant,
                                               std::int64_t n_key) {
    if (n_key < 1) return invalid_argument<"compare_agg: n_key < 1">();
    const auto nk = static_cast<std::size_t>(n_key);
    if (nk > base.names.size() || nk > variant.names.size())
        return invalid_argument<
            "compare_agg: n_key exceeds a frame's column count">();
    dstd::Vector<dstd::String> keys;
    for (std::size_t i = 0; i < nk; ++i) {
        if (base.names[i] != variant.names[i])
            return invalid_argument<
                "compare_agg: key column {} is '{}' vs '{}'">(
                i, dstd::StringView{base.names[i]},
                dstd::StringView{variant.names[i]});
        keys.emplace_back(base.names[i].view());
    }

    auto outer =
        join(prefix_metrics(base, nk, "l_"), prefix_metrics(variant, nk, "r_"),
             keys, keys, JoinHow::Outer, "_right");
    if (!outer) return outer.error();
    auto sorted = sort_by_multi(*outer, keys, false);
    if (!sorted) return sorted.error();
    DataFrame joined = std::move(*sorted);

    const std::int64_t n = joined.num_rows();
    dstd::Vector<double> hundred(static_cast<std::size_t>(n), 100.0);
    Series scale = Series::flat_f64(hundred.data(), n);
    for (std::size_t i = nk; i < base.names.size(); ++i) {
        const dstd::StringView m{base.names[i]};
        if (joined.column_index(dstd::fmt<"r_{}">(m)) < 0) continue;
        Series l = joined.column(dstd::fmt<"l_{}">(m)).materialize();
        Series r = joined.column(dstd::fmt<"r_{}">(m)).materialize();
        if (!is_numeric_dispatchable(l.type()) ||
            !is_numeric_dispatchable(r.type()))
            continue;
        Series delta = r.sub(l);
        Series pct =
            delta.cast(TypeId::Float64).div(l.cast(TypeId::Float64)).mul(scale);
        auto with_delta = with_column(joined, dstd::fmt<"delta_{}">(m), delta);
        if (!with_delta) return with_delta.error();
        auto with_pct = with_column(*with_delta, dstd::fmt<"pct_{}">(m), pct);
        if (!with_pct) return with_pct.error();
        joined = std::move(*with_pct);
    }
    return joined;
}

dstd::Result<DataFrame> join(const DataFrame& left, const DataFrame& right,
                             dstd::Span<const dstd::String> left_on,
                             dstd::Span<const dstd::String> right_on,
                             JoinHow how, dstd::StringView suffix,
                             bool nulls_equal) {
    if (!index_join_keeps(left.index_names(), right.index_names(), left_on,
                          right_on) &&
        (left.row_index || right.row_index)) {
        // The index is dropped, so its columns go with it.
        const DataFrame bare_left = without_index_columns(left, left_on);
        const DataFrame bare_right = without_index_columns(right, right_on);
        return join_raw(bare_left, bare_right, left_on, right_on, how, suffix,
                        nulls_equal);
    }
    dstd::Result<DataFrame> out =
        join_raw(left, right, left_on, right_on, how, suffix, nulls_equal);
    if (out) index_joined<"join">(left, right, left_on, right_on, *out);
    return out;
}

dstd::Result<DataFrame> compare_agg(const DataFrame& base,
                                    const DataFrame& variant,
                                    std::int64_t n_key) {
    dstd::Result<DataFrame> out =
        compare_agg_raw(without_hidden_index_columns(base),
                        without_hidden_index_columns(variant), n_key);
    if (out) index_drop<"compare_agg">(*out);
    return out;
}
}  // namespace dftracer::utils::dataframe
