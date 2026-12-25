// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_DETAIL_H
#define DFTRACER_UTILS_DATAFRAME_AGG_DETAIL_H

#include <dftracer/utils/common/export.h>  // DFTRACER_UTILS_ALWAYS_INLINE
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dataframe/udaf_states.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/hash_combine.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <utility>

// Private definition of the AggState partial group state, shared across the
// agg_*.cpp translation units (the class is opaque in agg.h). col_domain and
// read_bits are referenced by AggState::group_of and are defined in
// agg_state.cpp.
namespace dftracer::utils::dataframe {

// Separator joining a SetUnion group's distinct values into one text cell;
// matches views/view_aggregate.h SET_SEP so the two engines agree.
inline constexpr char AGG_SET_SEP = '\x1e';

// SetUnion's typed result rides AggSpec::param: 0 is the joined text, nonzero
// is a list column. The state records the element type in its own copy of the
// spec once it sees the value column (param = 1 + TypeId), so a merged or
// deserialized partial knows it with no field of its own.
inline bool set_typed(const AggSpec& sp) { return sp.param != 0.0; }

/// The form of the value texts that the ops reading a value column as text
/// (SetUnion, Distinct, Sample, ApproxTopK, ArgMax, ArgMin, ListSorted, TopK,
/// BottomK) keep of it. Parts of two forms meet as one column of both would:
/// an integer and a float as floats, text with any other scalar as JSON text,
/// and a negative integer with one past INT64_MAX as floats.
enum class RawForm : std::uint8_t {
    None,     ///< no such op reads the column
    Unknown,  ///< no value seen yet
    Int,      ///< integers in [0, INT64_MAX]
    Bool,
    Float,
    Text,
    Json,
    Other,   ///< a type no other form meets
    IntNeg,  ///< integers, one of them negative
    IntBig,  ///< integers, one of them past INT64_MAX
};

/// Whether `f` is one of the integer forms.
inline bool raw_int(RawForm f) {
    return f == RawForm::Int || f == RawForm::IntNeg || f == RawForm::IntBig;
}

/// The sign flags of a bitwise slot's integer parts (@ref AggState::bw_sign).
enum : std::uint8_t {
    BW_NEG = 1,    ///< a signed value below 0
    BW_BIG = 2,    ///< an unsigned value past INT64_MAX
    BW_MIXED = 4,  ///< signed and unsigned parts met
};

FieldStatDomain col_domain(TypeId t);

/// Whether value column `col` of type `t` is a Decimal that every spec reading
/// it reads as a number: it is folded as Float64, as Series reductions promote
/// it. The state has no exact decimal sum, and the ops that read a value's text
/// keep the decimal's own text.
inline bool agg_decimal_as_f64(dstd::Span<const AggSpec> specs,
                               std::int32_t col, TypeId t) {
    if (t != TypeId::Decimal128 && t != TypeId::Decimal256) return false;
    for (const AggSpec& sp : specs) {
        if (sp.op == AggOp::Udaf &&
            (sp.value_col == col ||
             std::find(sp.args.begin(), sp.args.end(), col) != sp.args.end()))
            return false;
        if (sp.value_col == col && agg_uses_raw_value(sp.op)) return false;
    }
    return true;
}
std::uint64_t read_bits(const Series& c, std::int64_t i, FieldStatDomain d);
bool is_bytes_key_type(TypeId t);
/// Whether a value column of type `t` is text (the field's `field_is_str`).
bool is_text_field_type(TypeId t);

/// Reorder the groups of `st` so group i becomes old group perm[i].
void agg_permute_groups(AggState& st, dstd::Span<const std::int64_t> perm);

/// `st` with its groups in first-row order (the order they were first
/// seen in a frame accumulated in parallel); untouched when they already
/// are, or their first rows are not known.
AggStatePtr agg_in_first_seen_order(AggStatePtr st);

/// The aggregate columns of `st` alone, with no key columns: the same columns
/// agg_finalize writes after its keys, for a caller that writes the keys
/// itself.
DataFrame agg_finalize_values(const AggState& st);

/// Moves the first `n` groups of `st` out to a state of their own, which is
/// for a finalize or a serialize and not for a fold. The other groups stay
/// where they are and are numbered from 0 in the order they had; no cell of
/// them is copied but a UDAF state, which can only be combined into a new one.
AggStatePtr agg_take_front(AggState& st, std::size_t n);

/// A state of the one group `g` of `st` that holds only the values [begin, end)
/// that the exact-quantile `slot` keeps, for a group too large to copy whole.
/// With `rest` it also holds all the group has but its kept values, of any
/// slot. Pieces that cover the values of every slot, one of them with `rest`,
/// merge in any order to the content of @ref agg_extract_group.
AggStatePtr agg_extract_slice(const AggState& st, std::int64_t g,
                              std::size_t slot, std::size_t begin,
                              std::size_t end, bool rest);

/// The next kept values of a group, ascending with NaN last, valid until the
/// next call; empty at the end.
using SortedValues =
    dstd::FunctionRef<dstd::Result<dstd::Span<const double>>()>;

/// Writes the quantiles that read the exact-quantile `slot` of `st` for a group
/// of `count` values, which are not in `st` but come from `next`, read to its
/// end. `row` has a cell for each spec, and the cells of other specs are left
/// as they are; no value gives null. The error is that of `next`, or Internal
/// when it does not give `count` values.
dstd::Result<void> agg_finalize_sorted(const AggState& st, std::size_t slot,
                                       std::size_t count, SortedValues next,
                                       dstd::Span<dstd::Optional<double>> row);

// Give the leading key columns of `out` their input `types` back where the
// fold keyed a narrow number by its 64-bit form.
void narrow_group_keys(dstd::Span<const TypeId> types, DataFrame& out);

/// The bytes one more group takes in the per-group arrays that
/// AggState::grow_group extends for a state of `specs`, before it holds any
/// value, and in the state tables of its UDAF specs. The key columns and the
/// key index are not in it.
std::size_t agg_group_bytes(dstd::Span<const AggSpec> specs);

/// A group's count, first row, chain link and hash slot, and a key cell (a
/// string and its null byte at most) a key.
inline constexpr std::size_t GROUP_KEY_BYTES = 56;
inline constexpr std::size_t KEY_CELL_BYTES = sizeof(dstd::String) + 1;

/// The part of agg_approx_bytes in the arrays that have cells for each group
/// and in the tables that find the keys, spare capacity included.
std::size_t agg_cell_bytes(const AggState& st);

/// The bytes that the texts of `groups`, their keys and their first and last
/// values, hold outside their cells.
std::size_t agg_text_bytes(const AggState& st,
                           dstd::Span<const std::int64_t> groups);

/// The bytes a fresh state of `specs` holds before its first group: the state
/// itself, its spec and slot arrays and the table of each UDAF spec.
std::size_t agg_empty_bytes(dstd::Span<const AggSpec> specs);

/// The part of agg_group_bytes in objects a group holds a spec, such as a
/// sketch, a set, a map or a list, before they hold any value; 0 for specs
/// that keep only numbers.
std::size_t agg_group_object_bytes(dstd::Span<const AggSpec> specs);

/// The part of @ref agg_group_bytes in the state tables of the UDAF specs,
/// which a state makes at its first accumulate.
std::size_t agg_udaf_group_bytes(dstd::Span<const AggSpec> specs);

/// The bytes a group's growing sketches of `specs` take when their stores hold
/// all their bins: 0 for specs that keep no growing sketch.
std::size_t agg_full_sketch_bytes(dstd::Span<const AggSpec> specs);

/// How many group-bys began a fold in the fixed lanes since the process
/// began. For tests.
std::uint64_t agg_lane_starts();

#if DFTRACER_UTILS_TEST_PROBES
/// What the group-bys that make their views FLAT a window at a time did since
/// the process began.
struct AggWindowProbe {
    std::atomic<std::uint64_t> runs{0};
    /// Takes of several columns by one scan of their shared indices.
    std::atomic<std::uint64_t> shared_takes{0};
    /// Windows of a text key that stayed by reference.
    std::atomic<std::uint64_t> ref_keys{0};
    /// Lanes that a hard cap stopped while they ran side by side.
    std::atomic<std::uint64_t> stopped_lanes{0};
    /// Windows cut in half after a refusal.
    std::atomic<std::uint64_t> halvings{0};
    /// Runs that a cap refused and that then made the flat copy.
    std::atomic<std::uint64_t> fallbacks{0};
    /// The flat copy above which the windows are taken; 0 for the default.
    std::atomic<std::uint64_t> copy_limit{0};
    /// Take the windows also when the lanes hold more than the copy.
    std::atomic<bool> any_state{false};
};
AggWindowProbe& agg_window_probe();
#endif

/// How many group-bys the packed driver folded since the process began. For
/// tests.
std::uint64_t agg_packed_runs();

/// How many rows a fold of plain columns gave a group by a hash and compare of
/// the whole key since the process began. For tests.
std::uint64_t agg_group_lookups();

/// The pages the last packed fold could hold at once: its packers times its
/// partitions. For tests.
std::size_t agg_packed_pages();

/// The copies of agg_group_bytes a group may hold while the state grows: its
/// arrays keep up to twice the groups they hold, and they grow one at a time,
/// so only one also holds its old copy.
inline constexpr std::size_t AGG_GROWTH_COPIES = 2;

/// The readout of a co-moment op (Corr, CovarPop, CovarSamp, RegrSlope,
/// RegrIntercept, RegrR2) from one group's co-moments.
double co_readout(AggOp op, const CoStat& c);

/// The packed row a partitioned group-by scatters: its row index over the
/// low word of its key hash, the key words, the value cells, and a null
/// mask when a value column has one; `stride` words in all.
struct AggPacked {
    std::size_t stride = 0;
    std::size_t W = 0;
    std::size_t nf = 0;
    bool nulls = false;
    bool strings = false;  // a string key: the chunked path has no direct table
};

/// Packed rows in fixed pages, so a partition's share grows without a
/// copy; a page holds `per_page` rows.
struct AggPages {
    static constexpr std::size_t PAGE_WORDS = 4096;
    std::size_t stride = 0;
    std::size_t per_page = 0;
    std::size_t count = 0;
    dstd::Vector<dstd::UniquePtr<std::uint64_t[]>> pages;
    std::uint64_t* cursor = nullptr;  // the next row's slot in the last page
    std::size_t left = 0;             // rows the last page still holds
    void open(std::size_t s) {
        stride = s;
        per_page = PAGE_WORDS / s;
    }
    __attribute__((noinline)) void grow() {
        pages.emplace_back(
            dstd::make_unique_for_overwrite<std::uint64_t[]>(PAGE_WORDS));
        cursor = pages.back().get();
        left = per_page;
    }
    inline std::uint64_t* next() {
        if (left == 0) grow();
        std::uint64_t* r = cursor;
        cursor += stride;
        --left;
        ++count;
        return r;
    }
    // Hand over the pages held (a full one, for a consumer) and start
    // empty.
    dstd::Vector<dstd::UniquePtr<std::uint64_t[]>> release() {
        dstd::Vector<dstd::UniquePtr<std::uint64_t[]>> out;
        out.swap(pages);
        count = 0;
        cursor = nullptr;
        left = 0;
        return out;
    }
};

/// The packed layout of `st` over these columns, initializing `st`; false
/// when the shape does not pack (a reducer past mean, a null key, a
/// value column that is not 8 bytes wide).
bool agg_pack_shape(AggState& st, dstd::Span<const Series* const> keys,
                    dstd::Span<const Series* const> values, AggPacked& out);

/// Scatter the rows [begin, end) into `out[p]`, p from the hash's top
/// word scaled to out.size(), calling `full(p)` whenever out[p] holds a
/// page's worth (the caller takes the page there); false when a row does
/// not pack (a string over 16 bytes), leaving `out` partly filled.
bool agg_pack(const AggState& st, dstd::Span<const Series* const> keys,
              dstd::Span<const Series* const> values, std::int64_t begin,
              std::int64_t end, const AggPacked& shape,
              dstd::Vector<AggPages>& out,
              dstd::FunctionRef<void(std::size_t)> full);

/// Accumulate packed rows into `st`.
void agg_accumulate_packed(AggState& st, dstd::Span<const Series* const> keys,
                           dstd::Span<const Series* const> values,
                           const AggPacked& shape, const AggPages& rows);

/// Merge the partials into one state: the widest partial is the base and the
/// others follow in order, each one's groups merging in parallel (the groups it
/// adds are appended first). Empty partials are skipped; null when there is
/// none. Each partial is released once merged.
AggStatePtr agg_merge_many(dstd::Vector<AggStatePtr>& partials);

/// Whether the drivers and the accumulator read `c` as it is: FLAT, or text
/// held by reference (a dictionary or a view).
bool in_place_keep(const Series& c);

/// The rows of `in` as a FLAT column, shared when it is one. A `key` held by
/// reference stays as it is.
Series flat_or_ref(const Series& in, bool key);

/// The N-key @ref group_agg that gives its OutOfMemory error under a hard cap
/// and writes no file.
dstd::Result<DataFrame> group_agg_in_memory(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names);

/// Whether every key and field of `a` and `b` has one form, so a widen of the
/// two changes nothing.
bool same_forms(const AggState& a, const AggState& b);

/// Default sketch width when AggSpec::param does not set one.
inline constexpr std::size_t AGG_DISTINCT_DEFAULT_K = 1024;
inline constexpr std::size_t AGG_LIST_DEFAULT_K = 8;

/// A width read from AggSpec::param; a value below 1 (a sketch of no width)
/// or one that no std::size_t holds (NaN, too large) takes `fallback`.
inline std::size_t agg_param_k(double param, std::size_t fallback) {
    // 2^bits of std::size_t, exact in a double.
    constexpr double LIMIT =
        static_cast<double>(std::numeric_limits<std::size_t>::max() / 2 + 1) *
        2.0;
    return param >= 1.0 && param < LIMIT ? static_cast<std::size_t>(param)
                                         : fallback;
}

/// Whether `op` is one of the three bitwise reductions.
inline bool agg_is_bitwise(AggOp op) {
    return op == AggOp::BitwiseAnd || op == AggOp::BitwiseOr ||
           op == AggOp::BitwiseXor;
}

/// Folds the present word `v` into a bitwise slot: the first value is taken
/// as is, the next ones combine with the slot's operation.
inline void bw_fold(AggOp op, std::uint64_t& acc, std::uint8_t& seen,
                    std::uint64_t v, std::uint8_t v_seen) {
    if (!v_seen) return;
    if (!seen)
        acc = v;
    else if (op == AggOp::BitwiseAnd)
        acc &= v;
    else if (op == AggOp::BitwiseOr)
        acc |= v;
    else
        acc ^= v;
    seen = 1;
}

/// Which extremum an ArgMax/ArgMin slot tracks over its `by` column.
enum class ArgDir { Min = 0, Max = 1 };

/// Whether `cand` beats `cur` for an ArgMaxPos/ArgMinPos slot: the bits are in
/// the domain `dom` (1 signed, 2 unsigned, 3 float: a FieldStatDomain + 1). A
/// float NaN holds the slot only until a number arrives, and a tie never
/// replaces the first row.
inline bool apos_better(ArgDir dir, std::uint8_t dom, std::uint64_t cand,
                        std::uint64_t cur) {
    switch (dom) {
        case 1: {
            const auto a = std::bit_cast<std::int64_t>(cand);
            const auto b = std::bit_cast<std::int64_t>(cur);
            return dir == ArgDir::Max ? a > b : a < b;
        }
        case 2:
            return dir == ArgDir::Max ? cand > cur : cand < cur;
        default: {
            const auto a = std::bit_cast<double>(cand);
            const auto b = std::bit_cast<double>(cur);
            if (std::isnan(b)) return !std::isnan(a);
            return dir == ArgDir::Max ? a > b : a < b;
        }
    }
}

/// Three-way compare of integer bits `v` (domain 1 signed, 2 unsigned) with
/// the number `d`, exact at any size.
inline int apos_cmp_int(std::uint8_t dom, std::uint64_t v, double d) {
    const double t = std::trunc(d);
    if (dom == 1) {
        if (d >= 9223372036854775808.0) return -1;
        if (d < -9223372036854775808.0) return 1;
        const auto i = std::bit_cast<std::int64_t>(v);
        const auto ti = static_cast<std::int64_t>(t);
        if (i != ti) return i < ti ? -1 : 1;
    } else {
        if (d >= 18446744073709551616.0) return -1;
        if (d < 0.0) return 1;
        const auto tu = static_cast<std::uint64_t>(t);
        if (v != tu) return v < tu ? -1 : 1;
    }
    return t < d ? -1 : (t > d ? 1 : 0);
}

/// Whether ArgMax/ArgMin candidate `by` at row `row` beats the winner `cur`
/// at row `cur_row`. A NaN loses to a number and a tie goes to the smaller
/// row, so the winner does not depend on the order rows or partials arrive.
inline bool arg_beats(ArgDir dir, double by, std::int64_t row, double cur,
                      std::int64_t cur_row) {
    if (by == cur || (std::isnan(by) && std::isnan(cur))) return row < cur_row;
    if (std::isnan(by)) return false;
    if (std::isnan(cur)) return true;
    return dir == ArgDir::Max ? by > cur : by < cur;
}

/// @ref apos_better for a candidate of domain `cdom` against a winner of
/// domain `dom`: two domains compare by value, and a tie keeps the winner.
inline bool apos_beats(ArgDir dir, std::uint8_t cdom, std::uint64_t cand,
                       std::uint8_t dom, std::uint64_t cur) {
    if (cdom == dom) return apos_better(dir, dom, cand, cur);
    int c = 0;
    if (cdom == 3 || dom == 3) {
        const std::uint64_t f = cdom == 3 ? cand : cur;
        if (std::isnan(std::bit_cast<double>(f))) return dom == 3;
        c = cdom == 3 ? -apos_cmp_int(dom, cur, std::bit_cast<double>(cand))
                      : apos_cmp_int(cdom, cand, std::bit_cast<double>(cur));
    } else {
        // One signed and one unsigned: a negative is below every unsigned.
        const auto sv = std::bit_cast<std::int64_t>(cdom == 1 ? cand : cur);
        const std::uint64_t uv = cdom == 1 ? cur : cand;
        const int su = sv < 0 ? -1
                              : (static_cast<std::uint64_t>(sv) < uv
                                     ? -1
                                     : (static_cast<std::uint64_t>(sv) > uv));
        c = cdom == 1 ? su : -su;
    }
    return dir == ArgDir::Max ? c > 0 : c < 0;
}

/// A bounded ordered-list slot's readout order: ascending `by` (Sorted,
/// Bottom) or descending `by` (Top), the repr breaking ties either way.
enum class ListKind { Sorted = 0, Top = 1, Bottom = 2 };

using ListItems = dstd::Vector<dstd::Pair<double, dstd::String>>;

inline bool list_item_less(ListKind kind,
                           const dstd::Pair<double, dstd::String>& a,
                           const dstd::Pair<double, dstd::String>& b) {
    if (a.first != b.first)
        return kind == ListKind::Top ? a.first > b.first : a.first < b.first;
    return a.second < b.second;
}

/// Sort into readout order and, when `k > 0`, drop everything past k. Which
/// element is dropped is a pure function of the contents, so a bounded slot
/// merges order-independently.
inline void list_bound(ListItems& v, ListKind kind, std::size_t k) {
    std::sort(v.begin(), v.end(),
              [kind](const dstd::Pair<double, dstd::String>& a,
                     const dstd::Pair<double, dstd::String>& b) {
                  return list_item_less(kind, a, b);
              });
    if (k > 0 && v.size() > k) v.resize(k);
}

/// The k smallest element hashes seen, each carrying its repr (KMV / bottom-k
/// min-hash). Shared by Distinct (the estimate) and Sample (the reprs).
using KmvMap = dstd::Map<std::uint64_t, dstd::String>;

inline void kmv_trim(KmvMap& m, std::size_t k) {
    while (m.size() > k) m.erase(std::prev(m.end()));
}

/// SpaceSaving counters: at most k (value -> count) pairs.
using SpaceSavingMap = dstd::Map<dstd::String, std::uint64_t>;

/// Offer `count` occurrences of `value` to a SpaceSaving summary: bump an
/// existing counter, take a free one, else evict the smallest counter and
/// inherit its count. std::map orders by value, so the evicted minimum is the
/// lexicographically smallest of the tied minima and the summary stays a pure
/// function of the multiset of offers.
///
/// Metwally, Agrawal, El Abbadi, "Efficient Computation of Frequent and Top-k
/// Elements in Data Streams", ICDT 2005.
inline void space_saving_offer(SpaceSavingMap& m, std::size_t k,
                               dstd::StringView value, std::uint64_t count) {
    if (k == 0) return;
    auto it = m.find(value);
    if (it != m.end()) {
        it->second += count;
        return;
    }
    if (m.size() < k) {
        m.emplace(value, count);
        return;
    }
    auto min_it = m.begin();
    for (auto i = m.begin(); i != m.end(); ++i)
        if (i->second < min_it->second) min_it = i;
    const std::uint64_t inherited = min_it->second;
    m.erase(min_it);
    m.emplace(value, inherited + count);
}

/// A group keeps its dyn cells sorted by id, so a lookup is a binary search.
struct DynCell {
    FieldStat stat;
    std::uint32_t id = 0;
};

struct DynSketchCell {
    DDSketch sketch{};
    std::uint32_t id = 0;
};

/// Read back, a group state blob with no dyn cell holds at most this many
/// times its bytes in values. The fixed slots of its groups come on top.
inline constexpr std::size_t DESERIALIZE_GROWTH = 2;

/// The fewest bytes a dyn sketch cell takes in a blob, its id, its length and
/// a sketch with no bins. Read back, the cell holds a whole sketch.
inline constexpr std::size_t DYN_SKETCH_CELL_MIN = 56;

/// The growth of a blob read back that may hold dyn sketch cells.
inline constexpr std::size_t DYN_SKETCH_GROWTH = std::max(
    DESERIALIZE_GROWTH, sizeof(DynSketchCell) / DYN_SKETCH_CELL_MIN + 1);

/// The fewest bytes a dyn stat cell takes in a blob, its 4-byte id, the
/// domain byte and the compact mask. Read back, the cell holds a whole stat.
/// The parser divides the bytes left by it to bound a count of cells or words.
inline constexpr std::size_t MIN_DYN_CELL_BYTES = 7;

/// The growth of a blob read back that may hold any dyn cell.
inline constexpr std::size_t DYN_GROWTH =
    std::max(DYN_SKETCH_GROWTH, sizeof(DynCell) / MIN_DYN_CELL_BYTES + 1);

/// The domain is this call's column's, which can differ between batches.
struct DynSlot {
    std::uint32_t id = 0;
    FieldStatDomain domain = FieldStatDomain::F64;
};

/// A group's dyn cells in the light form. A cell is `dyn_light_stride` words,
/// the id word (with DYN_LIGHT_PRESENT set when the name has a value and the
/// mask keeps no count word) then the cells the mask keeps. `carry` holds the
/// net wrap of each cell whose integer sum overflowed.
struct DynLightCells {
    dstd::Vector<std::uint64_t> words;
    dstd::Vector<dstd::Pair<std::uint32_t, std::int64_t>> carry;
};

/// The id word's presence bit. Ids stay below it.
constexpr std::uint64_t DYN_LIGHT_PRESENT = std::uint64_t{1} << 31;
constexpr std::uint64_t DYN_LIGHT_ID = DYN_LIGHT_PRESENT - 1;
constexpr std::uint8_t DYN_LIGHT_PRESENT_BIT = 31;

template <class Cell>
inline bool dyn_cell_before(const Cell& c, std::uint32_t id) {
    return c.id < id;
}

/// The cell of `cells` (sorted by id) for `id`, adding a zero cell in place
/// when the group has not seen that name yet.
template <class Cell>
inline Cell& dyn_slot_of(dstd::Vector<Cell>& cells, std::uint32_t id) {
    // A call's dyn inputs come in the same order in every row, so the id
    // usually extends the vector.
    if (cells.empty() || cells.back().id < id) {
        cells.emplace_back();
        cells.back().id = id;
        return cells.back();
    }
    auto it =
        std::lower_bound(cells.begin(), cells.end(), id, dyn_cell_before<Cell>);
    if (it != cells.end() && it->id == id) return *it;
    it = cells.insert(it, Cell{});
    it->id = id;
    return *it;
}

template <class Cell>
inline const Cell* dyn_slot_find(dstd::Span<const Cell> cells,
                                 std::uint32_t id) {
    const auto it =
        std::lower_bound(cells.begin(), cells.end(), id, dyn_cell_before<Cell>);
    return it != cells.end() && it->id == id ? &*it : nullptr;
}

inline FieldStat& dyn_cell_of(dstd::Vector<DynCell>& cells, std::uint32_t id) {
    return dyn_slot_of(cells, id).stat;
}

inline DDSketch& dyn_sketch_cell_of(dstd::Vector<DynSketchCell>& cells,
                                    std::uint32_t id) {
    return dyn_slot_of(cells, id).sketch;
}

/// The stat of `id` in `cells`, or null when the group has not seen the name.
inline const FieldStat* dyn_find_cell(dstd::Span<const DynCell> cells,
                                      std::uint32_t id) {
    const DynCell* c = dyn_slot_find(cells, id);
    return c ? &c->stat : nullptr;
}

inline const DDSketch* dyn_find_sketch(dstd::Span<const DynSketchCell> cells,
                                       std::uint32_t id) {
    const DynSketchCell* c = dyn_slot_find(cells, id);
    return c ? &c->sketch : nullptr;
}

/// The first slot in [0, n) for which `match(slot)` holds, or -1.
template <class Match>
inline int find_slot(std::size_t n, Match&& match) {
    for (std::size_t k = 0; k < n; ++k)
        if (match(k)) return static_cast<int>(k);
    return -1;
}

// Groups fold by distinct value column, not by spec: sum(dur), mean(dur) and
// var(dur) share one FieldStat per group (accumulated once). Count is
// field-independent (group rows).
class AggState : public dstd::HeapObject {
   public:
    dstd::Vector<AggSpec> specs;
    dstd::Vector<int> spec_field;         // spec -> field index, or -1 (Count)
    dstd::Vector<std::int32_t> field_vc;  // field -> value_col
    dstd::Vector<FieldStatDomain> field_domain;  // field -> accumulation domain
    // field -> the value column's exact type, with the unit and timezone of a
    // temporal one (all widen to the I64 domain above); finalize types the
    // aggregate through agg_output_type from this. Unknown where the state
    // never saw the column (a seeded state).
    dstd::Vector<TypeId> field_type;
    dstd::Vector<TimeUnit> field_time_unit;
    dstd::Vector<dstd::String> field_timezone;
    std::size_t nf = 0;
    bool inited = false;

    // Composite key over N columns: each column keeps its own type (Int64
    // stays Int64, String stays String) - `key_is_bytes[k]` selects which of
    // `ikey_cols[k]` / `skey_cols[k]` holds column k's per-group values.
    // `skey_cols` holds raw bytes regardless of logical type (String/
    // LargeString length-prefixed via string_at, FixedSizeBinary/Decimal128/
    // Decimal256 fixed-width via key_byte_width), so hashing and equality on
    // it are always plain byte comparison. Groups are located by a combined
    // hash of the N cells (hash_combine, no string concatenation) with a
    // column-by-column equality check on collision.
    std::size_t nkeys = 0;
    dstd::Vector<char> key_is_bytes;  // nkeys
    // Domain the raw bits in ikey_cols reinterpret to on finalize/render, so a
    // Uint64 hash key > 2^63 or a Float64 key keeps its real type.
    dstd::Vector<FieldStatDomain> key_domain;  // nkeys
    // The key column's exact TypeId (Date32/64, Time32/64, Timestamp,
    // Duration all widen to the I64 domain above); finalize retags the group
    // key with this instead of a bare Int64.
    dstd::Vector<TypeId> key_type;  // nkeys
    // 1 where a String key column holds canonical JSON text, so finalize
    // keeps the flag on the group key.
    dstd::Vector<char> key_json;  // nkeys
    // Time32/Time64/Timestamp/Duration key_type only: the unit (and, for
    // Timestamp, the timezone) the raw I64 bits in ikey_cols are expressed
    // in, so finalize retags the group key with the source's own unit
    // instead of defaulting to Micro/naive.
    dstd::Vector<TimeUnit> key_time_unit;     // nkeys
    dstd::Vector<dstd::String> key_timezone;  // nkeys
    // FixedSizeBinary/Decimal128/Decimal256 key_type only: the per-row byte
    // width (FixedSizeBinary's own fixed_size, or 16/32 for Decimal128/256)
    // read_bits-of-the-bytes-domain slices skey_cols cells at, and finalize
    // retags the group key with. 0 (unused) for String/LargeString, whose
    // cells are already length-delimited.
    dstd::Vector<std::int32_t> key_byte_width;  // nkeys
    // Decimal128/Decimal256 key_type only: the source column's precision and
    // scale, so finalize retags the group key with the exact decimal type
    // instead of a bare Decimal128(0, 0).
    dstd::Vector<std::int32_t> key_decimal_precision;    // nkeys
    dstd::Vector<std::int32_t> key_decimal_scale;        // nkeys
    dstd::Vector<dstd::Vector<std::int64_t>> ikey_cols;  // nkeys * ngroups
    dstd::Vector<dstd::Vector<dstd::String>> skey_cols;  // nkeys * ngroups
    // 1 where column k's key is null for the group: a null key is its own
    // group, distinct from 0 / "" (the value cell then holds nothing).
    dstd::Vector<dstd::Vector<std::uint8_t>> nkey_cols;  // nkeys * ngroups
    // The key hash of a row to its first group, one flat probe per row; a
    // group with the same hash as an earlier one (a true collision) chains
    // from it through `next_in_bucket`, so no bucket owns a vector.
    dstd::HashMap<std::uint64_t, std::int64_t> key_buckets;
    dstd::Vector<std::int64_t> next_in_bucket;  // per group, -1 ends a chain
    // Up to three 8-byte keys over dense value ranges index their group
    // here (the keys packed as mixed-radix digits over direct_lo /
    // direct_span), -1 for one not seen yet; a cache in front of
    // key_buckets, which still holds every group. Empty when the ranges are
    // too wide or a key is not that shape; cleared on a rebuild.
    dstd::Vector<std::int64_t> direct_groups;
    // An open-addressing table in front of key_buckets for string-keyed
    // rows: each key cell as words (a string of up to 16 bytes as its length
    // and two words), a slot the hash's top bits over the group id, the
    // groups' words in fast_words (fast_stride each) and their hash in
    // fast_hash. A group the words cannot hold has FAST_NONE there and is
    // reached through key_buckets only. Refused once a group arrives by
    // another path (a merge).
    static constexpr std::uint64_t FAST_NONE = ~std::uint64_t{0};
    dstd::Vector<std::uint64_t> fast_slots;
    dstd::Vector<std::uint64_t> fast_words;
    dstd::Vector<std::uint64_t> fast_hash;
    std::size_t fast_stride = 0;
    bool fast_refused = false;
    std::uint64_t direct_lo[3] = {0, 0, 0};
    std::uint64_t direct_span[3] = {0, 0, 0};
    // The span a refused table needed: a call whose limit is below it does not
    // ask again. NO_DIRECT refuses for good.
    static constexpr std::uint64_t NO_DIRECT = ~std::uint64_t{0};
    std::uint64_t direct_refused = 0;
    dstd::Vector<std::uint64_t> counts;  // per group: rows seen
    // The plain loop's accumulator when every reducer is count / sum /
    // mean / min / max: a count and three cells as bits in the field's
    // domain, one line for two fields where FieldStat takes one each.
    // While `light_on`, `light` (groups * nf) stands in for `fstats`, which
    // is empty; settle_light() folds it into fstats before anything else
    // reads them.
    // A group's row is a presence word (bit f: field f has a value) and then,
    // per field, only the cells its reducers read, in the order count, sum,
    // min, max, as bits in the field's domain: a field that is only summed (or
    // only min'd, or only max'd) takes one word where a general cell took four.
    // A variance or standard deviation adds three words after those (the mean
    // as the pair shift + cmean, and the sum of squared deviations cm2), the
    // fields FieldStat's Welford update keeps for them, so a std column takes
    // seven words at most where a FieldStat took fourteen.
    // `light` holds light_stride words a group.
    static constexpr std::uint8_t LIGHT_SUM = 1;   // sum and mean read it
    static constexpr std::uint8_t LIGHT_MIN = 2;
    static constexpr std::uint8_t LIGHT_MAX = 4;
    static constexpr std::uint8_t LIGHT_N = 8;     // count, mean: a count word
    static constexpr std::uint8_t LIGHT_MOM = 16;  // var, std: three words
    dstd::Vector<std::uint64_t> light;
    dstd::Vector<std::uint8_t> light_mask;  // field -> LIGHT_* cells it keeps
    dstd::Vector<std::uint32_t>
        light_off;  // field -> word offset in a group row
    std::size_t light_stride = 0;
    // Field -> 1 once a value has the top bit of its integer domain (a
    // negative Int64, a UInt64 past 2^63) that its light cells keep no word
    // to show (see light_hides_top). light_stat shows it in the missing word.
    dstd::Vector<char> light_top;
    // Whether field f keeps a value but no light word that shows its top bit:
    // the min of a signed field, the max of an unsigned one.
    bool light_hides_top(std::size_t f) const {
        const std::uint8_t m = light_mask[f];
        if ((m & (LIGHT_SUM | LIGHT_MIN | LIGHT_MAX)) == 0) return false;
        switch (field_domain[f]) {
            case FieldStatDomain::I64:
                return (m & LIGHT_MIN) == 0;
            case FieldStatDomain::U64:
                return (m & LIGHT_MAX) == 0;
            case FieldStatDomain::F64:
                return false;
        }
        return false;
    }
    // The cell layout from the specs; the state must hold no group yet.
    void init_light() {
        light_top.assign(nf, 0);
        light_mask.assign(nf, 0);
        for (std::size_t i = 0; i < specs.size(); ++i) {
            const int f = spec_field[i];
            if (f < 0) continue;
            switch (specs[i].op) {
                case AggOp::Sum:
                    light_mask[static_cast<std::size_t>(f)] |= LIGHT_SUM;
                    break;
                case AggOp::Mean:
                    light_mask[static_cast<std::size_t>(f)] |=
                        LIGHT_SUM | LIGHT_N;
                    break;
                case AggOp::CountValid:
                    light_mask[static_cast<std::size_t>(f)] |= LIGHT_N;
                    break;
                case AggOp::Min:
                    light_mask[static_cast<std::size_t>(f)] |= LIGHT_MIN;
                    break;
                case AggOp::Max:
                    light_mask[static_cast<std::size_t>(f)] |= LIGHT_MAX;
                    break;
                case AggOp::Var:
                case AggOp::Std:
                    light_mask[static_cast<std::size_t>(f)] |=
                        LIGHT_MOM | LIGHT_N;
                    break;
                default:
                    break;
            }
        }
        light_off.assign(nf, 0);
        light_stride = 1;  // the presence word
        for (std::size_t f = 0; f < nf; ++f) {
            // The presence word holds 64 fields; a later one keeps a count.
            if (f >= 64) light_mask[f] |= LIGHT_N;
            light_off[f] = static_cast<std::uint32_t>(light_stride);
            light_stride += light_words(light_mask[f]);
        }
        light.clear();
    }
    // Net wraps of an integer light sum by `light` index (FieldStat::ecarry),
    // present only once that sum wraps.
    dstd::HashMap<std::size_t, std::int64_t> light_carry;
    bool light_on = false;
    // Per group, the least row index that fed it, kept by the accumulate
    // loops and the merge (a group that came in any other way, a
    // deserialize, has none: the vector is then shorter than the groups
    // and the order is not restored).
    dstd::Vector<std::int64_t> group_first_row;
    // Row index of row 0 of the batch being accumulated (agg_set_row_base).
    std::int64_t row_base = 0;
    // Set once a batch starts before the one folded before it.
    bool rows_back = false;
    // What the cells of a float sum or mean can hold at most, as a chunk
    // driver counts it (agg_accumulate_exact); a state that was merged or read
    // back can hold any.
    double float_bound = 0.0;
    // The value columns of the float sums (agg_float_sum_columns), taken at the
    // first fold so that a fold of one row does not list them again.
    dstd::Vector<std::int32_t> float_cols;
    bool float_cols_known = false;
    // The caller of a fold holds the room of the parts of its float columns.
    bool parts_asked = false;
    // When set, the original row of batch row i is row_ids[i] (a batch that
    // is a gather of rows, agg_set_row_ids); row_base is then not used.
    const std::int64_t* row_ids = nullptr;
    std::int64_t row_of(std::int64_t i) const {
        return row_ids ? row_ids[i] : row_base + i;
    }
    dstd::Vector<FieldStat> fstats;  // groups * nf

    // First/Last state, allocated (groups * nf) only when `has_fl`. First/Last
    // are order-independent: each keeps the value at the smallest / largest
    // global row index seen for the group, so parallel-chunk merge order does
    // not matter. `fl_*_idx == -1` means no non-null value yet.
    bool has_fl = false;
    dstd::Vector<char> field_is_str;  // field -> value column is String
    // Per field, 1 when its text is JSON text (a column of text and numbers).
    dstd::Vector<std::uint8_t> field_json;
    dstd::Vector<std::uint64_t> fl_first;   // fixed-width raw bits
    dstd::Vector<std::uint64_t> fl_last;
    dstd::Vector<dstd::String> fl_first_s;  // string values
    dstd::Vector<dstd::String> fl_last_s;
    dstd::Vector<std::int64_t> fl_first_idx;
    dstd::Vector<std::int64_t> fl_last_idx;

    // Per-group DDSketch state for Pct, allocated (groups * n_sketch) only when
    // `has_sketch`. All Pct specs on one field share a single sketch slot (the
    // quantiles read the same sketch); `field_sketch[field] == -1` marks a
    // field with no sketch.
    bool has_sketch = false;
    std::size_t n_sketch = 0;
    dstd::Vector<int> field_sketch;
    dstd::Vector<DDSketch> sketches;

    // ArgMax/ArgMin: a slot per distinct (by_col, direction) pair holds the
    // extreme `by` seen, and every spec bound to that slot keeps its own repr
    // of its own `value_col` at that same row. Sharing the slot is what makes N
    // specs naming one `by` column report one whole winning row. A tie on `by`
    // goes to the smaller row id (`arg_row`), so partials merge in any order.
    // `arg_by_col`/`arg_val_col` are raw indices into the `values` array passed
    // to accumulate.
    bool has_arg = false;
    std::size_t n_arg = 0;                  // (by_col, direction) slots
    std::size_t n_arg_repr = 0;             // ArgMax/ArgMin specs
    dstd::Vector<int> spec_arg;             // spec -> slot, or -1
    dstd::Vector<int> spec_arg_repr;        // spec -> repr index, or -1
    dstd::Vector<std::int32_t> arg_by_col;  // slot -> by_col
    dstd::Vector<ArgDir> arg_dir;           // slot -> direction
    dstd::Vector<dstd::Vector<int>> arg_slot_reprs;  // slot -> reprs, ascending
    dstd::Vector<std::int32_t> arg_val_col;          // repr -> value_col
    dstd::Vector<double> arg_by;                     // groups * n_arg
    dstd::Vector<char> arg_has;                      // groups * n_arg
    dstd::Vector<std::int64_t> arg_row;              // groups * n_arg
    dstd::Vector<dstd::String> arg_repr;             // groups * n_arg_repr

    // ArgMaxPos/ArgMinPos: a slot per spec. Per group and slot, `apos_dom` is 0
    // until a present value is seen, then the domain (a FieldStatDomain + 1) of
    // the winning value held in `apos_bits`, and `apos_rank` the winner's
    // position among the group's rows. States merge in row order: the rank of
    // the other side's winner is shifted by the rows this side holds, and a
    // tie keeps this side's winner. `apos_unordered` marks a merge whose other
    // side starts before this one (agg_check reports it).
    bool has_apos = false;
    std::size_t n_apos = 0;
    dstd::Vector<int> spec_apos;            // spec -> slot, or -1
    dstd::Vector<std::int32_t> apos_col;    // slot -> value_col
    dstd::Vector<ArgDir> apos_dir;          // slot -> direction
    dstd::Vector<std::uint64_t> apos_bits;  // groups * n_apos
    dstd::Vector<std::int64_t> apos_rank;   // groups * n_apos
    dstd::Vector<std::uint8_t> apos_dom;    // groups * n_apos
    bool apos_unordered = false;

    // BitwiseAnd/Or/Xor: a slot per spec. `bw_acc` is the 64-bit word the
    // present values fold into (an integer sign-extended, a Bool as 0 or 1) and
    // `bw_seen` is 0 until a present value arrives; merge folds a seen other
    // side with the slot's operation, so the order of the merge does not
    // matter.
    bool has_bw = false;
    std::size_t n_bw = 0;
    dstd::Vector<int> spec_bw;           // spec -> slot, or -1
    dstd::Vector<std::int32_t> bw_col;   // slot -> value_col
    dstd::Vector<AggOp> bw_op;           // slot -> operation
    dstd::Vector<TypeId> bw_type;        // slot -> column type, once seen
    dstd::Vector<std::uint8_t> bw_sign;  // slot -> BW_* flags
    dstd::Vector<std::uint64_t> bw_acc;  // groups * n_bw
    dstd::Vector<std::uint8_t> bw_seen;  // groups * n_bw

    // BitOr: one slot per distinct value column; the accumulator is the u64 OR
    // (identity 0), so merge is an OR.
    bool has_bitor = false;
    std::size_t n_bitor = 0;
    dstd::Vector<int> spec_bitor;           // spec -> slot, or -1
    dstd::Vector<std::int32_t> bitor_val_col;
    dstd::Vector<std::uint64_t> bitor_acc;  // groups * n_bitor

    // Prod: one slot per distinct value column; the accumulator is the
    // Float64 product (identity 1), so merge is a multiply.
    bool has_prod = false;
    std::size_t n_prod = 0;
    dstd::Vector<int> spec_prod;    // spec -> slot, or -1
    dstd::Vector<std::int32_t> prod_val_col;
    dstd::Vector<double> prod_acc;  // groups * n_prod

    // Quantile: one slot per distinct value column holding every present
    // value of the group as a double, so merge is a concatenation and the
    // quantile is read at finalize.
    bool has_qv = false;
    std::size_t n_qv = 0;
    dstd::Vector<int> spec_qv;              // spec -> slot, or -1
    dstd::Vector<std::int32_t> qv_val_col;
    dstd::Vector<dstd::Vector<double>> qv;  // groups * n_qv

    // SketchQuantile: one slot per distinct value column holding the merge of
    // every valid serialized DDSketch of the group; the quantile is read at
    // finalize, so specs with different `param` share a slot. An empty sketch
    // marks a group with no valid input. A sketch of another accuracy than
    // the default is skipped (merge_default_accuracy).
    bool has_msk = false;
    std::size_t n_msk = 0;
    dstd::Vector<int> spec_msk;     // spec -> slot, or -1
    dstd::Vector<std::int32_t> msk_val_col;
    dstd::Vector<MergeSketch> msk;  // groups * n_msk

    // Distinct + Sample: one KMV slot per distinct (value column, k) pair,
    // holding the k smallest element hashes with their reprs. Merge is a
    // union re-trimmed to k, so the sketch is order-independent.
    bool has_kmv = false;
    std::size_t n_kmv = 0;
    dstd::Vector<int> spec_kmv;  // spec -> slot, or -1
    dstd::Vector<std::int32_t> kmv_val_col;
    dstd::Vector<std::size_t> kmv_k;
    dstd::Vector<KmvMap> kmv;    // groups * n_kmv

    // ListSorted + TopK + BottomK: one slot per distinct (value column, by
    // column, kind, k); `lst_k[slot] == 0` is the unbounded ListSorted.
    bool has_lst = false;
    std::size_t n_lst = 0;
    dstd::Vector<int> spec_lst;  // spec -> slot, or -1
    dstd::Vector<std::int32_t> lst_val_col;
    dstd::Vector<std::int32_t> lst_by_col;
    dstd::Vector<ListKind> lst_kind;
    dstd::Vector<std::size_t> lst_k;
    dstd::Vector<ListItems> lst;  // groups * n_lst

    // ApproxTopK: one SpaceSaving summary per distinct (value column, k).
    bool has_ss = false;
    std::size_t n_ss = 0;
    dstd::Vector<int> spec_ss;                 // spec -> slot, or -1
    dstd::Vector<std::int32_t> ss_val_col;
    dstd::Vector<std::size_t> ss_k;
    dstd::Vector<SpaceSavingMap> ss_counters;  // groups * n_ss

    // Co-moments (Corr/CovarPop/CovarSamp/RegrSlope/RegrIntercept/RegrR2): one
    // slot per distinct (value column, by column) pair over x = by, y = value.
    // One CoStat per group and slot: central co-moments, merged with the Chan
    // combination (associative, so any partitioning gives the one-pass result).
    bool has_co = false;
    std::size_t n_co = 0;
    dstd::Vector<int> spec_co;  // spec -> slot, or -1
    dstd::Vector<std::int32_t> co_val_col;
    dstd::Vector<std::int32_t> co_by_col;
    dstd::Vector<CoStat> co;    // each groups * n_co

    // SetUnion: one slot per SetUnion spec (no field-level dedup, mirroring the
    // View's AggSchema). `set_val_col` is a raw index into `values`.
    bool has_set = false;
    std::size_t n_set = 0;
    dstd::Vector<int> spec_set;  // spec -> set slot, or -1
    dstd::Vector<std::int32_t> set_val_col;
    // Per slot, the element type with its unit, zone and decimal scale, so a
    // typed set rebuilds dates, timestamps and decimals in their own type.
    dstd::Vector<DataType> set_elem_type;
    // Sorted once at finalize; a hash set takes the inserts.
    using StringSet = dstd::HashSet<dstd::String>;
    dstd::Vector<StringSet> sets;    // groups * n_set
    dstd::Vector<RawForm> raw_form;  // value column -> form of its texts

    // Occupancy: one slot per distinct (ts col, dur col, occ_cell) triple (all
    // occupancy ops on the same inputs share one delta-map, mirroring the
    // View's single per-group state). A slot holds a sparse +1/-1 endpoint
    // delta-map plus sum(dur)/min(ts)/max(end), all associative so
    // parallel/spilled partials merge exactly.
    using OccDeltas = dstd::HashMap<std::uint64_t, std::int64_t>;
    bool has_occ = false;
    std::size_t n_occ = 0;
    dstd::Vector<int> spec_occ;              // spec -> occ slot, or -1
    dstd::Vector<std::int32_t> occ_val_col;  // slot -> ts value_col
    dstd::Vector<std::int32_t> occ_by_col;   // slot -> dur by_col
    dstd::Vector<std::uint64_t> occ_cell;    // slot -> endpoint-snap tolerance
    dstd::Vector<OccDeltas> occ_deltas;      // groups * n_occ
    dstd::Vector<std::uint64_t> occ_total;   // groups * n_occ
    dstd::Vector<std::uint64_t> occ_ts;      // groups * n_occ (min; init max)
    dstd::Vector<std::uint64_t> occ_te;      // groups * n_occ (max; init 0)

    // Udaf: one slot per Udaf spec. `binding` is made at the first accumulate,
    // from the types of the spec's argument columns, and is shared by every
    // table of the slot, so a state made from this one (an extract, a
    // regroup, a reorder) needs no new bind. `states` holds a slot's groups
    // and grows to the group count when something reads or merges it
    // (udaf_sync), not as each group is added.
    struct UdafSlot {
        std::size_t spec = 0;
        dstd::SharedPtr<const UdafRecord> record;  // null: the name is unknown
        dstd::Vector<TypeId> arg_types;
        dstd::SharedPtr<const UdafBinding> binding;
        dstd::UniquePtr<UdafStates> states;
    };
    bool has_udaf = false;
    bool udaf_serial = false;  // a UDAF that two threads must not feed at once
    dstd::Vector<int> spec_udaf;  // spec -> udaf slot, or -1
    // Mutable: a const reader (finalize, serialize) makes a table and grows it.
    mutable dstd::Vector<UdafSlot> udafs;
    // The first error of a UDAF call that cannot return one (finalize,
    // serialize, merge, reorder); agg_check reports it.
    mutable dstd::Optional<dstd::Error> udaf_error;

    void init_udaf_layout();
    /// Binds each slot on its first batch and checks the later ones against
    /// it; `values` are the columns accumulate reads.
    dstd::Result<void> udaf_prepare(dstd::Span<const Series* const> values);
    /// Feeds rows [begin, end) of `values`: row begin + i goes to group
    /// gids[i].
    dstd::Result<void> udaf_update(dstd::Span<const std::int64_t> gids,
                                   dstd::Span<const Series* const> values,
                                   std::int64_t begin, std::int64_t end);
    /// The table of slot `i`, made from its binding when it has none.
    dstd::Result<UdafStates*> udaf_table(std::size_t i) const;
    /// Makes every table hold ngroups() groups.
    dstd::Result<void> udaf_sync() const;
    /// Merges group from[i] of `other` into group into[i] of this state, each
    /// slot, `other` unchanged. Failures go to udaf_error.
    void udaf_combine(const AggState& other,
                      dstd::Span<const std::int64_t> into,
                      dstd::Span<const std::int64_t> from);
    /// Puts each table's groups in perm order (group i becomes old group
    /// perm[i]).
    void udaf_permute(dstd::Span<const std::int64_t> perm);
    /// Copies slot bindings and argument types of `other`, which hold no
    /// states here.
    void udaf_adopt(const AggState& other);
    std::size_t udaf_bytes() const;
    /// The result column of spec `spec`, one row per group; all null, with
    /// udaf_error set, when the UDAF fails.
    Series udaf_column(std::size_t spec) const;
    /// The argument columns of a Udaf spec: `value_col`, then `args`.
    static dstd::Vector<std::int32_t> udaf_arg_cols(const AggSpec& sp);
    void udaf_note(dstd::Error error) const {
        if (!udaf_error) udaf_error = std::move(error);
    }

    // Name-keyed dyn side-table: per group, one FieldStat (and, when a Pct
    // reduction is configured, one DDSketch) per auto-discovered argument name.
    // The name set is data-dependent (grows during accumulate) and merges by
    // name-union, so a single streaming pass builds per-argument aggregates
    // without a name pre-scan. A name is interned once and then named by id.
    // `dyn_domain` is the domain of the first input column seen for the name,
    // which fixes its column type.
    bool has_dyn = false;
    bool dyn_has_sketch = false;
    dstd::Vector<AggDynSpec> dyn_specs;
    dstd::String
        init_error;  // agg_new found a bad dyn spec; accumulate reports it
    dstd::Vector<dstd::String> dyn_names;
    dstd::HashMap<dstd::String, std::uint32_t, dstd::TransparentStringHash,
                  dstd::TransparentStringEqual>
        dyn_ids;
    dstd::Vector<FieldStatDomain> dyn_domain;
    dstd::Vector<dstd::Vector<DynCell>> dyn_fs;            // ngroups
    dstd::Vector<dstd::Vector<DynSketchCell>> dyn_sketch;  // ngroups
    // The cells the light form holds instead, when `dyn_light_on`, never both.
    // One mask serves every name, so a group's cells are fixed-size word
    // records.
    dstd::Vector<DynLightCells> dyn_light;  // ngroups
    std::size_t dyn_light_stride = 0;  // words a cell, the id word included
    bool dyn_light_ok = false;  // every dyn spec reads what the light row keeps
    bool dyn_light_on = false;
    std::uint8_t dyn_light_mask = 0;
    // The accumulate call's dyn inputs, resolved before its row loop.
    dstd::Vector<DynSlot> dyn_slots;

    /// The id no dyn name has.
    static constexpr std::uint32_t NO_DYN_ID = 0xFFFFFFFFu;

    dstd::StringView dyn_name(std::uint32_t id) const {
        const dstd::String& n = dyn_names[static_cast<std::size_t>(id)];
        return dstd::StringView(n.data(), n.size());
    }
    /// The id of a dyn name, or NO_DYN_ID when this state has not seen it.
    std::uint32_t dyn_id_of(dstd::StringView name) const {
        const auto it = dyn_ids.find(name);
        return it == dyn_ids.end() ? NO_DYN_ID : it->second;
    }
    /// The id of a dyn name, interning the name with `domain` on first use.
    std::uint32_t dyn_intern(dstd::StringView name, FieldStatDomain domain) {
        const auto it = dyn_ids.find(name);
        if (it != dyn_ids.end()) return it->second;
        const auto id = static_cast<std::uint32_t>(dyn_names.size());
        dyn_names.emplace_back(name.data(), name.size());
        dyn_domain.push_back(domain);
        dyn_ids.emplace(dstd::String(name), id);
        return id;
    }
    /// Intern every name of `other`, returning other's id -> this state's id.
    /// Mutates the name table, so call it before a parallel merge.
    dstd::Vector<std::uint32_t> dyn_remap(const AggState& other) {
        dstd::Vector<std::uint32_t> out;
        out.reserve(other.dyn_names.size());
        for (std::size_t i = 0; i < other.dyn_names.size(); ++i)
            out.push_back(
                dyn_intern(other.dyn_name(static_cast<std::uint32_t>(i)),
                           other.dyn_domain[i]));
        return out;
    }

    /// The light cells a dyn spec reads out of a name's cell. `fits` is false
    /// for an op the light row cannot hold.
    static std::uint8_t dyn_light_bits(AggOp op, bool& fits) {
        fits = true;
        switch (op) {
            case AggOp::Count:
            case AggOp::CountValid:
                return LIGHT_N;  // the reduction reads the cell's own count
            case AggOp::Sum:
                return LIGHT_SUM;
            case AggOp::Mean:
                return static_cast<std::uint8_t>(LIGHT_SUM | LIGHT_N);
            case AggOp::Min:
                return LIGHT_MIN;
            case AggOp::Max:
                return LIGHT_MAX;
            case AggOp::Var:
            case AggOp::Std:
                return static_cast<std::uint8_t>(LIGHT_MOM | LIGHT_N);
            case AggOp::Pct:
                return 0;  // the reduction reads its sketch, not the cell
            default:
                fits = false;
                return 0;
        }
    }

    static std::size_t light_words(std::uint8_t mask) {
        return static_cast<std::size_t>((mask & LIGHT_N) != 0) +
               static_cast<std::size_t>((mask & LIGHT_SUM) != 0) +
               static_cast<std::size_t>((mask & LIGHT_MIN) != 0) +
               static_cast<std::size_t>((mask & LIGHT_MAX) != 0) +
               3 * static_cast<std::size_t>((mask & LIGHT_MOM) != 0);
    }

    /// The light dyn mask and record size this state's specs need, or
    /// `dyn_light_ok` false for the specs the light row cannot hold.
    void dyn_light_layout() {
        bool fits = has_dyn;
        std::uint8_t mask = 0;
        for (const AggDynSpec& d : dyn_specs) {
            bool op_fits = true;
            const std::uint8_t bits = dyn_light_bits(d.op, op_fits);
            if (!op_fits) fits = false;
            mask = static_cast<std::uint8_t>(mask | bits);
        }
        dyn_light_ok = fits;
        dyn_light_mask = fits ? mask : 0;
        dyn_light_stride = 1 + light_words(dyn_light_mask);
    }

    /// The light cell of `id` in group `g`, or null when the group has none.
    const std::uint64_t* dyn_light_find(std::int64_t g,
                                        std::uint32_t id) const {
        const dstd::Vector<std::uint64_t>& w =
            dyn_light[static_cast<std::size_t>(g)].words;
        const std::size_t at = dyn_light_lower(w, id);
        return at < w.size() && (w[at] & DYN_LIGHT_ID) == id ? &w[at] : nullptr;
    }

    /// The light cell of `id` in group `g`, adding one in id order when the
    /// group has not seen that name yet.
    std::uint64_t* dyn_light_cell(std::int64_t g, std::uint32_t id) {
        dstd::Vector<std::uint64_t>& w =
            dyn_light[static_cast<std::size_t>(g)].words;
        const std::size_t at = dyn_light_lower(w, id);
        if (at == w.size() || (w[at] & DYN_LIGHT_ID) != id) {
            w.insert(w.begin() + static_cast<std::ptrdiff_t>(at),
                     dyn_light_stride, 0);
            w[at] = id;
        }
        return &w[at];
    }

    /// The word index of `id`'s cell in a group's `words`, or its size when the
    /// cell is absent.
    std::size_t dyn_light_lower(dstd::Span<const std::uint64_t> w,
                                std::uint32_t id) const {
        std::size_t lo = 0, hi = w.size() / dyn_light_stride;
        // A call's dyn inputs come in the same order in every row, so the id
        // usually extends the block.
        if (hi != 0 && (w[(hi - 1) * dyn_light_stride] & DYN_LIGHT_ID) < id)
            lo = hi;
        else
            while (lo < hi) {
                const std::size_t m = (lo + hi) / 2;
                if ((w[m * dyn_light_stride] & DYN_LIGHT_ID) < id)
                    lo = m + 1;
                else
                    hi = m;
            }
        return lo * dyn_light_stride;
    }

    template <class Carry>
    static auto dyn_light_carry_find(Carry& c, std::uint32_t id) {
        return std::lower_bound(
            c.begin(), c.end(), id,
            [](const dstd::Pair<std::uint32_t, std::int64_t>& p,
               std::uint32_t v) { return p.first < v; });
    }

    /// The net wrap of `id`'s sum in group `g`, 0 when it never overflowed.
    std::int64_t dyn_light_carry_of(std::int64_t g, std::uint32_t id) const {
        const auto& c = dyn_light[static_cast<std::size_t>(g)].carry;
        const auto it = dyn_light_carry_find(c, id);
        return it != c.end() && it->first == id ? it->second : 0;
    }

    void dyn_light_carry_add(std::int64_t g, std::uint32_t id,
                             std::int64_t wrap) {
        auto& c = dyn_light[static_cast<std::size_t>(g)].carry;
        const auto it = dyn_light_carry_find(c, id);
        if (it != c.end() && it->first == id)
            it->second += wrap;
        else
            c.insert(it, dstd::Pair<std::uint32_t, std::int64_t>{id, wrap});
    }

    /// Set `id`'s wrap in group `g`, dropping the entry at zero.
    void dyn_light_carry_set(std::int64_t g, std::uint32_t id,
                             std::int64_t wrap) {
        auto& c = dyn_light[static_cast<std::size_t>(g)].carry;
        const auto it = dyn_light_carry_find(c, id);
        if (it != c.end() && it->first == id) {
            if (wrap == 0)
                c.erase(it);
            else
                it->second = wrap;
        } else if (wrap != 0) {
            c.insert(it, dstd::Pair<std::uint32_t, std::int64_t>{id, wrap});
        }
    }

    FieldStat dyn_light_stat_of(std::int64_t g, std::uint32_t id,
                                const std::uint64_t* cell) const {
        FieldStat f =
            light_words_stat(cell, 1, dyn_light_mask, DYN_LIGHT_PRESENT_BIT,
                             dyn_domain[static_cast<std::size_t>(id)]);
        f.ecarry = dyn_light_carry_of(g, id);
        return f;
    }

    /// The stat of dyn name `id` in group `g`, false when the group has no cell
    /// for it.
    bool dyn_stat_at(std::int64_t g, std::uint32_t id, FieldStat& out) const {
        if (dyn_light_on) {
            const std::uint64_t* cell = dyn_light_find(g, id);
            if (cell == nullptr) return false;
            out = dyn_light_stat_of(g, id, cell);
            return true;
        }
        const FieldStat* f =
            dyn_find_cell(dyn_fs[static_cast<std::size_t>(g)], id);
        if (f == nullptr) return false;
        out = *f;
        return true;
    }

    /// Visit a group's dyn cells in id order. The stat is only valid for the
    /// call, as the light form builds it from the cell's words.
    template <class F>
    void dyn_each_cell(std::int64_t g, F&& f) const {
        if (dyn_light_on) {
            const dstd::Vector<std::uint64_t>& w =
                dyn_light[static_cast<std::size_t>(g)].words;
            for (std::size_t off = 0; off < w.size(); off += dyn_light_stride) {
                const auto id =
                    static_cast<std::uint32_t>(w[off] & DYN_LIGHT_ID);
                FieldStat st = light_words_stat(
                    w.data() + off, 1, dyn_light_mask, DYN_LIGHT_PRESENT_BIT,
                    dyn_domain[static_cast<std::size_t>(id)]);
                st.ecarry = dyn_light_carry_of(g, id);
                f(id, st);
            }
            return;
        }
        for (const DynCell& c : dyn_fs[static_cast<std::size_t>(g)])
            f(c.id, c.stat);
    }

    /// Merge `o` into `id`'s light cell in group `g`, combining moments as
    /// FieldStat::merge does. `o`'s domain must be the one the name keeps.
    /// False, with the cell unchanged, when the float sum passes the largest
    /// double: a light cell has no room for the scaled part, so the caller
    /// settles to full cells and merges there.
    bool dyn_light_merge(std::int64_t g, std::uint32_t id, const FieldStat& o) {
        if (o.n == 0) return true;
        std::uint64_t* cell = dyn_light_cell(g, id);
        FieldStat dst =
            light_words_stat(cell, 1, dyn_light_mask, DYN_LIGHT_PRESENT_BIT,
                             dyn_domain[static_cast<std::size_t>(id)]);
        dst.ecarry = dyn_light_carry_of(g, id);
        dst.merge(o);
        if (dst.wide) return false;
        dyn_light_store(g, id, cell, dst);
        return true;
    }

    /// Whether this state's light form can hold every cell `other` brings. A
    /// cell's words are read in its name's domain, so a cell of another domain
    /// needs the full form.
    bool dyn_light_holds(const AggState& other,
                         const dstd::Vector<std::uint32_t>* map) const {
        const auto my_id = [&](std::uint32_t id) {
            return map == nullptr ? id : (*map)[static_cast<std::size_t>(id)];
        };
        if (other.dyn_light_on) {
            for (std::size_t i = 0; i < other.dyn_names.size(); ++i)
                if (other.dyn_domain[i] !=
                    dyn_domain[my_id(static_cast<std::uint32_t>(i))])
                    return false;
            return true;
        }
        for (const dstd::Vector<DynCell>& cells : other.dyn_fs)
            for (const DynCell& c : cells)
                if (c.stat.n != 0 && c.stat.domain != dyn_domain[my_id(c.id)])
                    return false;
        return true;
    }

    /// Take the light dyn form for a merge destination that holds no group
    /// yet, when it can hold every cell `other` brings. A destination already
    /// light keeps it, or settles back to full cells for `other`.
    bool dyn_light_open_for_merge(const AggState& other,
                                  const dstd::Vector<std::uint32_t>* map) {
        if (!dyn_light_ok) return false;
        if (dyn_light_on) {
            if (!other.has_dyn || dyn_light_holds(other, map)) return true;
            dyn_settle();
            return false;
        }
        if (other.has_dyn && !dyn_light_holds(other, map)) return false;
        for (const dstd::Vector<DynCell>& cells : dyn_fs)
            if (!cells.empty()) return false;
        dyn_light_on = true;
        dyn_light.assign(static_cast<std::size_t>(ngroups()), DynLightCells{});
        dyn_fs.clear();
        dstd::shrink_to_fit(dyn_fs);
        return true;
    }

    void dyn_settle() {
        if (!dyn_light_on) return;
        dyn_fs.resize(static_cast<std::size_t>(ngroups()));
        for (std::int64_t g = 0; g < ngroups(); ++g) {
            dstd::Vector<DynCell>& cells = dyn_fs[static_cast<std::size_t>(g)];
            dyn_each_cell(g, [&](std::uint32_t id, const FieldStat& f) {
                cells.push_back(DynCell{f, id});
            });
        }
        dyn_light_on = false;
        dyn_light.clear();
        dstd::shrink_to_fit(dyn_light);
    }

    void dyn_light_store(std::int64_t g, std::uint32_t id, std::uint64_t* cell,
                         const FieldStat& f) {
        const std::uint8_t mask = dyn_light_mask;
        std::size_t pos = 1;
        if ((mask & LIGHT_N) != 0) {
            cell[pos++] = f.n;
        } else {
            cell[0] = (cell[0] & DYN_LIGHT_ID) |
                      (f.n != 0 ? DYN_LIGHT_PRESENT : std::uint64_t{0});
        }
        if (dyn_domain[static_cast<std::size_t>(id)] == FieldStatDomain::F64) {
            if ((mask & LIGHT_SUM) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.total());
            if ((mask & LIGHT_MIN) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.min);
            if ((mask & LIGHT_MAX) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.max);
        } else {
            if ((mask & LIGHT_SUM) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.esum);
            if ((mask & LIGHT_MIN) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.emin);
            if ((mask & LIGHT_MAX) != 0)
                cell[pos++] = std::bit_cast<std::uint64_t>(f.emax);
        }
        if ((mask & LIGHT_MOM) != 0) {
            cell[pos++] = std::bit_cast<std::uint64_t>(f.shift);
            cell[pos++] = std::bit_cast<std::uint64_t>(f.cmean);
            cell[pos++] = std::bit_cast<std::uint64_t>(f.cm2);
        }
        dyn_light_carry_set(g, id, f.ecarry);
    }

    std::size_t nspecs() const { return specs.size(); }
    std::int64_t ngroups() const {
        return static_cast<std::int64_t>(counts.size());
    }

    // The distinct-field layout is a pure function of the specs.
    void init_layout() {
        spec_field.assign(specs.size(), -1);
        field_vc.clear();
        dstd::HashMap<std::int32_t, int> seen;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op == AggOp::Count || sp.op == AggOp::BitOr ||
                sp.op == AggOp::Prod || sp.op == AggOp::Udaf ||
                sp.op == AggOp::ArgMaxPos || sp.op == AggOp::ArgMinPos ||
                agg_is_bitwise(sp.op) || agg_uses_raw_value(sp.op) ||
                agg_uses_by_col(sp.op) || sp.value_col < 0)
                continue;
            auto it = seen.find(sp.value_col);
            if (it == seen.end()) {
                int fi = static_cast<int>(field_vc.size());
                seen.emplace(sp.value_col, fi);
                field_vc.push_back(sp.value_col);
                spec_field[s] = fi;
            } else {
                spec_field[s] = it->second;
            }
        }
        nf = field_vc.size();
        // Size the per-field layout up front (domain refined on first
        // accumulate) so a state finalized with no accumulate/seed still has
        // valid slots.
        field_domain.assign(nf, FieldStatDomain::F64);
        field_type.assign(nf, TypeId::Unknown);
        field_time_unit.assign(nf, TimeUnit::Micro);
        field_timezone.assign(nf, dstd::String());
        field_is_str.assign(nf, 0);
        field_json.assign(nf, 0);
        raw_form.clear();
        for (const AggSpec& sp : specs) {
            if (!agg_uses_raw_value(sp.op) || sp.op == AggOp::SketchQuantile ||
                sp.value_col < 0)
                continue;
            const auto vc = static_cast<std::size_t>(sp.value_col);
            if (vc >= raw_form.size()) raw_form.resize(vc + 1, RawForm::None);
            raw_form[vc] = RawForm::Unknown;
        }
        has_fl = false;
        for (const AggSpec& sp : specs)
            if (sp.op == AggOp::First || sp.op == AggOp::Last) has_fl = true;

        // One shared sketch slot per field that any Pct or Hist spec
        // references (all quantiles and the histogram read the same sketch).
        field_sketch.assign(nf, -1);
        n_sketch = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::Pct && specs[s].op != AggOp::Hist)
                continue;
            const int fi = spec_field[s];
            if (fi >= 0 && field_sketch[static_cast<std::size_t>(fi)] < 0)
                field_sketch[static_cast<std::size_t>(fi)] =
                    static_cast<int>(n_sketch++);
        }
        has_sketch = n_sketch > 0;

        spec_arg.assign(specs.size(), -1);
        spec_arg_repr.assign(specs.size(), -1);
        arg_by_col.clear();
        arg_dir.clear();
        arg_slot_reprs.clear();
        arg_val_col.clear();
        n_arg = 0;
        n_arg_repr = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::ArgMax && sp.op != AggOp::ArgMin) continue;
            const ArgDir dir =
                sp.op == AggOp::ArgMax ? ArgDir::Max : ArgDir::Min;
            int slot = find_slot(n_arg, [&](std::size_t k) {
                return arg_by_col[k] == sp.by_col && arg_dir[k] == dir;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_arg++);
                arg_by_col.push_back(sp.by_col);
                arg_dir.push_back(dir);
                arg_slot_reprs.emplace_back();
            }
            const int ri = static_cast<int>(n_arg_repr++);
            spec_arg[s] = slot;
            spec_arg_repr[s] = ri;
            arg_val_col.push_back(sp.value_col);
            arg_slot_reprs[static_cast<std::size_t>(slot)].push_back(ri);
        }
        has_arg = n_arg > 0;

        spec_apos.assign(specs.size(), -1);
        apos_col.clear();
        apos_dir.clear();
        n_apos = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::ArgMaxPos && sp.op != AggOp::ArgMinPos)
                continue;
            spec_apos[s] = static_cast<int>(n_apos++);
            apos_col.push_back(sp.value_col);
            apos_dir.push_back(sp.op == AggOp::ArgMaxPos ? ArgDir::Max
                                                         : ArgDir::Min);
        }
        has_apos = n_apos > 0;

        spec_bw.assign(specs.size(), -1);
        bw_col.clear();
        bw_op.clear();
        bw_type.clear();
        bw_sign.clear();
        n_bw = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (!agg_is_bitwise(sp.op)) continue;
            spec_bw[s] = static_cast<int>(n_bw++);
            bw_col.push_back(sp.value_col);
            bw_op.push_back(sp.op);
            bw_type.push_back(TypeId::Unknown);
            bw_sign.push_back(0);
        }
        has_bw = n_bw > 0;

        spec_bitor.assign(specs.size(), -1);
        bitor_val_col.clear();
        n_bitor = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::BitOr) continue;
            int slot = find_slot(n_bitor, [&](std::size_t k) {
                return bitor_val_col[k] == specs[s].value_col;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_bitor++);
                bitor_val_col.push_back(specs[s].value_col);
            }
            spec_bitor[s] = slot;
        }
        has_bitor = n_bitor > 0;

        spec_prod.assign(specs.size(), -1);
        prod_val_col.clear();
        n_prod = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::Prod) continue;
            int slot = find_slot(n_prod, [&](std::size_t k) {
                return prod_val_col[k] == specs[s].value_col;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_prod++);
                prod_val_col.push_back(specs[s].value_col);
            }
            spec_prod[s] = slot;
        }
        has_prod = n_prod > 0;

        spec_qv.assign(specs.size(), -1);
        qv_val_col.clear();
        n_qv = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::Quantile) continue;
            if (!(specs[s].param >= 0.0 && specs[s].param <= 1.0) &&
                init_error.empty())
                init_error = dstd::fmt<
                    "group_by: the quantile level of '{}' must be in [0, 1]">(
                    specs[s].out);
            if ((specs[s].interp < Interpolation::Linear ||
                 specs[s].interp > Interpolation::Midpoint) &&
                init_error.empty())
                init_error = dstd::fmt<
                    "group_by: the quantile interpolation of '{}' is "
                    "unknown">(specs[s].out);
            int slot = find_slot(n_qv, [&](std::size_t k) {
                return qv_val_col[k] == specs[s].value_col;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_qv++);
                qv_val_col.push_back(specs[s].value_col);
            }
            spec_qv[s] = slot;
        }
        has_qv = n_qv > 0;

        spec_msk.assign(specs.size(), -1);
        msk_val_col.clear();
        n_msk = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::SketchQuantile) continue;
            int slot = find_slot(n_msk, [&](std::size_t k) {
                return msk_val_col[k] == specs[s].value_col;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_msk++);
                msk_val_col.push_back(specs[s].value_col);
            }
            spec_msk[s] = slot;
        }
        has_msk = n_msk > 0;

        init_udaf_layout();

        spec_kmv.assign(specs.size(), -1);
        kmv_val_col.clear();
        kmv_k.clear();
        n_kmv = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::Distinct && sp.op != AggOp::Sample) continue;
            const std::size_t k = agg_param_k(
                sp.param, sp.op == AggOp::Distinct ? AGG_DISTINCT_DEFAULT_K
                                                   : AGG_LIST_DEFAULT_K);
            int slot = find_slot(n_kmv, [&](std::size_t j) {
                return kmv_val_col[j] == sp.value_col && kmv_k[j] == k;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_kmv++);
                kmv_val_col.push_back(sp.value_col);
                kmv_k.push_back(k);
            }
            spec_kmv[s] = slot;
        }
        has_kmv = n_kmv > 0;

        spec_lst.assign(specs.size(), -1);
        lst_val_col.clear();
        lst_by_col.clear();
        lst_kind.clear();
        lst_k.clear();
        n_lst = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::ListSorted && sp.op != AggOp::TopK &&
                sp.op != AggOp::BottomK)
                continue;
            const ListKind kind = sp.op == AggOp::TopK      ? ListKind::Top
                                  : sp.op == AggOp::BottomK ? ListKind::Bottom
                                                            : ListKind::Sorted;
            const std::size_t k =
                sp.op == AggOp::ListSorted
                    ? 0
                    : agg_param_k(sp.param, AGG_LIST_DEFAULT_K);
            int slot = find_slot(n_lst, [&](std::size_t j) {
                return lst_val_col[j] == sp.value_col &&
                       lst_by_col[j] == sp.by_col && lst_kind[j] == kind &&
                       lst_k[j] == k;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_lst++);
                lst_val_col.push_back(sp.value_col);
                lst_by_col.push_back(sp.by_col);
                lst_kind.push_back(kind);
                lst_k.push_back(k);
            }
            spec_lst[s] = slot;
        }
        has_lst = n_lst > 0;

        spec_ss.assign(specs.size(), -1);
        ss_val_col.clear();
        ss_k.clear();
        n_ss = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::ApproxTopK) continue;
            const std::size_t k = agg_param_k(sp.param, AGG_LIST_DEFAULT_K);
            int slot = find_slot(n_ss, [&](std::size_t j) {
                return ss_val_col[j] == sp.value_col && ss_k[j] == k;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_ss++);
                ss_val_col.push_back(sp.value_col);
                ss_k.push_back(k);
            }
            spec_ss[s] = slot;
        }
        has_ss = n_ss > 0;

        spec_co.assign(specs.size(), -1);
        co_val_col.clear();
        co_by_col.clear();
        n_co = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::Corr && sp.op != AggOp::CovarPop &&
                sp.op != AggOp::CovarSamp && sp.op != AggOp::RegrSlope &&
                sp.op != AggOp::RegrIntercept && sp.op != AggOp::RegrR2)
                continue;
            int slot = find_slot(n_co, [&](std::size_t j) {
                return co_val_col[j] == sp.value_col &&
                       co_by_col[j] == sp.by_col;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_co++);
                co_val_col.push_back(sp.value_col);
                co_by_col.push_back(sp.by_col);
            }
            spec_co[s] = slot;
        }
        has_co = n_co > 0;

        spec_set.assign(specs.size(), -1);
        set_val_col.clear();
        n_set = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].op != AggOp::SetUnion) continue;
            spec_set[s] = static_cast<int>(n_set++);
            set_val_col.push_back(specs[s].value_col);
        }
        set_elem_type.assign(n_set, DataType{});
        has_set = n_set > 0;

        spec_occ.assign(specs.size(), -1);
        occ_val_col.clear();
        occ_by_col.clear();
        occ_cell.clear();
        n_occ = 0;
        for (std::size_t s = 0; s < specs.size(); ++s) {
            const AggSpec& sp = specs[s];
            if (sp.op != AggOp::Busy && sp.op != AggOp::Concurrency &&
                sp.op != AggOp::Utilization && sp.op != AggOp::Active)
                continue;
            const std::uint64_t cell = static_cast<std::uint64_t>(sp.param);
            int slot = find_slot(n_occ, [&](std::size_t k) {
                return occ_val_col[k] == sp.value_col &&
                       occ_by_col[k] == sp.by_col && occ_cell[k] == cell;
            });
            if (slot < 0) {
                slot = static_cast<int>(n_occ++);
                occ_val_col.push_back(sp.value_col);
                occ_by_col.push_back(sp.by_col);
                occ_cell.push_back(cell);
            }
            spec_occ[s] = slot;
        }
        has_occ = n_occ > 0;

        has_dyn = !dyn_specs.empty();
        dyn_has_sketch = false;
        for (const AggDynSpec& d : dyn_specs)
            if (d.op == AggOp::Pct) dyn_has_sketch = true;
        dyn_light_layout();
    }

    // The groups a state is expected to hold (an estimate from a probe of the
    // rows), reserved once the first group arrives, so the per-group arrays
    // are allocated once and not regrown (and freed) as the groups come in.
    std::size_t groups_hint = 0;
    /// Rows a caller folds in several calls, so the direct table is sized as
    /// for one call over all of them. Zero: the rows of each call.
    std::int64_t rows_hint = 0;
    template <typename V>
    static void reserve_ahead(V& v, std::size_t n, bool all) {
        if (all || sizeof(typename V::value_type) <= sizeof(FieldStat))
            v.reserve(n);
    }
    void reserve_groups(std::size_t h) {
        next_in_bucket.reserve(h);
        key_buckets.reserve(h);
        reserve_slots(h, memory::explicit_hard_cap() != 0);
    }
    /// The per-group arrays, less those that look a key up.
    void reserve_slots(std::size_t h, bool all) {
        counts.reserve(h);
        group_first_row.reserve(h);
        for (std::size_t k = 0; k < nkeys; ++k) {
            nkey_cols[k].reserve(h);
            if (key_is_bytes[k])
                skey_cols[k].reserve(h);
            else
                ikey_cols[k].reserve(h);
        }
        if (light_on)
            light.reserve(h * light_stride);
        else
            fstats.reserve(h * nf);
        // Every array a group grows, so a table sized up front does not
        // double while it fills. A large slot, such as a sketch, is reserved
        // ahead only for `all`: under a hard cap, where the table was admitted
        // first, or for a known count. A probe can foresee many more groups
        // than come.
        if (has_fl) {
            reserve_ahead(fl_first, h * nf, all);
            reserve_ahead(fl_last, h * nf, all);
            reserve_ahead(fl_first_s, h * nf, all);
            reserve_ahead(fl_last_s, h * nf, all);
            reserve_ahead(fl_first_idx, h * nf, all);
            reserve_ahead(fl_last_idx, h * nf, all);
        }
        if (has_sketch) reserve_ahead(sketches, h * n_sketch, all);
        if (has_arg) {
            reserve_ahead(arg_by, h * n_arg, all);
            reserve_ahead(arg_has, h * n_arg, all);
            reserve_ahead(arg_row, h * n_arg, all);
            reserve_ahead(arg_repr, h * n_arg_repr, all);
        }
        if (has_apos) {
            reserve_ahead(apos_bits, h * n_apos, all);
            reserve_ahead(apos_rank, h * n_apos, all);
            reserve_ahead(apos_dom, h * n_apos, all);
        }
        if (has_bw) {
            reserve_ahead(bw_acc, h * n_bw, all);
            reserve_ahead(bw_seen, h * n_bw, all);
        }
        if (has_bitor) reserve_ahead(bitor_acc, h * n_bitor, all);
        if (has_prod) reserve_ahead(prod_acc, h * n_prod, all);
        if (has_qv) reserve_ahead(qv, h * n_qv, all);
        if (has_msk) reserve_ahead(msk, h * n_msk, all);
        if (has_kmv) reserve_ahead(kmv, h * n_kmv, all);
        if (has_lst) reserve_ahead(lst, h * n_lst, all);
        if (has_ss) reserve_ahead(ss_counters, h * n_ss, all);
        if (has_co) reserve_ahead(co, h * n_co, all);
        if (has_set) reserve_ahead(sets, h * n_set, all);
        if (has_occ) {
            reserve_ahead(occ_deltas, h * n_occ, all);
            reserve_ahead(occ_total, h * n_occ, all);
            reserve_ahead(occ_ts, h * n_occ, all);
            reserve_ahead(occ_te, h * n_occ, all);
        }
        if (has_dyn) {
            if (!dyn_light_on) reserve_ahead(dyn_fs, h, all);
            if (dyn_has_sketch) reserve_ahead(dyn_sketch, h, all);
        }
        if (dyn_light_on) dyn_light.reserve(h);
    }
    void grow_group() {
        counts.push_back(0);
        if (light_on)
            light.resize(light.size() + light_stride);
        else
            fstats.resize(fstats.size() + nf);
        if (has_fl) {
            fl_first.resize(fl_first.size() + nf, 0);
            fl_last.resize(fl_last.size() + nf, 0);
            fl_first_s.resize(fl_first_s.size() + nf);
            fl_last_s.resize(fl_last_s.size() + nf);
            fl_first_idx.resize(fl_first_idx.size() + nf, -1);
            fl_last_idx.resize(fl_last_idx.size() + nf, -1);
        }
        if (has_sketch) sketches.resize(sketches.size() + n_sketch);
        if (has_arg) {
            arg_by.resize(arg_by.size() + n_arg, 0.0);
            arg_has.resize(arg_has.size() + n_arg, 0);
            arg_row.resize(arg_row.size() + n_arg, 0);
            arg_repr.resize(arg_repr.size() + n_arg_repr);
        }
        if (has_apos) {
            apos_bits.resize(apos_bits.size() + n_apos, 0);
            apos_rank.resize(apos_rank.size() + n_apos, 0);
            apos_dom.resize(apos_dom.size() + n_apos, 0);
        }
        if (has_bw) {
            bw_acc.resize(bw_acc.size() + n_bw, 0);
            bw_seen.resize(bw_seen.size() + n_bw, 0);
        }
        if (has_bitor) bitor_acc.resize(bitor_acc.size() + n_bitor, 0);
        if (has_prod) prod_acc.resize(prod_acc.size() + n_prod, 1.0);
        if (has_qv) qv.resize(qv.size() + n_qv);
        if (has_msk) msk.resize(msk.size() + n_msk);
        if (has_kmv) kmv.resize(kmv.size() + n_kmv);
        if (has_lst) lst.resize(lst.size() + n_lst);
        if (has_ss) ss_counters.resize(ss_counters.size() + n_ss);
        if (has_co) co.resize(co.size() + n_co);
        if (has_set) sets.resize(sets.size() + n_set);
        if (has_occ) {
            occ_deltas.resize(occ_deltas.size() + n_occ);
            occ_total.resize(occ_total.size() + n_occ, 0);
            occ_ts.resize(occ_ts.size() + n_occ,
                          (std::numeric_limits<std::uint64_t>::max)());
            occ_te.resize(occ_te.size() + n_occ, 0);
        }
        if (has_dyn) {
            if (dyn_light_on)
                dyn_light.emplace_back();
            else
                dyn_fs.emplace_back();
            if (dyn_has_sketch) dyn_sketch.emplace_back();
        }
    }
    // The field stat of slot i (group * nf + field) from its light cells.
    DFTRACER_UTILS_ALWAYS_INLINE FieldStat light_stat(std::size_t i) const {
        return light_stat_at(i / nf, i % nf);
    }
    // The same for field `fld` of group `g`, where a loop has both.
    DFTRACER_UTILS_ALWAYS_INLINE FieldStat
    light_stat_at(std::size_t g, std::size_t fld) const {
        FieldStat f = light_words_stat(
            light.data() + g * light_stride, light_off[fld], light_mask[fld],
            static_cast<std::uint8_t>(fld), field_domain[fld]);
        if (!light_carry.empty())
            if (const auto it = light_carry.find(g * nf + fld);
                it != light_carry.end())
                f.ecarry = it->second;
        if (f.n != 0 && fld < light_top.size() && light_top[fld] != 0) {
            // A stand-in in the word the cells do not keep, which no
            // reducer of the field reads.
            if (field_domain[fld] == FieldStatDomain::I64) {
                f.emin = -1;
                f.min = -1.0;
            } else {
                f.emax = std::numeric_limits<std::int64_t>::min();
                f.max = 9223372036854775808.0;
            }
        }
        return f;
    }

    /// How many values group `g` holds of field `fld` in the light form.
    std::uint64_t light_count(std::size_t g, std::size_t fld) const {
        const std::uint64_t* row = light.data() + g * light_stride;
        return (light_mask[fld] & LIGHT_N) != 0 ? row[light_off[fld]]
                                                : (row[0] >> fld) & 1;
    }

    /// The word of light `cell` (LIGHT_SUM, LIGHT_MIN or LIGHT_MAX) of field
    /// `fld` in group `g`, which is 0 where the group holds no value. The
    /// field must keep that cell.
    std::uint64_t light_word(std::size_t g, std::size_t fld,
                             std::uint8_t cell) const {
        const std::uint8_t mask = light_mask[fld];
        std::size_t pos = light_off[fld] + ((mask & LIGHT_N) != 0 ? 1 : 0);
        if (cell != LIGHT_SUM && (mask & LIGHT_SUM) != 0) ++pos;
        if (cell == LIGHT_MAX && (mask & LIGHT_MIN) != 0) ++pos;
        return light[g * light_stride + pos];
    }

    // The stat a light row's cell holds. `bit` is the presence bit, the field's
    // index or the id word's bit for a dyn cell.
    DFTRACER_UTILS_ALWAYS_INLINE static FieldStat light_words_stat(
        const std::uint64_t* row, std::uint32_t off, std::uint8_t mask,
        std::uint8_t bit, FieldStatDomain domain) {
        const std::uint64_t* c = row + off;
        FieldStat f;
        std::size_t pos = 0;
        if (mask & LIGHT_N)
            f.n = c[pos++];
        else
            f.n = (row[0] >> bit) & 1;
        if (f.n == 0) return f;
        struct Cells {
            std::uint64_t sum = 0, lo = 0, hi = 0;
        } l;
        if (mask & LIGHT_SUM) l.sum = c[pos++];
        if (mask & LIGHT_MIN) l.lo = c[pos++];
        if (mask & LIGHT_MAX) l.hi = c[pos++];
        if (mask & LIGHT_MOM) {
            f.shift = std::bit_cast<double>(c[pos++]);
            f.cmean = std::bit_cast<double>(c[pos++]);
            f.cm2 = std::bit_cast<double>(c[pos++]);
        }
        f.domain = domain;
        switch (domain) {
            case FieldStatDomain::F64:
                f.sum = std::bit_cast<double>(l.sum);
                f.min = std::bit_cast<double>(l.lo);
                f.max = std::bit_cast<double>(l.hi);
                break;
            case FieldStatDomain::I64:
                f.esum = std::bit_cast<std::int64_t>(l.sum);
                f.emin = std::bit_cast<std::int64_t>(l.lo);
                f.emax = std::bit_cast<std::int64_t>(l.hi);
                f.sum = static_cast<double>(f.esum);
                f.min = static_cast<double>(f.emin);
                f.max = static_cast<double>(f.emax);
                break;
            case FieldStatDomain::U64:
                f.esum = std::bit_cast<std::int64_t>(l.sum);
                f.emin = std::bit_cast<std::int64_t>(l.lo);
                f.emax = std::bit_cast<std::int64_t>(l.hi);
                f.sum = static_cast<double>(l.sum);
                f.min = static_cast<double>(l.lo);
                f.max = static_cast<double>(l.hi);
                break;
        }
        return f;
    }
    // Net wraps of integer light sums that changed in a merge, as (light slot,
    // wraps), for a caller that merges groups in parallel and applies them
    // once the threads have joined.
    using LightCarries = dstd::Vector<dstd::Pair<std::size_t, std::int64_t>>;
    // Writes `f`, a merge of field `fld` of group `g`, back into its light
    // cells: the inverse of light_words_stat. The slot's domain does not
    // change.
    void light_store(std::size_t g, std::size_t fld, const FieldStat& f,
                     std::int64_t carry_before, LightCarries* carries) {
        const std::size_t i = g * nf + fld;
        std::uint64_t* row = light.data() + g * light_stride;
        const std::uint8_t mask = light_mask[fld];
        std::uint64_t* c = row + light_off[fld];
        if (fld < 64) row[0] |= std::uint64_t{1} << fld;
        std::size_t pos = 0;
        if (mask & LIGHT_N) c[pos++] = f.n;
        const bool exact = f.domain != FieldStatDomain::F64;
        if (mask & LIGHT_SUM)
            c[pos++] = exact ? std::bit_cast<std::uint64_t>(f.esum)
                             : std::bit_cast<std::uint64_t>(f.total());
        if (mask & LIGHT_MIN)
            c[pos++] = exact ? std::bit_cast<std::uint64_t>(f.emin)
                             : std::bit_cast<std::uint64_t>(f.min);
        if (mask & LIGHT_MAX)
            c[pos++] = exact ? std::bit_cast<std::uint64_t>(f.emax)
                             : std::bit_cast<std::uint64_t>(f.max);
        if (mask & LIGHT_MOM) {
            c[pos++] = std::bit_cast<std::uint64_t>(f.shift);
            c[pos++] = std::bit_cast<std::uint64_t>(f.cmean);
            c[pos++] = std::bit_cast<std::uint64_t>(f.cm2);
        }
        if (f.ecarry != carry_before) {
            if (carries)
                carries->emplace_back(i, f.ecarry);
            else
                light_carry[i] = f.ecarry;
        }
    }
    // Whether `other` holds the same light cells in the same layout, so its
    // groups merge into this state's without leaving the light form.
    bool light_matches(const AggState& other) const {
        return light_on && other.light_on && nf == other.nf &&
               light_stride == other.light_stride &&
               light_mask == other.light_mask && light_off == other.light_off &&
               field_domain == other.field_domain;
    }
    // The field stat of slot i, wherever it is kept.
    DFTRACER_UTILS_ALWAYS_INLINE FieldStat field_stat(std::size_t i) const {
        return light_on ? light_stat(i) : fstats[i];
    }
    /// The stats settle_light() makes while the light rows still stand; 0
    /// when there is nothing to settle.
    std::size_t settled_cells() const {
        return light_on ? static_cast<std::size_t>(ngroups()) * nf : 0;
    }
    void settle_light() {
        if (!light_on) return;
        dstd::Vector<FieldStat> settled_stats(settled_cells());
        const auto groups = static_cast<std::size_t>(ngroups());
        for (std::size_t g = 0; g < groups; ++g)
            for (std::size_t fld = 0; fld < nf; ++fld)
                settled_stats[g * nf + fld] = light_stat_at(g, fld);
        fstats = std::move(settled_stats);
        light_on = false;
        light_top.clear();
        light_carry.clear();
        light.clear();
        dstd::shrink_to_fit(light);
    }

    // Shared lookup for both live rows (get_int/get_str read a Series cell) and
    // merge (they read another AggState's already-materialized key columns):
    // hash the N cells, probe the bucket for an exact column-by-column match,
    // else append a new group.
    template <class GetInt, class GetStr, class GetNull>
    std::int64_t find_or_add_group(GetInt&& get_int, GetStr&& get_str,
                                   GetNull&& get_null) {
        std::size_t h = 0;
        for (std::size_t k = 0; k < nkeys; ++k) {
            const std::size_t cv =
                get_null(k)
                    ? std::size_t{dftracer::utils::dstd::hash::GOLDEN_RATIO}
                : key_is_bytes[k] ? dstd::Hash<dstd::StringView>{}(get_str(k))
                                  : static_cast<std::size_t>(get_int(k));
            dftracer::utils::dstd::hash_combine(h, cv);
        }
        // Before the lookup: reserving rehashes key_buckets, which would leave
        // `it` below pointing at a bucket that moved.
        if (groups_hint != 0 && ngroups() == 0) {
            reserve_groups(groups_hint);
            groups_hint = 0;
        }
        [[maybe_unused]] auto [it, fresh] =
            key_buckets.try_emplace(static_cast<std::uint64_t>(h), -1);
        std::int64_t last = -1;
        for (std::int64_t g = it->second; g >= 0;
             g = next_in_bucket[static_cast<std::size_t>(g)]) {
            bool match = true;
            for (std::size_t k = 0; k < nkeys && match; ++k) {
                const bool gnull =
                    nkey_cols[k][static_cast<std::size_t>(g)] != 0;
                if (gnull || get_null(k))
                    match = gnull && get_null(k);
                else
                    match = key_is_bytes[k]
                                ? (skey_cols[k][static_cast<std::size_t>(g)] ==
                                   get_str(k))
                                : (ikey_cols[k][static_cast<std::size_t>(g)] ==
                                   get_int(k));
            }
            if (match) return g;
            last = g;
        }
        const std::int64_t g = ngroups();
        for (std::size_t k = 0; k < nkeys; ++k) {
            const bool null = get_null(k);
            nkey_cols[k].push_back(null ? 1 : 0);
            if (key_is_bytes[k])
                skey_cols[k].emplace_back(null ? dstd::StringView{}
                                               : get_str(k));
            else
                ikey_cols[k].push_back(null ? 0 : get_int(k));
        }
        next_in_bucket.push_back(-1);
        if (last < 0)
            it->second = g;
        else
            next_in_bucket[static_cast<std::size_t>(last)] = g;
        grow_group();
        return g;
    }
    std::int64_t group_of(dstd::Span<const Series* const> keys,
                          std::int64_t i) {
        // A non-string key column widens to int64 by its own domain, not
        // plain read_i64: a Uint64/Float64 key (e.g. a hash or a fractional
        // arg) would otherwise read as 0 for every row and collapse into one
        // group.
        return find_or_add_group(
            [&](std::size_t k) {
                const FieldStatDomain d = col_domain(keys[k]->type());
                const std::uint64_t bits = read_bits(*keys[k], i, d);
                return static_cast<std::int64_t>(d == FieldStatDomain::F64
                                                     ? canonical_f64_bits(bits)
                                                     : bits);
            },
            [&](std::size_t k) -> dstd::StringView {
                // String/LargeString are length-delimited (string_at handles
                // both offset widths); FixedSizeBinary/Decimal128/Decimal256
                // are `key_byte_width[k]` raw bytes per row, no offsets.
                const std::int32_t w = key_byte_width[k];
                if (w <= 0) return keys[k]->string_at(i);
                return dstd::StringView(keys[k]->data<char>() + i * w,
                                        static_cast<std::size_t>(w));
            },
            [&](std::size_t k) { return keys[k]->is_null(i); });
    }
    // The group here holding other's group j, or -1; adds nothing, so
    // callers may probe concurrently.
    std::int64_t find_group_of_other(const AggState& other,
                                     std::int64_t j) const {
        const auto sj = static_cast<std::size_t>(j);
        std::size_t h = 0;
        for (std::size_t k = 0; k < nkeys; ++k) {
            const std::size_t cv =
                other.nkey_cols[k][sj] != 0
                    ? std::size_t{dftracer::utils::dstd::hash::GOLDEN_RATIO}
                : key_is_bytes[k]
                    ? dstd::Hash<dstd::StringView>{}(other.skey_cols[k][sj])
                    : static_cast<std::size_t>(other.ikey_cols[k][sj]);
            dftracer::utils::dstd::hash_combine(h, cv);
        }
        const auto it = key_buckets.find(static_cast<std::uint64_t>(h));
        if (it == key_buckets.end()) return -1;
        for (std::int64_t g = it->second; g >= 0;
             g = next_in_bucket[static_cast<std::size_t>(g)]) {
            const auto sg = static_cast<std::size_t>(g);
            bool match = true;
            for (std::size_t k = 0; k < nkeys && match; ++k) {
                const bool gnull = nkey_cols[k][sg] != 0;
                const bool onull = other.nkey_cols[k][sj] != 0;
                if (gnull || onull)
                    match = gnull && onull;
                else
                    match = key_is_bytes[k]
                                ? skey_cols[k][sg] == other.skey_cols[k][sj]
                                : ikey_cols[k][sg] == other.ikey_cols[k][sj];
            }
            if (match) return g;
        }
        return -1;
    }
    // The rows folded with `key`, one that the state did fold, when the only
    // key column is text and has no nulls. Adds nothing, so callers may probe
    // concurrently.
    std::uint64_t rows_of_text_key(dstd::StringView key) const {
        std::size_t h = 0;
        dftracer::utils::dstd::hash_combine(
            h, dstd::Hash<dstd::StringView>{}(key));
        const auto it = key_buckets.find(static_cast<std::uint64_t>(h));
        if (it == key_buckets.end()) return 0;
        auto g = static_cast<std::size_t>(it->second);
        // A hash with one group can only be this key, so its text, most often
        // out of cache, is read only to tell colliding keys apart.
        while (next_in_bucket[g] >= 0 && skey_cols.front()[g] != key)
            g = static_cast<std::size_t>(next_in_bucket[g]);
        return counts[g];
    }
    std::int64_t group_of_other(const AggState& other, std::int64_t j) {
        return find_or_add_group(
            [&](std::size_t k) {
                return other.ikey_cols[k][static_cast<std::size_t>(j)];
            },
            [&](std::size_t k) -> dstd::StringView {
                return other.skey_cols[k][static_cast<std::size_t>(j)];
            },
            [&](std::size_t k) {
                return other.nkey_cols[k][static_cast<std::size_t>(j)] != 0;
            });
    }

    // Recompute key_buckets from already-populated ikey_cols/skey_cols (after
    // deserialize), without re-appending group storage.
    void rebuild_key_buckets(std::int64_t ng) {
        key_buckets.clear();
        direct_groups.clear();
        next_in_bucket.assign(static_cast<std::size_t>(ng), -1);
        for (std::int64_t g = 0; g < ng; ++g) {
            std::size_t h = 0;
            for (std::size_t k = 0; k < nkeys; ++k) {
                const std::size_t cv =
                    nkey_cols[k][static_cast<std::size_t>(g)]
                        ? std::size_t{dftracer::utils::dstd::hash::GOLDEN_RATIO}
                    : key_is_bytes[k]
                        ? dstd::Hash<dstd::StringView>{}(
                              skey_cols[k][static_cast<std::size_t>(g)])
                        : static_cast<std::size_t>(
                              ikey_cols[k][static_cast<std::size_t>(g)]);
                dftracer::utils::dstd::hash_combine(h, cv);
            }
            auto [it, fresh] =
                key_buckets.try_emplace(static_cast<std::uint64_t>(h), g);
            if (!fresh) {
                std::int64_t tail = it->second;
                while (next_in_bucket[static_cast<std::size_t>(tail)] >= 0)
                    tail = next_in_bucket[static_cast<std::size_t>(tail)];
                next_in_bucket[static_cast<std::size_t>(tail)] = g;
            }
        }
    }

    // Whether the light cells of field `fld` merge word to word: a float whose
    // cells keep no moments, as the specs of most group-bys leave them.
    bool light_merges_words(std::size_t fld) const {
        return field_domain[fld] == FieldStatDomain::F64 &&
               (light_mask[fld] & LIGHT_MOM) == 0;
    }
    // Merges the cells of field `fld` in the light row `from` into group
    // `g`, to the words FieldStat::merge and light_store leave: a count adds, a
    // sum adds, a minimum and a maximum skip a NaN. A sum of two finite cells
    // that passes the largest double is inf, as total() reads it, unless
    // `may_settle`: then nothing is changed and the result is false, so the
    // caller keeps the two-part sum that only a field stat holds.
    bool light_merge_words(std::size_t g, std::size_t fld,
                           const std::uint64_t* from, bool may_settle) {
        const std::uint8_t mask = light_mask[fld];
        const std::uint32_t off = light_off[fld];
        const bool counted = (mask & LIGHT_N) != 0;
        const std::uint64_t incoming =
            counted ? from[off] : (from[0] >> fld) & 1;
        if (incoming == 0) return true;
        std::uint64_t* row = light.data() + g * light_stride;
        const std::uint64_t held = counted ? row[off] : (row[0] >> fld) & 1;
        std::uint64_t* c = row + off;
        const std::uint64_t* o = from + off;
        if (held == 0) {
            if (fld < 64) row[0] |= std::uint64_t{1} << fld;
            for (std::size_t w = 0, words = light_words(mask); w < words; ++w)
                c[w] = o[w];
            return true;
        }
        const std::size_t sum_at = counted ? 1 : 0;
        double sum = 0.0;
        if (mask & LIGHT_SUM) {
            const double a = std::bit_cast<double>(c[sum_at]);
            const double b = std::bit_cast<double>(o[sum_at]);
            sum = a + b;
            if (may_settle && !std::isfinite(sum) && std::isfinite(a) &&
                std::isfinite(b))
                return false;
        }
        std::size_t pos = 0;
        if (counted) {
            c[0] += o[0];
            pos = 1;
        }
        if (mask & LIGHT_SUM) c[pos++] = std::bit_cast<std::uint64_t>(sum);
        if (mask & LIGHT_MIN) {
            double m = std::bit_cast<double>(c[pos]);
            fold_min(m, std::bit_cast<double>(o[pos]));
            c[pos++] = std::bit_cast<std::uint64_t>(m);
        }
        if (mask & LIGHT_MAX) {
            double m = std::bit_cast<double>(c[pos]);
            fold_max(m, std::bit_cast<double>(o[pos]));
            c[pos] = std::bit_cast<std::uint64_t>(m);
        }
        return true;
    }

    // Merge group `j` of `other` into this state's group `g` (already located).
    // Shared by agg_merge (1:1 keys) and agg_regroup (projected keys); assumes
    // this state adopted `other`'s spec/field layout.
    /// `dyn_map` maps other's dyn ids to this state's. Null when the two
    /// states share one name table. `may_settle` lets a merge of light cells
    /// that would pass the largest double leave the light form (so no other
    /// thread may use the state), where a float sum is kept in two parts.
    void merge_group(std::int64_t g, const AggState& other, std::int64_t j,
                     const dstd::Vector<std::uint32_t>* dyn_map = nullptr,
                     LightCarries* carries = nullptr, bool may_settle = false) {
        const std::int64_t rows_before = counts[static_cast<std::size_t>(g)];
        if (has_apos && rows_before > 0 &&
            static_cast<std::size_t>(j) < other.group_first_row.size() &&
            static_cast<std::size_t>(g) < group_first_row.size() &&
            other.group_first_row[static_cast<std::size_t>(j)] <
                group_first_row[static_cast<std::size_t>(g)])
            apos_unordered = true;
        counts[static_cast<std::size_t>(g)] +=
            other.counts[static_cast<std::size_t>(j)];
        if (static_cast<std::size_t>(j) < other.group_first_row.size()) {
            const std::int64_t r =
                other.group_first_row[static_cast<std::size_t>(j)];
            if (static_cast<std::size_t>(g) == group_first_row.size())
                group_first_row.push_back(r);
            else if (static_cast<std::size_t>(g) < group_first_row.size())
                group_first_row[static_cast<std::size_t>(g)] =
                    std::min(group_first_row[static_cast<std::size_t>(g)], r);
        }
        const std::size_t db = static_cast<std::size_t>(g) * nf;
        const std::size_t sb = static_cast<std::size_t>(j) * nf;
        std::size_t fi = 0;
        if (light_on) {
            // `other` matches this layout (light_matches): a cell is merged as
            // a field stat and written back, never held expanded.
            for (; fi < nf; ++fi) {
                if (light_merges_words(fi)) {
                    if (light_merge_words(
                            static_cast<std::size_t>(g), fi,
                            other.light.data() + static_cast<std::size_t>(j) *
                                                     other.light_stride,
                            may_settle))
                        continue;
                    settle_light();
                    break;
                }
                const FieldStat o =
                    other.light_stat_at(static_cast<std::size_t>(j), fi);
                if (o.n == 0) continue;
                FieldStat f = light_stat_at(static_cast<std::size_t>(g), fi);
                if (carries)
                    for (auto it = carries->rbegin(); it != carries->rend();
                         ++it)
                        if (it->first == db + fi) {
                            f.ecarry = it->second;
                            break;
                        }
                const std::int64_t carry_before = f.ecarry;
                f.merge(o);
                if (may_settle && f.wide) {
                    settle_light();
                    fstats[db + fi] = f;
                    ++fi;
                    break;
                }
                light_store(static_cast<std::size_t>(g), fi, f, carry_before,
                            carries);
            }
        }
        if (!light_on) {
            for (; fi < nf; ++fi) {
                FieldStat unpacked;
                fstats[db + fi].merge(
                    other.light_on ? (unpacked = other.light_stat_at(
                                          static_cast<std::size_t>(j), fi))
                                   : other.fstats[sb + fi]);
            }
        }
        if (has_fl) {
            for (std::size_t fj = 0; fj < nf; ++fj) {
                const std::size_t d = db + fj, s = sb + fj;
                const std::int64_t ofi = other.fl_first_idx[s];
                if (ofi >= 0 &&
                    (fl_first_idx[d] < 0 || ofi < fl_first_idx[d])) {
                    fl_first_idx[d] = ofi;
                    fl_first[d] = other.fl_first[s];
                    fl_first_s[d] = other.fl_first_s[s];
                }
                const std::int64_t oli = other.fl_last_idx[s];
                if (oli > fl_last_idx[d]) {
                    fl_last_idx[d] = oli;
                    fl_last[d] = other.fl_last[s];
                    fl_last_s[d] = other.fl_last_s[s];
                }
            }
        }
        if (has_sketch) {
            const std::size_t ds = static_cast<std::size_t>(g) * n_sketch;
            const std::size_t ss = static_cast<std::size_t>(j) * n_sketch;
            for (std::size_t sk = 0; sk < n_sketch; ++sk)
                sketches[ds + sk].merge(other.sketches[ss + sk]);
        }
        if (has_arg) {
            const std::size_t da = static_cast<std::size_t>(g) * n_arg;
            const std::size_t sa = static_cast<std::size_t>(j) * n_arg;
            const std::size_t dr = static_cast<std::size_t>(g) * n_arg_repr;
            const std::size_t sr = static_cast<std::size_t>(j) * n_arg_repr;
            for (std::size_t slot = 0; slot < n_arg; ++slot) {
                if (!other.arg_has[sa + slot]) continue;
                const dstd::Vector<int>& reprs = arg_slot_reprs[slot];
                if (arg_has[da + slot] &&
                    !arg_beats(arg_dir[slot], other.arg_by[sa + slot],
                               other.arg_row[sa + slot], arg_by[da + slot],
                               arg_row[da + slot]))
                    continue;
                arg_by[da + slot] = other.arg_by[sa + slot];
                arg_has[da + slot] = 1;
                arg_row[da + slot] = other.arg_row[sa + slot];
                for (int ri : reprs)
                    arg_repr[dr + static_cast<std::size_t>(ri)] =
                        other.arg_repr[sr + static_cast<std::size_t>(ri)];
            }
        }
        if (has_apos) {
            const std::size_t da = static_cast<std::size_t>(g) * n_apos;
            const std::size_t sa = static_cast<std::size_t>(j) * n_apos;
            for (std::size_t slot = 0; slot < n_apos; ++slot) {
                const std::uint8_t dom = other.apos_dom[sa + slot];
                if (dom == 0) continue;
                const bool adopt =
                    apos_dom[da + slot] == 0 ||
                    apos_beats(apos_dir[slot], dom, other.apos_bits[sa + slot],
                               apos_dom[da + slot], apos_bits[da + slot]);
                if (!adopt) continue;
                apos_dom[da + slot] = dom;
                apos_bits[da + slot] = other.apos_bits[sa + slot];
                apos_rank[da + slot] = other.apos_rank[sa + slot] + rows_before;
            }
        }
        if (has_bw) {
            const std::size_t dw = static_cast<std::size_t>(g) * n_bw;
            const std::size_t sw = static_cast<std::size_t>(j) * n_bw;
            for (std::size_t slot = 0; slot < n_bw; ++slot)
                bw_fold(bw_op[slot], bw_acc[dw + slot], bw_seen[dw + slot],
                        other.bw_acc[sw + slot], other.bw_seen[sw + slot]);
        }
        if (has_bitor) {
            const std::size_t dbo = static_cast<std::size_t>(g) * n_bitor;
            const std::size_t sbo = static_cast<std::size_t>(j) * n_bitor;
            for (std::size_t slot = 0; slot < n_bitor; ++slot)
                bitor_acc[dbo + slot] |= other.bitor_acc[sbo + slot];
        }
        if (has_prod) {
            const std::size_t dp = static_cast<std::size_t>(g) * n_prod;
            const std::size_t sp = static_cast<std::size_t>(j) * n_prod;
            for (std::size_t slot = 0; slot < n_prod; ++slot)
                prod_acc[dp + slot] *= other.prod_acc[sp + slot];
        }
        if (has_qv) {
            const std::size_t dq = static_cast<std::size_t>(g) * n_qv;
            const std::size_t sq = static_cast<std::size_t>(j) * n_qv;
            for (std::size_t slot = 0; slot < n_qv; ++slot) {
                dstd::Vector<double>& dst = qv[dq + slot];
                const dstd::Vector<double>& src = other.qv[sq + slot];
                dst.insert(dst.end(), src.begin(), src.end());
            }
        }
        if (has_msk) {
            const std::size_t dm = static_cast<std::size_t>(g) * n_msk;
            const std::size_t sm = static_cast<std::size_t>(j) * n_msk;
            for (std::size_t slot = 0; slot < n_msk; ++slot)
                merge_default_accuracy(msk[dm + slot], other.msk[sm + slot]);
        }
        if (has_kmv) {
            const std::size_t dk = static_cast<std::size_t>(g) * n_kmv;
            const std::size_t sk2 = static_cast<std::size_t>(j) * n_kmv;
            for (std::size_t slot = 0; slot < n_kmv; ++slot) {
                KmvMap& dst = kmv[dk + slot];
                for (const auto& [h, v] : other.kmv[sk2 + slot])
                    dst.emplace(h, v);
                kmv_trim(dst, kmv_k[slot]);
            }
        }
        if (has_lst) {
            const std::size_t dl = static_cast<std::size_t>(g) * n_lst;
            const std::size_t sl2 = static_cast<std::size_t>(j) * n_lst;
            for (std::size_t slot = 0; slot < n_lst; ++slot) {
                ListItems& dst = lst[dl + slot];
                const ListItems& src = other.lst[sl2 + slot];
                if (src.empty()) continue;
                dst.insert(dst.end(), src.begin(), src.end());
                list_bound(dst, lst_kind[slot], lst_k[slot]);
            }
        }
        if (has_ss) {
            const std::size_t dss = static_cast<std::size_t>(g) * n_ss;
            const std::size_t sss = static_cast<std::size_t>(j) * n_ss;
            for (std::size_t slot = 0; slot < n_ss; ++slot)
                for (const auto& [v, c] : other.ss_counters[sss + slot])
                    space_saving_offer(ss_counters[dss + slot], ss_k[slot], v,
                                       c);
        }
        if (has_co) {
            const std::size_t dc = static_cast<std::size_t>(g) * n_co;
            const std::size_t sc = static_cast<std::size_t>(j) * n_co;
            for (std::size_t slot = 0; slot < n_co; ++slot)
                co[dc + slot].merge(other.co[sc + slot]);
        }
        if (has_set) {
            const std::size_t ds = static_cast<std::size_t>(g) * n_set;
            const std::size_t ss = static_cast<std::size_t>(j) * n_set;
            for (std::size_t slot = 0; slot < n_set; ++slot)
                sets[ds + slot].insert(other.sets[ss + slot].begin(),
                                       other.sets[ss + slot].end());
        }
        if (has_occ) {
            const std::size_t ds = static_cast<std::size_t>(g) * n_occ;
            const std::size_t ss = static_cast<std::size_t>(j) * n_occ;
            for (std::size_t slot = 0; slot < n_occ; ++slot) {
                occ_total[ds + slot] += other.occ_total[ss + slot];
                if (other.occ_ts[ss + slot] < occ_ts[ds + slot])
                    occ_ts[ds + slot] = other.occ_ts[ss + slot];
                if (other.occ_te[ss + slot] > occ_te[ds + slot])
                    occ_te[ds + slot] = other.occ_te[ss + slot];
                for (const auto& [t, dlt] : other.occ_deltas[ss + slot])
                    occ_deltas[ds + slot][t] += dlt;
            }
        }
        if (has_dyn) {
            auto other_id = [&](std::uint32_t id) {
                return dyn_map ? (*dyn_map)[static_cast<std::size_t>(id)] : id;
            };
            other.dyn_each_cell(j, [&](std::uint32_t id, const FieldStat& f) {
                if (dyn_light_on && dyn_light_merge(g, other_id(id), f)) return;
                dyn_settle();
                dyn_cell_of(dyn_fs[static_cast<std::size_t>(g)], other_id(id))
                    .merge(f);
            });
            if (dyn_has_sketch) {
                dstd::Vector<DynSketchCell>& sk =
                    dyn_sketch[static_cast<std::size_t>(g)];
                for (const DynSketchCell& c :
                     other.dyn_sketch[static_cast<std::size_t>(j)])
                    dyn_sketch_cell_of(sk, other_id(c.id)).merge(c.sketch);
            }
        }
    }

    // Take the forms the values of `other` gave its fields and slots.
    void adopt_forms(const AggState& other) {
        field_domain = other.field_domain;
        field_type = other.field_type;
        field_time_unit = other.field_time_unit;
        field_timezone = other.field_timezone;
        field_is_str = other.field_is_str;
        field_json = other.field_json;
        raw_form = other.raw_form;
        bw_type = other.bw_type;
        bw_sign = other.bw_sign;
        set_elem_type = other.set_elem_type;
    }

    // Take the key forms of `other`, with no group yet.
    void adopt_keys(const AggState& other) {
        nkeys = other.nkeys;
        key_is_bytes = other.key_is_bytes;
        key_domain = other.key_domain;
        key_type = other.key_type;
        key_json = other.key_json;
        key_time_unit = other.key_time_unit;
        key_timezone = other.key_timezone;
        key_byte_width = other.key_byte_width;
        key_decimal_precision = other.key_decimal_precision;
        key_decimal_scale = other.key_decimal_scale;
        clear_keys();
    }

    void clear_keys() {
        ikey_cols.assign(nkeys, {});
        skey_cols.assign(nkeys, {});
        nkey_cols.assign(nkeys, {});
    }

    // Adopt `other`'s spec/field/layout metadata into an empty (uninited) state
    // without copying any group data. Shared by agg_merge and agg_regroup.
    void adopt_layout(const AggState& other) {
        specs = other.specs;
        spec_field = other.spec_field;
        field_vc = other.field_vc;
        adopt_forms(other);
        nf = other.nf;
        has_fl = other.has_fl;
        has_sketch = other.has_sketch;
        n_sketch = other.n_sketch;
        field_sketch = other.field_sketch;
        has_arg = other.has_arg;
        n_arg = other.n_arg;
        n_arg_repr = other.n_arg_repr;
        spec_arg = other.spec_arg;
        spec_arg_repr = other.spec_arg_repr;
        arg_by_col = other.arg_by_col;
        arg_dir = other.arg_dir;
        arg_slot_reprs = other.arg_slot_reprs;
        arg_val_col = other.arg_val_col;
        has_apos = other.has_apos;
        n_apos = other.n_apos;
        spec_apos = other.spec_apos;
        apos_col = other.apos_col;
        apos_dir = other.apos_dir;
        has_bw = other.has_bw;
        n_bw = other.n_bw;
        spec_bw = other.spec_bw;
        bw_col = other.bw_col;
        bw_op = other.bw_op;
        has_bitor = other.has_bitor;
        n_bitor = other.n_bitor;
        spec_bitor = other.spec_bitor;
        bitor_val_col = other.bitor_val_col;
        has_prod = other.has_prod;
        n_prod = other.n_prod;
        spec_prod = other.spec_prod;
        prod_val_col = other.prod_val_col;
        has_qv = other.has_qv;
        n_qv = other.n_qv;
        spec_qv = other.spec_qv;
        qv_val_col = other.qv_val_col;
        has_msk = other.has_msk;
        n_msk = other.n_msk;
        spec_msk = other.spec_msk;
        msk_val_col = other.msk_val_col;
        has_kmv = other.has_kmv;
        n_kmv = other.n_kmv;
        spec_kmv = other.spec_kmv;
        kmv_val_col = other.kmv_val_col;
        kmv_k = other.kmv_k;
        has_lst = other.has_lst;
        n_lst = other.n_lst;
        spec_lst = other.spec_lst;
        lst_val_col = other.lst_val_col;
        lst_by_col = other.lst_by_col;
        lst_kind = other.lst_kind;
        lst_k = other.lst_k;
        has_ss = other.has_ss;
        n_ss = other.n_ss;
        spec_ss = other.spec_ss;
        ss_val_col = other.ss_val_col;
        ss_k = other.ss_k;
        has_co = other.has_co;
        n_co = other.n_co;
        spec_co = other.spec_co;
        co_val_col = other.co_val_col;
        co_by_col = other.co_by_col;
        has_set = other.has_set;
        n_set = other.n_set;
        spec_set = other.spec_set;
        set_val_col = other.set_val_col;
        has_occ = other.has_occ;
        n_occ = other.n_occ;
        spec_occ = other.spec_occ;
        occ_val_col = other.occ_val_col;
        occ_by_col = other.occ_by_col;
        occ_cell = other.occ_cell;
        has_dyn = other.has_dyn;
        dyn_has_sketch = other.dyn_has_sketch;
        dyn_specs = other.dyn_specs;
        dyn_names = other.dyn_names;
        dyn_ids = other.dyn_ids;
        dyn_domain = other.dyn_domain;
        dyn_light_layout();
        udaf_adopt(other);
    }
};

/// `st` with its light accumulators folded into fstats (a representation
/// change only, so a const reader may ask for it).
inline const AggState& settled(const AggState& st) {
    const_cast<AggState&>(st).settle_light();
    return st;
}

/// Whether every group of `st` has a first row (agg_first_rows).
inline bool agg_first_rows_known(const AggState& st) {
    return st.group_first_row.size() == static_cast<std::size_t>(st.ngroups());
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_DETAIL_H
