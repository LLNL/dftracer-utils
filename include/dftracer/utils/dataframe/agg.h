// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_H
#define DFTRACER_UTILS_DATAFRAME_AGG_H

#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <memory>

// The aggregation engine: a mergeable partial group state (`AggState`) with
// synchronous accumulate / merge / finalize. This is the shared kernel both the
// View (async coroutine driver over scanned batches) and the
// post-materialization path (sync parallel_reduce over column chunks) delegate
// to - one aggregation logic, two drivers. accumulate touches one state on one
// thread (no locks); parallelism is the driver's job (per-worker or per-chunk
// partials, then merge).
namespace dftracer::utils::dataframe {

struct DataFrame;  // dataframe/dataframe.h; only used by value as a return type

enum class AggOp {
    Count = 0,
    Sum = 1,
    Min = 2,
    Max = 3,
    Mean = 4,
    Var = 5,    ///< sample variance
    Std = 6,    ///< sample standard deviation
    Skew = 7,   ///< population skewness
    Kurt = 8,   ///< excess (population) kurtosis
    First = 9,  ///< first non-null value in row order (order-independent merge)
    Last = 10,  ///< last non-null value in row order
    Pct = 11,   ///< an approximate DDSketch quantile (level in AggSpec::param),
                ///< mergeable in bounded memory; Quantile is the exact one
    Hist = 12,  ///< the DDSketch histogram, a list<struct{lo,hi,count}> column
    ArgMax =
        13,  ///< the String repr of `value_col` at the row maximizing `by_col`
    SumSq = 14,  ///< sum of squares (Float64), from the shared FieldStat
    SetUnion =
        15,      ///< distinct String values of `value_col`, sorted and joined;
                 ///< `param` != 0: a list of the element type, ascending
    // Occupancy (time-window reductions over the ts=`value_col`, dur=`by_col`
    // pair; `param` carries the endpoint-snap tolerance occ_cell_us): a
    // per-group +1/-1 endpoint delta-map, mergeable by key-wise add.
    Busy = 16,         ///< exact interval-union length (us) where depth > 0
    Concurrency = 17,  ///< sum(dur) / busy
    Utilization = 18,  ///< busy / (max_end - min_ts)
    Active = 19,       ///< peak overlap depth
    /// Count of non-null (present) values in `value_col`, an Int64 column.
    /// Unlike Count (the group's row count) this reads the field's
    /// FieldStat::n, so it counts only the rows where the value column was
    /// present.
    CountValid = 20,
    /// The String repr of `value_col` at the row minimizing `by_col`. Specs
    /// sharing a `by_col` resolve to the same winning row.
    ArgMin = 21,
    /// Bitwise OR of `value_col` read as u64, a Uint64 column.
    BitOr = 22,
    /// Approximate distinct count of `value_col` (KMV sketch, `param` = k), an
    /// Int64 column.
    Distinct = 23,
    /// String reprs of `value_col` ordered by `by_col` ascending, a
    /// list<string> column.
    ListSorted = 24,
    /// String reprs of `value_col` at the `param` (k) largest `by_col` values,
    /// a list<string> column in descending `by` order.
    TopK = 25,
    /// String reprs of `value_col` at the `param` (k) smallest `by_col`
    /// values, a list<string> column in ascending `by` order.
    BottomK = 26,
    /// Approximate heavy hitters of `value_col` (SpaceSaving, `param` =
    /// counters), a list<struct{value, count}> column by descending count.
    ApproxTopK = 27,
    /// Deterministic bottom-k-by-hash sample of the distinct reprs of
    /// `value_col` (`param` = k), a sorted list<string> column.
    Sample = 28,
    /// Pearson correlation of (x = `by_col`, y = `value_col`), Float64.
    Corr = 29,
    /// Population covariance of (x = `by_col`, y = `value_col`), Float64.
    CovarPop = 30,
    /// Sample covariance of (x = `by_col`, y = `value_col`), Float64.
    CovarSamp = 31,
    /// Least-squares slope of y = `value_col` on x = `by_col`, Float64.
    RegrSlope = 32,
    /// Least-squares intercept of y = `value_col` on x = `by_col`, Float64.
    RegrIntercept = 33,
    /// Coefficient of determination of y = `value_col` on x = `by_col`,
    /// Float64.
    RegrR2 = 34,
    /// Product of the present values of `value_col` (Float64; 1 for a group
    /// with none, as pandas).
    Prod = 35,
    /// `param` quantile (clamped to the merged min and max) of the merge of the
    /// base64 serialized DDSketch cells of a String `value_col`, Float64. A
    /// null or undecodable cell, an empty sketch and a sketch of another
    /// accuracy than the group's first are skipped; a group with no valid
    /// sketch is null.
    SketchQuantile = 36,
    /// A registered user-defined aggregate (see @ref make_udaf), named by
    /// AggSpec::fn and fed the columns `value_col` and AggSpec::args; the
    /// result type is the one its bind chose.
    Udaf = 37,
    /// The pandas sample skewness G1 of `value_col`'s present values, Float64:
    /// NaN below three values and when they are all equal.
    SkewUnbiased = 38,
    /// The pandas sample excess kurtosis G2, Float64: NaN below four values
    /// and when they are all equal.
    KurtUnbiased = 39,
    /// The exact quantile of the present values of `value_col`, Float64 (null
    /// for a group with none). `param` is the level in [0, 1] and
    /// AggSpec::interp chooses the result between two ranks; a level outside
    /// [0, 1] or NaN is refused by agg_accumulate.
    /// The state keeps every present value (8 bytes each) and merges by
    /// concatenation, so it grows with the rows of a group; the spill path of
    /// the aggregation engine bounds it across groups, but one group's values
    /// must fit in memory when it is finalized. For a bounded-memory estimate
    /// use Pct.
    Quantile = 40,
    /// The position within its group, from 0 and in input order, of the first
    /// row holding the greatest present value of `value_col`, Int64 (null for
    /// a group with no present value). A NaN counts only while the group has no
    /// number: then the first NaN is the winner, as Polars. The
    /// column is read exactly in its own domain (signed, unsigned or float);
    /// a String or Binary column is refused by agg_accumulate. The state
    /// holds the winner's value and position, so it is fixed size, but the
    /// position counts the rows an accumulator saw before the winner: states
    /// are merged in row order (`other` holds the rows after `into`), which a
    /// serial accumulation, the batches of a streamed group-by and the spill
    /// of one stream satisfy; merging a state that starts before `into` for a
    /// shared group is refused by agg_check. Not available to the trace-view
    /// aggregation, whose files have no common row order.
    ArgMaxPos = 41,
    /// As ArgMaxPos for the least present value; a tie keeps the first row.
    ArgMinPos = 42,
    /// The bitwise AND of the present values of `value_col`, in the column's
    /// own type: an integer column of any width or a Bool column; another type
    /// is refused by agg_accumulate. Null for a group with no present value.
    /// The state is one 64-bit word and a flag per group, merged with the same
    /// operation, so it is fixed size and the merge order does not matter.
    BitwiseAnd = 43,
    /// As BitwiseAnd for the bitwise OR (BitOr is the older form that reads
    /// the column as u64 and gives 0 for a group with no value).
    BitwiseOr = 44,
    /// As BitwiseAnd for the bitwise XOR.
    BitwiseXor = 45
};

/// The last row of agg_ops.def, which bounds every serialized op code. A row
/// appended to the table moves it (c_api_enum_lockstep.cpp checks).
inline constexpr AggOp AGG_OP_LAST = AggOp::BitwiseXor;

/// Ops taking a second input through `by_col`: the extremum ArgMax/ArgMin
/// maximize/minimize, the ordered list/top-k ops order by, the co-moment ops
/// read as x, and occupancy reads as dur.
inline bool agg_uses_by_col(AggOp op) {
    return op == AggOp::ArgMax || op == AggOp::ArgMin ||
           op == AggOp::ListSorted || op == AggOp::TopK ||
           op == AggOp::BottomK || op == AggOp::Corr || op == AggOp::CovarPop ||
           op == AggOp::CovarSamp || op == AggOp::RegrSlope ||
           op == AggOp::RegrIntercept || op == AggOp::RegrR2 ||
           op == AggOp::Busy || op == AggOp::Concurrency ||
           op == AggOp::Utilization || op == AggOp::Active;
}

/// Ops reading `value_col` as a String repr rather than as a number: their
/// value must bind a raw input column of any type, so a caller lowering an
/// expression aggregate has to bypass the numeric evaluator for them.
inline bool agg_uses_raw_value(AggOp op) {
    return op == AggOp::ArgMax || op == AggOp::ArgMin ||
           op == AggOp::SetUnion || op == AggOp::Distinct ||
           op == AggOp::ListSorted || op == AggOp::TopK ||
           op == AggOp::BottomK || op == AggOp::ApproxTopK ||
           op == AggOp::Sample || op == AggOp::SketchQuantile;
}

/// The @ref DataType agg_finalize actually writes for `op` over a value column
/// of `value_type`. The one rule for eager and lazy execution and for the plan
/// schema:
/// - Min, Max, First and Last keep a temporal column's whole type (Timestamp
///   with its unit and zone, Date32, Date64, Time32, Time64, Duration); Sum
///   keeps a Duration; Mean keeps a Timestamp or a Duration (the mean is
///   truncated to the unit). A String or Binary column, narrow or Large,
///   passes First/Last through.
/// - Any other column widens through the integer/unsigned/float domain
///   agg_finalize keys on (Int64/Uint64/Float64) for Sum/Min/Max/First/Last.
/// - Every other op's type is fixed regardless of `value_type`.
/// An Unknown `value_type` gives Unknown for the widening ops: collect()
/// settles it from the data. Never guesses: every AggOp is covered, so schema
/// code built on this can never disagree with collect().
///
/// SetUnion with a nonzero `param` is the typed result: a list of the value
/// column's element type (set_union_element_type), or of Unknown when the
/// column is itself a list (the caller reads that element type from the field).
DataType agg_output_type(AggOp op, const DataType& value_type,
                         double param = 0.0);

/// The element type a typed SetUnion over a column of type `t` lists: String
/// and Bool as is (LargeString as String), integers widened to Int64 or
/// Uint64, floats to Float64, dates, timestamps and Decimal128 as is, Unknown
/// for any other type.
DataType set_union_element_type(const DataType& t);

/// One aggregate: `op` over the value column at index `value_col` in the values
/// passed to accumulate (ignored for Count), named `out` in the result.
struct AggSpec {
    AggOp op;
    std::int32_t value_col = -1;
    dstd::String out;
    double param = 0.0;  ///< Pct, Quantile: quantile q in [0, 1]; occupancy:
                         ///< occ_cell_us;
                         ///< Distinct/TopK/BottomK/ApproxTopK/Sample: k;
                         ///< SetUnion: nonzero asks for the typed list
    std::int32_t by_col = -1;  ///< the second input for the ops
                               ///< agg_uses_by_col() names; unused otherwise
    Interpolation interp = Interpolation::Linear;   ///< Quantile: the result
                                                    ///< between two ranks
    QuantileForm form = QuantileForm::PandasGroup;  ///< Quantile: the formula
                                                    ///< between two ranks
    dstd::String fn{};  ///< Udaf: the registered name of the aggregate
    dstd::Vector<std::int32_t> args{};  ///< Udaf: the arguments after
                                        ///< `value_col`, which is argument 0
                                        ///< (-1 when the UDAF takes none)
};

/// One reduction applied to every auto-discovered dyn (per-argument) column.
/// The finalized column for argument `name` is `out_prefix + name`;
/// `op`/`param` select the reduction (Pct reads a per-name sketch, every other
/// op the per-name @ref FieldStat). Configured once at agg_new - the argument
/// names themselves are discovered during accumulate, so a single pass can
/// build the per-argument aggregates without a name pre-scan.
struct AggDynSpec {
    AggOp op;
    double param = 0.0;       ///< Pct quantile q in [0, 1]
    dstd::String out_prefix;  ///< finalized column name is `out_prefix + name`
};

/// One dyn value column fed to accumulate, named by its discovered argument.
/// The column set may differ per batch; a group's dyn set is the union of the
/// names seen for it, and an absent name is simply not accumulated
/// (present-count semantics). `col` is borrowed for the accumulate call only.
struct AggDynInput {
    dstd::String name;
    const Series* col;
};

class AggState;  // opaque, mergeable partial group state (defined in agg.cpp)

struct AggStateDeleter {
    void operator()(AggState* p) const noexcept;
};
using AggStatePtr = std::unique_ptr<AggState, AggStateDeleter>;

/// A fresh partial for `specs`, grouping by N key columns. `dyn` (optional)
/// enables the name-keyed dyn side-table: each spec in `dyn` is one reduction
/// applied to every argument name fed through agg_accumulate's dyn inputs.
AggStatePtr agg_new(dstd::Vector<AggSpec> specs,
                    dstd::Vector<AggDynSpec> dyn = {});

/// Fold rows [begin, end) of a batch (the N `keys` columns + the value columns
/// the specs reference) into `state`. The composite key is hashed and compared
/// column-by-column (no string concatenation); each key column keeps its own
/// type. `end < 0` means the whole column. Serial; one thread per state - the
/// parallel/async drivers give each chunk its own state.
///
/// Returns an InvalidArgument error, and leaves `state` unusable, for a spec
/// the columns cannot feed (a key column type that cannot be grouped, a
/// numeric reduction over a String column, a SetUnion over an unsupported
/// type or over a string that holds the separator byte 0x1e, a text
/// aggregate over a nested column, an unsupported dyn op).
dstd::Result<void> agg_accumulate(AggState& state,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  std::int64_t begin = 0,
                                  std::int64_t end = -1);
/// As above plus the dyn inputs: each @ref AggDynInput feeds a per-argument
/// value column whose name is discovered here. Requires `state` to have been
/// built with a non-empty `dyn` spec list; the column set may differ from batch
/// to batch, and a group's dyn set grows to the union of names seen for it.
/// Errors are those of the form above.
dstd::Result<void> agg_accumulate(AggState& state,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Span<const AggDynInput> dyn,
                                  std::int64_t begin = 0,
                                  std::int64_t end = -1);
/// Single-key convenience: forwards to the N-key form with `keys = {&key}`.
dstd::Result<void> agg_accumulate(AggState& state, const Series& key,
                                  dstd::Span<const Series* const> values,
                                  std::int64_t begin = 0,
                                  std::int64_t end = -1);
/// Folds a chunk of `rows` rows as @ref agg_accumulate does, for a driver that
/// feeds one state chunk by chunk (a trace fold, a chunk reader, a window or a
/// plugin fold): the chunk goes straight into `state` only while the chunks
/// folded so far add up to less than the largest double, so that no float sum
/// passes it on the way; past that it folds into a partial of its own that is
/// merged with a check, in two parts where it can pass the largest double
/// alone. A float sum of such a driver is then inf only where the sum of its
/// rows passes the largest double, or lies within the error of plain adds
/// (1e-12 of the sum of the magnitudes) of it. `rows` is explicit: an empty key
/// list carries no column to size the chunk from.
dstd::Result<void> agg_accumulate_exact(AggState& state,
                                        dstd::Span<const Series* const> keys,
                                        dstd::Span<const Series* const> values,
                                        dstd::Span<const AggDynInput> dyn,
                                        std::int64_t rows);

/// Makes the one group of a state that has no key, when no batch made it: an
/// aggregate with no key is one group, even over no rows, so finalizing the
/// state after this gives one row. Does nothing for a state with keys or one
/// that has its group.
void agg_open_global_group(AggState& state);

/// Number rows of the batches that later agg_accumulate calls fold from
/// `base` (row 0 of a batch is row `base`), so First/Last and the group order
/// compare rows across batches. Set it to the batch's global row offset before
/// folding each batch of a multi-batch input; it defaults to 0.
void agg_set_row_base(AggState& state, std::int64_t base);

/// Renumber the rows of `later` to come after every row `before` holds, so
/// First, Last, ArgMax and ArgMin pick right when two partials number their
/// rows from 0 each (one per file) and `later` comes after `before`.
void agg_rows_after(AggState& later, const AggState& before);

/// Whether `op` answers with a row of the group, chosen by its place (First,
/// ArgMaxPos) or on a tie (ArgMax, TopK), or runs user code (Udaf): the
/// partials of such an op merge in row order to give one answer.
bool agg_picks_a_row(AggOp op);

/// Whether `op` needs its partials merged in row order even when each row
/// carries its global row id (@ref agg_set_row_base): a position in the group
/// (ArgMaxPos), a tie between list items (ListSorted, TopK) or user code
/// (Udaf). First, Last, ArgMax and ArgMin decide by row id in any order.
bool agg_needs_row_order(AggOp op);

/// Combine `other` into `into` (associative; for spill + distributed merge).
/// Two partials that hold a temporal value column of another type, unit or zone
/// are not merged: `into` is left as it was and the error is held for
/// @ref agg_check, as for a failing UDAF.
void agg_merge(AggState& into, const AggState& other);
/// The same, other's groups taken in `order` (indices into its groups).
void agg_merge(AggState& into, const AggState& other,
               dstd::Span<const std::int64_t> order);

/// The share of `other`'s groups that `into` holds, by key, read from a sample
/// of at most 256 of them: 0 when either has no group. It adds nothing, so it
/// costs far less than the merge it predicts.
double agg_overlap(const AggState& into, const AggState& other);

/// Re-key `src` to a coarser grouping and merge groups that collapse together.
/// `keep` lists src key-column indices in destination order (a subset and/or
/// reorder of src's keys); each src group is re-keyed to just those columns and
/// merged (agg_merge semantics) into the result, so groups sharing the coarse
/// key combine exactly. When `bucket_recut > 0`, the first kept key must be an
/// integer bucket column and is re-floored to (v / bucket_recut) * bucket_recut
/// before regrouping (coarsening a finer time grain to a coarser one). The
/// result shares src's specs and value/field layout; finalize with
/// agg_finalize. Every index in `keep` must be a valid src key column.
AggStatePtr agg_regroup(const AggState& src,
                        dstd::Span<const std::int32_t> keep,
                        std::int64_t bucket_recut = 0);

/// Bound every group's occupancy (Busy/Concurrency/Utilization/Active) by the
/// time window [lo, hi), whose length becomes the span Utilization divides by.
/// With `bucket_width > 0`, key column 0 must be the integer time bucket
/// k = floor((t * bucket_scale - bucket_origin) / bucket_width) * bucket_width
/// + bucket_origin of each interval's start t: the intervals of the groups that
/// share the other keys are split at bucket edges, each bucket keeps the part
/// inside it (adding a group for a bucket an interval only runs through), and
/// the span is the bucket within the window. The intervals must already lie in
/// [lo, hi). The result shares src's specs and finalizes with agg_finalize.
AggStatePtr agg_clip_occupancy(const AggState& src, std::uint64_t lo,
                               std::uint64_t hi, std::int64_t bucket_width = 0,
                               double bucket_scale = 1.0,
                               std::int64_t bucket_origin = 0);

/// Materialize the result: one key column per `key_names` (in order, each
/// keeping its original type) plus one column per spec, in spec order.
DataFrame agg_finalize(const AggState& state,
                       dstd::Span<const dstd::String> key_names);
/// Single-key convenience: forwards to the vector form with `{key_name}`.
DataFrame agg_finalize(const AggState& state, dstd::StringView key_name);

/// The dyn argument names of a result with the value domain of each. A result
/// built from several states (spill parts) finalizes each under the layout of
/// all of them, so every part has the same columns.
using AggDynLayout = dstd::Map<dstd::String, FieldStatDomain>;
/// Adds the names `state` discovered to `layout`; a name already in it keeps
/// its domain.
void agg_dyn_layout_add(AggDynLayout& layout, const AggState& state);
/// agg_finalize with the dyn columns of `layout` in place of the state's own.
DataFrame agg_finalize(const AggState& state,
                       dstd::Span<const dstd::String> key_names,
                       const AggDynLayout& layout);

/// Serialize a partial to a portable byte blob (distributed partials / spill)
/// and reconstruct it; round-trips exactly.
///
/// `compact` writes each field statistic as a bit mask plus its nonzero words
/// (about a third of the bytes for a sum or a count). It is for blobs that live
/// for one query, such as a spill; a blob that is stored keeps the default,
/// and a reader must pass the same `compact` as the writer.
dstd::String agg_serialize(const AggState& state, bool compact = false);
/// Returns an InvalidArgument error for a blob that is truncated or corrupt,
/// and a Parse error for one in the other (compact or full) format.
///
/// A UDAF aggregate is bound again for each blob, calling the bind of the UDAF,
/// unless `like` is a state with the same aggregates that is already bound to
/// the same argument types: the result then shares its binding and bind does
/// not run. A reader of many blobs passes a state it read before. `like` is
/// only read, so threads may share one.
dstd::Result<AggStatePtr> agg_deserialize(dstd::StringView blob,
                                          bool compact = false,
                                          const AggState* like = nullptr);

/// The first error of a user-defined aggregate in `state` from a call that has
/// no way to return one: a merge, a reorder, a serialize or a finalize. The
/// state holds the failure; a caller that finalizes, serializes or merges a
/// state with a Udaf spec checks it afterwards. Success for a state without
/// one.
dstd::Result<void> agg_check(const AggState& state);

/// Whether `state` holds a UDAF that two threads must not feed at once (one
/// without DFTU_AGG_PARALLEL_SAFE). A driver that folds batches into separate
/// partials on several threads gives such a state every batch in turn instead.
bool agg_serial_only(const AggState& state);

/// Number of groups currently held by `state`.
std::int64_t agg_group_count(const AggState& state);

/// The specs `state` was built with, in order (key layout excluded). Lets a
/// consumer finalizing a persisted or regrouped state recover each value
/// column's op and output name without re-deriving them.
const dstd::Vector<AggSpec>& agg_specs(const AggState& state);

/// Render group `g`'s composite key to one string per key column (integer keys
/// as decimal, string keys verbatim) - a stable per-group identity, e.g. a
/// rollup row key. `g` must be in [0, agg_group_count(state)).
dstd::Vector<dstd::String> agg_group_key(const AggState& state, std::int64_t g);

/// Approximate in-memory bytes held by `state` (spill trigger; not exact).
std::size_t agg_approx_bytes(const AggState& state);

/// The most a merge into or of `state` can add to its growing sketches: each
/// group's store at its full size.
std::size_t agg_sketch_growth_bytes(const AggState& state);

/// The groups of `state` split by key hash into `parts` lists of group
/// indices, in ascending order. Equal keys always share a list, so merging each
/// list separately loses nothing; a different `salt` splits the same groups
/// differently, so a list that is still too big can be split again.
dstd::Vector<dstd::Vector<std::int64_t>> agg_split_groups(const AggState& state,
                                                          std::size_t parts,
                                                          int salt);

/// Three-way compare of the composite key of group `ga` in `a` against group
/// `gb` in `b`. `a` and `b` must share the same key layout (same group_by
/// keys, e.g. two states built from the same specs).
int agg_key_cmp(const AggState& a, std::int64_t ga, const AggState& b,
                std::int64_t gb);

/// Sort `state`'s groups in place by ascending composite key. Used to write a
/// spill run in the key order a k-way merge needs.
void agg_sort_groups(AggState& state);

/// A fresh state holding only group `g` of `state`, sharing its specs and key
/// layout - serializable via agg_serialize and mergeable via agg_merge into
/// another state. The unit written to and read back from a spill run.
AggStatePtr agg_extract_group(const AggState& state, std::int64_t g);

/// Like agg_extract_group for several groups, in the order given. The result
/// has no key index, so it is for serializing or finalizing, not for
/// accumulating more rows.
///
/// A state with a UDAF settles its state tables to its group count when it is
/// extracted from, serialized, finalized or merged from, although it is const:
/// two threads must not call these on one such state at once.
AggStatePtr agg_extract_groups(const AggState& state,
                               dstd::Span<const std::int64_t> groups);

/// Like group_agg but returns the mergeable partial instead of finalizing: the
/// same one-pass parallel accumulate over `keys`/`values`, stopping before
/// agg_finalize. The caller finalizes (agg_finalize), coarsens (agg_regroup),
/// or persists (agg_extract_group + agg_serialize) the state. Used by the
/// rollup materialize path to store per-group partials.
/// Errors are those of @ref agg_accumulate.
dstd::Result<AggStatePtr> group_agg_state(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs);

/// One value column's already-reduced statistics to seed into an AggState,
/// identified by `value_col` (the AggSpec value_col index the state was built
/// with). `sketch` is set only for a Pct/Hist field, and merged into that
/// field's shared sketch slot.
struct AggSeedValue {
    std::int32_t value_col = -1;
    FieldStat stat;
    const DDSketch* sketch = nullptr;
};

/// Initialize `state`'s key layout for the seed path: `nkeys` String key
/// columns. Call once before agg_seed_group so a state that ends up with zero
/// seeded groups still finalizes with the right key columns.
void agg_seed_begin(AggState& state, std::size_t nkeys);

/// Seeds one reduced group into `state` (built by agg_new with the scan's
/// specs). `str_keys` is one String per key column and `null_keys[k]` set makes
/// key k null (empty means none). Repeated calls for a key merge. Call
/// agg_seed_finalize once, after all calls and before agg_finalize/serialize.
/// Ends the process when a spec has no seed representation.
void agg_seed_group(AggState& state, dstd::Span<const dstd::String> str_keys,
                    dstd::Span<const std::uint8_t> null_keys,
                    std::uint64_t count, dstd::Span<const AggSeedValue> values);

/// Fix each value column's finalized integer/float domain from the seeded
/// per-group stats, as one column of all the values has it. A group with no
/// value of the field has no part in it; when no group has one, the domain is
/// that of the last empty stat seeded. Marks `state` ready for
/// finalize/serialize/merge. Call once after all agg_seed_group calls.
void agg_seed_finalize(AggState& state);

/// The same for states of one plan: each value column gets one domain, chosen
/// over the groups of all of them.
void agg_seed_finalize(dstd::Span<AggState* const> states);

/// Fused group-by: accumulate the whole batch in one pass over all specs (the
/// sync driver chunks via the parallel_for seam and merges), then finalize.
/// Errors are those of @ref agg_accumulate. When an explicit hard cap has no
/// room for the groups, they go through part files on disk, and then come in no
/// set order.
dstd::Result<DataFrame> group_agg(dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::Span<const dstd::String> key_names);
/// @ref group_agg over the rows where the FLAT Bool `keep` with no nulls is
/// true, as if a filter had dropped the others. Nullopt when no route takes
/// the keys, values or specs; the caller then filters and groups. No route
/// takes any now, so it is always nullopt.
dstd::Result<dstd::Optional<DataFrame>> group_agg_kept(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const Series& keep);
/// Single-key convenience for the N-key form in memory: under a hard cap with
/// no room for the groups it gives the OutOfMemory error and writes no file.
dstd::Result<DataFrame> group_agg(const Series& key,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::StringView key_name);

/// How many group-bys wrote their aggregate columns in place (straight into
/// the output, with no per-partition columns to join) since the process began.
/// For tests and benchmarks.
std::uint64_t agg_in_place_finalizes();

/// How the fixed lanes of a group-by number its groups.
enum class LaneRoute {
    Value = 0,  ///< from integer key values, a range per lane
    Hash = 1,   ///< in a hash table per lane
    Ids = 2,    ///< from row ids computed first
};

/// How many group-bys the fixed lanes folded by `route` since the process
/// began. No route folds in these lanes now, so it is always 0. Kept for
/// existing callers.
std::uint64_t agg_lane_folds(LaneRoute route);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_H
