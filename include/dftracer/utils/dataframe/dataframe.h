// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_DATAFRAME_H
#define DFTRACER_UTILS_DATAFRAME_DATAFRAME_H

#include <dftracer/utils/common/config.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace dftracer::utils::dataframe {

/// Aggregate function selector for group_by / group_by_dynamic / pivot. First
/// and Last take the group's first / last non-null value in row order (an
/// order-independent merge, so the parallel/distributed path is exact).
enum class Agg {
    Sum,
    Min,
    Max,
    Count,
    Mean,
    Var,
    Std,
    Skew,
    Kurt,
    First,
    Last,
    Pct,
    Hist,
    ArgMax,
    SumSq,
    SetUnion,
    Busy,         ///< occupancy: exact interval-union length over (ts, dur)
    Concurrency,  ///< occupancy: sum(dur) / busy
    Utilization,  ///< occupancy: busy / makespan
    Active,       ///< occupancy: peak overlap depth
    CountValid,   ///< count of present (non-null) values in `column`, Int64
    ArgMin,       ///< `column`'s repr at the row minimizing `by`
    BitOr,        ///< bitwise OR of `column` read as u64, Uint64
    Distinct,  ///< approximate distinct count of `column` (`param` = k), Int64
    ListSorted,  ///< `column`'s reprs ordered by `by` ascending, list<string>
    TopK,  ///< `column`'s reprs at the `param` (k) largest `by`, list<string>
    BottomK,     ///< `column`'s reprs at the `param` (k) smallest `by`,
                 ///< list<string>
    ApproxTopK,  ///< heavy hitters of `column` (`param` counters),
                 ///< list<struct{value, count}>
    Sample,      ///< bottom-k-by-hash sample of `column`'s distinct reprs
                 ///< (`param` = k), list<string>
    Corr,        ///< correlation of (x = `by`, y = `column`), Float64
    CovarPop,    ///< population covariance of (x = `by`, y = `column`), Float64
    CovarSamp,   ///< sample covariance of (x = `by`, y = `column`), Float64
    RegrSlope,   ///< least-squares slope of `column` on `by`, Float64
    RegrIntercept,  ///< least-squares intercept of `column` on `by`, Float64
    RegrR2,  ///< coefficient of determination of `column` on `by`, Float64
    Prod,    ///< product of `column`'s present values, Float64
    SketchQuantile,  ///< `param` quantile of the merged base64 DDSketch cells
                     ///< of a String `column`, Float64
    Udaf,  ///< the registered user-defined aggregate named by GroupAgg::fn
    SkewUnbiased,  ///< pandas sample skewness of `column`, Float64 (NaN below
                   ///< three values and for a constant column)
    KurtUnbiased,  ///< pandas sample excess kurtosis of `column`, Float64 (NaN
                   ///< below four values and for a constant column)
    Quantile,      ///< the exact quantile of `column`, Float64: `param` is
                   ///< the level and GroupAgg::interp the interpolation; the
                   ///< state keeps every value (see AggOp::Quantile)
    ArgMaxPos,     ///< position in its group of the first greatest value of
                   ///< `column`, Int64 (see AggOp::ArgMaxPos)
    ArgMinPos,     ///< position in its group of the first least value of
                   ///< `column`, Int64
    BitwiseAnd,    ///< bitwise AND of the present values of `column`, in its
                   ///< integer or Bool type (see AggOp::BitwiseAnd)
    BitwiseOr,     ///< bitwise OR, as BitwiseAnd
    BitwiseXor     ///< bitwise XOR, as BitwiseAnd
};

/// Canonical lowercase name of `agg` (the string the C ABI accepts).
const char* to_string(Agg agg) noexcept;

/// Parse a canonical aggregate name (as `to_string` produces) into an Agg.
/// A NotFound error on an unknown name.
dstd::Result<Agg> agg_from_string(dstd::StringView name);

/// Map the public Agg selector to the engine AggOp code. Same op; the two enums
/// carry the same op under different stable values.
AggOp to_agg_op(Agg agg);
/// Inverse of to_agg_op.
Agg from_agg_op(AggOp op);

/// One aggregate in a group_by: `op` selects the function (First/Last are pivot
/// only); `column` is the value column (ignored for Count, which is the group
/// size); `out` is the result column name.
struct GroupAgg {
    Agg op = Agg::Count;
    dstd::String column;
    dstd::String out;
    double param = 0.0;  ///< Pct, SketchQuantile: quantile q in [0, 1];
                         ///< Quantile: the quantile level q in [0, 1];
                         ///< occupancy: occ_cell_us;
                         ///< Distinct/TopK/BottomK/ApproxTopK/Sample: k;
                         ///< SetUnion: nonzero asks for the typed list
    dstd::String by{};   ///< the second input column for the ops
                         ///< agg_uses_by_col() names; unused otherwise
    dstd::String fn{};   ///< Udaf: the registered name of the aggregate
    dstd::Vector<dstd::String> args{};  ///< Udaf: the columns after `column`,
                                        ///< which is argument 0 (empty for a
                                        ///< UDAF that takes no argument)
    Interpolation interp = Interpolation::Linear;   ///< Quantile: the result
                                                    ///< between two ranks
    QuantileForm form = QuantileForm::PandasGroup;  ///< Quantile: the formula
                                                    ///< between two ranks
};

class LazyFrame;                                    // dataframe/lazyframe.h
class GroupBy;                                      // below

/// A named ordered set of columns (the RecordBatch / DataChunk analogue). The
/// eager methods return a new DataFrame (move-only); projection ops share the
/// underlying column buffers zero-copy, row ops build new columns (a take of
/// a long run of rising rows shares them as a slice).
struct LabelCache;  // internal/label_cache.h

/// The row index of a frame: the names of its index columns and the lookup
/// hash of their labels. Copies of a frame share the hash.
struct RowIndex {
    dstd::Vector<dstd::SharedString> names;
    /// Built on the first @ref DataFrame::locate; null in an index made by
    /// hand, which then looks up without keeping a hash.
    dstd::SharedPtr<LabelCache> cache;

    /// An index over `names` with a fresh, empty hash.
    static RowIndex make(dstd::Vector<dstd::SharedString> names);
};

struct DataFrame {
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<Series> columns;
    /// The row index (see @ref index_names); null when the frame has no index,
    /// so an unindexed frame pays one pointer. Set it through @ref with_index;
    /// the frame ops carry it by the rules in frame_op_index_rules.def.
    dstd::UniquePtr<RowIndex> row_index{};

    std::size_t num_columns() const noexcept { return columns.size(); }
    std::int64_t num_rows() const noexcept {
        return columns.empty() ? 0 : columns.front().length();
    }

    /// Index of the column named `name`, or -1 if absent.
    std::int64_t column_index(dstd::StringView name) const;
    /// A column by name, sharing its buffers zero-copy; invalid if absent.
    Series column(dstd::StringView name) const;

    /// The columns that form the row index, in order; empty when the frame
    /// has none (the positional RangeIndex, nothing materialized). Every name
    /// is a column of this frame. The index columns are ordinary columns.
    dstd::Span<const dstd::SharedString> index_names() const noexcept {
        return row_index
                   ? dstd::Span<const dstd::SharedString>(row_index->names)
                   : dstd::Span<const dstd::SharedString>();
    }
    /// The rows whose index labels equal `keys`; see @ref Series::locate, whose
    /// rules apply with the index columns as the label levels. A frame with no
    /// index has the positions 0 .. num_rows-1 as its one level. The lookup
    /// hash is built on the first call and shared by every @ref share copy.
    dstd::Result<Located> locate(dstd::Span<const Series> keys) const;
    /// The rows between two index labels; see @ref Series::locate_range.
    dstd::Result<LabelSpan> locate_range(dstd::Span<const Series> start,
                                         dstd::Span<const Series> stop) const;
    /// This frame on the row labels `keys` as pandas `reindex`: row `r` of the
    /// result is the row whose index labels equal key `r`, and a null where
    /// none does, in every column but the index columns, which take the keys
    /// (a frame with no index gets the one column `__index_level_0__` last,
    /// and a column of that name is an error). The result keeps the column
    /// order and names. The rules of @ref Series::reindex apply, `fill`
    /// included, per column: a column that cannot take the fill value is an
    /// InvalidArgument error naming it.
    dstd::Result<DataFrame> reindex(dstd::Span<const Series> keys,
                                    const ReindexOptions& options = {},
                                    const Series& fill = Series{}) const;
    /// A zero-copy copy of this frame whose row index is `names`. An empty
    /// span drops the index. A NotFound error for a name that is no column
    /// (naming it), an InvalidArgument error for a repeated name or for a
    /// column of a type with no hash and equality (List, Struct), naming it.
    dstd::Result<DataFrame> with_index(
        dstd::Span<const dstd::StringView> names) const;
    /// A zero-copy copy of this frame with no row index.
    DataFrame without_index() const;
    /// A zero-copy copy of this frame, row index included.
    DataFrame share() const;

    /// Begin a deferred query over this frame; include dataframe/lazyframe.h.
    LazyFrame lazy() const;

    /// Yield fixed-size row slices of this frame (0 = DEFAULT_BATCH_SIZE).
    /// Zero-copy: each chunk shares this frame's column buffers.
    coro::AsyncGenerator<DataFrame> stream(std::int64_t batch_size = 0) const;

    DataFrame take(dstd::Span<const std::int64_t> indices) const;
    /// The rows where the Bool `mask` is true. `mask` must have one flag for
    /// each row of this frame: a caller that takes a mask from its user checks
    /// the length first and names the error. A mask of another length ends the
    /// process in a build with DFTRACER_UTILS_DEBUG; in a release build it
    /// gives a frame with no columns.
    DataFrame filter(const Series& mask) const;
    DataFrame slice(std::int64_t offset, std::int64_t len) const;
    DataFrame head(std::int64_t n) const;
    DataFrame tail(std::int64_t n) const;
    DataFrame reverse() const;
    /// Sort by column `name`; the errors of `dataframe::sort_by` (a NotFound
    /// error for an absent column, an InvalidArgument error for a nested one).
    dstd::Result<DataFrame> sort_by(dstd::StringView name,
                                    bool descending = false,
                                    bool nulls_last = true) const;
    /// Stable lexicographic sort by several key columns (nulls last, or first
    /// when `nulls_last` is false); the errors of
    /// `dataframe::sort_by_multi`.
    dstd::Result<DataFrame> sort_by_multi(dstd::Span<const dstd::String> by,
                                          bool descending = false,
                                          bool nulls_last = true) const;
    /// Per-column form: `descending[i]` and `nulls_last[i]` (0 or 1) apply to
    /// `by[i]`. A span of size 1 broadcasts to every key; an empty span means
    /// ascending for `descending` and nulls last for `nulls_last`. The errors
    /// of `dataframe::sort_by_multi`.
    dstd::Result<DataFrame> sort_by_multi(
        dstd::Span<const dstd::String> by,
        dstd::Span<const std::uint8_t> descending,
        dstd::Span<const std::uint8_t> nulls_last = {}) const;
    /// The k rows with the largest (or smallest) values of `name`; the errors
    /// of `dataframe::topk`.
    dstd::Result<DataFrame> topk(dstd::StringView name, std::int64_t k,
                                 bool largest = true) const;

    /// Drop every row that is null in any column.
    DataFrame drop_nulls() const;
    /// Fill nulls in every column with `value` (columns whose type rejects it
    /// are left unchanged).
    DataFrame fill_null(Scalar value) const;
    /// Fill nulls with a natural C++ value (fill_null(0)); the value converts
    /// to each column's element type.
    template <class T, class = std::enable_if_t<std::is_arithmetic_v<T>>>
    DataFrame fill_null(T value) const {
        return fill_null(to_scalar(value));
    }
    /// Drop every row that is NaN in any float column (a null is not a NaN).
    /// An error when a float column cannot be read.
    dstd::Result<DataFrame> drop_nans() const;
    /// Replace the NaN of every float column with `value` (a null scalar makes
    /// it null); other columns are left unchanged. A text or error `value` is
    /// an InvalidArgument error.
    dstd::Result<DataFrame> fill_nan(Scalar value) const;
    /// Replace NaN with a natural C++ value (fill_nan(0.0)).
    template <class T, class = std::enable_if_t<std::is_arithmetic_v<T>>>
    dstd::Result<DataFrame> fill_nan(T value) const {
        return fill_nan(to_scalar(value));
    }
    /// Distinct rows, keeping the first occurrence, keyed on every column or
    /// on `subset` (empty = all); the errors of `dataframe::unique`.
    dstd::Result<DataFrame> unique(
        dstd::Span<const dstd::String> subset = {}) const;
    /// Distinct rows, keeping the first occurrence and its index, keyed on
    /// `subset`, or with an empty `subset` on every column that is not an
    /// index column (all of them when the frame has no index or only index
    /// columns), as @ref LazyFrame::drop_duplicates does. unique() keys on
    /// every column, the index columns included.
    dstd::Result<DataFrame> drop_duplicates(
        dstd::Span<const dstd::String> subset = {}) const;
    /// A deterministic n-row sample (mix64(index + seed) bottom-n).
    DataFrame sample(std::int64_t n, std::uint64_t seed = 0) const;
    /// Prepend an Int64 row-index column named `name`.
    DataFrame with_row_index(dstd::StringView name) const;
    /// Per-column summary statistics (one row per statistic).
    DataFrame describe() const;
    /// A one-row frame of each column's null count.
    DataFrame null_count() const;
    /// The whole frame as one group: any aggregate specs, one output row
    /// (group_by with no key).
    dstd::Result<DataFrame> reduce(dstd::Span<const GroupAgg> aggs) const;
    /// One row reducing each eligible column with `agg` under its own name
    /// (the pandas `df.sum()` family): CountValid / First / Last take every
    /// column, the other one-column aggregates the numeric ones. The grouped
    /// form is group_by(keys, reduce_specs(*this, agg, keys)). An
    /// InvalidArgument error for an aggregate that takes a second column or a
    /// parameter.
    dstd::Result<DataFrame> reduce(Agg agg) const;
    /// Bool mask (per row): true where the whole row is duplicated. An
    /// InvalidArgument error for a column type with no per-row value to key on.
    dstd::Result<Series> is_duplicated() const;
    /// Bool mask (per row): true where the whole row is unique. Errors as
    /// is_duplicated().
    dstd::Result<Series> is_unique() const;
    /// Int32 column: the part in [0, n_parts) each row lands in under a
    /// stable hash of the `keys` columns; the errors of
    /// `dataframe::partition_id`.
    dstd::Result<Series> partition_id(dstd::Span<const dstd::String> keys,
                                      std::int64_t n_parts) const;

    /// Evaluate a compiled query as a per-row bit-packed Bool mask (for
    /// filter()) under three-valued logic: an UNKNOWN row (a missing column,
    /// a null cell, a type mismatch) is null and filter() drops it. An error
    /// if the predicate has no columnar lowering (pattern match, any(),
    /// ordered comparison on a string or bool column).
    dstd::Result<Series> mask(const duql::Query& q) const;

    /// Project the named columns; the errors of `dataframe::select`.
    dstd::Result<DataFrame> select(dstd::Span<const dstd::String> names) const;
    /// Rename columns positionally; the errors of `dataframe::rename`.
    dstd::Result<DataFrame> rename(
        dstd::Span<const dstd::String> new_names) const;
    /// Add or replace a column; the errors of `dataframe::with_column`.
    dstd::Result<DataFrame> with_column(dstd::StringView name,
                                        const Series& col) const;

    /// Group rows by column `key` and compute each aggregate. The groups come
    /// in first-seen order. When an explicit hard cap has no room for them,
    /// they go through part files on disk, and then come in no set order. The
    /// errors of `dataframe::group_by` (a NotFound error for an unknown column
    /// or op).
    dstd::Result<DataFrame> group_by(dstd::StringView key,
                                     dstd::Span<const GroupAgg> aggs) const;
    /// Group by N key columns (a composite key: hashed and compared
    /// column-by-column, each keeping its own type) and compute each
    /// aggregate. The groups come in the order of the one-key form.
    dstd::Result<DataFrame> group_by(dstd::Span<const dstd::String> keys,
                                     dstd::Span<const GroupAgg> aggs) const;
    /// The two-step form: the keys now, the aggregates on the returned
    /// @ref GroupBy (`df.group_by({"k"}).sum()`, `.agg(specs)`). Empty keys
    /// make the whole frame one group, which never goes through disk. A key the
    /// frame lacks is reported by the first aggregate, as a NotFound error.
    GroupBy group_by(dstd::Vector<dstd::String> keys = {}) const;
    /// Group by an expression key and compute each expression aggregate in one
    /// CSE'd, pruned pass (see group_agg_expr). A bare column-ref key uses that
    /// column's name for the result; a computed key is named "key". The errors
    /// of @ref group_agg_expr.
    dstd::Result<DataFrame> group_by(const Expr& key,
                                     dstd::Span<const AggExprSpec> aggs) const;
    /// Group by N expression keys; each bare column-ref key uses that column's
    /// name, a computed key is named "key<i>".
    dstd::Result<DataFrame> group_by(dstd::Span<const Expr> keys,
                                     dstd::Span<const AggExprSpec> aggs) const;

    /// Hash join with `other` on `left_on[i]` = `right_on[i]` (exact match; a
    /// null key never matches unless `nulls_equal`, which makes a null key cell
    /// match another null key cell and is refused for Cross, Lookup and Nest;
    /// each pair must share a type, where text or binary of 32-bit and 64-bit
    /// offsets count as one). Output: this frame's columns, then `other`'s
    /// except a key sharing its left key's name (emitted once, in the type of
    /// the left key); any other colliding name gets `suffix`. Every other
    /// column, and each field in the list of Nest, keeps the type of its input.
    /// Matched rows keep this frame's order; Right / Outer append the unmatched
    /// right rows. Semi / Anti return this frame's columns only; Cross ignores
    /// the keys. Lookup and Nest keep each row of this frame once and compare
    /// keys by value (dftu_join_how); Nest names its list column `suffix`. A
    /// NotFound error on an absent key; an InvalidArgument one on an empty or
    /// uneven key list, a key type mismatch (not for Lookup or Nest), more
    /// unmatched right text than a left key of 32-bit offsets holds, or a
    /// Lookup key whose right rows differ or whose filled left cell holds a
    /// value.
    dstd::Result<DataFrame> join(const DataFrame& other,
                                 dstd::Span<const dstd::String> left_on,
                                 dstd::Span<const dstd::String> right_on,
                                 JoinHow how = JoinHow::Inner,
                                 dstd::StringView suffix = "_right",
                                 bool nulls_equal = false) const;
    /// Join on the same-named key columns `on`.
    dstd::Result<DataFrame> join(const DataFrame& other,
                                 dstd::Span<const dstd::String> on,
                                 JoinHow how = JoinHow::Inner,
                                 dstd::StringView suffix = "_right",
                                 bool nulls_equal = false) const;
    /// Compare this aggregation result with `variant` on their first `n_key`
    /// key columns: keys, `l_<m>` / `r_<m>` per metric, then `delta_<m>` and
    /// `pct_<m>` per numeric metric. An InvalidArgument error if `n_key < 1`,
    /// exceeds a frame's width, or a key name differs.
    dstd::Result<DataFrame> compare_agg(const DataFrame& variant,
                                        std::int64_t n_key) const;

    /// Reshape wide -> long: keep `id_vars`, stack `value_vars` into a
    /// `variable`/`value` column pair. `melt` is an alias. The errors of
    /// `dataframe::unpivot`.
    dstd::Result<DataFrame> unpivot(
        dstd::Span<const dstd::String> id_vars,
        dstd::Span<const dstd::String> value_vars) const;
    dstd::Result<DataFrame> melt(
        dstd::Span<const dstd::String> id_vars,
        dstd::Span<const dstd::String> value_vars) const;

    /// Expand a List `column`: each list element becomes its own row (other
    /// columns repeated); an empty/null list yields one null row. The errors
    /// of `dataframe::explode`.
    dstd::Result<DataFrame> explode(dstd::StringView column) const;
    /// UNNEST a List `column`: as explode, but an empty/null list drops the
    /// row unless `keep_empty`, and a List<Struct> flattens into one column
    /// per field. InvalidArgument for a field name with a NUL byte.
    dstd::Result<DataFrame> unnest(dstd::StringView column,
                                   bool keep_empty = false) const;

    /// One-hot encode `column`: replace it with one Int8 column per distinct
    /// value (sorted), named `<column>_<value>`. The errors of
    /// `dataframe::to_dummies`.
    dstd::Result<DataFrame> to_dummies(dstd::StringView column) const;

    /// Reshape long -> wide: rows are the distinct `index` values (sorted), one
    /// value column per distinct `columns` value (sorted), each cell `values`
    /// aggregated over the matching rows. `agg` is the collision reducer
    /// (first|last|sum|min|max|mean; mean yields Float64). The errors of
    /// `dataframe::pivot`.
    dstd::Result<DataFrame> pivot(dstd::StringView index, dstd::StringView on,
                                  dstd::StringView values,
                                  dstd::StringView agg = "first") const;
    /// pivot with a typed collision reducer (any Agg, including First/Last).
    dstd::Result<DataFrame> pivot(dstd::StringView index, dstd::StringView on,
                                  dstd::StringView values, Agg agg) const;

    /// Tumbling/sliding time-window aggregation over an ascending Int64
    /// `time_col`: windows start at the first time floored to a multiple of
    /// `every`, stride by `every`, and each covers `[start, start + period)`
    /// (`period <= 0` means "= every"). One row per non-empty window, a leading
    /// Int64 `time_col` window-start column plus each aggregate. An
    /// InvalidArgument error when a non-null time is below the one before; the
    /// other errors of `dataframe::group_by_dynamic`.
    dstd::Result<DataFrame> group_by_dynamic(dstd::StringView time_col,
                                             std::int64_t every,
                                             std::int64_t period,
                                             dstd::Span<const GroupAgg> aggs,
                                             std::int64_t origin = 0,
                                             bool origin_min = false) const;
};

/// Two frames aligned on their row index, each carrying the result index.
struct AlignedFrames {
    DataFrame left;
    DataFrame right;
};

/// Aligns the rows of `a` and `b` on their index labels as pandas
/// `DataFrame.align(join=how, axis=0)`; see @ref align_labels for the join and
/// the label order. Every column of each side is gathered by the joined rows
/// (a null where a side has no row, an integer column becoming Float64 unless
/// `fill`, a one-row column, supplies a value as in @ref Series::reindex). The
/// result index columns are the joined labels under `a`'s index column names
/// for both sides (the default `__index_level_<i>__` for a frame with no
/// index). An InvalidArgument error for the errors of @ref align_labels, a
/// `fill` a column cannot take, or a result index column name that a data
/// column of `b` already has.
dstd::Result<AlignedFrames> align_rows(const DataFrame& a, const DataFrame& b,
                                       JoinHow how,
                                       const Series& fill = Series{});

/// The two-step group-by: a frame (shared zero-copy) and its key columns,
/// with the aggregates chosen on it. Every method is one call to
/// DataFrame::group_by(keys, specs); the family below is the pandas
/// `groupby(k).sum()` shape, each aggregate broadcast over the eligible
/// non-key columns (batch_ops reduce_specs).
class GroupBy {
   public:
    GroupBy(const DataFrame& frame, dstd::Vector<dstd::String> keys);

    const dstd::Vector<dstd::String>& keys() const noexcept { return keys_; }

    /// Any aggregates, as DataFrame::group_by takes them.
    dstd::Result<DataFrame> agg(dstd::Span<const GroupAgg> aggs) const;
    /// One aggregate broadcast over every eligible non-key column, each under
    /// its own name. An InvalidArgument error for an aggregate that takes a
    /// second column or a parameter (give it to agg()).
    dstd::Result<DataFrame> reduce(Agg agg) const;

    dstd::Result<DataFrame> sum() const { return reduce(Agg::Sum); }
    dstd::Result<DataFrame> mean() const { return reduce(Agg::Mean); }
    dstd::Result<DataFrame> min() const { return reduce(Agg::Min); }
    dstd::Result<DataFrame> max() const { return reduce(Agg::Max); }
    dstd::Result<DataFrame> count() const { return reduce(Agg::CountValid); }
    dstd::Result<DataFrame> var() const { return reduce(Agg::Var); }
    dstd::Result<DataFrame> std() const { return reduce(Agg::Std); }
    dstd::Result<DataFrame> skew() const { return reduce(Agg::Skew); }
    dstd::Result<DataFrame> kurt() const { return reduce(Agg::Kurt); }
    dstd::Result<DataFrame> first() const { return reduce(Agg::First); }
    dstd::Result<DataFrame> last() const { return reduce(Agg::Last); }
    /// The row count per group (pandas `size()`), as one Int64 column `size`.
    dstd::Result<DataFrame> size() const;

    /// LazyGroupBy::transform over this frame, collected: the group-wise
    /// transforms (`cumsum`, `shift`, `rank`, `head`, ...) with the same
    /// contract and refusals.
    dstd::Result<DataFrame> transform(GroupwiseOp kind, std::int64_t n = 0,
                                      RankMethod method = RankMethod::Average,
                                      bool ascending = true) const;
    dstd::Result<DataFrame> cumsum() const {
        return transform(GroupwiseOp::CumSum);
    }
    dstd::Result<DataFrame> cummax() const {
        return transform(GroupwiseOp::CumMax);
    }
    dstd::Result<DataFrame> cummin() const {
        return transform(GroupwiseOp::CumMin);
    }
    dstd::Result<DataFrame> cumcount() const {
        return transform(GroupwiseOp::CumCount);
    }
    dstd::Result<DataFrame> shift(std::int64_t periods = 1) const {
        return transform(GroupwiseOp::Shift, periods);
    }
    dstd::Result<DataFrame> diff() const {
        return transform(GroupwiseOp::Diff);
    }
    dstd::Result<DataFrame> pct_change() const {
        return transform(GroupwiseOp::PctChange);
    }
    dstd::Result<DataFrame> rank(RankMethod method = RankMethod::Average,
                                 bool ascending = true) const {
        return transform(GroupwiseOp::Rank, 0, method, ascending);
    }
    dstd::Result<DataFrame> ngroup() const {
        return transform(GroupwiseOp::NGroup);
    }
    dstd::Result<DataFrame> head(std::int64_t n = 5) const {
        return transform(GroupwiseOp::Head, n);
    }
    dstd::Result<DataFrame> tail(std::int64_t n = 5) const {
        return transform(GroupwiseOp::Tail, n);
    }
    dstd::Result<DataFrame> nth(std::int64_t n) const {
        return transform(GroupwiseOp::Nth, n);
    }
    dstd::Result<DataFrame> cumprod() const {
        return transform(GroupwiseOp::CumProd);
    }
    dstd::Result<DataFrame> ffill() const {
        return transform(GroupwiseOp::FFill);
    }
    dstd::Result<DataFrame> bfill() const {
        return transform(GroupwiseOp::BFill);
    }
    dstd::Result<DataFrame> rolling_sum(std::int64_t window) const {
        return transform(GroupwiseOp::RollingSum, window);
    }
    dstd::Result<DataFrame> rolling_mean(std::int64_t window) const {
        return transform(GroupwiseOp::RollingMean, window);
    }
    dstd::Result<DataFrame> rolling_min(std::int64_t window) const {
        return transform(GroupwiseOp::RollingMin, window);
    }
    dstd::Result<DataFrame> rolling_max(std::int64_t window) const {
        return transform(GroupwiseOp::RollingMax, window);
    }

   private:
    DataFrame frame_;
    dstd::Vector<dstd::String> keys_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_DATAFRAME_H
