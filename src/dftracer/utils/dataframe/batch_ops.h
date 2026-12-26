// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_BATCH_OPS_H
#define DFTRACER_UTILS_DATAFRAME_BATCH_OPS_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// Frame-level operations on a DataFrame: the columnar primitives a native
// (distributed) dataframe is built from. Row ops (take/filter/slice/sort) build
// new columns; projection ops (select/rename/with_column) share buffers
// zero-copy. Pure columnar - no knowledge of any domain schema.
namespace dftracer::utils::dataframe {

/// The parts of one column, in order, as a CHUNKED column (empty parts
/// dropped, chunked parts flattened into their chunks), or joined by
/// `concat_columns` when they differ in type, type parameters or, for a nested
/// type, in any child type or field name; the error of `concat_columns` when
/// that join fails. Nested parts of one whole type stay chunks and are not
/// joined; every chunk of a nested column is FLAT, so a SELECTION or
/// DICTIONARY nested part is made FLAT first (a copy of its rows).
dstd::Result<Series> chunked_column(dstd::Vector<Series> parts);
/// A column of `n` null rows of the type of `like`, with its type parameters
/// and, for a nested type, its child types. An invalid Series for a type with
/// no null column.
Series null_column_like(const Series& like, std::int64_t n);
/// `c` with its chunks joined as `concat_columns` joins them (text stays a view
/// or dictionary column); any other column is shared. The error of
/// `concat_columns` when the chunks cannot be joined.
dstd::Result<Series> join_chunks(const Series& c);
/// Whether every value and offset of the column can be a 32-bit view field.
bool fits_view(const dftu_series& c);
/// Whether dictionaries over the values `one` and `other` join with only
/// their codes copied. A null entry of text goes into the rows instead.
bool keeps_dictionary(const dftu_series& one, const dftu_series& other);
/// The parts joined into one dictionary column, when every part is a text
/// dictionary and their values merge, or all are over one dictionary: the
/// values keep the type of the parts (never a view) and only the codes are
/// copied. An invalid Series otherwise. An error for a code out of range.
dstd::Result<Series> concat_dictionaries(dstd::Span<const Series* const> parts);
/// `f` with every CHUNKED column joined by `join_chunks`, for a caller that
/// reads one buffer per column. The columns are joined in parallel on the
/// current executor, if any. Gives the error of @ref join_chunks for a column
/// that cannot be joined.
coro::CoroTask<dstd::Result<DataFrame>> join_chunks(DataFrame f);

/// Gather the rows of every column at `indices` into a new DataFrame (same
/// names).
DataFrame take(const DataFrame& b, dstd::Span<const std::int64_t> indices);
/// The same by an Int64 index column (an argsort's output), read in place.
DataFrame take(const DataFrame& b, const Series& indices);

/// Keep the rows where the bit-packed Bool `mask` (length == b.num_rows()) is
/// true, across every column. A filter that keeps a quarter of the rows or
/// more hands out views. `held`, when not 0, is how many references to each
/// use of a buffer the caller itself holds: a filter that keeps a sixteenth
/// to a quarter of the rows also views a buffer this library allocated whose
/// count, read once, is above that. Such a view keeps at most sixteen times
/// its rows' bytes alive once the other holder lets go.
DataFrame filter(const DataFrame& b, const Series& mask,
                 std::uint32_t held = 0);
/// The rows a Bool `mask` keeps with no index rule applied, and their
/// positions in `b` as an Int64 column. `held` as for filter.
DataFrame filter_raw(const DataFrame& b, const Series& mask, Series& positions,
                     std::uint32_t held = 0);
/// All the bytes `s` holds: its data, bits, offsets, blobs and children.
std::size_t held_bytes(const Series& s);
/// The bytes filter(b, mask, held) takes: the kept rows' positions and the
/// kept share of each column it gathers, not of those it views.
std::size_t filter_bytes(const DataFrame& b, const Series& mask,
                         std::uint32_t held = 0);

/// The `len` rows starting at `offset` (clamped to the row count), across every
/// column.
DataFrame slice(const DataFrame& b, std::int64_t offset, std::int64_t len);

/// The first `n` rows (clamped), across every column.
DataFrame head(const DataFrame& b, std::int64_t n);

/// Project the named columns, in the given order, sharing buffers zero-copy.
/// A NotFound error if a name is absent.
dstd::Result<DataFrame> select(const DataFrame& b,
                               dstd::Span<const dstd::String> names);

/// Rename columns positionally (`new_names` aligns to the existing columns),
/// sharing buffers zero-copy. An InvalidArgument error on a count mismatch.
dstd::Result<DataFrame> rename(const DataFrame& b,
                               dstd::Span<const dstd::String> new_names);

/// Add `col` under `name` (replacing an existing column of that name), sharing
/// the other columns zero-copy. `col` must match the batch row count unless the
/// batch has no other column; an InvalidArgument error otherwise.
dstd::Result<DataFrame> with_column(const DataFrame& b, dstd::StringView name,
                                    const Series& col);

/// Order every column by the values of column `name` (stable; nulls last, or
/// first when `nulls_last` is false), ascending or `descending`. A NotFound
/// error if `name` is absent, an InvalidArgument error if its type has no
/// order (a nested type).
dstd::Result<DataFrame> sort_by(const DataFrame& b, dstd::StringView name,
                                bool descending, bool nulls_last = true);

/// Sort a run that already has room. Keys point into b.columns.
dstd::Result<DataFrame> sort_in_memory(const DataFrame& b, std::size_t at,
                                       bool descending, bool nulls_last);
dstd::Result<DataFrame> sort_in_memory(
    const DataFrame& b, dstd::Vector<const Series*> keys,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last);

/// The k rows with the largest (or smallest) values of column `name`, ordered
/// best-first. A NotFound error if `name` is absent, an InvalidArgument error
/// if its type has no order (a nested type).
dstd::Result<DataFrame> topk(const DataFrame& b, dstd::StringView name,
                             std::int64_t k, bool largest);

/// How concat aligns the parts' columns. Mirrors dftu_concat_how.
enum class ConcatHow : std::int32_t {
    Vertical = 0,  ///< Parts must share a schema (same names/types/order);
                   ///< an InvalidArgument error on a mismatch.
    Diagonal = 1   ///< Union the parts' columns: a column absent from a part
                   ///< is null-filled, and a column whose type differs across
                   ///< parts is promoted: mixed numbers to Float64, any
                   ///< other scalar clash (text with a number or bool, or a
                   ///< JSON part) to a JSON column. A nested/scalar clash
                   ///< is an InvalidArgument error.
};

/// Vertically concatenate batches into one DataFrame. `how` picks strict
/// (Vertical) or schema-union (Diagonal) column alignment. An empty input
/// yields an empty DataFrame. Column order follows first appearance across the
/// parts. An InvalidArgument error on a schema mismatch or columns that cannot
/// share a type.
dstd::Result<DataFrame> concat(dstd::Span<const DataFrame* const> parts,
                               ConcatHow how = ConcatHow::Vertical);

/// Vertical when every part has the names and column types of the first part,
/// Diagonal when the parts need aligning. At least one part.
ConcatHow concat_how_for(dstd::Span<const DataFrame> parts);

/// `concat` split by output column, so the columns of one concat can be built
/// on different threads. @ref make does `concat`'s schema work and returns the
/// error it returns; `column(c)` is const and safe to call concurrently for
/// different or equal `c`. The parts must outlive the plan.
class ConcatPlan {
   public:
    static dstd::Result<ConcatPlan> make(
        dstd::Span<const DataFrame* const> parts, ConcatHow how);

    const dstd::Vector<dstd::SharedString>& names() const noexcept {
        return names_;
    }

    /// Output column `c`, exactly as `concat(parts, how).columns[c]`; the
    /// error of `concat_columns` when its chunks cannot be joined.
    dstd::Result<Series> column(std::size_t c) const;
    /// The parts of output column `c` before they are joined, one per part,
    /// each already of the output type (or the String part a LargeString
    /// output widens). An error when a part cannot become JSON.
    dstd::Result<dstd::Vector<Series>> chunks(std::size_t c) const;

   private:
    explicit ConcatPlan(dstd::Span<const DataFrame* const> parts)
        : parts_(parts.begin(), parts.end()) {}

    dstd::Vector<const DataFrame*> parts_;
    bool diagonal_ = false;
    dstd::Vector<dstd::SharedString> names_;
    dstd::Vector<TypeId> types_;
    dstd::Vector<bool> json_;
};

dstd::Optional<DataType> concat_type(DataType a, const DataType& b);
dstd::Result<void> cast_concat(Series& column, const DataType& target);

/// Vertically concatenate columns of the same type into one FLAT column. A
/// JSON part makes the result JSON, other parts converted by to_json_series.
/// An InvalidArgument error when the parts do not share a type or the type
/// cannot be concatenated.
dstd::Result<Series> concat_columns(dstd::Span<const Series* const> parts);

/// @ref concat_columns for parts that are each FLAT: text is joined into one
/// flat byte buffer, one task per part, in place of 16-byte views.
dstd::Result<Series> concat_flat_columns(dstd::Span<const Series* const> parts);

/// `s` as a JSON column: text quoted and escaped, numbers and bools as their
/// JSON text; a null, NaN or infinity is null. A JSON column is shared as is.
/// Nested columns are not supported and give nulls.
Series to_json_series(const Series& s);

/// A flat LargeString column of `values`: the bytes are copied once, and the
/// 64-bit offsets do not overflow.
Series large_strings(dstd::Span<const dstd::StringView> values);

/// Group the rows of `b` by the values of column `key` and compute each
/// aggregate, with the groups in the order of @ref group_agg. Re-aggregation
/// over a materialized batch (e.g. merging partial results); the scan-time path
/// is the View. A NotFound error on an unknown column or op, the error of @ref
/// group_agg otherwise.
dstd::Result<DataFrame> group_by(const DataFrame& b, dstd::StringView key,
                                 dstd::Span<const GroupAgg> aggs);
/// N-key form: a composite key over `keys` (hashed and compared
/// column-by-column, each keeping its own type).
dstd::Result<DataFrame> group_by(const DataFrame& b,
                                 dstd::Span<const dstd::String> keys,
                                 dstd::Span<const GroupAgg> aggs);
/// @ref group_by that gives its OutOfMemory error under a hard cap, for a
/// caller that then streams the rows.
dstd::Result<DataFrame> group_by_in_memory(const DataFrame& b,
                                           dstd::Span<const dstd::String> keys,
                                           dstd::Span<const GroupAgg> aggs);

/// Int32 column (length num_rows): the part in [0, n_parts) each row lands in
/// under a stable hash of the `keys` columns (rows with equal keys share a
/// part). A NotFound error on an unknown column; an InvalidArgument error if
/// `keys` is empty or `n_parts < 1`.
dstd::Result<Series> partition_id(const DataFrame& b,
                                  dstd::Span<const dstd::String> keys,
                                  std::int64_t n_parts);

/// Partition the rows into `n_parts` batches by partition_id. The shuffle
/// primitive for distributed group_by/join: hash-partition, ship parts, then
/// group_by/join each part locally. Errors as partition_id.
dstd::Result<dstd::Vector<DataFrame>> hash_partition(
    const DataFrame& b, dstd::Span<const dstd::String> keys,
    std::int64_t n_parts);

/// Hash join `left` with `right` on the key pairs `left_on[i]` = `right_on[i]`
/// (exact match; a null key never matches; each pair must share a type).
/// Output: every left column, then every right column except a key sharing
/// its left key's name (emitted once, carrying the right value on an Outer
/// row with no left match); any other right column colliding with a left
/// name gets `suffix` ("" = "_right"). Matched rows keep left order; a
/// right-preserving `how` appends the unmatched right rows. Semi / Anti
/// return left columns only; Cross ignores the keys. A NotFound error on an
/// absent key column, an InvalidArgument one on an empty or uneven key list, a
/// key type mismatch, or an unknown `how`.
dstd::Result<DataFrame> join(const DataFrame& left, const DataFrame& right,
                             dstd::Span<const dstd::String> left_on,
                             dstd::Span<const dstd::String> right_on,
                             JoinHow how, dstd::StringView suffix,
                             bool nulls_equal = false);

/// Compare two aggregation results that share their first `n_key` columns as
/// group keys: outer-join on the keys (sorted ascending), keep every other
/// column of `base` as `l_<m>` and of `variant` as `r_<m>`, then append
/// `delta_<m>` (r - l) and `pct_<m>` (100 * delta / l, Float64) for each
/// numeric metric `m` present on both sides. An InvalidArgument error if
/// `n_key < 1`, exceeds a frame's width, or a key name differs.
dstd::Result<DataFrame> compare_agg(const DataFrame& base,
                                    const DataFrame& variant,
                                    std::int64_t n_key);

/// Drop every row that is null in ANY column (a combined not-null mask, then
/// filter).
DataFrame drop_nulls(const DataFrame& b);

/// Fill nulls in every column with `value`, converting it to each column's
/// element type; columns whose type does not accept the scalar (string/bool)
/// are shared unchanged.
DataFrame fill_null(const DataFrame& b, dftu_scalar value);

/// Drop every row that is NaN in ANY Float32 or Float64 column. A null is not a
/// NaN, so a null row stays. An error when a float column cannot be read.
dstd::Result<DataFrame> drop_nans(const DataFrame& b);

/// Replace the NaN of every Float32 or Float64 column with `value` (a null
/// scalar makes it null); the other columns are shared unchanged. A text or
/// error `value` is an InvalidArgument error.
dstd::Result<DataFrame> fill_nan(const DataFrame& b, dftu_scalar value);

/// Distinct ROWS (keep first), hashing all columns as the composite key, or
/// only the `subset` columns (empty = all).
/// A NotFound error for a subset name the frame lacks, an InvalidArgument
/// error for a column type with no per-row value to key on.
dstd::Result<DataFrame> unique(const DataFrame& b,
                               dstd::Span<const dstd::String> subset = {});

/// The rows unique() keeps, as an Int64 Series of their positions, ascending.
/// The errors of unique().
dstd::Result<Series> unique_rows(const DataFrame& b,
                                 dstd::Span<const dstd::String> subset = {});

/// Stable lexicographic sort by several key columns, ascending or `descending`
/// (nulls last in both directions, or first when `nulls_last` is false). A
/// NotFound error if a name is absent, an InvalidArgument error for a column
/// type with no per-row order.
dstd::Result<DataFrame> sort_by_multi(const DataFrame& b,
                                      dstd::Span<const dstd::String> names,
                                      bool descending, bool nulls_last = true);

/// Per-column form: `descending[i]` and `nulls_last[i]` (0 or 1) apply to
/// `names[i]`. A span of size 1 broadcasts to every key, and an empty span
/// means every key ascending for `descending` and nulls last for `nulls_last`.
/// A NotFound error if a name is absent; an InvalidArgument error if a span is
/// not empty, of size 1 or `names.size()`, or for a column type with no
/// per-row order.
dstd::Result<DataFrame> sort_by_multi(
    const DataFrame& b, dstd::Span<const dstd::String> names,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last = {});

/// The last `n` rows (clamped), across every column.
DataFrame tail(const DataFrame& b, std::int64_t n);

/// The rows in reverse order, across every column.
DataFrame reverse(const DataFrame& b);

/// A DETERMINISTIC sample of `n` rows (the rows whose mix64(index + seed) hash
/// is smallest, in ascending row order), across every column.
DataFrame sample(const DataFrame& b, std::int64_t n, std::uint64_t seed);

/// Prepend an Int64 column [0, num_rows) named `name`.
DataFrame with_row_index(const DataFrame& b, dstd::StringView name);

/// Per-column summary statistics: one row per statistic (count, null_count,
/// mean, std, min, max) and one Float64 column per numeric input column, plus a
/// leading "statistic" string column.
DataFrame describe(const DataFrame& b);

/// A one-row frame with one Int64 column per input column giving that column's
/// null count.
DataFrame null_count(const DataFrame& b);

/// The whole frame as one group: `aggs` as group_by takes them (any op,
/// including the two-column and parameterized ones), one output row.
dstd::Result<DataFrame> reduce(const DataFrame& b,
                               dstd::Span<const GroupAgg> aggs);

/// Whether `agg` is a one-column, parameter-free aggregate reduce(b, agg)
/// can broadcast over every column (Sum, Min, Max, CountValid, Mean, Var,
/// Std, Skew, Kurt, SumSq, First, Last, BitOr, Prod).
bool reduce_broadcasts(Agg agg) noexcept;

/// The specs that broadcast `agg` over a frame with these names and types:
/// every non-key column for CountValid / First / Last, the numeric (or as yet
/// unknown-typed) non-key columns for the rest plus the temporal columns the
/// aggregate keeps in their own type (min and max of a Timestamp, Date, Time or
/// Duration, the sum of a Duration, the mean of a Timestamp or a Duration),
/// each under its own name. The
/// one rule behind reduce(b, agg) (`keys` empty) and the grouped
/// group_by(b, keys, reduce_specs(b, agg, keys)) (pandas
/// `df.groupby(keys).sum()`). An InvalidArgument error for an `agg`
/// reduce_broadcasts refuses.
dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::String> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys = {});
dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::SharedString> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys = {});
dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    const DataFrame& b, Agg agg, dstd::Span<const dstd::String> keys = {});

/// One row reducing each eligible column with `agg` under its own name (the
/// pandas `df.sum()` family): reduce(b, reduce_specs(b, agg)).
dstd::Result<DataFrame> reduce(const DataFrame& b, Agg agg);

/// Bit-packed Bool mask (length num_rows): true where the whole ROW is
/// duplicated (occurs more than once), hashing all columns. An InvalidArgument
/// error for a column type with no per-row value to key on.
dstd::Result<Series> is_duplicated(const DataFrame& b);

/// Bit-packed Bool mask (length num_rows): true where the whole ROW is unique
/// (occurs exactly once), hashing all columns. Errors as @ref is_duplicated.
dstd::Result<Series> is_unique(const DataFrame& b);

/// The distinct values of `v` and their counts, as a two-column frame `value`
/// (v's type) and `count` (Int64), most-frequent first. An InvalidArgument
/// error for a type with no per-row value to count.
dstd::Result<DataFrame> value_counts(const Series& v);

/// Reshape wide -> long: keep the `id_vars` columns and stack the `value_vars`
/// columns into two new columns `variable` (String, the source column name) and
/// `value` (the stacked values). The result has num_rows * value_vars rows. If
/// the value columns do not all share a type they must all be numeric and are
/// cast to a common type (Float64 if any is float, else Int64). `melt` is an
/// alias. A NotFound error on an unknown column; an InvalidArgument error on
/// an empty `value_vars` or an unmixable set of value types.
dstd::Result<DataFrame> unpivot(const DataFrame& b,
                                dstd::Span<const dstd::String> id_vars,
                                dstd::Span<const dstd::String> value_vars);

/// Expand a List column: every element of each row's list becomes its own row,
/// with the other columns repeated per element. An empty or null list yields
/// one row whose exploded value is null (polars semantics). A NotFound error if
/// `column` is absent; an InvalidArgument error if it is not a List column.
dstd::Result<DataFrame> explode(const DataFrame& b, dstd::StringView column);

/// UNNEST a List column: as explode, but an empty or null list drops the row
/// unless `keep_empty` (then one null-exploded row), and a List<Struct>
/// column is replaced by one column per struct field, named by the field.
/// Errors as @ref explode, and InvalidArgument for a field name with a NUL.
dstd::Result<DataFrame> unnest(const DataFrame& b, dstd::StringView column,
                               bool keep_empty);

/// One-hot encode `column`: replace it in place with one Int8 column per
/// distinct non-null value (sorted ascending for a stable column order), named
/// `<column>_<value>` and holding 1 where the row equals that value else 0. The
/// other columns pass through unchanged. A NotFound error if `column` is
/// absent; an InvalidArgument error for a type with no per-row value to key on.
dstd::Result<DataFrame> to_dummies(const DataFrame& b, dstd::StringView column);

/// Reshape long -> wide. Group rows by the value of `index_name`; the distinct
/// values of `columns_name` become new value columns (named by their value via
/// cell_to_string); each cell is `values_name` aggregated over the rows sharing
/// that (index, column) pair. Output rows are the distinct index values sorted
/// ascending (non-null); value columns are the distinct column values sorted
/// ascending, filled with the aggregate or null where a pair is absent. `agg`
/// is the collision reducer: "first" / "last" keep that row's value, while
/// "sum"/"min"/"max"/"mean" reduce numerically (mean yields Float64). A
/// NotFound error on an unknown column or an unknown agg; an InvalidArgument
/// error for an index or columns column type with no per-row value to key on.
dstd::Result<DataFrame> pivot(const DataFrame& b, dstd::StringView index_name,
                              dstd::StringView columns_name,
                              dstd::StringView values_name,
                              dstd::StringView agg);

/// Tumbling/sliding time-window aggregation over an ASCENDING Int64 `time_col`.
/// Windows start at the first time value floored to a multiple of `every` and
/// stride by `every`; each covers `[start, start + period)`. `period <= 0`
/// means
/// "= every" (tumbling); `period > every` overlaps (sliding). Emits one row per
/// non-empty window: a leading Int64 `time_col` = the window start, then one
/// column per aggregate (the same sum|min|max|count|mean vocabulary as
/// group_by), named by GroupAgg.out. An InvalidArgument error if `every <= 0`,
/// `time_col` is not Int64 or it does not ascend; a NotFound error on an
/// unknown column or op.
/// `origin` anchors the window grid at `origin + k*every` (default 0 = the
/// classic ts-floored grid); pass a window's begin to align buckets to it.
/// `origin_min` overrides `origin` with the minimum time value (buckets begin
/// exactly at min ts), the frame-native analogue of time_bucket("min").
dstd::Result<DataFrame> group_by_dynamic(
    const DataFrame& b, dstd::StringView time_col, std::int64_t every,
    std::int64_t period, dstd::Span<const GroupAgg> aggs,
    std::int64_t origin = 0, bool origin_min = false);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_BATCH_OPS_H
