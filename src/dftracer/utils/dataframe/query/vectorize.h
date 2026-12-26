// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_QUERY_VECTORIZE_H
#define DFTRACER_UTILS_DATAFRAME_QUERY_VECTORIZE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/duql/term.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe::query {

/// A column of the frame a term is compiled against; `col(i)` is the i-th.
/// `json` marks a declared json field, which the frame holds as JSON text.
/// `record` marks a column read from records, where a null cell may be a
/// missing field, so `is missing` and `exists()` test the cell for null.
/// `quant` marks a column that holds the truth of that quantifier (see
/// quantify()); a quantifier compiles only to such a column. `lookup` marks
/// the column that holds that lookup's values (see lookup()). In a
/// quantifier's element frame, the element is the column named `.` and a
/// field of a struct element the column `.<field>`. `call` marks the column
/// that holds that call's values (see call_column()); `index` and `list` mark
/// the column of that computed index or list literal, likewise. `term` marks
/// a column that holds the values of that term, computed per batch.
struct VectorColumn {
    dstd::String name;
    dataframe::DataType type;
    bool json = false;
    bool record = false;
    const duql::TQuant* quant = nullptr;
    const duql::TLookup* lookup = nullptr;
    const duql::TCall* call = nullptr;
    const duql::TIndex* index = nullptr;
    const duql::TList* list = nullptr;
    const duql::Term* term = nullptr;
};

/// The rows of `parts`, at least one, in one column.
dstd::Result<dataframe::Series> join_parts(
    dstd::Vector<dataframe::Series> parts);

/// `t` as a column expression over `columns` with duql's meaning: an unknown
/// result is a null cell. A field that no column names, and an operand of the
/// wrong type, compile to a null column. With `args_fallback`, a bare name no
/// column names reads the column of that name under `args.`; the same holds
/// for the functions below.
dstd::Result<dataframe::Expr> vectorize(const duql::Term& t,
                                        dstd::Span<const VectorColumn> columns,
                                        bool args_fallback);

/// Whether `t` compiles to a null in every row: the literal null or a field no
/// column names.
bool is_null_term(const duql::Term& t, dstd::Span<const VectorColumn> columns,
                  bool args_fallback);

/// `t` as a Bool column: its truth, null where it is not a bool.
dstd::Result<dataframe::Expr> vectorize_condition(
    const duql::Term& t, dstd::Span<const VectorColumn> columns,
    bool args_fallback);

/// The truth of `q` for each row of `inputs`, the frame `columns` describes:
/// its condition runs over a frame of the list elements with the record's
/// columns repeated per element, then each row reduces with the any or all
/// rule. Null where the subject is not a list or the result is unknown. A
/// subject that is a lookup of every match reads the matching rows' values,
/// null where none matches.
dstd::Result<dataframe::Series> quantify(
    const duql::TQuant& q, dstd::Span<const dataframe::Series* const> inputs,
    dstd::Span<const VectorColumn> columns, bool args_fallback);

/// The column the bound lookup `l` (not `l.all`) gives for each row of
/// `inputs`. A query error of the lookup is an InvalidArgument error.
dstd::Result<dataframe::Series> lookup(
    const duql::TLookup& l, dstd::Span<const dataframe::Series* const> inputs,
    dstd::Span<const VectorColumn> columns, bool args_fallback);

/// Whether `fn` runs on columns only through call_column(): slice, flatten,
/// keys, values, parse_json, split, index_of, sort, unique and join.
bool is_column_call(duql::Fn fn);

/// Whether `t` runs on columns only through call_column(): such a call, a
/// computed array index or a list literal.
bool is_column_term(const duql::Term& t);

/// The type call_column() gives `t` over arguments of `args` types; for keys
/// and values, the types of the object's fields. For a computed index the
/// arguments are the array and the index, for a list literal its items; an
/// item of Unknown type is a null element, and items of different numeric
/// kinds give Float64.
/// Nullopt when every row is unknown. An InvalidArgument error for values() of
/// fields with no common type, a list literal whose items are not of one
/// scalar type, and sort() or unique() of an array of arrays or objects.
dstd::Result<dstd::Optional<dataframe::DataType>> call_type(
    const duql::Term& t, dstd::Span<const dataframe::DataType> args);

/// The column of `t` over its arguments' columns `args`, as `type`, of
/// `rows` rows. For keys and values, `args` are the object's fields named
/// `keys`, or its one struct column. parse_json gives canonical JSON text.
dataframe::Series call_column(const duql::Term& t,
                              dstd::Span<const dataframe::Series> args,
                              dstd::Span<const dstd::String> keys,
                              const dataframe::DataType& type,
                              std::int64_t rows);

/// The key of a JSON scalar, as a typed column of its value would key it; false
/// for an object, an array, a null and text that is not JSON.
bool append_json_key(dstd::String& out, dstd::StringView text);

/// The key of row `r` of the FLAT column `s`; false when it has none.
bool append_cell_key(dstd::String& out, const dataframe::Series& s,
                     std::int64_t r);

/// A frame with every column FLAT, for LookupTable.
dataframe::DataFrame flat_frame(dataframe::DataFrame f);

/// The bytes the buffers of the FLAT frame `f` hold.
std::uint64_t frame_bytes(const dataframe::DataFrame& f);

/// The column of `f` named `name`, or `args.<name>`.
dstd::Optional<std::size_t> column_of(const dataframe::DataFrame& f,
                                      dstd::StringView name);

/// The table `t` reads over `frame`, keyed by `t.target` (a range IN: every
/// column but the range). An InvalidArgument error naming the row set when a
/// key column is missing, an uncorrelated SCALAR side is not one row and one
/// column, or `t` is joined().
dstd::Result<dstd::SharedPtr<const duql::LookupTable>> make_lookup_table(
    const duql::TLookup& t, dstd::SharedPtr<const dataframe::DataFrame> frame);

/// A table over `frame` keyed by `columns`.
dstd::SharedPtr<const duql::LookupTable> make_lookup_table(
    dstd::String name, dstd::SharedPtr<const dataframe::DataFrame> frame,
    dstd::Span<const std::size_t> columns);

/// Each row's matching rows: row r's are rows[offsets[r], offsets[r + 1]);
/// keyed[r] is 0 when a key part is null or missing.
struct Matches {
    dstd::Vector<std::int64_t> offsets;
    dstd::Vector<std::int64_t> rows;
    dstd::Vector<std::uint8_t> keyed;
};

/// The key of row `r` of the key columns `keys`, for messages.
dstd::String row_key(dstd::Span<const dataframe::Series* const> keys,
                     std::int64_t r);

/// The matches in `table` of each of the `n` rows of the key columns `keys`.
Matches match(const duql::LookupTable& table,
              dstd::Span<const dataframe::Series* const> keys, std::int64_t n);

/// The column the bound lookup `t` gives for `n` rows with key columns
/// `keys`: IN a Bool, ARROW the value (an InvalidArgument error, naming the row
/// set and the key, when matching rows differ), SCALAR its cell. Not for
/// `t.all`.
dstd::Result<dataframe::Series> lookup_column(
    const duql::TLookup& t, dstd::Span<const dataframe::Series* const> keys,
    std::int64_t n);

/// A joined `in` over `matched`, the marker its lookup join attached (null
/// where no side row matched): TRUE on a match (FALSE when `negated`), the
/// opposite without one, null when one of the first `subject` key columns
/// has no value.
dataframe::Series in_column(dstd::Span<const dataframe::Series* const> keys,
                            std::size_t subject,
                            const dataframe::Series& matched, bool negated);

/// A joined keyed scalar over `nest`, the side rows its nest join gathered:
/// the value of struct field `field` of the one row, the CORRELATED_VALUE of
/// the one-row `empty` (else null) for none. An InvalidArgument error naming
/// the sub-query `name` and the key for several rows.
dstd::Result<dataframe::Series> scalar_column(
    dstd::StringView name, dstd::Span<const dataframe::Series* const> keys,
    const dataframe::Series& nest, std::size_t field,
    const dataframe::DataFrame* empty);

/// Row `a` of `x` equals row `b` of `y` as duql values; null equals null.
bool same_cell(const dataframe::Series& x, std::int64_t a,
               const dataframe::Series& y, std::int64_t b);

}  // namespace dftracer::utils::dataframe::query

#endif  // DFTRACER_UTILS_DATAFRAME_QUERY_VECTORIZE_H
