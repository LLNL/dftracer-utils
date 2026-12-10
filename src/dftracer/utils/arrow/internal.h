// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARROW_INTERNAL_H
#define DFTRACER_UTILS_ARROW_INTERNAL_H

#include <dftracer/utils/arrow/batch.h>
#include <dftracer/utils/arrow/c_api.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::arrow::detail {

/// Fills `schema` and `array` from `col`, zero copy; the caller releases both.
/// An error, with neither filled, for a struct field name that holds a NUL
/// byte.
dstd::Result<void> to_arrow(const dataframe::Series& col, ArrowSchema* schema,
                            ArrowArray* array);

/// `col` with every CHUNKED nested or text column joined (a copy of its rows,
/// as an Arrow array has no chunks); `col` itself shared when it has none. The
/// schema and the array of a column must come from the same result of this
/// call: the type of a join can differ from the first chunk's, in a string_view
/// child for one.
dataframe::Series for_export(const dataframe::Series& col);

/// Whether two schemas describe the same Arrow type at every node: formats,
/// field names, children and dictionaries, and the metadata of each child (the
/// JSON extension). The metadata of the roots is not compared.
bool same_schema(const ArrowSchema& a, const ArrowSchema& b);

/// `col`, a result of @ref for_export, in the layout of `schema`, so that a
/// stream whose schema comes from its first batch exports every batch under it.
/// Only a layout difference is converted: a text column as views or as plain
/// text, at any depth, which copies its bytes. A struct field is matched by
/// name when `by_name`, else by position. An error when the converted column's
/// schema is still not `schema` (unless `by_name`, where the caller reconciles
/// the rest).
dstd::Result<dataframe::Series> conform_to_schema(const dataframe::Series& col,
                                                  const ArrowSchema& schema,
                                                  bool by_name);

/// Whether two FLAT columns export under one schema.
bool same_layout(const dataframe::Series& a, const dataframe::Series& b);

/// Fills `schema` with the Arrow type of `col`, without exporting a buffer.
/// Joins the chunked columns that @ref for_export joins, so a caller that also
/// exports `col` passes it the result of @ref for_export to join them once.
/// An error, with `schema` not filled, for a struct field name that holds a NUL
/// byte.
dstd::Result<void> column_schema(const dataframe::Series& col,
                                 ArrowSchema* schema);

/// An error when a struct field name in `col` holds a NUL byte, which an Arrow
/// schema cannot store.
dstd::Result<void> check_field_names(const dataframe::Series& col);

/// Fills `array` with the buffers of `col`, zero copy; the caller releases it.
void column_array(const dataframe::Series& col, ArrowArray* array);

/// `frame` as one struct column whose children share its buffers.
dataframe::Series struct_column(const dataframe::DataFrame& frame);

/// One exported array per chunk of `st`, and in `schema` one export of the
/// column's schema that all of them follow. The caller releases the schema and
/// every array.
dstd::Result<dstd::Vector<ArrowArray>> to_arrow_batches(
    const dataframe::Series& st, ArrowSchema* schema);

/// Wraps `array`, which it takes ownership of, as a Series; `keep` is co-owned
/// by every wrapped buffer and outlives the last of them. An invalid Series for
/// an Arrow type the engine cannot hold.
dataframe::Series import_series(const ArrowSchema* schema, ArrowArray* array,
                                dstd::SharedPtr<void> keep);

/// The schema metadata key that carries DataFrame::index_names, a JSON array
/// of column names.
inline constexpr const char INDEX_METADATA_KEY[] = "dftracer.utils.index";

/// Adds the row index of `frame` to the metadata of the struct `schema` that
/// exports it; nothing for a frame with no index.
void set_frame_metadata(const dataframe::DataFrame& frame, ArrowSchema* schema);

/// Sets the row index of `frame`, imported from the struct `schema`: its
/// INDEX_METADATA_KEY, else the `index_columns` of its pandas metadata (a
/// RangeIndex is none). A name that is no column, or is of a nested type, is
/// ignored.
void import_frame_metadata(const ArrowSchema* schema,
                           dataframe::DataFrame& frame);

/// Fills `schema` with the Arrow type of `frame` as a struct column, row index
/// included.
dstd::Result<void> frame_schema(const dataframe::DataFrame& frame,
                                ArrowSchema* schema);

/// The same for a struct `array`: one column per child.
dataframe::DataFrame import_frame(const ArrowSchema* schema, ArrowArray* array,
                                  dstd::SharedPtr<void> keep);

/// True when `schema` describes a struct array, the only shape a
/// `dataframe::DataFrame` has.
bool is_struct(const ArrowSchema* schema);

/// The engine type of the Arrow field `schema`; a type id of Unknown for a
/// nested type the plan cannot name without a batch.
dataframe::DataType field_type(const ArrowSchema* schema);

// Test hooks: they let a test observe the read-ahead of an IPC scan, or make
// one writer call fail where a real export can fail.
/// The largest total size of the files one IPC read-ahead held at once, since
/// the last reset.
std::uint64_t peak_ipc_in_flight_bytes_for_test();

/// Clears that peak.
void reset_ipc_in_flight_bytes_for_test();

/// Makes the next writer call fail before it writes the schema, without making
/// that writer fail for good.
void fail_next_ipc_write_for_test();

}  // namespace dftracer::utils::arrow::detail

#endif  // DFTRACER_UTILS_ARROW_INTERNAL_H
