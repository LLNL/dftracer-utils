// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_CURSORS_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_CURSORS_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/lazy/frame_op.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#if DFTRACER_UTILS_TEST_PROBES
#include <atomic>
#include <cstdint>
#endif

namespace dftracer::utils::dataframe::lazy_internal {

#if DFTRACER_UTILS_TEST_PROBES
/// Pages of active rows that interval joins wrote to disk and read back, and
/// the times one dropped the dead rows of its run. For tests.
inline std::atomic<std::uint64_t> g_interval_pages_written{0};
inline std::atomic<std::uint64_t> g_interval_pages_read{0};
inline std::atomic<std::uint64_t> g_interval_compactions{0};
/// The text columns of which a large window partition has rows on disk. For
/// tests.
inline std::atomic<std::uint64_t> g_window_disk_text_count{0};
#endif

/// The typed key arrays for a decoded run morsel.
std::size_t merge_key_bytes(dstd::Span<const Series> columns,
                            dstd::Span<const int> keys, std::int64_t rows);
/// Joins the actual segment rows and takes them in merge order under the cap.
dstd::Result<Series> merge_output_column(
    dstd::Span<const dstd::Vector<Series>> segments, std::size_t column,
    dstd::Span<const std::int64_t> order);

CursorResult make_sort_merge(dstd::UniquePtr<Cursor> in,
                             dstd::Vector<dstd::String> sch,
                             dstd::Vector<dstd::String> keys,
                             dstd::Vector<bool> descending,
                             std::uint64_t budget,
                             dstd::Vector<bool> nulls_last = {});

/// The typed columns of a cursor's input, as the plan below it types them. It
/// is called only when its group-by reads no row, so a plan that reads rows
/// does not pay for it.
using TypedInput = dstd::Function<dstd::Vector<Field>()>;

/// `typed` is empty or gives the typed columns of `sch`, by name. A group-by
/// that reads no row binds its keys and aggregates to them, so it gives what a
/// frame of no row gives; a column that has no type there leaves it unbound.
CursorResult make_group_by(dstd::UniquePtr<Cursor> in,
                           dstd::Vector<dstd::String> sch,
                           dstd::Vector<dstd::String> keys,
                           dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
                           dstd::Vector<AggDynSpec> dyn = {},
                           dstd::String dyn_prefix = {}, TypedInput typed = {});

/// How many collects of a plan that ends in a group by or a group by dynamic
/// entered the streaming path since the process started, whether or not the
/// stream then finished.
/// For tests: a plan out of memory as one whole frame raises it when it
/// streams instead.
std::uint64_t group_by_streams();

/// How many group bys wrote their states to disk since the process started.
/// For tests: a run under a hard cap raises it when it spills.
std::uint64_t group_by_spills();

CursorResult make_group_by_dynamic(dstd::UniquePtr<Cursor> in,
                                   dstd::Vector<dstd::String> sch,
                                   dstd::String time_col, std::int64_t every,
                                   std::int64_t period,
                                   dstd::Vector<GroupAgg> aggs,
                                   std::int64_t origin, bool origin_min,
                                   std::uint64_t budget, TypedInput typed = {});

CursorResult make_head_by(dstd::UniquePtr<Cursor> in,
                          dstd::Vector<std::int64_t> key_idx, std::int64_t n,
                          std::uint64_t budget);

CursorResult make_unique_rows(dstd::UniquePtr<Cursor> in,
                              dstd::Vector<dstd::String> sch,
                              dstd::Vector<std::int64_t> key_idx,
                              std::uint64_t budget);

CursorResult make_pivot(dstd::UniquePtr<Cursor> in, std::uint64_t budget,
                        dstd::Vector<dstd::String> sch, dstd::String index,
                        dstd::String on, dstd::String values, dstd::String agg,
                        dstd::Vector<Field> fields);

CursorResult make_compare_agg(dstd::UniquePtr<Cursor> in,
                              dstd::Vector<dstd::String> sch, LazyFrame other,
                              std::int64_t n_key, std::uint64_t budget);

dstd::Result<LazyFrame> compose_compare_agg(const LazyFrame& base,
                                            const LazyFrame& variant,
                                            dstd::Span<const Field> lhs,
                                            dstd::Span<const Field> rhs,
                                            std::size_t nk);

// `in_fields` types the input columns (empty or Unknown when the plan cannot
// say): a float sum over a whole partition depends on the order it adds in.
CursorResult make_window(dstd::UniquePtr<Cursor> in,
                         dstd::Span<const dstd::String> sch,
                         dstd::Span<const Field> in_fields,
                         dstd::StringView name, OpDesc op,
                         dstd::SharedPtr<const OwnedFrameOpArgs> args,
                         std::uint64_t budget);

// `plan` sorted by `by`, ascending with nulls last, its rows with equal keys in
// input order. LazyFrame::sort_by_multi sets no order for them.
LazyFrame sort_keeping_ties(const LazyFrame& plan,
                            dstd::Vector<dstd::String> by);

/// How many window partitions went to disk since the process started, because
/// their rows passed their share of the budget. For tests.
std::uint64_t window_spills();

// The streaming as-of join (`name` is ASOF_OP) or interval join (INTERVAL_OP)
// of `in` with the plan `other`, which already carries the plan's budget. Both
// sides are sorted by (by, time) with the spilling sort and merged, holding
// only the by-group window the merge needs. A null cursor, leaving `in`
// untouched, when a side's columns are only known once it runs, so the caller
// collects both sides instead.
CursorResult make_ordered_join(dstd::UniquePtr<Cursor>& in,
                               dstd::Span<const dstd::String> sch,
                               dstd::StringView name,
                               const OwnedFrameOpArgs& args,
                               const LazyFrame& other, std::uint64_t budget);

// The plan steps of LazyFrame::asof and LazyFrame::interval: checks what the
// declared schemas settle, then appends the registry op that make_ordered_join
// streams.
dstd::Result<LazyFrame> compose_asof(const LazyFrame& left, LazyFrame other,
                                     dstd::StringView on,
                                     dstd::Span<const dstd::String> by,
                                     AsofDirection direction,
                                     dstd::Optional<double> tolerance);

dstd::Result<LazyFrame> compose_interval(const LazyFrame& left, LazyFrame other,
                                         dstd::StringView point,
                                         dstd::StringView lo,
                                         dstd::StringView hi,
                                         dstd::Span<const dstd::String> by,
                                         bool outer);

CursorResult make_native_transform(dstd::UniquePtr<Cursor> in,
                                   dstd::Span<const dstd::String> sch,
                                   const OwnedFrameOpArgs& args,
                                   dstd::Span<const dstd::String> out_names,
                                   dstd::Span<const DataType> out_types,
                                   std::uint64_t budget);

// The streaming form of the column op `args` (COLUMN_OP): a running or
// positional op (cumsum, cum_prod, cummax, cummin, ffill, diff, shift) over one
// integer or, for ffill, diff and shift, numeric column, run one morsel at a
// time with the rows the next morsel needs carried over, so the result equals
// the op over the whole column. A null cursor, leaving `in` untouched, when the
// op, the column or its type is not covered; the caller then runs the op over
// the whole input.
CursorResult make_column_scan(dstd::UniquePtr<Cursor>& in,
                              dstd::Span<const dstd::String> sch,
                              dstd::Span<const Field> in_fields,
                              const OwnedFrameOpArgs& args);

// The streaming form of the frame op with_column (WITH_COLUMN_OP): each morsel
// gets the rows of the operand column that match it. A null cursor, leaving
// `in` untouched, when the input's columns are only known once it runs.
CursorResult make_series_column(dstd::UniquePtr<Cursor>& in,
                                dstd::Span<const dstd::String> sch,
                                dstd::Span<const Field> in_fields,
                                const OwnedFrameOpArgs& args);

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_CURSORS_H
