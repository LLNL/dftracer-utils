// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGGREGATE_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGGREGATE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/plan/view_resolver.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>

#include <cstdint>

// The query-derived aggregation schema (make_agg_schema/AggSchema) plus the
// group-key/column-name and name-resolution helpers shared by the engine
// aggregation path, the tier, and result post-processing.
namespace dftracer::utils::trace::views::detail {

// Unit separator between composite group-key parts (never appears in field
// values, so it round-trips a multi-column key as one map key).
inline constexpr char GROUP_SEP = '\x1f';

// Separator joining a SetUnion group's distinct values into one text-column
// cell; a control char so it does not collide with categorical values.
inline constexpr char SET_SEP = '\x1e';

// The per-field aggregation atom (shared with the aggregation tier). See
// dataframe/field_stat.h.
using dftracer::utils::dataframe::FieldStat;

// Query-derived fold schema: the distinct agg fields and how each AggSpec maps
// onto them. A pure function of the plan, built once per terminal (cached on
// ViewPlan) so the per-event fold touches each field once, not once per spec.
struct AggSchema {
    dstd::Vector<dstd::String> fields;  // distinct fields to accumulate
    dstd::Vector<int> spec_field;       // plan.agg[i] -> fields index, or -1
    dstd::Vector<int> spec_argmax;      // plan.agg[i] -> argmax slot, or -1
    std::size_t argmax_count = 0;
    dstd::Vector<bool> field_scaled;    // fields[i] is ts/dur/te (time_scale)
    // fields[i] -> DDSketch slot for percentile/histogram aggs, or -1.
    dstd::Vector<int> field_sketch;
    std::size_t sketch_count = 0;
    dstd::Vector<int> spec_set;     // plan.agg[i] -> SetUnion slot, or -1
    std::size_t set_count = 0;
    bool want_occupancy = false;    // any busy/concurrency/utilization spec
    std::uint64_t occ_cell_us = 0;  // optional exact-union tolerance; 0 = exact
    // A per-arg DDSketch is collected only when a numeric_arg_aggs reduction
    // needs quantiles (Pct); otherwise the dyn FieldStat alone serves the
    // reductions and no sketch is allocated.
    bool dyn_sketch = false;
};

// Build the fold schema; ensure_schema memoizes it on the plan. Call
// ensure_schema at a terminal's single-threaded entry, before the parallel
// fold, so worker reads of plan.schema never race the build.
AggSchema make_agg_schema(const ViewPlan& plan);
const AggSchema& ensure_schema(const ViewPlan& plan);

// The row set column a file, host or rank group key relabels its key with;
// nullopt for any other key.
dstd::Optional<dftracer::utils::trace::index::plan::GroupResolver::Column>
resolver_column(GroupKey::Kind kind);

// Lazily build (and cache on the plan) the resolver over the source's
// `files`, `hosts` and `ranks` row sets; null when the plan has no file,
// host or rank group key. Safe to call from fold slices at once; a caller
// keeps the pointer it gets, since the plan's own can be reset.
dstd::SharedPtr<const dftracer::utils::trace::index::plan::GroupResolver>
ensure_resolver(const ViewPlan& plan);

// Resolve one group value from its stored key to the name for `gk`
// (FilePath/FileName/HostName/Rank); returns `key` unchanged for other
// kinds.
dstd::String resolve_group_value(
    const dftracer::utils::trace::index::plan::GroupResolver& r,
    const GroupKey& gk, dstd::StringView key);

// Apply `gk`'s value transform to an already-resolved group value. Coarsens
// the grain, so both the scan and the tier must call it or the same query
// answers differently depending on which path served it.
dstd::String apply_group_transform(const GroupKey& gk, dstd::String v);

// Column names for group-key and aggregate output columns.
dstd::String group_col_name(const GroupKey& gk);
dstd::String agg_col_name(const AggSpec& spec);

// Column name for one per-arg reduction of the dyn (auto_numeric_metrics) path:
// "<op>_<arg>" (Pct uses the spec's out_name prefix). The legacy bare-mean
// column keeps the bare arg name and does not go through here.
dstd::String dyn_col_name(const AggSpec& spec, dstd::StringView key);

// Drop every column whose name is not in `select`, preserving result order. A
// no-op when `select` is empty or names a column that is not present. Apply
// only at the final collect() boundary, never to an intermediate that will be
// merged further.
void project_columns(dftracer::utils::dataframe::DataFrame& batch,
                     dstd::Span<const dstd::String> select);

// The plan's sort_by/topk/offset+limit/select, applied in that order. Apply
// once at the final result boundary, after all merges.
// `batch` sorted by `plan.sort_col` as `sort_name`, cut to the top rows of
// `plan.topk_col` as `topk_name`, then to the offset and limit of `plan`. A
// name is read only when its column in `plan` is set.
dstd::Result<dftracer::utils::dataframe::DataFrame> sort_topk_window(
    dftracer::utils::dataframe::DataFrame batch, const ViewPlan& plan,
    dstd::String sort_name, dstd::String topk_name);

dstd::Result<dftracer::utils::dataframe::DataFrame> apply_agg_post_ops(
    dftracer::utils::dataframe::DataFrame batch, const ViewPlan& plan);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGGREGATE_H
