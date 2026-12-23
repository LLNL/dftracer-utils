// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_BATCH_BRIDGE_H
#define DFTRACER_UTILS_TRACE_VIEWS_BATCH_BRIDGE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>

#include <functional>
#include <utility>

namespace dftracer::utils::trace::index::plan {
class GroupResolver;
}  // namespace dftracer::utils::trace::index::plan

namespace dftracer::utils::trace::views::detail {

/// The value on a pipeline edge: a FoldBatch at the leaf (a zero-copy view over
/// the scan, valid for one step call only, hence held by reference), a Morsel
/// once materialized.
using Batch =
    dstd::Variant<std::reference_wrapper<const FoldBatch>, dataframe::Morsel>;

/// The columns a plan gives as JSON, by name: true when the column's text is
/// already JSON (a declared json field), false when its values convert (a
/// field of mixed types).
using JsonColumns = dstd::HashMap<dstd::String, bool>;

/// Which columns a scan batch materializes into. `select` holds build_row_frame
/// select tokens (empty = every column); `emit_dyn` adds the auto-numeric
/// per-arg columns.
struct ColumnSpec {
    dstd::Vector<dstd::String> select;
    double time_scale = 1.0;
    bool emit_dyn = false;
    /// Name columns by exact path (path-decoded records).
    bool by_path = false;
    /// Columns delivered as JSON, so every batch agrees with the schema.
    dstd::SharedPtr<const JsonColumns> json;
    /// With an empty `select`, select tokens of columns read whole by name
    /// after every column, so a named list or object comes as one column.
    dstd::Span<const dstd::String> named;
    /// Of `named`, the columns that read a list or object value as null.
    dstd::Span<const dstd::String> scalar;
};

/// Materialize `events` into columns: build_row_frame's order for
/// `spec.select`, then the auto-numeric dyn columns appended when
/// `spec.emit_dyn`.
dataframe::DataFrame events_to_frame(
    EventRows events, const dftracer::utils::dstd::StringIntern& intern,
    const ColumnSpec& spec);

/// The same columns as a morsel, each named in Morsel::name_ids. `intern` is
/// shared with the morsel, which keeps it alive.
dataframe::Morsel events_to_morsel(
    EventRows events,
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern,
    const ColumnSpec& spec);

/// The records of `batch` that `keep` accepts, in scan order. `keep` is called
/// once per event and may carry side effects (metadata harvesting); it is a
/// template parameter so the per-event test inlines into the scan loop.
template <class Keep>
dstd::Vector<FoldEvent> select_events(const FoldBatch& batch, Keep keep) {
    dstd::Vector<FoldEvent> kept;
    kept.reserve(batch.events.size());
    for (const FoldEvent& ev : batch.events)
        if (keep(ev)) kept.push_back(ev);
    return kept;
}

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_BATCH_BRIDGE_H
