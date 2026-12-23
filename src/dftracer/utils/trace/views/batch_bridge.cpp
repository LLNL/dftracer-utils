// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/native_row_fold.h>

#include <utility>

namespace dftracer::utils::trace::views::detail {

namespace {

// The columns `spec.named` names over every column of `f`. A path no event
// holds a value at reads the lists there, rebuilt from their items, as the
// scan of a list path does. A `spec.scalar` path keeps the scan value, as a
// group pushed into the scan reads it.
void add_named_columns(dataframe::DataFrame& f, EventRows events,
                       const dftracer::utils::dstd::StringIntern& intern,
                       const ColumnSpec& spec) {
    dataframe::DataFrame named = build_row_frame(events, intern, spec.named,
                                                 spec.time_scale, spec.by_path);
    for (std::size_t i = 0; i < named.names.size(); ++i) {
        dataframe::Series& c = named.columns[i];
        if (c.null_count() == c.length()) {
            if (std::find(spec.scalar.begin(), spec.scalar.end(),
                          spec.named[i]) != spec.scalar.end())
                continue;
            const dstd::String token = list_token("a", spec.named[i]);
            dataframe::DataFrame lists = build_row_frame(
                events, intern, dstd::Span<const dstd::String>(&token, 1),
                spec.time_scale, spec.by_path);
            if (lists.columns[0].null_count() < c.length())
                c = std::move(lists.columns[0]);
        }
        const std::int64_t at = f.column_index(named.names[i].view());
        if (at >= 0) {
            f.columns[static_cast<std::size_t>(at)] = std::move(c);
            continue;
        }
        // A name no row holds stays absent, as a field the batch lacks.
        if (c.null_count() == c.length()) continue;
        f.names.push_back(std::move(named.names[i]));
        f.columns.push_back(std::move(c));
    }
}

dataframe::DataFrame base_frame(
    EventRows events, const dftracer::utils::dstd::StringIntern& intern,
    const ColumnSpec& spec) {
    dataframe::DataFrame f = build_row_frame(events, intern, spec.select,
                                             spec.time_scale, spec.by_path);
    if (spec.select.empty() && !spec.named.empty())
        add_named_columns(f, events, intern, spec);
    if (spec.json)
        for (std::size_t i = 0; i < f.names.size(); ++i) {
            const auto it = spec.json->find(f.names[i]);
            dataframe::Series& c = f.columns[i];
            if (it == spec.json->end() || c.is_json()) continue;
            c = it->second && c.type() == dataframe::TypeId::String
                    ? c.as_json()
                    : dataframe::to_json_series(c);
        }
    return f;
}

}  // namespace

dataframe::DataFrame events_to_frame(
    EventRows events, const dftracer::utils::dstd::StringIntern& intern,
    const ColumnSpec& spec) {
    dataframe::DataFrame f = base_frame(events, intern, spec);
    if (spec.emit_dyn)
        for (auto& [name, col] :
             build_dyn_numeric_columns(events, intern, spec.select)) {
            f.names.push_back(dstd::SharedString{std::move(name)});
            f.columns.push_back(std::move(col));
        }
    return f;
}

dataframe::Morsel events_to_morsel(
    EventRows events,
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern,
    const ColumnSpec& spec) {
    dataframe::DataFrame f = events_to_frame(events, *intern, spec);

    dataframe::Morsel m;
    m.rows = f.num_rows();
    m.columns = std::move(f.columns);
    dataframe::MorselDyn& d = m.dyn_state();
    d.name_ids.reserve(f.names.size());
    for (const auto& name : f.names)
        d.name_ids.push_back(intern->get_or_insert(name));
    d.intern = std::move(intern);
    return m;
}

}  // namespace dftracer::utils::trace::views::detail
