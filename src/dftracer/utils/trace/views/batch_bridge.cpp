// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/native_row_fold.h>

#include <utility>

namespace dftracer::utils::trace::views::detail {

namespace {

// The members of each object `named` has a member_token for, when an event
// holds one of the objects at its root: those of the events' roots and those
// that `f` shows under args.
void add_object_members(dataframe::DataFrame& f, EventRows events,
                        const dftracer::utils::dstd::StringIntern& intern,
                        dstd::Span<const dstd::String> named,
                        double time_scale) {
    dstd::Set<dstd::StringView> objects;
    for (const dstd::String& token : named)
        if (const auto o = member_object(token); !o.empty()) objects.insert(o);
    if (objects.empty()) return;
    dstd::Set<std::uint32_t> field_ids;
    dstd::Set<std::uint32_t> empty_ids;
    for (const FoldEvent& ev : events) {
        for (const auto& [id, value] : ev.top_fields) field_ids.insert(id);
        for (const auto& s : ev.specials)
            if (s.side == FoldEvent::Side::Root) empty_ids.insert(s.key);
    }
    dstd::Set<dstd::String> fields;
    for (const std::uint32_t id : field_ids) fields.emplace(intern.resolve(id));
    dstd::Set<dstd::String> held = fields;
    for (const std::uint32_t id : empty_ids) held.emplace(intern.resolve(id));
    dstd::Set<dstd::String> reads;
    for (const dstd::StringView object : objects) {
        const dstd::String path = arg_key_of(object);
        if (!held.contains(path)) continue;
        const std::int64_t own = f.column_index(own_token(object));
        const bool is_list =
            own >= 0 && f.columns[static_cast<std::size_t>(own)].type() ==
                            dataframe::TypeId::List;
        const auto add = [&](dstd::StringView key) {
            if (!key.starts_with(path) ||
                !key.substr(path.size()).starts_with("."))
                return;
            const dstd::StringView member =
                key.substr(0, key.find('.', path.size() + 1));
            if (!(is_list && duql::is_position_of(member, path)))
                reads.insert(member_token(object, column_name_of(key)));
        };
        for (const dstd::String& key : fields) add(key);
        for (const auto& n : f.names) {
            const dstd::StringView arg = common::strip_args_prefix(n.view());
            if (arg != n) add(arg_key_of(arg));
        }
    }
    if (reads.empty()) return;
    const dstd::Vector<dstd::String> select(reads.begin(), reads.end());
    dataframe::DataFrame members =
        build_row_frame(events, intern, select, time_scale, false);
    for (std::size_t i = 0; i < select.size(); ++i) {
        f.names.push_back(std::move(members.names[i]));
        f.columns.push_back(std::move(members.columns[i]));
    }
}

// The columns `spec.named` names over every column of `f`. A path no event
// holds a value at reads the lists there, rebuilt from their items, as the
// scan of a list path does. A `spec.scalar` path keeps the scan value, as a
// group pushed into the scan reads it.
void add_named_columns(dataframe::DataFrame& f, EventRows events,
                       const dftracer::utils::dstd::StringIntern& intern,
                       const ColumnSpec& spec) {
    dstd::Vector<dstd::String> reads(spec.named.begin(), spec.named.end());
    std::erase_if(reads,
                  [](dstd::StringView n) { return !member_object(n).empty(); });
    // No name would read every column.
    dataframe::DataFrame named;
    if (!reads.empty())
        named = build_row_frame(events, intern, reads, spec.time_scale,
                                spec.by_path);
    for (std::size_t i = 0; i < named.names.size(); ++i) {
        dataframe::Series& c = named.columns[i];
        const dstd::StringView field = select_source_field(reads[i]);
        if (c.null_count() == c.length()) {
            if (std::find(spec.scalar.begin(), spec.scalar.end(), field) ==
                spec.scalar.end()) {
                const dstd::String token = list_token("a", field);
                dataframe::DataFrame lists = build_row_frame(
                    events, intern, dstd::Span<const dstd::String>(&token, 1),
                    spec.time_scale, spec.by_path);
                if (lists.columns[0].null_count() < c.length())
                    c = std::move(lists.columns[0]);
            }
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
    add_object_members(f, events, intern, spec.named, spec.time_scale);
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
