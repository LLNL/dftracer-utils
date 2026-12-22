// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dataframe/containment.h>
#include <dftracer/utils/dataframe/flame_arena.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/containment_fold.h>

#include <algorithm>
#include <cstdint>
#include <tuple>
#include <utility>

namespace dftracer::utils::trace::views::detail {

using dataframe::Series;

namespace {

FieldRef classify(dftracer::utils::dstd::StringIntern& intern,
                  dstd::StringView f, bool& needs_args,
                  dstd::Vector<dstd::String>& nested,
                  const dftracer::utils::trace::index::Roles* roles) {
    // A role's slot name reads the role; an undeclared one reads the field.
    if (roles) {
        auto role = [&](dstd::StringView path, dstd::StringView slot) {
            return !path.empty() && (f == path || f == slot);
        };
        if (role(roles->entity, "pid")) return {FieldRef::Kind::Pid};
        if (role(roles->lane, "tid")) return {FieldRef::Kind::Tid};
        if (role(roles->time, "ts")) return {FieldRef::Kind::Ts};
        if (role(roles->duration, "dur")) return {FieldRef::Kind::Dur};
        if (role(roles->name, "name")) return {FieldRef::Kind::Name};
    } else {
        if (f == "pid") return {FieldRef::Kind::Pid};
        if (f == "tid") return {FieldRef::Kind::Tid};
        if (f == "ts") return {FieldRef::Kind::Ts};
        if (f == "dur") return {FieldRef::Kind::Dur};
        if (f == "name") return {FieldRef::Kind::Name};
        if (f == "cat") return {FieldRef::Kind::Cat};
    }
    // An escaped name may spell a top-level key, so it is captured too.
    if (is_nested_path(f) || f.find('\\') != dstd::StringView::npos)
        nested.emplace_back(f);
    else
        needs_args = true;
    // A capture is stored under the flattened key its column name spells.
    dstd::String flat;
    return {FieldRef::Kind::Captured,
            intern.get_or_insert(common::flat_key_view(f, flat))};
}

const FoldEvent::ArgValue* find_arg(const FoldEvent& ev, std::uint32_t id) {
    for (const auto& [k, v] : ev.args)
        if (k == id) return &v;
    for (const auto& [k, v] : ev.top_fields)
        if (k == id) return &v;
    return nullptr;
}

std::int64_t field_i64(const FoldEvent& ev, const FieldRef& f) {
    switch (f.kind) {
        case FieldRef::Kind::Pid:
            return static_cast<std::int64_t>(ev.pid);
        case FieldRef::Kind::Tid:
            return static_cast<std::int64_t>(ev.tid);
        case FieldRef::Kind::Ts:
            return static_cast<std::int64_t>(ev.ts);
        case FieldRef::Kind::Dur:
            return static_cast<std::int64_t>(ev.dur);
        case FieldRef::Kind::Name:
            return ev.name_id;
        case FieldRef::Kind::Cat:
            return ev.cat_id;
        case FieldRef::Kind::Captured: {
            const FoldEvent::ArgValue* v = find_arg(ev, f.key_id);
            if (!v) return 0;
            if (const double* d = std::get_if<double>(v))
                return static_cast<std::int64_t>(*d);
            if (const std::int64_t* i = std::get_if<std::int64_t>(v)) return *i;
            // Above int64 the bits stay distinct, which is all a key needs.
            if (const std::uint64_t* u = std::get_if<std::uint64_t>(v))
                return static_cast<std::int64_t>(*u);
            return static_cast<std::int64_t>(std::get<std::uint32_t>(*v));
        }
    }
    return 0;
}

std::uint32_t field_str_id(const FoldEvent& ev, const FieldRef& f) {
    if (f.kind == FieldRef::Kind::Name) return ev.name_id;
    if (f.kind == FieldRef::Kind::Cat) return ev.cat_id;
    if (f.kind == FieldRef::Kind::Captured) {
        const FoldEvent::ArgValue* v = find_arg(ev, f.key_id);
        if (v)
            if (const std::uint32_t* s = std::get_if<std::uint32_t>(v))
                return *s;
    }
    return 0xFFFFFFFFu;
}

// The interned combined group value for this event ("<v0> / <v1> / ..."), or
// 0xFFFFFFFF when the spec has no group. A string-valued field contributes its
// resolved value; any other field its integer value.
std::uint32_t group_id_of(const FoldEvent& ev, const ContainmentSpec& spec,
                          dftracer::utils::dstd::StringIntern& intern) {
    if (spec.group_fields.empty()) return 0xFFFFFFFFu;
    dstd::String key;
    dstd::fmt_append_join<" / ">(
        key, spec.group_fields, [&](dstd::String& o, const FieldRef& f) {
            const std::uint32_t sid = field_str_id(ev, f);
            if (sid != 0xFFFFFFFFu)
                o.append(intern.resolve(sid));
            else
                o.append(dstd::to_string(field_i64(ev, f)));
        });
    return intern.get_or_insert(key);
}

// The start and the end of the row at an index.
struct RowStart {
    dstd::Span<const ContainmentRow> rows;
    auto operator()(std::int64_t i) const {
        return rows[static_cast<std::size_t>(i)].start;
    }
};

struct RowEnd {
    dstd::Span<const ContainmentRow> rows;
    auto operator()(std::int64_t i) const {
        const ContainmentRow& r = rows[static_cast<std::size_t>(i)];
        return r.start + r.dur;
    }
};

}  // namespace

dstd::Vector<dstd::Vector<std::int64_t>> sorted_lanes(
    dstd::Span<const ContainmentRow> rows) {
    const RowStart start{rows};
    const RowEnd end{rows};
    dstd::HashMap<std::uint64_t, dstd::Vector<std::int64_t>> lane_map;
    const std::int64_t n = static_cast<std::int64_t>(rows.size());
    for (std::int64_t i = 0; i < n; ++i)
        lane_map[rows[static_cast<std::size_t>(i)].lane].push_back(i);
    dstd::Vector<dstd::Vector<std::int64_t>> lanes;
    lanes.reserve(lane_map.size());
    for (auto& entry : lane_map) {
        lanes.push_back(std::move(entry.second));
    }
    dataframe::parallel_for(
        static_cast<std::int64_t>(lanes.size()), 1,
        [&](std::int64_t lb, std::int64_t le) {
            for (std::int64_t li = lb; li < le; ++li)
                dstd::stable_sort(lanes[static_cast<std::size_t>(li)].begin(),
                                  lanes[static_cast<std::size_t>(li)].end(),
                                  [&](std::int64_t a, std::int64_t c) {
                                      if (start(a) != start(c))
                                          return start(a) < start(c);
                                      return end(a) > end(c);
                                  });
        });
    return lanes;
}

ContainmentSpec make_containment_spec(
    dftracer::utils::dstd::StringIntern& intern,
    dstd::Span<const dstd::String> partition, dstd::StringView start_field,
    dstd::StringView dur_field, dstd::StringView name_field,
    dstd::Span<const dstd::String> group,
    const dftracer::utils::trace::index::RecordSchema* path_schema,
    double time_scale) {
    ContainmentSpec s;
    const trace::index::Roles* roles =
        path_schema ? &path_schema->roles : nullptr;
    for (const dstd::String& f : partition)
        s.lane_fields.push_back(
            classify(intern, f, s.needs_args, s.nested_captures, roles));
    for (const dstd::String& f : group)
        s.group_fields.push_back(
            classify(intern, f, s.needs_args, s.nested_captures, roles));
    s.start_ref =
        classify(intern, start_field, s.needs_args, s.nested_captures, roles);
    s.dur_ref =
        classify(intern, dur_field, s.needs_args, s.nested_captures, roles);
    s.name_ref =
        classify(intern, name_field, s.needs_args, s.nested_captures, roles);
    // The ts and dur slots hold microseconds; write them in the role units.
    s.out = {time_scale, time_scale, false};
    if (roles) {
        if (s.start_ref.kind == FieldRef::Kind::Ts)
            s.out.ts /= trace::index::micros_per(roles->time_unit);
        if (s.dur_ref.kind == FieldRef::Kind::Dur)
            s.out.dur /= trace::index::micros_per(roles->duration_unit);
        s.out.floating = roles->time_unit != trace::index::TimeUnit::Us ||
                         roles->duration_unit != trace::index::TimeUnit::Us;
    }
    return s;
}

bool containment_row(const FoldEvent& ev, const ContainmentSpec& spec,
                     dftracer::utils::dstd::StringIntern& intern,
                     ContainmentRow& out) {
    if (ev.phase == RecordPhase::Metadata || ev.phase == RecordPhase::Unknown)
        return false;
    if (spec.dur_ref.kind == FieldRef::Kind::Dur && !ev.has_dur) return false;
    std::uint64_t lane = dftracer::utils::dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
    for (const FieldRef& f : spec.lane_fields)
        lane = dftracer::utils::dstd::hash::splitmix64(
            lane ^ static_cast<std::uint64_t>(field_i64(ev, f)));
    out = ContainmentRow{lane,
                         static_cast<std::int64_t>(ev.pid),
                         static_cast<std::int64_t>(ev.tid),
                         field_i64(ev, spec.start_ref),
                         field_i64(ev, spec.dur_ref),
                         field_str_id(ev, spec.name_ref),
                         group_id_of(ev, spec, intern)};
    return true;
}

ContainmentFold::ContainmentFold(
    dftracer::utils::dstd::StringIntern& intern,
    dstd::Vector<dstd::String> partition, dstd::String start_field,
    dstd::String dur_field, dstd::String name_field, double time_scale,
    dstd::Vector<dstd::String> group,
    const dftracer::utils::trace::index::RecordSchema* path_schema)
    : intern_(&intern),
      spec_(make_containment_spec(intern, partition, start_field, dur_field,
                                  name_field, group, path_schema, time_scale)) {
}

dstd::UniquePtr<Fold> ContainmentFold::slice() const {
    auto s = dstd::make_unique<ContainmentFold>(*this);
    s->rows_.clear();
    return s;
}

dstd::Result<void> ContainmentFold::step(const FoldBatch& batch) {
    ContainmentRow r;
    for (const FoldEvent& ev : batch.events)
        if (containment_row(ev, spec_, *intern_, r)) rows_.push_back(r);
    return {};
}

dstd::Result<void> ContainmentFold::merge(Fold& other) {
    auto& o = static_cast<ContainmentFold&>(other);
    rows_.insert(rows_.end(), std::make_move_iterator(o.rows_.begin()),
                 std::make_move_iterator(o.rows_.end()));
    o.rows_.clear();
    return {};
}

dataframe::DataFrame build_call_tree(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    const std::int64_t n = static_cast<std::int64_t>(rows.size());
    const std::int64_t nlanes = static_cast<std::int64_t>(lanes.size());
    const RowStart start{rows};
    const RowEnd end{rows};

    // Rows arrive in worker order; emit them lane by lane in start order so
    // the rows, and the parent row numbers, do not depend on the workers.
    dstd::Vector<std::size_t> lane_order(lanes.size());
    for (std::size_t i = 0; i < lanes.size(); ++i) lane_order[i] = i;
    std::sort(lane_order.begin(), lane_order.end(),
              [&](std::size_t a, std::size_t b) {
                  const ContainmentRow& x =
                      rows[static_cast<std::size_t>(lanes[a].front())];
                  const ContainmentRow& y =
                      rows[static_cast<std::size_t>(lanes[b].front())];
                  return std::tie(x.pid, x.tid, x.lane) <
                         std::tie(y.pid, y.tid, y.lane);
              });
    dstd::Vector<std::int64_t> offset(lanes.size() + 1, 0);
    for (std::size_t p = 0; p < lanes.size(); ++p)
        offset[p + 1] =
            offset[p] + static_cast<std::int64_t>(lanes[lane_order[p]].size());

    dstd::Vector<std::int64_t> pid(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> tid(static_cast<std::size_t>(n));
    dstd::Vector<double> ts(static_cast<std::size_t>(n));
    dstd::Vector<double> dur(static_cast<std::size_t>(n));
    dstd::Vector<dstd::StringView> names(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> level(static_cast<std::size_t>(n), 0);
    dstd::Vector<std::int64_t> parent(static_cast<std::size_t>(n), -1);
    dataframe::parallel_for(nlanes, 1, [&](std::int64_t lb, std::int64_t le) {
        dstd::Vector<dstd::Pair<std::int64_t, std::int64_t>> stack;
        for (std::int64_t p = lb; p < le; ++p) {
            const dstd::Vector<std::int64_t>& lane =
                lanes[lane_order[static_cast<std::size_t>(p)]];
            const std::int64_t base = offset[static_cast<std::size_t>(p)];
            dataframe::containment_walk_rows(
                lane, start, end, std::int64_t(-1),
                [&](std::int64_t k, std::int64_t lv,
                    std::int64_t par) -> std::int64_t {
                    const auto o = static_cast<std::size_t>(base + k);
                    const ContainmentRow& r =
                        rows[static_cast<std::size_t>(lane[k])];
                    level[o] = lv;
                    parent[o] = par;
                    pid[o] = r.pid;
                    tid[o] = r.tid;
                    ts[o] = static_cast<double>(r.start) * time_out.ts;
                    dur[o] = static_cast<double>(r.dur) * time_out.dur;
                    if (r.name_id != 0xFFFFFFFFu)
                        names[o] = intern.resolve(r.name_id);
                    return base + k;
                },
                stack);
        }
    });

    dataframe::DataFrame out;
    for (const char* column :
         {"pid", "tid", "ts", "dur", "name", "level", "parent_id"})
        out.names.emplace_back(column);
    out.columns.push_back(Series::flat_i64(pid.data(), n));
    out.columns.push_back(Series::flat_i64(tid.data(), n));
    auto times = [&](dstd::Span<const double> v) {
        if (time_out.floating) return Series::flat_f64(v.data(), n);
        dstd::Vector<std::int64_t> whole(v.size());
        for (std::size_t i = 0; i < v.size(); ++i)
            whole[i] = static_cast<std::int64_t>(v[i]);
        return Series::flat_i64(whole.data(), n);
    };
    out.columns.push_back(times(ts));
    out.columns.push_back(times(dur));
    out.columns.push_back(
        Series::strings(dstd::Span<const dstd::StringView>(names)));
    out.columns.push_back(Series::flat_i64(level.data(), n));
    out.columns.push_back(Series::flat_i64(parent.data(), n));
    return out;
}

static dstd::Vector<dataframe::FlameNode> fold_flame_arena(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    const std::int64_t nlanes = static_cast<std::int64_t>(lanes.size());
    const RowStart start{rows};
    const RowEnd end{rows};
    auto name_of = [&](std::uint32_t id) -> dstd::StringView {
        return id == 0xFFFFFFFFu ? dstd::StringView{} : intern.resolve(id);
    };

    dstd::Vector<dstd::Vector<dataframe::FlameNode>> arenas(
        static_cast<std::size_t>(nlanes));
    dataframe::parallel_for(nlanes, 1, [&](std::int64_t lb, std::int64_t le) {
        dstd::Vector<dstd::Pair<std::int64_t, std::uint32_t>> stack;
        for (std::int64_t li = lb; li < le; ++li) {
            const dstd::Vector<std::int64_t>& lane =
                lanes[static_cast<std::size_t>(li)];
            dstd::Vector<dataframe::FlameNode>& arena =
                arenas[static_cast<std::size_t>(li)];
            arena.emplace_back();
            arena[0].name = "all";
            dataframe::containment_walk_rows(
                lane, start, end, static_cast<std::uint32_t>(0),
                [&](std::int64_t k, std::int64_t, std::uint32_t par) {
                    const ContainmentRow& r =
                        rows[static_cast<std::size_t>(lane[k])];
                    return dataframe::fold_flame_node(
                        arena, name_of(r.name_id),
                        static_cast<double>(r.dur) * time_out.dur, par);
                },
                stack);
        }
    });

    dstd::Vector<dataframe::FlameNode> merged;
    merged.emplace_back();
    merged[0].name = "all";
    // A group key (any field(s), e.g. pid/cat/hostname) roots each lane under a
    // synthetic node named by the lane's group value - it is lane-constant, so
    // it is read from the lane's first row. With no group key every lane folds
    // together by name path under the single "all" root.
    dstd::HashMap<std::uint32_t, std::uint32_t> group_of;
    for (std::size_t li = 0; li < arenas.size(); ++li) {
        dstd::Vector<dataframe::FlameNode>& a = arenas[li];
        if (a.empty() || lanes[li].empty()) continue;
        const std::uint32_t gid =
            rows[static_cast<std::size_t>(lanes[li][0])].group_id;
        std::uint32_t target = 0;
        if (gid != 0xFFFFFFFFu) {
            auto it = group_of.find(gid);
            if (it == group_of.end()) {
                target = static_cast<std::uint32_t>(merged.size());
                merged.emplace_back();
                merged[target].name.assign(intern.resolve(gid));
                merged[0].children.push_back(target);
                merged[0].kids.emplace(merged[target].name, target);
                group_of.emplace(gid, target);
            } else {
                target = it->second;
            }
        }
        dataframe::merge_flame_arena(merged, target, a, 0);
    }
    // Roll up each synthetic group node's stats from its children (self stays
    // 0: a group node holds no events of its own), so every consumer sees a
    // consistent arena whether or not a group key was set.
    for (std::uint32_t g : merged[0].children) {
        if (merged[g].total != 0 || merged[g].children.empty()) continue;
        for (std::uint32_t c : merged[g].children) {
            merged[g].total += merged[c].total;
            merged[g].count += merged[c].count;
        }
    }
    return merged;
}

// Root rollup (sum top-level totals) + emit the node frame.
static dataframe::DataFrame flame_arena_to_frame(
    dstd::Vector<dataframe::FlameNode> merged) {
    if (merged.empty()) {
        merged.emplace_back();
        merged[0].name = "all";
    }
    for (std::uint32_t c : merged[0].children) {
        merged[0].total += merged[c].total;
        merged[0].count += merged[c].count;
    }

    const std::int64_t nn = static_cast<std::int64_t>(merged.size());
    dstd::Vector<std::int64_t> node_id(static_cast<std::size_t>(nn));
    dstd::Vector<std::int64_t> par(static_cast<std::size_t>(nn), -1);
    dstd::Vector<std::int64_t> level(static_cast<std::size_t>(nn), 0);
    dstd::Vector<std::int64_t> count(static_cast<std::size_t>(nn));
    dstd::Vector<double> total(static_cast<std::size_t>(nn));
    dstd::Vector<double> self(static_cast<std::size_t>(nn));
    dstd::Vector<dstd::String> names(static_cast<std::size_t>(nn));
    for (std::int64_t i = 0; i < nn; ++i) {
        const dataframe::FlameNode& nd = merged[static_cast<std::size_t>(i)];
        node_id[static_cast<std::size_t>(i)] = i;
        names[static_cast<std::size_t>(i)] = nd.name;
        total[static_cast<std::size_t>(i)] = nd.total;
        self[static_cast<std::size_t>(i)] = nd.self < 0 ? 0.0 : nd.self;
        count[static_cast<std::size_t>(i)] =
            static_cast<std::int64_t>(nd.count);
        for (std::uint32_t c : nd.children) {
            par[c] = i;
            level[c] = level[static_cast<std::size_t>(i)] + 1;
        }
    }
    dataframe::DataFrame out;
    for (const char* column :
         {"node_id", "parent", "name", "level", "total", "self", "count"})
        out.names.emplace_back(column);
    out.columns.push_back(Series::flat_i64(node_id.data(), nn));
    out.columns.push_back(Series::flat_i64(par.data(), nn));
    out.columns.push_back(Series::strings(names));
    out.columns.push_back(Series::flat_i64(level.data(), nn));
    out.columns.push_back(Series::flat_f64(total.data(), nn));
    out.columns.push_back(Series::flat_f64(self.data(), nn));
    out.columns.push_back(Series::flat_i64(count.data(), nn));
    return out;
}

dataframe::DataFrame build_flamegraph(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    return flame_arena_to_frame(
        fold_flame_arena(rows, lanes, intern, time_out));
}

dstd::String flamegraph_partial(
    dstd::Span<const ContainmentRow> rows,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    dstd::Vector<std::uint8_t> b = dataframe::serialize_flame_arena(
        fold_flame_arena(rows, sorted_lanes(rows), intern, time_out));
    return dstd::String(b.begin(), b.end());
}

dataframe::DataFrame merge_flamegraph_partials(
    dstd::Span<const dstd::StringView> partials) {
    dstd::Vector<dataframe::FlameNode> merged;
    merged.emplace_back();
    merged[0].name = "all";
    for (dstd::StringView p : partials) {
        dstd::Vector<dataframe::FlameNode> a =
            dataframe::deserialize_flame_arena(
                reinterpret_cast<const std::uint8_t*>(p.data()), p.size());
        if (!a.empty()) dataframe::merge_flame_arena(merged, 0, a, 0);
    }
    return flame_arena_to_frame(std::move(merged));
}

dstd::Pair<dataframe::DataFrame, dataframe::DataFrame> build_containment_both(
    dstd::Span<const ContainmentRow> rows,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    dstd::Vector<dstd::Vector<std::int64_t>> lanes = sorted_lanes(rows);
    return {build_call_tree(rows, lanes, intern, time_out),
            build_flamegraph(rows, lanes, intern, time_out)};
}

}  // namespace dftracer::utils::trace::views::detail
