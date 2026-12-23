// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/plan/view_resolver.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_scan.h>

#include <algorithm>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace::views::detail {

AggSchema make_agg_schema(const ViewPlan& plan) {
    AggSchema s;
    s.spec_field.assign(plan.agg.size(), -1);
    s.spec_argmax.assign(plan.agg.size(), -1);
    s.spec_set.assign(plan.agg.size(), -1);
    auto field_index = [&](dstd::StringView f) -> int {
        for (std::size_t i = 0; i < s.fields.size(); ++i)
            if (s.fields[i] == f) return static_cast<int>(i);
        s.fields.emplace_back(f);
        return static_cast<int>(s.fields.size() - 1);
    };
    for (std::size_t i = 0; i < plan.agg.size(); ++i) {
        const auto& spec = plan.agg[i];
        if (spec.op == AggOp::ArgMax) {
            s.spec_argmax[i] = static_cast<int>(s.argmax_count++);
            continue;
        }
        // SetUnion collects a field's distinct string values, not a numeric
        // stat, so it gets its own slot and no FieldStat field.
        if (spec.op == AggOp::SetUnion) {
            if (!spec.field.empty())
                s.spec_set[i] = static_cast<int>(s.set_count++);
            continue;
        }
        if (is_occupancy_op(spec.op)) s.want_occupancy = true;
        // Count() reduces over rows (group count), not a field; every other op
        // (including Count(field)) reads its field's stat.
        if (spec.field.empty()) continue;
        s.spec_field[i] = field_index(spec.field);
    }
    s.field_scaled.assign(s.fields.size(), false);
    for (std::size_t i = 0; i < s.fields.size(); ++i)
        s.field_scaled[i] = (s.fields[i] == "ts" || s.fields[i] == "dur" ||
                             s.fields[i] == "te");
    // A field named by a Pct or Hist op gets one shared DDSketch slot (all
    // quantiles and the histogram on that field read the same sketch).
    s.field_sketch.assign(s.fields.size(), -1);
    for (std::size_t i = 0; i < plan.agg.size(); ++i) {
        if (plan.agg[i].op != AggOp::Pct && plan.agg[i].op != AggOp::Hist)
            continue;
        const int fi = s.spec_field[i];
        if (fi >= 0 && s.field_sketch[fi] < 0)
            s.field_sketch[fi] = static_cast<int>(s.sketch_count++);
    }
    if (s.want_occupancy) s.occ_cell_us = plan.occ_cell_us;
    for (const auto& r : plan.numeric_arg_aggs)
        if (r.op == AggOp::Pct) {
            s.dyn_sketch = true;
            break;
        }
    return s;
}

const AggSchema& ensure_schema(const ViewPlan& plan) {
    plan.schema.update([&plan](const dstd::SharedPtr<const AggSchema>& held) {
        return held ? held
                    : dstd::SharedPtr<const AggSchema>(
                          dstd::make_shared<AggSchema>(make_agg_schema(plan)));
    });
    // The plan holds it, so it outlives this copy of the pointer.
    return *plan.schema.get();
}

namespace {

constexpr dstd::StringView FILE_PATH = "file.path";
constexpr dstd::StringView HOST_NAME = "host.name";
constexpr dstd::StringView RANK = "rank";

}  // namespace

dstd::Optional<dftracer::utils::trace::index::plan::GroupResolver::Column>
resolver_column(GroupKey::Kind kind) {
    switch (kind) {
        case GroupKey::Kind::FilePath:
        case GroupKey::Kind::FileName:
            return {{dstd::String(FILE_PATH), "files", "fhash", "path"}};
        case GroupKey::Kind::HostName:
            return {{dstd::String(HOST_NAME), "hosts", "hhash", "name"}};
        case GroupKey::Kind::Rank:
            return {{dstd::String(RANK), "ranks", "pid", "rank"}};
        default:
            return dstd::nullopt;
    }
}

dstd::SharedPtr<const dftracer::utils::trace::index::plan::GroupResolver>
ensure_resolver(const ViewPlan& plan) {
    // The fold slices of one scan ask at once; the first builds it and the
    // rest wait, so no slice's resolver is replaced under it.
    static std::mutex build_mu;
    const std::lock_guard<std::mutex> lock(build_mu);
    if (auto held = plan.resolver.get()) return held;
    dstd::Vector<dftracer::utils::trace::index::plan::GroupResolver::Column>
        columns;
    for (const auto& gk : plan.group_by)
        if (auto c = resolver_column(gk.kind)) columns.push_back(std::move(*c));
    if (columns.empty()) return nullptr;
    dstd::Vector<dftracer::utils::trace::index::plan::RowSetFile> files;
    for (const auto& f : plan.files) {
        dstd::Path index = f.index_path;
        if (index.empty())
            index = trace::internal::determine_index_path(f.file_path);
        files.push_back({f.file_path, std::move(index)});
    }
    auto built =
        dstd::make_shared<dftracer::utils::trace::index::plan::GroupResolver>(
            files, columns);
    plan.resolver.set(built);
    return built;
}

dstd::String resolve_group_value(
    const dftracer::utils::trace::index::plan::GroupResolver& r,
    const GroupKey& gk, dstd::StringView hash) {
    const GroupKey::Kind kind = gk.kind;
    auto text = [](dstd::StringView v) {
        return dstd::String(v.data(), v.size());
    };
    if (kind == GroupKey::Kind::FilePath) return text(r.value(FILE_PATH, hash));
    if (kind == GroupKey::Kind::FileName) {
        const dstd::String& p = r.value(FILE_PATH, hash);
        const std::size_t slash = p.find_last_of('/');
        return slash == dstd::String::npos
                   ? text(p)
                   : dstd::String(p.data() + slash + 1, p.size() - slash - 1);
    }
    if (kind == GroupKey::Kind::HostName) return text(r.value(HOST_NAME, hash));
    if (kind == GroupKey::Kind::Rank) return text(r.value(RANK, hash));
    return dstd::String(hash);
}

dstd::String apply_group_transform(const GroupKey& gk, dstd::String v) {
    switch (gk.transform) {
        case GroupKey::Transform::None:
            return v;
        case GroupKey::Transform::Dirname: {
            const auto slash = v.find_last_of('/');
            if (slash == dstd::String::npos) return dstd::String();
            return v.substr(0, slash);
        }
        case GroupKey::Transform::Basename: {
            const auto slash = v.find_last_of('/');
            return slash == dstd::String::npos ? v : v.substr(slash + 1);
        }
        case GroupKey::Transform::Lower: {
            ::dftracer::utils::common::detail::lower_ascii(v);
            return v;
        }
        case GroupKey::Transform::Bucket:
            for (const auto& b : gk.transform_args)
                if (v.find(b) != dstd::String::npos) return b;
            return dstd::String();
    }
    return v;
}

dstd::String group_col_name(const GroupKey& gk) {
    switch (gk.kind) {
        case GroupKey::Kind::Name:
            return "name";
        case GroupKey::Kind::Cat:
            return "cat";
        case GroupKey::Kind::Pid:
            return "pid";
        case GroupKey::Kind::Tid:
            return "tid";
        case GroupKey::Kind::Fhash:
            return "fhash";
        case GroupKey::Kind::Hhash:
            return "hhash";
        case GroupKey::Kind::IoCat:
            return "io_cat";
        case GroupKey::Kind::AccPat:
            return "acc_pat";
        case GroupKey::Kind::FilePath:
            return "file_path";
        case GroupKey::Kind::FileName:
            return "file_name";
        case GroupKey::Kind::HostName:
            return "host_name";
        case GroupKey::Kind::Rank:
            return "rank";
        case GroupKey::Kind::Arg: {
            // The raw key's column, named as a select names it.
            dstd::String name;
            common::append_column_key(name, gk.arg);
            return name;
        }
        case GroupKey::Kind::Field:
        case GroupKey::Kind::Expr:
            return gk.arg;
    }
    return {};
}

namespace {

// `<prefix>_<tail>`: the row the per-arg and the named-field forms share.
dstd::String prefixed(dstd::StringView prefix, dstd::StringView tail) {
    dstd::String out(prefix);
    out.push_back('_');
    out.append(tail);
    return out;
}

// The column name of `spec` in both forms: `tail` is the field for the
// named-field form and the group key for the per-arg form, and `named` picks
// the form. Count, Pct and the occupancy ops spell the forms differently; every
// other op is one shared prefix row.
dstd::String agg_col_name_of(const AggSpec& spec, dstd::StringView tail,
                             bool named) {
    switch (spec.op) {
        case AggOp::Count:
            return named ? dstd::String("count") : dstd::fmt<"count_{}">(tail);
        case AggOp::Sum:
            return prefixed("sum", tail);
        case AggOp::Min:
            return prefixed("min", tail);
        case AggOp::Max:
            return prefixed("max", tail);
        case AggOp::SumSq:
            return prefixed("sumsq", tail);
        case AggOp::Mean:
            return prefixed("mean", tail);
        case AggOp::Var:
            return prefixed("var", tail);
        case AggOp::Std:
            return prefixed("std", tail);
        case AggOp::Skew:
            return prefixed("skew", tail);
        case AggOp::Kurt:
            return prefixed("kurt", tail);
        case AggOp::Pct:
            // The named form is "pct_field"; Python sets a precise out_name.
            if (named) return prefixed("pct", tail);
            {
                dstd::String pfx =
                    spec.out_name.empty() ? "pct_" : spec.out_name;
                if (pfx.back() != '_') pfx += '_';
                return dstd::fmt<"{}{}">(pfx, tail);
            }
        case AggOp::Hist:
            return named ? prefixed("hist", tail) : dstd::String(tail);
        case AggOp::ArgMax:
            return named ? prefixed("argmax", tail) : dstd::String(tail);
        case AggOp::SetUnion:
            return named ? prefixed("set", tail) : dstd::String(tail);
        case AggOp::Busy:
            return named ? dstd::String("busy") : dstd::String(tail);
        case AggOp::Concurrency:
            return named ? dstd::String("concurrency") : dstd::String(tail);
        case AggOp::Utilization:
            return named ? dstd::String("utilization") : dstd::String(tail);
        case AggOp::Active:
            return named ? dstd::String("active") : dstd::String(tail);
    }
    return named ? dstd::String() : dstd::String(tail);
}

}  // namespace

// Column name for a per-arg reduction: `<op>_<arg>`, matching the named-field
// convention (sum_field). The legacy mean path keeps the bare arg name. Pct
// uses the spec's out_name prefix (e.g. "p90_" from the pNN shorthand) so the
// quantile is legible; otherwise it falls back to "pct_".
dstd::String dyn_col_name(const AggSpec& spec, dstd::StringView key) {
    return agg_col_name_of(spec, key, false);
}

dstd::String agg_col_name(const AggSpec& spec) {
    if (!spec.out_name.empty()) return spec.out_name;
    return agg_col_name_of(spec, spec.field, true);
}

void project_columns(dftracer::utils::dataframe::DataFrame& batch,
                     dstd::Span<const dstd::String> select) {
    if (select.empty()) return;
    const dstd::HashSet<dstd::String> keep(select.begin(), select.end());
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<dftracer::utils::dataframe::Series> columns;
    for (std::size_t i = 0; i < batch.names.size(); ++i) {
        if (keep.count(dstd::StringView(batch.names[i]))) {
            names.push_back(std::move(batch.names[i]));
            columns.push_back(std::move(batch.columns[i]));
        }
    }
    batch.names = std::move(names);
    batch.columns = std::move(columns);
}

dstd::Result<dataframe::DataFrame> sort_topk_window(dataframe::DataFrame batch,
                                                    const ViewPlan& plan,
                                                    dstd::String sort_name,
                                                    dstd::String topk_name) {
    if (!plan.sort_col.empty()) {
        auto sorted = batch.sort_by(std::move(sort_name), plan.sort_desc);
        if (!sorted) return sorted.error();
        batch = std::move(*sorted);
    }
    if (!plan.topk_col.empty()) {
        auto top =
            batch.topk(std::move(topk_name), plan.topk_k, plan.topk_largest);
        if (!top) return top.error();
        batch = std::move(*top);
    }
    if (plan.offset || plan.limit) {
        const std::int64_t off = static_cast<std::int64_t>(plan.offset);
        const std::int64_t len = plan.limit
                                     ? static_cast<std::int64_t>(plan.limit)
                                     : batch.num_rows();
        batch = batch.slice(off, len);
    }
    return batch;
}

dstd::Result<dataframe::DataFrame> apply_agg_post_ops(
    dataframe::DataFrame batch, const ViewPlan& plan) {
    auto done =
        sort_topk_window(std::move(batch), plan, dstd::String(plan.sort_col),
                         dstd::String(plan.topk_col));
    if (!done) return done.error();
    project_columns(*done, plan.select);
    return done;
}

}  // namespace dftracer::utils::trace::views::detail
