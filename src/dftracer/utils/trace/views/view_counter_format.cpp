// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_counter_format.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_scan.h>

#include <cmath>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::trace::views::detail {

using json::append_json_escaped;

namespace {

void append_number(double v, dstd::String& out) {
    if (v == static_cast<double>(static_cast<std::int64_t>(v)) && v < 9.0e15 &&
        v > -9.0e15) {
        out += dstd::to_string(static_cast<std::int64_t>(v));
    } else {
        out += dstd::to_string(v);
    }
}

int col_index(dstd::Span<const dstd::String> cols, dstd::StringView name) {
    for (std::size_t i = 0; i < cols.size(); ++i)
        if (cols[i] == name) return static_cast<int>(i);
    return -1;
}

}  // namespace

dstd::String counter_line(dstd::Span<const dstd::String> group_cols,
                          dstd::Span<const dstd::Optional<dstd::String>> keys,
                          dstd::Span<const dstd::String> value_cols,
                          dstd::Span<const double> values,
                          dstd::StringView entity_col,
                          dstd::StringView lane_col) {
    const int i_bucket = col_index(group_cols, "time_bucket");
    const int i_name = col_index(group_cols, "name");
    const int i_cat = col_index(group_cols, "cat");
    const int i_pid = col_index(group_cols, entity_col);
    const int i_tid = col_index(group_cols, lane_col);

    auto key = [&](int i) -> dstd::String {
        return i >= 0 ? keys[i].value_or(dstd::String()) : dstd::String();
    };
    const dstd::String name = i_name >= 0 ? key(i_name) : key(i_cat);
    const dstd::String cat = key(i_cat);
    const dstd::String pid = key(i_pid);
    const dstd::String tid = key(i_tid);
    const dstd::String bucket = key(i_bucket);

    dstd::String s = "{\"name\":\"";
    append_json_escaped(s, name);
    s += "\",\"cat\":\"";
    append_json_escaped(s, cat);
    s += "\",\"pid\":";
    s += dstd::to_string(
        pid.empty() ? 0 : dftracer::utils::trace::index::entity_id(pid));
    s += ",\"tid\":";
    s += dstd::to_string(
        tid.empty() ? 0 : dftracer::utils::trace::index::entity_id(tid));
    s += ",\"ts\":";
    s += bucket.empty() ? "0" : bucket;
    s += ",\"ph\":";
    s += dstd::to_string(phase_to_int(RecordPhase::Counter));
    s += ",\"type\":";
    s += dstd::to_string(event_type_to_int(EventType::Psutil));
    s += ",\"args\":{";

    bool first = true;
    for (std::size_t j = 0; j < value_cols.size(); ++j) {
        if (!first) s += ",";
        first = false;
        s += "\"";
        append_json_escaped(s, value_cols[j]);
        s += "\":";
        append_number(values[j], s);
    }
    for (std::size_t k = 0; k < group_cols.size(); ++k) {
        const auto& c = group_cols[k];
        if (c == "time_bucket" || c == "name" || c == "cat" || c == "pid" ||
            c == "tid")
            continue;
        if (!first) s += ",";
        first = false;
        s += "\"";
        append_json_escaped(s, c);
        s += "\":";
        if (!keys[k]) {
            s += "null";
            continue;
        }
        s += "\"";
        append_json_escaped(s, *keys[k]);
        s += "\"";
    }
    s += "}}";
    return s;
}

namespace {

double col_cell_double(const dftracer::utils::dataframe::Series& c,
                       std::int64_t r) {
    using dftracer::utils::dataframe::TypeId;
    switch (c.type()) {
        case TypeId::Int64:
            return static_cast<double>(c.data<std::int64_t>()[r]);
        case TypeId::Uint64:
            return static_cast<double>(c.data<std::uint64_t>()[r]);
        case TypeId::Float64:
            return c.data<double>()[r];
        default:
            return 0.0;
    }
}

}  // namespace

dstd::Result<void> emit_counters_from_state(
    const dftracer::utils::dataframe::AggState& state, const ViewPlan& plan,
    ExportSink& sink) {
    auto finalized = finalize_engine_result(state, plan);
    if (!finalized) return finalized.error();
    dataframe::DataFrame f = std::move(*finalized);

    dstd::Vector<dstd::String> group_cols;
    if (plan.time_bucket_us > 0) group_cols.push_back("time_bucket");
    for (const auto& gk : plan.group_by)
        group_cols.push_back(group_col_name(gk));

    // Columns that are group keys, spec values, or occupancy metadata are not
    // dyn args; the rest of the frame is the per-arg dyn columns.
    dstd::HashSet<dstd::String> non_dyn(group_cols.begin(), group_cols.end());
    non_dyn.insert("busy_cell_us");
    dstd::Vector<dstd::String> spec_cols;
    if (plan.agg.empty()) {
        spec_cols.push_back("count");
        non_dyn.insert("count");
    } else {
        for (const auto& spec : plan.agg) {
            const dstd::String nm = agg_col_name(spec);
            non_dyn.insert(nm);
            if (spec.op == AggOp::ArgMax) continue;  // counter args are numeric
            spec_cols.push_back(nm);
        }
    }
    dstd::Vector<dstd::String> dyn_cols;
    for (const auto& nm : f.names)
        if (!non_dyn.count(dstd::StringView(nm))) dyn_cols.emplace_back(nm);

    const auto indices = [&](dstd::Span<const dstd::String> cols) {
        dstd::Vector<int> out(cols.size());
        for (std::size_t k = 0; k < cols.size(); ++k)
            out[k] = static_cast<int>(f.column_index(cols[k]));
        return out;
    };
    const dstd::Vector<int> gi = indices(group_cols);
    const dstd::Vector<int> si = indices(spec_cols);
    const dstd::Vector<int> di = indices(dyn_cols);

    // A path schema's entity and lane group columns play pid and tid; they
    // also stay args, since their values may be text the ids only hash.
    const auto& roles = plan_record_schema(plan).roles;
    const bool by_path = plan_by_path(plan);
    const dstd::String entity =
        by_path && !roles.entity.empty()
            ? dstd::String(roles.entity.data(), roles.entity.size())
            : dstd::String("pid");
    const dstd::String lane =
        by_path && !roles.lane.empty()
            ? dstd::String(roles.lane.data(), roles.lane.size())
            : dstd::String("tid");
    const std::int64_t nrows = f.num_rows();
    for (std::int64_t r = 0; r < nrows; ++r) {
        dstd::Vector<dstd::Optional<dstd::String>> keys(group_cols.size());
        for (std::size_t k = 0; k < group_cols.size(); ++k) {
            const dataframe::Series& c =
                f.columns[static_cast<std::size_t>(gi[k])];
            if (!c.is_null(r)) keys[k] = dstd::String(c.string_at(r));
        }
        dstd::Vector<dstd::String> value_cols;
        dstd::Vector<double> values;
        for (std::size_t k = 0; k < spec_cols.size(); ++k) {
            value_cols.push_back(spec_cols[k]);
            values.push_back(
                col_cell_double(f.columns[static_cast<std::size_t>(si[k])], r));
        }
        // Sparse per group: emit only the args this group actually saw,
        // matching emit_group_counter iterating a.dyn.
        for (std::size_t k = 0; k < dyn_cols.size(); ++k) {
            const dataframe::Series& c =
                f.columns[static_cast<std::size_t>(di[k])];
            if (c.is_null(r)) continue;
            const double v = col_cell_double(c, r);
            if (std::isnan(v)) continue;
            value_cols.push_back(dyn_cols[k]);
            values.push_back(v);
        }
        const dstd::String line =
            counter_line(group_cols, keys, value_cols, values, entity, lane);
        std::lock_guard<std::mutex> lk(SinkAccess::mutex(sink));
        sink.write(line);
        sink.write("\n");
    }
    return {};
}

}  // namespace dftracer::utils::trace::views::detail
