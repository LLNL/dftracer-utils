// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H

// Shared viz scan/query plumbing: event ts normalization, the duration
// threshold, viz-query (ViewDefinition) building from request params, and
// target-file selection. Internal to the server.

#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/syntax/parser.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <simdjson.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <variant>

namespace dftracer::utils::domains::server {

using trace::views::ViewDefinition;

// `value`. No-op when the key is absent. Returns whether it rewrote.
inline bool rewrite_uint_field(dstd::String& json, dstd::StringView key,
                               std::uint64_t value) {
    auto pos = json.find(key);
    if (pos == dstd::String::npos) return false;
    pos += key.size();
    while (pos < json.size() && dstd::is_ascii_space(json[pos])) ++pos;
    auto end_pos = pos;
    while (end_pos < json.size() &&
           (dstd::is_ascii_digit(json[end_pos]) || json[end_pos] == '-')) {
        ++end_pos;
    }
    if (end_pos == pos) return false;
    json.replace(pos, end_pos - pos, dstd::to_string(value));
    return true;
}

/// Normalize a Chrome Trace Event JSON string: subtract `offset` (native units)
/// from "ts" and scale ts/dur from the trace's native unit `metric` into
/// microseconds. Falls back to the original string on parse failure. For a US
/// trace this only subtracts the offset (scaling is identity).
inline dstd::String normalize_event_ts(dstd::String event_json,
                                       std::uint64_t offset,
                                       TraceIndex::TimeMetric metric) {
    thread_local dftracer::utils::json::RecordParser tl_parser;
    auto result = parse_string(tl_parser, event_json);
    if (result.error()) return event_json;

    auto root = result.value_unsafe();
    if (!root.is_object()) return event_json;

    auto ts_result = root["ts"];
    if (ts_result.error()) return event_json;

    std::uint64_t old_ts = 0;
    if (ts_result.is_uint64()) {
        old_ts = ts_result.get_uint64().value_unsafe();
    } else if (ts_result.is_int64()) {
        auto val = ts_result.get_int64().value_unsafe();
        old_ts = val >= 0 ? static_cast<std::uint64_t>(val) : 0;
    } else {
        return event_json;
    }

    using dftracer::utils::trace::scale_between;
    using TM = TraceIndex::TimeMetric;
    std::uint64_t new_ts =
        scale_between(metric, TM::Us, old_ts >= offset ? old_ts - offset : 0);

    dstd::Optional<std::uint64_t> new_dur;
    if (metric != TM::Us) {
        auto dur_result = root["dur"];
        if (!dur_result.error() && dur_result.is_uint64()) {
            new_dur = scale_between(metric, TM::Us,
                                    dur_result.get_uint64().value_unsafe());
        }
    }
    if (!rewrite_uint_field(event_json, "\"ts\":", new_ts)) return event_json;
    if (new_dur) rewrite_uint_field(event_json, "\"dur\":", *new_dur);
    return event_json;
}

/// Compute the minimum event duration threshold for a given summary level.
/// Level 1 = full detail, higher levels filter shorter events.
inline double duration_threshold(double begin, double end, unsigned level,
                                 unsigned viewport_width = 1920) {
    if (level <= 1) return 0.0;
    double range = end - begin;
    return range /
           (static_cast<double>(viewport_width) * static_cast<double>(level));
}

/// Parsed and normalized time window shared by the /viz handlers.
struct VizWindow {
    double begin;              ///< Absolute native time for the scan predicate.
    double end;                ///< Absolute native time for the scan predicate.
    double original_begin;     ///< Client-sent value (normalized us).
    double original_end;       ///< Client-sent value (normalized us).
    std::uint64_t global_min;  ///< 0 when normalization is off or unavailable.
    bool normalize;
};

/// Parse begin/end, validate the optional duql filter, then apply timestamp
/// normalization and native-unit conversion so begin/end are absolute native
/// timestamps for the scan. Returns a bad_request response when the query is
/// malformed. Callers keep their own required-parameter checks and any
/// per-handler extras (summary/lookback/min_dur/group_by).
// A bad request when `query` is not a duql filter; an endpoint takes no
// pipeline stage.
inline dstd::Optional<HttpResponse> refuse_duql(dstd::StringView query,
                                                dstd::StringView endpoint) {
    if (query.empty() || duql::try_parse(query)) return dstd::nullopt;
    if (auto tree = duql::syntax::parse(query); tree && tree->pipeline) {
        const auto& stages = tree->pipeline->stages;
        for (std::size_t i = 0; i < stages.size(); ++i) {
            if (i == 0 &&
                std::holds_alternative<duql::syntax::Where>(stages[i].node))
                continue;
            dstd::StringView word = query.substr(stages[i].span.offset);
            word = word.substr(0, word.find_first_of(" \t\r\n("));
            return HttpResponse::bad_request(
                dstd::fmt<"endpoint {} takes a filter; stages such as '{}' are "
                          "not supported here">(endpoint, word));
        }
    }
    return HttpResponse::bad_request(dstd::fmt<"Invalid duql: {}">(query));
}

/// @p v as a uint64: NaN and values below 0 give 0, values past the range
/// give the largest uint64.
inline std::uint64_t saturate_u64(double v) {
    if (!(v > 0)) return 0;
    if (v >= 18446744073709551616.0)
        return std::numeric_limits<std::uint64_t>::max();
    return static_cast<std::uint64_t>(v);
}

/// @p v as an int64, for a pid or a tid: NaN gives 0 and values past the
/// range give the nearest end.
inline std::int64_t saturate_i64(double v) {
    if (v != v) return 0;
    if (v >= 9223372036854775808.0)
        return std::numeric_limits<std::int64_t>::max();
    if (v < -9223372036854775808.0)
        return std::numeric_limits<std::int64_t>::min();
    return static_cast<std::int64_t>(v);
}

/// @p us microseconds in the trace's native unit, as TraceIndex::us_to_native
/// gives for a whole value, also for a negative or outsized one. A
/// microsecond trace keeps the value as it is.
inline double us_to_native_value(const TraceIndex& index, double us) {
    const double unit = static_cast<double>(
        dftracer::utils::trace::time_metric_ns_per_unit(index.time_metric()));
    if (unit == 1000) return us;
    const double whole = std::trunc(us);
    return unit <= 1000 ? whole * (1000 / unit)
                        : std::floor(whole / (unit / 1000));
}

inline dftracer::utils::dstd::Expected<VizWindow, HttpResponse>
parse_viz_window(const QueryParams& params, TraceIndex& index,
                 dstd::StringView endpoint) {
    double begin = params.get_double("begin", 0);
    double end = params.get_double("end", 0);
    auto query = params.get("duql");
    if (auto refused = refuse_duql(query, endpoint))
        return dftracer::utils::dstd::Unexpected(std::move(*refused));

    auto ts_norm_param = params.get("ts_normalize");
    bool normalize = ts_norm_param.empty() || ts_norm_param != "0";
    std::uint64_t global_min = 0;
    if (normalize) {
        global_min = index.global_min_timestamp_us();
        if (global_min == std::numeric_limits<std::uint64_t>::max())
            global_min = 0;
    }
    double original_begin = begin;
    double original_end = end;
    if (index.time_metric() != TraceIndex::TimeMetric::Us) {
        begin = us_to_native_value(index, begin);
        end = us_to_native_value(index, end);
    }
    if (normalize && global_min > 0) {
        begin += static_cast<double>(global_min);
        end += static_cast<double>(global_min);
    }
    // Checked after the unit change, which can scale a large bound past the
    // double range.
    if (!std::isfinite(begin) || !std::isfinite(end) ||
        !std::isfinite(end - begin) ||
        !std::isfinite(original_end - original_begin))
        return dftracer::utils::dstd::Unexpected(HttpResponse::bad_request(
            "begin and end must be finite numbers with a finite span"));
    return VizWindow{begin,        end,        original_begin,
                     original_end, global_min, normalize};
}

/// parse_viz_window for an endpoint that needs both `begin` and `end`.
inline dftracer::utils::dstd::Expected<VizWindow, HttpResponse>
require_viz_window(const QueryParams& params, TraceIndex& index,
                   dstd::StringView endpoint) {
    if (!params.has("begin") || !params.has("end"))
        return dftracer::utils::dstd::Unexpected(HttpResponse::bad_request(
            "Missing required parameters: begin, end"));
    return parse_viz_window(params, index, endpoint);
}

/// The key of a response in the viz result cache.
inline dstd::String viz_cache_key(const HttpRequest& req,
                                  const QueryParams& params) {
    return dstd::fmt<"{}?{}">(req.path, params.canonical_key());
}

/// `body` as the response. It is cached unless the request was cancelled, which
/// can leave it incomplete.
inline HttpResponse cached_ok(const HttpRequest& req, TraceIndex& index,
                              dstd::StringView key, dstd::String body) {
    if (!req.cancel_token.cancelled())
        index.viz_cache().put(dstd::String(key), body);
    return HttpResponse::ok(std::move(body));
}

/// A process and thread, as a hash key.
struct PidTid {
    std::int64_t pid;
    std::int64_t tid;
    bool operator==(const PidTid& o) const {
        return pid == o.pid && tid == o.tid;
    }
};

struct PidTidHash {
    std::uint64_t operator()(const PidTid& k) const noexcept {
        std::uint64_t h =
            dftracer::utils::dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
        h = (h ^ static_cast<std::uint64_t>(k.pid)) *
            dftracer::utils::dstd::hash::FNV1A_PRIME;
        h = (h ^ static_cast<std::uint64_t>(k.tid)) *
            dftracer::utils::dstd::hash::FNV1A_PRIME;
        return h;
    }
};

/// The `pid` and `tid` parameters: each is wanted only when it is present.
struct PidTidFilter {
    bool has_pid;
    bool has_tid;
    std::int64_t want_pid;
    std::int64_t want_tid;
};

inline PidTidFilter pid_tid_filter(const QueryParams& params) {
    const auto pid = params.get("pid");
    const auto tid = params.get("tid");
    const bool has_pid = !pid.empty();
    const bool has_tid = !tid.empty();
    return {has_pid, has_tid,
            has_pid ? std::strtoll(pid.data(), nullptr, 10) : 0,
            has_tid ? std::strtoll(tid.data(), nullptr, 10) : 0};
}

/// The `limit` parameter, with 0 for none; a negative value is none too.
inline int viz_limit(const QueryParams& params) {
    return std::max(0, params.get_int("limit", 0));
}

inline dstd::String extract_json_value(simdjson::dom::element val) {
    if (val.is_string()) {
        return dstd::String(val.get_string().value_unsafe());
    }
    if (val.is_int64()) {
        return dstd::to_string(val.get_int64().value_unsafe());
    }
    if (val.is_uint64()) {
        return dstd::to_string(val.get_uint64().value_unsafe());
    }
    return {};
}

inline void append_lane_clause(dstd::String& dsl, dstd::StringView field,
                               dstd::StringView val) {
    if (!dsl.empty()) dsl += " and ";
    const std::size_t digits = !val.empty() && val[0] == '-' ? 1 : 0;
    bool numeric =
        val.size() > digits &&
        std::all_of(val.begin() + static_cast<std::ptrdiff_t>(digits),
                    val.end(), dstd::is_ascii_digit);
    if (numeric) {
        dsl += dstd::fmt<"{} == {}">(field, val);
    } else {
        dsl += dstd::fmt<"{} == \"{}\"">(field, val);
    }
}

inline void apply_lanes(dstd::String& dsl, dstd::StringView lanes_str) {
    if (lanes_str.empty()) return;

    thread_local dftracer::utils::json::RecordParser tl_parser;
    auto result = tl_parser.parse(lanes_str.data(), lanes_str.size());
    if (result.error()) return;

    auto root = result.value_unsafe();

    if (root.is_array()) {
        auto arr = root.get_array().value_unsafe();
        for (auto item : arr) {
            if (!item.is_object()) continue;
            auto obj = item.get_object().value_unsafe();

            auto field_result = obj["field"];
            if (field_result.error()) field_result = obj["fields"];
            auto value_result = obj["value"];
            if (field_result.error() || value_result.error()) continue;

            if (!field_result.value_unsafe().is_string()) continue;
            const char* field =
                field_result.value_unsafe().get_c_str().value_unsafe();
            auto val = extract_json_value(value_result.value_unsafe());
            if (!val.empty()) append_lane_clause(dsl, field, val);
        }
    } else if (root.is_object()) {
        auto obj = root.get_object().value_unsafe();

        auto field_result = obj["field"];
        if (field_result.error()) field_result = obj["fields"];
        auto value_result = obj["value"];

        if (!field_result.error() && !value_result.error()) {
            if (field_result.value_unsafe().is_string()) {
                const char* field =
                    field_result.value_unsafe().get_c_str().value_unsafe();
                auto val = extract_json_value(value_result.value_unsafe());
                if (!val.empty()) append_lane_clause(dsl, field, val);
            }
        }
    }
}

inline void apply_filters(dstd::String& dsl, dstd::StringView filters_str,
                          const TraceFields& fields) {
    if (filters_str.empty()) return;

    thread_local dftracer::utils::json::RecordParser tl_parser;
    auto result = tl_parser.parse(filters_str.data(), filters_str.size());
    if (result.error()) return;

    auto root = result.value_unsafe();
    if (!root.is_array()) return;

    auto arr = root.get_array().value_unsafe();
    for (auto item : arr) {
        if (!item.is_object()) continue;
        auto obj = item.get_object().value_unsafe();

        auto field_result = obj["field"];
        auto op_result = obj["op"];
        auto value_result = obj["value"];
        if (field_result.error() || op_result.error() || value_result.error())
            continue;

        if (!field_result.value_unsafe().is_string() ||
            !op_result.value_unsafe().is_string())
            continue;

        const char* field =
            field_result.value_unsafe().get_c_str().value_unsafe();
        const char* op = op_result.value_unsafe().get_c_str().value_unsafe();

        dstd::String val = extract_json_value(value_result.value_unsafe());
        if (val.empty()) continue;

        dstd::String op_str(op);
        dstd::String field_str(field);
        // Time bounds arrive in microseconds; a path schema's time and
        // duration fields hold their own unit.
        double us = 1;
        if (field_str == "begin" || field_str == "end") {
            field_str = fields.time;
            us = fields.time_us;
        } else if (field_str == "duration") {
            field_str = fields.duration;
            us = fields.duration_us;
        }
        if (field_str.empty()) continue;
        if (us != 1 && !val.empty() &&
            (dstd::is_ascii_digit(val[0]) || val[0] == '-'))
            val = dstd::to_string(std::strtod(val.c_str(), nullptr) / us);

        dstd::String query_op;
        if (op_str == "=")
            query_op = "==";
        else if (op_str == ">=")
            query_op = ">=";
        else if (op_str == "<=")
            query_op = "<=";
        else if (op_str == ">")
            query_op = ">";
        else if (op_str == "<")
            query_op = "<";
        else
            continue;

        if (!dsl.empty()) dsl += " and ";
        bool numeric =
            !val.empty() && (dstd::is_ascii_digit(val[0]) || val[0] == '-');
        if (numeric || query_op != "==") {
            dsl += dstd::fmt<"{} {} {}">(field_str, query_op, val);
        } else {
            dsl += dstd::fmt<"{} {} \"{}\"">(field_str, query_op, val);
        }
    }
}

// --- GET /api/viz/events ---
// Build the query view (time range + lane/filter/pid/tid/cat predicates) for a
// viz request from the parsed parameters.
// A path schema's records carry their time in their own unit, so a caller
// windows them with View::time_range instead of the ts clause here.
inline ViewDefinition build_viz_view(const QueryParams& params, double begin,
                                     double end, double min_dur,
                                     const TraceFields& fields) {
    ViewDefinition view;
    view.name = "viz_query";
    view.description = "Visualization query";

    // Reserve once and append in place: numbers go through to_chars into a
    // stack buffer (no per-number heap allocation, unlike std::to_string), and
    // literals/string_views are appended directly (no temporary
    // concatenations).
    dstd::String dsl;
    dsl.reserve(128);
    char numbuf[20];  // max digits of a uint64_t
    auto append_u64 = [&](std::uint64_t v) {
        dsl.append(numbuf,
                   dstd::to_chars_u64(numbuf, numbuf + sizeof(numbuf), v));
    };
    auto conjoin = [&dsl]() {
        if (!dsl.empty()) dsl += " and ";
    };

    if (!fields.by_path) {
        dsl += "ts >= ";
        append_u64(saturate_u64(begin));
        dsl += " and ts <= ";
        append_u64(saturate_u64(end));
        if (min_dur > 0) {
            dsl += " and dur >= ";
            append_u64(saturate_u64(min_dur));
        }
    } else if (min_dur > 0 && !fields.duration.empty()) {
        dsl += fields.duration;
        dsl += " >= ";
        dsl += dstd::to_string(min_dur / fields.duration_us);
    }

    apply_lanes(dsl, params.get("lanes"));
    apply_filters(dsl, params.get("filters"), fields);

    if (auto pid = params.get("pid"); !pid.empty() && !fields.entity.empty())
        append_lane_clause(dsl, fields.entity.c_str(), dstd::String(pid));
    if (auto tid = params.get("tid"); !tid.empty() && !fields.lane.empty())
        append_lane_clause(dsl, fields.lane.c_str(), dstd::String(tid));

    auto cat = params.get("cat");
    if (!cat.empty()) {
        conjoin();
        dsl += "cat == \"";
        dsl += cat;
        dsl += '"';
    }

    // Raw duql from the front-end filter box, already validated by the caller.
    auto query = params.get("duql");
    if (!query.empty()) {
        conjoin();
        dsl += '(';
        dsl += query;
        dsl += ')';
    }

    if (!dsl.empty()) view.with_query(dstd::String(dsl));
    return view;
}

// Select the files to scan: the explicit ?file= or all indexed files, then drop
// files whose cached time bounds don't overlap [begin, end]. Pure/synchronous.
inline dstd::Vector<const TraceIndex::FileInfo*> select_viz_target_files(
    TraceIndex& index, const QueryParams& params, double begin, double end) {
    auto target_files = collect_candidate_files(index, params);

    // An explicit ?file= is a direct request for that file; never drop it on
    // cached time bounds (which can be wrong, e.g. multi-node clock skew).
    if (!params.get("file").empty()) return target_files;

    dstd::Vector<const TraceIndex::FileInfo*> filtered;
    filtered.reserve(target_files.size());
    for (auto* fi : target_files) {
        // An empty file has no time role to window on.
        if (fi->compressed_size == 0) continue;
        filtered.push_back(fi);
    }
    target_files = std::move(filtered);

    if (begin > 0 || end > 0) {
        dstd::Vector<const TraceIndex::FileInfo*> in_window;
        in_window.reserve(target_files.size());
        for (auto* fi : target_files) {
            if (fi->min_timestamp_us == 0 && fi->max_timestamp_us == 0) {
                in_window.push_back(fi);
                continue;
            }
            double fi_min = static_cast<double>(fi->min_timestamp_us);
            double fi_max = static_cast<double>(fi->max_timestamp_us);
            if (fi_max < begin || fi_min > end) continue;
            in_window.push_back(fi);
        }
        target_files = std::move(in_window);
    }
    return target_files;
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H
