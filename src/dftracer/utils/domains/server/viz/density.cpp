// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/density.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>

#include <cmath>
#include <cstdlib>
#include <numeric>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

static dstd::Result<duql::Query> parsed_query(dstd::StringView text) {
    auto parsed = duql::Query::from_string(text);
    if (!parsed)
        return common::make_error(duql::DuqlErrc::Parse,
                                  parsed.error().format());
    return std::move(*parsed);
}

dstd::String js_number_text(double v) {
    if (std::isnan(v)) return "NaN";
    if (std::isinf(v)) return v < 0 ? "-Infinity" : "Infinity";
    if (v == 0) return "0";
    // |v| is 0.<digits> times ten to the `point`.
    char buf[32];
    const dstd::StringView number(
        buf, dstd::to_chars_scientific(buf, buf + sizeof(buf), std::fabs(v)));
    const std::size_t mark = number.find('e');
    const bool plus = number[mark + 1] == '+';
    int point = 0;
    dstd::from_chars(number.substr(mark + 1 + (plus ? 1 : 0)), point);
    ++point;
    dstd::String digits;
    for (const char c : number.substr(0, mark))
        if (c != '.') digits.push_back(c);

    const int count = static_cast<int>(digits.size());
    dstd::String out = v < 0 ? "-" : "";
    if (point > 21 || point <= -6) {
        out.push_back(digits.front());
        if (count > 1) out.append(".").append(digits, 1);
        const int exponent = point - 1;
        out.append(exponent < 0 ? "e-" : "e+");
        out.append(dstd::to_string(std::abs(exponent)));
    } else if (point <= 0) {
        out.append("0.").append(static_cast<std::size_t>(-point), '0');
        out.append(digits);
    } else if (count <= point) {
        out.append(digits);
        out.append(static_cast<std::size_t>(point - count), '0');
    } else {
        out.append(digits, 0, static_cast<std::size_t>(point)).append(".");
        out.append(digits, static_cast<std::size_t>(point));
    }
    return out;
}

coro::CoroTask<dstd::Result<void>> apply_file_agg_windows(
    const HttpRequest& req, const QueryParams& params, TraceIndex& index,
    AggWindows& windows) {
    const dstd::StringView file = params.get("file");
    if (file.empty() || !(windows.fallback > 0)) co_return dstd::Result<void>{};
    // [[pid, us], ...] from the file's end records; a pid with two windows
    // in one file keeps none, as in the summary.
    const dstd::String key = dstd::fmt<"agg_windows?file={}">(file);
    dstd::String body;
    if (auto hit = index.viz_cache().get(key)) {
        body = std::move(*hit);
    } else {
        auto query = parsed_query("name == \"end\" and cat == \"dftracer\"");
        if (!query) co_return query.error();
        const auto files = collect_candidate_files(index, params);
        if (files.empty()) co_return dstd::Result<void>{};
        const View v =
            View::from_files(to_view_files(files))
                .filter(*query)
                .cancel_when([&req]() { return req.cancel_token.cancelled(); });
        auto ends = co_await collect_records(
            v, std::max<std::size_t>(1, index.max_concurrent()));
        if (!ends) co_return ends.error();
        dstd::Map<std::int64_t, double> found;
        dstd::Map<std::int64_t, bool> clash;
        simdjson::dom::parser parser;
        for (const auto& ev : *ends) {
            auto root = parser.parse(simdjson::padded_string(ev));
            if (root.error()) continue;
            auto ti = root.value_unsafe()["args"]["cfg"]["trace_interval_ms"];
            auto pp = root.value_unsafe()["pid"];
            if (ti.error() || pp.error()) continue;
            const double us = json_number(ti.value_unsafe()) * 1000.0;
            if (!(us > 0) || !std::isfinite(us)) continue;
            const auto pid = saturate_i64(json_number(pp.value_unsafe()));
            const auto [it, fresh] = found.try_emplace(pid, us);
            if (!fresh && !(it->second == us))
                clash.insert_or_assign(pid, true);
        }
        auto& b = scratch_json_builder();
        b.start_array();
        bool first = true;
        for (const auto& [pid, us] : found) {
            if (clash.count(pid) != 0) continue;
            if (!first) b.append_comma();
            first = false;
            b.start_array();
            b.append(pid);
            b.append_comma();
            b.append(us);
            b.end_array();
        }
        b.end_array();
        body = json_string(b);
        if (!req.cancel_token.cancelled()) index.viz_cache().put(key, body);
    }
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body));
    // A named array: the one value_unsafe() gives belongs to a temporary.
    simdjson::dom::array pairs;
    if (root.error() || root.value_unsafe().get_array().get(pairs))
        co_return dstd::Result<void>{};
    for (auto pair : pairs) {
        auto pid = pair.at(0);
        auto us = pair.at(1);
        if (pid.error() || us.error()) continue;
        const double native =
            us_to_native_value(index, json_number(us.value_unsafe()));
        if (native > 0 && std::isfinite(native))
            windows.by_pid.insert_or_assign(
                saturate_i64(json_number(pid.value_unsafe())), native);
    }
    co_return dstd::Result<void>{};
}

// A density block as it appears in the response: the map key/aggregate pair
// flattened with `ts` resolved from the column index. `name` borrows the
// aggregate's storage.
struct DensityBlock {
    dstd::StringView name;
    std::int64_t pid;
    std::int64_t tid;
    double ts;
    double dur;
    std::uint32_t count;
    double total;
    std::uint32_t depth;
    dstd::StringView group;  // group_by value; omitted from JSON when empty
    bool counter = false;    // ph=2 block: carries a mean counter value
    double value = 0;
};

template <typename BuilderType>
void tag_invoke(simdjson::serialize_tag, BuilderType& b,
                const DensityBlock& d) {
    b.start_object();
    if (!d.group.empty()) {
        b.append_key_value("group", d.group);
        b.append_comma();
    }
    append_members(b, "name", d.name, "pid", d.pid, "tid", d.tid, "ts", d.ts,
                   "dur", d.dur, "count", d.count, "total", d.total, "depth",
                   d.depth);
    if (d.counter) {
        b.append_comma();
        append_members(b, "counter", true, "value", d.value);
    }
    b.end_object();
}

// Serialize collected density blocks (+ optional individual events) into the
// /viz/density response body. Shared by the live-scan and summary paths.
static dstd::String serialize_density_body(
    dstd::Span<const dstd::String> big, const DensityMap& dens,
    double original_begin, double original_end, double threshold, int limit,
    bool truncated, bool ts_normalized, std::uint64_t display_global_min,
    double max_dur, TraceIndex::TimeMetric metric,
    const dstd::Vector<std::uint32_t>* big_depth = nullptr,
    const dstd::HashMap<dstd::String, dstd::String>* group_names = nullptr) {
    // Blocks are positioned/sized in native threshold units; scale the visible
    // time fields (block ts/dur, duration sums, max_dur) to microseconds.
    const double us = dftracer::utils::trace::time_metric_us_scale(metric);
    const double threshold_us = threshold * us;
    max_dur *= us;
    auto& b = scratch_json_builder();
    b.start_object();
    b.escape_and_append_with_quotes("events");
    b.append_colon();
    b.start_array();
    for (std::size_t i = 0; i < big.size(); ++i) {
        if (i > 0) b.append_comma();
        // Inject the server-computed depth as a sibling field (events end in
        // }).
        if (big_depth && i < big_depth->size() && !big[i].empty() &&
            big[i].back() == '}') {
            b.append_raw(dstd::StringView(big[i]).substr(0, big[i].size() - 1));
            b.append_raw(",\"depth\":");
            b.append(static_cast<std::uint64_t>((*big_depth)[i]));
            b.append_raw("}");
        } else {
            b.append_raw(big[i]);
        }
    }
    b.end_array();
    b.append_comma();
    dstd::Vector<DensityBlock> blocks;
    blocks.reserve(dens.size());
    for (const auto& [k, a] : dens) {
        DensityBlock blk{
            a.name, k.pid, k.tid,
            original_begin + static_cast<double>(k.col) * threshold_us,
            threshold_us, a.count,
            // Counter blocks are "busy" for the whole bucket (uniform width);
            // event blocks carry their summed duration.
            a.counter ? threshold_us : a.total * us, a.depth, k.group};
        if (a.counter) {
            blk.counter = true;
            blk.value =
                a.count ? a.value_sum / static_cast<double>(a.count) : 0;
        }
        blocks.push_back(blk);
    }
    b.append_key_value("density", blocks);
    b.append_comma();
    b.escape_and_append_with_quotes("metadata");
    b.append_colon();
    b.start_object();
    append_members(b, "begin", original_begin, "end", original_end, "count",
                   big.size(), "limit", limit, "density_count", dens.size(),
                   "truncated", truncated, "ts_normalized", ts_normalized,
                   "global_min_timestamp_us", display_global_min, "max_dur",
                   max_dur);
    if (group_names && !group_names->empty()) {
        b.append_comma();
        b.escape_and_append_with_quotes("group_names");
        b.append_colon();
        b.start_object();
        bool first = true;
        for (const auto& [hash, name] : *group_names) {
            if (!first) b.append_comma();
            first = false;
            b.escape_and_append_with_quotes(hash);
            b.append_colon();
            b.escape_and_append_with_quotes(name);
        }
        b.end_object();
    }
    b.end_object();
    b.end_object();
    return json_string(b);
}

// The summary is unfiltered, so any server-side predicate forces a live scan.
// pid/tid are exempt: they select whole lanes, which the summary can still do,
// except for a path schema, whose lane ids are not the values they name.
bool viz_summary_eligible(const QueryParams& params,
                          const TraceFields& fields) {
    return params.get("duql").empty() && params.get("cat").empty() &&
           params.get("lanes").empty() && params.get("filters").empty() &&
           params.get("file").empty() && params.get("group_by").empty() &&
           !(fields.by_path &&
             (!params.get("pid").empty() || !params.get("tid").empty()));
}

coro::CoroTask<dstd::Result<void>> append_app_spans(
    dstd::Vector<dstd::String>& out, TraceIndex& index, double begin,
    double end, const QueryParams& params, const TraceFields& fields) {
    if (!viz_summary_eligible(params, fields)) co_return dstd::Result<void>{};
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return ensured.error();
    const VizSummary* s = *ensured;
    if (!s) co_return dstd::Result<void>{};
    const auto [has_pid, has_tid, want_pid, want_tid] = pid_tid_filter(params);
    for (const auto& sp : s->app_spans) {
        if (has_pid && sp.pid != want_pid) continue;
        if (has_tid && sp.tid != want_tid) continue;
        if (static_cast<double>(sp.end) > begin &&
            static_cast<double>(sp.begin) < end)
            out.push_back(sp.json);
    }
    co_return dstd::Result<void>{};
}

// Re-aggregate one pyramid level's buckets over [begin_abs, end_abs] into
// pixel-column density blocks. `begin_abs`/`end_abs` are absolute, in the
// trace unit.
static dstd::String serve_density_from_summary(
    const VizSummary& s, const VizSummary::Level& level,
    const QueryParams& params, double begin_abs, double end_abs,
    double original_begin, double original_end, double threshold,
    bool ts_normalized, std::uint64_t display_global_min,
    TraceIndex::TimeMetric metric) {
    // normalize_event_ts subtracts a NATIVE-unit offset from the (native) event
    // ts, but display_global_min is in us; recover the native value so long
    // events aren't shifted off-screen on non-us traces (the us round-trip
    // loses at most sub-us, invisible on the timeline).
    const std::uint64_t native_global_min =
        dftracer::utils::trace::scale_between(TraceIndex::TimeMetric::Us,
                                              metric, display_global_min);
    const auto [has_pid, has_tid, want_pid, want_tid] = pid_tid_filter(params);

    std::int64_t b0 = s.bucket_of(begin_abs, level.bucket_us, level.nbuckets);
    std::int64_t b1 = s.bucket_of(end_abs, level.bucket_us, level.nbuckets);
    if (b0 < 0) b0 = 0;
    if (b1 < 0) b1 = static_cast<std::int64_t>(level.nbuckets) - 1;

    DensityMap dens;
    auto add_cell = [&](std::int64_t pid, std::int64_t tid, std::int64_t col,
                        std::uint32_t count, double total,
                        const VizSummary::Cell& cell) {
        if (count == 0 && total <= 0) return;
        auto& a = dens[DensityKey{pid, tid, col, {}}];
        a.count += count;
        a.total += total;
        if (static_cast<double>(cell.max_dur) > a.max_dur) {
            a.max_dur = static_cast<double>(cell.max_dur);
            if (cell.name_id < s.names.size()) a.name = s.names[cell.name_id];
        }
    };
    // The levels cover the traced run; long_events hold the records outside.
    const bool in_levels = end_abs > static_cast<double>(s.t_begin) &&
                           begin_abs < static_cast<double>(s.t_end);
    for (const auto& lane : level.lanes) {
        if (!in_levels) break;
        if (has_pid && lane.pid != want_pid) continue;
        if (has_tid && lane.tid != want_tid) continue;
        auto lo = std::lower_bound(lane.buckets.begin(), lane.buckets.end(),
                                   static_cast<std::uint32_t>(b0));
        for (auto it = lo;
             it != lane.buckets.end() && *it <= static_cast<std::uint32_t>(b1);
             ++it) {
            const auto& cell =
                lane.cells[static_cast<std::size_t>(it - lane.buckets.begin())];
            // A bucket never exceeds one column, so it falls in one column or
            // straddles two. Split it by overlap rather than dumping it whole
            // into the column holding its center, which would misplace a third
            // of the events once buckets and columns are of similar size.
            double bstart = static_cast<double>(s.t_begin) +
                            static_cast<double>(*it) * level.bucket_us;
            std::int64_t col =
                static_cast<std::int64_t>((bstart - begin_abs) / threshold);
            double edge = begin_abs + static_cast<double>(col + 1) * threshold;
            double head = edge - bstart;
            if (head >= level.bucket_us) {
                add_cell(lane.pid, lane.tid, col, cell.count,
                         static_cast<double>(cell.total), cell);
                continue;
            }
            double f = head / level.bucket_us;
            auto c0 = static_cast<std::uint32_t>(
                std::llround(static_cast<double>(cell.count) * f));
            if (c0 > cell.count) c0 = cell.count;
            double t0 = static_cast<double>(cell.total) * f;
            add_cell(lane.pid, lane.tid, col, c0, t0, cell);
            add_cell(lane.pid, lane.tid, col + 1, cell.count - c0,
                     static_cast<double>(cell.total) - t0, cell);
        }
    }

    // Long events at least one pixel wide are drawn as real spans; the rest
    // fold into density blocks, which is the split a live scan makes. The
    // widest win when there are more than a response can carry.
    dstd::Vector<const VizSummary::AppSpan*> wide;
    auto fold_span = [&](const VizSummary::AppSpan& sp) {
        auto dur = static_cast<double>(sp.end - sp.begin);
        std::int64_t col = static_cast<std::int64_t>(
            (static_cast<double>(sp.begin) - begin_abs) / threshold);
        auto& a = dens[DensityKey{sp.pid, sp.tid, col, {}}];
        a.count += 1;
        a.total += dur;
        if (dur > a.max_dur) {
            a.max_dur = dur;
            if (sp.name_id < s.names.size()) a.name = s.names[sp.name_id];
        }
    };
    for (const auto& sp : s.long_events) {
        if (has_pid && sp.pid != want_pid) continue;
        if (has_tid && sp.tid != want_tid) continue;
        // A record of no length at the window's start still lies in it.
        if (static_cast<double>(sp.begin) >= end_abs ||
            (static_cast<double>(sp.end) <= begin_abs &&
             static_cast<double>(sp.begin) < begin_abs))
            continue;
        if (static_cast<double>(sp.end - sp.begin) >= threshold)
            wide.push_back(&sp);
        else
            fold_span(sp);
    }
    keep_widest(wide, fold_span);

    dstd::Vector<dstd::String> spans;
    dstd::HashSet<std::int64_t> span_lanes;
    for (const auto& sp : s.app_spans) {
        if (has_pid && sp.pid != want_pid) continue;
        if (has_tid && sp.tid != want_tid) continue;
        if (static_cast<double>(sp.end) <= begin_abs ||
            static_cast<double>(sp.begin) >= end_abs)
            continue;
        span_lanes.insert((sp.pid << 20) ^ sp.tid);
        spans.push_back(
            ts_normalized && display_global_min > 0
                ? normalize_event_ts(sp.json, native_global_min, metric)
                : sp.json);
    }
    // App spans get an injected depth 0; long events after them do not, so the
    // client stacks overlapping wide events instead of piling them on one row.
    const std::size_t napp_spans = spans.size();
    spans.reserve(spans.size() + wide.size());
    for (const auto* sp : wide) {
        span_lanes.insert((sp->pid << 20) ^ sp->tid);
        spans.push_back(
            ts_normalized && display_global_min > 0
                ? normalize_event_ts(sp->json, native_global_min, metric)
                : sp->json);
    }
    // Folded child activity sits one row below its app span, matching the
    // containment nesting the live path computes.
    if (!span_lanes.empty())
        for (auto& [k, a] : dens)
            if (span_lanes.count((k.pid << 20) ^ k.tid)) a.depth = 1;

    // Re-bucket the summary's ph=2 series onto this window's density columns
    // and fold them into the same density map, so the unfiltered/summary path
    // renders counters as ordinary event blocks like the live path. The summary
    // carries each series' emitting pid/tid (0 = node-level).
    if (!s.counter_series.empty() && threshold > 0 && s.fine_bucket_us > 0) {
        const std::size_t ncols =
            static_cast<std::size_t>((end_abs - begin_abs) / threshold) + 1;
        for (const auto& cd : s.counter_series) {
            dstd::String series = dstd::fmt<"{}.{}">(cd.name, cd.key);
            for (std::size_t i = 0; i < cd.buckets.size(); ++i) {
                double ts_mid = static_cast<double>(s.t_begin) +
                                (static_cast<double>(cd.buckets[i]) + 0.5) *
                                    s.fine_bucket_us;
                long col = static_cast<long>((ts_mid - begin_abs) / threshold);
                if (col < 0 || col >= static_cast<long>(ncols)) continue;
                add_counter_bucket(dens, cd.pid, cd.tid, col, series, cd.sum[i],
                                   cd.cnt[i]);
            }
        }
    }

    dstd::Vector<std::uint32_t> span_depth(napp_spans, 0);
    // Stack counter series above their lane's spans (the summary path skips
    // assign_view_depths, so counters would otherwise pile on depth 0).
    assign_counter_depths(spans, span_depth, dens);
    return serialize_density_body(
        spans, dens, original_begin, original_end, threshold, 0, false,
        ts_normalized, display_global_min, static_cast<double>(s.max_dur),
        metric, &span_depth, nullptr);
}

// The row set column that names the keys a group column holds, for display.
struct RowSetField {
    dstd::StringView rowset;
    dstd::StringView key;
    dstd::StringView value;
};

// The row set whose keys the group column `col` holds, if any.
static dstd::Optional<RowSetField> row_set_of(dstd::StringView col) {
    static constexpr dstd::Pair<dstd::StringView, RowSetField> KEYS[] = {
        {"fhash", {"files", "fhash", "path"}},
        {"cwd", {"files", "fhash", "path"}},
        {"hhash", {"hosts", "hhash", "name"}},
        {"exec_hash", {"strings", "shash", "value"}},
        {"cmd_hash", {"strings", "shash", "value"}},
    };
    for (const auto& [field, rs] : KEYS)
        if (common::strip_args_prefix(col) == field) return rs;
    return dstd::nullopt;
}

// GET /api/viz/density: like /viz/events, but instead of dropping sub-pixel
// events it buckets them per (pid, tid, pixel-column) into density blocks so
// zoomed-out views still show where activity is. Returns full-size events (with
// args, for the detail panel) plus the aggregated density blocks.
coro::CoroTask<HttpResponse> handle_viz_density(const HttpRequest& req,
                                                const QueryParams& params,
                                                TraceIndex& index) {
    if (!params.has("begin") || !params.has("end")) {
        co_return HttpResponse::bad_request(
            "Missing required parameters: begin, end");
    }

    double begin = params.get_double("begin", 0);
    double end = params.get_double("end", 0);
    int summary = params.get_int("summary", 2);
    if (summary < 1) summary = 1;

    auto query = params.get("duql");
    if (auto refused = refuse_duql(query, req.path))
        co_return std::move(*refused);

    // Optional density grouping column. A well-formed name that matches no
    // event field is fine (all blocks land in the client's "(none)" group);
    // only malformed names are rejected.
    dstd::String group_col(params.get("group_by"));
    if (group_col.size() > 128)
        co_return HttpResponse::bad_request("group_by too long");
    for (char c : group_col) {
        if (!dstd::is_ascii_alnum(c) && c != '_' && c != '.' && c != '-' &&
            c != ',')
            co_return HttpResponse::bad_request("Invalid group_by column");
    }

    // Dictionary key columns auto-resolve for display: group values stay raw
    // keys, and a group_names map (key -> value) rides along in the metadata.
    // group_by may list several comma-separated columns; record the row set
    // column of each so the composite value's components resolve independently.
    dstd::Vector<dstd::Optional<RowSetField>> resolve_types;
    {
        const dstd::StringView cols = group_col;
        std::size_t start = 0;
        while (start <= cols.size()) {
            const auto comma = cols.find(',', start);
            resolve_types.push_back(
                row_set_of(cols.substr(start, comma - start)));
            if (comma == dstd::StringView::npos) break;
            start = comma + 1;
        }
    }
    bool any_resolve = false;
    for (const auto& rt : resolve_types)
        if (rt) any_resolve = true;

    auto win = parse_viz_window(params, index, req.path);
    if (!win) co_return std::move(win.error());
    const TraceFields fields(index.record_schema());
    begin = win->begin;
    end = win->end;
    double original_begin = win->original_begin;
    double original_end = win->original_end;
    std::uint64_t global_min = win->global_min;

    // Bucket width (== the ~1px cutoff), in the client's actual pixels.
    int width = params.get_int("width", DEFAULT_VIEWPORT_WIDTH);
    width = std::clamp(width, MIN_VIEWPORT_WIDTH, MAX_VIEWPORT_WIDTH);
    double threshold =
        duration_threshold(begin, end, static_cast<unsigned>(summary),
                           static_cast<unsigned>(width));

    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));

    // Unfiltered views come from the prebuilt summary pyramid (no event cap),
    // built lazily here; concurrent requests fall through to a live scan, as do
    // zooms finer than the pyramid's finest level.
    double cfg_agg_interval = 0;  // trace-declared aggregation window, us
    bool trace_has_agg = false;
    const VizSummary* agg_summary = nullptr;  // declared windows
    bool summary_read = false;
    if (threshold > 0 && viz_summary_eligible(params, fields)) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        const VizSummary* s = *ensured;
        summary_read = true;
        if (s && s->t_end > s->t_begin) {
            cfg_agg_interval = s->agg_interval_us;
            trace_has_agg = s->has_aggregated;
            agg_summary = s;
            // ph=3 aggregates are absent from the duration-built pyramid, so an
            // aggregated trace falls through to the (cheap) live scan.
            if (!s->has_aggregated) {
                if (const VizSummary::Level* level = s->level_for(threshold)) {
                    DFTRACER_UTILS_LOG_DEBUG(
                        "viz: density threshold {:.0f} us served from level "
                        "{:.0f} us",
                        threshold, level->bucket_us);
                    co_return HttpResponse::ok(serve_density_from_summary(
                        *s, *level, params, begin, end, original_begin,
                        original_end, threshold, global_min > 0,
                        index.native_to_us(index.global_min_timestamp_us()),
                        index.time_metric()));
                }
            }
        }
    }

    // A filtered or ?file= view still takes the windows the trace declares.
    if (!summary_read) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        if (const VizSummary* s = *ensured) {
            cfg_agg_interval = s->agg_interval_us;
            trace_has_agg = s->has_aggregated;
            agg_summary = s;
        }
    }

    // summary=1 means "no aggregation", but the viewport is still finite.
    // Fold sub-pixel events into density blocks instead of dropping them.
    if (threshold <= 0 && end > begin)
        threshold = (end - begin) / static_cast<double>(width);

    // Enclosing events are fetched by a separate pass (below) so a large
    // `lookback` can never starve the in-window scan's budget. lookback arrives
    // in us; convert to the trace's native unit so scan_begin (native) is right
    // - otherwise on non-us traces the scan-back is off by the unit scale and
    // long events that enclose the window are never read.
    double lookback = params.get_double("lookback", 0);
    if (!(lookback > 0)) lookback = 0;
    if (lookback > 0 && index.time_metric() != TraceIndex::TimeMetric::Us)
        lookback = us_to_native_value(index, lookback);

    // The client feeds back the longest event in the trace as `lookback`, so
    // honoring it literally rescans everything before the window. Anything that
    // wide is already in the summary's long-event list, so take enclosers from
    // there and scan back only far enough to catch the ones too short to list.
    // Only whole-run enclosers (>= half the span) are guaranteed complete in
    // the summary's long-event list (compact_long exempts them from its
    // per-bucket quota). Shorter enclosers the quota may have dropped, so the
    // live scan back must reach them instead of trusting the list. All three
    // uses below share this one threshold so there is no gap and no
    // double-serve.
    const VizSummary* enc_summary = nullptr;
    double enc_threshold_native = 0;
    if (lookback > 0 && viz_summary_eligible(params, fields)) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        const VizSummary* s = *ensured;
        if (s != nullptr && s->long_threshold_us > 0) {
            enc_summary = s;
            enc_threshold_native = s->long_threshold_us;
            lookback = std::min(lookback, enc_threshold_native);
        }
    }

    double scan_begin = begin - lookback;
    if (scan_begin < 0) scan_begin = 0;

    int limit = viz_limit(params);

    // Per-scan partial: sub-pixel events fold into `dens`, the rest are kept
    // raw in `big` (with their durations). `max_dur` tracks the longest event
    // seen (folded ones included).
    struct Acc {
        dstd::Vector<dstd::String> big;
        dstd::Vector<double> big_dur;  // parallel to `big`
        dstd::Vector<BigRec> pending;  // in-window events for `big_sample`
        bool folded_big = false;       // a whole event went to the blocks
        DensityMap dens;
        double max_dur = 0;
        AggPart agg;                   // ph=3 records only
    };
    auto merge_acc = [](Acc&& x, Acc&& y) {
        if (y.max_dur > x.max_dur) x.max_dur = y.max_dur;
        x.agg.merge_from(y.agg);
        for (auto& r : y.pending) x.pending.push_back(std::move(r));
        x.folded_big = x.folded_big || y.folded_big;
        for (auto& d : y.big_dur) x.big_dur.push_back(d);
        for (auto& s : y.big) x.big.emplace_back(std::move(s));
        for (auto& kv : y.dens) {
            auto it = x.dens.find(kv.first);
            if (it == x.dens.end())
                x.dens.emplace(kv.first, std::move(kv.second));
            else
                it->second.merge_from(kv.second);
        }
        return std::move(x);
    };
    const std::uint64_t scan_cap =
        limit > 0 ? static_cast<std::uint64_t>(limit) : 0;
    bool single_file = !params.get("file").empty();
    auto cancel_pred = [&req]() { return req.cancel_token.cancelled(); };
    // Build a window view over the target files. build_viz_view puts the ts
    // window into the per-event query; an explicit ?file= scans every chunk
    // (cached per-chunk bounds can be wrong under clock skew), so skip the
    // time_range chunk pruning then - the per-event filter still applies.
    auto make_window_view = [&](double lo, double hi) {
        ViewDefinition vd = build_viz_view(params, lo, hi, 0, fields);
        views::View v =
            views::View::from_files(
                to_view_files(select_viz_target_files(index, params, lo, hi)))
                .cancel_when(cancel_pred);
        if (fields.by_path) v = v.phase(views::Phase::Events);
        if (vd.query) v = v.filter(*vd.query);
        if (!single_file || fields.by_path) v = v.time_range(lo, hi);
        return v;
    };
    auto capped = [scan_cap](views::View v) {
        return scan_cap > 0 ? v.head(static_cast<std::int64_t>(scan_cap)) : v;
    };

    // Number of density columns spanning [begin, end]; counter series share
    // this column grid.
    std::size_t ncols =
        threshold > 0 ? static_cast<std::size_t>((end - begin) / threshold) + 1
                      : 0;

    // Pass 1 (in-window): one scan over ph=1 and ph=2. ph=1 events fold
    // into density blocks (small) or stay raw (big); ph=2 events aggregate
    // into per-(name.arg) counter blocks on the same column grid, so counters
    // land in the same density map and render as ordinary events. The two
    // phases split as fused partition branches so a single decode feeds both.
    auto events_query = parsed_query("ph == 1 or ph == \"X\"");
    if (!events_query) co_return HttpResponse::from_error(events_query.error());
    auto counters_query = parsed_query("ph == 2 or ph == \"C\"");
    if (!counters_query)
        co_return HttpResponse::from_error(counters_query.error());
    auto aggregates_query = parsed_query("ph == 3 or ph == \"A\"");
    if (!aggregates_query)
        co_return HttpResponse::from_error(aggregates_query.error());
    Acc ev_out, cs_out, ag_out;
    AggSampler agg_sample;
    // The longest in-window events stay whole, up to the response's cap; the
    // rest fold into blocks as the scan goes, so memory stays bounded.
    const std::size_t event_cap =
        limit > 0 ? static_cast<std::size_t>(limit) : MAX_DENSITY_EVENTS;
    BigSampler big_sample(event_cap);
    bool truncated = false;
    auto offer_big = [&big_sample, &group_col, threshold, begin](Acc& acc) {
        dstd::Vector<BigRec> dropped;
        big_sample.add_all(acc.pending, &dropped);
        if (!dropped.empty()) acc.folded_big = true;
        fold_dropped_events(dropped, threshold, begin, acc.dens, group_col);
    };
    auto fold_event = [&group_col, &big_sample, &offer_big, threshold, begin](
                          Acc& acc, json::Value& root, dstd::StringView raw) {
        double dur = 0;
        const DensityFold folded =
            fold_density(root, threshold, begin, acc.dens, &dur, group_col);
        if (folded == DensityFold::Broken) return;
        if (folded == DensityFold::Individual) {
            if (!big_sample.admits(dur)) {
                acc.folded_big = true;
                fold_individual(root, dur, threshold, begin, acc.dens,
                                group_col);
            } else {
                acc.pending.push_back(
                    BigRec{dstd::String(raw), dur,
                           dstd::hash::xxh3_64(raw.data(), raw.size())});
                if (acc.pending.size() >= AGG_FLUSH_SIZE) offer_big(acc);
            }
        }
        if (dur > acc.max_dur) acc.max_dur = dur;
    };
    // Every record of a path schema is a data event.
    auto pass1_path = [&](views::ViewSession& p1run) {
        auto ev_h = p1run.fold<Acc>(
            [&fields, &fold_event](Acc& acc, json::Value&,
                                   dstd::StringView raw) {
                fields.with_event(raw,
                                  [&](json::Value& root, dstd::StringView ev) {
                                      fold_event(acc, root, ev);
                                  });
            },
            merge_acc);
        return dstd::Function<void(const views::ExportStats&)>(
            [&, ev_h](const views::ExportStats& st) mutable {
                ev_out = std::move(ev_h.get());
                truncated = st.truncated;
            });
    };
    auto pass1 = [&](views::ViewSession& p1run) {
        auto ev_h = p1run.fold<Acc>(*events_query, fold_event, merge_acc);
        auto cs_h = p1run.fold<Acc>(
            *counters_query,
            [begin, threshold, ncols](Acc& acc, json::Value& jv,
                                      dstd::StringView) {
                fold_counter_density(jv, begin, threshold, ncols, acc.dens);
            },
            merge_acc);
        // ph=3 SELECTIVE-aggregation records: the individual events were
        // dropped at capture time, so keep each whole (all args intact for
        // selection) and give it a renderable span below once the aggregation
        // window is known.
        auto ag_h = p1run.fold<Acc>(
            *aggregates_query,
            // A ?file= view reads the whole file, so the window is kept here.
            [&agg_sample, begin, end](Acc& acc, json::Value& jv,
                                      dstd::StringView raw) {
                collect_aggregated(jv, raw, agg_sample, acc.agg, begin, end);
            },
            merge_acc);
        return dstd::Function<void(const views::ExportStats&)>(
            [&, ev_h, cs_h, ag_h](const views::ExportStats& st) mutable {
                ev_out = std::move(ev_h.get());
                cs_out = std::move(cs_h.get());
                ag_out = std::move(ag_h.get());
                truncated = st.truncated;
            });
    };
    dataframe::LazyFrame p1 =
        fields.by_path ? capped(make_window_view(begin, end)).branch(pass1_path)
                       : capped(make_window_view(begin, end)).branch(pass1);
    const auto pass1_done = co_await p1.collect();
    if (!pass1_done) co_return HttpResponse::from_error(pass1_done.error());

    offer_big(ev_out);
    {
        dstd::Vector<BigRec> kept = big_sample.take();
        std::sort(kept.begin(), kept.end(), BigOrder::before);
        ev_out.big.reserve(kept.size());
        ev_out.big_dur.reserve(kept.size());
        for (BigRec& r : kept) {
            ev_out.big.push_back(std::move(r.raw));
            ev_out.big_dur.push_back(r.dur);
        }
        if (ev_out.folded_big) truncated = true;
    }
    DensityMap dens = std::move(ev_out.dens);
    // Fold the counter blocks into the same density map (disjoint keys:
    // counters carry the series identity in the density key's group).
    for (auto& [k, a] : cs_out.dens) {
        auto it = dens.find(k);
        if (it == dens.end())
            dens.emplace(k, std::move(a));
        else
            it->second.merge_from(a);
    }
    dstd::Vector<dstd::String> big = std::move(ev_out.big);
    dstd::Vector<double> big_dur = std::move(ev_out.big_dur);
    // Longest event scanned (folded ones included); the client feeds it back as
    // `lookback` so deep zooms still catch long enclosing events.
    double max_dur = ev_out.max_dur;

    // Aggregation window, from the ts spacing of the in-window aggregates, with
    // the trace-declared cfg as cross-check and fallback.
    double agg_interval = 0;
    agg_sample.add_all(ag_out.agg.pending);
    dstd::Vector<AggRec> aggs = agg_sample.take();
    if (trace_has_agg || !aggs.empty()) {
        double cfg_native = cfg_agg_interval;
        if (cfg_agg_interval > 0 &&
            index.time_metric() != TraceIndex::TimeMetric::Us)
            cfg_native = us_to_native_value(index, cfg_agg_interval);
        agg_interval = choose_agg_interval(ag_out.agg.times, cfg_native);
        if (cfg_native > 0) {
            double diff = agg_interval > cfg_native ? agg_interval - cfg_native
                                                    : cfg_native - agg_interval;
            if (diff > 0.5 * cfg_native)
                DFTRACER_UTILS_LOG_WARN(
                    "viz: aggregated interval inferred {:.0f} differs from cfg "
                    "{:.0f}",
                    agg_interval, cfg_native);
        }
    }

    // A process that declares its own window draws over it.
    AggWindows windows = agg_windows_of(index, agg_summary, agg_interval);
    const auto laid =
        co_await apply_file_agg_windows(req, params, index, windows);
    if (!laid) co_return HttpResponse::from_error(laid.error());
    const double widest_window = windows.widest();

    // Two look-back reads before `begin`, fused into one scan over the union of
    // their windows; each branch keeps only its own window.
    // - An aggregate's ts is its window start, so one that opened before
    //   `begin` still covers the view but the in-window pass skips it: look
    //   back one aggregation window for these enclosing aggregates.
    // - Enclosers: events still open at `begin` (ts < begin <= ts + dur) set
    //   containment depth. Whole-run enclosers come from the summary below;
    //   excluding them here keeps them from being served twice.
    const double agg_lo = widest_window > 0 && begin > 0
                              ? std::max(0.0, begin - widest_window)
                              : begin;
    const bool want_agg = agg_lo < begin;
    const bool want_enc = scan_begin < begin;
    if (want_agg || want_enc) {
        const double enc_lo = want_enc ? scan_begin : begin;
        const double skip_from = enc_summary != nullptr
                                     ? enc_threshold_native
                                     : std::numeric_limits<double>::infinity();
        Acc agg_back, enc;
        // The look-back aggregates join the in-window ones in one sample.
        if (want_agg) agg_sample.add_all(aggs);
        bool back_truncated = false;
        auto back = [&](views::ViewSession& s) {
            dstd::Optional<views::Deferred<Acc>> agg_h, enc_h;
            if (want_agg)
                agg_h = s.fold<Acc>(
                    *aggregates_query,
                    // Only a window with an event in the view draws there;
                    // one starting at `begin` is the main pass's.
                    // agg_lo is clamped at 0, the window start is not.
                    [widest_window, begin, end, &windows, &agg_sample](
                        Acc& acc, json::Value& jv, dstd::StringView raw) {
                        const double open = begin - widest_window;
                        collect_aggregated(jv, raw, agg_sample, acc.agg,
                                           std::nextafter(open, begin),
                                           std::nextafter(begin, open),
                                           &windows, begin, end);
                    },
                    merge_acc);
            auto enclose = [begin, enc_lo, skip_from](Acc& acc,
                                                      json::Value& event,
                                                      dstd::StringView raw) {
                double ts = 0, dur = 0;
                if (!parse_ts_dur(event, ts, dur) || ts < enc_lo) return;
                if (dur > acc.max_dur) acc.max_dur = dur;
                if (ts < begin && ts + dur > begin && dur < skip_from) {
                    acc.big.emplace_back(raw);
                    acc.big_dur.push_back(dur);
                }
            };
            if (want_enc && fields.by_path)
                enc_h = s.fold<Acc>(
                    [&fields, enclose](Acc& acc, json::Value&,
                                       dstd::StringView raw) {
                        fields.with_event(
                            raw, [&](json::Value& event, dstd::StringView ev) {
                                enclose(acc, event, ev);
                            });
                    },
                    merge_acc);
            else if (want_enc)
                enc_h = s.fold<Acc>(
                    *events_query,
                    [enclose](Acc& acc, json::Value& jv, dstd::StringView raw) {
                        enclose(acc, jv, raw);
                    },
                    merge_acc);
            return dstd::Function<void(const views::ExportStats&)>(
                [&, agg_h, enc_h](const views::ExportStats& st) mutable {
                    if (agg_h) agg_back = std::move(agg_h->get());
                    if (enc_h) enc = std::move(enc_h->get());
                    back_truncated = st.truncated;
                });
        };
        views::View back_view =
            make_window_view(std::min(agg_lo, enc_lo), begin);
        dataframe::LazyFrame lb = capped(back_view).branch(back);
        const auto back_done = co_await lb.collect();
        if (!back_done) co_return HttpResponse::from_error(back_done.error());
        truncated = truncated || back_truncated;
        if (want_agg) {
            agg_sample.add_all(agg_back.agg.pending);
            aggs = agg_sample.take();
        }
        if (want_enc) {
            if (enc.max_dur > max_dur) max_dur = enc.max_dur;
            for (auto d : enc.big_dur) big_dur.push_back(d);
            for (auto& ev : enc.big) big.emplace_back(std::move(ev));
        }
    }
    // Enclosers wide enough to be listed in the summary, found without the
    // scan back toward the start of the trace that finding them live takes.
    if (enc_summary != nullptr) {
        const auto [has_pid, has_tid, want_pid, want_tid] =
            pid_tid_filter(params);
        for (const auto& sp : enc_summary->long_events) {
            auto dur = static_cast<double>(sp.end - sp.begin);
            // Shorter enclosers are caught by the live scan above; serving them
            // here too would double them (and the quota may have dropped some).
            if (dur < enc_threshold_native) continue;
            if (static_cast<double>(sp.begin) >= begin ||
                static_cast<double>(sp.end) <= begin)
                continue;
            if (has_pid && sp.pid != want_pid) continue;
            if (has_tid && sp.tid != want_tid) continue;
            if (dur > max_dur) max_dur = dur;
            big.push_back(sp.json);
            big_dur.push_back(dur);
        }
    }

    // Bound individual events by count. `threshold` is per-pixel time and is
    // blind to how many events share a pixel, so a narrow-but-dense window
    // (e.g. a whole trace compressed into a sliver by bad timestamps) would
    // otherwise return every event whole. Keep the longest - the slices wide
    // enough to see - and fold the rest into density blocks so none are lost.
    const std::size_t cap = event_cap;
    if (big.size() > cap) {
        dstd::Vector<std::uint32_t> idx(big.size());
        std::iota(idx.begin(), idx.end(), std::uint32_t{0});
        std::nth_element(idx.begin(), idx.begin() + static_cast<long>(cap),
                         idx.end(),
                         [&big_dur](std::uint32_t a, std::uint32_t b) {
                             return big_dur[a] > big_dur[b];
                         });
        dstd::Vector<std::uint32_t> overflow(
            idx.begin() + static_cast<long>(cap), idx.end());
        fold_overflow_events(big, big_dur, overflow, threshold, begin, dens,
                             group_col);
        idx.resize(cap);
        std::sort(idx.begin(), idx.end());
        dstd::Vector<dstd::String> kept;
        dstd::Vector<double> kept_dur;
        kept.reserve(cap);
        kept_dur.reserve(cap);
        for (std::uint32_t i : idx) {
            kept.emplace_back(std::move(big[i]));
            kept_dur.push_back(big_dur[i]);
        }
        big.swap(kept);
        big_dur.swap(kept_dur);
        truncated = true;
    }

    // Bound the block count too. A dense window occupies a block per pixel per
    // lane (threshold is per-pixel time, so many lanes x many columns), so
    // coarsen columns - merge pairs, doubling the effective bucket width -
    // until the map fits the budget. This is the trade the summary pyramid
    // makes, applied here for the live path; block ts/width use eff_threshold.
    constexpr std::size_t MAX_DENSITY_BLOCKS = 120000;
    double eff_threshold = threshold;
    // A huge finite span can double the width past the double range, also
    // once the response scales it to us.
    const double width_scale = std::max(
        1.0, dftracer::utils::trace::time_metric_us_scale(index.time_metric()));
    while (dens.size() > MAX_DENSITY_BLOCKS && eff_threshold > 0 &&
           std::isfinite(eff_threshold * 2 * width_scale)) {
        bool wider = false;
        DensityMap merged;
        merged.reserve(dens.size() / 2 + 1);
        for (auto& [k, a] : dens) {
            DensityKey nk{k.pid, k.tid, k.col >> 1, k.group};
            if (nk.col > 0 || nk.col < -1) wider = true;
            auto it = merged.find(nk);
            if (it == merged.end())
                merged.emplace(std::move(nk), std::move(a));
            else
                it->second.merge_from(a);
        }
        dens = std::move(merged);
        eff_threshold *= 2;
        truncated = true;
        // With every block in column 0 or -1, blocks that differ in group or
        // lane cannot merge further.
        if (!wider) break;
    }

    drop_unreferenced_hash_records(big);

    const auto app_spans =
        co_await append_app_spans(big, index, begin, end, params, fields);
    if (!app_spans) co_return HttpResponse::from_error(app_spans.error());

    // Aggregated (ph=3) records ride through as whole events so selection keeps
    // every arg (dur_sum, tag_min, ...); we only tag them and give them the
    // aggregation window as `dur` so they draw as a span. dur is left absent
    // when the window cannot be inferred (client falls back to args.dur_sum).
    // Held back from `big` here so they neither enter the greedy depth packer
    // An aggregate has no positions inside its window, but count + dur_sum let
    // us extrapolate uniformly-spaced synthetic events that position and nest
    // by containment like real events. This is the representation at EVERY zoom
    // - the view never re-skins between a merged block and individual events as
    // the user zooms. A per-request budget bounds the count: split it across
    // the aggregates; the scan already sampled them down to the budget so a
    // full-trace view never floods the response.
    if (agg_interval > 0 && !aggs.empty()) {
        std::sort(aggs.begin(), aggs.end(),
                  [](const AggRec& x, const AggRec& y) {
                      return x.ts != y.ts ? x.ts < y.ts : x.key < y.key;
                  });
        std::size_t per_agg_cap =
            std::min(static_cast<std::size_t>(std::max(1, width)),
                     std::max<std::size_t>(1, AGG_SAMPLE_SIZE / aggs.size()));
        for (const AggRec& r : aggs)
            extrapolate_aggregate(r, windows.of(r.pid), begin, end, per_agg_cap,
                                  big, big_dur);
        if (widest_window > max_dur) max_dur = widest_window;
    }

    // Resolve hash group values (fhash -> path, hhash -> host, ...) for the
    // groups actually present; unresolvable hashes fall back to the raw value
    // on the client.
    dstd::HashMap<dstd::String, dstd::String> group_names;
    if (any_resolve && !group_col.empty()) {
        // Split each composite group key into its per-column components and
        // collect the ones from hash columns; resolve each distinct hash once.
        dstd::HashMap<dstd::String, RowSetField> to_resolve;
        auto collect = [&](dstd::StringView composite) {
            std::size_t start = 0, idx = 0;
            while (start <= composite.size() && idx < resolve_types.size()) {
                auto sep = composite.find(GROUP_SEP, start);
                auto part =
                    composite.substr(start, sep == dstd::StringView::npos
                                                ? composite.size() - start
                                                : sep - start);
                if (resolve_types[idx] && !part.empty())
                    to_resolve.emplace(dstd::String(part), *resolve_types[idx]);
                ++idx;
                if (sep == dstd::StringView::npos) break;
                start = sep + 1;
            }
        };
        for (const auto& [k, a] : dens)
            if (!k.group.empty()) collect(k.group);
        for (const auto& e : big) {
            auto g = extract_group_from_line(e, group_col);
            if (!g.empty()) collect(g);
        }
        for (const auto& [hash, df] : to_resolve) {
            auto name = index.resolve(df.rowset, df.key, df.value, hash);
            if (!name.empty()) group_names.emplace(hash, std::move(name));
        }
    }

    // Stable per-event/-block depth (computed in absolute space, before ts
    // normalization rewrites the big strings; order is preserved in place).
    dstd::Vector<std::uint32_t> big_depth =
        assign_view_depths(big, dens, begin, eff_threshold);
    // Counters get their own rows above the lane's events (assign_view_depths
    // leaves every counter block on depth 0).
    assign_counter_depths(big, big_depth, dens);
    if (global_min > 0 || index.time_metric() != TraceIndex::TimeMetric::Us) {
        for (auto& e : big)
            e = normalize_event_ts(std::move(e), global_min,
                                   index.time_metric());
    }

    dstd::String body = serialize_density_body(
        big, dens, original_begin, original_end, eff_threshold, limit,
        truncated, global_min > 0,
        index.native_to_us(index.global_min_timestamp_us()), max_dur,
        index.time_metric(), &big_depth,
        group_names.empty() ? nullptr : &group_names);
    co_return cached_ok(req, index, cache_key, std::move(body));
}

}  // namespace dftracer::utils::domains::server
