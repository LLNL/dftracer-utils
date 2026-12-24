// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// GET /api/viz/layers: whole-trace reference data - the operation-name ->
// category map (a property of the name, not the view, so fetched once) plus the
// FH file counts: total declared vs. those an I/O event actually touched.
coro::CoroTask<HttpResponse> handle_viz_layers(const HttpRequest& /*req*/,
                                               const QueryParams& /*p*/,
                                               TraceIndex& index) {
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return HttpResponse::from_error(ensured.error());
    const VizSummary* s = *ensured;
    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "layers");
    b.start_object();
    if (s) {
        append_each(b, s->name_cats, [&b](const auto& kv) {
            append_key(b, kv.first);
            b.escape_and_append_with_quotes(kv.second);
        });
    }
    b.end_object();
    b.append_comma();
    b.append_key_value("total_files",
                       static_cast<std::int64_t>(s ? s->total_files : 0));
    b.append_comma();
    b.append_key_value("io_files",
                       static_cast<std::int64_t>(s ? s->io_files : 0));
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

// GET /api/viz/columns: the complete set of groupable columns in the trace
// (top-level scalar fields + args keys), harvested during the summary scan.
coro::CoroTask<HttpResponse> handle_viz_columns(const HttpRequest& /*req*/,
                                                const QueryParams& /*params*/,
                                                TraceIndex& index) {
    // Schemaless discovery from the index (no scan): base axis fields, every
    // harvested scalar leaf (nested args as dotted paths), and resolved
    // columns, each with its type. Shares View::column_info() with the
    // C++/Python API instead of re-implementing a column union here.
    dstd::Vector<const TraceIndex::FileInfo*> all_files;
    all_files.reserve(index.files().size());
    for (const auto& f : index.files()) all_files.push_back(&f);
    views::View v = views::View::from_files(to_view_files(all_files));
    if (auto status = v.schema_status(); !status)
        co_return HttpResponse::bad_request(
            dstd::String(status.error().message()));
    // This endpoint offers groupable columns; the time and duration axis
    // fields, and dftracer's pid/tid lanes, are not group options, so drop
    // them from View::column_info(). A path schema's entity stays groupable.
    const TraceFields fields(index.record_schema());
    auto axis = [&fields](dstd::StringView name) {
        return name == fields.time || name == fields.duration ||
               (!fields.by_path &&
                (name == fields.entity || name == fields.lane));
    };
    auto info = v.column_info();
    if (!info)
        co_return HttpResponse::bad_request(
            dstd::String(info.error().message()));
    dstd::Vector<views::ColumnInfo> schema;
    for (auto& c : *info)
        if (!axis(c.name)) schema.push_back(std::move(c));

    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "columns");
    b.start_array();
    append_each(b, schema, [&b](const auto& c) {
        b.escape_and_append_with_quotes(c.name);
    });
    b.end_array();
    // types: {column -> "int64"/"float64"/"string"}, additive to columns.
    b.append_comma();
    append_key(b, "types");
    b.start_object();
    append_each(b, schema, [&b](const auto& c) {
        append_key(b, c.name);
        b.escape_and_append_with_quotes(c.type);
    });
    b.end_object();
    b.append_comma();
    b.append_key_value("ready", true);
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

// Data events that start before `begin` or after `end` (raw), such as records
// with a bad clock. Metadata records are not windowed, so each data phase is
// counted apart.
static coro::CoroTask<dstd::Result<std::uint64_t>> count_outside(
    const HttpRequest& req, TraceIndex& index, double begin, double end) {
    dstd::Vector<const TraceIndex::FileInfo*> files;
    files.reserve(index.files().size());
    for (const auto& f : index.files()) files.push_back(&f);
    const std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());
    constexpr double LOWEST = std::numeric_limits<double>::lowest();
    // Past the latest start the index holds, and below 2^64: the chunk
    // pruning casts the bound to uint64.
    constexpr double BELOW_2_64 = 18446744073709549568.0;
    const double latest = std::min(
        std::nextafter(
            std::max(static_cast<double>(index.global_max_timestamp_us()), end),
            std::numeric_limits<double>::infinity()),
        BELOW_2_64);
    const double after =
        std::nextafter(end, std::numeric_limits<double>::infinity());
    const dstd::Pair<double, double> ranges[] = {{LOWEST, begin},
                                                 {after, latest}};
    std::uint64_t total = 0;
    for (const Phase phase :
         {Phase::Events, Phase::Counters, Phase::Aggregated}) {
        for (const auto& range : ranges) {
            // No start precedes 0, and a window that ends at 0 turns chunk
            // pruning off.
            if (!(range.first < range.second) || range.second <= 0) continue;
            const View v = View::from_files(to_view_files(files))
                               .phase(phase)
                               .time_range(range.first, range.second)
                               .cancel_when([&req]() {
                                   return req.cancel_token.cancelled();
                               });
            // Named callbacks, not temporaries in the co_await: GCC 11-12
            // destroy such temporaries twice.
            dstd::Function<void(std::uint64_t&,
                                dstd::Span<const dstd::StringView>)>
                fold = [](std::uint64_t& n,
                          dstd::Span<const dstd::StringView> evs) {
                    n += evs.size();
                };
            dstd::Function<std::uint64_t(std::uint64_t&&, std::uint64_t&&)>
                combine =
                    [](std::uint64_t&& x, std::uint64_t&& y) { return x + y; };
            auto counted = co_await v.map_batches<std::uint64_t>(
                std::move(fold), std::move(combine), slots);
            if (!counted) co_return counted.error();
            total += counted->value;
        }
    }
    co_return total;
}

coro::CoroTask<HttpResponse> handle_viz_breaks(const HttpRequest& req,
                                               const QueryParams& params,
                                               TraceIndex& index) {
    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));
    auto ts_norm_param = params.get("ts_normalize");
    bool normalize = ts_norm_param.empty() || ts_norm_param != "0";
    std::uint64_t global_min = 0;
    if (normalize) {
        global_min = index.global_min_timestamp_us();
        if (global_min == std::numeric_limits<std::uint64_t>::max())
            global_min = 0;
    }
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return HttpResponse::from_error(ensured.error());
    const VizSummary* s = *ensured;

    // The run: from the first process start to the last process end.
    std::uint64_t run_begin = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t run_end = 0;
    if (s)
        for (const auto& sp : s->app_spans) {
            run_begin = std::min(run_begin, sp.begin);
            run_end = std::max(run_end, sp.end);
        }
    const bool has_run = run_end > run_begin;
    std::uint64_t outside = 0;
    if (has_run) {
        auto counted =
            co_await count_outside(req, index, static_cast<double>(run_begin),
                                   static_cast<double>(run_end));
        if (!counted) co_return HttpResponse::from_error(counted.error());
        outside = *counted;
    }

    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "gaps");
    b.start_array();
    if (s) {
        append_each(b, s->idle_gaps, [&](const auto& g) {
            b.start_object();
            append_members(b, "begin", index.native_to_us(g.first - global_min),
                           "end", index.native_to_us(g.second - global_min));
            b.end_object();
        });
    }
    b.end_array();
    b.append_comma();
    b.append_key_value("multi_run", s && !s->idle_gaps.empty());
    if (has_run) {
        b.append_comma();
        append_key(b, "run");
        b.start_object();
        // A start at 0 can precede the index's first nonzero time.
        auto rel = [global_min](std::uint64_t t) {
            return t > global_min ? t - global_min : 0;
        };
        append_members(b, "begin", index.native_to_us(rel(run_begin)), "end",
                       index.native_to_us(rel(run_end)));
        b.end_object();
        b.append_comma();
        b.append_key_value("outside", outside);
    }
    b.end_object();
    dstd::String body = json_string(b);
    co_return cached_ok(req, index, cache_key, std::move(body));
}

}  // namespace dftracer::utils::domains::server
