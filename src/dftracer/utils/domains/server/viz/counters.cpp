// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/density.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

static dstd::String serialize_counters_body(dstd::Span<const double> read,
                                            dstd::Span<const double> write,
                                            dstd::Span<const double> ops,
                                            double original_begin,
                                            double original_end, int buckets,
                                            double bucket_us, bool truncated) {
    auto& b = scratch_json_builder();
    b.start_object();
    append_members(b, "begin", original_begin, "end", original_end, "buckets",
                   static_cast<std::int64_t>(buckets), "bucket_us", bucket_us,
                   "truncated", truncated, "read_bytes", read, "write_bytes",
                   write, "ops", ops);
    b.end_object();
    return json_string(b);
}

// Re-aggregate the summary's finest counter buckets into `buckets` output
// buckets over [begin_abs, end_abs] (absolute us).
static dstd::String serve_counters_from_summary(
    const VizSummary& s, const VizSummary::Level& level, double begin_abs,
    double end_abs, double original_begin, double original_end, int buckets,
    double bucket_us_out, TraceIndex::TimeMetric metric) {
    dstd::Vector<double> read(buckets, 0.0), write(buckets, 0.0),
        ops(buckets, 0.0);
    std::int64_t fb0 = s.bucket_of(begin_abs, level.bucket_us, level.nbuckets);
    std::int64_t fb1 = s.bucket_of(end_abs, level.bucket_us, level.nbuckets);
    if (fb0 < 0) fb0 = 0;
    if (fb1 < 0) fb1 = static_cast<std::int64_t>(level.nbuckets) - 1;
    for (std::int64_t fb = fb0; fb <= fb1; ++fb) {
        double center = static_cast<double>(s.t_begin) +
                        (static_cast<double>(fb) + 0.5) * level.bucket_us;
        long oi = static_cast<long>((center - begin_abs) / bucket_us_out);
        if (oi < 0 || oi >= buckets) continue;
        auto f = static_cast<std::size_t>(fb);
        read[oi] += level.read_bytes[f];
        write[oi] += level.write_bytes[f];
        ops[oi] += level.ops[f];
    }
    // The levels cover the traced run; I/O records outside it are in
    // long_events and count at their own time, as the summary build would.
    simdjson::dom::parser parser;
    for (const auto& sp : s.long_events) {
        const auto ts = static_cast<double>(sp.begin);
        if ((ts >= static_cast<double>(s.t_begin) &&
             ts < static_cast<double>(s.t_end)) ||
            ts < begin_abs || ts >= end_abs)
            continue;
        const long oi = static_cast<long>((ts - begin_abs) / bucket_us_out);
        if (oi < 0 || oi >= buckets) continue;
        auto root = parser.parse(simdjson::padded_string(sp.json));
        if (root.error()) continue;
        auto cr = root.value_unsafe()["cat"];
        if (cr.error() || !cr.is_string()) continue;
        const dstd::StringView cat = cr.get_string().value_unsafe();
        if (cat != "POSIX" && cat != "STDIO" && cat != "IO") continue;
        ops[oi] += 1;
        auto ret = root.value_unsafe()["args"]["ret"];
        const double bytes = ret.error() ? 0 : json_number(ret.value_unsafe());
        if (!(bytes > 0)) continue;
        auto nr = root.value_unsafe()["name"];
        const dstd::StringView name = !nr.error() && nr.is_string()
                                          ? nr.get_string().value_unsafe()
                                          : dstd::StringView{};
        if (name.find("write") != dstd::StringView::npos)
            write[oi] += bytes;
        else if (name.find("read") != dstd::StringView::npos)
            read[oi] += bytes;
    }
    return serialize_counters_body(
        read, write, ops, original_begin, original_end, buckets,
        bucket_us_out * dftracer::utils::trace::time_metric_us_scale(metric),
        false);
}

// GET /api/viz/counters: per-bucket read/write bytes and I/O op counts over
// a time range, for bandwidth/IOPS counter tracks. Aggregated server-side in
// parallel (per-worker arrays merged after join).
coro::CoroTask<HttpResponse> handle_viz_counters(const HttpRequest& req,
                                                 const QueryParams& params,
                                                 TraceIndex& index) {
    int buckets = params.get_int("buckets", 800);
    if (buckets < 16) buckets = 16;
    if (buckets > 4000) buckets = 4000;

    auto win = require_viz_window(params, index, req.path);
    if (!win) co_return std::move(win.error());
    double begin = win->begin;
    double end = win->end;
    double original_begin = win->original_begin;
    double original_end = win->original_end;

    double bucket_us = (end - begin) / static_cast<double>(buckets);
    if (bucket_us <= 0) bucket_us = 1;

    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));

    // Zoomed-out, unfiltered counter tracks come from the activity summary.
    const TraceFields fields(index.record_schema());
    if (viz_summary_eligible(params, fields)) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        const VizSummary* s = *ensured;
        if (s != nullptr && s->t_end > s->t_begin) {
            if (const VizSummary::Level* level = s->level_for(bucket_us)) {
                co_return HttpResponse::ok(serve_counters_from_summary(
                    *s, *level, begin, end, original_begin, original_end,
                    buckets, bucket_us, index.time_metric()));
            }
        }
    }

    // No cap: only zoomed-in or filtered counter queries reach the live path.
    int limit = viz_limit(params);

    const std::size_t nb = static_cast<std::size_t>(buckets);
    std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());

    // Fold per-bucket read/write bytes and op counts over the view's scan.
    // Partials init lazily (an unused slot stays empty, the identity for merge
    // below).
    views::View v = viz_window_view(
        req, params, fields, select_viz_target_files(index, params, begin, end),
        begin, end);

    auto fold_events = [begin, bucket_us, nb, &fields](
                           CounterAcc& acc,
                           dstd::Span<const dstd::StringView> events) {
        if (acc.ops.empty()) acc.init(nb);
        fields.for_each_event(events, [&](dstd::StringView ev) {
            fold_counter(ev, begin, bucket_us, nb, acc);
        });
    };
    auto mapped = co_await v.map_batches<CounterAcc>(
        fold_events,
        [](CounterAcc&& x, CounterAcc&& y) {
            if (y.ops.empty()) return std::move(x);
            if (x.ops.empty()) return std::move(y);
            x.merge_from(y);
            return std::move(x);
        },
        slots, limit > 0 ? static_cast<std::uint64_t>(limit) : 0);
    if (!mapped) co_return HttpResponse::from_error(mapped.error());
    auto& r = *mapped;

    bool truncated = r.stats.truncated;
    CounterAcc total = std::move(r.value);
    if (total.ops.empty()) total.init(nb);

    dstd::String body = serialize_counters_body(
        total.read_bytes, total.write_bytes, total.ops, original_begin,
        original_end, buckets,
        bucket_us *
            dftracer::utils::trace::time_metric_us_scale(index.time_metric()),
        truncated);
    co_return cached_ok(req, index, cache_key, std::move(body));
}

}  // namespace dftracer::utils::domains::server
