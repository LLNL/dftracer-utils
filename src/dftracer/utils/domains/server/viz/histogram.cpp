// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// One log-spaced duration bucket of the histogram response.
struct HistBucket {
    double lo;
    double hi;
    std::uint64_t count;
};

template <typename BuilderType>
void tag_invoke(simdjson::serialize_tag, BuilderType& b, const HistBucket& h) {
    b.start_object();
    append_members(b, "lo", h.lo, "hi", h.hi, "count", h.count);
    b.end_object();
}

// GET /api/viz/histogram: the distribution of event durations matching the
// query in [begin, end]. Collects each matching dur, then reports exact
// percentiles and a log-spaced histogram of the shape. The caller narrows to
// one operation by folding its predicate (name == "...") into the query.
coro::CoroTask<HttpResponse> handle_viz_histogram(const HttpRequest& req,
                                                  const QueryParams& params,
                                                  TraceIndex& index) {
    auto win = require_viz_window(params, index, req.path);
    if (!win) co_return std::move(win.error());
    double begin = win->begin;
    double end = win->end;

    const TraceFields fields(index.record_schema());
    int limit = viz_limit(params);
    int nbuckets = params.get_int("buckets", 40);
    nbuckets = std::clamp(nbuckets, 4, 200);

    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));

    dstd::Vector<const TraceIndex::FileInfo*> target_files =
        select_viz_target_files(index, params, begin, end);
    std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());

    struct DurAcc {
        dstd::Vector<double> durs;
    };
    views::View dv =
        viz_window_view(req, params, fields, target_files, begin, end);
    auto mapped = co_await dv.map_batches<DurAcc>(
        [&fields](DurAcc& a, dstd::Span<const dstd::StringView> events) {
            fields.for_each_event(events, [&a](dstd::StringView e) {
                EventScalars s;
                if (parse_event_scalars(e, s) && s.has_dur)
                    a.durs.push_back(s.dur);
            });
        },
        [](DurAcc&& x, DurAcc&& y) {
            x.durs.reserve(x.durs.size() + y.durs.size());
            for (double d : y.durs) x.durs.push_back(d);
            return std::move(x);
        },
        slots, limit > 0 ? static_cast<std::uint64_t>(limit) : 0);
    if (!mapped) co_return HttpResponse::from_error(mapped.error());
    auto& scan = *mapped;

    bool truncated = scan.stats.truncated;
    dstd::Vector<double> all = std::move(scan.value.durs);
    std::sort(all.begin(), all.end());

    // Durations are in the trace's native unit; scale to us for display.
    const double dur_us =
        dftracer::utils::trace::time_metric_us_scale(index.time_metric());
    if (dur_us != 1.0)
        for (double& d : all) d *= dur_us;

    auto& sb = scratch_json_builder();
    if (all.empty()) {
        sb.start_object();
        sb.append_key_value("count", 0);
        sb.append_comma();
        sb.escape_and_append_with_quotes("buckets");
        sb.append_colon();
        sb.start_array();
        sb.end_array();
        sb.append_comma();
        sb.append_key_value("truncated", truncated);
        sb.end_object();
        dstd::String body = json_string(sb);
        co_return cached_ok(req, index, cache_key, std::move(body));
    }

    std::size_t n = all.size();
    double vmin = all.front();
    double vmax = all.back();
    double sum = 0;
    for (double d : all) sum += d;
    double mean = sum / static_cast<double>(n);
    auto pct = [&all, n](double p) {
        std::size_t idx =
            static_cast<std::size_t>(p * static_cast<double>(n - 1));
        return all[idx];
    };

    // Log-spaced buckets over [max(vmin,1), vmax]; sub-microsecond durs land in
    // the first bucket.
    double lo = std::max(vmin, 1.0);
    double hi = std::max(vmax, lo * 1.0000001);
    double lr = std::log(hi / lo);
    dstd::Vector<std::uint64_t> counts(static_cast<std::size_t>(nbuckets), 0);
    for (double d : all) {
        double v = d < lo ? lo : d;
        std::size_t bi =
            lr > 0 ? static_cast<std::size_t>(static_cast<double>(nbuckets) *
                                              std::log(v / lo) / lr)
                   : 0;
        if (bi >= static_cast<std::size_t>(nbuckets)) bi = nbuckets - 1;
        counts[bi]++;
    }

    sb.start_object();
    append_members(sb, "count", n, "min", vmin, "max", vmax, "mean", mean,
                   "p50", pct(0.50), "p90", pct(0.90), "p95", pct(0.95), "p99",
                   pct(0.99), "truncated", truncated);
    sb.append_comma();
    dstd::Vector<HistBucket> buckets;
    buckets.reserve(static_cast<std::size_t>(nbuckets));
    for (int i = 0; i < nbuckets; ++i) {
        buckets.push_back(
            {lo * std::exp(lr * static_cast<double>(i) / nbuckets),
             lo * std::exp(lr * static_cast<double>(i + 1) / nbuckets),
             counts[static_cast<std::size_t>(i)]});
    }
    sb.append_key_value("buckets", buckets);
    sb.end_object();
    dstd::String body = json_string(sb);
    co_return cached_ok(req, index, cache_key, std::move(body));
}

}  // namespace dftracer::utils::domains::server
