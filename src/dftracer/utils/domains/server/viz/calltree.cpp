// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/calltree.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// Parse ?group=<field(,field)*> into the flamegraph root-group key.
static dstd::Vector<dstd::String> parse_group_param(const QueryParams& params) {
    dstd::Vector<dstd::String> group;
    dstd::StringView g = params.get("group");
    std::size_t pos = 0;
    while (pos < g.size()) {
        std::size_t comma = g.find(',', pos);
        if (comma == dstd::StringView::npos) comma = g.size();
        dstd::StringView f = g.substr(pos, comma - pos);
        if (!f.empty()) group.emplace_back(f);
        pos = comma + 1;
    }
    return group;
}

// Turn a serialized flamegraph arena (from View::flamegraph_partial) into the
// calltree JSON: roll up the "all" root (group nodes are already rolled up by
// the fold), scale native durations to us, and serialize the tree. A plain
// function, so the arena stays out of the handler coroutine's frame.
static dstd::String calltree_json_from_arena(dstd::String blob, double dur_us,
                                             int limit, std::int64_t cap) {
    dstd::Vector<FlameNode> arena = dataframe::deserialize_flame_arena(
        reinterpret_cast<const std::uint8_t*>(blob.data()), blob.size());
    if (arena.empty()) {
        arena.emplace_back();
        arena[0].name = "all";
    }
    double root_total = 0;
    std::uint64_t root_count = 0;
    for (std::uint32_t c : arena[0].children) {
        root_total += arena[c].total;
        root_count += arena[c].count;
    }
    arena[0].total = root_total;
    arena[0].count = root_count;
    arena[0].self = 0;
    const bool truncated =
        limit > 0 && static_cast<std::int64_t>(root_count) >= cap;
    if (dur_us != 1.0) {
        for (auto& n : arena) {
            n.total *= dur_us;
            if (n.self > 0) n.self *= dur_us;
        }
    }
    auto& b = scratch_json_builder();
    b.start_object();
    b.append_key_value("truncated", truncated);
    b.append_comma();
    b.escape_and_append_with_quotes("tree");
    b.append_colon();
    serialize_flame_node(b, arena, 0);
    b.end_object();
    return json_string(b);
}

// GET /api/viz/calltree: merge events into a flamegraph tree. The hierarchy
// per pid/tid lane comes from ts/dur containment (same nesting the timeline
// draws); identical name-paths fold together across the whole trace.
coro::CoroTask<HttpResponse> handle_viz_calltree(const HttpRequest& req,
                                                 const QueryParams& params,
                                                 TraceIndex& index) {
    auto win = require_viz_window(params, index, req.path);
    if (!win) co_return std::move(win.error());
    double begin = win->begin;
    double end = win->end;

    const TraceFields fields(index.record_schema());
    // The flame tree keys on ts/dur containment and ignores ph=4 metadata, so
    // drop it at the reader to engage the no-metadata fast path.
    int limit = viz_limit(params);

    dstd::Vector<const TraceIndex::FileInfo*> target_files =
        select_viz_target_files(index, params, begin, end);

    // Root the flame tree by an arbitrary group key over the raw events:
    // ?group=pid, ?group=cat, ?group=host,pid, ... (empty folds every lane
    // together). Any field works, not just pid.
    dstd::Vector<dstd::String> group = parse_group_param(params);
    for (auto& g : group)
        if (g == "pid") g = fields.entity;
    const std::int64_t cap =
        limit > 0 ? limit : std::numeric_limits<std::int64_t>::max();

    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));

    static constexpr const char* CANCELLED_TREE =
        R"({"truncated":true,"tree":{"name":"all","total":0,"self":0,"count":0,"children":[]}})";

    // Fold the flamegraph over one shared view scan: the engine does the
    // index-pruned parallel scan, the containment_walk name-path arena, the
    // per-group rooting, and cancellation - no hand-rolled worker here.
    CancelToken cancel = req.cancel_token;
    views::View v =
        viz_window_view(req, params, fields, target_files, begin, end);
    if (limit > 0) v = v.head(static_cast<std::int64_t>(cap));

    // Hoist the fold arguments to named locals: as co_await full-expression
    // temporaries these vectors/strings would be lifetime-extended into the
    // coroutine frame, which the compiler mishandles.
    dstd::Vector<dstd::String> partition;
    for (const auto* f : {&fields.entity, &fields.lane})
        if (!f->empty()) partition.emplace_back(*f);
    dstd::String ts_field(fields.time), dur_field(fields.duration),
        name_field(fields.label);
    if (ts_field.empty() || dur_field.empty())
        co_return HttpResponse::ok(
            R"({"truncated":false,"tree":{"name":"all","total":0,"self":0,"count":0,"children":[]}})");
    const dstd::Vector<dstd::String> group_args(group.begin(), group.end());
    dataframe::LazyResult<dstd::String> partial = v.flamegraph_partial(
        partition, ts_field, dur_field, name_field, group_args);
    auto collected = co_await partial.collect();
    if (!collected) co_return HttpResponse::from_error(collected.error());
    dstd::String blob = std::move(*collected);
    if (cancel.cancelled()) co_return HttpResponse::ok(CANCELLED_TREE);

    const double dur_us =
        dftracer::utils::trace::time_metric_us_scale(index.time_metric());
    dstd::String body =
        calltree_json_from_arena(std::move(blob), dur_us, limit, cap);
    index.viz_cache().put(cache_key, body);
    co_return HttpResponse::ok(std::move(body));
}

}  // namespace dftracer::utils::domains::server
