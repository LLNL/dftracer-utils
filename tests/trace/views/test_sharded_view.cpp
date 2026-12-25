// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/io_fault.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/shard_manifest.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/sharded_view.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace;

namespace {

// A ph=1 trace in its own subdir, so each shard's sidecar index is distinct.
dstd::Path make_x_trace(TestEnvironment& env, dstd::StringView tag, int posix_n,
                        int stdio_n) {
    dstd::Path dir = env.dir() / tag;
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Path pfw = dir / (dstd::String(tag) + ".pfw");
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < posix_n; ++i)
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":)" << (10 + i) << R"(,"args":{}})"
            << "\n";
    for (int i = 0; i < stdio_n; ++i)
        ofs << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":1,"tid":1,"ts":)"
            << (5000 + i * 100) << R"(,"dur":)" << (20 + i) << R"(,"args":{}})"
            << "\n";
    ofs.close();
    dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
    return gz;
}

// Build a full sidecar index including the aggregation tier the way the
// aggregator does, so the chunk partials can answer without a scan. `index_dir`
// names the index root to build into, such as a shard root.
void build_shard_index(
    dstd::PathView gz,
    const trace::index::schemas::dft::agg::AggregationConfig& config = {},
    dstd::PathView index_dir = "", std::size_t checkpoint_size = 0) {
    dftracer::utils::trace::index::IndexerOptions options;
    options.aggregation = config;
    options.index_dir = dstd::Path(index_dir);
    if (checkpoint_size != 0) options.checkpoint_size = checkpoint_size;
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dstd::String(dstd::StringView(gz))}, options))
            .build());
}

// The trace files the root's store holds a current index for.
dstd::Vector<dstd::Path> indexed_files(dstd::PathView root,
                                       dstd::Span<const dstd::Path> files) {
    dftracer::utils::trace::index::IndexerOptions options;
    options.index_dir = dstd::Path(root);
    options.aggregation = trace::index::schemas::dft::agg::AggregationConfig{};
    dstd::Vector<dstd::String> paths;
    for (const auto& file : files) paths.emplace_back(file.str());
    auto status = dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                std::move(paths), options))
            .status());
    REQUIRE(status.needs_work.empty());
    return std::move(status.ready);
}

struct QueryOut {
    struct Row {
        std::uint64_t count = 0;
        double sum = 0;
        double p50 = 0;
        double p90 = 0;
    };
    dstd::Map<dstd::String, Row> rows;
    std::size_t chunks_reread = 0;
};

template <class... Files>
void add_source(dftracer::utils::trace::AggQuery& q, dstd::PathView index,
                const Files&... files) {
    auto& source = q.sources.emplace_back();
    source.index_path = dstd::Path(index);
    (source.files.push_back(files), ...);
}

View view_over_all(dstd::Span<const dstd::Path> files, dstd::PathView index) {
    dstd::Vector<dftracer::utils::trace::views::ViewFile> sources;
    for (const auto& f : files) sources.push_back({f, dstd::Path(index)});
    return View::from_files(std::move(sources));
}

QueryOut run_query(const dftracer::utils::trace::AggQuery& q) {
    QueryOut out;
    dstd::String error;
    dftu_utils_test::run_coro(
        [&](coro::Scope&) -> dftracer::utils::coro::CoroTask<void> {
            auto r = co_await dftracer::utils::trace::run_agg_query(q);
            if (!r) {
                error = r.error().format();
                co_return;
            }
            out.chunks_reread = r->stats.chunks_reread;
            for (const auto& [k, p] : r->rows)
                out.rows[dstd::String(r->text(k.cat)) + "|" +
                         dstd::String(r->text(k.name))] = {
                    p.count, p.duration.sum, p.duration_q.quantile(0.5),
                    p.duration_q.quantile(0.9)};
            co_return;
        },
        "sharded-view-agg-query");
    REQUIRE_MESSAGE(error.empty(), error);
    return out;
}

void check_merged_partials(
    dstd::StringView tag,
    const trace::index::schemas::dft::agg::AggregationConfig& config) {
    TestEnvironment env(200);
    REQUIRE(env.is_valid());
    dstd::Path a = make_x_trace(env, dstd::String(tag) + "alpha", 30, 20);
    dstd::Path b = make_x_trace(env, dstd::String(tag) + "beta", 10, 40);
    dstd::Path ia = determine_index_path(a);
    dstd::Path ib = determine_index_path(b);
    build_shard_index(a, config);
    build_shard_index(b, config);

    dstd::Path root = env.dir() / "set";
    const dstd::Path shard_indexes[] = {ia, ib};
    dftu_utils_test::ok(views::write_shard_set(root, shard_indexes));
    dstd::Path out = env.dir() / "merged";
    dftu_utils_test::ok(views::merge_shard_set(root, out));
    dstd::Path merged_idx = determine_index_path("x", out);

    dstd::fs::remove(a).discard();
    dstd::fs::remove(b).discard();

    dftracer::utils::trace::AggQuery sharded;
    sharded.config = config;
    sharded.quantiles = config.compute_percentiles;
    add_source(sharded, ia, a);
    add_source(sharded, ib, b);
    const QueryOut expected = run_query(sharded);
    REQUIRE(expected.chunks_reread == 0);
    REQUIRE(expected.rows.size() == 2);

    dftracer::utils::trace::AggQuery one;
    one.config = config;
    one.quantiles = config.compute_percentiles;
    add_source(one, merged_idx, a, b);
    const QueryOut got = run_query(one);
    CHECK(got.chunks_reread == 0);
    CHECK(got.rows.size() == expected.rows.size());
    for (const auto& [key, value] : expected.rows) {
        const auto it = got.rows.find(key);
        REQUIRE_MESSAGE(it != got.rows.end(), key);
        CHECK_MESSAGE(it->second.count == value.count, key);
        CHECK_MESSAGE(it->second.sum == value.sum, key);
        if (config.compute_percentiles) {
            CHECK_MESSAGE(value.p90 > 0, key);
            CHECK_MESSAGE(it->second.p50 == value.p50, key);
            CHECK_MESSAGE(it->second.p90 == value.p90, key);
        }
    }
}

using ConfigureFn = View (*)(View);

View by_cat_count(View v) {
    return v.group_by({GroupKey::cat()}).agg({{AggOp::Count, "", "n"}});
}

View by_cat_count_sum(View v) {
    return v.group_by({GroupKey::cat()})
        .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
}

struct ShardPair {
    dstd::Path a;
    dstd::Path b;
    dstd::Path ia;
    dstd::Path ib;
};

ShardPair make_shard_pair(TestEnvironment& env, dstd::StringView tag_a,
                          dstd::StringView tag_b) {
    ShardPair p;
    p.a = make_x_trace(env, tag_a, 30, 20);
    p.b = make_x_trace(env, tag_b, 10, 40);
    p.ia = determine_index_path(p.a);
    p.ib = determine_index_path(p.b);
    build_shard_index(p.a);
    build_shard_index(p.b);
    return p;
}

dstd::Vector<dstd::String> canon_single_view(const ShardPair& p,
                                             ConfigureFn configure) {
    return canon_rows(dftu_utils_test::ok(
        configure(View::from_files({{p.a, p.ia}, {p.b, p.ib}}))
            .collect()
            .get()));
}

dstd::Vector<dstd::String> canon_from_manifest(dstd::PathView root,
                                               ConfigureFn configure) {
    return canon_rows(dftu_utils_test::ok(
        dftu_utils_test::ok(ShardedView::from_manifest(root))
            .aggregate(configure)
            .get()));
}

dstd::Vector<dstd::String> canon_from_shard_dirs(const ShardPair& p,
                                                 ConfigureFn configure) {
    return canon_rows(dftu_utils_test::ok(
        ShardedView::from_shard_dirs({p.ia, p.ib}).aggregate(configure).get()));
}

dstd::Vector<dstd::Path> build_shards_under(
    dstd::PathView root, dstd::Span<const dstd::Path> files,
    const trace::index::schemas::dft::agg::AggregationConfig& config = {}) {
    dstd::Vector<dstd::Path> shards;
    for (std::size_t i = 0; i < files.size(); ++i) {
        shards.emplace_back(dftracer::utils::trace::index::shard_root(root, i));
        build_shard_index(files[i], config, shards.back());
    }
    dftu_utils_test::ok(views::write_shard_set(root, shards));
    return shards;
}

// A plain-text trace of `lines` events, big enough for several chunks at a
// small checkpoint size, all named `name` from `start_ts` on.
dstd::Path make_named_trace(TestEnvironment& env, dstd::StringView tag,
                            dstd::StringView name, int lines,
                            std::uint64_t start_ts) {
    const dstd::Path dir = env.dir() / tag;
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    const dstd::Path pfw = dir / (dstd::String(tag) + ".pfw");
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < lines; ++i)
        ofs << R"({"ph":1,"name":")" << name
            << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (start_ts + static_cast<std::uint64_t>(i) * 1000) << R"(,"dur":)"
            << (10 + i % 7) << R"(,"args":{}})"
            << "\n";
    ofs.close();
    return test_view_common::gzip_pfw(pfw.str());
}

View by_name_count_sum(View v) {
    return v.group_by({GroupKey::name()})
        .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
}

dstd::Vector<dstd::String> rows_of(dstd::Span<const dstd::Path> files,
                                   dstd::PathView root, ConfigureFn configure) {
    return canon_rows(dftu_utils_test::ok(
        configure(view_over_all(files, root)).collect().get()));
}

std::size_t member_count(dstd::PathView root, dstd::PathView file) {
    const auto snapshot = index_snapshot(root);
    const auto held = snapshot.file(file.str());
    REQUIRE(held.has_value());
    return dftu_utils_test::ok(trace::index::members(snapshot, *held)).size();
}

// Publishes a copy of a plugin extension for `file` in the index of `root`.
void put_plugin_copy(dstd::PathView root, dstd::PathView file) {
    auto index = dftu_utils_test::ok(trace::index::Index::open(root));
    auto build = dftu_utils_test::ok(trace::index::rebuild(index, file.str()));
    trace::index::GranuleList granules;
    granules.emplace_back(0, dstd::String("old"));
    trace::index::put_plugin(build, "sm", 1, 7, granules, dstd::nullopt);
    dftu_utils_test::ok(build.commit().get());
}

bool holds_plugin_copy(dstd::PathView root, dstd::PathView file) {
    const auto snapshot = index_snapshot(root);
    const auto held = snapshot.file(file.str());
    REQUIRE(held.has_value());
    return dftu_utils_test::ok(trace::index::plugin(snapshot, *held, "sm"))
        .has_value();
}

trace::index::schemas::dft::agg::AggregationConfig windows_of(
    std::uint64_t interval_us) {
    trace::index::schemas::dft::agg::AggregationConfig config;
    config.time_interval_us = interval_us;
    return config;
}

bool shards_are_gone(dstd::PathView root) {
    return !dftu_utils_test::ok(
                trace::index::store::read_shard_manifest(root.str()))
                .has_value() &&
           !dstd::fs::exists(trace::index::shards_dir(root)).value();
}

dstd::HashMap<std::uint32_t, dstd::String> texts_in(dstd::PathView root,
                                                    dstd::PathView file) {
    const auto snapshot = index_snapshot(root);
    const auto held = snapshot.file(file.str());
    REQUIRE(held.has_value());
    dstd::HashMap<std::uint32_t, dstd::String> texts;
    dftu_utils_test::ok(trace::index::agg_file_texts(snapshot, *held, texts));
    return texts;
}

bool ids_clash(const dstd::HashMap<std::uint32_t, dstd::String>& a,
               const dstd::HashMap<std::uint32_t, dstd::String>& b) {
    return std::any_of(a.begin(), a.end(), [&](const auto& entry) {
        const auto other = b.find(entry.first);
        return other != b.end() && other->second != entry.second;
    });
}

/// One trace per shard, each with its own name. Each starts `step_us` after
/// the one before it.
dstd::Vector<dstd::Path> stepped_traces(TestEnvironment& env,
                                        dstd::StringView tag, int count,
                                        std::uint64_t step_us) {
    dstd::Vector<dstd::Path> files;
    for (int i = 0; i < count; ++i) {
        const dstd::String name = dstd::String(tag) + dstd::to_string(i);
        files.push_back(
            make_named_trace(env, name, name, 100,
                             1000 + static_cast<std::uint64_t>(i) * step_us));
    }
    return files;
}

/// The name and size of each data file below `dir`.
dstd::Map<dstd::String, std::uintmax_t> data_files_below(dstd::PathView dir) {
    dstd::Map<dstd::String, std::uintmax_t> found;
    for (const auto& entry : dftu_utils_test::walk_dir(dir))
        if (entry.path.view().extension() == ".dfs")
            found.emplace(dstd::String(entry.path.str()),
                          dftu_utils_test::ok(dstd::fs::file_size(entry.path)));
    return found;
}

#if DFTRACER_UTILS_TEST_PROBES
trace::index::schemas::dft::agg::tier::TimeBounds time_bounds_of(
    dstd::PathView root) {
    const auto bounds = dftu_utils_test::ok(
        trace::index::schemas::dft::agg::tier::read_time_bounds(
            index_snapshot(root)));
    REQUIRE(bounds.has_value());
    return *bounds;
}

/// The index-wide aggregation records, the config and the time bounds.
dstd::Pair<dstd::Optional<dstd::String>, dstd::Optional<dstd::String>> meta_of(
    dstd::PathView root) {
    const auto snapshot = index_snapshot(root);
    using namespace trace::index::schemas::dft::agg;
    return {dftu_utils_test::ok(
                trace::index::agg_meta(snapshot, tier::CONFIG_NAME)),
            dftu_utils_test::ok(
                trace::index::agg_meta(snapshot, tier::TIME_BOUNDS_NAME))};
}

constexpr const char* CRASH_ROOT_ENV = "DFTRACER_UTILS_TEST_MERGE_ROOT";

/// What the probes below share with their test.
struct ProbeState {
    std::atomic<int> adopts{0};
    std::atomic<bool> busy{false};
    dstd::Path root;
    dstd::Path file;
    std::atomic<int> writes{0};
    dstd::Map<dstd::String, std::uintmax_t> shards;
    std::atomic<int> changed{0};
    dstd::File other;
};

ProbeState& probe_state() {
    static ProbeState state;
    return state;
}
#endif

}  // namespace

TEST_SUITE("ShardedView") {
    TEST_CASE("aggregate over shards equals a single multi-index View") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "a", "b");
        auto expect = canon_single_view(sp, by_cat_count_sum);
        REQUIRE(expect.size() == 2);  // POSIX + STDIO

        CHECK(canon_from_shard_dirs(sp, by_cat_count_sum) == expect);
    }

    TEST_CASE("counter aggregation over shards merges like one view") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path a = create_counter_file(env, "ca", {40, 40});
        dstd::Path b = create_counter_file(env, "cb", {80, 80});
        dstd::Path ia = determine_index_path(a);
        dstd::Path ib = determine_index_path(b);
        build_shard_index(a);
        build_shard_index(b);

        auto configure = [](View v) -> View {
            return v.phase(Phase::Counters)
                .group_by({GroupKey::name()})
                .agg_numeric_args();
        };

        StringSink single;
        dftu_utils_test::ok(configure(View::from_files({{a, ia}, {b, ib}}))
                                .sink_counters(single)
                                .get());

        StringSink sharded;
        dftu_utils_test::ok(views::ShardedView::from_shard_dirs({ia, ib})
                                .aggregate_counters(configure, sharded)
                                .get());

        auto sl = single.lines();
        auto ml = sharded.lines();
        std::sort(sl.begin(), sl.end());
        std::sort(ml.begin(), ml.end());
        CHECK(ml == sl);
        REQUIRE(ml.size() == 1);
        CHECK(ml[0].find(R"("user_pct":60)") != dstd::String::npos);
    }

    TEST_CASE("from_manifest discovers shards and aggregates identically") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "ma", "mb");

        trace::index::store::IndexShardManifest manifest;
        manifest.format_version =
            static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION);
        manifest.shards.push_back({dstd::String(sp.ia.str()), 1, 0});
        manifest.shards.push_back({dstd::String(sp.ib.str()), 1, 0});
        dstd::Path root = env.dir() / "set";
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(root.str(), manifest));

        CHECK(canon_from_manifest(root.str(), by_cat_count) ==
              canon_single_view(sp, by_cat_count));
    }

    // The tier fast path answers from each shard's pre-folded aggregation
    // index, never reading the traces. Deleting the traces after the indexes
    // are built must leave the aggregate unchanged - proof no scan happened.
    TEST_CASE("aggregate serves from the tier with the traces deleted") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "ta", "tb");

        auto with_traces = canon_from_shard_dirs(sp, by_cat_count_sum);
        REQUIRE(with_traces.size() == 2);

        dstd::fs::remove(sp.a).discard();
        dstd::fs::remove(sp.b).discard();
        CHECK(canon_from_shard_dirs(sp, by_cat_count_sum) == with_traces);
    }

    TEST_CASE("write_shard_set catalogs shards into a readable manifest") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "wa", "wb");

        dstd::Path root = env.dir() / "set";
        const dstd::Path shard_indexes[] = {sp.ia, sp.ib};
        dftu_utils_test::ok(views::write_shard_set(root, shard_indexes));

        auto manifest = dftu_utils_test::ok(
            trace::index::store::read_shard_manifest(root.str()));
        REQUIRE(manifest.has_value());
        CHECK(manifest->format_version ==
              static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION));
        REQUIRE(manifest->shards.size() == 2);
        for (const auto& s : manifest->shards) CHECK(s.file_count == 1);

        CHECK(canon_from_manifest(root.str(), by_cat_count) ==
              canon_single_view(sp, by_cat_count));
    }

    // Read-only proof: with the shard index directories chmod'd to read-only
    // (as an NFS export or a published immutable index would be), the query
    // still succeeds - so no write, lock, or rebuild is attempted.
    TEST_CASE("aggregate works against read-only shard directories") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "roa", "rob");

        REQUIRE(dstd::fs::set_permissions(sp.ia, 0550).has_value());
        REQUIRE(dstd::fs::set_permissions(sp.ib, 0550).has_value());

        auto got = canon_from_shard_dirs(sp, by_cat_count);

        // Restore write perms so the environment can clean up.
        REQUIRE(dstd::fs::set_permissions(sp.ia, 0750).has_value());
        REQUIRE(dstd::fs::set_permissions(sp.ib, 0750).has_value());

        CHECK(got.size() == 2);
    }

    // A shard stores each trace's absolute path, so a shard index moved away
    // from its traces still resolves them. SetUnion is not in the tier, so it
    // forces the scan (not the tier fast path), which needs the traces.
    TEST_CASE("a relocated shard finds its traces via the registry path") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path a = make_x_trace(env, "rel", 30, 20);
        dstd::Path ia = determine_index_path(a);
        build_shard_index(a);

        // Copy the index into a directory that holds no traces of its own. Copy
        // rather than move so the cached read-only handle stays valid.
        dstd::Path movedir = env.dir() / "relocated";
        REQUIRE(dstd::fs::create_directories(movedir).has_value());
        dstd::Path moved = movedir / ".dftindex";
        REQUIRE(dstd::fs::copy_tree(ia, moved, dstd::fs::CopyMode::FailIfExists)
                    .has_value());

        auto scan_cfg = [](View v) -> View {
            return v.group_by({GroupKey::cat()})
                .agg({{AggOp::SetUnion, "name", "names"}});
        };

        trace::index::store::IndexShardManifest m;
        m.format_version =
            static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION);
        m.shards.push_back({dstd::String(moved.str()), 1, 0});
        dstd::Path root = env.dir() / "set";
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(root.str(), m));
        auto got = dftu_utils_test::ok(
            dftu_utils_test::ok(
                views::ShardedView::from_manifest(dstd::String(root.str())))
                .aggregate(scan_cfg)
                .get());

        CHECK(got.num_rows() == 2);  // POSIX + STDIO, resolved via stored paths
    }

    // The merge moves each shard's data files into the root's own store, so the
    // root opens as one index and the shards are gone.
    TEST_CASE("consolidate_shard_set merges the shards into the root store") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path a = make_x_trace(env, "ga", 30, 20);
        dstd::Path b = make_x_trace(env, "gb", 10, 40);
        dstd::Path c = make_x_trace(env, "gc", 5, 5);
        const dstd::Vector<dstd::Path> files{a, b, c};

        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Vector<dstd::Path> shards = build_shards_under(root, files);
        auto manifest = dftu_utils_test::ok(
            trace::index::store::read_shard_manifest(root.str()));
        REQUIRE(manifest.has_value());
        REQUIRE(manifest->shards.size() == 3);
        CHECK(manifest->shards[0].path == "shards/0");

        auto configure = by_cat_count_sum;
        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& f : files) build_shard_index(f, {}, single);
        auto expect = canon_rows(dftu_utils_test::ok(
            configure(view_over_all(files, single.str())).collect().get()));
        REQUIRE(expect.size() == 2);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 3);
        CHECK_FALSE(dftu_utils_test::ok(
                        trace::index::store::read_shard_manifest(root.str()))
                        .has_value());
        CHECK_FALSE(dstd::fs::exists(
                        dftracer::utils::trace::index::shards_dir(root.str()))
                        .value());
        CHECK(dstd::fs::exists(
                  dftracer::utils::trace::index::store_dir(root.str()))
                  .value());
        CHECK(indexed_files(root, files).size() == 3);

        auto got = canon_rows(dftu_utils_test::ok(
            configure(view_over_all(files, root.str())).collect().get()));
        CHECK(got == expect);
    }

    TEST_CASE("a merge of shards beside their traces keeps the traces") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "ta", 30, 20);
        const dstd::Path b = make_x_trace(env, "tb", 10, 40);
        const dstd::Vector<dstd::Path> files{a, b};
        for (const auto& file : files) build_shard_index(file);

        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path folders[] = {dstd::Path(a.view().parent()),
                                      dstd::Path(b.view().parent())};
        dftu_utils_test::ok(views::write_shard_set(root, folders));
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 2);
        for (const auto& file : files) CHECK(dstd::fs::exists(file).value());
        CHECK(indexed_files(root, files).size() == 2);
    }

    TEST_CASE("a merge of new shards finishes the one that is open") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "oa", 30, 20);
        const dstd::Path b = make_x_trace(env, "ob", 10, 40);
        const dstd::Path c = make_x_trace(env, "oc", 5, 5);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 0);
        CHECK_FALSE(dstd::fs::exists(root).value());

        const dstd::Vector<dstd::Path> old_files{a, b};
        const auto ranks = build_shards_under(root, old_files);
        SUBCASE("a list of none only finishes it") {
            CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) ==
                  2);
            CHECK(indexed_files(root, old_files).size() == 2);
        }
        SUBCASE("a run of its own") {
            const dstd::Path run =
                trace::index::shards_dir(root) / "run-1" / "0";
            build_shard_index(c, {}, run);
            const dstd::Path dirs[] = {run};
            CHECK(dftu_utils_test::ok(
                      views::consolidate_shard_set(root, dirs)) == 3);
            CHECK(
                indexed_files(root, dstd::Vector<dstd::Path>{a, b, c}).size() ==
                3);
        }
        SUBCASE("ranks that built into the shards it names") {
            build_shard_index(c, {}, ranks[1]);
            dftu_utils_test::ok(views::consolidate_shard_set(root, ranks));
            CHECK(
                indexed_files(root, dstd::Vector<dstd::Path>{a, b, c}).size() ==
                3);
        }
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("a shard with no store fails the merge before it starts") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path dirs[] = {trace::index::shard_root(root, 0)};
        dftu_utils_test::expect_error(views::consolidate_shard_set(root, dirs),
                                      dftracer::utils::common::ErrorCode::Io);
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("a merge into the root of one of its shards keeps the index") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "sa", 30, 20);
        const dstd::Path b = make_x_trace(env, "sb", 10, 40);
        const dstd::Vector<dstd::Path> files{a, b};
        for (const auto& file : files) build_shard_index(file);
        const dstd::Path folders[] = {dstd::Path(a.view().parent()),
                                      dstd::Path(b.view().parent())};
        const dstd::Path root = folders[0] / ".dftindex";
        CHECK(dftu_utils_test::ok(
                  views::consolidate_shard_set(root, folders)) == 2);
        CHECK(indexed_files(root, files).size() == 2);
    }

    TEST_CASE("a shard named by a relative path beside the root is merged") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "ra", 30, 20);
        const dstd::Path part = env.dir() / "part" / ".dftindex";
        build_shard_index(a, {}, part);
        const auto here = dftu_utils_test::ok(dstd::fs::current_path());
        REQUIRE(::chdir(env.dir().c_str()) == 0);
        const dstd::Path dirs[] = {dstd::Path("part")};
        const auto merged = views::consolidate_shard_set("out/.dftindex", dirs);
        REQUIRE(::chdir(here.c_str()) == 0);
        CHECK(dftu_utils_test::ok(merged) == 1);
        CHECK(indexed_files(env.dir() / "out" / ".dftindex",
                            dstd::Vector<dstd::Path>{a})
                  .size() == 1);
        CHECK_FALSE(dstd::fs::exists(part).value());
    }

    TEST_CASE("a shard index that is a link to a folder elsewhere is merged") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "ka", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        dstd::Vector<dstd::Path> traces{a};
        dstd::Path scratch = env.dir() / "scratch42";
        SUBCASE("outside the merged index") {}
        SUBCASE("inside the merged index") {
            traces.push_back(make_x_trace(env, "kb", 30, 20));
            build_shard_index(traces.back(), {}, root);
            trace::index::release_root(root);
            scratch = root / "part-index";
        }
        const dstd::Path part = env.dir() / "part";
        const dstd::Path shard = part / ".dftindex";
        build_shard_index(a, {}, shard);
        trace::index::release_root(shard);
        REQUIRE(dstd::fs::rename(shard, scratch).has_value());
        REQUIRE(::symlink(scratch.c_str(), shard.c_str()) == 0);
        const dstd::Path dirs[] = {shard};
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, dirs)) ==
              1);
        CHECK(indexed_files(root, traces).size() == traces.size());
    }

    TEST_CASE("a shards folder that is a link works and stays") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "ma", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path target = env.dir() / "scratch";
        const dstd::Path shards = trace::index::shards_dir(root);
        REQUIRE(dstd::fs::create_directories(root).has_value());
        REQUIRE(dstd::fs::create_directories(target).has_value());
        REQUIRE(::symlink(target.c_str(), shards.c_str()) == 0);
        const dstd::Path run = shards / "run-1";
        const dstd::Path dirs[] = {run / "0"};

        build_shard_index(a, {}, dirs[0]);
        dftu_utils_test::ok(views::discard_shard_run(root, run));
        CHECK_FALSE(dstd::fs::exists(run).value());

        build_shard_index(a, {}, dirs[0]);
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, dirs)) ==
              1);
        CHECK(indexed_files(root, dstd::Vector<dstd::Path>{a}).size() == 1);
        CHECK_FALSE(dstd::fs::exists(run).value());
        CHECK(dstd::fs::exists(target).value());
    }

    TEST_CASE("a discard sees through links and parent steps") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "la", 30, 20);
        const dstd::Path real = env.dir() / "real";
        const dstd::Path root = real / ".dftindex";
        const dstd::Path run = trace::index::shards_dir(root) / "run-1";
        build_shard_index(a, {}, run / "0");
        const dstd::Path link = env.dir() / "link";
        REQUIRE(::symlink(real.c_str(), link.c_str()) == 0);
        const dstd::Path linked = link / ".dftindex";

        const dstd::Path named[] = {run / "0"};
        dftu_utils_test::ok(views::write_shard_set(linked, named));
        dftu_utils_test::ok(views::discard_shard_run(
            linked, trace::index::shards_dir(linked) / "run-1"));
        CHECK(dstd::fs::exists(run / "0").value());

        dftu_utils_test::expect_error(
            views::discard_shard_run(root, run / ".." / ".." / "store"),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::ok(views::discard_shard_set(linked));
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("a discard leaves what the manifest does not name") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "da", 30, 20);
        const dstd::Path b = make_x_trace(env, "db", 10, 40);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shards = trace::index::shards_dir(root);
        const dstd::Path mine = shards / "run-1";
        const dstd::Path other = shards / "run-2";
        build_shard_index(a, {}, mine / "0");
        build_shard_index(b, {}, other / "0");
        const dstd::Path named[] = {mine / "0"};
        dftu_utils_test::ok(views::write_shard_set(root, named));

        dftu_utils_test::ok(views::discard_shard_run(root, mine));
        CHECK(dstd::fs::exists(mine).value());
        dftu_utils_test::ok(views::discard_shard_set(root));
        CHECK_FALSE(dstd::fs::exists(mine).value());
        CHECK(dstd::fs::exists(other).value());
        dftu_utils_test::ok(views::discard_shard_run(root, other));
        CHECK(shards_are_gone(root));
        dftu_utils_test::ok(views::discard_shard_run(root, other));
        dftu_utils_test::expect_error(
            views::discard_shard_run(root, trace::index::store_dir(root)),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("a merge keeps the traces inside a shard folder") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        const dstd::Path made = make_x_trace(env, "ua", 30, 20);
        REQUIRE(dstd::fs::create_directories(shard).has_value());
        const dstd::Path trace = shard / made.view().filename();
        REQUIRE(dstd::fs::rename(made, trace).has_value());
        // One more in a folder with the name of a part of the index.
        const dstd::Path deeper =
            trace::index::views_dir(shard) / "traces" / "job.pfw.gz";
        REQUIRE(
            dstd::fs::create_directories(deeper.view().parent()).has_value());
        REQUIRE(
            dstd::fs::copy_file(trace, deeper, dstd::fs::CopyMode::Overwrite)
                .has_value());
        const dstd::Vector<dstd::Path> files{trace};
        build_shard_index(trace, {}, shard);
        const dstd::Path named[] = {shard};
        const dstd::Path rollups = trace::index::rollups_dir(shard);
        REQUIRE(dstd::fs::create_directories(rollups).has_value());

        SUBCASE("merged") {
            const dstd::Path note = trace::index::store_dir(shard) / "note.txt";
            REQUIRE(dstd::fs::write_file(note, "mine").has_value());
            dftu_utils_test::expect_error(
                views::consolidate_shard_set(root, named),
                dftracer::utils::common::ErrorCode::Io);
            CHECK(dstd::fs::exists(note).value());
            dstd::fs::remove(note).discard();
            CHECK(dftu_utils_test::ok(
                      views::consolidate_shard_set(root, named)) == 1);
            CHECK(indexed_files(root, files).size() == 1);
        }
        SUBCASE("discarded") {
            dftu_utils_test::ok(views::write_shard_set(root, named));
            dftu_utils_test::ok(views::discard_shard_set(root));
        }
        CHECK(dstd::fs::exists(trace).value());
        CHECK(dstd::fs::exists(deeper).value());
        CHECK_FALSE(dstd::fs::exists(trace::index::store_dir(shard)).value());
        CHECK_FALSE(dstd::fs::exists(rollups).value());
    }

    TEST_CASE("the views folder of a shard that a user named stays") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        const dstd::Path a = make_x_trace(env, "sv", 30, 20);
        build_shard_index(a, {}, shard);
        const dstd::Path view = trace::index::view_root(shard, "all-12345678");
        // The second one is a trace of the user with the name of a part.
        const dstd::Path kept[] = {
            trace::index::view_parts_dir(view) / "part-00000.pfw.gz",
            trace::index::views_dir(shard) / "parts" / "part-000.pfw.gz"};
        for (const dstd::Path& file : kept) {
            REQUIRE(
                dstd::fs::create_directories(file.view().parent()).has_value());
            REQUIRE(dstd::fs::copy_file(a, file, dstd::fs::CopyMode::Overwrite)
                        .has_value());
        }
        const dstd::Path named[] = {shard};
        SUBCASE("merged") {
            CHECK(dftu_utils_test::ok(
                      views::consolidate_shard_set(root, named)) == 1);
        }
        SUBCASE("discarded") {
            dftu_utils_test::ok(views::write_shard_set(root, named));
            dftu_utils_test::ok(views::discard_shard_set(root));
        }
        for (const dstd::Path& file : kept)
            CHECK_MESSAGE(dstd::fs::exists(file).value(), file.str());
        CHECK_FALSE(dstd::fs::exists(trace::index::store_dir(shard)).value());
        CHECK_FALSE(
            dstd::fs::exists(trace::index::shard_manifest_path(root)).value());
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a file that comes during the cleanup of a shard stays") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(make_x_trace(env, "fc", 30, 20), {}, shard);
        const dstd::Path named[] = {shard};
        dftu_utils_test::ok(views::write_shard_set(root, named));
        // An index gives this name to a file of its own.
        const dstd::Path late =
            trace::index::views_dir(shard) / "parts" / "manifest";
        probe_state().file = late;
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                using dftracer::utils::store::internal::FencePoint;
                if (point != FencePoint::AdoptMoved &&
                    point != FencePoint::RetireMoved)
                    return;
                const dstd::Path& file = probe_state().file;
                dstd::fs::create_directories(file.view().parent()).discard();
                dstd::fs::write_file(file, "mine").discard();
            });
        SUBCASE("merged") {
            CHECK(views::consolidate_shard_set(root).has_value());
        }
        SUBCASE("discarded") {
            CHECK(views::discard_shard_set(root).has_value());
        }
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK(dstd::fs::exists(late).value());
        CHECK_FALSE(dstd::fs::exists(trace::index::store_dir(shard)).value());
    }
#endif

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a file that takes the name of a folder of shards stays") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path run = trace::index::shards_dir(root) / "run-old";
        const dstd::Path named[] = {run / "0"};
        build_shard_index(make_x_trace(env, "tn", 30, 20), {}, named[0]);
        dftu_utils_test::ok(views::write_shard_set(root, named));
        probe_state().file = dftu_utils_test::ok(dstd::fs::canonical(run));
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point !=
                    dftracer::utils::store::internal::FencePoint::RetireMoved)
                    return;
                const dstd::Path& taken = probe_state().file;
                const dstd::Path aside = taken.view().parent() / "aside";
                dstd::fs::rename(taken, aside).discard();
                dstd::fs::write_file(taken, "mine").discard();
            });
        const auto discarded = views::discard_shard_set(root);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK(discarded.has_value());
        CHECK(dstd::fs::exists(run.view().parent() / "aside").value());
        CHECK(dftu_utils_test::ok(dstd::fs::read_file(run)) == "mine");
    }
#endif

    TEST_CASE("a run goes with all that is in it") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path a = make_x_trace(env, "rk", 30, 20);
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        const dstd::Path shard = run.dir / "0";
        build_shard_index(a, {}, shard);
        REQUIRE(dstd::fs::rename(a, shard / "job.pfw.gz").has_value());
        REQUIRE(run.lock.close().has_value());
        SUBCASE("ended by its call") {
            dftu_utils_test::ok(views::discard_shard_run(root, run.dir));
        }
        SUBCASE("left by its call") {
            CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) ==
                  0);
        }
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("the end of a call leaves a run that a task still holds") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        auto task = dftu_utils_test::ok(views::hold_shard_run(run.dir));
        REQUIRE(run.lock.close().has_value());
        dftu_utils_test::ok(views::discard_shard_run(root, run.dir, true));
        CHECK(dstd::fs::exists(run.dir / ".lock").value());
        REQUIRE(task.close().has_value());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 0);
        CHECK(shards_are_gone(root));
    }

    // A path that leads to itself fails the lookup, and says nothing about
    // the shards that the manifest names.
    TEST_CASE("a manifest that cannot be looked up keeps every run") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        const dstd::Path manifest = trace::index::shard_manifest_path(root);
        REQUIRE(::symlink("shards.json", manifest.c_str()) == 0);
        REQUIRE(run.lock.close().has_value());

        using dftracer::utils::common::ErrorCode;
        dftu_utils_test::expect_error(views::consolidate_shard_set(root),
                                      ErrorCode::Io);
        dftu_utils_test::expect_error(views::consolidate_shard_set(root, {}),
                                      ErrorCode::Io);
        dftu_utils_test::expect_error(views::discard_shard_set(root),
                                      ErrorCode::Io);
        CHECK_FALSE(views::discard_shard_run(root, run.dir, true).has_value());
        CHECK_FALSE(views::has_unfinished_run(root).has_value());
        CHECK(dstd::fs::exists(run.dir).value());

        REQUIRE(::unlink(manifest.c_str()) == 0);
        dftu_utils_test::ok(views::discard_shard_run(root, run.dir));
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("a discard drops a manifest that cannot be parsed") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(make_x_trace(env, "dp", 30, 20), {}, shard);
        const dstd::Path manifest = trace::index::shard_manifest_path(root);
        REQUIRE(dstd::fs::write_file(manifest, "{").has_value());
        dftu_utils_test::ok(views::discard_shard_set(root));
        CHECK_FALSE(dstd::fs::exists(manifest).value());
        CHECK(dstd::fs::exists(trace::index::store_dir(shard)).value());
    }

    TEST_CASE("a new set does not replace a merge that did not end") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path a = make_x_trace(env, "ua", 30, 20);
        const dstd::Path b = make_x_trace(env, "ub", 10, 40);
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        const dstd::Path open[] = {run.dir / "0"};
        const dstd::Path other[] = {trace::index::shard_root(root, 0)};
        build_shard_index(a, {}, open[0]);
        build_shard_index(b, {}, other[0]);
        dftu_utils_test::ok(views::write_shard_set(root, open));
        REQUIRE(run.lock.close().has_value());

        dftu_utils_test::expect_error(
            views::write_shard_set(root, other),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(indexed_files(root, dstd::Vector<dstd::Path>{a}).size() == 1);
        // A set with no run in it is replaced as before.
        dftu_utils_test::ok(views::write_shard_set(root, other));
        dftu_utils_test::ok(views::write_shard_set(root, other));
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
    }

    TEST_CASE("a run on another file system than the index is refused") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        REQUIRE(dstd::fs::create_directories(root).has_value());
        const dstd::Path shards = trace::index::shards_dir(root);
        REQUIRE(::symlink("/dev", shards.c_str()) == 0);
        const auto refused = views::start_shard_run(root);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().is(dstd::Condition::InvalidArgument));
        CHECK(dstd::StringView(refused.error().message()).find("file system") !=
              dstd::StringView::npos);
    }

    TEST_CASE("a discard of a run takes only a run folder") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shards = trace::index::shards_dir(root);
        for (const dstd::Path& other : {shards / "0", shards / "run-1" / "0"}) {
            REQUIRE(dstd::fs::create_directories(other).has_value());
            dftu_utils_test::expect_error(
                views::discard_shard_run(root, other),
                dftracer::utils::common::ErrorCode::InvalidArgument);
            CHECK(dstd::fs::exists(other).value());
        }
    }

    TEST_CASE("two roots with one scratch folder keep the runs of each other") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path scratch = env.dir() / "scratch";
        REQUIRE(dstd::fs::create_directories(scratch).has_value());
        const dstd::Path one = env.dir() / "one" / ".dftindex";
        const dstd::Path two = env.dir() / "two" / ".dftindex";
        for (const dstd::Path& root : {one, two}) {
            REQUIRE(dstd::fs::create_directories(root).has_value());
            const dstd::Path link = trace::index::shards_dir(root);
            REQUIRE(::symlink(scratch.c_str(), link.c_str()) == 0);
        }
        const dstd::Path a = make_x_trace(env, "tr", 30, 20);
        auto pending = dftu_utils_test::ok(views::start_shard_run(one));
        auto dead = dftu_utils_test::ok(views::start_shard_run(one));
        build_shard_index(a, {}, pending.dir / "0");
        const dstd::Path named[] = {pending.dir / "0"};
        dftu_utils_test::ok(views::write_shard_set(one, named));
        for (views::ShardRun* ended : {&pending, &dead})
            REQUIRE(ended->lock.close().has_value());

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(two, {})) == 0);
        CHECK(dstd::fs::exists(pending.dir).value());
        CHECK(dstd::fs::exists(dead.dir).value());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(one, {})) == 1);
        CHECK(indexed_files(one, dstd::Vector<dstd::Path>{a}).size() == 1);
        CHECK_FALSE(dstd::fs::exists(pending.dir).value());
        CHECK_FALSE(dstd::fs::exists(dead.dir).value());
    }

    TEST_CASE("a cleanup leaves a folder that only looks like one of a run") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shards = trace::index::shards_dir(root);
        const dstd::Path a = make_x_trace(env, "ll", 30, 20);
        const dstd::Path target = env.dir() / "scratch";
        REQUIRE(dstd::fs::create_directories(root).has_value());
        REQUIRE(dstd::fs::create_directories(target).has_value());
        bool is_shared = false;
        SUBCASE("in a folder of the root") {}
        SUBCASE("in a folder that other roots may share") {
            is_shared = true;
            REQUIRE(::symlink(target.c_str(), shards.c_str()) == 0);
        }
        const dstd::Path real = dftu_utils_test::ok(dstd::fs::canonical(root));
        const dstd::String staged =
            dstd::fmt<"new-{:016x}-a">(dstd::hash::xxh3_64(real.str()));
        dstd::Vector<dstd::Path> kept{
            shards / ".run-notes",
            shards / ".run-notes.removed.old",
            shards / ".run-notes.staged.AbC123",
            shards / dstd::fmt<"X.{}">(staged),
            shards / dstd::fmt<"X.{}.removed.AbC123">(staged),
            shards / dstd::fmt<"..{}.removed.abc">(staged)};
        dstd::Vector<dstd::Path> gone{
            shards / dstd::fmt<"..{}.removed.AbC123">(staged),
            shards / dstd::fmt<"..{}.stage.AbC123">(staged)};
        for (const char* name :
             {".run-gone.removed.AbC123", ".run-gone.stage.AbC123"})
            (is_shared ? kept : gone).push_back(shards / name);
        const auto fill = [&](dstd::Span<const dstd::Path> folders) {
            for (const dstd::Path& folder : folders) {
                REQUIRE(dstd::fs::create_directories(folder).has_value());
                REQUIRE(
                    dstd::fs::write_file(folder / "a.txt", "mine").has_value());
            }
        };
        // The name of a run with no lock of one.
        kept.push_back(shards / "run-notes");
        fill(kept);
        const auto check = [&](dstd::StringView call) {
            INFO(call);
            for (const dstd::Path& folder : kept)
                CHECK_MESSAGE(dstd::fs::exists(folder / "a.txt").value(),
                              folder.str());
            for (const dstd::Path& folder : gone)
                CHECK_FALSE_MESSAGE(dstd::fs::exists(folder).value(),
                                    folder.str());
        };

        fill(gone);
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        check("start");
        build_shard_index(a, {}, run.dir / "0");
        REQUIRE(run.lock.close().has_value());
        const dstd::Path named[] = {run.dir / "0"};
        fill(gone);
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, named)) ==
              1);
        check("merge");
        CHECK_FALSE(dstd::fs::exists(run.dir).value());
        run = dftu_utils_test::ok(views::start_shard_run(root));
        REQUIRE(run.lock.close().has_value());
        fill(gone);
        dftu_utils_test::ok(views::discard_shard_run(root, run.dir));
        check("discard of a run");
        CHECK_FALSE(dstd::fs::exists(run.dir).value());
        const dstd::Path other = trace::index::shard_root(root, 0);
        build_shard_index(a, {}, other);
        const dstd::Path set[] = {other};
        dftu_utils_test::ok(views::write_shard_set(root, set));
        fill(gone);
        dftu_utils_test::ok(views::discard_shard_set(root));
        check("discard of a set");
        CHECK_FALSE(dstd::fs::exists(other).value());
    }

    TEST_CASE("a sweep leaves what the manifest names and a link to it") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shards = trace::index::shards_dir(root);
        auto dead = dftu_utils_test::ok(views::start_shard_run(root));
        REQUIRE(dead.lock.close().has_value());
        const dstd::Path latest = shards / "run-latest";
        REQUIRE(::symlink(dead.dir.c_str(), latest.c_str()) == 0);
        const dstd::Path real = dftu_utils_test::ok(dstd::fs::canonical(root));
        const dstd::String staged =
            dstd::fmt<".new-{:016x}-AbC123">(dstd::hash::xxh3_64(real.str()));
        dstd::Vector<dstd::Path> named{dead.dir / "0"};
        build_shard_index(make_x_trace(env, "cd", 30, 20), {}, named[0]);
        for (const dstd::String& name :
             {staged, dstd::fmt<".{}9.removed.AbC123">(staged),
              dstd::String(".run-gone.removed.AbC123")}) {
            named.push_back(shards / name);
            build_shard_index(make_x_trace(env, "cn", 30, 20), {},
                              named.back());
        }
        dftu_utils_test::ok(views::write_shard_set(root, named));
        const auto next = dftu_utils_test::ok(views::start_shard_run(root));
        for (const dstd::Path& shard : named)
            CHECK_MESSAGE(
                dstd::fs::exists(trace::index::store_dir(shard)).value(),
                shard.str());
        CHECK(dstd::fs::lstat(latest).has_value());
    }

    TEST_CASE("a discard never follows a link that it finds in a run") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path run = trace::index::shards_dir(root) / "run-old";
        const dstd::Path a = make_x_trace(env, "lk", 30, 20);
        const dstd::Path elsewhere = env.dir() / "kept" / ".dftindex";
        const dstd::Path plain = run / "0";
        build_shard_index(a, {}, elsewhere);
        build_shard_index(a, {}, plain);
        for (const dstd::Path& index : {elsewhere, plain})
            dftu_utils_test::ok(trace::index::close_root(index).get());
        const auto held = data_files_below(elsewhere);
        REQUIRE_FALSE(held.empty());
        dstd::Path link = run / "1";
        dstd::Path to = elsewhere;
        const dstd::Path part =
            trace::index::rollups_dir(env.dir() / "other" / ".dftindex");
        REQUIRE(dstd::fs::create_directories(part).has_value());
        SUBCASE("to an index") {}
        SUBCASE("to an index with no store") {
            to = dstd::Path(part.view().parent());
        }
        SUBCASE("to a store") {
            REQUIRE(dstd::fs::create_directories(link).has_value());
            link = trace::index::store_dir(link);
            to = trace::index::store_dir(elsewhere);
        }
        REQUIRE(::symlink(to.c_str(), link.c_str()) == 0);

        dftu_utils_test::ok(views::discard_shard_run(root, run));
        // The cleanup ran, since it took the shard that is a plain folder.
        CHECK_FALSE(dstd::fs::exists(plain).value());
        CHECK(dstd::fs::lstat(link).has_value());
        CHECK(dstd::fs::exists(part).value());
        CHECK(data_files_below(elsewhere) == held);
        CHECK(indexed_files(elsewhere, dstd::Vector<dstd::Path>{a}).size() ==
              1);
    }

    TEST_CASE("a discard of a set keeps a store that a link leads to") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        const dstd::Path elsewhere = env.dir() / "kept" / ".dftindex";
        build_shard_index(make_x_trace(env, "ls", 30, 20), {}, elsewhere);
        dftu_utils_test::ok(trace::index::close_root(elsewhere).get());
        const auto held = data_files_below(elsewhere);
        REQUIRE(dstd::fs::create_directories(shard).has_value());
        REQUIRE(::symlink(trace::index::store_dir(elsewhere).c_str(),
                          trace::index::store_dir(shard).c_str()) == 0);
        const dstd::Path named[] = {shard};
        dftu_utils_test::ok(views::write_shard_set(root, named));
        dftu_utils_test::ok(views::discard_shard_set(root));
        CHECK_FALSE(
            dstd::fs::exists(trace::index::shard_manifest_path(root)).value());
        CHECK(data_files_below(elsewhere) == held);
    }

    TEST_CASE("only a shard of a run makes a set unfinished") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shards = trace::index::shards_dir(root);
        const dstd::Path named[] = {shards / "december" / "0"};
        build_shard_index(make_x_trace(env, "ol", 30, 20), {}, named[0]);
        dftu_utils_test::ok(views::write_shard_set(root, named));
        CHECK_FALSE(dftu_utils_test::ok(views::has_unfinished_run(root)));
        dftu_utils_test::ok(views::write_shard_set(root, named));
        const auto run = dftu_utils_test::ok(views::start_shard_run(root));
        const dstd::Path open[] = {run.dir / "0"};
        build_shard_index(make_x_trace(env, "om", 30, 20), {}, open[0]);
        dftu_utils_test::ok(views::write_shard_set(root, open));
        CHECK(dftu_utils_test::ok(views::has_unfinished_run(root)));

        // A merge that ended halfway may have named a run with no lock.
        const dstd::Path other = env.dir() / "other" / ".dftindex";
        const dstd::Path lockless[] = {trace::index::shards_dir(other) /
                                       "run-december" / "0"};
        build_shard_index(make_x_trace(env, "on", 30, 20), {}, lockless[0]);
        dftu_utils_test::ok(views::write_shard_set(other, lockless));
        CHECK(dftu_utils_test::ok(views::has_unfinished_run(other)));
        CHECK_FALSE(views::write_shard_set(other, lockless).has_value());
    }

    TEST_CASE("a shards folder that cannot be resolved is an error") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        REQUIRE(dstd::fs::create_directories(root).has_value());
        const dstd::Path shards = trace::index::shards_dir(root);
        REQUIRE(::symlink("shards", shards.c_str()) == 0);
        CHECK_FALSE(views::has_unfinished_run(root).has_value());
        CHECK_FALSE(views::start_shard_run(root).has_value());
    }

    // Each folder is what a call leaves when it dies at one step.
    TEST_CASE("the next call removes the half made folders of a run") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const auto live = dftu_utils_test::ok(views::start_shard_run(root));
        const dstd::Path real = dftu_utils_test::ok(dstd::fs::canonical(root));
        CHECK(dftu_utils_test::ok(dstd::fs::read_file(live.dir / ".lock")) ==
              real.str());
        const dstd::Path shards = trace::index::shards_dir(root);
        const dstd::Path mine = shards / dstd::fmt<".new-{:016x}-AbC123">(
                                             dstd::hash::xxh3_64(real.str()));
        const dstd::Path other = shards / ".new-0123456789abcdef-AbC123";
        const dstd::Path staged = shards / ".run-gone.stage.AbC123";
        const dstd::Path removed = shards / ".run-gone.removed.AbC123";
        for (const dstd::Path& left : {mine, other, staged, removed / "tree"})
            REQUIRE(dstd::fs::create_directories(left).has_value());

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 0);
        for (const dstd::Path& gone : {mine, staged, removed})
            CHECK_FALSE_MESSAGE(dstd::fs::exists(gone).value(), gone.str());
        CHECK(dstd::fs::exists(other).value());
        CHECK(dstd::fs::exists(live.dir).value());
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a dead run stays where another node may not see its lock") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto dead = dftu_utils_test::ok(views::start_shard_run(root));
        REQUIRE(dead.lock.close().has_value());
        for (const char* hidden :
             {"mds:/a / lustre rw,localflock 0 0\n",
              "srv:/a / nfs rw,nolock 0 0", "gpfs / gpfs rw 0 0\n", "\n"}) {
            dftracer::utils::common::g_mount_table.store(hidden);
            CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) ==
                  0);
            CHECK_MESSAGE(dstd::fs::exists(dead.dir).value(), hidden);
        }
        dftracer::utils::common::g_mount_table.store(
            "mds:/a / lustre rw,flock 0 0\n");
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 0);
        dftracer::utils::common::g_mount_table.store(nullptr);
        CHECK_FALSE(dstd::fs::exists(dead.dir).value());
    }

    TEST_CASE("an unseen lock keeps a run unless each writer ended") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        REQUIRE(run.lock.close().has_value());
        dftracer::utils::common::g_mount_table.store("gpfs / gpfs rw 0 0\n");
        const auto left = views::discard_shard_run(root, run.dir, false);
        const bool stays = dstd::fs::exists(run.dir / ".lock").value();
        const auto ended = views::discard_shard_run(root, run.dir, true);
        dftracer::utils::common::g_mount_table.store(nullptr);
        CHECK(left.has_value());
        CHECK(stays);
        CHECK(ended.has_value());
        CHECK(shards_are_gone(root));
    }

    // NFS keeps the name of an open file, so an open lock keeps the folder.
    TEST_CASE("a run goes with its lock closed and under another name") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto run = dftu_utils_test::ok(views::start_shard_run(root));
        ProbeState& state = probe_state();
        state.file = run.dir;
        state.changed = 0;
        state.other = dftu_utils_test::ok(dstd::File::open(
            run.dir / ".lock", {.access = dstd::Access::ReadWrite}));
        REQUIRE(run.lock.close().has_value());
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point !=
                    dftracer::utils::store::internal::FencePoint::TreeLocked)
                    return;
                ProbeState& seen = probe_state();
                const auto named = dstd::fs::exists(seen.file);
                const auto free = seen.other.try_lock();
                if (named.has_value() && !*named && free.has_value() && *free)
                    ++seen.changed;
            });
        const auto gone = views::discard_shard_run(root, run.dir);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK(gone.has_value());
        CHECK(state.changed == 1);
        CHECK(shards_are_gone(root));
        CHECK(state.other.close().has_value());
    }

    TEST_CASE("a manifest that cannot be removed fails the merge") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "mr", 30, 20);
        const dstd::Vector<dstd::Path> files{a};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const auto shards = build_shards_under(root, files);
        const dstd::Path manifest = trace::index::shard_manifest_path(root);
        const auto text = dftu_utils_test::ok(dstd::fs::read_file(manifest));
        probe_state().file = manifest;
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point !=
                    dftracer::utils::store::internal::FencePoint::AdoptMoved)
                    return;
                const dstd::Path& path = probe_state().file;
                dstd::fs::remove(path).discard();
                dstd::fs::create_directories(path / "full").discard();
            });
        const auto refused = views::consolidate_shard_set(root);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK_FALSE(refused.has_value());
        CHECK(dstd::fs::exists(shards[0]).value());

        REQUIRE(dstd::fs::remove_all(manifest).has_value());
        REQUIRE(dstd::fs::write_file(manifest, text).has_value());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        CHECK(indexed_files(root, files).size() == 1);
    }
#endif

    TEST_CASE("a late merge keeps the longer index of a file") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "lm", "read", 300, 1000);
        const dstd::Path tail = make_named_trace(env, "lt", "write", 200, 9000);
        const dstd::Path b = make_named_trace(env, "lb", "open", 100, 1000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(a, {}, shard);
        build_shard_index(b, {}, shard);
        // The root has no copy of this extension, so nothing clashes there.
        put_plugin_copy(shard, a);
        const auto added = dftu_utils_test::ok(dstd::fs::read_file(tail));
        REQUIRE(dstd::fs::append_file(a, added).has_value());
        build_shard_index(a, {}, root);
        const std::size_t members = member_count(root, a);
        const dstd::Path named[] = {shard};

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, named)) ==
              2);
        CHECK(shards_are_gone(root));
        const dstd::Vector<dstd::Path> files{a, b};
        CHECK(indexed_files(root, files).size() == 2);
        CHECK(member_count(root, a) == members);
        CHECK_FALSE(holds_plugin_copy(root, a));
        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& file : files) build_shard_index(file, {}, single);
        CHECK(rows_of(files, root, by_name_count_sum) ==
              rows_of(files, single, by_name_count_sum));
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a late merge with another config keeps the config of the root") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "ca", "read", 300, 1000);
        const dstd::Path tail = make_named_trace(env, "ct", "write", 200, 9000);
        const dstd::Path b =
            make_named_trace(env, "cb", "open", 100, 900000000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        const auto other = windows_of(1000000);
        std::size_t files = 1;
        bool clears = false;
        dstd::Optional<trace::index::schemas::dft::agg::AggregationConfig> own;
        build_shard_index(a, other, shard);
        SUBCASE("one shorter and one new file") {
            build_shard_index(b, other, shard);
            files = 2;
            own = windows_of(5000000);
        }
        SUBCASE("only a shorter file, of the same config") { own = other; }
        SUBCASE("only a shorter file, and no config in the root") {}
        SUBCASE("only a shorter file, and a config that the shard cleared") {
            clears = true;
            own = other;
        }
        SUBCASE("a new file too, and a config that the shard cleared") {
            clears = true;
            build_shard_index(b, other, shard);
            files = 2;
            own = other;
        }
        if (clears) {
            using namespace trace::index::schemas::dft::agg;
            dftu_utils_test::ok(tier::clear(
                dftu_utils_test::ok(trace::index::Index::open(shard))));
            dftu_utils_test::ok(trace::index::close_root(shard).get());
        }
        const auto added = dftu_utils_test::ok(dstd::fs::read_file(tail));
        REQUIRE(dstd::fs::append_file(a, added).has_value());
        const dstd::Path single = env.dir() / "single" / ".dftindex";
        build_shard_index(a, other, single);
        if (own) {
            build_shard_index(a, *own, root);
        } else {
            const auto stat = index_snapshot(single).file(a.str())->stat();
            auto index = dftu_utils_test::ok(trace::index::Index::open(root));
            auto build = dftu_utils_test::ok(index.build(a.str(), stat));
            build.finish(trace::index::store::IndexExtension::Members, 0);
            dftu_utils_test::ok(build.commit().get());
        }
        const auto before = meta_of(root);
        const dstd::Path named[] = {shard};

        probe_state().adopts = 0;
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point ==
                    dftracer::utils::store::internal::FencePoint::AdoptHeld)
                    ++probe_state().adopts;
            });
        const auto merged = views::consolidate_shard_set(root, named);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK(dftu_utils_test::ok(merged) == files);
        // The look that finds the clash, and the one round that settles it.
        CHECK(probe_state().adopts == 2);
        CHECK(shards_are_gone(root));
        CHECK(meta_of(root) == before);
        CHECK(before.first.has_value() == own.has_value());
        const auto held = dftu_utils_test::ok(index_snapshot(root).files());
        CHECK(held.size() == files);
    }

    TEST_CASE("a shard with no file never replaces the config of the root") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        using namespace trace::index::schemas::dft::agg;
        const dstd::Path a = make_x_trace(env, "ea", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        const auto put_meta = [](dstd::PathView at, std::uint64_t interval_us) {
            auto index = dftu_utils_test::ok(trace::index::Index::open(at));
            dftu_utils_test::ok(tier::write_config(
                index, tier::make_config(windows_of(interval_us))));
            dftu_utils_test::ok(tier::write_time_bounds(index, {7, 900}));
        };
        put_meta(shard, 1000000);
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        const auto brought = meta_of(shard);
        REQUIRE(brought.first.has_value());
        REQUIRE(brought.second.has_value());

        bool has_file = true;
        // Nothing is lost when the root has none, so it takes that one.
        bool takes = false;
        SUBCASE("another config") {
            build_shard_index(a, windows_of(5000000), root);
        }
        SUBCASE("a config that the shard cleared") {
            build_shard_index(a, windows_of(5000000), root);
            dftu_utils_test::ok(tier::clear(
                dftu_utils_test::ok(trace::index::Index::open(shard))));
            dftu_utils_test::ok(trace::index::close_root(shard).get());
        }
        SUBCASE("the same config") {
            build_shard_index(a, windows_of(1000000), root);
        }
        SUBCASE("no config") {
            takes = true;
            const dstd::Path single = env.dir() / "single" / ".dftindex";
            build_shard_index(a, {}, single);
            const auto stat = index_snapshot(single).file(a.str())->stat();
            auto index = dftu_utils_test::ok(trace::index::Index::open(root));
            auto build = dftu_utils_test::ok(index.build(a.str(), stat));
            build.finish(trace::index::store::IndexExtension::Members, 0);
            dftu_utils_test::ok(build.commit().get());
        }
        SUBCASE("a root with no file") {
            has_file = false;
            takes = true;
            SUBCASE("and no store") {}
            SUBCASE("and another config") { put_meta(root, 5000000); }
        }
        const auto before = meta_of(root);
        const dstd::Path named[] = {shard};

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, named)) ==
              0);
        CHECK(shards_are_gone(root));
        CHECK(meta_of(root) == (takes ? brought : before));
        CHECK(dftu_utils_test::ok(index_snapshot(root).files()).size() ==
              (has_file ? 1 : 0));
    }

    TEST_CASE("a merge takes no bounds of the config that it replaces") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        using namespace trace::index::schemas::dft::agg;
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(make_x_trace(env, "ra", 30, 20), windows_of(1000000),
                          root);
        const dstd::Path b = make_x_trace(env, "rb", 30, 20);
        const auto put_config = [&](std::uint64_t interval_us) {
            auto index = dftu_utils_test::ok(trace::index::Index::open(shard));
            dftu_utils_test::ok(tier::write_config(
                index, tier::make_config(windows_of(interval_us))));
        };
        bool is_same = false;
        SUBCASE("that the shard dropped") {
            build_shard_index(b, windows_of(1000000), shard);
            dftu_utils_test::ok(tier::clear(
                dftu_utils_test::ok(trace::index::Index::open(shard))));
            put_config(5000000);
        }
        SUBCASE("that the shard never wrote") {
            const dstd::Path single = env.dir() / "single" / ".dftindex";
            build_shard_index(b, {}, single);
            const auto stat = index_snapshot(single).file(b.str())->stat();
            auto index = dftu_utils_test::ok(trace::index::Index::open(shard));
            auto build = dftu_utils_test::ok(index.build(b.str(), stat));
            build.finish(trace::index::store::IndexExtension::Members, 0);
            dftu_utils_test::ok(build.commit().get());
            put_config(5000000);
        }
        SUBCASE("but keeps those of the same config") {
            is_same = true;
            build_shard_index(b, windows_of(1000000), shard);
            dftu_utils_test::ok(tier::clear(
                dftu_utils_test::ok(trace::index::Index::open(shard))));
            put_config(1000000);
        }
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        const auto before = meta_of(root);
        const auto brought = meta_of(shard);
        REQUIRE(meta_of(root).second.has_value());
        REQUIRE_FALSE(brought.second.has_value());
        const dstd::Path named[] = {shard};
        dftu_utils_test::ok(views::consolidate_shard_set(root, named));
        CHECK(meta_of(root) == (is_same ? before : brought));
    }

    TEST_CASE("a merge never removes a shard that cannot be read") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(make_x_trace(env, "da", 30, 20), {}, root);
        build_shard_index(make_x_trace(env, "db", 30, 20), {}, shard);
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        const auto held = data_files_below(shard);
        REQUIRE(held.size() == 1);
        const dstd::Path file(held.begin()->first);
        const auto size = static_cast<std::size_t>(held.begin()->second);
        SUBCASE("cut to no byte") {
            dftu_utils_test::ok(dstd::fs::write_file(file, ""));
        }
        SUBCASE("cut in the middle") {
            const auto bytes = dftu_utils_test::ok(dstd::fs::read_file(file));
            dftu_utils_test::ok(dstd::fs::write_file(
                file, dstd::StringView(bytes).substr(0, size / 2)));
        }
        SUBCASE("overwritten") {
            dftu_utils_test::ok(
                dstd::fs::write_file(file, dstd::String(size, 'x')));
        }
        const auto cut = data_files_below(shard);
        const dstd::Path named[] = {shard};
        CHECK_FALSE(views::consolidate_shard_set(root, named).has_value());
        CHECK(data_files_below(shard) == cut);
    }

    TEST_CASE("a merge never removes a shard that is not closed") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(make_x_trace(env, "oa", 30, 20), {}, root);
        auto writer = dftu_utils_test::ok(trace::index::Index::open(shard));
        using namespace trace::index::schemas::dft::agg;
        dftu_utils_test::ok(
            tier::write_config(writer, tier::make_config(windows_of(1000000))));
        const auto held = data_files_below(shard);
        REQUIRE_FALSE(held.empty());
        const dstd::Path named[] = {shard};
        CHECK_FALSE(views::consolidate_shard_set(root, named).has_value());
        CHECK(data_files_below(shard) == held);
    }

    TEST_CASE("a merge into another root skips a shard that lost its files") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "sa", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path named[] = {trace::index::shard_root(root, 0)};
        build_shard_index(a, windows_of(1000000), named[0]);
        dftu_utils_test::ok(views::write_shard_set(root, named));
        auto shard = dftu_utils_test::ok(trace::index::Index::open(named[0]));
        dftu_utils_test::ok(shard.remove(a.str()).get());
        const dstd::Path out = env.dir() / "out";
        const dstd::Path into = determine_index_path("x", out);
        build_shard_index(a, windows_of(5000000), into);
        const auto before = meta_of(into);
        CHECK(dftu_utils_test::ok(views::merge_shard_set(root, out)) == 0);
        CHECK(meta_of(into) == before);
    }

    TEST_CASE("a merge that cannot link a file changes nothing") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "hl", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(a, {}, shard);
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        const auto held = data_files_below(shard);
        const dstd::Path named[] = {shard};
        dftracer::utils::store::internal::set_data_move_support(4);
        const auto refused = views::consolidate_shard_set(root, named);
        dftracer::utils::store::internal::set_data_move_support(0);
        CHECK_FALSE(refused.has_value());
        CHECK(data_files_below(shard) == held);
        CHECK(data_files_below(trace::index::store_dir(root)).empty());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 1);
        CHECK(shards_are_gone(root));
    }
#endif

    TEST_CASE("a shard named twice counts its files once") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "na", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(a, {}, shard);
        const dstd::Path twice[] = {shard, shard / ".." / "0"};
        const auto once = ShardedView::from_shard_dirs({shard});
        const auto both = ShardedView::from_shard_dirs({twice[0], twice[1]});
        CHECK(canon_rows(dftu_utils_test::ok(
                  both.aggregate(by_cat_count_sum).get())) ==
              canon_rows(
                  dftu_utils_test::ok(once.aggregate(by_cat_count_sum).get())));
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, twice)) ==
              1);
    }

    TEST_CASE("the next call removes the run of a dead call only") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_x_trace(env, "ra", 30, 20);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        auto dead = dftu_utils_test::ok(views::start_shard_run(root));
        auto live = dftu_utils_test::ok(views::start_shard_run(root));
        auto pending = dftu_utils_test::ok(views::start_shard_run(root));
        auto orphan = dftu_utils_test::ok(views::start_shard_run(root));
        const auto task =
            dftu_utils_test::ok(views::hold_shard_run(orphan.dir));
        const dstd::Path no_proof = trace::index::shards_dir(root) / "run-old";
        REQUIRE(dstd::fs::create_directories(no_proof / "0").has_value());
        build_shard_index(a, {}, dead.dir / "0");
        build_shard_index(a, {}, pending.dir / "0");
        const dstd::Path named[] = {pending.dir / "0"};
        dftu_utils_test::ok(views::write_shard_set(root, named));
        for (views::ShardRun* ended : {&dead, &pending, &orphan})
            REQUIRE(ended->lock.close().has_value());

        const auto next = dftu_utils_test::ok(views::start_shard_run(root));
        CHECK_FALSE(dstd::fs::exists(dead.dir).value());
        for (const dstd::Path& kept :
             {live.dir, orphan.dir, no_proof, next.dir, named[0]})
            CHECK_MESSAGE(dstd::fs::exists(kept).value(), kept.str());
        dftu_utils_test::expect_error(views::hold_shard_run(dead.dir),
                                      dftracer::utils::common::ErrorCode::Io);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 1);
        CHECK_FALSE(dstd::fs::exists(pending.dir).value());
        REQUIRE(live.lock.close().has_value());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root, {})) == 0);
        CHECK_FALSE(dstd::fs::exists(live.dir).value());
        CHECK(dstd::fs::exists(orphan.dir).value());
    }

    // A shard that cannot be listed keeps the manifest and the shards, and the
    // next call completes the merge without a rebuild.
    TEST_CASE("a failed merge keeps the shards for a retry") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path a = make_x_trace(env, "fa", 30, 20);
        dstd::Path b = make_x_trace(env, "fb", 10, 40);
        const dstd::Vector<dstd::Path> files{a, b};

        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Vector<dstd::Path> shards = build_shards_under(root, files);

        // A regular file where the second shard's store belongs, so listing it
        // fails whatever user the merge runs as.
        const dstd::Path store_b =
            dftracer::utils::trace::index::store_dir(shards[1]);
        const dstd::Path held = dftu_utils_test::with_suffix(store_b, ".held");
        // Close shard 1's store first, so the store that moves is a closed one.
        trace::index::release_root(shards[1]);
        REQUIRE(dstd::fs::rename(store_b, held).has_value());
        {
            dftu_utils_test::FileOut ofs(store_b);
            ofs << "not a store";
        }

        CHECK_FALSE(views::consolidate_shard_set(root).has_value());
        CHECK(dftu_utils_test::ok(
                  trace::index::store::read_shard_manifest(root.str()))
                  .has_value());
        CHECK(dstd::fs::exists(shards[0]).value());
        CHECK(dstd::fs::exists(shards[1]).value());
        std::size_t moved = 0;
        for (const auto& entry : dftu_utils_test::list_dir(
                 dftracer::utils::trace::index::store_dir(root.str()))) {
            if (entry.path.view().extension() == ".dfs") ++moved;
        }
        CHECK(moved == 1);

        dstd::fs::remove(store_b).discard();
        REQUIRE(dstd::fs::rename(held, store_b).has_value());

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 2);
        CHECK_FALSE(dftu_utils_test::ok(
                        trace::index::store::read_shard_manifest(root.str()))
                        .has_value());
        CHECK_FALSE(dstd::fs::exists(
                        dftracer::utils::trace::index::shards_dir(root.str()))
                        .value());
        CHECK(indexed_files(root, files).size() == 2);
        dftu_utils_test::expect_error(views::consolidate_shard_set(root),
                                      dftracer::utils::common::ErrorCode::Io);
    }

    // The root indexed the file first with other chunks, so the shard's
    // members differ: the shard is the newer build and wins whole.
    TEST_CASE("a shard replaces an older index of its file in the root") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "ra", "read", 20000, 1000);
        const dstd::Vector<dstd::Path> files{a};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root, 32 * 1024);
        put_plugin_copy(root, a);
        REQUIRE(holds_plugin_copy(root, a));
        REQUIRE(member_count(root, a) > 1);
        build_shards_under(root, files);
        const std::size_t shard_members =
            member_count(trace::index::shard_root(root, 0), a);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        CHECK(member_count(root, a) == shard_members);
        // The copy describes chunks that are gone, as after a rebuild.
        CHECK_FALSE(holds_plugin_copy(root, a));
        CHECK(indexed_files(root, files).size() == 1);

        const dstd::Path single = env.dir() / "single" / ".dftindex";
        build_shard_index(a, {}, single);
        CHECK(rows_of(files, root, by_name_count_sum) ==
              rows_of(files, single, by_name_count_sum));
    }

    TEST_CASE("a shard with other aggregation windows replaces the tier") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "wa", "read", 4000, 1000);
        const dstd::Vector<dstd::Path> files{a};
        const auto fine = windows_of(1000000);
        const auto coarse = windows_of(10000000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, fine, root);
        put_plugin_copy(root, a);
        build_shards_under(root, files, coarse);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        const auto snapshot = index_snapshot(root);
        const auto file = snapshot.file(a.str());
        REQUIRE(file.has_value());
        CHECK(snapshot.extension(
                  *file, trace::index::store::IndexExtension::Agg,
                  coarse.params_hash()) == trace::index::Freshness::Current);
        const auto config = dftu_utils_test::ok(
            trace::index::schemas::dft::agg::tier::read_config(snapshot));
        REQUIRE(config.has_value());
        CHECK(config->params_hash == coarse.params_hash());
        // The chunks are the same, so the other copies stay valid.
        CHECK(holds_plugin_copy(root, a));

        const dstd::Path single = env.dir() / "single" / ".dftindex";
        build_shard_index(a, coarse, single);
        dstd::fs::remove(a).discard();
        CHECK(rows_of(files, root, by_name_count_sum) ==
              rows_of(files, single, by_name_count_sum));
    }

    // Each shard covers another time range, so the index-wide bounds differ
    // and become the union, as one build of every file writes them.
    TEST_CASE("shards of new files join a root that already holds files") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "na", "read", 300, 1000);
        const dstd::Path b =
            make_named_trace(env, "nb", "write", 200, 50000000);
        const dstd::Path c =
            make_named_trace(env, "nc", "open", 100, 900000000);
        const dstd::Vector<dstd::Path> files{a, b, c};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root);
        const dstd::Vector<dstd::Path> added{b, c};
        build_shards_under(root, added);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 2);
        CHECK(shards_are_gone(root));
        CHECK(indexed_files(root, files).size() == 3);

        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& f : files) build_shard_index(f, {}, single);
        const auto bounds = [](dstd::PathView at) {
            return dftu_utils_test::ok(
                trace::index::schemas::dft::agg::tier::read_time_bounds(
                    index_snapshot(at)));
        };
        const auto merged = bounds(root);
        const auto expected = bounds(single);
        REQUIRE(merged.has_value());
        REQUIRE(expected.has_value());
        CHECK(merged->min_bucket == expected->min_bucket);
        CHECK(merged->max_bucket == expected->max_bucket);
        const auto want = rows_of(files, single, by_name_count_sum);
        CHECK(want.size() == 3);
        CHECK(rows_of(files, root, by_name_count_sum) == want);
        // The merged root takes one more build.
        const dstd::Path d = make_named_trace(env, "nd", "close", 50, 2000);
        build_shard_index(d, {}, root);
        CHECK(rows_of(dstd::Vector<dstd::Path>{d}, root, by_name_count_sum)
                  .size() == 1);
    }

    TEST_CASE("a shard whose writer is open is refused and changes nothing") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "oa", "read", 4000, 1000);
        const dstd::Vector<dstd::Path> files{a};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root, 32 * 1024);
        const auto before = member_count(root, a);
        const auto shards = build_shards_under(root, files);
        trace::index::release_root(shards[0]);
        auto held = dftu_utils_test::ok(dftracer::utils::store::Store::open(
            trace::index::store_dir(shards[0])));
        dftracer::utils::store::NamespaceSpec spec;
        spec.name = "dftu.test.held";
        const auto ns = dftu_utils_test::ok(held.ns(spec));
        auto batch =
            held.batch(ns, dftracer::utils::store::ScopeKey::file("/held"));
        batch.put(dstd::ByteView("k"), dstd::ByteView("v"));
        dftu_utils_test::ok(held.commit(std::move(batch)).get());

        auto refused = views::consolidate_shard_set(root);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().message().find("is not closed") !=
              dstd::StringView::npos);
        CHECK(member_count(root, a) == before);
        CHECK(dstd::fs::exists(shards[0]).value());

        dftu_utils_test::ok(held.close().get());
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
    }

#if DFTRACER_UTILS_TEST_PROBES
    // The copies of the shard are in the root and its files are not: the next
    // call finds equal scopes and moves them.
    TEST_CASE("a merge that fails after the copy completes on a retry") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "xa", "read", 4000, 1000);
        const dstd::Vector<dstd::Path> files{a};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root, 32 * 1024);
        const auto shards = build_shards_under(root, files);
        const auto want = rows_of(files, root, by_name_count_sum);

        dftracer::utils::store::internal::fail_data_move(1);
        CHECK_FALSE(views::consolidate_shard_set(root).has_value());
        dftracer::utils::store::internal::fail_data_move(0);
        CHECK(dftu_utils_test::ok(
                  trace::index::store::read_shard_manifest(root.str()))
                  .has_value());
        CHECK(dstd::fs::exists(shards[0]).value());
        CHECK(rows_of(files, root, by_name_count_sum) == want);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        CHECK(rows_of(files, root, by_name_count_sum) == want);
    }
#endif

    TEST_CASE("shards whose string ids clash keep their own names") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "ia", "read", 300, 1000);
        const dstd::Path b = make_named_trace(env, "ib", "write", 200, 1000);
        const dstd::Path c = make_named_trace(env, "ic", "open", 100, 1000);
        const dstd::Vector<dstd::Path> pair{a, b};
        const dstd::Vector<dstd::Path> files{a, b, c};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const auto shards = build_shards_under(root, pair);
        REQUIRE(ids_clash(texts_in(shards[0], a), texts_in(shards[1], b)));
        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& f : files) build_shard_index(f, {}, single);

        dstd::Path merged_out = env.dir() / "merged";
        dftu_utils_test::ok(views::merge_shard_set(root, merged_out));
        const dstd::Path merged = determine_index_path("x", merged_out);
        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 2);
        // The merged root takes one more aggregated build.
        build_shard_index(c, {}, root);

        // No scan can answer without the traces.
        for (const auto& f : files) dstd::fs::remove(f).discard();
        const auto want = rows_of(files, single, by_name_count_sum);
        CHECK(want.size() == 3);
        CHECK(rows_of(files, root, by_name_count_sum) == want);
        CHECK(rows_of(pair, merged, by_name_count_sum) ==
              rows_of(pair, single, by_name_count_sum));
    }

    TEST_CASE("a merge keeps the open build of another file in the root") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "ka", "read", 20000, 1000);
        const dstd::Vector<dstd::Path> files{a};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root, 32 * 1024);
        const auto shards = build_shards_under(root, files);
        const std::size_t shard_members = member_count(shards[0], a);
        REQUIRE(member_count(root, a) != shard_members);

        const dstd::String other = "/traces/open.pfw.gz";
        auto index = dftu_utils_test::ok(trace::index::Index::open(root));
        auto build = dftu_utils_test::ok(
            index.build(other, trace::index::SourceStat{1, 2, 3}));
        trace::index::put_agg_dictionary_entry(build, 4, "held");
        build.finish(trace::index::store::IndexExtension::Agg, 7);
        build.finish(trace::index::store::IndexExtension::Members, 0);
        {
            auto claim = dftu_utils_test::ok(trace::index::claim(build).get());
            dftu_utils_test::ok(claim->stage().get());
        }

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        dftu_utils_test::ok(build.commit().get());
        CHECK(member_count(root, a) == shard_members);
        CHECK(texts_in(root, dstd::PathView(other)).at(4) == "held");
    }

    TEST_CASE("a file that a shard removed leaves the root with the merge") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Equal time ranges, so the file is the only difference.
        const dstd::Path a = make_named_trace(env, "da", "read", 300, 1000);
        const dstd::Path b = make_named_trace(env, "db", "write", 300, 1000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root);
        put_plugin_copy(root, a);
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(a, {}, shard);
        build_shard_index(b, {}, shard);
        {
            auto index = dftu_utils_test::ok(trace::index::Index::open(shard));
            dftu_utils_test::ok(index.remove(a.str()).get());
        }
        const dstd::Vector<dstd::Path> shards{shard};
        dftu_utils_test::ok(views::write_shard_set(root, shards));

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        const auto snapshot = index_snapshot(root);
        CHECK_FALSE(snapshot.file(a.str()).has_value());
        CHECK(snapshot.file(b.str()).has_value());
        const auto held = dftu_utils_test::ok(snapshot.files());
        CHECK(held.size() == 1);
    }

    TEST_CASE("an abandoned build in a shard changes nothing in the root") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path a = make_named_trace(env, "ba", "read", 300, 1000);
        const dstd::Path b = make_named_trace(env, "bb", "write", 300, 1000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(a, {}, root);
        const std::size_t members = member_count(root, a);
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(b, {}, shard);
        {
            auto index = dftu_utils_test::ok(trace::index::Index::open(shard));
            auto build = dftu_utils_test::ok(
                index.build(a.str(), trace::index::SourceStat{1, 2, 3}));
            trace::index::put_agg_dictionary_entry(build, 0, "lost");
            build.finish(trace::index::store::IndexExtension::Agg, 7);
            build.finish(trace::index::store::IndexExtension::Members, 0);
            auto claim = dftu_utils_test::ok(trace::index::claim(build).get());
            dftu_utils_test::ok(claim->stage().get());
        }
        const dstd::Vector<dstd::Path> shards{shard};
        dftu_utils_test::ok(views::write_shard_set(root, shards));

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(member_count(root, a) == members);
        const dstd::Vector<dstd::Path> files{a, b};
        CHECK(indexed_files(root, files).size() == 2);
        CHECK(rows_of(files, root, by_name_count_sum).size() == 2);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a merge of other time ranges only reads the shards") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const auto files = stepped_traces(env, "tr", 3, 900000000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const auto shards = build_shards_under(root, files);
        for (const auto& shard : shards) trace::index::release_root(shard);

        ProbeState& state = probe_state();
        state.root = root;
        state.changed = 0;
        state.shards =
            data_files_below(trace::index::shards_dir(root.str()).view());
        REQUIRE(state.shards.size() == 3);
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point !=
                    dftracer::utils::store::internal::FencePoint::AdoptHeld)
                    return;
                ProbeState& seen = probe_state();
                for (const auto& [path, size] : data_files_below(
                         trace::index::shards_dir(seen.root.str()).view())) {
                    const auto known = seen.shards.find(path);
                    if (known == seen.shards.end() || known->second != size)
                        ++seen.changed;
                }
            });
        const auto merged = views::consolidate_shard_set(root);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        CHECK(dftu_utils_test::ok(merged) == 3);
        CHECK(state.changed == 0);

        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& f : files) build_shard_index(f, {}, single);
        const auto got = time_bounds_of(root);
        const auto want = time_bounds_of(single);
        CHECK(want.max_bucket > want.min_bucket);
        CHECK(got.min_bucket == want.min_bucket);
        CHECK(got.max_bucket == want.max_bucket);
        for (const auto& f : files) dstd::fs::remove(f).discard();
        const auto rows = rows_of(files, root, by_name_count_sum);
        CHECK(rows.size() == 3);
        CHECK(rows == rows_of(files, single, by_name_count_sum));
    }

    TEST_CASE("a merge that dies after its copy" * doctest::skip()) {
        fresh_process::announce();
        const auto root = common::Env::get(CRASH_ROOT_ENV);
        REQUIRE(root.has_value());
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point == dftracer::utils::store::internal::FencePoint::
                                 AdoptHeld &&
                    ++probe_state().adopts == 2)
                    std::_Exit(0);
            });
        views::consolidate_shard_set(dstd::PathView(*root)).discard();
        std::_Exit(1);
    }

    TEST_CASE("a merge that dies between two data files" * doctest::skip()) {
        fresh_process::announce();
        const auto root = common::Env::get(CRASH_ROOT_ENV);
        REQUIRE(root.has_value());
        dftracer::utils::store::internal::fail_data_move(2);
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                if (point ==
                    dftracer::utils::store::internal::FencePoint::AdoptMoved)
                    std::_Exit(0);
            });
        views::consolidate_shard_set(dstd::PathView(*root)).discard();
        std::_Exit(1);
    }

    TEST_CASE("a merge that died between two data files hides no row") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const auto files = stepped_traces(env, "cm", 1, 0);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        const dstd::Path shard = trace::index::shard_root(root, 0);
        build_shard_index(files[0], {}, shard);
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        put_plugin_copy(shard, files[0]);
        dftu_utils_test::ok(trace::index::close_root(shard).get());
        const dstd::Path named[] = {shard};
        dftu_utils_test::ok(views::write_shard_set(root, named));
        const auto rows = rows_of(files, shard, by_name_count_sum);
        const auto held = data_files_below(shard);
        REQUIRE(held.size() >= 2);
        trace::index::release_root(shard);

        ::setenv(CRASH_ROOT_ENV, root.c_str(), 1);
        const auto child =
            fresh_process::run("a merge that dies between two data files");
        ::unsetenv(CRASH_ROOT_ENV);
        REQUIRE(child.ok());
        CHECK(data_files_below(trace::index::store_dir(root)).size() == 1);
        CHECK(data_files_below(shard) == held);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        CHECK(rows_of(files, root, by_name_count_sum) == rows);
        CHECK(holds_plugin_copy(root, files[0]));
    }

    TEST_CASE("a new process finishes a merge that died after its copy") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const auto files = stepped_traces(env, "cr", 2, 900000000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(files[0], {}, root);
        const dstd::Vector<dstd::Path> added{files[1]};
        const auto shards = build_shards_under(root, added);
        const auto range = time_bounds_of(shards[0]);
        trace::index::release_root(root);
        trace::index::release_root(shards[0]);
        ::setenv(CRASH_ROOT_ENV, root.c_str(), 1);
        const auto child =
            fresh_process::run("a merge that dies after its copy");
        ::unsetenv(CRASH_ROOT_ENV);
        REQUIRE(child.ok());
        REQUIRE(dstd::fs::exists(trace::index::store_dir(shards[0])).value());
        CHECK(time_bounds_of(root).max_bucket == range.max_bucket);

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        const dstd::Path single = env.dir() / "single" / ".dftindex";
        for (const auto& f : files) build_shard_index(f, {}, single);
        const auto got = time_bounds_of(root);
        const auto want = time_bounds_of(single);
        CHECK(got.min_bucket == want.min_bucket);
        CHECK(got.max_bucket == want.max_bucket);
        CHECK(rows_of(files, root, by_name_count_sum) ==
              rows_of(files, single, by_name_count_sum));
    }

    // Another writer changes the clashing record between the look and the
    // publish of every round.
    TEST_CASE("a merge that loses every round reports the conflict") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const auto files = stepped_traces(env, "co", 2, 900000000);
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shard_index(files[0], {}, root);
        const dstd::Vector<dstd::Path> added{files[1]};
        const auto shards = build_shards_under(root, added);
        trace::index::release_root(shards[0]);

        ProbeState& state = probe_state();
        state.root = root;
        state.writes = 0;
        dftracer::utils::store::internal::set_fence_probe(
            [](dftracer::utils::store::internal::FencePoint point) {
                ProbeState& shared = probe_state();
                if (point != dftracer::utils::store::internal::FencePoint::
                                 BatchChecked ||
                    shared.busy.exchange(true))
                    return;
                dstd::Thread([&shared] {
                    auto index = trace::index::Index::open(shared.root);
                    if (!index) return;
                    const auto at = static_cast<std::uint64_t>(++shared.writes);
                    trace::index::schemas::dft::agg::tier::write_time_bounds(
                        *index, {0, at})
                        .discard();
                }).join();
                shared.busy = false;
            });
        const auto refused = views::consolidate_shard_set(root);
        dftracer::utils::store::internal::set_fence_probe(nullptr);
        REQUIRE_FALSE(refused.has_value());
        INFO(refused.error().format());
        CHECK(state.writes >= 3);
        CHECK(dftracer::utils::store::internal::is_conflict(refused.error()));
        CHECK_FALSE(
            dftracer::utils::store::internal::is_scope_clash(refused.error()));

        CHECK(dftu_utils_test::ok(views::consolidate_shard_set(root)) == 1);
        CHECK(shards_are_gone(root));
        CHECK(rows_of(files, root, by_name_count_sum).size() == 2);
    }
#endif

    TEST_CASE("other time ranges cost a merge one sync per shard") {
        constexpr int SHARDS = 4;
        struct Cost {
            std::uint64_t records = 0;
            std::uint64_t syncs = 0;
            std::size_t files = 0;
        };
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const auto cost_of = [&](dstd::StringView tag, std::uint64_t step_us) {
            const auto files = stepped_traces(env, tag, SHARDS, step_us);
            const dstd::Path root =
                env.dir() / (dstd::String(tag) + "root") / ".dftindex";
            const auto shards = build_shards_under(root, files);
            for (const auto& shard : shards) trace::index::release_root(shard);
            dftracer::utils::store::engine::io_fault::start_counting();
            const auto merged = views::consolidate_shard_set(root);
            const auto counted =
                dftracer::utils::store::engine::io_fault::stop_counting();
            CHECK(dftu_utils_test::ok(merged) == SHARDS);
            return Cost{counted.writes[static_cast<std::size_t>(
                            dftracer::utils::store::engine::io_fault::
                                WriteKind::Record)],
                        counted.syncs,
                        data_files_below(trace::index::store_dir(root)).size()};
        };
        const Cost same = cost_of("sa", 0);
        const Cost apart = cost_of("ap", 900000000);
        MESSAGE("one range: " << same.records << " records, " << same.syncs
                              << " syncs, " << same.files
                              << " data files; other ranges: " << apart.records
                              << " records, " << apart.syncs << " syncs, "
                              << apart.files << " data files");
        CHECK(same.files == SHARDS);
        // The first shard meets an empty root. Each other one writes its rows
        // and one record that publishes them.
        CHECK(apart.syncs <= same.syncs + SHARDS - 1);
        CHECK(apart.records <= same.records + 2 * (SHARDS - 1));
        CHECK(apart.files <= same.files + 1);
    }

    // No-rescan tier merge: transcode each shard's tier into one consolidated
    // index. Deleting the traces afterward proves it answers from the merged
    // tier, and the result must equal the sharded query.
    TEST_CASE("merge_shard_set builds a consolidated tier without traces") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const ShardPair sp = make_shard_pair(env, "malpha", "mbeta");
        const dstd::Path& a = sp.a;
        const dstd::Path& b = sp.b;

        dstd::Path root = env.dir() / "set";
        const dstd::Path shard_indexes[] = {sp.ia, sp.ib};
        dftu_utils_test::ok(views::write_shard_set(root, shard_indexes));

        auto configure = by_cat_count_sum;
        auto sharded = canon_from_manifest(root.str(), configure);
        REQUIRE(sharded.size() == 2);

        dstd::Path out = env.dir() / "merged";
        std::size_t n = dftu_utils_test::ok(views::merge_shard_set(
            dstd::String(root.str()), dstd::String(out.str())));
        CHECK(n == 2);

        // The tiers arrive in the new root; the shards stay where they are.
        CHECK(dftu_utils_test::ok(
                  trace::index::store::read_shard_manifest(root.str()))
                  .has_value());
        CHECK_FALSE(dftu_utils_test::ok(
                        trace::index::store::read_shard_manifest(out.str()))
                        .has_value());

        dstd::fs::remove(a).discard();
        dstd::fs::remove(b).discard();
        dstd::Path out_idx = determine_index_path("x", out);
        auto merged = canon_rows(dftu_utils_test::ok(
            configure(View::from_files({{a, out_idx}, {b, out_idx}}))
                .collect()
                .get()));
        CHECK(merged == sharded);
    }

    // The partials must reach the merged index, or a query reads the traces.
    TEST_CASE("merge_shard_set copies the aggregation partials") {
        check_merged_partials("p", {});
    }

    // A shard built with another sketch accuracy keeps its quantiles.
    TEST_CASE("merge_shard_set keeps quantiles of a non-default accuracy") {
        trace::index::schemas::dft::agg::AggregationConfig config;
        config.compute_percentiles = true;
        config.sketch_accuracy = 0.05;
        check_merged_partials("q", config);
    }

    TEST_CASE("from_manifest is an Io error when the manifest is absent") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dftu_utils_test::expect_error(
            views::ShardedView::from_manifest(
                dstd::String((env.dir() / "nope").str())),
            dftracer::utils::common::ErrorCode::Io);
    }

    TEST_CASE("from_manifest rejects a manifest with no or another version") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path root = env.dir() / "set";
        REQUIRE(dstd::fs::create_directories(root).has_value());

        {
            dftu_utils_test::FileOut ofs(root / "shards.json");
            ofs << R"({"shards":[]})";
        }
        dftu_utils_test::expect_error(
            views::ShardedView::from_manifest(dstd::String(root.str())),
            dftracer::utils::common::ErrorCode::InvalidArgument);

        trace::index::store::IndexShardManifest other;
        other.format_version =
            static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION) + 1;
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(root.str(), other));
        dftu_utils_test::expect_error(
            views::ShardedView::from_manifest(dstd::String(root.str())),
            dftracer::utils::common::ErrorCode::InvalidArgument);

        trace::index::store::IndexShardManifest current;
        current.format_version =
            static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION);
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(root.str(), current));
        CHECK(views::ShardedView::from_manifest(dstd::String(root.str()))
                  .has_value());
    }
}
