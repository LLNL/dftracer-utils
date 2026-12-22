// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/shard_manifest.h>
#include <dftracer/utils/trace/views/sharded_view.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <fstream>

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
    dstd::PathView index_dir = "") {
    dftracer::utils::trace::index::IndexerOptions options;
    options.aggregation = config;
    options.index_dir = dstd::Path(index_dir);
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
    dstd::PathView root, dstd::Span<const dstd::Path> files) {
    dstd::Vector<dstd::Path> shards;
    for (std::size_t i = 0; i < files.size(); ++i) {
        shards.emplace_back(dftracer::utils::trace::index::shard_root(root, i));
        build_shard_index(files[i], {}, shards.back());
    }
    dftu_utils_test::ok(views::write_shard_set(root, shards));
    return shards;
}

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

    TEST_CASE("replacement shards supersede an existing trace index") {
        TestEnvironment env(200);
        const dstd::Path a = make_x_trace(env, "replace_a", 30, 20);
        const dstd::Path b = make_x_trace(env, "replace_b", 10, 40);
        const dstd::Vector<dstd::Path> files{a, b};
        const dstd::Path root = env.dir() / "root" / ".dftindex";
        build_shards_under(root, files);
        REQUIRE(dftu_utils_test::ok(consolidate_shard_set(root)) == 2);
        // Several fresh shard sets start their generations at one again.
        // The destination must select every replacement, not an older copy.
        for (int reads : {3, 7, 2}) {
            REQUIRE(make_x_trace(env, "replace_a", reads, 5) == a);
            build_shards_under(root, files);
            REQUIRE(dftu_utils_test::ok(consolidate_shard_set(root)) == 2);
            CHECK(indexed_files(root, files).size() == 2);
            const auto records = dftu_utils_test::ok(
                by_cat_count(view_over_all(files, root.str()))
                    .collect_index_records()
                    .get());
            const auto counts = number_by_key(records.regular, "cat", "n");
            CHECK(counts.at("posix") == reads + 10);
            CHECK(counts.at("stdio") == 45);
        }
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
