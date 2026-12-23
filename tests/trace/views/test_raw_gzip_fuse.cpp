// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/rowset_fold.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/groupmap_oracle.h>
#include <trace/views/test_view_common.h>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <memory>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace::views::detail;
using namespace dftracer::utils::trace::index::build;
using namespace dftracer::utils::trace::index::extensions;

namespace {

ViewPlan count_plan(dstd::PathView gz, dstd::PathView idx) {
    ViewPlan plan;
    ViewFile f;
    f.file_path = dstd::Path(gz);
    f.index_path = dstd::Path(idx);
    plan.files.push_back(f);
    plan.phase = Phase::Events;  // aggregate data events, not metadata
    plan.group_by = {GroupKey::cat()};
    plan.agg = {AggSpec(AggOp::Count, "", "n")};
    return plan;
}

// FH/HH metadata (ph=4, cat "dftracer") plus data events (ph=1, POSIX/STDIO).
// The metadata must land in the row sets but NOT in a cat aggregation.
dstd::Path create_meta_trace(TestEnvironment& env) {
    dstd::Path pfw = env.dir() / "mt.pfw";
    {
        dftu_utils_test::FileOut ofs(pfw);
        ofs << R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/a.bin","value":"fh1"}})"
            << "\n";
        ofs << R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"node0","value":"hh1"}})"
            << "\n";
        for (int i = 0; i < 20; ++i)
            ofs << R"({"ph":1,"name":"read","cat":")"
                << (i % 3 ? "POSIX" : "STDIO") << R"(","pid":1,"tid":1,"ts":)"
                << (100 + i) << R"(,"dur":2,"args":{"fhash":"fh1"}})" << "\n";
    }
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 600);
    dstd::fs::remove(pfw).discard();
    return gz;
}

// The decompressed bytes of `gz`.
dstd::String gunzip_text(const dstd::Path& gz) {
    dstd::String text;
    gzFile in = gzopen(gz.c_str(), "rb");
    REQUIRE(in != nullptr);
    char buf[4096];
    int n = 0;
    while ((n = gzread(in, buf, sizeof buf)) > 0)
        text.append(buf, static_cast<std::size_t>(n));
    gzclose(in);
    return text;
}

// collect() yields a columnar DataFrame; two results are equal when they carry
// the same named columns and the same multiset of rows.
bool rows_equal(const dftracer::utils::dataframe::DataFrame& a,
                const dftracer::utils::dataframe::DataFrame& b) {
    if (a.names != b.names) return false;
    if (a.num_rows() != b.num_rows()) return false;
    for (std::size_t c = 0; c < a.columns.size(); ++c)
        if (a.columns[c].type() != b.columns[c].type()) return false;
    const auto names = dstd::to_strings(a.names);
    return sorted_row_keys(a, names) == sorted_row_keys(b, names);
}

dstd::Result<trace::index::gzip::GzipBuildArtifacts> run_gzip_build(
    dstd::PathView gz, IndexFoldDriver& driver, dstd::StringView name) {
    dstd::Optional<dstd::Result<trace::index::gzip::GzipBuildArtifacts>> built;
    dftu_utils_test::run_coro(
        [&](coro::Scope& scope) -> dftracer::utils::coro::CoroTask<void> {
            dftracer::utils::trace::index::gzip::CheckpointIndexer::VisitorList
                vl;
            vl.emplace_back(driver);
            built = co_await trace::index::gzip::build_gzip_index_artifacts(
                gz,
                dftracer::utils::trace::index::gzip::CheckpointIndexer::
                    DEFAULT_CHECKPOINT_SIZE,
                vl, &scope);
        },
        name);
    return std::move(*built);
}

trace::index::gzip::GzipBuildArtifacts drive_gzip_build(dstd::PathView gz,
                                                        IndexFoldDriver& driver,
                                                        dstd::StringView name) {
    auto built = run_gzip_build(gz, driver, name);
    REQUIRE(built.has_value());
    driver.seal();
    return std::move(*built);
}

// The row count per category of `gz` through the index at `idx`, filtered by
// `filter`.
dataframe::DataFrame count_by_cat(dstd::PathView gz, dstd::PathView idx,
                                  dstd::StringView filter) {
    return dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                   .duql(filter)
                                   .group_by({GroupKey::cat()})
                                   .agg({{AggOp::Count, "", "n"}})
                                   .collect()
                                   .get());
}

dstd::Vector<dstd::String> bootstrap_lines(dstd::PathView gz, dstd::Path idx) {
    StringSink boot;
    dftu_utils_test::ok(
        View::from_file(dstd::Path(gz), dstd::Path(idx)).sink_json(boot).get());
    return boot.lines();
}

dstd::Path build_reference_index(TestEnvironment& env, dstd::PathView gz,
                                 dstd::PathView dir) {
    dstd::Path idx = determine_index_path(gz, (env.dir() / dir).str());
    StringSink s;
    dftu_utils_test::ok(
        View::from_file(dstd::Path(gz), idx).sink_json(s).get());
    return idx;
}

dstd::Vector<dstd::String> bootstrap_lines_of(TestEnvironment& env,
                                              dstd::PathView pfw) {
    dstd::String gz = dstd::String(pfw) + ".gz";
    dftu_utils_test::compress_file_to_gzip_multimember(pfw, gz, 600);
    dstd::fs::remove(pfw).discard();
    dstd::Path idx = determine_index_path(gz, env.dir() / "ei");
    return bootstrap_lines(gz, idx);
}

}  // namespace

TEST_SUITE("RawGzipFuse") {
    // Step 3 core: one pass over an UNINDEXED gzip answers an aggregation AND
    // builds the full index (members + bloom + hash), with no prior index.
    // build_gzip_index_artifacts walks the members and decompresses once;
    // IndexFoldDriver fans that single parse to AggFold (the query) and
    // BloomFold + RowSetFold (the index).
    TEST_CASE("one raw-gzip pass fuses aggregation with the index build") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_meta_trace(env);  // FH/HH metadata + data events

        // Reference: build the index eagerly, aggregate through the normal
        // fused scan.
        const dstd::Path ref_idx = build_reference_index(env, gz, "refi");
        gmoracle::GroupMap ref;
        {
            ViewPlan rp = count_plan(gz, ref_idx);
            ensure_schema(rp);
            dstd::StringIntern intern;
            gmoracle::OracleAggFold a(rp, intern);
            std::array<Fold*, 1> folds{&a};
            ViewDefinition vd =
                dftu_utils_test::ok(make_vdef(rp, /*for_aggregation=*/true));
            dftu_utils_test::ok(fuse(rp, vd, folds, intern).get());
            ref = a.map();
        }
        REQUIRE(ref.size() == 2);  // POSIX + STDIO

        // Prototype: no index for this path. One pass builds it while
        // aggregating.
        dstd::Path idx = determine_index_path(gz, env.dir() / "onei");
        ViewPlan pp = count_plan(gz, idx);
        ensure_schema(pp);
        dstd::StringIntern intern;
        gmoracle::OracleAggFold agg(pp, intern);
        BloomFold bloom(intern);
        RowSetFold dict(
            intern,
            dftracer::utils::trace::index::indexed_rowsets(
                dftu_utils_test::ok_ref(
                    dftracer::utils::trace::index::get_schema("dftracer"))));
        std::array<Fold*, 3> folds{&agg, &bloom, &dict};
        IndexFoldDriver driver(intern, folds, dstd::Path(gz), dstd::Path(idx));

        trace::index::gzip::GzipBuildArtifacts arts =
            drive_gzip_build(gz, driver, "raw-gzip-fuse");

        // Persist the index this one pass produced.
        {
            auto logical = fileio::get_logical_path(gz);
            const auto hash = fileio::calculate_file_hash(gz);
            const auto mtime = static_cast<std::uint64_t>(
                fileio::get_file_modification_time(gz));
            const auto bytes = fileio::file_size_bytes(gz);
            auto index = dftracer::utils::trace::index::Index::open(
                dftracer::utils::trace::index::normalize_index_root(idx));
            REQUIRE(index);
            auto build = index->build(
                logical,
                dftracer::utils::trace::index::SourceStat{mtime, bytes, hash});
            REQUIRE(build);
            dftracer::utils::trace::index::gzip::persist_gzip_index_artifacts(
                *build, arts);
            dftu_utils_test::ok(bloom.write(*build));
            dftu_utils_test::ok(dict.write(*build));
            REQUIRE(build->commit().get());
        }

        // Per-consumer filtering: the aggregation from the one pass matches the
        // eager path's groups (the data-event cats), and the ph=4 metadata is
        // NOT counted as a "dftracer" group despite the folds being fed it.
        gmoracle::GroupMap proto = agg.map();
        CHECK(proto.size() == ref.size());
        for (const auto& [k, v] : ref) CHECK(proto.count(k) == 1);
        CHECK(proto.count("dftracer") == 0);  // metadata kept out of the agg

        // The index that same pass produced is complete: bloom, members, and
        // the row sets harvested from the very metadata the agg excluded.
        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        const auto rfile = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(dftu_utils_test::pruning_tier_current(snapshot, rfile));
        CHECK(!arts.members.empty());
        CHECK(dftu_utils_test::bloom_chunks(snapshot, rfile, "name") > 0);
        CHECK(dftu_utils_test::index_take(dftracer::utils::trace::index::rowset(
                                              snapshot, rfile, "files"))
                  .has_value());
    }

    // End to end through the public View API: a collect on a file with no index
    // routes through the bootstrap, so it answers the aggregation AND leaves a
    // complete bloom index behind. The eager-indexed collect never builds
    // bloom, so has_bloom_data being set is proof the bootstrap ran.
    TEST_CASE("View.collect on a first-touch file bootstraps the index") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_meta_trace(env);

        const dstd::Path ref_idx = build_reference_index(env, gz, "ri");
        auto ref = dftu_utils_test::ok(View::from_file(dstd::Path(gz), ref_idx)
                                           .group_by({GroupKey::cat()})
                                           .agg({{AggOp::Count, "", "n"}})
                                           .collect()
                                           .get());

        dstd::Path boot_idx = determine_index_path(gz, env.dir() / "bi");
        REQUIRE_FALSE(dstd::fs::exists(boot_idx).value());
        auto boot =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), boot_idx)
                                    .group_by({GroupKey::cat()})
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect()
                                    .get());

        CHECK(boot.names == ref.names);            // same group + value columns
        CHECK(boot.num_rows() == ref.num_rows());  // same groups, no metadata

        const auto snapshot = dftu_utils_test::index_snapshot(boot_idx);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(dftu_utils_test::pruning_tier_current(
            snapshot, file));  // built in that one collect pass
    }

    // A full export of a first-touch file routes through run_export's
    // bootstrap: one raw-gzip pass streams every original line to the sink
    // verbatim (both ph=4 metadata records and all data events, unlike the
    // indexed scanner which reconstructs only FH metadata) AND leaves a
    // complete bloom index behind.
    TEST_CASE("View.sink_json on a first-touch file bootstraps the data") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_meta_trace(env);  // 2 metadata + 20 data events

        dstd::Path idx = determine_index_path(gz, env.dir() / "ei");
        REQUIRE_FALSE(dstd::fs::exists(idx).value());
        StringSink boot;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .sink_json(boot)
                                .get());  // bootstrap path

        auto lines = boot.lines();
        CHECK(lines.size() == 20);
        CHECK(count_containing(lines, R"("ph":4)") == 0);
        CHECK(count_containing(lines, R"("ph":1)") == 20);

        StringSink all;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .phase(Phase::Any)
                                .sink_json(all)
                                .get());
        CHECK(all.lines().size() == 22);
        CHECK(count_containing(all.lines(), R"("name":"FH")") == 1);
        CHECK(count_containing(all.lines(), R"("name":"HH")") == 1);

        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(dftu_utils_test::pruning_tier_current(
            snapshot, file));  // index built in the dump pass
    }

    // A cancel predicate takes the streaming path, and supplied sizes skip
    // the metadata read that builds the members first.
    TEST_CASE(
        "View.sink_json with supplied sizes on a first-touch file leaves a "
        "bloom") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        std::uint64_t uncompressed = 0;
        {
            gzFile in = gzopen(gz.c_str(), "rb");
            REQUIRE(in != nullptr);
            char buf[4096];
            int n = 0;
            while ((n = gzread(in, buf, sizeof buf)) > 0)
                uncompressed += static_cast<std::uint64_t>(n);
            gzclose(in);
        }
        // The real count, from an index in another root: a supplied count is
        // a bound, so a short one would read less than the whole file.
        std::size_t count = 0;
        {
            const dstd::Path probe = determine_index_path(gz, env.dir() / "sp");
            trace::index::gzip::GzipIndexer indexer(gz, probe);
            dftu_utils_test::run_coro(
                [&](coro::Scope&) -> coro::CoroTask<void> {
                    co_await dftu_utils_test::build_indexer_async(indexer);
                });
            const auto built = dftu_utils_test::index_snapshot(probe);
            count = dftu_utils_test::ok(
                        trace::index::spans(
                            built,
                            dftu_utils_test::require_indexed_file(built, gz)))
                        .size();
        }
        REQUIRE(count > 1);
        const dstd::Path idx = determine_index_path(gz, env.dir() / "si");
        REQUIRE_FALSE(dstd::fs::exists(idx).value());
        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = uncompressed;
        f.checkpoint_count = count;
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        CHECK(out.lines().size() == 22);

        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(trace::index::extension_current(
            snapshot, file, trace::index::store::IndexExtension::Bloom));
        CHECK(dftu_utils_test::bloom_chunks(snapshot, file, "name") > 0);
    }

    // A size below the file's bounds the scan: the read the index needs
    // plans nothing past it, and a fold of that clipped scan publishes nothing.
    TEST_CASE(
        "View.sink_json with a clipped size on a first-touch file reads only "
        "the bound") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        const dstd::String text = gunzip_text(gz);
        dstd::Vector<dstd::String> bounded;
        std::size_t clip = 0;
        for (int line = 0; line < 10; ++line) {
            const std::size_t end = text.find('\n', clip);
            bounded.emplace_back(text.substr(clip, end - clip));
            clip = end + 1;
        }
        const dstd::Path idx = determine_index_path(gz, env.dir() / "ci");
        REQUIRE_FALSE(dstd::fs::exists(idx).value());
        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = clip;
        f.checkpoint_count = 1;
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        // The scan reads [0, clip) as one unit, as with no members known.
        CHECK(out.lines() == bounded);
        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        if (const auto file = dftu_utils_test::find_indexed_file(snapshot, gz))
            CHECK_FALSE(trace::index::extension_current(
                snapshot, *file, trace::index::store::IndexExtension::Bloom));
    }

    // A size with no count keeps the size as the bound: the read that fills
    // the count does not widen it.
    TEST_CASE(
        "View.sink_json with a clipped size and no count on a first-touch "
        "file reads only the bound") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        const dstd::String text = gunzip_text(gz);
        dstd::Vector<dstd::String> bounded;
        std::size_t clip = 0;
        for (int line = 0; line < 10; ++line) {
            const std::size_t end = text.find('\n', clip);
            bounded.emplace_back(text.substr(clip, end - clip));
            clip = end + 1;
        }
        const dstd::Path idx = determine_index_path(gz, env.dir() / "cz");
        REQUIRE_FALSE(dstd::fs::exists(idx).value());
        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = clip;
        f.checkpoint_count = 0;
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        CHECK(out.lines() == bounded);
        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        if (const auto file = dftu_utils_test::find_indexed_file(snapshot, gz))
            CHECK_FALSE(trace::index::extension_current(
                snapshot, *file, trace::index::store::IndexExtension::Bloom));
    }

    // On a warm file the members skip the metadata read, so the planned
    // spans are cut to the size, and the cut scan publishes nothing.
    TEST_CASE(
        "View.sink_json with a clipped size on a warm file reads only the "
        "bound") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        const dstd::String text = gunzip_text(gz);
        const dstd::Path idx = determine_index_path(gz, env.dir() / "cw");
        trace::index::gzip::GzipIndexer indexer(gz, idx);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            co_await dftu_utils_test::build_indexer_async(indexer);
        });
        const auto before = dftu_utils_test::index_snapshot(idx);
        const auto file = dftu_utils_test::require_indexed_file(before, gz);
        const auto spans =
            dftu_utils_test::ok(trace::index::spans(before, file));
        REQUIRE(spans.size() > 1);
        // A bound inside the second chunk, at a line end.
        const std::size_t clip =
            text.find('\n', spans[1].uc_offset + spans[1].uc_size / 2) + 1;
        REQUIRE(clip < spans[1].uc_offset + spans[1].uc_size);
        const dstd::StringView bounded = dstd::StringView(text).substr(0, clip);

        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = clip;
        f.checkpoint_count = spans.size();
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        CHECK(out.lines().size() == static_cast<std::size_t>(std::count(
                                        bounded.begin(), bounded.end(), '\n')));
        CHECK(out.lines().size() < 22);

        const auto after = dftu_utils_test::index_snapshot(idx);
        CHECK_FALSE(trace::index::extension_current(
            after, dftu_utils_test::require_indexed_file(after, gz),
            trace::index::store::IndexExtension::Bloom));
    }

    // A checkpoint count below the index's plans the chunks it names, as
    // before, and a fold of that partial scan publishes nothing.
    TEST_CASE(
        "View.sink_json with a short checkpoint count on a warm file reads "
        "the chunks it names") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        const dstd::String text = gunzip_text(gz);
        const dstd::Path idx = determine_index_path(gz, env.dir() / "wi");
        trace::index::gzip::GzipIndexer indexer(gz, idx);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            co_await dftu_utils_test::build_indexer_async(indexer);
        });
        const auto before = dftu_utils_test::index_snapshot(idx);
        const auto file = dftu_utils_test::require_indexed_file(before, gz);
        const auto spans =
            dftu_utils_test::ok(trace::index::spans(before, file));
        REQUIRE(spans.size() > 1);
        CHECK_FALSE(trace::index::extension_current(
            before, file, trace::index::store::IndexExtension::Bloom));

        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = text.size();
        f.checkpoint_count = 1;
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        const dstd::StringView first =
            dstd::StringView(text).substr(spans[0].uc_offset, spans[0].uc_size);
        CHECK(out.lines().size() == static_cast<std::size_t>(std::count(
                                        first.begin(), first.end(), '\n')));
        CHECK(out.lines().size() < 22);

        const auto after = dftu_utils_test::index_snapshot(idx);
        CHECK_FALSE(trace::index::extension_current(
            after, dftu_utils_test::require_indexed_file(after, gz),
            trace::index::store::IndexExtension::Bloom));
    }

    // A short count with no size keeps the count as the bound: the read
    // that fills the size does not widen it.
    TEST_CASE(
        "View.sink_json with a short checkpoint count and no size on a warm "
        "file reads the chunks it names") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = create_meta_trace(env);
        const dstd::String text = gunzip_text(gz);
        const dstd::Path idx = determine_index_path(gz, env.dir() / "wz");
        trace::index::gzip::GzipIndexer indexer(gz, idx);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            co_await dftu_utils_test::build_indexer_async(indexer);
        });
        const auto before = dftu_utils_test::index_snapshot(idx);
        const auto file = dftu_utils_test::require_indexed_file(before, gz);
        const auto spans =
            dftu_utils_test::ok(trace::index::spans(before, file));
        REQUIRE(spans.size() > 1);

        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        f.uncompressed_size = 0;
        f.checkpoint_count = 1;
        StringSink out;
        dftu_utils_test::ok(View::from_files({f})
                                .phase(Phase::Any)
                                .cancel_when([] { return false; })
                                .sink_json(out)
                                .get());
        const dstd::StringView first =
            dstd::StringView(text).substr(spans[0].uc_offset, spans[0].uc_size);
        CHECK(out.lines().size() == static_cast<std::size_t>(std::count(
                                        first.begin(), first.end(), '\n')));
        CHECK(out.lines().size() < 22);

        const auto after = dftu_utils_test::index_snapshot(idx);
        CHECK_FALSE(trace::index::extension_current(
            after, dftu_utils_test::require_indexed_file(after, gz),
            trace::index::store::IndexExtension::Bloom));
    }

    // A metadata record whose string holds a bad byte is still a metadata
    // record, so the dump drops it.
    TEST_CASE("View.sink_json drops a metadata record with a bad byte") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "badmeta.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << dstd::String(
                       "{\"name\":\"FH\",\"cat\":\"dftracer\",\"pid\":1,"
                       "\"tid\":1,\"ph\":4,\"args\":{\"name\":"
                       "\"/a\xffz\",\"value\":\"fh1\"}}")
                << "\n"
                << dstd::String(
                       "{\"name\":\"HH\",\"cat\":\"dftracer\",\"pid\":1,"
                       "\"tid\":1,\"ph\":4,\"args\":{\"name\":"
                       "\"n\tm\",\"value\":\"hh1\"}}")
                << "\n";
            for (int i = 0; i < 5; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                    << (100 + i) << R"(,"dur":2,"args":{"fhash":"fh1"}})"
                    << "\n";
        }
        const auto lines = bootstrap_lines_of(env, pfw);
        CHECK(lines.size() == 5);
        CHECK(count_containing(lines, R"("ph":4)") == 0);
    }

    TEST_CASE(
        "View.sink_json keeps data lines with a huge number, a bad escape or "
        "bad bytes and drops the metadata ones") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "refused.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/a\q","value":"fh1","n":1e400}})"
                << "\n"
                << R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"h","value":"hh1","n":123456789012345678901234567890}})"
                << "\n"
                << R"({"ph":1,"name":"a","cat":"P","pid":1,"tid":1,"ts":100,"dur":5,"args":{"x":1e400}})"
                << "\n"
                << R"({"ph":1,"name":"b\q","cat":"P","pid":1,"tid":1,"ts":110,"dur":5})"
                << "\n"
                << dstd::String(
                       "{\"ph\":1,\"name\":\"c\xff"
                       "d\",\"cat\":\"P\",\"pid\":1,\"tid\":1,\"ts\":120,"
                       "\"dur\":5}")
                << "\n"
                << R"({"ph":1,"name":"d","cat":"P","pid":1,"tid":1,"ts":130,"dur":5,"args":{"n":123456789012345678901234567890}})"
                << "\n";
        }
        const auto lines = bootstrap_lines_of(env, pfw);
        CHECK(lines.size() == 4);
        CHECK(count_containing(lines, R"("ph":4)") == 0);
        CHECK(count_containing(lines, R"("name":"b\q")") == 1);
    }

    // A filtered first-touch aggregation whose predicate names only
    // POD-evaluable fields (cat here) now takes the bootstrap: it applies the
    // filter in the one pass AND leaves a complete index behind. Correctly
    // filtered (1 group, POSIX), not the bootstrap's unfiltered 2.
    TEST_CASE("a POD-evaluable filtered first-touch aggregation bootstraps") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_meta_trace(env);  // cats POSIX + STDIO

        const dstd::Path ref_idx = build_reference_index(env, gz, "fr");
        auto ref = count_by_cat(gz, ref_idx, R"(cat == "POSIX")");
        REQUIRE(ref.num_rows() == 1);  // only POSIX

        dstd::Path fresh = determine_index_path(gz, env.dir() / "ff");
        REQUIRE_FALSE(dstd::fs::exists(fresh).value());
        auto got = count_by_cat(gz, fresh, R"(cat == "POSIX")");
        CHECK(got.num_rows() == ref.num_rows());  // filter applied: 1 group
        CHECK(rows_equal(got, ref));              // same counts

        const auto snapshot = dftu_utils_test::index_snapshot(fresh);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(dftu_utils_test::pruning_tier_current(
            snapshot, file));  // built in the filtered bootstrap pass
    }

    // A filter naming a non-POD field (an arg) is not bootstrap-evaluable, so
    // the query falls through to the scan and still returns the right result.
    TEST_CASE("a non-POD filtered first-touch aggregation still answers") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_meta_trace(env);  // data events carry fhash=fh1

        const dstd::Path ref_idx = build_reference_index(env, gz, "nr");
        auto ref = count_by_cat(gz, ref_idx, R"(fhash == "fh1")");

        dstd::Path fresh = determine_index_path(gz, env.dir() / "nf");
        auto got = count_by_cat(gz, fresh, R"(fhash == "fh1")");
        CHECK(rows_equal(got, ref));  // correctly filtered via the fallback
    }
}

namespace {

// Logs every step as "checkpoint:name:ts" per event, by name so the log does
// not depend on the order the intern assigned ids in.
class FailingFold final : public Fold {
   public:
    bool accepts(const ScanShape&) const override { return true; }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<FailingFold>();
    }
    dstd::Result<void> step(const FoldBatch&) override {
        if (++batches == 12)
            return dftracer::utils::common::make_error<"bad batch">(
                dftracer::utils::common::ErrorCode::Aggregation);
        return {};
    }
    void seal_unit(const ScanUnit&) override {}
    void drop_unit(const ScanUnit&) override {}
    dstd::Result<void> merge(Fold&) override { return {}; }
    dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<bool>>
    finalize(const CoverageSet&) override {
        co_return false;
    }
    int batches = 0;
};

class RecordingFold final : public Fold {
   public:
    explicit RecordingFold(const dstd::StringIntern& intern)
        : intern_(&intern) {}
    bool accepts(const ScanShape&) const override { return true; }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<RecordingFold>(*intern_);
    }
    dstd::Result<void> step(const FoldBatch& batch) override {
        for (const auto& e : batch.events)
            log.push_back(dstd::to_string(batch.unit.checkpoint_idx) + ":" +
                          dstd::String(intern_->resolve(e.name_id)) + ":" +
                          dstd::to_string(e.ts));
        return {};
    }
    void seal_unit(const ScanUnit&) override {}
    void drop_unit(const ScanUnit&) override {}
    dstd::Result<void> merge(Fold&) override { return {}; }
    dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<bool>>
    finalize(const CoverageSet&) override {
        co_return false;
    }
    dstd::Vector<dstd::String> log;

   private:
    const dstd::StringIntern* intern_;
};

// `members` gzip members of `events` events each; every fifth member ends
// inside a line that the next member finishes.
dstd::Path write_multi_member(dstd::PathView dir, int members = 40,
                              int events = 300) {
    const dstd::Path path = dir / "multi.pfw.gz";
    dstd::String carry;
    int ts = 0;
    for (int m = 0; m < members; ++m) {
        dstd::String text = carry;
        carry.clear();
        if (m == 0) text += "[\n";
        for (int i = 0; i < events; ++i, ++ts)
            text += R"({"id":)" + dstd::to_string(ts) + R"(,"name":"op)" +
                    dstd::to_string(ts % 7) +
                    R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" +
                    dstd::to_string(ts * 10) + R"(,"dur":5,"ph":1})" + "\n";
        if (m % 5 == 4 && m + 1 < members) {
            const dstd::String tail = R"({"id":)" + dstd::to_string(ts) +
                                      R"(,"name":"cut","cat":"POSIX","pid":1,)"
                                      R"("tid":1,"ts":)" +
                                      dstd::to_string(ts * 10) +
                                      R"(,"dur":5,"ph":1})" + "\n";
            ++ts;
            text += tail.substr(0, tail.size() / 2);
            carry = tail.substr(tail.size() / 2);
        }
        gzFile g = gzopen(path.c_str(), m == 0 ? "wb" : "ab");
        REQUIRE(g != nullptr);
        REQUIRE(gzwrite(g, text.data(), static_cast<unsigned>(text.size())) ==
                static_cast<int>(text.size()));
        gzclose(g);
    }
    return path;
}

dstd::Vector<dstd::String> record_index_pass(dstd::PathView gz,
                                             dstd::PathView idx,
                                             std::size_t workers) {
    dstd::StringIntern intern;
    RecordingFold rec(intern);
    std::array<Fold*, 1> folds{&rec};
    IndexFoldDriver driver(intern, folds, dstd::Path(gz), dstd::Path(idx));
    dftracer::utils::trace::index::build::ParseGate gate(nullptr, workers);
    if (workers > 1) driver.set_parse_gate(gate);
    drive_gzip_build(gz, driver, "parse-ahead");
    return rec.log;
}

}  // namespace

// Every live record of every family of an index, in order.
static dstd::Vector<dftu_utils_test::IndexRecord> index_contents(
    dstd::PathView index_path) {
    return dftu_utils_test::dump_index(index_path);
}

TEST_CASE("a first-touch query under a small budget spills the same index") {
    TestEnvironment env(10);
    REQUIRE(env.is_valid());
    const dstd::Path gz = write_multi_member(env.dir());
    auto count = [&](dstd::PathView idx, std::uint64_t budget) {
        return dftu_utils_test::ok(View::from_file(gz, dstd::Path(idx))
                                       .memory_budget(budget)
                                       .group_by({GroupKey::cat()})
                                       .agg({{AggOp::Count, "", "n"}})
                                       .collect()
                                       .get())
            .num_rows();
    };
    const dstd::Path held = determine_index_path(gz, env.dir() / "held");
    const dstd::Path spilled = determine_index_path(gz, env.dir() / "spilled");
    // The default budget holds every chunk, and the tier is still written
    // as sorted runs.
    const dstd::Path runs = determine_index_path(gz, env.dir() / "runs");
    CHECK(count(held, dftracer::utils::memory::NO_SPILL_BUDGET) ==
          count(spilled, 4096));
    CHECK(count(runs, 0) ==
          count(held, dftracer::utils::memory::NO_SPILL_BUDGET));
    CHECK_FALSE(
        dstd::fs::exists(dftu_utils_test::with_suffix(spilled, ".spill"))
            .value());
    CHECK_FALSE(
        dstd::fs::exists(dftu_utils_test::with_suffix(runs, ".spill")).value());
    const auto expected = index_contents(held);
    CHECK(expected == index_contents(spilled));
    CHECK(expected == index_contents(runs));
}

TEST_CASE("a fold whose step fails ends the index pass with its error") {
    TestEnvironment env(10);
    REQUIRE(env.is_valid());
    const dstd::Path gz = write_multi_member(env.dir());
    dstd::StringIntern intern;
    dftracer::utils::trace::index::extensions::BloomFold bloom(intern);
    FailingFold failing;
    std::array<Fold*, 2> folds{&bloom, &failing};
    IndexFoldDriver driver(intern, folds, gz, env.dir() / "idx");
    dftracer::utils::trace::index::build::ParseGate gate(nullptr, 8);
    driver.set_parse_gate(gate);
    const auto built = run_gzip_build(gz, driver, "fold-fails");
    const bool failed =
        !built.has_value() && built.error().message() == "bad batch";
    CHECK(failed);
    CHECK(failing.batches == 12);
}

TEST_CASE("parsing ahead steps the folds with the same events in order") {
    TestEnvironment env(10);
    REQUIRE(env.is_valid());
    const dstd::Path gz = write_multi_member(env.dir());
    const auto inline_log = record_index_pass(gz, env.dir() / "idx_inline", 0);
    const auto ahead_log = record_index_pass(gz, env.dir() / "idx_ahead", 8);
    // 40 * 300 events plus the 7 that straddle a member boundary.
    CHECK(inline_log.size() == 40 * 300 + 7);
    CHECK(ahead_log == inline_log);
    std::size_t straddled = 0;
    for (const auto& l : ahead_log)
        if (l.find(":cut:") != dstd::String::npos) ++straddled;
    CHECK(straddled == 7);
}

TEST_CASE(
    "parsing ahead in pieces keeps the events of a large member in order") {
    TestEnvironment env(10);
    REQUIRE(env.is_valid());
    // Each member inflates to about 7 MB, above the driver's parse piece.
    const dstd::Path gz = write_multi_member(env.dir(), 6, 60000);
    const auto inline_log = record_index_pass(gz, env.dir() / "idx_inline", 0);
    const auto ahead_log = record_index_pass(gz, env.dir() / "idx_ahead", 8);
    CHECK(inline_log.size() == 6 * 60000 + 1);
    CHECK(ahead_log == inline_log);
}
