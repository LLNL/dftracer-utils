// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/json_feeder.h>
#include <dftracer/utils/trace/index/extensions/rowset_fold.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <memory/fresh_process.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/fold_event_helpers.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <limits>
#include <random>
#include <span>
#include <thread>
#include <unordered_map>

using namespace dftracer::utils;

using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace::views::detail;
using namespace dftracer::utils::trace::index::build;
using namespace dftracer::utils::trace::index::extensions;
using trace::index::schemas::dft::BloomCore;
using namespace fold_event_helpers;

namespace {

dstd::Path create_bloom_trace(TestEnvironment& env, int n,
                              std::size_t member_bytes) {
    dstd::Path pfw = env.dir() / "bloom.pfw";
    {
        dftu_utils_test::FileOut ofs(pfw);
        for (int i = 0; i < n; ++i) {
            ofs << R"({"ph":1,"name":")" << (i % 2 ? "read" : "write")
                << R"(","cat":")" << (i % 3 ? "POSIX" : "STDIO")
                << R"(","pid":)" << (1 + i % 4) << R"(,"tid":)" << (1 + i % 7)
                << R"(,"ts":)" << (1000 + i * 100) << R"(,"dur":)" << (10 + i)
                << R"(,"args":{"fhash":"fh)" << (i % 5)
                << R"(","hhash":"hh1"}})"
                << "\n";
        }
    }
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    dftu_utils_test::compress_file_to_gzip_multimember(pfw, gz, member_bytes);
    dstd::fs::remove(pfw).discard();
    return gz;
}

// A FileBuild for the indexed file `logical_path` of the index at `index_path`.
dftracer::utils::trace::index::FileBuild rebuild_file(
    dstd::PathView index_path, dstd::StringView logical_path) {
    auto index = dftracer::utils::trace::index::Index::open(
        dftracer::utils::trace::index::normalize_index_root(index_path));
    REQUIRE(index);
    auto build = dftracer::utils::trace::index::rebuild(
        *index, dstd::StringView(logical_path.data(), logical_path.size()));
    REQUIRE(build);
    return std::move(*build);
}

auto file_bloom(const dftracer::utils::trace::index::Snapshot& snapshot,
                const dftracer::utils::trace::index::FileRef& file,
                dstd::StringView dim) {
    auto fb =
        dftu_utils_test::index_take(dftracer::utils::trace::index::path_file(
            snapshot, file,
            dftracer::utils::trace::index::store::IndexExtension::Bloom, dim));
    REQUIRE(fb.has_value());
    auto bloom = dftracer::utils::trace::index::extensions::kinds::decode_bloom(
        dstd::StringView(fb->data(), fb->size()));
    REQUIRE(bloom.has_value());
    return std::move(*bloom);
}

bool file_bloom_contains(
    const dftracer::utils::trace::index::Snapshot& snapshot,
    const dftracer::utils::trace::index::FileRef& file, dstd::StringView dim,
    dstd::StringView value) {
    return file_bloom(snapshot, file, dim).possibly_contains(value);
}

bool file_bloom_contains_hashed(
    const dftracer::utils::trace::index::Snapshot& snapshot,
    const dftracer::utils::trace::index::FileRef& file, dstd::StringView dim,
    std::uint64_t value_hash) {
    return file_bloom(snapshot, file, dim).possibly_contains_hashed(value_hash);
}

// Exports `gz` through its index; a non-empty `filter` makes the export
// filtered, so it builds the members but attaches no index fold.
void export_json(dstd::PathView gz, dstd::PathView index_path,
                 dstd::StringView filter = {}) {
    StringSink s;
    View v = View::from_file(dstd::Path(gz), dstd::Path(index_path));
    if (!filter.empty()) v = v.duql(filter);
    dftu_utils_test::ok(v.sink_json(s).get());
}

// Writes both folds into a rebuild of `gz` and commits it.
void write_folds_and_commit(BloomFold& bloom, RowSetFold& dict,
                            dstd::PathView gz, dstd::PathView index_path) {
    const auto logical = fileio::get_logical_path(gz);
    auto build = rebuild_file(index_path, logical);
    dftu_utils_test::ok(bloom.write(build));
    dftu_utils_test::ok(dict.write(build));
    REQUIRE(build.commit().get());
}

dstd::Vector<dftracer::utils::trace::index::IndexedRowSet> dftracer_rowsets() {
    return dftracer::utils::trace::index::indexed_rowsets(
        dftu_utils_test::ok_ref(
            dftracer::utils::trace::index::get_schema("dftracer")));
}

// The path the stored `files` row set of `file` gives for `fhash`, or "".
dstd::String stored_path(
    const dftracer::utils::trace::index::Snapshot& snapshot,
    const dftracer::utils::trace::index::FileRef& file,
    dstd::StringView fhash) {
    const auto bytes = dftu_utils_test::index_take(
        dftracer::utils::trace::index::rowset(snapshot, file, "files"));
    if (!bytes) return {};
    const auto f = dftracer::utils::dataframe::frame_from_native(
        dstd::StringView(bytes->data(), bytes->size()));
    if (!f) return {};
    const auto keys = f->column("fhash").materialize();
    const auto paths = f->column("path").materialize();
    for (std::int64_t r = 0; r < f->num_rows(); ++r)
        if (keys.string_at(r) == fhash) return dstd::String(paths.string_at(r));
    return {};
}

// The read-back checks both fold tests share: the names and the fhash the
// bloom holds and the path the files row set stores.
void check_read_back(dstd::PathView index_path, dstd::PathView gz) {
    const auto rd = dftu_utils_test::index_snapshot(index_path);
    const auto rfile = dftu_utils_test::require_indexed_file(rd, gz);
    CHECK(file_bloom_contains(rd, rfile, "name", "read"));
    CHECK(file_bloom_contains(rd, rfile, "name", "write"));
    CHECK(file_bloom_contains(rd, rfile, "fhash", "fh1"));
    CHECK(stored_path(rd, rfile, "fh1") == "/data/a.bin");
}

// Registers the fold's file, since a reader sees a file only through its
// Members copy, and starts the build the fold writes into. The build must
// exist before the fold spills: its commit publishes the record the tier
// hangs off.
dftracer::utils::trace::index::FileBuild start_build(dstd::PathView root) {
    auto index = dftracer::utils::trace::index::Index::open(
        dftracer::utils::trace::index::normalize_index_root(root));
    REQUIRE(index);
    auto registered = dftu_utils_test::register_test_file(*index, "f.pfw.gz");
    dftu_utils_test::commit_test_build(registered);
    auto build = index->build("f.pfw.gz", {});
    REQUIRE(build);
    return std::move(*build);
}

}  // namespace

TEST_SUITE("BloomFold") {
    // A build that fails after spilling drops its fold, and the runs it staged
    // go with it: nothing of them is readable. Runs of a build that commits
    // come with the rest of the tier.
    TEST_CASE("spill runs live until their build commits or is dropped") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        dstd::Vector<dstd::String> lines;
        for (int i = 0; i < 8; ++i)
            lines.push_back(R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                            R"("tid":1,"ts":)" +
                            dstd::to_string(i) +
                            R"(,"dur":1,"args":{"k":"v"}})");
        auto events = events_of(lines, intern);
        constexpr std::uint64_t CHUNKS = 4 + BloomFold::SPILL_LAG;
        auto drive = [&](BloomFold& fold) {
            // A chunk spills once SPILL_LAG later checkpoints have started.
            for (std::uint64_t cp = 0; cp < CHUNKS; ++cp) {
                ScanUnit unit;
                unit.file_path = dstd::Path("f.pfw.gz");
                unit.index_path = env.dir() / ".dftindex";
                unit.checkpoint_idx = cp;
                dftu_utils_test::ok(fold.step(
                    FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
            }
        };
        const dstd::Path dropped = env.dir() / "dropped";
        {
            auto build = start_build(dropped);
            BloomFold fold(intern);
            fold.enable_spill(1, build);
            drive(fold);
            // The spills fill one run, far under the run size floor.
            CHECK(fold.spill_runs() == 1);
            dftu_utils_test::ok(fold.write_run().get());
            CHECK(fold.spill_runs() == 1);
        }
        {
            const auto snapshot =
                dftu_utils_test::index_snapshot((dropped / ".dftindex").str());
            const auto file = snapshot.file("f.pfw.gz");
            REQUIRE(file.has_value());
            CHECK_FALSE(dftu_utils_test::pruning_tier_current(snapshot, *file));
            CHECK(
                dftu_utils_test::index_take(
                    dftracer::utils::trace::index::chunk_stats(snapshot, *file))
                    .empty());
        }

        const dstd::Path kept = env.dir() / "kept";
        {
            auto build = start_build(kept);
            BloomFold fold(intern);
            fold.enable_spill(1, build);
            drive(fold);
            CHECK(fold.spill_runs() == 1);
            // The run goes into the build and is staged; the commit publishes
            // it with the chunks the fold still holds.
            dftu_utils_test::ok(fold.write_run().get());
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        }
        // The staged tier holds every chunk the fold saw, as the tier a fold
        // that fit in memory writes does.
        const dstd::Path memory = env.dir() / "memory";
        {
            auto build = start_build(memory);
            BloomFold fold(intern);
            drive(fold);
            CHECK(fold.spill_runs() == 0);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        }
        auto chunks = [](dstd::PathView path) {
            const auto snapshot =
                dftu_utils_test::index_snapshot((path / ".dftindex").str());
            const auto file = snapshot.file("f.pfw.gz");
            REQUIRE(file.has_value());
            return dftu_utils_test::index_take(
                dftracer::utils::trace::index::chunk_stats(snapshot, *file));
        };
        const auto spilled = chunks(kept);
        const auto held = chunks(memory);
        REQUIRE(spilled.size() == CHUNKS);
        REQUIRE(held.size() == CHUNKS);
        for (std::size_t i = 0; i < spilled.size(); ++i) {
            CHECK(spilled[i].checkpoint_idx == held[i].checkpoint_idx);
            CHECK(spilled[i].stats.total_events == held[i].stats.total_events);
        }
    }

    // An unfiltered export rides the fold along, so the pruner index it could
    // not build before is now a byproduct: has_bloom flips and the written
    // filters contain every value the trace carried (no false negatives).
    TEST_CASE("builds a functional pruner index lazily") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_bloom_trace(env, 60, /*member_bytes=*/900);
        dstd::Path index_path = determine_index_path(gz);
        export_json(gz, index_path);

        const auto snapshot = dftu_utils_test::index_snapshot(index_path);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        REQUIRE(dftu_utils_test::pruning_tier_current(snapshot, file));

        for (auto v : {"read", "write"})
            CHECK(file_bloom_contains(snapshot, file, "name", v));
        for (auto v : {"POSIX", "STDIO"})
            CHECK(file_bloom_contains(snapshot, file, "cat", v));
        for (std::uint64_t v : {1, 2, 3, 4})
            CHECK(file_bloom_contains_hashed(
                snapshot, file, "pid",
                dftracer::utils::dstd::hash::value_hash_uint64(v)));
        for (auto v : {"fh0", "fh1", "fh2", "fh3", "fh4"})
            CHECK(file_bloom_contains(snapshot, file, "fhash", v));
        CHECK(file_bloom_contains(snapshot, file, "hhash", "hh1"));

        auto name_chunks =
            dftu_utils_test::index_take(dftracer::utils::trace::index::granules(
                snapshot, file,
                dftracer::utils::trace::index::store::IndexExtension::Bloom,
                "name"));
        REQUIRE(name_chunks.size() > 1);
        for (const auto& [chunk, bytes] : name_chunks) {
            auto bloom =
                dftracer::utils::trace::index::extensions::kinds::decode_bloom(
                    dstd::StringView(bytes.data(), bytes.size()));
            REQUIRE(bloom.has_value());
            CHECK(bloom->entry_count() <= 2);
        }
    }

    // Only a file the scan read whole may publish a pruner index, and an index
    // that already has one is authoritative.
    TEST_CASE("coverage gate and single write") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_bloom_trace(env, 20, /*member_bytes=*/2000);
        dstd::Path index_path = determine_index_path(gz);
        {
            // A filtered export builds the members but attaches no index fold,
            // so the index starts without a bloom for the fold to establish.
            export_json(gz, index_path, R"(cat == "POSIX")");
            const auto snapshot = dftu_utils_test::index_snapshot(index_path);
            REQUIRE_FALSE(dftu_utils_test::pruning_tier_current(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz)));
        }

        ScanUnit unit;
        unit.file_path = gz;
        unit.index_path = index_path;
        unit.checkpoint_idx = 0;

        dstd::Vector<dstd::String> lines;
        for (int i = 0; i < 8; ++i)
            lines.push_back(R"({"ph":1,"name":"read","cat":"POSIX","pid":)" +
                            dstd::to_string(1 + i % 3) + R"(,"tid":1,"ts":)" +
                            dstd::to_string(i) +
                            R"(,"dur":1,"args":{"fhash":"fh1"}})");

        auto drive = [&](CoverageSet cov) {
            dstd::StringIntern intern;
            auto events = events_of(lines, intern);
            BloomFold fold(intern);
            fold.read_with(
                *dftu_utils_test::ok(
                    dftracer::utils::trace::index::get_schema("dftracer")),
                [] { return true; });
            FoldBatch batch{dstd::Span<const FoldEvent>(events), unit};
            dftu_utils_test::ok(fold.step(batch));
            fold.seal_unit(unit);
            return dftu_utils_test::ok(fold.finalize(cov).get());
        };

        CoverageSet member_only;
        member_only.add(gz, 0);
        CHECK_FALSE(drive(member_only));
        {
            const auto snapshot = dftu_utils_test::index_snapshot(index_path);
            CHECK_FALSE(dftu_utils_test::pruning_tier_current(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz)));
        }

        CoverageSet whole_file;
        whole_file.add_file(gz);
        // A scan that knew no members for the file publishes nothing.
        CHECK_FALSE(drive(whole_file));
        unit.members = dftu_utils_test::require_indexed_file(
                           dftu_utils_test::index_snapshot(index_path), gz)
                           .stat();
        CHECK(drive(whole_file));
        {
            const auto snapshot = dftu_utils_test::index_snapshot(index_path);
            CHECK(dftu_utils_test::pruning_tier_current(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz)));
        }

        // Already present: a second ride-along writes nothing.
        CHECK_FALSE(drive(whole_file));
    }

    // The streaming index build owns its write transaction, so the folds write
    // into a caller-provided sink (here an index write) rather than opening
    // their own index. Both artifacts must come back queryable.
    TEST_CASE("write writes queryable bloom and hash") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_bloom_trace(env, 20, /*member_bytes=*/2000);
        dstd::Path index_path = determine_index_path(gz);
        export_json(gz, index_path, R"(cat == "POSIX")");

        ScanUnit unit;
        unit.file_path = gz;
        unit.index_path = index_path;
        unit.checkpoint_idx = 0;

        dstd::Vector<dstd::String> lines = {
            R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/a.bin","value":"fh1"}})",
            R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":1,"args":{"fhash":"fh1"}})",
            R"({"ph":1,"name":"write","cat":"STDIO","pid":2,"tid":3,"ts":2,"dur":1,"args":{"fhash":"fh1"}})",
        };
        dstd::StringIntern intern;
        auto events = events_of(lines, intern);
        BloomFold bloom(intern);
        RowSetFold dict(intern, dftracer_rowsets());
        FoldBatch fb{dstd::Span<const FoldEvent>(events), unit};
        dftu_utils_test::ok(bloom.step(fb));
        dftu_utils_test::ok(dict.step(fb));
        bloom.seal_unit(unit);
        dict.seal_unit(unit);

        write_folds_and_commit(bloom, dict, gz, index_path);

        check_read_back(index_path, gz);
    }

    // IndexFoldDriver parses member plaintext into the folds. Feeding it split
    // across two on_chunk calls (mid-line) exercises the cross-chunk reassembly
    // it inherits from parse_buffer: no event may be lost at the seam.
    TEST_CASE("IndexFoldDriver harvests folds across a chunk boundary") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_bloom_trace(env, 20, /*member_bytes=*/2000);
        dstd::Path index_path = determine_index_path(gz);
        export_json(gz, index_path, R"(cat == "POSIX")");

        dstd::String text =
            dstd::String(
                R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/a.bin","value":"fh1"}})") +
            "\n" +
            R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":1,"args":{"fhash":"fh1"}})" +
            "\n" +
            R"({"ph":1,"name":"write","cat":"STDIO","pid":2,"tid":3,"ts":2,"dur":1,"args":{"fhash":"fh1"}})" +
            "\n";

        dstd::StringIntern intern;
        BloomFold bloom(intern);
        RowSetFold dict(intern, dftracer_rowsets());
        std::array<Fold*, 2> fp{&bloom, &dict};
        IndexFoldDriver drv(intern, fp, gz, index_path);
        // Split mid-way (lands inside the "read" line) to force reassembly.
        std::size_t half = text.size() / 2;
        dftu_utils_test::ok(
            drv.on_chunk(dstd::StringView(text.data(), half), /*cp=*/0).get());
        dftu_utils_test::ok(
            drv.on_chunk(dstd::StringView(text).substr(half), /*cp=*/0).get());
        drv.seal();

        write_folds_and_commit(bloom, dict, gz, index_path);

        // All three events survived the seam: both names, both cats, the fhash,
        // and the FH row of the files row set.
        check_read_back(index_path, gz);
        const auto rd = dftu_utils_test::index_snapshot(index_path);
        CHECK(file_bloom_contains(
            rd, dftu_utils_test::require_indexed_file(rd, gz), "cat", "STDIO"));
    }

    // Schemaless column harvest: nested-object and array args surface as dotted
    // leaf columns with their types, and View::columns()/column_info() read
    // them back from the index with no trace scan.
    TEST_CASE("schemaless columns and schema over nested args") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "schema.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            // hostname/size/rate are flat; pos is a nested object; tags is an
            // array; fhash/hhash are lifted hashes. Schema is harvested once
            // per event name, so a second "write" event carries size as a float
            // to exercise the cross-name type fold (int64 + float64 ->
            // float64).
            ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":2,"ts":100,"dur":5,)"
                << R"("args":{"hostname":"h1","size":1024,"rate":3.5,)"
                << R"("pos":{"x":1,"y":2},"tags":["a","b"],)"
                << R"("fhash":"fh1","hhash":"hh1"}})"
                << "\n";
            ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":2,"ts":200,"dur":6,)"
                << R"("args":{"size":2.5}})" << "\n";
        }
        dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        dftu_utils_test::compress_file_to_gzip(pfw.str(), gz);
        dstd::fs::remove(pfw).discard();
        dstd::Path index_path = determine_index_path(gz);
        export_json(gz, index_path);

        View v = View::from_file(dstd::Path(gz), index_path);
        auto cols = dftu_utils_test::ok(v.columns());
        auto has = [&](dstd::StringView c) {
            return std::find(cols.begin(), cols.end(), dstd::String(c)) !=
                   cols.end();
        };
        const dstd::StringView expected[] = {
            // Base axis fields.
            "pid", "tid", "ts", "dur",
            // Top-level + flat args.
            "name", "cat", "hostname", "size", "rate",
            // Nested object -> dotted leaves; array -> one leaf per element.
            "pos.x", "pos.y", "tags.0", "tags.1",
            // Lifted hashes; their names are arrows into the row sets.
            "fhash", "hhash"};
        for (const auto c : expected) {
            CAPTURE(c);
            CHECK(has(c));
        }
        CHECK_FALSE(has("resolved.fhash.path"));

        dstd::HashMap<dstd::String, dstd::String> ty;
        for (const auto& ci : dftu_utils_test::ok(v.column_info()))
            ty[dstd::String(ci.name)] = dstd::String(ci.type);
        CHECK(ty["pid"] == "int64");
        CHECK(ty["ts"] == "int64");
        CHECK(ty["hostname"] == "string");
        CHECK(ty["rate"] == "float64");
        CHECK(ty["pos.x"] == "int64");
        CHECK(ty["tags.0"] == "string");
        // size is int (1024) in one event and float (2.5) in another; the fold
        // widens it to float64.
        CHECK(ty["size"] == "float64");
    }
}

TEST_SUITE("BloomCore") {
    // The values the chunk blooms of `fold` hold, fixed and extra.
    static std::size_t bloom_entries(const BloomFold& fold) {
        std::size_t n = 0;
        const auto* chunks = fold.file_chunks("f.pfw.gz");
        REQUIRE(chunks != nullptr);
        for (const auto& [cp, chunk] : *chunks) {
            for (const auto& b : chunk.fixed_blooms)
                n += b.filter().entry_count();
            for (const auto& b : chunk.extra_blooms)
                n += b.filter().entry_count();
        }
        return n;
    }

    // A tier the caller asked to keep zones only fills no bloom.
    TEST_CASE("a tier without the bloom extension fills no bloom") {
        dstd::StringIntern intern;
        dstd::Vector<dstd::String> lines;
        for (int i = 0; i < 64; ++i) {
            dstd::String line;
            dstd::fmt_append<
                "{\"ph\":1,\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":{},"
                "\"tid\":{},\"ts\":{},\"dur\":2,\"args\":{\"fhash\":\"f{}\","
                "\"hhash\":\"h1\",\"cmd_hash\":\"c{}\",\"size\":{}}}">(
                line, i % 5, 1 + i % 3, i % 4, 100 + i, i % 7, i % 2, i);
            lines.push_back(std::move(line));
        }
        auto events = events_of(lines, intern);
        const auto feed = [&](BloomFold& fold) {
            for (std::uint64_t cp = 0; cp < 3; ++cp) {
                ScanUnit unit;
                unit.file_path = dstd::Path("f.pfw.gz");
                unit.checkpoint_idx = cp;
                dftu_utils_test::ok(fold.step(
                    FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
            }
        };
        ChunkIndexerConfig all;
        all.extra_dimensions = {"size"};
        BloomFold with_blooms(intern, all);
        feed(with_blooms);
        CHECK(bloom_entries(with_blooms) > 0);

        ChunkIndexerConfig zones = all;
        zones.extensions = {trace::index::store::IndexExtension::Zonemap};
        BloomFold without(intern, zones);
        feed(without);
        CHECK(bloom_entries(without) == 0);
    }

    // The file records keep no statistics per name, category or pid, so the
    // file fold keeps none either: its memory does not grow with them.
    TEST_CASE("the file fold keeps no statistics per name or pid") {
        TestEnvironment env(10);
        auto build = start_build(env.dir() / "card");
        BloomCore::ChunkIndexerConfig config;
        BloomCore::FileAccumulator acc(config);
        constexpr std::uint32_t PER_CHUNK = 500;
        dstd::Vector<dstd::String> names;
        for (std::uint32_t i = 0; i < 2 * PER_CHUNK; ++i)
            names.push_back(dstd::fmt<"op{}">(i));
        for (std::uint64_t cp = 0; cp < 2; ++cp) {
            BloomCore::ChunkState chunk;
            BloomCore::init_chunk_state(chunk, config, {});
            BloomCore::EventCache cache;
            for (std::uint32_t i = 0; i < PER_CHUNK; ++i) {
                const std::uint32_t id =
                    static_cast<std::uint32_t>(cp) * PER_CHUNK + i;
                BloomCore::observe_data(chunk, cache, id, 0, names[id], "POSIX",
                                        id + 1, id + 1, 10 + id, 2, true, "",
                                        "", "");
            }
            CHECK(chunk.statistics.name_duration_sketches.size() == PER_CHUNK);
            BloomCore::write_chunk(build, cp, chunk, {}, config, acc);
        }
        CHECK(acc.chunks == 2);
        CHECK(acc.statistics.total_events == 2 * PER_CHUNK);
        CHECK(acc.statistics.pid_tid_counts.size() == 2 * PER_CHUNK);
        CHECK(acc.statistics.name_duration_sketches.empty());
        CHECK(acc.statistics.name_duration_histograms.empty());
        CHECK(acc.statistics.cat_duration_sketches.empty());
        CHECK(acc.statistics.pid_duration_sketches.empty());
        CHECK(acc.statistics.name_counts.empty());
    }

    TEST_CASE("merging a chunk's states keeps numeric min and max") {
        trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config;
        trace::index::schemas::dft::BloomCore::ChunkState a, b;
        trace::index::schemas::dft::BloomCore::init_chunk_state(a, config, {});
        trace::index::schemas::dft::BloomCore::init_chunk_state(b, config, {});
        trace::index::schemas::dft::BloomCore::EventCache cache_a;
        trace::index::schemas::dft::BloomCore::EventCache cache_b;
        trace::index::schemas::dft::BloomCore::observe_data(
            a, cache_a, 0, 1, "read", "POSIX", 9, 1, 9, 9, true, "", "", "");
        trace::index::schemas::dft::BloomCore::observe_data(
            b, cache_b, 0, 1, "read", "POSIX", 10, 1, 10, 10, true, "", "", "");
        trace::index::schemas::dft::BloomCore::merge_chunk_state(a, b);
        const auto& ts =
            a.fixed_dim_stats[trace::index::schemas::dft::BloomCore::FdTs];
        CHECK(ts.zone.bounds().type() == BoundType::UInt64);
        CHECK(ts.zone.bounds().min_u64() == 9);
        CHECK(ts.zone.bounds().max_u64() == 10);
    }

    TEST_CASE("an extra dimension keeps min and max in its own type") {
        trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config;
        trace::index::schemas::dft::BloomCore::ChunkState c;
        const dstd::String dims[] = {"size", "mode", "mix"};
        trace::index::schemas::dft::BloomCore::init_chunk_state(c, config,
                                                                dims);
        trace::index::schemas::dft::BloomCore::observe_extra(c, 0,
                                                             std::int64_t{9});
        trace::index::schemas::dft::BloomCore::observe_extra(c, 0,
                                                             std::int64_t{10});
        trace::index::schemas::dft::BloomCore::observe_extra(c, 0, 2.5);
        trace::index::schemas::dft::BloomCore::observe_extra(
            c, 1, dstd::StringView("rw"));
        trace::index::schemas::dft::BloomCore::observe_extra(
            c, 1, dstd::StringView("r"));
        trace::index::schemas::dft::BloomCore::observe_extra(c, 2,
                                                             std::int64_t{1});
        trace::index::schemas::dft::BloomCore::observe_extra(
            c, 2, dstd::StringView("x"));

        const auto& size = c.extra_dim_stats[0];
        CHECK(size.zone.bounds().type() == BoundType::Double);
        CHECK(size.zone.bounds().min_double() == 2.5);
        CHECK(size.zone.bounds().max_double() == 10.0);
        CHECK(size.zone.bounds().exact());
        CHECK(c.extra_blooms[0].filter().possibly_contains_hashed(
            dftracer::utils::dstd::hash::value_hash_int64(10)));
        CHECK(c.extra_blooms[0].filter().possibly_contains_hashed(
            dftracer::utils::dstd::hash::value_hash_double(2.5)));

        const auto& mode = c.extra_dim_stats[1];
        CHECK(mode.zone.bounds().type() == BoundType::String);
        CHECK(mode.zone.bounds().min_string() == "r");
        CHECK(mode.zone.bounds().max_string() == "rw");

        const auto& mix = c.extra_dim_stats[2];
        CHECK(mix.zone.bounds().type() == BoundType::Mixed);
        CHECK_FALSE(mix.zone.bounds().has_bounds());
    }

    TEST_CASE("an extra dimension with a list step reads its capture") {
        trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config;
        config.extra_dimensions = {"a.0"};
        const dstd::String dims[] = {"a.0"};
        trace::index::schemas::dft::BloomCore::ChunkState c;
        trace::index::schemas::dft::BloomCore::init_chunk_state(c, config,
                                                                dims);
        dstd::StringIntern intern;
        JsonFeeder feeder(intern, config, true);
        const dstd::Vector<dstd::String> names{
            trace::index::build::dimension_capture("a.0")};
        simdjson::dom::parser parser;
        const simdjson::padded_string line(dstd::StringView(
            R"({"ph":1,"name":"r","pid":1,"tid":1,"ts":1,"args":{"a":[5]}})"));
        simdjson::dom::element root;
        REQUIRE(parser.parse(line).get(root) == simdjson::SUCCESS);
        dstd::Vector<FoldEvent> events;
        events.push_back(extract_fold_event(root, intern, false, &names));
        JsonFeeder::AutoChunk auto_chunk;
        ScanUnit unit;
        unit.file_path = dstd::Path("x");
        feeder.feed(c, auto_chunk,
                    FoldBatch{dstd::Span<const FoldEvent>(events), unit});
        CHECK(c.extra_dim_stats[0].zone.bounds().has_bounds());
    }

    TEST_CASE("merging an extra dimension joins its types") {
        trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config;
        trace::index::schemas::dft::BloomCore::ChunkState a, b, c;
        const dstd::String dims[] = {"n"};
        for (auto* s : {&a, &b, &c})
            trace::index::schemas::dft::BloomCore::init_chunk_state(*s, config,
                                                                    dims);
        trace::index::schemas::dft::BloomCore::observe_extra(a, 0,
                                                             std::int64_t{9});
        trace::index::schemas::dft::BloomCore::observe_extra(b, 0,
                                                             std::int64_t{10});
        trace::index::schemas::dft::BloomCore::merge_chunk_state(a, b);
        CHECK(a.extra_dim_stats[0].zone.bounds().type() == BoundType::Int64);
        CHECK(a.extra_dim_stats[0].zone.bounds().min_double() == 9.0);
        CHECK(a.extra_dim_stats[0].zone.bounds().max_double() == 10.0);
        trace::index::schemas::dft::BloomCore::observe_extra(
            c, 0, dstd::StringView("x"));
        trace::index::schemas::dft::BloomCore::merge_chunk_state(a, c);
        CHECK(a.extra_dim_stats[0].zone.bounds().type() == BoundType::Mixed);
    }
}

TEST_SUITE("BloomFold - auto fields") {
    // Four members; member m holds size m*100+{0,1,2}, mode "m<m>", and
    // fname unique per event.
    static dstd::Path create_auto_trace(TestEnvironment & env) {
        dstd::Path pfw = env.dir() / "auto.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int m = 0; m < 4; ++m)
                for (int i = 0; i < 60; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                        << m * 1000 + i << R"(,"dur":5,"args":{"size":)"
                        << m * 100 + i % 3 << R"(,"mode":"m)" << m
                        << R"(","fname":"/f/)" << m << "/" << i << R"("}})"
                        << "\n";
        }
        dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 4000);
        dstd::fs::remove(pfw).discard();
        return gz;
    }

    TEST_CASE("auto fields keep numeric min/max and capped string blooms") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_auto_trace(env);
        dftracer::utils::trace::index::build::ResolveAndBuildInput input;
        input.files = {gz};
        input.require_bloom = true;
        input.bloom_config.extra_dimensions.clear();
        input.bloom_config.path_budget = 1024;
        input.bloom_config.auto_max_distinct = 8;
        dstd::Path index_path;
        dftu_utils_test::run_coro([&](dftracer::utils::coro::Scope&)
                                      -> dftracer::utils::coro::CoroTask<void> {
            auto res = co_await dftracer::utils::trace::index::build::
                resolve_and_build_index(input);
            if (res) index_path = res->index_path;
        });
        const auto snapshot = dftu_utils_test::index_snapshot(index_path);
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        auto dims =
            dftu_utils_test::index_take(dftracer::utils::trace::index::paths(
                snapshot, file, trace::index::store::IndexExtension::Zonemap));
        for (auto d : {"size", "mode", "fname"})
            CHECK(std::find(dims.begin(), dims.end(), d) != dims.end());

        auto size =
            dftu_utils_test::index_take(dftracer::utils::trace::index::granules(
                snapshot, file, trace::index::store::IndexExtension::Zonemap,
                "size"));
        REQUIRE(size.size() >= 2);
        for (const auto& [chunk, bytes] : size) {
            auto zone =
                dftracer::utils::trace::index::extensions::kinds::decode_zone(
                    dstd::StringView(bytes.data(), bytes.size()));
            REQUIRE(zone.has_value());
            CHECK(zone->type() == BoundType::Int64);
            CHECK(zone->has_bounds());
        }
        CHECK(dftu_utils_test::bloom_chunks(snapshot, file, "size") == 0);
        CHECK_FALSE(dftu_utils_test::has_file_bloom(snapshot, file, "size"));

        CHECK(dftu_utils_test::bloom_chunks(snapshot, file, "mode") ==
              size.size());
        CHECK(dftu_utils_test::has_file_bloom(snapshot, file, "mode"));
        CHECK(dftu_utils_test::bloom_chunks(snapshot, file, "fname") <
              size.size());
        CHECK_FALSE(dftu_utils_test::has_file_bloom(snapshot, file, "fname"));
    }
}

namespace {

// The bloom tier state the process made so far.
struct TierWork {
    std::uint64_t blooms;
    std::uint64_t counts;
};

TierWork tier_work() {
    return {trace::index::event_cost::g_bloom_levels.load(),
            trace::index::event_cost::g_counts_maps.load()};
}

TierWork operator-(const TierWork& a, const TierWork& b) {
    return {a.blooms - b.blooms, a.counts - b.counts};
}

// Events of chunk `cp`: fixed dimensions, a named extra dimension and auto
// keys whose bounds differ from chunk to chunk, numbers and strings.
dstd::Vector<dstd::String> tier_lines(std::uint64_t cp) {
    dstd::Vector<dstd::String> lines;
    for (int i = 0; i < 64; ++i) {
        dstd::String line;
        dstd::fmt_append<
            "{\"ph\":1,\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":{},"
            "\"tid\":{},\"ts\":{},\"dur\":2,\"args\":{\"fhash\":\"f{}\","
            "\"hhash\":\"h1\",\"size\":{},\"seq\":{},\"path\":"
            "\"/d/{}/{}\"}}">(line, i % 5, 1 + i % 3, i % 4, 100 + i, i % 7, i,
                              cp * 1000 + i, cp, i % 11);
        lines.push_back(std::move(line));
    }
    return lines;
}

// Feeds `chunks` chunks of tier_lines to `fold`, from chunk `first` on.
void feed_tier(BloomFold& fold, dstd::StringIntern& intern,
               std::uint64_t chunks, std::uint64_t first = 0) {
    for (std::uint64_t cp = first; cp < first + chunks; ++cp) {
        const auto lines = tier_lines(cp);
        auto events = events_of(lines, intern);
        ScanUnit unit;
        unit.file_path = dstd::Path("f.pfw.gz");
        unit.checkpoint_idx = cp;
        dftu_utils_test::ok(
            fold.step(FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
    }
}

// The paths the committed index under `root` keeps `ext` of.
dstd::Vector<dstd::String> stored_paths(
    dstd::PathView root, trace::index::store::IndexExtension ext) {
    const auto snapshot =
        dftu_utils_test::index_snapshot((root / ".dftindex").str());
    const auto file = snapshot.file("f.pfw.gz");
    REQUIRE(file.has_value());
    return dftu_utils_test::index_take(
        dftracer::utils::trace::index::paths(snapshot, *file, ext));
}

bool holds(dstd::Span<const dstd::String> paths, dstd::StringView path) {
    return std::find(paths.begin(), paths.end(), path) != paths.end();
}

// The aggregation and bloom folds of one file, which write into one build and
// are measured in one pool.
struct TwoFolds {
    using AggregationFold = trace::index::schemas::dft::agg::AggregationFold;

    TwoFolds(dstd::PathView root, std::size_t bloom_entries,
             std::uint64_t spill_share)
        : pool(memory::detail::current_pool().child("test two folds",
                                                    memory::PoolKind::Results)),
          charge(dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1}
                                                             << 30)),
          in_pool(*pool),
          build(start_build(root)),
          agg(intern, agg_config()),
          bloom(intern, bloom_config(bloom_entries)) {
        charge->measure(pool.get());
        trace::index::charge_to(build, charge);
        // As in a build, the store's buffers are not the file's.
        trace::index::stage_in(build,
                               &memory::detail::Manager::get().general());
        agg.write_through(build);
        agg.charge_to(charge);
        bloom.enable_spill(spill_share, build);
        bloom.charge_to(charge);
    }
    ~TwoFolds() { charge->measure(nullptr); }
    TwoFolds(const TwoFolds&) = delete;
    TwoFolds& operator=(const TwoFolds&) = delete;

    static trace::index::schemas::dft::agg::AggregationConfig agg_config() {
        auto config =
            trace::index::schemas::dft::agg::standard_aggregation_config();
        config.time_interval_us = 50;
        return config;
    }
    static ChunkIndexerConfig bloom_config(std::size_t entries) {
        ChunkIndexerConfig config;
        config.extra_dimensions = {"size", "path"};
        config.expected_entries_per_chunk = entries;
        config.false_positive_rate = 0.001;
        return config;
    }

    // Steps `rows` events of the aggregation in chunk 0: system counters, which
    // go to its column block, or else events of a name each, which take a slot
    // each.
    void feed_agg(std::size_t rows, bool counters) {
        dstd::Vector<FoldEvent> events(rows);
        for (std::size_t i = 0; i < rows; ++i) {
            events[i].phase = counters ? trace::RecordPhase::Counter
                                       : trace::RecordPhase::Complete;
            events[i].cat_id = intern.get_or_insert(counters ? "sys" : "POSIX");
            events[i].name_id =
                counters ? intern.get_or_insert("cpu")
                         : intern.get_or_insert(dstd::fmt<"op{}">(i));
            events[i].pid = events[i].tid = 1;
            events[i].dur = 5;
            events[i].has_dur = true;
        }
        ScanUnit unit;
        unit.file_path = dstd::Path("f.pfw.gz");
        dftu_utils_test::ok(agg.step(FoldBatch{events, unit}));
    }

    // Opens the room of another unit that leaves `left` bytes. A parse on
    // another thread may change the use between the reads, so it asks again.
    trace::index::FileCharge::Allowance leave(std::uint64_t left) {
        constexpr int TRIES = 1000;
        dstd::Optional<trace::index::FileCharge::Allowance> other;
        for (int n = 0; n < TRIES && !other; ++n) {
            if (n != 0)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            other = charge->open(charge->cap() - charge->exact() -
                                 charge->open_bytes() - left);
        }
        REQUIRE(other);
        return std::move(*other);
    }

    memory::PoolHandle pool;
    dstd::SharedPtr<trace::index::FileCharge> charge;
    memory::detail::Scope in_pool;
    dstd::StringIntern intern;
    trace::index::FileBuild build;
    AggregationFold agg;
    BloomFold bloom;
};

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<int> g_encoders_seen{0};
std::atomic<bool> g_let_encoder_go{false};
coro::AsyncEvent g_encoder_parked;
coro::AsyncEvent g_window_ended;

// Holds the first encoder of a tier write until the test lets it go.
void park_first_encoder() {
    if (g_encoders_seen.fetch_add(1) != 0) return;
    g_encoder_parked.set();
    g_let_encoder_go.wait(false);
}

void note_window_end() { g_window_ended.set(); }

void let_encoder_go() {
    g_let_encoder_go = true;
    g_let_encoder_go.notify_all();
}

// Puts the probes and their flags back when a case ends, also on a failed
// REQUIRE.
struct ProbeReset {
    ProbeReset() { reset(); }
    ~ProbeReset() { reset(); }
    ProbeReset(const ProbeReset&) = delete;
    ProbeReset& operator=(const ProbeReset&) = delete;

    static void reset() {
        g_encode_probe = nullptr;
        g_window_end_probe = nullptr;
        g_fail_tier_write = false;
        g_window_peak = 0;
        g_window_limit = 0;
        g_window_jobs_peak = 0;
        trace::index::g_fail_stage = false;
        trace::index::g_stage_line_bytes = 0;
        g_encoders_seen = 0;
        g_let_encoder_go = false;
        g_encoder_parked.reset();
        g_window_ended.reset();
    }
};
#endif

}  // namespace

TEST_SUITE("BloomTierWork") {
    using trace::index::store::ExtensionMask;
    using trace::index::store::IndexExtension;

    // Each mask makes only the state its records read, and writes them.
    TEST_CASE("an extension mask builds only the state its records read") {
        struct Case {
            const char* name;
            ExtensionMask mask;
            bool blooms;
            bool counts;
        };
        const Case cases[] = {
            {"zonemap", {IndexExtension::Zonemap}, false, false},
            {"zonemap+counts",
             {IndexExtension::Zonemap, IndexExtension::Counts},
             false,
             true},
            {"bloom", {IndexExtension::Bloom}, true, false},
            {"all", trace::index::store::PRUNING_EXTENSIONS, true, true},
        };
        for (const Case& c : cases) {
            CAPTURE(c.name);
            TestEnvironment env(10);
            dstd::StringIntern intern;
            ChunkIndexerConfig config;
            config.extra_dimensions = {"size"};
            config.extensions = c.mask;
            const TierWork before = tier_work();
            auto build = start_build(env.dir() / "idx");
            BloomFold fold(intern, config);
            feed_tier(fold, intern, 3);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
            const TierWork made = tier_work() - before;
            CHECK((made.blooms != 0) == c.blooms);
            CHECK((made.counts != 0) == c.counts);
            const auto zones =
                stored_paths(env.dir() / "idx", IndexExtension::Zonemap);
            const auto blooms =
                stored_paths(env.dir() / "idx", IndexExtension::Bloom);
            CHECK(holds(zones, "seq") == c.mask.has(IndexExtension::Zonemap));
            CHECK(holds(zones, "path") == c.mask.has(IndexExtension::Zonemap));
            CHECK(holds(blooms, "path") == c.blooms);
        }
    }

    // An absence-only key writes only zone records. Without a zonemap it is
    // not kept, so it takes no slot of the path budget from a bloomed key.
    TEST_CASE("a bloom tier keeps no absence-only key") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extensions = {IndexExtension::Bloom};
        config.path_budget = 1;
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern, config);
        // "k" is in more events than "s", with the same bounds in each chunk
        // that has it, and is absent from the last chunk.
        for (std::uint64_t cp = 0; cp < 3; ++cp) {
            dstd::Vector<dstd::String> lines;
            for (int i = 0; i < 64; ++i) {
                dstd::String line;
                dstd::fmt_append<
                    "{\"ph\":1,\"name\":\"op\",\"cat\":\"POSIX\","
                    "\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":2,\"args\":">(
                    line, cp * 1000 + static_cast<std::uint64_t>(i));
                line.append("{");
                if (cp < 2) line.append("\"k\":7");
                if (i % 4 == 0)
                    dstd::fmt_append<"{}\"s\":\"v{}_{}\"">(
                        line, cp < 2 ? "," : "", cp, i);
                line.append("}}");
                lines.push_back(std::move(line));
            }
            auto events = events_of(lines, intern);
            ScanUnit unit;
            unit.file_path = dstd::Path("f.pfw.gz");
            unit.checkpoint_idx = cp;
            dftu_utils_test::ok(fold.step(
                FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
        }
        dftu_utils_test::ok(fold.write(build));
        REQUIRE(build.commit().get());
        const auto blooms =
            stored_paths(env.dir() / "idx", IndexExtension::Bloom);
        CHECK(holds(blooms, "s"));
        CHECK_FALSE(holds(blooms, "k"));
    }

    // A path that keeps zones only holds and charges no bloom, also when the
    // file builds blooms for its other paths.
    TEST_CASE("a path mask decides the blooms a chunk charges") {
        ChunkIndexerConfig all;
        all.extra_dimensions = {"size"};
        ChunkIndexerConfig mixed = all;
        mixed.path_summaries = {{"size", "size", {IndexExtension::Zonemap}}};
        std::uint64_t resident[2] = {};
        for (int i = 0; i < 2; ++i) {
            TestEnvironment env(10);
            dstd::StringIntern intern;
            auto build = start_build(env.dir() / "idx");
            BloomFold fold(intern, i == 0 ? all : mixed);
            feed_tier(fold, intern, 3);
            resident[i] = fold.chunk_resident_bytes(1);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
            const auto zones =
                stored_paths(env.dir() / "idx", IndexExtension::Zonemap);
            const auto blooms =
                stored_paths(env.dir() / "idx", IndexExtension::Bloom);
            CHECK(holds(zones, "size"));
            CHECK(holds(blooms, "size") == (i == 0));
            CHECK(holds(blooms, "name"));
        }
        INFO("all ", resident[0], " mixed ", resident[1]);
        CHECK(resident[1] < resident[0]);
    }

    // An append that keeps zones only reads none of the blooms the file
    // already has.
    TEST_CASE("a zonemap append reads no stored bloom") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig all;
        all.extra_dimensions = {"size"};
        const dstd::Path root = env.dir() / "idx";
        {
            auto build = start_build(root);
            BloomFold fold(intern, all);
            feed_tier(fold, intern, 3);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        }
        REQUIRE(holds(stored_paths(root, IndexExtension::Bloom), "name"));
        ChunkIndexerConfig zones = all;
        zones.extensions = {IndexExtension::Zonemap};
        auto index = dftracer::utils::trace::index::Index::open(
            dftracer::utils::trace::index::normalize_index_root(root));
        REQUIRE(index);
        const auto snapshot = dftu_utils_test::index_take(index->snapshot());
        const auto file = snapshot.file("f.pfw.gz");
        REQUIRE(file.has_value());
        auto build = index->build("f.pfw.gz", {});
        REQUIRE(build);
        const TierWork before = tier_work();
        BloomFold fold(intern, zones);
        fold.continue_file(&snapshot, &*file, 3);
        feed_tier(fold, intern, 2, 3);
        dftu_utils_test::ok(fold.write(*build));
        const TierWork made = tier_work() - before;
        CHECK(made.blooms == 0);
        REQUIRE(build->commit().get());
        CHECK(holds(stored_paths(root, IndexExtension::Zonemap), "size"));
    }

    // An append that spills writes its runs past the stored chunks, and its
    // file records hold the stored counts and the new ones, as a build of
    // the whole trace does.
    TEST_CASE("an append that spills keeps the stored chunks and counts") {
        constexpr std::uint64_t OLD = 3;
        constexpr std::uint64_t NEW = 3 + BloomFold::SPILL_LAG;
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extra_dimensions = {"size"};
        const dstd::Path whole = env.dir() / "whole";
        {
            auto build = start_build(whole);
            BloomFold fold(intern, config);
            feed_tier(fold, intern, OLD + NEW);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        }
        const dstd::Path root = env.dir() / "appended";
        {
            auto build = start_build(root);
            BloomFold fold(intern, config);
            feed_tier(fold, intern, OLD);
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        }
        {
            auto index = dftracer::utils::trace::index::Index::open(
                dftracer::utils::trace::index::normalize_index_root(root));
            REQUIRE(index);
            const auto snapshot =
                dftu_utils_test::index_take(index->snapshot());
            const auto file = snapshot.file("f.pfw.gz");
            REQUIRE(file.has_value());
            auto build = index->build("f.pfw.gz", {});
            REQUIRE(build);
            BloomFold fold(intern, config);
            fold.continue_file(&snapshot, &*file, OLD);
            // A share of one byte queues each finished chunk for a run.
            fold.enable_spill(1, *build);
            feed_tier(fold, intern, NEW, OLD);
            Runtime rt(2);
            dftu_utils_test::ok(rt.block_on(fold.write_run()));
            CHECK(fold.spill_runs() >= 1);
            dftu_utils_test::ok(rt.block_on(fold.write_on_pool(*build)));
            rt.shutdown();
            dftu_utils_test::ok(fold.write(*build));
            // An append adds to the stored copies, as the batch writer does.
            build->keep_older_copies();
            REQUIRE(build->commit().get());
        }
        const auto want =
            dftu_utils_test::index_snapshot((whole / ".dftindex").str());
        const auto got =
            dftu_utils_test::index_snapshot((root / ".dftindex").str());
        const auto want_file = want.file("f.pfw.gz");
        const auto got_file = got.file("f.pfw.gz");
        REQUIRE(want_file.has_value());
        REQUIRE(got_file.has_value());
        const auto want_rows = dftu_utils_test::index_take(
            dftracer::utils::trace::index::chunk_stats(want, *want_file));
        const auto got_rows = dftu_utils_test::index_take(
            dftracer::utils::trace::index::chunk_stats(got, *got_file));
        REQUIRE(want_rows.size() == OLD + NEW);
        REQUIRE(got_rows.size() == want_rows.size());
        for (std::size_t i = 0; i < want_rows.size(); ++i) {
            CAPTURE(i);
            CHECK(got_rows[i].checkpoint_idx == want_rows[i].checkpoint_idx);
            CHECK(got_rows[i].stats.total_events ==
                  want_rows[i].stats.total_events);
        }
        const auto want_stats = dftu_utils_test::index_take(
            dftracer::utils::trace::index::scalar_stats(want, *want_file));
        const auto got_stats = dftu_utils_test::index_take(
            dftracer::utils::trace::index::scalar_stats(got, *got_file));
        REQUIRE(want_stats.has_value());
        REQUIRE(got_stats.has_value());
        CHECK(got_stats->chunk_count == want_stats->chunk_count);
        CHECK(got_stats->stats.total_events == want_stats->stats.total_events);
        CHECK(got_stats->stats.name_counts.size() ==
              want_stats->stats.name_counts.size());
        const auto want_pids = dftu_utils_test::index_take(
            dftracer::utils::trace::index::pid_tid_counts(want, *want_file));
        const auto got_pids = dftu_utils_test::index_take(
            dftracer::utils::trace::index::pid_tid_counts(got, *got_file));
        REQUIRE(want_pids.has_value());
        REQUIRE(got_pids.has_value());
        CHECK(got_pids->size() == want_pids->size());
        for (const auto& [k, v] : *want_pids) {
            CAPTURE(k);
            const auto it = got_pids->find(k);
            REQUIRE(it != got_pids->end());
            CHECK(it->second == v);
        }
    }

    // A path without zones keeps no bounds, and still counts where it is
    // present.
    TEST_CASE("a bloom tier keeps no bounds of the fixed dimensions") {
        for (const bool zoned : {false, true}) {
            CAPTURE(zoned);
            dstd::StringIntern intern;
            ChunkIndexerConfig config;
            config.extra_dimensions = {"size"};
            config.extensions = {IndexExtension::Bloom};
            if (zoned) config.extensions.add(IndexExtension::Zonemap);
            BloomFold fold(intern, config);
            feed_tier(fold, intern, 2);
            const auto* chunks = fold.file_chunks("f.pfw.gz");
            REQUIRE(chunks != nullptr);
            for (const auto& [cp, chunk] : *chunks) {
                for (const auto& ds : chunk.fixed_dim_stats) {
                    CAPTURE(ds.dimension);
                    CHECK(ds.zoned == zoned);
                    if (ds.present > 0)
                        CHECK(ds.zone.bounds().has_bounds() == zoned);
                }
                REQUIRE(chunk.extra_dim_stats.size() == 1);
                CHECK(chunk.extra_dim_stats[0].present > 0);
                CHECK(chunk.extra_dim_stats[0].zone.bounds().has_bounds() ==
                      zoned);
            }
        }
    }

    // A tier without blooms charges its auto keys no bloom bytes, so a cap
    // the blooms would fill still keeps the zones.
    TEST_CASE("a zonemap tier charges no bloom bytes for its auto keys") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extra_dimensions = {"size", "a", "b"};
        config.extensions = {IndexExtension::Zonemap};
        // One file bloom of these settings per chunk and named dimension
        // passes the cap of a tiny file.
        config.expected_entries_per_chunk = std::size_t{1} << 20;
        config.false_positive_rate = 0.001;
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern, config);
        fold.set_file_bytes(1);
        feed_tier(fold, intern, 2);
        dftu_utils_test::ok(fold.write(build));
        REQUIRE(build.commit().get());
        const auto zones =
            stored_paths(env.dir() / "idx", IndexExtension::Zonemap);
        CHECK(holds(zones, "seq"));
        CHECK(holds(zones, "path"));
    }

#if DFTRACER_UTILS_TEST_PROBES
    // A run under the floor stays queued while the unit the caller asks room
    // for fits, and goes to disk when it does not.
    TEST_CASE("a small run waits only while the unit asked for fits") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern);
        fold.enable_spill(std::uint64_t{1} << 40, build);
        const auto charge =
            dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1} << 30);
        fold.charge_to(charge);
        feed_tier(fold, intern, 3);
        static int staged = 0;
        staged = 0;
        g_bloom_run_staged_probe = [](dstd::StringView) { ++staged; };
        run_here(fold.spill_now(0));
        CHECK(staged == 0);
        run_here(fold.spill_now(charge->cap() / 2));
        CHECK(staged == 0);
        run_here(fold.spill_now(charge->cap() + 1));
        g_bloom_run_staged_probe = nullptr;
        CHECK(staged == 1);
        dftu_utils_test::ok(fold.write(build));
        REQUIRE(build.commit().get());
    }
#endif

#if DFTRACER_UTILS_TEST_PROBES
    // The paths of the file sum to four times its budget. Each step copies a
    // bounded part of them, so the copies never pass the room it opened.
    TEST_CASE("a catalog of long paths goes to the build in bounded steps") {
        constexpr std::uint64_t CAP = std::uint64_t{64} << 20;
        constexpr std::size_t PATH_BYTES = std::size_t{64} << 10;
        constexpr std::size_t PATHS = 4096;
        TestEnvironment env(10);
        const auto charge = dstd::make_shared<trace::index::FileCharge>(CAP);
        dstd::String text;
        std::mt19937_64 random(7);
        while (text.size() < PATH_BYTES + PATHS)
            text += static_cast<char>('a' + random() % 26);
        dstd::StringIntern intern;
        CatalogPaths catalog;
        for (std::size_t i = 0; i < PATHS; ++i)
            catalog[intern.get_or_insert(
                dstd::StringView(text).substr(i, PATH_BYTES))] = {};
        {
            auto build = start_build(env.dir() / "idx");
            trace::index::charge_to(build, charge);
            // As in a build, the store's buffers are not the file's: on a slow
            // disk they wait longer.
            trace::index::stage_in(build,
                                   &memory::detail::Manager::get().general());
            const ProbeReset probes;
            trace::index::event_cost::g_due_put_peak = 0;
            dftu_utils_test::ok(
                run_here([&]() -> coro::CoroTask<dstd::Result<void>> {
                    auto held = co_await trace::index::claim(build);
                    co_return co_await put_catalog_paths(held->build(), catalog,
                                                         intern, charge.get(),
                                                         held.get());
                }()));
            build.finish(IndexExtension::Catalog, 0);
            // Once a stage is due, one step at most is put before it runs.
            const std::uint64_t put = trace::index::event_cost::g_due_put_peak;
            MESSAGE("put at once ", put);
            CHECK(put > 0);
            CHECK(
                put <=
                2 * common::constants::file_admission::FINAL_WRITE_STEP_BYTES);
            REQUIRE(build.commit().get());
        }
        const auto snapshot = dftu_utils_test::index_snapshot(
            (env.dir() / "idx" / ".dftindex").str());
        const auto file = snapshot.file("f.pfw.gz");
        REQUIRE(file.has_value());
        std::size_t stored = 0;
        dftu_utils_test::ok(trace::index::for_each_catalog_path(
            snapshot, *file,
            [&](dstd::StringView path, const trace::index::store::PathStat&) {
                stored += path.size() == PATH_BYTES;
            }));
        CHECK(stored == PATHS);
    }

    // The aggregation row finds no room at the last write, and the chunks the
    // bloom fold still holds give it back.
    TEST_CASE("the last write of the aggregation spills the bloom chunks") {
        using trace::index::schemas::dft::agg::AggregationFold;
        constexpr std::uint64_t BINS = 600'000;
        TestEnvironment env(10);
        const memory::PoolHandle pool = memory::detail::current_pool().child(
            "test last write", memory::PoolKind::Results);
        const auto charge =
            dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1} << 30);
        charge->measure(pool.get());
        {
            const memory::detail::Scope in_pool(*pool);
            dstd::StringIntern intern;
            auto build = start_build(env.dir() / "idx");
            auto agg_config =
                trace::index::schemas::dft::agg::standard_aggregation_config();
            agg_config.time_interval_us = 50;
            AggregationFold agg(intern, agg_config);
            agg.write_through(build);
            agg.charge_to(charge);
            dstd::Vector<FoldEvent> events(BINS);
            for (std::uint64_t i = 0; i < BINS; ++i) {
                events[i].phase = trace::RecordPhase::Complete;
                events[i].cat_id = intern.get_or_insert("POSIX");
                events[i].name_id = intern.get_or_insert("read");
                events[i].pid = 1;
                events[i].tid = 1;
                events[i].ts = i * 50;
                events[i].dur = 5;
                events[i].has_dur = true;
            }
            ScanUnit unit;
            unit.file_path = dstd::Path("f.pfw.gz");
            dftu_utils_test::ok(agg.step(FoldBatch{events, unit}));
            const std::uint64_t before = charge->exact();
            ChunkIndexerConfig config;
            config.extra_dimensions = {"size", "path"};
            config.expected_entries_per_chunk = std::size_t{1} << 20;
            config.false_positive_rate = 0.001;
            BloomFold bloom(intern, config);
            bloom.enable_spill(std::uint64_t{1} << 40, build);
            bloom.charge_to(charge);
            feed_tier(bloom, intern, 8);
            const std::uint64_t chunks = charge->exact() - before;
            // Less than the row or a run of it takes, and enough for one chunk.
            const std::uint64_t left = chunks / 4;
            MESSAGE("chunks ", chunks);
            auto other = charge->open(charge->cap() - charge->exact() - left);
            REQUIRE(other);
            FoldRelief relief;
            relief.charge = charge.get();
            relief.build = &build;
            relief.bloom = &bloom;
            relief.agg = &agg;
            charge->relieve_with(&relief);
            static int staged = 0;
            staged = 0;
            g_bloom_run_staged_probe = [](dstd::StringView) { ++staged; };
            const auto runs =
                trace::index::schemas::dft::agg::g_agg_slot_runs.load();
            const auto wrote =
                run_here([&]() -> coro::CoroTask<dstd::Result<void>> {
                    auto held = co_await trace::index::claim(build);
                    co_return co_await agg.write_on_claim(*held);
                }());
            g_bloom_run_staged_probe = nullptr;
            charge->relieve_with(nullptr);
            dftu_utils_test::ok(wrote);
            CHECK(staged > 0);
            CHECK(trace::index::schemas::dft::agg::g_agg_slot_runs.load() ==
                  runs);
            other->end();
            dftu_utils_test::ok(bloom.write(build));
            REQUIRE(build.commit().get());
        }
        charge->measure(nullptr);
    }
#endif

    // The run finds its room before it takes the claim on the build, and
    // another file has taken that room when it gets the claim. It gives the
    // claim back, and the driver spills the rows of the file for it.
    TEST_CASE("a bloom run refused under the claim goes on after the ladder") {
        constexpr std::uint64_t LEFT = std::uint64_t{1} << 20;
        TestEnvironment env(10);
        TwoFolds f(env.dir() / "idx", std::size_t{1} << 20, 1);
        f.feed_agg(20'000, false);
        feed_tier(f.bloom, f.intern, 5 + BloomFold::SPILL_LAG);
        REQUIRE(f.bloom.spill_pending());
        const std::uint64_t bytes = f.bloom.next_run_bytes();
        REQUIRE(bytes > LEFT);
        const std::size_t slots = f.agg.open_slots();
        REQUIRE(slots >= 20'000);
#if DFTRACER_UTILS_TEST_PROBES
        const auto refused = g_bloom_runs_refused.load();
#endif
        std::array<Fold*, 2> folds{&f.agg, &f.bloom};
        IndexFoldDriver driver(f.intern, folds, dstd::Path("f.pfw.gz"),
                               env.dir() / "idx");
        driver.charge_to(f.charge);
        driver.stage_to(f.build);
        dstd::Result<void> flushed;
        trace::index::FileCharge::Allowance other;
        dstd::UniquePtr<trace::index::Claim> held;
        auto flush = [&]() -> coro::CoroTask<void> {
            flushed = co_await driver.flush();
        };
        auto take_room = [&]() -> coro::CoroTask<void> {
            // The run that waits for the claim took the flag.
            CHECK_FALSE(f.bloom.spill_pending());
            CHECK(f.charge->fits(bytes));
            other = f.leave(LEFT);
            CHECK_FALSE(f.charge->fits(bytes));
            held.reset();
            co_return;
        };
        // One thread runs both tasks, so the room goes once the flush waits.
        run_here(
            coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
                held = co_await trace::index::claim(f.build);
                scope.spawn(flush);
                scope.spawn(take_room);
            }));
        dftu_utils_test::ok(flushed);
#if DFTRACER_UTILS_TEST_PROBES
        CHECK(g_bloom_runs_refused.load() == refused + 1);
#endif
        // The rows went to disk, and the run to the build.
        CHECK(f.agg.open_slots() == 0);
        CHECK_FALSE(f.bloom.spill_pending());
        CHECK(f.bloom.spill_runs() >= 1);
        other.end();
        driver.seal();
        dftu_utils_test::ok(f.agg.write(f.build));
        dftu_utils_test::ok(f.bloom.write(f.build));
        dftu_utils_test::ok(run_here(f.build.commit()));
    }

    // A gap of empty checkpoints is one range until each is encoded, so a
    // release in the last write takes no memory that grows with the gap.
    TEST_CASE("a spill over a long gap takes no memory that grows with it") {
        constexpr std::uint64_t GAP = SLOW_BUILD ? 500 : 1500;
        constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
        constexpr std::uint64_t LEFT = 4 * MIB;
        // Small filters, since each empty checkpoint of the index holds them.
        constexpr std::size_t ENTRIES = std::size_t{1} << 13;
        constexpr std::uint64_t CHUNKS = 80;
        TestEnvironment env(10);
        std::array<std::uint64_t, 2> peaks{};
        auto feed = [](TwoFolds& f, std::uint64_t gap) {
            f.feed_agg(60'000, true);
            feed_tier(f.bloom, f.intern, CHUNKS);
            feed_tier(f.bloom, f.intern, 4, CHUNKS + gap);
        };
        for (const std::size_t at : {0, 1}) {
            const std::uint64_t gap = (at + 1) * GAP;
            CAPTURE(gap);
            const dstd::Path tight = env.dir() / dstd::fmt<"tight{}">(at);
            const dstd::Path free = env.dir() / dstd::fmt<"free{}">(at);
            {
                TwoFolds f(tight, ENTRIES, std::uint64_t{1} << 40);
                feed(f, gap);
                const std::uint64_t held = f.charge->exact();
                FoldRelief relief;
                relief.charge = f.charge.get();
                relief.build = &f.build;
                relief.bloom = &f.bloom;
                relief.agg = &f.agg;
                f.charge->relieve_with(&relief);
                auto other = f.leave(LEFT);
                CHECK(f.bloom.spill_runs() == 0);
                dftu_utils_test::ok(
                    run_here([&]() -> coro::CoroTask<dstd::Result<void>> {
                        auto claimed = co_await trace::index::claim(f.build);
                        auto put = co_await f.agg.write_on_claim(*claimed);
                        f.charge->relieve_with(nullptr);
                        // The bloom fold gave the room of the columns.
                        CHECK(f.bloom.spill_runs() >= 1);
                        if (put)
                            co_await f.bloom.write_on_pool(f.build,
                                                           claimed.get());
                        co_return put;
                    }()));
                peaks[at] = f.charge->peak();
                CHECK(peaks[at] <= held + LEFT + f.charge->slack());
                other.end();
                dftu_utils_test::ok(f.bloom.write(f.build));
                dftu_utils_test::ok(run_here(f.build.commit()));
            }
            {
                TwoFolds f(free, ENTRIES, std::uint64_t{1} << 40);
                feed(f, gap);
                dftu_utils_test::ok(f.agg.write(f.build));
                dftu_utils_test::ok(f.bloom.write(f.build));
                CHECK(f.bloom.spill_runs() == 0);
                dftu_utils_test::ok(run_here(f.build.commit()));
            }
            const auto got = dump_index(tight);
            CHECK(got.size() > gap);
            CHECK(got == dump_index(free));
        }
        MESSAGE("peaks " << peaks[0] << " " << peaks[1]);
        CHECK(peaks[1] <= peaks[0] + 1 * MIB);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // The parse in flight holds the room that the encode of a bloom chunk
    // needs and less than the counter columns need, and the chunks hold the
    // rest. So the columns fit only when the whole ladder runs again after the
    // parse.
    TEST_CASE("the ladder writes a bloom chunk once a parse has ended") {
        constexpr std::uint64_t LINE = std::uint64_t{2} << 20;
        constexpr std::uint64_t LEFT = std::uint64_t{64} << 10;
        // More pieces than the chains hold, so the driver waits for the one
        // that stops before it gets to the long line.
        constexpr std::size_t PIECES = 70;
        constexpr std::uint64_t CHUNKS = 24;
        constexpr std::size_t COUNTERS = 400'000;
        // Each counter is a row of more bytes than this in the columns.
        constexpr std::uint64_t ROW_BYTES = 150;
        TestEnvironment env(10);
        // Made before the folds, whose pool this thread allocates in later.
        auto text_of = [](std::size_t n, std::size_t blob) {
            dstd::String text = dstd::fmt<
                "{\"ph\":1,\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ts\":{},\"dur\":1,\"args\":{\"blob\":\"">(n, n);
            text.append(blob, 'x');
            text += "\"}}\n";
            return text;
        };
        const dstd::String small = text_of(0, 8);
        const dstd::String large = text_of(1, LINE);
        TwoFolds f(env.dir() / "idx", std::size_t{1} << 19,
                   std::uint64_t{1} << 40);
        const std::uint64_t empty = f.charge->exact();
        feed_tier(f.bloom, f.intern, CHUNKS);
        const std::uint64_t chunks = f.charge->exact() - empty;
        f.feed_agg(COUNTERS, true);
        std::array<Fold*, 2> folds{&f.agg, &f.bloom};
        IndexFoldDriver driver(f.intern, folds, dstd::Path("f.pfw.gz"),
                               env.dir() / "idx");
        driver.charge_to(f.charge);
        driver.stage_to(f.build);
        ParseGate gate(nullptr, 2 * PIECES);
        driver.set_parse_gate(gate);
        static std::uint64_t awaited = 0;
        static std::atomic<bool> late{false};
        awaited = g_parses_awaited.load();
        late.store(false);
        // The last piece parses until the driver waits for it.
        g_parse_probe.store([](std::size_t cp) {
            if (cp != CHUNKS + 1) return;
            constexpr auto LIMIT = std::chrono::minutes(10);
            const auto end = dstd::steady_now() + LIMIT;
            while (g_parses_awaited.load() == awaited) {
                if (dstd::steady_now() > end) {
                    late.store(true);
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
        const auto second = g_second_ladders.load();
        dstd::Result<void> stepped;
        trace::index::FileCharge::Allowance other;
        std::uint64_t parse = 0;
        Runtime runtime(4);
        auto drive = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            driver.bind_scope(&scope);
            for (std::size_t n = 0; n < PIECES && stepped; ++n)
                stepped = co_await driver.on_chunk(small, CHUNKS);
            if (stepped) stepped = co_await driver.on_chunk(large, CHUNKS + 1);
            parse = f.charge->open_bytes();
            other = f.leave(LEFT);
            if (stepped) stepped = co_await driver.flush();
        };
        dftu_utils_test::ok(runtime.block_on(coro::with_scope(drive)));
        g_parse_probe.store(nullptr);
        runtime.shutdown();
        MESSAGE("chunks " << chunks << " parse " << parse);
        CHECK(parse >= 2 * (chunks / CHUNKS));
        CHECK(parse + LEFT < COUNTERS * ROW_BYTES);
        dftu_utils_test::ok(stepped);
        CHECK_FALSE(late.load());
        CHECK(g_parses_awaited.load() > awaited);
        CHECK(g_second_ladders.load() > second);
        // A run of the few open rows may come too, but frees next to nothing.
        CHECK(f.bloom.spill_runs() >= 1);
        other.end();
        driver.seal();
        dftu_utils_test::ok(f.agg.write(f.build));
        dftu_utils_test::ok(f.bloom.write(f.build));
        dftu_utils_test::ok(run_here(f.build.commit()));
    }
#endif

    // The marker of a skipped bloom still copies its dimension's name into a
    // key and into the build.
    TEST_CASE("a skipped file bloom holds nothing and asks for its marker") {
        constexpr std::size_t NAME_BYTES = std::size_t{1} << 20;
        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = std::size_t{1} << 16;
        REQUIRE(config.validate());
        const dstd::Vector<dstd::String> dims{dstd::String(NAME_BYTES, 'k')};
        const dstd::String& name = dims[0];
        BloomCore::FileAccumulator acc(config);
        BloomCore::FinishCursor cursor;
        cursor.part = BloomCore::FinishCursor::Part::ExtraBlooms;
        auto asks = [&] {
            return BloomCore::finish_bytes(
                acc, config, dims, cursor,
                common::constants::file_admission::FINAL_WRITE_STEP_BYTES);
        };
        BloomCore::ChunkState chunk;
        chunk.extra_dim_stats.resize(1);
        chunk.extra_dim_stats[0].present = 1;
        chunk.extra_value_hashes.push_back({1, 2, 3});
        BloomCore::fold_chunk(acc, chunk, dims, config);
        REQUIRE_FALSE(acc.extra(name).bloom.filter().empty());
        CHECK(asks() >=
              acc.extra(name).bloom.filter().size_bytes() + 2 * NAME_BYTES);
        chunk.extra_dim_stats[0].opaque = true;
        BloomCore::fold_chunk(acc, chunk, dims, config);
        CHECK(acc.extra(name).skip);
        CHECK(acc.extra(name).bloom.filter().empty());
        CHECK(asks() >= 2 * NAME_BYTES);
        CHECK(asks() < 2 * NAME_BYTES + 1024);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // A batch inside a chunk moves no spill on, so only the batch that starts
    // a checkpoint reads the meter.
    TEST_CASE("a spilling fold reads its meter once per chunk") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern);
        fold.enable_spill(std::uint64_t{1} << 40, build);
        fold.charge_to(dstd::make_shared<trace::index::FileCharge>(
            std::uint64_t{1} << 40));
        const dstd::Vector<dstd::String> lines{
            R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,)"
            R"("dur":1,"args":{"k":"v"}})"};
        auto events = events_of(lines, intern);
        constexpr std::uint64_t CHUNKS = 4;
        constexpr int BATCHES = 64;
        const std::uint64_t before = trace::index::audit::g_due_reads.load();
        for (std::uint64_t cp = 0; cp < CHUNKS; ++cp) {
            ScanUnit unit;
            unit.file_path = dstd::Path("f.pfw.gz");
            unit.index_path = env.dir() / ".dftindex";
            unit.checkpoint_idx = cp;
            for (int b = 0; b < BATCHES; ++b)
                dftu_utils_test::ok(fold.step(
                    FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
        }
        const std::uint64_t reads =
            trace::index::audit::g_due_reads.load() - before;
        INFO("meter reads ", reads);
        CHECK(reads <= 2 * CHUNKS);
    }

    // A file bloom the tier does not write takes no room: a zonemap tier
    // whose blooms would hold megabytes opens what a tiny one does.
    TEST_CASE("a tier opens room only for the file blooms it writes") {
        auto peak_of = [](const ChunkIndexerConfig& config) {
            TestEnvironment env(10);
            dstd::StringIntern intern;
            auto build = start_build(env.dir() / "idx");
            BloomFold fold(intern, config);
            auto charge = dstd::make_shared<trace::index::FileCharge>(
                std::uint64_t{1} << 40);
            fold.charge_to(charge);
            ProbeReset probes;
            feed_tier(fold, intern, 2);
            Runtime rt(2);
            dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
            rt.shutdown();
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
            return g_window_peak.load();
        };
        ChunkIndexerConfig tiny;
        tiny.extra_dimensions = {"size"};
        tiny.extensions = {IndexExtension::Zonemap};
        ChunkIndexerConfig costly = tiny;
        costly.expected_entries_per_chunk = std::size_t{1} << 20;
        costly.false_positive_rate = 0.001;
        const std::uint64_t small = peak_of(tiny);
        const std::uint64_t big = peak_of(costly);
        INFO("tiny ", small, " costly ", big);
        CHECK(small > 0);
        CHECK(big < small + (std::uint64_t{1} << 20));
    }
#endif

    // A write feed flushes the driver inside one member. The values of the
    // chunk come back after each flush and must still count once.
    TEST_CASE("flushes inside one chunk keep its auto values once") {
        auto build_with = [](dstd::PathView root, bool flush_each) {
            dstd::StringIntern intern;
            ChunkIndexerConfig config;
            config.extra_dimensions.clear();
            config.auto_max_distinct = 8;
            REQUIRE(config.validate());
            BloomFold fold(intern, config);
            std::array<trace::views::detail::Fold*, 1> folds{&fold};
            auto build = start_build(root);
            {
                IndexFoldDriver driver(intern, folds, dstd::Path("f.pfw.gz"),
                                       dstd::Path(root));
                dftu_utils_test::ok(dftu_utils_test::run_here(
                    [&]() -> coro::CoroTask<dstd::Result<void>> {
                        for (int part = 0; part < 6; ++part) {
                            dstd::String text;
                            for (int i = 0; i < 40; ++i)
                                dstd::fmt_append<
                                    "{\"ph\":1,\"name\":\"read\",\"cat\":"
                                    "\"POSIX\",\"pid\":1,\"tid\":1,\"ts\":{},"
                                    "\"dur\":1,\"args\":{\"mode\":\"m{}\"}}"
                                    "\n">(text, part * 100 + i, i % 5);
                            auto fed = co_await driver.on_chunk(text, 0);
                            if (!fed) co_return fed;
                            if (flush_each) {
                                auto flushed = co_await driver.flush();
                                if (!flushed) co_return flushed;
                            }
                        }
                        co_return co_await driver.flush();
                    }()));
                driver.seal();
            }
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
        };
        TestEnvironment env(10);
        build_with(env.dir() / "once", false);
        build_with(env.dir() / "each", true);
        // Five values fit the cap of eight, so the chunk keeps its bloom.
        CHECK(holds(stored_paths(env.dir() / "each",
                                 trace::index::store::IndexExtension::Bloom),
                    "mode"));
        CHECK(dftu_utils_test::dump_index(env.dir() / "once") ==
              dftu_utils_test::dump_index(env.dir() / "each"));
    }

    // Two slices of one chunk that kept the same value texts merge into one
    // chunk that counts each text once, so the merge keeps its bloom.
    TEST_CASE("a merge of two slices counts a text both kept once") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extra_dimensions.clear();
        config.auto_max_distinct = 8;
        REQUIRE(config.validate());
        auto feed = [&](BloomFold& fold, int from) {
            std::array<trace::views::detail::Fold*, 1> folds{&fold};
            IndexFoldDriver driver(intern, folds, dstd::Path("f.pfw.gz"),
                                   dstd::Path(env.dir()));
            dftu_utils_test::ok(dftu_utils_test::run_here(
                [&]() -> coro::CoroTask<dstd::Result<void>> {
                    dstd::String text;
                    for (int i = 0; i < 40; ++i)
                        dstd::fmt_append<
                            "{\"ph\":1,\"name\":\"read\",\"cat\":\"POSIX\","
                            "\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":1,"
                            "\"args\":{\"mode\":\"m{}\"}}\n">(text, from + i,
                                                              i % 5);
                    auto fed = co_await driver.on_chunk(text, 0);
                    if (!fed) co_return fed;
                    co_return co_await driver.flush();
                }()));
            driver.seal();
        };
        BloomFold first(intern, config);
        BloomFold second(intern, config);
        feed(first, 0);
        feed(second, 1000);
        dftu_utils_test::ok(first.merge(second));
        auto build = start_build(env.dir() / "idx");
        dftu_utils_test::ok(first.write(build));
        REQUIRE(build.commit().get());
        // Five texts on each side, ten without the dedup: past the cap.
        CHECK(holds(stored_paths(env.dir() / "idx",
                                 trace::index::store::IndexExtension::Bloom),
                    "mode"));
    }

    // One slice ended and holds its values as texts. The other still names
    // them by id in its live value table.
    TEST_CASE("a merge of ids into texts counts a value both kept once") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extra_dimensions.clear();
        config.auto_max_distinct = 8;
        REQUIRE(config.validate());
        BloomFold texts(intern, config);
        BloomFold ids(intern, config);
        std::array<trace::views::detail::Fold*, 1> texts_only{&texts};
        std::array<trace::views::detail::Fold*, 1> ids_only{&ids};
        IndexFoldDriver ended(intern, texts_only, dstd::Path("f.pfw.gz"),
                              dstd::Path(env.dir()));
        IndexFoldDriver live(intern, ids_only, dstd::Path("f.pfw.gz"),
                             dstd::Path(env.dir()));
        for (auto* driver : {&ended, &live})
            dftu_utils_test::ok(dftu_utils_test::run_here(
                [&]() -> coro::CoroTask<dstd::Result<void>> {
                    dstd::String text;
                    for (int i = 0; i < 40; ++i)
                        dstd::fmt_append<
                            "{\"ph\":1,\"name\":\"read\",\"cat\":\"POSIX\","
                            "\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":1,"
                            "\"args\":{\"mode\":\"m{}\"}}\n">(text, i, i % 5);
                    auto fed = co_await driver->on_chunk(text, 0);
                    if (!fed) co_return fed;
                    co_return co_await driver->flush();
                }()));
        ended.seal();
        dftu_utils_test::ok(texts.merge(ids));
        auto build = start_build(env.dir() / "idx");
        dftu_utils_test::ok(texts.write(build));
        REQUIRE(build.commit().get());
        CHECK(holds(stored_paths(env.dir() / "idx",
                                 trace::index::store::IndexExtension::Bloom),
                    "mode"));
    }

    // Each buffer of a carried line is small, so they ask together. The line
    // ends the build before the buffers it copies between pass the cap.
    TEST_CASE("a line carried in small steps asks for its room") {
        constexpr std::size_t STEP = std::size_t{100} << 10;
        constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
        // A cap for each place in a doubling where the first refusal falls.
        std::uint64_t cap = 0;
        SUBCASE("8/8") { cap = MIB; }
        SUBCASE("9/8") { cap = MIB + MIB / 8; }
        SUBCASE("10/8") { cap = MIB + MIB / 4; }
        SUBCASE("12/8") { cap = MIB + MIB / 2; }
        TestEnvironment env(10);
        auto pool = memory::detail::current_pool().child(
            "test carry", memory::PoolKind::Results);
        auto charge = dstd::make_shared<trace::index::FileCharge>(cap);
        charge->measure(pool.get());
        {
            const memory::detail::Scope in_file(*pool);
            dstd::StringIntern intern;
            IndexFoldDriver driver(intern, {}, dstd::Path("f.pfw.gz"),
                                   env.dir());
            driver.charge_to(charge);
            const dstd::String step(STEP, 'x');
            std::uint64_t carried = 0;
            auto fed = dftu_utils_test::run_here(
                [&]() -> coro::CoroTask<dstd::Result<void>> {
                    for (; carried < 4 * cap; carried += STEP) {
                        auto one = co_await driver.on_chunk(step, 0);
                        if (!one) co_return one;
                    }
                    co_return dstd::Result<void>{};
                }());
            dftu_utils_test::expect_error(
                std::move(fed), common::ErrorCode::MemoryBudgetExceeded);
            INFO("carried ", carried);
            CHECK(carried <= cap / 2 + STEP);
            driver.seal();
        }
        charge->measure(nullptr);
    }

    // The last pieces of a file can leave its build past the budget. The last
    // flush relieves and settles as a piece edge does, so the file ends with
    // a budget error.
    TEST_CASE("a build past its budget at the last flush ends with an error") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        REQUIRE(config.validate());
        BloomFold fold(intern, config);
        std::array<trace::views::detail::Fold*, 1> folds{&fold};
        constexpr std::uint64_t CAP = std::uint64_t{1} << 20;
        auto build_charge = dstd::make_shared<trace::index::FileCharge>(
            CAP, nullptr, trace::index::FileCharge::Level::Build);
        auto file_charge =
            dstd::make_shared<trace::index::FileCharge>(CAP, build_charge);
        const std::uint64_t other =
            CAP +
            4 * ParseGate::piece_bytes(IndexFoldDriver::PARSE_PIECE_BYTES);
        // Another file of the build, whose state is in a pool of its own.
        auto other_pool = memory::detail::current_pool().child("test other");
        auto other_charge =
            dstd::make_shared<trace::index::FileCharge>(CAP, build_charge);
        other_charge->measure(other_pool.get());
        dstd::String other_state;
        IndexFoldDriver driver(intern, folds, dstd::Path("f.pfw.gz"),
                               env.dir());
        driver.charge_to(file_charge);
        auto ran = dftu_utils_test::run_here(
            [&]() -> coro::CoroTask<dstd::Result<void>> {
                dstd::String text;
                for (int i = 0; i < 40; ++i)
                    dstd::fmt_append<
                        "{\"ph\":1,\"name\":\"read\",\"cat\":\"POSIX\","
                        "\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":1}\n">(text, i);
                auto fed = co_await driver.on_chunk(text, 0);
                if (!fed) co_return fed;
                // Another file's state fills the build while this one ends.
                {
                    const memory::detail::Scope in_other(*other_pool);
                    other_state.assign(other, 'o');
                }
                other_charge->exact();
                co_return co_await driver.flush();
            }());
        dftu_utils_test::expect_error(std::move(ran),
                                      common::ErrorCode::MemoryBudgetExceeded);
        driver.seal();
        other_state = dstd::String();
        other_charge->measure(nullptr);
    }

    TEST_CASE("a file bloom that no value reached charges nothing") {
        using BloomCore = trace::index::schemas::dft::BloomCore;
        ChunkIndexerConfig config;
        config.extra_dimensions = {"size"};
        config.extensions = {IndexExtension::Zonemap, IndexExtension::Bloom};
        config.expected_entries_per_chunk = std::size_t{1} << 20;
        config.false_positive_rate = 0.001;
        REQUIRE(config.validate());
        BloomCore::FileAccumulator acc(config);
        // No dimension has a value yet: no file bloom holds bytes.
        CHECK(BloomCore::file_bloom_bytes(acc, config) == 0);
        REQUIRE_FALSE(acc.fixed_blooms.empty());
        const std::uint64_t value = 7;
        acc.fixed_blooms[0].add_u64(dstd::Span<const std::uint64_t>(&value, 1));
        // The dimension a value reached charges its filter, and only it.
        CHECK(BloomCore::file_bloom_bytes(acc, config) ==
              acc.fixed_blooms[0].filter().size_bytes());
    }

#if DFTRACER_UTILS_TEST_PROBES
    // A stop while a tier encoder runs ends the build after that encoder is
    // done. The build publishes nothing of the file and frees every job.
    TEST_CASE("a stopped build joins its tier encoders and publishes nothing") {
        TestEnvironment env(10);
        const dstd::Path gz = create_bloom_trace(env, 4000, 8192);
        const dstd::Path index_dir = env.dir() / "idx";
        ProbeReset probes;
        g_encode_probe = &park_first_encoder;
        g_window_end_probe = &note_window_end;
        Runtime rt(4);
        coro::StopSource source;
        bool stopped = false;
        dftu_utils_test::ok(rt.block_on([&]() -> coro::CoroTask<void> {
            coro::Scope scope;
            auto config = dstd::make_shared<IndexBuildBatchConfig>();
            config->file_paths.emplace_back(gz);
            config->index_dir = index_dir;
            config->checkpoint_size = 4096;
            auto building = scope.spawn_future(coro::with_stop_token(
                BatchBuilder::process(std::move(config)), source.token()));
            co_await g_encoder_parked.wait();
            source.request_stop();
            // The committing task is gone before the parked encoder ends.
            co_await g_window_ended.wait();
            let_encoder_go();
            auto settled = co_await coro::settle_in_place(building);
            stopped = settled.stopped;
            CHECK(!settled.error);
            co_await scope.join();
        }()));
        rt.shutdown();
        CHECK(stopped);
        CHECK(g_encoders_seen.load() >= 1);
        const dstd::Path root = trace::index::normalize_index_root(
            determine_index_path(gz, index_dir.str()));
        auto index = trace::index::Index::open(root);
        if (index) {
            const auto snapshot =
                dftu_utils_test::index_take(index->snapshot());
            CHECK_FALSE(dftu_utils_test::find_indexed_file(snapshot, gz));
        }
    }

    // A failed tier write hands its error to write() once, and a fold that
    // never gives it out still ends quietly.
    TEST_CASE("a failed tier write returns its error from write") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ProbeReset probes;
        g_fail_tier_write = true;
        {
            auto build = start_build(env.dir() / "given");
            BloomFold fold(intern);
            feed_tier(fold, intern, 3);
            Runtime rt(2);
            dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
            rt.shutdown();
            const auto written = fold.write(build);
            CHECK_FALSE(written.has_value());
        }
        {
            auto build = start_build(env.dir() / "kept");
            BloomFold fold(intern);
            feed_tier(fold, intern, 3);
            Runtime rt(2);
            dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
            rt.shutdown();
        }
    }

    // A failed stage inside a tier write ends the write, and the build keeps
    // the error, so its commit fails and publishes nothing of the tier.
    TEST_CASE("a failed stage in a tier write fails the build") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ProbeReset probes;
        auto build = start_build(env.dir() / "idx");
        // A cap below the slack, so the build is past its mark, and a stage
        // line a chunk's records pass, so the write stages after each.
        auto charge = dstd::make_shared<trace::index::FileCharge>(
            common::constants::file_admission::CHARGE_STEP_BYTES);
        trace::index::charge_to(build, charge);
        trace::index::g_stage_line_bytes = 1;
        BloomFold fold(intern);
        feed_tier(fold, intern, 4);
        Runtime rt(2);
        dftu_utils_test::ok(rt.block_on([&]() -> coro::CoroTask<void> {
            auto held = co_await trace::index::claim(build);
            trace::index::g_fail_stage = true;
            co_await fold.write_on_pool(build, held.get());
            trace::index::g_fail_stage = false;
        }()));
        rt.shutdown();
        CHECK_FALSE(fold.write(build).has_value());
        CHECK_FALSE(build.commit().get().has_value());
    }

    // Each name of a chunk has a sketch, a histogram and its text in each
    // map it keys. The chunk's charge counts them as the maps hold them.
    TEST_CASE("a chunk's charge covers what its statistics maps hold") {
        dstd::StringIntern intern;
        constexpr std::size_t NAMES = 2000;
        constexpr std::size_t NAME_BYTES = 100;
        // The maps a name keys: counts, category, sketches, histograms and
        // two sums.
        constexpr std::size_t NAME_KEYS = 6;
        const dstd::String pad(NAME_BYTES - 8, 'n');
        dstd::Vector<dstd::String> lines;
        for (std::size_t i = 0; i < NAMES; ++i) {
            dstd::String line;
            dstd::fmt_append<
                "{\"ph\":1,\"name\":\"{}{}\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ts\":{},\"dur\":2}">(line, pad, 10000000 + i,
                                                  100 + i);
            lines.push_back(std::move(line));
        }
        auto events = events_of(lines, intern);
        BloomFold fold(intern);
        ScanUnit unit;
        unit.file_path = dstd::Path("f.pfw.gz");
        unit.checkpoint_idx = 0;
        dftu_utils_test::ok(
            fold.step(FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
        const std::uint64_t floor =
            NAMES * (sizeof(dataframe::DDSketch) +
                     sizeof(dataframe::Log2Histogram) + NAME_KEYS * NAME_BYTES);
        INFO("charged ", fold.chunk_resident_bytes(0), " floor ", floor);
        CHECK(fold.chunk_resident_bytes(0) >= floor);
    }

    // Each job of a tier write is reserved whole before it is spawned: its
    // chunk, its records and its hashes. Two chunks that fit the window
    // alone, but not with their encodes, and a gap checkpoint between them,
    // never pass the window together.
    TEST_CASE("a tier write reserves each job's encode before it spawns it") {
        const std::uint64_t window =
            common::constants::file_admission::MIN_SPILL_RUN_BYTES;
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extra_dimensions = {"size"};
        // Blooms sized so a chunk holds a little under half the window.
        auto chunk_at = [&](std::size_t entries) {
            ChunkIndexerConfig c = config;
            c.expected_entries_per_chunk = entries;
            BloomFold probe(intern, c);
            feed_tier(probe, intern, 1);
            return probe.chunk_resident_bytes(0);
        };
        std::size_t lo = std::size_t{1} << 8;
        std::size_t hi = std::size_t{1} << 20;
        while (lo + 1 < hi) {
            const std::size_t mid = lo + (hi - lo) / 2;
            if (chunk_at(mid) * 100 < window * 47) {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        config.expected_entries_per_chunk = lo;
        const std::uint64_t chunk = chunk_at(lo);
        INFO("entries ", lo, " chunk ", chunk, " window ", window);
        REQUIRE(chunk * 100 >= window * 40);
        REQUIRE(2 * chunk <= window);
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern, config);
        fold.enable_spill(std::uint64_t{16} << 20, build);
        ProbeReset probes;
        // Chunk 2 is a gap the write makes.
        for (const std::uint64_t cp :
             {std::uint64_t{0}, std::uint64_t{1}, std::uint64_t{3}}) {
            const auto lines = tier_lines(cp);
            auto events = events_of(lines, intern);
            ScanUnit unit;
            unit.file_path = dstd::Path("f.pfw.gz");
            unit.checkpoint_idx = cp;
            dftu_utils_test::ok(fold.step(
                FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
        }
        Runtime rt(4);
        dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
        rt.shutdown();
        dftu_utils_test::ok(fold.write(build));
        REQUIRE(build.commit().get());
        const std::uint64_t peak = g_window_peak.load();
        const std::uint64_t limit = g_window_limit.load();
        INFO("peak ", peak, " limit ", limit, " jobs ",
             g_window_jobs_peak.load());
        CHECK(limit == window);
        CHECK(g_window_jobs_peak.load() >= 1);
        CHECK(peak <= limit);
    }

    // A chunk's statistics are encoded and copied, so a chunk of many names
    // opens room for both.
    TEST_CASE("an encode opens room for the statistics it copies") {
        constexpr int NAMES = 20000;
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.extensions = {IndexExtension::Zonemap};
        auto build = start_build(env.dir() / "idx");
        BloomFold fold(intern, config);
        dstd::Vector<dstd::String> lines;
        for (int i = 0; i < NAMES; ++i)
            lines.push_back(
                dstd::fmt<"{\"ph\":1,\"name\":\"a_name_past_inline_{}\","
                          "\"cat\":\"POSIX\",\"pid\":1,\"tid\":1,\"ts\":{},"
                          "\"dur\":2}">(i, i));
        auto events = events_of(lines, intern);
        ScanUnit unit;
        unit.file_path = dstd::Path("f.pfw.gz");
        dftu_utils_test::ok(
            fold.step(FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
        const auto* chunks = fold.file_chunks("f.pfw.gz");
        REQUIRE(chunks != nullptr);
        REQUIRE(chunks->size() == 1);
        const std::uint64_t held =
            chunks->begin()->second.statistics.heap_bytes();
        REQUIRE(held > (std::uint64_t{4} << 20));
        ProbeReset probes;
        Runtime rt(2);
        dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
        rt.shutdown();
        dftu_utils_test::ok(fold.write(build));
        INFO("held ", held, " window ", g_window_peak.load());
        CHECK(g_window_peak.load() >= 2 * held);
    }

    // The file blooms go to the store one at a time, each in room of its own
    // size.
    TEST_CASE("the final write of a tier stages between its file blooms") {
        TestEnvironment env(10);
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = std::size_t{1} << 19;
        auto build = start_build(env.dir() / "idx");
        auto pool = memory::detail::current_pool().child(
            "test store", memory::PoolKind::Results);
        auto charge = dstd::make_shared<trace::index::FileCharge>(
            std::uint64_t{64} << 20);
        // Another unit holds the file past its mark, so its puts are due.
        charge->set_headroom(std::uint64_t{16} << 20);
        const auto other = charge->open(std::uint64_t{50} << 20);
        REQUIRE(other);
        REQUIRE(charge->due());
        trace::index::charge_to(build, charge);
        trace::index::stage_in(build, pool.get());
        BloomFold fold(intern, config);
        fold.charge_to(charge);
        feed_tier(fold, intern, 1);
        std::uint64_t blooms = 0;
        std::uint64_t largest = 0;
        const auto* chunks = fold.file_chunks("f.pfw.gz");
        REQUIRE(chunks != nullptr);
        for (const auto& bloom : chunks->begin()->second.fixed_blooms) {
            blooms += bloom.filter().size_bytes();
            largest =
                std::max<std::uint64_t>(largest, bloom.filter().size_bytes());
        }
        REQUIRE(blooms >= 4 * largest);
        ProbeReset probes;
        // The chunk's own records stage first, then every put is due.
        g_window_end_probe = [] {
            trace::index::g_stage_line_bytes = 1;
            trace::index::event_cost::g_due_put_peak = 0;
            trace::index::audit::g_largest_unit = 0;
        };
        Runtime rt(2);
        dftu_utils_test::ok(rt.block_on([&]() -> coro::CoroTask<void> {
            auto held = co_await trace::index::claim(build);
            REQUIRE(held);
            co_await fold.write_on_pool(held->build(), held.get());
        }()));
        rt.shutdown();
        dftu_utils_test::ok(fold.write(build));
        INFO("blooms ", blooms, " largest ", largest, " put at once ",
             trace::index::event_cost::g_due_put_peak.load(), " unit ",
             trace::index::audit::g_largest_unit.load());
        CHECK(trace::index::event_cost::g_due_put_peak.load() > 0);
        CHECK(trace::index::event_cost::g_due_put_peak.load() <= 2 * largest);
        CHECK(trace::index::audit::g_largest_unit.load() >= 2 * largest);
        charge->measure(nullptr);
    }

    // An append reads the file's saved paths one at a time: their texts are
    // far larger than the paths it adds.
    TEST_CASE("an append holds one saved path of the catalog at a time") {
        constexpr int PATHS = 40000;
        constexpr int PARTS = 16;
        TestEnvironment env(10);
        const dstd::Path root = env.dir() / "idx";
        ChunkIndexerConfig config;
        config.extensions = {IndexExtension::Zonemap};
        const dstd::String prefix(200, 'p');
        {
            auto build = start_build(root);
            // A build stages its catalog in parts, each a segment of the store,
            // which a scan reads one at a time.
            Runtime rt(1);
            for (int part = 0; part < PARTS; ++part) {
                for (int i = 0; i < PATHS / PARTS; ++i)
                    trace::index::put_catalog_path(
                        build, dstd::fmt<"{}{:02}_{:06}">(prefix, part, i),
                        trace::index::store::PathStat{});
                dftu_utils_test::ok(
                    rt.block_on([&]() -> coro::CoroTask<dstd::Result<void>> {
                        auto held = co_await trace::index::claim(build);
                        co_return co_await held->stage();
                    }()));
            }
            rt.shutdown();
            build.finish(IndexExtension::Catalog, 0);
            REQUIRE(build.commit().get());
        }
        auto index =
            trace::index::Index::open(trace::index::normalize_index_root(root));
        REQUIRE(index);
        const auto snapshot = dftu_utils_test::index_take(index->snapshot());
        const auto file = snapshot.file("f.pfw.gz");
        REQUIRE(file.has_value());
        auto build = index->build("f.pfw.gz", {});
        REQUIRE(build);
        // The snapshot keeps the blocks it read, here outside the pool.
        dftu_utils_test::ok(trace::index::for_each_catalog_path(
            snapshot, *file,
            [](dstd::StringView, const trace::index::store::PathStat&) {}));
        dstd::StringIntern intern;
        auto pool = memory::detail::current_pool().child(
            "test append", memory::PoolKind::Results);
        const memory::detail::Scope in_file(*pool);
        BloomFold fold(intern, config);
        fold.continue_file(&snapshot, &*file, 1);
        feed_tier(fold, intern, 1, 1);
        std::atomic<bool> done{false};
        std::uint64_t most = 0;
        dstd::Thread sampler([&] {
            while (!done.load(std::memory_order_relaxed))
                most = std::max<std::uint64_t>(most, pool->live());
        });
        const auto wrote = fold.write(*build);
        done.store(true);
        sampler.join();
        dftu_utils_test::ok(wrote);
        INFO("most ", most);
        CHECK(most < PATHS * prefix.size() / 2);
    }

    // The encode window of a tier write holds at most its limit, and goes
    // past it only by the one job that keeps the write moving. A build that
    // spills writes its runs through the same window, a smaller one.
    TEST_CASE("a tier write's encode window stays within its limit") {
        constexpr std::uint64_t CHUNKS = 40;
        for (const bool spills : {false, true}) {
            CAPTURE(spills);
            TestEnvironment env(10);
            dstd::StringIntern intern;
            ChunkIndexerConfig config;
            config.extra_dimensions = {"size"};
            // Big empty blooms, so a few chunks fill the window.
            config.expected_entries_per_chunk = std::size_t{1} << 19;
            auto build = start_build(env.dir() / "idx");
            BloomFold fold(intern, config);
            if (spills) fold.enable_spill(std::uint64_t{16} << 20, build);
            ProbeReset probes;
            std::uint64_t biggest = 0;
            Runtime rt(4);
            for (std::uint64_t cp = 0; cp < CHUNKS; ++cp) {
                const auto lines = tier_lines(cp);
                auto events = events_of(lines, intern);
                ScanUnit unit;
                unit.file_path = dstd::Path("f.pfw.gz");
                unit.checkpoint_idx = cp;
                dftu_utils_test::ok(fold.step(
                    FoldBatch{dstd::Span<const FoldEvent>(events), unit}));
                biggest = std::max(biggest, fold.chunk_resident_bytes(cp));
                if (fold.spill_pending())
                    dftu_utils_test::ok(rt.block_on(fold.write_run()));
            }
            dftu_utils_test::ok(rt.block_on(fold.write_on_pool(build)));
            rt.shutdown();
            dftu_utils_test::ok(fold.write(build));
            REQUIRE(build.commit().get());
            if (spills) CHECK(fold.spill_runs() > 1);
            const std::uint64_t peak = g_window_peak.load();
            const std::uint64_t limit = g_window_limit.load();
            INFO("peak ", peak, " limit ", limit, " biggest chunk ", biggest);
            CHECK(limit != 0);
            if (!spills) CHECK(peak > biggest);
            CHECK(peak <= limit + biggest);
        }
    }
#endif
}

TEST_CASE("typed bounds agree with an exact reference") {
    // The reference keeps every value and compares them with exact number
    // comparison, so a bound is a value that was observed.
    std::mt19937_64 rng(7);
    std::uniform_real_distribution<double> real(-1e3, 1e3);
    for (int round = 0; round < 200; ++round) {
        CAPTURE(round);
        dftracer::utils::trace::index::extensions::ZoneBounds bounds;
        dstd::Vector<dftracer::utils::duql::Number> seen;
        std::uint64_t nans = 0;
        for (int i = 0; i < 300; ++i) {
            const int kind = static_cast<int>(rng() % 8);
            if (kind < 3) {
                const double v = real(rng) * 1e-9;
                bounds.add(v);
                seen.push_back(v);
            } else if (kind < 5) {
                const auto v = static_cast<std::int64_t>(rng() % 2001) - 1000;
                bounds.add(v);
                seen.push_back(v);
            } else if (kind < 6) {
                const auto v = static_cast<std::uint64_t>(rng() % 1000);
                bounds.add(v);
                seen.push_back(v);
            } else if (kind < 7) {
                const double v = static_cast<double>(rng() % 2001) - 1000.5;
                bounds.add(v);
                seen.push_back(v);
            } else if (round % 10 == 0) {
                bounds.add(std::nan(""));
                ++nans;
            }
        }
        REQUIRE(bounds.nan_count() == nans);
        REQUIRE(bounds.value_count() == seen.size());
        if (seen.empty()) continue;
        const auto less = [](const dftracer::utils::duql::Number& x,
                             const dftracer::utils::duql::Number& y) {
            return dftracer::utils::duql::compare_numbers(x, y).value_or(0) < 0;
        };
        auto lo = seen[0];
        auto hi = seen[0];
        for (const auto& v : seen) {
            if (less(v, lo)) lo = v;
            if (less(hi, v)) hi = v;
        }
        // Whole values at most 2^53 widen to double without loss, so every
        // bound is exact here and equals the reference.
        REQUIRE(bounds.exact());
        REQUIRE(dftracer::utils::duql::compare_numbers(bounds.min_number(), lo)
                    .value_or(1) == 0);
        REQUIRE(dftracer::utils::duql::compare_numbers(bounds.max_number(), hi)
                    .value_or(1) == 0);
    }
}

TEST_SUITE("BloomFold - misuse") {
    TEST_CASE("a fold over an unvalidated config aborts") {
        auto result = fresh_process::run(
            "a fold over an unvalidated config ends the process");
        CHECK(result.aborted_with("the config was not validated"));
    }

    TEST_CASE("a fold over an unvalidated config ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        dstd::StringIntern intern;
        ChunkIndexerConfig config;
        config.stats_share = 0.0;
        BloomFold fold(intern, config);
    }
}
