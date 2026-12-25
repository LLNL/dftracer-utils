// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/cache/mv_store.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/views/live_view.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>
#include <trace/views/test_view_common.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>

using namespace dftracer::utils;

using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

dstd::Path views_root_of(dstd::PathView gz) {
    return dftracer::utils::trace::index::views_dir(determine_index_path(gz));
}

// Every part file of the single MV, including the rank subdirs below parts/.
void collect_parts(dstd::PathView dir, dstd::Vector<dstd::String>& parts) {
    for (const auto& e : dftu_utils_test::list_dir(dir)) {
        if (e.kind == dstd::fs::FileKind::Directory) {
            collect_parts(dstd::String(e.path.str()), parts);
            continue;
        }
        const dstd::String name(e.path.view().filename());
        if (name.ends_with(".pfw.gz"))
            parts.push_back(dstd::String(e.path.str()));
    }
}

// The part files inside the single MV directory under the views root.
dstd::Vector<dstd::String> mv_parts(dstd::PathView gz) {
    dstd::Vector<dstd::String> parts;
    const dstd::Path root = views_root_of(gz);
    for (const auto& e : dftu_utils_test::list_dir(root)) {
        if (e.kind != dstd::fs::FileKind::Directory) continue;
        collect_parts(dftracer::utils::trace::index::view_parts_dir(
                          dstd::String(e.path.str())),
                      parts);
    }
    std::sort(parts.begin(), parts.end());
    return parts;
}

// The one MV directory (slug dir) under the views root.
dstd::String mv_root(dstd::PathView gz) {
    for (const auto& e : dftu_utils_test::list_dir(views_root_of(gz)))
        if (e.kind == dstd::fs::FileKind::Directory)
            return dstd::String(e.path.str());
    return {};
}

// Size and time of every part file, to tell a rebuild from a reuse.
dstd::Map<dstd::String, dstd::String> part_stamps(
    dstd::Span<const dstd::String> parts) {
    dstd::Map<dstd::String, dstd::String> out;
    for (const auto& p : parts) {
        const auto stamp = dstd::fs::mtime_ns(p).value();
        out[p] = dstd::to_string(dstd::fs::file_size(p).value()) + ":" +
                 dstd::to_string(stamp);
    }
    return out;
}

// Data files in the store of one index root.
std::size_t store_files(dstd::PathView root) {
    std::size_t n = 0;
    for (const auto& e : dftu_utils_test::walk_dir(
             dftracer::utils::trace::index::store_dir(root)))
        if (e.path.view().extension() == ".dfs") ++n;
    return n;
}

dstd::Vector<dstd::String> sorted_lines(StringSink& s) {
    auto l = s.lines();
    std::sort(l.begin(), l.end());
    return l;
}

// Number of MV directories (slug dirs) under the views root.
std::size_t mv_dir_count(dstd::PathView gz) {
    std::size_t n = 0;
    for (const auto& e : dftu_utils_test::list_dir(views_root_of(gz)))
        if (e.kind == dstd::fs::FileKind::Directory) ++n;
    return n;
}

View reads_view(dstd::PathView gz, dstd::PathView idx) {
    return View::from_file(dstd::Path(gz), dstd::Path(idx))
        .duql(R"(name == "read")");
}

void materialize_reads(dstd::PathView gz, dstd::PathView idx) {
    dftu_utils_test::ok(reads_view(gz, idx).materialize().get());
}

// A trace of `reads` read events and `writes` fwrite events, with its index
// directory. `read_rows()` is the row query the MV tests materialize.
struct MixedTrace {
    TestEnvironment env{200};
    dstd::Path gz;
    dstd::Path idx;

    MixedTrace(int reads, int writes) {
        REQUIRE(env.is_valid());
        gz = create_mixed_trace(env, reads, writes);
        idx = determine_index_path(gz);
    }

    View read_rows() const {
        return View::from_file(dstd::Path(gz), idx).duql(R"(name == "read")");
    }
};

// Every save scans, and a scan builds the index. `None` drops the index after
// the save, so a read that needs the trace again has none.
enum class IndexMode { None, FirstTouch, Full };

constexpr IndexMode INDEX_MODES[] = {IndexMode::None, IndexMode::FirstTouch,
                                     IndexMode::Full};

constexpr int SIZED_EVENTS = 1000;

// 1000 events and one metadata record. `args.size` is over 100 in 50 events and
// over 120 in 49, and the metadata record is over both. `k` differs between the
// root and the args.
struct SizedTrace {
    TestEnvironment env{10};
    IndexMode mode;
    dstd::Path gz;
    dstd::Path idx;
    dstd::Path views;
    dstd::Vector<dstd::Pair<int, dstd::String>> lines;

    explicit SizedTrace(IndexMode index_mode) : mode(index_mode) {
        REQUIRE(env.is_valid());
        const dstd::Path plain = env.dir() / "sized.pfw";
        for (int i = 0; i < SIZED_EVENTS; ++i) {
            const int size = i == 20 ? 110 : i % 20 == 0 ? 150 : 5;
            lines.emplace_back(
                size,
                dstd::fmt<
                    "{\"ph\":1,\"name\":\"r\",\"cat\":\"POSIX\",\"pid\":1,"
                    "\"tid\":1,\"ts\":{},\"dur\":10,\"k\":3,\"args\":{"
                    "\"size\":{},\"k\":8,\"pad\":\"{}\"}}">(
                    1000 + 10 * i, size, dstd::String(200, 'p')));
        }
        lines.emplace_back(500,
                           R"({"ph":4,"name":"m","cat":"dftracer","pid":1,)"
                           R"("tid":1,"ts":3,"args":{"size":500,"k":9}})");
        {
            dftu_utils_test::FileOut out(plain);
            for (const auto& [size, line] : lines) out << line << "\n";
        }
        gz = mode == IndexMode::Full ? gzip_and_index(plain, 32 * 1024)
                                     : gzip_pfw(plain);
        idx = determine_index_path(gz);
        views = env.dir() / "views";
        REQUIRE(has_index() == (mode == IndexMode::Full));
    }

    bool has_index() const {
        return dstd::fs::exists(dftracer::utils::trace::index::store_dir(idx))
            .value();
    }

    // Checks that the save read the trace, and leaves the index of the mode.
    void after_save() const {
        CHECK(has_index());
        if (mode == IndexMode::None) dstd::fs::remove_all(idx).discard();
    }

    View view() const { return View::from_file(gz, idx).views_root(views); }

    // The lines over `size`, sorted; the last one is the metadata record.
    dstd::Vector<dstd::String> over(int size, bool with_metadata) const {
        dstd::Vector<dstd::String> out;
        for (std::size_t i = 0; i < lines.size(); ++i)
            if (lines[i].first > size &&
                (with_metadata || i + 1 < lines.size()))
                out.push_back(lines[i].second);
        std::sort(out.begin(), out.end());
        return out;
    }

    dstd::Vector<dstd::String> metadata() const {
        dstd::Vector<dstd::String> out;
        out.push_back(lines.back().second);
        return out;
    }

    dstd::Vector<dstd::Path> view_dirs() const {
        dstd::Vector<dstd::Path> out;
        for (const auto& e : dftu_utils_test::list_dir(views))
            if (e.kind == dstd::fs::FileKind::Directory) out.push_back(e.path);
        return out;
    }
};

// Checks the exported lines, and whether the export read a saved view.
void check_export(const View& v, dstd::Span<const dstd::String> want,
                  bool from_view) {
    StringSink out;
    const ExportStats st = dftu_utils_test::ok(v.sink_json(out).get());
    const auto got = sorted_lines(out);
    CHECK(got.size() == want.size());
    CHECK(std::equal(got.begin(), got.end(), want.begin(), want.end()));
    CHECK(st.served_from_mv == from_view);
    if (from_view) CHECK(st.events_scanned <= 51);
}

// Takes the line of `key` out of the manifest of `dir`, as an older program
// writes it.
void drop_manifest_key(dstd::PathView dir, dstd::StringView key) {
    const dstd::Path path = dir / "manifest";
    dstd::String text = dstd::fs::read_file(path).value();
    const std::size_t at = text.find(dstd::fmt<"  \"{}\":">(key));
    if (at == dstd::String::npos) return;
    text.erase(at, text.find('\n', at) + 1 - at);
    REQUIRE(dstd::fs::write_file(path, text).has_value());
}

double count_of(const View& v, std::uint64_t& scanned) {
    const auto counter = dstd::make_shared<ScanCounter>();
    const auto df = dftu_utils_test::ok(
        v.count_scans(counter).agg({{AggOp::Count, "", "n"}}).collect().get());
    REQUIRE(df.num_rows() == 1);
    scanned = counter->events_scanned.load();
    return bnum(df, 0, "n");
}

// The key of a rollup that counts "size > 100" of `t`, without the words that
// an old key lacks.
dstd::String over_100_key(const SizedTrace& t, bool has_reads, bool has_rows) {
    dstd::String key;
    const auto add = [&](dstd::StringView s) {
        key.append(s);
        key.push_back('\0');
    };
    common::InputFileStat st;
    REQUIRE(common::stat_input(t.gz, st));
    add("3");
    if (has_reads) add("reads=root");
    add(dstd::to_string(
        dftu_utils_test::ok(
            dftracer::utils::trace::index::get_schema("dftracer"))
            ->params_hash()));
    add(t.gz.str());
    add(dstd::to_string(st.size));
    add(dstd::to_string(static_cast<long long>(st.mtime)));
    add("size > 100");
    add(dstd::to_string(static_cast<int>(Phase::Any)));
    if (has_rows) add("rows=data");
    add(dstd::to_string(1.0));
    add(dstd::to_string(static_cast<int>(AggOp::Count)));
    add("");
    add("n");
    add("");
    for (const char* flag : {"0", "0", "0", "0", "accumfmt3"}) add(flag);
    add(trace::index::schemas::dft::agg::METRIC_RULES);
    return key;
}

// The full key of a rollup with no time bucket, from over_100_key().
std::uint64_t rollup_sig(dstd::String key) {
    key.push_back('0');
    key.push_back('\0');
    return dstd::hash::xxh3_64(key);
}

}  // namespace

TEST_SUITE("ViewMV") {
    TEST_CASE("MV - materialize a row query then serve it on repeat") {
        const MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;

        auto reads = [&]() { return mixed.read_rows(); };

        StringSink base;
        ExportStats bstats = dftu_utils_test::ok(reads().sink_json(base).get());
        auto want = sorted_lines(base);
        REQUIRE(want.size() == 30);
        CHECK(bstats.events_scanned == 50);  // whole trace scanned

        dftu_utils_test::ok(
            reads().materialize().get());    // build the filtered-trace MV
        REQUIRE(mv_parts(gz).size() >= 1);

        StringSink again;
        ExportStats astats =
            dftu_utils_test::ok(reads().sink_json(again).get());
        CHECK(sorted_lines(again) == want);  // same rows
        CHECK(astats.events_scanned == 30);  // only the MV's rows scanned
    }

    TEST_CASE("MV - a narrower query is served by re-filtering the MV") {
        const MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        // Baseline for the narrow query, before any MV exists.
        StringSink base;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                .duql(R"((name == "read") and (dur > 20))")
                                .sink_json(base)
                                .get());
        auto want = sorted_lines(base);
        REQUIRE(!want.empty());

        // Materialize the broad query, then ask the narrow one.
        materialize_reads(gz, idx);

        StringSink narrow;
        ExportStats st =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                    .duql(R"((name == "read") and (dur > 20))")
                                    .sink_json(narrow)
                                    .get());
        CHECK(sorted_lines(narrow) == want);
        CHECK(st.events_scanned == 30);  // scanned the MV (30 reads), not 50
    }

    TEST_CASE("MV - a non-subsuming query still reads the base") {
        const MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        materialize_reads(gz, idx);

        // fwrite is not in the read-only MV, so this must fall back to the
        // base.
        StringSink other;
        ExportStats st =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                    .duql(R"(name == "fwrite")")
                                    .sink_json(other)
                                    .get());
        CHECK(other.lines().size() == 20);
        CHECK(st.events_scanned == 50);  // whole base, not the MV
    }

    TEST_CASE("MV - true split rolls into multiple part files") {
        const MixedTrace mixed(300, 0);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        // Tiny checkpoint + part size so the write rolls to many parts.
        dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), dstd::Path(idx))
                .duql(R"(name == "read")")
                .materialize(/*checkpoint_size=*/2048, /*part_size=*/2048)
                .get());
        CHECK(mv_parts(gz).size() > 1);

        // All events remain readable across the parts via the shared index.
        StringSink all;
        dftu_utils_test::ok(reads_view(gz, idx).sink_json(all).get());
        CHECK(all.lines().size() == 300);
    }

    TEST_CASE("MV - a stale view is evicted on read") {
        MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        materialize_reads(gz, idx);
        REQUIRE(mv_dir_count(gz) == 1);

        // Rewrite the base with clearly different content (new size), so the
        // MV's recorded base identity no longer matches.
        create_mixed_trace(mixed.env, 100, 0);

        // A read triggers discovery, which GCs the now-unservable MV.
        StringSink s;
        dftu_utils_test::ok(reads_view(gz, idx).sink_json(s).get());
        CHECK(mv_dir_count(gz) == 0);
    }

    TEST_CASE("MV - a trace written twice in one second has a view each") {
        TestEnvironment env(8);
        // The view is read only when it is smaller than the trace.
        dstd::String rest;
        for (int i = 0; i < 200; ++i)
            rest += R"({"ph":1,"name":"rest","cat":"c","pid":1,"tid":1,)"
                    R"("ts":2,"dur":0})"
                    "\n";
        const auto save = [&](std::uint64_t ns, dstd::StringView name) {
            const dstd::Path path = dftu_utils_test::write_stored_gz_trace(
                env.dir() / "t.pfw.gz",
                dstd::fmt<R"({"ph":1,"name":"{}","cat":"c","pid":1,"tid":1,)"
                          R"("ts":1,"dur":2})"
                          "\n">(name) +
                    rest);
            dftu_utils_test::ok(dstd::fs::set_mtime_ns(path, ns));
            const View all = View::from_file(path, determine_index_path(path))
                                 .duql("dur > 1");
            dftu_utils_test::ok(all.materialize().get());
            StringSink out;
            dftu_utils_test::ok(all.sink_json(out).get());
            return out.lines().at(0).find(name) != dstd::String::npos;
        };
        constexpr std::uint64_t SECOND = 1'700'000'000'000'000'000;
        CHECK(save(SECOND + 1000, "aaaa"));
        CHECK(save(SECOND + 2000, "bbbb"));
    }

    TEST_CASE("MV - a stale view whose builder holds its lock stays") {
        MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        materialize_reads(gz, idx);
        REQUIRE(mv_dir_count(gz) == 1);
        const dstd::String dir = mv_root(gz);
        dstd::File lock =
            dftracer::utils::trace::index::cache::lock_view_dir(dir);
        REQUIRE(lock.is_open());

        create_mixed_trace(mixed.env, 100, 0);
        StringSink first;
        dftu_utils_test::ok(reads_view(gz, idx).sink_json(first).get());
        CHECK(mv_dir_count(gz) == 1);

        dftracer::utils::trace::index::cache::unlock_view_dir(lock);
        StringSink second;
        dftu_utils_test::ok(reads_view(gz, idx).sink_json(second).get());
        CHECK(mv_dir_count(gz) == 0);
    }

    TEST_CASE("MV - distributed materialize across shards read as one") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two files in their own dirs (so each gets its own index), each with
        // 30 read + 20 fwrite events at a distinct ts range.
        auto write_mixed = [&](dstd::StringView sub, int ts0) {
            dstd::Path d = env.dir() / sub;
            REQUIRE(dstd::fs::create_directories(d).has_value());
            dstd::Path pfw = d / "trace.pfw";
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < 30; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                       R"("tid":1,"ts":)"
                    << (ts0 + i) << R"(,"dur":10,"args":{}})" << "\n";
            for (int i = 0; i < 20; ++i)
                ofs << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":1,)"
                       R"("tid":1,"ts":)"
                    << (ts0 + 1000 + i) << R"(,"dur":10,"args":{}})" << "\n";
            ofs.close();
            dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
            return gz;
        };
        dstd::Path a = write_mixed("da", 1000);
        dstd::Path b = write_mixed("db", 900000);
        const dstd::Vector<ViewFile> both{{a, determine_index_path(a)},
                                          {b, determine_index_path(b)}};
        const dstd::Path vroot = env.dir() / "mv";

        auto full = [&]() {
            return View::from_files(both)
                .duql(R"(name == "read")")
                .views_root(vroot);
        };

        StringSink base;
        ExportStats bstats = dftu_utils_test::ok(full().sink_json(base).get());
        REQUIRE(base.lines().size() == 60);   // 30 read per file
        CHECK(bstats.events_scanned == 100);  // 50 events per file

        // Coordinator picks the shared MV dir; each shard materializes its own
        // file into its own subdir; the coordinator writes the manifest.
        const dstd::Path dir = dftu_utils_test::ok(full().materialize_dir());
        REQUIRE(!dir.empty());
        int r = 0;
        for (const auto& f : both) {
            const dstd::Path sub =
                dstd::PathView(
                    dftracer::utils::trace::index::view_parts_dir(dir)) /
                (dstd::String("shard-") + dstd::to_string(r++));
            REQUIRE(dstd::fs::create_directories(sub).has_value());
            TraceWriteOptions opts;
            opts.output_path = (sub / "part.pfw.gz").str();
            // The view sits outside .dftindex, so each rank indexes its own
            // subdir.
            opts.build_index = true;
            dftu_utils_test::ok(View::from_file(f.file_path, f.index_path)
                                    .duql(R"(name == "read")")
                                    .sink_trace(opts)
                                    .get());
        }
        dftu_utils_test::ok(full().register_materialized(dir));
        // The parts of both ranks sit under the one view root.
        dstd::Vector<dstd::String> parts;
        collect_parts(dftracer::utils::trace::index::view_parts_dir(dir),
                      parts);
        CHECK(parts.size() == 2);

        // The full query now reads the two shard parts, not the base.
        StringSink again;
        ExportStats astats = dftu_utils_test::ok(full().sink_json(again).get());
        CHECK(again.lines().size() == 60);
        CHECK(astats.events_scanned == 60);  // only the shards' read events
        for (int k = 0; k < r; ++k)
            CHECK(dstd::fs::exists(
                      dftracer::utils::trace::index::store_dir(
                          determine_index_path(

                              dstd::PathView(
                                  dftracer::utils::trace::index::view_parts_dir(
                                      dir)) /
                                  (dstd::String("shard-") + dstd::to_string(k)),
                              "")))
                      .value());
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("MV - a stale view keeps its tree while a part store stays") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        auto write_reads = [&](dstd::StringView sub, int ts0, int reads) {
            dstd::Path d = env.dir() / sub;
            REQUIRE(dstd::fs::create_directories(d).has_value());
            dstd::Path pfw = d / "trace.pfw";
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < reads; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                       R"("tid":1,"ts":)"
                    << (ts0 + i) << R"(,"dur":10,"args":{}})" << "\n";
            ofs.close();
            return test_view_common::gzip_pfw(pfw.str());
        };
        dstd::Path a = write_reads("da", 1000, 30);
        dstd::Path b = write_reads("db", 900000, 30);
        const dstd::Vector<ViewFile> both{{a, determine_index_path(a)},
                                          {b, determine_index_path(b)}};
        const dstd::Path vroot = env.dir() / "mv";
        auto full = [&]() {
            return View::from_files(both)
                .duql(R"(name == "read")")
                .views_root(vroot);
        };
        const dstd::Path dir = dftu_utils_test::ok(full().materialize_dir());
        REQUIRE(!dir.empty());
        const dstd::Path parts(
            dftracer::utils::trace::index::view_parts_dir(dir));
        dstd::Vector<dstd::Path> stores;
        for (int r = 0; r < 2; ++r) {
            const dstd::Path sub =
                parts / (dstd::String("shard-") + dstd::to_string(r));
            REQUIRE(dstd::fs::create_directories(sub).has_value());
            TraceWriteOptions opts;
            opts.output_path = (sub / "part.pfw.gz").str();
            opts.build_index = true;
            dftu_utils_test::ok(
                View::from_file(both[r].file_path, both[r].index_path)
                    .duql(R"(name == "read")")
                    .sink_trace(opts)
                    .get());
            stores.push_back(dftracer::utils::trace::index::store_dir(
                determine_index_path(sub, "")));
            REQUIRE(dstd::fs::exists(stores.back().view()).value());
        }
        dftu_utils_test::ok(full().register_materialized(dir));

        // The base changes, so the next read removes the view, and the store
        // of one rank's part cannot retire.
        write_reads("da", 1000, 40);
        dftracer::utils::store::internal::fail_retire_rename_of(
            stores[1].view());
        StringSink first;
        dftu_utils_test::ok(full().sink_json(first).get());
        CHECK(dstd::fs::exists(dir.view()).value());
        CHECK(dstd::fs::exists(stores[1].view()).value());

        StringSink second;
        dftu_utils_test::ok(full().sink_json(second).get());
        CHECK_FALSE(dstd::fs::exists(dir.view()).value());
    }
#endif

    TEST_CASE("MV - a view is its own index root and a repeat query is no-op") {
        const MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        auto reads = [&]() { return mixed.read_rows(); };
        dftu_utils_test::ok(reads().materialize().get());

        const dstd::String root = mv_root(gz);
        REQUIRE(!root.empty());
        // <dir>/.dftindex/views/<slug>/{parts,store}
        CHECK(dstd::PathView(views_root_of(gz)).parent().str() ==
              dstd::PathView(idx).str());
        CHECK(dstd::PathView(root).parent().str() ==
              dstd::PathView(views_root_of(gz)).str());
        CHECK(dstd::fs::exists(dstd::Path(root) / "parts").value());
        // The index of the view's parts is the view root itself.
        CHECK(dstd::fs::exists(dstd::Path(root) / "store").value());
        CHECK(determine_index_path(root) == root);
        const auto parts = mv_parts(gz);
        REQUIRE(parts.size() == 1);
        CHECK(dstd::PathView(parts.front()).parent().str() ==
              (dstd::Path(root) / "parts").str());

        const auto parts_before = part_stamps(parts);
        const std::size_t files_before = store_files(root);
        for (int query = 0; query < 2; ++query) {
            StringSink s;
            const auto st = dftu_utils_test::ok(reads().sink_json(s).get());
            CHECK(s.lines().size() == 30);
            CHECK(st.events_scanned == 30);  // served by the view
        }
        CHECK(part_stamps(parts) == parts_before);
        CHECK(store_files(root) == files_before);
    }

    TEST_CASE("MV - a view saved after a select holds whole records") {
        for (const IndexMode mode : INDEX_MODES) {
            CAPTURE(static_cast<int>(mode));
            const SizedTrace t(mode);
            const auto wide = [&] { return t.view().duql("size > 100"); };

            dftu_utils_test::ok(
                wide().select({"ts", "name"}).materialize().get());
            t.after_save();
            check_export(t.view().duql("size > 120"), t.over(120, false), true);

            // Saving it whole finds the same view, which is whole already.
            const auto again = dftu_utils_test::ok(wide().materialize().get());
            CHECK(again.events_scanned == 0);
            CHECK(t.view_dirs().size() == 1);
            check_export(wide(), t.over(100, false), true);

            check_export(t.view().duql("size > 120 and k == 8"),
                         dstd::Vector<dstd::String>{}, true);
            check_export(t.view().duql("size > 120 and args.k == 8"),
                         t.over(120, false), true);
            CHECK(t.has_index() == (mode != IndexMode::None));
        }
    }

    TEST_CASE("MV - one saved view serves data reads and reads of any phase") {
        for (const IndexMode mode : INDEX_MODES) {
            for (const bool any_first : {false, true}) {
                CAPTURE(static_cast<int>(mode));
                CAPTURE(any_first);
                const SizedTrace t(mode);
                const View data = t.view().duql("size > 100");
                const View any = data.phase(Phase::Any);
                REQUIRE(t.over(100, false).size() == 50);
                REQUIRE(t.over(100, true).size() == 51);

                const View& saved = any_first ? any : data;
                dftu_utils_test::ok(saved.materialize().get());
                t.after_save();
                check_export(data, t.over(100, false), true);
                check_export(any, t.over(100, true), true);
                check_export(data.phase(Phase::Metadata), t.metadata(), true);
                CHECK(t.view_dirs().size() == 1);
                CHECK(t.has_index() == (mode != IndexMode::None));
            }
        }
    }

    TEST_CASE("MV - a view keeps the row filter of the record schema") {
        dftu_utils_test::ok_ref(trace::index::register_schema(R"(id: mv_requests
fields:
  mv_request: {type: string}
  at: {type: int, role: time, unit: us}
  status: {type: int}
source: |
  data = where status >= 500
)",
                                                              "test"));
        TestEnvironment env(10);
        dstd::String body;
        for (int i = 0; i < 300; ++i)
            dstd::fmt_append<
                "{\"mv_request\":\"r\",\"at\":{},\"status\":{}}\n">(
                body, i, i % 10 ? 200 : 500);
        const dstd::Path gz = trace_index_helpers::write_multimember_gz(
            env.dir(), "requests.pfw", body, 4096);
        const dstd::Path index = env.dir() / "index";
        const View failed =
            View::from_file(gz, index).views_root(env.dir() / "views");
        StringSink ranks;
        dftu_utils_test::ok(failed.saved_records().sink_json(ranks).get());
        CHECK(ranks.lines().size() == 30);

        dftu_utils_test::ok(failed.materialize().get());
        StringSink again;
        const ExportStats read =
            dftu_utils_test::ok(failed.sink_json(again).get());
        CHECK(again.lines().size() == 30);
        CHECK(read.events_scanned == 30);
        StringSink every;
        dftu_utils_test::ok(failed.phase(Phase::Any).sink_json(every).get());
        CHECK(every.lines().size() == 300);

        const View early = failed.duql("at < 150");
        for (const View& v : {early, early.phase(Phase::Any)})
            dftu_utils_test::ok(v.materialize().get());
        for (const auto& [v, rows] :
             {dstd::Pair<View, std::size_t>{early, 15},
              dstd::Pair<View, std::size_t>{early.phase(Phase::Any), 150}}) {
            CAPTURE(rows);
            StringSink saved;
            const ExportStats from =
                dftu_utils_test::ok(v.sink_json(saved).get());
            CHECK(saved.lines().size() == rows);
            CHECK(from.events_scanned == rows);
        }
    }

    TEST_CASE("MV - a view of a schema with no filter serves every phase") {
        TestEnvironment env(10);
        dstd::String body;
        for (int i = 0; i < 300; ++i)
            dstd::fmt_append<"{\"plain_row\":{},\"size\":{}}\n">(
                body, i, i % 10 ? 5 : 500);
        const dstd::Path gz = trace_index_helpers::write_multimember_gz(
            env.dir(), "plain.pfw", body, 4096);
        const View large = View::from_file(gz, env.dir() / "index")
                               .views_root(env.dir() / "views")
                               .duql("size > 100");
        const dstd::Path dir = dftu_utils_test::ok(large.materialize_dir());
        TraceWriteOptions opts;
        opts.output_path =
            dftracer::utils::trace::index::view_parts_dir(dir) / "part.pfw.gz";
        dftu_utils_test::ok(large.sink_trace(opts).get());
        dftu_utils_test::ok(large.register_materialized(dir));
        for (const View& v : {large, large.phase(Phase::Any)}) {
            StringSink out;
            const ExportStats read =
                dftu_utils_test::ok(v.sink_json(out).get());
            CHECK(out.lines().size() == 30);
            CHECK(read.served_from_mv);
        }
    }

    TEST_CASE("MV - a view holds the metadata its schema keeps as rows") {
        dftu_utils_test::ok_ref(trace::index::register_schema(R"(id: mv_failures
extends: dftracer
fields:
  mv_failure: {type: string}
  status: {type: int}
source: |
  data = where status >= 500
)",
                                                              "test"));
        TestEnvironment env(10);
        dstd::String body;
        for (int i = 0; i < 300; ++i)
            dstd::fmt_append<
                "{\"mv_failure\":\"r\",\"id\":{},\"name\":\"n\",\"cat\":\"c\","
                "\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":5,\"ph\":{},\"status\":{"
                "}}\n">(body, i, i * 10, i % 30 == 0 ? "\"M\"" : "\"X\"",
                        i % 20 ? 200 : 500);
        const dstd::Path gz = trace_index_helpers::write_multimember_gz(
            env.dir(), "failures.pfw", body, 4096);
        const dstd::Path index = env.dir() / "index";
        const auto counter = dstd::make_shared<ScanCounter>();
        const View failed = View::from_file(gz, index)
                                .views_root(env.dir() / "views")
                                .count_scans(counter);
        const auto check = [&](bool from_view) {
            CAPTURE(from_view);
            const std::uint64_t events = from_view ? 10 : 290;
            StringSink a;
            StringSink b;
            counter->events_scanned = 0;
            test_view_common::run(dataframe::collect_all(
                failed.sink_json(a, LAZY), failed.sink_json(b, LAZY)));
            CHECK(a.lines().size() == 15);
            CHECK(b.lines().size() == 15);
            CHECK(counter->events_scanned.load() == events);
            StringSink metadata;
            const ExportStats read = dftu_utils_test::ok(
                failed.phase(Phase::Metadata).sink_json(metadata).get());
            CHECK(metadata.lines().size() == 5);
            CHECK(read.served_from_mv == from_view);
        };
        check(false);
        dftu_utils_test::ok(failed.materialize().get());
        check(true);
    }

    TEST_CASE("MV - threads that register one view do not fail each other") {
        const SizedTrace t(INDEX_MODES[0]);
        const View wide = t.view().duql("size > 100").saved_records();
        const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
        // The files that a process with this id on another host writes.
        const auto theirs = [&](int n) {
            return dir / dstd::fmt<"manifest.tmp.{}.{}">(::getpid(), n);
        };
        for (int n = 1; n <= 200; ++n)
            REQUIRE(dstd::fs::write_file(theirs(n), "x").has_value());
        std::atomic<int> failed{0};
        dstd::Vector<dstd::Thread> threads;
        for (int i = 0; i < 4; ++i)
            threads.emplace_back([&] {
                for (int n = 0; n < 50; ++n)
                    if (!wide.register_materialized(dir)) ++failed;
            });
        for (auto& thread : threads) thread.join();
        CHECK(failed == 0);
        for (int n = 1; n <= 200; ++n)
            CHECK(dstd::fs::read_file(theirs(n)).value_or("") == "x");
    }

    TEST_CASE("MV - a view of an older program that is not whole is ignored") {
        for (const IndexMode mode : INDEX_MODES) {
            CAPTURE(static_cast<int>(mode));
            const SizedTrace t(mode);
            const View wide = t.view().duql("size > 100");
            const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
            TraceWriteOptions opts;
            opts.output_path =
                dftracer::utils::trace::index::view_parts_dir(dir) /
                "part.pfw.gz";
            opts.index_dir = dir;
            opts.build_index = true;
            dftu_utils_test::ok(
                wide.select({"ts", "name"}).sink_trace(opts).get());
            dftu_utils_test::ok(wide.register_materialized(dir));
            t.after_save();
            drop_manifest_key(dir, "whole");

            check_export(t.view().duql("size > 120"), t.over(120, false),
                         false);
        }
    }

    // A plugin can keep a store of its own in such a view.
    TEST_CASE("MV - a view of an older program stays while its trace does") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        dftu_utils_test::ok(wide.materialize().get());
        REQUIRE(t.view_dirs().size() == 1);
        const dstd::Path manifest = t.view_dirs().front() / "manifest";
        dstd::String text = dstd::fs::read_file(manifest).value();
        const dstd::StringView key = "\"mtime_ns\": ";
        const std::size_t at = text.find(key);
        REQUIRE(at != dstd::String::npos);
        const std::size_t end = text.find('}', at);
        // The time in seconds, as older programs wrote it.
        text.replace(at, end - at,
                     "\"mtime\": " + text.substr(at + key.size(),
                                                 end - 9 - at - key.size()));
        REQUIRE(dstd::fs::write_file(manifest, text).has_value());

        check_export(t.view().duql("size > 120"), t.over(120, false), false);
        CHECK(t.view_dirs().size() == 1);

        dftu_utils_test::ok(dstd::fs::set_mtime_ns(t.gz, 1'000'000'000));
        check_export(t.view().duql("size > 120"), t.over(120, false), false);
        CHECK(t.view_dirs().empty());
    }

    TEST_CASE("MV - a filter with a NUL byte finds its view, an old one too") {
        const SizedTrace t(IndexMode::Full);
        dstd::String query = "size > 100 and name != \"a_z\"";
        query[query.size() - 3] = '\0';
        const View wide = t.view().filter(
            dftu_utils_test::ok(duql::Query::from_string(query)));
        dftu_utils_test::ok(wide.materialize().get());
        REQUIRE(t.view_dirs().size() == 1);
        CHECK(dftu_utils_test::ok(wide.mv_source()).size() == 1);

        const dstd::Path manifest = t.view_dirs().front() / "manifest";
        dstd::String text = dstd::fs::read_file(manifest).value();
        const std::size_t at = text.find("a\\u000000z");
        REQUIRE(at != dstd::String::npos);
        // The byte alone, as older programs wrote it.
        text.replace(at, 10, "a\\u0000z");
        REQUIRE(dstd::fs::write_file(manifest, text).has_value());
        CHECK(dftu_utils_test::ok(wide.mv_source()).size() == 1);
    }

    TEST_CASE("MV - a view that is not whole is saved again") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        dftu_utils_test::ok(wide.materialize().get());
        REQUIRE(t.view_dirs().size() == 1);
        drop_manifest_key(t.view_dirs().front(), "whole");

        const auto again = dftu_utils_test::ok(wide.materialize().get());
        CHECK(again.events_scanned >= SIZED_EVENTS);
        check_export(wide, t.over(100, false), true);
    }

    TEST_CASE("MV - a view that lost a part serves nothing") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
        const dstd::Path parts =
            dftracer::utils::trace::index::view_parts_dir(dir);
        for (const char* rank : {"rank-0", "rank-1"}) {
            TraceWriteOptions opts;
            opts.output_path = parts / rank / "part.pfw.gz";
            REQUIRE(dstd::fs::create_directories(parts / rank).has_value());
            opts.index_dir = dir;
            opts.build_index = true;
            const bool first = dstd::StringView(rank) == "rank-0";
            dftu_utils_test::ok(
                wide.time_range(first ? 0 : 1500, first ? 1500 : 1e9)
                    .sink_trace(opts)
                    .get());
        }
        dftu_utils_test::ok(wide.register_materialized(dir));
        check_export(wide, t.over(100, false), true);

        const dstd::Path last = parts / "rank-1" / "part.pfw.gz";
        SUBCASE("whole") { dftu_utils_test::ok(dstd::fs::remove(last)); }
        SUBCASE("in part") {
            const auto size = dftu_utils_test::ok(dstd::fs::file_size(last));
            dftu_utils_test::ok(dstd::fs::resize_file(last, size / 2));
        }
        check_export(wide, t.over(100, false), false);
        CHECK(dftu_utils_test::ok(wide.materialize().get()).events_scanned > 0);
        check_export(wide, t.over(100, false), true);
    }

    TEST_CASE("MV - a part of no records counts as saved") {
        const SizedTrace t(IndexMode::Full);
        const View none = t.view().duql("size > 100000000");
        const dstd::Path dir = dftu_utils_test::ok(none.materialize_dir());
        const dstd::Path part =
            dftracer::utils::trace::index::view_parts_dir(dir) / "part.pfw";
        TraceWriteOptions opts;
        opts.output_path = part;
        opts.compress = false;
        dftu_utils_test::ok(none.sink_trace(opts).get());
        REQUIRE(dftu_utils_test::ok(dstd::fs::file_size(part)) == 0);
        dftu_utils_test::ok(none.register_materialized(dir));
        CHECK(dftu_utils_test::ok(none.mv_source()).size() == 1);

        dftu_utils_test::ok(dstd::fs::remove(part));
        CHECK(dftu_utils_test::ok(none.mv_source()).empty());
    }

    TEST_CASE("MV - a save can name its trace by another path") {
        const SizedTrace t(IndexMode::Full);
        TestEnvironment beside(1);
        const dstd::Path sub = t.env.dir() / "sub";
        REQUIRE(dstd::fs::create_directories(sub).has_value());
        REQUIRE(
            dstd::fs::create_symlink(sub, beside.dir() / "link").has_value());
        REQUIRE(dstd::fs::create_symlink(t.gz, beside.dir() / "alias.pfw.gz")
                    .has_value());
        const auto wide = [&](const dstd::Path& path,
                              dstd::StringView query = "size > 100") {
            return View::from_file(path, t.idx).views_root(t.views).duql(query);
        };
        const dstd::StringView name = t.gz.view().filename();
        const dstd::Path others[] = {
            t.env.dir() / "." / name,
            // Taken out of the text, the ".." names no file.
            beside.dir() / "link" / ".." / name,
            beside.dir() / "alias.pfw.gz",
        };
        // The folder can be a link to another volume.
        const dstd::Path volume = beside.dir() / "volume";
        for (std::size_t n = 0; n < 2 * std::size(others); ++n) {
            const dstd::Path& other = others[n / 2];
            const bool is_linked = n % 2 == 1;
            CAPTURE(other.str());
            CAPTURE(is_linked);
            const dstd::Path dir =
                dftu_utils_test::ok(wide(other).materialize_dir());
            TraceWriteOptions opts;
            opts.output_path =
                dftracer::utils::trace::index::view_parts_dir(dir) /
                "part.pfw.gz";
            dftu_utils_test::ok(wide(other).sink_trace(opts).get());
            if (is_linked) {
                dftu_utils_test::ok(dstd::fs::rename(dir, volume));
                dftu_utils_test::ok(dstd::fs::create_symlink(volume, dir));
            }
            dftu_utils_test::ok(
                wide(t.gz, "size>100").register_materialized(dir));
            check_export(wide(t.gz), t.over(100, false), true);
            dftu_utils_test::ok(dstd::fs::remove_all(dir));
            dftu_utils_test::ok(dstd::fs::remove_all(volume));
        }
        for (const dstd::Path& other : others) {
            CAPTURE(other.str());
            dftu_utils_test::ok(wide(other).materialize().get());
            check_export(wide(other), t.over(100, false), true);
        }
    }

    TEST_CASE("MV - two traces that swap their names are saved again") {
        const SizedTrace t(IndexMode::Full);
        const dstd::Path other = t.env.dir() / "other.pfw.gz";
        const dstd::Path third = t.env.dir() / "third.pfw.gz";
        dftu_utils_test::ok(
            dstd::fs::copy_file(t.gz, other, dstd::fs::CopyMode::Overwrite));
        dftu_utils_test::ok(dstd::fs::set_mtime_ns(other, 1'000'000'000));
        const auto wide = [&] {
            return View::from_files(
                       {ViewFile{t.gz, t.idx}, ViewFile{other, t.idx}})
                .views_root(t.views)
                .duql("size > 100");
        };
        dftu_utils_test::ok(wide().materialize().get());
        dftu_utils_test::ok(dstd::fs::rename(t.gz, third));
        dftu_utils_test::ok(dstd::fs::rename(other, t.gz));
        dftu_utils_test::ok(dstd::fs::rename(third, other));
        dftu_utils_test::ok(wide().materialize().get());
        CHECK(dftu_utils_test::ok(wide().mv_source()).size() == 1);
    }

    TEST_CASE("MV - a save takes a folder of any other name") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        const auto save = [&](const dstd::Path& dir) {
            TraceWriteOptions opts;
            opts.output_path =
                dftracer::utils::trace::index::view_parts_dir(dir) /
                "part.pfw.gz";
            REQUIRE(dstd::fs::create_directories(
                        dftracer::utils::trace::index::view_parts_dir(dir))
                        .has_value());
            dftu_utils_test::ok(wide.sink_trace(opts).get());
            dftu_utils_test::ok(wide.register_materialized(dir));
        };
        SUBCASE("as an older version or a user names it") {
            for (const dstd::StringView name :
                 {"name-eq-deadbeef-0123abcd", "archive-s20261224"}) {
                CAPTURE(name);
                save(t.views / name);
                check_export(wide, t.over(100, false), true);
                dftu_utils_test::ok(dstd::fs::remove_all(t.views / name));
            }
        }
        SUBCASE("with a link to it under another name") {
            const dstd::Path archive = t.views / "archive";
            save(archive);
            // One is listed before the view and one after it, on most systems.
            for (const dstd::StringView link : {"a-link", "z-link"})
                REQUIRE(dstd::fs::create_symlink(archive, t.views / link)
                            .has_value());
            const auto size_of = [](const dstd::Path& file) {
                return dftu_utils_test::ok(dstd::fs::file_size(file));
            };
            const auto part =
                size_of(dftracer::utils::trace::index::view_parts_dir(archive) /
                        "part.pfw.gz");
            const auto leave_room = [](std::uint64_t bytes) {
                ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                         dstd::to_string(bytes).c_str(), 1);
            };
            // Room for the view, and not for it twice.
            leave_room(part + 2 * size_of(archive / "manifest"));
            dftu_utils_test::ok(wide.register_materialized(archive));
            check_export(wide, t.over(100, false), true);
            // Another view takes the room, not that of the links alone.
            leave_room(part + part / 2);
            save(t.views / "newer");
            ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
            CHECK_FALSE(dstd::fs::exists(archive).value());
            check_export(wide, t.over(100, false), true);
        }
        SUBCASE("with two links to a folder outside the views") {
            TestEnvironment beside(1);
            const dstd::Path outside = beside.dir() / "outside";
            REQUIRE(dstd::fs::create_directories(outside).has_value());
            REQUIRE(dstd::fs::create_directories(t.views).has_value());
            for (const dstd::StringView link : {"a-link", "z-link"})
                REQUIRE(dstd::fs::create_symlink(outside, t.views / link)
                            .has_value());
            save(t.views / "a-link");
            // Its size is known once a link is resolved.
            dftu_utils_test::ok(wide.register_materialized(outside));
            const auto part = dftu_utils_test::ok(dstd::fs::file_size(
                dftracer::utils::trace::index::view_parts_dir(outside) /
                "part.pfw.gz"));
            ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                     dstd::to_string(part + part / 2).c_str(), 1);
            save(t.views / "newer");
            ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
            CHECK(t.view_dirs().size() == 1);
            CHECK(dstd::fs::exists(outside).value());
        }
        SUBCASE("with no room beside a view that another save holds") {
            const dstd::Path held = t.views / "held";
            save(held);
            const auto part = dftu_utils_test::ok(dstd::fs::file_size(
                dftracer::utils::trace::index::view_parts_dir(held) /
                "part.pfw.gz"));
            dstd::File lock = dftu_utils_test::ok(dstd::File::open(
                held / ".lock", {.access = dstd::Access::ReadWrite,
                                 .creation = dstd::Creation::IfNeeded}));
            REQUIRE(lock.try_lock().value());
            ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                     dstd::to_string(part + part / 2).c_str(), 1);
            save(t.views / "newer");
            ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
            CHECK(dstd::fs::exists(held / "manifest").value());
            CHECK_FALSE(dstd::fs::exists(t.views / "newer").value());
        }
        SUBCASE("larger than the cache, and the other views stay") {
            const dstd::Path small = t.views / "small";
            save(small);
            const auto part = dftu_utils_test::ok(dstd::fs::file_size(
                dftracer::utils::trace::index::view_parts_dir(small) /
                "part.pfw.gz"));
            const dstd::Path large = t.views / "large";
            const dstd::Path parts =
                dftracer::utils::trace::index::view_parts_dir(large);
            TraceWriteOptions opts;
            for (const dstd::StringView name :
                 {"part-0.pfw.gz", "part-1.pfw.gz", "part-2.pfw.gz"}) {
                opts.output_path = parts / name;
                dftu_utils_test::ok(wide.sink_trace(opts).get());
            }
            ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                     dstd::to_string(2 * part).c_str(), 1);
            dftu_utils_test::ok(wide.register_materialized(large));
            ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
            CHECK_FALSE(dstd::fs::exists(large).value());
            CHECK(dstd::fs::exists(small / "manifest").value());
        }
        SUBCASE("through a link in the folder of another view") {
            const dstd::Path other = t.env.dir() / "other.pfw.gz";
            dftu_utils_test::ok(dstd::fs::copy_file(
                t.gz, other, dstd::fs::CopyMode::Overwrite));
            dftu_utils_test::ok(dstd::fs::set_mtime_ns(other, 1'000'000'000));
            const dstd::Path theirs =
                dftu_utils_test::ok(View::from_file(other, t.idx)
                                        .views_root(t.views)
                                        .duql("size > 100")
                                        .materialize_dir());
            const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
            REQUIRE(theirs != dir);
            save(dir);
            REQUIRE(dstd::fs::create_symlink(
                        dftracer::utils::trace::index::view_parts_dir(dir),
                        theirs / "link")
                        .has_value());
            // Taken out of the text, the ".." names the other view.
            dftu_utils_test::ok(
                wide.register_materialized(theirs / "link" / ".."));
            check_export(wide, t.over(100, false), true);
        }
        SUBCASE("with a link to a folder that is named as another view") {
            save(t.views / "archive");
            const auto one = dftu_utils_test::ok(dstd::fs::file_size(
                dftracer::utils::trace::index::view_parts_dir(t.views /
                                                              "archive") /
                "part.pfw.gz"));
            TestEnvironment beside(1);
            const dstd::Path archive = beside.dir() / "archive";
            REQUIRE(dstd::fs::create_directories(archive).has_value());
            REQUIRE(dstd::fs::create_symlink(archive, t.views / "current")
                        .has_value());
            ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                     dstd::to_string(one / 2).c_str(), 1);
            save(t.views / "current");
            ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
            CHECK(dstd::fs::exists(t.views / "current" / "manifest").value());
            CHECK_FALSE(dstd::fs::exists(t.views / "archive").value());
        }
    }

    TEST_CASE("MV - a view of a relative path moves with its folder") {
        const SizedTrace t(IndexMode::Full);
        const dstd::Path run = t.env.dir() / "run";
        const dstd::Path moved = t.env.dir() / "moved";
        const dstd::StringView name = t.gz.view().filename();
        REQUIRE(dstd::fs::create_directories(run).has_value());
        dftu_utils_test::ok(dstd::fs::rename(t.gz, run / name));
        const auto wide = [&] {
            return View::from_file(dstd::Path(name), dstd::Path("index"))
                .views_root(dstd::Path("views"))
                .duql("size > 100");
        };
        const dstd::Path here = dftu_utils_test::ok(dstd::fs::current_path());
        REQUIRE(::chdir(run.c_str()) == 0);
        const auto saved = wide().materialize().get();
        REQUIRE(::chdir(here.c_str()) == 0);
        dftu_utils_test::ok(saved);
        dftu_utils_test::ok(dstd::fs::rename(run, moved));
        REQUIRE(::chdir(moved.c_str()) == 0);
        const auto found = wide().mv_source();
        REQUIRE(::chdir(here.c_str()) == 0);
        CHECK(dftu_utils_test::ok(found).size() == 1);
    }

    TEST_CASE("MV - windows less than a millionth apart have a view each") {
        const SizedTrace t(IndexMode::Full);
        const View all = t.view().duql("size > 100");
        for (const double end : {1200.0000001, 1200.0000002})
            dftu_utils_test::ok(all.time_range(1000, end).materialize().get());
        std::size_t windowed = 0;
        for (const auto& d : t.view_dirs())
            if (d.str().find("__ts-") != dstd::StringView::npos) ++windowed;
        CHECK(windowed == 2);
    }

    TEST_CASE("MV - a manifest that cannot be written is an error") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
        REQUIRE(
            dstd::fs::create_directories(dir / "manifest" / "x").has_value());
        CHECK_FALSE(wide.register_materialized(dir).has_value());
        for (const auto& e : dftu_utils_test::list_dir(dir))
            CHECK_FALSE(e.path.view().filename().starts_with("manifest.tmp"));
    }

    TEST_CASE("MV - a trace that changes while it is saved leaves no view") {
        const SizedTrace t(IndexMode::Full);
        const View wide = t.view().duql("size > 100");
        const dstd::Path dir = dftu_utils_test::ok(wide.materialize_dir());
        TraceWriteOptions opts;
        opts.output_path =
            dftracer::utils::trace::index::view_parts_dir(dir) / "part.pfw.gz";
        opts.index_dir = dir;
        opts.build_index = true;
        dftu_utils_test::ok(wide.sink_trace(opts).get());
        const auto written = dstd::fs::mtime_ns(t.gz).value();
        dftu_utils_test::ok(dstd::fs::set_mtime_ns(t.gz, written + 1000));
        CHECK_FALSE(wide.register_materialized(dir).has_value());

        check_export(t.view().duql("size > 100"), t.over(100, false), false);
        CHECK(t.view_dirs().empty());
    }

    TEST_CASE("MV - a view saved by ranks without metadata serves data reads") {
        const SizedTrace t(IndexMode::Full);
        const View data = t.view().duql("size > 100");
        const dstd::Path dir = dftu_utils_test::ok(data.materialize_dir());
        TraceWriteOptions opts;
        opts.output_path =
            dftracer::utils::trace::index::view_parts_dir(dir) / "part.pfw.gz";
        opts.index_dir = dir;
        opts.build_index = true;
        dftu_utils_test::ok(data.sink_trace(opts).get());
        SUBCASE("in the folder itself") {
            // Another way to write the same folder.
            dftu_utils_test::ok(data.register_materialized(dir / "." / ""));
        }
        SUBCASE("in a folder that the views link to") {
            const dstd::Path moved = t.env.dir() / "moved";
            dftu_utils_test::ok(dstd::fs::rename(dir, moved));
            dftu_utils_test::ok(dstd::fs::create_symlink(moved, dir));
            dftu_utils_test::ok(data.register_materialized(dir));
        }

        check_export(data, t.over(100, false), true);
        check_export(data.phase(Phase::Any), t.over(100, true), false);
        check_export(data.phase(Phase::Metadata), t.metadata(), false);

        // It is the view of the folder that materialize() fills.
        dftu_utils_test::ok(data.materialize().get());
        CHECK(t.view_dirs().size() == 1);
        check_export(data, t.over(100, false), true);
        check_export(data.phase(Phase::Any), t.over(100, true), false);

        dftu_utils_test::ok(
            dstd::fs::remove_all(dftu_utils_test::ok(data.materialize_dir())));
        dftu_utils_test::ok(data.materialize().get());
        check_export(data.phase(Phase::Any), t.over(100, true), true);
    }

    TEST_CASE(
        "MV - a view without metadata does not serve a shared scan of it") {
        const SizedTrace t(IndexMode::Full);
        const View early = t.view().time_range(0, 1500);
        const dstd::Path dir = dftu_utils_test::ok(early.materialize_dir());
        TraceWriteOptions opts;
        opts.output_path =
            dftracer::utils::trace::index::view_parts_dir(dir) / "part.pfw.gz";
        opts.index_dir = dir;
        opts.build_index = true;
        dftu_utils_test::ok(early.sink_trace(opts).get());
        dftu_utils_test::ok(early.register_materialized(dir));
        REQUIRE(dftu_utils_test::ok(early.mv_source()).size() == 1);

        dstd::Vector<dftracer::utils::dataframe::LazyFrame> plans;
        plans.push_back(early.lazy());
        plans.push_back(early.phase(Phase::Metadata).lazy());
        const auto frames = test_view_common::run(
            dftracer::utils::dataframe::collect_all(std::move(plans)));
        REQUIRE(frames.size() == 2);
        CHECK(frames[0].num_rows() == 50);
        CHECK(frames[1].num_rows() == 1);
    }

    TEST_CASE("MV - each branch of a shared scan reads what it reads alone") {
        using dftracer::utils::dataframe::collect_all;
        const SizedTrace t(IndexMode::Full);
        const View data = t.view().time_range(0, 1500);
        const View meta = data.phase(Phase::Metadata);
        const auto rows = [](const View& v) {
            return v.select({dstd::String("name")});
        };
        const auto groups = [](const View& v) {
            return v.group_by({GroupKey::name()})
                .agg({{AggOp::Count, "", "n"}});
        };
        const auto size_of = [](const auto& r) {
            if constexpr (std::is_same_v<std::decay_t<decltype(r)>,
                                         ExportStats>)
                return static_cast<std::int64_t>(r.events_matched);
            else
                return static_cast<std::int64_t>(r.num_rows());
        };
        // Two exports of one scan may write at the same time.
        StringSink sink;
        StringSink beside;
        const auto alone = [&](const auto& root) {
            return size_of(dftu_utils_test::ok(
                default_runtime().submit(root.collect()).get()));
        };
        const auto check = [&](dstd::StringView what, auto make) {
            CAPTURE(what);
            const std::int64_t want = alone(make());
            CHECK(want > 0);
            const auto [m, r, g, e, c, f] = test_view_common::run(collect_all(
                make(), rows(data), groups(data), data.sink_json(beside, LAZY),
                data.call_tree(), data.flamegraph()));
            CHECK(size_of(m) == want);
            CHECK(size_of(r) == alone(rows(data).lazy()));
            CHECK(size_of(g) == alone(groups(data).lazy()));
            CHECK(size_of(e) == 50);
            CHECK(size_of(c) == alone(data.call_tree()));
            CHECK(size_of(f) == alone(data.flamegraph()));
        };
        const auto check_all = [&] {
            check("rows", [&] { return rows(meta).lazy(); });
            check("groups", [&] { return groups(meta).lazy(); });
            check("export", [&] { return meta.sink_json(sink, LAZY); });
            const auto [r, e] = test_view_common::run(
                collect_all(rows(meta), meta.sink_json(sink, LAZY)));
            CHECK(size_of(r) == 1);
            CHECK(size_of(e) == 1);
        };
        check_all();
        dftu_utils_test::ok(data.materialize().get());
        check_all();
    }

    TEST_CASE("MV - exports of one scan write to a sink one at a time") {
        struct OneAtATime final : ExportSink {
            std::atomic<int> inside{0};
            std::atomic<int> overlaps{0};
            std::atomic<std::uint64_t> bytes{0};
            void write(dstd::StringView data) override {
                if (inside.fetch_add(1) != 0) ++overlaps;
                bytes += data.size();
                std::this_thread::sleep_for(std::chrono::microseconds(20));
                --inside;
            }
        } sink;
        const SizedTrace t(IndexMode::Full);
        const View data = t.view().duql("size > 1");
        const auto [a, b] = test_view_common::run(dataframe::collect_all(
            data.sink_json(sink, LAZY), t.view().sink_json(sink, LAZY)));
        CHECK(a.events_matched == SIZED_EVENTS);
        CHECK(b.events_matched == SIZED_EVENTS);
        CHECK(sink.overlaps == 0);
    }

    TEST_CASE("MV - a select, a limit or an offset is refused, none stored") {
        using dftracer::utils::common::ErrorCode;
        const SizedTrace t(IndexMode::Full);
        const trace::views::detail::scan::ScanPlan plan =
            trace::views::detail::scan::views_root(
                trace::views::detail::scan::filter(
                    trace::views::detail::scan::from_file(t.gz, t.idx),
                    dftu_utils_test::ok(
                        duql::Query::from_string("size > 100"))),
                t.views);
        const dstd::Pair<dstd::StringView, trace::views::detail::scan::ScanPlan>
            cut[] = {{"limit", trace::views::detail::scan::limit(plan, 1)},
                     {"offset", trace::views::detail::scan::offset(plan, 1)}};
        for (const auto& [op, p] : cut) {
            CAPTURE(op);
            const dstd::String why = dstd::fmt<" cannot follow '{}'">(op);
            expect_error(
                default_runtime()
                    .submit(trace::views::detail::scan::run(
                        trace::views::detail::scan::materialize(p, 0, 0)))
                    .get(),
                ErrorCode::InvalidArgument,
                dstd::StringView("View::materialize" + why));
            expect_error(trace::views::detail::scan::materialize_dir(p),
                         ErrorCode::InvalidArgument,
                         dstd::StringView("View::materialize_dir" + why));
            expect_error(trace::views::detail::scan::register_materialized(
                             p, t.views / "x"),
                         ErrorCode::InvalidArgument,
                         dstd::StringView("View::register_materialized" + why));
        }
        const View some = t.view().duql("size > 100").select({"ts"});
        expect_error(
            some.materialize_dir(), ErrorCode::InvalidArgument,
            dstd::StringView("View::materialize_dir cannot follow 'select'"));
        expect_error(some.register_materialized(t.views / "x"),
                     ErrorCode::InvalidArgument,
                     dstd::StringView(
                         "View::register_materialized cannot follow 'select'"));
        CHECK_FALSE(dstd::fs::exists(t.views).value());
        check_export(t.view().duql("size > 100"), t.over(100, false), false);
    }

    TEST_CASE("MV - a live view that holds a part of the file saves nothing") {
        const SizedTrace t(IndexMode::FirstTouch);
        LiveView live({t.gz});
        CHECK(dftu_utils_test::ok(live.new_rows()).has_value());
        const dstd::Path more = t.env.dir() / "more.gz";
        gzip_member_helpers::write_single_member(
            more, dstd::fmt<"{}\n">(t.lines.front().second));
        REQUIRE(dstd::fs::append_file(t.gz, dstd::fs::read_file(more).value())
                    .has_value());
        const auto added = dftu_utils_test::ok(live.new_rows());
        REQUIRE(added.has_value());
        dftu_utils_test::ok(added->duql("size > 100").materialize().get());

        auto want = t.over(100, false);
        want.push_back(t.lines.front().second);
        std::sort(want.begin(), want.end());
        check_export(View::from_file(t.gz, t.idx).duql("size > 100"), want,
                     false);
    }

    TEST_CASE("rollup - data and any phase do not answer for each other") {
        for (const IndexMode mode : INDEX_MODES) {
            for (const bool any_first : {false, true}) {
                CAPTURE(static_cast<int>(mode));
                CAPTURE(any_first);
                const SizedTrace t(mode);
                const View data = t.view()
                                      .rollup_root(t.env.dir() / "rollups")
                                      .duql("size > 100");
                const View any = data.phase(Phase::Any);
                const View& saved = any_first ? any : data;
                const View& other = any_first ? data : any;
                const double want_saved = any_first ? 51 : 50;
                dftu_utils_test::ok(
                    saved.agg({{AggOp::Count, "", "n"}}).materialize().get());
                t.after_save();

                std::uint64_t scanned = 0;
                CHECK(count_of(saved, scanned) == want_saved);
                CHECK(scanned == 0);
                CHECK(count_of(other, scanned) == 101 - want_saved);
                CHECK(scanned > 0);
            }
        }
    }

    TEST_CASE("rollup - one saved under the old key of both is not used") {
        // An old key lacks the word on the rows, or the one on bare names.
        for (const bool has_rows : {false, true}) {
            CAPTURE(has_rows);
            const SizedTrace t(IndexMode::Full);
            const dstd::Path root = t.env.dir() / "rollups";
            const auto planned = [&](dstd::StringView query) {
                return t.view().rollup_root(root).duql(query);
            };
            const auto save = [](const View& view) {
                dftu_utils_test::ok(
                    view.agg({{AggOp::Count, "", "n"}}).materialize().get());
            };
            const auto open = [](const dstd::Path& dir) {
                auto db = trace::index::cache::open_rollup_db(
                    dir, trace::index::cache::CacheStore::Mode::ReadWrite);
                REQUIRE(db);
                return db;
            };
            const auto only_sig = [](trace::index::cache::CacheStore& db) {
                const auto saved = dftu_utils_test::ok(db.usage());
                REQUIRE(saved.size() == 1);
                return saved[0].sig;
            };
            // The old key must differ from a key of today by the lost word
            // only.
            const dstd::Path today = t.env.dir() / "today";
            save(t.view().rollup_root(today).duql("size > 100"));
            REQUIRE(only_sig(*open(today)) ==
                    rollup_sig(over_100_key(t, true, true)));

            // The state of another query stands for the wrong rollup.
            save(planned("size > 120"));
            {
                const auto db = open(root);
                const auto wrong = dftu_utils_test::ok(
                    trace::index::cache::read_rollup(*db, only_sig(*db)));
                const dstd::String old = over_100_key(t, !has_rows, has_rows);
                dftu_utils_test::ok(trace::index::cache::persist_rollup(
                    *db, rollup_sig(old), dstd::hash::xxh3_64(old), 0, {},
                    *wrong));
            }

            std::uint64_t scanned = 0;
            CHECK(count_of(planned("size > 100"), scanned) == 50);
            CHECK(count_of(planned("size > 100").phase(Phase::Any), scanned) ==
                  51);
        }
    }
}
