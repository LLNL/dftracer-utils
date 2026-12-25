// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace;

namespace {

views::detail::scan::ScanPlan metadata_matching(dstd::PathView gz,
                                                dstd::PathView idx,
                                                dstd::StringView query) {
    return views::detail::scan::filter(
        views::detail::scan::phase(
            views::detail::scan::from_file(dstd::Path(gz), dstd::Path(idx)),
            Phase::Metadata),
        dftu_utils_test::ok(duql::Query::from_string(query)));
}

// A trace with one CM metadata record (args.name=time_metric, args.value=NS)
// plus a few normal complete events. `numeric_ph` writes the current integer
// "ph" form (4 = metadata, 1 = complete); otherwise the legacy letter form
// ("M"/"X"), so the same code path is exercised through read_phase either way.
dstd::Path create_metadata_trace(TestEnvironment& env, bool numeric_ph) {
    const dstd::String tag = numeric_ph ? "num" : "str";
    const dstd::Path dir = env.dir() / tag;
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    const dstd::Path pfw = dir / "meta.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    if (numeric_ph)
        ofs << R"({"name":"CM","ph":4,"pid":0,"tid":0,"ts":0,"args":{"name":"time_metric","value":"NS"}})"
            << "\n";
    else
        ofs << R"({"name":"CM","ph":"M","pid":0,"tid":0,"ts":0,"args":{"name":"time_metric","value":"NS"}})"
            << "\n";
    const char* ev_ph = numeric_ph ? "1" : "\"X\"";
    for (int i = 0; i < 5; ++i)
        ofs << R"({"name":"read","cat":"POSIX","ph":)" << ev_ph
            << R"(,"pid":1,"tid":1,"ts":)" << (1000 + i * 100) << R"(,"dur":)"
            << (10 + i) << R"(,"args":{}})" << "\n";
    ofs.close();
    const dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
    return gz;
}

// Build the index once (a metadata-phase query is not bootstrap-eligible, so an
// index must already exist).
void prime_index(dstd::PathView gz, dstd::PathView idx) {
    StringSink sink;
    dftu_utils_test::ok(
        View::from_file(dstd::Path(gz), dstd::Path(idx)).sink_json(sink).get());
}

// Rows whose top-level name column equals `name`.
std::int64_t rows_named(const dataframe::DataFrame& df, dstd::StringView name) {
    if (!bhas(df, "name")) return 0;
    std::int64_t n = 0;
    for (std::int64_t i = 0; i < df.num_rows(); ++i)
        if (bstr(df, i, "name") == name) ++n;
    return n;
}

// One record per phase repeated 1..4 times, with ph as letters or integers.
dstd::Path create_all_phases_trace(TestEnvironment& env, bool numeric_ph) {
    const dstd::Path pfw =
        env.dir() / (numeric_ph ? "phases_num.pfw" : "phases_str.pfw");
    const char* const letters[] = {"\"X\"", "\"C\"", "\"A\"", "\"M\""};
    const char* const numbers[] = {"1", "2", "3", "4"};
    {
        dftu_utils_test::FileOut ofs(pfw);
        for (int p = 0; p < 4; ++p)
            for (int i = 0; i <= p; ++i)
                ofs << R"({"name":"n)" << p << R"(","cat":"c","ph":)"
                    << (numeric_ph ? numbers[p] : letters[p])
                    << R"(,"pid":1,"tid":1,"ts":)" << (1000 + p * 10 + i)
                    << R"(,"dur":3,"args":{}})" << "\n";
    }
    const dstd::Path gz = test_view_common::gzip_pfw(pfw);
    return gz;
}

std::int64_t phase_rows(dstd::PathView gz, dstd::PathView idx, Phase phase) {
    views::detail::scan::ScanPlan plan = views::detail::scan::phase(
        views::detail::scan::from_file(dstd::Path(gz), dstd::Path(idx)), phase);
    return run(views::detail::scan::collect_frame(plan)).num_rows();
}

void check_metadata_variant(bool numeric_ph) {
    TestEnvironment env(200);
    const dstd::Path gz = create_metadata_trace(env, numeric_ph);
    const dstd::Path idx = determine_index_path(gz);
    prime_index(gz, idx);

    // phase("metadata") returns the CM record as a row, args flattened.
    views::detail::scan::ScanPlan meta = views::detail::scan::phase(
        views::detail::scan::from_file(dstd::Path(gz), idx), Phase::Metadata);
    dataframe::LazyFrame meta_lazy = views::detail::scan::collect(meta);
    dataframe::DataFrame via_lazy = run(meta_lazy.collect());
    dataframe::DataFrame via_eager =
        run(views::detail::scan::collect_frame(meta));

    REQUIRE(via_lazy.num_rows() > 0);
    REQUIRE(via_eager.num_rows() == via_lazy.num_rows());
    CHECK(bhas(via_lazy, "args.name"));
    CHECK(bhas(via_lazy, "args.value"));
    CHECK(rows_named(via_lazy, "CM") == 1);
    CHECK(rows_named(via_eager, "CM") == 1);
    bool found = false;
    for (std::int64_t i = 0; i < via_lazy.num_rows(); ++i)
        if (bstr(via_lazy, i, "args.name") == "time_metric" &&
            bstr(via_lazy, i, "args.value") == "NS")
            found = true;
    CHECK(found);

    // The query filter applies to metadata rows (both collect paths).
    views::detail::scan::ScanPlan filtered =
        metadata_matching(gz, idx, "args.name == \"time_metric\"");
    dataframe::LazyFrame filtered_lazy = views::detail::scan::collect(filtered);
    dataframe::DataFrame f_lazy = run(filtered_lazy.collect());
    dataframe::DataFrame f_eager =
        run(views::detail::scan::collect_frame(filtered));
    CHECK(f_lazy.num_rows() == 1);
    CHECK(f_eager.num_rows() == 1);
    CHECK(bstr(f_lazy, 0, "args.value") == "NS");

    // A non-matching metadata filter returns nothing (the filter really runs).
    views::detail::scan::ScanPlan no_match =
        metadata_matching(gz, idx, "args.name == \"nope\"");
    dataframe::LazyFrame no_match_lazy = views::detail::scan::collect(no_match);
    CHECK(run(no_match_lazy.collect()).num_rows() == 0);
    CHECK(run(views::detail::scan::collect_frame(no_match)).num_rows() == 0);

    // A normal event row query never includes the metadata record.
    views::detail::scan::ScanPlan events = views::detail::scan::phase(
        views::detail::scan::from_file(dstd::Path(gz), idx), Phase::Events);
    dataframe::LazyFrame events_lazy = views::detail::scan::collect(events);
    dataframe::DataFrame ev_lazy = run(events_lazy.collect());
    CHECK(ev_lazy.num_rows() == 5);
    CHECK(rows_named(ev_lazy, "CM") == 0);
    CHECK(rows_named(ev_lazy, "read") == 5);
}

}  // namespace

TEST_SUITE("View - metadata phase row query") {
    TEST_CASE(
        "phase(Metadata) row query returns filtered metadata (string ph)") {
        check_metadata_variant(/*numeric_ph=*/false);
    }

    TEST_CASE(
        "phase(Metadata) row query returns filtered metadata (numeric ph)") {
        check_metadata_variant(/*numeric_ph=*/true);
    }
}

TEST_SUITE("View - legacy letter phase") {
    TEST_CASE("letter ph reads like integer ph for all four phases") {
        const Phase phases[] = {Phase::Events, Phase::Counters,
                                Phase::Aggregated, Phase::Metadata};
        for (int p = 0; p < 4; ++p) {
            std::int64_t rows[2] = {0, 0};
            for (int form = 0; form < 2; ++form) {
                TestEnvironment env(200);
                const dstd::Path gz = create_all_phases_trace(env, form == 1);
                const dstd::Path idx = determine_index_path(gz);
                prime_index(gz, idx);
                rows[form] = phase_rows(gz, idx, phases[p]);
            }
            CHECK(rows[0] == p + 1);
            CHECK(rows[1] == rows[0]);
        }
    }
}

namespace {

// 40 threads, each named by a thread_name record just before its events, and
// 4 FH records, over small gzip members so the records spread across chunks.
// Only thread 0 writes "open" events.
dstd::Path create_threaded_trace(TestEnvironment& env) {
    const dstd::Path pfw = env.dir() / "threads.pfw";
    {
        dftu_utils_test::FileOut ofs(pfw);
        ofs << "[\n";
        for (int t = 0; t < 40; ++t) {
            ofs << R"({"name":"thread_name","ph":4,"pid":1,"tid":)" << t
                << R"(,"args":{"name":"t)" << t << R"("}})" << "\n";
            if (t % 10 == 0)
                ofs << R"({"name":"FH","ph":4,"pid":1,"tid":)" << t
                    << R"(,"args":{"name":"/f)" << t << R"(","value":"h)" << t
                    << R"("}})" << "\n";
            for (int i = 0; i < 50; ++i)
                ofs << R"({"name":")" << (t == 0 ? "open" : "read")
                    << R"(","cat":"POSIX","ph":1,"pid":1,"tid":)" << t
                    << R"(,"ts":)" << (t * 1000 + i) << R"(,"dur":1,"args":{}})"
                    << "\n";
        }
        ofs << "]\n";
    }
    const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    REQUIRE(
        dftu_utils_test::compress_file_to_gzip_multimember(pfw, gz, 4 * 1024));
    dstd::fs::remove(pfw).discard();
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dstd::String(gz.str())}))
            .build());
    return gz;
}

std::int64_t thread_name_rows(dstd::PathView gz, dstd::PathView idx) {
    views::detail::scan::ScanPlan all =
        metadata_matching(gz, idx, R"(name == "thread_name")");
    return run(views::detail::scan::collect_frame(all)).num_rows();
}

}  // namespace

TEST_SUITE("View - metadata under pruning") {
    TEST_CASE("the index counts metadata records per chunk") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        auto counts = dftu_utils_test::index_take(
            dftracer::utils::trace::index::chunk_meta(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz)));
        REQUIRE(counts.has_value());
        std::uint64_t records = 0, with_records = 0;
        for (const auto& [chunk, m] : *counts) {
            records += m.records;
            with_records += m.records > 0 ? 1 : 0;
        }
        CHECK(records == 44);
        CHECK(with_records > 1);
        CHECK(with_records < counts->size());
    }

    TEST_CASE("metadata records are rows only under all") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        const dstd::Path idx = determine_index_path(gz);
        StringSink data;
        dftu_utils_test::ok(View::from_file(gz, idx).sink_json(data).get());
        CHECK(count_containing(data.lines(), "thread_name") == 0);
        StringSink every;
        dftu_utils_test::ok(
            View::from_file(gz, idx).phase(Phase::Any).sink_json(every).get());
        CHECK(count_containing(every.lines(), "thread_name") == 40);
        StringSink pruned;
        dftu_utils_test::ok(View::from_file(gz, idx)
                                .phase(Phase::Any)
                                .duql(R"(name in ["open", "thread_name"])")
                                .sink_json(pruned)
                                .get());
        CHECK(count_containing(pruned.lines(), "thread_name") == 40);
        CHECK(count_containing(pruned.lines(), R"("name":"open")") == 50);
    }

    TEST_CASE("a metadata query finds records in any chunk") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        const dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan q =
            metadata_matching(gz, idx, R"(args.name == "t37")");
        CHECK(run(views::detail::scan::collect_frame(q)).num_rows() == 1);
        CHECK(thread_name_rows(gz, idx) == 40);
    }

    TEST_CASE("a metadata query reads no chunk of a file without metadata") {
        TestEnvironment env(200);
        const dstd::Path pfw = env.dir() / "plain.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < 2000; ++i)
                ofs << R"({"name":"read","cat":"POSIX","ph":1,"pid":1,)"
                    << R"("tid":1,"ts":)" << i << R"(,"dur":1,"args":{}})"
                    << "\n";
        }
        const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(pfw, gz,
                                                                   4 * 1024));
        dftu_utils_test::ok(
            dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                    {dstd::String(gz.str())}))
                .build());
        StringSink sink;
        const auto stats =
            run(view_of(gz).phase(Phase::Metadata).sink_json(sink));
        CHECK(stats.chunks_scanned == 0);
        CHECK(sink.lines().empty());
    }

    TEST_CASE("an index without dft.metadata still returns every record") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        const dstd::Path idx = determine_index_path(gz);
        dftu_utils_test::ok(
            dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                    {dstd::String(gz.str())}))
                .drop_extension("dft.metadata"));
        {
            const auto snapshot = dftu_utils_test::index_snapshot(idx);
            CHECK_FALSE(dftu_utils_test::index_take(
                            dftracer::utils::trace::index::chunk_meta(
                                snapshot, dftu_utils_test::require_indexed_file(
                                              snapshot, gz)))
                            .has_value());
        }
        CHECK(thread_name_rows(gz, idx) == 40);
        StringSink pruned;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .phase(Phase::Any)
                                .duql(R"(name in ["open", "thread_name"])")
                                .sink_json(pruned)
                                .get());
        CHECK(count_containing(pruned.lines(), "thread_name") == 40);
    }

    TEST_CASE("the trace reader keeps metadata lines its query matches") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        auto count_with = [&](dstd::StringView text, bool skip) {
            auto run = [&]() -> coro::CoroTask<std::size_t> {
                dftracer::utils::trace::reader::TraceReader reader(
                    {.file_path = gz});
                dftracer::utils::trace::reader::ReadConfig cfg;
                cfg.query = text;
                cfg.skip_pruning = skip;
                auto gen = dftu_utils_test::ok_items(reader.read_json(cfg));
                std::size_t n = 0;
                while (true) {
                    auto line = co_await gen.next();
                    if (!line) break;
                    ++n;
                }
                co_return n;
            };
            return run().get();
        };
        auto count = [&](dstd::StringView t) { return count_with(t, false); };
        auto count_all = [&](dstd::StringView t) {
            return count_with(t, true);
        };
        CHECK(dftu_utils_test::ok(count("")) == 2044);
        CHECK(dftu_utils_test::ok(count_all(R"(ph == 4)")) == 44);
        CHECK(dftu_utils_test::ok(count(R"(name == "thread_name")")) == 40);
        CHECK(dftu_utils_test::ok(count_all(R"(name == "thread_name")")) == 40);
        CHECK(dftu_utils_test::ok(count(R"(args.name == "t37")")) == 1);
        CHECK(dftu_utils_test::ok(count(R"(name == "open")")) == 50);
    }

    TEST_CASE("metadata evidence prunes chunks no record can match") {
        TestEnvironment env(200);
        const dstd::Path gz = create_threaded_trace(env);
        auto chunks = [&](dstd::StringView text,
                          trace::index::plan::MetadataUse use) {
            const auto q = dftu_utils_test::ok(
                dftracer::utils::duql::Query::from_string(text));
            auto out = trace::index::plan::prune_file(
                           {.index_path = determine_index_path(gz),
                            .file_path = gz,
                            .query = &q,
                            .metadata = use})
                           .get();
            REQUIRE(out.has_value());
            REQUIRE_FALSE(out->all_chunks);
            return out->candidates.size();
        };
        const auto total =
            chunks("dur >= 0", trace::index::plan::MetadataUse::All);
        const auto open =
            chunks(R"(name == "open")", trace::index::plan::MetadataUse::None);
        // No metadata record is named "open" or has an arg `size`. A root field
        // such as dur is not always listed, so it keeps the chunks.
        CHECK(chunks(R"(name == "open")",
                     trace::index::plan::MetadataUse::All) == open);
        CHECK(chunks("args.size > 5",
                     trace::index::plan::MetadataUse::Records) == 0);
        CHECK(chunks("dur > 5", trace::index::plan::MetadataUse::Records) > 0);
        const auto named = chunks(R"(name == "thread_name")",
                                  trace::index::plan::MetadataUse::Records);
        CHECK(named > 1);
        CHECK(named < total);
        CHECK(chunks(R"(name == "FH")",
                     trace::index::plan::MetadataUse::Records) <= 4);
        CHECK(chunks(R"(args.name == "t37")",
                     trace::index::plan::MetadataUse::Records) >= 1);
        CHECK(chunks(R"(args.name == "t37")",
                     trace::index::plan::MetadataUse::All) >= 1);

        // A schema that finds the same metadata records reads no other chunk.
        const auto wider =
            dftu_utils_test::ok(trace::index::register_schema(R"(
id: metadata_wider
extends: dftracer
fields:
  metadata_wider_key: {type: string, path: args.metadata_wider_key}
)",
                                                              "test"));
        const auto scanned = [&](const dstd::Path& path,
                                 dstd::StringView schema,
                                 dstd::StringView filter) {
            const auto counter = dstd::make_shared<ScanCounter>();
            View v = View::from_file(path, determine_index_path(path))
                         .phase(Phase::Metadata)
                         .count_scans(counter);
            if (!schema.empty()) v = v.record_schema(dstd::String(schema));
            if (!filter.empty())
                v = v.filter(dftu_utils_test::ok(
                    dftracer::utils::duql::Query::from_string(filter)));
            StringSink sink;
            dftu_utils_test::ok(v.sink_json(sink).get());
            return dstd::make_pair(counter->chunks_scanned.load(),
                                   sink.buffer.size());
        };
        // A read with no index keeps the members alone. An export with that
        // index adds the evidence and names its schema by the hash alone.
        const dstd::Path read_first = env.dir() / "first" / "threads.pfw.gz";
        REQUIRE(dstd::fs::create_directories(env.dir() / "first").has_value());
        REQUIRE(
            dstd::fs::write_file(read_first, dstd::fs::read_file(gz).value())
                .has_value());
        auto bare = dstd::make_shared<views::detail::ViewPlan>(
            *views::detail::scan::from_file(read_first,
                                            determine_index_path(read_first)));
        for (auto& file : bare->files) {
            file.index_path = dstd::Path();
            file.uncompressed_size = 1024 * 1024;
            file.checkpoint_count = 1;
        }
        test_view_common::run(views::detail::scan::collect_frame(bare));
        StringSink every;
        dftu_utils_test::ok(
            View::from_file(read_first, determine_index_path(read_first))
                .phase(Phase::Any)
                .sink_json(every)
                .get());
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(read_first));
        CHECK_FALSE(dftu_utils_test::ok(
                        trace::index::schema(
                            snapshot, dftu_utils_test::require_indexed_file(
                                          snapshot, read_first)))
                        .has_value());

        for (const dstd::Path& path : {gz, read_first}) {
            for (const dstd::StringView filter :
                 {"", R"(name == "FH")", R"(args.name == "t37")"}) {
                INFO(path.str(), " ", filter);
                const auto read = scanned(path, "", filter);
                CHECK(read.first < total);
                CHECK(scanned(path, wider->id, filter) == read);
            }
        }

        // It reads the same times too, and nothing else of the evidence.
        for (const Phase phase : {Phase::Events, Phase::Any}) {
            CAPTURE(static_cast<int>(phase));
            const auto window = [&](dstd::StringView schema) {
                const auto counter = dstd::make_shared<ScanCounter>();
                View v = View::from_file(gz, determine_index_path(gz))
                             .phase(phase)
                             .time_range(1, 5)
                             .count_scans(counter);
                if (!schema.empty()) v = v.record_schema(dstd::String(schema));
                StringSink sink;
                dftu_utils_test::ok(v.sink_json(sink).get());
                return dstd::make_pair(counter->chunks_scanned.load(),
                                       sink.buffer.size());
            };
            const auto read = window("");
            CHECK(read.first < total);
            CHECK(window(wider->id) == read);
        }
    }
}
