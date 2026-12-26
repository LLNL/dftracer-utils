// SPDX-License-Identifier: MIT
// The view's aggregate, events and profiles reads answer from the chunk
// partials of the index: the traces are deleted once the indexes are built, and
// every result still equals the raw scan taken before.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/domains/analysis/statistics/stats_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/indexed_files_helpers.h>
#include <trace/views/test_view_common.h>

#include <cmath>
#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using dftracer::utils::domains::analysis::statistics::StatsView;

using namespace dftracer::utils::trace;

namespace {

using test_view_common::full_scan_frame;

constexpr int FILES = 3;
constexpr int READS = 40;
constexpr int WRITES = 20;
constexpr int COUNTERS = 6;
constexpr int MIXED = 4;
constexpr std::size_t MEMBER_BYTES = 2048;
constexpr std::uint64_t BASE_TS = 1'000'000'000;
constexpr std::uint64_t WINDOW_US = 1'000'000;
constexpr double QUANTILE_TOLERANCE = 0.03;
// Files 0 and 1 ran on one host and file 2 on another. Each file is one
// process.
const char* const HOSTS[FILES] = {"hosta", "hosta", "hostb"};

std::uint64_t read_dur(int file, int j) { return 10 + (j * 7 + file * 3) % 40; }
std::uint64_t write_dur(int j) { return 20 + j % 9; }

// Three files, one process and one host each, whose events all start inside one
// second. They share one index built with percentiles and with a column budget
// that keeps every arg column.
struct Fixture : indexed_files_helpers::IndexedFiles {
    TestEnvironment env{200};
    trace::index::schemas::dft::agg::AggregationConfig aggregation;

    // `extras` keeps the string args epoch and step as extra group keys and
    // writes them on the events and counters. `mixed` adds counters named
    // like an event, so one name is both.
    explicit Fixture(bool extras = false, bool mixed = false) {
        REQUIRE(env.is_valid());
        for (int i = 0; i < FILES; ++i) {
            const dstd::String pid = dstd::to_string(100 + i);
            const dstd::String host =
                dstd::String(R"("hhash":")") + HOSTS[i] + R"(")";
            auto write = [&](dftu_utils_test::FileOut& o) {
                auto extra_args = [&](int epoch, int step) {
                    return extras
                               ? dstd::String(R"(,"epoch":")") +
                                     dstd::to_string(epoch) + R"(","step":")" +
                                     dstd::to_string(step) + R"(")"
                               : dstd::String();
                };
                for (int j = 0; j < READS; ++j)
                    o << R"({"ph":1,"name":"read","cat":"POSIX","pid":)" << pid
                      << R"(,"tid":1,"ts":)" << (BASE_TS + j * 100)
                      << R"(,"dur":)" << read_dur(i, j) << R"(,"args":{)"
                      << host << R"(,"ret":)" << 512 * (1 + j % 4)
                      << extra_args(j % 2, j % 3) << "}}\n";
                for (int j = 0; j < WRITES; ++j)
                    o << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":)"
                      << pid << R"(,"tid":1,"ts":)"
                      << (BASE_TS + 10000 + j * 100) << R"(,"dur":)"
                      << write_dur(j) << R"(,"args":{)" << host
                      << extra_args(j % 2, j % 3) << "}}\n";
                for (int e = 0; e < COUNTERS; ++e)
                    o << R"({"ph":2,"name":"train","cat":"app","pid":)" << pid
                      << R"(,"tid":1,"ts":)" << (BASE_TS + 20000 + e * 100)
                      << R"(,"args":{)" << host << R"(,"dur":5)"
                      << extra_args(e / 3, e % 3) << "}}\n";
                if (mixed)
                    for (int e = 0; e < MIXED; ++e)
                        o << R"({"ph":2,"name":"read","cat":"POSIX","pid":)"
                          << pid << R"(,"tid":1,"ts":)"
                          << (BASE_TS + 30000 + e * 100) << R"(,"args":{)"
                          << host << R"(,"dur":7}})" << "\n";
            };
            gz.push_back(indexed_files_helpers::write_gz_file(
                env, i, MEMBER_BYTES, write));
        }
        aggregation.compute_percentiles = true;
        if (extras) aggregation.extra_group_keys = {"epoch", "step"};
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        o.checkpoint_size = MEMBER_BYTES;
        o.aggregation = aggregation;
        index_path = indexed_files_helpers::index_files(gz, o);
    }
};

dstd::Vector<AggSpec> specs() {
    return {{AggOp::Count, "", "n"},     {AggOp::Sum, "dur", "total"},
            {AggOp::Mean, "dur", "avg"}, {AggOp::Min, "dur", "lo"},
            {AggOp::Max, "dur", "hi"},   {AggOp::Pct, "dur", "p50", "", 0.5}};
}

using Rows = dstd::Map<dstd::String, dstd::Map<dstd::String, double>>;

Rows rows_of(const dataframe::DataFrame& f, dstd::Vector<dstd::String> keys) {
    Rows out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        dstd::String k;
        for (const auto& c : keys) k += bstr(f, r, c) + '|';
        auto& cells = out[k];
        for (std::size_t c = 0; c < f.names.size(); ++c)
            if (f.columns[c].type() != dataframe::TypeId::String)
                cells[dstd::String(f.names[c])] = bnum(f, r, f.names[c]);
    }
    return out;
}

// `got` has the rows of `expected`: the counts, sums, means and extremes
// equal, the quantile within the accuracy of its sketch.
void same_rows(const dataframe::DataFrame& got,
               const dataframe::DataFrame& expected,
               dstd::Vector<dstd::String> keys) {
    const Rows g = rows_of(got, keys);
    const Rows e = rows_of(expected, keys);
    REQUIRE(e.size() > 0);
    REQUIRE(g.size() == e.size());
    for (const auto& [key, cells] : e) {
        const auto it = g.find(key);
        REQUIRE_MESSAGE(it != g.end(), key);
        for (const auto& [name, value] : cells) {
            const auto cell = it->second.find(name);
            REQUIRE_MESSAGE(cell != it->second.end(), key, " ", name);
            if (name == "p50")
                CHECK_MESSAGE(std::abs(cell->second - value) <=
                                  QUANTILE_TOLERANCE * std::abs(value),
                              key, " ", name, " ", cell->second, " vs ", value);
            else
                CHECK_MESSAGE(cell->second == doctest::Approx(value), key, " ",
                              name);
        }
    }
}

// An agg query over the fixture's files, one source per file.
trace::AggQuery query_over(const Fixture& fx) {
    trace::AggQuery q;
    for (int i = 0; i < FILES; ++i) {
        trace::AggQuerySource src;
        src.index_path = fx.index_path;
        src.params_hash = fx.aggregation.params_hash();
        src.files.push_back(fx.gz[i]);
        q.sources.push_back(std::move(src));
    }
    q.config.compute_percentiles = true;
    return q;
}

trace::AggQueryResult run_query(const trace::AggQuery& q) {
    auto r = dftracer::utils::default_runtime()
                 .submit(trace::run_agg_query(q))
                 .get();
    REQUIRE_MESSAGE(r.has_value(), (r ? dstd::String() : r.error().format()));
    return std::move(*r);
}

// The raw scan of the events of the traces (profiles left out), grouped.
dataframe::DataFrame scan_events(const Fixture& fx, dstd::Vector<GroupKey> keys,
                                 std::uint64_t window_us = 0) {
    auto p = views::detail::scan::from_files(fx.files());
    p = views::detail::scan::filter(
        p, Query::from_string(R"(cat in ["POSIX", "STDIO"])").value());
    p = views::detail::scan::group_by(p, std::move(keys));
    if (window_us != 0) p = views::detail::scan::time_bucket(p, window_us);
    return full_scan_frame(views::detail::scan::agg(p, specs()));
}

// Indexes a file of `gz` and answers one row a file from a reread.
AggQueryResult reread_by_file(dstd::Span<const std::uint8_t> gz) {
    TestEnvironment env(10);
    const auto path = env.dir() / "t.pfw.gz";
    REQUIRE(dstd::fs::write_file(
                path, dstd::StringView(reinterpret_cast<const char*>(gz.data()),
                                       gz.size()))
                .has_value());
    trace::index::IndexerOptions opts;
    opts.index_dir = env.dir() / "idx";
    const dstd::Vector<dstd::Path> files{path};
    AggQuery q;
    q.config = opts.aggregation;
    q.sources.push_back(
        {indexed_files_helpers::index_files(files, opts), files, {}, {}});
    q.by_file = true;
    auto result = run_query(q);
    CHECK(result.stats.chunks_reread > 0);
    return result;
}

}  // namespace

TEST_SUITE("ViewPartials") {
    TEST_CASE("a reread finds the event before empty gzip members") {
        dstd::Vector<std::uint8_t> bytes;
        append_gzip_member(bytes,
                           R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                           R"("tid":1,"ts":1000,"dur":7,"args":{}})");
        append_gzip_member(bytes, "");
        append_gzip_member(bytes, "");
        append_gzip_member(bytes, "\n");
        const auto result = reread_by_file(bytes);
        CHECK(result.stats.events_read == 1);
        REQUIRE(result.rows.size() == 1);
        CHECK(result.rows.begin()->second.duration.sum == 7);
    }

    TEST_CASE(
        "a reread keeps the whole lines of a member cut before indexing") {
        constexpr std::uint64_t EVENTS = 3000;
        const dstd::String event =
            dstd::String(R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                         R"("tid":1,"ts":1000,"dur":7)") +
            dstd::String(1000, ' ') + R"(,"args":{}})";
        dstd::String text;
        for (std::uint64_t i = 0; i < EVENTS; ++i) text += event + "\n";
        dstd::Vector<std::uint8_t> bytes;
        append_gzip_member(bytes, text + event);
        bytes.resize(bytes.size() - 8);
        const auto result = reread_by_file(bytes);
        CHECK(result.stats.events_read == EVENTS);
        REQUIRE(result.rows.size() == 1);
        CHECK(result.rows.begin()->second.duration.sum == 7 * EVENTS);
    }

    TEST_CASE("indexed rereads bound live bytes across large gzip members") {
        constexpr auto MIB = 1u << 20;
        constexpr auto BUDGET = 8 * MIB;
        constexpr int FILE_COUNT = 8;
        constexpr int EVENTS = 6144;
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        indexed_files_helpers::IndexedFiles fx;
        const dstd::String pad(2048, ' ');
        for (int i = 0; i < FILE_COUNT; ++i) {
            fx.gz.push_back(indexed_files_helpers::write_gz_file(
                env, i, 0, [&](FileOut& out) {
                    const int count = i == 0 ? 4 * EVENTS : EVENTS;
                    for (int j = 0; j < count; ++j) {
                        out << R"({"ph":1,"name":"read","cat":"POSIX","pid":)"
                            << i + 1 << R"(,"tid":1,"ts":)" << BASE_TS + j
                            << R"(,"dur":)" << j + 1 << pad
                            << R"(,"args":{"fhash":"0123456789abcdef"}})"
                            << "\n";
                    }
                }));
        }
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        opts.checkpoint_size = 64 * MIB;
        fx.index_path = indexed_files_helpers::index_files(fx.gz, opts);
        const dstd::Vector<GroupKey> keys{GroupKey::pid(), GroupKey::fhash()};
        const dstd::Vector<AggSpec> metrics{{AggOp::Count, "", "n"},
                                            {AggOp::Sum, "dur", "total"}};
        auto plan = views::detail::scan::from_files(fx.files());
        plan = views::detail::scan::group_by(plan, keys);
        const auto expected =
            full_scan_frame(views::detail::scan::agg(plan, metrics));
        REQUIRE(expected.num_rows() == FILE_COUNT);

        for (auto budget : {0u, BUDGET}) {
            auto view =
                fx.view().memory_budget(budget).group_by(keys).agg(metrics);
            IndexRecords result;
            const auto peak = peak_of([&] {
                result = ok(default_runtime()
                                .submit(view.collect_index_records())
                                .get());
            });
            MESSAGE("view budget ", budget, ", process budget ",
                    memory::config().budget, ", peak bytes ", peak);
            same_rows(result.regular, expected, {"pid", "fhash"});
            CHECK(peak > 0);
            CHECK(peak <= (budget || memory::config().budget <= BUDGET
                               ? BUDGET
                               : FILE_COUNT * BUDGET));
        }

        AggQuery q;
        q.config = opts.aggregation;
        q.sources.push_back({fx.index_path, fx.gz, {}, {}});
        q.by_pid = q.by_file = true;
        q.workers = 1;
        AggQueryResult serial;
        const auto peak = peak_of([&] { serial = run_query(q); });
        CHECK(peak <= BUDGET);
        CHECK(serial.stats.partials_reread > 0);
        CHECK(serial.stats.chunks_reread == FILE_COUNT);
        CHECK(serial.stats.events_read == (FILE_COUNT + 3) * EVENTS);
        CHECK(serial.stats.dropped_lines == 0);
        q.sources.front().files.resize(1);
        int polls = 0;
        q.cancelled = dstd::make_shared<dstd::Function<bool()>>(
            [&] { return ++polls >= 6; });
        const auto stopped = run_query(q);
        CHECK(stopped.stats.events_read > 0);
        CHECK(stopped.stats.events_read < 4 * EVENTS);
        REQUIRE(stopped.rows.size() == 1);
        CHECK(stopped.rows.begin()->second.count == stopped.stats.events_read);
    }

    TEST_CASE("indexed rereads keep an event longer than a decode part") {
        TestEnvironment env(10);
        const auto file =
            indexed_files_helpers::write_gz_file(env, 0, 0, [](FileOut& out) {
                for (int i = 1; i <= 3; ++i) {
                    out << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                        << R"("tid":1,"ts":)" << BASE_TS + i;
                    if (i == 2) out << dstd::String(3u << 20, ' ');
                    out << R"(,"dur":)" << i << R"(,"args":{}})" << "\n";
                }
            });
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        opts.checkpoint_size = 16u << 20;
        const dstd::Vector<dstd::Path> files{file};
        AggQuery q;
        q.config = opts.aggregation;
        q.sources.push_back(
            {indexed_files_helpers::index_files(files, opts), files, {}, {}});
        q.by_file = true;
        const auto result = run_query(q);
        CHECK(result.stats.events_read == 3);
        CHECK(result.stats.dropped_lines == 0);
        REQUIRE(result.rows.size() == 1);
        CHECK(result.rows.begin()->second.duration.sum == 6);
    }

    TEST_CASE("aggregates answer from the partials with the traces deleted") {
        Fixture fx;
        const dstd::Vector<dstd::Vector<GroupKey>> groupings{
            {GroupKey::name()},
            {GroupKey::hhash()},
            {GroupKey::pid(), GroupKey::name()},
            {GroupKey::cat(), GroupKey::hhash()}};
        const dstd::Vector<dstd::Vector<dstd::String>> columns{
            {"name"}, {"hhash"}, {"pid", "name"}, {"cat", "hhash"}};
        dstd::Vector<dataframe::DataFrame> expected;
        for (const auto& g : groupings) expected.push_back(scan_events(fx, g));

        fx.delete_traces();
        for (std::size_t i = 0; i < groupings.size(); ++i) {
            // A scan answers over the events only. The profile counters of
            // the traces are a kind of their own in the partials.
            const dataframe::DataFrame got = dftu_utils_test::ok(
                fx.view()
                    .filter(Query::from_string(R"(cat in ["POSIX", "STDIO"])")
                                .value())
                    .group_by(groupings[i])
                    .agg(specs())
                    .collect()
                    .get());
            same_rows(got, expected[i], columns[i]);
        }
    }

    TEST_CASE(
        "the stats rollup answers from the partials with the traces deleted") {
        // The aggregates dftracer_stats groups by category, pid and tid.
        const dstd::Vector<AggSpec> stats = StatsView::cat_specs();
        const dstd::Vector<GroupKey> keys{GroupKey::cat(), GroupKey::pid(),
                                          GroupKey::tid()};
        Fixture fx;
        auto p = views::detail::scan::from_files(fx.files());
        p = views::detail::scan::filter(
            p, Query::from_string(R"(cat in ["POSIX", "STDIO"])").value());
        p = views::detail::scan::group_by(p, keys);
        const dataframe::DataFrame expected =
            full_scan_frame(views::detail::scan::agg(p, stats));

        fx.delete_traces();
        const dataframe::DataFrame got = dftu_utils_test::ok(
            fx.view()
                .filter(
                    Query::from_string(R"(cat in ["POSIX", "STDIO"])").value())
                .group_by(keys)
                .agg(stats)
                .collect()
                .get());
        same_rows(got, expected, {"cat", "pid", "tid"});
    }

    TEST_CASE(
        "a rollup materializes from the partials with the traces deleted") {
        const dstd::Vector<AggSpec> stats = StatsView::cat_specs();
        const dstd::Vector<GroupKey> keys{GroupKey::cat(), GroupKey::pid(),
                                          GroupKey::tid()};
        // A rollup is stored beside one index, so the files share one.
        Fixture fx;
        const dstd::Vector<ViewFile> one{fx.files().front()};
        auto p = views::detail::scan::from_files(one);
        p = views::detail::scan::group_by(p, keys);
        const dataframe::DataFrame expected =
            full_scan_frame(views::detail::scan::agg(p, stats));

        fx.delete_traces();
        const View rollup = View::from_files(one).group_by(keys).agg(stats);
        Runtime rt;
        dftu_utils_test::ok(rt.block_on(coro::named(
            "materialize",
            coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
                dftu_utils_test::ok(co_await rollup.materialize());
            }))));
        const auto cached = dftu_utils_test::ok(rollup.reconstruct_if_cached());
        REQUIRE(cached.has_value());
        const Rows got = rows_of(*cached, {"cat", "pid", "tid"});
        const Rows want = rows_of(expected, {"cat", "pid", "tid"});
        REQUIRE(got.size() == want.size());
        for (const auto& [key, cells] : want) {
            const auto it = got.find(key);
            REQUIRE_MESSAGE(it != got.end(), key);
            auto values = cells;
            // A counter keeps its duration in args.dur, which the scan does
            // not read as the duration.
            if (key.rfind("app|", 0) == 0) {
                CHECK(values.at("n") == COUNTERS);
                values["dsum"] = 5.0 * COUNTERS;
                values["dmin"] = 5;
                values["dmax"] = 5;
                values["dmean"] = 5;
                values["dvar"] = 0;
            }
            for (const auto& [name, value] : values) {
                const auto cell = it->second.find(name);
                REQUIRE_MESSAGE(cell != it->second.end(), key, " ", name);
                CHECK_MESSAGE(cell->second == doctest::Approx(value), key, " ",
                              name, " ", cell->second, " vs ", value);
            }
        }
    }

    TEST_CASE("events with a time window and profiles answer without reads") {
        Fixture fx;
        auto records_view = [&] {
            return fx.view()
                .group_by({GroupKey::name(), GroupKey::pid()})
                .time_bucket(WINDOW_US)
                .agg({{AggOp::Count, "", "n"},
                      {AggOp::Sum, "dur", "total"},
                      {AggOp::Mean, "dur", "avg"}});
        };
        const dataframe::DataFrame expected_events =
            scan_events(fx, {GroupKey::name(), GroupKey::pid()}, WINDOW_US);

        fx.delete_traces();
        const IndexRecords records =
            dftu_utils_test::ok(records_view().collect_index_records().get());

        auto strip = [](const dataframe::DataFrame& f) {
            // the engine columns the index record frames share with the scan
            return rows_of(f, {"time_bucket", "name", "pid"});
        };
        const Rows events = strip(records.regular);
        const Rows want = strip(expected_events);
        REQUIRE(events.size() == want.size());
        REQUIRE(events.size() == 2 * FILES);  // read and fwrite of each file
        for (const auto& [key, cells] : want) {
            const auto it = events.find(key);
            REQUIRE_MESSAGE(it != events.end(), key);
            for (const char* c : {"n", "total", "avg"})
                CHECK_MESSAGE(it->second.at(c) == doctest::Approx(cells.at(c)),
                              key, " ", c);
        }
        for (const auto& [key, cells] : events)
            CHECK_MESSAGE(key.rfind(dstd::to_string(BASE_TS) + "|", 0) == 0,
                          key);

        // Each file ran COUNTERS "train" counters of 5 us.
        const Rows profiles = strip(records.aggregated);
        REQUIRE(profiles.size() == FILES);
        for (int i = 0; i < FILES; ++i) {
            const dstd::String key = dstd::to_string(BASE_TS) + "|train|" +
                                     dstd::to_string(100 + i) + "|";
            const auto it = profiles.find(key);
            REQUIRE_MESSAGE(it != profiles.end(), key);
            CHECK(it->second.at("n") == COUNTERS);
            CHECK(it->second.at("total") == 5.0 * COUNTERS);
            CHECK(it->second.at("avg") == 5.0);
        }
    }

    TEST_CASE(
        "an index-records query on some files of a shared index uses the "
        "tier") {
        // One index root serves every dir of the traces, and a query on one
        // dir reads only that dir's rows.
        Fixture fx;
        const dstd::Vector<dstd::Vector<int>> subsets{
            {0}, {1}, {2}, {0, 1}, {1, 2}, {0, 1, 2}};
        auto files_of = [&](dstd::Span<const int> subset) {
            dstd::Vector<ViewFile> out;
            for (const int i : subset) out.push_back({fx.gz[i], fx.index_path});
            return out;
        };
        dstd::Vector<dataframe::DataFrame> expected;
        for (const auto& subset : subsets) {
            auto p = views::detail::scan::from_files(files_of(subset));
            p = views::detail::scan::filter(
                p, Query::from_string(R"(cat in ["POSIX", "STDIO"])").value());
            p = views::detail::scan::group_by(
                p, {GroupKey::name(), GroupKey::pid()});
            expected.push_back(
                full_scan_frame(views::detail::scan::agg(p, specs())));
        }

        fx.delete_traces();
        for (std::size_t i = 0; i < subsets.size(); ++i) {
            const IndexRecords records = dftu_utils_test::ok(
                View::from_files(files_of(subsets[i]))
                    .group_by({GroupKey::name(), GroupKey::pid()})
                    .agg(specs())
                    .collect_index_records()
                    .get());
            same_rows(records.regular, expected[i], {"name", "pid"});
            // The "train" counters of the files asked for, and no others.
            const Rows profiles = rows_of(records.aggregated, {"name", "pid"});
            REQUIRE(profiles.size() == subsets[i].size());
            for (const int file : subsets[i])
                CHECK(profiles.count("train|" + dstd::to_string(100 + file) +
                                     "|") == 1);
        }
    }

    TEST_CASE(
        "an index-records query over files of two index roots uses the tier") {
        Fixture fx;
        // The first two files keep the root of the fixture, and the third has
        // a root of its own.
        trace::index::IndexerOptions own;
        own.index_dir = fx.env.dir() / "idx_own";
        own.checkpoint_size = MEMBER_BYTES;
        own.aggregation = fx.aggregation;
        const dstd::Vector<dstd::Path> third{fx.gz[2]};
        dftu_utils_test::ok(
            dftu_utils_test::ok(trace::index::Indexer::open(
                                    dftu_utils_test::dstd_paths(third), own))
                .build());
        const dstd::Path own_path =
            determine_index_path(fx.gz[2], own.index_dir);
        dstd::Vector<ViewFile> files;
        files.push_back({fx.gz[0], fx.index_path});
        files.push_back({fx.gz[1], fx.index_path});
        files.push_back({fx.gz[2], own_path});

        auto p = views::detail::scan::from_files(files);
        p = views::detail::scan::filter(
            p, Query::from_string(R"(cat in ["POSIX", "STDIO"])").value());
        p = views::detail::scan::group_by(p,
                                          {GroupKey::name(), GroupKey::pid()});
        const dataframe::DataFrame expected =
            full_scan_frame(views::detail::scan::agg(p, specs()));

        fx.delete_traces();
        const IndexRecords records = dftu_utils_test::ok(
            View::from_files(files)
                .group_by({GroupKey::name(), GroupKey::pid()})
                .agg(specs())
                .collect_index_records()
                .get());
        same_rows(records.regular, expected, {"name", "pid"});
        CHECK(rows_of(records.aggregated, {"name", "pid"}).size() == FILES);
    }

    TEST_CASE(
        "a grouped index-records query the tier cannot answer is an error") {
        Fixture fx;
        // The index of one file is built again with another interval, so the
        // aggregation data of the others no longer matches its config.
        trace::index::IndexerOptions again;
        again.index_dir = fx.env.dir() / "idx";
        again.checkpoint_size = MEMBER_BYTES;
        again.aggregation = fx.aggregation;
        again.aggregation.time_interval_us =
            fx.aggregation.time_interval_us / 2 + 1;
        const dstd::Vector<dstd::Path> one{fx.gz[1]};
        dftu_utils_test::ok(
            dftu_utils_test::ok(trace::index::Indexer::open(
                                    dftu_utils_test::dstd_paths(one), again))
                .build());
        auto grouped = fx.view()
                           .group_by({GroupKey::name(), GroupKey::pid()})
                           .agg(specs())
                           .collect_index_records()
                           .get();
        REQUIRE_FALSE(grouped.has_value());
        const dstd::String text = grouped.error().format();
        CHECK_MESSAGE(text.find("stale") != dstd::String::npos, text);

        // A query for rows has no groups to lose, so it still scans.
        auto rows = fx.view().collect_index_records().get();
        CHECK(rows.has_value());
    }

    TEST_CASE("a trace that changed after indexing is read as it is now") {
        // A view makes the index fresh when it is made, so the old counts of
        // a changed trace are never served.
        Fixture fx;
        const dstd::Path plain = fx.env.dir() / "changed.pfw";
        {
            dftu_utils_test::FileOut o(plain);
            for (int j = 0; j < 7; ++j)
                o << R"({"ph":1,"name":"read","cat":"POSIX","pid":101,)"
                  << R"("tid":1,"ts":)" << (BASE_TS + j) << R"(,"dur":9,)"
                  << R"("args":{"hhash":"hosta"}})" << "\n";
        }
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            plain, fx.gz[1], MEMBER_BYTES));
        const dstd::Vector<GroupKey> keys{GroupKey::name(), GroupKey::pid()};

        const dataframe::DataFrame expected = scan_events(fx, keys);
        const dataframe::DataFrame got = dftu_utils_test::ok(
            fx.view()
                .filter(
                    Query::from_string(R"(cat in ["POSIX", "STDIO"])").value())
                .group_by(keys)
                .agg(specs())
                .collect()
                .get());
        same_rows(got, expected, {"name", "pid"});

        // The index-records read either answers from the rebuilt tier or says
        // it cannot, here because the rebuild used another aggregation config
        // than the root; it never answers with the old counts.
        auto grouped =
            fx.view()
                .filter(
                    Query::from_string(R"(cat in ["POSIX", "STDIO"])").value())
                .group_by(keys)
                .agg(specs())
                .collect_index_records()
                .get();
        if (grouped.has_value()) {
            same_rows(grouped->regular, expected, {"name", "pid"});
        } else {
            CHECK(grouped.error().is(dstd::Condition::Unsupported));
        }
        // A read of rows has no groups to get wrong.
        CHECK(fx.view().collect_index_records().get().has_value());
    }

    TEST_CASE("a query groups by host and keeps the hosts it is asked for") {
        Fixture fx;
        fx.delete_traces();
        auto ask = [&](bool by_host, dstd::Vector<const char*> hosts) {
            trace::AggQuery q = query_over(fx);
            q.by_host = by_host;
            q.names.emplace_back("read");
            for (const char* h : hosts) q.hosts.emplace_back(h);
            return run_query(q);
        };

        const auto by_host = ask(true, {});
        CHECK(by_host.stats.chunks_reread == 0);
        dstd::Map<dstd::String, std::uint64_t> counts;
        for (const auto& [k, p] : by_host.rows)
            counts[dstd::String(by_host.text(k.host))] += p.count;
        CHECK(counts == dstd::Map<dstd::String, std::uint64_t>{
                            {"hosta", 2 * READS}, {"hostb", READS}});

        const auto only_b = ask(true, {"hostb"});
        CHECK(only_b.stats.chunks_reread == 0);
        std::uint64_t total = 0;
        for (const auto& [k, p] : only_b.rows) {
            CHECK(only_b.text(k.host) == "hostb");
            total += p.count;
        }
        CHECK(total == READS);

        // Without the host in the key the hosts merge.
        const auto merged = ask(false, {});
        REQUIRE(merged.rows.size() == 1);
        CHECK(merged.rows.begin()->second.count == FILES * READS);
        CHECK(merged.rows.begin()->first.host == dstd::StringIntern::NO_ID);
    }

    TEST_CASE("a query that may not read chunks counts what it left out") {
        Fixture fx;
        trace::AggQuery q = query_over(fx);
        q.reread = false;
        q.by_file = true;  // the partials hold no file
        const auto r = run_query(q);
        CHECK(r.stats.chunks_reread == 0);
        CHECK(r.stats.unanswered > 0);
        CHECK(r.rows.empty());
    }

    TEST_CASE("profiles and aggregates group by extra keys without reads") {
        Fixture fx(/*extras=*/true);
        auto profiles_by = [&](dstd::StringView arg) {
            return fx.view()
                .group_by(
                    {GroupKey::name(), GroupKey::of_arg(dstd::String(arg))})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}})
                .collect_index_records()
                .get();
        };
        auto events_by = [&](dstd::StringView arg) {
            return dftu_utils_test::ok(
                fx.view()
                    .filter(Query::from_string(R"(cat in ["POSIX", "STDIO"])")
                                .value())
                    .group_by(
                        {GroupKey::name(), GroupKey::of_arg(dstd::String(arg))})
                    .agg(specs())
                    .collect()
                    .get());
        };
        const IndexRecords before_epoch =
            dftu_utils_test::ok(profiles_by("epoch"));
        const IndexRecords before_step =
            dftu_utils_test::ok(profiles_by("step"));
        dstd::Vector<dataframe::DataFrame> expected;
        for (const char* arg : {"epoch", "step"}) {
            auto p = views::detail::scan::from_files(fx.files());
            p = views::detail::scan::filter(
                p, Query::from_string(R"(cat in ["POSIX", "STDIO"])").value());
            p = views::detail::scan::group_by(
                p, {GroupKey::name(), GroupKey::of_arg(dstd::String(arg))});
            expected.push_back(
                full_scan_frame(views::detail::scan::agg(p, specs())));
        }

        fx.delete_traces();

        // Three counters of each epoch, two of each step, in each file.
        const Rows by_epoch =
            rows_of(dftu_utils_test::ok(profiles_by("epoch")).aggregated,
                    {"name", "epoch"});
        REQUIRE(by_epoch.size() == 2);
        CHECK(by_epoch.at("train|0|").at("n") == 3 * FILES);
        CHECK(by_epoch.at("train|1|").at("n") == 3 * FILES);
        CHECK(by_epoch.at("train|0|").at("total") == 15.0 * FILES);
        const Rows by_step =
            rows_of(dftu_utils_test::ok(profiles_by("step")).aggregated,
                    {"name", "step"});
        REQUIRE(by_step.size() == 3);
        for (const char* s : {"train|0|", "train|1|", "train|2|"})
            CHECK(by_step.at(s).at("n") == 2 * FILES);
        CHECK(by_epoch == rows_of(before_epoch.aggregated, {"name", "epoch"}));
        CHECK(by_step == rows_of(before_step.aggregated, {"name", "step"}));

        same_rows(events_by("epoch"), expected[0], {"name", "epoch"});
        same_rows(events_by("step"), expected[1], {"name", "step"});
    }

    TEST_CASE("an index read can split producer totals from complete calls") {
        TestEnvironment env{10};
        indexed_files_helpers::IndexedFiles files;
        files.gz.push_back(indexed_files_helpers::write_gz_file(
            env, 0, 0, [](dftu_utils_test::FileOut& out) {
                out << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"dur":150}
{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"args":{"dft_cnt":4,"dur_sum":40,"dur_min":5,"dur_max":20}}
{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"args":{"dft_cnt":2,"dur_sum":23,"dur_min":3,"dur_max":20}}
{"ph":3,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"args":{"dur_sum":17}}
{"ph":2,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"args":{"dftu_cnt":9,"dur_sum":90}}
)";
            }));
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        files.index_path = indexed_files_helpers::index_files(files.gz, opts);
        files.delete_traces();
        const auto view =
            files.view()
                .group_by({GroupKey::name()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "us"}});
        const auto merged = run(view.collect_index_records());
        CHECK(rows_of(merged.regular, {"name"}).at("read|").at("n") == 7);
        CHECK(rows_of(merged.regular, {"name"}).at("read|").at("us") == 213);

        const auto split =
            run(view.index_records(0, 4096, {}, ProducerAggregates::Split)
                    .collect());
        CHECK(split.has_producer_aggregates);
        CHECK(rows_of(split.regular, {"name"}) ==
              Rows{{"read|", {{"n", 1}, {"us", 150}}}});
        REQUIRE(split.producer_aggregates.has_value());
        CHECK(rows_of(*split.producer_aggregates, {"name"}) ==
              Rows{{"read|", {{"n", 6}, {"us", 63}}},
                   {"write|", {{"n", 1}, {"us", 17}}}});
        CHECK(rows_of(split.aggregated, {"name"}) ==
              Rows{{"read|", {{"n", 9}, {"us", 90}}}});
    }

    TEST_CASE(
        "even an empty shard keeps the scan type of a mixed integer sum") {
        TestEnvironment env;
        const auto gz = indexed_files_helpers::write_gz_file(
            env, 0, MEMBER_BYTES, [](dftu_utils_test::FileOut& out) {
                out << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":1,"args":{"offset":5}}
{"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":1001,"dur":1,"args":{"offset":9223372036854775809}}
)";
            });
        const auto query = [&](dstd::Path root) {
            return View::from_file(gz, std::move(root))
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Sum, "offset", "total"}});
        };
        const auto scan = run(query({}).collect());
        REQUIRE(scan.num_rows() == 1);
        const auto& total = scan.column("total");
        REQUIRE(total.type() == dataframe::TypeId::Float64);
        REQUIRE_FALSE(total.is_null(0));
        CHECK(total.data<double>()[0] == 0x1p63);
        trace::index::IndexerOptions options;
        options.index_dir = env.dir() / "idx";
        const dstd::Path files[] = {gz};
        const auto indexed =
            query(indexed_files_helpers::index_files(files, options));
        const auto check = [&](int begin, int end) {
            const auto records = run(indexed.collect_index_records(begin, end));
            const auto& sums = records.regular.column("total");
            REQUIRE(sums.type() == total.type());
            if (records.regular.num_rows()) {
                CHECK_FALSE(sums.is_null(0));
                CHECK(sums.data<double>()[0] == total.data<double>()[0]);
            }
            return records.regular.num_rows();
        };
        CHECK(check(0, 4096) == 1);
        CHECK(check(0, 2048) + check(2048, 4096) == 1);
    }

    TEST_CASE("each index shard keeps the whole column's integer sums") {
        TestEnvironment env;
        constexpr std::uint64_t HALF = std::uint64_t{1} << 62;
        const auto gz = indexed_files_helpers::write_gz_file(
            env, 0, MEMBER_BYTES, [&](dftu_utils_test::FileOut& out) {
                for (int i = 0; i < 16; ++i)
                    for (int j = 0; j < (i ? 2 : 1); ++j)
                        out << R"({"ph":3,"name":"read)" << i
                            << R"(","cat":"POSIX","pid":1,"tid":1,"ts":1000,)"
                            << R"("args":{"dft_cnt":2,"offset_sum":)"
                            << (i ? HALF : 2 * HALF + 1) << "}}\n";
            });
        trace::index::IndexerOptions options;
        options.index_dir = env.dir() / "idx";
        const dstd::Path files[] = {gz};
        const auto root = indexed_files_helpers::index_files(files, options);
        const auto query = View::from_files({{gz, root}})
                               .group_by({GroupKey::name()})
                               .agg({{AggOp::Sum, "offset", "total"}});
        const auto check = [&](int begin, int end) {
            const auto records = dftu_utils_test::ok(
                query.collect_index_records(begin, end).get());
            const auto& frame = records.regular;
            REQUIRE(frame.num_rows() > 0);
            const auto& sums = frame.column("total");
            CHECK(sums.type() == dataframe::TypeId::Uint64);
            for (std::int64_t i = 0; i < frame.num_rows(); ++i) {
                CHECK_FALSE(sums.is_null(i));
                if (sums.type() == dataframe::TypeId::Uint64)
                    CHECK(sums.data<std::uint64_t>()[i] ==
                          2 * HALF + (bstr(frame, i, "name") == "read0"));
            }
            return frame.num_rows();
        };
        REQUIRE(check(0, 4096) == 16);
        CHECK(check(0, 2048) + check(2048, 4096) == 16);
    }

    TEST_CASE("partials of a float column merge exact integer sums") {
        TestEnvironment env;
        const char* const reads[][2] = {{"9007199254740993", "2"}, {"-2", "0"}};
        dstd::Vector<dstd::String> partials;
        dstd::Optional<View> last;
        for (int file = 0; file < 2; ++file) {
            const auto gz = indexed_files_helpers::write_gz_file(
                env, file, MEMBER_BYTES, [&](dftu_utils_test::FileOut& out) {
                    const auto add = [&](dstd::StringView name,
                                         dstd::StringView total) {
                        out << R"({"ph":3,"cat":"POSIX","pid":1,"tid":1,"ts":1000,"name":")"
                            << name << R"(","args":{"dft_cnt":2,"offset_sum":)"
                            << total << "}}\n";
                    };
                    for (const char* total : reads[file]) add("read", total);
                    add("write", "-5");
                    add("write", "9223372036854775809");
                });
            trace::index::IndexerOptions options;
            options.index_dir = env.dir() / dstd::fmt<"idx{}">(file);
            const dstd::Path files[] = {gz};
            last =
                View::from_files(
                    {{gz, indexed_files_helpers::index_files(files, options)}})
                    .group_by({GroupKey::name()})
                    .agg({{AggOp::Sum, "offset", "total"}});
            partials.push_back(
                dftu_utils_test::ok(last->aggregate_partial().collect().get()));
        }
        const dstd::StringView views[] = {partials[0], partials[1]};
        const auto merged = dftu_utils_test::ok(last->merge_partials(views));
        const auto& sums = merged.column("total");
        REQUIRE(sums.type() == dataframe::TypeId::Float64);
        REQUIRE(merged.num_rows() == 2);
        const std::int64_t row = bstr(merged, 0, "name") == "read" ? 0 : 1;
        CHECK(sums.data<double>()[row] == 9007199254740992.0);
    }

    TEST_CASE("a shard of a float column keeps each exact integer sum") {
        TestEnvironment env;
        const auto gz = indexed_files_helpers::write_gz_file(
            env, 0, MEMBER_BYTES, [](dftu_utils_test::FileOut& out) {
                for (
                    const char* event :
                    {R"("read","args":{"dft_cnt":2,"offset_sum":9007199254740993})",
                     R"("read","args":{"dft_cnt":2,"offset_sum":1})",
                     R"("write","args":{"dft_cnt":2,"offset_sum":-5})",
                     R"("write","args":{"dft_cnt":2,"offset_sum":9223372036854775809})"})
                    out << R"({"ph":3,"cat":"POSIX","pid":1,"tid":1,"ts":1000,"name":)"
                        << event << "}\n";
            });
        trace::index::IndexerOptions options;
        options.index_dir = env.dir() / "idx";
        const dstd::Path files[] = {gz};
        const auto root = indexed_files_helpers::index_files(files, options);
        const auto query = View::from_files({{gz, root}})
                               .group_by({GroupKey::name()})
                               .agg({{AggOp::Sum, "offset", "total"}});
        int seen = 0;
        for (const auto& [begin, end] :
             {dstd::Pair{0, 4096}, dstd::Pair{0, 2048},
              dstd::Pair{2048, 4096}}) {
            const auto records = dftu_utils_test::ok(
                query.collect_index_records(begin, end).get());
            const auto& sums = records.regular.column("total");
            REQUIRE(sums.type() == dataframe::TypeId::Float64);
            for (std::int64_t i = 0; i < records.regular.num_rows(); ++i) {
                if (bstr(records.regular, i, "name") != "read") continue;
                ++seen;
                CHECK(sums.data<double>()[i] == 9007199254740994.0);
            }
        }
        CHECK(seen == 2);
    }

    TEST_CASE("a name used as an event and as a counter splits by kind") {
        Fixture fx(/*extras=*/false, /*mixed=*/true);
        fx.delete_traces();

        trace::AggQuery q = query_over(fx);
        q.by_kind = true;
        q.names.emplace_back("read");
        const auto r = run_query(q);
        CHECK(r.stats.chunks_reread == 0);
        dstd::Map<int, std::uint64_t> counts;
        for (const auto& [k, p] : r.rows)
            counts[static_cast<int>(k.kind)] += p.count;
        CHECK(counts ==
              dstd::Map<int, std::uint64_t>{
                  {static_cast<int>(trace::AggKind::Event), FILES * READS},
                  {static_cast<int>(trace::AggKind::Profile), FILES * MIXED}});

        const IndexRecords records =
            dftu_utils_test::ok(fx.view()
                                    .group_by({GroupKey::name()})
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect_index_records()
                                    .get());
        CHECK(rows_of(records.regular, {"name"}).at("read|").at("n") ==
              FILES * READS);
        CHECK(rows_of(records.aggregated, {"name"}).at("read|").at("n") ==
              FILES * MIXED);
    }
}
