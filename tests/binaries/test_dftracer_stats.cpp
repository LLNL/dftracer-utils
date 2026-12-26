// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <regex>
#include <sstream>
#include <string>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_stats_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_STATS_PATH",
                                                "dftracer_stats");
}

struct Fixture {
    dstd::Map<dstd::String, std::uint64_t> categories;
    dstd::Map<dstd::String, std::uint64_t> names;
    dstd::Map<dstd::String, std::uint64_t> pid_tids;
    std::uint64_t events = 0;
    std::uint64_t dur_count = 0;
    std::uint64_t dur_sum = 0;
    std::uint64_t min_ts = UINT64_MAX;
    std::uint64_t max_end = 0;
};

// Writes files of 60, 120 and 180 events. Counts per category (3:2:1), name
// (4:3:2:1) and the presence of "dur" (three of four events) are fixed, so the
// expected report values follow from the loop below.
Fixture write_fixture(dstd::String dir) {
    static const char* const CATS[] = {"POSIX", "STDIO", "app"};
    static const int CAT_AT[] = {0, 0, 0, 1, 1, 2};
    static const char* const NAMES[] = {"read", "write", "open", "close"};
    static const int NAME_AT[] = {0, 0, 0, 0, 1, 1, 1, 2, 2, 3};
    Fixture fx;
    for (int f = 0; f < 3; ++f) {
        const int count = 60 * (f + 1);
        dstd::String text = "[\n";
        for (int i = 0; i < count; ++i) {
            const char* cat = CATS[CAT_AT[i % 6]];
            const char* name = NAMES[NAME_AT[i % 10]];
            const int pid = 10 + (i % 2) + f * 5;
            const int tid = pid * 10 + (i % 3);
            const std::uint64_t ts = 1000000 + i * 100 + f * 50000;
            const bool has_dur = (i % 4) != 0;
            const std::uint64_t dur = has_dur ? 7 + (i % 5) * 3 : 0;
            text += R"({"id":)" + dstd::to_string(i) + R"(,"pid":)" +
                    dstd::to_string(pid) + R"(,"tid":)" + dstd::to_string(tid) +
                    R"(,"name":")" + name + R"(","cat":")" + cat +
                    R"(","ph":1,"ts":)" + dstd::to_string(ts);
            if (has_dur) text += R"(,"dur":)" + dstd::to_string(dur);
            text += "}\n";

            dstd::String lower = cat;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           dstd::to_ascii_lower);
            ++fx.categories[lower];
            ++fx.names[name];
            ++fx.pid_tids[dstd::to_string(pid) + ":" + dstd::to_string(tid)];
            ++fx.events;
            if (has_dur) {
                ++fx.dur_count;
                fx.dur_sum += dur;
            }
            fx.min_ts = std::min(fx.min_ts, ts);
            fx.max_end = std::max(fx.max_end, ts + dur);
        }
        text += "]\n";
        const dstd::Path path =
            dstd::PathView(dir) /
            (dstd::String("fixture_") + dstd::to_string(f) + ".pfw.gz");
        gzFile out = gzopen(path.c_str(), "wb");
        gzwrite(out, text.data(), static_cast<unsigned>(text.size()));
        gzclose(out);
    }
    return fx;
}

// The "    key   count" lines of a text report.
dstd::Map<dstd::String, std::uint64_t> parse_counts(dstd::StringView output) {
    dstd::Map<dstd::String, std::uint64_t> counts;
    dftu_utils_test::LineStream in(output);
    dstd::String line;
    const std::regex row(R"(^    (\S+)\s+(\d+)$)");
    std::match_results<dstd::String::const_iterator> m;
    while (in.next(line))
        if (std::regex_match(line, m, row))
            counts[dstd::String(m[1].first, m[1].second)] =
                dftu_utils_test::to_number<unsigned long long>(
                    dstd::String(m[2].first, m[2].second));
    return counts;
}

dstd::Map<dstd::String, std::uintmax_t> snapshot(dstd::String dir) {
    dstd::Map<dstd::String, std::uintmax_t> files;
    for (const auto& e : dftu_utils_test::walk_dir(dir))
        if ((e.kind == dstd::fs::FileKind::File))
            files[dstd::String(e.path.str())] = e.size;
    return files;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerStats") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_stats_binary(), "dftracer_stats", "DFTRACER_UTILS_STATS_PATH");
    }

    TEST_CASE("stats explains why it found no inputs") {
        dftu_utils_test::TestEnvironment env(1);
        REQUIRE(env.is_valid());
        const auto refuses = [](dstd::Vector<dstd::String> args,
                                dstd::StringView why) {
            for (int run = 0; run < 2; ++run) {
                const auto result =
                    dftu_utils_test::run_tool_result(find_stats_binary(), args);
                CHECK(result.exit_code == 1);
                CHECK_MESSAGE(dftu_utils_test::has(result.text, why),
                              result.text);
                args.emplace_back("--no-auto-index");
            }
        };
        refuses({}, "No files or directory specified. Use --help for usage.");
        refuses({dftu_utils_test::cli_arg(env.dir())},
                dstd::fmt<"No trace files found in: {}">(env.dir()));
    }

    TEST_CASE("basic stats from directory") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::OneTrace one(100);

        // dftracer_stats auto-builds the .bidx when missing.
        int rc = 0;
        auto output = dftu_utils_test::run_tool_capture(
            binary, {dstd::String(one.env.dir().str())}, &rc);
        CHECK(rc == 0);
        // Text summary always prints "Events Scanned:".
        CHECK(output.find("Events Scanned") != dstd::String::npos);
    }

    TEST_CASE("stats counts every selected trace across folders") {
        dftu_utils_test::check_report_roots(
            find_stats_binary(),
            {"Consolidated (2 files, 2 successful, 0 failed)",
             "Events Scanned: 30\n"});
    }

    TEST_CASE("stats reports a trace beside one with no index folder") {
        dftu_utils_test::check_unwritable_root(
            find_stats_binary(),
            {"Consolidated (2 files, 1 successful, 1 failed)",
             "Events Scanned: 30\n"});
    }

    TEST_CASE("json output") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::OneTrace one(50);

        int rc = 0;
        auto output = dftu_utils_test::run_tool_capture(
            binary, {dstd::String(one.env.dir().str()), "--json"}, &rc);
        CHECK(rc == 0);
        // JSON output is a JSON array; each element is an object.
        CHECK(output.find('{') != dstd::String::npos);
        // The JSON object always contains "total_events".
        CHECK(output.find("total_events") != dstd::String::npos);
    }

    TEST_CASE("stats with one good file and one unreadable file") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::OneTrace one(30);
        const dstd::Path bad = one.env.dir() / "trace_1.pfw.gz";
        {
            std::FILE* out = std::fopen(bad.c_str(), "wb");
            REQUIRE(out != nullptr);
            std::fputs("this is not a gzip stream", out);
            std::fclose(out);
        }

        SUBCASE("summary counts the failure and reports the good file") {
            const auto result = dftu_utils_test::run_tool_result(
                binary, {one.trace, dftu_utils_test::cli_arg(bad)});
            CAPTURE(result.text);
            CHECK(result.exit_code == 1);
            dftu_utils_test::check_all(
                result.text, {"Consolidated (2 files, 1 successful, 1 failed)",
                              "Events Scanned: 30\n"});
        }
        SUBCASE("a file given twice counts twice") {
            const auto name = dftu_utils_test::cli_arg(bad);
            const auto result = dftu_utils_test::run_tool_result(
                binary, {name, one.trace, name});
            CHECK_MESSAGE(dftu_utils_test::has(
                              result.text,
                              "Consolidated (3 files, 1 successful, 2 failed)"),
                          result.text);
        }
        SUBCASE("json keeps one row for each input, in their order") {
            const auto name = dftu_utils_test::cli_arg(bad);
            const auto result = dftu_utils_test::run_tool_result(
                binary, {name, one.trace, name, "--json"},
                dftu_utils_test::Capture::Stdout);
            CHECK(result.exit_code == 1);
            CAPTURE(result.text);
            const dstd::StringView text(result.text);
            const dstd::StringView failed = "\"success\":false";
            const auto first = text.find(failed);
            const auto good = text.find("\"total_events\":30");
            const auto last = text.rfind(failed);
            REQUIRE(good != dstd::StringView::npos);
            CHECK(first < good);
            REQUIRE(last != dstd::StringView::npos);
            CHECK(good < last);
        }
        SUBCASE("detailed report on an unreadable input exits 1") {
            const auto result = dftu_utils_test::run_tool_result(
                binary,
                {dstd::String(one.env.dir().str()), "--report", "detailed"});
            CHECK(result.exit_code == 1);
            dftu_utils_test::check_all(result.text,
                                       {"Error: ", "Events Scanned: 30\n"});
        }
    }

    TEST_CASE("multiple files") {
        dftu_utils_test::run_over_traces("DFTRACER_UTILS_STATS_PATH",
                                         "dftracer_stats", 3, 30);
    }

    TEST_CASE("rebuilds stale index on changed source") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::check_stale_index_rebuild(binary, "total_events",
                                                   {"--json"});
    }

    TEST_CASE("unfiltered reports answer from the per-file index rows") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const Fixture fx = write_fixture(dstd::String(env.dir().str()));

        int rc = 0;
        dftu_utils_test::run_tool_capture(binary,
                                          {dstd::String(env.dir().str())}, &rc);
        REQUIRE(rc == 0);
        const auto before = snapshot(dstd::String(env.dir().str()));

        auto report = [&](dstd::StringView name,
                          dstd::Vector<dstd::String> extra = {}) {
            dstd::Vector<dstd::String> args{dstd::String(env.dir().str()),
                                            "--report", dstd::String(name)};
            args.insert(args.end(), extra.begin(), extra.end());
            auto out = dftu_utils_test::run_tool_capture(binary, args, &rc);
            CHECK(rc == 0);
            return out;
        };

        CHECK(parse_counts(report("categories")) == fx.categories);
        CHECK(parse_counts(report("names")) == fx.names);
        CHECK(parse_counts(report("pid_tids")) == fx.pid_tids);

        const auto top_names =
            parse_counts(report("top-names", {"--top-n", "2"}));
        CHECK(top_names == dstd::Map<dstd::String, std::uint64_t>{
                               {"read", fx.names.at("read")},
                               {"write", fx.names.at("write")}});
        const auto top_cats =
            parse_counts(report("top-categories", {"--top-n", "2"}));
        CHECK(top_cats == dstd::Map<dstd::String, std::uint64_t>{
                              {"posix", fx.categories.at("posix")},
                              {"stdio", fx.categories.at("stdio")}});

        const auto summary = report("summary", {"--top-n-pid-tid", "0"});
        CHECK(summary.find("Events Scanned: " + dstd::to_string(fx.events)) !=
              dstd::String::npos);
        const dstd::String span = dstd::fmt<"Time Span: {:.6f} seconds">(
            static_cast<double>(fx.max_end - fx.min_ts) / 1e6);
        CHECK(summary.find(span) != dstd::String::npos);
        auto summary_counts = parse_counts(summary);
        for (const auto& [k, v] : fx.categories) CHECK(summary_counts[k] == v);
        for (const auto& [k, v] : fx.pid_tids) CHECK(summary_counts[k] == v);

        const auto duration = report("duration");
        const dstd::String dur_line = dstd::fmt<"Count: {}   Mean: {:.1f} us">(
            fx.dur_count, static_cast<double>(fx.dur_sum) /
                              static_cast<double>(fx.dur_count));
        CHECK(duration.find(dur_line) != dstd::String::npos);

        // A warm unfiltered run neither folds nor writes: the index and the
        // rollup cache beside it keep the same files and sizes.
        CHECK(snapshot(dstd::String(env.dir().str())) == before);
        for (const auto& [path, size] : before)
            CHECK(path.find("-cache") == dstd::String::npos);
    }

    TEST_CASE("per-file json counts match the fixture") {
        auto binary = find_stats_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_stats");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        write_fixture(dstd::String(env.dir().str()));

        int rc = 0;
        auto out = dftu_utils_test::run_tool_capture(
            binary,
            {dstd::String(env.dir().str()), "--json", "--report", "categories"},
            &rc);
        CHECK(rc == 0);
        for (const char* total :
             {"\"total_events\":60,", "\"total_events\":120,",
              "\"total_events\":180,"})
            CHECK(out.find(total) != dstd::String::npos);
        CHECK(out.find("\"name\":\"posix\",\"count\":30") !=
              dstd::String::npos);
    }
}
