// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/analysis/statistics/detail_stats_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <domains/analysis/statistics/mixed_trace_fixture.h>
#include <refused_lines.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <fstream>

using namespace dftracer::utils;

using namespace dftracer::utils::trace::internal;
using namespace dftu_utils_test;

using namespace test_view_common;
using namespace dftracer::utils::trace;

static domains::analysis::statistics::DetailedStatistics run_detail(
    const domains::analysis::statistics::DetailStatsView& sv,
    const domains::analysis::statistics::DetailNeeds& needs) {
    domains::analysis::statistics::DetailedStatistics result;
    dftu_utils_test::block_on_scope(
        "detail",
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            auto collected = co_await sv.collect(needs);
            REQUIRE(collected.has_value());
            result = std::move(*collected);
        });
    return result;
}

static domains::analysis::statistics::DetailedStatistics detail_of(
    dstd::PathView gz, dstd::PathView idx,
    const domains::analysis::statistics::DetailNeeds& needs) {
    return run_detail(domains::analysis::statistics::DetailStatsView::from_file(
                          dstd::Path(gz), dstd::Path(idx)),
                      needs);
}

// The DETAILED report folds each scanned event into a DetailedStatistics over a
// View's parallel scan. This checks the fold produces the same per-group and
// global duration accounting the bespoke chunk scanner did.
TEST_SUITE("detail stats via View") {
    TEST_CASE("global duration over all events") {
        dftu_utils_test::MixedTraceFixture f;

        domains::analysis::statistics::DetailNeeds needs;  // no group-by
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(f.gz, f.idx, needs);

        CHECK(d.events_scanned == 50);
        CHECK(d.duration.count() == 50);
        CHECK(d.grouped_duration.empty());
    }

    TEST_CASE("an event without dur adds no duration") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::String gz = dftu_utils_test::gzip_events(
            env, "instants.pfw", [](dftu_utils_test::FileOut& ofs) {
                for (int i = 0; i < 5; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                        << R"("tid":1,"ts":)" << (1000 + i * 100)
                        << R"(,"dur":)" << (10 + i) << R"(,"args":{}})" << "\n";
                for (int i = 0; i < 3; ++i)
                    ofs << R"({"ph":"i","name":"read","cat":"POSIX","pid":1,)"
                        << R"("tid":1,"ts":)" << (2000 + i * 100)
                        << R"(,"args":{}})" << "\n";
            });
        const dstd::Path idx = determine_index_path(gz);

        dstd::Vector<dstd::String> group_by{"name"};
        domains::analysis::statistics::DetailNeeds needs;
        needs.group_by = &group_by;
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(gz, idx, needs);

        CHECK(d.events_scanned == 8);
        CHECK(d.duration.count() == 5);
        CHECK(d.grouped_duration.at("read").count() == 5);
    }

    TEST_CASE("a loose or absent pid, tid or dur gives no value, not 0") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::String gz = dftu_utils_test::gzip_events(
            env, "loose.pfw", [](dftu_utils_test::FileOut& ofs) {
                for (int i = 0; i < 3; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                        << R"("tid":2,"ts":)" << (1000 + i * 100)
                        << R"(,"dur":10,"args":{}})" << "\n";
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":"7",)"
                    << R"("tid":-1,"ts":1e3,"dur":1.5,"args":{}})" << "\n";
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","ts":2000,)"
                    << R"("dur":5,"args":{}})" << "\n";
                // Whole numbers in other spellings read as those integers.
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1.0,)"
                    << R"("tid":2e0,"ts":1.5e3,"dur":1e2,"args":{}})" << "\n";
            });
        const dstd::Path idx = determine_index_path(gz);

        dstd::Vector<dstd::String> group_by{"pid_tid"};
        domains::analysis::statistics::DetailNeeds needs;
        needs.group_by = &group_by;
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(gz, idx, needs);

        CHECK(d.events_scanned == 6);
        CHECK(d.duration.count() == 5);
        CHECK(d.duration.sum == 135);
        CHECK(d.grouped_duration.size() == 2);
        CHECK(d.grouped_duration.at("1:2").count() == 4);
        CHECK(d.grouped_duration.at(":").count() == 1);
    }

    TEST_CASE("a line the DOM parser refuses is scanned") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::String gz = dftu_utils_test::gzip_events(
            env, "refused.pfw", [](dftu_utils_test::FileOut& ofs) {
                for (int i = 0; i < 5; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                        << R"("tid":1,"ts":)" << (1000 + i * 100)
                        << R"(,"dur":)" << (10 + i)
                        << R"(,"args":{"ret":4096}})" << "\n";
                for (int k = 0; k < dftu_utils_test::REFUSED_KINDS; ++k)
                    ofs << dftu_utils_test::refused_line(
                               k,
                               R"("ph":1,"name":"odd","cat":"POSIX","pid":2,)"
                               R"("tid":1,"ts":)" +
                                   dstd::to_string(3000 + k * 100) +
                                   R"(,"dur":)" + dstd::to_string(100 + k))
                        << "\n";
            });
        const dstd::Path idx = determine_index_path(gz);

        dstd::Vector<dstd::String> group_by{"name"};
        domains::analysis::statistics::DetailNeeds needs;
        needs.group_by = &group_by;
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(gz, idx, needs);

        CHECK(d.events_scanned == 5 + dftu_utils_test::REFUSED_KINDS);
        CHECK(d.duration.count() == 5 + dftu_utils_test::REFUSED_KINDS);
        CHECK(d.grouped_duration.at("read").count() == 5);
        CHECK(d.grouped_duration.at("odd").count() ==
              dftu_utils_test::REFUSED_KINDS);
        CHECK(d.grouped_duration.at("odd").sum == 12 * 100 + 66);
    }

    TEST_CASE("grouped by name") {
        dftu_utils_test::MixedTraceFixture f;

        dstd::Vector<dstd::String> group_by{"name"};
        domains::analysis::statistics::DetailNeeds needs;
        needs.group_by = &group_by;
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(f.gz, f.idx, needs);

        CHECK(d.grouped_duration.size() == 2);  // read, fwrite
        std::uint64_t total = 0;
        for (const auto& [k, v] : d.grouped_duration) total += v.count();
        CHECK(total == 50);
        CHECK(d.grouped_duration.at("read").count() == 30);
        CHECK(d.grouped_duration.at("fwrite").count() == 20);
    }

    TEST_CASE("grouped by cat with a name filter") {
        dftu_utils_test::MixedTraceFixture f;

        dstd::Vector<dstd::String> group_by{"cat"};
        dstd::Vector<dstd::String> filter_names{"read"};
        domains::analysis::statistics::DetailNeeds needs;
        needs.group_by = &group_by;
        needs.filter_names = &filter_names;
        domains::analysis::statistics::DetailedStatistics d =
            detail_of(f.gz, f.idx, needs);

        CHECK(d.events_scanned == 30);  // only POSIX "read"
        CHECK(d.grouped_duration.size() == 1);
        CHECK(d.grouped_duration.at("POSIX").count() == 30);
    }
}
