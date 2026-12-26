// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/index_internal.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_index_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_INDEX_PATH",
                                                "dftracer_index");
}

void write_plain_pfw(dstd::StringView path) {
    dftu_utils_test::FileOut plain(path);
    plain << "{\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1,"
             "\"pid\":1,\"tid\":1,\"ts\":1,\"dur\":1}\n";
}

/// The index of `trace` exists, under `index_dir` when one is given. Returns
/// whether it does, so a caller that needs it there can REQUIRE the result.
bool check_index_built(dstd::StringView trace,
                       dstd::StringView index_dir = "") {
    const bool built =
        dstd::fs::exists(dftracer::utils::trace::internal::determine_index_path(
                             trace, index_dir))
            .value();
    CHECK(built);
    return built;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerIndex") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_index_binary(), "dftracer_index", "DFTRACER_UTILS_INDEX_PATH");
    }

    TEST_CASE("build bloom index") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::OneTrace one(100);

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--force"});
        CHECK(rc == 0);

        check_index_built(one.trace);
    }

    TEST_CASE("a recursive build puts each index beside its traces") {
        dftu_utils_test::OneTrace one(10);
        const auto sub = one.env.dir() / "sub";
        REQUIRE(dstd::fs::create_directories(sub).has_value());
        const auto second = dftu_utils_test::create_pfw_gz(one.env, 20, 1, sub);
        REQUIRE(!second.empty());
        for (int run = 0; run < 2; ++run) {
            const auto result = dftu_utils_test::run_tool_result(
                find_index_binary(), {dftu_utils_test::cli_arg(one.env.dir())});
            CHECK(result.exit_code == 0);
            CHECK(dftu_utils_test::has(result.text, run == 0
                                                        ? "Files processed: 2"
                                                        : "Files skipped: 2"));
            check_index_built(one.trace);
            check_index_built(second.str());
        }
    }

    TEST_CASE("build index with custom index-dir") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::OneTrace one(100);

        // Place index files in a separate subdirectory.
        dstd::Path idx_dir = one.env.dir() / "idx";
        REQUIRE(dstd::fs::create_directories(idx_dir).has_value());

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--force",
                     "--index-dir", dftu_utils_test::cli_arg(idx_dir)});
        CHECK(rc == 0);

        check_index_built(one.trace, idx_dir.str());
    }

    TEST_CASE("force rebuild runs twice without error") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::OneTrace one(100);

        int rc1 = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--force"});
        CHECK(rc1 == 0);
        REQUIRE(check_index_built(one.trace));

        // Second run with --force must overwrite successfully.
        int rc2 = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--force"});
        CHECK(rc2 == 0);
        check_index_built(one.trace);
    }
    TEST_CASE("stats share and path budget flags") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::OneTrace one(100);

        CHECK(dftu_utils_test::run_tool(
                  binary, {dstd::String(one.env.dir().str()), "--force",
                           "--stats-share", "0.2", "--path-budget", "5"}) == 0);
        check_index_built(one.trace);
        CHECK(dftu_utils_test::run_tool(
                  binary, {dstd::String(one.env.dir().str()), "--force",
                           "--stats-share", "0"}) != 0);
        CHECK(dftu_utils_test::run_tool(
                  binary, {dstd::String(one.env.dir().str()), "--force",
                           "--stats-share", "1.5"}) != 0);
    }

    TEST_CASE("a later run reads the index back and builds only new files") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 100, 0).empty());
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 150, 1).empty());

        const auto run = [&binary, &env](std::size_t processed,
                                         std::size_t skipped) {
            int rc = -1;
            const dstd::String out = dftu_utils_test::run_tool_capture(
                binary, {dstd::String(env.dir().str())}, &rc);
            INFO(out);
            CHECK(rc == 0);
            CHECK(out.find("Files processed: " + dstd::to_string(processed) +
                           "\n") != dstd::String::npos);
            CHECK(out.find("Files skipped: " + dstd::to_string(skipped) +
                           "\n") != dstd::String::npos);
        };
        run(2, 0);
        // Each run is its own process, so the second one learns the two
        // files from the index the first one wrote.
        run(0, 2);
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 120, 2).empty());
        run(1, 2);
    }

    TEST_CASE("a read batch size without a unit is refused") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 100, 0).empty());

        int rc = -1;
        const dstd::String out = dftu_utils_test::run_tool_capture(
            binary, {dstd::String(env.dir().str()), "--read-batch-size", "4"},
            &rc);
        INFO(out);
        CHECK(rc != 0);
        CHECK(out.find("--read-batch-size") != dstd::String::npos);
        CHECK(out.find("a unit is required") != dstd::String::npos);
    }

    TEST_CASE("a tier of other settings is cleared and built again") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const auto f = dftu_utils_test::create_pfw_gz(env, 100, 0);
        REQUIRE(!f.empty());
        trace::index::IndexerOptions o;
        o.aggregation.time_interval_us = 5'000'000;
        dftu_utils_test::ok(
            dftu_utils_test::ok(
                trace::index::Indexer::open(
                    {dstd::String(dstd::StringView(f.str()))}, o))
                .build());

        const auto index_path =
            dftracer::utils::trace::internal::determine_index_path(f);
        int rc = -1;
        const dstd::String out = dftu_utils_test::run_tool_capture(
            binary, {dstd::String(env.dir().str())}, &rc);
        INFO(out);
        CHECK(rc == 0);
        CHECK(out.find("Clearing the aggregation tier of " +
                       dstd::String(index_path.str())) != dstd::String::npos);
        CHECK(out.find("Files processed: 1\n") != dstd::String::npos);

        trace::index::release_root(index_path);
        const auto snapshot =
            dftu_utils_test::ok(trace::index::plan::open_snapshot(index_path));
        const auto config = dftu_utils_test::ok(
            trace::index::schemas::dft::agg::tier::read_config(snapshot));
        REQUIRE(config);
        CHECK(config->time_interval_us ==
              trace::index::schemas::dft::agg::standard_aggregation_config()
                  .time_interval_us);
    }

    TEST_CASE("a plain trace makes the run fail and names the file") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        const dstd::Path plain = env.dir() / "plain.pfw.gz";
        write_plain_pfw(plain.str());

        int rc = 0;
        const dstd::String out = dftu_utils_test::run_tool_capture(
            binary, {dstd::String(env.dir().str()), "--force"}, &rc);
        CHECK(rc != 0);
        CHECK(out.find("plain.pfw.gz") != dstd::String::npos);
        CHECK(out.find("is not gzip") != dstd::String::npos);
    }

    TEST_CASE("a plain trace beside a good one fails the run but indexes it") {
        auto binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_index");

        dftu_utils_test::OneTrace one(100);
        write_plain_pfw((one.env.dir() / "plain.pfw.gz").str());

        CHECK(dftu_utils_test::run_tool(
                  binary, {dstd::String(one.env.dir().str()), "--force"}) != 0);
        check_index_built(one.trace);
    }
}
