// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;

namespace {

dstd::Path write_small_trace(dstd::PathView dir, int n) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < 40; ++i) {
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "f{}\"}}\n">(out, i, 1000 + i * 10, n);
    }
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dir /
            (dstd::String("t") + dstd::String(dstd::to_string(n)) + ".pfw.gz"),
        out);
}

dstd::Path write_long_line_trace(dstd::PathView dir, std::size_t bytes) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < 40; ++i) {
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "long\"">(out, i, 1000 + i * 10);
        if (i == 20)
            dstd::fmt_append<",\"note\":\"{}{}">(out, dstd::String(bytes, 'x'),
                                                 '"');
        out += "}}\n";
    }
    out += "]\n";
    return dftu_utils_test::write_gz_trace(dir / "long.pfw.gz", out);
}

}  // namespace

TEST_SUITE("IndexParserReuse") {
    TEST_CASE("an index build parses every file with a worker's parser") {
        constexpr int FILES = 240;
        constexpr int WORKERS = 2;
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < FILES; ++i)
            files.emplace_back(write_small_trace(env.dir(), i));
        constexpr std::size_t RETAIN = trace::index::build::PARSER_RETAIN_BYTES;
        constexpr std::size_t LONG_LINE = 2 * RETAIN;
        files.emplace(files.begin() + FILES / 2,
                      write_long_line_trace(env.dir(), LONG_LINE));

        const auto created_before =
            trace::index::build::g_parsers_created.load();
        trace::index::build::IndexBuildBatchResult result;
        Runtime rt(WORKERS);
        auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
            auto config =
                dstd::make_shared<trace::index::build::IndexBuildBatchConfig>();
            config->file_paths = files;
            config->index_dir = env.dir() / "idx";
            config->parallelism = WORKERS;
            result = co_await trace::index::build::BatchBuilder::process(
                std::move(config));
        });
        dftu_utils_test::ok(rt.submit(std::move(task), "parser-reuse").wait());

        REQUIRE(result.indexed == FILES + 1);
        const auto created =
            trace::index::build::g_parsers_created.load() - created_before;
        const auto peak = trace::index::build::g_parser_peak_capacity.load();
        const auto live = trace::index::build::g_parser_live_capacity.load();
        MESSAGE("parsers created: " << created << ", peak capacity: " << peak
                                    << ", live capacity: " << live);
        rt.shutdown();
        CHECK(created <= 4 * WORKERS);
        CHECK(peak >= LONG_LINE);
        CHECK(peak <= 4 * WORKERS * RETAIN);
        CHECK(live <= WORKERS * RETAIN);
    }
}
