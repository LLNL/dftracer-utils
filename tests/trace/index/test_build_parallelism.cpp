// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/batch_build_helpers.h>
#include <trace/index/trace_index_helpers.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdio>

using namespace dftracer::utils;
using batch_build_helpers::build_batch;
using trace_index_helpers::write_small_trace;

namespace {

constexpr int FILES = 64;
constexpr std::size_t WORKERS = 8;

}  // namespace

TEST_SUITE("IndexBuildParallelism") {
    TEST_CASE("an index build of many files keeps every worker busy") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < FILES; ++i)
            files.emplace_back(write_small_trace(env.dir(), i));

        const auto many = build_batch(files, env.dir() / "idx_many", WORKERS,
                                      "build-parallelism");
        const auto one =
            build_batch(files, env.dir() / "idx_one", 1, "build-parallelism");

        REQUIRE(many.indexed == FILES);
        REQUIRE(one.indexed == FILES);
        // Valgrind runs one thread at a time, so not every worker needs to hold
        // a file at the same moment.
        CHECK(many.metrics.max_files_in_flight >=
              (instrumentation::active() ? 2 : WORKERS));
        CHECK(one.metrics.max_files_in_flight == 1);
        CHECK(many.total_events == one.total_events);

        auto sorted =
            [](dstd::Vector<trace::index::build::IndexBuildResult> r) {
                std::sort(r.begin(), r.end(), [](const auto& a, const auto& b) {
                    return a.file_path < b.file_path;
                });
                return r;
            };
        const auto a = sorted(many.results);
        const auto b = sorted(one.results);
        REQUIRE(a.size() == b.size());
        for (std::size_t i = 0; i < a.size(); ++i) {
            CHECK(a[i].file_path == b[i].file_path);
            CHECK(a[i].total_lines == b[i].total_lines);
            CHECK(a[i].chunks_processed == b[i].chunks_processed);
            CHECK(a[i].events_processed == b[i].events_processed);
        }
    }
}
