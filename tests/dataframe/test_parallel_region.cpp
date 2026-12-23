// SPDX-License-Identifier: MIT
// A fork-join started in one library is a parallel region for every other
// library, so a nested fork-join through the dataframe seam runs serial.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <cstdint>

using namespace dftracer::utils;

// First in the file, so no case before it made the process runtime.
TEST_CASE("the pool's thread count is read without making the runtime") {
    REQUIRE(peek_default_runtime() == nullptr);
    dataframe::install_runtime_parallel_backend();
    const std::size_t before = dataframe::parallel_threads();
    CHECK(peek_default_runtime() == nullptr);
    // The runtime made later has the count read before it, its cap and not
    // the workers an elastic pool has started so far.
    CHECK(default_runtime().threads() == before);
    CHECK(dataframe::parallel_threads() == before);
    dataframe::set_parallel_backend(nullptr, nullptr);
}

TEST_CASE("a dataframe fork-join inside a runtime fork-join runs serial") {
    dataframe::install_runtime_parallel_backend();
    std::atomic<int> inner_calls{0};
    dftu_utils_test::ok(
        default_runtime().parallel_for(8, 1, [&](std::int64_t, std::int64_t) {
            dataframe::parallel_for(1000, 8, [&](std::int64_t, std::int64_t) {
                inner_calls.fetch_add(1);
            });
        }));
    CHECK(inner_calls.load() == 8);
    dataframe::set_parallel_backend(nullptr, nullptr);
}
