// SPDX-License-Identifier: MIT
// A group-key transform must stream: the engine adds each transformed key
// column to a morsel as it passes and never holds the scanned rows. The test
// compares the bytes live in our allocator, because the resident memory of a
// process moves by tens of MiB with the load of the machine.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/agg_parity_common.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

using namespace dftracer::utils;

using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

using namespace dftracer::utils::trace;

namespace {

constexpr std::uint64_t BUDGET = 4ULL << 20;
constexpr std::size_t MAX_EXTRA = 24ULL << 20;
constexpr int RUNS = 3;

// Keys padded to KEY_PAD bytes, so a transform that held the scanned keys would
// hold twice MAX_EXTRA.
constexpr std::size_t KEY_PAD = 320;
constexpr int EVENTS = static_cast<int>((2 * MAX_EXTRA) / KEY_PAD);

dstd::Path write_trace(dstd::PathView dir) {
    const dstd::Path pfw = dir / "transform_memory.pfw";
    const dstd::String pad = KEY_PAD ? "_" + dstd::String(KEY_PAD, 'x') : "";
    {
        dftu_utils_test::FileOut ofs(pfw);
        for (int i = 0; i < EVENTS; ++i)
            ofs << R"({"ph":1,"name":"read","cat":"category_)" << (i % 500)
                << pad << R"(","pid":1,"tid":1,"ts":)" << (1000 + i * 10)
                << R"(,"dur":)" << (5 + i % 17) << R"(,"args":{}})" << "\n";
    }
    const dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
    return gz;
}

std::size_t aggregation_peak(dstd::PathView gz, bool has_transform) {
    const dstd::Path idx = determine_index_path(gz);
    GroupKey key = GroupKey::cat();
    if (has_transform) {
        key.transform = GroupKey::Transform::Bucket;
        key.transform_args = {"category_1"};
    }
    // The partials of the index hold no longest name, so the events are read.
    views::detail::scan::ScanPlan plan = views::detail::scan::agg(
        views::detail::scan::group_by(
            views::detail::scan::memory_budget(
                views::detail::scan::from_file(dstd::Path(gz), idx), BUDGET),
            {key}),
        {{AggOp::ArgMax, "name", "longest", "dur"}});
    std::int64_t row_count = 0;
    const std::size_t peak = peak_of([&] {
        auto df = run_here(views::detail::run_collect_via_engine(*plan));
        REQUIRE(df.has_value());
        row_count = df->num_rows();
    });
    CHECK(row_count == (has_transform ? 2 : 500));
    return peak;
}

}  // namespace

TEST_CASE("a group-key transform adds at most 24 MiB to peak live bytes") {
    TestEnvironment env(200);
    REQUIRE(env.is_valid());
    const dstd::Path gz = write_trace(env.dir());
    // The first run builds the index.
    aggregation_peak(gz, false);
    std::size_t plain_runs[RUNS];
    std::size_t transform_runs[RUNS];
    for (int i = 0; i < RUNS; ++i) {
        plain_runs[i] = aggregation_peak(gz, false);
        transform_runs[i] = aggregation_peak(gz, true);
    }
    std::sort(plain_runs, plain_runs + RUNS);
    std::sort(transform_runs, transform_runs + RUNS);
    const std::size_t plain = plain_runs[RUNS / 2];
    const std::size_t transformed = transform_runs[RUNS / 2];
    const std::size_t extra = transformed > plain ? transformed - plain : 0;
    MESSAGE("peak without a transform ", plain >> 20, " MiB, with one ",
            transformed >> 20, " MiB");
    CHECK_MESSAGE(extra <= MAX_EXTRA, "the transform holds ", extra >> 20,
                  " MiB above the same aggregation without one (limit ",
                  MAX_EXTRA >> 20, " MiB)");
}
