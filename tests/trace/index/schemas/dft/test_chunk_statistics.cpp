// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/trace/index/schemas/dft/chunk_statistics.h>
#include <doctest/doctest.h>

#include <cmath>
#include <limits>
#include <string>
#include <utility>

using namespace dftracer::utils::trace::index::schemas::dft;

namespace {

void check_extent(const ChunkStatistics& s, std::uint64_t min_ts,
                  std::uint64_t max_ts, std::uint64_t duration_count,
                  std::uint64_t duration_min, std::uint64_t duration_max) {
    CHECK(s.min_timestamp_us == min_ts);
    CHECK(s.max_timestamp_us == max_ts);
    CHECK(s.duration_count == duration_count);
    CHECK(s.duration_min_us == duration_min);
    CHECK(s.duration_max_us == duration_max);
}

}  // namespace

TEST_SUITE("ChunkStatistics") {
    TEST_CASE("ChunkStatistics - Single event update") {
        ChunkStatistics stats;

        stats.update_from_event("read", "POSIX", 1000, 2000, 5000000, 100);

        CHECK(stats.total_events == 1);
        CHECK(stats.category_counts["POSIX"] == 1);
        CHECK(stats.name_counts["read"] == 1);
        CHECK(stats.pid_tid_counts["1000:2000"] == 1);
        // max timestamp is ts + dur
        check_extent(stats, 5000000, 5000100, 1, 100, 100);
        CHECK(stats.duration_sum_us == 100);
    }

    TEST_CASE("ChunkStatistics - Multiple events") {
        ChunkStatistics stats;

        stats.update_from_event("read", "POSIX", 1000, 2000, 1000, 100);
        stats.update_from_event("write", "POSIX", 1000, 2000, 2000, 200);
        stats.update_from_event("read", "storage", 1001, 2001, 3000, 300);

        CHECK(stats.total_events == 3);
        CHECK(stats.category_counts["POSIX"] == 2);
        CHECK(stats.category_counts["storage"] == 1);
        CHECK(stats.name_counts["read"] == 2);
        CHECK(stats.name_counts["write"] == 1);
        CHECK(stats.pid_tid_counts["1000:2000"] == 2);
        CHECK(stats.pid_tid_counts["1001:2001"] == 1);
        check_extent(stats, 1000, 3300, 3, 100, 300);  // 3000 + 300
    }

    TEST_CASE("ChunkStatistics - Duration stats (Welford's)") {
        ChunkStatistics stats;

        // Add events with known durations: 10, 20, 30, 40, 50
        // mean = 30, variance = 250 (sample)
        stats.update_from_event("op", "cat", 1, 1, 1000, 10);
        stats.update_from_event("op", "cat", 1, 1, 2000, 20);
        stats.update_from_event("op", "cat", 1, 1, 3000, 30);
        stats.update_from_event("op", "cat", 1, 1, 4000, 40);
        stats.update_from_event("op", "cat", 1, 1, 5000, 50);

        CHECK(stats.duration_count == 5);
        CHECK(stats.duration_sum_us == 150);
        CHECK(doctest::Approx(stats.duration_mean()) == 30.0);
        CHECK(doctest::Approx(stats.duration_variance()) == 250.0);
    }

    TEST_CASE("ChunkStatistics - Merge correctness") {
        ChunkStatistics a;
        ChunkStatistics b;

        a.update_from_event("read", "POSIX", 1, 1, 1000, 100);
        a.update_from_event("read", "POSIX", 1, 1, 2000, 200);

        b.update_from_event("write", "POSIX", 2, 2, 3000, 300);

        a.merge_from(b);

        CHECK(a.total_events == 3);
        CHECK(a.category_counts["POSIX"] == 3);
        CHECK(a.name_counts["read"] == 2);
        CHECK(a.name_counts["write"] == 1);
        check_extent(a, 1000, 3300, 3, 100, 300);
        CHECK(a.duration_sum_us == 600);
    }

    TEST_CASE("ChunkStatistics - Merge empty stats") {
        ChunkStatistics a;
        ChunkStatistics b;

        a.update_from_event("read", "POSIX", 1, 1, 1000, 100);
        a.merge_from(b);

        CHECK(a.total_events == 1);
        CHECK(a.duration_count == 1);
    }

    TEST_CASE("ChunkStatistics - First start above zero") {
        ChunkStatistics a;
        ChunkStatistics b;
        a.update_from_event("cudaLaunch", "CUDA", 1, 1, 0, 5);
        a.update_from_event("read", "POSIX", 1, 1, 5000, 10);
        b.update_from_event("write", "POSIX", 1, 1, 3000, 10);
        b.update_from_event("cudaLaunch", "CUDA", 1, 1, 0, 5);
        a.merge_from(b);
        CHECK(a.min_timestamp_us == 0);
        CHECK(a.min_nonzero_timestamp_us == 3000);
    }

    TEST_CASE("ChunkStatistics - A duration sum past INT64_MAX saturates") {
        const std::uint64_t big = std::numeric_limits<std::uint64_t>::max();
        ChunkStatistics one;
        one.update_from_event("read", "POSIX", 1, 1, 0, big);
        CHECK(one.duration_count == 1);
        CHECK(one.duration_sum_us == std::numeric_limits<std::int64_t>::max());
        CHECK(one.duration_max_us == big);
        CHECK(one.duration_mean() == doctest::Approx(static_cast<double>(big)));

        ChunkStatistics many;
        const std::uint64_t half = static_cast<std::uint64_t>(
            std::numeric_limits<std::int64_t>::max());
        many.update_from_event("read", "POSIX", 1, 1, 0, half);
        many.update_from_event("read", "POSIX", 1, 1, 0, half);
        many.update_from_event("read", "POSIX", 1, 1, 0, half);
        CHECK(many.duration_sum_us == std::numeric_limits<std::int64_t>::max());
        CHECK(many.duration_mean() ==
              doctest::Approx(static_cast<double>(half)));
        CHECK(many.duration_variance() == doctest::Approx(0.0).epsilon(1e-6));

        ChunkStatistics merged;
        merged.merge_from(many);
        merged.merge_from(one);
        CHECK(merged.duration_sum_us ==
              std::numeric_limits<std::int64_t>::max());
        CHECK(merged.duration_count == 4);
        CHECK(merged.duration_mean() > static_cast<double>(half));
    }

    TEST_CASE(
        "ChunkStatistics - A saturated merge gives one mean in any order") {
        const std::uint64_t half = static_cast<std::uint64_t>(
            std::numeric_limits<std::int64_t>::max());
        ChunkStatistics saturated;
        saturated.update_from_event("read", "POSIX", 1, 1, 0, half);
        saturated.update_from_event("read", "POSIX", 1, 1, 0, half);
        ChunkStatistics small;
        small.update_from_event("read", "POSIX", 1, 1, 0, 10);
        small.update_from_event("read", "POSIX", 1, 1, 0, 30);

        ChunkStatistics first = saturated;
        first.merge_from(small);
        ChunkStatistics second = small;
        second.merge_from(saturated);
        const double expected = static_cast<double>(half) / 2.0;
        CHECK(first.duration_sum_us ==
              std::numeric_limits<std::int64_t>::max());
        CHECK(second.duration_sum_us ==
              std::numeric_limits<std::int64_t>::max());
        CHECK(first.duration_mean() == doctest::Approx(expected));
        CHECK(second.duration_mean() == doctest::Approx(expected));
        CHECK(first.duration_variance() ==
              doctest::Approx(second.duration_variance()));
    }

    TEST_CASE(
        "ChunkStatistics - heap bytes walk only the keys added since the "
        "last call") {
        constexpr std::uint64_t NAMES = 2000;
        ChunkStatistics stats;
#if DFTRACER_UTILS_TEST_PROBES
        const std::uint64_t before = g_statistics_key_walks.load();
#endif
        std::uint64_t last = 0;
        for (std::uint64_t i = 0; i < NAMES; ++i) {
            const dftracer::utils::dstd::String name =
                dftracer::utils::dstd::fmt<"a_name_longer_than_inline_{}">(i);
            stats.update_from_event(name, "POSIX", i, i, 10 + i, 5);
            last = stats.heap_bytes();
        }
#if DFTRACER_UTILS_TEST_PROBES
        // Each event adds at most one key to each of the 12 maps, and a map
        // that moves its entries is summed again, about twice its size in
        // all. A walk of every key after each event takes about
        // NAMES * NAMES / 2 visits per map.
        CHECK(g_statistics_key_walks.load() - before <= NAMES * 12 * 3);
#endif
        ChunkStatistics moved(std::move(stats));
        CHECK(moved.heap_bytes() == last);

        // A map emptied and refilled is counted again from its start.
        moved.name_counts = {};
        moved.name_counts["a_name_longer_than_inline_again"] = 1;
        const std::uint64_t refilled = moved.heap_bytes();
        ChunkStatistics fresh(std::move(moved));
        CHECK(fresh.heap_bytes() == refilled);
    }

    // The memo sums only new keys. A change in place keeps the storage and
    // the size, so the map counts it and the next call sums again.
    TEST_CASE("ChunkStatistics - heap bytes see a refill and a grown text") {
        using dftracer::utils::dstd::String;
        auto recount = [](const ChunkStatistics& stats) {
            stats.heap_memo = ChunkStatistics::HeapMemo{};
            return stats.heap_bytes();
        };
        ChunkStatistics stats;
        for (int i = 0; i < 64; ++i)
            stats.name_category.emplace(dftracer::utils::dstd::fmt<"n{}">(i),
                                        String("c"));
        const std::uint64_t small = stats.heap_bytes();
        CHECK(small == recount(stats));
        // A mapped text grows past the inline size.
        stats.name_category["n3"] = String(200, 'x');
        const std::uint64_t grown = stats.heap_bytes();
        CHECK(grown > small);
        CHECK(grown == recount(stats));
        // A write through find() leaves no trace in the map.
        stats.name_category.find("n5")->second = String(300, 'y');
        CHECK(stats.heap_bytes() >= grown + 300);
        CHECK(stats.heap_bytes() == recount(stats));

        // The same storage refilled to the same size with longer keys.
        ChunkStatistics counts;
        for (int i = 0; i < 64; ++i)
            counts.name_counts.emplace(dftracer::utils::dstd::fmt<"k{}">(i), 1);
        const std::uint64_t short_keys = counts.heap_bytes();
        const void* storage = counts.name_counts.values().data();
        counts.name_counts.clear();
        for (int i = 0; i < 64; ++i)
            counts.name_counts.emplace(
                dftracer::utils::dstd::fmt<"a_key_far_longer_than_inline_{}">(
                    i),
                1);
        REQUIRE(counts.name_counts.values().data() == storage);
        const std::uint64_t long_keys = counts.heap_bytes();
        CHECK(long_keys > short_keys);
        CHECK(long_keys == recount(counts));
        // An erase that leaves the size the same after one more emplace.
        counts.name_counts.erase("a_key_far_longer_than_inline_0");
        counts.name_counts.emplace("k", 1);
        CHECK(counts.heap_bytes() == recount(counts));
    }

    TEST_CASE(
        "ChunkStatistics - A reloaded saturated sum reads as a lower bound") {
        ChunkStatistics reloaded;
        reloaded.duration_count = 2;
        reloaded.duration_sum_us = std::numeric_limits<std::int64_t>::max();
        CHECK(reloaded.duration_mean() ==
              doctest::Approx(static_cast<double>(reloaded.duration_sum_us) /
                              2.0));
    }
}
