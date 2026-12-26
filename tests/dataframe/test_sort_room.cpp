// SPDX-License-Identifier: MIT
// A sort that merges its runs under a hard cap gives smaller blocks when other
// work takes the memory that was free as the merge began.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::int64_t ROWS = 40'000;
constexpr std::int64_t MORSEL = 1024;
constexpr std::size_t WIDTH = 1000;
constexpr std::int32_t ITEMS = 4;

// Row r of the source has the key r * STEP % ROWS, so every sorted run holds
// keys of the whole range and each block takes rows from all runs.
constexpr std::int64_t STEP = 7919;

dstd::String text_of(std::int64_t key) {
    dstd::String text = dstd::to_string(key);
    text.resize(WIDTH, '.');
    return text;
}

DataFrame make_shuffled_frame() {
    dstd::Vector<std::int64_t> keys(ROWS), items;
    dstd::Vector<dstd::String> text;
    dstd::Vector<std::int32_t> offsets{0};
    for (std::int64_t r = 0; r < ROWS; ++r) {
        const std::int64_t key = r * STEP % ROWS;
        keys[static_cast<std::size_t>(r)] = key;
        text.push_back(text_of(key));
        items.insert(items.end(), ITEMS, key);
        offsets.push_back(static_cast<std::int32_t>(items.size()));
    }
    return test_types::frame(
        {"key", "text", "items"}, Series::flat_i64(keys.data(), ROWS),
        Series::strings(text),
        Series::list(offsets, Series::flat_i64(items.data(), ROWS * ITEMS)));
}

// Takes the free memory under the hard cap but `room` bytes.
memory::Reservation leave(std::size_t room) {
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t cap =
        memory::detail::fallible_cap_for(memory::explicit_hard_cap());
    const std::size_t used = memory::detail::backed_total() + room;
    REQUIRE(used < cap);
    auto taken = memory::detail::current_pool().try_reserve(cap - used);
    REQUIRE(taken);
    return taken;
}

struct Blocks {
    std::int64_t row_count = 0;
    std::int64_t wrong_row_count = 0;
    std::int64_t small_count = 0;

    void add(const DataFrame& block) {
        const Series key = block.columns[0].materialize();
        const Series lists = block.columns[2].materialize();
        const Series items = lists.child(0).materialize();
        for (std::int64_t i = 0; i < block.num_rows(); ++i) {
            const std::int64_t want = row_count + i;
            const std::int32_t* at = lists.offsets() + i;
            bool is_same = key.data<std::int64_t>()[i] == want &&
                           block.columns[1].string_at(i) == text_of(want) &&
                           at[1] - at[0] == ITEMS;
            for (std::int32_t k = 0; is_same && k < ITEMS; ++k)
                is_same = items.data<std::int64_t>()[at[0] + k] == want;
            wrong_row_count += !is_same;
        }
        row_count += block.num_rows();
        small_count += block.num_rows() < MORSEL && row_count < ROWS;
    }
};

// Reads the sort of `frame` and leaves another room before each block.
coro::CoroTask<Blocks> read_sorted(LazyFrame sorted) {
    constexpr std::size_t LEAST = 3 * MIB / 4;
    constexpr std::size_t MOST = 5 * MIB;
    Blocks out;
    std::size_t room = LEAST;
    auto stream = sorted.stream(MORSEL);
    memory::Reservation others;
    while (true) {
        {
            auto next = co_await stream.next();
            if (!next) break;
            others.release();
            out.add(dftu_utils_test::ok(std::move(*next)));
        }
        others = leave(room);
        room = room < MOST ? room + MIB / 16 : LEAST;
    }
    co_return out;
}

constexpr std::int64_t WIDE_ROWS = 8 * MORSEL;
constexpr std::int64_t WIDE_KEY = MORSEL + MORSEL / 2;
constexpr std::size_t WIDE = 4 * MIB;

std::size_t width_of(std::int64_t key) {
    return key == WIDE_KEY ? WIDE : WIDTH;
}

// Reads the sort with `room` bytes left before each block but the first, which
// reads all the runs up to the wide row. Gives the count of the rows in order.
coro::CoroTask<std::int64_t> count_in_order(LazyFrame sorted,
                                            std::size_t room) {
    std::int64_t row_count = 0;
    auto cursor = dftu_utils_test::ok(sorted.open_cursor());
    memory::Reservation others;
    while (true) {
        {
            auto pulling = cursor->next(MORSEL);
            auto pulled = co_await std::move(pulling);
            others.release();
            const auto block = dftu_utils_test::ok(std::move(pulled));
            if (!block) break;
            const Series key = block->columns[0].materialize();
            for (std::int64_t i = 0; i < block->rows; ++i)
                row_count += key.data<std::int64_t>()[i] == row_count &&
                             block->columns[1].string_at(i).size() ==
                                 width_of(row_count);
        }
        others = leave(room);
    }
    co_return row_count;
}

// Reads the sort with `room` bytes left before each block, up to the first
// small one. Gives whether a request for no rows then ends the sort.
coro::CoroTask<bool> ends_at_no_rows(LazyFrame sorted, std::size_t room) {
    auto cursor = dftu_utils_test::ok(sorted.open_cursor());
    memory::Reservation others;
    for (bool is_small = false; !is_small;) {
        {
            auto pulling = cursor->next(MORSEL);
            auto pulled = co_await std::move(pulling);
            others.release();
            const auto block = dftu_utils_test::ok(std::move(pulled));
            if (!block) co_return false;
            is_small = block->rows < MORSEL;
        }
        others = leave(room);
    }
    auto pulling = cursor->next(0);
    auto pulled = co_await std::move(pulling);
    co_return !dftu_utils_test::ok(std::move(pulled));
}

}  // namespace

TEST_CASE("a merge gives smaller blocks when other work takes the room") {
    if (memory::config().backend == memory::Backend::System) return;
    const DataFrame frame = make_shuffled_frame();
    const CapGuard cap(cap_with(256 * MIB));
    const Blocks got = dftu_utils_test::ok(
        default_runtime()
            .submit(read_sorted(
                frame.lazy().memory_budget(16 * MIB).sort_by("key")))
            .get());
    CHECK(got.row_count == ROWS);
    CHECK(got.wrong_row_count == 0);
    CHECK(got.small_count > 0);
}

TEST_CASE("a request for no rows ends a sort that holds a part of a block") {
    if (memory::config().backend == memory::Backend::System) return;
    const DataFrame frame = make_shuffled_frame();
    const CapGuard cap(cap_with(256 * MIB));
    for (std::size_t room = MIB; room <= 3 * MIB; room += MIB / 4) {
        CAPTURE(room);
        CHECK(dftu_utils_test::ok(
            default_runtime()
                .submit(ends_at_no_rows(
                    frame.lazy().memory_budget(16 * MIB).sort_by("key"), room))
                .get()));
    }
}

TEST_CASE("a merge gives a wide row that fits no second time") {
    if (memory::config().backend == memory::Backend::System) return;
    dstd::Vector<std::int64_t> keys(WIDE_ROWS);
    dstd::Vector<dstd::String> text;
    for (std::int64_t r = 0; r < WIDE_ROWS; ++r) {
        const std::int64_t key = r * STEP % WIDE_ROWS;
        keys[static_cast<std::size_t>(r)] = key;
        text.push_back(dstd::String(width_of(key), 'x'));
    }
    const DataFrame frame = test_types::frame(
        {"key", "text"}, Series::flat_i64(keys.data(), WIDE_ROWS),
        Series::strings(text));
    const CapGuard cap(cap_with(256 * MIB));
    for (std::size_t room = 6 * MIB; room <= 12 * MIB; room += 2 * MIB) {
        CAPTURE(room);
        CHECK(dftu_utils_test::ok(
                  default_runtime()
                      .submit(count_in_order(
                          frame.lazy().memory_budget(4 * MIB).sort_by("key"),
                          room))
                      .get()) == WIDE_ROWS);
    }
}
