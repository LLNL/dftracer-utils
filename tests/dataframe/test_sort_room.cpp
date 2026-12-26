// SPDX-License-Identifier: MIT
// A sort that merges its runs under a hard cap gives smaller blocks when other
// work takes the memory that was free as the merge began.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/ints_series.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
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
#include <numeric>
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

TEST_CASE(
    "eager sort spills rows larger than its room and keeps ties in order") {
    default_runtime();
    constexpr std::size_t BUDGET = 8 * MIB;
    constexpr std::size_t N = 1 << 20;
    dstd::Vector<std::int64_t> a(N), b(N), row(N);
    dstd::Vector<std::uint8_t> valid(N), valid_b(N);
    for (std::size_t i = 0; i < N; ++i) {
        a[i] = static_cast<std::int64_t>(i * STEP % 97);
        b[i] = static_cast<std::int64_t>(i % 29);
        valid[i] = i % 11 != 0;
        valid_b[i] = i % 7 != 0;
        row[i] = static_cast<std::int64_t>(i);
    }
    const DataFrame frame = test_types::frame({"a", "b", "row"}, ints(a, valid),
                                              ints(b, valid_b), ints(row));
    const dstd::String keys[] = {"a", "b"};
    const dstd::Vector<std::uint8_t> desc{1, 0};
    const dstd::Vector<std::uint8_t> last{0, 1};
    const auto sort = [&](bool multi) {
        return multi ? frame.sort_by_multi(keys, desc, last)
                     : frame.sort_by("a", false, true);
    };
    for (const bool multi : {false, true}) {
        CAPTURE(multi);
        const DataFrame want = dftu_utils_test::ok(sort(multi));
        DataFrame got;
        {
            const ConfigGuard limit(CapGuard::with(
                multi ? cap_with(20 * MIB) : 0, multi ? 0 : BUDGET));
            const std::size_t peak = dftu_utils_test::peak_of(
                [&] { got = dftu_utils_test::ok(sort(multi)); });
            MESSAGE("eager sort peak bytes " << peak);
            CHECK(peak <= (multi ? 20 * MIB : 2 * BUDGET));
        }
        REQUIRE(got.names == want.names);
        REQUIRE(got.num_rows() == want.num_rows());
        const Series ids = got.column("row").materialize();
        const Series expected = want.column("row").materialize();
        std::size_t wrong = 0;
        for (std::size_t i = 0; i < N; ++i)
            wrong +=
                ids.data<std::int64_t>()[i] != expected.data<std::int64_t>()[i];
        CHECK(wrong == 0);
    }
}

TEST_CASE("a spilled sort keeps each encoding's values and dictionary order") {
    default_runtime();
    constexpr std::size_t N = 4096;
    dstd::Vector<std::int64_t> row(N);
    test_types::Cells text(N);
    for (std::size_t i = 0; i < N; ++i) {
        row[i] = static_cast<std::int64_t>(i * STEP % N);
        if (i % 7) text[i] = i % 2 ? "z" : "a";
    }
    Series same = ints({4});
    same.handle()->encoding = Encoding::Constant;
    same.handle()->length = N;
    dstd::Vector<Series> chunks;
    chunks.push_back(ints({1, 2}));
    chunks.push_back(ints(dstd::Vector<std::int64_t>(N - 2, 0)));
    const auto df = test_types::frame(
        {"flat", "same", "dict", "sel", "view", "chunks"}, ints(row),
        std::move(same), test_types::make_string(text).dictionary_encode(),
        selection_over(ints(row), row),
        test_types::make_joined_views<TypeId::String>(text),
        dftu_utils_test::ok(chunked_column(std::move(chunks))));
    const dstd::String keys[] = {"dict", "flat"};
    for (std::size_t k = 0; k <= df.columns.size(); ++k) {
        CAPTURE(k);
        const auto sort = [&] {
            return k == df.columns.size() ? df.sort_by_multi(keys, true, false)
                                          : df.sort_by(df.names[k]);
        };
        const auto want = dftu_utils_test::ok(sort());
        const ConfigGuard limit(CapGuard::with(0, 64 * 1024));
        const auto got = dftu_utils_test::ok(sort());
        test_types::check_cell_texts(got, want);
        for (std::size_t i = 0; i < df.columns.size(); ++i) {
            CHECK(got.columns[i].type() == want.columns[i].type());
        }
        const auto* cat = got.columns[2].handle();
        for (int j = 0; j < dftu_series_chunk_count(cat); ++j) {
            const Series part{dftu_series_chunk(cat, j)};
            CHECK(part.encoding() == Encoding::Dictionary);
            CHECK(part.handle()->child() == df.columns[2].handle()->child());
        }
        // The chunks of this result are the input of a second sort.
        const auto again = dftu_utils_test::ok(got.sort_by("flat"));
        const auto* twice = again.columns[2].handle();
        for (int j = 0; j < dftu_series_chunk_count(twice); ++j)
            CHECK(Series{dftu_series_chunk(twice, j)}.encoding() ==
                  Encoding::Dictionary);
        test_types::check_cell_texts(again,
                                     dftu_utils_test::ok(df.sort_by("flat")));
    }
}

TEST_CASE("a spilled eager sort treats repeated names and __rest as data") {
    default_runtime();
    dstd::Vector<std::int64_t> row(4096);
    for (std::size_t i = 0; i < row.size(); ++i)
        row[i] = static_cast<std::int64_t>(i);
    dstd::Vector<Series> fields;
    fields.push_back(ints(dstd::Vector<std::int64_t>(row.size(), 5)));
    fields.push_back(ints(row));
    const auto df = test_types::frame(
        {"x", "x", "__rest", "pair"}, ints(row),
        ints(dstd::Vector<std::int64_t>(row.size(), 3)), ints(row),
        Series::structs({"f", "f"}, std::move(fields)));
    const auto want = dftu_utils_test::ok(df.sort_by("x", true));
    const ConfigGuard limit(CapGuard::with(0, 64 * 1024));
    const auto got = dftu_utils_test::ok(df.sort_by("x", true));
    REQUIRE(got.names == want.names);
    test_types::check_cell_texts(got, want);
    const Series pair = got.columns[3].materialize();
    REQUIRE(pair.num_children() == 2);
    CHECK(pair.field_name(1) == "f");
    CHECK(test_types::ints(pair.child(1).materialize()) ==
          test_types::ints(want.columns[0].materialize()));
}

TEST_CASE("a spilled eager sort keeps the dictionaries in nested columns") {
    default_runtime();
    constexpr std::size_t N = 4096;
    dstd::Vector<std::int64_t> row(N);
    dstd::Vector<std::int32_t> codes(N), offsets(N + 1);
    std::iota(offsets.begin(), offsets.end(), 0);
    for (std::size_t i = 0; i < N; ++i) {
        row[i] = static_cast<std::int64_t>(i * STEP % N);
        codes[i] = static_cast<std::int32_t>(i % 2);
    }
    const Series text = dictionary_from_codes(
        codes, test_types::make_string({"a", "b"}), nullptr);
    const Series other = dictionary_from_codes(
        codes, test_types::make_string({"b", "c"}), nullptr);
    const auto chunks = [](const Series& a, const Series& b) {
        dstd::Vector<Series> parts;
        parts.push_back(a.share());
        parts.push_back(b.share());
        return dftu_utils_test::ok(chunked_column(std::move(parts)));
    };
    const auto frame_of = [&](const Series& leaf) {
        dstd::Vector<Series> fields;
        fields.push_back(ints(row));
        fields.push_back(leaf.share());
        return test_types::frame(
            {"row", "pair", "list"}, ints(row),
            Series::structs({"n", "text"}, std::move(fields)),
            Series::list(offsets, leaf.share()));
    };
    auto df = frame_of(text);
    const auto add_chunks = [&](const DataFrame& more) {
        for (std::size_t c = 0; c < df.columns.size(); ++c)
            df.columns[c] = chunks(df.columns[c], more.columns[c]);
    };
    bool has_one_dictionary = true;
    SUBCASE("whole columns") {}
    SUBCASE("chunks over one dictionary") { add_chunks(frame_of(text)); }
    SUBCASE("chunks over two dictionaries") {
        has_one_dictionary = false;
        add_chunks(frame_of(other));
    }
    SUBCASE("a child in chunks") {
        has_one_dictionary = false;
        df = frame_of(chunks(text.slice(0, N / 4), other.slice(0, 3 * N / 4)));
    }
    SUBCASE("a field beside one that has two dictionaries of numbers") {
        const auto with_numbers = [&](std::int64_t from) {
            DataFrame out = frame_of(text);
            const Series& pair = out.columns[1];
            dstd::Vector<Series> both;
            both.push_back(dftu_utils_test::ok(
                dictionary_of(Series::flat(TypeId::Int32, codes.data(), N),
                              ints({from, from + 1}))));
            both.push_back(pair.child(1));
            out.columns[1] = Series::structs({"n", "text"}, std::move(both));
            return out;
        };
        df = with_numbers(10);
        add_chunks(with_numbers(20));
    }
    const auto want = dftu_utils_test::ok(df.sort_by("row"));
    const ConfigGuard limit(CapGuard::with(0, 64 * 1024));
    const auto got = dftu_utils_test::ok(df.sort_by("row"));
    test_types::check_cell_texts(got, want);
    REQUIRE(got.columns[1].handle()->is_chunked());
    for (const std::size_t c : {std::size_t{1}, std::size_t{2}})
        for (const auto& chunk : got.columns[c].handle()->nested) {
            const auto& field = *chunk.series->nested.back().series;
            CHECK(field.encoding == Encoding::Dictionary);
            if (has_one_dictionary)
                CHECK(field.child() == text.handle()->child());
        }
}

TEST_CASE("a spilled eager sort joins only the used part of a list child") {
    if (memory::config().backend == memory::Backend::System) return;
    default_runtime();
    constexpr std::size_t N = 65536;
    constexpr std::size_t KEPT = 8 * MIB;
    dstd::Vector<std::int64_t> row(2 * N);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    const dstd::Vector<std::int32_t> codes(KEPT, 1);
    dstd::Vector<std::int32_t> offsets(N + 1);
    std::iota(offsets.begin(), offsets.end(), 1000);
    dstd::Vector<Series> parts;
    for (const char* last : {"b", "c"})
        parts.push_back(Series::list(
            offsets,
            dictionary_from_codes(codes, test_types::make_string({"a", last}),
                                  nullptr)));
    const auto df = test_types::frame(
        {"row", "list"}, ints(row),
        dftu_utils_test::ok(chunked_column(std::move(parts))));
    DataFrame got;
    const ConfigGuard limit(CapGuard::with(0, 4 * MIB));
    const auto peak = dftu_utils_test::peak_of(
        [&] { got = dftu_utils_test::ok(df.sort_by("row", true)); });
    CAPTURE(peak);
    CHECK(peak < KEPT);
    const auto* list = got.columns[1].handle();
    REQUIRE(list->is_chunked());
    CHECK(list->nested.front().series->child()->encoding ==
          Encoding::Dictionary);
    const Series rows = got.columns[1].materialize();
    CHECK(rows.child(0).string_at(0) == "c");
    CHECK(rows.child(0).string_at(2 * N - 1) == "b");
}

TEST_CASE("a spilled eager sort keeps lists of labels beside lists of text") {
    default_runtime();
    constexpr std::size_t N = 4096;
    dstd::Vector<std::int64_t> row(2 * N);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    dstd::Vector<std::int32_t> codes(N + 1), offsets(N + 1);
    std::iota(offsets.begin(), offsets.end(), 1);
    offsets.back() = N;
    for (std::size_t i = 0; i <= N; ++i)
        codes[i] = static_cast<std::int32_t>(i % 3);
    const Series values = test_types::make_string({"a", "b", "c"});
    const Series labels = dictionary_from_codes(codes, values.share(), nullptr);
    dstd::Vector<Series> parts;
    parts.push_back(Series::list(offsets, labels.share()));
    parts.push_back(Series::list(offsets, labels.materialize()));
    const auto df = test_types::frame(
        {"row", "list"}, ints(row),
        dftu_utils_test::ok(chunked_column(std::move(parts))));
    const auto want = dftu_utils_test::ok(df.sort_by("row", true));
    const ConfigGuard limit(CapGuard::with(0, 64 * 1024));
    test_types::check_cell_texts(dftu_utils_test::ok(df.sort_by("row", true)),
                                 want);
}

TEST_CASE("a spilled eager sort takes no codes for unused structs of a list") {
    if (memory::config().backend == memory::Backend::System) return;
    default_runtime();
    constexpr std::size_t N = 65536;
    constexpr std::size_t KEPT = 8 * MIB;
    dstd::Vector<std::int64_t> row(2 * N);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    const dstd::Vector<std::int32_t> codes(KEPT, 1);
    dstd::Vector<std::int32_t> offsets(N + 1);
    std::iota(offsets.begin(), offsets.end(), 1000);
    const auto labels = [&](dstd::StringView last) {
        return dictionary_from_codes(
            codes, test_types::make_string({"a", dstd::String(last)}), nullptr);
    };
    const auto list_of = [&](Series label) {
        dstd::Vector<Series> fields;
        fields.push_back(std::move(label));
        return Series::list(offsets,
                            Series::structs({"label"}, std::move(fields)));
    };
    dstd::Vector<Series> parts;
    parts.push_back(labels("b"));
    parts.push_back(labels("c"));
    Series list;
    SUBCASE("two chunks of lists") {
        for (Series& part : parts) part = list_of(std::move(part));
        list = dftu_utils_test::ok(chunked_column(std::move(parts)));
    }
    SUBCASE("one list over a field in chunks") {
        list = list_of(dftu_utils_test::ok(chunked_column(std::move(parts))));
        row.resize(N);
    }
    const auto df =
        test_types::frame({"row", "list"}, ints(row), std::move(list));
    const auto want = dftu_utils_test::ok(df.sort_by("row", true));
    DataFrame got;
    const ConfigGuard limit(CapGuard::with(0, 4 * MIB));
    const auto peak = dftu_utils_test::peak_of(
        [&] { got = dftu_utils_test::ok(df.sort_by("row", true)); });
    CAPTURE(peak);
    CHECK(peak < 3 * KEPT);
    test_types::check_cell_texts(got.head(8), want.head(8));
}

TEST_CASE("a spilled eager sort does not copy the text of a chunked field") {
    if (memory::config().backend == memory::Backend::System) return;
    default_runtime();
    constexpr std::size_t N = 65536;
    dstd::Vector<std::int64_t> row(2 * N);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    const dstd::String text(16 * MIB, 't');
    const Series label =
        dictionary_from_codes(dstd::Vector<std::int32_t>(2 * N, 1),
                              test_types::make_joined_views<TypeId::String>(
                                  test_types::Cells{text, "u"}),
                              nullptr);
    dstd::Vector<Series> parts;
    parts.push_back(label.slice(0, N));
    parts.push_back(label.slice(N, N));
    dstd::Vector<Series> fields;
    fields.push_back(dftu_utils_test::ok(chunked_column(std::move(parts))));
    const auto df =
        test_types::frame({"row", "pair"}, ints(row),
                          Series::structs({"label"}, std::move(fields)));
    const auto& field = *df.columns[1].handle()->nested[0].series;
    REQUIRE(field.is_chunked());
    REQUIRE(field.nested[0].series->child()->encoding == Encoding::View);
    DataFrame got;
    const ConfigGuard limit(CapGuard::with(0, 1 * MIB));
    const auto peak = dftu_utils_test::peak_of(
        [&] { got = dftu_utils_test::ok(df.sort_by("row", true)); });
    CAPTURE(peak);
    CHECK(peak < text.size());
    const Series sorted = got.columns[1].materialize().child(0);
    CHECK(sorted.string_at(2 * N - 1) == "u");
}

TEST_CASE("an eager sort of views over one text larger than its budget") {
    if (memory::config().backend == memory::Backend::System) return;
    default_runtime();
    std::size_t n = 32768, text_size = 8 * MIB, room = 12 * MIB, soft = MIB;
    SUBCASE("a row passes the budget") {}
    SUBCASE("a write of a row passes the budget") {
        n = 262144;
        SUBCASE("as two copies") { text_size = 6 * MIB; }
        SUBCASE("as four copies") { text_size = 3 * MIB; }
        room = 8 * MIB;
        soft = 0;
    }
    const dstd::String text(text_size, 't');
    dstd::Vector<std::int64_t> row(n);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    const auto df =
        test_types::frame({"row", "text"}, ints(row),
                          test_types::make_joined_views<TypeId::String>(
                              test_types::Cells{text, "u"})
                              .take(dstd::Vector<std::int64_t>(n, 0)));
    const ConfigGuard limit(CapGuard::with(cap_with(room), soft));
    const auto got = dftu_utils_test::ok(df.sort_by("row", true));
    const auto rows = static_cast<std::int64_t>(n);
    REQUIRE(got.num_rows() == rows);
    CHECK(got.columns[0].materialize().data<std::int64_t>()[0] == rows - 1);
    CHECK(got.columns[1].string_at(rows - 1).size() == text.size());
}

TEST_CASE("a spilled part keeps repeated long strings compact") {
    constexpr std::size_t N = 65536;
    constexpr std::size_t BUDGET = 128 * 1024;
    const dstd::String a(1024, 'a'), b(1024, 'b');
    dstd::Vector<std::int32_t> codes(N);
    for (std::size_t i = 0; i < N; ++i) codes[i] = i % 2;
    dstd::Vector<std::int64_t> at(codes.begin(), codes.end());
    Series same = test_types::make_string({b});
    same.handle()->encoding = Encoding::Constant;
    same.handle()->length = N;
    auto df = test_types::frame(
        {"dict", "same", "views"},
        dictionary_from_codes(codes, test_types::make_string({a, b}), nullptr),
        std::move(same),
        test_types::make_joined_views<TypeId::String>(test_types::Cells{a, b})
            .take(at));
    bool has_nulls = false;
    SUBCASE("each encoding") {}
    SUBCASE("a filter over views with null rows") {
        has_nulls = true;
        std::iota(at.begin(), at.end(), std::int64_t{0});
        // The rows change, but not the text of a row.
        for (std::size_t i = 0; i < N; ++i) at[i] ^= 2;
        const dstd::Vector<std::uint8_t> valid(N / 8, 0x7F);
        df.columns[2] = selection_over(df.columns[2], at);
        test_types::set_validity(df.columns[2].handle(), valid.data(), N);
    }
    DataFrame got;
    const auto peak = dftu_utils_test::peak_of([&] {
        got = test_types::run(df.lazy().memory_budget(BUDGET).collect(N));
    });
    MESSAGE("repeated text peak " << peak);
    CHECK(peak <= 2 * BUDGET);
    REQUIRE(got.num_rows() == N);
    CHECK(got.columns[0].encoding() == Encoding::Dictionary);
    CHECK(got.columns[1].encoding() == Encoding::Constant);
    for (std::size_t i = 0; i < N; ++i) {
        REQUIRE(got.columns[0].string_at(i) == (i % 2 ? b : a));
        REQUIRE(got.columns[1].string_at(i) == b);
        const bool is_null = has_nulls && i % 8 == 7;
        REQUIRE(got.columns[2].is_null(i) == is_null);
        if (!is_null) REQUIRE(got.columns[2].string_at(i) == (i % 2 ? b : a));
    }
}

TEST_CASE("a spilled sort writes repeated long strings in small batches") {
    default_runtime();
    constexpr std::size_t N = 65536;
    constexpr std::size_t BUDGET = MIB;
    const dstd::String text(4096, 't');
    dstd::Vector<std::int64_t> row(N);
    std::iota(row.begin(), row.end(), std::int64_t{0});
    const auto df =
        test_types::frame({"row", "text"}, ints(row),
                          test_types::make_joined_views<TypeId::String>(
                              test_types::Cells{text, text})
                              .take(dstd::Vector<std::int64_t>(N, 0)));
    const ConfigGuard limit(CapGuard::with(0, BUDGET));
    DataFrame got;
    const auto peak = dftu_utils_test::peak_of(
        [&] { got = dftu_utils_test::ok(df.sort_by("row", true)); });
    MESSAGE("repeated long text peak " << peak);
    CHECK(peak <= 8 * BUDGET);
    REQUIRE(got.num_rows() == N);
    const Series ids = got.columns[0].materialize();
    for (std::size_t i = 0; i < N; ++i) {
        REQUIRE(ids.data<std::int64_t>()[i] ==
                static_cast<std::int64_t>(N - 1 - i));
        REQUIRE(got.columns[1].string_at(i) == text);
    }
}

TEST_CASE("a spilled dictionary key sorts long values without expanding them") {
    constexpr std::size_t N = 1'000'000;
    dstd::Vector<dstd::String> labels;
    for (char c = 'z'; c > 'p'; --c) labels.emplace_back(1024, c);
    dstd::Vector<std::int32_t> codes(N);
    for (std::size_t i = 0; i < N; ++i)
        codes[i] = static_cast<std::int32_t>(i % 10);
    const auto df = test_types::frame(
        {"c"}, dictionary_from_codes(codes, Series::strings(labels), nullptr));
    default_runtime();
    const ConfigGuard limit(CapGuard::with(0, 8 * MIB));
    DataFrame got;
    const auto peak = dftu_utils_test::peak_of(
        [&] { got = dftu_utils_test::ok(df.sort_by("c")); });
    MESSAGE("dictionary key peak " << peak);
    CHECK(peak <= 16 * MIB);
    REQUIRE(got.num_rows() == N);
    for (std::size_t i = 0; i < N; ++i)
        REQUIRE(got.columns[0].string_at(i) == labels[9 - i / (N / 10)]);
}

TEST_CASE("a spilled sort ranks only the dictionary entries that rows use") {
    default_runtime();
    constexpr std::size_t BUDGET = 8 * MIB;
    constexpr std::size_t N = 1 << 18;
    dstd::Vector<dstd::StringView> entries(1 << 20, "no row");
    entries[0] = "z";
    entries[1] = "a";
    dstd::Vector<std::int32_t> codes(N);
    dstd::Vector<std::int64_t> row(N);
    dstd::Vector<std::uint8_t> valid(N);
    for (std::size_t i = 0; i < N; ++i) {
        codes[i] = static_cast<std::int32_t>(i % 2);
        row[i] = static_cast<std::int64_t>(i);
        valid[i] = i % 7 != 0;
    }
    const auto df = test_types::frame(
        {"c", "row"},
        dictionary_from_codes(codes, Series::strings(entries),
                              test_types::bits_of(valid).data()),
        ints(row));
    for (const bool nulls_last : {false, true}) {
        const auto sort = [&] {
            return dftu_utils_test::ok(df.sort_by("c", nulls_last, nulls_last));
        };
        const DataFrame want = sort();
        const ConfigGuard limit(CapGuard::with(0, BUDGET));
        DataFrame got;
        const auto peak = dftu_utils_test::peak_of([&] { got = sort(); });
        MESSAGE("few entries peak " << peak);
        CHECK(peak <= 2 * BUDGET);
        CHECK(test_types::ints(got.columns[1].materialize()) ==
              test_types::ints(want.columns[1].materialize()));
    }
}
