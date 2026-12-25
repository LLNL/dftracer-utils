// SPDX-License-Identifier: MIT
// A dictionary text column that holds few of its dictionary's entries, as a
// filter or a head leaves it: the results match the plain rows and the memory
// follows the rows.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/columns_match.h>
#include <dataframe/nullable_strings.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <random>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::live;
using dftu_utils_test::PeakSampler;

namespace {

using Cells = dstd::Vector<dstd::Optional<dstd::String>>;
using Rows = dstd::Vector<std::int64_t>;

struct Sample {
    Series column;
    Cells rows;
};

// `n` random rows over `used` of the `entries` entries (all when 0), where two
// entries in a row hold the same text, every 11th entry is null and every 7th
// row is null. With `bad_codes` some rows, null and not, hold a code outside
// the dictionary, which reads as null.
Sample sample(std::size_t n, std::size_t entries, bool bad_codes,
              std::size_t used = 0) {
    if (used == 0) used = entries;
    std::mt19937_64 rng(n * 31 + entries);
    Cells dict(entries);
    for (std::size_t j = 0; j < entries; ++j)
        if (j % 11 != 5)
            dict[j] = dstd::String(
                dstd::fmt<"name_{}_long_enough">((j / 2 * 7919) % entries));
    dstd::Vector<std::int32_t> codes(n);
    dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
    Cells rows(n);
    for (std::size_t i = 0; i < n; ++i) {
        const std::size_t code = rng() % used * (entries / used);
        codes[i] = static_cast<std::int32_t>(code);
        const bool bad = bad_codes && i % 5 == 3;
        if (bad) codes[i] = i % 2 ? -1 : static_cast<std::int32_t>(entries + i);
        if (i % 7 == 2) continue;
        valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        if (!bad) rows[i] = dict[code];
    }
    return {
        dictionary_from_codes(codes, strings_with_nulls(dict), valid.data()),
        std::move(rows)};
}

Rows sorted_rows(const Cells& rows, bool descending, bool nulls_last) {
    Rows order(rows.size());
    std::iota(order.begin(), order.end(), 0);
    dstd::stable_sort(order.begin(), order.end(),
                      [&](std::int64_t a, std::int64_t b) {
                          const auto& x = rows[static_cast<std::size_t>(a)];
                          const auto& y = rows[static_cast<std::size_t>(b)];
                          if (!x || !y)
                              return x.has_value() != y.has_value() &&
                                     x.has_value() == nulls_last;
                          return descending ? *y < *x : *x < *y;
                      });
    return order;
}

Rows ints_of(const Series& s) {
    const Series flat = s.materialize();
    return Rows(flat.data<std::int64_t>(),
                flat.data<std::int64_t>() + flat.length());
}

DataFrame frame_of(const Series& text) {
    Rows row(static_cast<std::size_t>(text.length()));
    std::iota(row.begin(), row.end(), 0);
    Rows bucket(row);
    for (std::int64_t& b : bucket) b %= 3;
    DataFrame df;
    df.names.emplace_back("s");
    df.columns.push_back(text.share());
    df.names.emplace_back("bucket");
    df.columns.push_back(Series::flat_i64(bucket.data(), text.length()));
    df.names.emplace_back("row");
    df.columns.push_back(Series::flat_i64(row.data(), text.length()));
    return df;
}

void check_order(const Series& text, const Cells& rows) {
    const DataFrame df = frame_of(text);
    const dstd::Vector<dstd::String> one{"s"}, two{"bucket", "s"};
    for (const bool descending : {false, true})
        for (const bool nulls_last : {false, true}) {
            CAPTURE(descending);
            CAPTURE(nulls_last);
            const Rows want = sorted_rows(rows, descending, nulls_last);
            CHECK(ints_of(argsort(text, descending, nulls_last)) == want);
            CHECK(ints_of(dftu_utils_test::ok(
                              df.sort_by_multi(one, descending, nulls_last))
                              .columns[2]) == want);
            Rows by_bucket;
            for (std::int64_t b = 0; b < 3; ++b)
                for (const std::int64_t r : want)
                    if (r % 3 == (descending ? 2 - b : b))
                        by_bucket.push_back(r);
            CHECK(ints_of(dftu_utils_test::ok(
                              df.sort_by_multi(two, descending, nulls_last))
                              .columns[2]) == by_bucket);
        }
}

dstd::Vector<GroupAgg> sums() {
    return {GroupAgg{Agg::Sum, "row", "total"}, GroupAgg{Agg::Count, "", "n"}};
}

// The most live bytes beyond those before 20 calls of `run`.
std::size_t peak_of(const dstd::Function<bool()>& run) {
    const std::size_t before = live();
    PeakSampler sampler;
    bool ok = true;
    for (int i = 0; i < 20; ++i) ok &= run();
    const std::size_t peak = sampler.stop();
    CHECK(ok);
    return peak - before;
}

// The groups of `df` in key order: each key, its rows' sum and their count.
DataFrame grouped(const DataFrame& df, dstd::Span<const dstd::String> keys) {
    return dftu_utils_test::ok(
        dftu_utils_test::ok(df.group_by(keys, sums())).sort_by_multi(keys));
}

// The first row where the text or Int64 columns of `a` and `b` differ, -1 when
// they do not.
std::int64_t first_difference(const DataFrame& a, const DataFrame& b) {
    for (std::size_t c = 0; c < b.columns.size(); ++c) {
        const Series x = a.columns[c].materialize();
        const Series y = b.columns[c].materialize();
        const bool text = y.type() == TypeId::String;
        for (std::int64_t i = 0; i < y.length(); ++i) {
            const bool null = y.is_null(i);
            if (x.is_null(i) != null) return i;
            if (null) continue;
            if (text ? x.string_at(i) != y.string_at(i)
                     : x.data<std::int64_t>()[i] != y.data<std::int64_t>()[i])
                return i;
        }
    }
    return -1;
}

constexpr std::size_t ENTRIES = 2000;
// Both sides of the two row counts at which the whole dictionary is read: a
// 16th of the entries, and half of them for a sort.
constexpr std::size_t ROW_COUNTS[] = {0, 1, 10, 124, 125, 999, 1000, 5000};

}  // namespace

TEST_CASE("a dictionary column sorts as its plain rows do") {
    for (const std::size_t n : ROW_COUNTS)
        for (const bool bad_codes : {false, true}) {
            CAPTURE(n);
            CAPTURE(bad_codes);
            const Sample s = sample(n, ENTRIES, bad_codes);
            CHECK(s.column.null_count() ==
                  std::count(s.rows.begin(), s.rows.end(), dstd::nullopt));
            check_order(s.column, s.rows);
        }
}

TEST_CASE("a slice and a filter of a dictionary column sort as their rows do") {
    const Sample s = sample(5000, ENTRIES, false);
    const Series part = s.column.slice(13, 57);
    REQUIRE(part.encoding() == Encoding::Dictionary);
    check_order(part, Cells(s.rows.begin() + 13, s.rows.begin() + 70));

    Rows keep;
    Cells kept;
    for (std::int64_t i = 0; i < 5000; i += 97) {
        keep.push_back(i);
        kept.push_back(s.rows[static_cast<std::size_t>(i)]);
    }
    const Series picked = s.column.take(keep);
    REQUIRE(picked.encoding() == Encoding::Dictionary);
    check_order(picked, kept);
}

TEST_CASE("text methods and grouping of a dictionary match the plain rows") {
    using test_types::check_same_cells;
    const Series wanted = Series::strings(dstd::Vector<dstd::String>{
        "name_3_long_enough", "name_40_long_enough", "name_1919_long_enough"});
    const dstd::Vector<dstd::String> one{"s"}, two{"bucket", "s"};
    for (const std::size_t n : ROW_COUNTS) {
        CAPTURE(n);
        const Sample s = sample(n, ENTRIES, false);
        const Series flat = strings_with_nulls(s.rows);
        const auto as_int = [](const Series& mask) {
            return mask.cast(TypeId::Int64);
        };
        check_same_cells(as_int(s.column.str_contains("_1")),
                         as_int(flat.str_contains("_1")));
        check_same_cells(as_int(s.column.is_in(wanted)),
                         as_int(flat.is_in(wanted)));
        check_same_cells(s.column.str_len_bytes(), flat.str_len_bytes());
        CHECK(s.column.nunique() == flat.nunique());

        const DataFrame df = frame_of(s.column), plain = frame_of(flat);
        for (const auto* keys : {&one, &two}) {
            const DataFrame got = grouped(df, *keys);
            const DataFrame want = grouped(plain, *keys);
            REQUIRE(got.num_rows() == want.num_rows());
            CHECK(first_difference(got, want) == -1);
        }
        const DataFrame got = dftu_utils_test::ok(df.unique(one));
        const DataFrame want = dftu_utils_test::ok(plain.unique(one));
        REQUIRE(got.num_rows() == want.num_rows());
        check_same_cells(got.columns[0], want.columns[0]);
        check_same_cells(got.columns[2], want.columns[2]);
    }
}

TEST_CASE("a text method reads each used entry of a large dictionary once") {
    for (const std::size_t used : {std::size_t{1}, std::size_t{10}, ENTRIES})
        for (const std::size_t n : {std::size_t{1}, std::size_t{124}}) {
            CAPTURE(used);
            CAPTURE(n);
            const Sample s = sample(n, ENTRIES, false, used);
            const Series flat = strings_with_nulls(s.rows);
            const auto* codes = reinterpret_cast<const std::int32_t*>(
                s.column.handle()->data.data());
            dstd::Vector<std::int32_t> read;
            for (std::size_t i = 0; i < n; ++i)
                if (s.rows[i]) read.push_back(codes[i]);
            std::sort(read.begin(), read.end());
            const auto wanted =
                std::unique(read.begin(), read.end()) - read.begin();

            std::atomic<std::int64_t> calls{0};
            const auto odd = [&](dstd::StringView t) {
                calls.fetch_add(1, std::memory_order_relaxed);
                return t.size() % 2 != 0;
            };
            const Series mask{string_mask(s.column.handle(), odd)};
            CHECK(calls.exchange(0) == wanted);
            const Series sizes{string_int64(s.column.handle(), odd)};
            CHECK(calls.exchange(0) == wanted);
            using test_types::check_same_cells;
            check_same_cells(
                mask.cast(TypeId::Int64),
                Series{string_mask(flat.handle(), odd)}.cast(TypeId::Int64));
            check_same_cells(sizes, Series{string_int64(flat.handle(), odd)});
        }
}

TEST_CASE("a text method gives false for a code with no entry") {
    const dstd::Vector<dstd::String> dict(ENTRIES, "text");
    const dstd::Vector<std::int32_t> codes{0, -1, 7, 1 << 30, 7};
    const Series column =
        dictionary_from_codes(codes, Series::strings(dict), nullptr);
    const Series wanted = Series::strings(dstd::Vector<dstd::String>{"text"});
    for (const Series& got :
         {column.str_contains("ex"), column.is_in(wanted),
          Series{string_int64(column.handle(),
                              [](dstd::StringView) { return 1; })}})
        CHECK(ints_of(got.cast(TypeId::Int64)) == Rows{1, 0, 1, 0, 1});
}

TEST_CASE("a group-by looks up each used entry of a large dictionary once") {
    constexpr std::size_t N = 12000;
    constexpr std::size_t MANY = 200000;
    dstd::Vector<dstd::String> dict(MANY);
    for (std::size_t j = 0; j < MANY; ++j)
        dict[j] = dstd::String(dstd::fmt<"name_{}_long_enough">(j));
    const Series values = Series::strings(dict);
    for (const std::size_t used : {std::size_t{1}, std::size_t{10}}) {
        CAPTURE(used);
        dstd::Vector<std::int32_t> codes(N);
        for (std::size_t i = 0; i < N; ++i)
            codes[i] = static_cast<std::int32_t>(i % used * 1000);
        const DataFrame df =
            frame_of(dictionary_from_codes(codes, values.share(), nullptr));
        const dstd::Vector<dstd::String> one{"s"};
        const std::uint64_t before = agg_group_lookups();
        const DataFrame got = dftu_utils_test::ok(df.group_by(one, sums()));
        CHECK(agg_group_lookups() - before == used);
        CHECK(got.num_rows() == static_cast<std::int64_t>(used));
    }
}

TEST_CASE("a group-by keeps empty text apart from a null entry") {
    for (const std::size_t entries : {std::size_t{4}, ENTRIES}) {
        CAPTURE(entries);
        Cells dict(entries, dstd::String());
        dict[1] = dstd::nullopt;
        const dstd::Vector<std::int32_t> codes{1, 0, 2, 1, 3};
        const DataFrame got = dftu_utils_test::ok(
            frame_of(
                dictionary_from_codes(codes, strings_with_nulls(dict), nullptr))
                .group_by("s", sums()));
        REQUIRE(got.num_rows() == 2);
        CHECK(got.columns[0].is_null(0));
        CHECK_FALSE(got.columns[0].is_null(1));
        CHECK(ints_of(got.columns[1]) == Rows{3, 7});
    }
}

TEST_CASE("a group-by reads parts of a column over a larger dictionary") {
    // A part of the rows is few next to the dictionary, the whole is not. With
    // few groups a part can start past row 0.
    constexpr std::size_t N = 200000;
    const dstd::Vector<dstd::String> one{"s"}, two{"bucket", "s"};
    for (const std::size_t used : {std::size_t{10}, N}) {
        CAPTURE(used);
        const Sample s = sample(N, N, false, used);
        const DataFrame df = frame_of(s.column);
        const DataFrame plain = frame_of(strings_with_nulls(s.rows));
        for (const auto* keys : {&one, &two}) {
            const DataFrame got = grouped(df, *keys);
            const DataFrame want = grouped(plain, *keys);
            REQUIRE(got.num_rows() == want.num_rows());
            CHECK(first_difference(got, want) == -1);
        }
    }
}

TEST_CASE(
    "a packed group-by reads parts of a column over a larger dictionary") {
    constexpr std::size_t N = (std::size_t{17} << 16) + 100;
    dstd::Vector<dstd::String> dict(N);
    dstd::Vector<dstd::StringView> rows(N);
    dstd::Vector<std::int32_t> codes(N);
    for (std::size_t j = 0; j < N; ++j)
        dict[j] = dstd::String(dstd::fmt<"k{}">(j / 2));
    std::mt19937_64 rng(3);
    for (std::size_t i = 0; i < N; ++i) {
        codes[i] = static_cast<std::int32_t>(rng() % N);
        rows[i] = dict[static_cast<std::size_t>(codes[i])];
    }
    const DataFrame df =
        frame_of(dictionary_from_codes(codes, Series::strings(dict), nullptr));
    const DataFrame plain = frame_of(Series::strings(rows));
    const dstd::Vector<dstd::String> one{"s"};
    const std::uint64_t before = agg_packed_runs();
    const DataFrame got = grouped(df, one);
    REQUIRE(agg_packed_runs() == before + 1);
    const DataFrame want = grouped(plain, one);
    REQUIRE(got.num_rows() == want.num_rows());
    CHECK(first_difference(got, want) == -1);
}

TEST_CASE("few rows over a large dictionary take memory by row") {
    constexpr std::size_t MANY = 200000;
    constexpr std::size_t MOST = 32 << 10;
    const Sample s = sample(10, MANY, false);
    const DataFrame df = frame_of(s.column);
    const dstd::Vector<dstd::String> one{"s"}, two{"bucket", "s"};
    CHECK(peak_of([&] { return argsort(s.column, false).valid(); }) < MOST);
    CHECK(peak_of([&] { return s.column.rank(RankMethod::Average).valid(); }) <
          MOST);
    CHECK(peak_of([&] { return df.sort_by("s").has_value(); }) < MOST);
    CHECK(peak_of([&] { return df.sort_by_multi(one).has_value(); }) < MOST);
    CHECK(peak_of([&] { return df.sort_by_multi(two).has_value(); }) < MOST);
    CHECK(peak_of([&] { return s.column.str_contains("_1").valid(); }) < MOST);
    CHECK(peak_of([&] { return s.column.str_len_bytes().valid(); }) < MOST);
    CHECK(peak_of([&] { return s.column.is_in(s.column).valid(); }) < MOST);
    CHECK(peak_of([&] { return df.group_by(one, sums()).has_value(); }) < MOST);
    CHECK(peak_of([&] { return df.group_by(two, sums()).has_value(); }) < MOST);

    // The same reading of a sort that uses the whole dictionary.
    const Sample all = sample(MANY, MANY, false);
    CHECK(peak_of([&] { return argsort(all.column, false).valid(); }) >
          MANY * sizeof(dstd::StringView));
}
