// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/reduce_simd.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <utility>

using namespace dftracer::utils;

namespace {

dataframe::Series i64(dstd::Vector<std::int64_t> v) {
    return dataframe::Series::flat_i64(v.data(),
                                       static_cast<std::int64_t>(v.size()));
}

// A Bool column; `valid` (when non-empty) marks the non-null slots.
dataframe::Series bools(std::initializer_list<bool> v,
                        std::initializer_list<bool> valid = {}) {
    const std::size_t nbytes = (v.size() + 7) / 8;
    dstd::Vector<std::uint8_t> bits(nbytes, 0);
    dstd::Vector<std::uint8_t> vbits(nbytes, 0);
    for (std::size_t i = 0; i < v.size(); ++i) {
        if (v.begin()[i])
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        if (valid.size() == 0 || valid.begin()[i])
            vbits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    return dataframe::Series::flat(dataframe::TypeId::Bool, bits.data(),
                                   static_cast<std::int64_t>(v.size()),
                                   valid.size() == 0 ? nullptr : vbits.data());
}

dataframe::Series strs(std::initializer_list<dstd::StringView> v,
                       std::initializer_list<bool> valid = {}) {
    dstd::Vector<std::uint8_t> vbits((v.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < v.size(); ++i)
        if (valid.size() == 0 || valid.begin()[i])
            vbits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return dataframe::Series::strings(
        dstd::Span<const dstd::StringView>(v.begin(), v.size()),
        valid.size() == 0 ? nullptr : vbits.data());
}

dataframe::Series timestamps(std::initializer_list<std::int64_t> v) {
    return dataframe::Series::flat(dataframe::TypeId::Timestamp, v.begin(),
                                   static_cast<std::int64_t>(v.size()));
}

dstd::String error_text(dftu_scalar s) {
    REQUIRE(s.kind == DFTU_SCALAR_TAG_ERR);
    REQUIRE(s.value.err != nullptr);
    REQUIRE(s.value.err->message != nullptr);
    return s.value.err->message;
}

bool names(dstd::StringView text, dstd::StringView a, dstd::StringView b) {
    return text.find(a) != dstd::StringView::npos &&
           text.find(b) != dstd::StringView::npos;
}

}  // namespace

TEST_CASE("a bool column counts true values") {
    dataframe::Series flag = bools({true, false, true, true});
    CHECK(dftu_utils_test::ok(flag.sum()).i64() == 3);
    CHECK(dftu_utils_test::ok(flag.mean()) == doctest::Approx(0.75));
    CHECK(dftu_utils_test::ok(flag.min()).i64() == 0);
    CHECK(dftu_utils_test::ok(flag.max()).i64() == 1);

    // Nulls are skipped, as for numbers.
    dataframe::Series with_null =
        bools({true, true, false}, {true, false, true});
    CHECK(dftu_utils_test::ok(with_null.sum()).i64() == 1);
    CHECK(dftu_utils_test::ok(with_null.mean()) == doctest::Approx(0.5));
}

TEST_CASE("a comparison mask reduces the same way") {
    dataframe::Series x = i64({1, 2, 3, 4});
    dataframe::Series mask = x > 2;
    CHECK(dftu_utils_test::ok(mask.sum()).i64() == 2);
}

TEST_CASE("a bool reduction agrees with the group-by sum") {
    const std::int64_t expected =
        dftu_utils_test::ok(bools({true, false, true, true}).sum()).i64();
    dataframe::DataFrame df;
    df.names = dstd::make_shared_strings({"k", "flag"});
    df.columns.push_back(i64({7, 7, 7, 7}));
    df.columns.push_back(bools({true, false, true, true}));
    dataframe::DataFrame g = dftu_utils_test::ok(df.group_by(
        "k", dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                 {dataframe::GroupAgg{dataframe::Agg::Sum, "flag", "total"}})));
    REQUIRE(g.num_rows() == 1);
    CHECK(g.column("total").data<std::int64_t>()[0] == expected);
}

TEST_CASE("min and max of a string column are the bytewise extremes") {
    dataframe::Series s = strs({"b", "a", "d", "c"});
    CHECK(dftu_utils_test::ok(s.min()).str() == "a");
    CHECK(dftu_utils_test::ok(s.max()).str() == "d");

    dataframe::Series with_null = strs({"zz", "a", "q"}, {true, false, true});
    CHECK(dftu_utils_test::ok(with_null.min()).str() == "q");
    CHECK(dftu_utils_test::ok(with_null.max()).str() == "zz");

    dataframe::Series none = strs({"x", "y"}, {false, false});
    CHECK(dftu_utils_test::ok(none.min()).str().empty());
    CHECK(dftu_utils_test::ok(none.max()).str().empty());
}

TEST_CASE("sum and mean of a string column are refused") {
    dataframe::Series s = strs({"a", "b"});
    const dftu_scalar r = dftu_series_reduce(s.handle(), DFTU_REDUCE_SUM);
    CHECK(names(error_text(r), "sum", "string"));
    dftu_utils_test::expect_error(
        s.sum(), dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        s.mean(), dftracer::utils::common::ErrorCode::InvalidArgument);

    // A string column with no valid value is still refused for sum and mean.
    dataframe::Series none = strs({"x"}, {false});
    dftu_utils_test::expect_error(
        none.sum(), dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        none.mean(), dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("the refusal names the reduction and the type") {
    dataframe::Series s = strs({"a"});
    const auto r = s.sum();
    REQUIRE(!r.has_value());
    CHECK(names(r.error().c_str(), "sum", "string"));
}

TEST_CASE("sum of a timestamp column is refused, max still works") {
    dataframe::Series t = timestamps({30, 10, 20});
    const dftu_scalar r = dftu_series_reduce(t.handle(), DFTU_REDUCE_SUM);
    CHECK(names(error_text(r), "sum", "timestamp"));
    dftu_utils_test::expect_error(
        t.sum(), dftracer::utils::common::ErrorCode::InvalidArgument);
    CHECK(dftu_utils_test::ok(t.max()).i64() == 30);
    CHECK(dftu_utils_test::ok(t.min()).i64() == 10);
}

TEST_CASE("a code that is not sum, min or max is refused") {
    dataframe::Series x = i64({1, 2, 3});
    for (dftu_reduce_op op : {DFTU_REDUCE_COUNT, DFTU_REDUCE_MEAN}) {
        const dftu_scalar r = dftu_series_reduce(x.handle(), op);
        CHECK(r.kind == DFTU_SCALAR_TAG_ERR);
    }
}

TEST_CASE("numeric reductions, and an empty column has no extreme or mean") {
    dataframe::Series x = i64({3, 1, 4});
    CHECK(dftu_utils_test::ok(x.sum()).i64() == 8);
    CHECK(dftu_utils_test::ok(x.min()).i64() == 1);
    CHECK(dftu_utils_test::ok(x.max()).i64() == 4);
    CHECK(dftu_utils_test::ok(x.mean()) == doctest::Approx(8.0 / 3.0));

    dataframe::Series none = i64({});
    CHECK(dftu_utils_test::ok(none.sum()).i64() == 0);
    CHECK(std::isnan(dftu_utils_test::ok(none.mean())));
    CHECK(dftu_utils_test::ok(none.min()).tag() == DFTU_SCALAR_TAG_NULL);
    CHECK(dftu_utils_test::ok(none.max()).tag() == DFTU_SCALAR_TAG_NULL);
}

TEST_CASE("the finite peak of a float column leaves out infinities and NaN") {
    constexpr double INF = std::numeric_limits<double>::infinity();
    constexpr double NAN_VALUE = std::numeric_limits<double>::quiet_NaN();
    constexpr double BIGGEST = std::numeric_limits<double>::max();
    auto reference = [](dstd::Span<const double> cells) {
        double peak = 0.0;
        for (const double c : cells)
            if (std::isfinite(c)) peak = std::max(peak, std::fabs(c));
        return peak;
    };
    CHECK(dataframe::finite_abs_max(nullptr, 0) == 0.0);
    for (std::int64_t n = 1; n <= 130; ++n) {
        for (std::int64_t at = 0; at < n; ++at) {
            dstd::Vector<double> cells(static_cast<std::size_t>(n));
            for (std::int64_t i = 0; i < n; ++i)
                cells[static_cast<std::size_t>(i)] =
                    (i % 2 == 0 ? 1.0 : -1.0) * static_cast<double>(i % 7);
            for (const double planted : {-BIGGEST, INF, -INF, NAN_VALUE}) {
                cells[static_cast<std::size_t>(at)] = planted;
                CHECK(dataframe::finite_abs_max(cells.data(), n) ==
                      reference(cells));
            }
        }
    }
    dstd::Vector<double> nothing(37, INF);
    nothing[5] = NAN_VALUE;
    CHECK(dataframe::finite_abs_max(nothing.data(), 37) == 0.0);
    // A NaN or an infinity next to a finite cell that is larger than the rest.
    for (std::int64_t n = 2; n <= 70; ++n) {
        for (std::int64_t at = 0; at < n; ++at) {
            for (std::int64_t big = 0; big < n; big += 3) {
                if (big == at) continue;
                for (const double planted : {INF, NAN_VALUE}) {
                    dstd::Vector<double> cells(static_cast<std::size_t>(n),
                                               2.0);
                    cells[static_cast<std::size_t>(big)] = -1e300;
                    cells[static_cast<std::size_t>(at)] = planted;
                    CHECK(dataframe::finite_abs_max(cells.data(), n) == 1e300);
                }
            }
        }
    }
}

namespace {

using dataframe::Series;

constexpr std::int64_t I64_MAX = std::numeric_limits<std::int64_t>::max();
constexpr std::int64_t I64_MIN = std::numeric_limits<std::int64_t>::min();
constexpr std::uint64_t U64_MAX = std::numeric_limits<std::uint64_t>::max();

Series u64(dstd::Vector<std::uint64_t> v) {
    return Series::flat(dataframe::TypeId::Uint64, v.data(),
                        static_cast<std::int64_t>(v.size()));
}

// `s` twice, as the two chunks of a chunked column.
Series twice(const Series& s) {
    dstd::Vector<Series> parts;
    parts.push_back(s.share());
    parts.push_back(s.share());
    return dftu_utils_test::ok(dataframe::chunked_column(std::move(parts)));
}

// The rows of `s` in reverse, as a selection over its buffers.
Series reversed(const Series& s) {
    dstd::Vector<std::int64_t> at;
    for (std::int64_t i = s.length(); i-- > 0;) at.push_back(i);
    return selection_over(s, at);
}

double mean_of(const Series& s) { return dftu_utils_test::ok(s.mean()); }

}  // namespace

TEST_CASE("the mean of a 64-bit integer column does not wrap") {
    constexpr std::int64_t T = 1700000000000000000;
    const Series high = i64({I64_MAX, I64_MAX, I64_MAX});
    const Series low = i64({I64_MIN, I64_MIN});
    const Series times = i64(dstd::Vector<std::int64_t>(20, T));
    const Series wide = u64({U64_MAX, U64_MAX - 2});
    for (const Series& s : {high.share(), twice(high), reversed(high)})
        CHECK(mean_of(s) == 0x1p63);
    for (const Series& s : {low.share(), twice(low), reversed(low)})
        CHECK(mean_of(s) == -0x1p63);
    for (const Series& s : {times.share(), twice(times), reversed(times)})
        CHECK(mean_of(s) == static_cast<double>(T));
    for (const Series& s : {wide.share(), twice(wide), reversed(wide)})
        CHECK(mean_of(s) == 0x1p64);
    CHECK(mean_of(i64({I64_MIN, I64_MAX})) == -0.5);

    const std::int64_t cells[] = {I64_MAX, 7, I64_MAX};
    const std::uint8_t valid = 0b101;
    CHECK(mean_of(Series::flat_i64(cells, 3, &valid)) == 0x1p63);
    CHECK(mean_of(Series::flat(dataframe::TypeId::Duration, cells, 3,
                               &valid)) == 0x1p63);
}

TEST_CASE("a group mean of 64-bit integers does not wrap") {
    const Series keys = i64({1, 2, 1, 2, 1});
    const Series values = i64({I64_MAX, I64_MIN, I64_MAX, I64_MIN, I64_MAX});
    dftu_series* out_keys = nullptr;
    dftu_series* out[1] = {};
    REQUIRE(dftu_series_group_by(keys.handle(), values.handle(),
                                 DFTU_REDUCE_MEAN, &out_keys, out, 1) == 1);
    const Series owned{out_keys};
    const Series means{out[0]};
    CHECK(means.data<double>()[0] == 0x1p63);
    CHECK(means.data<double>()[1] == -0x1p63);
}

TEST_CASE("a group mean of a long integer column does not wrap") {
    struct Backend {
        Backend() { dataframe::install_runtime_parallel_backend(); }
        ~Backend() { dataframe::set_parallel_backend(nullptr, nullptr); }
    } backend;
    // Long enough that a layered column is folded in ranges and merged.
    constexpr std::size_t ROWS = std::size_t{1} << 17;
    dstd::Vector<std::int64_t> key(ROWS);
    for (std::size_t i = 0; i < ROWS; ++i)
        key[i] = static_cast<std::int64_t>(i % 3);
    const Series keys = i64(key);
    const auto check = [&](const Series& values, double mean) {
        CAPTURE(mean);
        for (const Series& s : {values.share(), reversed(values)}) {
            dftu_series* out_keys = nullptr;
            dftu_series* out[2] = {};
            REQUIRE(dftu_series_group_by(keys.handle(), s.handle(),
                                         DFTU_REDUCE_COUNT | DFTU_REDUCE_MEAN,
                                         &out_keys, out, 2) == 2);
            const Series owned{out_keys};
            const Series counts{out[0]};
            const Series means{out[1]};
            for (std::size_t g = 0; g < 3; ++g)
                CHECK(means.data<double>()[g] == mean);
            CHECK(counts.data<std::int64_t>()[0] +
                      counts.data<std::int64_t>()[1] +
                      counts.data<std::int64_t>()[2] ==
                  static_cast<std::int64_t>(ROWS));
        }
    };
    check(i64(dstd::Vector<std::int64_t>(ROWS, I64_MIN)), -0x1p63);
    check(i64(dstd::Vector<std::int64_t>(ROWS, I64_MAX)), 0x1p63);
    check(u64(dstd::Vector<std::uint64_t>(ROWS, U64_MAX)), 0x1p64);
}

TEST_CASE("the spread and the product of a bool column count true as 1") {
    const Series flag = bools({true, false, true});
    for (const Series& s : {flag.share(), reversed(flag)}) {
        CHECK(s.variance() == doctest::Approx(1.0 / 3.0));
        CHECK(s.stddev() == doctest::Approx(std::sqrt(1.0 / 3.0)));
        CHECK(s.variance(false) == doctest::Approx(2.0 / 9.0));
        CHECK(s.skewness_unbiased() == doctest::Approx(-std::sqrt(3.0)));
        CHECK(s.product().i64() == 0);
    }
    CHECK(twice(flag).variance() == doctest::Approx(4.0 / 15.0));
    // pandas: Series([1, 0, 0, 0, 1]).kurt()
    CHECK(bools({true, false, false, false, true}).kurtosis_unbiased() ==
          doctest::Approx(-10.0 / 3.0));

    const Series set = bools({true, true});
    for (const Series& s : {set.share(), twice(set), reversed(set)}) {
        CHECK(s.variance() == 0.0);
        CHECK(s.product().i64() == 1);
    }
    CHECK(twice(flag).product().i64() == 0);

    // A null is left out, and the product of nothing is 1.
    CHECK(bools({true, false}, {true, false}).product().i64() == 1);
    CHECK(bools({}).product().i64() == 1);
    CHECK(std::isnan(bools({true}).variance()));
}

TEST_CASE("a quantile of large integers stays between the extremes") {
    for (const Series& s :
         {i64({I64_MAX, I64_MAX - 1, I64_MAX - 5000}),
          i64({I64_MIN, I64_MIN + 1, I64_MIN + 5000}),
          i64({I64_MIN, I64_MAX, 0}), u64({U64_MAX, U64_MAX - 9000, 3})}) {
        const Series sorted = s.sort(false).cast(dataframe::TypeId::Float64);
        const double* at = sorted.data<double>();
        CHECK(s.quantile(0.0) == at[0]);
        CHECK(s.quantile(0.5) == at[1]);
        CHECK(s.median() == at[1]);
        CHECK(s.quantile(1.0) == at[2]);
        for (int k = 0; k <= 100; ++k) {
            const double q = s.quantile(k / 100.0);
            CHECK(q >= at[0]);
            CHECK(q <= at[2]);
        }
    }
}
