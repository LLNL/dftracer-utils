// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/rank_checks.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

const double NAN_ = std::nan("");

Series floats(dstd::Vector<double> v, dstd::Vector<std::uint8_t> valid = {}) {
    return Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size()),
                            valid.empty() ? nullptr : valid.data());
}

// Reference: drop the missing rows, rank the rest, scatter back.
dstd::Vector<double> reference(dstd::Vector<double> x, RankMethod method,
                               bool descending, bool pct) {
    dstd::Vector<double> present;
    dstd::Vector<std::size_t> at;
    for (std::size_t i = 0; i < x.size(); ++i)
        if (!std::isnan(x[i])) {
            present.push_back(x[i]);
            at.push_back(i);
        }
    dstd::Vector<double> out(x.size(), NAN_);
    if (present.empty()) return out;
    Series r = floats(present).rank(method, descending, pct);
    for (std::size_t t = 0; t < at.size(); ++t)
        out[at[t]] = r.data<double>()[t];
    return out;
}

}  // namespace

TEST_CASE("NaN and null are unranked") {
    // 1.0, NaN, 3.0, null, 2.0
    Series r = floats({1.0, NAN_, 3.0, 0.0, 2.0}, {0x15})
                   .rank(RankMethod::Average, false, false);
    REQUIRE(r.valid());
    CHECK(r.data<double>()[0] == 1.0);
    CHECK(r.is_null(1));
    CHECK(r.data<double>()[2] == 3.0);
    CHECK(r.is_null(3));
    CHECK(r.data<double>()[4] == 2.0);
}

TEST_CASE("percentile rank skips NaN") {
    Series r = floats({1.0, NAN_, 3.0, 0.0, 2.0}, {0x15})
                   .rank(RankMethod::Average, false, true);
    REQUIRE(r.valid());
    CHECK(r.data<double>()[0] == doctest::Approx(1.0 / 3.0));
    CHECK(r.is_null(1));
    CHECK(r.data<double>()[2] == doctest::Approx(1.0));
    CHECK(r.is_null(3));
    CHECK(r.data<double>()[4] == doctest::Approx(2.0 / 3.0));
}

TEST_CASE("dense rank skips NaN") {
    Series r = floats({1.0, NAN_, 3.0, 0.0, 2.0}, {0x15})
                   .rank(RankMethod::Dense, false, false);
    REQUIRE(r.valid());
    CHECK(r.data<double>()[0] == 1.0);
    CHECK(r.is_null(1));
    CHECK(r.data<double>()[2] == 3.0);
    CHECK(r.data<double>()[4] == 2.0);
}

TEST_CASE("a column of only NaN has only null ranks") {
    Series r = floats({NAN_, NAN_}).rank(RankMethod::Average, false, true);
    REQUIRE(r.valid());
    CHECK(r.is_null(0));
    CHECK(r.is_null(1));
}

TEST_CASE("a zero over zero slope is unranked") {
    volatile double zero = 0.0;
    Series r =
        floats({0.5, zero / zero, 1.5}).rank(RankMethod::Average, false, true);
    REQUIRE(r.valid());
    check_percentile_ranks_around_null(r);
}

TEST_CASE("every method and direction equals ranking the present rows") {
    std::uint64_t s = 88172645463325252ULL;
    auto next = [&] {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s;
    };
    for (int round = 0; round < 40; ++round) {
        dstd::Vector<double> x(60);
        for (auto& v : x)
            v = (next() % 5 == 0) ? NAN_ : static_cast<double>(next() % 9);
        for (RankMethod m :
             {RankMethod::Average, RankMethod::Min, RankMethod::Max,
              RankMethod::Dense, RankMethod::Ordinal})
            for (bool desc : {false, true})
                for (bool pct : {false, true}) {
                    const auto want = reference(x, m, desc, pct);
                    Series r = floats(x).rank(m, desc, pct);
                    REQUIRE(r.valid());
                    for (std::size_t i = 0; i < x.size(); ++i) {
                        if (std::isnan(want[i]))
                            CHECK(r.is_null(static_cast<std::int64_t>(i)));
                        else
                            CHECK(r.data<double>()[i] ==
                                  doctest::Approx(want[i]));
                    }
                }
    }
}

TEST_CASE("integers that round to one double keep their own ranks") {
    constexpr std::int64_t T = 1700000000000000000;
    const std::int64_t times[] = {T + 2, T + 1, T + 2, T + 3};
    // The largest uint64 minus 2, 1, 2 and 0.
    const std::uint64_t counts[] = {~std::uint64_t{2}, ~std::uint64_t{1},
                                    ~std::uint64_t{2}, ~std::uint64_t{0}};
    const Series by_time = Series::flat_i64(times, 4);
    const Series by_stamp = Series::flat(TypeId::Timestamp, times, 4);
    const Series by_count = Series::flat(TypeId::Uint64, counts, 4);
    struct Case {
        RankMethod method;
        double up[4], down[4];
    };
    const Case cases[] = {
        {RankMethod::Average, {2.5, 1, 2.5, 4}, {2.5, 4, 2.5, 1}},
        {RankMethod::Min, {2, 1, 2, 4}, {2, 4, 2, 1}},
        {RankMethod::Max, {3, 1, 3, 4}, {3, 4, 3, 1}},
        {RankMethod::Dense, {2, 1, 2, 3}, {2, 3, 2, 1}},
        {RankMethod::Ordinal, {2, 1, 3, 4}, {2, 4, 3, 1}},
    };
    for (const Case& c : cases) {
        CAPTURE(static_cast<int>(c.method));
        for (const bool descending : {false, true}) {
            const double* want = descending ? c.down : c.up;
            const Series ranked = by_time.rank(c.method, descending, false);
            const Series stamped = by_stamp.rank(c.method, descending, false);
            for (std::size_t i = 0; i < 4; ++i) {
                CHECK(ranked.data<double>()[i] == want[i]);
                CHECK(stamped.data<double>()[i] == want[i]);
            }
        }
    }
    const Series ranked = by_count.rank(RankMethod::Average, false, false);
    const double want[] = {1.5, 3, 1.5, 4};
    for (std::size_t i = 0; i < 4; ++i)
        CHECK(ranked.data<double>()[i] == want[i]);
}
