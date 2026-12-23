// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/field_stat.h>
#include <doctest/doctest.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>

using namespace dftracer::utils;

TEST_SUITE("FieldStat") {
    TEST_CASE("int64 sum/min/max stay exact past 2^53") {
        // Epoch-ns timestamps exceed 2^53, so a double sum/min/max would round.
        const std::int64_t base = 1700000000000000001LL;  // > 2^53
        dataframe::FieldStat fs;
        fs.add(base);
        fs.add(base + 4);
        fs.add(base + 2);
        CHECK(fs.domain == dataframe::FieldStatDomain::I64);
        CHECK(fs.n == 3);
        CHECK(fs.emin == base);
        CHECK(fs.emax == base + 4);
        CHECK(fs.esum == 3 * base + 6);
        // The double sum would have lost the low bits.
        CHECK(static_cast<std::int64_t>(fs.sum) != fs.esum);
    }

    TEST_CASE("uint64 domain via bit-cast storage") {
        const std::uint64_t big = 18000000000000000000ULL;  // > int64 max
        dataframe::FieldStat fs;
        fs.add(big);
        fs.add(big + 10);
        CHECK(fs.domain == dataframe::FieldStatDomain::U64);
        CHECK(std::bit_cast<std::uint64_t>(fs.emin) == big);
        CHECK(std::bit_cast<std::uint64_t>(fs.emax) == big + 10);
        CHECK(std::bit_cast<std::uint64_t>(fs.esum) == big + big + 10);
    }

    TEST_CASE("a float value demotes the field to F64") {
        dataframe::FieldStat fs;
        fs.add(std::int64_t{5});
        CHECK(fs.domain == dataframe::FieldStatDomain::I64);
        fs.add(2.5);  // a real value: field is no longer integral
        CHECK(fs.domain == dataframe::FieldStatDomain::F64);
        CHECK(fs.sum == doctest::Approx(7.5));
        // Mixed signedness also demotes.
        dataframe::FieldStat mixed;
        mixed.add(std::int64_t{1});
        mixed.add(std::uint64_t{2});
        CHECK(mixed.domain == dataframe::FieldStatDomain::F64);
    }

    TEST_CASE("merge preserves the exact integer domain") {
        const std::int64_t base = 1700000000000000001LL;
        dataframe::FieldStat a, b;
        a.add(base);
        a.add(base + 6);
        b.add(base + 2);
        b.add(base + 4);
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::I64);
        CHECK(a.n == 4);
        CHECK(a.emin == base);
        CHECK(a.emax == base + 6);
        CHECK(a.esum == 4 * base + 12);
    }

    TEST_CASE("merge of different domains demotes to F64") {
        dataframe::FieldStat a, b;
        a.add(std::int64_t{10});
        b.add(2.5);  // F64
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::F64);
        CHECK(a.n == 2);
        CHECK(a.sum == doctest::Approx(12.5));
    }

    TEST_CASE("merge into an empty stat adopts the other's domain") {
        dataframe::FieldStat a, b;
        b.add(std::int64_t{7});
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::I64);
        CHECK(a.esum == 7);
    }

    TEST_CASE("an infinite value makes the variance NaN, as pandas") {
        const double inf = std::numeric_limits<double>::infinity();
        dataframe::FieldStat one;
        one.add(inf);
        CHECK(std::isnan(one.variance(false)));
        CHECK(std::isnan(one.variance(true)));
        dataframe::FieldStat two;
        two.add(1.0);
        two.add(-inf);
        CHECK(std::isnan(two.variance(true)));
        CHECK(std::isnan(two.stddev(true)));
    }

    TEST_CASE("a merge with an infinite value gives a NaN variance") {
        // numpy.var of any split of [1, inf, 2, 3] or [inf, -inf] is NaN.
        const double inf = std::numeric_limits<double>::infinity();
        const auto merged = [](std::initializer_list<double> l,
                               std::initializer_list<double> r) {
            dataframe::FieldStat a, b;
            for (double x : l) a.add(x);
            for (double x : r) b.add(x);
            a.merge(b);
            return a;
        };
        for (const auto& s :
             {merged({1.0, inf}, {2.0, 3.0}), merged({1.0, 2.0}, {inf, 3.0}),
              merged({inf}, {-inf}), merged({1.0}, {inf})}) {
            CHECK(std::isnan(s.variance(true)));
            CHECK(std::isnan(s.variance(false)));
            CHECK(std::isnan(s.skewness()));
            CHECK(std::isnan(s.kurtosis()));
        }
    }

    TEST_CASE("rounded_mean rounds the exact quotient once") {
        struct Case {
            std::uint64_t hi, lo;
            bool negative;
            std::uint64_t n;
            double want;
        };
        // Each want is the correctly rounded quotient (Python's int / int).
        // A divide of the rounded sum is an ulp off in all of them.
        const Case cases[] = {
            {0, 9007199254744719ULL, true, 34, -0x1.e1e1e1e1e2bd2p+47},
            {0, 9007199254743331ULL, false, 21, 0x1.8618618618d0ep+48},
            {0, 6421975045359419970ULL, false, 9007199254741350ULL,
             0x1.647dc11d5c397p+9},
            {47800152272ULL, 5302183279635131073ULL, false, 259644,
             0x1.679168192eadap+81},
            {38070523402ULL, 7941722669324194521ULL, false, 291947,
             0x1.fd622c76fb9e0p+80},
            {35316625960ULL, 14239741102483498863ULL, true, 567876,
             -0x1.e5dd78705de16p+79},
            // Ties: the quotient is 2**53 + 1 and 2**53 + 3 (to even), and
            // 2**53 + 1 with a remainder (up).
            {0, 27021597764222979ULL, false, 3, 9007199254740992.0},
            {0, 27021597764222985ULL, false, 3, 9007199254740996.0},
            {0, 27021597764222980ULL, false, 3, 9007199254740994.0},
        };
        for (const Case& c : cases) {
            const auto mag = (static_cast<dstd::uint128_t>(c.hi) << 64) | c.lo;
            const dstd::int128_t sum = c.negative
                                           ? -static_cast<dstd::int128_t>(mag)
                                           : static_cast<dstd::int128_t>(mag);
            CHECK(dataframe::rounded_mean(sum, c.n) == c.want);
        }
        CHECK(dataframe::rounded_mean(0, 5) == 0.0);
        CHECK(dataframe::rounded_mean(7, 2) == 3.5);
        CHECK(dataframe::rounded_mean(-7, 2) == -3.5);
        CHECK(dataframe::rounded_mean(1, 3) == 1.0 / 3.0);
    }

    TEST_CASE("an integer field's mean is the rounded exact quotient") {
        dataframe::FieldStat fs;
        fs.add(std::int64_t{9007199254743331});
        for (int i = 0; i < 20; ++i) fs.add(std::int64_t{0});
        CHECK(fs.n == 21);
        CHECK(fs.mean() == 0x1.8618618618d0ep+48);
    }

    TEST_CASE("a float merge that passes the largest double keeps the sum") {
        constexpr double M = 1e308;
        const auto one = [](double x) {
            dataframe::FieldStat f;
            f.add(x);
            return f;
        };
        dataframe::FieldStat a = one(M);
        a.merge(one(M));
        // The exact sum 2e308 is not a double, and the exact mean is.
        CHECK(a.wide);
        CHECK(std::isinf(a.total()));
        CHECK(a.mean() == M);
        // The sum comes back to a double that the plain adds never held.
        a.merge(one(-M));
        CHECK(a.total() == M);
        CHECK(a.mean() == doctest::Approx(M / 3.0));
        a.merge(one(-M));
        CHECK(a.total() == 0.0);
        CHECK(a.mean() == 0.0);
        CHECK(a.n == 4);
        a.merge(one(5e-324));
        CHECK(a.total() == 5e-324);
    }

    TEST_CASE("a wide sum stays inf or NaN where a cell is") {
        constexpr double M = 1e308;
        const double inf = std::numeric_limits<double>::infinity();
        const auto one = [](double x) {
            dataframe::FieldStat f;
            f.add(x);
            return f;
        };
        for (const double bad : {inf, -inf, std::nan("")}) {
            dataframe::FieldStat a = one(M);
            a.merge(one(M));
            a.merge(one(bad));
            a.merge(one(-M));
            if (std::isnan(bad)) {
                CHECK(std::isnan(a.total()));
            } else {
                CHECK(a.total() == bad);
            }
        }
        dataframe::FieldStat over = one(M);
        over.merge(one(M));
        over.merge(one(M));
        CHECK(std::isinf(over.total()));
        CHECK(over.mean() == doctest::Approx(M));
    }

    TEST_CASE("join_wide is inf only where the sum is not a double") {
        constexpr double M = 1e308;
        using dataframe::join_wide;
        using dataframe::SUM_SCALE_DOWN;
        // 2e308 scaled back alone is not a double; with -1e308 it is 1e308.
        const double two_scaled = M * SUM_SCALE_DOWN * 2.0;
        CHECK(join_wide(-M, two_scaled) == M);
        CHECK(join_wide(0.0, two_scaled) ==
              std::numeric_limits<double>::infinity());
        CHECK(join_wide(5e-324, 0.0) == 5e-324);
        CHECK(join_wide(1.0, M * SUM_SCALE_DOWN) == M);
    }
}

TEST_CASE("min keeps -0.0 and max keeps +0.0 in any order") {
    for (const double first : {-0.0, 0.0}) {
        CAPTURE(first);
        const double second = -first;
        double lo = first, hi = first;
        dataframe::fold_min(lo, second);
        dataframe::fold_max(hi, second);
        CHECK(std::signbit(lo));
        CHECK(!std::signbit(hi));
        dataframe::FieldStat a, b;
        a.add(first);
        b.add(second);
        a.merge(b);
        CHECK(std::signbit(a.min));
        CHECK(!std::signbit(a.max));
    }
    // A NaN is still skipped.
    double lo = std::nan(""), hi = std::nan("");
    dataframe::fold_min(lo, 0.0);
    dataframe::fold_max(hi, -0.0);
    CHECK(lo == 0.0);
    CHECK(hi == 0.0);
    dataframe::fold_min(lo, std::nan(""));
    CHECK(lo == 0.0);
}

TEST_CASE("min and max of two NaNs keep the smaller bits in any order") {
    const double pos = std::bit_cast<double>(std::uint64_t{0x7ff8000000000001});
    const double neg = std::bit_cast<double>(std::uint64_t{0xfff8000000000000});
    for (const bool flip : {false, true}) {
        CAPTURE(flip);
        const double first = flip ? neg : pos;
        const double second = flip ? pos : neg;
        double lo = first, hi = first;
        dataframe::fold_min(lo, second);
        dataframe::fold_max(hi, second);
        CHECK(std::bit_cast<std::uint64_t>(lo) == 0x7ff8000000000001u);
        CHECK(std::bit_cast<std::uint64_t>(hi) == 0x7ff8000000000001u);
        dataframe::FieldStat a, b;
        a.add(first);
        b.add(second);
        a.merge(b);
        CHECK(std::bit_cast<std::uint64_t>(a.min) == 0x7ff8000000000001u);
        CHECK(std::bit_cast<std::uint64_t>(a.max) == 0x7ff8000000000001u);
    }
}
