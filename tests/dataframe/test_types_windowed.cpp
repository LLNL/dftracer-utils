// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>

// Windowed/statistical kernel coverage (rolling, ewm, cut/qcut, moments,
// quantile) for the non-native-constructor logical types, mirroring
// test_types_matrix.cpp's default-less is_audited() switch.
#include <dataframe/builders_types.h>
#include <dataframe/type_matrix_rows.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <span_list.h>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

struct TypeRow {
    TypeId id;
    Series (*build)();
    Support support;
};

// Decimal128/256 use scale 0, so their stored values are {300,100,200,100},
// not {3,1,2,1}: every expectation below is scaled by this factor.
constexpr double DECIMAL_SCALE = 100.0;

const TypeRow TYPE_ROWS[] = {
    {TypeId::Float16, build_float16, C},
    {TypeId::Decimal128, build_decimal128, C},
    {TypeId::Decimal256, build_decimal256, C},
    {TypeId::FixedSizeBinary, build_fixed_size_binary, R},
    {TypeId::LargeString, build_large_string, R},
    {TypeId::LargeBinary, build_large_binary, R},
    {TypeId::LargeList, build_large_list, R},
    {TypeId::FixedSizeList, build_fixed_size_list, R},
    {TypeId::Map, build_map, R},
};

double scale(TypeId t) {
    return (t == TypeId::Decimal128 || t == TypeId::Decimal256) ? DECIMAL_SCALE
                                                                : 1.0;
}

// Rows first, first + 1, ... of the Float64 series `x` are `want * k`. With
// `check_valid`, `x` must also be valid.
void check_scaled(const Series& x, std::size_t first, double k,
                  std::initializer_list<double> want, bool check_valid = true) {
    if (check_valid) REQUIRE(x.valid());
    const double* d = x.data<double>();
    REQUIRE(d != nullptr);
    std::size_t at = first;
    for (const double w : want) {
        CHECK(d[at] == doctest::Approx(w * k));
        ++at;
    }
}

}  // namespace

TEST_SUITE("dataframe_types_windowed") {
    TEST_CASE("every audited TypeId has a matrix row") {
        check_every_audited_type_has_row(TYPE_ROWS);
    }

    TEST_CASE("variance, stddev, skewness, kurtosis") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            if (row.support == Support::Refuses) {
                CHECK(s.variance() == 0.0);
                CHECK(s.stddev() == 0.0);
                CHECK(s.skewness() == 0.0);
                CHECK(s.kurtosis() == 0.0);
                continue;
            }
            const double k = scale(row.id);
            CHECK(s.variance(true) == doctest::Approx(2.75 * k * k / 3.0));
            CHECK(s.stddev(true) ==
                  doctest::Approx(std::sqrt(2.75 * k * k / 3.0)));
            CHECK(s.skewness() == doctest::Approx(0.4933930822));
            CHECK(s.kurtosis() == doctest::Approx(-1.3719008264));
        }
    }

    TEST_CASE("quantile and median") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            if (row.support == Support::Refuses) {
                CHECK(std::isnan(s.quantile(0.5)));
                CHECK(std::isnan(s.median()));
                continue;
            }
            const double k = scale(row.id);
            CHECK(s.median() == doctest::Approx(1.5 * k));
            CHECK(s.quantile(0.25) == doctest::Approx(1.0 * k));
        }
    }

    TEST_CASE("rolling sum, mean, min, max") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series sum = s.rolling(RollingOp::Sum, 2);
            Series mean = s.rolling(RollingOp::Mean, 2);
            Series lo = s.rolling(RollingOp::Min, 2);
            Series hi = s.rolling(RollingOp::Max, 2);
            if (row.support == Support::Refuses) {
                CHECK_FALSE(sum.valid());
                CHECK_FALSE(mean.valid());
                CHECK_FALSE(lo.valid());
                CHECK_FALSE(hi.valid());
                continue;
            }
            const double k = scale(row.id);
            REQUIRE(sum.valid());
            REQUIRE(sum.length() == 4);
            CHECK(sum.is_null(0));
            check_scaled(sum, 1, k, {4.0, 3.0, 3.0}, false);
            check_scaled(mean, 1, k, {2.0, 1.5, 1.5}, false);
            check_scaled(lo, 1, k, {1.0, 1.0, 1.0}, false);
            check_scaled(hi, 1, k, {3.0, 2.0, 2.0}, false);
        }
    }

    TEST_CASE("a window longer than any column gives nulls") {
        const dstd::Vector<double> v{1.0, 2.0, 3.0};
        const std::uint8_t valid = 0b011;
        const Series s = Series::flat(TypeId::Float64, v.data(), 3, &valid);
        constexpr std::int64_t WINDOW =
            std::numeric_limits<std::int64_t>::max();
        for (const RollingOp op :
             {RollingOp::Sum, RollingOp::Mean, RollingOp::Min, RollingOp::Max})
            CHECK(s.rolling(op, WINDOW).null_count() == 3);
        CHECK(s.rolling_var(WINDOW).null_count() == 3);
        CHECK(s.rolling_median(WINDOW).null_count() == 3);
    }

    TEST_CASE("rolling_var, rolling_std, rolling_median, rolling_quantile") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series var = s.rolling_var(2);
            Series std_ = s.rolling_std(2);
            Series med = s.rolling_median(2);
            Series q = s.rolling_quantile(2, 0.25);
            if (row.support == Support::Refuses) {
                CHECK_FALSE(var.valid());
                CHECK_FALSE(std_.valid());
                CHECK_FALSE(med.valid());
                CHECK_FALSE(q.valid());
                continue;
            }
            const double k = scale(row.id);
            check_scaled(var, 1, k * k, {2.0, 0.5, 0.5});
            check_scaled(std_, 1, k,
                         {std::sqrt(2.0), std::sqrt(0.5), std::sqrt(0.5)});
            check_scaled(med, 1, k, {2.0, 1.5, 1.5});
            check_scaled(q, 1, k, {1.5, 1.25, 1.25});
        }
    }

    TEST_CASE("ewm_mean and ewm_std") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series mean = s.ewm_mean(0.5);
            Series std_ = s.ewm_std(0.5);
            if (row.support == Support::Refuses) {
                CHECK_FALSE(mean.valid());
                CHECK_FALSE(std_.valid());
                continue;
            }
            const double k = scale(row.id);
            // pandas adjust=True over 3, 1, 2, 1.
            check_scaled(mean, 0, k, {3.0, 5.0 / 3.0, 13.0 / 7.0, 1.4});
            REQUIRE(std_.valid());
            CHECK_FALSE(std_.is_null(1));
            check_scaled(std_, 1, k,
                         {std::sqrt(2.0), std::sqrt(5.0 / 7.0), std::sqrt(0.6)},
                         false);
        }
    }

    TEST_CASE("cut and qcut") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            const double k = scale(row.id);
            dstd::Vector<double> edge_vals = {1.5 * k};
            Series edges = Series::flat_f64(edge_vals.data(), 1);
            Series binned = s.cut(edges);
            Series q = s.qcut(2);
            if (row.support == Support::Refuses) {
                CHECK_FALSE(binned.valid());
                CHECK_FALSE(q.valid());
                continue;
            }
            REQUIRE(binned.valid());
            REQUIRE(binned.length() == 4);
            const std::int32_t* bd = binned.data<std::int32_t>();
            REQUIRE(bd != nullptr);
            CHECK(bd[0] == 1);
            CHECK(bd[1] == 0);
            CHECK(bd[2] == 1);
            CHECK(bd[3] == 0);
            REQUIRE(q.valid());
            REQUIRE(q.length() == 4);
            const std::int32_t* qd = q.data<std::int32_t>();
            REQUIRE(qd != nullptr);
            CHECK(qd[0] == 1);
            CHECK(qd[1] == 0);
            CHECK(qd[2] == 1);
            CHECK(qd[3] == 0);
        }
    }
}
