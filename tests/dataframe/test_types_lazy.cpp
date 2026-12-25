// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/expr_ok.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <stdexcept>

// Lazy engine, spill and Expr coverage for the 15 logical types: the
// eager sweep (6d2859fc..95f09311) never touched lazy/streaming or spill, so
// a divergence found here is a lazy or spill bug, not eager's.
#include <dataframe/builders_types.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/runtime/runtime.h>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

template <class T>
T run(dftracer::utils::coro::CoroTask<dstd::Result<T>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

dstd::Vector<const Series*> ptrs(const DataFrame& df) {
    dstd::Vector<const Series*> in;
    for (const Series& c : df.columns) in.push_back(&c);
    return in;
}

DataFrame keyed(const Series& v) {
    dstd::Vector<std::int64_t> k{1, 2, 3, 4};
    DataFrame df;
    df.names = dstd::make_shared_strings({"k", "v"});
    df.columns.push_back(Series::flat_i64(k.data(), 4));
    df.columns.push_back(v.share());
    return df;
}

void check_v_equal(const Series& lazy_v, const Series& eager_v) {
    REQUIRE(lazy_v.type() == eager_v.type());
    REQUIRE(lazy_v.length() == eager_v.length());
    switch (lazy_v.type()) {
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            for (std::int64_t i = 0; i < lazy_v.length(); ++i)
                CHECK(lazy_v.string_at(i) == eager_v.string_at(i));
            return;
        case TypeId::Float16:
            CHECK(std::memcmp(lazy_v.data<std::uint16_t>(),
                              eager_v.data<std::uint16_t>(),
                              static_cast<std::size_t>(lazy_v.length()) *
                                  sizeof(std::uint16_t)) == 0);
            return;
        case TypeId::Decimal128:
            CHECK(std::memcmp(
                      lazy_v.data<std::uint8_t>(), eager_v.data<std::uint8_t>(),
                      static_cast<std::size_t>(lazy_v.length()) * 16) == 0);
            return;
        case TypeId::Decimal256:
            CHECK(std::memcmp(
                      lazy_v.data<std::uint8_t>(), eager_v.data<std::uint8_t>(),
                      static_cast<std::size_t>(lazy_v.length()) * 32) == 0);
            return;
        case TypeId::FixedSizeBinary: {
            const std::int32_t w = dftu_series_fixed_size(lazy_v.handle());
            REQUIRE(w == dftu_series_fixed_size(eager_v.handle()));
            CHECK(std::memcmp(lazy_v.data<std::uint8_t>(),
                              eager_v.data<std::uint8_t>(),
                              static_cast<std::size_t>(lazy_v.length()) *
                                  static_cast<std::size_t>(w)) == 0);
            return;
        }
        default:
            FAIL("check_v_equal: unhandled TypeId ", type_name(lazy_v.type()));
    }
}

enum class SpillExpect { RoundTrips, Refuses };

// Spills `col` alone in a one-column morsel and reads it back.
dstd::Optional<Morsel> spill_round_trip(const Series& col, spill::Dir& dir,
                                        int id) {
    dstd::Vector<Series> cols;
    cols.push_back(col.share());
    const dstd::Path path = dir.run_path(id);
    auto w = dftu_utils_test::ok(spill::Writer::open(path));
    dftu_utils_test::ok(w.write(cols, col.length()));
    dftu_utils_test::ok(w.close());
    auto r = dftu_utils_test::ok(spill::Reader::open({path, w.bytes()}));
    return run(r->next(0));
}

// `col` spilled as run `id` and read back as one column of `type`.
Series spilled(const Series& col, spill::Dir& dir, int id, TypeId type) {
    auto m = spill_round_trip(col, dir, id);
    REQUIRE(m.has_value());
    const Series& back = m->columns[0];
    REQUIRE(back.type() == type);
    return back.share();
}

// The first four values of `back` are those of `col`, byte for byte.
template <class T>
void check_same_values(const Series& back, const Series& col) {
    CHECK(std::memcmp(back.data<T>(), col.data<T>(), 4 * sizeof(T)) == 0);
}

}  // namespace

TEST_SUITE("dataframe_types_lazy") {
    TEST_CASE("spill round-trips Float16, Decimal128/256 and FixedSizeBinary") {
        const auto dir_owner = dftu_utils_test::ok(spill::Dir::create());
        spill::Dir& dir = *dir_owner;

        {
            INFO("Float16");
            Series s = make_float16(dftu_utils_test::span_of<float>(
                {1.5f, -2.25f, 0.0f, 65504.0f}));
            auto m = spill_round_trip(s, dir, 0);
            REQUIRE(m.has_value());
            REQUIRE(m->columns.size() == 1);
            const Series& back = m->columns[0];
            REQUIRE(back.type() == TypeId::Float16);
            check_same_values<std::uint16_t>(back, s);
        }
        {
            INFO("Decimal128 (non-zero scale)");
            Series s = make_decimal128(dftu_utils_test::span_of<std::int64_t>(
                                           {12345, -100, 0, 999999}),
                                       38, 3);
            const Series back = spilled(s, dir, 1, TypeId::Decimal128);
            CHECK(back.data_type().decimal_scale() == 3);
            CHECK(std::memcmp(back.data<std::uint8_t>(), s.data<std::uint8_t>(),
                              4 * 16) == 0);
            // The scale must actually be used downstream: min() reads the
            // scaled value, so it only matches if decimal_scale survived.
            CHECK(scalar_value<double>(dftu_utils_test::ok(back.min())) ==
                  doctest::Approx(
                      scalar_value<double>(dftu_utils_test::ok(s.min()))));
        }
        {
            INFO("Decimal256");
            Series s = make_decimal256(
                dftu_utils_test::span_of<std::int64_t>({300, 100, 200, 100}));
            const Series back = spilled(s, dir, 2, TypeId::Decimal256);
            CHECK(back.data_type().decimal_scale() ==
                  s.data_type().decimal_scale());
            CHECK(std::memcmp(back.data<std::uint8_t>(), s.data<std::uint8_t>(),
                              4 * 32) == 0);
        }
        {
            INFO("FixedSizeBinary");
            Series s =
                make_fixed_size_binary(dftu_utils_test::span_of<dstd::String>(
                                           {"cccc", "aaaa", "bbbb", "dddd"}),
                                       4);
            const Series back = spilled(s, dir, 3, TypeId::FixedSizeBinary);
            REQUIRE(dftu_series_fixed_size(back.handle()) == 4);
            CHECK(std::memcmp(back.data<std::uint8_t>(), s.data<std::uint8_t>(),
                              4 * 4) == 0);
        }
    }

    TEST_CASE(
        "spill round-trips LargeString, LargeBinary and the temporal "
        "family") {
        const auto dir_owner = dftu_utils_test::ok(spill::Dir::create());
        spill::Dir& dir = *dir_owner;
        {
            INFO("LargeString");
            Series s = make_large_utf8({"hello", "", "world", "dftracer"});
            const Series back = spilled(s, dir, 0, TypeId::LargeString);
            CHECK(back.string_at(0) == "hello");
            CHECK(back.string_at(1) == "");
            CHECK(back.string_at(2) == "world");
            CHECK(back.string_at(3) == "dftracer");
        }
        {
            INFO("LargeBinary");
            Series s = make_large_binary({"c", "a", "b", "a"});
            const Series back = spilled(s, dir, 1, TypeId::LargeBinary);
            CHECK(back.string_at(0) == "c");
            CHECK(back.string_at(3) == "a");
        }
        {
            INFO("Date32");
            Series s = make_date32(
                dftu_utils_test::span_of<std::int32_t>({19000, -5, 0, 20000}));
            const Series back = spilled(s, dir, 2, TypeId::Date32);
            check_same_values<std::int32_t>(back, s);
        }
        {
            INFO("Date64");
            Series s = make_date64(dftu_utils_test::span_of<std::int64_t>(
                {1'700'000'000'000, -5, 0, 2'000'000'000}));
            const Series back = spilled(s, dir, 3, TypeId::Date64);
            check_same_values<std::int64_t>(back, s);
        }
        {
            INFO("Time32");
            Series s = make_time32(dftu_utils_test::span_of<std::int32_t>(
                {1000, -1, 0, 86399000}));
            REQUIRE(s.data<std::int32_t>()[1] == -1);
            REQUIRE(s.data<std::int32_t>()[3] == 86399000);
            const Series back = spilled(s, dir, 4, TypeId::Time32);
            check_same_values<std::int32_t>(back, s);
        }
        {
            INFO("Time64");
            Series s = make_time64(dftu_utils_test::span_of<std::int64_t>(
                {1000, -1, 0, 86399000000}));
            const Series back = spilled(s, dir, 5, TypeId::Time64);
            check_same_values<std::int64_t>(back, s);
        }
        {
            INFO("Timestamp");
            Series s = make_timestamp(
                dftu_utils_test::span_of<std::int64_t>({300, -1, 100, 0}));
            const Series back = spilled(s, dir, 6, TypeId::Timestamp);
            check_same_values<std::int64_t>(back, s);
        }
        {
            INFO("Duration");
            Series s = make_duration(
                dftu_utils_test::span_of<std::int64_t>({300, -1, 100, 0}));
            const Series back = spilled(s, dir, 7, TypeId::Duration);
            check_same_values<std::int64_t>(back, s);
        }
    }

    TEST_CASE("spill round-trips a LargeList") {
        const auto dir_owner = dftu_utils_test::ok(spill::Dir::create());
        spill::Dir& dir = *dir_owner;
        Series large_list = make_large_list_i64(
            dftu_utils_test::span_of<dstd::Vector<std::int64_t>>(
                {{3}, {1, 2}, {}, {1}}));
        const Series back = spilled(large_list, dir, 0, TypeId::LargeList);
        REQUIRE(back.length() == 4);
        CHECK(back.child(0).length() == 4);
        CHECK(back.offsets64()[2] == 3);
        CHECK(back.child(0).data<std::int64_t>()[1] == 1);
    }

    TEST_CASE("spill round-trips FixedSizeList and Map") {
        const auto dir_owner = dftu_utils_test::ok(spill::Dir::create());
        spill::Dir& dir = *dir_owner;
        Series fixed_list = make_fixed_size_list_i64(
            dftu_utils_test::span_of<dstd::Vector<std::int64_t>>(
                {{3, 3}, {1, 1}, {2, 2}, {1, 1}}));
        auto f = spill_round_trip(fixed_list, dir, 0);
        REQUIRE(f.has_value());
        CHECK(f->columns[0].type() == TypeId::FixedSizeList);
        CHECK(f->columns[0].length() == 4);
        CHECK(f->columns[0].child(0).length() == 8);
        Series map_col = make_map_string_i64(
            dftu_utils_test::span_of<
                dstd::Vector<dstd::Pair<dstd::String, std::int64_t>>>(
                {{{"c", 3}}, {{"a", 1}}, {{"b", 2}}, {{"a", 1}}}));
        auto m = spill_round_trip(map_col, dir, 1);
        REQUIRE(m.has_value());
        CHECK(m->columns[0].type() == TypeId::Map);
        CHECK(m->columns[0].length() == 4);
        CHECK(m->columns[0].child(0).num_children() == 2);
    }

    // Eager is the oracle: build a 2-column frame (Int64 key `k`, special-typed
    // `v`), run the same plan through LazyFrame::collect() and DataFrame's
    // eager ops, and assert the results match.
    TEST_CASE(
        "lazy filter/select/head/with_column match eager for the "
        "opaque-value types") {
        dstd::Vector<Series> values;
        values.push_back(make_float16(
            dftu_utils_test::span_of<float>({10.0f, 20.0f, 30.0f, 40.0f})));
        values.push_back(make_decimal128(
            dftu_utils_test::span_of<std::int64_t>({100, 200, 300, 400}), 38,
            2));
        values.push_back(make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({100, 200, 300, 400})));
        values.push_back(
            make_fixed_size_binary(dftu_utils_test::span_of<dstd::String>(
                                       {"aaaa", "bbbb", "cccc", "dddd"}),
                                   4));
        values.push_back(make_large_utf8({"a", "b", "c", "d"}));
        values.push_back(make_large_binary({"a", "b", "c", "d"}));
        for (Series& v : values) {
            INFO(dstd::String(type_name(v.type())));
            DataFrame src = keyed(v);

            // filter: k > 2
            {
                LazyFrame lf = src.lazy().filter(col(0) > std::int64_t{2});
                DataFrame lazy_r = run(lf.collect());
                Series mask = dftu_utils_test::eval_ok(col(0) > std::int64_t{2},
                                                       ptrs(src));
                DataFrame eager_r = src.filter(mask);
                REQUIRE(lazy_r.num_rows() == eager_r.num_rows());
                REQUIRE(lazy_r.num_rows() == 2);
                check_v_equal(lazy_r.columns[1], eager_r.columns[1]);
            }
            // select: keep only v
            {
                LazyFrame lf = src.lazy().select({"v"});
                DataFrame lazy_r = run(lf.collect());
                DataFrame eager_r = dftu_utils_test::ok(
                    src.select(dftu_utils_test::span_of<dstd::String>({"v"})));
                REQUIRE(lazy_r.columns.size() == 1);
                check_v_equal(lazy_r.columns[0], eager_r.columns[0]);
            }
            // head(2)
            {
                LazyFrame lf = src.lazy().head(2);
                DataFrame lazy_r = run(lf.collect(2));
                DataFrame eager_r = src.head(2);
                REQUIRE(lazy_r.num_rows() == 2);
                check_v_equal(lazy_r.columns[1], eager_r.columns[1]);
            }
            // with_column: copy v under a new name, unchanged
            {
                LazyFrame lf = src.lazy().with_column("v2", col(1));
                DataFrame lazy_r = run(lf.collect());
                DataFrame eager_r =
                    src.with_column("v2",
                                    dftu_utils_test::eval_ok(col(1), ptrs(src)))
                        .value();
                REQUIRE(lazy_r.columns.size() == 3);
                check_v_equal(lazy_r.columns[2], eager_r.columns[2]);
            }
        }
    }

    TEST_CASE("lazy sort_by on the value column matches eager") {
        dstd::Vector<Series> values;
        values.push_back(make_float16(
            dftu_utils_test::span_of<float>({30.0f, 10.0f, 20.0f, 10.0f})));
        values.push_back(make_decimal128(
            dftu_utils_test::span_of<std::int64_t>({300, 100, 200, 100}), 38,
            1));
        values.push_back(make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({300, 100, 200, 100})));
        values.push_back(
            make_fixed_size_binary(dftu_utils_test::span_of<dstd::String>(
                                       {"cccc", "aaaa", "bbbb", "aaaa"}),
                                   4));
        values.push_back(make_large_utf8({"c", "a", "b", "a"}));
        values.push_back(make_large_binary({"c", "a", "b", "a"}));
        for (Series& v : values) {
            INFO(dstd::String(type_name(v.type())));
            DataFrame src = keyed(v);
            LazyFrame lf = src.lazy().sort_by("v", false);
            DataFrame lazy_r = run(lf.collect());
            DataFrame eager_r = dftu_utils_test::ok(src.sort_by("v", false));
            REQUIRE(lazy_r.num_rows() == eager_r.num_rows());
            check_v_equal(lazy_r.columns[1], eager_r.columns[1]);
            // sort_by must reorder `k` in lockstep with `v`.
            const std::int64_t* lk = lazy_r.columns[0].data<std::int64_t>();
            const std::int64_t* ek = eager_r.columns[0].data<std::int64_t>();
            for (std::int64_t i = 0; i < lazy_r.num_rows(); ++i)
                CHECK(lk[i] == ek[i]);
        }
    }

    TEST_CASE("lazy group_by(Count) on an opaque value column matches eager") {
        dstd::Vector<std::int64_t> k{1, 1, 2, 2};
        Series vals = make_large_utf8({"p", "q", "r", "s"});
        DataFrame df;
        df.names = dstd::make_shared_strings({"k", "v"});
        df.columns.push_back(Series::flat_i64(k.data(), 4));
        df.columns.push_back(vals.share());

        dstd::Vector<GroupAgg> aggs = {{Agg::Count, "v", "v_count"}};
        DataFrame lazy_r = run(df.lazy().group_by("k", aggs).collect(2));
        DataFrame eager_r = dftu_utils_test::ok(df.group_by("k", aggs));
        REQUIRE(lazy_r.num_rows() == eager_r.num_rows());
        REQUIRE(lazy_r.num_rows() == 2);
        const std::int64_t* lc = lazy_r.columns[1].data<std::int64_t>();
        const std::int64_t* ec = eager_r.columns[1].data<std::int64_t>();
        for (std::int64_t i = 0; i < lazy_r.num_rows(); ++i)
            CHECK(lc[i] == ec[i]);
    }
}
