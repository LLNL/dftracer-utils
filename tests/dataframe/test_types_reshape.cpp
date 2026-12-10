// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <stdexcept>

// Reshaping/dedupe-key coverage for the non-native-constructor logical types:
// sort_by_multi, unique, to_dummies, pivot, unpivot and explode. Table-driven
// with a default-less switch, so a new TypeId with no row here fails.
#include <dataframe/builders_types.h>
#include <dataframe/type_matrix_rows.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/scalar.h>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

enum Op {
    OpSortMulti,
    OpUnique,
    OpToDummies,
    OpPivot,
    OpUnpivotConcat,
    OpCount,
};

struct TypeRow {
    TypeId id;
    Series (*build)();         // {third, first, second, first}: 3 distinct
    Series (*build_needle)();  // the value rows 1 and 3 share
    Support ops[OpCount];
    double expect_sum;         // sum of build(), for the unpivot concat check
};

const TypeRow TYPE_ROWS[] = {
    // id, build, needle, {sort_multi, unique, to_dummies, pivot,
    //   unpivot_concat}, expect_sum
    {TypeId::Float16, build_float16, needle_float16, {C, C, C, C, C}, 7.0},
    {TypeId::Decimal128,
     build_decimal128,
     needle_decimal128,
     {C, C, C, C, C},
     700.0},
    {TypeId::Decimal256,
     build_decimal256,
     needle_decimal256,
     {C, C, C, C, C},
     700.0},
    {TypeId::FixedSizeBinary,
     build_fixed_size_binary,
     needle_fixed_size_binary,
     {C, C, C, C, C},
     0.0},
    {TypeId::LargeString,
     build_large_string,
     needle_large_string,
     {C, C, C, C, C},
     0.0},
    {TypeId::LargeBinary,
     build_large_binary,
     needle_large_binary,
     {C, C, C, C, C},
     0.0},
    {TypeId::LargeList,
     build_large_list,
     needle_large_list,
     {R, R, R, R, C},
     0.0},
    {TypeId::FixedSizeList,
     build_fixed_size_list,
     needle_fixed_size_list,
     {R, R, R, R, C},
     0.0},
    {TypeId::Map, build_map, needle_map, {R, R, R, R, C}, 0.0},
};

/// Types this file owns. No default case, so a new TypeId forces a decision.

DataFrame frame_of(dstd::StringView col_name, const Series& s) {
    DataFrame df;
    df.names = dstd::make_shared_strings({col_name});
    df.columns.push_back(s.share());
    return df;
}

}  // namespace

TEST_SUITE("dataframe_types_reshape") {
    TEST_CASE("every audited TypeId has a matrix row") {
        check_every_audited_type_has_row(TYPE_ROWS);
    }

    TEST_CASE("sort_by_multi orders by the real value, not a collapsed key") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df;
            df.names = dstd::make_shared_strings({"k", "id"});
            df.columns.push_back(row.build().share());
            dstd::Vector<std::int64_t> ids{0, 1, 2, 3};
            df.columns.push_back(Series::flat_i64(ids.data(), 4));

            if (row.ops[OpSortMulti] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.sort_by_multi(
                        dftu_utils_test::span_of<dstd::String>({"k"}), false),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame sorted = dftu_utils_test::ok(df.sort_by_multi(
                dftu_utils_test::span_of<dstd::String>({"k"}), false));
            REQUIRE(sorted.num_rows() == 4);
            Series id_col = sorted.column("id");
            const std::int64_t* p = id_col.data<std::int64_t>();
            REQUIRE(p != nullptr);
            CHECK(p[0] == 1);
            CHECK(p[1] == 3);
            CHECK(p[2] == 2);
            CHECK(p[3] == 0);
        }
    }

    TEST_CASE("unique drops exactly the duplicate row, not more or fewer") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df = frame_of("k", row.build());
            if (row.ops[OpUnique] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.unique(),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame u = dftu_utils_test::ok(df.unique());
            REQUIRE(u.num_rows() == 3);
            Series mask = u.column("k").is_in(row.build_needle());
            REQUIRE(mask.valid());
            const std::uint8_t* bits = mask.data<std::uint8_t>();
            REQUIRE(bits != nullptr);
            int hits = 0;
            for (std::int64_t i = 0; i < 3; ++i)
                hits += (bits[i >> 3] >> (i & 7)) & 1;
            CHECK(hits == 1);
        }
    }

    TEST_CASE("to_dummies names and bit-packs each distinct value") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df = frame_of("k", row.build());
            if (row.ops[OpToDummies] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.to_dummies("k"),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame d = dftu_utils_test::ok(df.to_dummies("k"));
            REQUIRE(d.num_columns() == 3);
            CHECK(d.names[0] != d.names[1]);
            CHECK(d.names[1] != d.names[2]);
            CHECK(d.names[0] != d.names[2]);
            // Ascending order: col 0 = "first" (rows 1,3), col 1 = "second"
            // (row 2), col 2 = "third" (row 0).
            const std::int8_t* c0 = d.column(d.names[0]).data<std::int8_t>();
            const std::int8_t* c1 = d.column(d.names[1]).data<std::int8_t>();
            const std::int8_t* c2 = d.column(d.names[2]).data<std::int8_t>();
            REQUIRE((c0 && c1 && c2));
            CHECK((c0[0] == 0 && c0[1] == 1 && c0[2] == 0 && c0[3] == 1));
            CHECK((c1[0] == 0 && c1[1] == 0 && c1[2] == 1 && c1[3] == 0));
            CHECK((c2[0] == 1 && c2[1] == 0 && c2[2] == 0 && c2[3] == 0));
        }
    }

    TEST_CASE("pivot keys distinct index values into distinct rows") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df;
            df.names = dstd::make_shared_strings({"idx", "on", "val"});
            df.columns.push_back(row.build().share());
            dstd::Vector<std::int64_t> on{0, 1, 0, 1};
            dstd::Vector<std::int64_t> val{0, 1, 2, 3};
            df.columns.push_back(Series::flat_i64(on.data(), 4));
            df.columns.push_back(Series::flat_i64(val.data(), 4));

            if (row.ops[OpPivot] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.pivot("idx", "on", "val", "first"),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame p =
                dftu_utils_test::ok(df.pivot("idx", "on", "val", "first"));
            REQUIRE(p.num_rows() == 3);
            REQUIRE(p.num_columns() == 3);
            Series col0 = p.column("0");
            Series col1 = p.column("1");
            REQUIRE(col0.valid());
            REQUIRE(col1.valid());
            const std::int64_t* c0 = col0.data<std::int64_t>();
            const std::int64_t* c1 = col1.data<std::int64_t>();
            REQUIRE((c0 && c1));
            // Rows: {first, second, third}. (first, on=1) keeps the
            // first-seen value (1), not row 3's later duplicate-key value.
            CHECK(col0.is_null(0));
            CHECK(c1[0] == 1);
            CHECK_FALSE(col0.is_null(1));
            CHECK(c0[1] == 2);
            CHECK(col1.is_null(1));
            CHECK_FALSE(col0.is_null(2));
            CHECK(c0[2] == 0);
            CHECK(col1.is_null(2));
        }
    }

    TEST_CASE("unpivot concatenates value_vars without losing rows") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df;
            df.names = dstd::make_shared_strings({"id", "v1", "v2"});
            dstd::Vector<std::int64_t> id{0, 1, 2, 3};
            df.columns.push_back(Series::flat_i64(id.data(), 4));
            df.columns.push_back(row.build().share());
            df.columns.push_back(row.build().share());

            if (row.ops[OpUnpivotConcat] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.unpivot(
                        dftu_utils_test::span_of<dstd::String>({"id"}),
                        dftu_utils_test::span_of<dstd::String>({"v1", "v2"})),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame m = dftu_utils_test::ok(df.unpivot(
                dftu_utils_test::span_of<dstd::String>({"id"}),
                dftu_utils_test::span_of<dstd::String>({"v1", "v2"})));
            REQUIRE(m.num_rows() == 8);
            Series value = m.column("value");
            REQUIRE(value.valid());
            const bool large =
                row.id == TypeId::LargeString || row.id == TypeId::LargeBinary;
            // Large text parts concatenate into a narrow view column.
            CHECK(value.type() ==
                  (row.id == TypeId::LargeString   ? TypeId::String
                   : row.id == TypeId::LargeBinary ? TypeId::Binary
                                                   : row.id));
            if (row.id == TypeId::LargeList ||
                row.id == TypeId::FixedSizeList || row.id == TypeId::Map) {
                // A sum of nested values is refused; the joined child is the
                // check: both value_vars hold every row's elements.
                CHECK(value.child(0).length() ==
                      2 * row.build().child(0).length());
                continue;
            }
            if (row.id == TypeId::FixedSizeBinary) {
                // A sum of bytes is refused; both value_vars hold the rows.
                const Series one = row.build();
                const std::size_t bytes =
                    static_cast<std::size_t>(one.length()) *
                    static_cast<std::size_t>(one.handle()->fixed_size());
                REQUIRE(value.length() == 2 * one.length());
                CHECK(std::memcmp(value.data<char>(), one.data<char>(),
                                  bytes) == 0);
                CHECK(std::memcmp(value.data<char>() + bytes, one.data<char>(),
                                  bytes) == 0);
                continue;
            }
            if (large) {
                // A sum of text is refused; the values, in order, are the
                // check.
                const char* want[] = {"c", "a", "b", "a", "c", "a", "b", "a"};
                for (int i = 0; i < 8; ++i)
                    CHECK(value.string_at(i) == want[i]);
                continue;
            }
            CHECK(scalar_value<double>(dftu_utils_test::ok(value.sum())) ==
                  doctest::Approx(2.0 * row.expect_sum));
        }
    }

    TEST_CASE("explode refuses every non-List type by name") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            DataFrame df = frame_of("k", row.build());
            if (row.id == TypeId::LargeList) {
                // A LargeList explodes as the List it narrows to.
                CHECK(df.explode("k").has_value());
                continue;
            }
            dftu_utils_test::expect_error(
                df.explode("k"),
                dftracer::utils::common::ErrorCode::InvalidArgument);
            dftu_utils_test::expect_error(
                df.unnest("k"),
                dftracer::utils::common::ErrorCode::InvalidArgument);
        }
    }

    TEST_CASE("unnest refuses a struct field name with a NUL byte") {
        std::int64_t counts[1] = {5};
        dstd::Vector<Series> fields;
        fields.push_back(Series::flat_i64(counts, 1));
        const dstd::String name("a\0b", 3);
        Series elems = Series::structs(dstd::Span<const dstd::String>(&name, 1),
                                       std::move(fields));
        DataFrame df;
        df.names = dstd::make_shared_strings({"tk"});
        df.columns.push_back(Series::list(
            dftu_utils_test::span_of<std::int32_t>({0, 1}), std::move(elems)));
        dftu_utils_test::expect_error(
            df.unnest("tk"),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        CHECK(df.explode("tk").has_value());
    }

    TEST_CASE(
        "unnest drops empty lists, keeps them on request, flattens "
        "a struct element") {
        std::int64_t ids[3] = {1, 2, 3};
        std::int64_t counts[3] = {5, 7, 9};
        dstd::Vector<Series> fields;
        fields.push_back(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"read", "write", "open"})));
        fields.push_back(Series::flat_i64(counts, 3));
        Series elems = Series::structs({"value", "count"}, std::move(fields));
        DataFrame df;
        df.names = dstd::make_shared_strings({"pid", "tk"});
        df.columns.push_back(Series::flat_i64(ids, 3));
        df.columns.push_back(
            Series::list(dftu_utils_test::span_of<std::int32_t>({0, 2, 2, 3}),
                         std::move(elems)));

        DataFrame dropped = dftu_utils_test::ok(df.unnest("tk"));
        CHECK(dstd::to_strings(dropped.names) ==
              dstd::Vector<dstd::String>{"pid", "value", "count"});
        REQUIRE(dropped.num_rows() == 3);
        Series dpid = dropped.column("pid").materialize();
        CHECK(dpid.data<std::int64_t>()[1] == 1);
        CHECK(dpid.data<std::int64_t>()[2] == 3);
        CHECK(dropped.column("count").materialize().data<std::int64_t>()[1] ==
              7);
        CHECK(dropped.column("value").materialize().string_at(2) == "open");

        DataFrame kept = dftu_utils_test::ok(df.unnest("tk", true));
        REQUIRE(kept.num_rows() == 4);
        Series pid = kept.column("pid").materialize();
        CHECK(pid.data<std::int64_t>()[2] == 2);
        CHECK(pid.data<std::int64_t>()[3] == 3);
        Series count = kept.column("count").materialize();
        CHECK(count.is_null(2));
        CHECK(count.data<std::int64_t>()[3] == 9);

        DataFrame plain = dftu_utils_test::ok(df.explode("tk"));
        CHECK(dstd::to_strings(plain.names) ==
              dstd::Vector<dstd::String>{"pid", "tk"});
        CHECK(plain.num_rows() == 4);
        dftu_utils_test::expect_error(
            df.unnest("nope"), dftracer::utils::common::ErrorCode::NotFound);
    }
}
