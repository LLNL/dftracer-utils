// SPDX-License-Identifier: MIT
// Edge types of concat and where: a diagonal concat widens binary and refuses
// types that have no common one, a join of dictionaries keeps its value type
// and refuses a code out of range, and where refuses operands whose type
// parameters differ.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

using Opt = dstd::Optional<dstd::String>;

DataFrame frame_of(Series column) {
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"x"});
    frame.columns.push_back(std::move(column));
    return frame;
}

dstd::Result<DataFrame> diagonal(const DataFrame& a, const DataFrame& b) {
    const DataFrame* parts[2] = {&a, &b};
    return concat(dstd::Span<const DataFrame* const>(parts, 2),
                  ConcatHow::Diagonal);
}

dstd::Result<Series> joined(const Series& a, const Series& b) {
    const Series* parts[2] = {&a, &b};
    return concat_columns(dstd::Span<const Series* const>(parts, 2));
}

dstd::Vector<Series> one_list(Series column) {
    dstd::Vector<Series> out;
    out.push_back(std::move(column));
    return out;
}

Series codes_of(dstd::Vector<std::int32_t> codes) {
    return Series::flat(TypeId::Int32, codes.data(),
                        static_cast<std::int64_t>(codes.size()));
}

}  // namespace

TEST_SUITE("concat and where edge types") {
    TEST_CASE("a diagonal concat of binary and large_binary keeps the bytes") {
        DataFrame a = frame_of(make_binary(Cells{dstd::String("ab"), Opt{}}));
        DataFrame b = frame_of(make_large_binary(Cells{dstd::String("cd")}));
        for (bool narrow_first : {true, false}) {
            DataFrame out = dftu_utils_test::ok(narrow_first ? diagonal(a, b)
                                                             : diagonal(b, a));
            const Series col = out.columns[0].materialize();
            REQUIRE(col.length() == 3);
            CHECK(col.null_count() == 1);
            const std::int64_t at_ab = narrow_first ? 0 : 1;
            const std::int64_t at_cd = narrow_first ? 2 : 0;
            CHECK(col.string_at(at_ab) == "ab");
            CHECK(col.string_at(at_cd) == "cd");
            CHECK(col.is_null(narrow_first ? 1 : 2));
        }
    }

    TEST_CASE("a diagonal concat stays wide next to a wide part of nulls") {
        const auto check = [](const DataFrame& narrow, const DataFrame& nulls,
                              TypeId wide) {
            for (bool nulls_first : {true, false}) {
                CAPTURE(nulls_first);
                const DataFrame out =
                    dftu_utils_test::ok(nulls_first ? diagonal(nulls, narrow)
                                                    : diagonal(narrow, nulls));
                CHECK(out.columns[0].type() == wide);
                const Series col = out.columns[0].materialize();
                CHECK(col.type() == wide);
                REQUIRE(col.length() == 3);
                CHECK(col.null_count() == 2);
                CHECK(col.string_at(nulls_first ? 2 : 0) == "ab");
            }
        };
        check(frame_of(make_string(Cells{dstd::String("ab")})),
              frame_of(make_large_utf8(Cells{Opt{}, Opt{}})),
              TypeId::LargeString);
        check(frame_of(make_binary(Cells{dstd::String("ab")})),
              frame_of(make_large_binary(Cells{Opt{}, Opt{}})),
              TypeId::LargeBinary);
    }

    TEST_CASE("a part of nulls of another type does not change that") {
        const DataFrame wide = frame_of(make_large_utf8(Cells{Opt{}}));
        const DataFrame other = frame_of(Series::nulls(TypeId::Int64, 1));
        const DataFrame text = frame_of(make_string(Cells{dstd::String("ab")}));
        const DataFrame* orders[][3] = {{&wide, &other, &text},
                                        {&wide, &text, &other},
                                        {&other, &wide, &text},
                                        {&text, &other, &wide}};
        for (const auto& parts : orders) {
            const DataFrame out = dftu_utils_test::ok(
                concat(dstd::Span<const DataFrame* const>(parts, 3),
                       ConcatHow::Diagonal));
            CHECK(out.columns[0].type() == TypeId::LargeString);
            CHECK(out.columns[0].null_count() == 2);
        }
    }

    TEST_CASE("a wide part of nulls of the other family does not change that") {
        const DataFrame text = frame_of(make_string(Cells{dstd::String("ab")}));
        const DataFrame wide = frame_of(make_large_utf8(Cells{Opt{}}));
        const DataFrame bytes = frame_of(make_large_binary(Cells{Opt{}}));
        const DataFrame* orders[][3] = {{&text, &wide, &bytes},
                                        {&text, &bytes, &wide},
                                        {&wide, &bytes, &text}};
        for (const auto& parts : orders)
            CHECK(dftu_utils_test::ok(
                      concat(dstd::Span<const DataFrame* const>(parts, 3),
                             ConcatHow::Diagonal))
                      .columns[0]
                      .type() == TypeId::LargeString);
    }

    TEST_CASE("a struct field stays wide next to a wide part of nulls") {
        const auto row = [](Series field) {
            dstd::Vector<Series> fields;
            fields.push_back(std::move(field));
            return Series::structs(dstd::Vector<dstd::String>{"s"},
                                   std::move(fields));
        };
        const Series text = row(make_string(Cells{dstd::String("ab")}));
        const Series null = row(make_large_utf8(Cells{Opt{}}));
        for (const bool null_first : {true, false}) {
            CAPTURE(null_first);
            const Series out = dftu_utils_test::ok(
                null_first ? joined(null, text) : joined(text, null));
            const Series field = out.child(0);
            CHECK(field.type() == TypeId::LargeString);
            CHECK(field.string_at(null_first ? 1 : 0) == "ab");
            CHECK(field.is_null(null_first ? 0 : 1));
        }
    }

    TEST_CASE(
        "a diagonal concat of fixed_size_binary and int64 is a type error") {
        DataFrame a = frame_of(make_fixed_size_binary(
            dstd::Vector<dstd::String>{"abcd", "efgh"}, 4));
        const dstd::Vector<std::int64_t> values{1, 2};
        DataFrame b = frame_of(Series::flat_i64(values.data(), 2));
        for (bool fixed_first : {true, false}) {
            const auto out = fixed_first ? diagonal(a, b) : diagonal(b, a);
            REQUIRE_FALSE(out.has_value());
            CHECK(dstd::String(out.error().c_str()).find("incompatible") !=
                  dstd::String::npos);
        }
    }

    TEST_CASE("dictionaries with no value join into a null dictionary") {
        Series a = dftu_utils_test::ok(
            dictionary_of(codes_of({0, 0}), make_large_utf8(Cells{Opt{}})));
        Series b = dftu_utils_test::ok(
            dictionary_of(codes_of({0}), make_large_utf8(Cells{Opt{}})));
        Series out = dftu_utils_test::ok(joined(a, b));
        REQUIRE(out.valid());
        CHECK(out.encoding() == Encoding::Dictionary);
        CHECK(out.type() == TypeId::LargeString);
        REQUIRE(out.length() == 3);
        CHECK(out.null_count() == 3);
        CHECK(out.handle()->child()->length == 1);
    }

    TEST_CASE("a valid row over an empty dictionary is an error") {
        Series values = make_string(Cells{});
        Series bad = dictionary_from_codes(dstd::Vector<std::int32_t>{0},
                                           std::move(values), nullptr);
        Series good = dftu_utils_test::ok(dictionary_of(
            codes_of({0}), make_string(Cells{dstd::String("x")})));
        const auto out = joined(bad, good);
        REQUIRE_FALSE(out.has_value());
        CHECK(dstd::String(out.error().c_str()).find("out of range") !=
              dstd::String::npos);
    }

    TEST_CASE("a code out of range in a dictionary join is an error") {
        Series bad = dictionary_from_codes(
            dstd::Vector<std::int32_t>{0, 5},
            make_string(Cells{dstd::String("x")}), nullptr);
        Series good = dftu_utils_test::ok(dictionary_of(
            codes_of({0}), make_string(Cells{dstd::String("x")})));
        for (bool bad_first : {true, false}) {
            const auto out = bad_first ? joined(bad, good) : joined(good, bad);
            REQUIRE_FALSE(out.has_value());
            CHECK(dstd::String(out.error().c_str()).find("out of range") !=
                  dstd::String::npos);
        }
    }

    TEST_CASE("a null column of no rows has no validity bitmap") {
        const Series like = make_string(Cells{dstd::String("x")});
        const Series none = null_column_like(like, 0);
        REQUIRE(none.valid());
        CHECK(none.length() == 0);
        CHECK_FALSE(static_cast<bool>(none.handle()->validity.block()));
        const Series list = null_column_like(
            Series::list(dstd::Vector<std::int32_t>{0, 1},
                         make_string(Cells{dstd::String("x")})),
            0);
        REQUIRE(list.valid());
        CHECK_FALSE(static_cast<bool>(list.handle()->validity.block()));
    }

    TEST_CASE("where refuses fixed_size_binary operands of different widths") {
        Series wide = make_fixed_size_binary(
            dstd::Vector<dstd::String>{"abcd", "efgh"}, 4);
        Series narrow =
            make_fixed_size_binary(dstd::Vector<dstd::String>{"ab", "cd"}, 2);
        const std::uint8_t bits = 0b01;
        const Series mask = Series::flat(TypeId::Bool, &bits, 2);
        CHECK_FALSE(wide.where(mask, narrow).valid());
        Series same = make_fixed_size_binary(
            dstd::Vector<dstd::String>{"wxyz", "0123"}, 4);
        const Series picked = wide.where(mask, same);
        REQUIRE(picked.valid());
        CHECK(std::memcmp(picked.data<char>(), "abcd0123", 8) == 0);
    }
}

TEST_CASE("concat keeps the value in the finer unit or scale") {
    const std::int64_t a[] = {2}, b[] = {3}, both[] = {2000, 3};
    const std::int32_t x[] = {2}, y[] = {3}, xy[] = {2000, 3};
    const auto check = [](Series first, Series second, Series want) {
        CAPTURE(static_cast<int>(want.type()));
        const auto verify = [&](const Series& out) {
            const Series flat = out.materialize();
            REQUIRE(flat.length() == 2);
            REQUIRE(flat.data_type() == want.data_type());
            CHECK(std::memcmp(flat.data<char>(), want.data<char>(),
                              buffer_bytes(want.type(), 2)) == 0);
        };
        verify(dftu_utils_test::ok(joined(first, second)));
        dstd::Vector<Series> chunks;
        dstd::String bytes;
        for (const Series* col : {&first, &second})
            dftu_utils_test::ok(spill::put_series(bytes, *col));
        const auto* p = reinterpret_cast<const std::uint8_t*>(bytes.data());
        const auto* end = p + bytes.size();
        for (const Series* col : {&first, &second}) {
            chunks.push_back(dftu_utils_test::ok(spill::get_series(p, end)));
            CHECK(chunks.back().data_type() == col->data_type());
        }
        verify(dftu_utils_test::ok(chunked_column(std::move(chunks))));
        const DataFrame left = frame_of(std::move(first));
        const DataFrame right = frame_of(std::move(second));
        const DataFrame* parts[] = {&left, &right};
        for (auto how : {ConcatHow::Vertical, ConcatHow::Diagonal})
            verify(dftu_utils_test::ok(concat(parts, how)).columns[0]);
        const LazyFrame plan = left.lazy().concat(right.lazy());
        REQUIRE(plan.status().has_value());
        CHECK(plan.output_schema().fields[0].type == want.data_type());
        verify(run(plan.collect(1)).columns[0]);
    };
    for (auto type : {TypeId::Timestamp, TypeId::Duration, TypeId::Time64})
        check(make_temporal<std::int64_t>(type, a, TimeUnit::Micro),
              make_temporal<std::int64_t>(type, b, TimeUnit::Nano),
              make_temporal<std::int64_t>(type, both, TimeUnit::Nano));
    check(make_time32(x, TimeUnit::Second), make_time32(y), make_time32(xy));
    check(make_time32(x), make_time64(b), make_time64(both));
    for (auto type : {TypeId::Decimal128, TypeId::Decimal256})
        check(make_decimal(type, a, 5, 1), make_decimal(type, b, 6, 4),
              make_decimal(type, both, 8, 4));
}

TEST_CASE("mixed units reach sort and group by in the same unit") {
    const std::int64_t a[] = {2}, b[] = {3, 2000};
    const auto left = frame_of(make_timestamp(a, TimeUnit::Milli));
    const auto right = frame_of(make_timestamp(b));
    const auto plan = left.lazy().concat(right.lazy());
    const dstd::String keys[] = {"x"};
    CHECK_FALSE(left.join(right, keys).has_value());
    for (auto budget : {0, 1}) {
        auto sorted = plan.sort_by("x").memory_budget(budget);
        auto grouped =
            plan.group_by("x", dstd::Vector<GroupAgg>{{Agg::Count, "", "n"}})
                .memory_budget(budget);
        auto out = run(sorted.collect(1));
        CHECK(i64_col(out, "x") == dstd::Vector<I>{3, 2000, 2000});
        auto groups = run(grouped.collect(1));
        CHECK(groups.num_rows() == 2);
        CHECK(groups.columns[0].data_type() == right.columns[0].data_type());
        auto join = left.lazy().join(right.lazy(), {"x"}).memory_budget(budget);
        CHECK_FALSE(
            default_runtime().submit(join.collect(1)).get().has_value());
    }
}

TEST_CASE("concat refuses overflow and a change of zone") {
    const std::int64_t a[] = {INT64_MAX}, b[] = {1};
    const Series fine = make_timestamp(b);
    CHECK_FALSE(joined(make_timestamp(a, TimeUnit::Second), fine));
    CHECK_FALSE(joined(make_timestamp(b, TimeUnit::Micro, ""), fine));
    CHECK_FALSE(joined(make_timestamp(b, TimeUnit::Micro, "Asia/Tokyo"), fine));
    CHECK_FALSE(joined(make_decimal128(a, 38, 0), make_decimal128(b, 38, 21)));
}

TEST_CASE("concat refuses a change of zone in dictionaries over one buffer") {
    const std::int64_t times[] = {1, 2};
    const Series utc = make_timestamp(times);
    const auto row = [](const Series& values) {
        return Series::structs({"t"},
                               one_list(dftu_utils_test::ok(
                                   dictionary_of(codes_of({0, 1}), values))));
    };
    CHECK(joined(row(utc), row(utc)));
    CHECK_FALSE(joined(row(utc), row(utc.with_timezone("Asia/Tokyo"))));
}

TEST_CASE("a part with no values takes the zone of the others") {
    const std::int64_t a[] = {5};
    const Series zoned = make_timestamp(a, TimeUnit::Micro, "Asia/Tokyo");
    for (std::int64_t n : {0, 2}) {
        const Series none = Series::nulls(TypeId::Timestamp, n);
        const Series out = dftu_utils_test::ok(joined(none, zoned));
        CHECK(out.data_type() == zoned.data_type());
        CHECK(out.length() == n + 1);
        CHECK(out.null_count() == n);
        CHECK(out.data<std::int64_t>()[n] == 5);
    }
}

TEST_CASE("nulls builds wide strings and binary without a width") {
    for (auto t : {TypeId::LargeString, TypeId::LargeBinary}) {
        const Series s = Series::nulls(t, 3);
        REQUIRE(s.valid());
        CHECK(s.type() == t);
        CHECK(s.length() == 3);
        CHECK(s.null_count() == 3);
        CHECK(s.is_null(2));
    }
    CHECK_FALSE(Series::nulls(TypeId::FixedSizeBinary, 3).valid());
}

TEST_CASE("only timestamps with no values borrow a time zone") {
    const std::int64_t value[] = {5};
    const Series tokyo = make_timestamp(value, TimeUnit::Micro, "Asia/Tokyo");
    for (auto type : {TypeId::Int64, TypeId::String})
        CHECK_FALSE(joined(tokyo, Series::nulls(type, 0)));
    const Series utc = make_timestamp(value);
    const auto out = dftu_utils_test::ok(joined(utc.head(0), tokyo));
    CHECK(out.data_type() == tokyo.data_type());
    const Series nanos = make_timestamp(value, TimeUnit::Nano);
    const auto finer =
        dftu_utils_test::ok(joined(null_column_like(nanos, 1), tokyo));
    CHECK(finer.data_type() == timestamp(TimeUnit::Nano, "Asia/Tokyo"));
    CHECK(finer.is_null(0));
    CHECK(finer.data<std::int64_t>()[1] == 5000);
    const auto none = Series::nulls(TypeId::Timestamp, 1);
    const auto nulls =
        dftu_utils_test::ok(joined(none, null_column_like(tokyo, 1)));
    CHECK(nulls.data_type() == tokyo.data_type());
    CHECK(nulls.null_count() == 2);
}

TEST_CASE("a number under a null struct keeps its part in the field type") {
    const std::int64_t hidden[] = {7}, more[] = {9};
    const float shown[] = {1.5F};
    Series null = Series::structs({"a"}, one_list(Series::flat_i64(hidden, 1)));
    null.handle()->validity = new_buffer(1);
    writable(null.handle()->validity)[0] = 0;
    null.handle()->null_count = 1;
    for (const bool has_more : {false, true}) {
        CAPTURE(has_more);
        auto fields = one_list(Series::flat(TypeId::Float32, shown, 1));
        if (has_more) fields.push_back(Series::flat_i64(more, 1));
        const Series row = has_more
                               ? Series::structs({"a", "b"}, std::move(fields))
                               : Series::structs({"a"}, std::move(fields));
        const Series out = dftu_utils_test::ok(joined(null, row));
        CHECK(out.is_null(0));
        REQUIRE(out.child(0).type() == TypeId::Float64);
        CHECK(out.child(0).data<double>()[1] == 1.5);
        if (has_more) CHECK(out.child(1).data<std::int64_t>()[1] == 9);
    }
}

TEST_CASE("a repeated text value joins with other text parts") {
    for (const char* text : {"z", "a value longer than a view holds"}) {
        CAPTURE(text);
        const dstd::String one[] = {text}, b[] = {"b"};
        Series same = Series::strings(one);
        same.handle()->encoding = Encoding::Constant;
        same.handle()->length = 3;
        same.handle()->validity = new_buffer(1);
        writable(same.handle()->validity)[0] = 0b101;
        same.handle()->null_count = 1;
        const Series out =
            dftu_utils_test::ok(joined(Series::strings(b), same));
        REQUIRE(out.length() == 4);
        CHECK(out.string_at(0) == "b");
        CHECK(out.string_at(1) == text);
        CHECK(out.is_null(2));
        CHECK(out.string_at(3) == text);
    }
}

TEST_CASE("a hidden time out of range leaves the types of other fields") {
    const auto row = [](Series number, std::int64_t time, TimeUnit unit) {
        const dstd::Vector<std::int64_t> times{time};
        auto fields = one_list(std::move(number));
        fields.push_back(make_timestamp(times, unit));
        return Series::structs({"a", "t"}, std::move(fields));
    };
    const float shown[] = {1.5F};
    const std::int64_t hidden[] = {7};
    const std::int32_t offsets[] = {0, 1};
    for (const bool in_list : {false, true}) {
        CAPTURE(in_list);
        Series left =
            row(Series::flat(TypeId::Float32, shown, 1), 5, TimeUnit::Nano);
        Series right =
            row(Series::flat_i64(hidden, 1),
                std::numeric_limits<std::int64_t>::max(), TimeUnit::Milli);
        if (in_list) {
            left = Series::list(offsets, std::move(left));
            right = Series::list(offsets, std::move(right));
        }
        CHECK_FALSE(joined(left, right));
        right.handle()->validity = new_buffer(1);
        writable(right.handle()->validity)[0] = 0;
        right.handle()->null_count = 1;
        const Series out = dftu_utils_test::ok(joined(left, right));
        CHECK_FALSE(out.is_null(0));
        CHECK(out.is_null(1));
        const Series rows = in_list ? out.child(0) : out.share();
        CHECK(rows.length() == (in_list ? 1 : 2));
        REQUIRE(rows.child(0).type() == TypeId::Float64);
        CHECK(rows.child(0).data<double>()[0] == 1.5);
        CHECK(rows.child(1).data<std::int64_t>()[0] == 5);
    }
}

TEST_CASE("a broken value under a null row is refused") {
    const std::int64_t values[] = {7, 8};
    const float other[] = {1.5F};
    const Series plain = Series::structs(
        {"a"}, one_list(Series::flat(TypeId::Float32, other, 1)));
    for (const bool has_codes : {false, true}) {
        CAPTURE(has_codes);
        Series broken =
            has_codes
                ? dictionary_from_codes(dstd::Vector<std::int32_t>{9},
                                        Series::flat_i64(values, 2), nullptr)
                : selection_over(Series::flat_i64(values, 2), {9});
        Series hidden = Series::structs({"a"}, one_list(std::move(broken)));
        hidden.handle()->validity = new_buffer(1);
        writable(hidden.handle()->validity)[0] = 0;
        hidden.handle()->null_count = 1;
        CHECK_FALSE(joined(hidden, plain));
    }
}
