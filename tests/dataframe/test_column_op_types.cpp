// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/lazy/column_op_types.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <string_view>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using lazy_internal::column_op_type;

namespace {

DataFrame run(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

dftu_scalar int_scalar(std::int64_t v) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = v;
    return s;
}

dftu_scalar float_scalar(double v) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_F64;
    s.value.d = v;
    return s;
}

dftu_scalar text_scalar(dstd::StringView v) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_STR;
    s.len = static_cast<std::uint32_t>(v.size());
    s.value.s = v.data();
    return s;
}

dftu_scalar null_scalar() {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_NULL;
    return s;
}

dftu_scalar unsigned_scalar(std::uint64_t v) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_U64;
    s.value.u = v;
    return s;
}

struct Call {
    dstd::CStringView op;
    dftu_scalar a;
    dstd::CStringView text = "";
    dftu_scalar b = int_scalar(0);
};

// Each op of the table with the arguments the Python layer gives it, and one
// more where the argument changes the type.
dstd::Vector<Call> calls() {
    dstd::Vector<Call> out;
    const auto add = [&](dstd::CStringView op, dftu_scalar a = int_scalar(0),
                         dstd::CStringView text = "",
                         dftu_scalar b = int_scalar(0)) {
        out.push_back(Call{op, a, text, b});
    };
    for (const char* op : {"dftu.hash.fnv1a",
                           "dftu.series.arccos",
                           "dftu.series.arccosh",
                           "dftu.series.arcsin",
                           "dftu.series.arcsinh",
                           "dftu.series.arctan",
                           "dftu.series.arctanh",
                           "dftu.series.argsort",
                           "dftu.series.bfill",
                           "dftu.series.bitwise_count_ones",
                           "dftu.series.bitwise_count_zeros",
                           "dftu.series.bitwise_leading_ones",
                           "dftu.series.bitwise_leading_zeros",
                           "dftu.series.bitwise_trailing_ones",
                           "dftu.series.bitwise_trailing_zeros",
                           "dftu.series.cbrt",
                           "dftu.series.cos",
                           "dftu.series.cosh",
                           "dftu.series.cot",
                           "dftu.series.cum_count",
                           "dftu.series.cum_prod",
                           "dftu.series.cummax",
                           "dftu.series.cummin",
                           "dftu.series.cumsum",
                           "dftu.series.diff",
                           "dftu.series.drop_nans",
                           "dftu.series.drop_nulls",
                           "dftu.series.dt_date",
                           "dftu.series.dt_time",
                           "dftu.series.erf",
                           "dftu.series.erfc",
                           "dftu.series.ffill",
                           "dftu.series.fill_nan",
                           "dftu.series.interpolate",
                           "dftu.series.is_duplicated",
                           "dftu.series.is_finite",
                           "dftu.series.is_infinite",
                           "dftu.series.is_nan",
                           "dftu.series.is_unique",
                           "dftu.series.log10",
                           "dftu.series.pct_change",
                           "dftu.series.reverse",
                           "dftu.series.sin",
                           "dftu.series.sinh",
                           "dftu.series.tan",
                           "dftu.series.tanh"})
        add(op);
    for (const std::int64_t unit : {0, 1, 2, 3})
        add("dftu.series.dt_as_unit", int_scalar(unit));
    // Every TypeId, and the two values past the last.
    for (std::int64_t to = 0; to <= 32; ++to)
        add("dftu.series.cast", int_scalar(to));
    for (const std::int64_t part : {0, 3, 7, 15})
        add("dftu.series.dt_part", int_scalar(part));
    add("dftu.series.dt_format", int_scalar(2), "%Y");
    add("dftu.series.dt_round", int_scalar(3600000000));
    for (const char* op : {"dftu.series.ewm_mean", "dftu.series.ewm_std"})
        add(op, float_scalar(0.5));
    for (const char* op :
         {"dftu.series.rank", "dftu.series.rolling",
          "dftu.series.rolling_median", "dftu.series.rolling_quantile",
          "dftu.series.rolling_std", "dftu.series.rolling_var",
          "dftu.series.shift", "dftu.series.sort"})
        add(op, int_scalar(2));
    for (const char* op :
         {"dftu.series.floordiv", "dftu.series.floordiv_or_zero",
          "dftu.series.mod", "dftu.series.mod_or_zero", "dftu.series.pow"})
        add(op);
    for (const char* op :
         {"dftu.series.floordiv_or_zero_scalar", "dftu.series.floordiv_scalar",
          "dftu.series.mod_or_zero_scalar", "dftu.series.mod_scalar",
          "dftu.series.pow_scalar"}) {
        add(op, int_scalar(2));
        add(op, float_scalar(0.5));
    }
    add("dftu.series.mul_scalar", int_scalar(1000));
    add("dftu.series.mul_scalar", float_scalar(1.5));
    for (const char* op :
         {"dftu.series.floordiv_or_zero_scalar", "dftu.series.floordiv_scalar",
          "dftu.series.mod_or_zero_scalar", "dftu.series.mod_scalar",
          "dftu.series.mul_scalar", "dftu.series.pow_scalar"}) {
        add(op, unsigned_scalar(3));
        add(op, text_scalar("x"));
        add(op, null_scalar());
    }
    for (const char* op :
         {"dftu.series.str_case", "dftu.series.str_count",
          "dftu.series.str_extract", "dftu.series.str_pad_end",
          "dftu.series.str_pad_start", "dftu.series.str_remove_prefix",
          "dftu.series.str_remove_suffix", "dftu.series.str_slice_stop",
          "dftu.series.str_zfill"})
        add(op, int_scalar(1), "a");
    add("dftu.series.str_extract", int_scalar(1), "(a)");
    add("dftu.series.str_extract", int_scalar(0), "a");
    add("dftu.series.str_extract", int_scalar(2), "(a)");
    add("dftu.series.str_extract", int_scalar(-1), "(a)");
    add("dftu.series.str_extract", int_scalar(1), "(");
    add("dftu.series.str_extract", float_scalar(1.0), "(a)");
    add("dftu.series.tz_localize", int_scalar(0), "UTC");
    add("dftu.series.tz_localize", int_scalar(0), "");
    add("dftu.series.with_timezone", int_scalar(0), "Asia/Tokyo");
    add("dftu.series.with_timezone", int_scalar(0), "");
    add("dftu.series.with_timezone", int_scalar(0), "No/SuchZone");
    // The options that the time zone and calendar ops refuse before they read
    // a row: a part, unit or mode out of range, an integer that a 32-bit
    // option would truncate, and a scalar that is not an integer.
    for (const std::int64_t part :
         {std::int64_t{-1}, std::int64_t{17}, std::int64_t{1} << 32})
        add("dftu.series.dt_part", int_scalar(part));
    add("dftu.series.dt_part", int_scalar(1), "", int_scalar(4));
    add("dftu.series.dt_part", float_scalar(1.0));
    add("dftu.series.dt_part", text_scalar("year"));
    add("dftu.series.dt_part", null_scalar());
    add("dftu.series.dt_part", int_scalar(1), "", text_scalar("us"));
    add("dftu.series.dt_part", unsigned_scalar(1));
    add("dftu.series.dt_format", int_scalar(4), "%Y");
    add("dftu.series.dt_format", float_scalar(2.0), "%Y");
    add("dftu.series.dt_format", text_scalar("us"), "%Y");
    add("dftu.series.dt_format", int_scalar(2), "%Q");
    add("dftu.series.dt_format", int_scalar(2), "%Y%");
    add("dftu.series.dt_round", int_scalar(0));
    add("dftu.series.dt_round", int_scalar(-5));
    add("dftu.series.dt_round", float_scalar(3600000000.0));
    add("dftu.series.dt_round", text_scalar("1h"));
    add("dftu.series.dt_round", int_scalar(3600000000), "", int_scalar(3));
    add("dftu.series.dt_round", int_scalar(3600000000), "", int_scalar(2));
    add("dftu.series.dt_as_unit", int_scalar(4));
    add("dftu.series.dt_as_unit", int_scalar(1), "", int_scalar(1));
    add("dftu.series.dt_as_unit", int_scalar(1), "", int_scalar(2));
    add("dftu.series.dt_as_unit", text_scalar("us"));
    add("dftu.series.dt_as_unit", float_scalar(1.0));
    for (const dftu_scalar& options :
         {text_scalar("x"), float_scalar(5.5), float_scalar(0.0),
          float_scalar(std::numeric_limits<double>::infinity()),
          float_scalar(std::numeric_limits<double>::quiet_NaN()), null_scalar(),
          unsigned_scalar(1), int_scalar(4 << 8), int_scalar(5 << 8)})
        add("dftu.series.tz_localize", options, "UTC");
    return out;
}

DataType with_unit(DataType t, TimeUnit unit) {
    t.set_time_unit(unit);
    return t;
}

// Every type a column can have, as far as a column of no row can be built.
dstd::Vector<DataType> types() {
    dstd::Vector<DataType> out;
    for (const TypeId id :
         {TypeId::Bool, TypeId::Int8, TypeId::Int16, TypeId::Int32,
          TypeId::Int64, TypeId::Uint8, TypeId::Uint16, TypeId::Uint32,
          TypeId::Uint64, TypeId::Float16, TypeId::Float32, TypeId::Float64,
          TypeId::String, TypeId::LargeString, TypeId::Binary, TypeId::Date32,
          TypeId::Date64})
        out.push_back(scalar(id));
    for (const TimeUnit unit :
         {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
        out.push_back(with_unit(scalar(TypeId::Timestamp), unit));
        out.push_back(with_unit(scalar(TypeId::Duration), unit));
    }
    out.push_back(timestamp(TimeUnit::Micro, "UTC"));
    out.push_back(timestamp(TimeUnit::Milli, "Asia/Tokyo"));
    out.push_back(time_of(TimeUnit::Milli));
    out.push_back(time_of(TimeUnit::Nano));
    out.push_back(decimal128(10, 2));
    out.push_back(decimal256(40, 2));
    out.push_back(fixed_size_binary(4));
    out.push_back(scalar(TypeId::LargeBinary));
    out.push_back(list_of(scalar(TypeId::Int64)));
    out.push_back(large_list_of(scalar(TypeId::Int64)));
    out.push_back(fixed_size_list_of(scalar(TypeId::Int64), 2));
    out.push_back(struct_of({Field{"a", scalar(TypeId::Int64), true}}));
    out.push_back(map_of(scalar(TypeId::String), scalar(TypeId::Int64)));
    return out;
}

// The frame that the op gives a column of no row of `x` (and of `y`), or null
// where the op refuses, with the failure it recorded left for
// dftu_tz_take_error.
dftu_dataframe* run_over_no_row(const Call& c, const DataType& x,
                                const DataType* y) {
    DataFrame none;
    const auto put = [&](dstd::CStringView name, const DataType& t) {
        auto empty = lazy_internal::null_column_of(
            Field{dstd::String(name.view()), t, true}, 0, "test",
            "the input has no rows");
        if (!empty) return false;
        none.names.push_back(dstd::SharedString{name.view()});
        none.columns.push_back(std::move(*empty));
        return true;
    };
    if (!put("x", x) || (y && !put("y", *y))) return nullptr;
    dftu_dataframe* handle = dataframe_handle_wrap(std::move(none));
    dftu_dataframe* out = dftu_dataframe_column_op(
        handle, "x", c.op.c_str(), y ? "y" : "", c.a, c.b, c.text.c_str());
    dftu_dataframe_free(handle);
    return out;
}

// The type that the op gives a column of no row of `x` (and of `y`), or none
// where the op refuses the types.
dstd::Optional<DataType> over_no_row(const Call& c, const DataType& x,
                                     const DataType* y) {
    dftu_dataframe* out = run_over_no_row(c, x, y);
    if (!out) return dstd::nullopt;
    const DataFrame& result = dataframe_handle_view(out);
    const std::int64_t at = result.column_index("x");
    dstd::Optional<DataType> found;
    if (at >= 0)
        found = result.columns[static_cast<std::size_t>(at)].data_type();
    dftu_dataframe_free(out);
    return found;
}

// Each kind of scalar, and the edges of each width an option can have.
dstd::Vector<dftu_scalar> option_values() {
    dstd::Vector<dftu_scalar> out;
    for (const std::int64_t v :
         {std::int64_t{0}, std::int64_t{1}, std::int64_t{2}, std::int64_t{3},
          std::int64_t{4}, std::int64_t{5}, std::int64_t{7}, std::int64_t{15},
          std::int64_t{17}, std::int64_t{255}, std::int64_t{-1},
          std::int64_t{-5}, std::int64_t{INT32_MAX},
          std::int64_t{INT32_MAX} + 1, std::int64_t{1} << 32,
          std::int64_t{1} << 62, std::numeric_limits<std::int64_t>::max(),
          std::numeric_limits<std::int64_t>::min()})
        out.push_back(int_scalar(v));
    for (const std::uint64_t v :
         {std::uint64_t{0}, std::uint64_t{3}, std::uint64_t{1} << 31,
          std::uint64_t{1} << 63, std::numeric_limits<std::uint64_t>::max()})
        out.push_back(unsigned_scalar(v));
    for (const double v :
         {0.0, 0.5, 1.0, 2.0, -1.0, 1e300, 9223372036854775808.0,
          18446744073709551616.0, std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::infinity(),
          -std::numeric_limits<double>::infinity()})
        out.push_back(float_scalar(v));
    out.push_back(text_scalar("x"));
    out.push_back(text_scalar(""));
    out.push_back(null_scalar());
    return out;
}

bool takes_two_columns(const Call& c) {
    const dstd::StringView op = c.op;
    return op == "dftu.series.floordiv" ||
           op == "dftu.series.floordiv_or_zero" || op == "dftu.series.mod" ||
           op == "dftu.series.mod_or_zero" || op == "dftu.series.pow";
}

}  // namespace

TEST_SUITE("column_op_types") {
    TEST_CASE(
        "the type that a rule gives a column op is the type the op gives over "
        "no row, and a rule gives none exactly where the op refuses") {
        const dstd::Vector<DataType> all = types();
        std::size_t compared = 0;
        std::size_t typed = 0;
        for (const Call& c : calls()) {
            const bool two = takes_two_columns(c);
            for (const DataType& x : all) {
                for (const DataType& y : all) {
                    if (!two && &y != &all.front()) continue;
                    const DataType* other = two ? &y : nullptr;
                    const auto ran = over_no_row(c, x, other);
                    const auto rule =
                        column_op_type(c.op, x, other, c.a, c.b, c.text);
                    const dstd::String where = dstd::fmt<
                        "{} over {} (unit {}, zone '{}', second {}, a {} of "
                        "kind {}, b {}, text '{}') runs to {}">(
                        c.op.view(), type_name(x.id),
                        static_cast<int>(x.time_unit()), x.timezone(),
                        two ? type_name(y.id) : "-", c.a.value.i, c.a.kind,
                        c.b.value.i, c.text.view(),
                        ran ? type_name(ran->id) : "no column");
                    ++compared;
                    CHECK_MESSAGE(rule.has_value() == ran.has_value(),
                                  doctest::String(where.c_str()));
                    if (!rule || !ran) continue;
                    ++typed;
                    CHECK_MESSAGE(*rule == *ran, doctest::String(where.c_str()),
                                  doctest::String(", the rule gives "),
                                  doctest::String(type_name(rule->id)));
                }
            }
        }
        CHECK(compared > 10000);
        CHECK(typed > 2500);
    }

    TEST_CASE(
        "a rule gives none exactly where the op refuses an option, for each "
        "kind and range of option, over every type") {
        const dstd::Vector<DataType> all = types();
        const dstd::Vector<Call> every = calls();
        const dstd::Vector<dftu_scalar> values = option_values();
        const char* const texts[] = {"",   "a",   "(a)",         "%Y",
                                     "%Q", "UTC", "No/SuchZone", "x"};
        std::size_t compared = 0;
        std::size_t refused = 0;
        std::size_t swept_ops = 0;
        const auto agree = [&](const Call& c, const DataType& x) {
            const auto ran = over_no_row(c, x, nullptr);
            const auto rule =
                column_op_type(c.op, x, nullptr, c.a, c.b, c.text);
            const dstd::String where = dstd::fmt<
                "{} over {} (unit {}), a {} of kind {}, b {} of kind {}, text "
                "'{}' runs to {}">(
                c.op.view(), type_name(x.id), static_cast<int>(x.time_unit()),
                c.a.value.i, c.a.kind, c.b.value.i, c.b.kind, c.text.view(),
                ran ? type_name(ran->id) : "no column");
            ++compared;
            if (!ran) ++refused;
            CHECK_MESSAGE(rule.has_value() == ran.has_value(),
                          doctest::String(where.c_str()));
            if (rule && ran)
                CHECK_MESSAGE(*rule == *ran, doctest::String(where.c_str()),
                              doctest::String(", the rule gives "),
                              doctest::String(type_name(rule->id)));
        };
        for (std::size_t i = 0; i < lazy_internal::column_op_rule_count();
             ++i) {
            const dstd::StringView name = lazy_internal::column_op_rule_name(i);
            // The first call of the op that runs over some type: its options
            // are varied one at a time.
            const Call* base = nullptr;
            for (const Call& c : every) {
                if (c.op.view() != name) continue;
                for (const DataType& x : all)
                    if (!base && over_no_row(c, x, nullptr)) base = &c;
                if (base) break;
            }
            if (!base) continue;  // the ops of two columns have no option
            ++swept_ops;
            for (const dftu_scalar& v : values) {
                Call c = *base;
                c.a = v;
                for (const DataType& x : all) agree(c, x);
                c = *base;
                c.b = v;
                for (const DataType& x : all) agree(c, x);
            }
            for (const char* text : texts) {
                Call c = *base;
                c.text = text;
                for (const DataType& x : all) agree(c, x);
            }
        }
        // The ops of one column: every rule of the table but five.
        CHECK(swept_ops + 5 == lazy_internal::column_op_rule_count());
        CHECK(compared > 100000);
        CHECK(refused > 20000);
    }

    TEST_CASE(
        "cast_supported is the answer of the cast kernel for every pair") {
        std::size_t supported = 0;
        std::size_t refused = 0;
        for (const DataType& x : types()) {
            auto empty = lazy_internal::null_column_of(
                Field{dstd::String("x"), x, true}, 0, "test",
                "the input has no rows");
            REQUIRE(empty.has_value());
            // The ids of every type, the unset one, and two past the last.
            for (std::int32_t to = -1; to <= 32; ++to) {
                dftu_series* out = dftu_series_cast(
                    empty->handle(), static_cast<dftu_dtype>(to));
                const bool want = cast_supported(x.id, static_cast<TypeId>(to));
                CHECK_MESSAGE(want == (out != nullptr),
                              doctest::String(type_name(x.id)),
                              doctest::String(" to "), to);
                (out ? supported : refused)++;
                dftu_series_free(out);
            }
        }
        CHECK(supported > 200);
        CHECK(refused > 800);
    }

    TEST_CASE("a column of JSON text has no rule, as its kernels differ") {
        DataType json = scalar(TypeId::String);
        json.set_json(true);
        for (const char* op : {"dftu.series.shift", "dftu.series.str_case",
                               "dftu.series.str_count"})
            CHECK_FALSE(column_op_type(op, json, nullptr, int_scalar(1),
                                       int_scalar(0), "a")
                            .has_value());
    }

    TEST_CASE("every rule of the table has a call in the sweep") {
        const dstd::Vector<Call> all = calls();
        REQUIRE(lazy_internal::column_op_rule_count() > 50);
        for (std::size_t i = 0; i < lazy_internal::column_op_rule_count();
             ++i) {
            const dstd::StringView name = lazy_internal::column_op_rule_name(i);
            bool found = false;
            for (const Call& c : all)
                if (c.op.view() == name) found = true;
            const dstd::String text(name);
            CHECK_MESSAGE(found, doctest::String(text.c_str()),
                          doctest::String(" has a rule and no call"));
        }
    }

    TEST_CASE("the type check of a time zone interns no text of its own") {
        const DataType naive = timestamp(TimeUnit::Micro, "");
        const std::uint32_t before = intern_timezone("probe.zone.before");
        for (const char* op :
             {"dftu.series.with_timezone", "dftu.series.tz_localize"}) {
            for (const dstd::String& zone :
                 {dstd::String("No/SuchZone"), dstd::String("../etc/passwd"),
                  dstd::String("a//b"), dstd::String(300, 'X'),
                  dstd::String(3000000, 'Y')}) {
                CAPTURE(op);
                CHECK_FALSE(column_op_type(op, naive, nullptr, int_scalar(0),
                                           int_scalar(0),
                                           dstd::StringView(zone))
                                .has_value());
            }
        }
        CHECK(intern_timezone("probe.zone.after") == before + 1);
        for (const char* op :
             {"dftu.series.with_timezone", "dftu.series.tz_localize"}) {
            for (const char* zone : {"UTC", "+05:30"}) {
                const auto got = column_op_type(
                    op, naive, nullptr, int_scalar(0), int_scalar(0), zone);
                REQUIRE(got.has_value());
                CHECK(*got == timestamp(TimeUnit::Micro, zone));
            }
            const auto cleared =
                column_op_type(op, timestamp(TimeUnit::Micro, "UTC"), nullptr,
                               int_scalar(0), int_scalar(0), "");
            REQUIRE(cleared.has_value());
            CHECK(*cleared == naive);
        }
    }

    TEST_CASE("a time zone op is typed where the op runs, and nowhere else") {
        const std::int64_t options[] = {0,
                                        4,
                                        5,
                                        255,
                                        3 << 8,
                                        4 << 8,
                                        5 << 8,
                                        255 << 8,
                                        (4 << 8) | (1 << 16),
                                        (4 << 8) | (1000LL << 16),
                                        (4 << 8) | (1000000LL << 16),
                                        (4 << 8) | (1000000000LL << 16),
                                        (4 << 8) | (3600000000000LL << 16),
                                        (4 << 8) | (-1000000000LL << 16)};
        const char* zones[] = {"",           "UTC",         "+05:30",
                               "Asia/Tokyo", "No/SuchZone", "../x"};
        dstd::Vector<DataType> inputs;
        for (const TimeUnit unit : {TimeUnit::Second, TimeUnit::Milli,
                                    TimeUnit::Micro, TimeUnit::Nano})
            for (const char* zone : {"", "UTC", "Asia/Tokyo", "No/SuchZone"})
                inputs.push_back(timestamp(unit, zone));
        std::size_t typed = 0;
        std::size_t refused = 0;
        const auto agree_with = [&](dstd::CStringView op, const DataType& x,
                                    dftu_scalar a, dstd::CStringView text) {
            const Call c{op, a, text};
            const auto ran = over_no_row(c, x, nullptr);
            const auto rule =
                column_op_type(c.op, x, nullptr, c.a, c.b, c.text);
            const dstd::String where = dstd::fmt<
                "{} over unit {} zone '{}', a {} of kind {}, text '{}'">(
                op.view(), static_cast<int>(x.time_unit()), x.timezone(),
                a.value.i, a.kind, text.view());
            CHECK_MESSAGE(ran.has_value() == rule.has_value(),
                          doctest::String(where.c_str()));
            if (ran && rule) {
                CHECK_MESSAGE(*rule == *ran, doctest::String(where.c_str()));
                ++typed;
            } else {
                ++refused;
            }
        };
        const auto agree = [&](dstd::CStringView op, const DataType& x,
                               std::int64_t a, dstd::CStringView text) {
            agree_with(op, x, int_scalar(a), text);
        };
        for (const DataType& x : inputs)
            for (const char* zone : zones) {
                agree("dftu.series.with_timezone", x, 0, zone);
                for (const std::int64_t a : options)
                    agree("dftu.series.tz_localize", x, a, zone);
            }
        for (const DataType& x : inputs) {
            agree("dftu.series.dt_part", x, 1, "");
            agree("dftu.series.dt_format", x, 2, "%Y");
            agree("dftu.series.dt_round", x, 3600000000LL, "");
            agree("dftu.series.dt_date", x, 0, "");
            agree("dftu.series.dt_time", x, 0, "");
        }
        for (const DataType& x : inputs)
            for (const char* zone : {"", "UTC", "No/SuchZone"})
                for (const dftu_scalar& a :
                     {text_scalar("x"), text_scalar("fixed"), float_scalar(5.5),
                      float_scalar(0.0),
                      float_scalar(std::numeric_limits<double>::infinity()),
                      float_scalar(std::numeric_limits<double>::quiet_NaN()),
                      null_scalar()})
                    agree_with("dftu.series.tz_localize", x, a, zone);
        CHECK(typed > 100);
        CHECK(refused > 500);
    }

    TEST_CASE(
        "an option scalar of the wrong kind is refused, and the error names "
        "the option") {
        const DataType stamp = timestamp(TimeUnit::Micro, "");
        struct Case {
            Call call;
            const char* message;
        };
        const Case cases[] = {
            {Call{"dftu.series.tz_localize", text_scalar("x"), "UTC"},
             "option 'a' of op 'dftu.series.tz_localize' must be an integer, "
             "not text"},
            {Call{"dftu.series.tz_localize", float_scalar(5.5), "UTC"},
             "option 'a' of op 'dftu.series.tz_localize' must be an integer, "
             "not a float"},
            {Call{"dftu.series.tz_localize",
                  float_scalar(std::numeric_limits<double>::infinity()), "UTC"},
             "must be an integer, not a float"},
            {Call{"dftu.series.tz_localize",
                  float_scalar(std::numeric_limits<double>::quiet_NaN()),
                  "UTC"},
             "must be an integer, not a float"},
            {Call{"dftu.series.tz_localize", null_scalar(), "UTC"},
             "must be an integer, not null"},
            {Call{"dftu.series.dt_part", text_scalar("year")},
             "option 'a' of op 'dftu.series.dt_part' must be an integer that "
             "fits 32 bits, not text"},
            {Call{"dftu.series.dt_part", int_scalar(1), "", text_scalar("us")},
             "option 'b' of op 'dftu.series.dt_part' must be an integer that "
             "fits 32 bits, not text"},
            {Call{"dftu.series.dt_part", int_scalar(1LL << 32)},
             "option 'a' of op 'dftu.series.dt_part' must be an integer that "
             "fits 32 bits, not 4294967296"},
            {Call{"dftu.series.dt_round", float_scalar(3600000000.0)},
             "option 'a' of op 'dftu.series.dt_round' must be an integer, not "
             "a float"},
            {Call{"dftu.series.dt_format", float_scalar(2.0), "%Y"},
             "option 'a' of op 'dftu.series.dt_format' must be an integer that "
             "fits 32 bits, not a float"},
            {Call{"dftu.series.dt_as_unit", text_scalar("us")},
             "option 'a' of op 'dftu.series.dt_as_unit' must be an integer "
             "that fits 32 bits, not text"},
            {Call{"dftu.series.ewm_mean", text_scalar("x")},
             "option 'a' of op 'dftu.series.ewm_mean' must be a number, not "
             "text"},
            {Call{"dftu.series.dt_part", int_scalar(-(1LL << 31) - 1)},
             "option 'a' of op 'dftu.series.dt_part' must be an integer that "
             "fits 32 bits, not -2147483649"},
            {Call{"dftu.series.dt_part", unsigned_scalar(~0ULL)},
             "option 'a' of op 'dftu.series.dt_part' must be an integer that "
             "fits 32 bits, not 18446744073709551615"},
            {Call{"dftu.series.tz_localize", unsigned_scalar(1ULL << 63),
                  "UTC"},
             "option 'a' of op 'dftu.series.tz_localize' must be an integer "
             "from -9223372036854775808 to 9223372036854775807, not "
             "9223372036854775808"},
            {Call{"dftu.series.shift", unsigned_scalar(1ULL << 63)},
             "option 'a' of op 'dftu.series.shift' must be an integer from "
             "-9223372036854775808 to 9223372036854775807, not "
             "9223372036854775808"},
            {Call{"dftu.series.sample", int_scalar(1), "", int_scalar(-1)},
             "option 'b' of op 'dftu.series.sample' must be an integer from 0 "
             "to 18446744073709551615, not -1"}};
        for (const Case& c : cases) {
            CAPTURE(c.message);
            dftu_dataframe* out = run_over_no_row(c.call, stamp, nullptr);
            CHECK(out == nullptr);
            dftu_dataframe_free(out);
            const char* message = nullptr;
            CHECK(dftu_tz_take_error(&message) == DFTU_TZ_ERROR_OTHER);
            REQUIRE(message != nullptr);
            CHECK(dstd::StringView(message).find(c.message) !=
                  dstd::StringView::npos);
        }
        for (const Call& c :
             {Call{"dftu.series.tz_localize", int_scalar(0), "UTC"},
              Call{"dftu.series.dt_part", int_scalar(1)},
              Call{"dftu.series.dt_round", int_scalar(1000)},
              Call{"dftu.series.ewm_mean", int_scalar(1)},
              Call{"dftu.series.ewm_mean", float_scalar(0.5)},
              Call{"dftu.series.shift",
                   int_scalar(std::numeric_limits<std::int64_t>::max())},
              Call{"dftu.series.sample", int_scalar(1), "",
                   unsigned_scalar(1ULL << 63)},
              Call{"dftu.series.sample", int_scalar(1), "", int_scalar(7)}}) {
            CAPTURE(c.op.view());
            dftu_dataframe* out = run_over_no_row(c, stamp, nullptr);
            CHECK(out != nullptr);
            dftu_dataframe_free(out);
        }
    }

    TEST_CASE(
        "a plan whose option scalar has the wrong kind fails with the option "
        "named, at every batch size") {
        const std::int64_t v[2] = {1700000000000000, 1700000001000000};
        DataFrame df;
        df.names.push_back(dstd::SharedString{"t"});
        df.columns.push_back(Series::flat(TypeId::Timestamp, v, 2));
        for (const dftu_scalar& a : {text_scalar("x"), float_scalar(5.5)}) {
            OpArgs args;
            args.str(1, "t")
                .str(2, "dftu.series.tz_localize")
                .str(3, "")
                .scalar(4, Scalar{a})
                .scalar(5, Scalar{int_scalar(0)})
                .str(6, "UTC");
            const LazyFrame plan = df.lazy().frame_op(
                "dftu.frame.column_op", args, {}, dstd::to_strings(df.names));
            REQUIRE(static_cast<bool>(plan.status()));
            CHECK(plan.output_schema().fields[0].type.id == TypeId::Unknown);
            for (const std::int64_t batch : {0, 1, 4096}) {
                for (const bool head : {false, true}) {
                    CAPTURE(batch);
                    CAPTURE(head);
                    auto got =
                        dftracer::utils::default_runtime()
                            .submit((head ? plan.head(0) : plan).collect(batch))
                            .get();
                    // A plan over no row that waits for its data may leave
                    // the column out; it never types it.
                    if (head && batch > 0 && got.has_value()) {
                        CHECK(got->column_index("t") < 0);
                        continue;
                    }
                    REQUIRE_FALSE(got.has_value());
                    CHECK(dstd::StringView(got.error().message())
                              .find("option 'a' of op "
                                    "'dftu.series.tz_localize' must be an "
                                    "integer") != dstd::StringView::npos);
                }
            }
        }
    }

    TEST_CASE("an op that the table does not list has no rule") {
        const DataType x = scalar(TypeId::Int64);
        CHECK_FALSE(column_op_type("dftu.series.qcut", x, nullptr,
                                   int_scalar(3), int_scalar(0), "")
                        .has_value());
        CHECK_FALSE(column_op_type("mymod.anything", x, nullptr, int_scalar(0),
                                   int_scalar(0), "")
                        .has_value());
        CHECK_FALSE(
            column_op_type("", x, nullptr, int_scalar(0), int_scalar(0), "")
                .has_value());
    }
}

namespace {

std::atomic<int> g_runs{0};

// A user op that counts its runs and gives its column back, as a reader of the
// column would: it never learns its type from a run over no row.
dftu_series* counted(const dftu_series* in) {
    g_runs.fetch_add(1);
    return dftu_series_share(in);
}

}  // namespace

TEST_SUITE("column_op_user") {
    TEST_CASE(
        "a user op runs once for each collect, and never to type its column") {
        const dftu_op_desc desc{"mymod.counted",
                                DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
                                reinterpret_cast<dftu_op_generic_fn>(&counted)};
        REQUIRE(dftu_op_register(&desc) == 0);
        const std::int64_t v[4] = {4, 3, 2, 1};
        DataFrame df;
        df.names.push_back(dstd::SharedString{"x"});
        df.columns.push_back(Series::flat_i64(v, 4));
        OpArgs args;
        args.str(1, "x")
            .str(2, "mymod.counted")
            .str(3, "")
            .scalar(4, Scalar{int_scalar(0)})
            .scalar(5, Scalar{int_scalar(0)})
            .str(6, "");
        g_runs = 0;
        const LazyFrame plan = df.lazy().frame_op(
            "dftu.frame.column_op", args, {}, dstd::to_strings(df.names));
        REQUIRE(static_cast<bool>(plan.status()));
        const LazyFrame more = plan.frame_op("dftu.frame.column_op", args, {},
                                             dstd::to_strings(df.names));
        CHECK(plan.schema().size() == 1);
        const Schema typed = more.output_schema();
        REQUIRE(typed.fields.size() == 1);
        CHECK(typed.fields[0].type.id == TypeId::Unknown);
        CHECK(plan.output_schema().fields[0].type.id == TypeId::Unknown);
        CHECK(g_runs.load() == 0);
        for (const std::int64_t batch : {0, 1, 4096}) {
            CAPTURE(batch);
            g_runs = 0;
            const DataFrame got = run(plan.collect(batch));
            CHECK(got.num_rows() == 4);
            CHECK(g_runs.load() == 1);
        }
        CHECK(dftu_op_unregister("mymod.counted") == 0);
    }
}

namespace {

LazyFrame column_op_plan(const DataFrame& df, dstd::StringView column,
                         dstd::StringView op) {
    OpArgs args;
    args.str(1, column)
        .str(2, op)
        .str(3, "")
        .scalar(4, Scalar{int_scalar(0)})
        .scalar(5, Scalar{int_scalar(0)})
        .str(6, "");
    return df.lazy().frame_op("dftu.frame.column_op", args, {},
                              dstd::to_strings(df.names));
}

dstd::Vector<TypeId> type_ids(const DataFrame& df) {
    dstd::Vector<TypeId> out;
    for (const Series& s : df.columns) out.push_back(s.data_type().id);
    return out;
}

}  // namespace

TEST_SUITE("column_op_duplicate_names") {
    TEST_CASE(
        "a column op types the last column of its name and leaves the first") {
        const std::int64_t ints[3] = {1, 2, 3};
        const std::int64_t more[3] = {4, 5, 6};
        const double floats[3] = {1.5, 2.5, 3.5};
        struct Case {
            const char* op;
            bool second_is_float;
            dstd::Vector<TypeId> want;
        };
        const Case cases[] = {
            {"dftu.series.cumsum", true, {TypeId::Int64, TypeId::Float64}},
            {"dftu.series.sin", false, {TypeId::Int64, TypeId::Float64}},
            {"dftu.series.cumsum", false, {TypeId::Int64, TypeId::Int64}}};
        for (const Case& c : cases) {
            CAPTURE(c.op);
            DataFrame df;
            df.names.push_back(dstd::SharedString{"x"});
            df.names.push_back(dstd::SharedString{"x"});
            df.columns.push_back(Series::flat_i64(ints, 3));
            df.columns.push_back(c.second_is_float ? Series::flat_f64(floats, 3)
                                                   : Series::flat_i64(more, 3));
            const LazyFrame plan = column_op_plan(df, "x", c.op);
            REQUIRE(static_cast<bool>(plan.status()));
            const Schema typed = plan.output_schema();
            REQUIRE(typed.fields.size() == 2);
            CHECK(typed.fields[0].type.id == c.want[0]);
            CHECK(typed.fields[1].type.id == c.want[1]);
            for (const std::int64_t batch : {0, 1, 4096}) {
                CAPTURE(batch);
                const DataFrame whole = run(plan.collect(batch));
                CHECK(type_ids(whole) == c.want);
                const DataFrame none = run(plan.head(0).collect(batch));
                CHECK(none.num_rows() == 0);
                CHECK(type_ids(none) == c.want);
            }
        }
    }
}
