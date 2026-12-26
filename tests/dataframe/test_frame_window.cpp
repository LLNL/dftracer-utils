// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/quantile_reference.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <instrumentation.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <limits>
#include <numeric>
#include <random>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftracer::utils::dataframe::test_types::bits_of;
using dftracer::utils::dataframe::test_types::str_list;
using dftu_utils_test::span_of;

namespace {

using Opt = dstd::Optional<std::int64_t>;
using Col = dstd::Vector<Opt>;
using SCol = dstd::Vector<dstd::Optional<dstd::String>>;
using Val = dstd::Optional<double>;
using Vals = dstd::Vector<Val>;

Series i64s(dstd::Span<const std::int64_t> data,
            dstd::Span<const std::uint8_t> ok) {
    const dstd::Vector<std::uint8_t> bits = bits_of(ok);
    return Series::flat_i64(data.data(), static_cast<std::int64_t>(data.size()),
                            bits.data());
}

Series f64s(dstd::Span<const double> data, dstd::Span<const std::uint8_t> ok) {
    const dstd::Vector<std::uint8_t> bits = bits_of(ok);
    return Series::flat_f64(data.data(), static_cast<std::int64_t>(data.size()),
                            bits.data());
}

Series i64s(const Col& v) {
    dstd::Vector<std::int64_t> data(v.size(), 0);
    dstd::Vector<std::uint8_t> ok(v.size(), 0);
    for (std::size_t i = 0; i < v.size(); ++i) {
        if (!v[i]) continue;
        data[i] = *v[i];
        ok[i] = 1;
    }
    return i64s(data, ok);
}

Series plain(dstd::Span<const std::int64_t> v) {
    return Series::flat_i64(v.data(), static_cast<std::int64_t>(v.size()));
}

DataFrame make3(dstd::Span<const std::int64_t> p,
                dstd::Span<const std::int64_t> o, const Col& v) {
    DataFrame d =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), i64s(v));
    return d;
}

DataFrame make3u(dstd::Span<const std::int64_t> p,
                 dstd::Span<const std::int64_t> o,
                 dstd::Span<const std::uint64_t> v) {
    DataFrame d =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o),
                          Series::flat(TypeId::Uint64, v.data(),
                                       static_cast<std::int64_t>(v.size())));
    return d;
}

Series tag_lists() {
    return Series::list(
        span_of<std::int32_t>({0, 1, 3}),
        Series::strings(dstd::Vector<dstd::String>{"r", "p", "q"}));
}

DataFrame win(const DataFrame& in, dstd::Span<const dstd::String> part,
              dstd::Span<const dstd::String> order,
              dstd::Span<const WindowColumn> specs) {
    return dftu_utils_test::ok(dataframe::window(in, part, order, specs));
}

DataFrame win_po(const DataFrame& in, dstd::Span<const WindowColumn> specs) {
    return win(in, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
               specs);
}

DataFrame win_po(const DataFrame& in,
                 std::initializer_list<WindowColumn> specs) {
    return win_po(in,
                  dstd::Span<const WindowColumn>(specs.begin(), specs.size()));
}

DataFrame tags_frame() {
    DataFrame in = test_types::frame(
        {"p", "o", "tags"}, plain(span_of<std::int64_t>({1, 1})),
        plain(span_of<std::int64_t>({20, 10})), tag_lists());
    return in;
}

void expect_win_po_error(const DataFrame& in,
                         std::initializer_list<WindowColumn> specs,
                         common::ErrorCode code) {
    dftu_utils_test::expect_error(
        dataframe::window(
            in, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
            dstd::Span<const WindowColumn>(specs.begin(), specs.size())),
        code);
}

WindowColumn spec(WindowFunc func, dstd::Optional<dstd::String> value,
                  dstd::String out) {
    WindowColumn w{};
    w.func = func;
    if (value) w.set_value(std::move(*value));
    w.out = std::move(out);
    return w;
}

WindowColumn offset_spec(WindowFunc func, dstd::Optional<dstd::String> value,
                         dstd::String out, std::int64_t offset) {
    WindowColumn w = spec(func, std::move(value), std::move(out));
    w.params.offset = offset;
    return w;
}

WindowColumn frame_spec(WindowFunc func, dstd::String value, dstd::String out,
                        std::int64_t preceding, std::int64_t following,
                        std::int64_t min_count = 0,
                        WindowFrameMode mode = WindowFrameMode::Rows) {
    WindowColumn w = spec(func, std::move(value), std::move(out));
    w.params.frame = {min_count, preceding, following, mode, 0.0};
    return w;
}

WindowColumn rate_spec(dstd::String value, dstd::String time, dstd::String out,
                       bool counter) {
    WindowColumn w = spec(WindowFunc::Rate, std::move(value), std::move(out));
    w.set_time(std::move(time));
    w.params.rate = {counter};
    return w;
}

WindowColumn session_spec(dstd::String time, dstd::String out, double gap,
                          double span = 0.0,
                          dstd::Optional<dstd::String> end = dstd::nullopt) {
    WindowColumn w =
        spec(WindowFunc::Sessionize, dstd::nullopt, std::move(out));
    w.set_time(std::move(time));
    if (end) w.set_end(std::move(*end));
    w.params.session = {gap, span};
    return w;
}

Series column_of(const DataFrame& d, dstd::StringView name) {
    const Series c = d.column(name);
    REQUIRE(c.valid());
    return c.materialize();
}

Col ints(const DataFrame& d, dstd::StringView name) {
    const Series c = column_of(d, name);
    REQUIRE(c.type() == TypeId::Int64);
    Col out;
    for (std::int64_t i = 0; i < c.length(); ++i)
        out.push_back(c.is_null(i) ? Opt{} : Opt{c.data<std::int64_t>()[i]});
    return out;
}

Vals nums(const DataFrame& d, dstd::StringView name) {
    const Series c = column_of(d, name);
    const TypeId t = c.type();
    REQUIRE((t == TypeId::Int64 || t == TypeId::Float64));
    Vals out;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        if (c.is_null(i))
            out.emplace_back();
        else if (t == TypeId::Int64)
            out.emplace_back(static_cast<double>(c.data<std::int64_t>()[i]));
        else
            out.emplace_back(c.data<double>()[i]);
    }
    return out;
}

Vals dbls(const DataFrame& d, dstd::StringView name) {
    REQUIRE(column_of(d, name).type() == TypeId::Float64);
    return nums(d, name);
}

SCol strs(const DataFrame& d, dstd::StringView name) {
    const Series c = column_of(d, name);
    REQUIRE(c.type() == TypeId::String);
    SCol out;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        if (c.is_null(i))
            out.emplace_back();
        else
            out.emplace_back(dstd::String(c.string_at(i)));
    }
    return out;
}

void check_dbls(const Vals& got, dstd::Span<const double> want) {
    REQUIRE(got.size() == want.size());
    for (std::size_t i = 0; i < want.size(); ++i) {
        CAPTURE(i);
        REQUIRE(got[i].has_value());
        CHECK(*got[i] == doctest::Approx(want[i]));
    }
}

}  // namespace

TEST_CASE("window - row_number resets per partition") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1, 2, 2}),
                               span_of<std::int64_t>({10, 20, 30, 10, 20}),
                               {{}, {}, {}, {}, {}});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RowNumber, dstd::nullopt, "rn")});
    REQUIRE(out.num_columns() == 4);
    CHECK(out.names[3] == "rn");
    REQUIRE(out.num_rows() == 5);
    CHECK(ints(out, "rn") == Col{1, 2, 3, 1, 2});
}

TEST_CASE("window - rank vs dense_rank on ties") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1}),
              span_of<std::int64_t>({10, 10, 20}), {{}, {}, {}});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::Rank, dstd::nullopt, "rk"),
                    spec(WindowFunc::DenseRank, dstd::nullopt, "dr")});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "rk") == Col{1, 1, 3});
    CHECK(ints(out, "dr") == Col{1, 1, 2});
}

TEST_CASE("window - lag/lead boundary null and interior shift") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {10, 20, 30});
    const DataFrame out =
        win_po(in, {offset_spec(WindowFunc::Lag, "v", "lag", 1),
                    offset_spec(WindowFunc::Lead, "v", "lead", 1)});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "lag") == Col{dstd::nullopt, 10, 20});
    CHECK(ints(out, "lead") == Col{20, 30, dstd::nullopt});
}

TEST_CASE("window - running sum resets per partition") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 2}),
                               span_of<std::int64_t>({1, 2, 1}), {10, 20, 100});
    const DataFrame out = win_po(in, {spec(WindowFunc::RunningSum, "v", "rs")});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "rs") == Col{10, 30, 100});
}

TEST_CASE("window - running min/max/count") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {30, 10, 20});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RunningMin, "v", "mn"),
                    spec(WindowFunc::RunningMax, "v", "mx"),
                    spec(WindowFunc::RunningCount, dstd::nullopt, "cnt")});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "mn") == Col{30, 10, 10});
    CHECK(ints(out, "mx") == Col{30, 30, 30});
    CHECK(ints(out, "cnt") == Col{1, 2, 3});
}

TEST_CASE("window - running sum skips null cell, count is count(*)") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {10, {}, 20});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RunningSum, "v", "rs"),
                    spec(WindowFunc::RunningCount, dstd::nullopt, "cnt")});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "rs") == Col{10, 10, 30});
    CHECK(ints(out, "cnt") == Col{1, 2, 3});
}

TEST_CASE("window - partition values do not leak across boundaries") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 2, 2}),
                               span_of<std::int64_t>({1, 1, 2}), {999, 5, 7});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RunningMax, "v", "mx"),
                    spec(WindowFunc::RowNumber, dstd::nullopt, "rn")});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "mx") == Col{999, 5, 7});
    CHECK(ints(out, "rn") == Col{1, 1, 2});
}

TEST_CASE("window - determinism across input order") {
    const DataFrame a = make3(span_of<std::int64_t>({1, 1, 2}),
                              span_of<std::int64_t>({10, 20, 5}), {1, 2, 3});
    const DataFrame b = make3(span_of<std::int64_t>({2, 1, 1}),
                              span_of<std::int64_t>({5, 20, 10}), {3, 2, 1});
    const dstd::Vector<WindowColumn> specs = {
        spec(WindowFunc::RowNumber, dstd::nullopt, "rn")};
    const DataFrame oa = win_po(a, specs);
    const DataFrame ob = win_po(b, specs);
    REQUIRE(oa.num_rows() == 3);
    REQUIRE(ob.num_rows() == 3);
    for (const char* name : {"p", "o", "v", "rn"})
        CHECK(ints(oa, name) == ints(ob, name));
}

TEST_CASE("window - multiple specs appended in order") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {10, 20, 30});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RowNumber, dstd::nullopt, "rn"),
                    spec(WindowFunc::RunningSum, "v", "rs"),
                    offset_spec(WindowFunc::Lag, "v", "lag", 1)});
    REQUIRE(out.num_columns() == 6);
    CHECK(out.names[3] == "rn");
    CHECK(out.names[4] == "rs");
    CHECK(out.names[5] == "lag");
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "rn") == Col{1, 2, 3});
    CHECK(ints(out, "rs") == Col{10, 30, 60});
    CHECK(ints(out, "lag") == Col{dstd::nullopt, 10, 20});
}

TEST_CASE("window - list<utf8> carry-through survives") {
    const DataFrame in = tags_frame();
    const DataFrame out =
        win_po(in, {spec(WindowFunc::RowNumber, dstd::nullopt, "rn")});
    REQUIRE(out.num_rows() == 2);
    CHECK(str_list(out, "tags", 0) == dstd::Vector<dstd::String>{"p", "q"});
    CHECK(str_list(out, "tags", 1) == dstd::Vector<dstd::String>{"r"});
    CHECK(ints(out, "rn") == Col{1, 2});
}

TEST_CASE("window - running sum over double column yields double") {
    const dstd::Vector<double> v = {1.5, 2.25};
    DataFrame in =
        test_types::frame({"o", "v"}, plain(span_of<std::int64_t>({1, 2})),
                          Series::flat_f64(v.data(), 2));
    const DataFrame out =
        win(in, {}, span_of<dstd::String>({"o"}),
            span_of<WindowColumn>({spec(WindowFunc::RunningSum, "v", "rs")}));
    REQUIRE(out.num_rows() == 2);
    check_dbls(dbls(out, "rs"), span_of<double>({1.5, 3.75}));
}

TEST_CASE("window - delta discrete difference, first row null") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {10, 15, 13});
    const DataFrame out = win_po(in, {spec(WindowFunc::Delta, "v", "d")});
    REQUIRE(out.num_columns() == 4);
    CHECK(out.names[3] == "d");
    REQUIRE(out.num_rows() == 3);
    CHECK(dbls(out, "d") == Vals{dstd::nullopt, 5.0, -2.0});
}

TEST_CASE("window - delta on unsigned column yields signed negative") {
    const DataFrame in = make3u(span_of<std::int64_t>({1, 1, 1}),
                                span_of<std::int64_t>({1, 2, 3}),
                                span_of<std::uint64_t>({100, 30, 45}));
    const DataFrame out = win_po(in, {spec(WindowFunc::Delta, "v", "d")});
    REQUIRE(out.num_columns() == 4);
    CHECK(out.columns[3].type() == TypeId::Float64);
    REQUIRE(out.num_rows() == 3);
    CHECK(dbls(out, "d") == Vals{dstd::nullopt, -70.0, 15.0});
}

TEST_CASE("window - rate on a decreasing unsigned column is correct") {
    const DataFrame in =
        make3u(span_of<std::int64_t>({1, 1}), span_of<std::int64_t>({0, 10}),
               span_of<std::uint64_t>({100, 30}));
    const DataFrame out = win_po(in, {rate_spec("v", "o", "rate", false)});
    REQUIRE(out.num_rows() == 2);
    const Vals r = dbls(out, "rate");
    CHECK_FALSE(r[0].has_value());
    REQUIRE(r[1].has_value());
    CHECK(*r[1] == doctest::Approx(-7.0));
}

TEST_CASE("window - delta resets per partition and nulls on null endpoint") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 2, 2}),
              span_of<std::int64_t>({1, 2, 3, 1, 2}), {10, {}, 20, 5, 7});
    const DataFrame out = win_po(in, {spec(WindowFunc::Delta, "v", "d")});
    REQUIRE(out.num_rows() == 5);
    CHECK(dbls(out, "d") == Vals{dstd::nullopt, dstd::nullopt, dstd::nullopt,
                                 dstd::nullopt, 2.0});
}

TEST_CASE("window - rate over time, zero dt yields null") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1}),
              span_of<std::int64_t>({0, 10, 10}), {100, 150, 150});
    const DataFrame out = win_po(in, {rate_spec("v", "o", "rate", false)});
    REQUIRE(out.num_columns() == 4);
    REQUIRE(out.num_rows() == 3);
    const Vals r = dbls(out, "rate");
    CHECK_FALSE(r[0].has_value());
    REQUIRE(r[1].has_value());
    CHECK(*r[1] == doctest::Approx(5.0));
    CHECK_FALSE(r[2].has_value());
}

TEST_CASE("window - rate counter reset uses raw value, resets per partition") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 2, 2}),
              span_of<std::int64_t>({0, 10, 0, 10}), {100, 30, 5, 5});
    const DataFrame out = win_po(in, {rate_spec("v", "o", "rate", true)});
    REQUIRE(out.num_rows() == 4);
    const Vals r = dbls(out, "rate");
    CHECK_FALSE(r[0].has_value());
    REQUIRE(r[1].has_value());
    CHECK(*r[1] == doctest::Approx(3.0));
    CHECK_FALSE(r[2].has_value());
    REQUIRE(r[3].has_value());
    CHECK(*r[3] == doctest::Approx(0.0));
}

TEST_CASE("window - sessionize splits on gap strictly greater than threshold") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({0, 5, 100, 105}), {0, 0, 0, 0});
    const DataFrame out = win_po(in, {session_spec("o", "sid", 50.0)});
    REQUIRE(out.num_columns() == 4);
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "sid") == Col{1, 1, 2, 2});
}

TEST_CASE("window - sessionize gap equal to threshold does not split") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 2, 2}),
              span_of<std::int64_t>({0, 50, 0, 200}), {0, 0, 0, 0});
    const DataFrame out = win_po(in, {session_spec("o", "sid", 50.0)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "sid") == Col{1, 1, 1, 2});
}

TEST_CASE("window - sessionize measures the gap from the latest end") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1}),
                               span_of<std::int64_t>({0, 150}), {120, 155});
    const DataFrame ends =
        win_po(in, {session_spec("o", "sid", 50.0, 0.0, "v")});
    CHECK(ints(ends, "sid") == Col{1, 1});
    const DataFrame starts = win_po(in, {session_spec("o", "sid", 50.0)});
    CHECK(ints(starts, "sid") == Col{1, 2});
}

TEST_CASE("window - sessionize gap between starts without an end column") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({0, 10, 25}), {0, 0, 0});
    const DataFrame out = win_po(in, {session_spec("o", "sid", 15.0)});
    CHECK(ints(out, "sid") == Col{1, 1, 1});
}

TEST_CASE("window - sessionize splits a session longer than the span") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({0, 50, 100, 150}), {0, 0, 0, 0});
    const DataFrame out = win_po(in, {session_spec("o", "sid", 60.0, 120.0)});
    CHECK(ints(out, "sid") == Col{1, 1, 1, 2});
}

TEST_CASE("window - sessionize gives a null time a null session") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1}),
              span_of<std::int64_t>({0, 1, 2}), {0, dstd::nullopt, 300});
    const DataFrame out = win_po(in, {session_spec("v", "sid", 100.0)});
    CHECK(ints(out, "sid") == Col{1, dstd::nullopt, 2});
}

TEST_CASE("window - sessionize rejects a negative gap and a text end") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1}),
                               span_of<std::int64_t>({0, 10}), {0, 0});
    expect_win_po_error(in, {session_spec("o", "sid", -1.0)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(in, {session_spec("o", "sid", 1.0, -2.0)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    DataFrame text =
        test_types::frame({"p", "o", "e"}, plain(span_of<std::int64_t>({1})),
                          plain(span_of<std::int64_t>({0})),
                          Series::strings(dstd::Vector<dstd::String>{"x"}));
    expect_win_po_error(text, {session_spec("o", "sid", 1.0, 0.0, "e")},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("window - delta determinism across input order") {
    const DataFrame a = make3(span_of<std::int64_t>({1, 1, 2}),
                              span_of<std::int64_t>({1, 2, 1}), {10, 15, 100});
    const DataFrame b = make3(span_of<std::int64_t>({2, 1, 1}),
                              span_of<std::int64_t>({1, 1, 2}), {100, 10, 15});
    const dstd::Vector<WindowColumn> specs = {
        spec(WindowFunc::Delta, "v", "d")};
    const DataFrame oa = win_po(a, specs);
    const DataFrame ob = win_po(b, specs);
    REQUIRE(oa.num_rows() == 3);
    REQUIRE(ob.num_rows() == 3);
    CHECK(dbls(oa, "d") == dbls(ob, "d"));
}

TEST_CASE("window - delta carries a list<utf8> column through") {
    DataFrame in = test_types::frame(
        {"p", "o", "v", "tags"}, plain(span_of<std::int64_t>({1, 1})),
        plain(span_of<std::int64_t>({20, 10})),
        plain(span_of<std::int64_t>({15, 10})), tag_lists());
    const DataFrame out = win_po(in, {spec(WindowFunc::Delta, "v", "d")});
    REQUIRE(out.num_rows() == 2);
    CHECK(str_list(out, "tags", 0) == dstd::Vector<dstd::String>{"p", "q"});
    CHECK(str_list(out, "tags", 1) == dstd::Vector<dstd::String>{"r"});
    CHECK(dbls(out, "d") == Vals{dstd::nullopt, 5.0});
}

TEST_CASE("window - frame_sum rows between 1 preceding and 1 following") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4}), {1, 2, 3, 4});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1)});
    REQUIRE(out.num_columns() == 4);
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fs") == Col{3, 6, 9, 7});
}

TEST_CASE("window - frame_min/max/mean over 1 preceding and 1 following") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4}), {1, 2, 3, 4});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameMin, "v", "mn", 1, 1),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", 1, 1),
                    frame_spec(WindowFunc::FrameMean, "v", "me", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "mn") == Col{1, 1, 2, 3});
    CHECK(ints(out, "mx") == Col{2, 3, 4, 4});
    check_dbls(dbls(out, "me"), span_of<double>({1.5, 2.0, 3.0, 3.5}));
}

TEST_CASE("window - frame_count skips null and frame_sum skips null in frame") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4}), {1, {}, 3, 4});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameCount, "v", "fc", 1, 1),
                    frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fc") == Col{1, 2, 2, 2});
    CHECK(ints(out, "fs") == Col{1, 4, 7, 7});
}

TEST_CASE("window - frame_sum all-null frame yields null") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {{}, {}, {}});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1)});
    REQUIRE(out.num_rows() == 3);
    CHECK(ints(out, "fs") == Col{dstd::nullopt, dstd::nullopt, dstd::nullopt});
}

TEST_CASE("window - frame_sum resets per partition") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 2, 2}),
              span_of<std::int64_t>({1, 2, 1, 2}), {1, 2, 10, 20});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fs") == Col{3, 3, 30, 30});
}

TEST_CASE("window - unbounded preceding frame_sum equals running_sum") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 2}),
              span_of<std::int64_t>({1, 2, 3, 1}), {10, 20, 30, 100});
    const DataFrame out = win_po(
        in, {spec(WindowFunc::RunningSum, "v", "rs"),
             frame_spec(WindowFunc::FrameSum, "v", "fs", WINDOW_UNBOUNDED, 0)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "rs") == ints(out, "fs"));
    CHECK(ints(out, "fs") == Col{10, 30, 60, 100});
}

TEST_CASE("window - ntile splits partition larger buckets first") {
    const DataFrame a =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4}), {0, 0, 0, 0});
    const DataFrame oa =
        win_po(a, {offset_spec(WindowFunc::Ntile, dstd::nullopt, "nt", 2)});
    REQUIRE(oa.num_rows() == 4);
    CHECK(ints(oa, "nt") == Col{1, 1, 2, 2});

    const DataFrame b =
        make3(span_of<std::int64_t>({1, 1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4, 5}), {0, 0, 0, 0, 0});
    const DataFrame ob =
        win_po(b, {offset_spec(WindowFunc::Ntile, dstd::nullopt, "nt", 3)});
    REQUIRE(ob.num_rows() == 5);
    CHECK(ints(ob, "nt") == Col{1, 1, 2, 2, 3});
}

TEST_CASE("window - first/last/nth value over partition") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 2, 2}),
              span_of<std::int64_t>({1, 2, 3, 1, 2}), {10, 20, 30, 40, 50});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::FirstValue, "v", "fv"),
                    spec(WindowFunc::LastValue, "v", "lv"),
                    offset_spec(WindowFunc::NthValue, "v", "nth", 2)});
    REQUIRE(out.num_rows() == 5);
    CHECK(ints(out, "fv") == Col{10, 10, 10, 40, 40});
    CHECK(ints(out, "lv") == Col{30, 30, 30, 50, 50});
    CHECK(ints(out, "nth") == Col{20, 20, 20, 50, 50});
}

TEST_CASE("window - nth_value out of range yields null") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1}),
                               span_of<std::int64_t>({1, 2}), {10, 20});
    const DataFrame out =
        win_po(in, {offset_spec(WindowFunc::NthValue, "v", "nth", 3)});
    REQUIRE(out.num_rows() == 2);
    CHECK(out.names[3] == "nth");
    CHECK(ints(out, "nth") == Col{dstd::nullopt, dstd::nullopt});
}

TEST_CASE("window - first/last/nth carry a list<utf8> column") {
    const DataFrame in = tags_frame();
    const DataFrame out =
        win_po(in, {spec(WindowFunc::FirstValue, "tags", "fv"),
                    spec(WindowFunc::LastValue, "tags", "lv"),
                    offset_spec(WindowFunc::NthValue, "tags", "nth", 2)});
    REQUIRE(out.num_rows() == 2);
    CHECK(str_list(out, "fv", 0) == dstd::Vector<dstd::String>{"p", "q"});
    CHECK(str_list(out, "lv", 0) == dstd::Vector<dstd::String>{"r"});
    CHECK(str_list(out, "nth", 0) == dstd::Vector<dstd::String>{"r"});
}

TEST_CASE(
    "window - String column with a null through positional and extremum") {
    const dstd::Vector<dstd::StringView> names = {"b", "", "a", "c"};
    const dstd::Vector<std::uint8_t> valid =
        bits_of(span_of<std::uint8_t>({1, 0, 1, 1}));
    DataFrame in = test_types::frame(
        {"p", "o", "s"}, plain(span_of<std::int64_t>({1, 1, 1, 1})),
        plain(span_of<std::int64_t>({4, 3, 2, 1})),
        Series::strings(dstd::Span<const dstd::StringView>(names),
                        valid.data()));
    const DataFrame out =
        win_po(in, {offset_spec(WindowFunc::Lag, "s", "lag", 1),
                    spec(WindowFunc::FirstValue, "s", "fv"),
                    spec(WindowFunc::FillForward, "s", "ff"),
                    spec(WindowFunc::RunningMin, "s", "rmin"),
                    frame_spec(WindowFunc::FrameMax, "s", "fmax", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(strs(out, "s") == SCol{"c", "a", dstd::nullopt, "b"});
    CHECK(strs(out, "lag") == SCol{dstd::nullopt, "c", "a", dstd::nullopt});
    CHECK(strs(out, "fv") == SCol{"c", "c", "c", "c"});
    CHECK(strs(out, "ff") == SCol{"c", "a", "a", "b"});
    CHECK(strs(out, "rmin") == SCol{"c", "a", "a", "a"});
    CHECK(strs(out, "fmax") == SCol{"c", "c", "b", "b"});
    expect_win_po_error(in, {frame_spec(WindowFunc::FrameSum, "s", "x", 1, 1)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(in, {spec(WindowFunc::RunningSum, "missing", "x")},
                        dftracer::utils::common::ErrorCode::NotFound);
}

TEST_CASE("window - FillForward fills over a float NaN, keeps it unfilled") {
    // Two partitions: 1, NaN, NaN, 4, NaN and a lone NaN. A NaN is a present
    // value that pandas fills over, so it is missing here; with nothing before
    // it to fill from, the row keeps its own NaN.
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const dstd::Vector<std::int64_t> p = {1, 1, 1, 1, 1, 2};
    const dstd::Vector<std::int64_t> o = {1, 2, 3, 4, 5, 1};
    const dstd::Vector<double> v = {nan, 4.0, nan, nan, 8.0, nan};
    const dstd::Vector<std::uint8_t> ok(6, 1);
    const DataFrame in =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), f64s(v, ok));
    const DataFrame out =
        win_po(in, {spec(WindowFunc::FillForward, "v", "ff")});
    REQUIRE(out.num_rows() == 6);
    const Vals ff = dbls(out, "ff");
    REQUIRE(ff.size() == 6);
    const bool nan0 = ff[0].has_value() && std::isnan(*ff[0]);
    const bool nan5 = ff[5].has_value() && std::isnan(*ff[5]);
    CHECK(nan0);
    CHECK(ff[1] == 4.0);
    CHECK(ff[2] == 4.0);
    CHECK(ff[3] == 4.0);
    CHECK(ff[4] == 8.0);
    CHECK(nan5);
}

TEST_CASE("window - frame determinism across input order") {
    const DataFrame a =
        make3(span_of<std::int64_t>({1, 1, 1, 2}),
              span_of<std::int64_t>({1, 2, 3, 1}), {1, 2, 3, 9});
    const DataFrame b =
        make3(span_of<std::int64_t>({2, 1, 1, 1}),
              span_of<std::int64_t>({1, 3, 1, 2}), {9, 3, 1, 2});
    const dstd::Vector<WindowColumn> specs = {
        frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1)};
    const DataFrame oa = win_po(a, specs);
    const DataFrame ob = win_po(b, specs);
    REQUIRE(oa.num_rows() == 4);
    REQUIRE(ob.num_rows() == 4);
    CHECK(ints(oa, "fs") == ints(ob, "fs"));
}

TEST_CASE("window - wide frame 3 preceding 2 following exercises deque") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1, 1, 1, 1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3, 4, 5, 6, 7, 8}),
                               {5, 5, 3, 1, 2, 2, 4, 6});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 3, 2),
                    frame_spec(WindowFunc::FrameMin, "v", "mn", 3, 2),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", 3, 2),
                    frame_spec(WindowFunc::FrameCount, "v", "fc", 3, 2),
                    frame_spec(WindowFunc::FrameMean, "v", "me", 3, 2)});
    REQUIRE(out.num_rows() == 8);
    const dstd::Vector<std::int64_t> fs = {13, 14, 16, 18, 17, 18, 15, 14};
    const dstd::Vector<std::int64_t> fc = {3, 4, 5, 6, 6, 6, 5, 4};
    CHECK(ints(out, "fs") == Col(fs.begin(), fs.end()));
    CHECK(ints(out, "mn") == Col{3, 1, 1, 1, 1, 1, 1, 2});
    CHECK(ints(out, "mx") == Col{5, 5, 5, 5, 5, 6, 6, 6});
    CHECK(ints(out, "fc") == Col(fc.begin(), fc.end()));
    dstd::Vector<double> me;
    for (std::size_t i = 0; i < fs.size(); ++i)
        me.push_back(static_cast<double>(fs[i]) / static_cast<double>(fc[i]));
    check_dbls(dbls(out, "me"), me);
}

TEST_CASE("window - frame slides across a null cell") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({1, 2, 3, 4}), {10, {}, 20, 30});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1),
                    frame_spec(WindowFunc::FrameMin, "v", "mn", 1, 1),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", 1, 1),
                    frame_spec(WindowFunc::FrameCount, "v", "fc", 1, 1),
                    frame_spec(WindowFunc::FrameMean, "v", "me", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fs") == Col{10, 30, 50, 50});
    CHECK(ints(out, "mn") == Col{10, 10, 20, 20});
    CHECK(ints(out, "mx") == Col{10, 20, 30, 30});
    CHECK(ints(out, "fc") == Col{1, 2, 2, 2});
    check_dbls(dbls(out, "me"), span_of<double>({10.0, 15.0, 25.0, 25.0}));
}

TEST_CASE("window - frame min/max reset per partition (no deque leak)") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 2, 2}),
              span_of<std::int64_t>({1, 2, 1, 2}), {9, 1, 5, 3});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameMin, "v", "mn", 1, 1),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", 1, 1)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "mn") == Col{1, 1, 3, 3});
    CHECK(ints(out, "mx") == Col{9, 9, 5, 5});
}

TEST_CASE("window - frame all-null yields null for min/max/mean/count-zero") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({1, 2, 3}), {{}, {}, {}});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameMin, "v", "mn", 1, 1),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", 1, 1),
                    frame_spec(WindowFunc::FrameMean, "v", "me", 1, 1),
                    frame_spec(WindowFunc::FrameCount, "v", "fc", 1, 1)});
    REQUIRE(out.num_rows() == 3);
    const Col none = {dstd::nullopt, dstd::nullopt, dstd::nullopt};
    CHECK(ints(out, "mn") == none);
    CHECK(ints(out, "mx") == none);
    CHECK(dbls(out, "me") == Vals{dstd::nullopt, dstd::nullopt, dstd::nullopt});
    CHECK(ints(out, "fc") == Col{0, 0, 0});
}

TEST_CASE("window - large-n wide frame stays correct") {
    const std::int64_t n = 10000;
    const std::int64_t prec = 50;
    const std::int64_t foll = 50;
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1);
    dstd::Vector<std::int64_t> o;
    Col v;
    for (std::int64_t i = 0; i < n; ++i) {
        o.push_back(i);
        v.push_back(i);
    }
    const DataFrame in = make3(p, o, v);
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", prec, foll),
                    frame_spec(WindowFunc::FrameMin, "v", "mn", prec, foll),
                    frame_spec(WindowFunc::FrameMax, "v", "mx", prec, foll)});
    REQUIRE(out.num_rows() == n);
    const Col fs = ints(out, "fs");
    const Col mn = ints(out, "mn");
    const Col mx = ints(out, "mx");
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t lo = std::max<std::int64_t>(0, i - prec);
        const std::int64_t hi = std::min<std::int64_t>(n - 1, i + foll);
        std::int64_t sum = 0;
        for (std::int64_t j = lo; j <= hi; ++j) sum += j;
        const auto at = static_cast<std::size_t>(i);
        CHECK(fs[at] == Opt{sum});
        CHECK(mn[at] == Opt{lo});
        CHECK(mx[at] == Opt{hi});
    }
}

TEST_CASE("window - frame_min/max determinism across input order") {
    const DataFrame a =
        make3(span_of<std::int64_t>({1, 1, 1, 2}),
              span_of<std::int64_t>({1, 2, 3, 1}), {3, 1, 2, 9});
    const DataFrame b =
        make3(span_of<std::int64_t>({2, 1, 1, 1}),
              span_of<std::int64_t>({1, 3, 1, 2}), {9, 2, 3, 1});
    const dstd::Vector<WindowColumn> specs = {
        frame_spec(WindowFunc::FrameMin, "v", "mn", 1, 1),
        frame_spec(WindowFunc::FrameMax, "v", "mx", 1, 1)};
    const DataFrame oa = win_po(a, specs);
    const DataFrame ob = win_po(b, specs);
    REQUIRE(oa.num_rows() == 4);
    REQUIRE(ob.num_rows() == 4);
    CHECK(ints(oa, "mn") == ints(ob, "mn"));
    CHECK(ints(oa, "mx") == ints(ob, "mx"));
}

TEST_CASE("window - percent_rank over ties and single-row partition") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({10, 20, 20, 40}), {0, 0, 0, 0});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::PercentRank, dstd::nullopt, "pr")});
    REQUIRE(out.num_columns() == 4);
    REQUIRE(out.num_rows() == 4);
    check_dbls(dbls(out, "pr"),
               span_of<double>({0.0, 1.0 / 3.0, 1.0 / 3.0, 1.0}));

    const DataFrame in2 =
        make3(span_of<std::int64_t>({7}), span_of<std::int64_t>({5}), {0});
    const DataFrame out2 =
        win_po(in2, {spec(WindowFunc::PercentRank, dstd::nullopt, "pr")});
    REQUIRE(out2.num_rows() == 1);
    check_dbls(dbls(out2, "pr"), span_of<double>({0.0}));
}

TEST_CASE("window - cume_dist shares among peers and resets per partition") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1, 1, 2, 2}),
                               span_of<std::int64_t>({10, 20, 20, 40, 5, 5}),
                               {0, 0, 0, 0, 0, 0});
    const DataFrame out =
        win_po(in, {spec(WindowFunc::CumeDist, dstd::nullopt, "cd")});
    REQUIRE(out.num_rows() == 6);
    check_dbls(dbls(out, "cd"),
               span_of<double>({0.25, 0.75, 0.75, 1.0, 1.0, 1.0}));
}

TEST_CASE("window - range frame sum by value delta on the order column") {
    const DataFrame in =
        make3(span_of<std::int64_t>({1, 1, 1, 1}),
              span_of<std::int64_t>({10, 12, 20, 21}), {1, 2, 3, 4});
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 5, 5, 0,
                               WindowFrameMode::Range)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fs") == Col{3, 3, 7, 7});
}

TEST_CASE("window - range unbounded-preceding includes peers, rows does not") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1}),
                               span_of<std::int64_t>({10, 10, 20}), {1, 2, 3});
    const DataFrame out = win_po(
        in, {spec(WindowFunc::RunningSum, "v", "rows"),
             frame_spec(WindowFunc::FrameSum, "v", "rng", WINDOW_UNBOUNDED, 0,
                        0, WindowFrameMode::Range)});
    REQUIRE(out.num_rows() == 3);
    const Col rows = ints(out, "rows");
    const Col rng = ints(out, "rng");
    CHECK(rows == Col{1, 3, 6});
    CHECK(rng == Col{3, 3, 6});
    CHECK(rows[0] != rng[0]);
}

TEST_CASE("window - range frame over a double order column resets per part") {
    const dstd::Vector<double> o = {10.0, 12.0, 100.0, 101.0};
    DataFrame in = test_types::frame(
        {"p", "o", "v"}, plain(span_of<std::int64_t>({1, 1, 2, 2})),
        Series::flat_f64(o.data(), 4),
        plain(span_of<std::int64_t>({1, 2, 10, 20})));
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 5, 5, 0,
                               WindowFrameMode::Range)});
    REQUIRE(out.num_rows() == 4);
    CHECK(ints(out, "fs") == Col{3, 3, 30, 30});
}

TEST_CASE(
    "window - range frames treat null order values as peers of each other") {
    const DataFrame in = [] {
        DataFrame d = test_types::frame(
            {"p", "o", "v"}, plain(span_of<std::int64_t>({1, 1, 1, 1, 1})),
            i64s(Col{10, 12, dstd::nullopt, dstd::nullopt, 11}),
            plain(span_of<std::int64_t>({1, 2, 100, 200, 4})));
        return d;
    }();
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 5, 5, 0,
                               WindowFrameMode::Range)});
    REQUIRE(out.num_rows() == 5);
    CHECK(ints(out, "fs") == Col{7, 7, 7, 300, 300});
}

TEST_CASE("window - negative frame bounds are refused") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1}),
                               span_of<std::int64_t>({1, 2}), {1, 2});
    expect_win_po_error(in,
                        {frame_spec(WindowFunc::FrameSum, "v", "fs", -3, 1)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(in,
                        {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, -1)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(in,
                        {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 1, -1)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("window - percent_rank/cume_dist/range determinism across order") {
    const DataFrame a =
        make3(span_of<std::int64_t>({1, 1, 1, 2}),
              span_of<std::int64_t>({10, 20, 30, 5}), {1, 2, 3, 4});
    const DataFrame b =
        make3(span_of<std::int64_t>({2, 1, 1, 1}),
              span_of<std::int64_t>({5, 30, 10, 20}), {4, 3, 1, 2});
    const dstd::Vector<WindowColumn> specs = {
        spec(WindowFunc::PercentRank, dstd::nullopt, "pr"),
        spec(WindowFunc::CumeDist, dstd::nullopt, "cd"),
        frame_spec(WindowFunc::FrameSum, "v", "rng", 10, 10, 0,
                   WindowFrameMode::Range)};
    const DataFrame oa = win_po(a, specs);
    const DataFrame ob = win_po(b, specs);
    REQUIRE(oa.num_rows() == 4);
    REQUIRE(ob.num_rows() == 4);
    CHECK(dbls(oa, "pr") == dbls(ob, "pr"));
    CHECK(dbls(oa, "cd") == dbls(ob, "cd"));
    CHECK(ints(oa, "rng") == ints(ob, "rng"));
}

namespace {

struct RandomFrame {
    dstd::Vector<std::int64_t> p, o, vi;
    dstd::Vector<double> vf;
    dstd::Vector<std::uint8_t> p_ok, o_ok, vi_ok, vf_ok;
};

RandomFrame random_frame(std::uint64_t seed, std::size_t n, bool order_nulls) {
    std::mt19937_64 rng(seed);
    const auto pick = [&rng](std::int64_t lo, std::int64_t hi) {
        return std::uniform_int_distribution<std::int64_t>(lo, hi)(rng);
    };
    RandomFrame f;
    for (std::size_t i = 0; i < n; ++i) {
        f.p_ok.push_back(pick(0, 99) >= 5);
        f.p.push_back(f.p_ok.back() ? pick(0, 3) : 777);
        f.o_ok.push_back(!order_nulls || pick(0, 99) >= 10);
        f.o.push_back(f.o_ok.back() ? pick(0, 40) : -999);
        f.vi_ok.push_back(pick(0, 99) >= 15);
        f.vi.push_back(f.vi_ok.back() ? pick(-50, 50) : 123456);
        f.vf_ok.push_back(pick(0, 99) >= 15);
        f.vf.push_back(f.vf_ok.back() ? static_cast<double>(pick(-40, 40)) / 4.0
                                      : 1.0e9);
    }
    return f;
}

DataFrame to_frame(const RandomFrame& f) {
    DataFrame d = test_types::frame({"p", "o", "vi", "vf"}, i64s(f.p, f.p_ok),
                                    i64s(f.o, f.o_ok), i64s(f.vi, f.vi_ok),
                                    f64s(f.vf, f.vf_ok));
    return d;
}

Vals to_vals(dstd::Span<const std::int64_t> data,
             dstd::Span<const std::uint8_t> ok) {
    Vals out;
    for (std::size_t i = 0; i < data.size(); ++i)
        out.push_back(ok[i] ? Val{static_cast<double>(data[i])} : Val{});
    return out;
}

Vals to_vals(dstd::Span<const double> data, dstd::Span<const std::uint8_t> ok) {
    Vals out;
    for (std::size_t i = 0; i < data.size(); ++i)
        out.push_back(ok[i] ? Val{data[i]} : Val{});
    return out;
}

int cmp_key(bool a_ok, std::int64_t a, bool b_ok, std::int64_t b) {
    if (!a_ok || !b_ok) return a_ok == b_ok ? 0 : (a_ok ? -1 : 1);
    return a < b ? -1 : (a > b ? 1 : 0);
}

using Part = dstd::Vector<std::size_t>;

struct Sorted {
    Part rows;
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> parts;
};

Sorted sort_frame(const RandomFrame& f) {
    Sorted s;
    s.rows.resize(f.p.size());
    std::iota(s.rows.begin(), s.rows.end(), std::size_t{0});
    const auto part_cmp = [&f](std::size_t x, std::size_t y) {
        return cmp_key(f.p_ok[x], f.p[x], f.p_ok[y], f.p[y]);
    };
    dstd::stable_sort(
        s.rows.begin(), s.rows.end(), [&](std::size_t x, std::size_t y) {
            const int c = part_cmp(x, y);
            if (c != 0) return c < 0;
            return cmp_key(f.o_ok[x], f.o[x], f.o_ok[y], f.o[y]) < 0;
        });
    for (std::size_t b = 0; b < s.rows.size();) {
        std::size_t e = b + 1;
        while (e < s.rows.size() && part_cmp(s.rows[b], s.rows[e]) == 0) ++e;
        s.parts.emplace_back(b, e);
        b = e;
    }
    return s;
}

Vals per_row(const Sorted& s,
             const dstd::Function<Val(const Part&, std::size_t)>& fn) {
    Vals out(s.rows.size());
    for (const auto& [b, e] : s.parts) {
        const Part part(s.rows.begin() + static_cast<std::ptrdiff_t>(b),
                        s.rows.begin() + static_cast<std::ptrdiff_t>(e));
        for (std::size_t i = 0; i < part.size(); ++i) out[b + i] = fn(part, i);
    }
    return out;
}

Vals gather(const Sorted& s, const Vals& v) {
    Vals out;
    for (const std::size_t r : s.rows) out.push_back(v[r]);
    return out;
}

struct Expect {
    dstd::String name;
    TypeId type;
    Vals want;
    bool approx;
};

dstd::String show(const Val& v) { return v ? dstd::to_string(*v) : "null"; }

void check_col(const DataFrame& d, const Expect& e) {
    const Series c = d.column(e.name);
    REQUIRE_MESSAGE(c.valid(), e.name);
    CHECK_MESSAGE(c.type() == e.type, e.name);
    const Vals got = nums(d, e.name);
    REQUIRE(got.size() == e.want.size());
    dstd::String bad;
    for (std::size_t i = 0; i < got.size() && bad.empty(); ++i) {
        const Val& g = got[i];
        const Val& w = e.want[i];
        bool same = g.has_value() == w.has_value();
        if (same && g) same = e.approx ? *g == doctest::Approx(*w) : *g == *w;
        if (!same)
            bad = dstd::fmt<"{} differs at sorted row {}: got {}, want {}">(
                e.name, i, show(g), show(w));
    }
    CHECK_MESSAGE(bad.empty(), bad);
}

void add(dstd::Vector<WindowColumn>& specs, dstd::Vector<Expect>& want,
         WindowColumn w, TypeId type, Vals v, bool approx) {
    want.push_back(Expect{w.out, type, std::move(v), approx});
    specs.push_back(std::move(w));
}

struct FrameCase {
    std::int64_t preceding;
    std::int64_t following;
    std::int64_t min_count;
};

constexpr FrameCase ROWS_FRAMES[] = {
    {0, 0, 0},
    {1, 1, 0},
    {3, 2, 0},
    {WINDOW_UNBOUNDED, 0, 0},
    {0, WINDOW_UNBOUNDED, 0},
    {WINDOW_UNBOUNDED, WINDOW_UNBOUNDED, 0},
    {2, WINDOW_UNBOUNDED, 0},
    {WINDOW_UNBOUNDED, 3, 0},
    {1, 1, 2},
    {4, 0, 3},
};

constexpr FrameCase RANGE_FRAMES[] = {
    {0, 0, 0},
    {2, 3, 0},
    {10, 0, 0},
    {5, 5, 2},
    {WINDOW_UNBOUNDED, 0, 0},
    {0, WINDOW_UNBOUNDED, 0},
    {WINDOW_UNBOUNDED, WINDOW_UNBOUNDED, 0},
};

constexpr WindowFunc FRAME_FUNCS[] = {
    WindowFunc::FrameSum, WindowFunc::FrameMin, WindowFunc::FrameMax,
    WindowFunc::FrameCount, WindowFunc::FrameMean};

struct ValueCase {
    dstd::String name;
    Vals vals;
    TypeId type;
};

dstd::Vector<ValueCase> value_cases(const RandomFrame& f) {
    return {{"vi", to_vals(f.vi, f.vi_ok), TypeId::Int64},
            {"vf", to_vals(f.vf, f.vf_ok), TypeId::Float64}};
}

dstd::String bound(std::int64_t b) {
    return b == WINDOW_UNBOUNDED ? "u" : dstd::to_string(b);
}

dstd::String frame_name(WindowFunc func, dstd::StringView value,
                        const FrameCase& fc, WindowFrameMode mode) {
    dstd::String tag;
    switch (func) {
        case WindowFunc::FrameSum:
            tag = "fsum";
            break;
        case WindowFunc::FrameMin:
            tag = "fmin";
            break;
        case WindowFunc::FrameMax:
            tag = "fmax";
            break;
        case WindowFunc::FrameCount:
            tag = "fcount";
            break;
        default:
            tag = "fmean";
            break;
    }
    return dstd::fmt<"{}_{}{}{}_{}_m{}">(
        tag, value, (mode == WindowFrameMode::Rows ? "_rows_" : "_range_"),
        bound(fc.preceding), bound(fc.following), fc.min_count);
}

TypeId frame_type(WindowFunc func, TypeId value) {
    if (func == WindowFunc::FrameCount) return TypeId::Int64;
    if (func == WindowFunc::FrameMean) return TypeId::Float64;
    return value;
}

Val aggregate(WindowFunc func, const Vals& cells, std::int64_t min_count) {
    std::int64_t count = 0;
    double sum = 0.0;
    Val lo;
    Val hi;
    for (const Val& c : cells) {
        if (!c) continue;
        ++count;
        sum += *c;
        if (!lo || *c < *lo) lo = c;
        if (!hi || *c > *hi) hi = c;
    }
    if (func == WindowFunc::FrameCount) return static_cast<double>(count);
    if (count == 0 || count < min_count) return Val{};
    switch (func) {
        case WindowFunc::FrameSum:
            return sum;
        case WindowFunc::FrameMin:
            return lo;
        case WindowFunc::FrameMax:
            return hi;
        default:
            return sum / static_cast<double>(count);
    }
}

Vals frame_ref(const Sorted& s, const RandomFrame& f, const Vals& v,
               WindowFunc func, const FrameCase& fc, WindowFrameMode mode) {
    return per_row(s, [&](const Part& part, std::size_t i) -> Val {
        const bool rows = mode == WindowFrameMode::Rows;
        const std::int64_t base =
            rows ? static_cast<std::int64_t>(i) : f.o[part[i]];
        Vals cells;
        for (std::size_t j = 0; j < part.size(); ++j) {
            const std::int64_t at =
                rows ? static_cast<std::int64_t>(j) : f.o[part[j]];
            const bool inside =
                (fc.preceding == WINDOW_UNBOUNDED ||
                 at >= base - fc.preceding) &&
                (fc.following == WINDOW_UNBOUNDED || at <= base + fc.following);
            if (inside) cells.push_back(v[part[j]]);
        }
        return aggregate(func, cells, fc.min_count);
    });
}

void check_passthrough(const DataFrame& out, const Sorted& s,
                       const RandomFrame& f) {
    check_col(out, Expect{"p", TypeId::Int64, gather(s, to_vals(f.p, f.p_ok)),
                          false});
    check_col(out, Expect{"o", TypeId::Int64, gather(s, to_vals(f.o, f.o_ok)),
                          false});
    check_col(out, Expect{"vi", TypeId::Int64,
                          gather(s, to_vals(f.vi, f.vi_ok)), false});
    check_col(out, Expect{"vf", TypeId::Float64,
                          gather(s, to_vals(f.vf, f.vf_ok)), false});
}

void check_window_against(const RandomFrame& f, const Sorted& s,
                          dstd::Span<const WindowColumn> specs,
                          dstd::Span<const Expect> want) {
    const DataFrame in = to_frame(f);
    const DataFrame out = win_po(in, specs);
    REQUIRE(out.num_rows() == static_cast<std::int64_t>(f.p.size()));
    REQUIRE(out.num_columns() == 4 + specs.size());
    check_passthrough(out, s, f);
    for (const Expect& e : want) check_col(out, e);
}

}  // namespace

TEST_CASE("window - randomized frames match a naive per-row reference") {
    for (std::uint64_t seed = 1; seed <= 6; ++seed) {
        CAPTURE(seed);
        const RandomFrame f = random_frame(seed, 300, true);
        const Sorted s = sort_frame(f);
        const auto ord = [&f](std::size_t a, std::size_t b) {
            return cmp_key(f.o_ok[a], f.o[a], f.o_ok[b], f.o[b]);
        };
        const auto count_where = [&ord](const Part& part, std::size_t i,
                                        bool with_peers) {
            std::int64_t k = 0;
            for (std::size_t j = 0; j < part.size(); ++j) {
                const int c = ord(part[j], part[i]);
                if (c < 0 || (with_peers && c == 0)) ++k;
            }
            return k;
        };

        dstd::Vector<WindowColumn> specs;
        dstd::Vector<Expect> want;
        const auto row_number =
            per_row(s, [](const Part&, std::size_t i) -> Val {
                return static_cast<double>(i + 1);
            });
        add(specs, want, spec(WindowFunc::RowNumber, dstd::nullopt, "rn"),
            TypeId::Int64, row_number, false);
        add(specs, want, spec(WindowFunc::RunningCount, dstd::nullopt, "rc"),
            TypeId::Int64, row_number, false);
        add(specs, want, spec(WindowFunc::Rank, dstd::nullopt, "rank"),
            TypeId::Int64,
            per_row(s,
                    [&](const Part& part, std::size_t i) -> Val {
                        return static_cast<double>(count_where(part, i, false) +
                                                   1);
                    }),
            false);
        add(specs, want, spec(WindowFunc::DenseRank, dstd::nullopt, "dense"),
            TypeId::Int64,
            per_row(s,
                    [&](const Part& part, std::size_t i) -> Val {
                        dstd::Vector<std::int64_t> keys;
                        for (std::size_t j = 0; j < part.size(); ++j)
                            if (ord(part[j], part[i]) < 0)
                                keys.push_back(f.o[part[j]]);
                        std::sort(keys.begin(), keys.end());
                        keys.erase(std::unique(keys.begin(), keys.end()),
                                   keys.end());
                        return static_cast<double>(keys.size() + 1);
                    }),
            false);
        add(specs, want, spec(WindowFunc::PercentRank, dstd::nullopt, "prank"),
            TypeId::Float64,
            per_row(s,
                    [&](const Part& part, std::size_t i) -> Val {
                        if (part.size() < 2) return 0.0;
                        return static_cast<double>(
                                   count_where(part, i, false)) /
                               static_cast<double>(part.size() - 1);
                    }),
            true);
        add(specs, want, spec(WindowFunc::CumeDist, dstd::nullopt, "cume"),
            TypeId::Float64,
            per_row(s,
                    [&](const Part& part, std::size_t i) -> Val {
                        return static_cast<double>(count_where(part, i, true)) /
                               static_cast<double>(part.size());
                    }),
            true);
        for (std::int64_t k : {1, 3, 7, 200}) {
            add(specs, want,
                offset_spec(WindowFunc::Ntile, dstd::nullopt,
                            dstd::fmt<"ntile{}">(k), k),
                TypeId::Int64,
                per_row(s,
                        [k](const Part& part, std::size_t i) -> Val {
                            const auto sz =
                                static_cast<std::int64_t>(part.size());
                            std::int64_t pos = 0;
                            for (std::int64_t b = 1; b <= k; ++b) {
                                const std::int64_t size =
                                    sz / k + (b <= sz % k ? 1 : 0);
                                if (static_cast<std::int64_t>(i) < pos + size)
                                    return static_cast<double>(b);
                                pos += size;
                            }
                            return Val{};
                        }),
                false);
        }

        const dstd::Vector<ValueCase> values = value_cases(f);
        for (const ValueCase& vc : values) {
            const Vals& v = vc.vals;
            const dstd::String& n = vc.name;
            for (std::int64_t k : {1, 3}) {
                add(specs, want,
                    offset_spec(WindowFunc::Lag, n, dstd::fmt<"lag{}_{}">(k, n),
                                k),
                    vc.type,
                    per_row(
                        s,
                        [&v, k](const Part& part, std::size_t i) -> Val {
                            const auto at = static_cast<std::int64_t>(i) - k;
                            return at >= 0
                                       ? v[part[static_cast<std::size_t>(at)]]
                                       : Val{};
                        }),
                    false);
            }
            for (std::int64_t k : {1, 2}) {
                add(specs, want,
                    offset_spec(WindowFunc::Lead, n,
                                dstd::fmt<"lead{}_{}">(k, n), k),
                    vc.type,
                    per_row(
                        s,
                        [&v, k](const Part& part, std::size_t i) -> Val {
                            const auto at = static_cast<std::int64_t>(i) + k;
                            return at < static_cast<std::int64_t>(part.size())
                                       ? v[part[static_cast<std::size_t>(at)]]
                                       : Val{};
                        }),
                    false);
            }
            add(specs, want,
                spec(WindowFunc::FirstValue, n, dstd::fmt<"first_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t) -> Val {
                            return v[part.front()];
                        }),
                false);
            add(specs, want,
                spec(WindowFunc::LastValue, n, dstd::fmt<"last_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t) -> Val {
                            return v[part.back()];
                        }),
                false);
            for (std::int64_t k : {1, 2, 5}) {
                add(specs, want,
                    offset_spec(WindowFunc::NthValue, n,
                                dstd::fmt<"nth{}_{}">(k, n), k),
                    vc.type,
                    per_row(
                        s,
                        [&v, k](const Part& part, std::size_t) -> Val {
                            return k <= static_cast<std::int64_t>(part.size())
                                       ? v[part[static_cast<std::size_t>(k -
                                                                         1)]]
                                       : Val{};
                        }),
                    false);
            }
            add(specs, want,
                spec(WindowFunc::FillForward, n, dstd::fmt<"ffill_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t i) -> Val {
                            for (std::size_t j = i + 1; j-- > 0;)
                                if (v[part[j]]) return v[part[j]];
                            return Val{};
                        }),
                false);
            add(specs, want,
                spec(WindowFunc::RunningSum, n, dstd::fmt<"rsum_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t i) -> Val {
                            double sum = 0.0;
                            for (std::size_t j = 0; j <= i; ++j)
                                if (v[part[j]]) sum += *v[part[j]];
                            return sum;
                        }),
                false);
            add(specs, want,
                spec(WindowFunc::RunningMin, n, dstd::fmt<"rmin_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t i) -> Val {
                            Val best;
                            for (std::size_t j = 0; j <= i; ++j) {
                                const Val& c = v[part[j]];
                                if (c && (!best || *c < *best)) best = c;
                            }
                            return best;
                        }),
                false);
            add(specs, want,
                spec(WindowFunc::RunningMax, n, dstd::fmt<"rmax_{}">(n)),
                vc.type,
                per_row(s,
                        [&v](const Part& part, std::size_t i) -> Val {
                            Val best;
                            for (std::size_t j = 0; j <= i; ++j) {
                                const Val& c = v[part[j]];
                                if (c && (!best || *c > *best)) best = c;
                            }
                            return best;
                        }),
                false);
            const bool integral = vc.type == TypeId::Int64;
            add(specs, want,
                spec(WindowFunc::RunningProd, n, dstd::fmt<"rprod_{}">(n)),
                integral ? TypeId::Int64 : TypeId::Float64,
                per_row(
                    s,
                    [&v, integral](const Part& part, std::size_t i) -> Val {
                        if (integral) {
                            std::uint64_t wrapped = 1;
                            for (std::size_t j = 0; j <= i; ++j)
                                if (v[part[j]])
                                    wrapped *= static_cast<std::uint64_t>(
                                        static_cast<std::int64_t>(*v[part[j]]));
                            return static_cast<double>(
                                static_cast<std::int64_t>(wrapped));
                        }
                        double prod = 1.0;
                        for (std::size_t j = 0; j <= i; ++j)
                            if (v[part[j]]) prod *= *v[part[j]];
                        return prod;
                    }),
                !integral);
            add(specs, want,
                spec(WindowFunc::Delta, n, dstd::fmt<"delta_{}">(n)),
                // A difference is the column's difference type, a float.
                TypeId::Float64,
                per_row(s,
                        [&v](const Part& part, std::size_t i) -> Val {
                            if (i == 0) return Val{};
                            const Val& cur = v[part[i]];
                            const Val& prev = v[part[i - 1]];
                            if (!cur || !prev) return Val{};
                            return *cur - *prev;
                        }),
                false);
            for (const FrameCase& fc : ROWS_FRAMES) {
                for (const WindowFunc func : FRAME_FUNCS) {
                    add(specs, want,
                        frame_spec(
                            func, n,
                            frame_name(func, n, fc, WindowFrameMode::Rows),
                            fc.preceding, fc.following, fc.min_count,
                            WindowFrameMode::Rows),
                        frame_type(func, vc.type),
                        frame_ref(s, f, v, func, fc, WindowFrameMode::Rows),
                        func == WindowFunc::FrameMean);
                }
            }
        }

        check_window_against(f, s, specs, want);
    }
}

TEST_CASE("window - randomized range frames match a naive per-row reference") {
    for (std::uint64_t seed = 11; seed <= 16; ++seed) {
        CAPTURE(seed);
        const RandomFrame f = random_frame(seed, 300, false);
        const Sorted s = sort_frame(f);
        dstd::Vector<WindowColumn> specs;
        dstd::Vector<Expect> want;
        const dstd::Vector<ValueCase> values = value_cases(f);
        for (const ValueCase& vc : values) {
            for (const FrameCase& fc : RANGE_FRAMES) {
                for (const WindowFunc func : FRAME_FUNCS) {
                    add(specs, want,
                        frame_spec(func, vc.name,
                                   frame_name(func, vc.name, fc,
                                              WindowFrameMode::Range),
                                   fc.preceding, fc.following, fc.min_count,
                                   WindowFrameMode::Range),
                        frame_type(func, vc.type),
                        frame_ref(s, f, vc.vals, func, fc,
                                  WindowFrameMode::Range),
                        func == WindowFunc::FrameMean);
                }
            }
        }
        check_window_against(f, s, specs, want);
    }
}

namespace {

using UCol = dstd::Vector<dstd::Optional<std::uint64_t>>;

UCol uints(const DataFrame& d, dstd::StringView name) {
    const Series c = column_of(d, name);
    REQUIRE(c.type() == TypeId::Uint64);
    UCol out;
    for (std::int64_t i = 0; i < c.length(); ++i)
        out.push_back(c.is_null(i) ? dstd::Optional<std::uint64_t>{}
                                   : dstd::Optional<std::uint64_t>{
                                         c.data<std::uint64_t>()[i]});
    return out;
}

dstd::String overflow_of(const dstd::Result<DataFrame>& result) {
    if (result.has_value()) return {};
    CHECK(dftracer::utils::common::errorcode_of(result.error()) ==
          dftracer::utils::common::ErrorCode::InvalidArgument);
    return result.error().c_str();
}

constexpr std::uint64_t BIG = std::uint64_t{1} << 63;

}  // namespace

TEST_CASE("window - running_sum of uint64 values past 2^63 is exact") {
    const DataFrame in = make3u(span_of<std::int64_t>({1, 1, 1}),
                                span_of<std::int64_t>({1, 2, 3}),
                                span_of<std::uint64_t>({BIG, 1, 2}));
    const DataFrame out = win_po(in, {spec(WindowFunc::RunningSum, "v", "s")});
    CHECK(uints(out, "s") == UCol{BIG, BIG + 1, BIG + 3});
}

TEST_CASE("window - integer sums outside the type are errors, not wraps") {
    const DataFrame u =
        make3u(span_of<std::int64_t>({1, 1}), span_of<std::int64_t>({1, 2}),
               span_of<std::uint64_t>({UINT64_MAX, 1}));
    const dstd::String run = overflow_of(dataframe::window(
        u, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
        span_of<dftracer::utils::dataframe::WindowColumn>(
            {spec(WindowFunc::RunningSum, "v", "s")})));
    CHECK(run.find("RUNNING_SUM") != dstd::String::npos);
    CHECK(run.find("uint64") != dstd::String::npos);

    const DataFrame i = make3(span_of<std::int64_t>({1, 1}),
                              span_of<std::int64_t>({1, 2}), {INT64_MAX, 1});
    CHECK(overflow_of(dataframe::window(
                          i, span_of<dstd::String>({"p"}),
                          span_of<dstd::String>({"o"}),
                          span_of<dftracer::utils::dataframe::WindowColumn>(
                              {spec(WindowFunc::RunningSum, "v", "s")})))
              .find("int64") != dstd::String::npos);
    CHECK(overflow_of(
              dataframe::window(
                  i, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
                  span_of<dftracer::utils::dataframe::WindowColumn>({frame_spec(
                      WindowFunc::FrameSum, "v", "s", WINDOW_UNBOUNDED, 0)})))
              .find("FRAME_SUM") != dstd::String::npos);
}

TEST_CASE("window - frame_sum of uint64 values past 2^63 slides exactly") {
    const DataFrame in = make3u(span_of<std::int64_t>({1, 1, 1, 1}),
                                span_of<std::int64_t>({1, 2, 3, 4}),
                                span_of<std::uint64_t>({BIG, 5, 6, 7}));
    const DataFrame out =
        win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 1, 0)});
    CHECK(uints(out, "fs") == UCol{BIG, BIG + 5, 11, 13});
}

TEST_CASE("window - delta is exact for any pair of 64-bit cells") {
    const DataFrame near =
        make3u(span_of<std::int64_t>({1, 1}), span_of<std::int64_t>({1, 2}),
               span_of<std::uint64_t>({BIG + 5, BIG}));
    CHECK(dbls(win_po(near, {spec(WindowFunc::Delta, "v", "d")}), "d") ==
          Vals{dstd::nullopt, -5.0});
    // A difference past int64 is exact in 128 bits and rounded once into the
    // Float64 the column's difference type gives, so it never overflows.
    for (const auto& values : {dstd::Vector<std::uint64_t>{0, UINT64_MAX},
                               dstd::Vector<std::uint64_t>{0, BIG}}) {
        const DataFrame in = make3u(span_of<std::int64_t>({1, 1}),
                                    span_of<std::int64_t>({1, 2}), values);
        const Vals d =
            dbls(win_po(in, {spec(WindowFunc::Delta, "v", "d")}), "d");
        REQUIRE(d.size() == 2);
        CHECK_FALSE(d[0].has_value());
        REQUIRE(d[1].has_value());
        CHECK(*d[1] == doctest::Approx(static_cast<double>(values[1])));
    }
    const DataFrame signed_in =
        make3(span_of<std::int64_t>({1, 1}), span_of<std::int64_t>({1, 2}),
              {INT64_MIN, INT64_MAX});
    const Vals d =
        dbls(win_po(signed_in, {spec(WindowFunc::Delta, "v", "d")}), "d");
    REQUIRE(d.size() == 2);
    REQUIRE(d[1].has_value());
    CHECK(*d[1] == doctest::Approx(18446744073709551616.0));
}

TEST_CASE("window - sliding integer sums equal a 128-bit reference") {
    std::mt19937_64 rng(3);
    for (const bool is_unsigned : {false, true}) {
        dstd::Vector<std::int64_t> p, o;
        dstd::Vector<std::uint64_t> uv;
        dstd::Vector<std::int64_t> sv;
        for (int i = 0; i < 400; ++i) {
            p.push_back(i / 100);
            o.push_back(i % 100);
            const std::uint64_t r = rng() >> 2;  // below 2^62
            uv.push_back(r);
            sv.push_back(static_cast<std::int64_t>(rng() % (1ULL << 61)) *
                         (rng() & 1 ? 1 : -1));
        }
        DataFrame in = is_unsigned ? make3u(p, o, uv) : make3(p, o, [&] {
            Col c;
            for (auto x : sv) c.push_back(x);
            return c;
        }());
        const DataFrame out =
            win_po(in, {frame_spec(WindowFunc::FrameSum, "v", "fs", 2, 1)});
        __extension__ typedef __int128 Wide;
        for (int i = 0; i < 400; ++i) {
            Wide sum = 0;
            for (int k = std::max(i - 2, (i / 100) * 100);
                 k <= std::min(i + 1, (i / 100) * 100 + 99); ++k)
                sum += is_unsigned
                           ? static_cast<Wide>(uv[static_cast<std::size_t>(k)])
                           : static_cast<Wide>(sv[static_cast<std::size_t>(k)]);
            const Series c = column_of(out, "fs");
            if (is_unsigned)
                REQUIRE(static_cast<Wide>(c.data<std::uint64_t>()[i]) == sum);
            else
                REQUIRE(static_cast<Wide>(c.data<std::int64_t>()[i]) == sum);
        }
    }
}

static bool same(const DataFrame& a, const DataFrame& b, WindowFunc func) {
    return func == WindowFunc::FrameMean ? dbls(a, "r") == dbls(b, "r")
                                         : ints(a, "r") == ints(b, "r");
}

TEST_CASE("window - ABI range frames equal the C++ range results") {
    const DataFrame in = make3(span_of<std::int64_t>({1, 1, 1, 1, 2, 2}),
                               span_of<std::int64_t>({10, 12, 12, 21, 5, 9}),
                               {1, 2, dstd::nullopt, 4, 5, 6});
    for (const FrameCase& fc : RANGE_FRAMES) {
        CAPTURE(fc.preceding);
        CAPTURE(fc.following);
        for (const WindowFunc func : FRAME_FUNCS) {
            dftu_window_spec abi{};
            abi.func = static_cast<dftu_window_func>(func);
            abi.value = "v";
            abi.out = "r";
            abi.param.frame = {fc.min_count, fc.preceding,
                               fc.following, DFTU_WINDOW_FRAME_RANGE,
                               0.0,          nullptr};
            const DataFrame via_abi =
                win_po(in, {dataframe::window_column(abi)});
            const DataFrame want = win_po(
                in, {frame_spec(func, "v", "r", fc.preceding, fc.following,
                                fc.min_count, WindowFrameMode::Range)});
            CHECK(same(via_abi, want, func));
            abi.param.frame.mode = DFTU_WINDOW_FRAME_ROWS;
            const DataFrame rows = win_po(in, {dataframe::window_column(abi)});
            const DataFrame rows_want =
                win_po(in, {frame_spec(func, "v", "r", fc.preceding,
                                       fc.following, fc.min_count)});
            CHECK(same(rows, rows_want, func));
        }
    }
}

namespace {

using Keys = dstd::Vector<dstd::Optional<dstd::String>>;

dstd::String key_at(const Series& c, std::int64_t i) {
    switch (c.type()) {
        case TypeId::Int64:
            return dstd::to_string(c.data<std::int64_t>()[i]);
        case TypeId::Float64: {
            char buf[40];
            const char* const end = dstd::to_chars_general(
                buf, buf + sizeof buf, c.data<double>()[i], 17);
            return dstd::String(
                buf, end != nullptr ? static_cast<std::size_t>(end - buf) : 0);
        }
        case TypeId::String:
            return dstd::String(c.string_at(i));
        case TypeId::Bool:
            return ((c.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1) ? "T"
                                                                     : "F";
        default:
            FAIL("unexpected column type");
            return {};
    }
}

Keys keys_of(const Series& column) {
    const Series c = column.materialize();
    Keys out;
    if (c.type() == TypeId::List) {
        const std::int32_t* off = c.offsets();
        REQUIRE(off != nullptr);
        const Series elems = c.child(0).materialize();
        for (std::int64_t i = 0; i < c.length(); ++i) {
            dstd::String joined;
            for (std::int32_t at = off[i]; at < off[i + 1]; ++at)
                joined += (at > off[i] ? "|" : "") + key_at(elems, at);
            out.emplace_back(joined);
        }
        return out;
    }
    for (std::int64_t i = 0; i < c.length(); ++i)
        out.push_back(c.is_null(i)
                          ? dstd::Optional<dstd::String>{}
                          : dstd::Optional<dstd::String>{key_at(c, i)});
    return out;
}

struct Extra {
    dstd::Vector<dstd::String> vs, bs;
    dstd::Vector<std::uint8_t> vs_ok, bs_ok, vb, vb_ok, bb, bb_ok, bi_ok;
    dstd::Vector<std::int64_t> bi;
};

Extra random_extra(std::uint64_t seed, std::size_t n) {
    std::mt19937_64 rng(seed * 7919 + 13);
    const auto pick = [&rng](int lo, int hi) {
        return std::uniform_int_distribution<int>(lo, hi)(rng);
    };
    static const char* const WORDS[] = {"a", "b", "c", "dd", "e"};
    Extra e;
    for (std::size_t i = 0; i < n; ++i) {
        e.vs_ok.push_back(pick(0, 99) >= 15);
        e.vs.push_back(e.vs_ok.back() ? WORDS[pick(0, 4)] : "");
        e.bs_ok.push_back(pick(0, 99) >= 10);
        e.bs.push_back(e.bs_ok.back() ? WORDS[pick(0, 2)] : "");
        e.vb_ok.push_back(pick(0, 99) >= 15);
        e.vb.push_back(e.vb_ok.back() && pick(0, 1) == 1);
        e.bb_ok.push_back(pick(0, 99) >= 10);
        e.bb.push_back(e.bb_ok.back() && pick(0, 1) == 1);
        e.bi_ok.push_back(pick(0, 99) >= 10);
        e.bi.push_back(e.bi_ok.back() ? pick(0, 6) : 99);
    }
    return e;
}

Series text_series(dstd::Span<const dstd::String> v,
                   dstd::Span<const std::uint8_t> ok) {
    const dstd::Vector<dstd::StringView> views(v.begin(), v.end());
    const dstd::Vector<std::uint8_t> bits = bits_of(ok);
    return Series::strings(views, bits.data());
}

Series bool_series(dstd::Span<const std::uint8_t> v,
                   dstd::Span<const std::uint8_t> ok) {
    const dstd::Vector<std::uint8_t> data = bits_of(v);
    const dstd::Vector<std::uint8_t> bits = bits_of(ok);
    return Series::flat(TypeId::Bool, data.data(),
                        static_cast<std::int64_t>(v.size()), bits.data());
}

DataFrame stat_frame(const RandomFrame& f, const Extra& e) {
    DataFrame d = to_frame(f);
    for (const char* n : {"vs", "vb", "bi", "bs", "bb"})
        d.names.emplace_back(n);
    d.columns.push_back(text_series(e.vs, e.vs_ok));
    d.columns.push_back(bool_series(e.vb, e.vb_ok));
    d.columns.push_back(i64s(e.bi, e.bi_ok));
    d.columns.push_back(text_series(e.bs, e.bs_ok));
    d.columns.push_back(bool_series(e.bb, e.bb_ok));
    return d;
}

WindowColumn stat_spec(WindowFunc func, dstd::StringView value,
                       dstd::String out, const FrameCase& fc,
                       WindowFrameMode mode, double q = 0.0,
                       dstd::StringView by = {}) {
    WindowColumn w = frame_spec(func, dstd::String(value), std::move(out),
                                fc.preceding, fc.following, fc.min_count, mode);
    w.params.frame.q = q;
    if (!by.empty()) w.set_by(dstd::String(by));
    return w;
}

using Members = dstd::Vector<Part>;

Members frame_members(const Sorted& s, const RandomFrame& f,
                      const FrameCase& fc, WindowFrameMode mode) {
    Members out(s.rows.size());
    for (const auto& [b, e] : s.parts) {
        for (std::size_t i = b; i < e; ++i) {
            const std::size_t gi = s.rows[i];
            for (std::size_t j = b; j < e; ++j) {
                const std::size_t gj = s.rows[j];
                bool inside;
                if (mode == WindowFrameMode::Rows) {
                    const auto pi = static_cast<std::int64_t>(i - b);
                    const auto pj = static_cast<std::int64_t>(j - b);
                    inside = (fc.preceding == WINDOW_UNBOUNDED ||
                              pj >= pi - fc.preceding) &&
                             (fc.following == WINDOW_UNBOUNDED ||
                              pj <= pi + fc.following);
                } else if (!f.o_ok[gi]) {
                    inside = !f.o_ok[gj];
                } else {
                    inside = f.o_ok[gj] &&
                             (fc.preceding == WINDOW_UNBOUNDED ||
                              f.o[gj] >= f.o[gi] - fc.preceding) &&
                             (fc.following == WINDOW_UNBOUNDED ||
                              f.o[gj] <= f.o[gi] + fc.following);
                }
                if (inside) out[i].push_back(gj);
            }
        }
    }
    return out;
}

Vals frame_cells(const Members& mem, std::size_t k, const Vals& v) {
    Vals cells;
    for (const std::size_t g : mem[k]) cells.push_back(v[g]);
    return cells;
}

Val variance_ref(const Vals& cells, bool root, std::int64_t min_count) {
    dstd::Vector<long double> x;
    for (const Val& c : cells)
        if (c) x.push_back(*c);
    const auto n = static_cast<std::int64_t>(x.size());
    if (n < 2 || n < min_count) return Val{};
    long double mean = 0;
    for (const long double v : x) mean += v;
    mean /= static_cast<long double>(n);
    long double s2 = 0;
    for (const long double v : x) s2 += (v - mean) * (v - mean);
    const long double var = s2 / static_cast<long double>(n - 1);
    return static_cast<double>(root ? std::sqrt(var) : var);
}

double max_rel_error = 0.0;

void check_close(const DataFrame& d, dstd::StringView name, const Vals& want,
                 double rel) {
    REQUIRE_MESSAGE(column_of(d, name).type() == TypeId::Float64, name);
    const Vals got = nums(d, name);
    REQUIRE(got.size() == want.size());
    for (std::size_t i = 0; i < got.size(); ++i) {
        const bool same = got[i].has_value() == want[i].has_value();
        REQUIRE_MESSAGE(same, name << " null mismatch at sorted row " << i);
        if (!got[i]) continue;
        if (*want[i] == 0.0)
            REQUIRE_MESSAGE(*got[i] == 0.0, name << " at sorted row " << i
                                                 << ": got " << *got[i]
                                                 << ", want exactly 0");
        const double err =
            std::fabs(*got[i] - *want[i]) / std::max(1.0, std::fabs(*want[i]));
        max_rel_error = std::max(max_rel_error, err);
        REQUIRE_MESSAGE(err <= rel, name << " at sorted row " << i << ": got "
                                         << *got[i] << ", want " << *want[i]);
    }
}

void check_keys(const DataFrame& d, dstd::StringView name, const Keys& want) {
    const Keys got = keys_of(d.column(name));
    REQUIRE(got.size() == want.size());
    for (std::size_t i = 0; i < got.size(); ++i)
        REQUIRE_MESSAGE(got[i] == want[i],
                        name << " differs at sorted row " << i << ": got "
                             << got[i].value_or("null") << ", want "
                             << want[i].value_or("null"));
}

struct ByCase {
    dstd::String name;
    dstd::Vector<std::uint8_t> ok;
    dstd::Function<int(std::size_t, std::size_t)> cmp;
};

void run_stat_frames(std::uint64_t seed, bool order_nulls, WindowFrameMode mode,
                     dstd::Span<const FrameCase> frames) {
    const RandomFrame f = random_frame(seed, 300, order_nulls);
    const Extra e = random_extra(seed, 300);
    const Sorted s = sort_frame(f);
    const DataFrame in = stat_frame(f, e);
    const std::size_t n = s.rows.size();

    const dstd::Vector<dstd::Pair<dstd::String, Vals>> numeric = {
        {"vi", to_vals(f.vi, f.vi_ok)}, {"vf", to_vals(f.vf, f.vf_ok)}};
    const dstd::Vector<dstd::String> value_names = {"vi", "vf", "vs", "vb"};
    const dstd::Vector<ByCase> bys = [&e] {
        dstd::Vector<ByCase> out;
        out.push_back({"bi", e.bi_ok, [&e](std::size_t a, std::size_t b) {
                           return e.bi[a] < e.bi[b]
                                      ? -1
                                      : (e.bi[a] > e.bi[b] ? 1 : 0);
                       }});
        out.push_back({"bs", e.bs_ok, [&e](std::size_t a, std::size_t b) {
                           return e.bs[a].compare(e.bs[b]) < 0
                                      ? -1
                                      : (e.bs[a] == e.bs[b] ? 0 : 1);
                       }});
        out.push_back({"bb", e.bb_ok, [&e](std::size_t a, std::size_t b) {
                           return static_cast<int>(e.bb[a]) -
                                  static_cast<int>(e.bb[b]);
                       }});
        return out;
    }();
    constexpr double LEVELS[] = {0.0, 0.25, 0.5, 0.9, 1.0};

    dstd::Vector<WindowColumn> specs;
    dstd::Vector<dstd::Function<void(const DataFrame&)>> checks;
    int id = 0;
    const auto uniq = [&id](dstd::StringView tag, dstd::StringView col) {
        return dstd::fmt<"{}_{}_{}">(tag, col, id++);
    };

    for (const FrameCase& fc : frames) {
        const Members mem = frame_members(s, f, fc, mode);
        for (const auto& [col, vals] : numeric) {
            for (const bool root : {false, true}) {
                const dstd::String out = uniq(root ? "std" : "var", col);
                specs.push_back(stat_spec(
                    root ? WindowFunc::FrameStd : WindowFunc::FrameVar, col,
                    out, fc, mode));
                Vals want(n);
                for (std::size_t k = 0; k < n; ++k)
                    want[k] = variance_ref(frame_cells(mem, k, vals), root,
                                           fc.min_count);
                checks.push_back([out, want](const DataFrame& d) {
                    check_close(d, out, want, 1e-9);
                });
            }
            for (const double q : LEVELS) {
                const dstd::String out = uniq("q", col);
                specs.push_back(stat_spec(WindowFunc::FrameQuantile, col, out,
                                          fc, mode, q));
                Vals want(n);
                for (std::size_t k = 0; k < n; ++k) {
                    dstd::Vector<double> x;
                    for (const Val& c : frame_cells(mem, k, vals))
                        if (c) x.push_back(*c);
                    if (!x.empty() &&
                        static_cast<std::int64_t>(x.size()) >= fc.min_count)
                        want[k] = quantile_reference::exact_rule(x, q);
                }
                // Linear interpolation may compile to fused multiply-adds
                // (GCC on ARM), so it differs from the reference by a few ulp
                // of its operands, which can exceed the result's own ulp.
                checks.push_back([out, want](const DataFrame& d) {
                    check_close(d, out, want,
                                16 * std::numeric_limits<double>::epsilon());
                });
            }
        }
        for (const dstd::String& col : value_names) {
            const Keys vk = keys_of(in.column(col));
            const TypeId vtype = in.column(col).type();
            {
                const dstd::String out = uniq("cd", col);
                specs.push_back(stat_spec(WindowFunc::FrameCountDistinct, col,
                                          out, fc, mode));
                Keys want(n);
                for (std::size_t k = 0; k < n; ++k) {
                    dstd::Set<dstd::String> seen;
                    for (const std::size_t g : mem[k])
                        if (vk[g]) seen.insert(*vk[g]);
                    want[k] = dstd::to_string(seen.size());
                }
                checks.push_back([out, want](const DataFrame& d) {
                    REQUIRE(column_of(d, out).type() == TypeId::Int64);
                    check_keys(d, out, want);
                });
            }
            {
                const dstd::String out = uniq("collect", col);
                specs.push_back(
                    stat_spec(WindowFunc::FrameCollect, col, out, fc, mode));
                Keys want(n);
                for (std::size_t k = 0; k < n; ++k) {
                    dstd::String joined;
                    bool first = true;
                    for (const std::size_t g : mem[k]) {
                        if (!vk[g]) continue;
                        joined += (first ? "" : "|") + *vk[g];
                        first = false;
                    }
                    want[k] = joined;
                }
                checks.push_back([out, want](const DataFrame& d) {
                    REQUIRE(column_of(d, out).type() == TypeId::List);
                    check_keys(d, out, want);
                });
            }
            for (const ByCase& by : bys) {
                for (const bool smallest : {false, true}) {
                    const dstd::String out =
                        uniq(smallest ? "argmin" : "argmax", col + by.name);
                    specs.push_back(
                        stat_spec(smallest ? WindowFunc::FrameArgMin
                                           : WindowFunc::FrameArgMax,
                                  col, out, fc, mode, 0.0, by.name));
                    Keys want(n);
                    for (std::size_t k = 0; k < n; ++k) {
                        dstd::Optional<std::size_t> best;
                        std::int64_t present = 0;
                        for (const std::size_t g : mem[k]) {
                            if (!by.ok[g]) continue;
                            ++present;
                            if (!best) {
                                best = g;
                                continue;
                            }
                            const int c = by.cmp(g, *best);
                            if (smallest ? c < 0 : c > 0) best = g;
                        }
                        if (best && present >= fc.min_count)
                            want[k] = vk[*best];
                    }
                    checks.push_back([out, want, vtype](const DataFrame& d) {
                        REQUIRE(column_of(d, out).type() == vtype);
                        check_keys(d, out, want);
                    });
                }
            }
        }
    }
    const DataFrame out = win_po(in, specs);
    REQUIRE(out.num_rows() == static_cast<std::int64_t>(n));
    for (const auto& check : checks) check(out);
}

}  // namespace

TEST_CASE("window - new rows frame functions match a naive reference") {
    for (std::uint64_t seed = 21; seed <= 24; ++seed) {
        CAPTURE(seed);
        run_stat_frames(seed, true, WindowFrameMode::Rows, ROWS_FRAMES);
    }
}

TEST_CASE("window - new range frame functions match a naive reference") {
    for (std::uint64_t seed = 31; seed <= 34; ++seed) {
        CAPTURE(seed);
        run_stat_frames(seed, false, WindowFrameMode::Range, RANGE_FRAMES);
    }
}

TEST_CASE("window - new range frame functions treat null orders as peers") {
    for (std::uint64_t seed = 41; seed <= 44; ++seed) {
        CAPTURE(seed);
        run_stat_frames(seed, true, WindowFrameMode::Range, RANGE_FRAMES);
    }
}

namespace {

DataFrame names_dur(dstd::Span<const dstd::String> names, const Col& dur) {
    DataFrame d;
    d.names = dstd::make_shared_strings({"p", "o", "name", "dur"});
    dstd::Vector<std::int64_t> p(names.size(), 1), o(names.size());
    std::iota(o.begin(), o.end(), std::int64_t{0});
    d.columns.push_back(plain(p));
    d.columns.push_back(plain(o));
    d.columns.push_back(Series::strings(names));
    d.columns.push_back(i64s(dur));
    return d;
}

}  // namespace

TEST_CASE("window - count_distinct over 3 rows of a, b, a, c") {
    const DataFrame in =
        names_dur(span_of<dstd::String>({"a", "b", "a", "c"}), {1, 2, 3, 4});
    const DataFrame out = win_po(
        in, {frame_spec(WindowFunc::FrameCountDistinct, "name", "cd", 2, 0)});
    CHECK(ints(out, "cd") == Col{1, 2, 2, 3});
}

TEST_CASE("window - arg_max over 2 rows takes the earliest row on a tie") {
    const DataFrame in = names_dur(
        span_of<dstd::String>({"n0", "n1", "n2", "n3"}), {5, 9, 9, 2});
    WindowColumn mx = frame_spec(WindowFunc::FrameArgMax, "name", "mx", 1, 0);
    mx.set_by("dur");
    WindowColumn mn = frame_spec(WindowFunc::FrameArgMin, "name", "mn", 1, 0);
    mn.set_by("dur");
    const DataFrame out = win_po(in, {mx, mn});
    CHECK(strs(out, "mx") == SCol{"n0", "n1", "n1", "n2"});
    CHECK(strs(out, "mn") == SCol{"n0", "n0", "n1", "n3"});
}

TEST_CASE("window - arg_max skips a null by and may return a null value") {
    DataFrame in = names_dur(span_of<dstd::String>({"x", "y", "z", "w"}),
                             {5, dstd::nullopt, 9, 9});
    WindowColumn mx =
        frame_spec(WindowFunc::FrameArgMax, "name", "mx", WINDOW_UNBOUNDED, 0);
    mx.set_by("dur");
    CHECK(strs(win_po(in, {mx}), "mx") == SCol{"x", "x", "z", "z"});

    DataFrame nullval = test_types::frame(
        {"p", "o", "v", "b"}, plain(span_of<std::int64_t>({1, 1})),
        plain(span_of<std::int64_t>({1, 2})), i64s(Col{dstd::nullopt, 7}),
        plain(span_of<std::int64_t>({9, 1})));
    WindowColumn pick =
        frame_spec(WindowFunc::FrameArgMax, "v", "r", WINDOW_UNBOUNDED, 0);
    pick.set_by("b");
    CHECK(ints(win_po(nullval, {pick}), "r") ==
          Col{dstd::nullopt, dstd::nullopt});
}

TEST_CASE("window - quantile over 3 rows is exact with interpolation") {
    const DataFrame in = names_dur(
        span_of<dstd::String>({"a", "b", "c", "d", "e"}), {4, 1, 3, 10, 2});
    const auto q = [&](double level, std::int64_t pre) {
        WindowColumn w =
            frame_spec(WindowFunc::FrameQuantile, "dur", "q", pre, 0);
        w.params.frame.q = level;
        return dbls(win_po(in, {w}), "q");
    };
    const Vals half = q(0.5, 2);
    const dstd::Vector<double> want = {4.0, 2.5, 3.0, 3.0, 3.0};
    for (std::size_t i = 0; i < want.size(); ++i) CHECK(*half[i] == want[i]);
    CHECK(*q(0.25, 2)[1] == 1.75);
    CHECK(*q(0.0, 2)[4] == 2.0);
    CHECK(*q(1.0, 2)[3] == 10.0);
}

TEST_CASE("window - collect lists present values in frame order") {
    DataFrame in = names_dur(span_of<dstd::String>({"x", "y", "z"}), {1, 2, 3});
    in.columns[2] = text_series(span_of<dstd::String>({"x", "", "z"}),
                                span_of<std::uint8_t>({1, 0, 1}));
    const DataFrame out = win_po(
        in,
        {frame_spec(WindowFunc::FrameCollect, "name", "c", WINDOW_UNBOUNDED, 0),
         frame_spec(WindowFunc::FrameCollect, "name", "e", 0, 0)});
    CHECK(keys_of(out.column("c")) == Keys{"x", "x", "x|z"});
    CHECK(keys_of(out.column("e")) == Keys{"x", "", "z"});
}

TEST_CASE("window - collect past 2^27 values in all fails naming the frame") {
    const std::int64_t n = 12000;
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), o(p.size());
    std::iota(o.begin(), o.end(), std::int64_t{0});
    DataFrame in =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), plain(o));
    const auto run = [&](std::int64_t rows) {
        DataFrame part;
        part.names = in.names;
        for (const Series& c : in.columns)
            part.columns.push_back(c.slice(0, rows));
        return dataframe::window(
            part, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
            span_of<dftracer::utils::dataframe::WindowColumn>(
                {frame_spec(WindowFunc::FrameCollect, "v", "c",
                            WINDOW_UNBOUNDED, WINDOW_UNBOUNDED)}));
    };
    dftu_utils_test::expect_error(
        run(n), dftracer::utils::common::ErrorCode::InvalidArgument,
        "window: FRAME_COLLECT frames hold more than 2^27 values in all");
    CHECK(dftu_utils_test::ok(run(100)).num_rows() == 100);
}

TEST_CASE("window - new frame functions refuse bad parameters") {
    const DataFrame in = names_dur(span_of<dstd::String>({"a", "b"}), {1, 2});
    const auto quantile = [&](double level) {
        WindowColumn w = frame_spec(WindowFunc::FrameQuantile, "dur", "q",
                                    WINDOW_UNBOUNDED, 0);
        w.params.frame.q = level;
        return dataframe::window(
            in, span_of<dstd::String>({"p"}), span_of<dstd::String>({"o"}),
            span_of<dftracer::utils::dataframe::WindowColumn>({w}));
    };
    dftu_utils_test::expect_error(
        quantile(-0.1), dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        quantile(1.5), dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        quantile(std::nan("")),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::ok(quantile(0.0));
    dftu_utils_test::ok(quantile(1.0));

    expect_win_po_error(
        in, {frame_spec(WindowFunc::FrameArgMax, "name", "r", 1, 0)},
        dftracer::utils::common::ErrorCode::InvalidArgument);
    WindowColumn unknown =
        frame_spec(WindowFunc::FrameArgMax, "name", "r", 1, 0);
    unknown.set_by("nope");
    expect_win_po_error(in, {unknown},
                        dftracer::utils::common::ErrorCode::NotFound);
    WindowColumn listed = frame_spec(WindowFunc::FrameArgMin, "dur", "r", 1, 0);
    listed.set_by("tags");
    DataFrame with_tags = names_dur(span_of<dstd::String>({"a", "b"}), {1, 2});
    with_tags.names.push_back(dstd::SharedString{"tags"});
    with_tags.columns.push_back(tag_lists());
    expect_win_po_error(with_tags, {listed},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(in,
                        {frame_spec(WindowFunc::FrameVar, "name", "r", 1, 0)},
                        dftracer::utils::common::ErrorCode::InvalidArgument);
    expect_win_po_error(
        in, {frame_spec(WindowFunc::FrameQuantile, "name", "r", 1, 0)},
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("window - frame variance near 1e9 matches a two-pass reference") {
    std::mt19937_64 rng(42);
    std::uniform_real_distribution<double> noise(0.0, 10.0);
    constexpr std::size_t PER = 400;
    dstd::Vector<std::int64_t> p, o;
    dstd::Vector<double> v;
    dstd::Vector<std::uint8_t> ok;
    for (std::size_t i = 0; i < 3 * PER; ++i) {
        p.push_back(static_cast<std::int64_t>(i / PER));
        o.push_back(static_cast<std::int64_t>((i % PER) / 2));
        v.push_back(1.0e9 + noise(rng));
        ok.push_back(i % 17 != 3);
    }
    DataFrame in =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), f64s(v, ok));
    const dstd::Vector<dstd::Pair<FrameCase, WindowFrameMode>> cases = {
        {{7, 3, 0}, WindowFrameMode::Rows},
        {{WINDOW_UNBOUNDED, 0, 0}, WindowFrameMode::Rows},
        {{0, WINDOW_UNBOUNDED, 0}, WindowFrameMode::Rows},
        {{WINDOW_UNBOUNDED, WINDOW_UNBOUNDED, 0}, WindowFrameMode::Rows},
        {{50, 0, 0}, WindowFrameMode::Rows},
        {{5, 5, 0}, WindowFrameMode::Range},
        {{WINDOW_UNBOUNDED, 0, 0}, WindowFrameMode::Range},
        {{20, 20, 0}, WindowFrameMode::Range}};
    max_rel_error = 0.0;
    const Vals all = to_vals(v, ok);
    for (const auto& [fc, mode] : cases) {
        dstd::Vector<WindowColumn> specs;
        specs.push_back(stat_spec(WindowFunc::FrameVar, "v", "var", fc, mode));
        specs.push_back(stat_spec(WindowFunc::FrameStd, "v", "std", fc, mode));
        const DataFrame out = win_po(in, specs);
        Vals want_var(p.size()), want_std(p.size());
        for (std::size_t i = 0; i < p.size(); ++i) {
            Vals cells;
            for (std::size_t j = (i / PER) * PER; j < (i / PER + 1) * PER;
                 ++j) {
                bool inside;
                if (mode == WindowFrameMode::Rows) {
                    const auto pi = static_cast<std::int64_t>(i % PER);
                    const auto pj = static_cast<std::int64_t>(j % PER);
                    inside = (fc.preceding == WINDOW_UNBOUNDED ||
                              pj >= pi - fc.preceding) &&
                             (fc.following == WINDOW_UNBOUNDED ||
                              pj <= pi + fc.following);
                } else {
                    inside = (fc.preceding == WINDOW_UNBOUNDED ||
                              o[j] >= o[i] - fc.preceding) &&
                             (fc.following == WINDOW_UNBOUNDED ||
                              o[j] <= o[i] + fc.following);
                }
                if (inside) cells.push_back(all[j]);
            }
            want_var[i] = variance_ref(cells, false, 0);
            want_std[i] = variance_ref(cells, true, 0);
        }
        check_close(out, "var", want_var, 1e-9);
        check_close(out, "std", want_std, 1e-9);
    }
    MESSAGE("max relative error near 1e9: " << max_rel_error);
    CHECK(max_rel_error <= 1e-9);
}

TEST_CASE("window - ABI new frame functions equal the C++ results") {
    const RandomFrame f = random_frame(77, 120, false);
    const Extra e = random_extra(77, 120);
    const DataFrame in = stat_frame(f, e);
    dstd::Vector<const char*> names;
    dstd::Vector<dftu_series*> cols;
    for (std::size_t i = 0; i < in.names.size(); ++i) {
        names.push_back(in.names[i].c_str());
        cols.push_back(in.columns[i].share().release());
    }
    dftu_dataframe* handle = dftu_dataframe_new(
        names.data(), cols.data(), static_cast<std::int32_t>(names.size()));
    REQUIRE(handle);
    const char* part[1] = {"p"};
    const char* order[1] = {"o"};

    struct Case {
        dftu_window_func func;
        const char* value;
        const char* by;
        double q;
    };
    const Case cases[] = {
        {DFTU_WINDOW_FRAME_VAR, "vf", nullptr, 0.0},
        {DFTU_WINDOW_FRAME_STD, "vi", nullptr, 0.0},
        {DFTU_WINDOW_FRAME_QUANTILE, "vf", nullptr, 0.25},
        {DFTU_WINDOW_FRAME_COUNT_DISTINCT, "vs", nullptr, 0.0},
        {DFTU_WINDOW_FRAME_ARG_MAX, "vs", "bi", 0.0},
        {DFTU_WINDOW_FRAME_ARG_MIN, "vi", "bs", 0.0},
        {DFTU_WINDOW_FRAME_COLLECT, "vs", nullptr, 0.0}};
    for (const dftu_window_frame_mode mode :
         {DFTU_WINDOW_FRAME_ROWS, DFTU_WINDOW_FRAME_RANGE}) {
        for (const Case& c : cases) {
            dftu_window_spec abi{};
            abi.func = c.func;
            abi.value = c.value;
            abi.out = "r";
            abi.param.frame = {1, 3, 2, mode, c.q, c.by};
            dftu_dataframe* got =
                dftu_dataframe_window(handle, part, 1, order, 1, &abi, 1);
            REQUIRE(got);
            const Series col(dftu_dataframe_column(got, "r"));
            REQUIRE(col.valid());
            const DataFrame want = win_po(in, {dataframe::window_column(abi)});
            CHECK(keys_of(col) == keys_of(want.column("r")));
            CHECK(col.type() == want.column("r").type());
            dftu_dataframe_free(got);

            abi.param.frame.q =
                c.func == DFTU_WINDOW_FRAME_QUANTILE ? 2.0 : 0.0;
            if (c.func == DFTU_WINDOW_FRAME_QUANTILE)
                CHECK(dftu_dataframe_window(handle, part, 1, order, 1, &abi,
                                            1) == nullptr);
            if (c.by) {
                abi.param.frame.by = nullptr;
                CHECK(dftu_dataframe_window(handle, part, 1, order, 1, &abi,
                                            1) == nullptr);
            }
        }
    }
    dftu_dataframe_free(handle);
}

TEST_CASE("window - frame variance and std are exactly 0 on constant frames") {
    for (const double base : {0.0, 3.25, 1.0e9}) {
        dstd::Vector<std::int64_t> p, o;
        dstd::Vector<double> v;
        dstd::Vector<std::uint8_t> ok;
        std::mt19937_64 rng(5);
        std::uniform_real_distribution<double> noise(0.0, 10.0);
        for (int i = 0; i < 90; ++i) {
            p.push_back(1);
            o.push_back(i);
            const bool run = i >= 30 && i < 60;
            v.push_back(run ? base + 0.5 : base + noise(rng));
            ok.push_back(!(run && i % 7 == 0));
        }
        DataFrame in =
            test_types::frame({"p", "o", "v"}, plain(p), plain(o), f64s(v, ok));
        const Vals all = to_vals(v, ok);
        for (const auto& [fc, mode] :
             dstd::Vector<dstd::Pair<FrameCase, WindowFrameMode>>{
                 {{3, 0, 0}, WindowFrameMode::Rows},
                 {{4, 2, 0}, WindowFrameMode::Rows},
                 {{WINDOW_UNBOUNDED, 0, 0}, WindowFrameMode::Rows},
                 {{3, 3, 0}, WindowFrameMode::Range}}) {
            const DataFrame out = win_po(
                in, {stat_spec(WindowFunc::FrameVar, "v", "var", fc, mode),
                     stat_spec(WindowFunc::FrameStd, "v", "std", fc, mode)});
            Vals want_var(90), want_std(90);
            bool saw_constant = false;
            for (int i = 0; i < 90; ++i) {
                Vals cells;
                for (int j = 0; j < 90; ++j) {
                    const bool inside = (fc.preceding == WINDOW_UNBOUNDED ||
                                         j >= i - fc.preceding) &&
                                        (fc.following == WINDOW_UNBOUNDED ||
                                         j <= i + fc.following);
                    if (inside)
                        cells.push_back(all[static_cast<std::size_t>(j)]);
                }
                want_var[static_cast<std::size_t>(i)] =
                    variance_ref(cells, false, 0);
                want_std[static_cast<std::size_t>(i)] =
                    variance_ref(cells, true, 0);
                saw_constant = saw_constant ||
                               want_var[static_cast<std::size_t>(i)] == 0.0;
            }
            if (fc.preceding != WINDOW_UNBOUNDED) CHECK(saw_constant);
            check_close(out, "var", want_var, 1e-9);
            check_close(out, "std", want_std, 1e-9);
        }
    }
}

TEST_CASE("window - frame variance of values drifting past 1e9 stays close") {
    std::mt19937_64 rng(9);
    std::uniform_real_distribution<double> noise(0.0, 1.0);
    dstd::Vector<std::int64_t> p, o;
    dstd::Vector<double> v;
    dstd::Vector<std::uint8_t> ok;
    for (int i = 0; i < 2000; ++i) {
        p.push_back(1);
        o.push_back(i);
        v.push_back(1.0e9 + 1000.0 * i + noise(rng));
        ok.push_back(true);
    }
    DataFrame in =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), f64s(v, ok));
    const FrameCase fc{10, 0, 0};
    const DataFrame out =
        win_po(in, {stat_spec(WindowFunc::FrameVar, "v", "var", fc,
                              WindowFrameMode::Rows)});
    const Vals all = to_vals(v, ok);
    Vals want(2000);
    for (int i = 0; i < 2000; ++i) {
        Vals cells(all.begin() + std::max(0, i - 10), all.begin() + i + 1);
        want[static_cast<std::size_t>(i)] = variance_ref(cells, false, 0);
    }
    max_rel_error = 0.0;
    const Vals got = nums(out, "var");
    for (std::size_t i = 0; i < got.size(); ++i)
        if (got[i])
            max_rel_error = std::max(max_rel_error,
                                     std::fabs(*got[i] - *want[i]) / *want[i]);
    MESSAGE("drift max relative error: " << max_rel_error);
    CHECK(max_rel_error <= 1e-9);
}

TEST_CASE("lag and lead read the row `offset` back or ahead in the partition") {
    const dstd::Vector<std::int64_t> k = {1, 1, 1, 1, 2, 2, 2};
    const dstd::Vector<std::int64_t> ord = {0, 1, 2, 3, 0, 1, 2};
    const dstd::Vector<std::int64_t> v = {10, 11, 12, 13, 20, 21, 22};
    DataFrame frame = test_types::frame(
        {"k", "ord", "v"}, Series::flat_i64(k.data(), 7),
        Series::flat_i64(ord.data(), 7), Series::flat_i64(v.data(), 7));
    const dstd::Vector<std::int64_t> offsets = {0, 1, 3, 4, 100, -2};
    dstd::Vector<WindowColumn> specs;
    for (std::int64_t n : offsets) {
        specs.push_back(
            offset_spec(WindowFunc::Lag, "v", dstd::fmt<"lag{}">(n), n));
        specs.push_back(
            offset_spec(WindowFunc::Lead, "v", dstd::fmt<"lead{}">(n), n));
    }
    const DataFrame out = dftu_utils_test::ok(
        dataframe::window(frame, span_of<dstd::String>({"k"}),
                          span_of<dstd::String>({"ord"}), specs));
    const auto start_of = [&](std::size_t r) { return r < 4 ? 0 : 4; };
    const auto size_of = [&](std::size_t r) { return r < 4 ? 4 : 3; };
    for (std::int64_t n : offsets) {
        for (const char* dir : {"lag", "lead"}) {
            const Series col =
                out.column(dstd::fmt<"{}{}">(dir, n)).materialize();
            for (std::size_t r = 0; r < 7; ++r) {
                const std::int64_t local =
                    static_cast<std::int64_t>(r) - start_of(r);
                const std::int64_t at =
                    dstd::String(dir) == "lag" ? local - n : local + n;
                INFO(dir << " " << n << " row " << r);
                if (at < 0 || at >= size_of(r)) {
                    CHECK(col.is_null(static_cast<std::int64_t>(r)));
                } else {
                    REQUIRE_FALSE(col.is_null(static_cast<std::int64_t>(r)));
                    CHECK(col.data<std::int64_t>()[r] ==
                          v[static_cast<std::size_t>(start_of(r) + at)]);
                }
            }
        }
    }
}

// ---- partitions larger than their share of the budget ----

namespace {

using dftracer::utils::dataframe::lazy_internal::window_spills;
constexpr std::int64_t ALL = DFTU_WINDOW_UNBOUNDED;

// A spec has null for a column that its function does not read.
const char* name_or_null(dstd::CStringView name) {
    return name.empty() ? nullptr : name.c_str();
}

dftu_window_spec lazy_spec(dftu_window_func func, dstd::CStringView value,
                           std::int64_t offset = 0) {
    dftu_window_spec s{};
    s.func = func;
    s.value = name_or_null(value);
    s.out = "out";
    s.param.offset = offset;
    return s;
}

dftu_window_spec lazy_frame(dftu_window_func func, dstd::CStringView value,
                            std::int64_t preceding, std::int64_t following,
                            bool range = false, std::int64_t min_count = 0,
                            double q = 0.5, dstd::CStringView by = {}) {
    dftu_window_spec s{};
    s.func = func;
    s.value = name_or_null(value);
    s.out = "out";
    s.param.frame = {
        min_count, preceding,
        following, range ? DFTU_WINDOW_FRAME_RANGE : DFTU_WINDOW_FRAME_ROWS,
        q,         name_or_null(by)};
    return s;
}

// `order` is a column, two with a comma between, or empty for none.
struct OrderBy {
    explicit OrderBy(dstd::CStringView order) : text(order.c_str()) {
        if (text.empty()) return;
        const std::size_t comma = text.find(',');
        if (comma != dstd::String::npos) text[comma] = '\0';
        names.push_back(text.c_str());
        if (comma != dstd::String::npos)
            names.push_back(text.c_str() + comma + 1);
    }
    dstd::String text;
    dstd::Vector<const char*> names;
};

LazyFrame lazy_window(const DataFrame& df, dstd::CStringView order,
                      dstd::Span<const dftu_window_spec> specs) {
    const char* part[] = {"p"};
    const OrderBy keys(order);
    const dstd::Span<const char* const> by = keys.names;
    OpArgs args;
    args.strlist(1, part).strlist(2, by).winlist(3, specs);
    dstd::Vector<dstd::String> names = dstd::to_strings(df.names);
    for (const dftu_window_spec& s : specs) names.emplace_back(s.out);
    return df.lazy().frame_op("dftu.frame.window", args, {}, names);
}

DataFrame eager_window(const DataFrame& df, dstd::CStringView order,
                       dstd::Span<const dftu_window_spec> specs) {
    const char* part[] = {"p"};
    return dftu_utils_test::ok(
        window_checked(df, part, OrderBy(order).names, specs));
}

// Whether row `i` of `a` and `b` hold the same bits. The sign of a NaN that a
// sum makes depends on the order the compiler gives its operands.
bool same_cell(const Series& a, const Series& b, std::int64_t i) {
    if (a.is_null(i) || b.is_null(i)) return a.is_null(i) == b.is_null(i);
    if (a.type() == TypeId::Float64 && std::isnan(a.data<double>()[i]))
        return std::isnan(b.data<double>()[i]);
    switch (a.type()) {
        case TypeId::Bool:
        case TypeId::Int32:
        case TypeId::Float32:
            return a.string_at(i) == b.string_at(i);
        case TypeId::String:
        case TypeId::List:
            return a.string_at(i) == b.string_at(i);
        default:
            return a.data<std::uint64_t>()[i] == b.data<std::uint64_t>()[i];
    }
}

// Two partitions of `big` rows between short ones, in mixed order: a key with
// ties, a float key with NaN and nulls, and value columns of each kind.
DataFrame large_partitions(std::int64_t big) {
    // Under 3,000 rows a partition can come in one batch and need no disk.
    const std::int64_t sizes[] = {3, big, 40,
                                  std::max<std::int64_t>(big / 2, 3000), 1};
    dstd::Vector<std::int64_t> parts;
    for (std::int64_t p = 0; p < 5; ++p)
        parts.insert(parts.end(), static_cast<std::size_t>(sizes[p]), p);
    std::mt19937_64 rng(7);
    std::shuffle(parts.begin(), parts.end(), rng);
    const std::size_t n = parts.size();
    dstd::Vector<std::int64_t> o(n), v(n), t(n), id(n);
    dstd::Vector<double> g(n), f(n);
    dstd::Vector<float> h(n);
    dstd::Vector<std::int32_t> u(n);
    dstd::Vector<std::uint64_t> w(n);
    dstd::Vector<dstd::String> s(n);
    dstd::Vector<std::uint8_t> b(n), some(n, 1), few(n, 1), keys(n, 1);
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t r = rng();
        id[i] = static_cast<std::int64_t>(i);
        o[i] = static_cast<std::int64_t>(r % (n / 4));
        g[i] = static_cast<double>(r % 997) * 0.5;
        if (r % 41 == 0) g[i] = std::nan("");
        if (r % 43 == 0) keys[i] = 0;
        v[i] = static_cast<std::int64_t>((r >> 8) % 501) - 250;
        t[i] = static_cast<std::int64_t>((r >> 16) % 100000);
        f[i] = static_cast<double>((r >> 12) % 4001) * 0.37 - 700.0;
        if (r % 61 == 1) f[i] = 1e16;
        if (r % 67 == 2) f[i] = std::nan("");
        if (r % 71 == 3) f[i] = -std::numeric_limits<double>::infinity();
        h[i] = static_cast<float>((r >> 20) % 811) * 0.3f - 90.0f;
        u[i] = static_cast<std::int32_t>((r >> 24) % 13);
        w[i] = (r >> 30) % 100000;
        s[i] = dstd::fmt<"text-{}">((r >> 5) % 300);
        b[i] = (r >> 7) & 1;
        some[i] = r % 7 != 0;
        few[i] = r % 5 == 0;
    }
    const auto rows = static_cast<std::int64_t>(n);
    const dstd::Vector<std::uint8_t> some_bits = bits_of(some);
    const dstd::Vector<std::uint8_t> few_bits = bits_of(few);
    const dstd::Vector<std::uint8_t> b_bits = bits_of(b);
    dstd::Vector<dstd::StringView> texts(s.begin(), s.end());
    return test_types::frame(
        {"p", "o", "g", "v", "f", "h", "u", "w", "s", "b", "t", "id"},
        plain(parts), plain(o), f64s(g, keys), i64s(v, some), f64s(f, some),
        Series::flat(TypeId::Float32, h.data(), rows, some_bits.data()),
        Series::flat(TypeId::Int32, u.data(), rows),
        Series::flat(TypeId::Uint64, w.data(), rows, few_bits.data()),
        Series::strings(texts, some_bits.data()),
        Series::flat(TypeId::Bool, b_bits.data(), rows, some_bits.data()),
        Series::flat(TypeId::Timestamp, t.data(), rows, some_bits.data()),
        plain(id));
}

const DataFrame& large_input() {
    static const DataFrame df =
        large_partitions(instrumentation::active() ? 3000 : 9000);
    return df;
}

// `specs` over `df` under `budget` equals the kernel over the whole input, bit
// for bit, and `spills` partitions went to disk.
void check_lazy(const DataFrame& df, dstd::CStringView order,
                dstd::Span<const dftu_window_spec> specs, std::uint64_t budget,
                std::uint64_t spills) {
    const DataFrame want = eager_window(df, order, specs);
    const std::uint64_t before = window_spills();
    const DataFrame got = test_types::run(
        lazy_window(df, order, specs).memory_budget(budget).collect(512));
    CHECK(window_spills() - before == spills);
    REQUIRE(got.num_rows() == want.num_rows());
    REQUIRE(got.columns.size() == want.columns.size());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        CAPTURE(want.names[c]);
        CHECK(got.names[c] == want.names[c]);
        const Series a = got.columns[c].materialize();
        const Series b = want.columns[c].materialize();
        REQUIRE(a.type() == b.type());
        std::int64_t wrong = 0, first = -1;
        for (std::int64_t i = 0; i < b.length(); ++i) {
            if (same_cell(a, b, i)) continue;
            if (wrong++ == 0) first = i;
        }
        CAPTURE(first);
        CHECK(wrong == 0);
    }
}

// The same over large_input() under a budget far below its two large
// partitions.
void check_from_disk(dstd::CStringView order,
                     dstd::Span<const dftu_window_spec> specs) {
    check_lazy(large_input(), order, specs, 4096, 2);
}

}  // namespace

TEST_CASE("window - a split suffix column stays with its input rows") {
    constexpr std::int64_t ROWS = 1024;
    dstd::Vector<std::int64_t> p(ROWS, 1), o(ROWS);
    std::iota(o.begin(), o.end(), std::int64_t{0});
    dstd::Vector<dstd::String> text(ROWS, "a");
    // The last batch fills the spool. The first needs over 18 MiB to
    // write its repeated maximum in one piece.
    text[383] = dstd::String(16384, 'z');
    text[550] = dstd::String(4096, 'b');
    const auto df = test_types::frame({"p", "o", "v"}, plain(p), plain(o),
                                      Series::strings(text));
    const auto spec = lazy_frame(DFTU_WINDOW_FRAME_MAX, "v", 0, ALL);
    const auto plan = lazy_window(df, "o", {&spec, 1}).memory_budget(256 << 10);
    const auto want = test_types::run(plan.collect(512));
    const auto before = window_spills();
#if DFTRACER_UTILS_TEST_PROBES
    const auto splits = spill::g_spool_split_count.load();
#endif
    const CapGuard cap(cap_with(18 << 20));
    const auto got = test_types::run(plan.collect(512));
    REQUIRE(window_spills() == before);
#if DFTRACER_UTILS_TEST_PROBES
    CHECK(spill::g_spool_split_count.load() == splits + 1);
#endif
    REQUIRE(want.num_rows() == ROWS);
    REQUIRE(got.num_rows() == ROWS);
    REQUIRE(want.columns.back().string_at(0) == text[383]);
    const auto order = got.columns[1].materialize();
    for (std::int64_t r = 0; r < ROWS; ++r) {
        REQUIRE(order.data<std::int64_t>()[r] == r);
        REQUIRE(got.columns[2].string_at(r) == text[r]);
        REQUIRE(got.columns.back().string_at(r) ==
                want.columns.back().string_at(r));
    }
}

TEST_CASE("window - split extreme blocks return in rising row order") {
    constexpr std::int64_t ROWS = 6000;
    dstd::Vector<std::int64_t> p(ROWS, 1), o(ROWS);
    std::iota(o.begin(), o.end(), std::int64_t{0});
    const auto df =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), plain(o));
    const auto spec = lazy_frame(DFTU_WINDOW_FRAME_MIN, "v", 0, ALL, true);
#if DFTRACER_UTILS_TEST_PROBES
    const auto splits = spill::g_spool_split_count.load();
    const auto limit = spill::g_spool_row_limit.exchange(128);
    const auto restore =
        dstd::defer([limit] { spill::g_spool_row_limit = limit; });
#endif
    check_lazy(df, "o", {&spec, 1}, 4096, 1);
#if DFTRACER_UTILS_TEST_PROBES
    CHECK(spill::g_spool_split_count.load() > splits);
#endif
}

TEST_CASE("window - every frame of a large partition is right from disk") {
    struct Bounds {
        std::int64_t preceding, following;
    };
    const Bounds all_bounds[] = {{ALL, ALL}, {ALL, 0},  {ALL, 90},
                                 {0, ALL},   {70, ALL}, {2000, 1500}};
    const auto each = [&](auto make) {
        for (const bool range : {false, true})
            for (const Bounds& b : all_bounds) {
                CAPTURE(range);
                CAPTURE(b.preceding);
                CAPTURE(b.following);
                const dftu_window_spec one =
                    make(b.preceding, b.following, range);
                check_from_disk(range ? "g" : "o", {&one, 1});
            }
    };
    SUBCASE("quantile") {
        each([](std::int64_t a, std::int64_t b, bool range) {
            return lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", a, b, range, 0,
                              0.3);
        });
    }
    SUBCASE("quantile of floats") {
        each([](std::int64_t a, std::int64_t b, bool range) {
            return lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "f", a, b, range, 4,
                              0.77);
        });
    }
    SUBCASE("count_distinct") {
        each([](std::int64_t a, std::int64_t b, bool range) {
            return lazy_frame(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "s", a, b,
                              range);
        });
    }
    SUBCASE("arg_min") {
        each([](std::int64_t a, std::int64_t b, bool range) {
            return lazy_frame(DFTU_WINDOW_FRAME_ARG_MIN, "s", a, b, range, 2,
                              0.5, "v");
        });
    }
    SUBCASE("arg_max") {
        each([](std::int64_t a, std::int64_t b, bool range) {
            return lazy_frame(DFTU_WINDOW_FRAME_ARG_MAX, "id", a, b, range, 0,
                              0.5, "f");
        });
    }
}

TEST_CASE("window - functions that stream go to disk with one that does not") {
    // The quantile of the whole partition makes the window hold partitions.
    const auto check = [](dstd::CStringView order,
                          dstd::Vector<dftu_window_spec> specs) {
        specs.push_back(lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "w", ALL, ALL));
        dstd::Vector<dstd::String> names;
        for (std::size_t i = 0; i < specs.size(); ++i)
            names.push_back(dstd::fmt<"x{}">(i));
        for (std::size_t i = 0; i < specs.size(); ++i)
            specs[i].out = names[i].c_str();
        check_from_disk(order, specs);
    };
    SUBCASE("frames") {
        for (const bool range : {false, true}) {
            CAPTURE(range);
            for (const auto& [a, b] :
                 {dstd::Pair<std::int64_t, std::int64_t>{ALL, ALL},
                  {ALL, 3},
                  {5, ALL},
                  {40, 60}}) {
                CAPTURE(a);
                CAPTURE(b);
                dstd::Vector<dftu_window_spec> specs;
                for (const char* c : {"v", "f", "h", "u", "w", "b", "t"}) {
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_SUM, c, a, b, range, 2));
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_MEAN, c, a, b, range));
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_VAR, c, a, b, range));
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_STD, c, a, b, range, 5));
                }
                for (const char* c : {"v", "f", "s", "b", "t"}) {
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_COUNT, c, a, b, range));
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_MIN, c, a, b, range));
                    specs.push_back(
                        lazy_frame(DFTU_WINDOW_FRAME_MAX, c, a, b, range, 3));
                }
                check(range ? "g" : "o", std::move(specs));
            }
        }
    }
    SUBCASE("ranks, neighbours and running functions") {
        dstd::Vector<dftu_window_spec> specs;
        for (const dftu_window_func f :
             {DFTU_WINDOW_ROW_NUMBER, DFTU_WINDOW_RANK, DFTU_WINDOW_DENSE_RANK,
              DFTU_WINDOW_RUNNING_COUNT, DFTU_WINDOW_PERCENT_RANK,
              DFTU_WINDOW_CUME_DIST})
            specs.push_back(lazy_spec(f, ""));
        for (const std::int64_t k : {0, 7, 5000})
            specs.push_back(lazy_spec(DFTU_WINDOW_NTILE, "", k));
        for (const char* c : {"v", "s", "f"}) {
            for (const std::int64_t k : {0, 3, 1300, 1 << 20, -2})
                for (const dftu_window_func f :
                     {DFTU_WINDOW_LAG, DFTU_WINDOW_LEAD, DFTU_WINDOW_NTH_VALUE})
                    specs.push_back(lazy_spec(f, c, k));
            for (const dftu_window_func f :
                 {DFTU_WINDOW_FIRST_VALUE, DFTU_WINDOW_LAST_VALUE,
                  DFTU_WINDOW_RUNNING_MIN, DFTU_WINDOW_RUNNING_MAX,
                  DFTU_WINDOW_FILL_FORWARD})
                specs.push_back(lazy_spec(f, c));
        }
        for (const char* c : {"v", "f", "h", "u", "b"}) {
            specs.push_back(lazy_spec(DFTU_WINDOW_RUNNING_SUM, c));
            specs.push_back(lazy_spec(DFTU_WINDOW_RUNNING_PROD, c));
            specs.push_back(lazy_spec(DFTU_WINDOW_DELTA, c));
        }
        for (const char* end : {static_cast<const char*>(nullptr), "o"}) {
            dftu_window_spec s = lazy_spec(DFTU_WINDOW_SESSIONIZE, "");
            s.param.session.time = "t";
            s.param.session.end = end;
            s.param.session.gap = 20000.0;
            s.param.session.span = 90000.0;
            specs.push_back(s);
        }
        dftu_window_spec rate = lazy_spec(DFTU_WINDOW_RATE, "v");
        rate.param.rate = {"t", 1};
        specs.push_back(rate);
        check("o", specs);
        check("g", specs);
    }
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("window - text of each layout goes to disk as its plain rows do") {
    // The partition and the value are text, some past the 12 bytes of a view.
    DataFrame plain = large_partitions(3000);
    test_types::Cells parts;
    for (const std::int64_t p : test_types::ints(plain.columns[0]))
        parts.push_back(p % 2 ? dstd::fmt<"p{}">(p)
                              : dstd::fmt<"a partition past 12 bytes {}">(p));
    plain.columns[0] = test_types::make_string(parts);
    test_types::Cells values = test_types::texts(plain.column("s"));
    // The columns of a partition share 512 KiB in memory before they go to
    // disk.
    const dstd::String more(1024, 'm');
    for (std::size_t i = 0; i < values.size(); i += 3)
        if (values[i]) *values[i] += more;
    plain.columns[8] = test_types::make_string(values);
    // The quantile makes the window hold its partitions.
    dstd::Vector<dftu_window_spec> specs{
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "s", ALL, 90),
        lazy_frame(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "s", 70, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_ARG_MIN, "s", ALL, ALL, false, 0, 0.5,
                   "v"),
        lazy_frame(DFTU_WINDOW_FRAME_ARG_MAX, "s", 2000, 1500, false, 0, 0.5,
                   "v"),
        lazy_frame(DFTU_WINDOW_FRAME_COUNT, "s", ALL, 3),
        lazy_spec(DFTU_WINDOW_LAG, "s", 1300),
        lazy_spec(DFTU_WINDOW_LEAD, "s", 3),
        lazy_spec(DFTU_WINDOW_NTH_VALUE, "s", 1300),
        lazy_spec(DFTU_WINDOW_FIRST_VALUE, "s"),
        lazy_spec(DFTU_WINDOW_LAST_VALUE, "s"),
        lazy_spec(DFTU_WINDOW_FILL_FORWARD, "s")};
    dstd::Vector<dstd::String> names;
    for (std::size_t i = 0; i < specs.size(); ++i)
        names.push_back(dstd::fmt<"x{}">(i));
    for (std::size_t i = 0; i < specs.size(); ++i)
        specs[i].out = names[i].c_str();
    const DataFrame want = eager_window(plain, "o", specs);
    const auto check = [&](const DataFrame& got) {
        test_types::check_cell_texts(got, want);
    };
    const dstd::StringView columns[] = {"p", "s"};
    for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS) {
        INFO("layout ", dstd::String(layout.name));
        const DataFrame in =
            test_types::make_frame_with_texts(plain, columns, layout.make);
        check(eager_window(in, "o", specs));
        const LazyFrame plan = lazy_window(in, "o", specs).memory_budget(4096);
        const std::uint64_t spill_count = window_spills();
        const std::uint64_t disk_text_count =
            dataframe::lazy_internal::g_window_disk_text_count.load();
        check(test_types::run(plan.collect(512)));
        const CapGuard cap(cap_with(std::size_t{512} << 20));
        check(test_types::run(plan.collect(512)));
        CHECK(window_spills() - spill_count == 4);
        CHECK(dataframe::lazy_internal::g_window_disk_text_count.load() -
                  disk_text_count ==
              4);
    }
}
#endif

TEST_CASE("window - a tie group larger than its share goes to disk") {
    // Every row has the same order value, so no chunk can end inside it.
    DataFrame df;
    const DataFrame& in = large_input();
    df.names = in.names;
    for (const Series& c : in.columns) df.columns.push_back(c.share());
    const dstd::Vector<std::int64_t> same(
        static_cast<std::size_t>(in.num_rows()), 5);
    df.columns[1] = plain(same);
    dftu_window_spec specs[] = {
        lazy_spec(DFTU_WINDOW_CUME_DIST, ""),
        lazy_frame(DFTU_WINDOW_FRAME_SUM, "f", 1, 0, true)};
    specs[1].out = "sum";
    for (const dftu_window_spec& s : specs) {
        CAPTURE(s.out);
        const std::uint64_t before = window_spills();
        const DataFrame got = test_types::run(
            lazy_window(df, "o", {&s, 1}).memory_budget(4096).collect(512));
        CHECK(window_spills() - before == 2);
        const DataFrame want = eager_window(df, "o", {&s, 1});
        const Series a = got.column(s.out).materialize();
        const Series b = want.column(s.out).materialize();
        REQUIRE(a.length() == b.length());
        std::int64_t wrong = 0;
        for (std::int64_t i = 0; i < b.length(); ++i)
            wrong += same_cell(a, b, i) ? 0 : 1;
        CHECK(wrong == 0);
    }
}

TEST_CASE("window - a whole RANGE frame keeps rows with no order value apart") {
    const DataFrame df = test_types::frame(
        {"p", "o", "v"}, plain(span_of<std::int64_t>({1, 1, 1, 1})),
        i64s({1, 2, dstd::nullopt, dstd::nullopt}), i64s({1, 2, 4, 8}));
    const dftu_window_spec one =
        lazy_frame(DFTU_WINDOW_FRAME_SUM, "v", ALL, ALL, true);
    const Col want{3, 3, 12, 12};
    CHECK(ints(eager_window(df, "o", {&one, 1}), "out") == want);
    CHECK(ints(test_types::run(lazy_window(df, "o", {&one, 1})
                                   .memory_budget(1 << 20)
                                   .collect(2)),
               "out") == want);
}

TEST_CASE("window - a quantile of equal zeros has the sign of the first row") {
    // -0.0 and 0.0 are one value, so any of them could answer.
    const std::int64_t n = 6000;
    std::mt19937_64 rng(5);
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), o(p.size());
    dstd::Vector<double> v(p.size());
    std::iota(o.begin(), o.end(), std::int64_t{0});
    for (double& x : v) x = rng() % 2 ? 0.0 : -0.0;
    for (const double first : {0.0, -0.0}) {
        v[0] = first;
        const DataFrame df = test_types::frame(
            {"p", "o", "v"}, plain(p), plain(o), Series::flat_f64(v.data(), n));
        const dftu_window_spec one =
            lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL);
        const std::uint64_t before = window_spills();
        const DataFrame got = test_types::run(
            lazy_window(df, "o", {&one, 1}).memory_budget(4096).collect(64));
        CHECK(window_spills() - before == 1);
        const DataFrame want = eager_window(df, "o", {&one, 1});
        for (const DataFrame* d : {&got, &want}) {
            const Series out = d->column("out").materialize();
            CHECK(std::signbit(out.data<double>()[0]) == std::signbit(first));
        }
    }
}

TEST_CASE("window - errors of a large partition are those of the kernel") {
    const std::int64_t n = 6000;
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), o(p.size()),
        v(p.size(), std::numeric_limits<std::int64_t>::max() / 8);
    std::iota(o.begin(), o.end(), std::int64_t{0});
    const DataFrame df =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), plain(v));
    const auto same_error = [&](dstd::Vector<dftu_window_spec> specs) {
        specs.push_back(lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "o", ALL, ALL));
        specs.back().out = "q";
        const char* part[] = {"p"};
        const char* order[] = {"o"};
        const auto want = window_checked(df, part, order, specs);
        const std::uint64_t before = window_spills();
        const auto got =
            default_runtime()
                .submit(
                    lazy_window(df, "o", specs).memory_budget(4096).collect(64))
                .get();
        CHECK(window_spills() - before == 1);
        REQUIRE_FALSE(want.has_value());
        REQUIRE_FALSE(got.has_value());
        CHECK(dstd::String(got.error().c_str()) ==
              dstd::String(want.error().c_str()));
    };
    same_error({lazy_frame(DFTU_WINDOW_FRAME_SUM, "v", ALL, 0)});
    same_error({lazy_spec(DFTU_WINDOW_RUNNING_SUM, "v")});
    same_error(
        {lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, 0, false, 0, 1.5)});
    same_error({lazy_frame(DFTU_WINDOW_FRAME_SUM, "v", -7, 0)});
}

namespace {

// Reads `take` morsels of the plan, all when negative, and drops them.
coro::CoroTask<dstd::Result<std::int64_t>> read_rows(LazyFrame plan,
                                                     std::int64_t take) {
    auto stream = plan.stream(4096);
    std::int64_t rows = 0;
    for (std::int64_t k = 0; take < 0 || k < take; ++k) {
        auto part = co_await stream.next();
        if (!part) break;
        if (!part->has_value()) co_return part->error();
        rows += (**part).num_rows();
    }
    co_return rows;
}

DataFrame one_partition(std::int64_t n) {
    std::mt19937_64 rng(3);
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), o(p.size()),
        v(p.size());
    dstd::Vector<dstd::String> pad(p.size());
    for (std::size_t i = 0; i < p.size(); ++i) {
        o[i] = static_cast<std::int64_t>(i);
        v[i] = static_cast<std::int64_t>(rng() % 100000);
        pad[i] = dstd::fmt<"{}{}">(dstd::String(60, 'x'), rng());
    }
    return test_types::frame({"p", "o", "v", "pad"}, plain(p), plain(o),
                             plain(v), Series::strings(pad));
}

}  // namespace

TEST_CASE("window - one large partition stays within the budget") {
    const bool slow = instrumentation::active();
    const std::int64_t n = slow ? 20'000 : 400'000;
    const std::uint64_t budget = slow ? 256 << 10 : 4 << 20;
    const DataFrame df = one_partition(n);
    const std::uint64_t held = 100 * static_cast<std::uint64_t>(n);
    REQUIRE(held > 7 * budget);
    dstd::Vector<dftu_window_spec> cases = {
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, 0),
        lazy_frame(DFTU_WINDOW_FRAME_MIN, "v", 5, ALL, true),
        lazy_frame(DFTU_WINDOW_FRAME_MAX, "pad", ALL, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "pad", 0, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_ARG_MAX, "pad", ALL, 0, false, 0, 0.5,
                   "v"),
        lazy_frame(DFTU_WINDOW_FRAME_VAR, "v", 5, ALL, true),
        lazy_spec(DFTU_WINDOW_LEAD, "pad", n / 2)};
    for (const dftu_window_spec& s : cases) {
        CAPTURE(static_cast<int>(s.func));
        const std::uint64_t before = window_spills();
        std::int64_t rows = 0;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            rows = dftu_utils_test::ok(
                default_runtime()
                    .submit(read_rows(
                        lazy_window(df, "o", {&s, 1}).memory_budget(budget),
                        -1))
                    .get());
        });
        CHECK(rows == n);
        CHECK(window_spills() - before == 1);
        MESSAGE("func " << static_cast<int>(s.func) << " peak " << (peak >> 10)
                        << " KiB of a budget of " << (budget >> 10) << " KiB");
        if (!slow) CHECK(peak < 2 * budget);
    }
}

TEST_CASE("window - a stream dropped inside a large partition frees it") {
    const DataFrame df = one_partition(20'000);
    const dftu_window_spec one =
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, 0);
    const auto read = [&] {
        const std::uint64_t before = window_spills();
        CHECK(
            dftu_utils_test::ok(
                default_runtime()
                    .submit(read_rows(
                        lazy_window(df, "o", {&one, 1}).memory_budget(64 << 10),
                        2))
                    .get()) > 0);
        CHECK(window_spills() - before == 1);
        default_runtime().wait_all();
        return dftu_utils_test::live();
    };
    read();
    const std::size_t first = read();
    std::size_t last = first;
    for (int i = 0; i < 3; ++i) last = read();
    CHECK(last <= first + (std::size_t{256} << 10));
}

TEST_CASE("window - a hard cap holds a large partition and refuses a cell") {
    // The large partition takes more than the 40 MiB that the cap leaves.
    const std::int64_t n = instrumentation::active() ? 20'000 : 600'000;
    const DataFrame large = one_partition(n);
    const DataFrame small = one_partition(4'000);
    dstd::Vector<dstd::String> wide(4'000, dstd::String(8, 'y'));
    wide[3'000] = dstd::String(std::size_t{24} << 20, 'z');
    DataFrame df;
    df.names = small.names;
    for (const Series& c : small.columns) df.columns.push_back(c.share());
    df.columns[3] = Series::strings(wide);
    dstd::Vector<dstd::String>().swap(wide);
    const auto collect = [&](const DataFrame& in) {
        const dftu_window_spec one =
            lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL);
        return default_runtime()
            .submit(read_rows(
                lazy_window(in, "o", {&one, 1}).memory_budget(64 << 10), -1))
            .get();
    };
    default_runtime().wait_all();
    memory::detail::trim(memory::detail::Mode::All);
    memory::Config capped;
    capped.hard_cap = memory::detail::backed_total() + (std::size_t{40} << 20);
    memory::configure(capped);
    const auto fits = collect(small);
    const auto from_disk = collect(large);
    const auto wide_cell = collect(df);
    memory::configure(memory::Config{});
    CHECK(dftu_utils_test::ok(fits) == 4'000);
    CHECK(dftu_utils_test::ok(from_disk) == n);
    // The run ends with the error, not the process.
    REQUIRE_FALSE(wide_cell.has_value());
    CHECK(wide_cell.error().condition() == dstd::Condition::OutOfMemory);
    CHECK(dstd::StringView(wide_cell.error().c_str()).find("bytes") !=
          dstd::StringView::npos);
    CHECK(dftu_utils_test::ok(collect(df)) == 4'000);
}

TEST_CASE("window - a wide value that all rows share is written once") {
    // 2,000 rows take the 256 KiB value, which is 500 MiB of result.
    DataFrame df = one_partition(2'000);
    dstd::Vector<dstd::String> wide(2'000, dstd::String(64, 'y'));
    wide[1'000] = dstd::String(std::size_t{256} << 10, 'z');
    df.columns[3] = Series::strings(wide);
    dstd::Vector<dftu_window_spec> specs = {
        lazy_frame(DFTU_WINDOW_FRAME_MAX, "pad", ALL, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL)};
    specs[1].out = "q";
    const std::uint64_t before = window_spills();
    std::int64_t rows = 0;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        rows = dftu_utils_test::ok(
            default_runtime()
                .submit(read_rows(
                    lazy_window(df, "o", specs).memory_budget(64 << 10), -1))
                .get());
    });
    CHECK(rows == 2'000);
    CHECK(window_spills() - before == 1);
    if (!instrumentation::active()) CHECK(peak < (std::size_t{8} << 20));
}

TEST_CASE("window - a wide first row does not stop a rank of its partition") {
    // The first row is wider than the share of a chunk of the 256 KiB budget.
    const std::int64_t n = 6'000;
    DataFrame df = one_partition(n);
    dstd::Vector<dstd::String> wide(static_cast<std::size_t>(n), "x");
    wide[0] = dstd::String(std::size_t{200} << 10, 'a');
    df.columns[3] = Series::strings(wide);
    dstd::Vector<dftu_window_spec> specs = {
        lazy_spec(DFTU_WINDOW_RANK, ""), lazy_spec(DFTU_WINDOW_DENSE_RANK, ""),
        lazy_spec(DFTU_WINDOW_DELTA, "v"),
        lazy_spec(DFTU_WINDOW_LEAD, "pad", n + 1),
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL)};
    const char* const names[] = {"rank", "dense", "delta", "lead", "median"};
    for (std::size_t i = 0; i < specs.size(); ++i) specs[i].out = names[i];
    check_lazy(df, "o", specs, 256 << 10, 1);
    // The rank reads the wide column itself.
    check_lazy(df, "pad", specs, 256 << 10, 1);
}

TEST_CASE("window - a running function over a key keeps its value at a cut") {
    // Later rows have smaller values of `b` and of `i`, so the value so far
    // sorts behind them.
    // Fewer rows can come in one batch, which never goes to disk.
    const std::int64_t n = 6'000;
    const dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 3);
    dstd::Vector<std::int64_t> a, b;
    dstd::Vector<std::int32_t> i32;
    dstd::Vector<std::uint8_t> ok;
    for (std::int64_t r = 0; r < n; ++r) {
        a.push_back(r / 50);
        b.push_back(r == 0 ? 100 : 1 + r % 3);
        i32.push_back(static_cast<std::int32_t>(b.back()));
        ok.push_back(r % 7 != 1);
    }
    const dstd::Vector<std::uint8_t> bits = bits_of(ok);
    const DataFrame df = test_types::frame(
        {"p", "a", "b", "i"}, plain(p), plain(a), i64s(b, ok),
        Series::flat(TypeId::Int32, i32.data(), n, bits.data()));
    dftu_window_spec median =
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "a", ALL, ALL);
    median.out = "median";
    struct Read {
        const char* value;
        const char* order;
    };
    for (const dftu_window_func f :
         {DFTU_WINDOW_RUNNING_MIN, DFTU_WINDOW_RUNNING_MAX,
          DFTU_WINDOW_RUNNING_SUM, DFTU_WINDOW_RUNNING_PROD,
          DFTU_WINDOW_FILL_FORWARD})
        for (const Read& r :
             {Read{"b", "a,b"}, Read{"b", "b"}, Read{"b", "a,i"},
              Read{"i", "a,i"}, Read{"i", "i"}, Read{"p", "a,b"}}) {
            INFO(static_cast<int>(f) << " of " << dstd::StringView(r.value)
                                     << " by " << dstd::StringView(r.order));
            const dftu_window_spec specs[] = {lazy_spec(f, r.value), median};
            check_lazy(df, r.order, specs, 4096, 1);
            // A product of int32 has no way across a cut. Any other function
            // alone cuts the partition, so none of it goes to disk.
            const bool cuts = f != DFTU_WINDOW_RUNNING_PROD ||
                              dstd::StringView(r.value) != "i";
            check_lazy(df, r.order, {specs, 1}, 4096, cuts ? 0 : 1);
        }
}

TEST_CASE("window - a collect of a few rows lets its partition go to disk") {
    dftu_window_spec specs[] = {
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL),
        lazy_frame(DFTU_WINDOW_FRAME_COLLECT, "s", 0, 0),
        lazy_frame(DFTU_WINDOW_FRAME_COLLECT, "v", 2, 1)};
    specs[1].out = "one";
    specs[2].out = "few";
    check_from_disk("o", specs);
    // One cell of this one is the partition.
    specs[2] = lazy_frame(DFTU_WINDOW_FRAME_COLLECT, "v", ALL, ALL);
    specs[2].out = "all";
    check_lazy(one_partition(4'000), "o", {specs + 2, 1}, 4096, 0);
}

namespace {

// `count` functions, each copied from one of `kinds` in turn with a name of its
// own, and a median that no chunk can cut.
struct ManyResults {
    ManyResults(dstd::Span<const dftu_window_spec> kinds, std::size_t count) {
        for (std::size_t i = 0; i < count; ++i)
            names.push_back(dstd::fmt<"x{}">(i));
        for (std::size_t i = 0; i < count; ++i) {
            specs.push_back(kinds[i % kinds.size()]);
            specs.back().out = names[i].c_str();
        }
        specs.push_back(lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL));
        specs.back().out = "median";
    }
    dstd::Vector<dstd::String> names;
    dstd::Vector<dftu_window_spec> specs;
};

}  // namespace

TEST_CASE("window - small results of a large partition open no file") {
    const std::int64_t n = 4'000;
    const DataFrame df = one_partition(n);
    dstd::Vector<dstd::String> names;
    for (int i = 0; i < 300; ++i) names.push_back(dstd::fmt<"x{}">(i));
    dstd::Vector<dftu_window_spec> specs(
        names.size(), lazy_spec(DFTU_WINDOW_FIRST_VALUE, "v"));
    for (std::size_t i = 0; i < names.size(); ++i)
        specs[i].out = names[i].c_str();
    specs.push_back(lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL));
    const std::uint64_t before = window_spills();
    dstd::Result<DataFrame> got = [&] {
        const dftu_utils_test::FewFiles few;
        return default_runtime()
            .submit(lazy_window(df, "o", specs).memory_budget(4096).collect())
            .get();
    }();
    CHECK(window_spills() - before == 1);
    const DataFrame out = dftu_utils_test::ok(std::move(got));
    const Series last = out.column("x299").materialize();
    const std::int64_t want = df.columns[2].data<std::int64_t>()[0];
    CHECK(last.data<std::int64_t>()[0] == want);
    CHECK(last.data<std::int64_t>()[n - 1] == want);
}

TEST_CASE("window - the smallest offset of nth_value gives nulls from disk") {
    const dftu_window_spec specs[] = {
        lazy_spec(DFTU_WINDOW_NTH_VALUE, "v",
                  std::numeric_limits<std::int64_t>::min()),
        [] {
            dftu_window_spec s =
                lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL);
            s.out = "median";
            return s;
        }()};
    check_from_disk("o", specs);
}

TEST_CASE("window - a quantile gives the bits of the first zero or NaN") {
    const double odd_nan = std::bit_cast<double>(0x7ff8000000000123ULL);
    const double nan = std::nan("");
    const double v[] = {3.0, -0.0, odd_nan, 0.0, nan, -1.0, 0.0, nan};
    dstd::Vector<std::int64_t> p(8, 1), o(8);
    std::iota(o.begin(), o.end(), std::int64_t{0});
    const DataFrame df = test_types::frame({"p", "o", "v"}, plain(p), plain(o),
                                           Series::flat_f64(v, 8));
    dftu_window_spec specs[] = {
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", 0, 0),
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL, false, 0, 1.0)};
    specs[1].out = "top";
    const DataFrame out = eager_window(df, "o", specs);
    const Series own = out.column("out").materialize();
    const Series top = out.column("top").materialize();
    const double want[] = {3.0,     -0.0, odd_nan, -0.0,
                           odd_nan, -1.0, -0.0,    odd_nan};
    for (std::int64_t i = 0; i < 8; ++i) {
        CAPTURE(i);
        CHECK(own.data<std::uint64_t>()[i] ==
              std::bit_cast<std::uint64_t>(want[i]));
        CHECK(top.data<std::uint64_t>()[i] ==
              std::bit_cast<std::uint64_t>(odd_nan));
    }
}

TEST_CASE("window - a partition goes to disk after one that came in chunks") {
    // The chunks of partition 0 give the kernel a copy of `o`. Partition 1 is
    // one tie group, so none of it leaves before it goes to disk.
    dstd::Vector<std::int64_t> p, o;
    for (std::int64_t i = 0; i < 6'000; ++i) {
        p.push_back(0);
        o.push_back(i);
    }
    p.resize(p.size() + 9'000, 1);
    o.resize(p.size(), 1);
    const DataFrame df = test_types::frame({"p", "o"}, plain(p), plain(o));
    dftu_window_spec specs[] = {lazy_spec(DFTU_WINDOW_RUNNING_SUM, "o"),
                                lazy_spec(DFTU_WINDOW_CUME_DIST, "")};
    specs[1].out = "dist";
    check_lazy(df, "o", specs, 256 << 10, 1);
}

TEST_CASE("window - the copies of two key columns do not share a name") {
    const std::int64_t n = 6'000;
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), x, y;
    for (std::int64_t i = 0; i < n; ++i) {
        x.push_back(i / 2);
        y.push_back(i == 0 ? 100 : i % 2);
    }
    const DataFrame df =
        test_types::frame({"p", "x", "x so far"}, plain(p), plain(x), plain(y));
    dftu_window_spec specs[] = {lazy_spec(DFTU_WINDOW_RUNNING_SUM, "x"),
                                lazy_spec(DFTU_WINDOW_RUNNING_MAX, "x so far")};
    specs[1].out = "max";
    check_lazy(df, "x,x so far", specs, 4096, 0);
}

TEST_CASE("window - a result can have the name of an input column") {
    const DataFrame df = one_partition(6'000);
    for (const dftu_window_func f :
         {DFTU_WINDOW_ROW_NUMBER, DFTU_WINDOW_RUNNING_SUM,
          DFTU_WINDOW_FIRST_VALUE, DFTU_WINDOW_NTILE}) {
        CAPTURE(static_cast<int>(f));
        dftu_window_spec spec = lazy_spec(f, "v", 7);
        spec.out = "v";
        check_lazy(df, "o", {&spec, 1}, 64 << 10, 0);
    }
}

TEST_CASE("window - two results can have one name") {
    const DataFrame df = one_partition(6'000);
    dftu_window_spec pair[] = {lazy_spec(DFTU_WINDOW_ROW_NUMBER, ""),
                               lazy_spec(DFTU_WINDOW_RUNNING_COUNT, "")};
    for (dftu_window_spec& s : pair) s.out = "n";
    check_lazy(df, "o", pair, 64 << 10, 0);
    const dftu_window_spec three[] = {
        pair[0], pair[1],
        lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL)};
    check_lazy(df, "o", three, 64 << 10, 1);
}

TEST_CASE("window - ranks with no order key come from disk") {
    const DataFrame df = one_partition(6'000);
    dstd::Vector<dftu_window_spec> specs = {
        lazy_spec(DFTU_WINDOW_ROW_NUMBER, ""), lazy_spec(DFTU_WINDOW_RANK, ""),
        lazy_spec(DFTU_WINDOW_DENSE_RANK, ""),
        lazy_spec(DFTU_WINDOW_RUNNING_COUNT, "")};
    const char* const names[] = {"number", "rank", "dense", "count"};
    for (std::size_t i = 0; i < specs.size(); ++i) specs[i].out = names[i];
    specs.push_back(lazy_frame(DFTU_WINDOW_FRAME_QUANTILE, "v", ALL, ALL));
    specs.back().out = "last";
    for (std::size_t i = 0; i < 4; ++i) {
        const dftu_window_spec pair[] = {specs[i], specs.back()};
        check_lazy(df, "", pair, 64 << 10, 1);
    }
    check_lazy(df, "", specs, 64 << 10, 1);
    // No function of these reads a column.
    specs.back() = lazy_spec(DFTU_WINDOW_CUME_DIST, "");
    specs.back().out = "last";
    check_lazy(df, "", specs, 64 << 10, 1);
}

TEST_CASE("window - hundreds of results on disk open a few files") {
    // The results are too large to stay in memory.
    const std::int64_t n = instrumentation::active() ? 6'000 : 12'000;
    dstd::Vector<std::int64_t> p(static_cast<std::size_t>(n), 1), o(p.size());
    std::iota(o.begin(), o.end(), std::int64_t{0});
    const DataFrame df =
        test_types::frame({"p", "o", "v"}, plain(p), plain(o), plain(o));
    const auto check = [&](const DataFrame& in, const ManyResults& many) {
        const dftu_utils_test::FewFiles few;
        check_lazy(in, "o", many.specs, 64 << 10, 1);
    };
    const dftu_window_spec tiles = lazy_spec(DFTU_WINDOW_NTILE, "", 100);
    check(df, ManyResults({&tiles, 1}, 300));
    const dftu_window_spec ranks[] = {lazy_spec(DFTU_WINDOW_ROW_NUMBER, ""),
                                      lazy_spec(DFTU_WINDOW_RANK, ""),
                                      lazy_spec(DFTU_WINDOW_LAG, "v", 5),
                                      lazy_spec(DFTU_WINDOW_NTILE, "", 9)};
    check(df, ManyResults(ranks, 300));

    // Each function reads a column of its own.
    DataFrame wide;
    dstd::Vector<dstd::String> values;
    for (int i = 0; i < 300; ++i) values.push_back(dstd::fmt<"v{}">(i));
    for (std::size_t c = 0; c < df.columns.size(); ++c) {
        wide.names.push_back(df.names[c]);
        wide.columns.push_back(df.columns[c].slice(0, 3'000).materialize());
    }
    dstd::Vector<dftu_window_spec> own;
    for (const dstd::String& name : values) {
        wide.names.push_back(dstd::SharedString{name});
        wide.columns.push_back(wide.columns[1].share());
        // The last of these reads its column backwards.
        const dftu_window_spec reads[] = {
            lazy_spec(DFTU_WINDOW_RUNNING_SUM, name),
            lazy_spec(DFTU_WINDOW_LAST_VALUE, name),
            lazy_frame(DFTU_WINDOW_FRAME_MAX, name, 5, ALL)};
        own.push_back(reads[own.size() % 3]);
    }
    check(wide, ManyResults(own, own.size()));
}

TEST_CASE("window - hundreds of results share one allowance of memory") {
    // Each result of the small input alone could stay in memory. Those of the
    // large one are 28 MiB together.
    const DataFrame small = one_partition(1'800);
    const DataFrame large =
        one_partition(instrumentation::active() ? 3'600 : 12'000);
    const dftu_window_spec kinds[] = {lazy_spec(DFTU_WINDOW_NTILE, "", 100),
                                      lazy_spec(DFTU_WINDOW_ROW_NUMBER, ""),
                                      lazy_spec(DFTU_WINDOW_RUNNING_SUM, "v")};
    for (const dftu_window_spec& kind : kinds) {
        CAPTURE(static_cast<int>(kind.func));
        const auto peak_with = [&](const DataFrame& df, std::size_t results) {
            const ManyResults many({&kind, 1}, results);
            const std::uint64_t before = window_spills();
            std::int64_t rows = 0;
            const std::size_t peak = dftu_utils_test::peak_of([&] {
                rows = dftu_utils_test::ok(
                    default_runtime()
                        .submit(read_rows(lazy_window(df, "o", many.specs)
                                              .memory_budget(64 << 10),
                                          -1))
                        .get());
            });
            CHECK(rows == df.num_rows());
            CHECK(window_spills() - before == 1);
            return peak;
        };
        for (const DataFrame* df : {&small, &large}) {
            const std::size_t few = peak_with(*df, 1);
            const std::size_t many = peak_with(*df, 300);
            MESSAGE("func " << static_cast<int>(kind.func) << " of "
                            << df->num_rows() << " rows: peak " << (few >> 10)
                            << " KiB with 1 result, " << (many >> 10)
                            << " KiB with 300");
            if (!instrumentation::active())
                CHECK(many < few + (std::size_t{4} << 20));
        }
    }
}

TEST_CASE("window - a short collect counts the row it is at") {
    const DataFrame df = one_partition(4'000);
    dftu_window_spec spec =
        lazy_frame(DFTU_WINDOW_FRAME_COLLECT, "v", 512, 511);
    const auto spills = [&] {
        const std::uint64_t before = window_spills();
        test_types::run(
            lazy_window(df, "o", {&spec, 1}).memory_budget(4096).collect(512));
        return window_spills() - before;
    };
    CHECK(spills() == 1);
    spec.param.frame.following = 512;
    CHECK(spills() == 0);
}
