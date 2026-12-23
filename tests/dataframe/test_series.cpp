// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dataframe/series_bit.h>
#include <dataframe/split_merge.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/elementwise.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/kernels.h>
#include <dftracer/utils/dataframe/kernels/prims.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/hash/fnv1a.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <span_list.h>
#include <task_result.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftracer::utils::dataframe::test_types::histogram_bins;
using dftracer::utils::dataframe::test_types::merged_partials;

namespace {

// The category and duration columns of the five-row aggregate cases.
Series io_cats() {
    return Series::strings(dftu_utils_test::span_of<dstd::StringView>(
        {"io", "cpu", "io", "cpu", "io"}));
}

Series io_durs() {
    const std::int64_t durs[] = {10, 5, 20, 15, 30};
    return Series::flat_i64(durs, 5);
}

void check_io_group_row(const DataFrame& df, dstd::StringView what) {
    CAPTURE(what);
    CHECK(df.columns[1].data<std::int64_t>()[0] == 3);   // io count
    CHECK(df.columns[2].data<std::int64_t>()[0] == 60);  // io sum 10+20+30
    CHECK(df.columns[3].data<double>()[0] == doctest::Approx(20.0));
}

}  // namespace

TEST_SUITE("vec") {
    TEST_CASE("flat int64 add") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        dstd::Vector<std::int64_t> b{10, 20, 30, 40};
        Series ca = Series::flat_i64(a.data(), 4);
        Series cb = Series::flat_i64(b.data(), 4);

        Series sum = add(ca, cb);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Int64);
        CHECK(sum.encoding() == Encoding::Flat);
        REQUIRE(sum.length() == 4);
        const std::int64_t* p = sum.data<std::int64_t>();
        CHECK(p[0] == 11);
        CHECK(p[1] == 22);
        CHECK(p[2] == 33);
        CHECK(p[3] == 44);
    }

    TEST_CASE("flat float64 add") {
        dstd::Vector<double> a{1.5, 2.5};
        dstd::Vector<double> b{0.5, 0.5};
        Series sum =
            add(Series::flat_f64(a.data(), 2), Series::flat_f64(b.data(), 2));
        REQUIRE(sum.valid());
        const double* p = sum.data<double>();
        CHECK(p[0] == doctest::Approx(2.0));
        CHECK(p[1] == doctest::Approx(3.0));
    }

    TEST_CASE("int64 sub and mul") {
        dstd::Vector<std::int64_t> a{10, 20, 30};
        dstd::Vector<std::int64_t> b{1, 2, 3};
        Series d =
            sub(Series::flat_i64(a.data(), 3), Series::flat_i64(b.data(), 3));
        REQUIRE(d.valid());
        const std::int64_t* pd = d.data<std::int64_t>();
        CHECK(pd[0] == 9);
        CHECK(pd[2] == 27);

        Series m =
            mul(Series::flat_i64(a.data(), 3), Series::flat_i64(b.data(), 3));
        REQUIRE(m.valid());
        const std::int64_t* pm = m.data<std::int64_t>();
        CHECK(pm[1] == 40);
        CHECK(pm[2] == 90);
    }

    TEST_CASE("mixed-type arithmetic promotes instead of returning null") {
        dstd::Vector<std::uint64_t> ua{1, 2, 3};
        dstd::Vector<double> fb{0.5, 1.5, 2.5};
        Series su = Series::flat(TypeId::Uint64, ua.data(), 3);
        Series sf = Series::flat_f64(fb.data(), 3);

        Series sum = add(su, sf);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Float64);
        const double* p = sum.data<double>();
        CHECK(p[0] == doctest::Approx(1.5));
        CHECK(p[1] == doctest::Approx(3.5));
        CHECK(p[2] == doctest::Approx(5.5));

        dstd::Vector<std::int64_t> ia{2, 4, 6};
        Series si = Series::flat_i64(ia.data(), 3);
        Series prod = mul_scalar(si, 1.0);
        REQUIRE(prod.valid());
        CHECK(prod.type() == TypeId::Float64);
        const double* pp = prod.data<double>();
        CHECK(pp[0] == doctest::Approx(2.0));
        CHECK(pp[2] == doctest::Approx(6.0));

        Series uprod = mul_scalar(su, 1.0);
        REQUIRE(uprod.valid());
        CHECK(uprod.type() == TypeId::Float64);
        CHECK(uprod.data<double>()[2] == doctest::Approx(3.0));
    }

    TEST_CASE("float64 div (SIMD) and int64 div zero guard") {
        dstd::Vector<double> a{1.0, 3.0, 9.0};
        dstd::Vector<double> b{2.0, 2.0, 3.0};
        Series q =
            div(Series::flat_f64(a.data(), 3), Series::flat_f64(b.data(), 3));
        REQUIRE(q.valid());
        const double* pq = q.data<double>();
        CHECK(pq[0] == doctest::Approx(0.5));
        CHECK(pq[2] == doctest::Approx(3.0));

        dstd::Vector<std::int64_t> ia{10, 20, 30};
        dstd::Vector<std::int64_t> ib{2, 0, 3};  // divide by zero -> 0
        Series iq =
            div(Series::flat_i64(ia.data(), 3), Series::flat_i64(ib.data(), 3));
        REQUIRE(iq.valid());
        const std::int64_t* piq = iq.data<std::int64_t>();
        CHECK(piq[0] == 5);
        CHECK(piq[1] == 0);
        CHECK(piq[2] == 10);
    }

    TEST_CASE("arithmetic operators (series and scalar, reflected)") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        dstd::Vector<std::int64_t> b{10, 20, 30, 40};
        Series ca = Series::flat_i64(a.data(), 4);
        Series cb = Series::flat_i64(b.data(), 4);

        Series ss = ca + cb;  // series + series
        REQUIRE(ss.valid());
        CHECK(ss.data<std::int64_t>()[3] == 44);

        Series plus = ca + 10;  // series + scalar
        REQUIRE(plus.valid());
        CHECK(plus.data<std::int64_t>()[0] == 11);
        CHECK(plus.data<std::int64_t>()[3] == 14);

        Series times = ca * 3;
        REQUIRE(times.valid());
        CHECK(times.data<std::int64_t>()[2] == 9);

        Series rmul = 3 * ca;  // reflected, commutative
        REQUIRE(rmul.valid());
        CHECK(rmul.data<std::int64_t>()[2] == 9);

        Series rsub = 10 - ca;  // reflected subtract: 10 - a
        REQUIRE(rsub.valid());
        CHECK(rsub.data<std::int64_t>()[0] == 9);
        CHECK(rsub.data<std::int64_t>()[3] == 6);

        dstd::Vector<double> f{2.0, 4.0, 8.0};
        Series cf = Series::flat_f64(f.data(), 3);
        Series half = cf / 2.0;  // float scalar divide
        REQUIRE(half.valid());
        CHECK(half.data<double>()[2] == doctest::Approx(4.0));
    }

    TEST_CASE("unary primitives (ilog2, popcount, mix64)") {
        dstd::Vector<std::int64_t> x{1000, 2000, 4, 0};
        Series il = prim(Series::flat_i64(x.data(), 4), Prim::Ilog2);
        REQUIRE(il.valid());
        CHECK(il.type() == TypeId::Int64);
        const std::int64_t* pl = il.data<std::int64_t>();
        CHECK(pl[0] == 9);  // floor log2(1000)
        CHECK(pl[2] == 2);  // log2(4)
        CHECK(pl[3] == 0);  // ilog2(0) == 0

        Series pc = prim(Series::flat_i64(x.data(), 4), Prim::Popcount);
        const std::int64_t* pp = pc.data<std::int64_t>();
        CHECK(pp[2] == 1);  // popcount(4)

        // mix64 is deterministic and disperses distinct inputs.
        Series mx = prim(Series::flat_i64(x.data(), 4), Prim::Mix64);
        const std::int64_t* pm = mx.data<std::int64_t>();
        CHECK(pm[0] != pm[1]);
        CHECK(pm[0] != 1000);
    }

    TEST_CASE(
        "floordiv, mod, pow follow Python; ffill, bfill; cum scans keep "
        "nulls; String parses to a number") {
        // a = [7, -7, null, 5], b = [2, 2, 2, 0]
        const std::int64_t av[4] = {7, -7, 0, 5};
        const std::uint8_t valid[1] = {0x0b};
        const std::int64_t bv[4] = {2, 2, 2, 0};
        Series a = Series::flat_i64(av, 4, valid);
        Series b = Series::flat_i64(bv, 4);
        Series q = a.floordiv(b);
        REQUIRE(q.valid());
        CHECK(q.type() == TypeId::Int64);
        CHECK(q.data<std::int64_t>()[0] == 3);
        CHECK(q.data<std::int64_t>()[1] == -4);  // floor toward -inf
        CHECK(q.is_null(2));                     // null in
        CHECK(q.is_null(3));                     // zero divisor
        Series r = a.mod(
            Series{dftu_series_mul_scalar(b.handle(), dataframe::i64(-1))});
        CHECK(r.data<std::int64_t>()[0] == -1);  // the divisor's sign
        CHECK(r.data<std::int64_t>()[1] == -1);
        Series p =
            Series{dftu_series_pow_scalar(a.handle(), dataframe::i64(2), 0)};
        CHECK(p.data<std::int64_t>()[0] == 49);
        CHECK(p.is_null(2));
        Series rp =
            Series{dftu_series_pow_scalar(a.handle(), dataframe::i64(2), 1)};
        CHECK(rp.data<std::int64_t>()[0] == 128);
        CHECK(rp.is_null(1));  // 2 ** -7 is not an integer
        // An integer power that leaves the int64 range wraps, as numpy does.
        const std::int64_t base_v[4] = {2, 3, -3, 4294967296};
        const std::int64_t exp_v[4] = {64, 40, 41, 2};
        Series wrapped =
            Series::flat_i64(base_v, 4).pow(Series::flat_i64(exp_v, 4));
        REQUIRE(wrapped.valid());
        CHECK(wrapped.data<std::int64_t>()[0] == 0);
        CHECK(wrapped.data<std::int64_t>()[1] == -6289078614652622815);
        CHECK(wrapped.data<std::int64_t>()[2] == 420491770248316829);
        CHECK(wrapped.data<std::int64_t>()[3] == 0);
        const double fv[3] = {7.5, -7.5, 2.0};
        Series f = Series::flat_f64(fv, 3);
        Series fq = Series{
            dftu_series_floordiv_scalar(f.handle(), dataframe::i64(2), 0)};
        CHECK(fq.type() == TypeId::Float64);
        CHECK(fq.data<double>()[1] == doctest::Approx(-4.0));
        Series fm =
            Series{dftu_series_mod_scalar(f.handle(), dataframe::i64(2), 0)};
        CHECK(fm.data<double>()[1] == doctest::Approx(0.5));
        // Python's float floor division: 1.0 // 0.1 is 9.0, not floor(10.0).
        const double tenth[2] = {1.0, 0.5};
        Series tq = Series{dftu_series_floordiv_scalar(
            Series::flat_f64(tenth, 2).handle(), dataframe::f64(0.1), 0)};
        CHECK(tq.data<double>()[0] == 9.0);
        CHECK(tq.data<double>()[1] == 4.0);
        CHECK(dftu_series_floordiv(a.handle(), f.handle()) ==
              nullptr);  // length

        // The nullable forms give 0 by an integer zero divisor, as pandas'
        // nullable integer arrays do; a float result keeps inf and null.
        Series nq =
            Series{dftu_series_floordiv_or_zero(a.handle(), b.handle())};
        REQUIRE(nq.valid());
        CHECK(nq.type() == TypeId::Int64);
        CHECK(nq.data<std::int64_t>()[1] == -4);
        CHECK(nq.is_null(2));
        CHECK_FALSE(nq.is_null(3));
        CHECK(nq.data<std::int64_t>()[3] == 0);
        Series nm = Series{dftu_series_mod_or_zero(
            a.handle(),
            Series{dftu_series_mul_scalar(b.handle(), dataframe::i64(-1))}
                .handle())};
        CHECK(nm.data<std::int64_t>()[1] == -1);
        CHECK(nm.null_count() == 1);
        CHECK(nm.data<std::int64_t>()[3] == 0);
        const std::int32_t narrow_v[4] = {7, -7, 9, 5};
        const std::uint32_t unsigned_v[4] = {2, 3, 0, 0};
        Series narrow = Series::flat(TypeId::Int32, narrow_v, 4);
        Series wide_u = Series::flat(TypeId::Uint32, unsigned_v, 4);
        Series mixed = Series{
            dftu_series_floordiv_or_zero(narrow.handle(), wide_u.handle())};
        CHECK(mixed.type() == TypeId::Int64);
        CHECK(mixed.null_count() == 0);
        CHECK(mixed.data<std::int64_t>()[1] == -3);
        CHECK(mixed.data<std::int64_t>()[2] == 0);
        const std::uint64_t big_v[2] = {5, 9};
        const std::int64_t zero_v[2] = {0, -2};
        Series as_float = Series{dftu_series_floordiv_or_zero(
            Series::flat(TypeId::Uint64, big_v, 2).handle(),
            Series::flat_i64(zero_v, 2).handle())};
        CHECK(as_float.type() == TypeId::Float64);
        CHECK(std::isinf(as_float.data<double>()[0]));
        CHECK(as_float.data<double>()[1] == -5.0);
        Series as_float_mod = Series{dftu_series_mod_or_zero(
            Series::flat(TypeId::Uint64, big_v, 2).handle(),
            Series::flat_i64(zero_v, 2).handle())};
        CHECK(as_float_mod.is_null(0));
        Series zq = Series{dftu_series_floordiv_or_zero_scalar(
            a.handle(), dataframe::i64(0), 0)};
        CHECK(zq.type() == TypeId::Int64);
        CHECK(zq.null_count() == 1);  // only the null in
        CHECK(zq.data<std::int64_t>()[0] == 0);
        Series zr = Series{dftu_series_mod_or_zero_scalar(
            Series::flat(TypeId::Int32, unsigned_v, 4).handle(),
            dataframe::i64(5), 1)};
        CHECK(zr.type() == TypeId::Int32);
        CHECK(zr.null_count() == 0);
        CHECK(zr.data<std::int32_t>()[0] == 1);
        CHECK(zr.data<std::int32_t>()[2] == 0);
        CHECK(Series::strings(dftu_utils_test::span_of<dstd::StringView>({"x"}))
                  .floordiv(Series::strings(
                      dftu_utils_test::span_of<dstd::StringView>({"y"})))
                  .valid() == false);

        Series ff = a.ffill();
        CHECK(ff.null_count() == 0);
        CHECK(ff.data<std::int64_t>()[2] == -7);
        Series bf = a.bfill();
        CHECK(bf.data<std::int64_t>()[2] == 5);
        const std::uint8_t lead[1] = {0x0c};  // [null, null, 0, 5]
        Series l = Series::flat_i64(av, 4, lead);
        CHECK(l.ffill().null_count() == 2);
        CHECK(l.bfill().null_count() == 0);
        CHECK(l.bfill().data<std::int64_t>()[0] == 0);
        Series sf = Series::strings(
                        dftu_utils_test::span_of<dstd::StringView>({"a", "b"}))
                        .ffill();
        CHECK(sf.string_at(1) == "b");

        Series cs = a.cumsum();
        CHECK(cs.is_null(2));
        CHECK(cs.data<std::int64_t>()[3] == 5);
        CHECK(a.cummax().is_null(2));
        CHECK(a.cummin().is_null(2));
        CHECK(a.cum_prod().is_null(2));

        Series parsed =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"12", " 3 ", "x", "4.5"}))
                .cast(TypeId::Int64);
        REQUIRE(parsed.valid());
        CHECK(parsed.data<std::int64_t>()[0] == 12);
        CHECK(parsed.data<std::int64_t>()[1] == 3);
        CHECK(parsed.is_null(2));
        CHECK(parsed.is_null(3));
        Series parsed_f =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"12", "4.5", "x"}))
                .cast(TypeId::Float64);
        CHECK(parsed_f.data<double>()[1] == doctest::Approx(4.5));
        CHECK(parsed_f.is_null(2));
        CHECK(Series::strings(dftu_utils_test::span_of<dstd::StringView>({"7"}))
                  .cast(TypeId::Int32)
                  .data<std::int32_t>()[0] == 7);
    }

    TEST_CASE(
        "the .str batch: case forms, classes, count, rfind, prefix, "
        "suffix, repeat, center, cat, findall, partition, list_join") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"hello world", "Foo Bar", "ab1", "", "a-b-a"}));
        CHECK(s.str_case(DFTU_STR_CAPITALIZE).string_at(1) == "Foo bar");
        CHECK(s.str_case(DFTU_STR_TITLE_CASE).string_at(0) == "Hello World");
        CHECK(s.str_case(DFTU_STR_SWAPCASE).string_at(1) == "fOO bAR");
        CHECK_FALSE(s.str_case(9).valid());
        Series alpha = s.str_is(DFTU_STR_ALPHA);
        const std::uint8_t* ab = alpha.data<std::uint8_t>();
        CHECK(((ab[0] >> 0) & 1) == 0);  // a space is not a letter
        CHECK(((ab[0] >> 2) & 1) == 0);  // ab1 holds a digit
        CHECK(((ab[0] >> 3) & 1) == 0);  // empty is false
        Series lower = s.str_is(DFTU_STR_LOWER);
        CHECK(((lower.data<std::uint8_t>()[0] >> 0) & 1) == 1);
        CHECK(((lower.data<std::uint8_t>()[0] >> 1) & 1) == 0);
        Series title = s.str_is(DFTU_STR_TITLE);
        CHECK(((title.data<std::uint8_t>()[0] >> 1) & 1) == 1);
        CHECK_FALSE(s.str_is(42).valid());
        CHECK(s.str_count("a").data<std::int64_t>()[4] == 2);
        CHECK(s.str_count("").data<std::int64_t>()[2] == 4);
        CHECK(s.str_rfind("a").data<std::int64_t>()[4] == 4);
        CHECK(s.str_rfind("z").data<std::int64_t>()[0] == -1);
        CHECK(s.str_remove_prefix("he").string_at(0) == "llo world");
        CHECK(s.str_remove_prefix("he").string_at(1) == "Foo Bar");
        CHECK(s.str_remove_suffix("a").string_at(4) == "a-b-");
        CHECK(s.str_repeat(2).string_at(2) == "ab1ab1");
        CHECK(s.str_repeat(0).string_at(2) == "");
        CHECK_FALSE(s.str_repeat(-1).valid());
        CHECK(s.str_center(7, '*').string_at(2) == "**ab1**");
        CHECK(s.str_center(6, '*').string_at(2) == "*ab1**");
        CHECK(s.str_center(2, '*').string_at(0) == "hello world");
        Series cat = s.str_cat(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"!", "!", "!", "!", "!"})));
        CHECK(cat.string_at(0) == "hello world!");
        CHECK_FALSE(
            s.str_cat(Series::strings(
                          dftu_utils_test::span_of<dstd::StringView>({"x"})))
                .valid());
        Series found = s.str_findall("[a-z]+");
        REQUIRE(found.valid());
        CHECK(found.type() == TypeId::List);
        CHECK(found.offsets()[1] == 2);  // hello, world
        CHECK(found.offsets()[2] == 4);  // oo, ar
        CHECK(found.offsets()[3] == 5);  // ab
        CHECK(found.offsets()[4] == 5);  // "" adds none
        CHECK(found.child(0).string_at(0) == "hello");
        CHECK_FALSE(s.str_findall("(").valid());
        Series part = s.str_partition("-");
        CHECK(part.offsets()[5] == 15);  // three parts per row
        CHECK(part.child(0).string_at(12) == "a");
        CHECK(part.child(0).string_at(13) == "-");
        CHECK(part.child(0).string_at(14) == "b-a");
        CHECK(part.child(0).string_at(0) ==
              "hello world");  // no sep: (row, "", "")
        CHECK(part.child(0).string_at(2) == "");
        Series rpart = s.str_partition("-", true);
        CHECK(rpart.child(0).string_at(12) == "a-b");
        CHECK(rpart.child(0).string_at(2) == "hello world");  // ("", "", row)
        CHECK(rpart.child(0).string_at(0) == "");
        Series joined = s.str_split("-").list_join("+");
        CHECK(joined.string_at(4) == "a+b+a");
        CHECK(joined.string_at(0) == "hello world");
        CHECK_FALSE(s.list_join("+").valid());
    }

    TEST_CASE("str_normalize: the four forms, nulls and invalid UTF-8") {
        // e + combining acute, the precomposed e-acute, the ligature fi,
        // a full-width A, a Hangul syllable, ASCII, a null, a bad byte.
        const dstd::String composed = "\xC3\xA9";
        const dstd::String decomposed = "e\xCC\x81";
        const dstd::String lig = "\xEF\xAC\x81";
        const dstd::String fullwidth = "\xEF\xBC\xA1";
        const dstd::String hangul = "\xEA\xB0\x80";
        const dstd::String jamo = "\xE1\x84\x80\xE1\x85\xA1";
        const dstd::Vector<dstd::StringView> rows{
            decomposed, composed, lig, fullwidth, hangul, "plain", "", "a\xFF"};
        const std::uint8_t valid[1] = {0x7F};  // the last row is null
        Series s = Series::strings(rows, valid);
        Series nfc = s.str_normalize(DFTU_NORM_NFC);
        REQUIRE(nfc.valid());
        CHECK(nfc.string_at(0) == composed);
        CHECK(nfc.string_at(1) == composed);
        CHECK(nfc.string_at(2) == lig);
        CHECK(nfc.string_at(5) == "plain");
        CHECK(nfc.is_null(7));
        Series nfkc = s.str_normalize(DFTU_NORM_NFKC);
        CHECK(nfkc.string_at(2) == "fi");
        CHECK(nfkc.string_at(3) == "A");
        CHECK(nfkc.string_at(0) == composed);
        Series nfd = s.str_normalize(DFTU_NORM_NFD);
        CHECK(nfd.string_at(1) == decomposed);
        CHECK(nfd.string_at(2) == lig);
        CHECK(nfd.string_at(4) == jamo);
        Series nfkd = s.str_normalize(DFTU_NORM_NFKD);
        CHECK(nfkd.string_at(2) == "fi");
        CHECK(nfkd.string_at(1) == decomposed);
        CHECK(nfc.string_at(4) == hangul);
        // A bad byte in a valid row makes that row null.
        const dstd::Vector<dstd::StringView> bad{"ok", "a\xFF", "\xC3",
                                                 "\xED\xA0\x80"};
        Series b = Series::strings(bad).str_normalize(DFTU_NORM_NFC);
        REQUIRE(b.valid());
        CHECK(b.string_at(0) == "ok");
        CHECK(b.is_null(1));
        CHECK(b.is_null(2));
        CHECK(b.is_null(3));
        CHECK_FALSE(s.str_normalize(4).valid());
        CHECK_FALSE(s.str_normalize(-1).valid());
        const std::int64_t ints[2] = {1, 2};
        CHECK_FALSE(Series::flat_i64(ints, 2).str_normalize(0).valid());
    }

    TEST_CASE(
        "str_translate: deletes, replacements, non-ASCII keys, bad tables") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"hello world", "caf\xC3\xA9 \xE2\x82\xAC", "", "x"}));
        // l deleted, o -> 0 (a letter and a digit), e-acute -> "e" and the
        // euro sign -> "EUR", w -> two codepoints.
        Series from =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"l", "o", "\xC3\xA9", "\xE2\x82\xAC", "w"}));
        const dstd::Vector<dstd::StringView> to_rows{"", "0", "e", "EUR", "vv"};
        const std::uint8_t to_valid[1] = {0x1E};  // row 0 (l) is null: delete
        Series to = Series::strings(to_rows, to_valid);
        Series out = s.str_translate(from, to);
        REQUIRE(out.valid());
        CHECK(out.string_at(0) == "he0 vv0rd");
        CHECK(out.string_at(1) == "cafe EUR");
        CHECK(out.string_at(2) == "");
        CHECK(out.string_at(3) == "x");
        // An empty replacement deletes as well; an empty table keeps every row.
        Series del = s.str_translate(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"x"})),
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({""})));
        CHECK(del.string_at(3) == "");
        const dstd::Vector<dstd::String> no_keys;
        Series same =
            s.str_translate(Series::strings(no_keys), Series::strings(no_keys));
        REQUIRE(same.valid());
        CHECK(same.string_at(0) == "hello world");
        // Nulls stay null; a row that is not valid UTF-8 is null.
        const dstd::Vector<dstd::StringView> rows{"abc", "", "a\xFF"};
        const std::uint8_t valid[1] = {0x05};
        Series n =
            Series::strings(rows, valid)
                .str_translate(
                    Series::strings(
                        dftu_utils_test::span_of<dstd::StringView>({"a"})),
                    Series::strings(
                        dftu_utils_test::span_of<dstd::StringView>({"A"})));
        REQUIRE(n.valid());
        CHECK(n.string_at(0) == "Abc");
        CHECK(n.is_null(1));
        CHECK(n.is_null(2));
        // Invalid tables: a duplicate key, a key of two codepoints, an empty
        // key, a null key, a length mismatch, a bad replacement.
        CHECK_FALSE(
            s.str_translate(
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"a", "a"})),
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"b", "c"})))
                .valid());
        CHECK_FALSE(
            s.str_translate(
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"ab"})),
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"c"})))
                .valid());
        CHECK_FALSE(s.str_translate(
                         Series::strings(
                             dftu_utils_test::span_of<dstd::StringView>({""})),
                         Series::strings(
                             dftu_utils_test::span_of<dstd::StringView>({"c"})))
                        .valid());
        const std::uint8_t none[1] = {0};
        const dstd::Vector<dstd::StringView> one{"a"};
        CHECK_FALSE(s.str_translate(
                         Series::strings(one, none),
                         Series::strings(
                             dftu_utils_test::span_of<dstd::StringView>({"c"})))
                        .valid());
        CHECK_FALSE(
            s.str_translate(
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"a", "b"})),
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"c"})))
                .valid());
        CHECK_FALSE(
            s.str_translate(
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"a"})),
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"\xFF"})))
                .valid());
    }

    TEST_CASE("str_wrap: textwrap.wrap lines joined by newlines") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"The quick brown fox jumps over the lazy dog", "", "   ",
             "a-very-long-hyphenated-word and more", "tab\there  x",
             "supercalifragilistic"}));
        Series w = s.str_wrap(
            10, DFTU_WRAP_EXPAND_TABS | DFTU_WRAP_REPLACE_WHITESPACE |
                    DFTU_WRAP_DROP_WHITESPACE | DFTU_WRAP_BREAK_LONG_WORDS |
                    DFTU_WRAP_BREAK_ON_HYPHENS);
        REQUIRE(w.valid());
        CHECK(w.string_at(0) ==
              "The quick\nbrown fox\njumps over\nthe lazy\ndog");
        CHECK(w.string_at(1) == "");
        CHECK(w.string_at(2) == "");
        CHECK(w.string_at(3) == "a-very-\nlong-hyphe\nnated-word\nand more");
        CHECK(w.string_at(4) == "tab\nhere  x");
        CHECK(w.string_at(5) == "supercalif\nragilistic");
        // Without break_long_words the long word stays whole; without
        // drop_whitespace the spaces at a break stay.
        Series k = s.str_wrap(10, DFTU_WRAP_EXPAND_TABS |
                                      DFTU_WRAP_REPLACE_WHITESPACE |
                                      DFTU_WRAP_DROP_WHITESPACE);
        CHECK(k.string_at(5) == "supercalifragilistic");
        Series keep =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"aaa bbb ccc"}))
                .str_wrap(4, DFTU_WRAP_BREAK_LONG_WORDS);
        CHECK(keep.string_at(0) == "aaa \nbbb \nccc");
        const dstd::Vector<dstd::StringView> rows{"ab cd", "", "a\xFF"};
        const std::uint8_t valid[1] = {0x05};
        Series n = Series::strings(rows, valid).str_wrap(2, 0);
        CHECK(n.string_at(0) == "ab\n \ncd");
        CHECK(n.is_null(1));
        CHECK(n.is_null(2));
        CHECK_FALSE(s.str_wrap(0, 31).valid());
        CHECK_FALSE(s.str_wrap(-3, 31).valid());
        CHECK_FALSE(s.str_wrap(10, 32).valid());
    }

    TEST_CASE("str_wrap: a full line moves a long word on, as CPython does") {
        Series s = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({" abc", "ab cdefgh"}));
        CHECK(s.str_wrap(1, 31).string_at(0) == "a\nb\nc");
        CHECK(s.str_wrap(3, 31 & ~DFTU_WRAP_BREAK_ON_HYPHENS).string_at(1) ==
              "ab\ncde\nfgh");
    }

    TEST_CASE("dt_part and dt_round: calendar parts and bucket rounding") {
        // 2023-11-14 22:13:20.123456 UTC (a Tuesday), the epoch, one
        // microsecond before it, 2024-02-29.
        const std::int64_t us[4] = {1'700'000'000'123'456, 0, -1,
                                    1'709'164'800'000'000};
        Series s = Series::flat_i64(us, 4);
        dstd::Vector<Series> keep;
        auto part = [&](dftu_dt_part p) {
            keep.push_back(s.dt_part(p, DFTU_TIME_UNIT_MICRO));
            REQUIRE(keep.back().valid());
            return keep.back().data<std::int64_t>();
        };
        CHECK(part(DFTU_DT_YEAR)[0] == 2023);
        CHECK(part(DFTU_DT_MONTH)[0] == 11);
        CHECK(part(DFTU_DT_DAY)[0] == 14);
        CHECK(part(DFTU_DT_HOUR)[0] == 22);
        CHECK(part(DFTU_DT_MINUTE)[0] == 13);
        CHECK(part(DFTU_DT_SECOND)[0] == 20);
        CHECK(part(DFTU_DT_MICROSECOND)[0] == 123456);
        CHECK(part(DFTU_DT_MILLISECOND)[0] == 123);
        CHECK(part(DFTU_DT_DAY_OF_WEEK)[0] == 1);  // Tuesday, Monday = 0
        CHECK(part(DFTU_DT_DAY_OF_WEEK)[1] == 3);  // the epoch, a Thursday
        CHECK(part(DFTU_DT_DAY_OF_YEAR)[0] == 318);
        CHECK(part(DFTU_DT_QUARTER)[0] == 4);
        CHECK(part(DFTU_DT_IS_LEAP_YEAR)[3] == 1);
        CHECK(part(DFTU_DT_DAYS_IN_MONTH)[3] == 29);
        CHECK(part(DFTU_DT_ISO_WEEK)[0] == 46);
        CHECK(part(DFTU_DT_ISO_YEAR)[1] == 1970);
        CHECK(part(DFTU_DT_EPOCH_DAYS)[2] == -1);  // floors before the epoch
        CHECK(part(DFTU_DT_YEAR)[2] == 1969);
        CHECK(part(DFTU_DT_HOUR)[2] == 23);
        // The same instants read in seconds.
        const std::int64_t secs[1] = {1'700'000'000};
        Series in_s = Series::flat_i64(secs, 1);
        CHECK(in_s.dt_part(DFTU_DT_HOUR, DFTU_TIME_UNIT_SECOND)
                  .data<std::int64_t>()[0] == 22);
        CHECK_FALSE(s.dt_part(99, DFTU_TIME_UNIT_MICRO).valid());
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"x"}))
                .dt_part(0, 2)
                .valid());

        const std::int64_t hour = 3'600'000'000;
        Series fl = s.dt_round(hour, DFTU_DT_FLOOR);
        CHECK(fl.data<std::int64_t>()[0] == 1'699'999'200'000'000);
        CHECK(fl.data<std::int64_t>()[2] == -hour);
        Series ce = s.dt_round(hour, DFTU_DT_CEIL);
        CHECK(ce.data<std::int64_t>()[0] == 1'699'999'200'000'000 + hour);
        CHECK(ce.data<std::int64_t>()[1] == 0);
        const std::int64_t halves[3] = {2'500'000, 7'500'000, 12'500'000};
        Series ro =
            Series::flat_i64(halves, 3).dt_round(5'000'000, DFTU_DT_ROUND);
        CHECK(ro.data<std::int64_t>()[0] == 0);  // half to even
        CHECK(ro.data<std::int64_t>()[1] == 10'000'000);
        CHECK(ro.data<std::int64_t>()[2] == 10'000'000);
        CHECK_FALSE(s.dt_round(0, DFTU_DT_FLOOR).valid());
        CHECK_FALSE(s.dt_round(hour, 7).valid());
    }

    TEST_CASE("dt_as_unit: units keep the instant, floor and refuse overflow") {
        // Row 2 is null with garbage under it, which must not count as an
        // overflow.
        const std::int64_t us[5] = {1'700'000'000'123'456, -1'500,
                                    std::numeric_limits<std::int64_t>::max(),
                                    1'500, -1};
        const std::uint8_t valid = 0b11011;
        auto stamp = [&](TimeUnit unit, TypeId type) {
            Series s = Series::flat(TypeId::Int64, us, 5, &valid);
            s.handle()->type = type;
            s.handle()->set_time_unit(unit);
            if (type == TypeId::Timestamp) s.handle()->set_timezone("UTC");
            return s;
        };
        Series ts = stamp(TimeUnit::Micro, TypeId::Timestamp);
        Series ms = ts.dt_as_unit(TimeUnit::Milli);
        REQUIRE(ms.valid());
        CHECK(ms.type() == TypeId::Timestamp);
        CHECK(ms.handle()->time_unit() == TimeUnit::Milli);
        CHECK(ms.handle()->timezone() == "UTC");
        CHECK(ms.is_null(2));
        CHECK(ms.data<std::int64_t>()[0] == 1'700'000'000'123);
        CHECK(ms.data<std::int64_t>()[1] == -2);  // floors, not truncates
        CHECK(ms.data<std::int64_t>()[3] == 1);
        CHECK(ms.data<std::int64_t>()[4] == -1);
        Series sec = ts.dt_as_unit(TimeUnit::Second);
        CHECK(sec.data<std::int64_t>()[0] == 1'700'000'000);
        CHECK(sec.data<std::int64_t>()[4] == -1);
        Series ns = ts.dt_as_unit(TimeUnit::Nano);
        REQUIRE(ns.valid());  // the null row's garbage is not scaled
        CHECK(ns.data<std::int64_t>()[0] == 1'700'000'000'123'456'000);
        CHECK(ns.data<std::int64_t>()[1] == -1'500'000);
        Series all_valid = Series::flat(TypeId::Int64, us, 5);
        all_valid.handle()->type = TypeId::Timestamp;
        all_valid.handle()->set_time_unit(TimeUnit::Micro);
        CHECK_FALSE(all_valid.dt_as_unit(TimeUnit::Nano).valid());
        const std::int64_t small[2] = {-1'500, 7};
        Series sm = Series::flat(TypeId::Int64, small, 2);
        sm.handle()->type = TypeId::Timestamp;
        sm.handle()->set_time_unit(TimeUnit::Micro);
        Series sn = sm.dt_as_unit(TimeUnit::Nano);
        REQUIRE(sn.valid());
        CHECK(sn.data<std::int64_t>()[0] == -1'500'000);
        CHECK(sm.dt_as_unit(TimeUnit::Micro).data<std::int64_t>()[1] == 7);
        // A Duration floors by default and truncates in polars mode.
        Series du = stamp(TimeUnit::Micro, TypeId::Duration);
        CHECK(du.dt_as_unit(TimeUnit::Milli).data<std::int64_t>()[1] == -2);
        Series tr = du.dt_as_unit(TimeUnit::Milli, DFTU_DT_UNIT_POLARS);
        CHECK(tr.data<std::int64_t>()[1] == -1);
        CHECK(tr.data<std::int64_t>()[4] == 0);
        Series tp = ts.dt_as_unit(TimeUnit::Milli, DFTU_DT_UNIT_POLARS);
        CHECK(tp.data<std::int64_t>()[1] == -2);  // a Timestamp still floors
        CHECK_FALSE(ts.dt_as_unit(TimeUnit::Milli, 9).valid());
        CHECK_FALSE(
            Series::flat_i64(small, 2).dt_as_unit(TimeUnit::Milli).valid());
    }

    TEST_CASE("dt_date and dt_time: the UTC day and the time of day") {
        // 2023-11-14 22:13:20.123456, one microsecond before the epoch, a
        // null, the epoch.
        const std::int64_t us[4] = {1'700'000'000'123'456, -1, 0, 0};
        const std::uint8_t valid = 0b1011;
        Series ts = Series::flat(TypeId::Int64, us, 4, &valid);
        ts.handle()->type = TypeId::Timestamp;
        ts.handle()->set_time_unit(TimeUnit::Micro);
        Series d = ts.dt_date();
        REQUIRE(d.valid());
        CHECK(d.type() == TypeId::Date32);
        CHECK(d.is_null(2));
        CHECK(d.data<std::int32_t>()[0] == 19675);
        CHECK(d.data<std::int32_t>()[1] == -1);  // floors before the epoch
        CHECK(d.data<std::int32_t>()[3] == 0);
        Series t = ts.dt_time();
        REQUIRE(t.valid());
        CHECK(t.type() == TypeId::Time64);
        CHECK(t.handle()->time_unit() == TimeUnit::Micro);
        CHECK(t.is_null(2));
        CHECK(t.data<std::int64_t>()[0] == 80'000'123'456);
        CHECK(t.data<std::int64_t>()[1] == 86'399'999'999);
        // Seconds and milliseconds give the 32-bit Time32.
        Series ms = ts.dt_as_unit(TimeUnit::Milli).dt_time();
        REQUIRE(ms.valid());
        CHECK(ms.type() == TypeId::Time32);
        CHECK(ms.handle()->time_unit() == TimeUnit::Milli);
        CHECK(ms.data<std::int32_t>()[0] == 80'000'123);
        CHECK(ms.data<std::int32_t>()[1] == 86'399'999);
        // A Date64 has a day, and no time of day; other columns have neither.
        const std::int64_t ms64[2] = {86'400'000 * 3 + 5, -1};
        Series d64 = Series::flat(TypeId::Int64, ms64, 2);
        d64.handle()->type = TypeId::Date64;
        CHECK(d64.dt_date().data<std::int32_t>()[0] == 3);
        CHECK(d64.dt_date().data<std::int32_t>()[1] == -1);
        CHECK_FALSE(d64.dt_time().valid());
        CHECK_FALSE(Series::flat_i64(ms64, 2).dt_date().valid());
        // A day outside Int32 is an error, not a wrap.
        const std::int64_t far[1] = {std::numeric_limits<std::int64_t>::max()};
        Series big = Series::flat(TypeId::Int64, far, 1);
        big.handle()->type = TypeId::Timestamp;
        big.handle()->set_time_unit(TimeUnit::Second);
        CHECK_FALSE(big.dt_date().valid());
        CHECK(big.dt_time().valid());
    }

    TEST_CASE("dt_format: every directive on fixed instants") {
        // 2023-11-14 22:13:20.123456, the epoch, one microsecond before it,
        // 2024-02-29 12:34:56.789012, 2021-01-03 (ISO week 53 of 2020),
        // 2024-12-30 (ISO week 1 of 2025), 1900-03-01 00:00:00.000005.
        const std::int64_t us[7] = {1'700'000'000'123'456,
                                    0,
                                    -1,
                                    1'709'210'096'789'012,
                                    1'609'632'000'000'000,
                                    1'735'516'800'000'000,
                                    -2'203'891'199'999'995};
        Series s = Series::flat_i64(us, 7);
        Series f = s.dt_format(
            "%Y|%y|%m|%d|%H|%I|%M|%S|%f|%j|%a|%A|%b|%B|%p|"
            "%F|%T|%s|%z|%Z|%%");
        REQUIRE(f.valid());
        REQUIRE(f.type() == TypeId::String);
        CHECK(f.string_at(0) ==
              "2023|23|11|14|22|10|13|20|123456|318|Tue|Tuesday|Nov|November|"
              "PM|2023-11-14|22:13:20|1700000000|+0000|UTC|%");
        CHECK(f.string_at(1) ==
              "1970|70|01|01|00|12|00|00|000000|001|Thu|Thursday|Jan|January|"
              "AM|1970-01-01|00:00:00|0|+0000|UTC|%");
        CHECK(f.string_at(2) ==
              "1969|69|12|31|23|11|59|59|999999|365|Wed|Wednesday|Dec|December|"
              "PM|1969-12-31|23:59:59|-1|+0000|UTC|%");
        CHECK(f.string_at(3) ==
              "2024|24|02|29|12|12|34|56|789012|060|Thu|Thursday|Feb|February|"
              "PM|2024-02-29|12:34:56|1709210096|+0000|UTC|%");
        CHECK(f.string_at(4) ==
              "2021|21|01|03|00|12|00|00|000000|003|Sun|Sunday|Jan|January|"
              "AM|2021-01-03|00:00:00|1609632000|+0000|UTC|%");
        CHECK(f.string_at(5) ==
              "2024|24|12|30|00|12|00|00|000000|365|Mon|Monday|Dec|December|"
              "AM|2024-12-30|00:00:00|1735516800|+0000|UTC|%");
        CHECK(f.string_at(6) ==
              "1900|00|03|01|00|12|00|00|000005|060|Thu|Thursday|Mar|March|"
              "AM|1900-03-01|00:00:00|-2203891200|+0000|UTC|%");

        CHECK(s.dt_format("%F %T.%f").string_at(0) ==
              "2023-11-14 22:13:20.123456");
        CHECK(s.dt_format("no directives").string_at(1) == "no directives");
        CHECK(s.dt_format("").string_at(1) == "");

        const std::int64_t secs[1] = {1'700'000'000};
        CHECK(Series::flat_i64(secs, 1)
                  .dt_format("%T", TimeUnit::Second)
                  .string_at(0) == "22:13:20");
        const std::int64_t ns[1] = {1'700'000'000'123'456'789};
        CHECK(Series::flat_i64(ns, 1)
                  .dt_format("%T.%f", TimeUnit::Nano)
                  .string_at(0) == "22:13:20.123456");

        CHECK_FALSE(s.dt_format("%Q").valid());
        CHECK_FALSE(s.dt_format("%Y-%").valid());
        CHECK_FALSE(s.dt_format("%").valid());
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"x"}))
                .dt_format("%Y")
                .valid());
    }

    TEST_CASE("dt_format keeps nulls null") {
        const std::int64_t v[3] = {1'700'000'000'123'456, 0, -1};
        const std::uint8_t valid = 0x05;
        Series s = Series::flat_i64(v, 3, &valid);
        Series f = s.dt_format("%F");
        REQUIRE(f.valid());
        CHECK(f.string_at(0) == "2023-11-14");
        CHECK(f.is_null(1));
        CHECK(f.string_at(2) == "1969-12-31");
    }

    TEST_CASE("Series method wrappers: rank, rolling, prim") {
        // rank: default AVERAGE tie-break, ascending. Ties (two 2s at rows 1,3)
        // share the average of their ordinal positions.
        dstd::Vector<std::int64_t> r{3, 2, 1, 2};
        Series ranked =
            Series::flat_i64(r.data(), 4).rank(dataframe::RankMethod::Average);
        REQUIRE(ranked.valid());
        CHECK(ranked.type() == TypeId::Float64);
        const double* pr = ranked.data<double>();
        CHECK(pr[2] == doctest::Approx(1.0));  // value 1 is smallest
        CHECK(pr[0] == doctest::Approx(4.0));  // value 3 is largest
        CHECK(pr[1] == doctest::Approx(2.5));  // tied 2s -> (2+3)/2
        CHECK(pr[3] == doctest::Approx(2.5));

        // Dense ordinal min-tie: 1 -> rank 1, tied 2s -> rank 2, 3 -> rank 3.
        Series dense =
            Series::flat_i64(r.data(), 4).rank(dataframe::RankMethod::Dense);
        const double* pd = dense.data<double>();
        CHECK(pd[2] == doctest::Approx(1.0));
        CHECK(pd[1] == doctest::Approx(2.0));
        CHECK(pd[0] == doctest::Approx(3.0));

        // Min and Max: the tied 2s take the first and the last of their
        // ordinal positions (2 and 3).
        Series mn =
            Series::flat_i64(r.data(), 4).rank(dataframe::RankMethod::Min);
        Series mx =
            Series::flat_i64(r.data(), 4).rank(dataframe::RankMethod::Max);
        CHECK(mn.data<double>()[1] == doctest::Approx(2.0));
        CHECK(mn.data<double>()[3] == doctest::Approx(2.0));
        CHECK(mx.data<double>()[1] == doctest::Approx(3.0));
        CHECK(mx.data<double>()[3] == doctest::Approx(3.0));
        CHECK(mx.data<double>()[0] == doctest::Approx(4.0));
        CHECK(mx.data<double>()[2] == doctest::Approx(1.0));

        // rolling: trailing-window mean; first window-1 rows are null.
        dstd::Vector<double> w{1.0, 2.0, 3.0, 4.0};
        Series roll = Series::flat_f64(w.data(), 4)
                          .rolling(dataframe::RollingOp::Mean, 2);
        REQUIRE(roll.valid());
        CHECK(roll.type() == TypeId::Float64);
        CHECK(roll.is_null(0));
        const double* pw = roll.data<double>();
        CHECK(pw[1] == doctest::Approx(1.5));  // mean(1,2)
        CHECK(pw[2] == doctest::Approx(2.5));  // mean(2,3)
        CHECK(pw[3] == doctest::Approx(3.5));  // mean(3,4)

        // rolling sum agrees with the free-standing kernel intent.
        Series rsum =
            Series::flat_f64(w.data(), 4).rolling(dataframe::RollingOp::Sum, 3);
        const double* ps = rsum.data<double>();
        CHECK(rsum.is_null(1));
        CHECK(ps[2] == doctest::Approx(6.0));  // 1+2+3
        CHECK(ps[3] == doctest::Approx(9.0));  // 2+3+4

        // prim: the method mirrors the free-function prim (ilog2 here).
        dstd::Vector<std::int64_t> x{1000, 4, 0};
        Series il =
            Series::flat_i64(x.data(), 3).prim(dataframe::PrimOp::Ilog2);
        REQUIRE(il.valid());
        CHECK(il.type() == TypeId::Int64);
        const std::int64_t* pi = il.data<std::int64_t>();
        CHECK(pi[0] == 9);
        CHECK(pi[1] == 2);
        CHECK(pi[2] == 0);
    }

    TEST_CASE("add over other numeric types (int32, uint8, float32)") {
        dstd::Vector<std::int32_t> ai{1, 2, 3};
        dstd::Vector<std::int32_t> bi{100, 100, 100};
        Series si = add(Series::flat(TypeId::Int32, ai.data(), 3),
                        Series::flat(TypeId::Int32, bi.data(), 3));
        REQUIRE(si.valid());
        CHECK(si.type() == TypeId::Int32);
        CHECK(si.data<std::int32_t>()[2] == 103);

        dstd::Vector<std::uint8_t> au{200, 50};
        dstd::Vector<std::uint8_t> bu{55, 5};
        Series su = add(Series::flat(TypeId::Uint8, au.data(), 2),
                        Series::flat(TypeId::Uint8, bu.data(), 2));
        REQUIRE(su.valid());
        CHECK(su.data<std::uint8_t>()[0] == 255);

        dstd::Vector<float> af{1.5f, 2.5f};
        dstd::Vector<float> bf{0.25f, 0.25f};
        Series sf = add(Series::flat(TypeId::Float32, af.data(), 2),
                        Series::flat(TypeId::Float32, bf.data(), 2));
        REQUIRE(sf.valid());
        CHECK(sf.data<float>()[0] == doctest::Approx(1.75f));
    }

    TEST_CASE("compare produces a bit-packed bool column") {
        dstd::Vector<std::int64_t> v{5, 1, 9, 3, 7};
        Series col = Series::flat_i64(v.data(), 5);

        Series b = gt(col, 4);  // 1,0,1,0,1
        REQUIRE(b.valid());
        CHECK(b.type() == TypeId::Bool);
        REQUIRE(b.length() == 5);
        CHECK(bit(b, 0) == 1);
        CHECK(bit(b, 1) == 0);
        CHECK(bit(b, 2) == 1);
        CHECK(bit(b, 3) == 0);
        CHECK(bit(b, 4) == 1);

        Series e = eq(col, 9);  // only index 2
        const std::uint8_t* eb = e.data<std::uint8_t>();
        CHECK(((eb[0] >> 2) & 1) == 1);
        CHECK(((eb[0] >> 0) & 1) == 0);
    }

    TEST_CASE("comparison is exact across integer domains") {
        // Values above 2^63 that a double threshold could not distinguish.
        dstd::Vector<std::uint64_t> u{5, 100, 9000000000000000000ULL};
        Series uc = Series::flat(TypeId::Uint64, u.data(), 3);
        Series m = gt(uc, 8000000000000000000ULL);  // only the last
        REQUIRE(m.valid());
        const std::uint8_t* mb = m.data<std::uint8_t>();
        CHECK(((mb[0] >> 0) & 1) == 0);
        CHECK(((mb[0] >> 1) & 1) == 0);
        CHECK(((mb[0] >> 2) & 1) == 1);
    }

    TEST_CASE(
        "SIMD comparison matches scalar for every op over a large column") {
        // 200 = 3 full 64-lane blocks + an 8-element tail, so both the block
        // packing and the scalar tail run.
        const std::int64_t n = 200;
        dstd::Vector<std::int64_t> vi(n);
        dstd::Vector<double> vd(n);
        for (std::int64_t i = 0; i < n; ++i) {
            vi[i] = (i * 7) % 23 - 11;  // spans negatives and the threshold
            vd[i] = static_cast<double>(vi[i]) + 0.5;
        }
        Series ci = Series::flat_i64(vi.data(), n);
        Series cd = Series::flat(TypeId::Float64, vd.data(), n);
        const std::int64_t thr = 3;

        Series mi[6] = {gt(ci, thr), ge(ci, thr), lt(ci, thr),
                        le(ci, thr), eq(ci, thr), ne(ci, thr)};
        Series md[6] = {gt(cd, 3.5), ge(cd, 3.5), lt(cd, 3.5),
                        le(cd, 3.5), eq(cd, 3.5), ne(cd, 3.5)};
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t x = vi[i];
            CHECK(bit(mi[0], i) == (x > thr));
            CHECK(bit(mi[1], i) == (x >= thr));
            CHECK(bit(mi[2], i) == (x < thr));
            CHECK(bit(mi[3], i) == (x <= thr));
            CHECK(bit(mi[4], i) == (x == thr));
            CHECK(bit(mi[5], i) == (x != thr));
            const double y = vd[i];
            CHECK(bit(md[0], i) == (y > 3.5));
            CHECK(bit(md[2], i) == (y < 3.5));
            CHECK(bit(md[4], i) == (y == 3.5));
        }
    }

    TEST_CASE("scalar-broadcast arithmetic (type-preserving)") {
        dstd::Vector<std::int64_t> v{10, 20, 30};
        Series col = Series::flat_i64(v.data(), 3);

        Series a = add_scalar(col, 5);  // 15,25,35
        REQUIRE(a.valid());
        CHECK(a.data<std::int64_t>()[0] == 15);
        CHECK(a.data<std::int64_t>()[2] == 35);

        Series m = mul_scalar(col, 3);  // 30,60,90
        REQUIRE(m.valid());
        CHECK(m.data<std::int64_t>()[1] == 60);

        dstd::Vector<double> f{1.5, 2.5};
        Series fc = mul_scalar(Series::flat_f64(f.data(), 2), 2.0);
        CHECK(fc.data<double>()[0] == doctest::Approx(3.0));

        // Precision: subtract a base beyond 2^53 that a double scalar could not
        // represent exactly (epoch-nanosecond timestamps).
        std::int64_t base = 1700000000000000000LL;
        dstd::Vector<std::int64_t> ts{base + 10, base + 20};
        Series shifted = sub_scalar(Series::flat_i64(ts.data(), 2), base);
        REQUIRE(shifted.valid());
        CHECK(shifted.data<std::int64_t>()[0] == 10);
        CHECK(shifted.data<std::int64_t>()[1] == 20);
    }

    TEST_CASE("reductions return an exact tagged scalar") {
        // int64 sum stays exact even past 2^53.
        std::int64_t base = 1700000000000000000LL;
        dstd::Vector<std::int64_t> v{base, 10, 20, 30};
        Series col = Series::flat_i64(v.data(), 4);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(sum(col))) ==
              base + 60);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(min(col))) == 10);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(max(col))) ==
              base);
        CHECK(count(col) == 4);

        dstd::Vector<double> f{1.5, 2.5, 4.0};
        Series fc = Series::flat_f64(f.data(), 3);
        CHECK(scalar_value<double>(dftu_utils_test::ok(sum(fc))) ==
              doctest::Approx(8.0));
        CHECK(scalar_value<double>(dftu_utils_test::ok(max(fc))) ==
              doctest::Approx(4.0));

        // Nulls are skipped by sum/count.
        dstd::Vector<std::int64_t> w{9, 9, 9, 9};
        std::uint8_t bitmap = 0b0000'0101;  // rows 0, 2 valid
        Series wc = Series::flat_i64(w.data(), 4, &bitmap);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(sum(wc))) == 18);
        CHECK(count(wc) == 2);
        CHECK(dftu_utils_test::ok(mean(wc)) ==
              doctest::Approx(9.0));  // 18 / 2 valid
    }

    TEST_CASE("SIMD reduce matches scalar over a large column") {
        // 300 is not a multiple of the lane count, so the vectorized body and
        // the scalar tail both run.
        const std::int64_t n = 300;
        dstd::Vector<double> fd(n);
        dstd::Vector<std::int64_t> vi(n);
        double ref_sum = 0.0, ref_min = 1e18, ref_max = -1e18;
        std::int64_t imin = INT64_MAX, imax = INT64_MIN, isum = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            fd[i] = static_cast<double>((i * 37) % 101) - 50.0 + 0.25;
            vi[i] = (i * 91) % 200 - 100;
            ref_sum += fd[i];
            ref_min = fd[i] < ref_min ? fd[i] : ref_min;
            ref_max = fd[i] > ref_max ? fd[i] : ref_max;
            imin = vi[i] < imin ? vi[i] : imin;
            imax = vi[i] > imax ? vi[i] : imax;
            isum += vi[i];
        }
        Series fc = Series::flat_f64(fd.data(), n);
        CHECK(scalar_value<double>(dftu_utils_test::ok(sum(fc))) ==
              doctest::Approx(ref_sum));
        CHECK(scalar_value<double>(dftu_utils_test::ok(min(fc))) ==
              doctest::Approx(ref_min));
        CHECK(scalar_value<double>(dftu_utils_test::ok(max(fc))) ==
              doctest::Approx(ref_max));

        Series ic = Series::flat_i64(vi.data(), n);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(sum(ic))) ==
              isum);  // i64 sum
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(min(ic))) == imin);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(max(ic))) == imax);

        // Null-present sum, every 4th row null: exact skip-nulls result.
        dstd::Vector<std::uint8_t> bm(static_cast<std::size_t>((n + 7) / 8), 0);
        std::int64_t isum_valid = 0;
        double fsum_valid = 0.0;
        for (std::int64_t i = 0; i < n; ++i) {
            if (i % 4 != 0) {
                bm[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
                isum_valid += vi[i];
                fsum_valid += fd[i];
            }
        }
        Series icn = Series::flat_i64(vi.data(), n, bm.data());
        Series fcn = Series::flat_f64(fd.data(), n, bm.data());
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(sum(icn))) ==
              isum_valid);
        CHECK(scalar_value<double>(dftu_utils_test::ok(sum(fcn))) ==
              doctest::Approx(fsum_valid));
    }

    TEST_CASE("group_by aggregates values by a string key") {
        Series names =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"read", "write", "read", "read", "write"}));
        dstd::Vector<std::int64_t> durs{10, 5, 20, 30, 15};
        Series dur = Series::flat_i64(durs.data(), 5);

        DataFrame g = group_by(names, dur, DFTU_REDUCE_SUM);
        REQUIRE(g.num_columns() == 2);
        REQUIRE(g.columns[1].valid());
        REQUIRE(g.num_rows() == 2);  // read, write in first-seen order
        CHECK(g.columns[0].string_at(0) == "read");
        CHECK(g.columns[0].string_at(1) == "write");
        CHECK(g.columns[1].type() == TypeId::Int64);
        CHECK(g.columns[1].data<std::int64_t>()[0] == 60);  // 10+20+30
        CHECK(g.columns[1].data<std::int64_t>()[1] == 20);  // 5+15

        DataFrame c = group_by(names, dur, DFTU_REDUCE_COUNT);
        CHECK(c.columns[1].data<std::int64_t>()[0] == 3);

        DataFrame mn = group_by(names, dur, DFTU_REDUCE_MEAN);
        CHECK(mn.columns[1].type() == TypeId::Float64);
        CHECK(mn.columns[1].data<double>()[0] ==
              doctest::Approx(20.0));  // 60/3

        // A dictionary-encoded key gives the same grouping.
        DataFrame gd = group_by(dictionary_encode(names), dur, DFTU_REDUCE_SUM);
        CHECK(gd.columns[1].data<std::int64_t>()[0] == 60);

        // Several aggregates in one pass; columns named in flag order.
        DataFrame multi = group_by(
            names, dur, DFTU_REDUCE_SUM | DFTU_REDUCE_COUNT | DFTU_REDUCE_MEAN);
        REQUIRE(multi.num_columns() == 4);  // key + sum + count + mean
        CHECK(multi.names[0] == "key");
        CHECK(multi.names[1] == "sum");
        CHECK(multi.names[2] == "count");
        CHECK(multi.names[3] == "mean");
        CHECK(multi.columns[1].data<std::int64_t>()[0] == 60);  // sum read
        CHECK(multi.columns[2].data<std::int64_t>()[0] == 3);   // count read
        CHECK(multi.columns[3].data<double>()[0] == doctest::Approx(20.0));
    }

    TEST_CASE("group_by on a numeric key") {
        dstd::Vector<std::int32_t> pid{1, 2, 1, 2, 1};
        dstd::Vector<std::int64_t> val{10, 20, 30, 40, 50};
        DataFrame g =
            group_by(Series::flat(TypeId::Int32, pid.data(), 5),
                     Series::flat_i64(val.data(), 5), DFTU_REDUCE_SUM);
        REQUIRE(g.num_rows() == 2);
        CHECK(g.columns[0].type() == TypeId::Int32);
        CHECK(g.columns[0].data<std::int32_t>()[0] == 1);
        CHECK(g.columns[0].data<std::int32_t>()[1] == 2);
        CHECK(g.columns[1].data<std::int64_t>()[0] == 90);  // 10+30+50
        CHECK(g.columns[1].data<std::int64_t>()[1] == 60);  // 20+40
    }

    TEST_CASE("an integer mean is the exact sum over the count, rounded once") {
        // The sum 9007199254743331 is not a double; its quotient by 21 rounds
        // once to 0x1.8618618618d0ep+48, and the quotient of the rounded sum
        // is an ulp off.
        dstd::Vector<std::int64_t> vals(21, 0);
        vals[0] = 9007199254743331;
        const Series v = Series::flat_i64(vals.data(), 21);
        CHECK(dftu_utils_test::ok(v.mean()) == 0x1.8618618618d0ep+48);

        dstd::Vector<std::int64_t> low{-9007199254744719};
        low.resize(34, 0);
        CHECK(dftu_utils_test::ok(Series::flat_i64(low.data(), 34).mean()) ==
              -0x1.e1e1e1e1e2bd2p+47);

        const dstd::Vector<std::int64_t> keys(21, 7);
        DataFrame g = group_by(Series::flat_i64(keys.data(), 21), v,
                               DFTU_REDUCE_MEAN | DFTU_REDUCE_SUM);
        REQUIRE(g.num_rows() == 1);
        CHECK(g.columns[1].data<std::int64_t>()[0] == 9007199254743331);
        CHECK(g.columns[2].data<double>()[0] == 0x1.8618618618d0ep+48);
    }

    TEST_CASE("group_by puts every null key in one null group") {
        // Different values sit under the nulls, as a borrowed masked array has.
        dstd::Vector<std::int64_t> key{1, 7, 8, 1};
        const std::uint8_t valid = 0b1001;
        dstd::Vector<std::int64_t> val{10, 20, 30, 40};
        DataFrame g =
            group_by(Series::flat_i64(key.data(), 4, &valid),
                     Series::flat_i64(val.data(), 4), DFTU_REDUCE_SUM);
        REQUIRE(g.num_rows() == 2);
        CHECK_FALSE(g.columns[0].is_null(0));
        CHECK(g.columns[0].data<std::int64_t>()[0] == 1);
        CHECK(g.columns[0].is_null(1));
        CHECK(g.columns[1].data<std::int64_t>()[0] == 50);
        CHECK(g.columns[1].data<std::int64_t>()[1] == 50);

        const dstd::Vector<dstd::StringView> words{"a", "x", "y", "a"};
        DataFrame s = group_by(
            Series::strings(dstd::Span<const dstd::StringView>(words), &valid),
            Series::flat_i64(val.data(), 4), DFTU_REDUCE_SUM);
        REQUIRE(s.num_rows() == 2);
        CHECK(s.columns[0].string_at(0) == "a");
        CHECK(s.columns[0].is_null(1));
    }

    TEST_CASE("cast between numeric types") {
        dstd::Vector<std::int64_t> v{1, 256, -5};
        Series c = cast(Series::flat_i64(v.data(), 3), TypeId::Int32);
        REQUIRE(c.valid());
        CHECK(c.type() == TypeId::Int32);
        CHECK(c.data<std::int32_t>()[0] == 1);
        CHECK(c.data<std::int32_t>()[1] == 256);
        CHECK(c.data<std::int32_t>()[2] == -5);

        Series f = cast(Series::flat_i64(v.data(), 3), TypeId::Float64);
        REQUIRE(f.valid());
        CHECK(f.data<double>()[1] == doctest::Approx(256.0));
    }

    TEST_CASE("logical and/not on bool columns") {
        dstd::Vector<std::int64_t> v{5, 1, 9, 3, 7};
        Series col = Series::flat_i64(v.data(), 5);
        Series agt = gt(col, 4);              // 1,0,1,0,1
        Series alt = lt(col, 8);              // 1,1,0,1,1

        Series both = logical_and(agt, alt);  // 1,0,0,0,1
        REQUIRE(both.valid());
        CHECK(bit(both, 0) == 1);
        CHECK(bit(both, 1) == 0);
        CHECK(bit(both, 2) == 0);
        CHECK(bit(both, 4) == 1);

        Series n = logical_not(agt);  // 0,1,0,1,0
        CHECK(bit(n, 0) == 0);
        CHECK(bit(n, 1) == 1);
        CHECK(bit(n, 4) == 0);
    }

    TEST_CASE("string column build and read") {
        Series s = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"alpha", "", "gamma"}));
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::String);
        REQUIRE(s.length() == 3);
        CHECK(s.string_at(0) == "alpha");
        CHECK(s.string_at(1) == "");
        CHECK(s.string_at(2) == "gamma");
    }

    TEST_CASE("str_eq on flat and dictionary string columns") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"read", "write", "read", "open"}));
        Series m = str_eq(s, "read");  // 1,0,1,0
        REQUIRE(m.valid());
        CHECK(m.type() == TypeId::Bool);
        CHECK(bit(m, 0) == 1);
        CHECK(bit(m, 1) == 0);
        CHECK(bit(m, 2) == 1);
        CHECK(bit(m, 3) == 0);

        // Dictionary path compares codes; same logical result.
        Series dm = str_eq(dictionary_encode(s), "read");
        REQUIRE(dm.valid());
        CHECK(bit(dm, 0) == 1);
        CHECK(bit(dm, 2) == 1);
        CHECK(bit(dm, 1) == 0);

        // A value absent from the dictionary matches nothing.
        Series none = str_eq(dictionary_encode(s), "missing");
        REQUIRE(none.valid());
        CHECK((none.data<std::uint8_t>()[0] & 0x0f) == 0);
    }

    TEST_CASE("str_contains and str_starts_with (with dict pushdown)") {
        Series p = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"/data/a.h5", "/tmp/b", "/data/c.h5"}));
        Series has = str_contains(p, "/data/");  // 1,0,1
        REQUIRE(has.valid());
        const std::uint8_t* hb = has.data<std::uint8_t>();
        CHECK((hb[0] & 0b111) == 0b101);

        Series pref = str_starts_with(dictionary_encode(p), "/data/");  // 1,0,1
        REQUIRE(pref.valid());
        const std::uint8_t* pb = pref.data<std::uint8_t>();
        CHECK((pb[0] & 0b111) == 0b101);
    }

    TEST_CASE("SIMD substring search matches the scalar find (contains/find)") {
        // Rows long enough to cross a vector block, plus a null, plus needles
        // at varied offsets (start, middle, end, absent, empty).
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"the quick brown fox jumps over the lazy dog",  // 0
             "brownies for everyone in the room today okay", "no match here",
             "xxbrownxx", "", "brown"}));
        Series has = s.str_contains("brown");
        REQUIRE(has.valid());
        CHECK(bit(has, 0) == 1);
        CHECK(bit(has, 1) == 1);
        CHECK(bit(has, 2) == 0);
        CHECK(bit(has, 3) == 1);
        CHECK(bit(has, 4) == 0);
        CHECK(bit(has, 5) == 1);
        // Empty needle contains everywhere
        // (dstd::StringView::find semantics).
        Series empty = s.str_contains("");
        for (std::int64_t i = 0; i < s.length(); ++i) CHECK(bit(empty, i) == 1);

        Series find = s.str_find("brown");
        const std::int64_t* f = find.data<std::int64_t>();
        CHECK(f[0] == 10);
        CHECK(f[1] == 0);
        CHECK(f[2] == -1);
        CHECK(f[3] == 2);
        CHECK(f[4] == -1);
        CHECK(f[5] == 0);
        // Empty needle: first index 0 everywhere (matches scalar s.find("")).
        Series find_empty = s.str_find("");
        const std::int64_t* fe = find_empty.data<std::int64_t>();
        for (std::int64_t i = 0; i < s.length(); ++i) CHECK(fe[i] == 0);
    }

    TEST_CASE("str_like affix routes, general glob, and escapes") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"apple", "apricot", "banana", "grape", "pineapple", "50%_off",
             "a"}));

        // exact (no wildcards, with an escaped literal)
        Series ex = s.str_like("apple");
        CHECK(bit(ex, 0) == 1);
        CHECK(bit(ex, 4) == 0);

        // "text%" -> starts_with
        Series pre = s.str_like("ap%");
        CHECK(bit(pre, 0) == 1);  // apple
        CHECK(bit(pre, 1) == 1);  // apricot
        CHECK(bit(pre, 2) == 0);  // banana
        CHECK(bit(pre, 6) == 0);  // "a" has no "ap" prefix

        // "%text" -> ends_with
        Series suf = s.str_like("%apple");
        CHECK(bit(suf, 0) == 1);  // apple
        CHECK(bit(suf, 4) == 1);  // pineapple
        CHECK(bit(suf, 2) == 0);

        // "%text%" -> contains (SIMD substring)
        Series mid = s.str_like("%an%");
        CHECK(bit(mid, 2) == 1);  // banana
        CHECK(bit(mid, 0) == 0);

        // "_" matches exactly one char
        Series one = s.str_like("a_ple");
        CHECK(bit(one, 0) == 1);  // apple
        CHECK(bit(one, 6) == 0);  // "a" too short

        // general glob: leading %, interior _, literal
        Series gen = s.str_like("%p_le");
        CHECK(bit(gen, 0) == 1);  // apple: ...p p l e -> %p_le
        CHECK(bit(gen, 4) == 1);  // pineapple ends ...pple
        CHECK(bit(gen, 2) == 0);  // banana

        // escaped literal '%' and '_': matches the literal "50%_off"
        Series esc = s.str_like("50\\%\\_off");
        CHECK(bit(esc, 5) == 1);
        CHECK(bit(esc, 0) == 0);

        // a bare "%" matches everything (including empty via the run)
        Series all = s.str_like("%");
        for (std::int64_t i = 0; i < s.length(); ++i) CHECK(bit(all, i) == 1);

        // null rows stay null in the mask
        Series withnull =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"apple", "x"}))
                .str_like("apple");
        REQUIRE(withnull.valid());
        CHECK(bit(withnull, 0) == 1);
        CHECK(bit(withnull, 1) == 0);
    }

    TEST_CASE("string column ops") {
        Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"Read", "reader", "WRITE", "op"}));

        // predicates
        Series ends =
            s.str_ends_with("e");  // Read? no, reader no, WRITE no, op no
        REQUIRE(ends.valid());
        CHECK(bit(ends, 0) == 0);
        Series ends2 =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"cat.h5", "dog.txt", "x.h5"}))
                .str_ends_with(".h5");
        CHECK(bit(ends2, 0) == 1);
        CHECK(bit(ends2, 1) == 0);
        CHECK(bit(ends2, 2) == 1);

        Series rgx = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                         {"abc123", "abc", "abc123x"}))
                         .str_matches("[a-z]+[0-9]+");
        REQUIRE(rgx.valid());
        CHECK(bit(rgx, 0) == 1);  // full match
        CHECK(bit(rgx, 1) == 0);  // no digits
        CHECK(bit(rgx, 2) == 0);  // trailing letter breaks the full match

        // numeric: len_bytes exercises the SIMD path with > lane-count rows
        Series lens = Series::strings(
                          dftu_utils_test::span_of<dstd::StringView>(
                              {"a", "bb", "ccc", "", "de", "fghi", "j", "kk"}))
                          .str_len_bytes();
        REQUIRE(lens.valid());
        CHECK(lens.type() == TypeId::Int64);
        const std::int64_t* lp = lens.data<std::int64_t>();
        CHECK(lp[0] == 1);
        CHECK(lp[1] == 2);
        CHECK(lp[2] == 3);
        CHECK(lp[3] == 0);
        CHECK(lp[5] == 4);
        CHECK(lp[7] == 2);

        Series chars =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"abc", "\xC3\xA9\x63"}))
                .str_len_chars();                   // "abc","ec"
        CHECK(chars.data<std::int64_t>()[0] == 3);
        CHECK(chars.data<std::int64_t>()[1] == 2);  // 3 bytes, 2 codepoints

        // Long mixed ASCII + multibyte string exercises the vectorized counter
        // body: 40 ASCII 'a' + 10 x 2-byte 'e-acute' = 80 bytes, 50 codepoints.
        dstd::String longs(40, 'a');
        for (int k = 0; k < 10; ++k) longs += "\xC3\xA9";
        Series lc =
            Series::strings(dftu_utils_test::span_of<dstd::String>({longs}))
                .str_len_chars();
        CHECK(lc.data<std::int64_t>()[0] == 50);

        // Many short rows: each is counted with one masked vector while the
        // load stays inside the buffer, and the last rows byte by byte.
        dstd::Vector<dstd::String> rows;
        const char* parts[] = {"a", "\xC3\xA9", "\xE6\x97\xA5", "xyz", ""};
        for (int r = 0; r < 500; ++r) {
            dstd::String row;
            for (int k = 0; k < r % 23; ++k) row += parts[(r + k) % 5];
            rows.push_back(row);
        }
        Series many = Series::strings(rows).str_len_chars();
        for (std::size_t r = 0; r < rows.size(); ++r) {
            std::int64_t want = 0;
            for (const char c : rows[r])
                if ((static_cast<unsigned char>(c) & 0xC0) != 0x80) ++want;
            CHECK(many.data<std::int64_t>()[r] == want);
        }

        Series find =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"hello/world", "nope"}))
                .str_find("/");
        CHECK(find.data<std::int64_t>()[0] == 5);
        CHECK(find.data<std::int64_t>()[1] == -1);

        Series hashed =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"POSIX", "read"}))
                .fnv1a();
        CHECK(hashed.type() == TypeId::Uint64);
        CHECK(hashed.data<std::uint64_t>()[0] ==
              dstd::hash::fnv1a_hash(dstd::StringView{"POSIX"}));
        CHECK(hashed.data<std::uint64_t>()[1] ==
              dstd::hash::fnv1a_hash(dstd::StringView{"read"}));

        Series parsed =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>(
                    {"00000000000000ff", "00000000deadbeef", "deadbeef"}))
                .hex64_parse();
        CHECK(parsed.type() == TypeId::Uint64);
        CHECK(parsed.data<std::uint64_t>()[0] == 0xffull);
        CHECK(parsed.data<std::uint64_t>()[1] == 0xdeadbeefull);
        CHECK(parsed.is_null(2));  // not the 16-digit form

        Series formatted = parsed.hex64_format();
        CHECK(formatted.type() == TypeId::String);
        CHECK(formatted.string_at(0) == "00000000000000ff");
        CHECK(formatted.string_at(1) == "00000000deadbeef");
        CHECK(formatted.is_null(2));
        CHECK(formatted.hex64_parse().data<std::uint64_t>()[1] ==
              0xdeadbeefull);
        CHECK(Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                  {"f07c4ebf132e3799"}))
                  .hex64_parse()
                  .hex64_format()
                  .string_at(0) == "f07c4ebf132e3799");

        // transforms
        Series lo = s.to_lowercase();
        CHECK(lo.string_at(0) == "read");
        CHECK(lo.string_at(2) == "write");
        Series up = s.to_uppercase();
        CHECK(up.string_at(1) == "READER");

        Series trimmed =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"  hi  ", "\tx\n", "none"}))
                .str_strip();
        CHECK(trimmed.string_at(0) == "hi");
        CHECK(trimmed.string_at(1) == "x");
        Series ltr = Series::strings(
                         dftu_utils_test::span_of<dstd::StringView>({"  hi  "}))
                         .str_lstrip();
        CHECK(ltr.string_at(0) == "hi  ");
        Series rtr = Series::strings(
                         dftu_utils_test::span_of<dstd::StringView>({"  hi  "}))
                         .str_rstrip();
        CHECK(rtr.string_at(0) == "  hi");

        Series rep = Series::strings(
                         dftu_utils_test::span_of<dstd::StringView>({"a.b.c"}))
                         .str_replace(".", "-");
        CHECK(rep.string_at(0) == "a-b.c");
        Series repa = Series::strings(
                          dftu_utils_test::span_of<dstd::StringView>({"a.b.c"}))
                          .str_replace_all(".", "-");
        CHECK(repa.string_at(0) == "a-b-c");

        Series sl = Series::strings(
                        dftu_utils_test::span_of<dstd::StringView>({"hello"}))
                        .str_slice(1, 3);
        CHECK(sl.string_at(0) == "ell");
        Series sln = Series::strings(
                         dftu_utils_test::span_of<dstd::StringView>({"hello"}))
                         .str_slice(-2, -1);  // from end to end
        CHECK(sln.string_at(0) == "lo");

        Series ps = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                        {"7", "abcd"}))
                        .str_pad_start(3, '*');
        CHECK(ps.string_at(0) == "**7");
        CHECK(ps.string_at(1) == "abcd");  // already >= width
        Series pe =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"7"}))
                .str_pad_end(3, '*');
        CHECK(pe.string_at(0) == "7**");
        Series zf = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                        {"42", "-5"}))
                        .str_zfill(4);
        CHECK(zf.string_at(0) == "0042");
        CHECK(zf.string_at(1) == "-005");  // sign preserved

        // list: split
        Series sp = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                        {"a/b/c", "x"}))
                        .str_split("/");
        REQUIRE(sp.valid());
        CHECK(sp.type() == TypeId::List);
        const std::int32_t* lo2 = sp.offsets();
        CHECK(lo2[0] == 0);
        CHECK(lo2[1] == 3);  // row 0: 3 parts
        CHECK(lo2[2] == 4);  // row 1: 1 part
        Series vals = sp.child(0);
        CHECK(vals.string_at(0) == "a");
        CHECK(vals.string_at(1) == "b");
        CHECK(vals.string_at(2) == "c");
        CHECK(vals.string_at(3) == "x");

        // list: len and get (negative index from the end, short row null)
        Series ln = sp.list_size();
        REQUIRE(ln.valid());
        CHECK(ln.type() == TypeId::Int64);
        CHECK(ln.data<std::int64_t>()[0] == 3);
        CHECK(ln.data<std::int64_t>()[1] == 1);
        Series g1 = sp.list_get(1);
        CHECK(g1.string_at(0) == "b");
        CHECK(g1.is_null(1));
        Series gl = sp.list_get(-1);
        CHECK(gl.string_at(0) == "c");
        CHECK(gl.string_at(1) == "x");

        // regex capture group, null where there is no match
        Series ex = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                        {"a-b", "no", "c-d"}))
                        .str_extract("(\\w)-(\\w)", 2);
        REQUIRE(ex.valid());
        CHECK(ex.string_at(0) == "b");
        CHECK(ex.is_null(1));
        CHECK(ex.string_at(2) == "d");
        CHECK(ex.null_count() == 1);
        Series ex0 =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"a-b"}))
                .str_extract("(\\w)-(\\w)", 0);
        CHECK(ex0.string_at(0) == "a-b");

        Series rr =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                {"open64_17", "none"}))
                .str_regex_replace(R"re((?<op>[a-z]+)64_(\d+))re", "${op}#$2");
        REQUIRE(rr.valid());
        CHECK(rr.string_at(0) == "open#17");
        CHECK(rr.string_at(1) == "none");
        Series slash =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"/a//b///c"}))
                .str_regex_replace("/+", "/");
        CHECK(slash.string_at(0) == "/a/b/c");
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"a"}))
                .str_regex_replace("(", "x")
                .valid());
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"a"}))
                .str_regex_replace("a", "$")
                .valid());
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"a"}))
                .str_regex_replace("a", "$1")
                .valid());
    }

    TEST_CASE("nested list<struct> column (histogram shape)") {
        Series st = histogram_bins();
        REQUIRE(st.valid());
        CHECK(st.type() == TypeId::Struct);
        REQUIRE(st.length() == 3);

        dstd::Vector<std::int32_t> offsets{0, 2,
                                           3};  // row0: bins 0-1, row1: bin 2
        Series hist = Series::list(offsets, std::move(st));
        REQUIRE(hist.valid());
        CHECK(hist.type() == TypeId::List);
        REQUIRE(hist.length() == 2);  // two rows (groups)
    }

    TEST_CASE("take gathers rows of any column type") {
        // Flat reorder with repeats.
        dstd::Vector<std::int64_t> v{10, 20, 30};
        Series g = take(Series::flat_i64(v.data(), 3),
                        dftu_utils_test::span_of<std::int64_t>({2, 0, 0}));
        REQUIRE(g.valid());
        REQUIRE(g.length() == 3);
        CHECK(g.data<std::int64_t>()[0] == 30);
        CHECK(g.data<std::int64_t>()[1] == 10);
        CHECK(g.data<std::int64_t>()[2] == 10);

        // Validity is gathered: pick a valid then a null row.
        dstd::Vector<std::int64_t> w{1, 2, 3, 4};
        std::uint8_t bitmap = 0b0000'0101;  // rows 0, 2 valid
        Series gn = take(Series::flat_i64(w.data(), 4, &bitmap),
                         dftu_utils_test::span_of<std::int64_t>({2, 1}));
        REQUIRE(gn.valid());
        REQUIRE(gn.length() == 2);
        CHECK(gn.data<std::int64_t>()[0] == 3);
        CHECK(gn.null_count() == 1);  // gathered row 1 was invalid

        // Strings.
        Series gs = take(
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"a", "b", "c"})),
            dftu_utils_test::span_of<std::int64_t>({1, 1, 0}));
        REQUIRE(gs.valid());
        CHECK(gs.string_at(0) == "b");
        CHECK(gs.string_at(2) == "a");
    }

    TEST_CASE("agg engine: fused multi-agg + mergeable partials") {
        Series key = io_cats();
        Series dur = io_durs();
        dstd::Vector<const Series*> vals{&dur};
        dstd::Vector<dataframe::AggSpec> specs{
            {dataframe::AggOp::Count, -1, "n"},
            {dataframe::AggOp::Sum, 0, "sum_dur"},
            {dataframe::AggOp::Mean, 0, "mean_dur"},
            {dataframe::AggOp::Max, 0, "max_dur"}};

        // One-shot fused group-by: all four aggregates in a single pass.
        DataFrame one =
            dftu_utils_test::ok(dataframe::group_agg(key, vals, specs, "cat"));
        REQUIRE(one.num_rows() == 2);
        REQUIRE(one.names.size() == 5);
        REQUIRE(dstd::to_strings(one.names) ==
                dstd::Vector<dstd::String>{"cat", "n", "sum_dur", "mean_dur",
                                           "max_dur"});
        // first-seen order: io then cpu; columns are key + specs in order.
        CHECK(one.columns[0].string_at(0) == "io");
        check_io_group_row(one, "one");
        CHECK(one.columns[4].data<std::int64_t>()[0] == 30);  // io max
        CHECK(one.columns[2].data<std::int64_t>()[1] == 20);  // cpu 5+15

        // Mergeable partials: split the rows, accumulate two states, merge -
        // must equal the one-shot result (this is the spill/distributed path).
        Series k1 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"io", "cpu"}));
        dstd::Vector<std::int64_t> d1{10, 5};
        Series c1 = Series::flat_i64(d1.data(), 2);
        Series k2 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"io", "cpu", "io"}));
        dstd::Vector<std::int64_t> d2{20, 15, 30};
        Series c2 = Series::flat_i64(d2.data(), 3);

        auto s1 = merged_partials(specs, k1, c1, k2, c2);
        DataFrame merged = dataframe::agg_finalize(*s1, "cat");
        REQUIRE(merged.num_rows() == 2);
        check_io_group_row(merged, "merged");
        CHECK(merged.columns[4].data<std::int64_t>()[0] == 30);

        // Serialize the merged partial, ship it (round-trip), finalize - must
        // match (the distributed-partial path).
        dstd::String blob = dataframe::agg_serialize(*s1);
        auto s3 = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
        DataFrame rt = dataframe::agg_finalize(*s3, "cat");
        REQUIRE(rt.num_rows() == 2);
        CHECK(rt.columns[0].string_at(0) == "io");
        check_io_group_row(rt, "rt");
    }

    TEST_CASE("agg engine: native multi-key group_by (composite key, typed)") {
        // Two key columns of different types: String "cat" and Int64 "pid".
        // (cat, pid) = (io, 1), (cpu, 1), (io, 2), (cpu, 1), (io, 1)
        Series cat = io_cats();
        dstd::Vector<std::int64_t> pidv{1, 1, 2, 1, 1};
        Series pid = Series::flat_i64(pidv.data(), 5);
        Series dur = io_durs();
        dstd::Vector<const Series*> keys{&cat, &pid};
        dstd::Vector<const Series*> vals{&dur};
        dstd::Vector<dataframe::AggSpec> specs{
            {dataframe::AggOp::Count, -1, "n"},
            {dataframe::AggOp::Sum, 0, "sum_dur"}};

        DataFrame g = dftu_utils_test::ok(dataframe::group_agg(
            keys, vals, specs,
            dftu_utils_test::span_of<dstd::String>({"cat", "pid"})));
        REQUIRE(g.num_rows() == 3);  // (io,1) (cpu,1) (io,2) - first-seen order
        REQUIRE(dstd::to_strings(g.names) ==
                dstd::Vector<dstd::String>{"cat", "pid", "n", "sum_dur"});
        CHECK(g.columns[0].type() == TypeId::String);
        CHECK(g.columns[1].type() == TypeId::Int64);

        auto find = [&](dstd::StringView c, std::int64_t p) -> std::int64_t {
            for (std::int64_t i = 0; i < g.num_rows(); ++i)
                if (g.columns[0].string_at(i) == c &&
                    g.columns[1].data<std::int64_t>()[i] == p)
                    return i;
            FAIL("group not found");
            return -1;
        };
        const std::int64_t io1 = find("io", 1), cpu1 = find("cpu", 1),
                           io2 = find("io", 2);
        CHECK(g.columns[2].data<std::int64_t>()[io1] == 2);    // rows 0,4
        CHECK(g.columns[3].data<std::int64_t>()[io1] == 40);   // 10+30
        CHECK(g.columns[2].data<std::int64_t>()[cpu1] == 2);
        CHECK(g.columns[3].data<std::int64_t>()[cpu1] == 20);  // 5+15
        CHECK(g.columns[2].data<std::int64_t>()[io2] == 1);
        CHECK(g.columns[3].data<std::int64_t>()[io2] == 20);

        // Mergeable partials + serialize round-trip, split across the same
        // composite key.
        Series ck1 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"io", "cpu"}));
        dstd::Vector<std::int64_t> pk1{1, 1};
        Series pid1 = Series::flat_i64(pk1.data(), 2);
        dstd::Vector<std::int64_t> d1{10, 5};
        Series c1 = Series::flat_i64(d1.data(), 2);
        Series ck2 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"io", "cpu", "io"}));
        dstd::Vector<std::int64_t> pk2{2, 1, 1};
        Series pid2 = Series::flat_i64(pk2.data(), 3);
        dstd::Vector<std::int64_t> d2{20, 15, 30};
        Series c2 = Series::flat_i64(d2.data(), 3);

        auto s1 = dataframe::agg_new(specs);
        auto s2 = dataframe::agg_new(specs);
        dstd::Vector<const Series*> keys1{&ck1, &pid1}, keys2{&ck2, &pid2};
        dstd::Vector<const Series*> v1{&c1}, v2{&c2};
        dftu_utils_test::ok(dataframe::agg_accumulate(*s1, keys1, v1));
        dftu_utils_test::ok(dataframe::agg_accumulate(*s2, keys2, v2));
        dstd::String blob = dataframe::agg_serialize(*s2);
        auto s2b = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
        dataframe::agg_merge(*s1, *s2b);
        DataFrame merged = dataframe::agg_finalize(
            *s1, dstd::Vector<dstd::String>{"cat", "pid"});
        REQUIRE(merged.num_rows() == 3);
        const std::int64_t mio1 = [&] {
            for (std::int64_t i = 0; i < merged.num_rows(); ++i)
                if (merged.columns[0].string_at(i) == "io" &&
                    merged.columns[1].data<std::int64_t>()[i] == 1)
                    return i;
            return std::int64_t(-1);
        }();
        REQUIRE(mio1 >= 0);
        CHECK(merged.columns[2].data<std::int64_t>()[mio1] == 2);
        CHECK(merged.columns[3].data<std::int64_t>()[mio1] == 40);
    }

    TEST_CASE("agg engine: moment aggregates match the stats kernels") {
        // Two groups; enough spread per group for skew/kurt to be meaningful.
        Series key = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"a", "b", "a", "b", "a", "b", "a", "b"}));
        dstd::Vector<double> xv{2, 100, 4, 50, 8, 25, 16, 200};
        Series x = Series::flat_f64(xv.data(), 8);
        dstd::Vector<const Series*> vals{&x};
        dstd::Vector<dataframe::AggSpec> specs{
            {dataframe::AggOp::Var, 0, "var"},
            {dataframe::AggOp::Std, 0, "std"},
            {dataframe::AggOp::Skew, 0, "skew"},
            {dataframe::AggOp::Kurt, 0, "kurt"}};
        DataFrame g =
            dftu_utils_test::ok(dataframe::group_agg(key, vals, specs, "k"));
        REQUIRE(g.num_rows() == 2);
        REQUIRE(dstd::to_strings(g.names) ==
                dstd::Vector<dstd::String>{"k", "var", "std", "skew", "kurt"});
        // Reference: the same group's values through the kernels directly.
        dstd::Vector<double> ga{2, 4, 8, 16};  // group "a", first-seen row 0
        Series ca = Series::flat_f64(ga.data(), 4);
        CHECK(g.columns[1].data<double>()[0] ==
              doctest::Approx(dataframe::variance(ca, true)));
        CHECK(g.columns[2].data<double>()[0] ==
              doctest::Approx(dataframe::stddev(ca, true)));
        CHECK(g.columns[3].data<double>()[0] ==
              doctest::Approx(dataframe::skewness(ca)));
        CHECK(g.columns[4].data<double>()[0] ==
              doctest::Approx(dataframe::kurtosis(ca)));

        // Mergeable across a split: partials must equal the one-shot moments.
        Series k1 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a", "b", "a", "b"}));
        dstd::Vector<double> d1{2, 100, 4, 50};
        Series c1 = Series::flat_f64(d1.data(), 4);
        Series k2 = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a", "b", "a", "b"}));
        dstd::Vector<double> d2{8, 25, 16, 200};
        Series c2 = Series::flat_f64(d2.data(), 4);
        auto s1 = merged_partials(specs, k1, c1, k2, c2);
        dstd::String blob = dataframe::agg_serialize(*s1);
        DataFrame m = dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(blob)), "k");
        CHECK(m.columns[1].data<double>()[0] ==
              doctest::Approx(g.columns[1].data<double>()[0]));
        CHECK(m.columns[4].data<double>()[0] ==
              doctest::Approx(g.columns[4].data<double>()[0]));
    }

    TEST_CASE("eval_many: CSE spans outputs, pruner skips unused inputs") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        dstd::Vector<std::int64_t> b{10, 20, 30, 40};
        dstd::Vector<std::int64_t> unused{7, 7, 7, 7};
        Series ca = Series::flat_i64(a.data(), 4);
        Series cb = Series::flat_i64(b.data(), 4);
        Series cu = Series::flat_i64(unused.data(), 4);
        dstd::Vector<const Series*> in{&ca, &cb,
                                       &cu};  // col 2 is never referenced

        dataframe::Expr sum_ab = dataframe::expr_binary(
            dataframe::BinaryOp::Add, dataframe::expr_col(0),
            dataframe::expr_col(1));
        dataframe::Expr twice =
            dataframe::expr_binary(dataframe::BinaryOp::Mul, sum_ab,
                                   dataframe::expr_lit(std::int64_t{2}));
        // Two outputs sharing `a+b`; the shared node is computed once (CSE).
        dstd::Vector<dataframe::Series> outs = dftu_utils_test::eval_many_ok(
            dftu_utils_test::span_of<dftracer::utils::dataframe::Expr>(
                {sum_ab, twice}),
            in);
        REQUIRE(outs.size() == 2);
        REQUIRE(outs[0].length() == 4);
        CHECK(outs[0].data<std::int64_t>()[0] == 11);
        CHECK(outs[0].data<std::int64_t>()[3] == 44);
        CHECK(outs[1].data<std::int64_t>()[0] == 22);
        CHECK(outs[1].data<std::int64_t>()[3] == 88);
    }

    TEST_CASE("group_agg_expr: aggregates over expressions with shared CSE") {
        Series key = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"x", "y", "x", "y", "x"}));
        dstd::Vector<std::int64_t> a{1, 2, 3, 4, 5};
        dstd::Vector<std::int64_t> b{10, 20, 30, 40, 50};
        Series ca = Series::flat_i64(a.data(), 5);
        Series cb = Series::flat_i64(b.data(), 5);
        dstd::Vector<const Series*> in{&key, &ca, &cb};

        dataframe::Expr keyx = dataframe::expr_col(0);
        dataframe::Expr ab = dataframe::expr_binary(dataframe::BinaryOp::Add,
                                                    dataframe::expr_col(1),
                                                    dataframe::expr_col(2));
        // Ergonomic builders; sum(a+b) and mean(a+b) share `ab` -> one
        // FieldStat via node-dedup + CSE.
        dstd::Vector<dataframe::AggExprSpec> specs{
            dataframe::agg_count("n"), dataframe::agg_sum(ab).as("sum_ab"),
            dataframe::agg_mean(ab).as("mean_ab")};
        DataFrame out = dftu_utils_test::ok(
            dataframe::group_agg_expr(keyx, specs, in, "k"));
        REQUIRE(out.num_rows() == 2);
        REQUIRE(dstd::to_strings(out.names) ==
                dstd::Vector<dstd::String>{"k", "n", "sum_ab", "mean_ab"});
        // group "x": rows 0,2,4 -> (a+b) = 11,33,55; sum=99, mean=33, n=3.
        CHECK(out.columns[0].string_at(0) == "x");
        CHECK(out.columns[1].data<std::int64_t>()[0] == 3);
        CHECK(out.columns[2].data<std::int64_t>()[0] == 99);
        CHECK(out.columns[3].data<double>()[0] == doctest::Approx(33.0));
        // group "y": rows 1,3 -> 22,44; sum=66, mean=33, n=2.
        CHECK(out.columns[1].data<std::int64_t>()[1] == 2);
        CHECK(out.columns[2].data<std::int64_t>()[1] == 66);
    }

    TEST_CASE(
        "group_agg_expr C ABI: builders + dftu_dataframe_group_agg_expr") {
        Series key = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"x", "y", "x"}));
        dstd::Vector<std::int64_t> a{1, 2, 3};
        dstd::Vector<std::int64_t> b{10, 20, 30};
        Series ca = Series::flat_i64(a.data(), 3);
        Series cb = Series::flat_i64(b.data(), 3);
        const dftu_series* in[3] = {key.handle(), ca.handle(), cb.handle()};

        dftu_expr* kexpr = dftu_expr_col(0);  // bare string key column
        dftu_expr* c1 = dftu_expr_col(1);
        dftu_expr* c2 = dftu_expr_col(2);
        dftu_expr* ab = dftu_expr_binary(0 /*add*/, c1, c2);
        dftu_agg_spec specs[2] = {dftu_agg_count("n"),
                                  dftu_agg_sum(ab, "sum_ab")};

        dftu_series* outk = nullptr;
        dftu_series* outv[2] = {nullptr, nullptr};
        std::int32_t w =
            dftu_dataframe_group_agg_expr(kexpr, specs, 2, in, 3, &outk, outv);
        REQUIRE(w == 2);
        Series rk{outk};
        Series rn{outv[0]};
        Series rs{outv[1]};
        // x: rows 0,2 -> a+b = 11,33; sum=44, n=2.
        CHECK(rk.string_at(0) == "x");
        CHECK(rn.data<std::int64_t>()[0] == 2);
        CHECK(rs.data<std::int64_t>()[0] == 44);

        dftu_expr_free(kexpr);
        dftu_expr_free(c1);
        dftu_expr_free(c2);
        dftu_expr_free(ab);
    }

    TEST_CASE("field_stat_reduce: SIMD batch reduction matches scalar") {
        // Large enough to cross several SIMD lanes plus a scalar tail.
        const std::int64_t n = 4099;
        dstd::Vector<double> fv(static_cast<std::size_t>(n));
        dstd::Vector<std::int64_t> iv(static_cast<std::size_t>(n));
        for (std::int64_t k = 0; k < n; ++k) {
            fv[static_cast<std::size_t>(k)] =
                static_cast<double>((k * 7) % 13) - 3.0 +
                0.25 * static_cast<double>(k % 5);
            iv[static_cast<std::size_t>(k)] = (k * 1000003) % 900000 - 450000;
        }
        // Float64: SIMD reduce vs scalar add must agree on every atom.
        Series fc = Series::flat_f64(fv.data(), n);
        dataframe::FieldStat simd = dataframe::field_stat_reduce(fc);
        dataframe::FieldStat ref;
        for (double x : fv) ref.add(x);
        CHECK(simd.n == ref.n);
        CHECK(simd.sum == doctest::Approx(ref.sum));
        CHECK(simd.sumsq() == doctest::Approx(ref.sumsq()));
        CHECK(simd.min == doctest::Approx(ref.min));
        CHECK(simd.max == doctest::Approx(ref.max));
        CHECK(simd.variance(true) == doctest::Approx(ref.variance(true)));
        CHECK(simd.skewness() == doctest::Approx(ref.skewness()));
        CHECK(simd.kurtosis() == doctest::Approx(ref.kurtosis()));

        // Int64: exact integer sum/min/max preserved through the SIMD path.
        Series ic = Series::flat_i64(iv.data(), n);
        dataframe::FieldStat isimd = dataframe::field_stat_reduce(ic);
        dataframe::FieldStat iref;
        for (std::int64_t x : iv) iref.add(x);
        CHECK(isimd.n == iref.n);
        CHECK(isimd.domain == dataframe::FieldStatDomain::I64);
        CHECK(isimd.esum == iref.esum);
        CHECK(isimd.emin == iref.emin);
        CHECK(isimd.emax == iref.emax);
        CHECK(isimd.sumsq() == doctest::Approx(iref.sumsq()));

        // A sub-range reduces only that slice.
        dataframe::FieldStat part = dataframe::field_stat_reduce(fc, 10, 20);
        dataframe::FieldStat pref;
        for (std::int64_t k = 10; k < 20; ++k)
            pref.add(fv[static_cast<std::size_t>(k)]);
        CHECK(part.n == 10);
        CHECK(part.sum == doctest::Approx(pref.sum));
    }

    TEST_CASE("agg engine: chunked group_agg matches over a large input") {
        const std::int64_t n = 200000;  // > AGG_GRAIN, exercises chunk + merge
        dstd::Vector<dstd::String> ks(static_cast<std::size_t>(n));
        dstd::Vector<std::int64_t> dv(static_cast<std::size_t>(n));
        std::int64_t sum_a = 0, sum_b = 0, cnt_a = 0, cnt_b = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            bool a = (i % 2) == 0;
            ks[static_cast<std::size_t>(i)] = a ? "a" : "b";
            dv[static_cast<std::size_t>(i)] = i;
            if (a) {
                sum_a += i;
                cnt_a++;
            } else {
                sum_b += i;
                cnt_b++;
            }
        }
        Series key = Series::strings(ks);
        Series dur = Series::flat_i64(dv.data(), n);
        dstd::Vector<const Series*> vals{&dur};
        DataFrame g = dftu_utils_test::ok(
            dataframe::group_agg(key, vals,
                                 {{dataframe::AggOp::Count, -1, "n"},
                                  {dataframe::AggOp::Sum, 0, "s"}},
                                 "cat"));
        REQUIRE(g.num_rows() == 2);
        // first-seen order: a then b
        CHECK(g.columns[0].string_at(0) == "a");
        CHECK(g.columns[1].data<std::int64_t>()[0] == cnt_a);
        CHECK(g.columns[2].data<std::int64_t>()[0] == sum_a);
        CHECK(g.columns[1].data<std::int64_t>()[1] == cnt_b);
        CHECK(g.columns[2].data<std::int64_t>()[1] == sum_b);
    }

    TEST_CASE("expr engine: compile + fused eval (types, CSE, prim, compare)") {
        dstd::Vector<std::int64_t> av{1, 2, 3, 4};
        dstd::Vector<std::int64_t> bv{10, 20, 30, 40};
        Series a = Series::flat_i64(av.data(), 4);
        Series b = Series::flat_i64(bv.data(), 4);
        dstd::Vector<const Series*> in{&a, &b};

        // (a + b) * 2  -> int arithmetic, scalar op
        dataframe::Expr e = dataframe::expr_binary(
            dataframe::BinaryOp::Mul,
            dataframe::expr_binary(dataframe::BinaryOp::Add,
                                   dataframe::expr_col(0),
                                   dataframe::expr_col(1)),
            dataframe::expr_lit(std::int64_t{2}));
        Series r = dftu_utils_test::eval_ok(e, in);
        CHECK(r.type() == TypeId::Int64);
        CHECK(r.data<std::int64_t>()[0] == 22);
        CHECK(r.data<std::int64_t>()[3] == 88);

        // a / 2  promotes to float
        Series rf = dftu_utils_test::eval_ok(
            dataframe::expr_binary(dataframe::BinaryOp::Div,
                                   dataframe::expr_col(0),
                                   dataframe::expr_lit(std::int64_t{2})),
            in);
        CHECK(rf.type() == TypeId::Float64);
        CHECK(rf.data<double>()[3] == doctest::Approx(2.0));

        // CSE: (a+b) reused - the compiled program shares one add slot, so the
        // result of (a+b)+(a+b) is 2*(a+b).
        dataframe::Expr sum = dataframe::expr_binary(dataframe::BinaryOp::Add,
                                                     dataframe::expr_col(0),
                                                     dataframe::expr_col(1));
        Series cse = dftu_utils_test::eval_ok(
            dataframe::expr_binary(dataframe::BinaryOp::Add, sum, sum), in);
        CHECK(cse.data<std::int64_t>()[0] == 22);  // (1+10)*2

        // comparison -> bool
        Series mask = dftu_utils_test::eval_ok(
            dataframe::expr_cmp(
                dataframe::CmpOp::Gt, dataframe::expr_col(1),
                dftracer::utils::dataframe::to_scalar<std::int64_t>(25)),
            in);
        CHECK(mask.type() == TypeId::Bool);
        const std::uint8_t* mb = mask.data<std::uint8_t>();
        CHECK(((mb[0] >> 0) & 1) == 0);  // 10 > 25 false
        CHECK(((mb[0] >> 2) & 1) == 1);  // 30 > 25 true
    }

    TEST_CASE("column slice is a zero-copy view into the parent buffer") {
        dstd::Vector<std::int64_t> v{10, 11, 12, 13, 14, 15, 16, 17};
        Series c = Series::flat_i64(v.data(), 8);
        Series s = c.slice(2, 3);  // rows 12,13,14
        REQUIRE(s.valid());
        REQUIRE(s.length() == 3);
        CHECK(s.data<std::int64_t>()[0] == 12);
        CHECK(s.data<std::int64_t>()[2] == 14);
        // shares the parent's memory: the slice points 2 elements in.
        CHECK(s.data<std::int64_t>() == c.data<std::int64_t>() + 2);
        Series doubled = dataframe::add(s, s);
        CHECK(doubled.data<std::int64_t>()[0] == 24);
    }

    TEST_CASE("batch take/filter/slice apply across every column") {
        DataFrame b = test_types::frame(
            {"name", "count"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"a", "b", "c", "d"})));
        dstd::Vector<std::int64_t> cnt{10, 20, 30, 40};
        b.columns.push_back(Series::flat_i64(cnt.data(), 4));

        DataFrame t = take(b, dftu_utils_test::span_of<std::int64_t>({3, 1}));
        REQUIRE(t.num_rows() == 2);
        CHECK(t.columns[0].string_at(0) == "d");
        CHECK(t.columns[1].data<std::int64_t>()[1] == 20);

        DataFrame s = slice(b, 1, 2);  // rows b, c
        REQUIRE(s.num_rows() == 2);
        CHECK(s.columns[0].string_at(0) == "b");
        CHECK(s.columns[1].data<std::int64_t>()[1] == 30);

        Series mask = gt(b.columns[1], std::int64_t(15));  // count > 15
        DataFrame f = filter(b, mask);
        REQUIRE(f.num_rows() == 3);
        CHECK(f.columns[0].string_at(0) == "b");
        CHECK(f.columns[1].data<std::int64_t>()[2] == 40);
    }

    TEST_CASE(
        "frame ops: select/rename/with_column zero-copy, argsort/sort_by") {
        DataFrame b = test_types::frame(
            {"name", "count"},
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"a", "b", "c"})));
        dstd::Vector<std::int64_t> cnt{30, 10, 20};
        b.columns.push_back(Series::flat_i64(cnt.data(), 3));

        // select projects, sharing the underlying buffers (no copy).
        DataFrame proj = dftu_utils_test::ok(
            select(b, dftu_utils_test::span_of<dstd::String>({"count"})));
        REQUIRE(proj.num_columns() == 1);
        CHECK(proj.names[0] == "count");
        CHECK(proj.columns[0].data<std::int64_t>() ==
              b.columns[1].data<std::int64_t>());  // same buffer pointer

        DataFrame rn = dftu_utils_test::ok(
            rename(b, dftu_utils_test::span_of<dstd::String>({"key", "n"})));
        CHECK(rn.names[0] == "key");
        CHECK(rn.names[1] == "n");
        CHECK(rn.num_rows() == 3);

        dstd::Vector<std::int64_t> extra{1, 2, 3};
        dstd::Result<DataFrame> wc_result =
            with_column(b, "id", Series::flat_i64(extra.data(), 3));
        REQUIRE(wc_result);
        DataFrame wc = std::move(*wc_result);
        REQUIRE(wc.num_columns() == 3);
        CHECK(wc.names[2] == "id");

        // argsort of {30,10,20} ascending -> [1,2,0]; sort_by orders every col.
        Series ord = argsort(b.columns[1], false);
        REQUIRE(ord.length() == 3);
        CHECK(ord.data<std::int64_t>()[0] == 1);
        CHECK(ord.data<std::int64_t>()[1] == 2);
        CHECK(ord.data<std::int64_t>()[2] == 0);

        DataFrame asc = dftu_utils_test::ok(sort_by(b, "count", false));
        CHECK(asc.columns[1].data<std::int64_t>()[0] == 10);
        CHECK(asc.columns[0].string_at(0) == "b");
        DataFrame desc = dftu_utils_test::ok(sort_by(b, "count", true));
        CHECK(desc.columns[1].data<std::int64_t>()[0] == 30);
        CHECK(desc.columns[0].string_at(0) == "a");
    }

    TEST_CASE("argsort SIMD fast path matches scalar across types") {
        // Float with negatives exercises the order-preserving bit transform.
        dstd::Vector<double> f{3.5, -1.0, -2.5, 0.0, 2.5};
        Series fo = argsort(Series::flat_f64(f.data(), 5), false);
        const std::int64_t* p = fo.data<std::int64_t>();
        CHECK(p[0] == 2);  // -2.5
        CHECK(p[1] == 1);  // -1.0
        CHECK(p[2] == 3);  // 0.0
        CHECK(p[3] == 4);  // 2.5
        CHECK(p[4] == 0);  // 3.5

        // Signed int32, descending.
        dstd::Vector<std::int32_t> vi{-5, 10, 3, 10, -5};
        Series io = argsort(Series::flat(TypeId::Int32, vi.data(), 5), true);
        const std::int64_t* q = io.data<std::int64_t>();
        CHECK(q[0] == 1);  // 10 (first)
        CHECK(q[1] == 3);  // 10 (ties keep ascending index -> stable)
        CHECK(q[2] == 2);  // 3

        // Equal keys stay stable ascending (SIMD packs the index in low bits).
        dstd::Vector<std::int64_t> eq{7, 7, 7};
        Series eo = argsort(Series::flat_i64(eq.data(), 3), false);
        CHECK(eo.data<std::int64_t>()[0] == 0);
        CHECK(eo.data<std::int64_t>()[1] == 1);
        CHECK(eo.data<std::int64_t>()[2] == 2);

        // String falls back to the scalar path.
        Series so =
            argsort(Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                        {"banana", "apple", "cherry"})),
                    false);
        const std::int64_t* s = so.data<std::int64_t>();
        CHECK(s[0] == 1);  // apple
        CHECK(s[1] == 0);  // banana
        CHECK(s[2] == 2);  // cherry
    }

    // The degenerate ends of every ordering op. highway's vector sort is
    // skipped on some targets (every SVE one), and its heap fallback loops
    // forever on an empty range and runs past the end when it is asked for as
    // many keys as it was given, so each of these hung or corrupted there
    // while returning at once everywhere else.
    TEST_CASE("ordering ops at their degenerate ends") {
        dstd::Vector<std::int64_t> vals{5, 3, 9, 1, 7};
        for (std::int64_t n = 0; n <= 5; ++n) {
            const Series v = Series::flat_i64(n ? vals.data() : nullptr, n);
            REQUIRE(v.length() == n);
            CHECK(argsort(v, false).length() == n);
            CHECK(argsort(v, true).length() == n);
            CHECK(v.sort().length() == n);
            CHECK(dataframe::unique(v).length() <= n);
            CHECK(dataframe::nunique(v) <= n);
            for (std::int64_t k = 0; k <= n + 1; ++k) {
                const std::int64_t want = std::min(k, n);
                CHECK(dataframe::topk_indices(v, k, true).length() == want);
                CHECK(dataframe::topk_indices(v, k, false).length() == want);
            }
        }
        // The values, not just the lengths: the largest two of the five.
        const Series five = Series::flat_i64(vals.data(), 5);
        const Series top2 = dataframe::topk_indices(five, 2, true);
        REQUIRE(top2.length() == 2);
        CHECK(vals[static_cast<std::size_t>(top2.data<std::int64_t>()[0])] ==
              9);
        CHECK(vals[static_cast<std::size_t>(top2.data<std::int64_t>()[1])] ==
              7);
    }

    TEST_CASE("stats: rank / rolling / cummax / cummin / moments") {
        // rank (average ties): sorted 1,1,2,3 -> ranks by original index.
        dstd::Vector<std::int64_t> rv{3, 1, 2, 1};
        Series rk = dataframe::rank(Series::flat_i64(rv.data(), 4),
                                    dataframe::RankMethod::Average, false);
        REQUIRE(rk.type() == TypeId::Float64);
        const double* rp = rk.data<double>();
        CHECK(rp[0] == doctest::Approx(4.0));
        CHECK(rp[1] == doctest::Approx(1.5));
        CHECK(rp[2] == doctest::Approx(3.0));
        CHECK(rp[3] == doctest::Approx(1.5));

        Series rd = dataframe::rank(Series::flat_i64(rv.data(), 4),
                                    dataframe::RankMethod::Dense, false);
        CHECK(rd.data<double>()[0] ==
              doctest::Approx(3.0));  // 3 is 3rd distinct

        // rolling window 3 over 1..5.
        dstd::Vector<std::int64_t> wv{1, 2, 3, 4, 5};
        Series rs = dataframe::rolling(Series::flat_i64(wv.data(), 5), 3,
                                       dataframe::RollingOp::Sum);
        REQUIRE(rs.length() == 5);
        CHECK(rs.is_null(0));
        CHECK(rs.is_null(1));
        CHECK(rs.data<double>()[2] == doctest::Approx(6.0));
        CHECK(rs.data<double>()[4] == doctest::Approx(12.0));
        Series rmax = dataframe::rolling(Series::flat_i64(wv.data(), 5), 3,
                                         dataframe::RollingOp::Max);
        CHECK(rmax.data<double>()[4] == doctest::Approx(5.0));
        Series rmean = dataframe::rolling(Series::flat_i64(wv.data(), 5), 3,
                                          dataframe::RollingOp::Mean);
        CHECK(rmean.data<double>()[3] == doctest::Approx(3.0));

        // cummax / cummin.
        dstd::Vector<std::int64_t> cv{3, 1, 4, 1, 5};
        Series cmx = dataframe::cummax(Series::flat_i64(cv.data(), 5));
        CHECK(cmx.data<std::int64_t>()[1] == 3);
        CHECK(cmx.data<std::int64_t>()[4] == 5);
        Series cmn = dataframe::cummin(Series::flat_i64(cv.data(), 5));
        CHECK(cmn.data<std::int64_t>()[4] == 1);

        // SIMD moments: a symmetric set has ~zero skew; kurtosis is finite.
        dstd::Vector<double> sym{1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        Series sc = Series::flat_f64(sym.data(), 10);
        CHECK(dataframe::skewness(sc) == doctest::Approx(0.0).epsilon(1e-9));
        CHECK(dataframe::variance(sc, false) ==
              doctest::Approx(8.25));  // population
    }

    TEST_CASE("stats: quantile/median/variance/skew/nunique/unique") {
        dstd::Vector<std::int64_t> v{1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        Series c = Series::flat_i64(v.data(), 10);
        CHECK(dataframe::median(c) == doctest::Approx(5.5));
        CHECK(dataframe::quantile(c, 0.0) == doctest::Approx(1.0));
        CHECK(dataframe::quantile(c, 1.0) == doctest::Approx(10.0));
        CHECK(dataframe::quantile(c, 0.25) == doctest::Approx(3.25));
        // sample variance of 1..10 is 9.1666...
        CHECK(dataframe::variance(c, true) ==
              doctest::Approx(9.16666).epsilon(0.001));
        CHECK(dataframe::stddev(c, true) ==
              doctest::Approx(3.02765).epsilon(0.001));

        dstd::Vector<std::int64_t> d{3, 1, 3, 2, 1, 3};
        Series dc = Series::flat_i64(d.data(), 6);
        CHECK(dataframe::nunique(dc) == 3);
        Series u = dataframe::unique(dc);
        REQUIRE(u.length() == 3);
        CHECK(u.data<std::int64_t>()[0] == 1);
        CHECK(u.data<std::int64_t>()[1] == 2);
        CHECK(u.data<std::int64_t>()[2] == 3);
    }

    TEST_CASE("quantile: interpolation keywords and NaN above every number") {
        dstd::Vector<std::int64_t> v{1, 2, 3, 4};
        Series c = Series::flat_i64(v.data(), 4);
        CHECK(dataframe::quantile(c, 0.4, Interpolation::Linear) ==
              doctest::Approx(2.2));
        CHECK(dataframe::quantile(c, 0.4, Interpolation::Nearest) == 2.0);
        CHECK(dataframe::quantile(c, 0.4, Interpolation::Lower) == 2.0);
        CHECK(dataframe::quantile(c, 0.4, Interpolation::Higher) == 3.0);
        CHECK(dataframe::quantile(c, 0.4, Interpolation::Midpoint) == 2.5);

        const double nan = std::numeric_limits<double>::quiet_NaN();
        dstd::Vector<double> f{1.5, nan, -2.5};
        Series fc = Series::flat_f64(f.data(), 3);
        CHECK(dataframe::quantile(fc, 0.5) == 1.5);
        CHECK(std::isnan(dataframe::quantile(fc, 1.0)));
        CHECK(dataframe::quantile(fc, 0.0) == -2.5);

        // numpy's lerp from the nearer end: [1, inf] at 0.95 is inf - inf.
        const double inf = std::numeric_limits<double>::infinity();
        dstd::Vector<double> edge{1.0, inf};
        Series ec = Series::flat_f64(edge.data(), 2);
        CHECK(std::isnan(dataframe::quantile(ec, 0.95)));
        CHECK(dataframe::quantile(ec, 0.25) == inf);
        // The median is the mean of the two middle values, as numpy's.
        CHECK(dataframe::median(ec) == inf);
        dstd::Vector<double> wide{-1e308, 1e308};
        CHECK(dataframe::median(Series::flat_f64(wide.data(), 2)) == 0.0);
        // pandas' group quantile: a + (b - a) * t, and a at a whole rank.
        dstd::Vector<double> g{1.0, inf};
        CHECK(dataframe::quantile_of(g, 0.95, Interpolation::Linear, true,
                                     dataframe::QuantileForm::PandasGroup) ==
              inf);
        dstd::Vector<double> g0{1.0, inf};
        CHECK(dataframe::quantile_of(g0, 0.0, Interpolation::Linear, true,
                                     dataframe::QuantileForm::PandasGroup) ==
              1.0);
    }

    TEST_CASE("exp/log/sign/clip follow IEEE on zero, negatives, inf and NaN") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        // Wide enough that vector lanes and the scalar tail both see specials.
        dstd::Vector<double> x{0.0,   -1.0,   inf, -inf,  nan,
                               710.0, -800.0, 2.0, 1e308, 1e-320};
        const auto n = static_cast<std::int64_t>(x.size());
        Series c = Series::flat_f64(x.data(), n);
        Series lg = dataframe::log(c);
        Series ex = dataframe::exp(c);
        Series sg = dataframe::sign(c);
        const double* l = lg.data<double>();
        const double* e = ex.data<double>();
        const double* g = sg.data<double>();
        CHECK(l[0] == -inf);
        CHECK(std::isnan(l[1]));
        CHECK(l[2] == inf);
        CHECK(std::isnan(l[3]));
        CHECK(std::isnan(l[4]));
        CHECK(l[7] == doctest::Approx(std::log(2.0)));
        CHECK(l[9] == doctest::Approx(std::log(1e-320)));
        CHECK(e[0] == 1.0);
        CHECK(e[2] == inf);
        CHECK(e[3] == 0.0);
        CHECK(std::isnan(e[4]));
        CHECK(e[5] == inf);
        CHECK(e[6] == 0.0);
        CHECK(g[0] == 0.0);
        CHECK(g[1] == -1.0);
        CHECK(g[2] == 1.0);
        CHECK(g[3] == -1.0);
        CHECK(std::isnan(g[4]));

        dstd::Vector<double> k{1.5, nan, -2.5, 3.0};
        Series kc = Series::flat_f64(k.data(), 4);
        const dftu_scalar lo = to_scalar(-1.0);
        const dftu_scalar hi = to_scalar(2.0);
        Series clipped = dataframe::clip(kc, lo, hi);
        const double* p = clipped.data<double>();
        CHECK(p[0] == 1.5);
        CHECK(std::isnan(p[1]));
        CHECK(p[2] == -1.0);
        CHECK(p[3] == 2.0);
        Series ignored = dataframe::clip(kc, to_scalar(nan), hi);
        CHECK(ignored.data<double>()[2] == -2.5);
        CHECK(ignored.data<double>()[3] == 2.0);
    }

    TEST_CASE("quantile: the selection path ranks a NaN of either sign last") {
        dataframe::install_runtime_parallel_backend();
        constexpr std::int64_t N = 300000;
        dstd::Vector<double> f(static_cast<std::size_t>(N));
        for (std::int64_t i = 0; i < N; ++i)
            f[static_cast<std::size_t>(i)] = static_cast<double>(i);
        f[5] = std::bit_cast<double>(std::uint64_t{0xFFF8000000000000ULL});
        Series fc = Series::flat_f64(f.data(), N);
        CHECK(dataframe::median(fc) == 150000.5);
        f[5] = std::numeric_limits<double>::quiet_NaN();
        CHECK(dataframe::median(Series::flat_f64(f.data(), N)) == 150000.5);
        CHECK(std::isnan(dataframe::quantile(fc, 1.0)));
        CHECK(dataframe::quantile(fc, 0.0) == 0.0);

        // Another width reaches the selection through the double copy.
        dstd::Vector<std::int32_t> w(static_cast<std::size_t>(N));
        for (std::int64_t i = 0; i < N; ++i)
            w[static_cast<std::size_t>(i)] =
                static_cast<std::int32_t>((i * 7919) % N);
        Series wc = Series::flat(TypeId::Int32, w.data(), N);
        CHECK(dataframe::median(wc) == 149999.5);
        CHECK(dataframe::quantile(wc, 0.25) == doctest::Approx(74999.75));
    }

    TEST_CASE("quantile: NaN q gives NaN") {
        dstd::Vector<std::int64_t> v{1, 2, 3, 4};
        Series c = Series::flat_i64(v.data(), 4);
        CHECK(std::isnan(
            dataframe::quantile(c, std::numeric_limits<double>::quiet_NaN())));
        CHECK(std::isnan(
            dataframe::quantile(c, std::numeric_limits<double>::quiet_NaN(),
                                Interpolation::Nearest)));
    }

    TEST_CASE("exp/log: one bad value in any position and any length is IEEE") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        const double specials[] = {0.0, -1.0, inf, -inf, nan, 710.0, -800.0};
        auto same = [](double got, double want) {
            if (std::isnan(want)) return std::isnan(got);
            if (std::isinf(want) || want == 0.0) return got == want;
            return std::fabs(got - want) <= 1e-13 * std::fabs(want);
        };
        // Lengths below one group of four vectors, a whole group and a group
        // plus a tail, for any vector width.
        for (std::int64_t n = 1; n <= 130; ++n) {
            for (std::int64_t at = 0; at < n; ++at) {
                for (const double bad : specials) {
                    dstd::Vector<double> x(static_cast<std::size_t>(n));
                    for (std::int64_t i = 0; i < n; ++i)
                        x[static_cast<std::size_t>(i)] =
                            0.25 + 0.01 * static_cast<double>(i);
                    x[static_cast<std::size_t>(at)] = bad;
                    Series c = Series::flat_f64(x.data(), n);
                    Series ex = dataframe::exp(c);
                    Series lg = dataframe::log(c);
                    std::int64_t wrong = -1;
                    for (std::int64_t i = 0; i < n && wrong < 0; ++i) {
                        const double v = x[static_cast<std::size_t>(i)];
                        if (!same(ex.data<double>()[i], std::exp(v)) ||
                            !same(lg.data<double>()[i], std::log(v)))
                            wrong = i;
                    }
                    CAPTURE(n);
                    CAPTURE(at);
                    CAPTURE(bad);
                    CHECK(wrong == -1);
                }
            }
        }
    }

    TEST_CASE("clip: an infinite or out-of-range bound saturates on integers") {
        const double inf = std::numeric_limits<double>::infinity();
        const std::int64_t i64min = std::numeric_limits<std::int64_t>::min();
        const std::int64_t i64max = std::numeric_limits<std::int64_t>::max();
        dstd::Vector<std::int64_t> v{-5, 0, 7, i64min, i64max};
        Series c = Series::flat_i64(v.data(), 5);
        Series lower_only = dataframe::clip(c, to_scalar(2.0), to_scalar(inf));
        const std::int64_t* a = lower_only.data<std::int64_t>();
        CHECK(a[0] == 2);
        CHECK(a[2] == 7);
        CHECK(a[3] == 2);
        CHECK(a[4] == i64max);
        Series upper_only = dataframe::clip(c, to_scalar(-inf), to_scalar(1.0));
        const std::int64_t* b = upper_only.data<std::int64_t>();
        CHECK(b[0] == -5);
        CHECK(b[2] == 1);
        CHECK(b[3] == i64min);
        CHECK(b[4] == 1);
        Series both = dataframe::clip(c, to_scalar(-inf), to_scalar(inf));
        CHECK(both.data<std::int64_t>()[3] == i64min);
        CHECK(both.data<std::int64_t>()[4] == i64max);

        dstd::Vector<std::int32_t> w{-5, 0, 7};
        Series wc = Series::flat(TypeId::Int32, w.data(), 3);
        Series w_lower = dataframe::clip(wc, to_scalar(1.0), to_scalar(inf));
        CHECK(w_lower.data<std::int32_t>()[0] == 1);
        CHECK(w_lower.data<std::int32_t>()[2] == 7);
        Series w_wide = dataframe::clip(wc, to_scalar(-1e30), to_scalar(1e30));
        CHECK(w_wide.data<std::int32_t>()[0] == -5);
        CHECK(w_wide.data<std::int32_t>()[2] == 7);

        const std::uint64_t u64max = std::numeric_limits<std::uint64_t>::max();
        dstd::Vector<std::uint64_t> u{0, 5, u64max};
        Series uc = Series::flat(TypeId::Uint64, u.data(), 3);
        Series u_lower = dataframe::clip(uc, to_scalar(3.0), to_scalar(inf));
        CHECK(u_lower.data<std::uint64_t>()[0] == 3);
        CHECK(u_lower.data<std::uint64_t>()[2] == u64max);
        Series u_upper = dataframe::clip(uc, to_scalar(-inf), to_scalar(4.0));
        CHECK(u_upper.data<std::uint64_t>()[1] == 4);
        CHECK(u_upper.data<std::uint64_t>()[0] == 0);
        Series u_both = dataframe::clip(uc, to_scalar(-inf), to_scalar(inf));
        CHECK(u_both.data<std::uint64_t>()[2] == u64max);
    }

    TEST_CASE("median and quantile read a CONSTANT column in place") {
        const std::int64_t seven = 7;
        Series one = Series::flat_i64(&seven, 1);
        auto* c = new dftu_series(*one.handle());
        c->encoding = Encoding::Constant;
        c->length = 5;
        Series constant{c};
        REQUIRE(constant.encoding() == Encoding::Constant);
        CHECK(constant.median() == 7.0);
        CHECK(dataframe::quantile(constant, 0.3) == 7.0);
    }

    TEST_CASE("an empty column has no min or max and a NaN mean and spread") {
        dstd::Vector<std::int64_t> nothing;
        Series empty = Series::flat_i64(nothing.data(), 0);
        CHECK(dftu_utils_test::ok(empty.min()).tag() == DFTU_SCALAR_TAG_NULL);
        CHECK(dftu_utils_test::ok(empty.max()).tag() == DFTU_SCALAR_TAG_NULL);
        CHECK(scalar_value<std::int64_t>(dftu_utils_test::ok(empty.sum())) ==
              0);
        CHECK(std::isnan(dftu_utils_test::ok(empty.mean())));
        CHECK(std::isnan(empty.median()));
        CHECK(std::isnan(empty.variance(true)));
        CHECK(std::isnan(empty.variance(false)));
        CHECK(std::isnan(empty.stddev(true)));

        // All null: no valid row either.
        dstd::Vector<std::int64_t> v{1, 2};
        const std::uint8_t none = 0;
        Series nulls = Series::flat_i64(v.data(), 2, &none);
        CHECK(dftu_utils_test::ok(nulls.min()).tag() == DFTU_SCALAR_TAG_NULL);

        dstd::Vector<std::int64_t> one{4};
        Series single = Series::flat_i64(one.data(), 1);
        CHECK(std::isnan(single.variance(true)));
        CHECK(single.variance(false) == 0.0);
        CHECK(dftu_utils_test::ok(single.min()).tag() == DFTU_SCALAR_TAG_I64);

        // The refusal of a type comes before the empty check.
        dstd::Vector<dstd::String> none_s;
        Series strs = Series::strings(none_s);
        CHECK(!strs.mean());
    }

    TEST_CASE("D1 windowed stats: rolling_var/std/median/quantile") {
        dstd::Vector<std::int64_t> wv{1, 2, 3, 4, 5};
        // window 3 over 1..5: windows {1,2,3},{2,3,4},{3,4,5} each var 1.0.
        Series rv = dataframe::rolling_var(Series::flat_i64(wv.data(), 5), 3);
        REQUIRE(rv.type() == TypeId::Float64);
        CHECK(rv.is_null(0));
        CHECK(rv.is_null(1));
        CHECK(rv.data<double>()[2] == doctest::Approx(1.0));
        CHECK(rv.data<double>()[4] == doctest::Approx(1.0));
        Series rs = dataframe::rolling_std(Series::flat_i64(wv.data(), 5), 3);
        CHECK(rs.data<double>()[2] == doctest::Approx(1.0));
        Series rm =
            dataframe::rolling_median(Series::flat_i64(wv.data(), 5), 3);
        CHECK(rm.is_null(1));
        CHECK(rm.data<double>()[2] == doctest::Approx(2.0));
        CHECK(rm.data<double>()[4] == doctest::Approx(4.0));
        Series rq =
            dataframe::rolling_quantile(Series::flat_i64(wv.data(), 5), 3, 1.0);
        CHECK(rq.data<double>()[2] == doctest::Approx(3.0));  // window max
    }

    TEST_CASE("D1 ewm_mean / ewm_std") {
        dstd::Vector<double> x{1, 2, 3, 4};
        Series em = dataframe::ewm_mean(Series::flat_f64(x.data(), 4), 0.5);
        REQUIRE(em.type() == TypeId::Float64);
        // pandas adjust=True: y1 = (2 + .5*1) / 1.5; y3 = (4 + .5*3 + .25*2
        // + .125*1) / 1.875 = 3.2666...
        CHECK(em.data<double>()[0] == doctest::Approx(1.0));
        CHECK(em.data<double>()[1] == doctest::Approx(5.0 / 3.0));
        CHECK(em.data<double>()[3] == doctest::Approx(3.2666666667));
        // A null row repeats the previous value and decays the weights.
        const double hx[3] = {1.0, 0.0, 3.0};
        const std::uint8_t hv[1] = {0x05};
        Series holes = dataframe::ewm_mean(Series::flat_f64(hx, 3, hv), 0.5);
        CHECK(holes.data<double>()[1] == doctest::Approx(1.0));
        CHECK(holes.data<double>()[2] == doctest::Approx(2.6));
        CHECK_FALSE(holes.is_null(1));
        Series es = dataframe::ewm_std(Series::flat_f64(x.data(), 4), 0.5);
        CHECK(es.is_null(0));  // sample std of one point is undefined
        CHECK(es.data<double>()[1] == doctest::Approx(std::sqrt(0.5)));
    }

    TEST_CASE("D1 cut / qcut bucketing") {
        dstd::Vector<double> v{5, 15, 25, 35};
        dstd::Vector<double> edges{10, 20, 30};
        Series binned = dataframe::cut(Series::flat_f64(v.data(), 4),
                                       Series::flat_f64(edges.data(), 3));
        REQUIRE(binned.type() == TypeId::Int32);
        // count of edges <= x: 5->0, 15->1, 25->2, 35->3.
        CHECK(binned.data<std::int32_t>()[0] == 0);
        CHECK(binned.data<std::int32_t>()[1] == 1);
        CHECK(binned.data<std::int32_t>()[2] == 2);
        CHECK(binned.data<std::int32_t>()[3] == 3);

        dstd::Vector<std::int64_t> q{1, 2, 3, 4, 5, 6, 7, 8};
        Series qb =
            dataframe::qcut(Series::flat_i64(q.data(), 8), 4);  // quartiles
        REQUIRE(qb.type() == TypeId::Int32);
        CHECK(qb.data<std::int32_t>()[0] == 0);  // smallest in first bucket
        CHECK(qb.data<std::int32_t>()[7] == 3);  // largest in last bucket
    }

    TEST_CASE("D1 search_sorted / interpolate") {
        dstd::Vector<std::int64_t> sorted{1, 3, 5, 7};
        dstd::Vector<std::int64_t> queries{0, 3, 4, 8};
        Series idx =
            dataframe::search_sorted(Series::flat_i64(sorted.data(), 4),
                                     Series::flat_i64(queries.data(), 4));
        REQUIRE(idx.type() == TypeId::Int64);
        CHECK(idx.data<std::int64_t>()[0] == 0);  // 0 before 1
        CHECK(idx.data<std::int64_t>()[1] == 1);  // 3 lower-bound at index 1
        CHECK(idx.data<std::int64_t>()[2] == 2);  // 4 between 3 and 5
        CHECK(idx.data<std::int64_t>()[3] == 4);  // 8 past the end

        // interior nulls interpolate; leading/trailing nulls stay null.
        dstd::Vector<double> iv{0, 0, 10, 0, 0, 40, 0};
        std::uint8_t vbits = 0b0100100;  // valid at index 2 and 5 only
        Series in =
            Series::flat(TypeId::Float64, iv.data(), 7, &vbits).interpolate();
        REQUIRE(in.type() == TypeId::Float64);
        CHECK(in.is_null(0));
        CHECK(in.is_null(1));
        CHECK(in.data<double>()[2] == doctest::Approx(10.0));
        CHECK(in.data<double>()[3] == doctest::Approx(20.0));  // 10 + 30*1/3
        CHECK(in.data<double>()[4] == doctest::Approx(30.0));  // 10 + 30*2/3
        CHECK(in.data<double>()[5] == doctest::Approx(40.0));
        CHECK(in.is_null(6));
    }

    TEST_CASE("D1 is_between (SIMD) and dot (SIMD)") {
        dstd::Vector<std::int64_t> v{1, 5, 10, 15, 20};
        Series mask =
            Series::flat_i64(v.data(), 5).is_between<std::int64_t>(5, 15);
        REQUIRE(mask.type() == TypeId::Bool);
        CHECK(bit(mask, 0) == 0);  // 1
        CHECK(bit(mask, 1) == 1);  // 5
        CHECK(bit(mask, 2) == 1);  // 10
        CHECK(bit(mask, 3) == 1);  // 15
        CHECK(bit(mask, 4) == 0);  // 20

        dstd::Vector<double> a{1, 2, 3, 4};
        dstd::Vector<double> b{10, 20, 30, 40};
        auto d =
            Series::flat_f64(a.data(), 4).dot(Series::flat_f64(b.data(), 4));
        CHECK(d.f64() ==
              doctest::Approx(1 * 10 + 2 * 20 + 3 * 30 + 4 * 40));  // 300

        // Narrow (16-bit) type now takes the SIMD between / filter_gt path
        // instead of the scalar widened-double fallback. Exercise >64 rows.
        dstd::Vector<std::int16_t> w(100);
        for (std::size_t i = 0; i < w.size(); ++i)
            w[i] = static_cast<std::int16_t>(i);
        Series c16 = Series::flat(TypeId::Int16, w.data(), 100);
        Series bm = c16.is_between<std::int16_t>(10, 20);
        CHECK(bit(bm, 9) == 0);
        CHECK(bit(bm, 10) == 1);
        CHECK(bit(bm, 20) == 1);
        CHECK(bit(bm, 21) == 0);
        CHECK(filter_gt(c16, static_cast<std::int16_t>(89)).length() == 10);
    }

    TEST_CASE("batch group_by re-aggregates a materialized batch") {
        DataFrame b = test_types::frame(
            {"cat", "dur"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"io", "io", "cpu", "io", "cpu"})));
        dstd::Vector<std::int64_t> dur{10, 20, 5, 30, 15};
        b.columns.push_back(Series::flat_i64(dur.data(), 5));

        DataFrame g = dftu_utils_test::ok(dataframe::group_by(
            b, "cat",
            dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                {{dataframe::Agg::Count, "", "count"},
                 {dataframe::Agg::Sum, "dur", "sum_dur"}})));
        REQUIRE(g.num_rows() == 2);
        REQUIRE(g.num_columns() == 3);
        CHECK(g.names[0] == "cat");
        CHECK(g.names[1] == "count");
        CHECK(g.names[2] == "sum_dur");
        // First-seen key order: io then cpu.
        CHECK(g.columns[0].string_at(0) == "io");
        CHECK(g.columns[1].data<std::int64_t>()[0] == 3);   // io count
        CHECK(g.columns[2].data<std::int64_t>()[0] == 60);  // io sum 10+20+30
        CHECK(g.columns[0].string_at(1) == "cpu");
        CHECK(g.columns[2].data<std::int64_t>()[1] == 20);  // cpu sum 5+15
    }

    TEST_CASE("partition_id puts every null key in one part") {
        // Different values sit under the nulls, as a borrowed masked array has.
        const std::int64_t keys[] = {7, 8, 9, 10, 11, 12, 13, 14};
        const std::uint8_t none[] = {0};
        DataFrame b = test_types::frame({"k"}, Series::flat_i64(keys, 8, none));
        REQUIRE(b.columns[0].null_count() == 8);
        Series ids = dftu_utils_test::ok(dataframe::partition_id(
            b, dftu_utils_test::span_of<dstd::String>({"k"}), 8));
        const std::int32_t* id = ids.data<std::int32_t>();
        for (std::int64_t r = 1; r < 8; ++r) CHECK(id[r] == id[0]);
    }

    TEST_CASE(
        "partition_id puts a null dictionary entry with the other nulls") {
        const dstd::Vector<dstd::StringView> vals{"", "a"};
        const std::uint8_t entry_valid = 0b10;
        const dstd::Vector<std::int32_t> codes{0, 1};
        DataFrame dict = test_types::frame(
            {"k"}, dictionary_from_codes(
                       codes,
                       Series::strings(dstd::Span<const dstd::StringView>(vals),
                                       &entry_valid),
                       nullptr));
        REQUIRE(dict.columns[0].is_null(0));
        const std::uint8_t row_valid = 0b10;
        DataFrame flat = test_types::frame(
            {"k"}, Series::strings(dstd::Span<const dstd::StringView>(vals),
                                   &row_valid));
        REQUIRE(flat.columns[0].is_null(0));
        const dstd::String key[] = {"k"};
        const dstd::Span<const dstd::String> keys(key, 1);
        Series a =
            dftu_utils_test::ok(dataframe::partition_id(dict, keys, 256));
        Series b =
            dftu_utils_test::ok(dataframe::partition_id(flat, keys, 256));
        CHECK(a.data<std::int32_t>()[0] == b.data<std::int32_t>()[0]);
        CHECK(a.data<std::int32_t>()[1] == b.data<std::int32_t>()[1]);
    }

    TEST_CASE("hash_partition co-locates equal keys and preserves rows") {
        DataFrame b = test_types::frame(
            {"cat", "dur"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"io", "cpu", "io", "net", "cpu", "io"})));
        dstd::Vector<std::int64_t> dur{1, 2, 3, 4, 5, 6};
        b.columns.push_back(Series::flat_i64(dur.data(), 6));

        dstd::Vector<DataFrame> parts =
            dftu_utils_test::ok(dataframe::hash_partition(
                b, dftu_utils_test::span_of<dstd::String>({"cat"}), 4));
        REQUIRE(parts.size() == 4);

        std::int64_t total = 0;
        dstd::Map<dstd::String, std::size_t> home;
        bool colocated = true;
        for (std::size_t p = 0; p < parts.size(); ++p) {
            total += parts[p].num_rows();
            for (std::int64_t r = 0; r < parts[p].num_rows(); ++r) {
                dstd::String k(parts[p].columns[0].string_at(r));
                auto it = home.find(k);
                if (it == home.end())
                    home[k] = p;
                else if (it->second != p)
                    colocated = false;
            }
        }
        CHECK(total == 6);        // every row lands in exactly one part
        CHECK(colocated);         // rows with equal keys share a part
        CHECK(home.size() == 3);  // io, cpu, net

        // partition_id is the per-row part each row of hash_partition landed
        // in, and it is a registry op.
        Series ids = dftu_utils_test::ok(dataframe::partition_id(
            b, dftu_utils_test::span_of<dstd::String>({"cat"}), 4));
        REQUIRE(ids.type() == TypeId::Int32);
        REQUIRE(ids.length() == 6);
        const std::int32_t* id = ids.data<std::int32_t>();
        for (std::int64_t r = 0; r < 6; ++r) {
            dstd::String k(b.columns[0].string_at(r));
            CHECK(static_cast<std::size_t>(id[r]) == home[k]);
        }
        CHECK(id[0] == id[2]);
        CHECK(id[1] == id[4]);
        dftu_utils_test::expect_error(
            dataframe::partition_id(b, {}, 4),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            dataframe::partition_id(
                b, dftu_utils_test::span_of<dstd::String>({"cat"}), 0),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            dataframe::partition_id(
                b, dftu_utils_test::span_of<dstd::String>({"nope"}), 4),
            dftracer::utils::common::ErrorCode::NotFound);
        const char* keys[1] = {"cat"};
        const dftu_dataframe* h = dftu_dataframe_new(
            dstd::Vector<const char*>{"cat", "dur"}.data(),
            dstd::Vector<dftu_series*>{b.columns[0].share().release(),
                                       b.columns[1].share().release()}
                .data(),
            2);
        REQUIRE(h);
        const dftu_op_desc* op = dftu_op_find("dftu.frame.partition_id");
        REQUIRE(op);
        dataframe::OpArgs arg;
        arg.frame(0, h).strlist(1, {keys, 1}).i64(2, 4);
        dftu_series* via_op = dftu_op_run(op, nullptr, 0, arg);
        REQUIRE(via_op);
        CHECK(dftu_series_length(via_op) == 6);
        CHECK(std::memcmp(dftu_series_data(via_op), id,
                          6 * sizeof(std::int32_t)) == 0);
        dftu_series_free(via_op);
        dftu_dataframe_free(const_cast<dftu_dataframe*>(h));
    }

    TEST_CASE("topk: k largest/smallest via partial sort") {
        DataFrame b = test_types::frame(
            {"name", "dur"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"a", "b", "c", "d", "e"})));
        dstd::Vector<std::int64_t> dur{50, 10, 90, 30, 70};
        b.columns.push_back(Series::flat_i64(dur.data(), 5));

        DataFrame top2 =
            dftu_utils_test::ok(dataframe::topk(b, "dur", 2, true));  // largest
        REQUIRE(top2.num_rows() == 2);
        CHECK(top2.columns[1].data<std::int64_t>()[0] == 90);
        CHECK(top2.columns[1].data<std::int64_t>()[1] == 70);
        CHECK(top2.columns[0].string_at(0) == "c");

        DataFrame bot2 = dftu_utils_test::ok(
            dataframe::topk(b, "dur", 2, false));  // smallest
        CHECK(bot2.columns[1].data<std::int64_t>()[0] == 10);
        CHECK(bot2.columns[1].data<std::int64_t>()[1] == 30);
    }

    TEST_CASE("concat vertically merges batches (numeric + string)") {
        DataFrame a = test_types::frame(
            {"k", "n"},
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"x", "y"})));
        dstd::Vector<std::int64_t> an{1, 2};
        a.columns.push_back(Series::flat_i64(an.data(), 2));
        DataFrame b = test_types::frame(
            {"k", "n"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"z"})));
        dstd::Vector<std::int64_t> bn{3};
        b.columns.push_back(Series::flat_i64(bn.data(), 1));

        DataFrame m = dftu_utils_test::ok(dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&a, &b})));
        REQUIRE(m.num_rows() == 3);
        CHECK(m.columns[0].string_at(2) == "z");
        CHECK(m.columns[1].data<std::int64_t>()[2] == 3);
    }

    TEST_CASE("concat diagonal unions columns, null-fills, promotes numeric") {
        // Part a: {k(str), n(i64)}; part b: {k(str), r(f64)} - disjoint n/r,
        // plus a shared numeric column m that is i64 in a and f64 in b.
        DataFrame a = test_types::frame(
            {"k", "n", "m"},
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"x", "y"})));
        dstd::Vector<std::int64_t> an{1, 2};
        a.columns.push_back(Series::flat_i64(an.data(), 2));
        dstd::Vector<std::int64_t> am{10, 20};
        a.columns.push_back(Series::flat_i64(am.data(), 2));
        DataFrame b = test_types::frame(
            {"k", "r", "m"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"z"})));
        dstd::Vector<double> br{2.5};
        b.columns.push_back(Series::flat_f64(br.data(), 1));
        dstd::Vector<double> bm{30.5};
        b.columns.push_back(Series::flat_f64(bm.data(), 1));

        DataFrame m = dftu_utils_test::ok(dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&a, &b}),
            dataframe::ConcatHow::Diagonal));
        REQUIRE(m.num_rows() == 3);
        // Column order = first appearance: k, n, m, r.
        REQUIRE(dstd::to_strings(m.names) ==
                dstd::Vector<dstd::String>{"k", "n", "m", "r"});

        const std::int64_t ki = m.column_index("k");
        const std::int64_t ni = m.column_index("n");
        const std::int64_t mi = m.column_index("m");
        const std::int64_t ri = m.column_index("r");

        // k present in both.
        CHECK(m.columns[ki].string_at(2) == "z");
        // n only in a -> b's row is null.
        CHECK(m.columns[ni].data<std::int64_t>()[0] == 1);
        CHECK(m.columns[ni].is_null(2));
        // r only in b -> a's rows are null.
        CHECK(m.columns[ri].is_null(0));
        CHECK(m.columns[ri].data<double>()[2] == doctest::Approx(2.5));
        // m promoted i64+f64 -> Float64 for all rows.
        CHECK(m.columns[mi].type() ==
              dftracer::utils::dataframe::TypeId::Float64);
        CHECK(m.columns[mi].data<double>()[0] == doctest::Approx(10));
        CHECK(m.columns[mi].data<double>()[2] == doctest::Approx(30.5));
    }

    TEST_CASE("concat diagonal makes a String/numeric clash a JSON column") {
        // A scalar column that is String in one part and numeric in another
        // (build_row_frame infers an arg column's type per batch) keeps each
        // value's JSON type, so the text "1" and the number 1 stay apart.
        DataFrame a = test_types::frame(
            {"v"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"1"})));
        DataFrame b;
        b.names = dstd::make_shared_strings({"v"});
        dstd::Vector<std::int64_t> bn{1};
        b.columns.push_back(Series::flat_i64(bn.data(), 1));
        DataFrame c;
        c.names = dstd::make_shared_strings({"v"});
        dstd::Vector<double> cn{2.5};
        c.columns.push_back(Series::flat_f64(cn.data(), 1));
        DataFrame m = dftu_utils_test::ok(dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&a, &b, &c}),
            dataframe::ConcatHow::Diagonal));
        REQUIRE(m.columns.size() == 1);
        CHECK(m.columns[0].type() ==
              dftracer::utils::dataframe::TypeId::String);
        CHECK(m.columns[0].is_json());
        CHECK(m.columns[0].data_type().is_json());
        REQUIRE(m.num_rows() == 3);
        CHECK(m.columns[0].string_at(0) == "\"1\"");
        CHECK(m.columns[0].string_at(1) == "1");
        CHECK(m.columns[0].string_at(2) == "2.5");
        // Row ops keep the JSON mark.
        CHECK(m.columns[0].take(dstd::Vector<std::int64_t>{2, 0}).is_json());
        CHECK_FALSE(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"x"}))
                .is_json());
    }

    TEST_CASE("concat diagonal throws on a nested/scalar type clash") {
        // A List column against a scalar has no meaningful unification.
        DataFrame a;
        a.names = dstd::make_shared_strings({"v"});
        dstd::Vector<std::int32_t> offs{0, 1};
        dstd::Vector<std::int64_t> child{7};
        a.columns.push_back(
            Series::list(offs, Series::flat_i64(child.data(), 1)));
        DataFrame b;
        b.names = dstd::make_shared_strings({"v"});
        dstd::Vector<std::int64_t> bn{1};
        b.columns.push_back(Series::flat_i64(bn.data(), 1));
        dftu_utils_test::expect_error(
            dataframe::concat(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::DataFrame*>({&a, &b}),
                dataframe::ConcatHow::Diagonal),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("elementwise: abs/clip/round/fillna/cumsum") {
        dstd::Vector<std::int64_t> v{-3, 5, -7, 2};
        Series ab = dataframe::abs(Series::flat_i64(v.data(), 4));
        CHECK(ab.data<std::int64_t>()[0] == 3);
        CHECK(ab.data<std::int64_t>()[2] == 7);
        // Every row clears the sign bit, in the SIMD body and the tail.
        dstd::Vector<double> z(9, -0.0);
        z[8] = -std::numeric_limits<double>::quiet_NaN();
        Series az = dataframe::abs(Series::flat_f64(z.data(), 9));
        for (std::int64_t i = 0; i < 9; ++i)
            CHECK_FALSE(std::signbit(az.data<double>()[i]));
        const std::int64_t lowest = std::numeric_limits<std::int64_t>::min();
        Series al = dataframe::abs(Series::flat_i64(&lowest, 1));
        CHECK(al.data<std::int64_t>()[0] == lowest);

        Series cl = dataframe::clip(Series::flat_i64(v.data(), 4),
                                    dataframe::to_scalar<std::int64_t>(-2),
                                    dataframe::to_scalar<std::int64_t>(3));
        CHECK(cl.data<std::int64_t>()[0] == -2);  // -3 -> -2
        CHECK(cl.data<std::int64_t>()[1] == 3);   // 5 -> 3

        dstd::Vector<double> f{1.4, 2.5, -1.6};
        Series rd = dataframe::round(Series::flat_f64(f.data(), 3));
        CHECK(rd.data<double>()[0] == doctest::Approx(1.0));
        CHECK(rd.data<double>()[2] == doctest::Approx(-2.0));

        dstd::Vector<std::int64_t> cs{1, 2, 3, 4};
        Series cm = dataframe::cumsum(Series::flat_i64(cs.data(), 4));
        CHECK(cm.data<std::int64_t>()[3] == 10);
    }

    TEST_CASE("take with a negative index gathers a null (join OUTER fill)") {
        dstd::Vector<std::int64_t> v{10, 20, 30};
        Series g = take(Series::flat_i64(v.data(), 3),
                        dftu_utils_test::span_of<std::int64_t>({1, -1, 0}));
        REQUIRE(g.length() == 3);
        CHECK(g.data<std::int64_t>()[0] == 20);
        CHECK(g.data<std::int64_t>()[2] == 10);
        CHECK(g.null_count() == 1);  // row 1 (index -1) is null

        Series gs =
            take(Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"a", "b"})),
                 dftu_utils_test::span_of<std::int64_t>({-1, 1, 0}));
        REQUIRE(gs.length() == 3);
        CHECK(gs.null_count() == 1);
        CHECK(gs.string_at(1) == "b");
        CHECK(gs.string_at(2) == "a");
    }

    TEST_CASE("take gathers nested list<struct> rows") {
        Series st = histogram_bins();
        dstd::Vector<std::int32_t> offsets{0, 2,
                                           3};  // row0: 2 bins, row1: 1 bin
        Series hist = Series::list(offsets, std::move(st));

        // Gather row 1 (1 bin) then row 0 (2 bins).
        Series g = take(hist, dftu_utils_test::span_of<std::int64_t>({1, 0}));
        REQUIRE(g.valid());
        CHECK(g.type() == TypeId::List);
        REQUIRE(g.length() == 2);
    }

    TEST_CASE("dictionary_encode dedups strings and materializes back") {
        Series d = dictionary_encode(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"a", "b", "a", "a", "b"})));
        REQUIRE(d.valid());
        CHECK(d.encoding() == Encoding::Dictionary);
        REQUIRE(d.length() == 5);

        Series flat = materialize(d);
        REQUIRE(flat.valid());
        CHECK(flat.type() == TypeId::String);
        REQUIRE(flat.length() == 5);
        CHECK(flat.string_at(0) == "a");
        CHECK(flat.string_at(1) == "b");
        CHECK(flat.string_at(2) == "a");
        CHECK(flat.string_at(4) == "b");
    }

    TEST_CASE("filter_gt yields a selection, materialize gathers it") {
        dstd::Vector<std::int64_t> v{5, 1, 9, 3, 7};
        Series col = Series::flat_i64(v.data(), 5);

        Series sel = filter_gt(col, 4);
        REQUIRE(sel.valid());
        CHECK(sel.encoding() == Encoding::Selection);
        REQUIRE(sel.length() == 3);  // 5, 9, 7

        Series flat = materialize(sel);
        REQUIRE(flat.valid());
        CHECK(flat.encoding() == Encoding::Flat);
        REQUIRE(flat.length() == 3);
        const std::int64_t* p = flat.data<std::int64_t>();
        CHECK(p[0] == 5);
        CHECK(p[1] == 9);
        CHECK(p[2] == 7);
    }

    TEST_CASE("filter_gt SIMD compaction matches scalar over a large column") {
        dstd::Vector<std::int64_t> v(100);
        for (int i = 0; i < 100; ++i) v[static_cast<std::size_t>(i)] = i;
        Series sel = filter_gt(Series::flat_i64(v.data(), 100), 49);  // 50..99
        REQUIRE(sel.valid());
        REQUIRE(sel.length() == 50);
        Series flat = materialize(sel);
        const std::int64_t* p = flat.data<std::int64_t>();
        CHECK(p[0] == 50);
        CHECK(p[49] == 99);

        dstd::Vector<double> f(64);
        for (int i = 0; i < 64; ++i) f[static_cast<std::size_t>(i)] = i * 1.0;
        Series fs = filter_gt(Series::flat_f64(f.data(), 64), 31.5);  // 32..63
        REQUIRE(fs.length() == 32);
        Series fflat = materialize(fs);
        const double* fp = fflat.data<double>();
        CHECK(fp[0] == doctest::Approx(32.0));
        CHECK(fp[31] == doctest::Approx(63.0));
    }

    TEST_CASE("filter by a mask composes with comparison") {
        dstd::Vector<std::int64_t> v{5, 1, 9, 3, 7};
        Series col = Series::flat_i64(v.data(), 5);

        Series mask = gt(col, 4);        // 1,0,1,0,1 -> rows 0,2,4
        Series sel = filter(col, mask);  // SELECTION over col
        REQUIRE(sel.valid());
        CHECK(sel.encoding() == Encoding::Selection);
        REQUIRE(sel.length() == 3);

        Series flat = materialize(sel);
        const std::int64_t* p = flat.data<std::int64_t>();
        CHECK(p[0] == 5);
        CHECK(p[1] == 9);
        CHECK(p[2] == 7);
    }

    TEST_CASE("filter_gt skips nulls") {
        dstd::Vector<std::int64_t> v{9, 9, 9, 9};
        // Bitmap: rows 0 and 2 valid, rows 1 and 3 null.
        std::uint8_t bitmap = 0b0000'0101;
        Series col = Series::flat_i64(v.data(), 4, &bitmap);
        REQUIRE(col.null_count() == 2);

        Series sel = filter_gt(col, 4);
        REQUIRE(sel.valid());
        CHECK(sel.length() == 2);  // only the two valid nines
    }

    TEST_CASE("A1 reducers: product/all/any/arg_min/arg_max/mode") {
        dstd::Vector<std::int64_t> v{2, 3, 4};
        Series c = Series::flat_i64(v.data(), 3);
        CHECK(scalar_value<std::int64_t>(c.product()) == 24);

        dstd::Vector<std::int64_t> w{5, 1, 9, 1, 9};
        Series cw = Series::flat_i64(w.data(), 5);
        CHECK(cw.arg_min() == 1);  // first 1
        CHECK(cw.arg_max() == 2);  // first 9
        CHECK(scalar_value<std::int64_t>(cw.mode()) ==
              1);                  // 1 hits count 2 first

        // -0.0 and 0.0 compare equal, so they count as one value.
        dstd::Vector<double> z{1.5, -0.0, 1.5, 0.0, 0.0};
        CHECK(scalar_value<double>(Series::flat_f64(z.data(), 5).mode()) ==
              0.0);

        // Bool reductions via a comparison mask.
        Series allpos = dataframe::gt(cw, std::int64_t(0));   // all true
        CHECK(allpos.all());
        CHECK(allpos.any());
        Series somepos = dataframe::gt(cw, std::int64_t(8));  // 0,0,1,0,1
        CHECK_FALSE(somepos.all());
        CHECK(somepos.any());
    }

    TEST_CASE(
        "value_counts returns value/count DataFrame, most-frequent first") {
        dstd::Vector<std::int64_t> v{5, 1, 5, 5, 1, 9};
        Series c =
            Series::flat_i64(v.data(), static_cast<std::int64_t>(v.size()));
        DataFrame vc = dftu_utils_test::ok(c.value_counts());

        REQUIRE(vc.num_columns() == 2);
        CHECK(vc.column_index("value") == 0);
        CHECK(vc.column_index("count") == 1);
        REQUIRE(vc.num_rows() == 3);  // distinct values 5, 1, 9

        Series values = vc.column("value");
        Series counts = vc.column("count");
        REQUIRE(values.type() == dftracer::utils::dataframe::TypeId::Int64);
        REQUIRE(counts.type() == dftracer::utils::dataframe::TypeId::Int64);

        // Most-frequent first: 5 (x3), then 1 (x2), then 9 (x1).
        const std::int64_t* val = values.data<std::int64_t>();
        const std::int64_t* cnt = counts.data<std::int64_t>();
        CHECK(val[0] == 5);
        CHECK(cnt[0] == 3);
        CHECK(cnt[1] == 2);
        CHECK(cnt[2] == 1);
    }

    TEST_CASE("Scalar ergonomic typed accessors") {
        dstd::Vector<double> f{1.0, 5.0, 2.0, 4.0};
        Series fc = Series::flat_f64(f.data(), 4);
        CHECK(dftu_utils_test::ok(fc.max()).f64() == doctest::Approx(5.0));
        CHECK(dftu_utils_test::ok(fc.sum()).f64() == doctest::Approx(12.0));
        CHECK(fc.count() == 4);

        dstd::Vector<std::int64_t> iv{10, 20, 30};
        Series ic = Series::flat_i64(iv.data(), 3);
        CHECK(dftu_utils_test::ok(ic.max()).i64() == 30);
        CHECK(dftu_utils_test::ok(ic.sum()).i64() == 60);
        CHECK(dftu_utils_test::ok(ic.max()).u64() == 30u);
        CHECK(dftu_utils_test::ok(ic.max()).as<double>() ==
              doctest::Approx(30.0));
        CHECK(dftu_utils_test::ok(ic.max()).tag() == DFTU_SCALAR_TAG_I64);
        CHECK(dftu_utils_test::ok(ic.min()).boolean() == true);

        dftu_scalar raw =
            dftu_utils_test::ok(ic.max());   // implicit Scalar -> dftu_scalar
        CHECK(raw.value.i == 30);
        Series filled = ic.fillna(
            dftu_utils_test::ok(ic.min()));  // Scalar as scalar-taking arg
        CHECK(filled.valid());

        dstd::Vector<dstd::String> names{"a", "b", "b"};
        Series sc = Series::strings(names);
        CHECK(sc.mode().str().empty());
    }

    TEST_CASE("A1 rounding + sign/negate elementwise") {
        dstd::Vector<double> f{1.2, -1.7, 2.5, -2.5};
        Series c = Series::flat_f64(f.data(), 4);
        Series ce = dataframe::ceil(c);
        CHECK(ce.data<double>()[0] == doctest::Approx(2.0));
        CHECK(ce.data<double>()[1] == doctest::Approx(-1.0));
        Series fl = dataframe::floor(c);
        CHECK(fl.data<double>()[0] == doctest::Approx(1.0));
        CHECK(fl.data<double>()[3] == doctest::Approx(-3.0));
        Series tr = dataframe::trunc(c);
        CHECK(tr.data<double>()[2] == doctest::Approx(2.0));
        CHECK(tr.data<double>()[3] == doctest::Approx(-2.0));

        dstd::Vector<std::int64_t> s{-4, 0, 7};
        Series cs = Series::flat_i64(s.data(), 3);
        Series sg = dataframe::sign(cs);
        CHECK(sg.data<std::int64_t>()[0] == -1);
        CHECK(sg.data<std::int64_t>()[1] == 0);
        CHECK(sg.data<std::int64_t>()[2] == 1);
        Series ng = dataframe::negate(cs);
        CHECK(ng.data<std::int64_t>()[0] == 4);
        CHECK(ng.data<std::int64_t>()[2] == -7);
    }

    TEST_CASE("A1 diff/pct_change/scans/sqrt/exp/log") {
        dstd::Vector<std::int64_t> v{10, 13, 9, 12};
        Series c = Series::flat_i64(v.data(), 4);
        Series d = dataframe::diff(c);
        REQUIRE(d.length() == 4);
        CHECK(d.is_null(0));
        REQUIRE(d.type() == TypeId::Float64);
        CHECK(d.data<double>()[1] == 3.0);
        CHECK(d.data<double>()[2] == -4.0);

        Series pc = dataframe::pct_change(c);
        CHECK(pc.type() == TypeId::Float64);
        CHECK(pc.is_null(0));
        CHECK(pc.data<double>()[1] == doctest::Approx(0.3));
        // Float32 stays Float32, computed in float as pandas does.
        const float f32[] = {3.0f, 7.0f};
        Series pf =
            dataframe::pct_change(Series::flat(TypeId::Float32, f32, 2));
        REQUIRE(pf.type() == TypeId::Float32);
        CHECK(pf.data<float>()[1] == 7.0f / 3.0f - 1.0f);
        const std::uint8_t first_two = 0x03;
        const float f32n[] = {3.0f, 7.0f, 1.0f};
        Series pfn = dataframe::pct_change(
            Series::flat(TypeId::Float32, f32n, 3, &first_two));
        REQUIRE(pfn.type() == TypeId::Float32);
        CHECK(pfn.data<float>()[1] == 7.0f / 3.0f - 1.0f);
        CHECK(pfn.is_null(2));

        // A Duration is the ratio of its ticks, dense and with a bitmap.
        dstd::Vector<std::int64_t> t{3000, 4000, 0, 5, 7};
        const std::uint8_t no_last = 0x0F;
        for (const std::uint8_t* valid :
             {static_cast<const std::uint8_t*>(nullptr), &no_last}) {
            Series dur = Series::flat(TypeId::Int64, t.data(), 5, valid);
            dur.handle()->type = TypeId::Duration;
            dur.handle()->set_time_unit(TimeUnit::Micro);
            Series dp = dataframe::pct_change(dur);
            REQUIRE(dp.type() == TypeId::Float64);
            CHECK(dp.is_null(0));
            CHECK(dp.data<double>()[1] == 4000.0 / 3000.0 - 1.0);
            CHECK(dp.data<double>()[2] == -1.0);
            CHECK(std::isinf(dp.data<double>()[3]));
            CHECK(dp.is_null(4) == (valid != nullptr));
        }
        {
            Series ts = Series::flat(TypeId::Int64, t.data(), 5);
            ts.handle()->type = TypeId::Timestamp;
            ts.handle()->set_time_unit(TimeUnit::Micro);
            CHECK_FALSE(dftu_series_pct_change(ts.handle()));
        }

        // A Timestamp or Duration diff is a Duration of its unit; a Duration
        // cumsum stays a Duration; the extremes keep any temporal type; a
        // Timestamp has no running sum and no temporal type a running product.
        for (const std::uint8_t* valid :
             {static_cast<const std::uint8_t*>(nullptr), &no_last}) {
            for (const TypeId tt : {TypeId::Timestamp, TypeId::Duration}) {
                Series in = Series::flat(TypeId::Int64, t.data(), 5, valid);
                in.handle()->type = tt;
                in.handle()->set_time_unit(TimeUnit::Nano);
                if (tt == TypeId::Timestamp) in.handle()->set_timezone("UTC");
                Series delta = dataframe::diff(in);
                REQUIRE(delta.type() == TypeId::Duration);
                CHECK(delta.handle()->time_unit() == TimeUnit::Nano);
                CHECK(delta.is_null(0));
                CHECK(delta.data<std::int64_t>()[1] == 1000);
                CHECK(delta.data<std::int64_t>()[2] == -4000);
                CHECK(delta.is_null(4) == (valid != nullptr));
                Series hi = dataframe::cummax(in);
                REQUIRE(hi.type() == tt);
                CHECK(hi.handle()->time_unit() == TimeUnit::Nano);
                CHECK(hi.handle()->timezone() == in.handle()->timezone());
                CHECK(hi.data<std::int64_t>()[3] == 4000);
                CHECK_FALSE(dftu_series_cum_prod(in.handle()));
                if (tt == TypeId::Timestamp) {
                    CHECK_FALSE(dftu_series_cumsum(in.handle()));
                    continue;
                }
                Series sum = dataframe::cumsum(in);
                REQUIRE(sum.type() == TypeId::Duration);
                CHECK(sum.handle()->time_unit() == TimeUnit::Nano);
                CHECK(sum.data<std::int64_t>()[3] == 7005);
                CHECK(sum.is_null(4) == (valid != nullptr));
            }
        }
        {
            dstd::Vector<std::int32_t> days{3, 1, 5};
            Series date = Series::flat(TypeId::Date32, days.data(), 3);
            Series lo = dataframe::cummin(date);
            REQUIRE(lo.type() == TypeId::Date32);
            CHECK(lo.data<std::int32_t>()[2] == 1);
        }

        dstd::Vector<std::int64_t> p{1, 2, 3, 4};
        Series cp = Series::flat_i64(p.data(), 4);
        Series cprod = dataframe::cum_prod(cp);
        CHECK(cprod.data<std::int64_t>()[3] == 24);
        Series ccnt = dataframe::cum_count(cp);
        CHECK(ccnt.type() == TypeId::Int64);
        CHECK(ccnt.data<std::int64_t>()[3] == 4);

        dstd::Vector<double> q{4.0, 9.0, 16.0};
        Series cq = Series::flat_f64(q.data(), 3);
        Series sq = dataframe::sqrt(cq);
        CHECK(sq.type() == TypeId::Float64);
        CHECK(sq.data<double>()[1] == doctest::Approx(3.0));
        Series lg = dataframe::log(dataframe::exp(cq));  // log(exp(x)) == x
        CHECK(lg.data<double>()[2] == doctest::Approx(16.0));

        // Exercise the vectorized null-free diff / pct_change paths (>64 rows).
        dstd::Vector<std::int64_t> big(100);
        for (std::size_t i = 0; i < big.size(); ++i)
            big[i] = static_cast<std::int64_t>(i * 3);
        Series bd = dataframe::diff(Series::flat_i64(big.data(), 100));
        CHECK(bd.is_null(0));
        REQUIRE(bd.type() == TypeId::Float64);
        CHECK(bd.data<double>()[1] == 3.0);
        CHECK(bd.data<double>()[99] == 3.0);

        dstd::Vector<double> bf(100);
        for (std::size_t i = 0; i < bf.size(); ++i)
            bf[i] = static_cast<double>(i + 1);
        Series bp = dataframe::pct_change(Series::flat_f64(bf.data(), 100));
        CHECK(bp.is_null(0));
        CHECK(bp.data<double>()[1] == doctest::Approx(1.0));  // (2-1)/1
        CHECK(bp.data<double>()[99] ==
              doctest::Approx(1.0 / 99));                     // (100-99)/99
    }

    TEST_CASE("A2 prefix scans (SIMD) match a scalar reference") {
        // 250 rows: multiple full vector blocks (carry propagation) plus a
        // scalar tail. Compare every scan against an independent scalar fold.
        const std::int64_t n = 250;
        dstd::Vector<std::int64_t> vi(n);
        dstd::Vector<double> vf(n);
        for (std::int64_t i = 0; i < n; ++i) {
            vi[i] = (i * 7) % 13 - 6;  // small, mixed sign; sums stay exact
            vf[i] = static_cast<double>((i * 5) % 11) - 5.0 + 0.5;
        }
        Series ci = Series::flat_i64(vi.data(), n);
        Series cf = Series::flat_f64(vf.data(), n);

        Series csum = dataframe::cumsum(ci), cmax = dataframe::cummax(ci),
               cmin = dataframe::cummin(ci);
        std::int64_t racc = 0, rmax = INT64_MIN, rmin = INT64_MAX;
        for (std::int64_t i = 0; i < n; ++i) {
            racc += vi[i];
            rmax = vi[i] > rmax ? vi[i] : rmax;
            rmin = vi[i] < rmin ? vi[i] : rmin;
            CHECK(csum.data<std::int64_t>()[i] == racc);
            CHECK(cmax.data<std::int64_t>()[i] == rmax);
            CHECK(cmin.data<std::int64_t>()[i] == rmin);
        }

        // Integer cumulative product stays small (values in [-6,6], reset via
        // zeros keeps it bounded); compare exactly.
        dstd::Vector<std::int64_t> vp(n);
        for (std::int64_t i = 0; i < n; ++i) vp[i] = (i % 5 == 0) ? 0 : (i % 3);
        Series cprod = dataframe::cum_prod(Series::flat_i64(vp.data(), n));
        std::int64_t rp = 1;
        for (std::int64_t i = 0; i < n; ++i) {
            rp *= vp[i];
            CHECK(cprod.data<std::int64_t>()[i] == rp);
        }

        // Float cumsum reassociates, so compare with a tolerance.
        Series fsum = dataframe::cumsum(cf);
        double facc = 0.0;
        for (std::int64_t i = 0; i < n; ++i) {
            facc += vf[i];
            CHECK(fsum.data<double>()[i] == doctest::Approx(facc));
        }
    }

    TEST_CASE("A2 fillna over the vectorized masked-blend path") {
        // >64 rows with scattered nulls: the SIMD blend must match the fill.
        dstd::Vector<std::int64_t> v(100);
        dstd::Vector<std::uint8_t> bm((100 + 7) / 8, 0);
        for (std::size_t i = 0; i < v.size(); ++i) {
            v[i] = static_cast<std::int64_t>(i);
            if (i % 3 != 0)  // rows not divisible by 3 are valid
                bm[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        }
        Series c = Series::flat_i64(v.data(), 100, bm.data());
        Series f = c.fillna(dataframe::to_scalar<std::int64_t>(-7));
        CHECK(f.null_count() == 0);
        for (std::int64_t i = 0; i < 100; ++i)
            CHECK(f.data<std::int64_t>()[i] == (i % 3 == 0 ? -7 : i));
    }

    TEST_CASE("A2 predicates: is_nan/is_finite/is_infinite") {
        const double inf = std::numeric_limits<double>::infinity();
        const double nan = std::numeric_limits<double>::quiet_NaN();
        dstd::Vector<double> f{1.0, nan, inf, -inf, 2.5};
        Series c = Series::flat_f64(f.data(), 5);

        Series nn = c.is_nan();
        CHECK(nn.type() == TypeId::Bool);
        CHECK(bit(nn, 1));
        CHECK_FALSE(bit(nn, 0));
        CHECK_FALSE(bit(nn, 2));

        Series fin = c.is_finite();
        CHECK(bit(fin, 0));
        CHECK(bit(fin, 4));
        CHECK_FALSE(bit(fin, 1));
        CHECK_FALSE(bit(fin, 2));

        Series infm = c.is_infinite();
        CHECK(bit(infm, 2));
        CHECK(bit(infm, 3));
        CHECK_FALSE(bit(infm, 0));

        // Integer column: never NaN/Inf, always finite.
        dstd::Vector<std::int64_t> iv{1, 2, 3};
        Series ic = Series::flat_i64(iv.data(), 3);
        Series ifin = ic.is_finite();
        for (std::int64_t i = 0; i < 3; ++i) CHECK(bit(ifin, i));
        Series inan = ic.is_nan();
        for (std::int64_t i = 0; i < 3; ++i) CHECK_FALSE(bit(inan, i));
    }

    TEST_CASE("A2 is_unique / is_duplicated") {
        dstd::Vector<std::int64_t> v{3, 1, 3, 2, 1};
        Series c = Series::flat_i64(v.data(), 5);
        Series uq = c.is_unique();
        dstd::Vector<bool> exp_uq{false, false, false, true, false};
        dstd::Vector<bool> exp_dp{true, true, true, false, true};
        for (std::int64_t i = 0; i < 5; ++i) {
            CHECK(bit(uq, i) == exp_uq[static_cast<std::size_t>(i)]);
            CHECK(bit(c.is_duplicated(), i) ==
                  exp_dp[static_cast<std::size_t>(i)]);
        }
    }

    TEST_CASE("A2 is_sorted") {
        dstd::Vector<std::int64_t> asc{1, 2, 2, 3};
        Series ca = Series::flat_i64(asc.data(), 4);
        CHECK(ca.is_sorted());
        CHECK_FALSE(ca.is_sorted(true));

        dstd::Vector<std::int64_t> desc{5, 4, 4, 1};
        Series cd = Series::flat_i64(desc.data(), 4);
        CHECK(cd.is_sorted(true));
        CHECK_FALSE(cd.is_sorted());

        dstd::Vector<std::int64_t> one{7};
        CHECK(Series::flat_i64(one.data(), 1).is_sorted());

        // Exercise the vectorized loop (>64 rows) plus a late inversion in the
        // scalar tail.
        dstd::Vector<std::int64_t> big(200);
        for (std::size_t i = 0; i < big.size(); ++i)
            big[i] = static_cast<std::int64_t>(i);
        CHECK(Series::flat_i64(big.data(), 200).is_sorted());
        big[199] = 0;
        CHECK_FALSE(Series::flat_i64(big.data(), 200).is_sorted());

        // Float: a NaN is never an inversion, matching the scalar rule.
        dstd::Vector<double> f(100);
        for (std::size_t i = 0; i < f.size(); ++i)
            f[i] = static_cast<double>(i);
        f[50] = std::numeric_limits<double>::quiet_NaN();
        CHECK(Series::flat_f64(f.data(), 100).is_sorted());
        f[10] = 999.0;  // real inversion before the NaN
        CHECK_FALSE(Series::flat_f64(f.data(), 100).is_sorted());
    }

    TEST_CASE("is_sorted, rolling and search_sorted never read under a null") {
        // Values that would decide each answer sit under the nulls, as a
        // borrowed masked array can have.
        const double inf = std::numeric_limits<double>::infinity();
        dstd::Vector<double> v{inf, 1.0, 2.0, 3.0};
        const std::uint8_t first_null = 0b1110;
        Series s = Series::flat_f64(v.data(), 4, &first_null);
        Series sum = s.rolling(RollingOp::Sum, 2);
        CHECK(sum.is_null(1));
        CHECK(sum.data<double>()[2] == 3.0);
        CHECK(sum.data<double>()[3] == 5.0);

        dstd::Vector<std::int64_t> tail{1, 2, 99};
        const std::uint8_t last_null = 0b011;
        CHECK(Series::flat_i64(tail.data(), 3, &last_null).is_sorted());
        tail[2] = 0;
        CHECK(Series::flat_i64(tail.data(), 3, &last_null).is_sorted());
        dstd::Vector<std::int64_t> head{0, 1, 2};
        const std::uint8_t head_null = 0b110;
        CHECK_FALSE(Series::flat_i64(head.data(), 3, &head_null).is_sorted());

        dstd::Vector<std::int64_t> sorted{1, 5, 10};
        dstd::Vector<std::int64_t> query{7};
        const std::uint8_t none = 0;
        Series at =
            Series::flat_i64(sorted.data(), 3)
                .search_sorted(Series::flat_i64(query.data(), 1, &none));
        CHECK(at.data<std::int64_t>()[0] == 3);
    }

    TEST_CASE("A2 drop_nulls") {
        dstd::Vector<std::int64_t> v{9, 8, 7, 6};
        std::uint8_t bitmap = 0b0000'0101;  // rows 0, 2 valid
        Series c = Series::flat_i64(v.data(), 4, &bitmap);
        REQUIRE(c.null_count() == 2);
        Series kept = materialize(c.drop_nulls());
        REQUIRE(kept.length() == 2);
        CHECK(kept.data<std::int64_t>()[0] == 9);
        CHECK(kept.data<std::int64_t>()[1] == 7);
    }

    TEST_CASE("A2 is_in") {
        dstd::Vector<std::int64_t> v{1, 2, 3, 4, 5};
        Series c = Series::flat_i64(v.data(), 5);
        dstd::Vector<std::int64_t> vals{2, 4, 6};
        Series cv = Series::flat_i64(vals.data(), 3);
        Series m = c.is_in(cv);
        dstd::Vector<bool> exp{false, true, false, true, false};
        for (std::int64_t i = 0; i < 5; ++i)
            CHECK(bit(m, i) == exp[static_cast<std::size_t>(i)]);

        // FLAT Float64 + small needle set takes the SIMD broadcast path; check
        // parity against a scalar reference over >64 rows.
        const std::int64_t n = 200;
        dstd::Vector<double> fv(n);
        for (std::int64_t i = 0; i < n; ++i) fv[i] = static_cast<double>(i % 7);
        dstd::Vector<double> needles{1.0, 4.0, 6.0};
        Series fm = Series::flat_f64(fv.data(), n)
                        .is_in(Series::flat_f64(needles.data(), 3));
        for (std::int64_t i = 0; i < n; ++i) {
            const double x = fv[static_cast<std::size_t>(i)];
            const bool want = (x == 1.0 || x == 4.0 || x == 6.0);
            CHECK(bit(fm, i) == want);
        }
    }

    TEST_CASE("is_in on integers is exact above 2^53 and keeps signs apart") {
        // 2^63 and 2^63 + 1 are one double; the integer path tells them apart.
        const std::uint64_t big = std::uint64_t{1} << 63;
        dstd::Vector<std::uint64_t> v{big, big + 1, 7, 0};
        Series c = Series::flat(TypeId::Uint64, v.data(), 4);
        dstd::Vector<std::uint64_t> needle{big + 1};
        Series m = c.is_in(Series::flat(TypeId::Uint64, needle.data(), 1));
        CHECK_FALSE(bit(m, 0));
        CHECK(bit(m, 1));
        CHECK_FALSE(bit(m, 2));
        // An Int64 needle -1 is not Uint64 2^64 - 1; 7 matches across types.
        dstd::Vector<std::int64_t> mixed{-1, 7};
        Series s = c.is_in(Series::flat_i64(mixed.data(), 2));
        CHECK_FALSE(bit(s, 0));
        CHECK(bit(s, 2));
        dstd::Vector<std::uint64_t> top{~std::uint64_t{0}};
        dstd::Vector<std::int64_t> neg{-1, 3};
        Series signed_col = Series::flat_i64(neg.data(), 2);
        Series t =
            signed_col.is_in(Series::flat(TypeId::Uint64, top.data(), 1));
        CHECK_FALSE(bit(t, 0));
        CHECK_FALSE(bit(t, 1));
    }

    TEST_CASE("is_in across integers and floats matches only exact values") {
        // 2^53 + 1 rounds to the double 2^53, which must not match it.
        const std::uint64_t two53 = std::uint64_t{1} << 53;
        dstd::Vector<std::uint64_t> u{two53 + 1, two53, 3};
        Series uc = Series::flat(TypeId::Uint64, u.data(), 3);
        dstd::Vector<double> d{9007199254740992.0, 3.5, -1.0};
        Series m = uc.is_in(Series::flat_f64(d.data(), 3));
        CHECK_FALSE(bit(m, 0));
        CHECK(bit(m, 1));
        CHECK_FALSE(bit(m, 2));
        // A float column takes an integer needle only when a double holds it.
        dstd::Vector<double> f{9007199254740992.0, 2.0};
        Series fc = Series::flat_f64(f.data(), 2);
        dstd::Vector<std::int64_t> ints{9007199254740993LL, 2};
        Series k = fc.is_in(Series::flat_i64(ints.data(), 2));
        CHECK_FALSE(bit(k, 0));
        CHECK(bit(k, 1));
    }

    TEST_CASE("A2 sort / head / tail / reverse") {
        dstd::Vector<std::int64_t> v{3, 1, 2};
        Series c = Series::flat_i64(v.data(), 3);

        Series s = c.sort();
        CHECK(s.data<std::int64_t>()[0] == 1);
        CHECK(s.data<std::int64_t>()[2] == 3);
        Series sd = c.sort(true);
        CHECK(sd.data<std::int64_t>()[0] == 3);
        CHECK(sd.data<std::int64_t>()[2] == 1);

        Series h = c.head(2);
        REQUIRE(h.length() == 2);
        CHECK(h.data<std::int64_t>()[0] == 3);
        CHECK(h.data<std::int64_t>()[1] == 1);
        Series t = c.tail(2);
        REQUIRE(t.length() == 2);
        CHECK(t.data<std::int64_t>()[0] == 1);
        CHECK(t.data<std::int64_t>()[1] == 2);
        CHECK(c.head(10).length() == 3);  // clamp

        Series r = c.reverse();
        CHECK(r.data<std::int64_t>()[0] == 2);
        CHECK(r.data<std::int64_t>()[2] == 3);
    }

    TEST_CASE("A2 shift") {
        dstd::Vector<std::int64_t> v{10, 20, 30, 40};
        Series c = Series::flat_i64(v.data(), 4);

        Series lag = c.shift(1);
        REQUIRE(lag.length() == 4);
        CHECK(lag.is_null(0));
        CHECK(lag.data<std::int64_t>()[1] == 10);
        CHECK(lag.data<std::int64_t>()[3] == 30);

        Series lead = c.shift(-1);
        CHECK(lead.data<std::int64_t>()[0] == 20);
        CHECK(lead.data<std::int64_t>()[2] == 40);
        CHECK(lead.is_null(3));
    }

    TEST_CASE("A2 top_k / bottom_k") {
        dstd::Vector<std::int64_t> v{50, 10, 90, 30, 70};
        Series c = Series::flat_i64(v.data(), 5);
        Series tk = c.top_k(2);
        REQUIRE(tk.length() == 2);
        CHECK(tk.data<std::int64_t>()[0] == 90);
        CHECK(tk.data<std::int64_t>()[1] == 70);
        Series bk = c.bottom_k(2);
        REQUIRE(bk.length() == 2);
        CHECK(bk.data<std::int64_t>()[0] == 10);
        CHECK(bk.data<std::int64_t>()[1] == 30);
    }

    TEST_CASE("A2 sample is deterministic") {
        dstd::Vector<std::int64_t> v(10);
        for (std::int64_t i = 0; i < 10; ++i)
            v[static_cast<std::size_t>(i)] = i;
        Series c = Series::flat_i64(v.data(), 10);

        Series s1 = c.sample(4, 42);
        Series s2 = c.sample(4, 42);
        REQUIRE(s1.length() == 4);
        REQUIRE(s2.length() == 4);
        for (std::int64_t i = 0; i < 4; ++i)
            CHECK(s1.data<std::int64_t>()[i] == s2.data<std::int64_t>()[i]);
        // Ascending row order preserved (v[i] == i), so values increase.
        for (std::int64_t i = 1; i < 4; ++i)
            CHECK(s1.data<std::int64_t>()[i] > s1.data<std::int64_t>()[i - 1]);
        CHECK(c.sample(100, 1).length() == 10);  // clamp
    }

    TEST_CASE("from_borrowed shares the buffer and releases exactly once") {
        dstd::Vector<std::int64_t> v{10, 20, 30, 40};
        static int releases = 0;
        releases = 0;
        {
            Series s = Series::from_borrowed(
                TypeId::Int64, v.data(), static_cast<std::int64_t>(v.size()),
                nullptr, [](void*) { ++releases; }, nullptr);
            REQUIRE(s.valid());
            REQUIRE(s.length() == 4);
            // Zero-copy: the column points straight at the caller's buffer.
            CHECK(s.data<std::int64_t>() == v.data());
            CHECK(s.data<std::int64_t>()[2] == 30);
            CHECK(releases == 0);  // still borrowed
        }
        CHECK(releases == 1);      // released once on destruction
    }

    TEST_CASE("from_borrowed takes ownership of a move-in owner") {
        // The owner backs the borrowed buffer; destroying the Series frees it.
        struct Owner {
            dstd::Vector<double> data;
            int* counter;
            Owner(dstd::Vector<double> d, int* c)
                : data(std::move(d)), counter(c) {}
            Owner(Owner&& o) noexcept
                : data(std::move(o.data)), counter(o.counter) {
                o.counter = nullptr;  // only the live owner counts its death
            }
            Owner& operator=(Owner&&) = delete;
            ~Owner() {
                if (counter) ++*counter;
            }
        };
        int destroyed = 0;
        dstd::Vector<double> src{1.5, 2.5, 3.5};
        const double* base = src.data();
        {
            Owner owner{std::move(src), &destroyed};
            const double* data = owner.data.data();
            Series s = Series::from_borrowed(
                TypeId::Float64, data,
                static_cast<std::int64_t>(owner.data.size()), std::move(owner));
            REQUIRE(s.valid());
            CHECK(s.data<double>() == base);  // no copy of the moved buffer
            CHECK(s.data<double>()[1] == 2.5);
            CHECK(destroyed == 0);
        }
        CHECK(destroyed == 1);  // the held owner is destroyed exactly once
    }

    TEST_CASE("from_borrowed rejects a variable-width type") {
        static int releases = 0;
        releases = 0;
        char bytes[4] = {0};
        Series s = Series::from_borrowed(
            TypeId::String, bytes, 1, nullptr, [](void*) { ++releases; },
            nullptr);
        CHECK_FALSE(s.valid());
        CHECK(releases == 1);  // rejection still runs release once
    }
}
TEST_CASE("slicing a Bool column respects bit packing") {
    // Bool data is bit-packed ((n+7)/8 bytes) while byte_width(Bool) is 1, so
    // a byte-stride slice both read the wrong bits and ran past the end of the
    // buffer.
    dstd::Vector<bool> vals;
    for (int i = 0; i < 40; ++i) vals.push_back(i % 3 == 0);

    dstd::Vector<std::uint8_t> packed((vals.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < vals.size(); ++i)
        if (vals[i]) packed[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));

    dataframe::Series col{
        dftu_series_new_flat(DFTU_TYPE_BOOL, packed.data(),
                             static_cast<std::int64_t>(vals.size()), nullptr)};
    REQUIRE(col.valid());

    for (std::int64_t off : {std::int64_t{0}, std::int64_t{1}, std::int64_t{7},
                             std::int64_t{8}, std::int64_t{13}}) {
        const std::int64_t n = 11;
        dataframe::Series s{dftu_series_slice(col.handle(), off, n)};
        REQUIRE(s.valid());
        REQUIRE(s.length() == n);
        const auto* bits =
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle()));
        for (std::int64_t i = 0; i < n; ++i) {
            const bool got = ((bits[i >> 3] >> (i & 7)) & 1u) != 0;
            CHECK(got == vals[static_cast<std::size_t>(off + i)]);
        }
    }
}

TEST_CASE("a column and its slices count their nulls at any bit and length") {
    constexpr std::int64_t N = 200;
    dstd::Vector<std::int64_t> values(N, 7);
    dstd::Vector<std::uint8_t> valid((N + 7) / 8, 0);
    dstd::Vector<bool> is_valid;
    std::uint32_t state = 12345;
    for (std::int64_t i = 0; i < N; ++i) {
        state = state * 1103515245U + 12345U;
        const bool ok = ((state >> 16) % 3) != 0;
        is_valid.push_back(ok);
        if (ok) valid[static_cast<std::size_t>(i >> 3)] |= 1U << (i & 7);
    }
    // Bits past the length hold ones: a count must not read them.
    for (std::int64_t i = N; i < static_cast<std::int64_t>(valid.size()) * 8;
         ++i)
        valid[static_cast<std::size_t>(i >> 3)] |= 1U << (i & 7);
    auto nulls_in = [&](std::int64_t off, std::int64_t len) {
        std::int64_t n = 0;
        for (std::int64_t i = off; i < off + len; ++i)
            if (!is_valid[static_cast<std::size_t>(i)]) ++n;
        return n;
    };
    for (std::int64_t len = 0; len <= 130; ++len) {
        dataframe::Series col{dftu_series_new_flat(
            DFTU_TYPE_INT64, values.data(), len, valid.data())};
        REQUIRE(col.valid());
        CHECK(col.null_count() == nulls_in(0, len));
    }
    dataframe::Series whole{
        dftu_series_new_flat(DFTU_TYPE_INT64, values.data(), N, valid.data())};
    REQUIRE(whole.valid());
    for (std::int64_t off : {0, 1, 7, 8, 9, 63, 64, 65, 129}) {
        for (std::int64_t len = 0; len <= 70; ++len) {
            dataframe::Series part{dftu_series_slice(whole.handle(), off, len)};
            REQUIRE(part.valid());
            CHECK(part.null_count() == nulls_in(off, len));
        }
    }
}

TEST_CASE("a column of no row or of a negative length counts no null") {
    dstd::Vector<std::int8_t> values(16, 7);
    dstd::Vector<std::uint8_t> valid(2, 0);
    for (std::int64_t n : {INT64_C(0), INT64_C(-1), INT64_C(-8), INT64_C(-64),
                           std::numeric_limits<std::int64_t>::min()}) {
        dftu_series* held = dftu_series_new_flat_borrowed(
            DFTU_TYPE_INT8, values.data(), n, valid.data(), nullptr, nullptr);
        REQUIRE(held != nullptr);
        CHECK(dftu_series_null_count(held) == 0);
        dftu_series_free(held);
    }
}

TEST_CASE("Series::data_type() round-trips a List<Int64> column") {
    dstd::Vector<std::int64_t> items{1, 2, 3, 4};
    dstd::Vector<std::int32_t> offsets{0, 2, 4};
    dataframe::Series list_col = dataframe::Series::list(
        offsets, dataframe::Series::flat_i64(items.data(), 4));
    REQUIRE(list_col.valid());

    dataframe::DataType dt = list_col.data_type();
    CHECK(dt.id == dataframe::TypeId::List);
    REQUIRE(dt.fields.size() == 1);
    CHECK(dt.fields[0].type.id == dataframe::TypeId::Int64);
    CHECK(dt.fields[0].type.fields.empty());
}

TEST_CASE("Series::data_type() round-trips a Struct{a:Int64,b:String}") {
    dstd::Vector<std::int64_t> a{1, 2, 3};
    dstd::Vector<Series> fields;
    fields.push_back(dataframe::Series::flat_i64(a.data(), 3));
    fields.push_back(dataframe::Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"x", "y", "z"})));
    dataframe::Series st =
        dataframe::Series::structs({"a", "b"}, std::move(fields));
    REQUIRE(st.valid());

    dataframe::DataType dt = st.data_type();
    CHECK(dt.id == dataframe::TypeId::Struct);
    REQUIRE(dt.fields.size() == 2);
    CHECK(dt.fields[0].name == "a");
    CHECK(dt.fields[0].type.id == dataframe::TypeId::Int64);
    CHECK(dt.fields[1].name == "b");
    CHECK(dt.fields[1].type.id == dataframe::TypeId::String);
}

TEST_CASE("List<Int64> and List<String> report different DataTypes") {
    dstd::Vector<std::int32_t> offsets{0, 2};
    dstd::Vector<std::int64_t> ints{1, 2};
    dataframe::Series int_list = dataframe::Series::list(
        offsets, dataframe::Series::flat_i64(ints.data(), 2));
    dataframe::Series str_list = dataframe::Series::list(
        offsets, dataframe::Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"a", "b"})));

    CHECK(int_list.data_type() != str_list.data_type());
    CHECK(int_list.data_type() ==
          dataframe::list_of(dataframe::scalar(dataframe::TypeId::Int64)));
    CHECK(str_list.data_type() ==
          dataframe::list_of(dataframe::scalar(dataframe::TypeId::String)));
}

TEST_CASE(
    "dftu_series_field_name reports a struct's field names, NULL out of "
    "range") {
    dstd::Vector<std::int64_t> a{1};
    dstd::Vector<double> b{2.0};
    dstd::Vector<Series> fields;
    fields.push_back(dataframe::Series::flat_i64(a.data(), 1));
    fields.push_back(dataframe::Series::flat_f64(b.data(), 1));
    dataframe::Series st =
        dataframe::Series::structs({"first", "second"}, std::move(fields));
    REQUIRE(st.valid());

    std::size_t len = 0;
    const char* n0 = dftu_series_field_name(st.handle(), 0, &len);
    REQUIRE(n0 != nullptr);
    CHECK(dstd::String(n0, len) == "first");
    const char* n1 = dftu_series_field_name(st.handle(), 1, nullptr);
    REQUIRE(n1 != nullptr);
    CHECK(dstd::String(n1) == "second");
    CHECK(dftu_series_field_name(st.handle(), 2, &len) == nullptr);
    CHECK(dftu_series_field_name(st.handle(), -1, &len) == nullptr);
}

TEST_CASE("a struct field name with a NUL byte crosses the C API whole") {
    const dstd::String name("a\0b", 3);
    dstd::Vector<std::int64_t> a{1};
    dstd::Vector<Series> fields;
    fields.push_back(dataframe::Series::flat_i64(a.data(), 1));
    dataframe::Series st = dataframe::Series::structs(
        dstd::Span<const dstd::String>(&name, 1), std::move(fields));
    REQUIRE(st.valid());

    std::size_t len = 0;
    const char* got = dftu_series_field_name(st.handle(), 0, &len);
    REQUIRE(got != nullptr);
    CHECK(len == 3);
    CHECK(dstd::String(got, len) == name);
    CHECK(st.field_name(0) == name);
}

TEST_CASE("string_at reads dictionary, selection and null rows") {
    const dstd::Vector<dstd::String> v = {"x", "x", "y", "x", "z"};
    Series dict = Series::strings(v).dictionary_encode();
    REQUIRE(dict.encoding() == Encoding::Dictionary);
    CHECK(dict.string_at(2) == "y");
    CHECK(dict.string_at(0) == "x");
    CHECK(dict.string_at(4) == "z");

    dstd::Vector<std::uint8_t> keep{0b0001'0101};  // rows 0, 2, 4
    Series picked = dict.filter(Series::flat(TypeId::Bool, keep.data(), 5));
    REQUIRE(picked.valid());
    REQUIRE(picked.length() == 3);
    CHECK(picked.string_at(0) == "x");
    CHECK(picked.string_at(1) == "y");
    CHECK(picked.string_at(2) == "z");

    const dstd::Vector<dstd::StringView> sv = {"a", "b", "a"};
    const std::uint8_t valid[1] = {0x05};
    Series with_null = Series::strings(sv, valid).dictionary_encode();
    REQUIRE(with_null.is_null(1));
    CHECK(with_null.string_at(0) == "a");
    CHECK(with_null.string_at(1).empty());
    CHECK(with_null.string_at(2) == "a");
}

TEST_CASE("string_at reads a LargeString dictionary") {
    auto* h = new dftu_series();
    h->type = TypeId::LargeString;
    h->length = 3;
    const std::int64_t offs[4] = {0, 1, 2, 3};
    h->offsets = dftracer::utils::dataframe::new_buffer(sizeof(offs));
    std::memcpy(dftracer::utils::dataframe::writable(h->offsets), offs,
                sizeof(offs));
    h->data = dftracer::utils::dataframe::new_buffer(3);
    std::memcpy(dftracer::utils::dataframe::writable(h->data), "pqp", 3);
    Series large{h};
    Series dict = large.dictionary_encode();
    REQUIRE(dict.encoding() == Encoding::Dictionary);
    CHECK(dict.string_at(0) == "p");
    CHECK(dict.string_at(1) == "q");
    CHECK(dict.string_at(2) == "p");
}

TEST_CASE("dftu_series_string_at returns null and length 0 when no value") {
    const dstd::Vector<dstd::StringView> sv = {"a", "b", "a"};
    const std::uint8_t valid[1] = {0x05};
    Series dict = Series::strings(sv, valid).dictionary_encode();
    std::int64_t len = 7;
    const char* p = dftu_series_string_at(dict.handle(), 2, &len);
    REQUIRE(p != nullptr);
    CHECK(dstd::String(p, static_cast<std::size_t>(len)) == "a");

    len = 7;
    CHECK(dftu_series_string_at(dict.handle(), 1, &len) == nullptr);
    CHECK(len == 0);
    len = 7;
    CHECK(dftu_series_string_at(dict.handle(), 3, &len) == nullptr);
    CHECK(len == 0);
    len = 7;
    CHECK(dftu_series_string_at(dict.handle(), -1, &len) == nullptr);
    CHECK(len == 0);

    const std::int64_t iv[2] = {1, 2};
    Series ints = Series::flat_i64(iv, 2);
    len = 7;
    CHECK(dftu_series_string_at(ints.handle(), 0, &len) == nullptr);
    CHECK(len == 0);
}

TEST_CASE("Series::strings refuses more than INT32_MAX total bytes") {
    constexpr std::size_t MAX_BYTES = 2147483647u;
    Series::check_string_bytes(MAX_BYTES);
    auto result = fresh_process::run("Series::strings past INT32_MAX scenario");
    CHECK(result.aborted_with("String column exceeds INT32_MAX bytes"));
}

TEST_CASE("Series::strings past INT32_MAX scenario" * doctest::skip()) {
    fresh_process::announce_abort();
    // The sizes are summed before any byte is read, so the pointer is never
    // dereferenced.
    const char byte = 'x';
    const dstd::StringView big(&byte, std::size_t{1} << 30);
    const dstd::Vector<dstd::StringView> views = {big, big, big};
    (void)Series::strings(dstd::Span<const dstd::StringView>(views));
}

TEST_CASE("dftu_series_new_string rejects wrapped offsets") {
    const std::int32_t offsets[2] = {0, -5};
    CHECK(dftu_series_new_string(DFTU_TYPE_STRING, offsets, "abc", 1,
                                 nullptr) == nullptr);
}

TEST_CASE("a Series has no name until it is given one") {
    const std::int64_t v[3] = {1, 2, 3};
    Series s = Series::flat_i64(v, 3);
    CHECK(s.name().empty());
    std::size_t len = 7;
    CHECK(dftu_series_name(s.handle(), &len) == nullptr);
    CHECK(len == 0);
    CHECK(dftu_series_name(nullptr, &len) == nullptr);
    CHECK(len == 0);
    CHECK(dftu_series_rename(nullptr, "x", 1) == nullptr);
}

TEST_CASE("rename gives a new handle sharing the buffers") {
    const std::int64_t v[3] = {1, 2, 3};
    Series s = Series::flat_i64(v, 3);
    Series named = s.rename("latency");
    CHECK(named.name() == "latency");
    CHECK(s.name().empty());
    CHECK(named.data<std::int64_t>() == s.data<std::int64_t>());

    std::size_t len = 0;
    const char* p = dftu_series_name(named.handle(), &len);
    CHECK(dstd::StringView(p, len) == "latency");

    CHECK(named.rename("").name().empty());
    dftu_series* cleared = dftu_series_rename(named.handle(), nullptr, 4);
    CHECK(dftu_series_name(cleared, nullptr) == nullptr);
    dftu_series_free(cleared);
    CHECK(named.rename("other").name() == "other");
    CHECK(named.name() == "latency");
}

TEST_CASE("share and slice keep the name") {
    const std::int64_t v[4] = {1, 2, 3, 4};
    Series s = Series::flat_i64(v, 4).rename("x");
    CHECK(s.share().name() == "x");
    CHECK(s.slice(1, 2).name() == "x");
    CHECK(s.as_json().name().empty());
    Series text =
        Series::strings(dstd::Vector<dstd::String>{"1", "2"}).rename("t");
    CHECK(text.as_json().name() == "t");
}

TEST_CASE("an unary op keeps the name and a binary op keeps a common one") {
    const std::int64_t v[3] = {-1, 2, -3};
    Series a = Series::flat_i64(v, 3).rename("x");
    Series same = Series::flat_i64(v, 3).rename("x");
    Series other = Series::flat_i64(v, 3).rename("y");
    Series bare = Series::flat_i64(v, 3);

    CHECK(a.abs().name() == "x");
    CHECK(a.cumsum().name() == "x");
    CHECK(a.gt(0).name() == "x");
    CHECK((a + 1).name() == "x");
    CHECK(a.rolling(RollingOp::Sum, 2).name() == "x");
    CHECK(a.sort().name() == "x");
    CHECK(a.head(2).name() == "x");
    CHECK(a.filter(a.gt(0)).name() == "x");
    CHECK(a.argsort().name() == "x");
    CHECK(bare.abs().name().empty());

    CHECK(a.add(same).name() == "x");
    CHECK((a - same).name() == "x");
    CHECK(a.floordiv(same).name() == "x");
    CHECK(a.add(other).name().empty());
    CHECK(a.add(bare).name().empty());
    CHECK(bare.add(a).name().empty());
    CHECK(bare.add(bare).name().empty());
}

TEST_CASE("DataFrame::column names the series with the column name") {
    const std::int64_t v[2] = {1, 2};
    DataFrame f;
    f.names.emplace_back("a");
    f.columns.push_back(Series::flat_i64(v, 2));
    f.names.emplace_back("b");
    f.columns.push_back(Series::flat_i64(v, 2).rename("other"));
    CHECK(f.column("a").name() == "a");
    CHECK(f.column("b").name() == "b");
    CHECK(!f.column("missing").valid());
}

TEST_CASE(
    "DataFrame::column shares the frame's name bytes and allocates none") {
    const std::int64_t v[2] = {1, 2};
    DataFrame f;
    f.names.emplace_back("a_column_name_longer_than_any_small_buffer");
    f.columns.push_back(Series::flat_i64(v, 2));
    const dstd::StringView name = f.names[0].view();

    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("series_name");
    memory::detail::Scope scope{*pool};
    const std::size_t before_share = pool->blocks();
    Series shared = f.columns[0].share();
    const std::size_t share_blocks = pool->blocks() - before_share;

    const std::size_t before = pool->blocks();
    Series first = f.column(name);
    Series second = f.column(name);
    CHECK(pool->blocks() - before == 2 * share_blocks);
    CHECK(first.name().data() == f.names[0].data());
    CHECK(second.name().data() == f.names[0].data());
    CHECK(first.name() == name);
}

TEST_CASE("the name survives the native byte form") {
    const std::int64_t v[2] = {1, 2};
    Series s = Series::flat_i64(v, 2).rename("kept");
    dstd::String bytes;
    REQUIRE(spill::put_series(bytes, s));
    const auto* p = reinterpret_cast<const std::uint8_t*>(bytes.data());
    auto back = spill::get_series(p, p + bytes.size());
    REQUIRE(back);
    CHECK(back->name() == "kept");

    dstd::String plain;
    REQUIRE(spill::put_series(plain, Series::flat_i64(v, 2)));
    p = reinterpret_cast<const std::uint8_t*>(plain.data());
    auto bare = spill::get_series(p, p + plain.size());
    REQUIRE(bare);
    CHECK(bare->name().empty());
}

TEST_CASE("string_at reads a SELECTION column from filter") {
    Series s = Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"alpha", "beta", "gamma"}));
    // Bool is bit-packed: keep rows 0 and 2.
    dstd::Vector<std::uint8_t> keep{0b0000'0101};
    Series mask = Series::flat(TypeId::Bool, keep.data(), 3);
    Series sel = s.filter(mask);

    REQUIRE(sel.valid());
    REQUIRE(sel.length() == 2);
    CHECK(sel.string_at(0) == "alpha");
    CHECK(sel.string_at(1) == "gamma");

    Series flat = sel.materialize();
    REQUIRE(flat.is_flat());
    REQUIRE(flat.length() == 2);
    CHECK(flat.string_at(0) == "alpha");
    CHECK(flat.string_at(1) == "gamma");
}

TEST_CASE(
    "a null entry of a filter mask selects no row, whatever its data bit") {
    Series s = Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"a", "b", "c", "d", "e"}));
    // Rows 0, 2 and 4 are true by data; row 2 is null, so it is not kept.
    dstd::Vector<std::uint8_t> bits{0b0001'0101};
    dstd::Vector<std::uint8_t> valid{0b0001'1011};
    Series mask = Series::flat(TypeId::Bool, bits.data(), 5, valid.data());
    Series kept = s.filter(mask).materialize();
    REQUIRE(kept.length() == 2);
    CHECK(kept.string_at(0) == "a");
    CHECK(kept.string_at(1) == "e");

    DataFrame df;
    df.names = dstd::make_shared_strings({"s"});
    df.columns.push_back(s.share());
    DataFrame out = df.filter(mask);
    REQUIRE(out.num_rows() == 2);
}

TEST_CASE("a Bool scan counts its trues, as the group path does") {
    // True, null, false, true.
    dstd::Vector<std::uint8_t> bits{0b0000'1001};
    dstd::Vector<std::uint8_t> valid{0b0000'1101};
    for (const std::uint8_t* v :
         {static_cast<const std::uint8_t*>(nullptr),
          static_cast<const std::uint8_t*>(valid.data())}) {
        Series in = Series::flat(TypeId::Bool, bits.data(), 4, v);
        Series sum = dataframe::cumsum(in);
        REQUIRE(sum.type() == TypeId::Int64);
        CHECK(sum.data<std::int64_t>()[0] == 1);
        CHECK(sum.data<std::int64_t>()[2] == 1);
        CHECK(sum.data<std::int64_t>()[3] == 2);
        CHECK(sum.is_null(1) == (v != nullptr));
        Series prod = dataframe::cum_prod(in);
        REQUIRE(prod.type() == TypeId::Int64);
        CHECK(prod.data<std::int64_t>()[2] == 0);
        CHECK(prod.data<std::int64_t>()[3] == 0);
        Series hi = dataframe::cummax(in);
        REQUIRE(hi.type() == TypeId::Bool);
        CHECK(bit(hi, 0));
        CHECK(bit(hi, 2));
        CHECK(bit(hi, 3));
        CHECK(hi.is_null(1) == (v != nullptr));
        Series lo = dataframe::cummin(in);
        REQUIRE(lo.type() == TypeId::Bool);
        CHECK(bit(lo, 0));
        CHECK_FALSE(bit(lo, 2));
        CHECK_FALSE(bit(lo, 3));
    }
}

TEST_CASE("a date or time diff is a Duration of its own unit") {
    // A Date32 counts days, so its Duration counts seconds.
    dstd::Vector<std::int32_t> days{0, 2, 9};
    Series d32 = Series::flat(TypeId::Date32, days.data(), 3);
    Series from_days = dataframe::diff(d32);
    REQUIRE(from_days.type() == TypeId::Duration);
    CHECK(from_days.handle()->time_unit() == TimeUnit::Second);
    CHECK(from_days.is_null(0));
    CHECK(from_days.data<std::int64_t>()[1] == 2 * 86400);
    CHECK(from_days.data<std::int64_t>()[2] == 7 * 86400);

    // A Date64 already counts milliseconds.
    dstd::Vector<std::int64_t> ms{0, 2 * 86'400'000LL, 9 * 86'400'000LL};
    Series d64 = Series::flat(TypeId::Date64, ms.data(), 3);
    Series from_ms = dataframe::diff(d64);
    REQUIRE(from_ms.type() == TypeId::Duration);
    CHECK(from_ms.handle()->time_unit() == TimeUnit::Milli);
    CHECK(from_ms.data<std::int64_t>()[1] == 2 * 86'400'000LL);
    CHECK(from_ms.data<std::int64_t>()[2] == 7 * 86'400'000LL);

    // A Time32 keeps the unit it stores, and a null row stays null.
    dstd::Vector<std::int32_t> secs{3600, 10800, 7200};
    dstd::Vector<std::uint8_t> valid{0b0000'0011};
    Series t32 = Series::flat(TypeId::Time32, secs.data(), 3, valid.data());
    t32.handle()->set_time_unit(TimeUnit::Second);
    Series from_secs = dataframe::diff(t32);
    REQUIRE(from_secs.type() == TypeId::Duration);
    CHECK(from_secs.handle()->time_unit() == TimeUnit::Second);
    CHECK(from_secs.data<std::int64_t>()[1] == 7200);
    CHECK(from_secs.is_null(2));
}

TEST_CASE("a date minus a date is the Duration its diff carries") {
    dstd::Vector<std::int32_t> a{1, 10};
    dstd::Vector<std::int32_t> b{0, 3};
    Series x = Series::flat(TypeId::Date32, a.data(), 2);
    Series y = Series::flat(TypeId::Date32, b.data(), 2);
    Series delta = dataframe::sub(x, y);
    REQUIRE(delta.type() == TypeId::Duration);
    CHECK(delta.handle()->time_unit() == TimeUnit::Second);
    CHECK(delta.data<std::int64_t>()[0] == 86400);
    CHECK(delta.data<std::int64_t>()[1] == 7 * 86400);
}
