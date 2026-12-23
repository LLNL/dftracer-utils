// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <stdexcept>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// Two groups (k = 0 rows 0,2,4,6; k = 1 rows 1,3,5,7) over a `by` ordering
// column, a name/alt pair of String value columns, a one-hot bit column, a
// repeating tag column and y = 2*by + 1 (an exact linear fit against `by`).
struct Sample {
    dstd::Vector<std::int64_t> k{0, 1, 0, 1, 0, 1, 0, 1};
    dstd::Vector<std::int64_t> by{5, 1, 2, 8, 9, 3, 4, 7};
    dstd::Vector<std::int64_t> bits{1, 2, 4, 8, 16, 32, 64, 128};
    dstd::Vector<std::int64_t> yv{11, 3, 5, 17, 19, 7, 9, 15};
    dstd::Vector<dstd::String> name{"a", "b", "c", "d", "e", "f", "g", "h"};
    dstd::Vector<dstd::String> alt{"A", "B", "C", "D", "E", "F", "G", "H"};
    dstd::Vector<dstd::String> tag{"x", "x", "x", "y", "y", "z", "x", "w"};
    Series sk, sby, sbits, syv, sname, salt, stag;
    dstd::Vector<const Series*> keys, values;

    Sample() {
        sk = Series::flat_i64(k.data(), 8);
        sby = Series::flat_i64(by.data(), 8);
        sbits = Series::flat_i64(bits.data(), 8);
        syv = Series::flat_i64(yv.data(), 8);
        sname = Series::strings(name);
        salt = Series::strings(alt);
        stag = Series::strings(tag);
        keys = {&sk};
        values = {&sname, &sby, &sbits, &stag, &syv, &salt};
    }
};

// value_col indices into Sample::values.
constexpr std::int32_t VC_NAME = 0;
constexpr std::int32_t VC_BY = 1;
constexpr std::int32_t VC_BITS = 2;
constexpr std::int32_t VC_TAG = 3;
constexpr std::int32_t VC_YV = 4;

AggSpec quantile_spec(std::int32_t value_col, dstd::String out, double q,
                      Interpolation interp) {
    AggSpec s{AggOp::Quantile, value_col, std::move(out), q};
    s.interp = interp;
    return s;
}

dstd::Vector<AggSpec> all_specs() {
    return {
        AggSpec{AggOp::ArgMin, VC_NAME, "argmin", 0.0, VC_BY},
        AggSpec{AggOp::BitOr, VC_BITS, "bit_or"},
        AggSpec{AggOp::Distinct, VC_NAME, "distinct"},
        AggSpec{AggOp::ListSorted, VC_NAME, "list_sorted", 0.0, VC_BY},
        AggSpec{AggOp::TopK, VC_NAME, "topk", 2.0, VC_BY},
        AggSpec{AggOp::BottomK, VC_NAME, "bottomk", 2.0, VC_BY},
        AggSpec{AggOp::ApproxTopK, VC_TAG, "approx_topk", 4.0},
        AggSpec{AggOp::Sample, VC_TAG, "sample", 8.0},
        AggSpec{AggOp::Corr, VC_YV, "corr", 0.0, VC_BY},
        AggSpec{AggOp::CovarPop, VC_YV, "covar_pop", 0.0, VC_BY},
        AggSpec{AggOp::CovarSamp, VC_YV, "covar_samp", 0.0, VC_BY},
        AggSpec{AggOp::RegrSlope, VC_YV, "regr_slope", 0.0, VC_BY},
        AggSpec{AggOp::RegrIntercept, VC_YV, "regr_intercept", 0.0, VC_BY},
        AggSpec{AggOp::RegrR2, VC_YV, "regr_r2", 0.0, VC_BY},
        AggSpec{AggOp::Prod, VC_BY, "prod"},
        quantile_spec(VC_BY, "q_linear", 0.4, Interpolation::Linear),
        quantile_spec(VC_BY, "q_nearest", 0.4, Interpolation::Nearest),
        quantile_spec(VC_YV, "q_mid", 0.4, Interpolation::Midpoint),
    };
}

// A fresh state over `specs` that has folded rows [begin, end) of the batch.
dataframe::AggStatePtr folded(dstd::Vector<AggSpec> specs,
                              dstd::Span<const Series* const> keys,
                              dstd::Span<const Series* const> values,
                              std::int64_t begin = 0, std::int64_t end = -1) {
    auto st = dataframe::agg_new(std::move(specs));
    dftu_utils_test::ok(
        dataframe::agg_accumulate(*st, keys, values, begin, end));
    return st;
}

// The state of rows [0, cut) and the state of rows [cut, end), merged: the
// second into the first when `into_low`, else the first into the second.
dataframe::AggStatePtr merged(dstd::Vector<AggSpec> specs,
                              dstd::Span<const Series* const> keys,
                              dstd::Span<const Series* const> values,
                              std::int64_t cut, std::int64_t end,
                              bool into_low) {
    auto lo = folded(specs, keys, values, 0, cut);
    auto hi = folded(specs, keys, values, cut, end);
    if (into_low) {
        dataframe::agg_merge(*lo, *hi);
        return lo;
    }
    dataframe::agg_merge(*hi, *lo);
    return hi;
}

// One cell as text, so a nested list/struct result is a single comparable
// value. Strings are verbatim, a list is "[a,b]", a struct "{a,b}".
dstd::String render(const Series& c, std::int64_t i) {
    switch (c.type()) {
        case TypeId::String:
            return dstd::String(c.string_at(i));
        case TypeId::List: {
            const std::int32_t* off = c.offsets();
            const Series vals = c.child(0);
            dstd::String out = "[";
            for (std::int32_t j = off[i]; j < off[i + 1]; ++j) {
                if (j > off[i]) out += ",";
                out += render(vals, j);
            }
            return dstd::fmt<"{}]">(out);
        }
        case TypeId::Struct: {
            dstd::String out = "{";
            for (std::int64_t f = 0; f < c.num_children(); ++f) {
                if (f) out += ",";
                out += render(c.child(f), i);
            }
            return dstd::fmt<"{}}">(out);
        }
        case TypeId::Uint64:
            return dstd::to_string(c.data<std::uint64_t>()[i]);
        case TypeId::Float64:
            return dstd::to_string(c.data<double>()[i]);
        default:
            return dstd::to_string(c.data<std::int64_t>()[i]);
    }
}

// Row index of key value `key` in a finalized frame keyed on one Int64 column.
std::int64_t row_of(const DataFrame& d, dstd::StringView key_name,
                    std::int64_t key) {
    const Series c = d.column(key_name);
    for (std::int64_t i = 0; i < d.num_rows(); ++i)
        if (c.data<std::int64_t>()[i] == key) return i;
    return -1;
}

void check_same(const DataFrame& a, const DataFrame& b) {
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    for (std::size_t c = 0; c < a.names.size(); ++c)
        for (std::int64_t r = 0; r < a.num_rows(); ++r)
            CHECK(render(a.columns[c], r) == render(b.columns[c], r));
}

// `want` is what `st` finalizes to after it is serialized and read back.
void check_round_trips(const dataframe::AggState& st, const DataFrame& want) {
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(st)));
    check_same(want, dataframe::agg_finalize(*back, "k"));
}

// Three rows of one group with a `by` column and two ArgMin specs on it, one
// for a string column `name` and one for `alt`.
struct ArgMinRows {
    explicit ArgMinRows(dstd::Vector<std::int64_t> by)
        : sk(Series::flat_i64(dstd::Vector<std::int64_t>{0, 0, 0}.data(), 3)),
          sby(Series::flat_i64(by.data(), 3)),
          sname(Series::strings(dstd::Vector<dstd::String>{"b", "a", "c"})),
          salt(Series::strings(dstd::Vector<dstd::String>{"B", "Z", "A"})),
          keys{&sk},
          values{&sname, &sby, &salt},
          specs{
              AggSpec{AggOp::ArgMin, 0, "min_name", 0.0, 1},
              AggSpec{AggOp::ArgMin, 2, "min_alt", 0.0, 1},
          } {}

    Series sk, sby, sname, salt;
    dstd::Vector<const Series*> keys;
    dstd::Vector<const Series*> values;
    dstd::Vector<AggSpec> specs;
};

// The two groups k = 0 (rows 0, 2, 4, 6) and k = 1 (rows 1, 3, 5, 7) over
// `values`: `whole` folds every row and round-trips the state, `halves` merges
// the two halves either way, so a case states only its specs and its checks.
struct TwoColumnRows {
    explicit TwoColumnRows(dstd::Vector<std::int64_t> values)
        : sk(Series::flat_i64(
              dstd::Vector<std::int64_t>{0, 1, 0, 1, 0, 1, 0, 1}.data(), 8)),
          sv(Series::flat_i64(values.data(), 8)),
          keys{&sk},
          values_{&sv} {}
    TwoColumnRows(const TwoColumnRows&) = delete;
    TwoColumnRows& operator=(const TwoColumnRows&) = delete;

    struct Whole {
        dataframe::AggStatePtr state;
        DataFrame want;
    };

    Whole whole(dstd::Vector<AggSpec> specs) const {
        Whole out;
        out.state = folded(std::move(specs), keys, values_);
        out.want = dataframe::agg_finalize(*out.state, "k");
        check_round_trips(*out.state, out.want);
        return out;
    }

    // Rows [0, cut) and [cut, 8) merged, the second into the first when
    // `into_low`.
    dataframe::AggStatePtr halves(dstd::Vector<AggSpec> specs, std::int64_t cut,
                                  bool into_low) const {
        return merged(std::move(specs), keys, values_, cut, 8, into_low);
    }

    Series sk, sv;
    dstd::Vector<const Series*> keys;
    dstd::Vector<const Series*> values_;
};

}  // namespace

TEST_CASE("extended aggregate ops produce the exact expected values") {
    Sample s;
    DataFrame r = dftu_utils_test::ok(dataframe::group_agg(
        s.keys, s.values, all_specs(), dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.num_rows() == 2);
    const std::int64_t g0 = row_of(r, "k", 0);
    const std::int64_t g1 = row_of(r, "k", 1);
    REQUIRE(g0 >= 0);
    REQUIRE(g1 >= 0);

    CHECK(dstd::String(r.column("argmin").string_at(g0)) == "c");
    CHECK(dstd::String(r.column("argmin").string_at(g1)) == "b");

    REQUIRE(r.column("bit_or").type() == TypeId::Uint64);
    CHECK(r.column("bit_or").data<std::uint64_t>()[g0] == 85u);
    CHECK(r.column("bit_or").data<std::uint64_t>()[g1] == 170u);

    REQUIRE(r.column("prod").type() == TypeId::Float64);
    CHECK(r.column("prod").data<double>()[g0] == doctest::Approx(360.0));
    CHECK(r.column("prod").data<double>()[g1] == doctest::Approx(168.0));

    // 4 distinct names per group, below the default k, so the KMV count is
    // exact.
    REQUIRE(r.column("distinct").type() == TypeId::Int64);
    CHECK(r.column("distinct").data<std::int64_t>()[g0] == 4);
    CHECK(r.column("distinct").data<std::int64_t>()[g1] == 4);

    CHECK(render(r.column("list_sorted"), g0) == "[c,g,a,e]");
    CHECK(render(r.column("list_sorted"), g1) == "[b,f,h,d]");

    CHECK(render(r.column("topk"), g0) == "[e,a]");
    CHECK(render(r.column("topk"), g1) == "[d,h]");

    CHECK(render(r.column("bottomk"), g0) == "[c,g]");
    CHECK(render(r.column("bottomk"), g1) == "[b,f]");

    CHECK(render(r.column("approx_topk"), g0) == "[{x,3},{y,1}]");
    CHECK(render(r.column("approx_topk"), g1) == "[{w,1},{x,1},{y,1},{z,1}]");

    CHECK(render(r.column("sample"), g0) == "[x,y]");
    CHECK(render(r.column("sample"), g1) == "[w,x,y,z]");

    CHECK(r.column("corr").data<double>()[g0] == doctest::Approx(1.0));
    CHECK(r.column("corr").data<double>()[g1] == doctest::Approx(1.0));
    CHECK(r.column("covar_pop").data<double>()[g0] == doctest::Approx(13.0));
    CHECK(r.column("covar_pop").data<double>()[g1] == doctest::Approx(16.375));
    CHECK(r.column("covar_samp").data<double>()[g0] ==
          doctest::Approx(52.0 / 3.0));
    CHECK(r.column("covar_samp").data<double>()[g1] ==
          doctest::Approx(65.5 / 3.0));
    CHECK(r.column("regr_slope").data<double>()[g0] == doctest::Approx(2.0));
    CHECK(r.column("regr_slope").data<double>()[g1] == doctest::Approx(2.0));
    CHECK(r.column("regr_intercept").data<double>()[g0] ==
          doctest::Approx(1.0));
    CHECK(r.column("regr_intercept").data<double>()[g1] ==
          doctest::Approx(1.0));
    CHECK(r.column("regr_r2").data<double>()[g0] == doctest::Approx(1.0));
    CHECK(r.column("regr_r2").data<double>()[g1] == doctest::Approx(1.0));

    // The by values of group 0 rank 2 4 5 9 and of group 1 rank 1 3 7 8; the
    // level 0.4 falls at rank position 1.2.
    CHECK(r.column("q_linear").data<double>()[g0] == doctest::Approx(4.2));
    CHECK(r.column("q_linear").data<double>()[g1] == doctest::Approx(3.8));
    CHECK(r.column("q_nearest").data<double>()[g0] == 4.0);
    CHECK(r.column("q_nearest").data<double>()[g1] == 3.0);
    // y = 2 * by + 1 ranks 5 9 11 19 and 3 7 15 17: the midpoint of ranks 1, 2.
    CHECK(r.column("q_mid").data<double>()[g0] == 10.0);
    CHECK(r.column("q_mid").data<double>()[g1] == 11.0);
}

TEST_CASE("Quantile form picks pandas' group formula or numpy's lerp") {
    const double inf = std::numeric_limits<double>::infinity();
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<double> v{95.7, inf, -inf, 5.0};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sv = Series::flat_f64(v.data(), 4);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sv};
    AggSpec pandas = quantile_spec(0, "pandas", 0.95, Interpolation::Linear);
    AggSpec numpy = quantile_spec(0, "numpy", 0.95, Interpolation::Linear);
    numpy.form = QuantileForm::Numpy;
    auto st = folded({pandas, numpy}, keys, values);
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    for (const DataFrame& r : {dataframe::agg_finalize(*st, "k"),
                               dataframe::agg_finalize(*back, "k")}) {
        const std::int64_t g0 = row_of(r, "k", 0);
        const std::int64_t g1 = row_of(r, "k", 1);
        // np.quantile([95.7, inf], 0.95) is inf - inf; pandas' group form is
        // inf.
        CHECK(r.column("pandas").data<double>()[g0] == inf);
        CHECK(std::isnan(r.column("numpy").data<double>()[g0]));
        CHECK(std::isnan(r.column("pandas").data<double>()[g1]));
        CHECK(r.column("numpy").data<double>()[g1] == -inf);
    }
}

TEST_CASE("Quantile skips nulls, ranks NaN last and is null with no value") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    dstd::Vector<std::int64_t> k{0, 0, 0, 0, 1, 1, 2};
    dstd::Vector<double> v{3.0, nan, 1.0, 2.0, 9.0, 7.0, 5.0};
    // Row 6 (group 2) is null: that group has no value.
    dstd::Vector<std::uint8_t> valid{0x3F};
    Series sk = Series::flat_i64(k.data(), 7);
    Series sv = Series::flat_f64(v.data(), 7, valid.data());
    dstd::Vector<AggSpec> specs{
        quantile_spec(0, "median", 0.5, Interpolation::Linear)};
    DataFrame r = dftu_utils_test::ok(dataframe::group_agg(
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&sk}),
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&sv}),
        specs, dftu_utils_test::span_of<dstd::String>({"k"})));
    const Series med = r.column("median");
    REQUIRE(med.length() == 3);
    const std::int64_t g0 = row_of(r, "k", 0);
    const std::int64_t g1 = row_of(r, "k", 1);
    const std::int64_t g2 = row_of(r, "k", 2);
    CHECK(med.data<double>()[g0] == 2.5);  // ranks 1 2 3 NaN
    CHECK(med.data<double>()[g1] == 8.0);
    CHECK(med.is_null(g2));
}

// The exact quantile of every level i/100 and every interpolation must equal
// Series::quantile, which is the reference, for one group of n values.
static void check_quantile_against_series(std::int64_t n) {
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(n), 0);
    dstd::Vector<double> vals(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        vals[static_cast<std::size_t>(i)] = static_cast<double>((i * 7) % n);
    Series sk = Series::flat_i64(keys.data(), n);
    Series sv = Series::flat_f64(vals.data(), n);
    const Interpolation interps[] = {
        Interpolation::Linear, Interpolation::Nearest, Interpolation::Lower,
        Interpolation::Higher, Interpolation::Midpoint};
    for (const Interpolation interp : interps) {
        for (int i = 0; i <= 100; ++i) {
            const double q = static_cast<double>(i) / 100.0;
            dstd::Vector<AggSpec> specs{quantile_spec(0, "q", q, interp)};
            DataFrame r = dftu_utils_test::ok(dataframe::group_agg(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&sk}),
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&sv}),
                specs, dftu_utils_test::span_of<dstd::String>({"k"})));
            CAPTURE(n);
            CAPTURE(static_cast<int>(interp));
            CAPTURE(q);
            // pandas' group formula sends a half rank to the even one, where
            // the Series form rounds it up; the values are 0 .. n-1.
            if (interp == Interpolation::Nearest)
                CHECK(r.column("q").data<double>()[0] ==
                      std::nearbyint(q * static_cast<double>(n - 1)));
            else
                CHECK(r.column("q").data<double>()[0] ==
                      sv.quantile(q, interp));
        }
    }
}

TEST_CASE("Quantile equals Series::quantile at every level and interpolation") {
    check_quantile_against_series(11);
    check_quantile_against_series(100);
}

TEST_CASE("Quantile refuses a level outside [0, 1] and NaN") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    dstd::Vector<std::int64_t> k{0, 0, 0};
    dstd::Vector<double> v{1.0, 2.0, 3.0};
    Series sk = Series::flat_i64(k.data(), 3);
    Series sv = Series::flat_f64(v.data(), 3);
    for (const double q : {-0.1, 1.5, 2.3, nan}) {
        CAPTURE(q);
        CHECK_FALSE(
            dataframe::agg_quantile(dataframe::expr_col(0), q).has_value());
        dstd::Vector<AggSpec> specs{
            quantile_spec(0, "q", q, Interpolation::Linear)};
        CHECK_FALSE(dataframe::group_agg(
                        dftu_utils_test::span_of<
                            const dftracer::utils::dataframe::Series*>({&sk}),
                        dftu_utils_test::span_of<
                            const dftracer::utils::dataframe::Series*>({&sv}),
                        specs, dftu_utils_test::span_of<dstd::String>({"k"}))
                        .has_value());
        dftu_expr* key = dftu_expr_col(0);
        dftu_expr* value = dftu_expr_col(1);
        const dftu_agg_spec c =
            dftu_agg_quantile(value, q, DFTU_INTERP_LOWER, "q");
        CHECK(c.interp == DFTU_INTERP_LOWER);
        const dftu_series* inputs[] = {sk.handle(), sv.handle()};
        dftu_series* out_key = nullptr;
        dftu_series* out_value = nullptr;
        CHECK(dftu_dataframe_group_agg_expr(key, &c, 1, inputs, 2, &out_key,
                                            &out_value) == -1);
        dftu_expr_free(key);
        dftu_expr_free(value);
    }
    CHECK(dataframe::agg_quantile(dataframe::expr_col(0), 0.0).has_value());
    CHECK(dataframe::agg_quantile(dataframe::expr_col(0), 1.0).has_value());
    dstd::Vector<AggSpec> bad{
        quantile_spec(0, "q", 0.5, static_cast<Interpolation>(9))};
    CHECK_FALSE(
        dataframe::group_agg(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&sk}),
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&sv}),
            bad, dftu_utils_test::span_of<dstd::String>({"k"}))
            .has_value());
}

TEST_CASE("a keyless aggregate over no rows is one row") {
    dstd::Vector<std::int64_t> none;
    Series sv = Series::flat_i64(none.data(), 0);
    dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Sum, 0, "sum"}, AggSpec{AggOp::Mean, 0, "mean"},
        quantile_spec(0, "q", 0.5, Interpolation::Linear)};
    DataFrame r = dftu_utils_test::ok(dataframe::group_agg(
        {},
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&sv}),
        specs, dstd::Vector<dstd::String>{}));
    REQUIRE(r.num_rows() == 1);
    CHECK(r.column("sum").data<std::int64_t>()[0] == 0);
    CHECK(r.column("mean").is_null(0));
    CHECK(r.column("q").is_null(0));
}

TEST_CASE("extended aggregate ops round-trip through serialize/deserialize") {
    Sample s;
    auto st = folded(all_specs(), s.keys, s.values);
    const DataFrame direct = dataframe::agg_finalize(*st, "k");
    check_round_trips(*st, direct);
}

TEST_CASE(
    "extended aggregate ops merge two partials into the one-pass result") {
    Sample s;
    auto whole = folded(all_specs(), s.keys, s.values);

    auto lo = merged(all_specs(), s.keys, s.values, 4, 8, true);

    check_same(dataframe::agg_finalize(*whole, "k"),
               dataframe::agg_finalize(*lo, "k"));

    // Merging in the other order must land on the same state.
    auto hi2 = merged(all_specs(), s.keys, s.values, 4, 8, false);
    check_same(dataframe::agg_finalize(*whole, "k"),
               dataframe::agg_finalize(*hi2, "k"));
}

// Two ArgMin specs naming one `by` column share a slot, so both report the
// value at the SAME winning row: `min_alt` must be the alt of the row that won
// on `by`, not its own smallest repr. A tied `by` keeps the row seen first.
TEST_CASE("ArgMin specs sharing a by column return one whole row") {
    const ArgMinRows rows({3, 1, 2});
    const auto& keys = rows.keys;
    const auto& values = rows.values;
    const auto& specs = rows.specs;

    auto whole = folded(specs, keys, values);
    DataFrame r = dataframe::agg_finalize(*whole, "k");
    REQUIRE(r.num_rows() == 1);
    CHECK(dstd::String(r.column("min_name").string_at(0)) == "a");
    CHECK(dstd::String(r.column("min_alt").string_at(0)) == "Z");

    // The shared row survives a split accumulate + merge and a round-trip.
    auto lo = merged(specs, keys, values, 1, 3, true);
    check_same(r, dataframe::agg_finalize(*lo, "k"));
    check_round_trips(*lo, r);
}

// A tied `by` keeps the row seen first, matching the View fold the two engines
// are compared against; both specs still report that one row.
TEST_CASE("ArgMin breaks a by tie on the first row seen") {
    const ArgMinRows rows({1, 1, 1});
    const auto& keys = rows.keys;
    const auto& values = rows.values;
    const auto& specs = rows.specs;

    auto st = folded(specs, keys, values);
    DataFrame r = dataframe::agg_finalize(*st, "k");
    REQUIRE(r.num_rows() == 1);
    CHECK(dstd::String(r.column("min_name").string_at(0)) == "b");
    CHECK(dstd::String(r.column("min_alt").string_at(0)) == "B");
}

// ArgMin and ArgMax on one `by` column are separate slots (different
// directions) and must not collide.
TEST_CASE("ArgMin and ArgMax on one by column keep separate extremes") {
    Sample s;
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::ArgMin, VC_NAME, "lo", 0.0, VC_BY},
        AggSpec{AggOp::ArgMax, VC_NAME, "hi", 0.0, VC_BY},
    };
    DataFrame r = dftu_utils_test::ok(dataframe::group_agg(
        s.keys, s.values, specs, dstd::Vector<dstd::String>{"k"}));
    const std::int64_t g0 = row_of(r, "k", 0);
    const std::int64_t g1 = row_of(r, "k", 1);
    CHECK(dstd::String(r.column("lo").string_at(g0)) == "c");
    CHECK(dstd::String(r.column("hi").string_at(g0)) == "e");
    CHECK(dstd::String(r.column("lo").string_at(g1)) == "b");
    CHECK(dstd::String(r.column("hi").string_at(g1)) == "d");
}

// Past k distinct values Distinct is the KMV estimate, not a count: it must
// stay in the right ballpark and Sample must keep exactly k values.
TEST_CASE("Distinct estimates and Sample bounds beyond k") {
    const std::int64_t n = 2000;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(n), 0);
    dstd::Vector<dstd::String> v;
    v.reserve(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i) v.push_back(dstd::fmt<"v{}">(i));
    Series sk = Series::flat_i64(k.data(), n);
    Series sv = Series::strings(v);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sv};
    DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values,
                             {AggSpec{AggOp::Distinct, 0, "d", 256.0},
                              AggSpec{AggOp::Sample, 0, "s", 16.0}},
                             dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.num_rows() == 1);
    const std::int64_t est = r.column("d").data<std::int64_t>()[0];
    CHECK(est > n / 2);
    CHECK(est < n * 2);
    const Series sample = r.column("s");
    CHECK(sample.offsets()[1] - sample.offsets()[0] == 16);
}

TEST_CASE("a null key is its own group and stays null in the result") {
    // k = [1, null, 1, 0]: the null key must not fold into the 0 group.
    const std::int64_t kv[4] = {1, 0, 1, 0};
    const std::uint8_t kvalid[1] = {0x0d};
    const double yv[4] = {1.0, 3.0, 5.0, 7.0};
    Series k = Series::flat_i64(kv, 4, kvalid);
    Series y = Series::flat_f64(yv, 4);
    dstd::Vector<const Series*> keys{&k};
    dstd::Vector<const Series*> values{&y};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "sum"}};

    auto st = folded(specs, keys, values);
    DataFrame r = dataframe::agg_finalize(*st, "k");
    REQUIRE(r.num_rows() == 3);
    const Series rk = r.column("k");
    const Series rs = r.column("sum");
    std::int64_t null_row = -1;
    for (std::int64_t i = 0; i < 3; ++i)
        if (rk.is_null(i)) null_row = i;
    REQUIRE(null_row >= 0);
    CHECK(rs.data<double>()[null_row] == doctest::Approx(3.0));
    auto present_row = [&](std::int64_t key) {
        for (std::int64_t i = 0; i < 3; ++i)
            if (!rk.is_null(i) && rk.data<std::int64_t>()[i] == key) return i;
        return std::int64_t{-1};
    };
    CHECK(rs.data<double>()[present_row(1)] == doctest::Approx(6.0));
    CHECK(rs.data<double>()[present_row(0)] == doctest::Approx(7.0));

    // The null flag survives serialize, merge and the seed-side split.
    check_round_trips(*st, r);
    auto lo = merged(specs, keys, values, 2, 4, true);
    check_same(r, dataframe::agg_finalize(*lo, "k"));
}

TEST_CASE("group_agg_expr reads a value column in a view encoding") {
    // A filter's result is a gather view (Dictionary encoding); the
    // accumulator reads flat columns, so the value must be materialized.
    const double xv[4] = {1.0, 0.0, 3.0, 0.0};
    const std::uint8_t xvalid[1] = {0x05};
    Series x = Series::flat_f64(xv, 4, xvalid);
    const std::uint8_t mask_bits[1] = {0x03};
    Series mask = Series::flat(TypeId::Bool, mask_bits, 4);
    Series xs = x.filter(mask);
    REQUIRE(xs.valid());
    REQUIRE(xs.length() == 2);
    const double yv[2] = {1.0, 3.0};
    Series y = Series::flat_f64(yv, 2);
    const std::int64_t kv[2] = {7, 7};
    Series k = Series::flat_i64(kv, 2);
    dstd::Vector<const Series*> inputs{&k, &xs, &y};
    DataFrame r = dftu_utils_test::ok(dataframe::group_agg_expr(
        dataframe::col(0),
        dftu_utils_test::span_of<dftracer::utils::dataframe::AggExprSpec>(
            {dataframe::agg_sum(dataframe::col(1), "sx"),
             dataframe::agg_sum(dataframe::col(2), "sy")}),
        inputs, "k"));
    REQUIRE(r.num_rows() == 1);
    CHECK(r.column("sx").data<double>()[0] == doctest::Approx(1.0));
    CHECK(r.column("sy").data<double>()[0] == doctest::Approx(4.0));
}

TEST_CASE("agg_deserialize survives mutated and truncated blobs") {
    // A deterministic mutation pass over a real state's bytes: every
    // mutation is either decoded or refused with an error, never read
    // past the blob or crashed on.
    Sample s;
    auto st = folded(all_specs(), s.keys, s.values);
    const dstd::String blob = dataframe::agg_serialize(*st);
    REQUIRE(blob.size() > 64);
    std::uint64_t x = dstd::hash::GOLDEN_RATIO;
    auto next = [&]() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        return x;
    };
    std::int64_t decoded = 0, refused = 0;
    for (int round = 0; round < 2000; ++round) {
        dstd::String m = blob;
        const int edits = 1 + static_cast<int>(next() % 8);
        for (int e = 0; e < edits; ++e)
            m[next() % m.size()] = static_cast<char>(next() & 0xff);
        if (round % 5 == 0) m.resize(next() % m.size());
        auto back = dataframe::agg_deserialize(m);
        if (back.has_value()) {
            dataframe::agg_finalize(**back, "k");
            ++decoded;
        } else {
            ++refused;
        }
    }
    CHECK(decoded + refused == 2000);
    CHECK(refused > 0);
}

namespace {

// Finalize the ArgMaxPos and ArgMinPos of one value column over the keys
// `k`, as the Int64 columns and their validity (-1 for a null).
struct PosResult {
    dstd::Vector<std::int64_t> max_pos, min_pos;
};

PosResult positions(const Series& k, const Series& v, std::int64_t groups) {
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMaxPos, 0, "mx"},
                                AggSpec{AggOp::ArgMinPos, 0, "mn"}};
    auto st = dataframe::agg_new(specs);
    dstd::Vector<const Series*> keys{&k};
    dstd::Vector<const Series*> values{&v};
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, values));
    dftu_utils_test::ok(dataframe::agg_check(*st));
    const DataFrame out = dataframe::agg_finalize(*st, "k");
    REQUIRE(out.num_rows() == groups);
    PosResult r;
    const Series mx = out.column("mx");
    const Series mn = out.column("mn");
    CHECK(mx.type() == TypeId::Int64);
    for (std::int64_t g = 0; g < groups; ++g) {
        const std::int64_t at = row_of(out, "k", g);
        REQUIRE(at >= 0);
        r.max_pos.push_back(mx.is_null(at) ? -1 : mx.data<std::int64_t>()[at]);
        r.min_pos.push_back(mn.is_null(at) ? -1 : mn.data<std::int64_t>()[at]);
    }
    return r;
}

}  // namespace

TEST_CASE(
    "ArgMaxPos and ArgMinPos give the first extreme's position in its group") {
    // Group 0: 3 9 9 (the tie keeps the first 9); group 1: 5 5; group 2 holds
    // only nulls; group 3 interleaves with the others, so its positions count
    // its own rows.
    const std::int64_t k[10] = {0, 3, 0, 0, 1, 3, 1, 2, 2, 3};
    const std::int64_t v[10] = {3, -2, 9, 9, 5, -7, 5, 0, 0, -7};
    // Rows 7 and 8 (group 2) are null.
    const std::uint8_t bits[2] = {0x7F, 0xFE};
    const Series sk = Series::flat_i64(k, 10);
    const Series sv = Series::flat_i64(v, 10, bits);
    const PosResult r = positions(sk, sv, 4);
    CHECK(r.max_pos[0] == 1);
    CHECK(r.min_pos[0] == 0);
    CHECK(r.max_pos[1] == 0);
    CHECK(r.min_pos[1] == 0);
    CHECK(r.max_pos[2] == -1);
    CHECK(r.min_pos[2] == -1);
    CHECK(r.max_pos[3] == 0);  // -2, -7, -7: the max is the first row
    CHECK(r.min_pos[3] == 1);  // the first -7 (its own second row)
}

TEST_CASE(
    "ArgMaxPos and ArgMinPos rank a NaN last and compare big integers "
    "exactly") {
    const std::int64_t k[8] = {0, 0, 0, 0, 1, 2, 2, 2};
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double f[8] = {nan, 2.0, nan, 1.0, nan, 4.0, 4.0, -1.0};
    const PosResult r =
        positions(Series::flat_i64(k, 8), Series::flat_f64(f, 8), 3);
    CHECK(r.max_pos[0] == 1);
    CHECK(r.min_pos[0] == 3);
    CHECK(r.max_pos[1] == 0);  // only a NaN: it wins
    CHECK(r.min_pos[1] == 0);
    CHECK(r.max_pos[2] == 0);
    CHECK(r.min_pos[2] == 2);

    // 2^62 and 2^62 + 1 are equal as doubles.
    const std::int64_t big_k[4] = {0, 0, 1, 1};
    const std::int64_t big[4] = {4611686018427387904, 4611686018427387905,
                                 4611686018427387905, 4611686018427387904};
    const PosResult b =
        positions(Series::flat_i64(big_k, 4), Series::flat_i64(big, 4), 2);
    CHECK(b.max_pos[0] == 1);
    CHECK(b.min_pos[0] == 0);
    CHECK(b.max_pos[1] == 0);
    CHECK(b.min_pos[1] == 1);

    // Unsigned values above the signed range order as unsigned.
    const std::uint64_t u[3] = {1, 9223372036854775809ULL,
                                9223372036854775808ULL};
    const std::int64_t uk[3] = {0, 0, 0};
    const PosResult ur = positions(Series::flat_i64(uk, 3),
                                   Series::flat(TypeId::Uint64, u, 3), 1);
    CHECK(ur.max_pos[0] == 1);
    CHECK(ur.min_pos[0] == 0);
}

TEST_CASE("ArgMaxPos and ArgMinPos round-trip and merge in row order") {
    const TwoColumnRows rows(
        dstd::Vector<std::int64_t>{1, 4, 7, 4, 7, 9, 2, 0});
    const auto specs = [] {
        return dstd::Vector<AggSpec>{AggSpec{AggOp::ArgMaxPos, 0, "mx"},
                                     AggSpec{AggOp::ArgMinPos, 0, "mn"}};
    };
    const TwoColumnRows::Whole whole = rows.whole(specs());

    auto lo = rows.halves(specs(), 5, true);
    dftu_utils_test::ok(dataframe::agg_check(*lo));
    check_same(whole.want, dataframe::agg_finalize(*lo, "k"));

    // A partial that starts before the one it joins cannot be shifted.
    auto hi2 = rows.halves(specs(), 5, false);
    CHECK_FALSE(dataframe::agg_check(*hi2).has_value());
}

TEST_CASE("ArgMaxPos refuses a text column") {
    const std::int64_t k[2] = {0, 0};
    dstd::Vector<dstd::String> s{"a", "b"};
    const Series sk = Series::flat_i64(k, 2);
    const Series sv = Series::strings(s);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    auto st = folded({AggSpec{AggOp::ArgMaxPos, 0, "mx"}}, keys, values);
    CHECK_FALSE(dataframe::agg_check(*st).has_value());
}

namespace {

// The three bitwise reductions of one value column over the keys `k`.
DataFrame bitwise_frame(const Series& k, const Series& v) {
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::BitwiseAnd, 0, "a"},
                                AggSpec{AggOp::BitwiseOr, 0, "o"},
                                AggSpec{AggOp::BitwiseXor, 0, "x"}};
    auto st = dataframe::agg_new(specs);
    dstd::Vector<const Series*> keys{&k};
    dstd::Vector<const Series*> values{&v};
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, values));
    dftu_utils_test::ok(dataframe::agg_check(*st));
    return dataframe::agg_finalize(*st, "k");
}

}  // namespace

TEST_CASE("bitwise aggregates keep the column type and null an empty group") {
    // Group 0: 6, 3, -5 (as int8); group 1: 5 and a null; group 2: only nulls.
    const std::int64_t k[6] = {0, 0, 1, 1, 2, 0};
    const std::int8_t v[6] = {6, 3, 5, 0, 0, -5};
    const std::uint8_t valid[1] = {0b0010'0111};
    const DataFrame r = bitwise_frame(Series::flat_i64(k, 6),
                                      Series::flat(TypeId::Int8, v, 6, valid));
    REQUIRE(r.num_rows() == 3);
    for (const char* name : {"a", "o", "x"})
        CHECK(r.column(name).type() == TypeId::Int8);
    const std::int64_t g0 = row_of(r, "k", 0);
    const std::int64_t g1 = row_of(r, "k", 1);
    const std::int64_t g2 = row_of(r, "k", 2);
    CHECK(r.column("a").data<std::int8_t>()[g0] == (6 & 3 & -5));
    CHECK(r.column("o").data<std::int8_t>()[g0] == (6 | 3 | -5));
    CHECK(r.column("x").data<std::int8_t>()[g0] == (6 ^ 3 ^ -5));
    CHECK(r.column("a").data<std::int8_t>()[g1] == 5);
    CHECK(r.column("x").data<std::int8_t>()[g1] == 5);
    for (const char* name : {"a", "o", "x"}) {
        CHECK_FALSE(r.column(name).is_null(g0));
        CHECK_FALSE(r.column(name).is_null(g1));
        CHECK(r.column(name).is_null(g2));
    }
}

TEST_CASE("bitwise aggregates read every width and a Bool as the column does") {
    const std::int64_t k[3] = {0, 0, 0};
    const std::uint64_t u64[3] = {0xF0F0F0F0F0F0F0F0ULL, 0xFF00FF00FF00FF00ULL,
                                  0x8000000000000001ULL};
    DataFrame r = bitwise_frame(Series::flat_i64(k, 3),
                                Series::flat(TypeId::Uint64, u64, 3));
    CHECK(r.column("a").type() == TypeId::Uint64);
    CHECK(r.column("a").data<std::uint64_t>()[0] == (u64[0] & u64[1] & u64[2]));
    CHECK(r.column("o").data<std::uint64_t>()[0] == (u64[0] | u64[1] | u64[2]));
    CHECK(r.column("x").data<std::uint64_t>()[0] == (u64[0] ^ u64[1] ^ u64[2]));

    const std::uint16_t u16[3] = {0xFFFF, 0x8001, 0x00FF};
    r = bitwise_frame(Series::flat_i64(k, 3),
                      Series::flat(TypeId::Uint16, u16, 3));
    CHECK(r.column("a").type() == TypeId::Uint16);
    CHECK(r.column("a").data<std::uint16_t>()[0] == 0x0001);
    CHECK(r.column("o").data<std::uint16_t>()[0] == 0xFFFF);
    CHECK(r.column("x").data<std::uint16_t>()[0] == (0xFFFF ^ 0x8001 ^ 0x00FF));

    const std::int32_t i32[2] = {-1, std::numeric_limits<std::int32_t>::min()};
    const std::int64_t k2[2] = {0, 0};
    r = bitwise_frame(Series::flat_i64(k2, 2),
                      Series::flat(TypeId::Int32, i32, 2));
    CHECK(r.column("a").data<std::int32_t>()[0] ==
          std::numeric_limits<std::int32_t>::min());

    // Bool: rows 1, 0, 1 in group 0 and a lone 1 in group 1.
    const std::int64_t kb[4] = {0, 0, 0, 1};
    const std::uint8_t bits[1] = {0b0000'1101};
    r = bitwise_frame(Series::flat_i64(kb, 4),
                      Series::flat(TypeId::Bool, bits, 4));
    CHECK(r.column("a").type() == TypeId::Bool);
    const std::int64_t b0 = row_of(r, "k", 0);
    const std::int64_t b1 = row_of(r, "k", 1);
    auto bit = [&](dstd::StringView name, std::int64_t at) {
        return ((r.column(name).data<std::uint8_t>()[at >> 3] >> (at & 7)) &
                1) != 0;
    };
    CHECK_FALSE(bit("a", b0));
    CHECK(bit("o", b0));
    CHECK_FALSE(bit("x", b0));
    CHECK(bit("a", b1));
    CHECK(bit("x", b1));
}

TEST_CASE("bitwise aggregates merge in any order and round-trip") {
    const TwoColumnRows rows(
        dstd::Vector<std::int64_t>{12, -4, 10, 7, 9, 5, 3, -1});
    const auto specs = [] {
        return dstd::Vector<AggSpec>{AggSpec{AggOp::BitwiseAnd, 0, "a"},
                                     AggSpec{AggOp::BitwiseOr, 0, "o"},
                                     AggSpec{AggOp::BitwiseXor, 0, "x"}};
    };
    const TwoColumnRows::Whole whole = rows.whole(specs());

    auto hi = rows.halves(specs(), 4, false);
    check_same(whole.want, dataframe::agg_finalize(*hi, "k"));

    auto lo2 = rows.halves(specs(), 4, true);
    check_same(whole.want, dataframe::agg_finalize(*lo2, "k"));
}

TEST_CASE("bitwise aggregates refuse a float and a text column") {
    const std::int64_t k[2] = {0, 0};
    const double f[2] = {1.0, 2.0};
    const Series sk = Series::flat_i64(k, 2);
    const Series sv = Series::flat_f64(f, 2);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    auto st = folded({AggSpec{AggOp::BitwiseAnd, 0, "a"}}, keys, values);
    CHECK_FALSE(dataframe::agg_check(*st).has_value());
}

TEST_CASE("bitwise aggregates take a typed part of nulls as no value") {
    const std::int64_t k[3] = {0, 0, 1};
    const std::uint8_t none[1] = {0};
    const double f[3] = {1.0, 2.0, 3.0};
    const std::int64_t v[3] = {1, 2, 4};
    const Series sk = Series::flat_i64(k, 3);
    const Series sf = Series::flat(TypeId::Float64, f, 3, none);
    const Series sv = Series::flat_i64(v, 3);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> nulls{&sf};
    dstd::Vector<const Series*> ints{&sv};
    for (const AggOp op :
         {AggOp::BitwiseAnd, AggOp::BitwiseOr, AggOp::BitwiseXor}) {
        auto st = folded({AggSpec{op, 0, "a"}}, keys, nulls);
        dftu_utils_test::ok(dataframe::agg_check(*st));
        DataFrame r = dataframe::agg_finalize(*st, "k");
        CHECK(r.column("a").null_count() == 2);
        auto other = folded({AggSpec{op, 0, "a"}}, keys, ints);
        dataframe::agg_merge(*st, *other);
        dftu_utils_test::ok(dataframe::agg_check(*st));
        r = dataframe::agg_finalize(*st, "k");
        CHECK(r.column("a").type() == TypeId::Int64);
        CHECK(r.column("a").null_count() == 0);
    }
}

TEST_CASE("bitwise aggregates type signed and unsigned parts as one column") {
    const std::int64_t k[2] = {0, 0};
    const std::int64_t small[2] = {1, 2};
    const std::int64_t neg[2] = {-1, -1};
    const std::uint64_t big[2] = {(1ULL << 63) + 5, (1ULL << 63) + 5};
    const Series sk = Series::flat_i64(k, 2);
    const Series ss = Series::flat_i64(small, 2);
    const Series sn = Series::flat_i64(neg, 2);
    const Series sb = Series::flat(TypeId::Uint64, big, 2);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::BitwiseOr, 0, "o"}};
    const auto state = [&](const Series& v) {
        dstd::Vector<const Series*> values{&v};
        return folded(specs, keys, values);
    };
    // Each order, through a blob, the parts meet as UInt64.
    for (const bool small_first : {true, false}) {
        auto a = state(small_first ? ss : sb);
        auto b = dataframe::agg_deserialize(
            dataframe::agg_serialize(*state(small_first ? sb : ss)));
        REQUIRE(b.has_value());
        dataframe::agg_merge(*a, **b);
        dftu_utils_test::ok(dataframe::agg_check(*a));
        auto back = dataframe::agg_deserialize(dataframe::agg_serialize(*a));
        REQUIRE(back.has_value());
        const DataFrame r = dataframe::agg_finalize(**back, "k");
        REQUIRE(r.column("o").type() == TypeId::Uint64);
        CHECK(r.column("o").data<std::uint64_t>()[0] == (1ULL << 63) + 7);
    }
    // A negative part and one past INT64_MAX meet as floats, which no
    // bitwise op takes, in each order and in a merge of many.
    for (const bool neg_first : {true, false}) {
        auto a = state(neg_first ? sn : sb);
        auto b = state(neg_first ? sb : sn);
        dataframe::agg_merge(*a, *b);
        CHECK_FALSE(dataframe::agg_check(*a).has_value());
        dstd::Vector<dataframe::AggStatePtr> parts;
        parts.push_back(state(neg_first ? sn : sb));
        parts.push_back(state(ss));
        parts.push_back(state(neg_first ? sb : sn));
        auto all = dataframe::agg_merge_many(parts);
        REQUIRE(all != nullptr);
        CHECK_FALSE(dataframe::agg_check(*all).has_value());
    }
}
