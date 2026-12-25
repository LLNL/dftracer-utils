// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/columns_match.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

// Two-key sample: k1 in {0,1}, k2 in {0,1,2}, plus a numeric value, a tag
// string (SetUnion), a name string + a numeric by-column (ArgMax).
struct Sample {
    dstd::Vector<std::int64_t> k1, k2, v, by;
    dstd::Vector<dstd::String> tag, name;
    Series sk1, sk2, sv, sby, stag, sname;
    dstd::Vector<const Series*> keys2, keys1, values;

    explicit Sample(std::int64_t n) {
        for (std::int64_t i = 0; i < n; ++i) {
            k1.push_back(i % 2);
            k2.push_back(i % 3);
            v.push_back(i);
            by.push_back(i);  // unique so ArgMax has no tie ambiguity
            tag.push_back(dstd::fmt<"t{}">(i % 5));
            name.push_back(dstd::fmt<"n{}">(i));
        }
        sk1 = Series::flat_i64(k1.data(), n);
        sk2 = Series::flat_i64(k2.data(), n);
        sv = Series::flat_i64(v.data(), n);
        sby = Series::flat_i64(by.data(), n);
        stag = Series::strings(tag);
        sname = Series::strings(name);
        keys2 = {&sk1, &sk2};
        keys1 = {&sk1};
        values = {&sv, &stag, &sname, &sby};
    }
};

dstd::Vector<AggSpec> mixed_specs() {
    return {
        AggSpec{AggOp::Sum, 0, "sum"},
        AggSpec{AggOp::Count, -1, "cnt"},
        AggSpec{AggOp::Mean, 0, "mean"},
        AggSpec{AggOp::Pct, 0, "p50", 0.5},
        AggSpec{AggOp::Hist, 0, "hist"},
        AggSpec{AggOp::SetUnion, 1, "tags"},
        AggSpec{AggOp::ArgMax, 2, "argmax", 0.0, 3},
    };
}

DataFrame sorted_frame(dataframe::AggState& state, dstd::StringView key) {
    dataframe::agg_sort_groups(state);
    return dataframe::agg_finalize(state, key);
}

DataFrame coarsened_to_k1(const dataframe::AggState& fine) {
    auto coarse = dataframe::agg_regroup(
        fine, dftu_utils_test::span_of<std::int32_t>({0}));
    return sorted_frame(*coarse, "k1");
}

DataFrame direct_by_k1(const Sample& s) {
    auto direct = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    return sorted_frame(*direct, "k1");
}

void check_mixed_match(const DataFrame& got, const DataFrame& want,
                       Cmp real = Cmp::Near) {
    check_columns_match(got, want,
                        {{"sum", Cmp::Int},
                         {"cnt", Cmp::Int},
                         {"mean", real},
                         {"p50", real},
                         {"tags", Cmp::Text},
                         {"argmax", Cmp::Text}});
}

}  // namespace

TEST_CASE("group_agg_state + agg_finalize matches group_agg") {
    Sample s(4096);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    DataFrame a = dataframe::agg_finalize(*st, "k1");
    DataFrame b = dftu_utils_test::ok(dataframe::group_agg(
        s.keys1, s.values, mixed_specs(), dstd::Vector<dstd::String>{"k1"}));
    REQUIRE(a.num_rows() == b.num_rows());
    REQUIRE(a.names == b.names);
    check_mixed_match(a, b);
    CHECK(a.column("hist").length() == b.column("hist").length());
}

TEST_CASE("group_agg keeps a Uint64 key's type and its > 2^63 value") {
    const std::uint64_t big = (std::uint64_t{1} << 63) + 7;  // negative as i64
    dstd::Vector<std::uint64_t> k{big, big, 3, 3};
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series sk = Series::flat(TypeId::Uint64, k.data(), 4);
    Series sv = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values, {AggSpec{AggOp::Sum, 0, "sum"}},
                             dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.column("k").type() == TypeId::Uint64);
    REQUIRE(r.num_rows() == 2);
    const std::uint64_t* kc = r.column("k").data<std::uint64_t>();
    bool saw_big = false, saw_small = false;
    for (std::int64_t i = 0; i < r.num_rows(); ++i) {
        if (kc[i] == big) saw_big = true;
        if (kc[i] == 3) saw_small = true;
    }
    CHECK(saw_big);
    CHECK(saw_small);
}

TEST_CASE("group_agg keeps a Float64 key's type and value") {
    dstd::Vector<double> k{1.5, 1.5, 2.5, 2.5};
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series sk = Series::flat_f64(k.data(), 4);
    Series sv = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values, {AggSpec{AggOp::Count, -1, "cnt"}},
                             dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.column("k").type() == TypeId::Float64);
    REQUIRE(r.num_rows() == 2);
    const double* kc = r.column("k").data<double>();
    bool saw15 = false, saw25 = false;
    for (std::int64_t i = 0; i < r.num_rows(); ++i) {
        if (kc[i] == 1.5) saw15 = true;
        if (kc[i] == 2.5) saw25 = true;
    }
    CHECK(saw15);
    CHECK(saw25);
}

TEST_CASE("agg_regroup coarsens (k1,k2)->k1 matching a direct k1 group_agg") {
    Sample s(6000);
    auto fine = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys2, s.values, mixed_specs()));

    DataFrame got = coarsened_to_k1(*fine);
    DataFrame want = direct_by_k1(s);

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want, {{"k1", Cmp::Int}});
    check_mixed_match(got, want);
    // Hist survives regroup as a list column with a row per group.
    CHECK(got.column("hist").length() == want.column("hist").length());
}

TEST_CASE("agg_regroup preserves occupancy busy/active exactly") {
    // ts/dur events across two keys; coarsen to one key and compare busy/active
    // against a direct single-key occupancy aggregation.
    const std::int64_t n = 2000;
    dstd::Vector<std::int64_t> k1(n), k2(n), ts(n), dur(n);
    for (std::int64_t i = 0; i < n; ++i) {
        k1[static_cast<std::size_t>(i)] = i % 2;
        k2[static_cast<std::size_t>(i)] = i % 4;
        ts[static_cast<std::size_t>(i)] = i * 3;
        dur[static_cast<std::size_t>(i)] = 5;
    }
    Series sk1 = Series::flat_i64(k1.data(), n);
    Series sk2 = Series::flat_i64(k2.data(), n);
    Series sts = Series::flat_i64(ts.data(), n);
    Series sdur = Series::flat_i64(dur.data(), n);
    dstd::Vector<const Series*> keys2{&sk1, &sk2};
    dstd::Vector<const Series*> keys1{&sk1};
    dstd::Vector<const Series*> values{&sts, &sdur};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Busy, 0, "busy", 0.0, 1},
                                AggSpec{AggOp::Active, 0, "active", 0.0, 1}};

    auto fine =
        dftu_utils_test::ok(dataframe::group_agg_state(keys2, values, specs));
    DataFrame got = coarsened_to_k1(*fine);

    auto direct =
        dftu_utils_test::ok(dataframe::group_agg_state(keys1, values, specs));
    DataFrame want = sorted_frame(*direct, "k1");

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want,
                        {{"busy", Cmp::Near}, {"active", Cmp::Near}});
}

TEST_CASE("agg_regroup with bucket_recut coarsens the time grain") {
    // key 0 is a time bucket at grain 10; key 1 is a group. Recut to grain 20.
    const std::int64_t n = 4000;
    dstd::Vector<std::int64_t> bucket(n), grp(n), v(n);
    for (std::int64_t i = 0; i < n; ++i) {
        bucket[static_cast<std::size_t>(i)] = (i % 8) * 10;  // 0,10,...,70
        grp[static_cast<std::size_t>(i)] = i % 2;
        v[static_cast<std::size_t>(i)] = i;
    }
    Series sb = Series::flat_i64(bucket.data(), n);
    Series sg = Series::flat_i64(grp.data(), n);
    Series sv = Series::flat_i64(v.data(), n);
    dstd::Vector<const Series*> keys{&sb, &sg};
    dstd::Vector<const Series*> values{&sv};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "sum"},
                                AggSpec{AggOp::Count, -1, "cnt"}};

    auto fine =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    auto coarse = dataframe::agg_regroup(
        *fine, dftu_utils_test::span_of<std::int32_t>({0, 1}),
        /*bucket_recut=*/20);
    dataframe::agg_sort_groups(*coarse);
    DataFrame got = dataframe::agg_finalize(
        *coarse, dstd::Vector<dstd::String>{"bucket", "grp"});

    // Direct: floor each bucket to grain 20 up front, then group.
    dstd::Vector<std::int64_t> cb(n);
    for (std::int64_t i = 0; i < n; ++i)
        cb[static_cast<std::size_t>(i)] =
            (bucket[static_cast<std::size_t>(i)] / 20) * 20;
    Series scb = Series::flat_i64(cb.data(), n);
    dstd::Vector<const Series*> ckeys{&scb, &sg};
    auto direct =
        dftu_utils_test::ok(dataframe::group_agg_state(ckeys, values, specs));
    dataframe::agg_sort_groups(*direct);
    DataFrame want = dataframe::agg_finalize(
        *direct, dstd::Vector<dstd::String>{"bucket", "grp"});

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want,
                        {{"bucket", Cmp::Int},
                         {"grp", Cmp::Int},
                         {"sum", Cmp::Int},
                         {"cnt", Cmp::Int}});
}

namespace {

// Two dyn reductions (sum, mean) plus a present-count over each discovered arg.
dstd::Vector<AggDynSpec> dyn_specs() {
    return {{AggOp::Sum, 0.0, "sum_"},
            {AggOp::Mean, 0.0, "mean_"},
            {AggOp::Count, 0.0, "count_"}};
}

// One key column {0,0,1,1} plus two Float64 dyn args over rows [0,4).
struct DynSample {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<double> x{1, 2, 3, 4};
    dstd::Vector<double> y{10, 20, 30, 40};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sx = Series::flat_f64(x.data(), 4);
    Series sy = Series::flat_f64(y.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
};

}  // namespace

TEST_CASE("AggState dyn: per-batch name discovery unions into each group") {
    DynSample s;
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    // Two batches over the same groups discover disjoint arg names (x then y);
    // each group's dyn set is the union, and the finalized columns are sorted.
    dftu_utils_test::ok(agg_accumulate(
        *st, s.keys, {}, dstd::Vector<AggDynInput>{{"x", &s.sx}}));
    dftu_utils_test::ok(agg_accumulate(
        *st, s.keys, {}, dstd::Vector<AggDynInput>{{"y", &s.sy}}));
    DataFrame r = sorted_frame(*st, "k");

    REQUIRE(r.num_rows() == 2);
    const dstd::Vector<dstd::String> expect{
        "k", "n", "sum_x", "mean_x", "count_x", "sum_y", "mean_y", "count_y"};
    REQUIRE(dstd::to_strings(r.names) == expect);
    // Sum/Mean over a Float64 arg stay Float64; the present-count is Int64.
    CHECK(r.column("sum_x").type() == TypeId::Float64);
    CHECK(r.column("count_x").type() == TypeId::Int64);

    // group k=0 has x={1,2}, y={10,20}; k=1 has x={3,4}, y={30,40}.
    CHECK(r.column("sum_x").data<double>()[0] == doctest::Approx(3.0));
    CHECK(r.column("mean_x").data<double>()[0] == doctest::Approx(1.5));
    CHECK(r.column("count_x").data<std::int64_t>()[0] == 2);
    CHECK(r.column("sum_y").data<double>()[1] == doctest::Approx(70.0));
    CHECK(r.column("count_y").data<std::int64_t>()[1] == 2);
}

TEST_CASE("AggState dyn: an Int64 arg keeps a stable exact Int64 sum column") {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> z{5, 7, 11, 13};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sz = Series::flat_i64(z.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}},
                                 {{AggOp::Sum, 0.0, "sum_"}});
    dftu_utils_test::ok(
        agg_accumulate(*st, keys, {}, dstd::Vector<AggDynInput>{{"z", &sz}}));
    DataFrame r = sorted_frame(*st, "k");
    CHECK(r.column("sum_z").type() == TypeId::Int64);
    CHECK(r.column("sum_z").data<std::int64_t>()[0] == 12);
    CHECK(r.column("sum_z").data<std::int64_t>()[1] == 24);
}

TEST_CASE(
    "AggState dyn: an arg beside a Float64 arg that overflows keeps its sum") {
    // The two parts of a wide fold split only the Float64 arg; the Float32 and
    // Int64 args beside it are in both parts as they are, and keep their own
    // sum.
    constexpr std::int64_t n = 100;
    dstd::Vector<std::int64_t> k(n, 0);
    dstd::Vector<double> a(n, 0.0);
    a[0] = 1e308;
    a[1] = 1e308;
    a[2] = -1e308;
    a[3] = -1e308;
    a[4] = 1.0;
    dstd::Vector<float> b(n, 1.0f);
    dstd::Vector<std::int64_t> c(n, 3);
    Series sk = Series::flat_i64(k.data(), n);
    Series sa = Series::flat_f64(a.data(), n);
    Series sb = Series::flat(TypeId::Float32, b.data(), n);
    Series sc = Series::flat_i64(c.data(), n);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate_exact(
        *st, keys, {},
        dstd::Vector<AggDynInput>{{"a", &sa}, {"b", &sb}, {"c", &sc}}, n));
    DataFrame r = sorted_frame(*st, "k");
    REQUIRE(r.num_rows() == 1);
    CHECK(std::fabs(r.column("sum_a").data<double>()[0] - 1.0) <= 1e296);
    CHECK(r.column("sum_b").data<double>()[0] == 100.0);
    CHECK(r.column("mean_b").data<double>()[0] == 1.0);
    CHECK(r.column("sum_c").data<std::int64_t>()[0] == 300);
    CHECK(r.column("mean_c").data<double>()[0] == 3.0);
}

TEST_CASE("AggState dyn: merge unions disjoint and overlapping names") {
    DynSample s;
    // State A sees x and y; state B sees y and w, in the same groups.
    dstd::Vector<double> w{100, 200, 300, 400};
    Series sw = Series::flat_f64(w.data(), 4);
    auto a = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate(
        *a, s.keys, {}, dstd::Vector<AggDynInput>{{"x", &s.sx}, {"y", &s.sy}}));
    auto b = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate(
        *b, s.keys, {}, dstd::Vector<AggDynInput>{{"y", &s.sy}, {"w", &sw}}));
    dataframe::agg_merge(*a, *b);
    DataFrame r = sorted_frame(*a, "k");

    // Union of names: w, x, y (sorted). y was seen in both, so its count is the
    // sum of both contributions.
    CHECK(r.column_index("sum_w") >= 0);
    CHECK(r.column_index("sum_x") >= 0);
    CHECK(r.column("count_y").data<std::int64_t>()[0] == 4);  // 2 from each
    CHECK(r.column("sum_y").data<double>()[0] ==
          doctest::Approx(60.0));                             // 30+30
    // x only in A, so its group-0 count is the single contribution.
    CHECK(r.column("count_x").data<std::int64_t>()[0] == 2);
    // w only in B.
    CHECK(r.column("sum_w").data<double>()[0] == doctest::Approx(300.0));
}

TEST_CASE("AggState dyn: serialize/deserialize round-trips the side-table") {
    DynSample s;
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(
        agg_accumulate(*st, s.keys, {},
                       dstd::Vector<AggDynInput>{{"x", &s.sx}, {"y", &s.sy}}));
    DataFrame want = sorted_frame(*st, "k");

    dstd::String blob = dataframe::agg_serialize(*st);
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
    DataFrame got = dataframe::agg_finalize(*back, "k");

    REQUIRE(got.names == want.names);
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::int64_t r = 0; r < got.num_rows(); ++r) {
        CHECK(got.column("sum_x").data<double>()[r] ==
              doctest::Approx(want.column("sum_x").data<double>()[r]));
        CHECK(got.column("count_y").data<std::int64_t>()[r] ==
              want.column("count_y").data<std::int64_t>()[r]);
    }
}

TEST_CASE("AggState dyn: a Pct reduction round-trips its per-name sketch") {
    dstd::Vector<std::int64_t> k(1000, 0);
    dstd::Vector<double> x(1000);
    for (std::int64_t i = 0; i < 1000; ++i)
        x[static_cast<std::size_t>(i)] = static_cast<double>(i);
    Series sk = Series::flat_i64(k.data(), 1000);
    Series sx = Series::flat_f64(x.data(), 1000);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}},
                                 {{AggOp::Pct, 0.9, "p90_"}});
    dftu_utils_test::ok(
        agg_accumulate(*st, keys, {}, dstd::Vector<AggDynInput>{{"x", &sx}}));
    DataFrame direct = dataframe::agg_finalize(*st, "k");
    const double q = direct.column("p90_x").data<double>()[0];
    CHECK(q == doctest::Approx(900.0).epsilon(0.02));

    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    DataFrame r = dataframe::agg_finalize(*back, "k");
    CHECK(r.column("p90_x").data<double>()[0] == doctest::Approx(q));
}

TEST_CASE("splitting groups into zero parts ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    (void)dataframe::agg_split_groups(*st, 0, 0);
}

TEST_CASE("splitting groups into zero parts is fatal") {
    auto result =
        fresh_process::run("splitting groups into zero parts ends the process");
    CHECK(result.aborted_with("agg_split_groups: parts must be > 0"));
}

TEST_CASE("splitting groups yields the requested part count") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    CHECK(dataframe::agg_split_groups(*st, 3, 0).size() == 3);
}

TEST_CASE("a blob read in the other format is an error, not misread bytes") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dataframe::agg_sort_groups(*st);
    auto compact_as_full =
        dataframe::agg_deserialize(dataframe::agg_serialize(*st, true), false);
    REQUIRE_FALSE(compact_as_full.has_value());
    CHECK(common::errorcode_of(compact_as_full.error()) ==
          common::ErrorCode::Parse);
    auto full_as_compact =
        dataframe::agg_deserialize(dataframe::agg_serialize(*st), true);
    REQUIRE_FALSE(full_as_compact.has_value());
    CHECK(common::errorcode_of(full_as_compact.error()) ==
          common::ErrorCode::Parse);
}

TEST_CASE("a truncated or corrupt blob is an invalid argument") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dataframe::agg_sort_groups(*st);
    for (const bool compact : {false, true}) {
        const dstd::String blob = dataframe::agg_serialize(*st, compact);
        for (const std::size_t keep : {std::size_t{4}, std::size_t{7},
                                       blob.size() / 2, blob.size() - 1}) {
            auto cut = dataframe::agg_deserialize(
                dstd::String(blob.data(), keep), compact);
            REQUIRE_FALSE(cut.has_value());
            CHECK(common::errorcode_of(cut.error()) ==
                  common::ErrorCode::InvalidArgument);
        }
        CHECK(dataframe::agg_deserialize(blob, compact).has_value());
    }
}

TEST_CASE("a blob of count and sum holds no bytes for other ops' fields") {
    Sample s(64);
    auto st = dftu_utils_test::ok(dataframe::group_agg_state(
        s.keys1, s.values,
        {AggSpec{AggOp::Sum, 0, "sum"}, AggSpec{AggOp::Count, -1, "cnt"}}));
    dataframe::agg_sort_groups(*st);
    // The raw texts, first/last, arg and bitwise parts add none of their
    // fields here; a byte any of them adds shows as a larger blob.
    CHECK(dataframe::agg_serialize(*st).size() == 365);
    CHECK(dataframe::agg_serialize(*st, true).size() == 229);
}

TEST_CASE(
    "compact serialization round-trips like the full one, in fewer bytes") {
    Sample s(4096);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dataframe::agg_sort_groups(*st);
    const dstd::String full = dataframe::agg_serialize(*st);
    const dstd::String compact = dataframe::agg_serialize(*st, true);
    CHECK(compact.size() < full.size());

    DataFrame a = dataframe::agg_finalize(
        *dftu_utils_test::ok(dataframe::agg_deserialize(full)), "k1");
    DataFrame b = dataframe::agg_finalize(
        *dftu_utils_test::ok(dataframe::agg_deserialize(compact, true)), "k1");
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    check_mixed_match(a, b, Cmp::Real);
}

TEST_CASE("agg_regroup over serialize/deserialize round-trip is exact") {
    Sample s(3000);
    auto fine = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys2, s.values, mixed_specs()));
    // Persist each group as a single-group blob, then rebuild one merged state
    // (the rollup read path), and coarsen that.
    auto rebuilt = dataframe::agg_new(mixed_specs());
    const std::int64_t ng = dataframe::agg_group_count(*fine);
    for (std::int64_t g = 0; g < ng; ++g) {
        dstd::String blob =
            dataframe::agg_serialize(*dataframe::agg_extract_group(*fine, g));
        auto one = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
        dataframe::agg_merge(*rebuilt, *one);
    }
    DataFrame got = coarsened_to_k1(*rebuilt);
    DataFrame want = direct_by_k1(s);

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(
        got, want,
        {{"sum", Cmp::Int}, {"p50", Cmp::Near}, {"tags", Cmp::Text}});
}

namespace {

// The dyn side-table has two cell layouts, the light record (taken when the
// first batch carries the dynamics) and the full FieldStat per cell (taken when
// the state holds the group already). Every reduction must answer the same from
// either.
void accumulate_dyn(dataframe::AggState& st, dstd::Vector<const Series*> keys,
                    dstd::Vector<AggDynInput> inputs) {
    dftu_utils_test::ok(agg_accumulate(st, keys, {}, inputs));
}

dataframe::AggStatePtr dyn_light_state(dstd::Vector<AggDynSpec> specs,
                                       dstd::Vector<const Series*> keys,
                                       dstd::Vector<AggDynInput> inputs) {
    auto st = dataframe::agg_new({}, specs);
    accumulate_dyn(*st, keys, inputs);
    return st;
}

dataframe::AggStatePtr dyn_full_state(dstd::Vector<AggDynSpec> specs,
                                      dstd::Vector<const Series*> keys,
                                      dstd::Vector<AggDynInput> inputs) {
    // The same batches regrouped into a fresh state, whose cells are FieldStats
    // unpacked from the light ones.
    auto st = dyn_light_state(specs, keys, inputs);
    return dataframe::agg_regroup(*st,
                                  dftu_utils_test::span_of<std::int32_t>({0}));
}

// Every column, bit for bit. The two layouts must not differ in one bit.
void check_same_columns(const DataFrame& a, const DataFrame& b) {
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    for (const dstd::SharedString& name : a.names) {
        const Series ca = a.column(name);
        const Series cb = b.column(name);
        REQUIRE(ca.type() == cb.type());
        for (std::int64_t r = 0; r < a.num_rows(); ++r) {
            const bool null_a = ca.is_null(r);
            CHECK(null_a == cb.is_null(r));
            if (null_a) continue;
            if (ca.type() == TypeId::Int64) {
                CHECK(ca.data<std::int64_t>()[r] == cb.data<std::int64_t>()[r]);
            } else if (ca.type() == TypeId::Float64) {
                CHECK(std::bit_cast<std::uint64_t>(ca.data<double>()[r]) ==
                      std::bit_cast<std::uint64_t>(cb.data<double>()[r]));
            } else {
                CHECK(dstd::String(ca.string_at(r)) ==
                      dstd::String(cb.string_at(r)));
            }
        }
    }
}

void check_same_dyn(dstd::Vector<AggDynSpec> specs,
                    dstd::Vector<const Series*> keys,
                    dstd::Vector<AggDynInput> inputs) {
    auto light = dyn_light_state(specs, keys, inputs);
    auto full = dyn_full_state(specs, keys, inputs);
    dataframe::agg_sort_groups(*light);
    dataframe::agg_sort_groups(*full);
    check_same_columns(dataframe::agg_finalize(*light, "k"),
                       dataframe::agg_finalize(*full, "k"));
}

// k = {0,0,0,0,1,1,2,2}, a: Int64 with rows 1 and 4 null, b: Float64 with row
// 7 null, so one group holds four values of each and the higher moments are not
// all zero. Every dyn reduction reads both.
struct DynData {
    dstd::Vector<std::int64_t> k{0, 0, 0, 0, 1, 1, 2, 2};
    dstd::Vector<std::int64_t> a{5, -3, 7, 11, 13, 17, 19, 23};
    dstd::Vector<double> b{1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5};
    std::uint8_t a_ok[1] = {0xED};  // rows 1 and 4 null
    std::uint8_t b_ok[1] = {0x7F};  // row 7 null
    Series sk = Series::flat_i64(k.data(), 8);
    Series sa = Series::flat_i64(a.data(), 8, a_ok);
    Series sb = Series::flat_f64(b.data(), 8, b_ok);
    dstd::Vector<const Series*> keys{&sk};
};

}  // namespace

TEST_CASE("AggState dyn: the light cells finalize like the full ones") {
    DynData d;
    check_same_dyn({{AggOp::Sum, 0.0, "sum_"}, {AggOp::Count, 0.0, "n_"}},
                   d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    check_same_dyn({{AggOp::Mean, 0.0, "mean_"},
                    {AggOp::Min, 0.0, "min_"},
                    {AggOp::Max, 0.0, "max_"},
                    {AggOp::Std, 0.0, "std_"},
                    {AggOp::Var, 0.0, "var_"}},
                   d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    // Pct answers from its sketch, which the light record does not touch.
    check_same_dyn({{AggOp::Pct, 0.9, "p90_"}}, d.keys,
                   {{"a", &d.sa}, {"b", &d.sb}});

    // The values themselves. Group 0 is a = {5, null, 7, 11} (three present,
    // sum 23) and b = {1.5, 2.5, 3.5, 4.5}.
    auto st =
        dyn_light_state({{AggOp::Sum, 0.0, "sum_"}, {AggOp::Count, 0.0, "n_"}},
                        d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    DataFrame r = sorted_frame(*st, "k");
    CHECK(r.column("sum_a").type() == TypeId::Int64);
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == 23);
    CHECK(r.column("sum_a").data<std::int64_t>()[1] == 17);
    CHECK(r.column("sum_a").data<std::int64_t>()[2] == 42);
    CHECK(r.column("n_a").data<std::int64_t>()[0] == 3);
    CHECK(r.column("n_a").data<std::int64_t>()[1] == 1);
    CHECK(r.column("n_a").data<std::int64_t>()[2] == 2);
    CHECK(r.column("sum_b").data<double>()[0] == doctest::Approx(12.0));
    CHECK(r.column("n_b").data<std::int64_t>()[0] == 4);
    CHECK(r.column("sum_b").data<double>()[1] == doctest::Approx(12.0));
    CHECK(r.column("n_b").data<std::int64_t>()[1] == 2);
    CHECK(r.column("sum_b").data<double>()[2] == doctest::Approx(7.5));
    CHECK(r.column("n_b").data<std::int64_t>()[2] == 1);
}

TEST_CASE("AggState dyn: an Int64 sum stays exact through the light cells") {
    // Above 2^53 the double route and the exact one part company, and the exact
    // sum overflows, which the light record must report like a FieldStat does.
    const std::int64_t big = std::numeric_limits<std::int64_t>::max();
    dstd::Vector<std::int64_t> k{0, 0, 0, 1, 1, 1};
    dstd::Vector<std::int64_t> a{big - 4, 4, 0, big, big, 1};
    Series sk = Series::flat_i64(k.data(), 6);
    Series sa = Series::flat_i64(a.data(), 6);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynInput> in{{"a", &sa}};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Mean, 0.0, "mean_"}};
    check_same_dyn(specs, keys, in);

    auto st = dyn_light_state(specs, keys, in);
    DataFrame r = sorted_frame(*st, "k");
    // Group 0 sums to big exactly. Group 1 wraps, so its sum column is null.
    CHECK(!r.column("sum_a").is_null(0));
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == big);
    CHECK(r.column("sum_a").is_null(1));
}

TEST_CASE("AggState dyn: a name fed two domains keeps the full cells") {
    // The light words are read in a name's first domain, so a later batch in
    // another one settles the side-table into full cells. The sum stays the
    // exact Int64 one either way.
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> ai{1, 2, 3, 4};
    dstd::Vector<double> af{10.5, 20.5, 30.5, 40.5};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sa = Series::flat_i64(ai.data(), 4);
    Series sf = Series::flat_f64(af.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Count, 0.0, "n_"}};

    auto light = dataframe::agg_new({}, specs);
    accumulate_dyn(*light, keys, {{"a", &sa}});
    accumulate_dyn(*light, keys, {{"a", &sf}});
    auto full = dataframe::agg_new({}, specs);
    dftu_utils_test::ok(agg_accumulate(*full, keys, {}));
    accumulate_dyn(*full, keys, {{"a", &sa}});
    accumulate_dyn(*full, keys, {{"a", &sf}});
    dataframe::agg_sort_groups(*light);
    dataframe::agg_sort_groups(*full);
    check_same_columns(dataframe::agg_finalize(*light, "k"),
                       dataframe::agg_finalize(*full, "k"));

    DataFrame r = dataframe::agg_finalize(*light, "k");
    // Every row of both batches counts, and the exact sum is the Int64 batch's.
    CHECK(r.column("n_a").data<std::int64_t>()[0] == 4);
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == 3);
    CHECK(r.column("sum_a").data<std::int64_t>()[1] == 7);
}

TEST_CASE("AggState dyn: merge unions names through both layouts") {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> a{1, 2, 3, 4};
    dstd::Vector<double> b{10.0, 20.0, 30.0, 40.0};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sa = Series::flat_i64(a.data(), 4);
    Series sb = Series::flat_f64(b.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Count, 0.0, "n_"}};

    // Two batches, one naming a only and one naming a and b. Folding them into
    // one state is the merge's answer. a is in both, so it counts twice.
    auto ref = dataframe::agg_new({}, specs);
    accumulate_dyn(*ref, keys, {{"a", &sa}});
    accumulate_dyn(*ref, keys, {{"a", &sa}, {"b", &sb}});
    dataframe::agg_sort_groups(*ref);
    const DataFrame w = dataframe::agg_finalize(*ref, "k");
    CHECK(w.column("n_a").data<std::int64_t>()[0] == 4);
    CHECK(w.column("sum_a").data<std::int64_t>()[0] == 6);

    auto merged_light = dyn_light_state(specs, keys, {{"a", &sa}});
    auto other = dyn_light_state(specs, keys, {{"a", &sa}, {"b", &sb}});
    dataframe::agg_merge(*merged_light, *other);
    dataframe::agg_sort_groups(*merged_light);
    check_same_columns(dataframe::agg_finalize(*merged_light, "k"), w);

    auto into_full = dyn_full_state(specs, keys, {{"a", &sa}});
    dataframe::agg_merge(*into_full, *other);
    dataframe::agg_sort_groups(*into_full);
    check_same_columns(dataframe::agg_finalize(*into_full, "k"), w);

    // A full other, one pass of both names, into a fresh destination. The same
    // batches folded once into one state.
    auto one_pass = dataframe::agg_new({}, specs);
    accumulate_dyn(*one_pass, keys, {{"a", &sa}, {"b", &sb}});
    dataframe::agg_sort_groups(*one_pass);
    const DataFrame w1 = dataframe::agg_finalize(*one_pass, "k");

    auto into_light = dataframe::agg_new({}, specs);
    auto full_other = dyn_full_state(specs, keys, {{"a", &sa}, {"b", &sb}});
    dataframe::agg_merge(*into_light, *full_other);
    dataframe::agg_sort_groups(*into_light);
    check_same_columns(dataframe::agg_finalize(*into_light, "k"), w1);
}

TEST_CASE("AggState dyn: the light cells round-trip a blob") {
    DynData d;
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Mean, 0.0, "mean_"},
                                         {AggOp::Min, 0.0, "min_"},
                                         {AggOp::Max, 0.0, "max_"},
                                         {AggOp::Std, 0.0, "std_"}};
    auto st = dyn_light_state(specs, d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    dataframe::agg_sort_groups(*st);
    const DataFrame want = dataframe::agg_finalize(*st, "k");
    const dstd::String blob = dataframe::agg_serialize(*st);
    check_same_columns(
        dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(blob)), "k"),
        want);
    check_same_columns(
        dataframe::agg_finalize(*dftu_utils_test::ok(dataframe::agg_deserialize(
                                    dataframe::agg_serialize(*st, true), true)),
                                "k"),
        want);

    // A blob written while the cells were full reads back as full cells and
    // still agrees, and its tag is not the light one.
    auto full = dyn_full_state(specs, d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    dataframe::agg_sort_groups(*full);
    const dstd::String fblob = dataframe::agg_serialize(*full);
    check_same_columns(
        dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(fblob)), "k"),
        want);
}

TEST_CASE("AggState dyn: an op the dyn path cannot compute is refused") {
    auto bad = dataframe::agg_new(
        {}, {dataframe::AggDynSpec{dataframe::AggOp::CountValid, 0.0, "cv_"}});
    auto refused = dataframe::agg_accumulate(
        *bad, dstd::Vector<const Series*>{}, dstd::Vector<const Series*>{},
        dstd::Vector<dataframe::AggDynInput>{}, 0, 0);
    REQUIRE_FALSE(refused.has_value());
    CHECK(common::errorcode_of(refused.error()) ==
          common::ErrorCode::InvalidArgument);
    auto good = dataframe::agg_new(
        {}, {dataframe::AggDynSpec{dataframe::AggOp::Mean, 0.0, "mean_"}});
    dftu_utils_test::ok(dataframe::agg_accumulate(
        *good, dstd::Vector<const Series*>{}, dstd::Vector<const Series*>{},
        dstd::Vector<dataframe::AggDynInput>{}, 0, 0));
}

TEST_CASE("seeding an op with no seed form ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    auto st = dataframe::agg_new({AggSpec{AggOp::First, 0, "first"}});
    dataframe::agg_seed_group(
        *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 1, {});
}

TEST_CASE("seeding an op with no seed form is fatal") {
    auto result =
        fresh_process::run("seeding an op with no seed form ends the process");
    CHECK(result.aborted_with("has no FieldStat/sketch seed representation"));
}

// A packed Sum accumulation of keys {1, 2} and the two values `v` of `t`,
// in a process that expects to abort.
template <class T>
void packed_sum_of_two(TypeId t, const T* v) {
    fresh_process::announce_abort();
    const std::int64_t k[2] = {1, 2};
    const Series key = Series::flat_i64(k, 2);
    const Series val = Series::flat(t, v, 2);
    auto st = dataframe::agg_new({AggSpec{AggOp::Sum, 0, "sum"}});
    dataframe::AggPacked shape;
    dataframe::AggPages pages;
    dataframe::agg_accumulate_packed(
        *st,
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&key}),
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&val}),
        shape, pages);
}

TEST_CASE("packed accumulation of a shape that does not pack ends the process" *
          doctest::skip()) {
    // 3.0 and 4.0 as Float16.
    const std::uint16_t v[2] = {0x4200, 0x4400};
    packed_sum_of_two(TypeId::Float16, v);
}

TEST_CASE("packed accumulation of a shape that does not pack is fatal") {
    auto result = fresh_process::run(
        "packed accumulation of a shape that does not pack ends the process");
    CHECK(result.aborted_with("not a packable shape"));
}

TEST_CASE("packed accumulation of a float sum ends the process" *
          doctest::skip()) {
    const double v[2] = {3.0, 4.0};
    packed_sum_of_two(TypeId::Float64, v);
}

TEST_CASE("packed accumulation of a float sum is fatal") {
    auto result = fresh_process::run(
        "packed accumulation of a float sum ends the process");
    CHECK(result.aborted_with("a float sum is order bound"));
}

TEST_CASE(
    "a text aggregate over a nested column refuses only a cell it reads") {
    const std::int64_t k[2] = {1, 1};
    const std::int64_t by[2] = {5, 6};
    const std::int64_t leaf[2] = {7, 8};
    const Series key = Series::flat_i64(k, 2);
    const Series byc = Series::flat_i64(by, 2);
    const Series nested = Series::list(dstd::Vector<std::int32_t>{0, 1, 2},
                                       Series::flat_i64(leaf, 2));
    AggSpec distinct{AggOp::Distinct, 0, "d"};
    distinct.param = 8.0;
    AggSpec argmax{AggOp::ArgMax, 0, "m"};
    argmax.by_col = 1;
    for (const AggSpec& spec : {distinct, argmax}) {
        const dstd::Vector<const Series*> values{&nested, &byc};
        auto st = dataframe::agg_new({spec});
        auto refused = dataframe::agg_accumulate(*st, key, values, 0, 2);
        REQUIRE_FALSE(refused.has_value());
        CHECK(common::errorcode_of(refused.error()) ==
              common::ErrorCode::InvalidArgument);
        auto empty = dataframe::agg_new({spec});
        CHECK(dataframe::agg_accumulate(*empty, key, values, 0, 0).has_value());
    }
}

namespace {

struct TemporalCase {
    const char* name;
    Series column;
};

dstd::Vector<TemporalCase> temporal_cases() {
    dstd::Vector<TemporalCase> cases;
    cases.push_back(
        {"ts_s", make_timestamp(
                     dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                     TimeUnit::Second, "")});
    cases.push_back(
        {"ts_ms_utc", make_timestamp(dftu_utils_test::span_of<std::int64_t>(
                                         {10, 20, 30, 40}),
                                     TimeUnit::Milli, "UTC")});
    cases.push_back(
        {"ts_ns_zone", make_timestamp(dftu_utils_test::span_of<std::int64_t>(
                                          {10, 20, 30, 40}),
                                      TimeUnit::Nano, "America/Chicago")});
    cases.push_back(
        {"date32", make_date32(dftu_utils_test::span_of<std::int32_t>(
                       {10, 20, 30, 40}))});
    cases.push_back(
        {"date64", make_date64(dftu_utils_test::span_of<std::int64_t>(
                       {10, 20, 30, 40}))});
    cases.push_back(
        {"time32",
         make_time32(dftu_utils_test::span_of<std::int32_t>({10, 20, 30, 40}),
                     TimeUnit::Milli)});
    cases.push_back(
        {"time64",
         make_time64(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                     TimeUnit::Micro)});
    cases.push_back(
        {"dur_ns",
         make_duration(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                       TimeUnit::Nano)});
    return cases;
}

}  // namespace

TEST_CASE(
    "a min/max/first/last aggregate keeps the temporal type of its column") {
    dstd::Vector<std::int64_t> k{0, 1, 0, 1};
    Series key = Series::flat_i64(k.data(), 4);
    const AggOp ops[] = {AggOp::Min, AggOp::Max, AggOp::First, AggOp::Last};
    for (const TemporalCase& c : temporal_cases()) {
        CAPTURE(c.name);
        for (const AggOp op : ops) {
            dstd::Vector<AggSpec> specs{AggSpec{op, 0, "v"}};
            dstd::Vector<const Series*> keys{&key};
            dstd::Vector<const Series*> values{&c.column};
            DataFrame out = dftu_utils_test::ok(dataframe::group_agg(
                keys, values, specs, dstd::Vector<dstd::String>{"k"}));
            CHECK(out.column("v").data_type() == c.column.data_type());
            CHECK(out.column("v").data_type() ==
                  agg_output_type(op, c.column.data_type()));
        }
    }
}

TEST_CASE("a temporal aggregate holds the right values and survives the wire") {
    dstd::Vector<std::int64_t> k{0, 1, 0, 1};
    Series key = Series::flat_i64(k.data(), 4);
    Series ts =
        make_timestamp(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                       TimeUnit::Milli, "UTC");
    Series dur =
        make_duration(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                      TimeUnit::Nano);
    dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Max, 0, "max_ts"}, AggSpec{AggOp::Mean, 0, "mean_ts"},
        AggSpec{AggOp::Sum, 1, "sum_dur"}, AggSpec{AggOp::Count, -1, "n"}};
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&ts, &dur};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    for (const AggState* state : {st.get(), back.get()}) {
        DataFrame out = dataframe::agg_finalize(*state, "k");
        REQUIRE(out.num_rows() == 2);
        CHECK(out.column("max_ts").data_type() == ts.data_type());
        CHECK(out.column("mean_ts").data_type() == ts.data_type());
        CHECK(out.column("sum_dur").data_type() == dur.data_type());
        CHECK(out.column("n").data_type() == scalar(TypeId::Int64));
        const std::int64_t g0 =
            out.column("k").data<std::int64_t>()[0] == 0 ? 0 : 1;
        CHECK(out.column("max_ts").data<std::int64_t>()[g0] == 30);
        CHECK(out.column("mean_ts").data<std::int64_t>()[g0] == 20);
        CHECK(out.column("sum_dur").data<std::int64_t>()[g0] == 40);
        CHECK(out.column("max_ts").data<std::int64_t>()[1 - g0] == 40);
    }
}

TEST_CASE("agg_output_type is one rule for every operation") {
    const DataType ts = timestamp(TimeUnit::Nano, "UTC");
    const DataType dur = duration_of(TimeUnit::Milli);
    const DataType i64 = scalar(TypeId::Int64);
    CHECK(agg_output_type(AggOp::Max, ts) == ts);
    CHECK(agg_output_type(AggOp::Min, scalar(TypeId::Date32)) ==
          scalar(TypeId::Date32));
    CHECK(agg_output_type(AggOp::Sum, dur) == dur);
    CHECK(agg_output_type(AggOp::Sum, ts) == i64);
    CHECK(agg_output_type(AggOp::Mean, ts) == ts);
    CHECK(agg_output_type(AggOp::Mean, dur) == dur);
    CHECK(agg_output_type(AggOp::Mean, scalar(TypeId::Date32)) ==
          scalar(TypeId::Float64));
    CHECK(agg_output_type(AggOp::Std, dur) == scalar(TypeId::Float64));
    CHECK(agg_output_type(AggOp::Count, ts) == i64);
    CHECK(agg_output_type(AggOp::CountValid, ts) == i64);
    CHECK(agg_output_type(AggOp::Max, i64) == i64);
}

namespace {

// Group 0 holds the rows 0 and 1 (present), group 1 the rows 2 and 3 (null).
struct NullGroupColumns {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::uint8_t> bits{0x03};
    Series key = Series::flat_i64(k.data(), 4);
    Series i64, f64, u64, text, ts, d32, dur;

    NullGroupColumns() {
        dstd::Vector<std::int64_t> i{5, 7, 0, 0};
        dstd::Vector<double> f{1.5, 2.5, 0.0, 0.0};
        dstd::Vector<std::uint64_t> u{5, 9, 0, 0};
        i64 = Series::flat_i64(i.data(), 4, bits.data());
        f64 = Series::flat_f64(f.data(), 4, bits.data());
        u64 = Series::flat(TypeId::Uint64, u.data(), 4, bits.data());
        dstd::Vector<dstd::StringView> t{"p", "q", "", ""};
        text = Series::strings(dstd::Span<const dstd::StringView>(t.data(), 4),
                               bits.data());
        ts = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({10, 20, 0, 0}),
            TimeUnit::Nano, "UTC");
        set_validity(ts.handle(), bits.data(), 4);
        d32 =
            make_date32(dftu_utils_test::span_of<std::int32_t>({10, 20, 0, 0}));
        set_validity(d32.handle(), bits.data(), 4);
        dur = make_duration(
            dftu_utils_test::span_of<std::int64_t>({10, 20, 0, 0}),
            TimeUnit::Milli);
        set_validity(dur.handle(), bits.data(), 4);
    }

    dstd::Vector<const Series*> values() const {
        return {&i64, &f64, &u64, &text, &ts, &d32, &dur};
    }
};

dstd::Vector<AggSpec> null_group_specs() {
    dstd::Vector<AggSpec> specs;
    const char* names[] = {"i", "f", "u", "s", "ts", "d32", "dur"};
    const AggOp ops[] = {AggOp::First, AggOp::Last, AggOp::Min, AggOp::Max,
                         AggOp::Mean};
    const char* op_names[] = {"first", "last", "min", "max", "mean"};
    for (std::int32_t c = 0; c < 7; ++c)
        for (int o = 0; o < 5; ++o) {
            // String and Date columns take no moment or extremum.
            if ((c == 3 && o >= 2) || (c == 5 && o == 4)) continue;
            specs.push_back(
                AggSpec{ops[o], c, dstd::fmt<"{}_{}">(op_names[o], names[c])});
        }
    specs.push_back(AggSpec{AggOp::Sum, 0, "sum_i"});
    specs.push_back(AggSpec{AggOp::Sum, 1, "sum_f"});
    specs.push_back(AggSpec{AggOp::Sum, 6, "sum_dur"});
    specs.push_back(AggSpec{AggOp::CountValid, 0, "valid_i"});
    return specs;
}

// Every aggregate of a group that holds no value is null, but the sum (zero,
// as Polars and pandas give) and the count of present values (zero).
void check_null_group(const DataFrame& out) {
    REQUIRE(out.num_rows() == 2);
    const std::int64_t g0 =
        out.column("k").data<std::int64_t>()[0] == 0 ? 0 : 1;
    const std::int64_t g1 = 1 - g0;
    for (std::size_t c = 1; c < out.columns.size(); ++c) {
        const dstd::String name{out.names[c].view()};
        CAPTURE(name);
        const Series& col = out.columns[c];
        if (name.rfind("sum_", 0) == 0 || name == "valid_i") {
            CHECK_FALSE(col.is_null(g0));
            CHECK_FALSE(col.is_null(g1));
            continue;
        }
        CHECK_FALSE(col.is_null(g0));
        CHECK(col.is_null(g1));
    }
    CHECK(out.column("sum_i").data<std::int64_t>()[g1] == 0);
    CHECK(out.column("sum_f").data<double>()[g1] == 0.0);
    CHECK(out.column("sum_dur").data<std::int64_t>()[g1] == 0);
    CHECK(out.column("valid_i").data<std::int64_t>()[g1] == 0);
    CHECK(dstd::String(out.column("first_s").string_at(g0)) == "p");
    CHECK(dstd::String(out.column("last_s").string_at(g0)) == "q");
    CHECK(out.column("first_ts").data<std::int64_t>()[g0] == 10);
    CHECK(out.column("last_dur").data<std::int64_t>()[g0] == 20);
    CHECK(out.column("first_d32").data<std::int32_t>()[g0] == 10);
    CHECK(out.column("max_u").data<std::uint64_t>()[g0] == 9);
    CHECK(out.column("first_ts").data_type() ==
          timestamp(TimeUnit::Nano, "UTC"));
}

}  // namespace

TEST_CASE(
    "a group with no present value gives null for first, last, min, max "
    "and mean") {
    NullGroupColumns c;
    dstd::Vector<const Series*> keys{&c.key};
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(keys, c.values(), null_group_specs()));
    check_null_group(dataframe::agg_finalize(*st, "k"));
}

TEST_CASE("a null group stays null across serialize, merge and the spill cut") {
    NullGroupColumns c;
    dstd::Vector<const Series*> keys{&c.key};
    const dstd::Vector<AggSpec> specs = null_group_specs();
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(keys, c.values(), specs));
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    check_null_group(dataframe::agg_finalize(*back, "k"));

    auto lo = dataframe::agg_new(specs);
    dftu_utils_test::ok(dataframe::agg_accumulate(*lo, keys, c.values(), 0, 2));
    auto hi = dataframe::agg_new(specs);
    dftu_utils_test::ok(dataframe::agg_accumulate(*hi, keys, c.values(), 2, 4));
    dataframe::agg_merge(*lo, *hi);
    check_null_group(dataframe::agg_finalize(*lo, "k"));

    const auto cut = dataframe::agg_split_groups(*st, 2, 0);
    dstd::Vector<AggStatePtr> pieces;
    for (const auto& part : cut)
        if (!part.empty())
            pieces.push_back(dataframe::agg_extract_groups(*st, part));
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const AggStatePtr& piece : pieces) {
        auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dataframe::agg_serialize(*piece, true), true, st.get()));
        dataframe::agg_merge(*whole, *wire);
    }
    check_null_group(dataframe::agg_finalize(*whole, "k"));
}

TEST_CASE("a cut copies the light cells of its groups and no others") {
    constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
    // The sum of key 1 wraps, and that of key 2 is past 2^63.
    const dstd::Vector<std::int64_t> k{0, 1, 2, 1, 1, 2, 3};
    const dstd::Vector<std::int64_t> i{5, BIG, -7, BIG, BIG, 3, 0};
    const dstd::Vector<std::uint64_t> u{1, 2, ~std::uint64_t{0}, 4, 5, 0, 7};
    const dstd::Vector<double> d{0.5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5};
    const auto rows = static_cast<std::int64_t>(k.size());
    const Series key = Series::flat_i64(k.data(), rows);
    const Series ints = Series::flat_i64(i.data(), rows);
    const Series uints = Series::flat(TypeId::Uint64, u.data(), rows);
    const Series floats = Series::flat_f64(d.data(), rows);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&ints, &uints, &floats};
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 0, "isum"},
                                      {AggOp::Mean, 0, "imean"},
                                      {AggOp::Max, 1, "umax"},
                                      {AggOp::Sum, 1, "usum"},
                                      {AggOp::Std, 2, "dstd"}};
    const auto folded = [&] {
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(
            dataframe::agg_accumulate(*st, keys, values, 0, rows));
        return st;
    };
    const AggStatePtr st = folded();
    REQUIRE(st->light_on);
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const dstd::Vector<std::int64_t>& part :
         {dstd::Vector<std::int64_t>{3, 1}, dstd::Vector<std::int64_t>{2, 0}}) {
        const AggStatePtr piece = dataframe::agg_extract_groups(*st, part);
        CHECK(piece->light_on);
        const auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dataframe::agg_serialize(*piece, true), true, st.get()));
        dataframe::agg_merge(*whole, *wire);
    }
    CHECK(st->light_on);
    const auto finalized = [](const AggState& state) {
        return dftu_utils_test::ok(
            dataframe::agg_finalize(state, "k").sort_by("k", false));
    };
    const DataFrame got = finalized(*whole);
    const DataFrame want = finalized(*folded());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c)
        check_same_cells(got.columns[c], want.columns[c]);
}

TEST_CASE("the spill cut keeps a temporal group key's unit and zone") {
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series key = make_timestamp(
        dftu_utils_test::span_of<std::int64_t>({100, 200, 100, 300}),
        TimeUnit::Nano, "America/Chicago");
    Series val = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&val};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    const auto cut = dataframe::agg_split_groups(*st, 2, 0);
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const auto& part : cut) {
        if (part.empty()) continue;
        AggStatePtr piece = dataframe::agg_extract_groups(*st, part);
        auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dataframe::agg_serialize(*piece, true), true, st.get()));
        dataframe::agg_merge(*whole, *wire);
    }
    DataFrame out = dataframe::agg_finalize(*whole, "k");
    CHECK(out.num_rows() == 3);
    CHECK(out.column("k").data_type() ==
          timestamp(TimeUnit::Nano, "America/Chicago"));
}

namespace {

constexpr std::int64_t NS_BASE = 1'700'000'000'000'000'017;

// A Timestamp[ns] column and an Int64 column of the same values, one group.
struct NsColumns {
    dstd::Vector<std::int64_t> k, raw;
    Series key, ts, ints;
    dstd::Vector<const Series*> keys, values;

    NsColumns(std::int64_t n, bool arange) : k(n, 0), raw(n) {
        for (std::int64_t i = 0; i < n; ++i)
            raw[static_cast<std::size_t>(i)] = NS_BASE + (arange ? i : 0);
        key = Series::flat_i64(k.data(), n);
        ints = Series::flat_i64(raw.data(), n);
        ts = make_timestamp(raw, TimeUnit::Nano, "UTC");
        keys = {&key};
        values = {&ts, &ints};
    }
};

dstd::Vector<AggSpec> mean_specs() {
    return {AggSpec{AggOp::Mean, 0, "mean_ts"},
            AggSpec{AggOp::Mean, 1, "mean_i"}};
}

void check_ns_mean(const DataFrame& out, std::int64_t want_ts) {
    REQUIRE(out.num_rows() == 1);
    CHECK(out.column("mean_ts").data_type() ==
          timestamp(TimeUnit::Nano, "UTC"));
    CHECK(out.column("mean_ts").data<std::int64_t>()[0] == want_ts);
    // The Float64 mean rounds once: within an ulp of the exact value.
    CHECK(std::abs(out.column("mean_i").data<double>()[0] -
                   static_cast<double>(want_ts)) <= 512.0);
}

}  // namespace

TEST_CASE("the mean of nanosecond timestamps is exact, not a rounded sum") {
    const std::int64_t n = 1'000'000;
    for (const bool arange : {false, true}) {
        CAPTURE(arange);
        NsColumns c(n, arange);
        const std::int64_t want = NS_BASE + (arange ? (n - 1) / 2 : 0);
        auto st = dftu_utils_test::ok(
            dataframe::group_agg_state(c.keys, c.values, mean_specs()));
        check_ns_mean(dataframe::agg_finalize(*st, "k"), want);

        auto back = dftu_utils_test::ok(
            dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
        check_ns_mean(dataframe::agg_finalize(*back, "k"), want);

        auto whole = dataframe::agg_new(mean_specs());
        for (std::int64_t lo = 0; lo < n; lo += n / 7 + 1) {
            auto part = dataframe::agg_new(mean_specs());
            dftu_utils_test::ok(dataframe::agg_accumulate(
                *part, c.keys, c.values, lo, std::min(n, lo + n / 7 + 1)));
            auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
                dataframe::agg_serialize(*part, true), true, part.get()));
            dataframe::agg_merge(*whole, *wire);
        }
        check_ns_mean(dataframe::agg_finalize(*whole, "k"), want);
    }
}

TEST_CASE(
    "an old-layout blob, a blob with trailing bytes and a bad unit are "
    "refused") {
    dstd::Vector<std::int64_t> k{0, 0};
    Series key = Series::flat_i64(k.data(), 2);
    Series ts = make_timestamp(dftu_utils_test::span_of<std::int64_t>({5, 7}),
                               TimeUnit::Nano, "");
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&ts};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "s"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    const dstd::String blob = dataframe::agg_serialize(*st);
    REQUIRE(dataframe::agg_deserialize(blob));

    // Header 8, one key (4 flag bytes, 4-byte unit, 8-byte empty zone, 3
    // 4-byte widths), one spec (29 bytes), nf (4), one domain byte.
    const std::size_t types_at = 8 + 4 + 4 + 8 + 12 + 29 + 4 + 1;
    REQUIRE(static_cast<TypeId>(blob[types_at]) == TypeId::Timestamp);
    // The per-field types section (type, unit, empty zone: 13 bytes) did not
    // exist in the layout before it.
    dstd::String old_layout = blob;
    old_layout.erase(types_at, 13);
    CHECK_FALSE(dataframe::agg_deserialize(old_layout));

    CHECK_FALSE(dataframe::agg_deserialize(blob + "x"));

    dstd::String bad_field_unit = blob;
    bad_field_unit[types_at + 1] = 9;
    CHECK_FALSE(dataframe::agg_deserialize(bad_field_unit));
    dstd::String bad_key_unit = blob;
    bad_key_unit[12] = 9;
    CHECK_FALSE(dataframe::agg_deserialize(bad_key_unit));
}

TEST_CASE("agg_merge refuses partials of another temporal type, unit or zone") {
    dstd::Vector<std::int64_t> k{0, 1};
    Series key = Series::flat_i64(k.data(), 2);
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "m"}};
    auto build = [&](const Series& col) {
        dstd::Vector<const Series*> keys{&key};
        dstd::Vector<const Series*> values{&col};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    Series ns = make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Nano, "UTC");
    Series ms = make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Milli, "UTC");
    Series zoned =
        make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                       TimeUnit::Nano, "America/Chicago");
    Series dur = make_duration(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Nano);
    for (const Series* other : {&ms, &zoned, &dur}) {
        auto into = build(ns);
        auto b = build(*other);
        dataframe::agg_merge(*into, *b);
        CHECK_FALSE(dataframe::agg_check(*into));
        CHECK(dataframe::agg_group_count(*into) == 2);
    }
    auto into = build(ns);
    auto same = build(ns);
    dataframe::agg_merge(*into, *same);
    CHECK(dataframe::agg_check(*into));
}

TEST_CASE("every row of agg_ops.def survives a serialize and deserialize") {
    std::int32_t rows = 0;
#define DFTU_AGG_OP(id, code, name)                          \
    {                                                        \
        ++rows;                                              \
        AggSpec sp{AggOp::id, 0, name};                      \
        sp.param = 0.5;                                      \
        if (agg_uses_by_col(AggOp::id)) sp.by_col = 1;       \
        auto st = agg_new({sp});                             \
        INFO("row " name);                                   \
        if (AggOp::id != AggOp::Udaf) {                      \
            auto back = agg_deserialize(agg_serialize(*st)); \
            REQUIRE(back.has_value());                       \
            CHECK((*back)->specs.size() == 1);               \
            CHECK((*back)->specs[0].op == AggOp::id);        \
        }                                                    \
    }
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    CHECK(rows == static_cast<std::int32_t>(AGG_OP_LAST) + 1);
}

TEST_CASE(
    "typed SetUnion keeps a timestamp's unit and zone and a decimal's "
    "scale through serialize") {
    const dstd::Vector<std::int64_t> k{0, 0, 1};
    const dstd::Vector<std::int64_t> ts{5, 3, 5};
    const dstd::Vector<std::int64_t> dec{150, -225, 150};
    const Series sk = Series::flat_i64(k.data(), 3);
    const Series sts = make_timestamp(ts, TimeUnit::Nano, "Asia/Tokyo");
    const Series sdec = make_decimal128(dec, 10, 2);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sts, &sdec};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "ts", 1.0},
                                  AggSpec{AggOp::SetUnion, 1, "dec", 1.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    DataFrame got = sorted_frame(*back, "k");
    const DataType ts_items = got.column("ts").data_type().fields[0].type;
    CHECK(ts_items.id == TypeId::Timestamp);
    CHECK(ts_items.time_unit() == TimeUnit::Nano);
    CHECK(ts_items.timezone() == "Asia/Tokyo");
    const Series ts_vals = got.column("ts").child(0);
    REQUIRE(ts_vals.length() == 3);
    CHECK(ts_vals.data<std::int64_t>()[0] == 3);
    CHECK(ts_vals.data<std::int64_t>()[1] == 5);
    CHECK(ts_vals.data<std::int64_t>()[2] == 5);
    const DataType dec_items = got.column("dec").data_type().fields[0].type;
    CHECK(dec_items.id == TypeId::Decimal128);
    CHECK(dec_items.decimal_precision() == 10);
    CHECK(dec_items.decimal_scale() == 2);
    const Series dec_vals = got.column("dec").child(0);
    REQUIRE(dec_vals.length() == 3);
    auto unscaled = [&](std::int64_t i) {
        std::int64_t low = 0;
        std::memcpy(
            &low,
            dec_vals.data<std::uint8_t>() + static_cast<std::size_t>(i) * 16,
            sizeof(low));
        return low;
    };
    CHECK(unscaled(0) == -225);
    CHECK(unscaled(1) == 150);
    CHECK(unscaled(2) == 150);
}

TEST_CASE(
    "typed SetUnion keeps a decimal scale above its precision or below zero "
    "through serialize") {
    const dstd::Vector<std::int64_t> k{0, 1};
    const dstd::Vector<std::int64_t> dec{7, 9};
    const Series sk = Series::flat_i64(k.data(), 2);
    const Series big = make_decimal128(dec, 4, 6);
    const Series neg = make_decimal128(dec, 10, -3);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&big, &neg};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "big", 1.0},
                                  AggSpec{AggOp::SetUnion, 1, "neg", 1.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    auto back = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
    DataFrame got = sorted_frame(*back, "k");
    CHECK(got.column("big").data_type().fields[0].type.decimal_scale() == 6);
    CHECK(got.column("neg").data_type().fields[0].type.decimal_scale() == -3);
}

TEST_CASE("SetUnion reads selection decimal and float16 values") {
    const dstd::Vector<std::int64_t> k{0, 0, 0, 0};
    const dstd::Vector<std::int64_t> dec{150, -225, 150, 700};
    const dstd::Vector<std::int64_t> rows{3, 1, 0, 1};
    const Series sk = Series::flat_i64(k.data(), 4);
    const Series sel = selection_over(make_decimal128(dec, 10, 2),
                                      dstd::Span<const std::int64_t>(rows));
    const Series half = selection_over(
        Series::flat_f64(dstd::Vector<double>{1.5, 2.5, 1.5, 9.0}.data(), 4)
            .cast(TypeId::Float16),
        dstd::Span<const std::int64_t>(rows));
    REQUIRE(!sel.is_flat());
    REQUIRE(!half.is_flat());
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sel, &half};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "sel", 0.0},
                                  AggSpec{AggOp::SetUnion, 1, "half", 0.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    DataFrame got = sorted_frame(*st, "k");
    CHECK(got.column("sel").string_at(0) ==
          "-2.25\x1e"
          "1.50\x1e"
          "7.00");
    CHECK(got.column("half").string_at(0) ==
          "1.5\x1e"
          "2.5\x1e"
          "9");
}

TEST_CASE("agg_deserialize refuses a SetUnion param that names no type") {
    const dstd::Vector<std::int64_t> k{0};
    const dstd::Vector<std::int64_t> v{1};
    const Series sk = Series::flat_i64(k.data(), 1);
    const Series sv = Series::flat_i64(v.data(), 1);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sv};
    const dstd::StringView name = "set_param_marker";
    auto st = dataframe::agg_new(
        {AggSpec{AggOp::SetUnion, 0, dstd::String(name), 1.0}}, {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    const dstd::String blob = dataframe::agg_serialize(*st);
    const std::size_t at = blob.find(name);
    REQUIRE(at != dstd::String::npos);
    for (const double bad :
         {std::numeric_limits<double>::quiet_NaN(), 1e300, -1.0, 2.5, 1000.0}) {
        dstd::String cut = blob;
        std::memcpy(cut.data() + at + name.size(), &bad, sizeof bad);
        CHECK_FALSE(dataframe::agg_deserialize(cut).has_value());
    }
}

TEST_CASE(
    "typed SetUnion merged into a restored empty state keeps the "
    "element type") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::SetUnion, 0, "ts", 1.0}};
    auto empty = dataframe::agg_new(specs, {});
    auto into = dftu_utils_test::ok(
        dataframe::agg_deserialize(dataframe::agg_serialize(*empty)));
    const dstd::Vector<std::int64_t> k{0, 0};
    const dstd::Vector<std::int64_t> ts{7, 2};
    const Series sk = Series::flat_i64(k.data(), 2);
    const Series sts = make_timestamp(ts, TimeUnit::Milli, "UTC");
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sts};
    auto real = dataframe::agg_new(specs, {});
    dftu_utils_test::ok(agg_accumulate(*real, keys, values, {}));
    dataframe::agg_merge(*into, *real);
    DataFrame got = sorted_frame(*into, "k");
    const DataType items = got.column("ts").data_type().fields[0].type;
    CHECK(items.id == TypeId::Timestamp);
    CHECK(items.time_unit() == TimeUnit::Milli);
    const Series vals = got.column("ts").child(0);
    REQUIRE(vals.length() == 2);
    CHECK(vals.data<std::int64_t>()[0] == 2);
    CHECK(vals.data<std::int64_t>()[1] == 7);
}

TEST_CASE("typed SetUnion partials of another unit are not merged") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::SetUnion, 0, "ts", 1.0}};
    const dstd::Vector<std::int64_t> k{0};
    const dstd::Vector<std::int64_t> ts{1};
    const Series sk = Series::flat_i64(k.data(), 1);
    const Series sec = make_timestamp(ts, TimeUnit::Second, "UTC");
    const Series nano = make_timestamp(ts, TimeUnit::Nano, "UTC");
    const dstd::Vector<const Series*> keys{&sk};
    auto a = dataframe::agg_new(specs, {});
    auto b = dataframe::agg_new(specs, {});
    const dstd::Vector<const Series*> sec_v{&sec};
    const dstd::Vector<const Series*> nano_v{&nano};
    dftu_utils_test::ok(agg_accumulate(*a, keys, sec_v, {}));
    dftu_utils_test::ok(agg_accumulate(*b, keys, nano_v, {}));
    dataframe::agg_merge(*a, *b);
    const dstd::Result<void> err = dataframe::agg_check(*a);
    REQUIRE(!err.has_value());
    CHECK(dstd::String(err.error().message()).find("set_union 'ts'") !=
          dstd::String::npos);
}

namespace {

// A state of `specs` fed `parts` in turn as (key, value) batches, rows
// numbered from `base` on.
dataframe::AggStatePtr fed(
    dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::Pair<const Series*, const Series*>> parts,
    std::int64_t base = 0) {
    auto st = dataframe::agg_new(std::move(specs), {});
    for (const auto& [key, value] : parts) {
        dataframe::agg_set_row_base(*st, base);
        const dstd::Vector<const Series*> keys{key};
        const dstd::Vector<const Series*> values{value};
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, values));
        base += key->length();
    }
    return st;
}

// The finalized frame of two parts folded each way: one state fed both, one
// state merged into the other's, and both merged at once.
dstd::Vector<DataFrame> both_ways(dstd::Vector<AggSpec> specs,
                                  dstd::Pair<const Series*, const Series*> a,
                                  dstd::Pair<const Series*, const Series*> b) {
    dstd::Vector<DataFrame> out;
    const dstd::Pair<const Series*, const Series*> ab[] = {a, b};
    out.push_back(dataframe::agg_finalize(*fed(specs, ab), "k"));
    auto first =
        fed(specs,
            dstd::Span<const dstd::Pair<const Series*, const Series*>>(ab, 1));
    auto second = dataframe::agg_new(specs, {});
    dataframe::agg_set_row_base(*second, a.first->length());
    const dstd::Vector<const Series*> keys{b.first};
    const dstd::Vector<const Series*> values{b.second};
    dftu_utils_test::ok(dataframe::agg_accumulate(*second, keys, values));
    auto copy = dataframe::agg_deserialize(dataframe::agg_serialize(*second));
    REQUIRE(copy.has_value());
    dataframe::agg_merge(*first, *second);
    dftu_utils_test::ok(dataframe::agg_check(*first));
    out.push_back(dataframe::agg_finalize(*first, "k"));
    dstd::Vector<dataframe::AggStatePtr> parts;
    parts.push_back(
        fed(specs,
            dstd::Span<const dstd::Pair<const Series*, const Series*>>(ab, 1)));
    parts.push_back(std::move(*copy));
    auto many = dataframe::agg_merge_many(parts);
    dftu_utils_test::ok(dataframe::agg_check(*many));
    out.push_back(dataframe::agg_finalize(*many, "k"));
    return out;
}

// The row of `f` whose key column `k` reads `key` as a double.
std::int64_t row_of_f64(const DataFrame& f, double key) {
    const Series& k = f.column("k");
    for (std::int64_t i = 0; i < f.num_rows(); ++i)
        if (k.data<double>()[i] == key) return i;
    return -1;
}

std::int64_t row_of_text(const DataFrame& f, dstd::StringView key) {
    const Series& k = f.column("k");
    for (std::int64_t i = 0; i < f.num_rows(); ++i)
        if (k.string_at(i) == key) return i;
    return -1;
}

}  // namespace

TEST_CASE("a value column of integers then floats folds as floats") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 1.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // The first set takes the light cells, the second the full field stats.
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"},   AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"},  AggSpec{AggOp::Mean, 0, "avg"},
        AggSpec{AggOp::First, 0, "f"}, AggSpec{AggOp::Last, 0, "l"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a{&k,
                                                         ints_first ? &i : &f};
        const dstd::Pair<const Series*, const Series*> b{&k,
                                                         ints_first ? &f : &i};
        for (const auto* specs : {&light, &full})
            for (const DataFrame& r : both_ways(*specs, a, b)) {
                CAPTURE(ints_first);
                CAPTURE(specs == &full);
                REQUIRE(r.num_rows() == 1);
                REQUIRE(r.column("s").type() == TypeId::Float64);
                CHECK(r.column("s").data<double>()[0] == 5.0);
                REQUIRE(r.column("hi").type() == TypeId::Float64);
                CHECK(r.column("hi").data<double>()[0] == 2.0);
                if (specs == &light) continue;
                CHECK(r.column("lo").data<double>()[0] == 0.5);
                CHECK(r.column("avg").data<double>()[0] == 1.25);
                REQUIRE(r.column("f").type() == TypeId::Float64);
                CHECK(r.column("f").data<double>()[0] ==
                      (ints_first ? 1.0 : 0.5));
                CHECK(r.column("l").data<double>()[0] ==
                      (ints_first ? 1.5 : 2.0));
            }
    }
}

TEST_CASE("a key column of integers then floats keys by value") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<double> fk{1.0, 2.5};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ki, &a1}
                       : dstd::Pair<const Series*, const Series*>{&kf, &a2};
        const dstd::Pair<const Series*, const Series*> b =
            ints_first ? dstd::Pair<const Series*, const Series*>{&kf, &a2}
                       : dstd::Pair<const Series*, const Series*>{&ki, &a1};
        for (const DataFrame& r : both_ways(specs, a, b)) {
            CAPTURE(ints_first);
            REQUIRE(r.column("k").type() == TypeId::Float64);
            REQUIRE(r.num_rows() == 3);
            const std::int64_t one = row_of_f64(r, 1.0);
            const std::int64_t two = row_of_f64(r, 2.0);
            const std::int64_t half = row_of_f64(r, 2.5);
            REQUIRE(one >= 0);
            REQUIRE(two >= 0);
            REQUIRE(half >= 0);
            CHECK(r.column("s").data<std::int64_t>()[one] == 11);
            CHECK(r.column("s").data<std::int64_t>()[two] == 20);
            CHECK(r.column("s").data<std::int64_t>()[half] == 2);
        }
    }
}

TEST_CASE("a key column of numbers then text keys by its JSON text") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<dstd::String> sk{"a", "1"};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series ks = Series::strings(sk);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ki, &a1}
                       : dstd::Pair<const Series*, const Series*>{&ks, &a2};
        const dstd::Pair<const Series*, const Series*> b =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ks, &a2}
                       : dstd::Pair<const Series*, const Series*>{&ki, &a1};
        for (const DataFrame& r : both_ways(specs, a, b)) {
            CAPTURE(ints_first);
            REQUIRE(r.column("k").type() == TypeId::String);
            CHECK(r.column("k").is_json());
            REQUIRE(r.num_rows() == 4);
            const auto sum_at = [&](dstd::StringView key) {
                const std::int64_t at = row_of_text(r, key);
                REQUIRE(at >= 0);
                return r.column("s").data<std::int64_t>()[at];
            };
            CHECK(sum_at("1") == 10);
            CHECK(sum_at("2") == 20);
            CHECK(sum_at("\"a\"") == 1);
            CHECK(sum_at("\"1\"") == 2);
        }
    }
}

TEST_CASE("a numeric aggregate over numbers then text is refused") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<dstd::String> text{"a", "b"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::strings(text);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> iv{&i};
    const dstd::Vector<const Series*> sv{&s};
    auto st = dataframe::agg_new({AggSpec{AggOp::Sum, 0, "s"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, iv));
    const dstd::Result<void> sum = dataframe::agg_accumulate(*st, keys, sv);
    REQUIRE_FALSE(sum.has_value());
    CHECK(dstd::String(sum.error().message())
              .find("reduces a String column numerically") !=
          dstd::String::npos);
    // A count reads text: numbers and text meet as JSON text, as one column
    // of both holds them.
    auto a = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
    auto b = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*a, keys, iv));
    dftu_utils_test::ok(dataframe::agg_accumulate(*b, keys, sv));
    dataframe::agg_merge(*a, *b);
    dftu_utils_test::ok(dataframe::agg_check(*a));
    CHECK(
        dataframe::agg_finalize(*a, "k").column("n").data<std::int64_t>()[0] ==
        4);
    dftu_utils_test::ok(dataframe::agg_accumulate(*b, keys, iv));
    CHECK(
        dataframe::agg_finalize(*b, "k").column("n").data<std::int64_t>()[0] ==
        4);
    // A sum beside the count still refuses the text.
    auto c = dataframe::agg_new(
        {AggSpec{AggOp::CountValid, 0, "n"}, AggSpec{AggOp::Sum, 0, "s"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*c, keys, iv));
    CHECK_FALSE(dataframe::agg_accumulate(*c, keys, sv).has_value());
}

TEST_CASE("a value column with no value in one part takes the other's type") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<dstd::String> text{"/x", "/y"};
    const dstd::Vector<std::uint64_t> big{(std::uint64_t{1} << 63) + 5, 3};
    const Series k = Series::flat_i64(zero.data(), 2);
    // A part that lacks the column holds nulls under a placeholder type.
    const Series none = Series::nulls(TypeId::Int64, 2);
    const Series s = Series::strings(text);
    const Series u = Series::flat(TypeId::Uint64, big.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::CountValid, 0, "c"},
                                      AggSpec{AggOp::First, 0, "f"},
                                      AggSpec{AggOp::Last, 0, "l"}};
    const dstd::Vector<AggSpec> numeric{
        AggSpec{AggOp::CountValid, 0, "c"}, AggSpec{AggOp::First, 0, "f"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"}};
    for (const bool none_first : {true, false}) {
        CAPTURE(none_first);
        const dstd::Pair<const Series*, const Series*> n{&k, &none};
        const dstd::Pair<const Series*, const Series*> t{&k, &s};
        for (const DataFrame& r :
             both_ways(specs, none_first ? n : t, none_first ? t : n)) {
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("c").data<std::int64_t>()[0] == 2);
            REQUIRE(r.column("f").type() == TypeId::String);
            CHECK(r.column("f").string_at(0) == "/x");
            CHECK(r.column("l").string_at(0) == "/y");
        }
        const dstd::Pair<const Series*, const Series*> w{&k, &u};
        for (const DataFrame& r :
             both_ways(numeric, none_first ? n : w, none_first ? w : n)) {
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("c").data<std::int64_t>()[0] == 2);
            REQUIRE(r.column("f").type() == TypeId::Uint64);
            CHECK(r.column("f").data<std::uint64_t>()[0] == big[0]);
            REQUIRE(r.column("hi").type() == TypeId::Uint64);
            CHECK(r.column("hi").data<std::uint64_t>()[0] == big[0]);
            CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
        }
    }
}

TEST_CASE("a key column with no value in one part takes the other's type") {
    const dstd::Vector<dstd::String> text{"x", "x"};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series none = Series::nulls(TypeId::Int64, 2);
    const Series ks = Series::strings(text);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool none_first : {true, false}) {
        CAPTURE(none_first);
        const dstd::Pair<const Series*, const Series*> n{&none, &a1};
        const dstd::Pair<const Series*, const Series*> t{&ks, &a2};
        for (const DataFrame& r :
             both_ways(specs, none_first ? n : t, none_first ? t : n)) {
            REQUIRE(r.num_rows() == 2);
            const Series& key = r.column("k");
            REQUIRE(key.type() == TypeId::String);
            CHECK_FALSE(key.is_json());
            const std::int64_t x = key.is_null(0) ? 1 : 0;
            CHECK(key.is_null(1 - x));
            CHECK(key.string_at(x) == "x");
            CHECK(r.column("s").data<std::int64_t>()[x] == 3);
            CHECK(r.column("s").data<std::int64_t>()[1 - x] == 30);
        }
    }
}

TEST_CASE("an Int64 and a UInt64 column meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7, 9};
    const dstd::Vector<std::int64_t> minus{-1, 9};
    const dstd::Vector<std::uint64_t> large{past, 3};
    const dstd::Vector<std::uint64_t> small{5, 3};
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<dstd::String> read{"read", "read"};
    const Series kz = Series::flat_i64(zero.data(), 2);
    const Series ks = Series::strings(read);
    const Series i7 = Series::flat_i64(seven.data(), 2);
    const Series im = Series::flat_i64(minus.data(), 2);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 2);
    const Series us = Series::flat(TypeId::Uint64, small.data(), 2);
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::First, 0, "f"}, AggSpec{AggOp::Last, 0, "l"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"},
        AggSpec{AggOp::Sum, 0, "s"}};
    // Each (Int64 part, UInt64 part, the type they meet in).
    struct Case {
        const Series* i;
        const Series* u;
        TypeId want;
    };
    for (const Case& c :
         {Case{&i7, &ul, TypeId::Uint64}, Case{&im, &us, TypeId::Int64},
          Case{&im, &ul, TypeId::Float64}})
        for (const bool int_first : {true, false})
            for (const Series* k : {&kz, &ks}) {
                CAPTURE(type_name(c.want));
                CAPTURE(int_first);
                CAPTURE(k == &ks);
                const dstd::Pair<const Series*, const Series*> a{k, c.i};
                const dstd::Pair<const Series*, const Series*> b{k, c.u};
                for (const DataFrame& r :
                     both_ways(specs, int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    REQUIRE(r.column("f").type() == c.want);
                    REQUIRE(r.column("hi").type() == c.want);
                    const std::int64_t f = int_first
                                               ? c.i->data<std::int64_t>()[0]
                                               : c.u->data<std::int64_t>()[0];
                    const std::int64_t l = int_first
                                               ? c.u->data<std::int64_t>()[1]
                                               : c.i->data<std::int64_t>()[1];
                    if (c.want == TypeId::Uint64) {
                        CHECK(r.column("f").data<std::int64_t>()[0] == f);
                        CHECK(r.column("l").data<std::int64_t>()[0] == l);
                        CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                        CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
                        REQUIRE(r.column("s").type() == TypeId::Uint64);
                        CHECK(r.column("s").data<std::uint64_t>()[0] ==
                              past + 7 + 9 + 3);
                    } else if (c.want == TypeId::Int64) {
                        CHECK(r.column("f").data<std::int64_t>()[0] == f);
                        CHECK(r.column("l").data<std::int64_t>()[0] == l);
                        CHECK(r.column("hi").data<std::int64_t>()[0] == 9);
                        CHECK(r.column("lo").data<std::int64_t>()[0] == -1);
                        REQUIRE(r.column("s").type() == TypeId::Int64);
                        CHECK(r.column("s").data<std::int64_t>()[0] == 16);
                    }
                }
                // The light cells, which a state of these reducers alone keeps.
                for (const DataFrame& r :
                     both_ways({AggSpec{AggOp::Max, 0, "hi"},
                                AggSpec{AggOp::Min, 0, "lo"}},
                               int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    REQUIRE(r.column("hi").type() == c.want);
                    REQUIRE(r.column("lo").type() == c.want);
                    if (c.want == TypeId::Float64) {
                        CHECK(r.column("hi").data<double>()[0] ==
                              static_cast<double>(past));
                        CHECK(r.column("lo").data<double>()[0] == -1.0);
                    } else if (c.want == TypeId::Uint64) {
                        CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                        CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
                    } else {
                        CHECK(r.column("hi").data<std::int64_t>()[0] == 9);
                        CHECK(r.column("lo").data<std::int64_t>()[0] == -1);
                    }
                }
                // A max alone or a sum alone keeps no min, and a min alone no
                // max, so no cell shows the top bit; the type is still the
                // one the full cells give.
                const std::uint64_t top = c.want == TypeId::Int64 ? 9 : past;
                for (const DataFrame& r :
                     both_ways({AggSpec{AggOp::Max, 0, "hi"}},
                               int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    const Series& hi = r.column("hi");
                    REQUIRE(hi.type() == c.want);
                    if (hi.type() == TypeId::Float64)
                        CHECK(hi.data<double>()[0] == static_cast<double>(top));
                    else
                        CHECK(hi.data<std::uint64_t>()[0] == top);
                }
                for (const AggOp op : {AggOp::Sum, AggOp::Min})
                    for (const DataFrame& r :
                         both_ways({AggSpec{op, 0, "v"}}, int_first ? a : b,
                                   int_first ? b : a)) {
                        CAPTURE(static_cast<int>(op));
                        REQUIRE(r.num_rows() == 1);
                        REQUIRE(r.column("v").type() == c.want);
                    }
            }
    // A sum alone keeps neither, and a negative total must survive.
    const dstd::Vector<std::int64_t> mixed{-10, 1};
    const dstd::Vector<std::uint64_t> few{3, 2};
    const Series in = Series::flat_i64(mixed.data(), 2);
    const Series uf = Series::flat(TypeId::Uint64, few.data(), 2);
    for (const bool int_first : {true, false}) {
        CAPTURE(int_first);
        const dstd::Pair<const Series*, const Series*> a{&kz, &in};
        const dstd::Pair<const Series*, const Series*> b{&kz, &uf};
        for (const DataFrame& r :
             both_ways({AggSpec{AggOp::Sum, 0, "s"}}, int_first ? a : b,
                       int_first ? b : a)) {
            REQUIRE(r.num_rows() == 1);
            const Series& s = r.column("s");
            REQUIRE_FALSE(s.is_null(0));
            REQUIRE(s.type() == TypeId::Int64);
            CHECK(s.data<std::int64_t>()[0] == -4);
        }
    }
}

TEST_CASE("an Int64 and a UInt64 key column meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7};
    const dstd::Vector<std::int64_t> minus{-1};
    const dstd::Vector<std::uint64_t> large{past};
    const dstd::Vector<std::uint64_t> small{5};
    const dstd::Vector<std::int64_t> one{1};
    const dstd::Vector<std::int64_t> two{2};
    const Series i7 = Series::flat_i64(seven.data(), 1);
    const Series im = Series::flat_i64(minus.data(), 1);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 1);
    const Series us = Series::flat(TypeId::Uint64, small.data(), 1);
    const Series v1 = Series::flat_i64(one.data(), 1);
    const Series v2 = Series::flat_i64(two.data(), 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    struct Case {
        const Series* i;
        const Series* u;
        TypeId want;
    };
    for (const Case& c :
         {Case{&i7, &ul, TypeId::Uint64}, Case{&im, &us, TypeId::Int64}})
        for (const bool int_first : {true, false}) {
            CAPTURE(type_name(c.want));
            CAPTURE(int_first);
            const dstd::Pair<const Series*, const Series*> a{c.i, &v1};
            const dstd::Pair<const Series*, const Series*> b{c.u, &v2};
            for (const DataFrame& r :
                 both_ways(specs, int_first ? a : b, int_first ? b : a)) {
                REQUIRE(r.num_rows() == 2);
                const Series& key = r.column("k");
                REQUIRE(key.type() == c.want);
                const std::int64_t at_i =
                    key.data<std::int64_t>()[0] == c.i->data<std::int64_t>()[0]
                        ? 0
                        : 1;
                CHECK(key.data<std::int64_t>()[at_i] ==
                      c.i->data<std::int64_t>()[0]);
                CHECK(key.data<std::int64_t>()[1 - at_i] ==
                      c.u->data<std::int64_t>()[0]);
                CHECK(r.column("s").data<std::int64_t>()[at_i] == 1);
                CHECK(r.column("s").data<std::int64_t>()[1 - at_i] == 2);
            }
        }
}

TEST_CASE("a seeded text key meets an integer key as text") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    const auto seeded = [&] {
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        FieldStat f;
        f.add(std::uint64_t{10});
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        for (const char* key : {"7", "8"})
            dataframe::agg_seed_group(
                *st, dftu_utils_test::span_of<dstd::String>({key}), {}, 1,
                values);
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    const auto rows = [&](TypeId type) {
        const std::int64_t k[3] = {7, 9, 0};
        const std::uint64_t v[3] = {1, 2, 3};
        const std::uint8_t valid = 0b011;
        const Series key = Series::flat(type, k, 3, &valid);
        const Series value = Series::flat(TypeId::Uint64, v, 3);
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(dataframe::agg_accumulate(
            *st, dftu_utils_test::span_of<const Series*>({&key}),
            dftu_utils_test::span_of<const Series*>({&value}), 0, 3));
        return st;
    };
    for (const TypeId type : {TypeId::Int64, TypeId::Uint64})
        for (const bool seeded_first : {true, false})
            for (const bool many : {false, true}) {
                CAPTURE(seeded_first);
                CAPTURE(many);
                auto a = seeded_first ? seeded() : rows(type);
                auto b = seeded_first ? rows(type) : seeded();
                if (many) {
                    dstd::Vector<dataframe::AggStatePtr> parts;
                    parts.push_back(std::move(a));
                    parts.push_back(std::move(b));
                    a = dataframe::agg_merge_many(parts);
                } else {
                    dataframe::agg_merge(*a, *b);
                }
                dftu_utils_test::ok(dataframe::agg_check(*a));
                const DataFrame r = dataframe::agg_finalize(*a, "k");
                REQUIRE(r.num_rows() == 4);
                dstd::Map<dstd::String, double> sums;
                const Series total = r.columns[1].cast(TypeId::Float64);
                for (std::int64_t i = 0; i < 4; ++i)
                    sums[r.columns[0].is_null(i)
                             ? dstd::String("null")
                             : dstd::String(r.columns[0].string_at(i))] =
                        total.data<double>()[i];
                CHECK(sums == dstd::Map<dstd::String, double>{
                                  {"7", 11}, {"8", 10}, {"9", 2}, {"null", 3}});
            }
}

TEST_CASE("three partials with seeded and integer keys merge in any order") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    const auto seeded = [&] {
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        FieldStat f;
        f.add(std::uint64_t{10});
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"7"}), {}, 1, values);
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    const auto rows = [&] {
        const std::int64_t k[1] = {7};
        const std::uint64_t v[1] = {1};
        const Series key = Series::flat(TypeId::Int64, k, 1);
        const Series value = Series::flat(TypeId::Uint64, v, 1);
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(dataframe::agg_accumulate(
            *st, dftu_utils_test::span_of<const Series*>({&key}),
            dftu_utils_test::span_of<const Series*>({&value}), 0, 1));
        return st;
    };
    // Bit i of `kinds` tells whether partial i is a seeded one.
    for (int kinds = 1; kinds < 7; ++kinds)
        for (const bool many : {false, true})
            for (const bool wire : {false, true}) {
                CAPTURE(kinds);
                CAPTURE(many);
                CAPTURE(wire);
                dstd::Vector<dataframe::AggStatePtr> parts;
                double want = 0;
                for (int i = 0; i < 3; ++i) {
                    const bool seed = ((kinds >> i) & 1) != 0;
                    parts.push_back(seed ? seeded() : rows());
                    want += seed ? 10 : 1;
                }
                dataframe::AggStatePtr all;
                if (many) {
                    all = dataframe::agg_merge_many(parts);
                } else {
                    all = std::move(parts[0]);
                    dataframe::agg_merge(*all, *parts[1]);
                    if (wire)
                        all = dftu_utils_test::ok(dataframe::agg_deserialize(
                            dataframe::agg_serialize(*all)));
                    dataframe::agg_merge(*all, *parts[2]);
                }
                dftu_utils_test::ok(dataframe::agg_check(*all));
                const DataFrame r = dataframe::agg_finalize(*all, "k");
                REQUIRE(r.num_rows() == 1);
                CHECK(r.columns[0].string_at(0) == "7");
                CHECK(r.columns[1].cast(TypeId::Float64).data<double>()[0] ==
                      want);
            }
}

TEST_CASE("agg_regroup cuts a seeded bucket past int64") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    auto st = dataframe::agg_new(specs);
    dataframe::agg_seed_begin(*st, 1);
    FieldStat f;
    f.add(std::uint64_t{1});
    const dstd::Vector<dataframe::AggSeedValue> values{
        dataframe::AggSeedValue{0, f, nullptr}};
    for (const char* key : {"9223372036854776500", "9223372036854776900",
                            "18446744073709551000", "1500", "-1500"})
        dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({key}), {}, 1, values);
    dataframe::agg_seed_finalize(*st);
    const std::int32_t keep = 0;
    const auto coarse = dataframe::agg_regroup(
        *st, dstd::Span<const std::int32_t>(&keep, 1), 1000);
    const DataFrame r = dataframe::agg_finalize(*coarse, "k");
    dstd::Map<dstd::String, double> sums;
    const Series total = r.columns[1].cast(TypeId::Float64);
    for (std::int64_t i = 0; i < r.num_rows(); ++i)
        sums[dstd::String(r.columns[0].string_at(i))] = total.data<double>()[i];
    CHECK(sums == dstd::Map<dstd::String, double>{{"9223372036854776000", 2},
                                                  {"18446744073709551000", 1},
                                                  {"1000", 1},
                                                  {"-1000", 1}});
}

TEST_CASE("a lost spread stays lost when the values turn into floats") {
    const FieldStat totals = FieldStat::totals(2, 14, 6, 8);
    FieldStat one;
    one.add(8.0);
    for (const bool totals_first : {true, false}) {
        CAPTURE(totals_first);
        FieldStat s = totals_first ? totals : one;
        s.merge(totals_first ? one : totals);
        CHECK(s.domain == dataframe::FieldStatDomain::F64);
        CHECK(s.spread_lost());
        CHECK(s.n == 3);
        CHECK(s.total() == 22.0);

        const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Std, 0, "sd"},
                                          AggSpec{AggOp::Mean, 0, "m"}};
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, s, nullptr}};
        dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 3, values);
        dataframe::agg_seed_finalize(*st);
        const auto read = dftu_utils_test::ok(
            dataframe::agg_deserialize(dataframe::agg_serialize(*st)));
        const DataFrame r = dataframe::agg_finalize(*read, "k");
        CHECK(r.column("sd").is_null(0));
        CHECK(r.column("m").data<double>()[0] == 22.0 / 3);
    }
}

TEST_CASE("seeded Int64 and UInt64 partials meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::Min, 0, "lo"},
                                      AggSpec{AggOp::Sum, 0, "s"}};
    // A partial as the view's fold seeds it: one group, one value twice.
    const auto seeded = [&](auto v) {
        FieldStat f;
        f.add(v);
        f.add(v);
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 2, values);
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    for (const bool int_first : {true, false})
        for (const bool negative : {false, true}) {
            CAPTURE(int_first);
            CAPTURE(negative);
            const std::int64_t i = negative ? -1 : 7;
            for (const bool many : {false, true}) {
                auto a = int_first ? seeded(i) : seeded(past);
                auto b = int_first ? seeded(past) : seeded(i);
                DataFrame r;
                if (many) {
                    dstd::Vector<dataframe::AggStatePtr> parts;
                    parts.push_back(std::move(a));
                    parts.push_back(std::move(b));
                    auto m = dataframe::agg_merge_many(parts);
                    dftu_utils_test::ok(dataframe::agg_check(*m));
                    r = dataframe::agg_finalize(*m, "k");
                } else {
                    dataframe::agg_merge(*a, *b);
                    dftu_utils_test::ok(dataframe::agg_check(*a));
                    r = dataframe::agg_finalize(*a, "k");
                }
                REQUIRE(r.num_rows() == 1);
                if (negative) {
                    REQUIRE(r.column("hi").type() == TypeId::Float64);
                    CHECK(r.column("hi").data<double>()[0] ==
                          static_cast<double>(past));
                    CHECK(r.column("lo").data<double>()[0] == -1.0);
                } else {
                    REQUIRE(r.column("hi").type() == TypeId::Uint64);
                    CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                    CHECK(r.column("lo").data<std::uint64_t>()[0] == 7);
                }
            }
        }
}

TEST_CASE("agg_merge leaves the partial it reads as it was") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<double> fk{1.0, 2.5};
    const dstd::Vector<std::int64_t> iv{1, 2};
    const dstd::Vector<double> fv{0.5, 1.5};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series vi = Series::flat_i64(iv.data(), 2);
    const Series vf = Series::flat_f64(fv.data(), 2);
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"}, AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"}, AggSpec{AggOp::First, 0, "f"},
        AggSpec{AggOp::Last, 0, "l"}};
    for (const auto* specs : {&light, &full}) {
        CAPTURE(specs == &full);
        const dstd::Pair<const Series*, const Series*> ints[] = {{&ki, &vi}};
        const dstd::Pair<const Series*, const Series*> reals[] = {{&kf, &vf}};
        auto a = fed(*specs, ints);
        auto b = fed(*specs, reals);
        const DataFrame before = dataframe::agg_finalize(*a, "k");
        dataframe::agg_merge(*b, *a);
        dftu_utils_test::ok(dataframe::agg_check(*b));
        const DataFrame after = dataframe::agg_finalize(*a, "k");
        REQUIRE(after.num_rows() == before.num_rows());
        REQUIRE(after.num_columns() == before.num_columns());
        for (std::size_t c = 0; c < before.num_columns(); ++c) {
            CAPTURE(c);
            const Series& x = before.columns[c];
            const Series& y = after.columns[c];
            REQUIRE(y.type() == x.type());
            REQUIRE(x.type() == TypeId::Int64);
            for (std::int64_t i = 0; i < x.length(); ++i)
                CHECK(y.data<std::int64_t>()[i] == x.data<std::int64_t>()[i]);
        }
        const DataFrame merged = dataframe::agg_finalize(*b, "k");
        REQUIRE(merged.num_rows() == 3);
        REQUIRE(merged.column("s").type() == TypeId::Float64);
        CHECK(merged.column("s").data<double>()[row_of_f64(merged, 1.0)] ==
              1.5);
    }
}

TEST_CASE("an integer key past 2^53 meets a float key as a reader rounds it") {
    constexpr std::int64_t E = std::int64_t{1} << 53;
    const dstd::Vector<double> fk{2.5, static_cast<double>(E)};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series a1 = Series::flat_i64(v1.data(), 1);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    // 2^53 is a float; 2^53 + 1 rounds to it, as one file of both reads.
    for (const std::int64_t big : {E, E + 1, -E}) {
        const dstd::Vector<std::int64_t> ik{big};
        const Series ki = Series::flat_i64(ik.data(), 1);
        for (const bool ints_first : {true, false}) {
            const dstd::Pair<const Series*, const Series*> i{&ki, &a1};
            const dstd::Pair<const Series*, const Series*> f{&kf, &a2};
            for (const DataFrame& r :
                 both_ways(specs, ints_first ? i : f, ints_first ? f : i)) {
                CAPTURE(big);
                CAPTURE(ints_first);
                REQUIRE(r.column("k").type() == TypeId::Float64);
                const std::int64_t half = row_of_f64(r, 2.5);
                const std::int64_t at = row_of_f64(r, static_cast<double>(E));
                REQUIRE(half >= 0);
                REQUIRE(at >= 0);
                CHECK(r.column("s").data<std::int64_t>()[half] == 1);
                if (big == -E) {
                    REQUIRE(r.num_rows() == 3);
                    CHECK(r.column("s").data<std::int64_t>()[at] == 2);
                    CHECK(r.column("s").data<std::int64_t>()[row_of_f64(
                              r, -static_cast<double>(E))] == 10);
                } else {
                    REQUIRE(r.num_rows() == 2);
                    CHECK(r.column("s").data<std::int64_t>()[at] == 12);
                }
            }
        }
    }
    // Two integer groups that round to one float are refused, not joined.
    const dstd::Vector<std::int64_t> two{E, E + 1};
    const Series k2 = Series::flat_i64(two.data(), 2);
    auto st = dataframe::agg_new(specs, {});
    dftu_utils_test::ok(
        dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&k2},
                                  dstd::Vector<const Series*>{&a2}));
    CHECK_FALSE(dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&kf},
                                          dstd::Vector<const Series*>{&a2}));
}

TEST_CASE("a text count meets numbers as JSON text through serialize") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<dstd::String> text{"a", "b"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::strings(text);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> iv{&i};
    const dstd::Vector<const Series*> sv{&s};
    for (const bool compact : {false, true}) {
        CAPTURE(compact);
        auto st = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, sv));
        auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
            dataframe::agg_serialize(*st, compact), compact));
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, iv));
        dftu_utils_test::ok(dataframe::agg_accumulate(*back, keys, iv));
        dftu_utils_test::ok(dataframe::agg_accumulate(*back, keys, sv));
        CHECK(dataframe::agg_finalize(*st, "k")
                  .column("n")
                  .data<std::int64_t>()[0] == 4);
        CHECK(dataframe::agg_finalize(*back, "k")
                  .column("n")
                  .data<std::int64_t>()[0] == 6);
    }
}

TEST_CASE("arg_max and arg_min compare integers and floats by value") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 3.5};
    const dstd::Vector<std::int64_t> signs{-1, 5};
    const dstd::Vector<std::uint64_t> bigs{(std::uint64_t{1} << 63) + 1, 3};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series s = Series::flat_i64(signs.data(), 2);
    const Series u = Series::flat(TypeId::Uint64, bigs.data(), 2);
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::ArgMaxPos, 0, "hi"}, AggSpec{AggOp::ArgMinPos, 0, "lo"},
        AggSpec{AggOp::ArgMax, 0, "top", 0.0, 0},
        AggSpec{AggOp::ArgMin, 0, "bottom", 0.0, 0}};
    struct Case {
        const Series* a;
        const Series* b;
        std::int64_t hi;
        std::int64_t lo;
    };
    for (const Case& c : {Case{&i, &f, 3, 2}, Case{&f, &i, 1, 0},
                          Case{&s, &u, 2, 0}, Case{&u, &s, 0, 2}}) {
        for (const DataFrame& r : both_ways(specs, {&k, c.a}, {&k, c.b})) {
            CAPTURE(c.hi);
            CAPTURE(c.lo);
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("hi").data<std::int64_t>()[0] == c.hi);
            CHECK(r.column("lo").data<std::int64_t>()[0] == c.lo);
            if (c.a == &i || c.a == &f) {
                CHECK(r.column("top").string_at(0) == "3.500000");
                CHECK(r.column("bottom").string_at(0) == "0.500000");
            }
        }
    }
}

TEST_CASE("a merge refuses a text field from either side") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 1.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // A first or a last keeps the text flag on the wire.
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::First, 0, "f"}};
    const dstd::Pair<const Series*, const Series*> numbers[] = {{&k, &i}};
    const dstd::Pair<const Series*, const Series*> texts[] = {{&k, &f}};
    for (const bool many : {false, true}) {
        CAPTURE(many);
        auto a = fed(specs, numbers);
        auto b = fed(specs, texts);
        // A blob from outside can say text for a field of any type.
        b->field_is_str[0] = 1;
        if (!many) {
            dataframe::agg_merge(*a, *b);
            CHECK_FALSE(dataframe::agg_check(*a).has_value());
            continue;
        }
        dstd::Vector<dataframe::AggStatePtr> parts;
        parts.push_back(std::move(a));
        parts.push_back(std::move(b));
        auto merged = dataframe::agg_merge_many(parts);
        CHECK_FALSE(dataframe::agg_check(*merged).has_value());
    }
}

TEST_CASE("a widened state merges the same after serialize") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> one{1, 1};
    const dstd::Vector<double> halves{0.5, 2.5};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<std::int64_t> signs{-1, 5};
    const dstd::Vector<double> reals{0.5, 1.5};
    const dstd::Vector<std::uint64_t> smalls{3, 4};
    const dstd::Vector<std::uint64_t> bigs{(std::uint64_t{1} << 63) + 1, 3};
    const dstd::Vector<std::int64_t> more{7, 8};
    const Series k0 = Series::flat_i64(zero.data(), 2);
    const Series k1 = Series::flat_i64(one.data(), 2);
    const Series kf = Series::flat_f64(halves.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::flat_i64(signs.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series us = Series::flat(TypeId::Uint64, smalls.data(), 2);
    const Series ub = Series::flat(TypeId::Uint64, bigs.data(), 2);
    const Series m = Series::flat_i64(more.data(), 2);
    using Part = dstd::Pair<const Series*, const Series*>;
    // Values int then float, signed then unsigned and back, keys int then
    // float.
    const Part cases[][2] = {{{&k0, &i}, {&k0, &f}},
                             {{&k0, &s}, {&k0, &us}},
                             {{&k0, &ub}, {&k0, &i}},
                             {{&k0, &i}, {&kf, &i}}};
    const Part tail[] = {{&k1, &m}, {&k0, &f}};
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"},       AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"},      AggSpec{AggOp::Mean, 0, "avg"},
        AggSpec{AggOp::First, 0, "f"},     AggSpec{AggOp::Last, 0, "l"},
        AggSpec{AggOp::ArgMaxPos, 0, "ap"}};
    const auto same = [](const DataFrame& got, const DataFrame& want) {
        for_each_column_pair(got, want,
                             [](std::size_t c, dstd::Span<const Series> x,
                                dstd::Span<const Series> y) {
                                 CAPTURE(c);
                                 REQUIRE(x[0].type() == y[0].type());
                                 check_same_cells(x[0], y[0]);
                             });
    };
    for (const auto* specs : {&light, &full})
        for (std::size_t n = 0; n < std::size(cases); ++n)
            for (const bool by_merge : {false, true})
                for (const bool compact : {false, true}) {
                    CAPTURE(specs == &full);
                    CAPTURE(n);
                    CAPTURE(by_merge);
                    CAPTURE(compact);
                    // Two partials of rows [base, base + 4) and the copy of
                    // the widened one the wire gives.
                    const auto widened = [&](std::int64_t base) {
                        if (!by_merge) return fed(*specs, cases[n], base);
                        auto w = fed(*specs,
                                     dstd::Span<const Part>(cases[n], 1), base);
                        auto b =
                            fed(*specs, dstd::Span<const Part>(cases[n] + 1, 1),
                                base + 2);
                        dataframe::agg_merge(*w, *b);
                        dftu_utils_test::ok(dataframe::agg_check(*w));
                        return w;
                    };
                    const auto wired = [&](std::int64_t base) {
                        return dftu_utils_test::ok(dataframe::agg_deserialize(
                            dataframe::agg_serialize(*widened(base), compact),
                            compact));
                    };
                    const auto merged = [](dataframe::AggStatePtr into,
                                           dataframe::AggStatePtr other) {
                        dataframe::agg_merge(*into, *other);
                        dftu_utils_test::ok(dataframe::agg_check(*into));
                        return dataframe::agg_finalize(*into, "k");
                    };
                    same(merged(wired(0), fed(*specs, tail, 4)),
                         merged(widened(0), fed(*specs, tail, 4)));
                    same(merged(fed(*specs, tail), wired(4)),
                         merged(fed(*specs, tail), widened(4)));
                }
}

TEST_CASE("a value set counts values equal after widening once") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{1.0, 2.0};
    const dstd::Vector<dstd::StringView> words{"1", "2"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series s = Series::strings(dstd::Span<const dstd::StringView>(words));
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Distinct, 0, "n"},
                                      AggSpec{AggOp::SetUnion, 0, "u"},
                                      AggSpec{AggOp::Sample, 0, "s"}};
    struct Case {
        const Series* a;
        const Series* b;
        std::int64_t n;
        const char* u;
    };
    // An integer meets a float as a float; text meets a number as JSON text.
    for (const Case& c : {Case{&i, &f, 2,
                               "1\x1e"
                               "2"},
                          Case{&f, &i, 2,
                               "1\x1e"
                               "2"},
                          Case{&i, &s, 4,
                               "\"1\"\x1e\"2\"\x1e"
                               "1\x1e"
                               "2"},
                          Case{&s, &i, 4,
                               "\"1\"\x1e\"2\"\x1e"
                               "1\x1e"
                               "2"}}) {
        for (const DataFrame& r : both_ways(specs, {&k, c.a}, {&k, c.b})) {
            CAPTURE(c.n);
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("n").data<std::int64_t>()[0] == c.n);
            CHECK(r.column("u").string_at(0) == c.u);
        }
    }
}

TEST_CASE("a part of a type a bitwise op refuses fails every merge") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{1.5, 2.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // A part of nulls only, as a JSON read types it.
    const Series none = Series::nulls(TypeId::Int64, 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::BitwiseOr, 0, "o"}};
    for (const bool bad : {true, false}) {
        CAPTURE(bad);
        const Series* other = bad ? &f : &none;
        for (const bool other_first : {false, true}) {
            CAPTURE(other_first);
            const dstd::Pair<const Series*, const Series*> one[] = {{&k, &i}};
            const dstd::Pair<const Series*, const Series*> two[] = {
                {&k, other}};
            const auto first = [&] {
                return fed(specs, other_first ? two : one);
            };
            const auto second = [&] {
                return fed(specs, other_first ? one : two);
            };
            const dstd::Pair<const Series*, const Series*> both[] = {
                other_first ? two[0] : one[0], other_first ? one[0] : two[0]};
            auto serial = fed(specs, both);
            auto merged = first();
            dataframe::agg_merge(*merged, *second());
            dstd::Vector<dataframe::AggStatePtr> parts;
            parts.push_back(first());
            parts.push_back(second());
            auto many = dataframe::agg_merge_many(parts);
            for (dataframe::AggState* st :
                 {serial.get(), merged.get(), many.get()}) {
                CHECK(dataframe::agg_check(*st).has_value() == !bad);
                if (bad) continue;
                const DataFrame r = dataframe::agg_finalize(*st, "k");
                CHECK(r.column("o").data<std::int64_t>()[0] == 3);
            }
        }
    }
}

TEST_CASE("partials of Int64 and UInt64 keys meet in one domain in any order") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7};
    const dstd::Vector<std::int64_t> minus{-1};
    const dstd::Vector<std::uint64_t> large{past};
    const Series i7 = Series::flat_i64(seven.data(), 1);
    const Series im = Series::flat_i64(minus.data(), 1);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 1);
    const dstd::Vector<std::int64_t> zero{0};
    const Series kz = Series::flat_i64(zero.data(), 1);
    dstd::Vector<int> order{0, 1, 2};
    do {
        CAPTURE(order[0]);
        CAPTURE(order[1]);
        const Series* col[3] = {&i7, &ul, &im};
        // Keyed by the values, and one group over them as a field.
        dstd::Vector<dataframe::AggStatePtr> keyed, field;
        for (const int o : order) {
            const dstd::Pair<const Series*, const Series*> kp[] = {
                {col[o], col[o]}};
            keyed.push_back(fed({AggSpec{AggOp::Count, 0, "n"}}, kp));
            const dstd::Pair<const Series*, const Series*> fp[] = {
                {&kz, col[o]}};
            field.push_back(fed(
                {AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"}},
                fp));
        }
        auto keys = dataframe::agg_merge_many(keyed);
        dftu_utils_test::ok(dataframe::agg_check(*keys));
        const DataFrame r = dataframe::agg_finalize(*keys, "k");
        REQUIRE(r.num_rows() == 3);
        REQUIRE(r.column("k").type() == TypeId::Float64);
        dstd::Vector<double> got(r.column("k").data<double>(),
                                 r.column("k").data<double>() + 3);
        std::sort(got.begin(), got.end());
        CHECK(got[0] == -1.0);
        CHECK(got[1] == 7.0);
        CHECK(got[2] == static_cast<double>(past));
        auto one = dataframe::agg_merge_many(field);
        dftu_utils_test::ok(dataframe::agg_check(*one));
        const DataFrame f = dataframe::agg_finalize(*one, "k");
        REQUIRE(f.column("hi").type() == TypeId::Float64);
        CHECK(f.column("hi").data<double>()[0] == static_cast<double>(past));
        CHECK(f.column("lo").data<double>()[0] == -1.0);
    } while (std::next_permutation(order.begin(), order.end()));
}

TEST_CASE("a merge that widens leaves its source as it was") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 3.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::Min, 0, "lo"}};
    const dstd::Pair<const Series*, const Series*> ip[] = {{&k, &i}};
    const dstd::Pair<const Series*, const Series*> fp[] = {{&k, &f}};
    auto source = fed(specs, ip);
    REQUIRE(source->light_on);
    const dstd::String before = dataframe::agg_serialize(*source);
    REQUIRE(source->light_on);
    auto into = fed(specs, fp);
    dataframe::agg_merge(*into, *source);
    CHECK(source->light_on);
    CHECK(dataframe::agg_serialize(*source) == before);
    const DataFrame r = dataframe::agg_finalize(*into, "k");
    CHECK(r.column("hi").data<double>()[0] == 3.5);
    CHECK(r.column("lo").data<double>()[0] == 0.5);
}

TEST_CASE("arg_max reads exact values when a sibling widens its column") {
    const std::int64_t two53 = std::int64_t{1} << 53;
    const dstd::Vector<std::int64_t> zero{0};
    const dstd::Vector<double> low{static_cast<double>(two53)};
    const dstd::Vector<std::int64_t> high{two53 + 1};
    const Series k = Series::flat_i64(zero.data(), 1);
    const Series f = Series::flat_f64(low.data(), 1);
    const Series i = Series::flat_i64(high.data(), 1);
    for (const bool with_sum : {false, true}) {
        CAPTURE(with_sum);
        dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMaxPos, 0, "am"}};
        if (with_sum) specs.push_back(AggSpec{AggOp::Sum, 0, "s"});
        for (const DataFrame& r : both_ways(specs, {&k, &f}, {&k, &i}))
            CHECK(r.column("am").data<std::int64_t>()[0] == 1);
    }
}

TEST_CASE("a part of nulls only takes the type of a temporal partner") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{4, 5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series none = Series::nulls(TypeId::Timestamp, 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::First, 0, "f"}};
    for (const bool null_first : {true, false}) {
        CAPTURE(null_first);
        const dstd::Pair<const Series*, const Series*> a{&k, &none};
        const dstd::Pair<const Series*, const Series*> b{&k, &i};
        for (const DataFrame& r :
             both_ways(specs, null_first ? a : b, null_first ? b : a)) {
            REQUIRE(r.num_rows() == 1);
            REQUIRE(r.column("f").type() == TypeId::Int64);
            CHECK(r.column("f").data<std::int64_t>()[0] == 4);
        }
    }
}

TEST_CASE("arg_max, first and last pick by row id in any merge order") {
    const dstd::Vector<std::int64_t> zero{0};
    const dstd::Vector<std::int64_t> tie{5};
    const dstd::Vector<std::int64_t> early{10};
    const dstd::Vector<std::int64_t> late{20};
    const Series k = Series::flat_i64(zero.data(), 1);
    const Series by = Series::flat_i64(tie.data(), 1);
    const Series a = Series::flat_i64(early.data(), 1);
    const Series b = Series::flat_i64(late.data(), 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMax, 1, "hi", 0.0, 0},
                                      AggSpec{AggOp::ArgMin, 1, "lo", 0.0, 0},
                                      AggSpec{AggOp::First, 1, "f"},
                                      AggSpec{AggOp::Last, 1, "l"}};
    const std::int64_t later = std::int64_t{1} << 40;
    // A state fed `value` as row `row`.
    auto part = [&](const Series& value, std::int64_t row,
                    dataframe::AggState* into = nullptr) {
        auto st = into ? nullptr : dataframe::agg_new(specs, {});
        dataframe::AggState& s = into ? *into : *st;
        dataframe::agg_set_row_base(s, row);
        const dstd::Vector<const Series*> keys{&k};
        const dstd::Vector<const Series*> values{&by, &value};
        dftu_utils_test::ok(dataframe::agg_accumulate(s, keys, values));
        return st;
    };
    auto expect = [](const dataframe::AggState& st) {
        dftu_utils_test::ok(dataframe::agg_check(st));
        const DataFrame r = dataframe::agg_finalize(st, "k");
        REQUIRE(r.num_rows() == 1);
        CHECK(r.column("hi").string_at(0) == "10");
        CHECK(r.column("lo").string_at(0) == "10");
        CHECK(r.column("f").data<std::int64_t>()[0] == 10);
        CHECK(r.column("l").data<std::int64_t>()[0] == 20);
    };
    SUBCASE("one state sees the later row first") {
        auto st = part(b, later);
        part(a, 0, st.get());
        expect(*st);
    }
    SUBCASE("a merge in either order") {
        for (const bool late_first : {true, false}) {
            CAPTURE(late_first);
            auto x = part(late_first ? b : a, late_first ? later : 0);
            auto y = part(late_first ? a : b, late_first ? 0 : later);
            auto copy =
                dataframe::agg_deserialize(dataframe::agg_serialize(*y));
            REQUIRE(copy.has_value());
            dataframe::agg_merge(*x, **copy);
            expect(*x);
        }
    }
    SUBCASE("merge_many with the later part first") {
        dstd::Vector<dataframe::AggStatePtr> parts;
        parts.push_back(part(b, later));
        parts.push_back(part(a, 0));
        auto many = dataframe::agg_merge_many(parts);
        expect(*many);
    }
}

namespace {

// A state of one group holding one Float64 cell, as the partial of a morsel
// of one row.
dataframe::AggStatePtr one_float_state(double x) {
    const std::int64_t k = 0;
    const Series key = Series::flat_i64(&k, 1);
    const Series v = Series::flat_f64(&x, 1);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&v};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    return dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
}

double sum_of(const dataframe::AggState& st) {
    return dataframe::agg_finalize(st, "k").column("s").data<double>()[0];
}

double mean_of(const dataframe::AggState& st) {
    return dataframe::agg_finalize(st, "k").column("m").data<double>()[0];
}

}  // namespace

TEST_CASE("merged float partials that pass the largest double keep the sum") {
    constexpr double M = 1e308;
    auto st = one_float_state(M);
    dataframe::agg_merge(*st, *one_float_state(M));
    CHECK(std::isinf(sum_of(*st)));
    CHECK(mean_of(*st) == M);

    // The wide sum survives the wire, in both formats.
    for (const bool compact : {false, true}) {
        auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
            dataframe::agg_serialize(*st, compact), compact));
        CHECK(std::isinf(sum_of(*back)));
        CHECK(mean_of(*back) == M);
        dataframe::agg_merge(*back, *one_float_state(-M));
        CHECK(sum_of(*back) == M);
        dataframe::agg_merge(*back, *one_float_state(-M));
        CHECK(sum_of(*back) == 0.0);
        dataframe::agg_merge(*back, *one_float_state(5e-324));
        CHECK(sum_of(*back) == 5e-324);
    }

    dataframe::agg_merge(*st, *one_float_state(-M));
    CHECK(sum_of(*st) == M);
    dataframe::agg_merge(*st, *one_float_state(-M));
    CHECK(sum_of(*st) == 0.0);
    CHECK(mean_of(*st) == 0.0);
}

TEST_CASE(
    "a light state finalizes sum, min, max and mean as its settled form") {
    // Groups 0 to 3 over rows with negatives, a value past 2^63, a NaN, a -0.0
    // and nulls; group 3 holds no value of any column. With `wrap`, group 4
    // wraps an Int64 sum, which the light state keeps in a side table.
    constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
    for (const bool wrap : {false, true}) {
        CAPTURE(wrap);
        dstd::Vector<std::int64_t> k{0, 0, 0, 1, 1, 2, 2, 2, 3};
        dstd::Vector<std::int64_t> a{-5, 7, 3, 9, -2, 0, 4, -8, 0};
        dstd::Vector<std::uint64_t> u{1, std::uint64_t{1} << 63,       7, 0, 5,
                                      6, (std::uint64_t{1} << 63) + 5, 2, 0};
        dstd::Vector<double> b{1.5,  std::nan(""), -0.0, 2.5, 0.25,
                               -4.0, 8.0,          0.5,  0.0};
        if (wrap) {
            for (const std::int64_t i : {0, 1}) {
                k.push_back(4);
                a.push_back(i == 0 ? BIG : 5);
                u.push_back(static_cast<std::uint64_t>(i + 1));
                b.push_back(1.0 + static_cast<double>(i));
            }
        }
        // Row 3 (group 1) and row 8 (group 3) are null in every value column.
        const std::uint8_t valid[2] = {0xF7, 0x06};
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series va = Series::flat_i64(a.data(), n, valid);
        const Series vu = Series::flat(TypeId::Uint64, u.data(), n, valid);
        const Series vb = Series::flat_f64(b.data(), n, valid);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&va, &vu, &vb};
        dstd::Vector<AggSpec> specs;
        for (std::int32_t c = 0; c < 3; ++c)
            for (const AggOp op : {AggOp::Sum, AggOp::Min, AggOp::Max,
                                   AggOp::Mean, AggOp::CountValid})
                specs.push_back(
                    AggSpec{op, c, dstd::fmt<"c{}_{}">(c, specs.size())});
        auto st = dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
        REQUIRE(st->light_on);
        CHECK(st->light_carry.empty() == !wrap);
        dataframe::agg_sort_groups(*st);
        const DataFrame light = dataframe::agg_finalize(*st, "k");
        st->settle_light();
        REQUIRE_FALSE(st->light_on);
        const DataFrame settled = dataframe::agg_finalize(*st, "k");
        REQUIRE(light.names == settled.names);
        REQUIRE(light.num_rows() == (wrap ? 5 : 4));
        const auto bits_at = [](const Series& c, std::int64_t r) {
            if (c.type() == TypeId::Float64)
                return std::bit_cast<std::uint64_t>(c.data<double>()[r]);
            if (c.type() == TypeId::Uint64) return c.data<std::uint64_t>()[r];
            return std::bit_cast<std::uint64_t>(c.data<std::int64_t>()[r]);
        };
        for (const dstd::SharedString& name : light.names) {
            const Series x = light.column(name);
            const Series y = settled.column(name);
            CAPTURE(name.view());
            REQUIRE(x.type() == y.type());
            for (std::int64_t r = 0; r < light.num_rows(); ++r) {
                CAPTURE(r);
                REQUIRE(x.is_null(r) == y.is_null(r));
                if (!x.is_null(r)) CHECK(bits_at(x, r) == bits_at(y, r));
            }
        }
        // The values group 0 and the empty group 3 hold.
        CHECK(light.column("c0_0").data<std::int64_t>()[0] == 5);
        CHECK(light.column("c0_1").data<std::int64_t>()[0] == -5);
        CHECK(light.column("c0_2").data<std::int64_t>()[0] == 7);
        CHECK(light.column("c1_7").data<std::uint64_t>()[0] ==
              (std::uint64_t{1} << 63));
        CHECK(light.column("c0_0").data<std::int64_t>()[3] == 0);
        CHECK(light.column("c0_1").is_null(3));
        CHECK(light.column("c2_13").is_null(3));
    }
}

TEST_CASE("agg_overlap is the share of a partial's groups that another holds") {
    const auto state = [](std::int64_t from, std::int64_t to) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> x;
        for (std::int64_t i = from; i < to; ++i) {
            k.push_back(i);
            x.push_back(1.0);
        }
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series v = Series::flat_f64(x.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&v};
        const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    const auto a = state(0, 100);
    CHECK(dataframe::agg_overlap(*a, *state(0, 100)) == 1.0);
    CHECK(dataframe::agg_overlap(*a, *state(50, 150)) == 0.5);
    CHECK(dataframe::agg_overlap(*a, *state(100, 200)) == 0.0);
    CHECK(dataframe::agg_overlap(*a, *state(0, 10)) == 1.0);
    CHECK(dataframe::agg_overlap(*state(0, 100), *a) == 1.0);
    // A later part of the column can hold text.
    const dstd::Vector<dstd::String> texts(100, dstd::String("a"));
    const Series text = Series::strings(dstd::Span<const dstd::String>(texts));
    const dstd::Vector<const Series*> keys{&text};
    const auto named = dftu_utils_test::ok(dataframe::group_agg_state(
        keys, {}, dstd::Vector<AggSpec>{AggSpec{AggOp::Count, 0, "n"}}));
    CHECK(dataframe::agg_overlap(*a, *named) == 0.0);
    CHECK(dataframe::agg_overlap(*named, *a) == 0.0);
}

TEST_CASE("chunks folded into one state keep a float sum that passes the max") {
    constexpr double M = 1e308;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    // Each chunk is one fold into the shared state, as the chunk drivers of a
    // lazy plan and a trace view make them.
    const auto fold = [&](dstd::Vector<dstd::Vector<double>> chunks) {
        auto st = dataframe::agg_new(specs);
        for (const dstd::Vector<double>& chunk : chunks) {
            const auto n = static_cast<std::int64_t>(chunk.size());
            const dstd::Vector<std::int64_t> k(chunk.size(), 0);
            const Series key = Series::flat_i64(k.data(), n);
            const Series v = Series::flat_f64(chunk.data(), n);
            const dstd::Vector<const Series*> keys{&key};
            const dstd::Vector<const Series*> values{&v};
            auto folded = dataframe::agg_accumulate_exact(
                *st, keys, values, dstd::Span<const dataframe::AggDynInput>{},
                n);
            REQUIRE(folded.has_value());
        }
        return st;
    };
    SUBCASE("one row a chunk") {
        auto st = fold({{M}, {M}});
        CHECK(std::isinf(sum_of(*st)));
        CHECK(mean_of(*st) == M);
        st = fold({{M}, {M}, {-M}});
        CHECK(sum_of(*st) == M);
        st = fold({{M}, {M}, {-M}, {-M}});
        CHECK(sum_of(*st) == 0.0);
        CHECK(mean_of(*st) == 0.0);
        st = fold({{M}, {M}, {-M}, {-M}, {5e-324}});
        CHECK(sum_of(*st) == 5e-324);
    }
    SUBCASE("chunks that pass the max alone") {
        auto st = fold({{M, M}, {-M, -M}});
        CHECK(sum_of(*st) == 0.0);
        CHECK(mean_of(*st) == 0.0);
        st = fold({{M, M, -M}, {-M}});
        CHECK(sum_of(*st) == 0.0);
        st = fold({{M, M}, {-M}});
        CHECK(sum_of(*st) == M);
        CHECK(mean_of(*st) == doctest::Approx(M / 3.0).epsilon(1e-12));
    }
    SUBCASE("sums that stay far from the max fold as they did") {
        auto st = fold({{1.0, 2.0}, {3.0}, {4.0, 5.0, 6.0}});
        CHECK(sum_of(*st) == 21.0);
        CHECK(mean_of(*st) == 3.5);
    }
}

namespace {

// Each chunk is one fold into a shared state of a sum and a mean, as the chunk
// drivers make them.
dataframe::AggStatePtr fold_chunks(
    dstd::Span<const dstd::Vector<double>> chunks) {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    auto st = dataframe::agg_new(specs);
    for (const dstd::Vector<double>& chunk : chunks) {
        const auto n = static_cast<std::int64_t>(chunk.size());
        const dstd::Vector<std::int64_t> k(chunk.size(), 0);
        const Series key = Series::flat_i64(k.data(), n);
        const Series v = Series::flat_f64(chunk.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&v};
        auto folded = dataframe::agg_accumulate_exact(
            *st, keys, values, dstd::Span<const dataframe::AggDynInput>{}, n);
        REQUIRE(folded.has_value());
    }
    return st;
}

}  // namespace

TEST_CASE(
    "cells that add up to the largest double give it or inf, in any order") {
    const double max = std::numeric_limits<double>::max();
    const double half = std::ldexp(1.0, 1023);
    std::array<double, 4> cells{max, half, -half / 2, -half / 2};
    std::sort(cells.begin(), cells.end());
    std::int64_t orders = 0;
    do {
        ++orders;
        for (std::size_t per_chunk = 1; per_chunk <= 2; ++per_chunk) {
            dstd::Vector<dstd::Vector<double>> chunks;
            for (std::size_t i = 0; i < cells.size(); i += per_chunk)
                chunks.push_back(dstd::Vector<double>(
                    cells.begin() + static_cast<std::ptrdiff_t>(i),
                    cells.begin() +
                        static_cast<std::ptrdiff_t>(i + per_chunk)));
            const auto st = fold_chunks(chunks);
            const double sum = sum_of(*st);
            CAPTURE(per_chunk);
            CHECK((sum == max || std::isinf(sum)));
            const double mean = mean_of(*st);
            CHECK(std::isfinite(mean));
            CHECK(mean == doctest::Approx(max / 4.0).epsilon(1e-12));
        }
    } while (std::next_permutation(cells.begin(), cells.end()));
    CHECK(orders == 12);
}

TEST_CASE(
    "light partials that overflow merge to inf or the sum, never to another "
    "number") {
    // agg_merge_many keeps a light cell as its one total, so a partial that
    // overflowed holds inf and the exact sum of the rows is gone. The merge
    // may give inf, as a plain add does, and a driver then redoes the cells
    // that are not finite (repair_float_sums); it never gives a finite number
    // that is not the sum.
    constexpr double M = 1e308;
    dstd::Vector<dataframe::AggStatePtr> partials;
    for (const double x : {M, M, -M, -M}) {
        partials.push_back(one_float_state(x));
        CHECK(partials.back()->light_on);
    }
    const auto merged = dataframe::agg_merge_many(partials);
    REQUIRE(merged);
    const double sum = sum_of(*merged);
    CHECK((sum == 0.0 || !std::isfinite(sum)));
}

namespace {

// A state of a sum, minimum, maximum, mean and valid count of one Float64
// column over the groups 0 to 2 (cell i is in group i % 3), `settled` or in the
// light form. Cell i is null where bit i of `valid` is 0.
dataframe::AggStatePtr cells_state(dstd::Span<const double> cells,
                                   std::uint8_t valid, bool settled) {
    const auto n = static_cast<std::int64_t>(cells.size());
    dstd::Vector<std::int64_t> k(cells.size());
    for (std::size_t i = 0; i < k.size(); ++i)
        k[i] = static_cast<std::int64_t>(i % 3);
    const Series key = Series::flat_i64(k.data(), n);
    const Series v = Series::flat_f64(cells.data(), n, &valid);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&v};
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Sum, 0, "s"}, AggSpec{AggOp::Min, 0, "lo"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Mean, 0, "m"},
        AggSpec{AggOp::CountValid, 0, "n"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    REQUIRE(st->light_on);
    if (settled) st->settle_light();
    return st;
}

}  // namespace

TEST_CASE(
    "float partials merge in the light form to the bits the settled merge "
    "gives") {
    const double nan = std::nan("");
    struct Part {
        dstd::Vector<double> cells;
        std::uint8_t valid;
    };
    // NaN cells, a negative zero, null cells, a group with only NaN cells and
    // a group with no valid cell.
    const dstd::Vector<Part> parts{
        Part{{1.5, nan, -0.0, 4.0, -2.0, 7.0, nan, 0.5}, 0xFB},
        Part{{nan, 3.0, 0.0, -9.0, nan, 1.0, 2.0, 6.0}, 0xBF},
        Part{{nan, nan, nan, nan, nan, nan, nan, nan}, 0xFF},
        Part{{1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0}, 0x00}};
    const auto bits = [](const Series& c, std::int64_t r) {
        if (c.type() == TypeId::Float64)
            return std::bit_cast<std::uint64_t>(c.data<double>()[r]);
        return std::bit_cast<std::uint64_t>(c.data<std::int64_t>()[r]);
    };
    for (std::size_t into = 0; into < parts.size(); ++into)
        for (std::size_t from = 0; from < parts.size(); ++from) {
            if (into == from) continue;
            CAPTURE(into);
            CAPTURE(from);
            auto light =
                cells_state(parts[into].cells, parts[into].valid, false);
            auto settled =
                cells_state(parts[into].cells, parts[into].valid, true);
            dataframe::agg_merge(
                *light,
                *cells_state(parts[from].cells, parts[from].valid, false));
            dataframe::agg_merge(
                *settled,
                *cells_state(parts[from].cells, parts[from].valid, true));
            CHECK(light->light_on);
            dftu_utils_test::ok(dataframe::agg_check(*light));
            dataframe::agg_sort_groups(*light);
            dataframe::agg_sort_groups(*settled);
            const DataFrame a = dataframe::agg_finalize(*light, "k");
            const DataFrame b = dataframe::agg_finalize(*settled, "k");
            REQUIRE(a.names == b.names);
            REQUIRE(a.num_rows() == 3);
            for (const dstd::SharedString& name : a.names) {
                const Series x = a.column(name);
                const Series y = b.column(name);
                CAPTURE(name.view());
                REQUIRE(x.type() == y.type());
                for (std::int64_t r = 0; r < a.num_rows(); ++r) {
                    CAPTURE(r);
                    REQUIRE(x.is_null(r) == y.is_null(r));
                    if (!x.is_null(r)) CHECK(bits(x, r) == bits(y, r));
                }
            }
        }
}

TEST_CASE(
    "a merge of many groups finds each group, in blocks, as one fold does") {
    // More groups than one block of probes holds; the groups of `a` are the
    // even keys, those of `b` all keys, so a block mixes groups that exist and
    // groups that are new.
    constexpr std::int64_t N = 4000;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const auto build = [&](std::int64_t step, std::int64_t first,
                           std::int64_t base) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> v;
        for (std::int64_t i = first; i < N; i += step)
            for (std::int64_t rep = 0; rep < 3; ++rep) {
                k.push_back(i);
                v.push_back(static_cast<double>(i * 3 + rep + base));
            }
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series val = Series::flat_f64(v.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&val};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    const auto read = [&](dataframe::AggState& st) {
        dataframe::agg_sort_groups(st);
        const DataFrame f = dataframe::agg_finalize(st, "k");
        REQUIRE(f.num_rows() == N);
        dstd::Vector<double> out;
        for (std::int64_t r = 0; r < N; ++r) {
            CHECK(f.column("k").data<std::int64_t>()[r] == r);
            out.push_back(f.column("s").data<double>()[r]);
            out.push_back(f.column("m").data<double>()[r]);
            out.push_back(f.column("hi").data<double>()[r]);
        }
        return out;
    };
    // The same rows folded one way: `a` and `b` merged in either order.
    auto ab = build(2, 0, 0);
    dataframe::agg_merge(*ab, *build(1, 0, 1000));
    auto ba = build(1, 0, 1000);
    dataframe::agg_merge(*ba, *build(2, 0, 0));
    dftu_utils_test::ok(dataframe::agg_check(*ab));
    dftu_utils_test::ok(dataframe::agg_check(*ba));
    const dstd::Vector<double> x = read(*ab);
    const dstd::Vector<double> y = read(*ba);
    REQUIRE(x.size() == y.size());
    for (std::size_t i = 0; i < x.size(); ++i) CHECK(x[i] == y[i]);
    // Group 2 holds the cells 6, 7, 8 of `a` and 1006, 1007, 1008 of `b`.
    CHECK(x[6] == 3042.0);
    CHECK(x[7] == 3042.0 / 6.0);
    CHECK(x[8] == 1008.0);
    // Group 1 is only in `b`: 1003, 1004, 1005.
    CHECK(x[3] == 3012.0);
}

TEST_CASE("a group min keeps -0.0 and its max +0.0 in any fold order") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Min, 0, "lo"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    auto check_zeros = [](const DataFrame& out) {
        REQUIRE(out.num_rows() == 1);
        CHECK(std::signbit(out.columns[1].data<double>()[0]));
        CHECK(!std::signbit(out.columns[2].data<double>()[0]));
    };
    std::int64_t k[2] = {7, 7};
    const Series key = Series::flat_i64(k, 2);
    const dstd::Vector<const Series*> keys{&key};
    for (const double first : {-0.0, 0.0}) {
        CAPTURE(first);
        // In one state: both rows reach one group's cell.
        double v[2] = {first, -first};
        const Series sv = Series::flat_f64(v, 2);
        const dstd::Vector<const Series*> values{&sv};
        AggStatePtr one = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(*one, keys, values));
        check_zeros(agg_finalize(*one, "k"));
        // In two states, merged in either order.
        const Series a = Series::flat_f64(&v[0], 1);
        const Series b = Series::flat_f64(&v[1], 1);
        const Series ka = Series::flat_i64(k, 1);
        const dstd::Vector<const Series*> kk{&ka};
        const dstd::Vector<const Series*> va{&a}, vb{&b};
        AggStatePtr sa = agg_new(specs), sb = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(*sa, kk, va));
        dftu_utils_test::ok(agg_accumulate(*sb, kk, vb));
        agg_merge(*sa, *sb);
        check_zeros(agg_finalize(*sa, "k"));
    }
}
