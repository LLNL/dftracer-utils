// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/c_abi_columns.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/c_api.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

bool bit_of(const dftu_series* c, std::int64_t i) {
    const auto* d = static_cast<const std::uint8_t*>(dftu_series_data(c));
    return ((d[i >> 3] >> (i & 7)) & 1u) != 0;
}

// The series that an op gave and the series of the direct call agree in
// length and in every value. Both are freed.
void check_same_series(dftu_series* via_op, dftu_series* direct) {
    REQUIRE(via_op != nullptr);
    REQUIRE(direct != nullptr);
    REQUIRE(dftu_series_length(via_op) == dftu_series_length(direct));
    for (std::int64_t i = 0; i < dftu_series_length(via_op); ++i)
        CHECK(i64_of(via_op)[i] == i64_of(direct)[i]);
    dftu_series_free(via_op);
    dftu_series_free(direct);
}

// The Bool series that an op gave and the one of the direct call have the
// same bits. Both are freed.
void check_same_bits(dftu_series* via_op, dftu_series* direct) {
    REQUIRE(via_op != nullptr);
    REQUIRE(direct != nullptr);
    for (std::int64_t i = 0; i < dftu_series_length(via_op); ++i)
        CHECK(bit_of(via_op, i) == bit_of(direct, i));
    dftu_series_free(via_op);
    dftu_series_free(direct);
}

// `name` is a registered op that takes no series operand and gives a series.
void check_nullary_series_op(dstd::CStringView name) {
    auto op = find_op(name.c_str());
    REQUIRE(op.has_value());
    CHECK(op->sig().kind() == OpKind::Series);
    CHECK(op->sig().arity() == 0);
}

}  // namespace

TEST_SUITE("op_registry") {
    TEST_CASE("a built-in binary op is found and its signature decodes") {
        auto add = find_op("dftu.series.add");
        REQUIRE(add.has_value());
        CHECK(add->sig().kind() == OpKind::Series);
        CHECK(add->sig().arity() == 2);
        CHECK(add->sig().to_string() == "(series, series) -> series");

        std::int64_t a[3] = {1, 2, 3}, b[3] = {10, 20, 30};
        dftu_series* ca = i64_col(a, 3);
        dftu_series* cb = i64_col(b, 3);
        const dftu_series* in[2] = {ca, cb};
        dftu_series* out =
            dftu_op_run(dftu_op_find("dftu.series.add"), in, 2, nullptr);
        REQUIRE(out != nullptr);
        const std::int64_t* d = i64_of(out);
        CHECK(d[0] == 11);
        CHECK(d[2] == 33);
        dftu_series_free(out);
        dftu_series_free(ca);
        dftu_series_free(cb);
    }

    TEST_CASE(
        "scalar / enum / string / f64 operands ride args[] positionally") {
        std::int64_t v[3] = {1, 5, 2};
        dftu_series* c = i64_col(v, 3);
        const dftu_series* in[1] = {c};

        // add_scalar: SCALAR at operand slot 1.
        OpArgs a1;
        a1.scalar(1, i64_scalar(100));
        dftu_series* o1 =
            dftu_op_run(dftu_op_find("dftu.series.add_scalar"), in, 1, a1);
        REQUIRE(o1 != nullptr);
        CHECK(i64_of(o1)[0] == 101);
        dftu_series_free(o1);

        // compare: enum at slot 1, scalar at slot 2 -> v > 3.
        OpArgs a2;
        a2.i32(1, DFTU_CMP_GT).scalar(2, i64_scalar(3));
        dftu_series* o2 =
            dftu_op_run(dftu_op_find("dftu.series.compare"), in, 1, a2);
        REQUIRE(o2 != nullptr);
        CHECK(bit_of(o2, 1) == true);
        CHECK(bit_of(o2, 0) == false);
        dftu_series_free(o2);
        dftu_series_free(c);

        // str_contains: str at slot 1.
        std::int32_t offs[3] = {0, 6, 11};
        dftu_series* sc = dftu_series_new_string(DFTU_TYPE_STRING, offs,
                                                 "foobarhello", 2, nullptr);
        const dftu_series* sin[1] = {sc};
        OpArgs a3;
        a3.str(1, "oo");
        dftu_series* o3 =
            dftu_op_run(dftu_op_find("dftu.series.str_contains"), sin, 1, a3);
        REQUIRE(o3 != nullptr);
        CHECK(bit_of(o3, 0) == true);
        CHECK(bit_of(o3, 1) == false);
        dftu_series_free(o3);
        dftu_series_free(sc);
    }

    TEST_CASE("reducers run through dftu_op_run_aggregate") {
        std::int64_t v[3] = {1, 5, 2};
        dftu_series* c = i64_col(v, 3);
        int ok = 0;
        CHECK(dftu_op_run_aggregate(dftu_op_find("dftu.series.count"), c,
                                    nullptr, &ok)
                  .value.i == 3);
        CHECK(ok == 1);
        CHECK(dftu_op_run_aggregate(dftu_op_find("dftu.series.arg_max"), c,
                                    nullptr, &ok)
                  .value.i == 1);

        std::int64_t p[3] = {2, 3, 4};
        dftu_series* cp = i64_col(p, 3);
        CHECK(dftu_op_run_aggregate(dftu_op_find("dftu.series.product"), cp,
                                    nullptr, &ok)
                  .value.i == 24);
        OpArgs arg;
        arg.i32(1, DFTU_REDUCE_SUM);
        CHECK(dftu_op_run_aggregate(dftu_op_find("dftu.series.reduce"), cp, arg,
                                    &ok)
                  .value.i == 9);

        // dot: second series rides args[1].series -> 2*2 + 3*3 + 4*4 = 29.
        OpArgs darg;
        darg.series(1, cp);
        CHECK(dftu_op_run_aggregate(dftu_op_find("dftu.series.dot"), cp, darg,
                                    &ok)
                  .value.d == doctest::Approx(29.0));
        CHECK(ok == 1);
        dftu_series_free(c);
        dftu_series_free(cp);
    }

    TEST_CASE("the whole column-op surface is registered and listable") {
        for (const char* name :
             {"dftu.series.add", "dftu.series.compare", "dftu.series.cast",
              "dftu.series.prim", "dftu.series.logical",
              "dftu.series.str_contains", "dftu.series.str_replace",
              "dftu.series.str_slice", "dftu.series.str_regex_replace",
              "dftu.series.dt_part", "dftu.series.dt_format",
              "dftu.series.count", "dftu.series.reduce", "dftu.series.mode"})
            CHECK(dftu_op_find(name) != nullptr);
        CHECK(dftu_op_find("no_such_op") == nullptr);

        std::uint32_t n = op_count();
        REQUIRE(n >= 120);  // ~100 column ops + ~23 frame ops
        bool saw_add = false, saw_frame = false;
        for (std::uint32_t i = 0; i < n; ++i) {
            auto op = op_at(i);
            REQUIRE(static_cast<bool>(op));
            if (op.name() == "dftu.series.add") saw_add = true;
            if (op.name() == "dftu.frame.head") saw_frame = true;
        }
        CHECK(saw_add);
        CHECK(saw_frame);
        CHECK(!static_cast<bool>(op_at(n)));
    }

    TEST_CASE("a name finds the last row that carries it, and no other") {
        dstd::Map<dstd::String, const dftu_op_desc*> last;
        for (std::uint32_t i = 0; i < dftu_op_count(); ++i)
            last[dftu_op_at(i)->name] = dftu_op_at(i);
        for (const auto& [name, row] : last) {
            INFO("op " << name);
            CHECK(dftu_op_find(name.c_str()) == row);
        }
        CHECK(dftu_op_find("") == nullptr);
        CHECK(dftu_op_find("dftu.series.ad") == nullptr);
        CHECK(dftu_op_find("dftu.series.add ") == nullptr);
        CHECK(dftu_op_find("Dftu.series.add") == nullptr);
    }

    TEST_CASE("newly-added column ops and sig shapes run") {
        for (const char* name :
             {"dftu.series.abs", "dftu.series.sqrt", "dftu.series.cumsum",
              "dftu.series.fillna", "dftu.series.shift", "dftu.series.is_in",
              "dftu.series.nunique", "dftu.series.variance",
              "dftu.series.stddev", "dftu.series.quantile",
              "dftu.series.skewness", "dftu.series.clip",
              "dftu.series.is_between", "dftu.series.sort", "dftu.series.rank",
              "dftu.series.rolling", "dftu.series.ewm_mean"})
            CHECK(dftu_op_find(name) != nullptr);

        std::int64_t v[4] = {1, 2, 3, 4};
        dftu_series* c = i64_col(v, 4);
        const dftu_series* in1[1] = {c};
        int ok = 0;

        OpArgs varg;
        varg.i32(1, 1);  // sample
        dftu_scalar var = dftu_op_run_aggregate(
            dftu_op_find("dftu.series.variance"), c, varg, &ok);
        CHECK(ok == 1);
        CHECK(var.kind == DFTU_SCALAR_TAG_F64);
        CHECK(var.value.d == doctest::Approx(5.0 / 3.0));

        OpArgs qarg;
        qarg.f64(1, 0.5);
        dftu_scalar q = dftu_op_run_aggregate(
            dftu_op_find("dftu.series.quantile"), c, qarg, &ok);
        CHECK(q.kind == DFTU_SCALAR_TAG_F64);

        OpArgs carg;
        carg.scalar(1, i64_scalar(2)).scalar(2, i64_scalar(3));
        dftu_series* clipped =
            dftu_op_run(dftu_op_find("dftu.series.clip"), in1, 1, carg);
        REQUIRE(clipped != nullptr);
        CHECK(i64_of(clipped)[0] == 2);
        CHECK(i64_of(clipped)[3] == 3);
        dftu_series_free(clipped);

        dftu_series* cs =
            dftu_op_run(dftu_op_find("dftu.series.cumsum"), in1, 1, nullptr);
        REQUIRE(cs != nullptr);
        CHECK(i64_of(cs)[3] == 10);
        dftu_series_free(cs);
        dftu_series_free(c);
    }

    TEST_CASE("frame ops run via dftu_op_run_frame") {
        std::int64_t a[4] = {3, 1, 2, 1}, b[4] = {10, 20, 30, 40};
        const char* names[2] = {"a", "b"};
        dftu_series* cols[2] = {i64_col(a, 4), i64_col(b, 4)};  // moved into df
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 2);
        REQUIRE(df != nullptr);
        const dftu_dataframe* fin[1] = {df};

        auto head = find_op("dftu.frame.head");
        REQUIRE(head.has_value());
        CHECK(head->sig().kind() == OpKind::Frame);
        OpArgs harg;
        harg.i64(1, 2);
        dftu_dataframe* h =
            dftu_op_run_frame(dftu_op_find("dftu.frame.head"), fin, 1, harg);
        REQUIRE(h != nullptr);
        CHECK(dftu_dataframe_num_rows(h) == 2);
        dftu_dataframe_free(h);

        const char* sel[1] = {"a"};
        OpArgs sarg;
        sarg.strlist(1, {sel, 1});
        dftu_dataframe* s =
            dftu_op_run_frame(dftu_op_find("dftu.frame.select"), fin, 1, sarg);
        REQUIRE(s != nullptr);
        CHECK(dftu_dataframe_num_columns(s) == 1);
        dftu_dataframe_free(s);

        dftu_dataframe_free(df);

        // value_counts: series -> frame (no frame operand; series in args[0]).
        std::int64_t vc[4] = {1, 1, 2, 3};
        dftu_series* cvc = i64_col(vc, 4);
        OpArgs vcarg;
        vcarg.series(0, cvc);
        dftu_dataframe* vcf = dftu_op_run_frame(
            dftu_op_find("dftu.frame.value_counts"), nullptr, 0, vcarg);
        REQUIRE(vcf != nullptr);
        CHECK(dftu_dataframe_num_rows(vcf) == 3);  // 3 distinct values
        dftu_dataframe_free(vcf);
        dftu_series_free(cvc);
    }

    TEST_CASE("built-in ops live under dftu.series/dftu.frame, not bare") {
        CHECK(dftu_op_find("add") == nullptr);
        CHECK(dftu_op_find("head") == nullptr);
        CHECK(dftu_op_find("select") == nullptr);
        CHECK(dftu_op_find("dftu.series.add") != nullptr);
        CHECK(dftu_op_find("dftu.frame.head") != nullptr);
    }

    TEST_CASE("a user op registers under a module prefix and runs") {
        dftu_op_desc copy{
            "mymod.copy", DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&dftu_series_share)};
        REQUIRE(dftu_op_register(&copy) == 0);
        std::int64_t v[2] = {7, 9};
        dftu_series* src = i64_col(v, 2);
        const dftu_series* in[1] = {src};
        dftu_series* out =
            dftu_op_run(dftu_op_find("mymod.copy"), in, 1, nullptr);
        REQUIRE(out != nullptr);
        CHECK(i64_of(out)[1] == 9);
        dftu_series_free(out);
        dftu_series_free(src);
    }

    TEST_CASE("registration rejects a clash and run rejects a mismatch") {
        CHECK(dftu_op_register(nullptr) != 0);
        dftu_op_desc dup{
            "dftu.series.add", DFTU_OP_SIG(SERIES, SERIES, SERIES, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&dftu_series_add)};
        CHECK(dftu_op_register(&dup) != 0);

        // A name is a stable public key, so a second registration of one
        // already taken fails instead of shadowing it.
        dftu_op_desc first{
            "mymod.once", DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&dftu_series_share)};
        REQUIRE(dftu_op_register(&first) == 0);
        dftu_op_desc second{
            "mymod.once", DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&dftu_series_abs)};
        CHECK(dftu_op_register(&second) != 0);
        CHECK(dftu_op_find("mymod.once")->fn == first.fn);
        std::int64_t v[1] = {1};
        dftu_series* c = i64_col(v, 1);
        const dftu_series* in[1] = {c};
        CHECK(dftu_op_run(dftu_op_find("dftu.series.add"), in, 1, nullptr) ==
              nullptr);
        dftu_series_free(c);
    }

    TEST_CASE(
        "newly-registered slice/materialize/take/sample ops run and "
        "match the direct C ABI call") {
        std::int64_t v[5] = {10, 20, 30, 40, 50};
        dftu_series* c = i64_col(v, 5);
        const dftu_series* in1[1] = {c};

        // dftu.series.slice
        OpArgs slice_arg;
        slice_arg.i64(1, 1).i64(2, 3);
        dftu_series* sliced =
            dftu_op_run(dftu_op_find("dftu.series.slice"), in1, 1, slice_arg);
        dftu_series* sliced_direct = dftu_series_slice(c, 1, 3);
        check_same_series(sliced, sliced_direct);

        // dftu.series.materialize
        dftu_series* mat = dftu_op_run(dftu_op_find("dftu.series.materialize"),
                                       in1, 1, nullptr);
        dftu_series* mat_direct = dftu_series_materialize(c);
        check_same_series(mat, mat_direct);

        // dftu.series.take
        std::int64_t idx[3] = {3, 0, 4};
        OpArgs take_arg;
        take_arg.i64list(1, idx);
        dftu_series* taken =
            dftu_op_run(dftu_op_find("dftu.series.take"), in1, 1, take_arg);
        dftu_series* taken_direct = dftu_series_take(c, idx, 3);
        check_same_series(taken, taken_direct);

        // dftu.series.sample: deterministic (mix64 hash), so a fixed seed
        // matches the direct call bit-for-bit.
        OpArgs sample_arg;
        sample_arg.i64(1, 2).u64(2, 42);
        dftu_series* sampled =
            dftu_op_run(dftu_op_find("dftu.series.sample"), in1, 1, sample_arg);
        dftu_series* sampled_direct = dftu_series_sample(c, 2, 42);
        check_same_series(sampled, sampled_direct);

        dftu_series_free(c);
    }

    TEST_CASE(
        "newly-registered frame take/sample/group_by_dynamic ops run "
        "and match the direct C ABI call") {
        std::int64_t a[5] = {1, 2, 3, 4, 5};
        std::int64_t t[5] = {0, 1, 2, 10, 11};
        const char* names[2] = {"a", "t"};
        dftu_series* cols[2] = {i64_col(a, 5), i64_col(t, 5)};  // moved into df
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 2);
        REQUIRE(df != nullptr);
        const dftu_dataframe* fin[1] = {df};

        // dftu.frame.take
        std::int64_t idx[2] = {4, 1};
        OpArgs take_arg;
        take_arg.i64list(1, idx);
        dftu_dataframe* taken = dftu_op_run_frame(
            dftu_op_find("dftu.frame.take"), fin, 1, take_arg);
        dftu_dataframe* taken_direct = dftu_dataframe_take(df, idx, 2);
        REQUIRE(taken != nullptr);
        REQUIRE(taken_direct != nullptr);
        CHECK(dftu_dataframe_num_rows(taken) ==
              dftu_dataframe_num_rows(taken_direct));
        dftu_series* taken_col = dftu_dataframe_column(taken, "a");
        dftu_series* taken_direct_col =
            dftu_dataframe_column(taken_direct, "a");
        for (std::int64_t i = 0; i < dftu_series_length(taken_col); ++i)
            CHECK(i64_of(taken_col)[i] == i64_of(taken_direct_col)[i]);
        dftu_series_free(taken_col);
        dftu_series_free(taken_direct_col);
        dftu_dataframe_free(taken);
        dftu_dataframe_free(taken_direct);

        // dftu.frame.sample: deterministic, same seed matches bit-for-bit.
        OpArgs sample_arg;
        sample_arg.i64(1, 2).u64(2, 7);
        dftu_dataframe* sampled = dftu_op_run_frame(
            dftu_op_find("dftu.frame.sample"), fin, 1, sample_arg);
        dftu_dataframe* sampled_direct = dftu_dataframe_sample(df, 2, 7);
        REQUIRE(sampled != nullptr);
        REQUIRE(sampled_direct != nullptr);
        CHECK(dftu_dataframe_num_rows(sampled) ==
              dftu_dataframe_num_rows(sampled_direct));
        dftu_dataframe_free(sampled);
        dftu_dataframe_free(sampled_direct);

        // dftu.frame.group_by_dynamic
        dftu_group_agg aggs[1] = {{"sum", "a", "asum"}};
        OpArgs gbd_arg;
        gbd_arg.str(1, "t").i64(2, 5).i64(3, -1).agglist(4, aggs);
        dftu_dataframe* windowed = dftu_op_run_frame(
            dftu_op_find("dftu.frame.group_by_dynamic"), fin, 1, gbd_arg);
        dftu_dataframe* windowed_direct =
            dftu_dataframe_group_by_dynamic(df, "t", 5, -1, aggs, 1);
        REQUIRE(windowed != nullptr);
        REQUIRE(windowed_direct != nullptr);
        CHECK(dftu_dataframe_num_rows(windowed) ==
              dftu_dataframe_num_rows(windowed_direct));
        CHECK(dftu_dataframe_num_columns(windowed) ==
              dftu_dataframe_num_columns(windowed_direct));
        dftu_series* wsum = dftu_dataframe_column(windowed, "asum");
        dftu_series* wsum_direct =
            dftu_dataframe_column(windowed_direct, "asum");
        REQUIRE(wsum != nullptr);
        REQUIRE(wsum_direct != nullptr);
        for (std::int64_t i = 0; i < dftu_series_length(wsum); ++i)
            CHECK(i64_of(wsum)[i] == i64_of(wsum_direct)[i]);
        dftu_series_free(wsum);
        dftu_series_free(wsum_direct);
        dftu_dataframe_free(windowed);
        dftu_dataframe_free(windowed_direct);

        dftu_dataframe_free(df);
    }

    TEST_CASE(
        "dftu.frame.group_by runs via the registry and matches the direct "
        "C ABI call and DataFrame::group_by") {
        std::int64_t k[5] = {1, 2, 1, 2, 1};
        std::int64_t v[5] = {10, 20, 30, 40, 50};
        const char* names[2] = {"k", "v"};
        dftu_series* cols[2] = {i64_col(k, 5), i64_col(v, 5)};  // moved into df
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 2);
        REQUIRE(df != nullptr);
        const dftu_dataframe* fin[1] = {df};

        const char* keys[1] = {"k"};
        dftu_group_agg aggs[1] = {{"sum", "v", "total"}};

        OpArgs gb_arg;
        gb_arg.strlist(1, {keys, 1}).agglist(2, aggs);
        dftu_dataframe* via_registry = dftu_op_run_frame(
            dftu_op_find("dftu.frame.group_by"), fin, 1, gb_arg);
        dftu_dataframe* via_direct =
            dftu_dataframe_group_by(df, keys, 1, aggs, 1);
        REQUIRE(via_registry != nullptr);
        REQUIRE(via_direct != nullptr);
        REQUIRE(dftu_dataframe_num_rows(via_registry) ==
                dftu_dataframe_num_rows(via_direct));

        dftu_series* k_col = dftu_dataframe_column(df, "k");
        dftu_series* v_col = dftu_dataframe_column(df, "v");
        DataFrame cpp_df;
        cpp_df.names = dstd::make_shared_strings({"k", "v"});
        cpp_df.columns.emplace_back(k_col);
        cpp_df.columns.emplace_back(v_col);
        DataFrame via_cpp = dftu_utils_test::ok(cpp_df.group_by(
            dstd::Vector<dstd::String>{"k"},
            dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                {GroupAgg{Agg::Sum, "v", "total"}})));
        REQUIRE(static_cast<std::int64_t>(via_cpp.num_rows()) ==
                dftu_dataframe_num_rows(via_registry));

        dftu_series* rk = dftu_dataframe_column(via_registry, "k");
        dftu_series* rt = dftu_dataframe_column(via_registry, "total");
        dftu_series* dk = dftu_dataframe_column(via_direct, "k");
        dftu_series* dt = dftu_dataframe_column(via_direct, "total");
        Series ck = via_cpp.column("k");
        Series ct = via_cpp.column("total");
        for (std::int64_t i = 0; i < dftu_series_length(rk); ++i) {
            CHECK(i64_of(rk)[i] == i64_of(dk)[i]);
            CHECK(i64_of(rt)[i] == i64_of(dt)[i]);
            CHECK(i64_of(rk)[i] == i64_of(ck.handle())[i]);
            CHECK(i64_of(rt)[i] == i64_of(ct.handle())[i]);
        }
        dftu_series_free(rk);
        dftu_series_free(rt);
        dftu_series_free(dk);
        dftu_series_free(dt);
        dftu_dataframe_free(via_registry);
        dftu_dataframe_free(via_direct);
        dftu_dataframe_free(df);
    }

    TEST_CASE(
        "table -> series ops (is_duplicated/is_unique/mask) run via "
        "dftu_op_run with the frame riding args[0]") {
        std::int64_t a[4] = {1, 2, 1, 3};
        const char* names[1] = {"a"};
        dftu_series* cols[1] = {i64_col(a, 4)};  // moved into df
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 1);
        REQUIRE(df != nullptr);

        check_nullary_series_op("dftu.frame.is_duplicated");
        OpArgs dup_arg;
        dup_arg.frame(0, df);
        dftu_series* dup = dftu_op_run(dftu_op_find("dftu.frame.is_duplicated"),
                                       nullptr, 0, dup_arg);
        dftu_series* dup_direct = dftu_dataframe_is_duplicated(df);
        check_same_bits(dup, dup_direct);

        check_nullary_series_op("dftu.frame.is_unique");
        OpArgs uniq_arg;
        uniq_arg.frame(0, df);
        dftu_series* uniq = dftu_op_run(dftu_op_find("dftu.frame.is_unique"),
                                        nullptr, 0, uniq_arg);
        dftu_series* uniq_direct = dftu_dataframe_is_unique(df);
        check_same_bits(uniq, uniq_direct);

        check_nullary_series_op("dftu.frame.mask");
        dftu_duql* q = dftu_duql_parse("a > 1");
        REQUIRE(q != nullptr);
        OpArgs mask_arg;
        mask_arg.frame(0, df).duql(1, q);
        dftu_series* m =
            dftu_op_run(dftu_op_find("dftu.frame.mask"), nullptr, 0, mask_arg);
        dftu_series* m_direct = dftu_dataframe_mask_frame(df, q);
        check_same_bits(m, m_direct);
        dftu_duql_free(q);

        dftu_dataframe_free(df);
    }

    TEST_CASE("DFTU_OP_SIG8 round-trips all 8 tokens of a widest signature") {
        dftu_op_sig sig =
            DFTU_OP_SIG8(LAZY, LAZY, STR, I64, I64, AGGLIST, I64, I32);
        CHECK(DFTU_OP_SIG_RET(sig) == DFTU_TOK_LAZY);
        CHECK(DFTU_OP_SIG_ARG(sig, 0) == DFTU_TOK_LAZY);
        CHECK(DFTU_OP_SIG_ARG(sig, 1) == DFTU_TOK_STR);
        CHECK(DFTU_OP_SIG_ARG(sig, 2) == DFTU_TOK_I64);
        CHECK(DFTU_OP_SIG_ARG(sig, 3) == DFTU_TOK_I64);
        CHECK(DFTU_OP_SIG_ARG(sig, 4) == DFTU_TOK_AGGLIST);
        CHECK(DFTU_OP_SIG_ARG(sig, 5) == DFTU_TOK_I64);
        CHECK(DFTU_OP_SIG_ARG(sig, 6) == DFTU_TOK_I32);
    }
}

namespace {

using Cells = dstd::Vector<std::int64_t>;

// The values of an Int64 column, -1 for a null.
Cells cells_of(const dftu_series* c) {
    Cells out;
    for (std::int64_t i = 0; i < dftu_series_length(c); ++i)
        out.push_back(dftu_series_is_null(c, i) ? -1 : i64_of(c)[i]);
    return out;
}

Cells cells_of_column(const dftu_dataframe* df, dstd::CStringView name) {
    dftu_series* c = dftu_dataframe_column(df, name.c_str());
    Cells out = cells_of(c);
    dftu_series_free(c);
    return out;
}

dftu_series* nullable_col(const std::int64_t* v, std::int64_t n,
                          const std::uint8_t* valid) {
    return dftu_series_new_flat(DFTU_TYPE_INT64, v, n, valid);
}

dftu_dataframe* one_column_frame(const std::int64_t* v, std::int64_t n,
                                 const std::uint8_t* valid) {
    const char* names[] = {"a"};
    dftu_series* cols[] = {nullable_col(v, n, valid)};
    return dftu_dataframe_new(names, cols, 1);
}

}  // namespace

TEST_SUITE("shadowed op rows") {
    TEST_CASE("an old row that a later row supersedes still runs as it did") {
        const std::int64_t v[] = {3, 0, 1};
        const std::uint8_t valid[] = {0b101};
        const char* by[] = {"a"};
        const std::int32_t flag0[] = {0};
        const Cells sorted_up = {1, 3, -1};
        dstd::Set<dstd::String> checked, shadowed;

        for (std::uint32_t i = 0; i < dftu_op_count(); ++i) {
            const dftu_op_desc* op = dftu_op_at(i);
            if (dftu_op_find(op->name) == op) continue;
            const dstd::String name = op->name;
            shadowed.insert(name);
            INFO("op " << name);
            if (name == "dftu.series.sort" || name == "dftu.series.argsort") {
                auto fn =
                    reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                      std::int32_t)>(op->fn);
                dftu_series* in = nullable_col(v, 3, valid);
                dftu_series* out = fn(in, 0);
                REQUIRE(out != nullptr);
                CHECK(
                    cells_of(out) ==
                    (name == "dftu.series.sort" ? sorted_up : Cells{2, 0, 1}));
                dftu_series_free(out);
                dftu_series_free(in);
            } else if (name == "dftu.series.unique") {
                auto fn =
                    reinterpret_cast<dftu_series* (*)(const dftu_series*)>(
                        op->fn);
                dftu_series* in = nullable_col(v, 3, valid);
                dftu_series* out = fn(in);
                REQUIRE(out != nullptr);
                CHECK(cells_of(out) == Cells{1, 3});
                dftu_series_free(out);
                dftu_series_free(in);
            } else if (name == "dftu.series.search_sorted") {
                auto fn =
                    reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                      const dftu_series*)>(
                        op->fn);
                const std::int64_t base[] = {1, 2, 2, 5}, probe[] = {2};
                dftu_series* in = nullable_col(base, 4, nullptr);
                dftu_series* q = nullable_col(probe, 1, nullptr);
                dftu_series* out = fn(in, q);
                REQUIRE(out != nullptr);
                CHECK(cells_of(out) == Cells{1});
                dftu_series_free(out);
                dftu_series_free(q);
                dftu_series_free(in);
            } else if (name == "dftu.frame.sort_by") {
                auto fn =
                    reinterpret_cast<dftu_dataframe* (*)(const dftu_dataframe*,
                                                         const char*,
                                                         std::int32_t)>(op->fn);
                dftu_dataframe* df = one_column_frame(v, 3, valid);
                dftu_dataframe* out = fn(df, "a", 0);
                REQUIRE(out != nullptr);
                CHECK(cells_of_column(out, "a") == sorted_up);
                dftu_dataframe_free(out);
                dftu_dataframe_free(df);
            } else if (name == "dftu.frame.sort_by_multi") {
                auto fn =
                    reinterpret_cast<dftu_dataframe* (*)(const dftu_dataframe*,
                                                         const char* const*,
                                                         std::int32_t,
                                                         std::int32_t)>(op->fn);
                dftu_dataframe* df = one_column_frame(v, 3, valid);
                dftu_dataframe* out = fn(df, by, 1, 0);
                REQUIRE(out != nullptr);
                CHECK(cells_of_column(out, "a") == sorted_up);
                dftu_dataframe_free(out);
                dftu_dataframe_free(df);
            } else if (name == "dftu.frame.sort_by_multi_per_col") {
                auto fn = reinterpret_cast<
                    dftu_dataframe* (*)(const dftu_dataframe*,
                                        const char* const*, std::int32_t,
                                        const std::int32_t*, std::int32_t)>(
                    op->fn);
                dftu_dataframe* df = one_column_frame(v, 3, valid);
                dftu_dataframe* out = fn(df, by, 1, flag0, 1);
                REQUIRE(out != nullptr);
                CHECK(cells_of_column(out, "a") == sorted_up);
                dftu_dataframe_free(out);
                dftu_dataframe_free(df);
            } else if (name == "dftu.lazy.sort_by" ||
                       name == "dftu.lazy.sort_by_multi") {
                dftu_dataframe* df = one_column_frame(v, 3, valid);
                dftu_lazyframe* lf = dftu_dataframe_lazy(df);
                dftu_lazyframe* sorted = nullptr;
                if (name == "dftu.lazy.sort_by") {
                    auto fn = reinterpret_cast<
                        dftu_lazyframe* (*)(const dftu_lazyframe*, const char*,
                                            std::int32_t)>(op->fn);
                    sorted = fn(lf, "a", 0);
                } else {
                    auto fn = reinterpret_cast<
                        dftu_lazyframe* (*)(const dftu_lazyframe*,
                                            const char* const*, std::int32_t,
                                            std::int32_t)>(op->fn);
                    sorted = fn(lf, by, 1, 0);
                }
                REQUIRE(sorted != nullptr);
                dftu_dataframe* out = dftu_lazyframe_collect(sorted, 0);
                REQUIRE(out != nullptr);
                CHECK(cells_of_column(out, "a") == sorted_up);
                dftu_dataframe_free(out);
                dftu_lazyframe_free(sorted);
                dftu_lazyframe_free(lf);
                dftu_dataframe_free(df);
            } else {
                continue;
            }
            checked.insert(name);
        }
        CHECK(!shadowed.empty());
        CHECK(checked == shadowed);
    }
}
