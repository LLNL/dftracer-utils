// SPDX-License-Identifier: MIT
// The dftu_lazyframe C ABI: wrap a materialized frame as a lazy plan, chain a
// couple of builder ops, and collect back to the eager equivalent. Handles are
// freed explicitly so asan flags any leak.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/c_abi_columns.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstdint>

using namespace dftracer::utils;

TEST_SUITE("lazyframe_abi") {
    TEST_CASE("dftu_dataframe_lazy then filter collects the eager equivalent") {
        const AbiFrame df(make_frame({1, 1, 2, 3}, {5, 15, 20, 8}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        // Keep rows where v (column 1) > 10.
        dftu_expr* col1 = dftu_expr_col(1);
        dftu_expr* pred = dftu_expr_cmp(DFTU_CMP_GT, col1, i64_scalar(10));
        dftu_expr_free(col1);  // a child is shared, the handle is the caller's
        REQUIRE(pred != nullptr);
        const AbiPlan filtered(dftu_lazyframe_filter(lf.get(), pred));

        const AbiFrame out = filtered.collect();
        CHECK(out.rows() == 2);
        const AbiColumn vc = out.column("v");
        CHECK(vc.i64()[0] == 15);
        CHECK(vc.i64()[1] == 20);

        // collect does not consume the plan: re-running yields the same rows.
        const AbiFrame again = filtered.collect();
        CHECK(again.rows() == 2);

        dftu_expr_free(pred);
    }

    TEST_CASE("dftu_lazyframe_group_by sums per key") {
        const AbiFrame df(make_frame({1, 1, 2, 3}, {5, 15, 20, 8}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const char* keys[1] = {"k"};
        dftu_group_agg aggs[1] = {{"sum", "v", "v_sum"}};
        const AbiPlan grouped(
            dftu_lazyframe_group_by(lf.get(), keys, 1, aggs, 1));
        const AbiPlan sorted(dftu_lazyframe_sort_by(grouped.get(), "k", 0));

        const AbiFrame out = sorted.collect();
        CHECK(out.rows() == 3);

        const AbiColumn kc = out.column("k");
        const AbiColumn sc = out.column("v_sum");
        CHECK(kc.i64()[0] == 1);
        CHECK(sc.i64()[0] == 20);
        CHECK(kc.i64()[1] == 2);
        CHECK(sc.i64()[1] == 20);
        CHECK(kc.i64()[2] == 3);
        CHECK(sc.i64()[2] == 8);
    }

    TEST_CASE("dftu_lazyframe_rename then dftu_lazyframe_slice") {
        const AbiFrame df(make_frame({1, 2, 3, 4}, {10, 20, 30, 40}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const char* new_names[2] = {"key", "val"};
        const AbiPlan renamed(dftu_lazyframe_rename(lf.get(), new_names, 2));
        const AbiPlan sliced(dftu_lazyframe_slice(renamed.get(), 1, 2));

        const AbiFrame out = sliced.collect();
        CHECK(out.rows() == 2);
        CHECK(dstd::String(dftu_dataframe_column_name(out.get(), 0)) == "key");
        const AbiColumn vc = out.column("val");
        CHECK(vc.i64()[0] == 20);
        CHECK(vc.i64()[1] == 30);
    }

    TEST_CASE("dftu_lazyframe_fill_null replaces nulls") {
        std::int64_t v[3] = {1, 0, 3};
        std::uint8_t validity = 0b101;  // row 1 is null
        dftu_series* vc =
            dftu_series_new_flat(DFTU_TYPE_INT64, v, 3, &validity);
        REQUIRE(vc != nullptr);
        const char* names[1] = {"v"};
        dftu_series* cols[1] = {vc};
        const AbiFrame df(dftu_dataframe_new(names, cols, 1));

        const AbiPlan lf(dftu_dataframe_lazy(df.get()));
        const AbiPlan filled(
            dftu_lazyframe_fill_null(lf.get(), i64_scalar(99)));

        const AbiFrame out = filled.collect();
        const AbiColumn outc = out.column("v");
        CHECK(outc.i64()[0] == 1);
        CHECK(outc.i64()[1] == 99);
        CHECK(outc.i64()[2] == 3);
    }

    TEST_CASE("dftu_lazyframe_with_row_index and dftu_lazyframe_null_count") {
        const AbiFrame df(make_frame({1, 2}, {10, 20}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        {
            const AbiPlan indexed(
                dftu_lazyframe_with_row_index(lf.get(), "idx"));
            const AbiFrame out = indexed.collect();
            const AbiColumn idxc = out.column("idx");
            CHECK(idxc.i64()[0] == 0);
            CHECK(idxc.i64()[1] == 1);
        }

        const AbiPlan nulls(dftu_lazyframe_null_count(lf.get()));
        const AbiFrame nout = nulls.collect();
        CHECK(nout.rows() == 1);
        const AbiColumn kc = nout.column("k");
        CHECK(kc.i64()[0] == 0);
    }

    TEST_CASE("dftu_lazyframe_explode expands a list column") {
        std::int32_t offsets[3] = {0, 2, 3};
        std::int64_t values[3] = {1, 2, 3};
        dftu_series* leaf =
            dftu_series_new_flat(DFTU_TYPE_INT64, values, 3, nullptr);
        REQUIRE(leaf != nullptr);
        dftu_series* list_col = dftu_series_new_list(offsets, 2, leaf);
        REQUIRE(list_col != nullptr);
        const char* names[1] = {"xs"};
        dftu_series* cols[1] = {list_col};
        const AbiFrame df(dftu_dataframe_new(names, cols, 1));

        const AbiPlan lf(dftu_dataframe_lazy(df.get()));
        const AbiPlan exploded(dftu_lazyframe_explode(lf.get(), "xs"));
        const AbiFrame out = exploded.collect();
        CHECK(out.rows() == 3);

        // An unknown column builds but fails at collect, not at the op call.
        const AbiPlan bad(dftu_lazyframe_explode(lf.get(), "missing"));
        CHECK(dftu_lazyframe_collect(bad.get(), 0) == nullptr);
    }

    TEST_CASE("dftu_lazyframe_unpivot and dftu_lazyframe_melt agree") {
        const AbiFrame df(make_frame({1, 2}, {10, 20}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const char* ids[1] = {"k"};
        const char* vals[1] = {"v"};
        const AbiPlan up(dftu_lazyframe_unpivot(lf.get(), ids, 1, vals, 1));
        const AbiFrame out1 = up.collect();
        CHECK(out1.rows() == 2);
        CHECK(out1.columns() == 3);

        const AbiPlan mp(dftu_lazyframe_melt(lf.get(), ids, 1, vals, 1));
        const AbiFrame out2 = mp.collect();
        CHECK(out2.rows() == out1.rows());
        CHECK(out2.columns() == out1.columns());
    }

    TEST_CASE("dftu_lazyframe_topk keeps the largest rows") {
        const AbiFrame df(make_frame({1, 2, 3, 4}, {40, 10, 30, 20}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const AbiPlan top(dftu_lazyframe_topk(lf.get(), "v", 2, 1));
        const AbiFrame out = top.collect();
        CHECK(out.rows() == 2);
        const AbiColumn vc = out.column("v");
        CHECK(vc.i64()[0] == 40);
        CHECK(vc.i64()[1] == 30);
    }

    TEST_CASE("dftu_lazyframe_sample bounds to n rows") {
        const AbiFrame df(make_frame({1, 2, 3, 4, 5}, {1, 2, 3, 4, 5}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const AbiPlan sampled(dftu_lazyframe_sample(lf.get(), 2, 42));
        const AbiFrame out = sampled.collect();
        CHECK(out.rows() == 2);
    }

    TEST_CASE("dftu_lazyframe_is_duplicated / is_unique flag rows") {
        const AbiFrame df(make_frame({1, 1, 2}, {5, 5, 9}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        // The Bool result is an Arrow-layout bitmap: bit i of byte i/8.
        {
            const AbiPlan dup(dftu_lazyframe_is_duplicated(lf.get()));
            const AbiFrame dout = dup.collect();
            const AbiColumn dc =
                dout.column(dftu_dataframe_column_name(dout.get(), 0));
            CHECK(dc.bit(0) != 0);
            CHECK(dc.bit(1) != 0);
            CHECK(dc.bit(2) == 0);
        }
        {
            const AbiPlan uniq(dftu_lazyframe_is_unique(lf.get()));
            const AbiFrame uout = uniq.collect();
            const AbiColumn uc =
                uout.column(dftu_dataframe_column_name(uout.get(), 0));
            CHECK(uc.bit(0) == 0);
            CHECK(uc.bit(1) == 0);
            CHECK(uc.bit(2) != 0);
        }
    }

    TEST_CASE(
        "dftu_lazyframe_group_by_dynamic windows an ascending time column") {
        const AbiFrame df(make_frame({0, 1, 5, 6}, {10, 20, 30, 40}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        dftu_group_agg aggs[1] = {{"sum", "v", "v_sum"}};
        const AbiPlan windowed(dftu_lazyframe_group_by_dynamic(
            lf.get(), "k", 5, 0, aggs, 1, 0, 0));
        const AbiFrame out = windowed.collect();
        CHECK(out.rows() == 2);  // [0,5) and [5,10)
        const AbiColumn sc = out.column("v_sum");
        CHECK(sc.i64()[0] == 30);
        CHECK(sc.i64()[1] == 70);

        // `every <= 0` builds but fails at collect, not at the op call.
        const AbiPlan bad_every(dftu_lazyframe_group_by_dynamic(
            lf.get(), "k", 0, 0, aggs, 1, 0, 0));
        CHECK(dftu_lazyframe_collect(bad_every.get(), 0) == nullptr);
    }

    TEST_CASE("dftu_lazyframe_pivot and dftu_lazyframe_to_dummies reshape") {
        const AbiFrame df(make_frame({1, 2}, {10, 20}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        {
            const AbiPlan pv(
                dftu_lazyframe_pivot(lf.get(), "k", "k", "v", "first"));
            const AbiFrame pout = pv.collect();
            CHECK(pout.rows() == 2);  // distinct k: 1, 2
        }

        // An unknown index column builds but fails at collect, not the op call.
        const AbiPlan bad_pivot(
            dftu_lazyframe_pivot(lf.get(), "missing", "k", "v", "first"));
        CHECK(dftu_lazyframe_collect(bad_pivot.get(), 0) == nullptr);

        const AbiPlan dm(dftu_lazyframe_to_dummies(lf.get(), "v"));
        const AbiFrame dout = dm.collect();
        // v has distinct 10,20 -> k, v_10, v_20
        CHECK(dout.columns() == 3);
    }

    TEST_CASE("dftu_lazyframe_describe summarizes numeric columns") {
        const AbiFrame df(make_frame({1, 2, 3}, {10, 20, 30}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const AbiPlan desc(dftu_lazyframe_describe(lf.get()));
        const AbiFrame out = desc.collect();
        // One row per stat (count/null_count/mean/std/min/max).
        CHECK(out.rows() == 6);
        CHECK(out.columns() == 3);  // stat, k, v
    }

    TEST_CASE(
        "dftu_lazyframe_memory_budget and dftu_lazyframe_auto_spill "
        "still collect correctly") {
        const AbiFrame df(make_frame({3, 1, 2}, {30, 10, 20}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        {
            const AbiPlan budgeted(
                dftu_lazyframe_memory_budget(lf.get(), 1024));
            const AbiPlan sorted(
                dftu_lazyframe_sort_by(budgeted.get(), "k", 0));
            const AbiFrame out = sorted.collect();
            const AbiColumn kc = out.column("k");
            CHECK(kc.i64()[0] == 1);
            CHECK(kc.i64()[1] == 2);
            CHECK(kc.i64()[2] == 3);
        }

        const AbiPlan spill(dftu_lazyframe_auto_spill(lf.get()));
        const AbiFrame sout = spill.collect();
        CHECK(sout.rows() == 3);
    }

    TEST_CASE(
        "dftu_lazyframe_drop_duplicates of a plan with no index is unique") {
        const AbiFrame df(make_frame({1, 1, 2}, {5, 5, 9}));
        const AbiPlan lf(dftu_dataframe_lazy(df.get()));

        const AbiPlan deduped(dftu_lazyframe_drop_duplicates(lf.get()));
        const AbiFrame out = deduped.collect();
        CHECK(out.rows() == 2);
    }

    TEST_CASE("a null handle is rejected, not crashed") {
        CHECK(dftu_dataframe_lazy(nullptr) == nullptr);
        CHECK(dftu_lazyframe_collect(nullptr, 0) == nullptr);
        CHECK(dftu_lazyframe_filter(nullptr, nullptr) == nullptr);
        CHECK(dftu_lazyframe_rename(nullptr, nullptr, 0) == nullptr);
        CHECK(dftu_lazyframe_slice(nullptr, 0, 1) == nullptr);
        CHECK(dftu_lazyframe_fill_null(nullptr, i64_scalar(0)) == nullptr);
        CHECK(dftu_lazyframe_with_row_index(nullptr, "x") == nullptr);
        CHECK(dftu_lazyframe_null_count(nullptr) == nullptr);
        CHECK(dftu_lazyframe_explode(nullptr, "x") == nullptr);
        CHECK(dftu_lazyframe_unpivot(nullptr, nullptr, 0, nullptr, 0) ==
              nullptr);
        CHECK(dftu_lazyframe_melt(nullptr, nullptr, 0, nullptr, 0) == nullptr);
        CHECK(dftu_lazyframe_topk(nullptr, "x", 1, 1) == nullptr);
        CHECK(dftu_lazyframe_sample(nullptr, 1, 0) == nullptr);
        CHECK(dftu_lazyframe_is_duplicated(nullptr) == nullptr);
        CHECK(dftu_lazyframe_is_unique(nullptr) == nullptr);
        CHECK(dftu_lazyframe_group_by_dynamic(nullptr, "x", 1, 0, nullptr, 0, 0,
                                              0) == nullptr);
        CHECK(dftu_lazyframe_pivot(nullptr, "x", "y", "z", nullptr) == nullptr);
        CHECK(dftu_lazyframe_to_dummies(nullptr, "x") == nullptr);
        CHECK(dftu_lazyframe_describe(nullptr) == nullptr);
        CHECK(dftu_lazyframe_memory_budget(nullptr, 1) == nullptr);
        CHECK(dftu_lazyframe_auto_spill(nullptr) == nullptr);
        CHECK(dftu_lazyframe_drop_duplicates(nullptr) == nullptr);
        dftu_lazyframe_free(nullptr);
    }
}
