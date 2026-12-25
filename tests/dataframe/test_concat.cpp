// SPDX-License-Identifier: MIT
// Vertical concatenation and union, eager and lazy, through the C++ facade,
// the C ABI and the op registry.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

// a: k = [1, 2, null], s = [x, y, z]
DataFrame make_a() {
    DataFrame df =
        frame({"k", "s"}, i64s({1, 2, 0}, {0x03}),
              Series::strings(
                  dftu_utils_test::span_of<dstd::StringView>({"x", "y", "z"})));
    return df;
}

// b: k = [2, 4], s = [y, w]
DataFrame make_b() {
    DataFrame df =
        frame({"k", "s"}, i64s({2, 4}),
              Series::strings(
                  dftu_utils_test::span_of<dstd::StringView>({"y", "w"})));
    return df;
}

Series dict_of(dstd::Vector<dstd::String> v) {
    return Series::strings(v).dictionary_encode();
}

std::int64_t dict_size(const Series& s) { return s.handle()->child()->length; }

}  // namespace

TEST_SUITE("dataframe concat") {
    TEST_CASE("dictionary parts merge into one dictionary column") {
        Series a = dict_of({"a", "b", "a"});
        Series b = dict_of({"b", "c"});
        REQUIRE(a.encoding() ==
                dftracer::utils::dataframe::Encoding::Dictionary);
        REQUIRE(b.encoding() ==
                dftracer::utils::dataframe::Encoding::Dictionary);
        Series out =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a, &b})));
        CHECK(out.encoding() ==
              dftracer::utils::dataframe::Encoding::Dictionary);
        CHECK(texts(out) == dstd::Vector<S>{"a", "b", "a", "b", "c"});
        CHECK(dict_size(out) == 3);

        Series alone =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a})));
        CHECK(alone.encoding() ==
              dftracer::utils::dataframe::Encoding::Dictionary);
        CHECK(texts(alone) == dstd::Vector<S>{"a", "b", "a"});
    }

    TEST_CASE("dictionary parts keep nulls and accept an empty part") {
        const std::int32_t codes[] = {0, 1, 0, 1};
        const std::uint8_t valid = 0x05;
        Series va = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"p", "q"}));
        Series a = dftracer::utils::dataframe::dictionary_from_codes(
            codes, std::move(va), &valid);
        Series e = dict_of({});
        Series b = dict_of({"q", "r"});
        Series out =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a, &e, &b})));
        CHECK(out.encoding() ==
              dftracer::utils::dataframe::Encoding::Dictionary);
        CHECK(out.null_count() == 2);
        CHECK(texts(out) == dstd::Vector<S>{"p", dstd::nullopt, "p",
                                            dstd::nullopt, "q", "r"});
    }

    TEST_CASE("mixed flat and dictionary parts give a view column") {
        Series a = dict_of({"a", "b", "a"});
        Series f = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"z", "a"}));
        Series out =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a, &f})));
        CHECK(out.encoding() == dftracer::utils::dataframe::Encoding::View);
        CHECK(texts(out) == dstd::Vector<S>{"a", "b", "a", "z", "a"});
    }

    TEST_CASE("a dictionary part with a LargeString part gives wide views") {
        auto* w = new dftu_series();
        w->type = TypeId::LargeString;
        w->encoding = dftracer::utils::dataframe::Encoding::Flat;
        w->length = 2;
        w->offsets =
            dftracer::utils::dataframe::new_buffer(3 * sizeof(std::int64_t));
        w->data = dftracer::utils::dataframe::new_buffer(3);
        auto* off = reinterpret_cast<std::int64_t*>(
            dftracer::utils::dataframe::writable(w->offsets));
        off[0] = 0;
        off[1] = 1;
        off[2] = 3;
        std::memcpy(dftracer::utils::dataframe::writable(w->data), "xyy", 3);
        Series wide{w};
        Series a = dict_of({"a", "b", "a"});
        Series out =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a, &wide})));
        CHECK(out.type() == TypeId::LargeString);
        CHECK(out.encoding() == dftracer::utils::dataframe::Encoding::View);
        CHECK(texts(out) == dstd::Vector<S>{"a", "b", "a", "x", "yy"});
    }

    TEST_CASE("a dictionary column marked JSON concatenates with a flat one") {
        Series d = dict_of({"1", "2", "1"}).as_json();
        Series f =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"3"}))
                .as_json();
        Series out =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&d, &f})));
        CHECK(out.is_json());
        CHECK(texts(out) == dstd::Vector<S>{"1", "2", "1", "3"});
    }

    TEST_CASE("eager vertical keeps every row in order, nulls included") {
        DataFrame a = make_a();
        DataFrame b = make_b();
        DataFrame out = dftu_utils_test::ok(dftracer::utils::dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&a, &b})));
        CHECK(dstd::to_strings(out.names) ==
              dstd::Vector<dstd::String>{"k", "s"});
        CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, NI, 2, 4});
        CHECK(str_col(out, "s") == dstd::Vector<S>{"x", "y", "z", "y", "w"});
    }

    TEST_CASE("list and struct columns concatenate with their nulls") {
        // a: [[1, 2], null]; b: [[], [3]]
        auto part = [](dstd::Vector<std::int32_t> offs,
                       dstd::Vector<std::int64_t> vals,
                       dstd::Vector<std::int64_t> rows) {
            DataFrame df = test_types::frame(
                {"l"}, Series::list(offs, i64s(vals)).take(rows));
            return df;
        };
        DataFrame a = part({0, 2, 2}, {1, 2}, {0, -1});
        DataFrame b = part({0, 0, 1}, {3}, {0, 1});
        DataFrame out = dftu_utils_test::ok(dftracer::utils::dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&a, &b})));
        const Series& l = out.columns.front();
        REQUIRE(l.type() == TypeId::List);
        REQUIRE(l.length() == 4);
        CHECK(l.is_null(1));
        CHECK_FALSE(l.is_null(2));
        const Series flat = l.materialize();
        const std::int32_t* off = flat.offsets();
        CHECK(dstd::Vector<std::int32_t>(off, off + 5) ==
              dstd::Vector<std::int32_t>{0, 2, 2, 2, 3});
        CHECK(flat.child(0).data<std::int64_t>()[2] == 3);

        DataFrame s1;
        s1.names = dstd::make_shared_strings({"s"});
        {
            dstd::Vector<Series> f;
            f.push_back(i64s({1, 2}));
            s1.columns.push_back(Series::structs({"x"}, std::move(f)));
        }
        DataFrame s2;
        s2.names = dstd::make_shared_strings({"s"});
        {
            dstd::Vector<Series> f;
            f.push_back(i64s({3}));
            s2.columns.push_back(Series::structs({"x"}, std::move(f)));
        }
        DataFrame st = dftu_utils_test::ok(dftracer::utils::dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&s1, &s2})));
        REQUIRE(st.columns.front().type() == TypeId::Struct);
        CHECK(st.columns.front().child(0).data<std::int64_t>()[2] == 3);
    }

    TEST_CASE("lazy parity with eager under one and many morsels") {
        DataFrame a = make_a();
        DataFrame b = make_b();
        DataFrame eager =
            dftu_utils_test::ok(dftracer::utils::dataframe::concat(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::DataFrame*>({&a, &b})));
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1, 2}) {
            LazyFrame la =
                LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
            LazyFrame lb =
                LazyFrame::scan(dstd::make_shared<InMemorySource>(make_b()));
            DataFrame out = run(la.concat(lb).collect(morsel));
            CHECK(out.names == eager.names);
            CHECK(i64_col(out, "k") == i64_col(eager, "k"));
            CHECK(str_col(out, "s") == str_col(eager, "s"));
        }
    }

    TEST_CASE("lazy schema, output_schema and explain") {
        LazyFrame la =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
        LazyFrame lb =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_b()));
        LazyFrame plan = la.concat(lb);
        CHECK(plan.schema() == dstd::Vector<dstd::String>{"k", "s"});
        Schema s = plan.output_schema();
        REQUIRE(s.fields.size() == 2);
        CHECK(s.fields[0].type.id == TypeId::Int64);
        CHECK(s.fields[1].type.id == TypeId::String);
        CHECK(plan.explain().find("concat") != dstd::String::npos);
    }

    TEST_CASE("a filter after the concat applies to both sides") {
        LazyFrame la =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
        LazyFrame lb =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_b()));
        LazyFrame plan = la.concat(lb).filter(col(0) > std::int64_t{1});
        dstd::String text = plan.explain();
        CHECK(text.find("concat") < text.find("filter"));
        DataFrame out = run(plan.collect(1));
        CHECK(i64_col(out, "k") == dstd::Vector<I>{2, 2, 4});
        CHECK(str_col(out, "s") == dstd::Vector<S>{"y", "y", "w"});
    }

    TEST_CASE("the right side may itself be lazy work") {
        LazyFrame la =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
        LazyFrame lb =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_b()))
                .filter(col(0) > std::int64_t{3});
        DataFrame out = run(la.concat(lb).collect());
        CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, NI, 4});
    }

    TEST_CASE("concat then unique is union") {
        LazyFrame la =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
        LazyFrame lb =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_b()));
        DataFrame out = run(la.concat(lb).unique().collect());
        CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, NI, 4});
        CHECK(str_col(out, "s") == dstd::Vector<S>{"x", "y", "z", "w"});
    }

    TEST_CASE("refusals name the problem") {
        LazyFrame la =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(make_a()));
        DataFrame fewer = test_types::frame({"k"}, i64s({1}));
        DataFrame renamed = make_b();
        renamed.names = dstd::make_shared_strings({"k", "t"});
        DataFrame retyped = frame(
            {"k", "s"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"1"})),
            Series::strings(dftu_utils_test::span_of<dstd::StringView>({"q"})));
        dftu_utils_test::expect_error(
            la.concat(LazyFrame::scan(
                          dstd::make_shared<InMemorySource>(std::move(fewer))))
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "concat: column count differs (2 vs 1)");
        dftu_utils_test::expect_error(
            la.concat(LazyFrame::scan(dstd::make_shared<InMemorySource>(
                          std::move(renamed))))
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "concat: column 1 is 's' vs 't'");
        dftu_utils_test::expect_error(
            la.concat(LazyFrame::scan(dstd::make_shared<InMemorySource>(
                          std::move(retyped))))
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "concat: column 'k' type differs");
    }

    TEST_CASE("C ABI: concat, concat2, union and lazy concat") {
        dftu_dataframe* ah = to_abi(make_a());
        dftu_dataframe* bh = to_abi(make_b());
        REQUIRE(ah);
        REQUIRE(bh);
        const dftu_dataframe* parts[2] = {ah, bh};
        dftu_dataframe* c =
            dftu_dataframe_concat(parts, 2, DFTU_CONCAT_VERTICAL);
        REQUIRE(c);
        CHECK(dftu_dataframe_num_rows(c) == 5);
        CHECK(dftu_dataframe_num_columns(c) == 2);
        dftu_dataframe* c2 =
            dftu_dataframe_concat2(ah, bh, DFTU_CONCAT_VERTICAL);
        REQUIRE(c2);
        CHECK(dftu_dataframe_num_rows(c2) == 5);
        dftu_dataframe* u = dftu_dataframe_union(ah, bh);
        REQUIRE(u);
        CHECK(dftu_dataframe_num_rows(u) == 4);
        CHECK(dftu_dataframe_concat(parts, 0, DFTU_CONCAT_VERTICAL) == nullptr);
        CHECK(dftu_dataframe_concat(nullptr, 2, DFTU_CONCAT_VERTICAL) ==
              nullptr);
        dftu_concat_how bad_how;  // no in-range non-enumerator exists
        const int bad_how_bits = 7;
        std::memcpy(&bad_how, &bad_how_bits, sizeof(bad_how));
        CHECK(dftu_dataframe_concat2(ah, bh, bad_how) == nullptr);

        dftu_lazyframe* la = dftu_dataframe_lazy(ah);
        dftu_lazyframe* lb = dftu_dataframe_lazy(bh);
        REQUIRE(la);
        REQUIRE(lb);
        dftu_lazyframe* lc = dftu_lazyframe_concat(la, lb);
        REQUIRE(lc);
        char* text = dftu_lazyframe_explain(lc);
        REQUIRE(text);
        CHECK(dstd::String(text).find("concat") != dstd::String::npos);
        dftu_duql_string_free(text);
        dftu_dataframe* collected = dftu_lazyframe_collect(lc, 0);
        REQUIRE(collected);
        CHECK(dftu_dataframe_num_rows(collected) == 5);
        CHECK(dftu_lazyframe_concat(la, nullptr) == nullptr);

        const char* only_k[1] = {"k"};
        dftu_dataframe* one = dftu_dataframe_select(ah, only_k, 1);
        dftu_lazyframe* lone = dftu_dataframe_lazy(one);
        REQUIRE(lone);
        CHECK(dftu_lazyframe_concat(la, lone) == nullptr);

        dftu_lazyframe_free(lone);
        dftu_dataframe_free(one);
        dftu_dataframe_free(collected);
        dftu_lazyframe_free(lc);
        dftu_lazyframe_free(lb);
        dftu_lazyframe_free(la);
        dftu_dataframe_free(u);
        dftu_dataframe_free(c2);
        dftu_dataframe_free(c);
        dftu_dataframe_free(bh);
        dftu_dataframe_free(ah);
    }

    TEST_CASE(
        "registry: dftu.frame.concat, dftu.frame.union, dftu.lazy.concat") {
        dftu_dataframe* ah = to_abi(make_a());
        dftu_dataframe* bh = to_abi(make_b());
        REQUIRE(ah);
        REQUIRE(bh);
        const dftu_dataframe* fin[2] = {ah, bh};

        const dftu_op_desc* concat_op = dftu_op_find("dftu.frame.concat");
        REQUIRE(concat_op);
        CHECK(dftu_op_arity(concat_op->sig) == 2);
        OpArgs carg;
        carg.i32(2, DFTU_CONCAT_VERTICAL);
        dftu_dataframe* c = dftu_op_run_frame(concat_op, fin, 2, carg);
        REQUIRE(c);
        CHECK(dftu_dataframe_num_rows(c) == 5);
        CHECK(dftu_op_run_frame(concat_op, fin, 1, carg) == nullptr);

        const dftu_op_desc* union_op = dftu_op_find("dftu.frame.union");
        REQUIRE(union_op);
        dftu_dataframe* u = dftu_op_run_frame(union_op, fin, 2, nullptr);
        REQUIRE(u);
        CHECK(dftu_dataframe_num_rows(u) == 4);

        dftu_lazyframe* la = dftu_dataframe_lazy(ah);
        dftu_lazyframe* lb = dftu_dataframe_lazy(bh);
        const dftu_lazyframe* lin[2] = {la, lb};
        const dftu_op_desc* lazy_op = dftu_op_find("dftu.lazy.concat");
        REQUIRE(lazy_op);
        CHECK(dftu_op_arity(lazy_op->sig) == 2);
        dftu_lazyframe* lc = dftu_op_run_lazy(lazy_op, lin, 2, nullptr);
        REQUIRE(lc);
        dftu_dataframe* collected = dftu_lazyframe_collect(lc, 0);
        REQUIRE(collected);
        CHECK(dftu_dataframe_num_rows(collected) == 5);

        dftu_dataframe_free(collected);
        dftu_lazyframe_free(lc);
        dftu_lazyframe_free(lb);
        dftu_lazyframe_free(la);
        dftu_dataframe_free(u);
        dftu_dataframe_free(c);
        dftu_dataframe_free(bh);
        dftu_dataframe_free(ah);
    }
}
