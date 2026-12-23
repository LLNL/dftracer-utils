// SPDX-License-Identifier: MIT
// A group transform of a plan with a row index: the label columns of the index
// are no value column, so they are never shifted, summed or ranked, the rows
// keep their labels, and a key that is an index level is still a key. The
// values equal those of the same transform over a frame that has no index.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;
using test_types::i64s;
using test_types::materialized;

namespace {

using Cells = dstd::Vector<dstd::Optional<double>>;

Cells as_doubles(const DataFrame& df, dstd::StringView name) {
    const Series c = materialized(df, name);
    Cells out;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        if (c.is_null(i))
            out.emplace_back(dstd::nullopt);
        else if (c.type() == TypeId::Float64)
            out.emplace_back(c.data<double>()[i]);
        else
            out.emplace_back(static_cast<double>(c.data<std::int64_t>()[i]));
    }
    return out;
}

dstd::Vector<dstd::String> index_of(const DataFrame& df) {
    dstd::Vector<dstd::String> out;
    for (const dstd::SharedString& n : df.index_names())
        out.emplace_back(dstd::StringView(n));
    return out;
}

DataFrame indexed() {
    DataFrame df = test_types::frame(
        {"k1", "k2", "a", "v"}, i64s({1, 2, 3, 4, 5, 6}),
        i64s({10, 10, 20, 20, 10, 20}), i64s({1, 1, 2, 2, 1, 2}),
        i64s({10, 20, 30, 40, 50, 60}));
    const dstd::StringView index[] = {"k1", "k2"};
    return ok(df.with_index(index));
}

// The same columns the transform reads, with no index.
DataFrame bare(bool key_in_index) {
    if (key_in_index)
        return test_types::frame({"k1", "v"}, i64s({1, 2, 3, 4, 5, 6}),
                                 i64s({10, 20, 30, 40, 50, 60}));
    return test_types::frame({"a", "v"}, i64s({1, 1, 2, 2, 1, 2}),
                             i64s({10, 20, 30, 40, 50, 60}));
}

DataFrame transform(const DataFrame& df, dstd::String key, GroupwiseOp op,
                    std::int64_t n) {
    const dstd::Vector<dstd::String> keys = {std::move(key)};
    auto plan =
        df.lazy().group_by(keys).transform(op, n, RankMethod::Average, true);
    return test_types::run(ok(std::move(plan)).collect());
}

struct Case {
    GroupwiseOp op;
    std::int64_t n;
    bool picks;
};

}  // namespace

TEST_CASE(
    "a group transform of an indexed plan keeps the labels and the values") {
    const Case cases[] = {{GroupwiseOp::CumSum, 0, false},
                          {GroupwiseOp::CumMax, 0, false},
                          {GroupwiseOp::CumMin, 0, false},
                          {GroupwiseOp::CumProd, 0, false},
                          {GroupwiseOp::Diff, 0, false},
                          {GroupwiseOp::PctChange, 0, false},
                          {GroupwiseOp::Rank, 0, false},
                          {GroupwiseOp::Shift, 1, false},
                          {GroupwiseOp::Shift, -1, false},
                          {GroupwiseOp::FFill, 0, false},
                          {GroupwiseOp::BFill, 0, false},
                          {GroupwiseOp::RollingSum, 2, false},
                          {GroupwiseOp::RollingMean, 2, false},
                          {GroupwiseOp::Head, 1, true},
                          {GroupwiseOp::Tail, 1, true},
                          {GroupwiseOp::Nth, 0, true}};
    for (const bool key_in_index : {false, true}) {
        for (const Case& c : cases) {
            INFO("op=" << static_cast<int>(c.op) << " n=" << c.n
                       << " key_in_index=" << key_in_index);
            const DataFrame got =
                transform(indexed(), key_in_index ? "k1" : "a", c.op, c.n);
            const DataFrame want = transform(
                bare(key_in_index), key_in_index ? "k1" : "a", c.op, c.n);
            CHECK(index_of(got) == dstd::Vector<dstd::String>{"k1", "k2"});
            for (std::size_t i = 0; i < want.names.size(); ++i) {
                const dstd::StringView name = want.names[i];
                INFO("column=" << name);
                CHECK(as_doubles(got, name) == as_doubles(want, name));
            }
            // A row keeps its own label: the labels are those of the input
            // rows that are still there.
            const Cells k1 = as_doubles(got, "k1");
            const Cells k2 = as_doubles(got, "k2");
            REQUIRE(k1.size() == k2.size());
            const Cells all_k1 = as_doubles(indexed(), "k1");
            const Cells all_k2 = as_doubles(indexed(), "k2");
            if (!c.picks) {
                CHECK(k1 == all_k1);
                CHECK(k2 == all_k2);
            } else {
                for (std::size_t i = 0; i < k1.size(); ++i) {
                    bool found = false;
                    for (std::size_t j = 0; j < all_k1.size(); ++j)
                        found =
                            found || (k1[i] == all_k1[j] && k2[i] == all_k2[j]);
                    CHECK(found);
                }
            }
        }
    }
}

TEST_CASE("a counter transform of an indexed plan numbers the rows") {
    for (const bool key_in_index : {false, true}) {
        for (const GroupwiseOp op :
             {GroupwiseOp::CumCount, GroupwiseOp::NGroup}) {
            const DataFrame got =
                transform(indexed(), key_in_index ? "k1" : "a", op, 0);
            const DataFrame want =
                transform(bare(key_in_index), key_in_index ? "k1" : "a", op, 0);
            REQUIRE(got.names.size() == 1);
            REQUIRE(want.names.size() == 1);
            CHECK(as_doubles(got, got.names[0]) ==
                  as_doubles(want, want.names[0]));
        }
    }
}

namespace {

// Columns `name`, g and v; `name` is the index when `as_index`.
DataFrame named_frame(dstd::StringView name, bool as_index) {
    DataFrame df = test_types::frame(
        {dstd::String(name), dstd::String("g"), dstd::String("v")},
        i64s({90, 91, 90, 91, 92, 93}), i64s({1, 2, 1, 2, 1, 2}),
        i64s({10, 20, 30, 40, 50, 60}));
    if (!as_index) return df;
    const dstd::StringView index[] = {name};
    return ok(df.with_index(index));
}

// The names the transforms use for their temporary columns, and one that a
// name already taken by the first prefix would move to.
const char* const SCRATCH[] = {
    "__dftu_row__",  "__dftu_rn__",   "__dftu_rev_row__", "__dftu_w_0__",
    "__dftu_nn_0__", "__dftu_rk_0__", "__dftu_res_0__",   "__dftu_noratio_0__",
    "__dftu1_row__", "__dftu_trow__"};

}  // namespace

TEST_CASE("a column or an index label named like a temporary column is safe") {
    const Case cases[] = {
        {GroupwiseOp::CumSum, 0, false}, {GroupwiseOp::CumMax, 0, false},
        {GroupwiseOp::CumMin, 0, false}, {GroupwiseOp::CumProd, 0, false},
        {GroupwiseOp::Diff, 0, false},   {GroupwiseOp::PctChange, 0, false},
        {GroupwiseOp::Rank, 0, false},   {GroupwiseOp::Shift, 1, false},
        {GroupwiseOp::Shift, -1, false}, {GroupwiseOp::FFill, 0, false},
        {GroupwiseOp::BFill, 0, false},  {GroupwiseOp::RollingSum, 2, false},
        {GroupwiseOp::Head, 1, true},    {GroupwiseOp::Tail, 1, true},
        {GroupwiseOp::Nth, 0, true},     {GroupwiseOp::CumCount, 0, false},
        {GroupwiseOp::NGroup, 0, false}};
    for (const char* const name : SCRATCH) {
        for (const bool as_index : {false, true}) {
            for (const Case& c : cases) {
                INFO("name=" << name << " as_index=" << as_index
                             << " op=" << static_cast<int>(c.op));
                const DataFrame got =
                    transform(named_frame(name, as_index), "g", c.op, c.n);
                const DataFrame want =
                    transform(named_frame("i", as_index), "g", c.op, c.n);
                const bool counter = c.op == GroupwiseOp::CumCount ||
                                     c.op == GroupwiseOp::NGroup;
                REQUIRE(got.names.size() == want.names.size());
                for (std::size_t j = 0; j < want.names.size(); ++j)
                    CHECK(as_doubles(got, got.names[j]) ==
                          as_doubles(want, want.names[j]));
                CHECK(index_of(got).size() == index_of(want).size());
                if (as_index && !counter) CHECK(index_of(got)[0] == name);
            }
        }
    }
}

TEST_CASE("a counter is one data column, even when an index is named like it") {
    for (const bool key_is_label : {false, true}) {
        for (const GroupwiseOp op :
             {GroupwiseOp::CumCount, GroupwiseOp::NGroup}) {
            const char* const out =
                op == GroupwiseOp::CumCount ? "cumcount" : "ngroup";
            const DataFrame got = transform(named_frame(out, true),
                                            key_is_label ? out : "g", op, 0);
            const DataFrame want = transform(named_frame("i", true),
                                             key_is_label ? "i" : "g", op, 0);
            INFO("op=" << out << " key_is_label=" << key_is_label);
            REQUIRE(got.names.size() == 1);
            CHECK(got.names[0] == out);
            CHECK(index_of(got).empty());
            CHECK(as_doubles(got, got.names[0]) ==
                  as_doubles(want, want.names[0]));
        }
    }
}
