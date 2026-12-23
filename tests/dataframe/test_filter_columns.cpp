// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/expr_ok.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <initializer_list>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

DataFrame run(dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    DataFrame out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
    for (Series& c : out.columns) c = c.materialize();
    return out;
}

DataFrame two_ints(std::initializer_list<std::int64_t> a,
                   std::initializer_list<std::uint8_t> av,
                   std::initializer_list<std::int64_t> b,
                   std::initializer_list<std::uint8_t> bv) {
    DataFrame d;
    d.names = dstd::make_shared_strings({"a", "b"});
    const auto n = static_cast<std::int64_t>(a.size());
    d.columns.push_back(
        Series::flat_i64(a.begin(), n, av.size() == 0 ? nullptr : av.begin()));
    d.columns.push_back(
        Series::flat_i64(b.begin(), n, bv.size() == 0 ? nullptr : bv.begin()));
    return d;
}

dstd::Vector<std::int64_t> column_of(const DataFrame& d,
                                     dstd::StringView name) {
    const Series& s = d.column(name);
    return {s.data<std::int64_t>(), s.data<std::int64_t>() + s.length()};
}

}  // namespace

TEST_CASE("filter keeps the rows where a column is at least another") {
    DataFrame d = two_ints({1, 5, 3}, {}, {2, 4, 3}, {});
    DataFrame out = run(
        d.lazy().filter(expr_cmp_expr(CmpOp::Ge, col(0), col(1))).collect(2));
    CHECK(column_of(out, "a") == dstd::Vector<std::int64_t>{5, 3});
    CHECK(column_of(out, "b") == dstd::Vector<std::int64_t>{4, 3});
}

TEST_CASE("a null on either side leaves the row out") {
    // a = 1, null, 3 and b = 2, 4, null; only row 0 has both sides.
    DataFrame d = two_ints({1, 0, 3}, {0x05}, {2, 4, 0}, {0x03});
    DataFrame out = run(
        d.lazy().filter(expr_cmp_expr(CmpOp::Lt, col(0), col(1))).collect(2));
    REQUIRE(out.num_rows() == 1);
    CHECK(column_of(out, "a")[0] == 1);
}

TEST_CASE("columns that cannot compare fail with an error naming both types") {
    DataFrame d;
    d.names = dstd::make_shared_strings({"s", "i"});
    dstd::Vector<dstd::StringView> words{"a", "b"};
    dstd::Vector<std::int64_t> ints{1, 2};
    d.columns.push_back(
        Series::strings(dstd::Span<const dstd::StringView>(words)));
    d.columns.push_back(Series::flat_i64(ints.data(), 2));
    const auto collected =
        dftracer::utils::default_runtime()
            .submit(d.lazy()
                        .filter(expr_cmp_expr(CmpOp::Lt, col(0), col(1)))
                        .collect(2))
            .get();
    REQUIRE_FALSE(collected.has_value());
    const dstd::String msg = collected.error().c_str();
    CHECK(msg.find("string") != dstd::String::npos);
    CHECK((msg.find("int64") != dstd::String::npos ||
           msg.find("integer") != dstd::String::npos));
}

TEST_CASE("the lazy filter equals the eager filter of the same mask") {
    DataFrame d = two_ints({1, 5, 3, 9, 2}, {}, {2, 4, 3, 1, 8}, {});
    const Expr pred = expr_cmp_expr(CmpOp::Gt, col(0), col(1));
    dstd::Vector<const Series*> inputs{&d.columns[0], &d.columns[1]};
    DataFrame eager = d.filter(dftu_utils_test::eval_ok(pred, inputs));
    DataFrame lazy = run(d.lazy().filter(pred).collect(2));
    CHECK(column_of(lazy, "a") == column_of(eager, "a"));
    CHECK(column_of(lazy, "b") == column_of(eager, "b"));
    CHECK(column_of(lazy, "a") == dstd::Vector<std::int64_t>{5, 9});
}

namespace {

// A mask is true or false for each row: another length is an error, never a
// read past the rows of the frame or of the mask.
DataFrame ramp_frame(std::int64_t rows) {
    dstd::Vector<std::int64_t> values(static_cast<std::size_t>(rows));
    for (std::size_t i = 0; i < values.size(); ++i)
        values[i] = static_cast<std::int64_t>(i);
    DataFrame d;
    d.names = dstd::make_shared_strings({"a"});
    d.columns.push_back(Series::flat_i64(values.data(), rows));
    return d;
}

Series ones_mask(std::int64_t rows) {
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>(rows / 8 + 1),
                                    0xFF);
    return Series::flat(TypeId::Bool, bits.data(), rows);
}

}  // namespace

// DataFrame::filter takes a mask of one flag for each row; a caller that gets a
// mask from a user checks the length first (the C ABI and Python do).
TEST_CASE("a mask of one flag for each row keeps the rows it marks") {
    constexpr std::int64_t N = std::int64_t{1} << 16;
    const DataFrame d = ramp_frame(N);
    CHECK(d.filter(ones_mask(N)).num_rows() == N);
    CHECK(d.head(0).filter(ones_mask(0)).num_rows() == 0);
}

TEST_CASE("a lazy mask of another length than the frame fails the collect") {
    const DataFrame d = ramp_frame(100);
    for (const std::int64_t length : {std::int64_t{101}, std::int64_t{99}}) {
        CAPTURE(length);
        const auto got =
            dftracer::utils::default_runtime()
                .submit(d.lazy().filter_mask(ones_mask(length)).collect())
                .get();
        REQUIRE_FALSE(got.has_value());
        const dstd::String message(got.error().message());
        CHECK(message.find("Boolean index has wrong length") !=
              dstd::String::npos);
    }
    CHECK(run(d.lazy().filter_mask(ones_mask(100)).collect()).num_rows() ==
          100);
}

// A head, slice or tail above a mask step ends its read early, but the mask
// still has to match the rows: the plan reads the rest of the input to see it.
TEST_CASE(
    "a lazy mask longer than the frame fails under a head, slice or tail") {
    const DataFrame d = ramp_frame(100);
    const auto fails = [](const LazyFrame& lf, std::int64_t batch) {
        const auto got =
            dftracer::utils::default_runtime().submit(lf.collect(batch)).get();
        return !got.has_value() &&
               dstd::String(got.error().message())
                       .find("Boolean index has wrong length") !=
                   dstd::String::npos;
    };
    for (const std::int64_t batch : {std::int64_t{0}, std::int64_t{1},
                                     std::int64_t{7}, std::int64_t{4096}}) {
        CAPTURE(batch);
        const LazyFrame masked = d.lazy().filter_mask(ones_mask(101));
        CHECK(fails(masked.head(1), batch));
        CHECK(fails(masked.slice(2, 3), batch));
        CHECK(fails(masked.tail(1), batch));
        CHECK(fails(masked.head(0), batch));
        CHECK(fails(masked.tail(0), batch));
        CHECK(fails(d.lazy().concat(masked).tail(0), batch));
        CHECK(fails(masked.concat(d.lazy()).tail(0), batch));
        const LazyFrame whole = d.lazy().filter_mask(ones_mask(100));
        CHECK(run(whole.head(1).collect(batch)).num_rows() == 1);
        CHECK(run(whole.slice(2, 3).collect(batch)).num_rows() == 3);
        CHECK(run(whole.tail(1).collect(batch)).num_rows() == 1);
        CHECK(run(whole.tail(0).collect(batch)).num_rows() == 0);
        CHECK(run(d.lazy().concat(whole).tail(0).collect(batch)).num_rows() ==
              0);
        CHECK(run(d.lazy().head(1).collect(batch)).num_rows() == 1);
        CHECK(run(d.lazy().tail(0).collect(batch)).num_rows() == 0);
    }
}

// A mask is a Bool Series: the plan refuses any other type when it is built,
// as the eager filter does, and not when it runs. An empty mask of any type
// stays, because it has no flags to misread and fails on the length alone.
TEST_CASE("a lazy filter_mask refuses a mask that is not Bool at build") {
    const DataFrame d = ramp_frame(100);
    const auto built = [&](const Series& mask) {
        return d.lazy().filter_mask(mask.share()).status().has_value();
    };
    CHECK(built(ones_mask(100)));
    CHECK(built(ones_mask(0)));
    CHECK(built(Series::flat_i64(nullptr, 0)));
    const dstd::Vector<std::int64_t> ints(100, 1);
    CHECK_FALSE(built(Series::flat_i64(ints.data(), 100)));
    const dstd::Vector<double> floats(100, 1.0);
    CHECK_FALSE(built(Series::flat(TypeId::Float64, floats.data(), 100)));
    const auto got =
        dftracer::utils::default_runtime()
            .submit(d.lazy()
                        .filter_mask(Series::flat_i64(ints.data(), 100))
                        .collect())
            .get();
    REQUIRE_FALSE(got.has_value());
    CHECK(dstd::String(got.error().message()).find("must be a Bool Series") !=
          dstd::String::npos);
}
