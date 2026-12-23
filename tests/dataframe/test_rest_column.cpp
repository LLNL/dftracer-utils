// SPDX-License-Identifier: MIT
// A scan whose morsels carry columns the plan schema does not declare: every
// op that keeps rows keeps them, equal to a plan that declares them.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/internal/node_registry.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using Names = dstd::Vector<dstd::String>;
using Cells = dstd::Vector<dstd::Optional<std::int64_t>>;
constexpr std::int64_t NUL = -999;

Series ints(dstd::Vector<std::int64_t> v) {
    dstd::Vector<std::int64_t> data(v);
    dstd::Vector<std::uint8_t> valid((v.size() + 7) / 8, 0);
    bool nulls = false;
    for (std::size_t i = 0; i < v.size(); ++i) {
        if (v[i] == NUL) {
            nulls = true;
            data[i] = 0;
        } else {
            valid[i / 8] |= static_cast<std::uint8_t>(1u << (i % 8));
        }
    }
    return Series::flat_i64(data.data(), static_cast<std::int64_t>(v.size()),
                            nulls ? valid.data() : nullptr);
}

// One morsel: its columns by name, a list column `l` among them when asked.
struct Part {
    dstd::Vector<dstd::Pair<dstd::String, dstd::Vector<std::int64_t>>> cols;
};

// m0: a, b, x; m1: a, b, x, y; m2: a, b. (1,20,101) and (1,20,103) differ
// only in x; (4,30,null x) and m2's (4,30) are one row; m2 repeats (6,80).
dstd::Vector<Part> parts() {
    return {
        {{{"a", {3, 1, 4, 1}},
          {"b", {10, 20, 30, 20}},
          {"x", {100, 101, NUL, 103}}}},
        {{{"a", {5, 9, 2}},
          {"b", {NUL, 60, 70}},
          {"x", {200, 201, 202}},
          {"y", {1000, 1001, 1002}}}},
        {{{"a", {6, 4, 6}}, {"b", {80, 30, 80}}}},
    };
}

dstd::Vector<Part> plain_parts() {
    return {{{{"a", {2, 1}}, {"b", {5, 6}}}}, {{{"a", {3}}, {"b", {7}}}}};
}

Series list_column(std::int64_t rows) {
    dstd::Vector<std::int32_t> offs{0};
    dstd::Vector<std::int64_t> values;
    for (std::int64_t i = 0; i < rows; ++i) {
        for (std::int64_t k = 0; k <= i % 3; ++k) values.push_back(i * 10 + k);
        offs.push_back(static_cast<std::int32_t>(values.size()));
    }
    return Series::list(offs, ints(values));
}

class PartsCursor : public dataframe::Cursor {
   public:
    PartsCursor(dstd::Vector<Part> parts, bool with_list)
        : parts_(std::move(parts)), with_list_(with_list) {}

    dftracer::utils::coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t) override {
        if (next_ >= parts_.size())
            co_return dataframe::MorselResult(dstd::nullopt);
        const Part& p = parts_[next_];
        dataframe::Morsel m;
        m.batch_index = static_cast<std::int64_t>(next_++);
        m.rows = static_cast<std::int64_t>(p.cols.front().second.size());
        auto& d = m.dyn_state();
        d.intern = intern_;
        for (const auto& [name, values] : p.cols) {
            d.name_ids.push_back(intern_->get_or_insert(name));
            m.columns.push_back(ints(values));
        }
        if (with_list_) {
            d.name_ids.push_back(intern_->get_or_insert("l"));
            m.columns.push_back(list_column(m.rows));
        }
        co_return dataframe::MorselResult(std::move(m));
    }

   private:
    dstd::Vector<Part> parts_;
    bool with_list_;
    dstd::SharedPtr<dstd::StringIntern> intern_ =
        dstd::make_shared<dstd::StringIntern>();
    std::size_t next_ = 0;
};

// Declares a and b (and l) only; with `declare_all` it declares x and y too
// and returns nothing undeclared.
class PartsSource : public dataframe::Source {
   public:
    PartsSource(dstd::Vector<Part> parts, bool declare_all, bool with_list)
        : parts_(std::move(parts)),
          declare_all_(declare_all),
          with_list_(with_list) {}

    dataframe::Schema schema() const override {
        dataframe::Schema s;
        Names names{"a", "b"};
        if (declare_all_) names.insert(names.end(), {"x", "y"});
        for (const dstd::String& n : names)
            s.fields.push_back(
                dataframe::Field{n, dataframe::scalar(TypeId::Int64), true});
        if (with_list_)
            s.fields.push_back(dataframe::Field{
                "l", dataframe::list_of(dataframe::scalar(TypeId::Int64)),
                true});
        return s;
    }

    bool undeclared_columns() const override { return !declare_all_; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<PartsCursor>(parts_, with_list_);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

   private:
    dstd::Vector<Part> parts_;
    bool declare_all_;
    bool with_list_;
};

// A source declaring `declared` of each part's columns.
class RightSource : public dataframe::Source {
   public:
    RightSource(dstd::Vector<Part> parts, Names declared)
        : parts_(std::move(parts)), declared_(std::move(declared)) {}

    dataframe::Schema schema() const override {
        dataframe::Schema s;
        for (const dstd::String& n : declared_)
            s.fields.push_back(
                dataframe::Field{n, dataframe::scalar(TypeId::Int64), true});
        return s;
    }

    bool undeclared_columns() const override { return true; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<PartsCursor>(parts_, false);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

   private:
    dstd::Vector<Part> parts_;
    Names declared_;
};

// Declares a and w; x and z are undeclared.
LazyFrame right_side() {
    return LazyFrame::scan(dstd::make_shared<RightSource>(
        dstd::Vector<Part>{{{{"a", {1, 5, 6}},
                             {"w", {7, 8, 9}},
                             {"x", {11, 12, 13}},
                             {"z", {21, 22, 23}}}}},
        Names{"a", "w"}));
}

LazyFrame rest_scan(bool with_list = false) {
    return LazyFrame::scan(
        dstd::make_shared<PartsSource>(parts(), false, with_list));
}

// One morsel declaring only `a`: `f` (Float64, a NaN in row 1) and `n` (Int64,
// a null in row 2) are undeclared, and the declared column holds no null or
// NaN.
class FloatCursor : public dataframe::Cursor {
   public:
    dftracer::utils::coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t) override {
        if (done_) co_return dataframe::MorselResult(dstd::nullopt);
        done_ = true;
        const double f[4] = {1.0, std::numeric_limits<double>::quiet_NaN(), 3.0,
                             4.0};
        dataframe::Morsel m;
        m.rows = 4;
        auto& d = m.dyn_state();
        d.intern = intern_;
        d.name_ids.push_back(intern_->get_or_insert("a"));
        m.columns.push_back(ints({1, 2, 3, 4}));
        d.name_ids.push_back(intern_->get_or_insert("f"));
        m.columns.push_back(Series::flat_f64(f, 4));
        d.name_ids.push_back(intern_->get_or_insert("n"));
        m.columns.push_back(ints({5, 6, NUL, 8}));
        co_return dataframe::MorselResult(std::move(m));
    }

   private:
    dstd::SharedPtr<dstd::StringIntern> intern_ =
        dstd::make_shared<dstd::StringIntern>();
    bool done_ = false;
};

class FloatSource : public dataframe::Source {
   public:
    dataframe::Schema schema() const override {
        dataframe::Schema s;
        s.fields.push_back(
            dataframe::Field{"a", dataframe::scalar(TypeId::Int64), true});
        return s;
    }

    bool undeclared_columns() const override { return true; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<FloatCursor>();
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }
};

LazyFrame float_rest_scan() {
    return LazyFrame::scan(dstd::make_shared<FloatSource>());
}

LazyFrame declared_scan(bool with_list = false) {
    return LazyFrame::scan(
        dstd::make_shared<PartsSource>(parts(), true, with_list));
}

DataFrame run(const LazyFrame& lf) {
    DataFrame out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(lf.collect()).get());
    for (Series& c : out.columns) c = c.materialize();
    return out;
}

dstd::String cell(const Series& c, std::int64_t i) {
    return c.is_null(i) ? dstd::String("null")
                        : dataframe::cell_to_string(c, i);
}

dstd::Vector<dstd::String> column(const DataFrame& f, dstd::StringView name) {
    const auto it = std::find(f.names.begin(), f.names.end(), name);
    REQUIRE(it != f.names.end());
    const Series& c = f.columns[static_cast<std::size_t>(it - f.names.begin())];
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = 0; i < f.num_rows(); ++i) out.push_back(cell(c, i));
    return out;
}

// Equal columns by name: the undeclared ones follow the plan's columns, so
// their position differs from a plan that declares them.
void check_same(const DataFrame& got, const DataFrame& want) {
    Names g = dstd::to_strings(got.names), w = dstd::to_strings(want.names);
    std::sort(g.begin(), g.end());
    std::sort(w.begin(), w.end());
    REQUIRE(g == w);
    REQUIRE(got.num_rows() == want.num_rows());
    for (const dstd::String& name : g) {
        CAPTURE(name);
        CHECK(column(got, name) == column(want, name));
    }
}

using Op = LazyFrame (*)(const LazyFrame&);

dstd::Optional<LazyFrame> refuse_other(const LazyFrame&) {
    return dstd::nullopt;
}

dstd::Optional<LazyFrame> keep_other(const LazyFrame& other) { return other; }

LazyFrame lookup_side() {
    DataFrame side =
        test_types::frame({"a", "w"}, ints({1, 5, 6}), ints({7, 8, 9}));
    return LazyFrame::scan(
        dstd::make_shared<dataframe::InMemorySource>(std::move(side)));
}

class PassNode final : public NodeImpl {
   public:
    dstd::Result<Schema> output_schema(const Schema& in,
                                       const OpArgs&) const override {
        return in;
    }

    dstd::Result<dstd::UniquePtr<Cursor>> open(
        dstd::UniquePtr<Cursor> input, dstd::Span<const dstd::String>,
        const OpArgs&, std::uint64_t,
        dstd::SharedPtr<RunCounters>) const override {
        return input;
    }
};

}  // namespace

TEST_SUITE("rest column") {
    TEST_CASE("a plain collect returns every scanned column") {
        check_same(run(rest_scan()), run(declared_scan()));
        CHECK(dstd::to_strings(run(rest_scan()).names) ==
              Names{"a", "b", "x", "y"});
    }

    TEST_CASE("every op that moves rows keeps the undeclared columns") {
        const dstd::Vector<dstd::Pair<const char*, Op>> ops = {
            {"filter",
             [](const LazyFrame& l) {
                 return l.filter(col(0) > std::int64_t{2});
             }},
            {"head", [](const LazyFrame& l) { return l.head(5); }},
            {"slice", [](const LazyFrame& l) { return l.slice(2, 4); }},
            {"tail", [](const LazyFrame& l) { return l.tail(4); }},
            {"take", [](const LazyFrame& l) { return l.take({4, 0, 7, 5}); }},
            {"reverse", [](const LazyFrame& l) { return l.reverse(); }},
            {"sort", [](const LazyFrame& l) { return l.sort_by("a"); }},
            {"sort multi",
             [](const LazyFrame& l) {
                 return l.sort_by_multi({"a", "b"},
                                        dstd::Vector<bool>{false, true});
             }},
            {"sample", [](const LazyFrame& l) { return l.sample(4, 7); }},
            {"head_by", [](const LazyFrame& l) { return l.head_by({"a"}, 1); }},
            {"topk", [](const LazyFrame& l) { return l.topk("a", 3); }},
            {"with_row_index",
             [](const LazyFrame& l) { return l.with_row_index("idx"); }},
            {"with_column",
             [](const LazyFrame& l) {
                 return l.with_column("c", col(0) + col(1));
             }},
            {"concat", [](const LazyFrame& l) { return l.concat(l); }},
            {"left join",
             [](const LazyFrame& l) {
                 return l.join(lookup_side(), {"a"}, dataframe::JoinHow::Left);
             }},
            {"unique on a subset",
             [](const LazyFrame& l) { return l.unique({"a"}); }},
        };
        for (const auto& [name, op] : ops) {
            CAPTURE(name);
            check_same(run(op(rest_scan())), run(op(declared_scan())));
        }
    }

    TEST_CASE("a select that names the rest column keeps it") {
        check_same(
            run(rest_scan().select({"b", "a", "__rest"}).sort_by("a")),
            run(declared_scan().select({"b", "a", "x", "y"}).sort_by("a")));
        CHECK(rest_scan().select({"b", "a", "__rest"}).schema() ==
              Names{"b", "a"});
    }

    TEST_CASE("a derived column keeps its position for later ops") {
        const auto plan = [](const LazyFrame& l) {
            return l.with_column("c", col(0) * dataframe::lit(std::int64_t{2}))
                .filter(col(2) > std::int64_t{6});
        };
        DataFrame out = run(plan(rest_scan()));
        // The undeclared columns stand where the scan gives them, as declared
        // ones would.
        CHECK(dstd::to_strings(out.names) == Names{"a", "b", "x", "y", "c"});
        CHECK(dstd::to_strings(run(plan(declared_scan())).names) ==
              dstd::to_strings(out.names));
        CHECK(column(out, "c") ==
              dstd::Vector<dstd::String>{"8", "10", "18", "12", "8", "12"});
        CHECK(column(out, "x")[0] == "null");
        CHECK(column(out, "y")[2] == "1001");
    }

    TEST_CASE("a select of a column the plan does not name fails") {
        const auto got =
            dftracer::utils::default_runtime()
                .submit(rest_scan().sort_by("a").select({"x"}).collect())
                .get();
        CHECK_FALSE(got.has_value());
    }

    TEST_CASE("a plan moves onto a source that declares more columns") {
        const LazyFrame over_rest =
            rest_scan()
                .with_column("c", col(0) * dataframe::lit(std::int64_t{2}))
                .sort_by("b")
                .filter(col(2) > std::int64_t{6});
        const auto wider = dataframe::detail::rebase_wider(
            over_rest, dstd::make_shared<PartsSource>(parts(), true, false),
            refuse_other, keep_other);
        REQUIRE(wider.has_value());
        CHECK(wider->schema() == Names{"a", "b", "x", "y", "c"});
        check_same(run(*wider), run(over_rest));
        // drop_nulls reads every column, so the plan does not move.
        CHECK_FALSE(dataframe::detail::rebase_wider(
                        rest_scan().drop_nulls(),
                        dstd::make_shared<PartsSource>(parts(), true, false),
                        refuse_other, keep_other)
                        .has_value());
    }

    TEST_CASE(
        "a join moves and its right plan takes the widening it is given") {
        const LazyFrame joined =
            rest_scan().join(lookup_side(), {"a"}, dataframe::JoinHow::Left);
        const auto widen_right = [](const LazyFrame& other) {
            return dstd::Optional<LazyFrame>(other.with_column(
                "x", col(1) * dataframe::lit(std::int64_t{1})));
        };
        const auto wider = dataframe::detail::rebase_wider(
            joined, dstd::make_shared<PartsSource>(parts(), true, false),
            refuse_other, widen_right);
        REQUIRE(wider.has_value());
        const Names names = wider->schema();
        // The left side now names x too, so the right one takes the suffix.
        CHECK(std::count(names.begin(), names.end(), "x") == 1);
        CHECK(std::count(names.begin(), names.end(), "x_right") == 1);
        // The same move with a right plan that stays as it is refuses a new
        // left column that the right plan names.
        const LazyFrame right_x = lookup_side().with_column(
            "x", col(1) * dataframe::lit(std::int64_t{1}));
        CHECK_FALSE(
            dataframe::detail::rebase_wider(
                rest_scan().join(right_x, {"a"}, dataframe::JoinHow::Left),
                dstd::make_shared<PartsSource>(parts(), true, false),
                refuse_other, keep_other)
                .has_value());
        // A right plan that cannot take the widening stops the move.
        CHECK_FALSE(dataframe::detail::rebase_wider(
                        joined,
                        dstd::make_shared<PartsSource>(parts(), true, false),
                        refuse_other, refuse_other)
                        .has_value());
    }

    TEST_CASE("a concat moves when its other plan moves to the same columns") {
        const LazyFrame both = rest_scan().concat(rest_scan());
        const auto widen = [](const LazyFrame& other) {
            return dataframe::detail::rebase_wider(
                other, dstd::make_shared<PartsSource>(parts(), true, false),
                refuse_other, keep_other);
        };
        const auto wider = dataframe::detail::rebase_wider(
            both, dstd::make_shared<PartsSource>(parts(), true, false), widen,
            keep_other);
        REQUIRE(wider.has_value());
        CHECK(wider->schema() == Names{"a", "b", "x", "y"});
        check_same(run(*wider), run(both));
        // An other plan that stays narrower would misalign the columns.
        CHECK_FALSE(dataframe::detail::rebase_wider(
                        both,
                        dstd::make_shared<PartsSource>(parts(), true, false),
                        [](const LazyFrame& other) {
                            return dstd::Optional<LazyFrame>(other);
                        },
                        keep_other)
                        .has_value());
        CHECK_FALSE(dataframe::detail::rebase_wider(
                        both,
                        dstd::make_shared<PartsSource>(parts(), true, false),
                        refuse_other, keep_other)
                        .has_value());
    }

    TEST_CASE("explode keeps the undeclared columns") {
        check_same(run(rest_scan(true).explode("l")),
                   run(declared_scan(true).explode("l")));
    }

    TEST_CASE("drop_nulls drops a row with a null in an undeclared column") {
        DataFrame out = run(rest_scan().drop_nulls());
        CHECK(dstd::to_strings(out.names) == Names{"a", "b", "x", "y"});
        CHECK(out.num_rows() == 8);
        CHECK(column(out, "x") ==
              dstd::Vector<dstd::String>{"100", "101", "103", "201", "202",
                                         "null", "null", "null"});

        DataFrame floats = run(float_rest_scan());
        DataFrame lazy = run(float_rest_scan().drop_nulls());
        REQUIRE(lazy.num_rows() == 3);
        check_same(lazy, floats.drop_nulls());
    }

    TEST_CASE("drop_nans drops a row with a NaN in an undeclared column") {
        DataFrame floats = run(float_rest_scan());
        DataFrame lazy = run(float_rest_scan().drop_nans());
        REQUIRE(lazy.num_rows() == 3);
        check_same(lazy, dftu_utils_test::ok(floats.drop_nans()));
        CHECK(column(lazy, "a") == dstd::Vector<dstd::String>{"1", "3", "4"});
    }

    TEST_CASE("fill_null fills the undeclared values a batch carries") {
        DataFrame out = run(rest_scan().fill_null(std::int64_t{0}));
        CHECK(dstd::to_strings(out.names) == Names{"a", "b", "x", "y"});
        CHECK(column(out, "b")[4] == "0");
        CHECK(column(out, "x")[2] == "0");
        CHECK(column(out, "x")[7] == "null");
        CHECK(column(out, "y")[0] == "null");
    }

    TEST_CASE("ops that build columns from named inputs leave them out") {
        CHECK(dstd::to_strings(run(rest_scan().select({"a"})).names) ==
              Names{"a"});
        dataframe::GroupAgg sum{dataframe::Agg::Sum, "b", "sum_b"};
        DataFrame g = run(rest_scan().group_by(
            Names{"a"}, dstd::Vector<dataframe::GroupAgg>{sum}));
        CHECK(dstd::to_strings(g.names) == Names{"a", "sum_b"});
        CHECK(dstd::to_strings(run(rest_scan().null_count()).names) ==
              Names{"a", "b"});
        CHECK(
            dstd::to_strings(
                run(rest_scan().filter(col(0) > std::int64_t{0}).select({"b"}))
                    .names) == Names{"b"});
    }

    TEST_CASE("whole-row identity includes the undeclared columns") {
        DataFrame u = run(rest_scan().unique());
        check_same(u, run(declared_scan().unique()));
        CHECK(u.num_rows() == 8);
        const auto x = column(u, "x");
        CHECK(std::count(x.begin(), x.end(), "101") == 1);
        CHECK(std::count(x.begin(), x.end(), "103") == 1);
        check_same(run(rest_scan().is_duplicated()),
                   run(declared_scan().is_duplicated()));
    }

    TEST_CASE("an undeclared column with the name of a plan column fails") {
        DataFrame side = test_types::frame({"a", "x"}, ints({1}), ints({5}));
        const LazyFrame joined = rest_scan().join(
            LazyFrame::scan(
                dstd::make_shared<dataframe::InMemorySource>(std::move(side))),
            {"a"}, dataframe::JoinHow::Left);
        const auto collected =
            dftracer::utils::default_runtime().submit(joined.collect()).get();
        dftu_utils_test::expect_error(
            collected, dftracer::utils::common::ErrorCode::InvalidArgument);
        CHECK(dstd::String(collected.error().c_str()).find("'x'") !=
              dstd::String::npos);
    }

    TEST_CASE("a concat keeps the undeclared columns of either side") {
        DataFrame left =
            test_types::frame({"a", "b"}, ints({7, 8}), ints({70, 80}));
        const LazyFrame lf =
            LazyFrame::scan(
                dstd::make_shared<dataframe::InMemorySource>(std::move(left)))
                .concat(rest_scan());
        DataFrame out = run(lf);
        CHECK(dstd::to_strings(out.names) == Names{"a", "b", "x", "y"});
        REQUIRE(out.num_rows() == 12);
        const auto x = column(out, "x");
        const auto y = column(out, "y");
        CHECK(x[0] == "null");
        CHECK(y[1] == "null");
        CHECK(x[2] == "100");
        CHECK(y[7] == "1001");
        CHECK(x[9] == "null");
    }

    TEST_CASE("a join keeps the undeclared columns of both sides") {
        for (const dataframe::JoinHow how :
             {dataframe::JoinHow::Left, dataframe::JoinHow::Lookup}) {
            CAPTURE(static_cast<int>(how));
            DataFrame out = run(rest_scan().join(right_side(), {"a"}, how));
            Names names = dstd::to_strings(out.names);
            std::sort(names.begin(), names.end());
            CHECK(names ==
                  Names{"a", "b", "w", "x", "x_right", "y", "z_right"});
            REQUIRE(out.num_rows() == 10);
            const auto x = column(out, "x");
            const auto xr = column(out, "x_right");
            const auto z = column(out, "z_right");
            const auto w = column(out, "w");
            CHECK(x[1] == "101");
            CHECK(xr[1] == "11");
            CHECK(z[1] == "21");
            CHECK(w[1] == "7");
            CHECK(x[3] == "103");
            CHECK(xr[3] == "11");
            CHECK(x[4] == "200");
            CHECK(xr[4] == "12");
            CHECK(z[4] == "22");
            CHECK(xr[0] == "null");
            CHECK(z[0] == "null");
            // The left batch without x still puts the right x under x_right.
            CHECK(x[7] == "null");
            CHECK(xr[7] == "13");
            CHECK(x[9] == "null");
            CHECK(xr[9] == "13");
        }
    }

    TEST_CASE("a declared-only left suffixes a right extra only on a clash") {
        DataFrame left =
            test_types::frame({"a", "b"}, ints({1, 6}), ints({10, 60}));
        DataFrame out =
            run(LazyFrame::scan(dstd::make_shared<dataframe::InMemorySource>(
                                    std::move(left)))
                    .join(right_side(), {"a"}, dataframe::JoinHow::Left));
        Names names = dstd::to_strings(out.names);
        std::sort(names.begin(), names.end());
        CHECK(names == Names{"a", "b", "w", "x", "z"});
        CHECK(column(out, "x") == dstd::Vector<dstd::String>{"11", "13"});
        CHECK(column(out, "z") == dstd::Vector<dstd::String>{"21", "23"});

        DataFrame with_x = test_types::frame({"a", "x"}, ints({5}), ints({-1}));
        DataFrame clash =
            run(LazyFrame::scan(dstd::make_shared<dataframe::InMemorySource>(
                                    std::move(with_x)))
                    .join(right_side(), {"a"}, dataframe::JoinHow::Left));
        CHECK(column(clash, "x") == dstd::Vector<dstd::String>{"-1"});
        CHECK(column(clash, "x_right") == dstd::Vector<dstd::String>{"12"});
        CHECK(column(clash, "z") == dstd::Vector<dstd::String>{"22"});
    }

    TEST_CASE("a node reads the plan's columns and never the rest column") {
        REQUIRE(register_node("test.rest.node", dstd::make_shared<PassNode>()));
        const LazyFrame lf =
            rest_scan().sort_by("a").op("test.rest.node", dataframe::OpArgs());
        CHECK(lf.schema() == Names{"a", "b"});
        const DataFrame out = run(lf);
        CHECK(dstd::to_strings(out.names) == Names{"a", "b"});
        const DataFrame want = run(declared_scan().sort_by("a"));
        CHECK(out.num_rows() == want.num_rows());
        for (const char* n : {"a", "b"})
            CHECK(column(out, n) == column(want, n));
        CHECK(unregister_node("test.rest.node"));
    }

    TEST_CASE("batches without undeclared columns give the declared ones") {
        const LazyFrame lf = LazyFrame::scan(
            dstd::make_shared<PartsSource>(plain_parts(), false, false));
        DataFrame out = run(lf.sort_by("a"));
        CHECK(dstd::to_strings(out.names) == Names{"a", "b"});
        CHECK(column(out, "a") == dstd::Vector<dstd::String>{"1", "2", "3"});
        CHECK(lf.sort_by("a").schema() == Names{"a", "b"});
    }

    TEST_CASE("to_front puts the named columns first and keeps the others") {
        const DataFrame whole = run(rest_scan());
        for (const auto& [front, want] : dstd::Vector<dstd::Pair<Names, Names>>{
                 {{"b"}, {"b", "a", "x", "y"}},
                 {{"b", "a"}, {"b", "a", "x", "y"}},
                 {{"a"}, {"a", "b", "x", "y"}},
                 {{"nope", "b"}, {"b", "a", "x", "y"}}}) {
            CAPTURE(front);
            const DataFrame out = run(rest_scan().to_front(front));
            CHECK(dstd::to_strings(out.names) == want);
            check_same(out, whole);
            for (const dstd::String& name : want)
                CHECK(column(out, name) == column(whole, name));
        }
    }

    TEST_CASE("to_front moves a column of a plan that declares them all") {
        const DataFrame out = run(declared_scan().to_front({"y", "a"}));
        CHECK(dstd::to_strings(out.names) == Names{"y", "a", "b", "x"});
        CHECK(column(out, "y") == column(run(declared_scan()), "y"));
    }

    TEST_CASE("to_front keeps the rows and the columns after other ops") {
        const dstd::Vector<dstd::Pair<const char*, Op>> ops = {
            {"head", [](const LazyFrame& l) { return l.head(5); }},
            {"filter",
             [](const LazyFrame& l) {
                 return l.filter(col(0) > std::int64_t{2});
             }},
            {"slice", [](const LazyFrame& l) { return l.slice(2, 4); }},
            {"sort", [](const LazyFrame& l) { return l.sort_by("a"); }},
        };
        for (const auto& [name, op] : ops) {
            CAPTURE(name);
            const DataFrame out = run(op(rest_scan()).to_front({"b"}));
            CHECK(dstd::to_strings(out.names).front() == "b");
            check_same(out, run(op(rest_scan())));
            CHECK(column(out, "b") == column(run(op(rest_scan())), "b"));
            check_same(out, run(op(declared_scan()).to_front({"b"})));
        }
    }

    TEST_CASE("to_front gives the same frame whatever the batch size") {
        const DataFrame whole = run(rest_scan().to_front({"b"}));
        for (const std::int64_t batch : {std::int64_t{1}, std::int64_t{2}}) {
            CAPTURE(batch);
            DataFrame out = dftu_utils_test::ok(
                dftracer::utils::default_runtime()
                    .submit(rest_scan().to_front({"b"}).collect(batch))
                    .get());
            for (Series& c : out.columns) c = c.materialize();
            CHECK(dstd::to_strings(out.names) == dstd::to_strings(whole.names));
            check_same(out, whole);
        }
    }

    TEST_CASE(
        "drop_duplicates compares the undeclared columns, not the index") {
        const auto source = [](dstd::Vector<Part> morsels) {
            return LazyFrame::scan(dstd::make_shared<PartsSource>(
                std::move(morsels), false, false));
        };
        // a is the index; b and the undeclared x are compared. m1 repeats the
        // rows (b,x) = (7,5) and (8,6) of m0; m2 has no x, so its row is new.
        const auto morsels = [] {
            return dstd::Vector<Part>{
                {{{"a", {1, 2, 3, 4}},
                  {"b", {7, 7, 8, 8}},
                  {"x", {5, 5, 6, 9}}}},
                {{{"a", {5, 6}}, {"b", {7, 8}}, {"x", {5, 6}}}},
                {{{"a", {7}}, {"b", {7}}}}};
        };
        const LazyFrame indexed =
            dftu_utils_test::ok(source(morsels()).with_index({"a"}));
        const DataFrame out = run(indexed.drop_duplicates());
        CHECK(column(out, "a") ==
              dstd::Vector<dstd::String>{"1", "3", "4", "7"});
        CHECK(column(out, "b") ==
              dstd::Vector<dstd::String>{"7", "8", "8", "7"});
        CHECK(column(out, "x") ==
              dstd::Vector<dstd::String>{"5", "6", "9", "null"});
        CHECK(indexed.drop_duplicates().index_names() == Names{"a"});
        // The plan that declares every column keeps the same rows.
        const LazyFrame declared =
            dftu_utils_test::ok(LazyFrame::scan(dstd::make_shared<PartsSource>(
                                                    morsels(), true, false))
                                    .with_index({"a"}));
        const DataFrame same = run(declared.drop_duplicates());
        for (const char* name : {"a", "b", "x"})
            CHECK(column(same, name) == column(out, name));
        // With no index every column is compared, as unique() does.
        CHECK(run(source(morsels()).drop_duplicates()).num_rows() == 7);
        check_same(run(source(morsels()).drop_duplicates()),
                   run(source(morsels()).unique()));
        // A subset keys on the subset.
        CHECK(run(indexed.drop_duplicates({"b"})).num_rows() == 2);
    }
}
