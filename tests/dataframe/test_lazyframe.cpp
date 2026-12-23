// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/columns_match.h>
#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dataframe/series_bit.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftracer::utils::dataframe::test_types::check_columns_match;
using dftracer::utils::dataframe::test_types::check_int_columns_match;
using dftracer::utils::dataframe::test_types::check_keyed_columns_match;
using dftracer::utils::dataframe::test_types::Cmp;
using dftracer::utils::dataframe::test_types::f64s;
using dftracer::utils::dataframe::test_types::i64s;

namespace {

dstd::Result<DataFrame> run_result(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftracer::utils::default_runtime().submit(std::move(t)).get();
}

DataFrame run(coro::CoroTask<dstd::Result<DataFrame>> t) {
    DataFrame out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
    for (Series& c : out.columns) c = c.materialize();
    return out;
}

DataFrame gv_frame() {
    return test_types::frame({"g", "v"}, i64s({0, 1, 0, 1, 0, 1}),
                             i64s({1, 2, 3, 4, 5, 6}));
}

DataFrame gpv_frame() {
    return test_types::frame({"g", "p", "v"}, i64s({0, 1, 0, 1, 0, 1}),
                             i64s({1, 1, 1, 2, 1, 2}),
                             i64s({1, 2, 3, 4, 5, 6}));
}

void check_groups_match(const DataFrame& got, const DataFrame& expected,
                        std::initializer_list<dstd::StringView> columns) {
    for (std::int64_t i = 0; i < got.num_rows(); ++i) {
        const std::int64_t gk = got.column("g").data<std::int64_t>()[i];
        const std::int64_t pk = got.column("p").data<std::int64_t>()[i];
        std::int64_t j = -1;
        for (std::int64_t k = 0; k < expected.num_rows(); ++k)
            if (expected.column("g").data<std::int64_t>()[k] == gk &&
                expected.column("p").data<std::int64_t>()[k] == pk)
                j = k;
        REQUIRE(j >= 0);
        for (const dstd::StringView name : columns)
            CHECK(got.column(name).data<std::int64_t>()[i] ==
                  expected.column(name).data<std::int64_t>()[j]);
    }
}

dftu_window_spec offset_spec(dftu_window_func func, dstd::CStringView value,
                             dstd::CStringView out, std::int64_t offset) {
    dftu_window_spec s{};
    s.func = func;
    s.value = value.empty() ? nullptr : value.c_str();
    s.out = out.c_str();
    s.param.offset = offset;
    return s;
}

dftu_window_spec frame_spec(dftu_window_func func, dstd::CStringView value,
                            dstd::CStringView out, std::int64_t pre,
                            std::int64_t fol, bool range = false,
                            std::int64_t min_count = 0, double q = 0.5,
                            dstd::CStringView by = "") {
    dftu_window_spec s{};
    s.func = func;
    s.value = value.empty() ? nullptr : value.c_str();
    s.out = out.c_str();
    s.param.frame = {
        min_count, pre,
        fol,       range ? DFTU_WINDOW_FRAME_RANGE : DFTU_WINDOW_FRAME_ROWS,
        q,         by.empty() ? nullptr : by.c_str()};
    return s;
}

dftu_window_spec session_spec(dstd::CStringView out, dstd::CStringView time,
                              dstd::CStringView end, double gap, double span) {
    dftu_window_spec s{};
    s.func = DFTU_WINDOW_SESSIONIZE;
    s.out = out.c_str();
    s.param.session = {time.c_str(), end.empty() ? nullptr : end.c_str(), gap,
                       span};
    return s;
}

// The optimizer plan of `lf` names `first` before `second`.
void check_plan_order(const LazyFrame& lf, dstd::StringView first,
                      dstd::StringView second) {
    const dstd::String plan = lf.explain();
    const auto a = plan.find(first);
    const auto b = plan.find(second);
    CHECK(a != dstd::String::npos);
    CHECK(b != dstd::String::npos);
    CHECK(a < b);
}

// `df` with the window `specs` appended, partitioned by `partition` and
// ordered by `order`.
LazyFrame window_plan(const DataFrame& df,
                      dstd::Span<const dstd::String> partition,
                      dstd::CStringView order,
                      dstd::Span<const dftu_window_spec> specs) {
    dstd::Vector<const char*> pc;
    for (const dstd::String& s : partition) pc.push_back(s.c_str());
    const char* oc[] = {order.c_str()};
    OpArgs args;
    args.strlist(1, pc).strlist(2, {oc, 1}).winlist(3, specs);
    dstd::Vector<dstd::String> names = dstd::to_strings(df.names);
    for (const dftu_window_spec& s : specs) names.emplace_back(s.out);
    return df.lazy().frame_op("dftu.frame.window", args, {}, names);
}

// Checks the rows of the column `a` of `r`, which holds `rows` rows and
// nothing else.
void check_only_a(const DataFrame& r, std::int64_t rows, std::int64_t first,
                  std::int64_t last) {
    CHECK(dstd::to_strings(r.names) == dstd::Vector<dstd::String>{"a"});
    CHECK(r.num_rows() == rows);
    const std::int64_t* a = r.column("a").data<std::int64_t>();
    CHECK(a[0] == first);
    CHECK(a[rows - 1] == last);
}

dstd::Vector<std::uint8_t> valid_unless(std::int64_t rows, std::int64_t modulus,
                                        std::int64_t residue) {
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((rows + 7) / 8),
                                    0);
    for (std::int64_t i = 0; i < rows; ++i)
        if (i % modulus != residue)
            bits[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return bits;
}

dstd::String key_of(dstd::Span<const Series> cols, std::int64_t r) {
    dftracer::utils::dataframe::KeyRefusal refusal;
    dstd::String key = dftracer::utils::dataframe::row_key(cols, r, refusal);
    REQUIRE_FALSE(refusal.refused());
    return key;
}

// Whether the fixed-width values p[i] and q[j] have the same bytes, false for
// any other type. Equal bytes are equal values, so row_key, which builds a
// string per cell, is only asked about cells whose bytes differ.
bool same_bytes(const Series& p, std::int64_t i, const Series& q,
                std::int64_t j) {
    switch (p.type()) {
        case TypeId::Int64:
        case TypeId::Uint64:
        case TypeId::Float64:
            return std::memcmp(p.data<char>() + 8 * i, q.data<char>() + 8 * j,
                               8) == 0;
        case TypeId::Int32:
        case TypeId::Uint32:
        case TypeId::Float32:
            return std::memcmp(p.data<char>() + 4 * i, q.data<char>() + 4 * j,
                               4) == 0;
        default:
            return false;
    }
}

// Same names, row count, column types, nulls and values. A NaN equals a NaN:
// its sign and payload depend on the arithmetic path. One assertion per
// column names the first row that differs.
void expect_frames_equal(const DataFrame& a, const DataFrame& b) {
    test_types::for_each_column_pair(
        a, b,
        [&](std::size_t c, dstd::Vector<Series>& x, dstd::Vector<Series>& y) {
            REQUIRE(x[0].type() == y[0].type());
            std::int64_t bad = -1;
            if (x[0].type() == TypeId::List) {
                const std::int32_t* xo = x[0].offsets();
                const std::int32_t* yo = y[0].offsets();
                dstd::Vector<Series> xe, ye;
                xe.push_back(x[0].child(0).materialize());
                ye.push_back(y[0].child(0).materialize());
                for (std::int64_t r = 0; r < a.num_rows() && bad < 0; ++r) {
                    if (x[0].is_null(r) != y[0].is_null(r) ||
                        xo[r + 1] - xo[r] != yo[r + 1] - yo[r]) {
                        bad = r;
                        continue;
                    }
                    for (std::int32_t k = 0; k < xo[r + 1] - xo[r]; ++k)
                        if (!same_bytes(xe[0], xo[r] + k, ye[0], yo[r] + k) &&
                            key_of(xe, xo[r] + k) != key_of(ye, yo[r] + k))
                            bad = r;
                }
            } else {
                for (std::int64_t r = 0; r < a.num_rows() && bad < 0; ++r) {
                    if (x[0].is_null(r) != y[0].is_null(r)) {
                        bad = r;
                        continue;
                    }
                    if (x[0].is_null(r) || same_bytes(x[0], r, y[0], r))
                        continue;
                    if (x[0].type() == TypeId::Float64 &&
                        std::isnan(x[0].data<double>()[r]) &&
                        std::isnan(y[0].data<double>()[r]))
                        continue;
                    if (x[0].type() == TypeId::Float32 &&
                        std::isnan(x[0].data<float>()[r]) &&
                        std::isnan(y[0].data<float>()[r]))
                        continue;
                    if (key_of(x, r) != key_of(y, r)) bad = r;
                }
            }
            INFO("column " << a.names[c] << " differs first at row " << bad);
            REQUIRE(bad < 0);
        });
}

// Drains a Cursor to one positional DataFrame (columns keep no names). A large
// max_rows pulls the whole in-memory source as a single morsel.
coro::CoroTask<DataFrame> drain_cursor(dstd::UniquePtr<Cursor> cur) {
    DataFrame out;
    for (;;) {
        auto m = dftu_utils_test::ok(co_await cur->next(1 << 20));
        if (!m) break;
        out.columns = std::move(m->columns);
        out.names.assign(out.columns.size(), dstd::SharedString());
    }
    co_return out;
}

DataFrame take_frame(DataFrame f) { return f; }

DataFrame take_frame(dstd::Result<DataFrame> r) {
    return dftu_utils_test::ok(std::move(r));
}

template <class Gen>
coro::CoroTask<dstd::Pair<dstd::Vector<std::int64_t>, DataFrame>> probe_stream(
    Gen gen) {
    dstd::Vector<std::int64_t> chunk_rows;
    dstd::Vector<DataFrame> chunks;
    while (true) {
        auto next_frame = co_await gen.next();
        if (!next_frame) break;
        DataFrame df = take_frame(std::move(*next_frame));
        chunk_rows.push_back(df.num_rows());
        chunks.push_back(std::move(df));
    }
    dstd::Vector<const DataFrame*> ptrs;
    for (const DataFrame& c : chunks) ptrs.push_back(&c);
    DataFrame merged = dftu_utils_test::ok(dftracer::utils::dataframe::concat(
        ptrs, dftracer::utils::dataframe::ConcatHow::Vertical));
    co_return dstd::Pair<dstd::Vector<std::int64_t>, DataFrame>{
        std::move(chunk_rows), std::move(merged)};
}

template <class Gen>
dstd::Pair<dstd::Vector<std::int64_t>, DataFrame> run_stream_probe(Gen gen) {
    return dftu_utils_test::ok(dftracer::utils::default_runtime()
                                   .submit(probe_stream(std::move(gen)))
                                   .get());
}

coro::CoroTask<dstd::Vector<DataFrame>> stream_parts(
    dftracer::utils::coro::AsyncGenerator<dstd::Result<DataFrame>> gen) {
    dstd::Vector<DataFrame> parts;
    while (true) {
        auto df = co_await gen.next();
        if (!df) break;
        parts.push_back(dftu_utils_test::ok(std::move(*df)));
    }
    co_return parts;
}

// The name blocks of every frame of a stream. A stream that builds one name
// block per column, not one per morsel, hands every frame the same bytes.
coro::CoroTask<dstd::Vector<dstd::Vector<dstd::SharedString>>> stream_names(
    dftracer::utils::coro::AsyncGenerator<dstd::Result<DataFrame>> gen) {
    dstd::Vector<dstd::Vector<dstd::SharedString>> all;
    while (true) {
        auto df = co_await gen.next();
        if (!df) break;
        all.push_back(dftu_utils_test::ok(std::move(*df)).names);
    }
    co_return all;
}

dstd::Vector<DataFrame> run_stream(const LazyFrame& lf, std::int64_t rows) {
    return dftu_utils_test::ok(dftracer::utils::default_runtime()
                                   .submit(stream_parts(lf.stream(rows)))
                                   .get());
}

DataFrame make_df() {
    dstd::Vector<std::int64_t> a{1, 2, 3, 4, 5, 6};
    dstd::Vector<std::int64_t> b{10, 20, 30, 40, 50, 60};
    DataFrame df = test_types::frame({"a", "b"}, Series::flat_i64(a.data(), 6),
                                     Series::flat_i64(b.data(), 6));
    return df;
}

dstd::Vector<const Series*> ptrs(const DataFrame& df) {
    dstd::Vector<const Series*> in;
    for (const Series& c : df.columns) in.push_back(&c);
    return in;
}

// A Cursor whose two morsels carry differing schemas via name_ids, to drive
// the reconcile-by-name path of drain_to_frame.
class RaggedCursor : public Cursor {
   public:
    explicit RaggedCursor(dstd::SharedPtr<dstd::StringIntern> intern)
        : intern_(std::move(intern)) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (step_ == 0) {
            ++step_;
            dstd::Vector<std::int64_t> a{1, 2};
            dstd::Vector<std::int64_t> b{10, 20};
            Morsel m;
            m.columns.push_back(Series::flat_i64(a.data(), 2));
            m.columns.push_back(Series::flat_i64(b.data(), 2));
            m.rows = 2;
            m.dyn_state().name_ids = {intern_->get_or_insert("a"),
                                      intern_->get_or_insert("b")};
            m.dyn->intern = intern_;
            co_return MorselResult(std::move(m));
        }
        if (step_ == 1) {
            ++step_;
            dstd::Vector<double> a{3.5};
            dstd::Vector<dstd::String> c{"x"};
            Morsel m;
            m.columns.push_back(Series::flat_f64(a.data(), 1));
            m.columns.push_back(Series::strings(c));
            m.rows = 1;
            m.dyn_state().name_ids = {intern_->get_or_insert("a"),
                                      intern_->get_or_insert("c")};
            m.dyn->intern = intern_;
            co_return MorselResult(std::move(m));
        }
        co_return MorselResult(dstd::nullopt);
    }

   private:
    int step_ = 0;
    dstd::SharedPtr<dstd::StringIntern> intern_;
};

// A Cursor of `morsels` morsels of two rows of the column "v".
class TwoRows : public Cursor {
   public:
    explicit TwoRows(int morsels) : left_(morsels) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (left_ == 0) co_return MorselResult(dstd::nullopt);
        --left_;
        const dstd::Vector<std::int64_t> v{1, 2};
        Morsel m;
        m.columns.push_back(Series::flat_i64(v.data(), 2));
        m.rows = 2;
        co_return MorselResult(std::move(m));
    }

   private:
    int left_;
};

class RaggedSource : public Source {
   public:
    dftracer::utils::dataframe::Schema schema() const override {
        return {{dftracer::utils::dataframe::Field{
            "a",
            dftracer::utils::dataframe::scalar(
                dftracer::utils::dataframe::TypeId::Unknown),
            true}}};
    }
    dstd::Result<dftracer::utils::dataframe::ScanResult> scan(
        const dftracer::utils::dataframe::ScanRequest& req) const override {
        auto intern = dstd::make_shared<dstd::StringIntern>();
        dftracer::utils::dataframe::ScanResult r;
        r.cursor = dstd::make_unique<RaggedCursor>(std::move(intern));
        r.filters.assign(req.filters.size(),
                         dftracer::utils::dataframe::Pushed::No);
        return r;
    }
};

// Gives one morsel of 3 rows and records what the last scan was told.
class WholeProbe : public Source {
   public:
    explicit WholeProbe(dstd::SharedPtr<bool> seen) : seen_(std::move(seen)) {}
    dftracer::utils::dataframe::Schema schema() const override {
        const std::int64_t zero = 0;
        dftracer::utils::dataframe::Schema out;
        out.fields = {dftracer::utils::dataframe::Field{
            "a", Series::flat_i64(&zero, 1).data_type(), true}};
        return out;
    }
    dstd::Result<dftracer::utils::dataframe::ScanResult> scan(
        const dftracer::utils::dataframe::ScanRequest& req) const override {
        *seen_ = req.whole;
        dftracer::utils::dataframe::ScanResult r;
        r.cursor = dstd::make_unique<One>();
        r.filters.assign(req.filters.size(),
                         dftracer::utils::dataframe::Pushed::No);
        return r;
    }

   private:
    class One : public Cursor {
       public:
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (done_) co_return MorselResult(dstd::nullopt);
            done_ = true;
            const std::int64_t v[3] = {1, 2, 3};
            Morsel m;
            m.columns.push_back(Series::flat_i64(v, 3));
            m.rows = 3;
            co_return MorselResult(std::move(m));
        }

       private:
        bool done_ = false;
    };
    dstd::SharedPtr<bool> seen_;
};

// `n` rows of k = i * 7919 % `mod`, a scattered key, and v = i.
DataFrame scattered_keys(std::int64_t n, std::int64_t mod) {
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> v(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i) {
        k[static_cast<std::size_t>(i)] = (i * 7919) % mod;
        v[static_cast<std::size_t>(i)] = i;
    }
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), n),
                             Series::flat_i64(v.data(), n));
}

}  // namespace

TEST_SUITE("lazyframe") {
    TEST_CASE("only a bare collect tells the scan that morsel size is moot") {
        auto seen = dstd::make_shared<bool>(false);
        auto source = dstd::SharedPtr<const Source>(
            dstd::make_shared<const WholeProbe>(seen));
        auto bare =
            run(dftracer::utils::dataframe::LazyFrame::scan(source).collect());
        CHECK(bare.num_rows() == 3);
        CHECK(*seen);
        auto filtered = run(dftracer::utils::dataframe::LazyFrame::scan(source)
                                .filter(col(0) > std::int64_t{0})
                                .collect());
        CHECK(filtered.num_rows() == 3);
        CHECK_FALSE(*seen);
        auto sized =
            run(dftracer::utils::dataframe::LazyFrame::scan(source).collect(2));
        CHECK(sized.num_rows() == 3);
        CHECK_FALSE(*seen);
        auto streamed = dftracer::utils::dataframe::LazyFrame::scan(source);
        auto stream_all =
            dftu_utils_test::ok(dftracer::utils::default_runtime()
                                    .submit(stream_names(streamed.stream(2)))
                                    .get());
        CHECK_FALSE(*seen);
    }

    TEST_CASE("a stream builds its column names once, not once per morsel") {
        dstd::Vector<std::int64_t> a(40), b(40);
        for (std::int64_t i = 0; i < 40; ++i) {
            a[static_cast<std::size_t>(i)] = i + 1;
            b[static_cast<std::size_t>(i)] = 10 * i;
        }
        DataFrame df =
            test_types::frame({"a", "b"}, Series::flat_i64(a.data(), 40),
                              Series::flat_i64(b.data(), 40));
        auto lf = df.lazy()
                      .filter(col(0) > std::int64_t{0})
                      .with_column("c", col(0) + col(1))
                      .select({"a", "c"});
        auto all = dftu_utils_test::ok(dftracer::utils::default_runtime()
                                           .submit(stream_names(lf.stream(4)))
                                           .get());
        REQUIRE(all.size() >= 8);
        for (const auto& names : all) {
            REQUIRE(names.size() == 2);
            for (std::size_t c = 0; c < 2; ++c) {
                CHECK(names[c] == all[0][c]);
                CHECK(names[c].data() == all[0][c].data());
            }
        }
    }

    TEST_CASE("lazy column arithmetic gives the schema's type and values") {
        const dstd::Vector<std::int64_t> a = {1, 2, 5};
        const dstd::Vector<std::int64_t> b = {2, 2, 2};
        const dstd::Vector<TypeId> types = {
            TypeId::Bool,   TypeId::Int8,    TypeId::Uint8,   TypeId::Int32,
            TypeId::Uint64, TypeId::Float16, TypeId::Float32, TypeId::Float64};
        for (const TypeId tx : types) {
            for (const TypeId ty : types) {
                const DataFrame df = test_types::frame(
                    {"x", "y"}, Series::flat_i64(a.data(), 3).cast(tx),
                    Series::flat_i64(b.data(), 3).cast(ty));
                const Expr ops[] = {col(0) + col(1), col(0) - col(1),
                                    col(0) * col(1), col(0) / col(1)};
                for (std::size_t k = 0; k < 4; ++k) {
                    INFO("x=" << static_cast<int>(tx)
                              << " y=" << static_cast<int>(ty) << " op=" << k);
                    const LazyFrame lf =
                        df.lazy().with_column("c", ops[k]).select({"c"});
                    auto got = dftracer::utils::default_runtime()
                                   .submit(lf.collect())
                                   .get();
                    if (tx == TypeId::Bool && ty == TypeId::Bool && k == 1) {
                        CHECK_FALSE(got.has_value());
                        continue;
                    }
                    REQUIRE(got.has_value());
                    CHECK(got->columns[0].type() ==
                          lf.output_schema().fields[0].type.id);
                }
            }
        }
        const DataFrame ints =
            test_types::frame({"x", "y"}, Series::flat_i64(a.data(), 3),
                              Series::flat_i64(b.data(), 3));
        const DataFrame q = run(ints.lazy()
                                    .with_column("c", col(0) / col(1))
                                    .select({"c"})
                                    .collect());
        REQUIRE(q.columns[0].type() == TypeId::Float64);
        CHECK(q.columns[0].data<double>()[0] == 0.5);
        CHECK(q.columns[0].data<double>()[2] == 2.5);
    }

    TEST_CASE("lazy filter+with_column+select matches the eager path") {
        auto lf = make_df()
                      .lazy()
                      .filter(col(0) > std::int64_t{3})
                      .with_column("c", col(0) + col(1))
                      .select({"a", "c"});

        CHECK(lf.schema() == dstd::Vector<dstd::String>{"a", "c"});

        // Small morsel size to exercise multi-morsel scan + concat.
        DataFrame lazy = run(lf.collect(2));

        DataFrame e = make_df();
        DataFrame ef = e.filter(
            dftu_utils_test::eval_ok(col(0) > std::int64_t{3}, ptrs(e)));
        DataFrame ew = ef.with_column("c", dftu_utils_test::eval_ok(
                                               col(0) + col(1), ptrs(ef)))
                           .value();
        DataFrame eager = dftu_utils_test::ok(
            ew.select(dftu_utils_test::span_of<dstd::String>({"a", "c"})));

        REQUIRE(lazy.num_rows() == eager.num_rows());
        REQUIRE(lazy.num_columns() == eager.num_columns());
        CHECK(lazy.names == eager.names);
        CHECK(lazy.num_rows() == 3);  // a in {4,5,6}
        for (std::size_t c = 0; c < lazy.num_columns(); ++c) {
            const std::int64_t* lp = lazy.columns[c].data<std::int64_t>();
            const std::int64_t* ep = eager.columns[c].data<std::int64_t>();
            for (std::int64_t i = 0; i < lazy.num_rows(); ++i)
                CHECK(lp[i] == ep[i]);
        }
        const std::int64_t* cc = lazy.column("c").data<std::int64_t>();
        CHECK(cc[0] == 44);
        CHECK(cc[2] == 66);
    }

    TEST_CASE("fused map (in-memory engine) matches the eager path") {
        // collect() with no morsel size runs the whole-column in-memory engine,
        // which fuses filter+with_column+select into one pass. Result must
        // equal the eager chain.
        auto lf = make_df()
                      .lazy()
                      .filter(col(1) > std::int64_t{20})
                      .with_column("c", col(0) + col(1))
                      .select({"a", "c"});
        DataFrame r = run(lf.collect());  // in-memory, fused
        CHECK(dstd::to_strings(r.names) ==
              dstd::Vector<dstd::String>{"a", "c"});
        CHECK(r.num_rows() == 4);  // b in {30,40,50,60} -> a in {3,4,5,6}
        const std::int64_t* a = r.column("a").data<std::int64_t>();
        const std::int64_t* c = r.column("c").data<std::int64_t>();
        CHECK(a[0] == 3);
        CHECK(c[0] == 33);  // 3 + 30
        CHECK(a[3] == 6);
        CHECK(c[3] == 66);  // 6 + 60
    }

    TEST_CASE("lazy(df) free function and full-scan roundtrip") {
        DataFrame all =
            run(dftracer::utils::dataframe::lazy(make_df()).collect());
        CHECK(all.num_rows() == 6);
        CHECK(all.num_columns() == 2);
        CHECK(all.column("b").data<std::int64_t>()[5] == 60);
    }

    TEST_CASE(
        "predicate pushdown moves an independent filter before with_column") {
        // Filter on 'a' (col 0) is independent of the added 'c', so it moves
        // up.
        auto lf = make_df()
                      .lazy()
                      .with_column("c", col(0) + col(1))
                      .filter(col(0) > std::int64_t{3});
        check_plan_order(lf, "filter",
                         "with_column");  // filter reordered before with_column

        DataFrame r = run(lf.collect());
        CHECK(r.num_rows() == 3);
        CHECK(r.column("c").data<std::int64_t>()[0] == 44);  // 4 + 40
    }

    TEST_CASE("predicate pushdown moves a filter before sort_by") {
        // sort_by only reorders rows, so a row-local filter hoists ahead of it
        // and the sort runs on the survivors only; the result is those rows in
        // sorted order.
        auto lf = make_df().lazy().sort_by("a", true).filter(col(0) >
                                                             std::int64_t{3});
        check_plan_order(lf, "filter",
                         "sort");  // filter reordered before sort_by

        DataFrame r = run(lf.collect());
        // survivors a>3 => {4,5,6}, sorted descending => {6,5,4}.
        CHECK(r.num_rows() == 3);
        const std::int64_t* a = r.column("a").data<std::int64_t>();
        CHECK(a[0] == 6);
        CHECK(a[1] == 5);
        CHECK(a[2] == 4);
    }

    TEST_CASE("projection pushdown drops unread source columns") {
        // 'b' is neither read by the filter nor in the output, so a projection
        // to [a] is inserted right after the source, ahead of the filter.
        auto lf =
            make_df().lazy().filter(col(0) > std::int64_t{2}).select({"a"});
        check_plan_order(lf, "select [a]",
                         "filter");  // projection pushed ahead of the filter

        DataFrame r = run(lf.collect());
        check_only_a(r, 4, 3, 6);    // a in {3,4,5,6}
    }

    TEST_CASE("projection pushdown remaps a filter on a surviving column") {
        // Filter reads 'b' (col 1) but output is 'a'; both are live, and the
        // remapped predicate must still select the right rows after the source
        // projection renumbers columns.
        auto lf =
            make_df().lazy().filter(col(1) > std::int64_t{30}).select({"a"});
        DataFrame r = run(lf.collect());
        check_only_a(r, 3, 4, 6);  // b in {40,50,60} -> a in {4,5,6}
    }

    TEST_CASE("streaming row ops: head / slice / tail / rename") {
        LazyFrame base = make_df().lazy();           // a=1..6, b=10..60

        DataFrame h = run(base.head(3).collect(2));  // morsel 2 -> multi-morsel
        CHECK(h.num_rows() == 3);
        CHECK(h.column("a").data<std::int64_t>()[0] == 1);
        CHECK(h.column("a").data<std::int64_t>()[2] == 3);

        DataFrame s = run(base.slice(2, 3).collect(2));  // rows a=3,4,5
        CHECK(s.num_rows() == 3);
        CHECK(s.column("a").data<std::int64_t>()[0] == 3);
        CHECK(s.column("a").data<std::int64_t>()[2] == 5);

        DataFrame open = run(
            base.slice(4, std::numeric_limits<std::int64_t>::max()).collect(2));
        CHECK(open.num_rows() == 2);
        CHECK(open.column("a").data<std::int64_t>()[0] == 5);

        DataFrame t = run(base.tail(2).collect(2));  // a=5,6
        CHECK(t.num_rows() == 2);
        CHECK(t.column("a").data<std::int64_t>()[0] == 5);
        CHECK(t.column("a").data<std::int64_t>()[1] == 6);

        DataFrame r = run(base.rename({"x", "y"}).collect());
        CHECK(dstd::to_strings(r.names) ==
              dstd::Vector<dstd::String>{"x", "y"});
        CHECK(r.column("x").data<std::int64_t>()[5] == 6);
    }

    TEST_CASE("streaming fill_null / drop_nulls / with_row_index") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        std::uint8_t bm = 0b1011;  // rows 0,1,3 valid; row 2 null
        DataFrame df =
            test_types::frame({"a"}, Series::flat_i64(a.data(), 4, &bm));

        DataFrame f = run(df.lazy().fill_null(std::int64_t{-1}).collect());
        CHECK(f.num_rows() == 4);
        CHECK(f.column("a").data<std::int64_t>()[2] == -1);

        DataFrame d = run(df.lazy().drop_nulls().collect());
        CHECK(d.num_rows() == 3);

        DataFrame w = run(make_df().lazy().with_row_index("idx").collect(2));
        CHECK(w.names[0] == "idx");
        CHECK(w.column("idx").data<std::int64_t>()[0] == 0);
        CHECK(w.column("idx").data<std::int64_t>()[5] == 5);

        // null_count over the nullable column (1 null), streamed at morsel 2.
        DataFrame nc = run(df.lazy().null_count().collect(2));
        CHECK(nc.num_rows() == 1);
        CHECK(nc.column("a").data<std::int64_t>()[0] == 1);
    }

    TEST_CASE("lazy topk and unpivot") {
        DataFrame tk =
            run(make_df().lazy().topk("a", 2).collect(2));  // largest 2 a
        CHECK(tk.num_rows() == 2);
        const std::int64_t* a = tk.column("a").data<std::int64_t>();
        CHECK(((a[0] == 6 && a[1] == 5) || (a[0] == 5 && a[1] == 6)));

        DataFrame up = run(make_df().lazy().unpivot({"a"}, {"b"}).collect(2));
        CHECK(dstd::to_strings(up.names) ==
              dstd::Vector<dstd::String>{"a", "variable", "value"});
        CHECK(up.num_rows() == 6);
    }

    TEST_CASE("streaming group_by matches eager (mergeable across morsels)") {
        DataFrame df = gv_frame();
        dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "sum", 0.0},
                                    {Agg::Mean, "v", "mean", 0.0},
                                    {Agg::Count, "", "count", 0.0}};

        // Small morsel size: mean must NOT be a mean-of-means.
        DataFrame r = run(df.lazy().group_by("g", aggs).collect(2));
        REQUIRE(r.num_rows() == 2);
        const std::int64_t* gk = r.column("g").data<std::int64_t>();
        const std::int64_t* sum = r.column("sum").data<std::int64_t>();
        const double* mean = r.column("mean").data<double>();
        const std::int64_t* cnt = r.column("count").data<std::int64_t>();
        for (std::int64_t i = 0; i < 2; ++i) {
            if (gk[i] == 0) {
                CHECK(sum[i] == 9);  // 1+3+5
                CHECK(mean[i] == doctest::Approx(3.0));
                CHECK(cnt[i] == 3);
            } else {
                CHECK(sum[i] == 12);  // 2+4+6
                CHECK(mean[i] == doctest::Approx(4.0));
                CHECK(cnt[i] == 3);
            }
        }
    }

    TEST_CASE(
        "streaming group_by with no key is one group, even over no rows") {
        const DataFrame df = gv_frame();
        const dstd::Vector<dstd::String> none;
        const dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0},
                                          {Agg::Sum, "v", "total", 0.0}};
        for (const std::int64_t batch : {0, 1, 2, 4096}) {
            CAPTURE(batch);
            // The count reads no column: the rows of the morsel are its count.
            const DataFrame all =
                run(df.lazy().group_by(none, aggs).collect(batch));
            REQUIRE(all.num_rows() == 1);
            CHECK(all.column("n").data<std::int64_t>()[0] == 6);
            CHECK(all.column("total").data<std::int64_t>()[0] == 21);
            const DataFrame empty =
                run(df.lazy().head(0).group_by(none, aggs).collect(batch));
            REQUIRE(empty.num_rows() == 1);
            CHECK(empty.column("n").data<std::int64_t>()[0] == 0);
            CHECK(empty.column("total").type() == TypeId::Int64);
            CHECK(empty.column("total").data<std::int64_t>()[0] == 0);
        }
    }

    TEST_CASE(
        "streaming group_by with no key over no rows is bound to the types of "
        "its columns, as the eager group_by is") {
        const dstd::Vector<dstd::String> text{"a", "b", "c", "d", "e", "f"};
        const DataFrame df = test_types::frame(
            {"g", "v", "f", "s"}, i64s({0, 1, 0, 1, 0, 1}),
            i64s({1, 2, 3, 4, 5, 6}), f64s({0.5, 1.5, 2.5, 3.5, 4.5, 5.5}),
            Series::strings(text));
        const dstd::Vector<dstd::String> none;
        constexpr Agg OPS[] = {Agg::Sum,   Agg::Mean, Agg::Min,  Agg::Max,
                               Agg::First, Agg::Last, Agg::Count};
        for (const std::int64_t batch : {0, 1, 2, 4096})
            for (const Agg op : OPS)
                for (const char* name : {"v", "f", "s"}) {
                    CAPTURE(batch);
                    CAPTURE(static_cast<int>(op));
                    CAPTURE(name);
                    const dstd::Vector<GroupAgg> aggs{{op, name, "out", 0.0}};
                    const auto want = df.head(0).group_by(none, aggs);
                    const auto got = run_result(
                        df.lazy().head(0).group_by(none, aggs).collect(batch));
                    REQUIRE(got.has_value() == want.has_value());
                    if (!want) {
                        CHECK(got.error().format() == want.error().format());
                        continue;
                    }
                    REQUIRE(got->num_rows() == 1);
                    REQUIRE(want->num_rows() == 1);
                    const Series& a = got->column("out");
                    const Series& b = want->column("out");
                    CHECK(a.type() == b.type());
                    CHECK(a.null_count() == b.null_count());
                    if (a.null_count() == 0 && a.type() == TypeId::Int64)
                        CHECK(a.data<std::int64_t>()[0] ==
                              b.data<std::int64_t>()[0]);
                    if (a.null_count() == 0 && a.type() == TypeId::Float64)
                        CHECK(a.data<double>()[0] == b.data<double>()[0]);
                }
    }

    TEST_CASE(
        "group_by with no key asks for the typed input only when no row came") {
        const dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "out", 0.0}};
        const std::int64_t zero = 0;
        const DataType i64 = Series::flat_i64(&zero, 1).data_type();
        for (const int morsels : {0, 1, 3}) {
            CAPTURE(morsels);
            auto asked = dstd::make_shared<int>(0);
            lazy_internal::TypedInput typed = [asked, i64] {
                ++*asked;
                return dstd::Vector<Field>{Field{"v", i64, true}};
            };
            auto made = lazy_internal::make_group_by(
                dstd::make_unique<TwoRows>(morsels), {"v"}, {}, aggs,
                memory::NO_SPILL_BUDGET, {}, {}, std::move(typed));
            REQUIRE(made);
            const DataFrame out =
                dftu_utils_test::ok(dftracer::utils::default_runtime()
                                        .submit(drain_cursor(std::move(*made)))
                                        .get());
            REQUIRE(out.columns.size() == 1);
            CHECK(out.columns[0].type() == TypeId::Int64);
            CHECK(out.columns[0].data<std::int64_t>()[0] == 3 * morsels);
            CHECK(*asked == (morsels == 0 ? 1 : 0));
        }
    }

    TEST_CASE(
        "a column op is typed by the op in the plan, before it runs and over "
        "no rows") {
        struct Op {
            const char* name;
            std::int64_t a;
            std::int64_t b;
        };
        const Op ops[] = {
            {"dftu.series.rolling", 2, 1}, {"dftu.series.rolling_var", 2, 0},
            {"dftu.series.cumsum", 0, 0},  {"dftu.series.diff", 0, 0},
            {"dftu.series.sin", 0, 0},     {"dftu.series.is_nan", 0, 0},
            {"dftu.series.rank", 0, 0},    {"dftu.series.argsort", 0, 0}};
        const dstd::Vector<dstd::String> none;
        const dstd::Vector<GroupAgg> aggs{{Agg::Sum, "a", "out", 0.0}};
        std::size_t ran = 0;
        for (const TypeId type : {TypeId::Int8, TypeId::Uint16, TypeId::Int64,
                                  TypeId::Float32, TypeId::Float64})
            for (const Op& op : ops) {
                CAPTURE(static_cast<int>(type));
                CAPTURE(op.name);
                const DataFrame df =
                    test_types::frame({"a"}, i64s({3, 1, 2, 4}).cast(type));
                dftu_scalar a{};
                a.kind = DFTU_SCALAR_TAG_I64;
                a.value.i = op.a;
                dftu_scalar b = a;
                b.value.i = op.b;
                OpArgs args;
                args.str(1, "a")
                    .str(2, op.name)
                    .str(3, "")
                    .scalar(4, Scalar{a})
                    .scalar(5, Scalar{b})
                    .str(6, "");
                const LazyFrame plan =
                    df.lazy().frame_op("dftu.frame.column_op", args, {},
                                       dstd::to_strings(df.names));
                const auto eager = run_result(plan.collect());
                if (!eager) continue;
                ++ran;
                const Schema schema = plan.output_schema();
                REQUIRE(schema.fields.size() == 1);
                CHECK(schema.fields[0].type == eager->column("a").data_type());
                const auto want = eager->head(0).group_by(none, aggs);
                for (const std::int64_t batch : {0, 1, 4096}) {
                    CAPTURE(batch);
                    const auto got = run_result(
                        plan.head(0).group_by(none, aggs).collect(batch));
                    REQUIRE(got.has_value() == want.has_value());
                    if (!want) {
                        CHECK(got.error().format() == want.error().format());
                        continue;
                    }
                    CHECK(got->column("out").type() ==
                          want->column("out").type());
                }
            }
        CHECK(ran > 0);
    }

    TEST_CASE(
        "streaming group_by(vector<string>) composite key across morsels") {
        DataFrame df = gpv_frame();
        dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "sum", 0.0},
                                    {Agg::Count, "", "count", 0.0}};

        // Small morsel size forces multiple partial states to merge.
        DataFrame r =
            run(df.lazy()
                    .group_by(dstd::Vector<dstd::String>{"g", "p"}, aggs)
                    .collect(2));
        DataFrame expected = dftu_utils_test::ok(
            df.group_by(dstd::Vector<dstd::String>{"g", "p"}, aggs));
        REQUIRE(dstd::to_strings(r.names) ==
                dstd::Vector<dstd::String>{"g", "p", "sum", "count"});
        REQUIRE(r.num_rows() == expected.num_rows());
        check_groups_match(r, expected, {"sum", "count"});
    }

    TEST_CASE(
        "group_by external spill (tiny budget) matches in-memory, "
        "multi-key, several agg types") {
        constexpr std::int64_t N = 600;
        dstd::Vector<std::int64_t> g(static_cast<std::size_t>(N)),
            p(static_cast<std::size_t>(N)), v(static_cast<std::size_t>(N));
        for (std::int64_t i = 0; i < N; ++i) {
            g[static_cast<std::size_t>(i)] = i % 5;
            p[static_cast<std::size_t>(i)] = (i / 3) % 4;
            v[static_cast<std::size_t>(i)] = i;
        }
        DataFrame df = test_types::frame(
            {"g", "p", "v"}, Series::flat_i64(g.data(), N),
            Series::flat_i64(p.data(), N), Series::flat_i64(v.data(), N));

        dstd::Vector<GroupAgg> aggs{
            {Agg::Sum, "v", "sum", 0.0},    {Agg::Mean, "v", "mean", 0.0},
            {Agg::Count, "", "count", 0.0}, {Agg::Min, "v", "min", 0.0},
            {Agg::Max, "v", "max", 0.0},    {Agg::Var, "v", "var", 0.0},
            {Agg::Pct, "v", "p50", 0.5}};
        const dstd::Vector<dstd::String> keys{"g", "p"};

        DataFrame in_mem = run(df.lazy().group_by(keys, aggs).collect(64));
        // Tiny budget + small morsels: several AggState flushes, k-way merged
        // back on finalize.
        DataFrame spilled =
            run(df.lazy().memory_budget(256).group_by(keys, aggs).collect(8));

        DataFrame a = dftu_utils_test::ok(in_mem.sort_by_multi(keys));
        DataFrame b = dftu_utils_test::ok(spilled.sort_by_multi(keys));
        REQUIRE(a.names == b.names);
        REQUIRE(a.num_rows() == b.num_rows());
        check_columns_match(a, b,
                            {{"g", Cmp::Int},
                             {"p", Cmp::Int},
                             {"sum", Cmp::Int},
                             {"count", Cmp::Int},
                             {"min", Cmp::Int},
                             {"max", Cmp::Int},
                             {"mean", Cmp::Near},
                             {"var", Cmp::Near},
                             {"p50", Cmp::Near, 0.05}});
    }

    TEST_CASE("group_by dyn resident collect() matches the streaming path") {
        dstd::Vector<std::int64_t> g{0, 0, 1, 1};
        dstd::Vector<double> x{1, 2, 3, 4};
        dstd::Vector<double> y{10, 20, 30, 40};
        DataFrame df = test_types::frame(
            {"g", "arg.x", "arg.y"}, Series::flat_i64(g.data(), 4),
            Series::flat_f64(x.data(), 4), Series::flat_f64(y.data(), 4));

        dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        dstd::Vector<AggDynSpec> dyn{{AggOp::Sum, 0.0, "sum_"}};
        const dstd::Vector<dstd::String> keys{"g"};

        // collect() (no morsel size, no budget) takes the resident whole-column
        // path; collect(2) forces the streaming GroupByCursor, which honors
        // dyn.
        DataFrame resident =
            run(df.lazy().group_by(keys, aggs, dyn, "arg.").collect());
        DataFrame streamed =
            run(df.lazy().group_by(keys, aggs, dyn, "arg.").collect(2));

        DataFrame a = dftu_utils_test::ok(resident.sort_by_multi(keys));
        DataFrame b = dftu_utils_test::ok(streamed.sort_by_multi(keys));
        REQUIRE(a.names ==
                b.names);  // dyn columns must survive the resident path
        REQUIRE(a.column_index("sum_x") >= 0);
        REQUIRE(a.num_rows() == b.num_rows());
        check_columns_match(
            a, b,
            {{"n", Cmp::Int}, {"sum_x", Cmp::Near}, {"sum_y", Cmp::Near}});
    }

    TEST_CASE(
        "group_by dyn float sums keep the exact sum past the max double") {
        constexpr double M = 1e308;
        // One group; arg.x cancels after passing the largest double, arg.y
        // does not cancel and arg.z holds a tiny cell after the big ones.
        const dstd::Vector<double> x{M, M, -M, -M, 0.0, 0.0};
        const dstd::Vector<double> y{M, M, -M, 0.0, 0.0, 0.0};
        const dstd::Vector<double> z{M, M, -M, -M, 5e-324, 0.0};
        const dstd::Vector<std::int64_t> g(6, 0);
        DataFrame df = test_types::frame(
            {"g", "arg.x", "arg.y", "arg.z"}, Series::flat_i64(g.data(), 6),
            Series::flat_f64(x.data(), 6), Series::flat_f64(y.data(), 6),
            Series::flat_f64(z.data(), 6));
        const dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        const dstd::Vector<AggDynSpec> dyn{{AggOp::Sum, 0.0, "sum_"},
                                           {AggOp::Mean, 0.0, "mean_"}};
        const dstd::Vector<dstd::String> keys{"g"};
        const LazyFrame plan = df.lazy().group_by(keys, aggs, dyn, "arg.");
        const LazyFrame spill =
            df.lazy().memory_budget(2000).group_by(keys, aggs, dyn, "arg.");
        for (const std::int64_t batch : {0, 1, 2, 3, 6}) {
            CAPTURE(batch);
            const DataFrame out =
                run(batch == 0 ? plan.collect() : plan.collect(batch));
            REQUIRE(out.num_rows() == 1);
            CHECK(out.column("sum_x").data<double>()[0] == 0.0);
            CHECK(out.column("mean_x").data<double>()[0] == 0.0);
            CHECK(out.column("sum_y").data<double>()[0] == doctest::Approx(M));
            CHECK(out.column("mean_y").data<double>()[0] ==
                  doctest::Approx(M / 6.0));
            CHECK(out.column("sum_z").data<double>()[0] == 5e-324);
        }
        dstd::Vector<DataFrame> parts = run_stream(spill, 1);
        REQUIRE_FALSE(parts.empty());
        double sum_x = 0.0, sum_y = 0.0, sum_z = 0.0;
        for (const DataFrame& part : parts)
            for (std::int64_t r = 0; r < part.num_rows(); ++r) {
                sum_x += part.column("sum_x").data<double>()[r];
                sum_y += part.column("sum_y").data<double>()[r];
                sum_z += part.column("sum_z").data<double>()[r];
            }
        CHECK(sum_x == 0.0);
        CHECK(sum_y == doctest::Approx(M));
        CHECK(sum_z == 5e-324);
    }

    TEST_CASE("partials merge in pairs only where the pairs cost less") {
        constexpr std::size_t N = 32;
        constexpr double M = 4000.0;
        const double serial = static_cast<double>(N) * M;
        // The same groups in every partial: the pairs add no group, and they
        // run in parallel.
        CHECK(lazy_internal::pairs_cost(N, M, M, 14) <
              lazy_internal::PAIR_MARGIN * serial);
        // Partials that share few of their groups: each level adds groups.
        CHECK(lazy_internal::pairs_cost(N, M, 50.0 * M, 14) > serial);
        // One worker runs the pairs one after the other and adds the last
        // merge, so they cost no less than the serial merge.
        CHECK(lazy_internal::pairs_cost(N, M, M, 1) >= serial);
        // More workers never cost more.
        CHECK(lazy_internal::pairs_cost(N, M, 5.0 * M, 14) <=
              lazy_internal::pairs_cost(N, M, 5.0 * M, 4));

        const auto partial = [](std::int64_t from, std::int64_t to) {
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
            return dftu_utils_test::ok(group_agg_state(keys, values, specs));
        };
        dstd::Vector<AggStatePtr> same, disjoint;
        for (std::int64_t i = 0; i < 8; ++i) {
            same.push_back(partial(0, 100));
            disjoint.push_back(partial(i * 100, i * 100 + 100));
        }
        CHECK_FALSE(lazy_internal::pairs_pay(disjoint));
        // The pool's threads price the pairs, not the machine's cores: one
        // thread runs them one after the other, two run them side by side.
        set_parallel_backend(nullptr, nullptr);
        CHECK_FALSE(lazy_internal::pairs_pay(same));
        std::size_t two = 2;
        set_parallel_backend(
            [](void*, std::int64_t n, std::int64_t,
               void (*body)(void*, std::int64_t, std::int64_t),
               void* ctx) { body(ctx, 0, n); },
            &two, [](void* c) { return *static_cast<std::size_t*>(c); });
        CHECK(lazy_internal::pairs_pay(same));
        CHECK_FALSE(lazy_internal::pairs_pay(disjoint));
        set_parallel_backend(nullptr, nullptr);
    }

    TEST_CASE("group_by dyn that spills gives every part all dyn columns") {
        constexpr std::int64_t N = 4000;
        // arg.z has values only in the last rows, so only the last flushes of
        // the spill see the name; every part must still carry sum_z.
        constexpr std::int64_t Z_FROM = N - 100;
        dstd::Vector<std::int64_t> k(static_cast<std::size_t>(N));
        dstd::Vector<double> x(static_cast<std::size_t>(N)),
            z(static_cast<std::size_t>(N), 0.0);
        dstd::Vector<std::uint8_t> z_valid((N + 7) / 8, 0);
        for (std::int64_t i = 0; i < N; ++i) {
            k[static_cast<std::size_t>(i)] = i;
            x[static_cast<std::size_t>(i)] = static_cast<double>(i);
            if (i >= Z_FROM) {
                z[static_cast<std::size_t>(i)] = static_cast<double>(i * 3);
                z_valid[static_cast<std::size_t>(i >> 3)] |=
                    static_cast<std::uint8_t>(1u << (i & 7));
            }
        }
        DataFrame df = test_types::frame(
            {"k", "arg.x", "arg.z"}, Series::flat_i64(k.data(), N),
            Series::flat_f64(x.data(), N),
            Series::flat_f64(z.data(), N, z_valid.data()));
        dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        dstd::Vector<AggDynSpec> dyn{{AggOp::Sum, 0.0, "sum_"}};
        const dstd::Vector<dstd::String> keys{"k"};
        const DataFrame in_mem = dftu_utils_test::ok(
            run(df.lazy().group_by(keys, aggs, dyn, "arg.").collect(256))
                .sort_by_multi(keys));
        REQUIRE(in_mem.column_index("sum_z") >= 0);

        const LazyFrame spill_plan =
            df.lazy().memory_budget(2000).group_by(keys, aggs, dyn, "arg.");
        dstd::Vector<DataFrame> parts = run_stream(spill_plan, 16);
        REQUIRE(parts.size() > 1);
        for (const DataFrame& part : parts) REQUIRE(part.names == in_mem.names);
        dstd::Vector<const DataFrame*> ptrs;
        for (const DataFrame& part : parts) ptrs.push_back(&part);
        const DataFrame spilled = dftu_utils_test::ok(
            dftu_utils_test::ok(
                dftracer::utils::dataframe::concat(
                    ptrs, dftracer::utils::dataframe::ConcatHow::Vertical))
                .sort_by_multi(keys));
        REQUIRE(spilled.num_rows() == N);
        const Series& sz = spilled.column("sum_z");
        const Series& mz = in_mem.column("sum_z");
        for (std::int64_t i = 0; i < N; ++i) {
            CHECK(spilled.column("n").data<std::int64_t>()[i] ==
                  in_mem.column("n").data<std::int64_t>()[i]);
            CHECK(spilled.column("sum_x").data<double>()[i] ==
                  in_mem.column("sum_x").data<double>()[i]);
            REQUIRE(sz.is_null(i) == mz.is_null(i));
            if (!mz.is_null(i))
                CHECK(sz.data<double>()[i] == mz.data<double>()[i]);
        }
    }

    TEST_CASE(
        "group_by spill with high-cardinality keys triggers multiple "
        "flushes, matches eager") {
        constexpr std::int64_t N = 4000;
        dstd::Vector<std::int64_t> k(static_cast<std::size_t>(N)),
            v(static_cast<std::size_t>(N));
        for (std::int64_t i = 0; i < N; ++i) {
            k[static_cast<std::size_t>(i)] = i;  // all-distinct: one row/group
            v[static_cast<std::size_t>(i)] = i * 2;
        }
        DataFrame df =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), N),
                              Series::flat_i64(v.data(), N));

        dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "sum", 0.0},
                                    {Agg::Count, "", "count", 0.0}};

        DataFrame in_mem = run(df.lazy().group_by("k", aggs).collect(256));
        // Small budget relative to ~4000 groups forces many run flushes.
        DataFrame spilled =
            run(df.lazy().memory_budget(2000).group_by("k", aggs).collect(16));

        DataFrame a = dftu_utils_test::ok(in_mem.sort_by_multi(
            dftu_utils_test::span_of<dstd::String>({"k"})));
        DataFrame b = dftu_utils_test::ok(spilled.sort_by_multi(
            dftu_utils_test::span_of<dstd::String>({"k"})));
        REQUIRE(a.num_rows() == N);
        REQUIRE(b.num_rows() == N);
        check_columns_match(
            a, b, {{"k", Cmp::Int}, {"sum", Cmp::Int}, {"count", Cmp::Int}});
    }

    TEST_CASE(
        "group_by(vector<Expr>, AggExprSpec) matches the string overload") {
        DataFrame df = gpv_frame();

        dstd::Vector<GroupAgg> str_aggs{{Agg::Sum, "v", "s", 0.0}};
        DataFrame expected =
            run(df.lazy()
                    .group_by(dstd::Vector<dstd::String>{"g", "p"}, str_aggs)
                    .collect(2));

        dstd::Vector<AggExprSpec> expr_aggs{agg_sum(col(2), "s")};
        DataFrame got =
            run(df.lazy()
                    .group_by(dstd::Vector<Expr>{col(0), col(1)}, expr_aggs)
                    .collect(2));

        REQUIRE(got.names == expected.names);
        REQUIRE(got.num_rows() == expected.num_rows());
        check_groups_match(got, expected, {"s"});
    }

    TEST_CASE("group_by(Expr, AggExprSpec) matches the string overload") {
        DataFrame df = gv_frame();

        // A string-literal key must still resolve to the string overload, not
        // the Expr one (Expr has no implicit ctor from a string/char*).
        dstd::Vector<GroupAgg> str_aggs{{Agg::Sum, "v", "s", 0.0},
                                        {Agg::Mean, "v", "m", 0.0}};
        DataFrame expected = run(df.lazy().group_by("g", str_aggs).collect(2));

        dstd::Vector<AggExprSpec> expr_aggs{agg_sum(col(1), "s"),
                                            agg_mean(col(1), "m")};
        DataFrame got = run(df.lazy().group_by(col(0), expr_aggs).collect(2));

        REQUIRE(got.names == expected.names);
        REQUIRE(got.num_rows() == expected.num_rows());
        const std::int64_t* gk_e = expected.column("g").data<std::int64_t>();
        const std::int64_t* gk_g = got.column("g").data<std::int64_t>();
        const std::int64_t* s_e = expected.column("s").data<std::int64_t>();
        const std::int64_t* s_g = got.column("s").data<std::int64_t>();
        const double* m_e = expected.column("m").data<double>();
        const double* m_g = got.column("m").data<double>();
        for (std::int64_t i = 0; i < got.num_rows(); ++i) {
            CHECK(gk_g[i] == gk_e[i]);
            CHECK(s_g[i] == s_e[i]);
            CHECK(m_g[i] == doctest::Approx(m_e[i]));
        }
    }

    // Every agg_uses_by_col() op must get its `by` resolved by the Expr
    // desugar, not just ArgMax. ArgMin stands in for the whole set.
    TEST_CASE("group_by(Expr, ...) resolves `by` for a non-ArgMax by_col op") {
        DataFrame df = test_types::frame(
            {"g", "x", "by"}, i64s({0, 0, 1, 1, 0, 1}),
            i64s({10, 20, 30, 40, 50, 60}), i64s({5, 1, 9, 2, 3, 7}));

        DataFrame ref =
            run(df.lazy()
                    .group_by("g", dstd::Vector<GroupAgg>{{Agg::ArgMin, "x",
                                                           "am", 0.0, "by"}})
                    .collect(2));

        AggExprSpec spec;
        spec.op = dftracer::utils::dataframe::AggOp::ArgMin;
        spec.value = col(1);
        spec.by = col(2);
        spec.out = "am";
        DataFrame got =
            run(df.lazy()
                    .group_by(col(0), dstd::Vector<AggExprSpec>{spec})
                    .collect(2));

        REQUIRE(got.num_rows() == ref.num_rows());
        check_keyed_columns_match(got, ref, got.names[0], "g",
                                  {{"am", Cmp::Text}});
    }

    TEST_CASE("group_by(Expr, ...) with a computed key and an ArgMax agg") {
        // a+b: 0,1,1,1,1,2
        DataFrame df = test_types::frame(
            {"a", "b", "x", "by"}, i64s({0, 0, 1, 1, 0, 1}),
            i64s({0, 1, 0, 0, 1, 1}), i64s({10, 20, 30, 40, 50, 60}),
            i64s({5, 1, 9, 2, 3, 7}));

        // Hand-built with_column + string group_by: the reference desugar.
        DataFrame ref =
            run(df.lazy()
                    .with_column("__k", col(0) + col(1))
                    .group_by("__k",
                              dstd::Vector<GroupAgg>{
                                  {Agg::Sum, "x", "s", 0.0},
                                  {Agg::ArgMax, "x", "am", 0.0, "by"}})
                    .collect(2));

        dstd::Vector<AggExprSpec> specs{agg_sum(col(2), "s"),
                                        agg_argmax(col(2), col(3), "am")};
        DataFrame got =
            run(df.lazy().group_by(col(0) + col(1), specs).collect(2));

        REQUIRE(got.num_rows() == ref.num_rows());
        check_keyed_columns_match(got, ref, got.names[0], "__k",
                                  {{"s", Cmp::Int}, {"am", Cmp::Text}});
    }

    TEST_CASE("lazy Expr-keyed group_by output schema matches eager") {
        DataFrame df = test_types::frame(
            {"a", "b", "x"}, i64s({0, 0, 1, 1, 0, 1}), i64s({0, 1, 0, 0, 1, 1}),
            i64s({10, 20, 30, 40, 50, 60}));

        dstd::Vector<AggExprSpec> specs{agg_sum(col(2), "s")};

        // Single computed key: named "key" (not the hidden __gb temp) both
        // ways.
        DataFrame eager1 =
            dftu_utils_test::ok(df.group_by(col(0) + col(1), specs));
        DataFrame lazy1 =
            run(df.lazy().group_by(col(0) + col(1), specs).collect(2));
        CHECK(lazy1.names == eager1.names);
        CHECK(lazy1.names[0] == "key");

        // N keys: one computed ("key0"), one bare column-ref ("a").
        DataFrame eager2 = dftu_utils_test::ok(
            df.group_by(dstd::Vector<Expr>{col(0) + col(1), col(0)}, specs));
        DataFrame lazy2 = run(
            df.lazy()
                .group_by(dstd::Vector<Expr>{col(0) + col(1), col(0)}, specs)
                .collect(2));
        CHECK(lazy2.names == eager2.names);
        CHECK(lazy2.names[0] == "key0");
        CHECK(lazy2.names[1] == "a");
    }

    TEST_CASE("sort_by (in-memory) and unique") {
        DataFrame s = run(make_df().lazy().sort_by("a", true).collect(2));
        CHECK(s.num_rows() == 6);
        CHECK(s.column("a").data<std::int64_t>()[0] == 6);
        CHECK(s.column("a").data<std::int64_t>()[5] == 1);

        dstd::Vector<std::int64_t> d{1, 1, 2, 2, 3};
        DataFrame df = test_types::frame({"x"}, Series::flat_i64(d.data(), 5));
        DataFrame u = run(df.lazy().unique().collect(2));
        CHECK(u.num_rows() == 3);
    }

    TEST_CASE("streaming unique matches eager (first occurrence, order)") {
        // Duplicates spread across morsels; keep-first order must be preserved.
        dstd::Vector<std::int64_t> x{5, 3, 5, 1, 3, 5, 2, 1};
        DataFrame df = test_types::frame({"x"}, Series::flat_i64(x.data(), 8));
        DataFrame lz = run(df.lazy().unique().collect(3));  // multi-morsel scan
        DataFrame eg = dftu_utils_test::ok(df.unique());
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"x", Cmp::Int}});
        CHECK(lz.num_rows() == 4);  // {5,3,1,2}
    }

    TEST_CASE("unique external spill (tiny budget) matches in-memory") {
        dstd::Vector<std::int64_t> x{5, 3, 5, 1, 3, 5, 2, 1, 7, 3, 9, 5};
        DataFrame df = test_types::frame(
            {"x"},
            Series::flat_i64(x.data(), static_cast<std::int64_t>(x.size())));

        DataFrame eg = dftu_utils_test::ok(df.unique());
        DataFrame lz =
            run(df.lazy().memory_budget(1).unique().collect(3));  // force spill

        REQUIRE(lz.num_rows() == eg.num_rows());
        const std::int64_t* lp = lz.column("x").data<std::int64_t>();
        const std::int64_t* ep = eg.column("x").data<std::int64_t>();
        // Identical order, not just an identical set: first occurrence in
        // original input order must survive the fast-path/spill boundary.
        for (std::int64_t i = 0; i < lz.num_rows(); ++i) CHECK(lp[i] == ep[i]);
        CHECK(lz.num_rows() == 6);  // {5,3,1,2,7,9}
    }

    TEST_CASE(
        "unique external spill with high-cardinality keys forces multiple "
        "partitions/recursion") {
        constexpr std::int64_t N = 5000;
        dstd::Vector<std::int64_t> x(static_cast<std::size_t>(N));
        for (std::int64_t i = 0; i < N; ++i)
            x[static_cast<std::size_t>(i)] = i % 700;  // 700 distinct keys
        DataFrame df = test_types::frame({"x"}, Series::flat_i64(x.data(), N));

        DataFrame eg = dftu_utils_test::ok(df.unique());
        DataFrame lz = run(df.lazy().memory_budget(1).unique().collect(32));

        REQUIRE(lz.num_rows() == 700);
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"x", Cmp::Int}});
        // No dupes: the 700 survivors are exactly 0..699 once each.
        const std::int64_t* lp = lz.column("x").data<std::int64_t>();
        dstd::Vector<bool> found(700, false);
        for (std::int64_t i = 0; i < lz.num_rows(); ++i) {
            REQUIRE_FALSE(found[static_cast<std::size_t>(lp[i])]);
            found[static_cast<std::size_t>(lp[i])] = true;
        }
    }

    TEST_CASE(
        "unique().head(k) under a tiny budget returns first k distinct "
        "in order") {
        dstd::Vector<std::int64_t> x{5, 3, 5, 1, 3, 5, 2, 1, 7, 9};
        DataFrame df = test_types::frame(
            {"x"},
            Series::flat_i64(x.data(), static_cast<std::int64_t>(x.size())));

        DataFrame lz =
            run(df.lazy().memory_budget(1).unique().head(3).collect(3));
        REQUIRE(lz.num_rows() == 3);
        const std::int64_t* lp = lz.column("x").data<std::int64_t>();
        CHECK(lp[0] == 5);
        CHECK(lp[1] == 3);
        CHECK(lp[2] == 1);
    }

    TEST_CASE("sort_by external merge (spilling) matches eager") {
        // Scrambled keys + a payload column, tiny budget + tiny morsels so the
        // sort spills several runs and k-way merges them back.
        dstd::Vector<std::int64_t> k(200), v(200);
        for (std::int64_t i = 0; i < 200; ++i) {
            k[static_cast<std::size_t>(i)] =
                (i * 73 + 11) % 200;  // permutation
            v[static_cast<std::size_t>(i)] = i;
        }
        DataFrame df =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), 200),
                              Series::flat_i64(v.data(), 200));

        for (bool desc : {false, true}) {
            DataFrame lz = run(df.lazy()
                                   .memory_budget(1024)  // force spilling
                                   .sort_by("k", desc)
                                   .collect(16));
            DataFrame eg = dftu_utils_test::ok(df.sort_by("k", desc));
            REQUIRE(lz.num_rows() == 200);
            const std::int64_t* lk = lz.column("k").data<std::int64_t>();
            const std::int64_t* ek = eg.column("k").data<std::int64_t>();
            for (std::int64_t i = 0; i < 200; ++i) CHECK(lk[i] == ek[i]);
            // Keys are a permutation (all distinct), so the payload aligns too.
            const std::int64_t* lv = lz.column("v").data<std::int64_t>();
            const std::int64_t* ev = eg.column("v").data<std::int64_t>();
            for (std::int64_t i = 0; i < 200; ++i) CHECK(lv[i] == ev[i]);
        }
    }

    TEST_CASE(
        "sort_by merges many spilled runs in passes and keeps ties stable") {
        // 30000 rows under a 4 KiB budget make far more runs than one merge
        // reads at once, so the runs are merged in groups first. Equal keys
        // must keep their input order.
        const std::int64_t n = 30000;
        DataFrame df = scattered_keys(n, 97);
        DataFrame lz =
            run(df.lazy().memory_budget(4096).sort_by("k").collect(512));
        REQUIRE(lz.num_rows() == n);
        const Series lk = lz.column("k").materialize();
        const Series lv = lz.column("v").materialize();
        for (std::int64_t i = 1; i < n; ++i) {
            const std::int64_t a = lk.data<std::int64_t>()[i - 1];
            const std::int64_t b = lk.data<std::int64_t>()[i];
            REQUIRE(a <= b);
            if (a == b)
                REQUIRE(lv.data<std::int64_t>()[i - 1] <
                        lv.data<std::int64_t>()[i]);
        }
    }

    TEST_CASE("a spilled sort orders every key type like the eager sort") {
        // Date, Timestamp and Float32 keys with nulls, NaN and signed zeros,
        // under a budget that makes several runs, in both directions, and
        // for empty and one-row inputs.
        const std::int64_t n = 600;
        dstd::Vector<std::int32_t> date(n);
        dstd::Vector<std::int64_t> ts(n), id(n);
        dstd::Vector<float> fl(n);
        const dstd::Vector<std::uint8_t> valid = valid_unless(n, 13, 0);
        const float nan = std::numeric_limits<float>::quiet_NaN();
        const float pool[6] = {-1.5f, -0.0f,
                               0.0f,  2.0f,
                               nan,   std::numeric_limits<float>::infinity()};
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            date[z] = static_cast<std::int32_t>((i * 389) % n) - 300;
            ts[z] = ((i * 389) % n) * 1000003LL - 123456789LL;
            fl[z] = pool[(i * 5) % 6];
            id[z] = i;
        }
        DataFrame df = test_types::frame(
            {"d", "t", "f", "id"},
            Series::flat(TypeId::Date32, date.data(), n, valid.data()),
            Series::flat(TypeId::Timestamp, ts.data(), n, valid.data()),
            Series::flat(TypeId::Float32, fl.data(), n),
            Series::flat_i64(id.data(), n));
        for (const char* key : {"d", "t", "f"}) {
            for (const bool desc : {false, true}) {
                INFO("key=" << key << " desc=" << desc);
                const DataFrame want =
                    dftu_utils_test::ok(df.sort_by(key, desc));
                const DataFrame got = run(
                    df.lazy().memory_budget(2048).sort_by(key, desc).collect(
                        32));
                REQUIRE(got.num_rows() == n);
                const Series gi = got.column("id").materialize();
                const Series wi = want.column("id").materialize();
                for (std::int64_t i = 0; i < n; ++i)
                    REQUIRE(gi.data<std::int64_t>()[i] ==
                            wi.data<std::int64_t>()[i]);
            }
        }
        for (const std::int64_t rows : {std::int64_t{0}, std::int64_t{1}}) {
            DataFrame small = test_types::frame(
                {"t", "id"}, Series::flat(TypeId::Timestamp, ts.data(), rows),
                Series::flat_i64(id.data(), rows));
            const DataFrame got =
                run(small.lazy().memory_budget(1).sort_by("t").collect(8));
            CHECK(got.num_rows() == rows);
        }
    }

    TEST_CASE(
        "window functions under a tiny budget match the in-memory kernel") {
        // Chunks of about 1 KiB cut every partition several times, so each
        // function is answered across cuts: from carried state, context rows,
        // the figures collected while the sort read its input, or native
        // state. The reference is the same window over the whole input.
        const std::int64_t n = 2400;
        auto make = [&](std::int64_t parts) {
            dstd::Vector<std::int64_t> p(n), o(n), v(n);
            dstd::Vector<double> f(n), t(n);
            dstd::Vector<std::int32_t> u(n);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto z = static_cast<std::size_t>(i);
                p[z] = (i * 7) % parts;
                o[z] = (i * 13) % 40;
                v[z] = (i * 17) % 53 - 20;
                f[z] = static_cast<double>((i * 11) % 97) * 0.25 - 9.0;
                t[z] = static_cast<double>((i * 5) % 31) * 1.5;
                u[z] = static_cast<std::int32_t>((i * 3) % 7);
            }
            return test_types::frame({"p", "o", "v", "f", "t", "u"}, i64s(p),
                                     i64s(o), i64s(v, valid_unless(n, 7, 0)),
                                     f64s(f, valid_unless(n, 11, 0)), f64s(t),
                                     Series::flat(TypeId::Int32, u.data(), n));
        };
        const std::int64_t ALL = DFTU_WINDOW_UNBOUNDED;
        using Specs = dstd::Vector<dftu_window_spec>;
        const dstd::Vector<dstd::Pair<dstd::String, Specs>> groups = {
            {"ranks",
             {offset_spec(DFTU_WINDOW_NTILE, "", "nt", 4),
              offset_spec(DFTU_WINDOW_ROW_NUMBER, "", "rn", 0),
              offset_spec(DFTU_WINDOW_RANK, "", "rk", 0),
              offset_spec(DFTU_WINDOW_DENSE_RANK, "", "dr", 0),
              offset_spec(DFTU_WINDOW_PERCENT_RANK, "", "pr", 0),
              offset_spec(DFTU_WINDOW_CUME_DIST, "", "cd", 0)}},
            {"whole",
             {frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "wc", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "u", "wmin", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "v", "wmax", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "wsum", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "wusum", ALL, ALL, false,
                         3)}},
            {"sessions",
             {session_spec("s1", "t", "", 3.0, 0.0),
              session_spec("s2", "t", "f", 1.0, 20.0)}},
            {"float frames",
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "fs", 2, 1),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "vm", 3, 0),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "f", "fm", 1, 2),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "fs2", 5, 5, false, 3)}},
            {"row frames",
             {frame_spec(DFTU_WINDOW_FRAME_QUANTILE, "v", "q", 3, 1, false, 0,
                         0.3),
              frame_spec(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "u", "cdist", 2, 2),
              frame_spec(DFTU_WINDOW_FRAME_ARG_MAX, "v", "amax", 2, 1, false, 0,
                         0.5, "f"),
              frame_spec(DFTU_WINDOW_FRAME_ARG_MIN, "v", "amin", 1, 1, false, 0,
                         0.5, "f"),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "v", "fmin", 2, 2),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "f", "fmax", 0, 3),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "fcnt", 2, 0),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "fusum", 2, 2)}},
            {"range frames",
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "rs", 3, 1, true),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "u", "rmin", 2, 2, true),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "rc", 1, 0, true),
              frame_spec(DFTU_WINDOW_FRAME_QUANTILE, "v", "rq", 4, 2, true, 0,
                         0.7),
              frame_spec(DFTU_WINDOW_FRAME_COUNT_DISTINCT, "u", "rd", 5, 0,
                         true)}},
            {"neighbours",
             {offset_spec(DFTU_WINDOW_LAG, "v", "lag", 2),
              offset_spec(DFTU_WINDOW_LEAD, "f", "lead", 3),
              offset_spec(DFTU_WINDOW_DELTA, "v", "delta", 0)}},
        };
        const auto same = expect_frames_equal;
        struct Layout {
            std::int64_t parts;
            dstd::Vector<dstd::String> by;
        };
        const dstd::Vector<Layout> layouts = {{6, {"p"}}, {1, {"p"}}, {6, {}}};
        for (const Layout& layout : layouts) {
            const DataFrame df = make(layout.parts);
            for (const auto& [label, specs] : groups) {
                INFO("group=" << label << " parts=" << layout.parts
                              << " keys=" << layout.by.size());
                const LazyFrame plan = window_plan(df, layout.by, "o", specs);
                const DataFrame want = run(plan.collect(64));
                const DataFrame got = run(plan.memory_budget(4096).collect(64));
                same(got, want);
            }
        }
    }

    TEST_CASE(
        "window functions that need a whole partition stream under a tiny "
        "budget") {
        // Variance, frames from the partition start or to its end, float sums
        // over a range, collect frames and first, last and nth value used to
        // hold a whole partition. Each is compared bit for bit with the
        // window over the whole input; one partition must leave in several
        // morsels, or the path that holds it whole ran. The groups marked as
        // not streaming still hold a partition whole.
        const std::int64_t n = 3000;
        auto make = [&](std::int64_t parts) {
            dstd::Vector<std::int64_t> p(n), o(n), v(n);
            dstd::Vector<double> f(n), g(n);
            dstd::Vector<float> h(n);
            dstd::Vector<std::int32_t> u(n);
            dstd::Vector<std::uint64_t> w(n);
            dstd::Vector<dstd::String> s(n);
            const dstd::Vector<std::uint8_t> vv = valid_unless(n, 7, 0);
            const dstd::Vector<std::uint8_t> fv = valid_unless(n, 11, 0);
            const dstd::Vector<std::uint8_t> gv = valid_unless(n, 17, 3);
            const dstd::Vector<std::uint8_t> wv = valid_unless(n, 5, 0);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto z = static_cast<std::size_t>(i);
                p[z] = (i * 7) % parts;
                o[z] = (i * 13) % 40;
                v[z] = (i * 17) % 53 - 20;
                double x = static_cast<double>((i * 11) % 97) * 0.25 - 9.0;
                if (i % 53 == 0) x = 1e16;
                if (i % 59 == 0) x = 1e-3 * static_cast<double>(i);
                if (i % 97 == 5) x = std::nan("");
                if (i % 101 == 7) x = std::numeric_limits<double>::infinity();
                if (i % 103 == 9) x = -std::numeric_limits<double>::infinity();
                if (i % 107 == 11) x = -0.0;
                f[z] = x;
                g[z] = static_cast<double>((i * 13) % 40) * 0.5;
                h[z] = static_cast<float>((i * 19) % 83) * 0.125f - 4.0f;
                if (i % 23 == 4) g[z] = std::nan("");
                u[z] = static_cast<std::int32_t>((i * 3) % 7);
                w[z] = static_cast<std::uint64_t>((i * 29) % 1000);
                s[z] = dstd::fmt<"s{}">((i * 5) % 13);
            }
            return test_types::frame(
                {"p", "o", "v", "f", "g", "u", "w", "s", "h"}, i64s(p), i64s(o),
                i64s(v, vv), f64s(f, fv), f64s(g, gv),
                Series::flat(TypeId::Int32, u.data(), n),
                Series::flat(TypeId::Uint64, w.data(), n, wv.data()),
                Series::strings(s), Series::flat(TypeId::Float32, h.data(), n));
        };
        const std::int64_t ALL = DFTU_WINDOW_UNBOUNDED;
        using Specs = dstd::Vector<dftu_window_spec>;
        struct Group {
            dstd::String label;
            const char* order;
            bool streams;
            Specs specs;
        };
        const dstd::Vector<Group> groups = {
            {"from the start, by rows",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "c1", ALL, 0),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "s", "c2", ALL, 2),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "s1", ALL, 2),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "s2", ALL, 0, false, 3),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "w", "s3", ALL, 1),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "s4", ALL, 1),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "f", "m1", ALL, 3),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "m2", ALL, 0),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "v", "n1", ALL, 1),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "f", "x1", ALL, 2),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "u", "n2", ALL, 0, false, 2),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "w", "x2", ALL, 0),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "h", "x3", ALL, 1),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "h", "s5", ALL, 2),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "h", "v4", 2, 1)}},
            {"from the start, by range",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "rc", ALL, 1, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "rs", ALL, 2, true),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "v", "rn", ALL, 0, true),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "w", "rx", ALL, 3, true)}},
            {"float sums over a range",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "fs", 3, 1, true),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "fm", 2, 2, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "fs2", 0, 0, true, 2)}},
            {"variance by rows",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_VAR, "v", "v1", 3, 1),
              frame_spec(DFTU_WINDOW_FRAME_STD, "f", "d1", 2, 2),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "f", "v2", ALL, 2),
              frame_spec(DFTU_WINDOW_FRAME_STD, "u", "d2", 4, 0, false, 3),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "w", "v3", 1, 1)}},
            {"variance by range",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_VAR, "f", "rv", 2, 1, true),
              frame_spec(DFTU_WINDOW_FRAME_STD, "v", "rd", 1, 3, true)}},
            {"collect",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COLLECT, "v", "k1", 2, 1),
              frame_spec(DFTU_WINDOW_FRAME_COLLECT, "f", "k2", 1, 2),
              frame_spec(DFTU_WINDOW_FRAME_COLLECT, "s", "k3", 3, 0)}},
            {"collect by range",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COLLECT, "v", "kr", 2, 1, true)}},
            {"first, last and nth value",
             "o",
             true,
             {offset_spec(DFTU_WINDOW_FIRST_VALUE, "v", "fv", 0),
              offset_spec(DFTU_WINDOW_FIRST_VALUE, "s", "fs", 0),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "f", "n3", 3),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "s", "n7", 7),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "v", "n40", 40),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "v", "nzero", 0),
              offset_spec(DFTU_WINDOW_LAST_VALUE, "v", "lv", 0),
              offset_spec(DFTU_WINDOW_LAST_VALUE, "s", "ls", 0),
              offset_spec(DFTU_WINDOW_LAST_VALUE, "f", "lf", 0)}},
            {"together",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_VAR, "f", "tv", 2, 1),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "ts", ALL, 1),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "s", "tn", 4),
              offset_spec(DFTU_WINDOW_LAST_VALUE, "f", "tl", 0),
              offset_spec(DFTU_WINDOW_NTILE, "", "tt", 5),
              offset_spec(DFTU_WINDOW_ROW_NUMBER, "", "tr", 0)}},
            {"text extremes from the start",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_MIN, "s", "x1", ALL, 0),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "s", "x2", ALL, 0, false, 3)}},
            {"whole variance",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_VAR, "f", "wv", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_STD, "v", "ws", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "v", "wv3", ALL, ALL, false,
                         3)}},
            {"to the partition end",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "e1", 3, ALL),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "e2", 0, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "f", "e3", 5, ALL),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "f", "e4", 2, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "e5", 1, ALL)}},
            {"whole float sums and means",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "wf", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "f", "wm", ALL, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "wmv", ALL, ALL)}},
            {"min and max to the partition end",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_MIN, "v", "z1", 3, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "f", "z2", 0, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "f", "z3", 2, ALL, false, 3),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "s", "z4", 4, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "s", "z5", 0, ALL, false, 2),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "w", "z6", 1, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "h", "z7", 5, ALL),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "u", "z8", 2, ALL, false, 2),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "g", "z9", 40, ALL)}},
            {"variance to the partition end",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_VAR, "v", "y1", 3, ALL),
              frame_spec(DFTU_WINDOW_FRAME_STD, "f", "y2", 0, ALL),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "u", "y3", 2, ALL, false, 3),
              frame_spec(DFTU_WINDOW_FRAME_STD, "w", "y4", 5, ALL),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "h", "y5", 1, ALL),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "g", "y6", 200, ALL)}},
            {"text extremes reading ahead",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_MIN, "s", "a1", ALL, 3),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "s", "a2", ALL, 1, false, 2),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "s", "a3", ALL, 0)}},
            {"range frames to the partition end",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "t1", 1, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "v", "t2", 2, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "t3", 0, ALL, true, 3),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "v", "t4", 3, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "t5", 2, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "f", "t6", 1, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "h", "t7", 0, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "w", "t8", 4, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "s", "t9", 2, ALL, true)}},
            {"range frames to the end, ordered by an integer",
             "o",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "q1", 3, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "q2", 0, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_MEAN, "w", "q3", 5, ALL, true)}},
            {"range and row frames together",
             "g",
             true,
             {frame_spec(DFTU_WINDOW_FRAME_COUNT, "v", "m1", 2, 0, true),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "u", "m2", 2, 1),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "w", "m3", 1, 2),
              frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "m4", 2, 1),
              frame_spec(DFTU_WINDOW_FRAME_MAX, "v", "m5", 1, 1, true),
              offset_spec(DFTU_WINDOW_LAG, "v", "m6", 3)}},
            {"still whole",
             "g",
             false,
             {frame_spec(DFTU_WINDOW_FRAME_SUM, "f", "w1", ALL, 2, true),
              frame_spec(DFTU_WINDOW_FRAME_MIN, "v", "w2", 2, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_VAR, "v", "w3", 1, ALL, true),
              frame_spec(DFTU_WINDOW_FRAME_QUANTILE, "v", "w4", ALL, 1),
              frame_spec(DFTU_WINDOW_FRAME_COLLECT, "v", "w5", ALL, 0),
              offset_spec(DFTU_WINDOW_NTH_VALUE, "v", "w6", 100000)}},
            {"running functions with a look-around",
             "o",
             false,
             {offset_spec(DFTU_WINDOW_RUNNING_SUM, "v", "r1", 0),
              offset_spec(DFTU_WINDOW_LAG, "f", "r2", 2)}},
            {"two running functions on one column",
             "o",
             false,
             {offset_spec(DFTU_WINDOW_RUNNING_SUM, "v", "r3", 0),
              offset_spec(DFTU_WINDOW_RUNNING_MIN, "v", "r4", 0)}},
        };
        struct Layout {
            std::int64_t parts;
            dstd::Vector<dstd::String> by;
        };
        const dstd::Vector<Layout> layouts = {{7, {"p"}}, {1, {"p"}}, {7, {}}};
        for (const Layout& layout : layouts) {
            const DataFrame df = make(layout.parts);
            for (const Group& group : groups) {
                INFO("group=" << group.label << " parts=" << layout.parts
                              << " keys=" << layout.by.size());
                const LazyFrame plan =
                    window_plan(df, layout.by, group.order, group.specs);
                const DataFrame want = run(plan.collect(64));
                auto [chunk_rows, got] =
                    run_stream_probe(plan.memory_budget(4096).stream(64));
                expect_frames_equal(got, want);
                if (group.streams && layout.parts == 1 && !layout.by.empty()) {
                    // One partition of n rows: held whole it leaves as one
                    // morsel.
                    REQUIRE(chunk_rows.size() > 1);
                    CHECK(*std::max_element(chunk_rows.begin(),
                                            chunk_rows.end()) < n / 4);
                }
            }
        }
    }

    TEST_CASE("a window with more partitions than the figures table holds") {
        // Half the rows are one partition and the rest are one row each, so
        // the table of figures overflows and the big partition must still be
        // cut.
        const std::int64_t n = 30000;
        dstd::Vector<std::int64_t> p(n), o(n), v(n);
        dstd::Vector<dstd::String> s(n);
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            p[z] = i % 2 == 0 ? 0 : i;
            o[z] = (i * 13) % 977;
            v[z] = (i * 17) % 53 - 20;
            s[z] = dstd::fmt<"s{}">(i % 31);
        }
        DataFrame df = test_types::frame(
            {"p", "o", "v", "s"}, Series::flat_i64(p.data(), n),
            Series::flat_i64(o.data(), n), Series::flat_i64(v.data(), n),
            Series::strings(s));
        auto spec = [](dftu_window_func func, dstd::CStringView value,
                       dstd::CStringView out, std::int64_t offset) {
            dftu_window_spec w{};
            w.func = func;
            w.value = value.empty() ? nullptr : value.c_str();
            w.out = out.c_str();
            w.param.offset = offset;
            return w;
        };
        dftu_window_spec whole{};
        whole.func = DFTU_WINDOW_FRAME_SUM;
        whole.value = "v";
        whole.out = "total";
        whole.param.frame = {0,
                             DFTU_WINDOW_UNBOUNDED,
                             DFTU_WINDOW_UNBOUNDED,
                             DFTU_WINDOW_FRAME_ROWS,
                             0.5,
                             nullptr};
        const dstd::Vector<dftu_window_spec> specs = {
            spec(DFTU_WINDOW_NTILE, "", "nt", 4),
            spec(DFTU_WINDOW_PERCENT_RANK, "", "pr", 0),
            spec(DFTU_WINDOW_CUME_DIST, "", "cd", 0),
            spec(DFTU_WINDOW_ROW_NUMBER, "", "rn", 0), whole};
        const dstd::Vector<dstd::String> by{"p"};
        const LazyFrame plan = window_plan(df, by, "o", specs);
        const DataFrame want = run(plan.collect(64));
        auto [chunk_rows, got] =
            run_stream_probe(plan.memory_budget(4096).stream(64));
        expect_frames_equal(got, want);
        REQUIRE(chunk_rows.size() > 1);
        CHECK(*std::max_element(chunk_rows.begin(), chunk_rows.end()) < n / 4);
    }

    TEST_CASE("native group transforms match a row-by-row reference") {
        const std::int64_t n = 4000;
        dstd::Vector<std::int64_t> k(n), v(n);
        dstd::Vector<double> f(n);
        dstd::Vector<std::int32_t> u(n);
        dstd::Vector<std::uint64_t> w(n);
        const dstd::Vector<std::uint8_t> vv = valid_unless(n, 7, 0);
        const dstd::Vector<std::uint8_t> fv = valid_unless(n, 11, 0);
        const dstd::Vector<std::uint8_t> wv = valid_unless(n, 5, 0);
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            k[z] = (i * 31) % 29;
            v[z] = (i * 17) % 101 - 40;
            f[z] = static_cast<double>((i * 7) % 53) * 0.5 - 12.0;
            u[z] = static_cast<std::int32_t>((i * 13) % 59) - 20;
            w[z] = static_cast<std::uint64_t>((i * 11) % 97);
        }
        DataFrame df = test_types::frame(
            {"k", "v", "f", "u", "w"}, i64s(k), i64s(v, vv), f64s(f, fv),
            Series::flat(TypeId::Int32, u.data(), n),
            Series::flat(TypeId::Uint64, w.data(), n, wv.data()));

        using Cell = dstd::Optional<double>;
        struct Col {
            dstd::String name;
            dstd::Vector<Cell> cells;
            bool integral = true;
        };
        dstd::Vector<Col> cols(4);
        cols[0] = {"v", {}};
        cols[1] = {"f", {}, false};
        cols[2] = {"u", {}};
        cols[3] = {"w", {}};
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            cols[0].cells.push_back(i % 7 != 0 ? Cell(static_cast<double>(v[z]))
                                               : Cell());
            cols[1].cells.push_back(i % 11 != 0 ? Cell(f[z]) : Cell());
            cols[2].cells.push_back(Cell(static_cast<double>(u[z])));
            cols[3].cells.push_back(i % 5 != 0 ? Cell(static_cast<double>(w[z]))
                                               : Cell());
        }
        auto read = [](const Series& s0, std::int64_t i) -> Cell {
            const Series s = s0.materialize();
            if (s.is_null(i)) return Cell();
            switch (s.type()) {
                case TypeId::Int64:
                    return static_cast<double>(s.data<std::int64_t>()[i]);
                case TypeId::Int32:
                    return static_cast<double>(s.data<std::int32_t>()[i]);
                case TypeId::Uint64:
                    return static_cast<double>(s.data<std::uint64_t>()[i]);
                case TypeId::Float64:
                    return s.data<double>()[i];
                default:
                    dstd::fatal("unexpected result type");
            }
        };
        // The reference: walk each group's rows in input order.
        auto reference = [&](GroupwiseOp op, std::int64_t shift, bool keyed,
                             const Col& col) {
            dstd::Vector<Cell> want(static_cast<std::size_t>(n));
            dstd::Map<std::int64_t, dstd::Vector<std::int64_t>> rows;
            for (std::int64_t i = 0; i < n; ++i)
                rows[keyed ? k[static_cast<std::size_t>(i)] : 0].push_back(i);
            for (const auto& [key, idx] : rows) {
                double sum = 0.0, prod = 1.0;
                std::uint64_t wrapped = 1;
                Cell ext, last_present;
                for (std::size_t j = 0; j < idx.size(); ++j) {
                    const std::int64_t i = idx[j];
                    const Cell& c = col.cells[static_cast<std::size_t>(i)];
                    Cell out;
                    switch (op) {
                        case GroupwiseOp::CumSum:
                            if (c) {
                                sum += *c;
                                out = sum + (*c - *c);
                            }
                            break;
                        case GroupwiseOp::CumProd:
                            if (c && col.integral) {
                                wrapped *= static_cast<std::uint64_t>(
                                    static_cast<std::int64_t>(*c));
                                out = col.name == "w"
                                          ? static_cast<double>(wrapped)
                                          : static_cast<double>(
                                                static_cast<std::int64_t>(
                                                    wrapped));
                            } else if (c) {
                                prod *= *c;
                                out = prod + (*c - *c);
                            }
                            break;
                        case GroupwiseOp::CumMax:
                            if (c) {
                                if (!ext || *c > *ext) ext = c;
                                out = *ext + (*c - *c);
                            }
                            break;
                        case GroupwiseOp::CumMin:
                            if (c) {
                                if (!ext || *c < *ext) ext = c;
                                out = *ext + (*c - *c);
                            }
                            break;
                        case GroupwiseOp::Shift:
                            if (static_cast<std::int64_t>(j) >= shift)
                                out = col.cells[static_cast<std::size_t>(
                                    idx[j - static_cast<std::size_t>(shift)])];
                            break;
                        case GroupwiseOp::Diff:
                            if (j > 0 && c) {
                                const Cell& p =
                                    col.cells[static_cast<std::size_t>(
                                        idx[j - 1])];
                                if (p) out = *c - *p;
                            }
                            break;
                        case GroupwiseOp::FFill:
                            if (c) last_present = c;
                            out = last_present;
                            break;
                        default:
                            break;
                    }
                    want[static_cast<std::size_t>(i)] = out;
                }
            }
            return want;
        };
        struct Case {
            GroupwiseOp op;
            std::int64_t shift;
        };
        const dstd::Vector<Case> cases = {
            {GroupwiseOp::CumSum, 0}, {GroupwiseOp::CumProd, 0},
            {GroupwiseOp::CumMax, 0}, {GroupwiseOp::CumMin, 0},
            {GroupwiseOp::Shift, 0},  {GroupwiseOp::Shift, 1},
            {GroupwiseOp::Shift, 4},  {GroupwiseOp::Diff, 0},
            {GroupwiseOp::FFill, 0},
        };
        for (const bool keyed : {true, false}) {
            for (const std::uint64_t budget :
                 {std::uint64_t{0}, std::uint64_t{4096}}) {
                for (const Case& c : cases) {
                    INFO("op=" << static_cast<int>(c.op) << " shift=" << c.shift
                               << " keyed=" << keyed << " budget=" << budget);
                    LazyFrame lf = df.lazy();
                    if (budget) lf = lf.memory_budget(budget);
                    const dstd::Vector<dstd::String> keys =
                        keyed ? dstd::Vector<dstd::String>{"k"}
                              : dstd::Vector<dstd::String>{};
                    DataFrame got = run(
                        dftu_utils_test::ok(
                            lf.group_by(keys).transform(
                                c.op, c.shift,
                                dftracer::utils::dataframe::RankMethod::Average,
                                true))
                            .collect(64));
                    for (const Col& col : cols) {
                        const auto at = std::find(got.names.begin(),
                                                  got.names.end(), col.name);
                        if (at == got.names.end()) continue;
                        const Series& out =
                            got.columns[static_cast<std::size_t>(
                                at - got.names.begin())];
                        REQUIRE(out.length() == n);
                        const dstd::Vector<Cell> want =
                            reference(c.op, c.shift, keyed, col);
                        for (std::int64_t i = 0; i < n; ++i) {
                            const Cell have = read(out, i);
                            const Cell& expect =
                                want[static_cast<std::size_t>(i)];
                            REQUIRE(have.has_value() == expect.has_value());
                            if (have) REQUIRE(*have == *expect);
                        }
                    }
                }
                {
                    LazyFrame lf = df.lazy();
                    if (budget) lf = lf.memory_budget(budget);
                    const dstd::Vector<dstd::String> keys =
                        keyed ? dstd::Vector<dstd::String>{"k"}
                              : dstd::Vector<dstd::String>{};
                    DataFrame got = run(
                        dftu_utils_test::ok(
                            lf.group_by(keys).transform(
                                GroupwiseOp::CumCount, 0,
                                dftracer::utils::dataframe::RankMethod::Average,
                                true))
                            .collect(64));
                    REQUIRE(dstd::to_strings(got.names) ==
                            dstd::Vector<dstd::String>{"cumcount"});
                    const Series cc = got.columns[0].materialize();
                    dstd::Map<std::int64_t, std::int64_t> seen;
                    for (std::int64_t i = 0; i < n; ++i)
                        REQUIRE(
                            cc.data<std::int64_t>()[i] ==
                            seen[keyed ? k[static_cast<std::size_t>(i)] : 0]++);
                }
            }
        }
    }

    TEST_CASE("native group transforms equal the composed window plan") {
        const std::int64_t n = 300;
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        dstd::Vector<std::int64_t> k(n);
        dstd::Vector<std::int32_t> k2(n);
        dstd::Vector<dstd::String> names(n);
        const dstd::Vector<std::uint8_t> kv = valid_unless(n, 23, 0);
        const dstd::Vector<std::uint8_t> vv = valid_unless(n, 9, 0);
        dstd::Vector<std::int64_t> base(n);
        dstd::Vector<double> fbase(n);
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            k[z] = (i * 5) % 7;
            k2[z] = static_cast<std::int32_t>(i % 3);
            names[z] = dstd::fmt<"{}{}">(
                dstd::String(1, static_cast<char>('a' + i % 4)),
                (i % 5 == 0 ? "-long-key-over-the-sso-limit" : ""));
            base[z] = (i * 37) % 61;
            fbase[z] = static_cast<double>(base[z]) * 0.5 - 7.25;
            if (i % 31 == 5) fbase[z] = nan;
            if (i % 31 == 11) fbase[z] = inf;
            if (i % 31 == 17) fbase[z] = -0.0;
        }
        auto typed = [&](TypeId t) {
            auto as = [&](auto tag, bool floating) {
                using T = decltype(tag);
                dstd::Vector<T> v(static_cast<std::size_t>(n));
                for (std::size_t i = 0; i < v.size(); ++i)
                    v[i] = floating ? static_cast<T>(fbase[i])
                                    : static_cast<T>(base[i]);
                return Series::flat(t, v.data(), n, vv.data());
            };
            switch (t) {
                case TypeId::Int8:
                    return as(std::int8_t{}, false);
                case TypeId::Int16:
                    return as(std::int16_t{}, false);
                case TypeId::Int32:
                    return as(std::int32_t{}, false);
                case TypeId::Int64:
                    return as(std::int64_t{}, false);
                case TypeId::Uint8:
                    return as(std::uint8_t{}, false);
                case TypeId::Uint16:
                    return as(std::uint16_t{}, false);
                case TypeId::Uint32:
                    return as(std::uint32_t{}, false);
                case TypeId::Uint64:
                    return as(std::uint64_t{}, false);
                case TypeId::Float32:
                    return as(float{}, true);
                default:
                    return as(double{}, true);
            }
        };
        struct Case {
            GroupwiseOp op;
            std::int64_t n;
        };
        const dstd::Vector<Case> cases = {
            {GroupwiseOp::CumSum, 0},   {GroupwiseOp::CumMax, 0},
            {GroupwiseOp::CumMin, 0},   {GroupwiseOp::CumProd, 0},
            {GroupwiseOp::CumCount, 0}, {GroupwiseOp::Shift, 1},
            {GroupwiseOp::Shift, 3},    {GroupwiseOp::Diff, 0},
            {GroupwiseOp::FFill, 0}};
        const dstd::Vector<TypeId> types = {
            TypeId::Int8,    TypeId::Int16,  TypeId::Int32,  TypeId::Int64,
            TypeId::Uint8,   TypeId::Uint16, TypeId::Uint32, TypeId::Uint64,
            TypeId::Float32, TypeId::Float64};
        for (const TypeId t : types) {
            DataFrame num = test_types::frame(
                {"k", "v", "k2"}, Series::flat_i64(k.data(), n, kv.data()),
                typed(t), Series::flat(TypeId::Int32, k2.data(), n));
            DataFrame str =
                test_types::frame({"s", "v"}, Series::strings(names), typed(t));
            struct Plan {
                const DataFrame* df;
                dstd::Vector<dstd::String> keys;
            };
            const dstd::Vector<Plan> plans = {
                {&num, {"k"}}, {&num, {}}, {&num, {"k", "k2"}}, {&str, {"s"}}};
            for (const Plan& plan : plans) {
                const DataFrame& df = *plan.df;
                const dstd::Vector<dstd::String>& keys = plan.keys;
                for (const Case& c : cases) {
                    INFO("type=" << static_cast<int>(t)
                                 << " op=" << static_cast<int>(c.op)
                                 << " n=" << c.n << " keys=" << keys.size());
                    const LazyFrame fast =
                        dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                            c.op, c.n, RankMethod::Average, true));
                    REQUIRE(fast.explain().find("group_transform") !=
                            dstd::String::npos);
                    const LazyFrame composed = dftu_utils_test::ok(
                        composed_group_transform(df.lazy(), keys, c.op, c.n,
                                                 RankMethod::Average, true));
                    const DataFrame want = run(composed.collect(64));
                    // The composed plan declares the types it gives, so a
                    // frame that takes it keeps a typed schema.
                    const Schema declared = composed.output_schema();
                    REQUIRE(declared.fields.size() == want.columns.size());
                    for (std::size_t i = 0; i < want.columns.size(); ++i)
                        CHECK(declared.fields[i].type.id ==
                              want.columns[i].materialize().type());
                    for (const std::uint64_t budget :
                         {std::uint64_t{0}, std::uint64_t{4096}}) {
                        const DataFrame got =
                            run(fast.memory_budget(budget).collect(64));
                        expect_frames_equal(got, want);
                    }
                }
            }
        }
    }

    TEST_CASE("group cumprod keeps the integer type and wraps") {
        using dftracer::utils::dataframe::composed_group_transform;
        using dftracer::utils::dataframe::RankMethod;
        const std::int64_t n = 6;
        const std::int64_t big = std::numeric_limits<std::int64_t>::max();
        const dstd::Vector<std::int64_t> k = {1, 1, 1, 2, 2, 2};
        const dstd::Vector<std::int64_t> a = {1LL << 40, 1LL << 40, 3,
                                              7,         big,       2};
        const dstd::Vector<std::uint64_t> b = {
            (1ULL << 32) + 1, (1ULL << 32) + 1, 3, 7, 1ULL << 40, 3};
        const dstd::Vector<double> c = {1e200, 1e200, 3.0, 2.0, 3.0, 4.0};
        const dstd::Vector<std::uint8_t> valid = {0x37};
        DataFrame df = test_types::frame(
            {"k", "a", "b", "c"}, Series::flat_i64(k.data(), n),
            Series::flat_i64(a.data(), n, valid.data()),
            Series::flat(TypeId::Uint64, b.data(), n, valid.data()),
            Series::flat_f64(c.data(), n));
        const dstd::Vector<dstd::String> keys = {"k"};

        const dstd::Vector<std::int64_t> want_a = {1LL << 40, 0, 0, 0, big, -2};
        const dstd::Vector<std::uint64_t> want_b = {
            (1ULL << 32) + 1, (1ULL << 33) + 1, 3 * (1ULL << 33) + 3, 0,
            1ULL << 40,       3 * (1ULL << 40)};
        const dstd::Vector<double> want_c = {
            1e200,
            std::numeric_limits<double>::infinity(),
            std::numeric_limits<double>::infinity(),
            2.0,
            6.0,
            24.0};

        const LazyFrame fast =
            dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                GroupwiseOp::CumProd, 0, RankMethod::Average, true));
        REQUIRE(fast.explain().find("group_transform") != dstd::String::npos);
        dstd::Vector<DataFrame> results;
        results.push_back(run(fast.collect(64)));
        results.push_back(run(fast.memory_budget(4096).collect(64)));
        results.push_back(
            run(dftu_utils_test::ok(composed_group_transform(
                                        df.lazy(), keys, GroupwiseOp::CumProd,
                                        0, RankMethod::Average, true))
                    .collect(64)));
        for (const DataFrame& got : results) {
            REQUIRE(got.names == dstd::make_shared_strings({"a", "b", "c"}));
            const Series sa = got.columns[0].materialize();
            const Series sb = got.columns[1].materialize();
            const Series sc = got.columns[2].materialize();
            REQUIRE(sa.type() == TypeId::Int64);
            REQUIRE(sb.type() == TypeId::Uint64);
            REQUIRE(sc.type() == TypeId::Float64);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto z = static_cast<std::size_t>(i);
                INFO("row=" << i);
                REQUIRE(sa.is_null(i) == (i == 3));
                REQUIRE(sb.is_null(i) == (i == 3));
                if (i != 3) {
                    CHECK(sa.data<std::int64_t>()[i] == want_a[z]);
                    CHECK(sb.data<std::uint64_t>()[i] == want_b[z]);
                }
                CHECK(sc.data<double>()[i] == want_c[z]);
            }
        }
        expect_frames_equal(results[0], results[2]);
        expect_frames_equal(results[1], results[2]);
    }

    TEST_CASE("group running ops keep an infinity and a temporal type") {
        using dftracer::utils::dataframe::composed_group_transform;
        using dftracer::utils::dataframe::RankMethod;
        const std::int64_t n = 5;
        const double inf = std::numeric_limits<double>::infinity();
        const dstd::Vector<std::int64_t> k = {1, 1, 1, 2, 2};
        const dstd::Vector<double> f = {1.0, inf, 0.0, -inf, 2.0};
        const dstd::Vector<std::int64_t> t = {10, 30, 0, 5, 8};
        const std::uint8_t no_third = 0x1B;
        const dstd::Vector<dstd::String> keys = {"k"};
        auto collect_both = [&](const DataFrame& df, GroupwiseOp op) {
            const LazyFrame plan =
                dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                    op, 0, RankMethod::Average, true));
            const DataFrame typed = run(plan.collect(64));
            const Schema declared = plan.output_schema();
            REQUIRE(declared.fields.size() == typed.columns.size());
            for (std::size_t i = 0; i < typed.columns.size(); ++i) {
                const Series c = typed.columns[i].materialize();
                CHECK(declared.fields[i].type.id == c.type());
                CHECK(declared.fields[i].type.time_unit() ==
                      c.handle()->time_unit());
            }
            dstd::Vector<DataFrame> out;
            out.push_back(
                run(dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                                            op, 0, RankMethod::Average, true))
                        .collect(64)));
            out.push_back(
                run(dftu_utils_test::ok(
                        composed_group_transform(df.lazy(), keys, op, 0,
                                                 RankMethod::Average, true))
                        .collect(64)));
            return out;
        };

        // An infinity stays infinite and a null row stays null.
        DataFrame num =
            test_types::frame({"k", "f"}, Series::flat_i64(k.data(), n),
                              Series::flat_f64(f.data(), n, &no_third));
        struct Want {
            GroupwiseOp op;
            dstd::Vector<double> v;
        };
        const dstd::Vector<Want> wants = {
            {GroupwiseOp::CumSum, {1.0, inf, 0.0, -inf, -inf}},
            {GroupwiseOp::CumProd, {1.0, inf, 0.0, -inf, -inf}},
            {GroupwiseOp::CumMax, {1.0, inf, 0.0, -inf, 2.0}},
            {GroupwiseOp::CumMin, {1.0, 1.0, 0.0, -inf, -inf}},
            {GroupwiseOp::Rank, {1.0, 2.0, 0.0, 1.0, 2.0}}};
        for (const Want& w : wants) {
            for (const DataFrame& got : collect_both(num, w.op)) {
                INFO("op=" << static_cast<int>(w.op));
                const Series c = got.columns[0].materialize();
                REQUIRE(c.type() == TypeId::Float64);
                for (std::int64_t i = 0; i < n; ++i) {
                    INFO("row=" << i);
                    REQUIRE(c.is_null(i) == (i == 2));
                    if (i != 2)
                        CHECK(c.data<double>()[i] ==
                              w.v[static_cast<std::size_t>(i)]);
                }
            }
        }

        // A Duration sums as a Duration of its unit; a Timestamp differs by
        // one and ranks by its ticks.
        auto temporal = [&](TypeId type) {
            Series s = Series::flat(TypeId::Int64, t.data(), n, &no_third);
            s.handle()->type = type;
            s.handle()->set_time_unit(TimeUnit::Nano);
            return test_types::frame({"k", "t"}, Series::flat_i64(k.data(), n),
                                     std::move(s));
        };
        struct TemporalWant {
            TypeId in;
            GroupwiseOp op;
            TypeId out;
            dstd::Vector<std::int64_t> v;
            dstd::Vector<bool> null;
        };
        const dstd::Vector<TemporalWant> temporal_wants = {
            {TypeId::Duration,
             GroupwiseOp::CumSum,
             TypeId::Duration,
             {10, 40, 0, 5, 13},
             {false, false, true, false, false}},
            {TypeId::Timestamp,
             GroupwiseOp::Diff,
             TypeId::Duration,
             {0, 20, 0, 0, 3},
             {true, false, true, true, false}},
            {TypeId::Duration,
             GroupwiseOp::Diff,
             TypeId::Duration,
             {0, 20, 0, 0, 3},
             {true, false, true, true, false}},
            {TypeId::Timestamp,
             GroupwiseOp::CumMax,
             TypeId::Timestamp,
             {10, 30, 0, 5, 8},
             {false, false, true, false, false}}};
        for (const TemporalWant& w : temporal_wants) {
            for (const DataFrame& got : collect_both(temporal(w.in), w.op)) {
                INFO("in=" << static_cast<int>(w.in)
                           << " op=" << static_cast<int>(w.op));
                const Series c = got.columns[0].materialize();
                REQUIRE(c.type() == w.out);
                CHECK(c.handle()->time_unit() == TimeUnit::Nano);
                for (std::int64_t i = 0; i < n; ++i) {
                    const auto z = static_cast<std::size_t>(i);
                    INFO("row=" << i);
                    REQUIRE(c.is_null(i) == w.null[z]);
                    if (!w.null[z]) CHECK(c.data<std::int64_t>()[i] == w.v[z]);
                }
            }
        }
        for (const DataFrame& got :
             collect_both(temporal(TypeId::Timestamp), GroupwiseOp::Rank)) {
            const Series c = got.columns[0].materialize();
            REQUIRE(c.type() == TypeId::Float64);
            CHECK(c.data<double>()[1] == 2.0);
            CHECK(c.data<double>()[4] == 2.0);
        }

        // A NaN in the middle of a group is skipped by the running ops.
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const dstd::Vector<double> mid = {1.0, nan, 2.0, 4.0, nan};
        DataFrame skip =
            test_types::frame({"k", "f"}, Series::flat_i64(k.data(), n),
                              Series::flat_f64(mid.data(), n));
        const dstd::Vector<Want> skips = {
            {GroupwiseOp::CumSum, {1.0, nan, 3.0, 4.0, nan}},
            {GroupwiseOp::CumProd, {1.0, nan, 2.0, 4.0, nan}},
            {GroupwiseOp::CumMax, {1.0, nan, 2.0, 4.0, nan}},
            {GroupwiseOp::CumMin, {1.0, nan, 1.0, 4.0, nan}}};
        for (const Want& w : skips) {
            for (const DataFrame& got : collect_both(skip, w.op)) {
                INFO("op=" << static_cast<int>(w.op));
                const Series c = got.columns[0].materialize();
                for (std::int64_t i = 0; i < n; ++i) {
                    INFO("row=" << i);
                    const double want = w.v[static_cast<std::size_t>(i)];
                    REQUIRE_FALSE(c.is_null(i));
                    if (std::isnan(want))
                        CHECK(std::isnan(c.data<double>()[i]));
                    else
                        CHECK(c.data<double>()[i] == want);
                }
            }
        }

        // pandas refuses these, so the transform fails and drops no column.
        for (const GroupwiseOp op : {GroupwiseOp::CumSum, GroupwiseOp::CumProd,
                                     GroupwiseOp::PctChange})
            CHECK_FALSE(temporal(TypeId::Timestamp)
                            .lazy()
                            .group_by(keys)
                            .transform(op, 0, RankMethod::Average, true));
        CHECK_FALSE(
            temporal(TypeId::Duration)
                .lazy()
                .group_by(keys)
                .transform(GroupwiseOp::CumProd, 0, RankMethod::Average, true));
        // A date differs by a Duration of seconds, as pandas gives.
        const dstd::Vector<std::int32_t> days = {1, 3, 0, 5, 8};
        DataFrame dates =
            test_types::frame({"k", "d"}, Series::flat_i64(k.data(), n),
                              Series::flat(TypeId::Date32, days.data(), n));
        const DataFrame diffed =
            run(dftu_utils_test::ok(
                    dates.lazy().group_by(keys).transform(
                        GroupwiseOp::Diff, 0, RankMethod::Average, true))
                    .collect(64));
        const Series& d = diffed.column("d");
        REQUIRE(d.type() == TypeId::Duration);
        CHECK(d.data_type().time_unit() == TimeUnit::Second);
        CHECK(d.is_null(0));
        CHECK(d.data<std::int64_t>()[1] == 2 * 86400);
        CHECK(d.is_null(3));
        CHECK(d.data<std::int64_t>()[4] == 3 * 86400);
    }

    TEST_CASE("group rank takes a Uint64 and running ops take a Bool") {
        using dftracer::utils::dataframe::composed_group_transform;
        using dftracer::utils::dataframe::RankMethod;
        const std::int64_t n = 5;
        const dstd::Vector<std::int64_t> k = {1, 1, 1, 2, 2};
        const dstd::Vector<dstd::String> keys = {"k"};
        auto both = [&](const DataFrame& df, GroupwiseOp op, bool asc) {
            dstd::Vector<DataFrame> out;
            out.push_back(
                run(dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                                            op, 0, RankMethod::Min, asc))
                        .collect(64)));
            out.push_back(run(dftu_utils_test::ok(composed_group_transform(
                                                      df.lazy(), keys, op, 0,
                                                      RankMethod::Min, asc))
                                  .collect(64)));
            return out;
        };

        // -1 as Uint64 is its largest value, past the Int64 range.
        const dstd::Vector<std::int64_t> u = {-1, 0, 7, 3, 3};
        const DataFrame big = test_types::frame(
            {"k", "u"}, Series::flat_i64(k.data(), n),
            Series::flat_i64(u.data(), n).cast(TypeId::Uint64));
        const double up[] = {3.0, 1.0, 2.0, 1.0, 1.0};
        const double down[] = {1.0, 3.0, 2.0, 1.0, 1.0};
        for (const bool asc : {true, false}) {
            for (const DataFrame& got : both(big, GroupwiseOp::Rank, asc)) {
                INFO("ascending=" << asc);
                const Series c = got.columns[0].materialize();
                REQUIRE(c.type() == TypeId::Float64);
                for (std::int64_t i = 0; i < n; ++i)
                    CHECK(c.data<double>()[i] == (asc ? up : down)[i]);
            }
        }

        // A Bool sums and multiplies as Int64 and keeps its type under max.
        const dstd::Vector<std::int64_t> b = {1, 0, 1, 1, 0};
        const DataFrame flags =
            test_types::frame({"k", "b"}, Series::flat_i64(k.data(), n),
                              Series::flat_i64(b.data(), n).cast(TypeId::Bool));
        struct Want {
            GroupwiseOp op;
            TypeId type;
            dstd::Vector<std::int64_t> v;
        };
        const dstd::Vector<Want> wants = {
            {GroupwiseOp::CumSum, TypeId::Int64, {1, 1, 2, 1, 1}},
            {GroupwiseOp::CumProd, TypeId::Int64, {1, 0, 0, 1, 0}},
            {GroupwiseOp::CumMax, TypeId::Bool, {1, 1, 1, 1, 1}},
            {GroupwiseOp::CumMin, TypeId::Bool, {1, 0, 0, 1, 0}}};
        for (const Want& w : wants) {
            for (const DataFrame& got : both(flags, w.op, true)) {
                INFO("op=" << static_cast<int>(w.op));
                const Series c =
                    got.columns[0].materialize().cast(TypeId::Int64);
                REQUIRE(got.columns[0].materialize().type() == w.type);
                for (std::int64_t i = 0; i < n; ++i)
                    CHECK(c.data<std::int64_t>()[i] ==
                          w.v[static_cast<std::size_t>(i)]);
            }
        }
        for (const GroupwiseOp op : {GroupwiseOp::Diff, GroupwiseOp::PctChange})
            CHECK_FALSE(flags.lazy().group_by(keys).transform(
                op, 0, RankMethod::Min, true));
    }

    TEST_CASE("head_by with many hash leaves equals the in-memory result") {
        const std::int64_t n = 60000;
        DataFrame df = scattered_keys(n, 15000);
        const DataFrame want =
            run(df.lazy()
                    .head_by(dstd::Vector<dstd::String>{"k"}, 2)
                    .collect(4096));
        const DataFrame got =
            run(df.lazy()
                    .memory_budget(32768)
                    .head_by(dstd::Vector<dstd::String>{"k"}, 2)
                    .collect(4096));
        REQUIRE(got.num_rows() == want.num_rows());
        const Series a = got.columns[1].materialize();
        const Series b = want.columns[1].materialize();
        for (std::int64_t r = 0; r < a.length(); ++r)
            REQUIRE(a.data<std::int64_t>()[r] == b.data<std::int64_t>()[r]);
    }

    TEST_CASE("an empty result keeps the columns of the plan") {
        DataFrame df;
        df.names = dstd::make_shared_strings({"a", "s"});
        const dstd::Vector<std::int64_t> a = {1, 2, 3};
        df.columns.push_back(Series::flat_i64(a.data(), 3));
        const dstd::Vector<dstd::StringView> words = {"x", "y", "z"};
        df.columns.push_back(Series::strings(
            dstd::Span<const dstd::StringView>(words.data(), words.size())));
        const LazyFrame none = df.lazy().filter(col(0) > std::int64_t{100});
        for (const std::int64_t batch : {0, 1, 4}) {
            INFO("batch " << batch);
            const DataFrame got =
                dftu_utils_test::ok(run_result(none.collect(batch)));
            CHECK(got.num_rows() == 0);
            REQUIRE(got.names.size() == 2);
            CHECK(dstd::StringView(got.names[0]) == "a");
            CHECK(dstd::StringView(got.names[1]) == "s");
            CHECK(got.columns[0].type() == TypeId::Int64);
            CHECK(got.columns[1].type() == TypeId::String);
        }
        dstd::Vector<LazyFrame> plans;
        plans.push_back(none);
        auto all = dftracer::utils::default_runtime()
                       .submit(dataframe::collect_all(std::move(plans)))
                       .get();
        REQUIRE(all.has_value());
        REQUIRE(all->size() == 1);
        CHECK((*all)[0].names.size() == 2);
    }

    TEST_CASE("an empty result keeps a struct field name with a NUL byte") {
        const dstd::Vector<std::int64_t> v = {1, 2};
        dstd::Vector<Series> fields;
        fields.push_back(Series::flat_i64(v.data(), 2));
        Series s = Series::structs({"ab"}, std::move(fields));
        const dstd::String name("a\0b", 3);
        s.handle()->nested[0].name = name;
        DataFrame df;
        df.names = dstd::make_shared_strings({"k", "s"});
        df.columns.push_back(Series::flat_i64(v.data(), 2));
        df.columns.push_back(std::move(s));
        const DataFrame got = dftu_utils_test::ok(
            run_result(df.lazy().filter(col(0) > std::int64_t{100}).collect()));
        CHECK(got.num_rows() == 0);
        REQUIRE(got.columns.size() == 2);
        const DataType t = got.columns[1].data_type();
        REQUIRE(t.id == TypeId::Struct);
        REQUIRE(t.fields.size() == 1);
        CHECK(t.fields[0].name == name);
        // The empty column of a plan that sent no frame keeps the name too.
        const Field field{"s", t, true};
        for (const std::int64_t rows : {0, 2}) {
            INFO("rows " << rows);
            const Series built = dftu_utils_test::ok(
                lazy_internal::null_column_of(field, rows, "test", "no rows"));
            CHECK(built.length() == rows);
            REQUIRE(built.handle()->nested.size() == 1);
            CHECK(built.handle()->nested[0].name == name);
        }
    }

    TEST_CASE("a struct field name with a NUL byte never becomes a column") {
        const dstd::Vector<std::int64_t> v = {1};
        dstd::Vector<Series> fields;
        fields.push_back(Series::flat_i64(v.data(), 1));
        const dstd::String name("a\0b", 3);
        Series elems = Series::structs(dstd::Span<const dstd::String>(&name, 1),
                                       std::move(fields));
        DataFrame df;
        df.names = dstd::make_shared_strings({"k", "tk"});
        df.columns.push_back(Series::flat_i64(v.data(), 1));
        df.columns.push_back(Series::list(
            dftu_utils_test::span_of<std::int32_t>({0, 1}), std::move(elems)));
        // No row reaches the unnest, so only the plan can refuse the name.
        dftu_utils_test::expect_error(
            run_result(df.lazy()
                           .filter(col(0) > std::int64_t{100})
                           .unnest("tk")
                           .collect()),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        // A streamed rest struct refuses the name as it unpacks to columns.
        DataFrame rest;
        rest.names = dstd::make_shared_strings({"__rest"});
        rest.columns.push_back(df.columns[1].child(0));
        dftu_utils_test::expect_error(
            run_result(rest.lazy().collect(1)),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("native group transforms: empty, one row, float keys, overflow") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        auto frame = [&](dstd::Vector<double> k, dstd::Vector<std::int64_t> v) {
            const auto n = static_cast<std::int64_t>(k.size());
            DataFrame df =
                test_types::frame({"k", "v"}, Series::flat_f64(k.data(), n),
                                  Series::flat_i64(v.data(), n));
            return df;
        };
        const dstd::Vector<dstd::String> keys = {"k"};
        const dstd::Vector<GroupwiseOp> ops = {
            GroupwiseOp::CumSum,   GroupwiseOp::CumMax, GroupwiseOp::CumMin,
            GroupwiseOp::CumCount, GroupwiseOp::Diff,   GroupwiseOp::FFill};
        dstd::Vector<DataFrame> frames;
        frames.push_back(frame({}, {}));
        frames.push_back(frame({1.5}, {7}));
        frames.push_back(
            frame({0.0, -0.0, nan, nan, 1.0, 0.0}, {1, 2, 3, 4, 5, 6}));
        for (const DataFrame& df : frames) {
            for (const GroupwiseOp op : ops) {
                INFO("rows=" << df.num_rows()
                             << " op=" << static_cast<int>(op));
                const LazyFrame fast =
                    dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                        op, 0, RankMethod::Average, true));
                REQUIRE(fast.explain().find("group_transform") !=
                        dstd::String::npos);
                const LazyFrame composed =
                    dftu_utils_test::ok(composed_group_transform(
                        df.lazy(), keys, op, 0, RankMethod::Average, true));
                const DataFrame got = run(fast.collect(64));
                if (df.num_rows() == 0) {
                    // No rows: the declared columns, of the composed types.
                    const Schema want = composed.output_schema();
                    REQUIRE(got.names.size() == want.fields.size());
                    for (std::size_t c = 0; c < want.fields.size(); ++c) {
                        CHECK(got.names[c] == want.fields[c].name);
                        CHECK(got.columns[c].length() == 0);
                    }
                    // Every column keeps the type the composed plan declares:
                    // Int64 for most, Float64 for a difference.
                    for (std::size_t c = 0; c < want.fields.size(); ++c)
                        CHECK(got.columns[c].type() == want.fields[c].type.id);
                    continue;
                }
                expect_frames_equal(got, run(composed.collect(64)));
            }
        }
        const std::int64_t big = std::numeric_limits<std::int64_t>::max();
        const DataFrame wide = frame({1.0, 1.0}, {big, 1});
        dftu_utils_test::expect_error(
            run_result(dftu_utils_test::ok(wide.lazy().group_by(keys).transform(
                                               GroupwiseOp::CumSum, 0,
                                               RankMethod::Average, true))
                           .collect(64)),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        // The window plan reports the same overflow, but through the op ABI,
        // which drops the message.
        CHECK_FALSE(run_result(dftu_utils_test::ok(
                                   composed_group_transform(
                                       wide.lazy(), keys, GroupwiseOp::CumSum,
                                       0, RankMethod::Average, true))
                                   .collect(64))
                        .has_value());
        // A transform the native step does not cover is composed.
        CHECK(dftu_utils_test::ok(
                  frames[2].lazy().group_by(keys).transform(
                      GroupwiseOp::Rank, 0, RankMethod::Min, true))
                  .explain()
                  .find("group_transform") == dstd::String::npos);
    }

    TEST_CASE(
        "window op and native transform fail with the same overflow text") {
        const std::int64_t big = std::numeric_limits<std::int64_t>::max();
        const std::uint64_t ubig = std::numeric_limits<std::uint64_t>::max();
        const dstd::Vector<std::int64_t> k = {1, 1}, ord = {0, 1};
        struct Case {
            const char* name;
            DataFrame df;
            WindowFunc func;
            GroupwiseOp op;
            const char* text;
        };
        auto frame = [&](TypeId t, const void* v) {
            DataFrame df = test_types::frame(
                {"k", "ord", "v"}, Series::flat_i64(k.data(), 2),
                Series::flat_i64(ord.data(), 2), Series::flat(t, v, 2));
            return df;
        };
        const dstd::Vector<std::int64_t> sum_i = {big, 1};
        const dstd::Vector<std::uint64_t> sum_u = {ubig, 1};
        dstd::Vector<Case> cases;
        cases.push_back({"cumsum int64", frame(TypeId::Int64, sum_i.data()),
                         WindowFunc::RunningSum, GroupwiseOp::CumSum,
                         "window: RUNNING_SUM overflows int64"});
        cases.push_back({"cumsum uint64", frame(TypeId::Uint64, sum_u.data()),
                         WindowFunc::RunningSum, GroupwiseOp::CumSum,
                         "window: RUNNING_SUM overflows uint64"});
        for (const Case& c : cases) {
            INFO(c.name);
            WindowColumn w{};
            w.func = c.func;
            w.out = "out";
            w.set_value("v");
            dftu_utils_test::expect_error(
                dftracer::utils::dataframe::window(
                    c.df, dftu_utils_test::span_of<dstd::String>({"k"}),
                    dftu_utils_test::span_of<dstd::String>({"ord"}),
                    dftu_utils_test::span_of<
                        dftracer::utils::dataframe::WindowColumn>({w})),
                dftracer::utils::common::ErrorCode::InvalidArgument, c.text);
            const LazyFrame fast = dftu_utils_test::ok(
                c.df.lazy()
                    .select({"k", "v"})
                    .group_by(dstd::Vector<dstd::String>{"k"})
                    .transform(c.op, 0, RankMethod::Average, true));
            REQUIRE(fast.explain().find("group_transform") !=
                    dstd::String::npos);
            dftu_utils_test::expect_error(
                run_result(fast.collect(64)),
                dftracer::utils::common::ErrorCode::InvalidArgument, c.text);
        }
    }

    TEST_CASE(
        "a spilled group transform groups one numeric key without strings") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        const std::int64_t n = 2000;
        dstd::Vector<std::int64_t> k(n), v(n);
        dstd::Vector<double> kf(n);
        const dstd::Vector<std::uint8_t> kv = valid_unless(n, 19, 0);
        dstd::Vector<dstd::String> names(n);
        const double float_keys[] = {0.0, -0.0, nan, inf, -inf, 1.5, -1.5, 2.5};
        for (std::int64_t i = 0; i < n; ++i) {
            const auto z = static_cast<std::size_t>(i);
            k[z] = (i * 7) % 37;
            kf[z] = float_keys[(i * 5) % 8];
            v[z] = i % 101 - 50;
            names[z] = dstd::fmt<"g{}">(k[z]);
        }
        DataFrame num = test_types::frame(
            {"k", "v"}, Series::flat_i64(k.data(), n, kv.data()),
            Series::flat_i64(v.data(), n));
        // Float keys: negative zero and zero are one group, every NaN is one.
        DataFrame flt = test_types::frame(
            {"k", "v"}, Series::flat_f64(kf.data(), n, kv.data()),
            Series::flat_i64(v.data(), n));
        DataFrame str = test_types::frame({"s", "v"}, Series::strings(names),
                                          Series::flat_i64(v.data(), n));
        const dstd::Vector<dstd::String> by_k = {"k"};
        const dstd::Vector<dstd::String> by_s = {"s"};
        for (const DataFrame* keyed : {&num, &flt}) {
            for (const GroupwiseOp op :
                 {GroupwiseOp::CumSum, GroupwiseOp::Diff, GroupwiseOp::Shift}) {
                INFO("float key=" << (keyed == &flt)
                                  << " op=" << static_cast<int>(op));
                const LazyFrame fast =
                    dftu_utils_test::ok(keyed->lazy().group_by(by_k).transform(
                        op, 1, RankMethod::Average, true));
                REQUIRE(fast.explain().find("group_transform") !=
                        dstd::String::npos);
                // The default budget keeps it in memory: a counting pass over
                // every row for the group count, then the hash pass over every
                // row.
                const std::uint64_t first = native_transform_single_key_rows();
                run(fast.collect(64));
                CHECK(native_transform_single_key_rows() - first ==
                      static_cast<std::uint64_t>(2 * n));
                // This budget spools the input after a few morsels, and the
                // sorted pass then reads every row.
                const std::uint64_t before = native_transform_single_key_rows();
                const DataFrame got = run(fast.memory_budget(4096).collect(64));
                CHECK(native_transform_single_key_rows() - before >=
                      static_cast<std::uint64_t>(n));
                expect_frames_equal(
                    got, run(dftu_utils_test::ok(composed_group_transform(
                                                     keyed->lazy(), by_k, op, 1,
                                                     RankMethod::Average, true))
                                 .collect(64)));
            }
        }
        // A string key takes the other path and does not count.
        const std::uint64_t mid = native_transform_single_key_rows();
        run(dftu_utils_test::ok(
                str.lazy().group_by(by_s).transform(GroupwiseOp::CumSum, 1,
                                                    RankMethod::Average, true))
                .memory_budget(4096)
                .collect(64));
        CHECK(native_transform_single_key_rows() == mid);
    }

    TEST_CASE("group transforms order NaN last and group -0.0 with 0.0") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const dstd::Vector<double> k = {0.0, -0.0, 0.0, nan, nan, 1.0, 1.0};
        const dstd::Vector<double> v = {1.0, nan, 5.0, 2.0, 7.0, 3.0, 4.0};
        const dstd::Vector<double> w = {5.0, nan, 1.0, 2.0, 7.0, 3.0, 4.0};
        const auto n = static_cast<std::int64_t>(k.size());
        DataFrame df = test_types::frame(
            {"k", "v", "w"}, Series::flat_f64(k.data(), n),
            Series::flat_f64(v.data(), n), Series::flat_f64(w.data(), n));
        const auto column = [](const DataFrame& f, dstd::StringView name) {
            const auto at =
                std::find(f.names.begin(), f.names.end(), dstd::String(name));
            REQUIRE(at != f.names.end());
            const Series s =
                f.columns[static_cast<std::size_t>(at - f.names.begin())]
                    .materialize();
            return dstd::Vector<double>(s.data<double>(),
                                        s.data<double>() + s.length());
        };
        for (const std::uint64_t budget :
             {std::uint64_t{0}, std::uint64_t{4096}}) {
            INFO("budget=" << budget);
            const auto cumulative = [&](GroupwiseOp op) {
                return run(
                    dftu_utils_test::ok(
                        df.lazy()
                            .memory_budget(budget)
                            .group_by(dstd::Vector<dstd::String>{"k"})
                            .transform(op, 0, dataframe::RankMethod::Average,
                                       true))
                        .collect(64));
            };
            // A NaN row stays NaN and is skipped, as pandas skips it.
            const auto same = [](dstd::Span<const double> got,
                                 std::initializer_list<double> want) {
                REQUIRE(got.size() >= want.size());
                std::size_t i = 0;
                for (const double x : want) {
                    INFO("row=" << i);
                    CHECK((std::isnan(x) ? std::isnan(got[i]) : got[i] == x));
                    ++i;
                }
            };
            same(column(cumulative(GroupwiseOp::CumMax), "v"),
                 {1.0, nan, 5.0, 2.0, 7.0, 3.0, 4.0});
            same(column(cumulative(GroupwiseOp::CumMin), "w"),
                 {5.0, nan, 1.0, 2.0, 2.0});
        }
    }

    TEST_CASE(
        "group transform under a tiny budget matches the in-memory plan") {
        // Chunks of about 1 KiB cut every partition (125 rows) several times,
        // so the carry of each function across a cut is exercised, including
        // seed rows, context rows, shifted counts and ranks and the
        // partition-aligned fallback.
        const std::int64_t MANY_GROUPS = 24;
        const std::int64_t n = MANY_GROUPS * 125;
        auto frame = [&](std::int64_t groups) {
            dstd::Vector<std::int64_t> k(n), v(n);
            dstd::Vector<double> f(n);
            dstd::Vector<std::int32_t> u(n);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto z = static_cast<std::size_t>(i);
                k[z] = (i * 31) % groups;
                v[z] = (i * 17) % 101 - 40;
                f[z] = static_cast<double>(i) * 0.37 - 100.0;
                u[z] = static_cast<std::int32_t>((i * 13) % 59) - 20;
            }
            return test_types::frame({"k", "v", "f", "u"}, i64s(k),
                                     i64s(v, valid_unless(n, 7, 0)),
                                     f64s(f, valid_unless(n, 11, 0)),
                                     Series::flat(TypeId::Int32, u.data(), n));
        };
        struct Case {
            GroupwiseOp op;
            std::int64_t n;
            RankMethod method;
        };
        const dstd::Vector<Case> cases = {
            {GroupwiseOp::CumSum, 0, RankMethod::Average},
            {GroupwiseOp::CumMax, 0, RankMethod::Average},
            {GroupwiseOp::CumMin, 0, RankMethod::Average},
            {GroupwiseOp::CumProd, 0, RankMethod::Average},
            {GroupwiseOp::CumCount, 0, RankMethod::Average},
            {GroupwiseOp::Shift, 1, RankMethod::Average},
            {GroupwiseOp::Shift, -2, RankMethod::Average},
            {GroupwiseOp::Shift, 3, RankMethod::Average},
            {GroupwiseOp::Diff, 0, RankMethod::Average},
            {GroupwiseOp::PctChange, 0, RankMethod::Average},
            {GroupwiseOp::FFill, 0, RankMethod::Average},
            {GroupwiseOp::BFill, 0, RankMethod::Average},
            {GroupwiseOp::RollingSum, 3, RankMethod::Average},
            {GroupwiseOp::RollingMin, 4, RankMethod::Average},
            {GroupwiseOp::RollingMax, 2, RankMethod::Average},
            {GroupwiseOp::Rank, 0, RankMethod::Min},
            {GroupwiseOp::Rank, 0, RankMethod::Dense},
            {GroupwiseOp::Rank, 0, RankMethod::Ordinal},
            {GroupwiseOp::Rank, 0, RankMethod::Average},
            {GroupwiseOp::Rank, 0, RankMethod::Max},
            {GroupwiseOp::Head, 2, RankMethod::Average},
            {GroupwiseOp::Tail, 2, RankMethod::Average},
            {GroupwiseOp::Nth, 1, RankMethod::Average},
        };
        const auto same = expect_frames_equal;
        const dstd::Vector<dstd::Vector<dstd::String>> key_sets = {{"k"}, {}};
        for (const std::int64_t groups : {MANY_GROUPS, std::int64_t{1}}) {
            const DataFrame df = frame(groups);
            for (const dstd::Vector<dstd::String>& keys : key_sets) {
                if (keys.empty() && groups != MANY_GROUPS) continue;
                for (const Case& c : cases) {
                    INFO("op=" << static_cast<int>(c.op) << " n=" << c.n
                               << " method=" << static_cast<int>(c.method)
                               << " groups=" << groups
                               << " keys=" << keys.size());
                    DataFrame want = run(
                        dftu_utils_test::ok(df.lazy().group_by(keys).transform(
                                                c.op, c.n, c.method, true))
                            .collect(64));
                    DataFrame got =
                        run(dftu_utils_test::ok(
                                df.lazy()
                                    .memory_budget(4096)
                                    .group_by(keys)
                                    .transform(c.op, c.n, c.method, true))
                                .collect(64));
                    same(got, want);
                }
            }
        }
    }

    TEST_CASE("lazy take matches the eager path") {
        DataFrame df = make_df();
        dstd::Vector<std::int64_t> idx{4, 0, 2, 2, 5};
        DataFrame lz = run(df.lazy().take(idx).collect(2));
        DataFrame eg = df.take(idx);
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("reverse and take stay exact when the budget forces spilling") {
        dstd::Vector<std::int64_t> a, s_idx;
        dstd::Vector<dstd::String> names;
        for (std::int64_t i = 0; i < 5000; ++i) {
            a.push_back(i * 3);
            names.push_back(dstd::fmt<"n{}">(i % 17));
        }
        DataFrame df =
            test_types::frame({"a", "s"}, Series::flat_i64(a.data(), 5000),
                              Series::strings(names));

        DataFrame rev = run(df.lazy().memory_budget(1).reverse().collect(64));
        DataFrame erev = df.reverse();
        REQUIRE(rev.num_rows() == 5000);
        for (std::int64_t i = 0; i < 5000; ++i)
            REQUIRE(rev.column("a").data<std::int64_t>()[i] ==
                    erev.column("a").data<std::int64_t>()[i]);

        dstd::Vector<std::int64_t> idx{4999, 0, 2500, 2500, 17, 4998, 3};
        DataFrame tk = run(df.lazy().memory_budget(1).take(idx).collect(64));
        DataFrame etk = df.take(idx);
        REQUIRE(tk.num_rows() == etk.num_rows());
        for (std::int64_t i = 0; i < tk.num_rows(); ++i)
            CHECK(tk.column("a").data<std::int64_t>()[i] ==
                  etk.column("a").data<std::int64_t>()[i]);
    }

    TEST_CASE(
        "a spilled sort orders int64 keys that doubles cannot tell apart") {
        constexpr std::int64_t N = 4000;
        constexpr std::int64_t BASE = std::int64_t{1} << 60;
        dstd::Vector<std::int64_t> k(N), v(N);
        std::uint64_t x = 88172645463325252ULL;
        for (std::int64_t i = 0; i < N; ++i) {
            k[i] = BASE + i;
            v[i] = i;
        }
        for (std::int64_t i = N - 1; i > 0; --i) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            const std::int64_t j = static_cast<std::int64_t>(x % (i + 1));
            std::swap(k[i], k[j]);
        }
        DataFrame df =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), N),
                              Series::flat_i64(v.data(), N));
        for (bool descending : {false, true}) {
            CAPTURE(descending);
            DataFrame out = run(df.lazy()
                                    .memory_budget(1)
                                    .sort_by("k", descending)
                                    .collect(32));
            REQUIRE(out.num_rows() == N);
            const std::int64_t* got = out.column("k").data<std::int64_t>();
            for (std::int64_t i = 0; i < N; ++i)
                REQUIRE(got[i] == (descending ? BASE + N - 1 - i : BASE + i));
        }
    }

    TEST_CASE("take reports an index past the end") {
        DataFrame df = make_df();
        CHECK_FALSE(
            run_result(df.lazy().memory_budget(1).take({1, 99}).collect(2))
                .has_value());
    }

    TEST_CASE("lazy filter_mask matches the eager DataFrame::filter(mask)") {
        DataFrame df = make_df();
        Series mask =
            dftu_utils_test::eval_ok(col(0) > std::int64_t{3}, ptrs(df));
        DataFrame lz = run(df.lazy().filter_mask(mask.share()).collect(2));
        DataFrame eg = df.filter(mask);
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("lazy reverse matches the eager path") {
        DataFrame df = make_df();
        DataFrame lz = run(df.lazy().reverse().collect(2));
        DataFrame eg = df.reverse();
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE(
        "lazy sort_by_multi matches the eager path (broadcast and "
        "per-column direction)") {
        dstd::Vector<std::int64_t> k{1, 1, 2, 2, 3};
        dstd::Vector<std::int64_t> v{20, 10, 40, 30, 5};
        DataFrame df =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), 5),
                              Series::flat_i64(v.data(), 5));

        DataFrame lz1 =
            run(df.lazy().sort_by_multi({"k", "v"}, false).collect(2));
        DataFrame eg1 = dftu_utils_test::ok(df.sort_by_multi(
            dftu_utils_test::span_of<dstd::String>({"k", "v"}), false));
        REQUIRE(lz1.num_rows() == eg1.num_rows());
        check_columns_match(lz1, eg1, {{"k", Cmp::Int}, {"v", Cmp::Int}});

        DataFrame lz2 =
            run(df.lazy()
                    .sort_by_multi({"k", "v"}, dstd::Vector<bool>{false, true})
                    .collect(2));
        DataFrame eg2 = dftu_utils_test::ok(
            df.sort_by_multi(dftu_utils_test::span_of<dstd::String>({"k", "v"}),
                             dstd::Vector<std::uint8_t>{0, 1}));
        REQUIRE(lz2.num_rows() == eg2.num_rows());
        check_columns_match(lz2, eg2, {{"k", Cmp::Int}, {"v", Cmp::Int}});
    }

    TEST_CASE("predicate pushdown moves a filter before reverse") {
        // reverse only flips row order, so a value-based filter commutes with
        // it and hoists ahead, same reasoning as sort_by.
        auto lf = make_df().lazy().reverse().filter(col(0) > std::int64_t{3});
        check_plan_order(lf, "filter",
                         "reverse");  // filter reordered before reverse

        DataFrame df = make_df();
        DataFrame eg = df.filter(dftu_utils_test::eval_ok(
                                     col(0) > std::int64_t{3}, ptrs(df)))
                           .reverse();
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("predicate pushdown moves a filter before sort_by_multi") {
        dstd::Vector<std::int64_t> k{3, 1, 2, 1, 3};
        dstd::Vector<std::int64_t> v{1, 2, 3, 4, 5};
        DataFrame df =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), 5),
                              Series::flat_i64(v.data(), 5));

        auto lf = df.lazy()
                      .sort_by_multi({"k", "v"}, false)
                      .filter(col(0) > std::int64_t{1});
        check_plan_order(
            lf, "filter",
            "sort_by_multi");  // filter reordered before sort_by_multi

        DataFrame eg = dftu_utils_test::ok(
            df.filter(
                  dftu_utils_test::eval_ok(col(0) > std::int64_t{1}, ptrs(df)))
                .sort_by_multi(
                    dftu_utils_test::span_of<dstd::String>({"k", "v"}), false));
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"k", Cmp::Int}});
    }

    TEST_CASE(
        "predicate pushdown leaves a filter after take (position-sensitive)") {
        // take's indices index into whatever reaches it; hoisting a filter
        // above it would renumber the rows out from under those indices.
        DataFrame df = make_df();
        dstd::Vector<std::int64_t> idx{5, 4, 3, 2, 1, 0};  // full reversal
        auto lf = df.lazy().take(idx).filter(col(0) > std::int64_t{3});
        check_plan_order(lf, "take",
                         "filter");  // NOT hoisted: take must run first

        DataFrame taken = df.take(idx);
        DataFrame eg = taken.filter(
            dftu_utils_test::eval_ok(col(0) > std::int64_t{3}, ptrs(taken)));
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("filter -> take -> select: projection pushdown, no hoist") {
        DataFrame df = make_df();
        dstd::Vector<std::int64_t> idx{0, 2, 1};
        auto lf =
            df.lazy().filter(col(0) > std::int64_t{1}).take(idx).select({"a"});
        const dstd::String plan = lf.explain();
        const auto proj = plan.find("select [a]");
        const auto filt = plan.rfind("filter");
        CHECK(proj != dstd::String::npos);
        CHECK(filt != dstd::String::npos);
        CHECK(proj < filt);  // projection pushed ahead of filter+take

        DataFrame filtered = df.filter(
            dftu_utils_test::eval_ok(col(0) > std::int64_t{1}, ptrs(df)));
        DataFrame eg = dftu_utils_test::ok(filtered.take(idx).select(
            dftu_utils_test::span_of<dstd::String>({"a"})));
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("filter -> reverse -> select: projection pushdown") {
        DataFrame df = make_df();
        auto lf =
            df.lazy().filter(col(0) > std::int64_t{2}).reverse().select({"a"});
        const dstd::String plan = lf.explain();
        CHECK(plan.find("select [a]") != dstd::String::npos);
        CHECK(plan.find("reverse") != dstd::String::npos);

        DataFrame filtered = df.filter(
            dftu_utils_test::eval_ok(col(0) > std::int64_t{2}, ptrs(df)));
        DataFrame eg = dftu_utils_test::ok(filtered.reverse().select(
            dftu_utils_test::span_of<dstd::String>({"a"})));
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("filter -> filter_mask -> select: projection pushdown") {
        // filter_mask's mask is positionally aligned to its OWN input stream,
        // so it is built against the already-filtered frame (5 rows), not the
        // original.
        DataFrame df = make_df();
        DataFrame filtered = df.filter(
            dftu_utils_test::eval_ok(col(0) > std::int64_t{1}, ptrs(df)));
        Series mask = dftu_utils_test::eval_ok(col(1) < std::int64_t{60},
                                               ptrs(filtered));  // b < 60

        auto lf = df.lazy()
                      .filter(col(0) > std::int64_t{1})
                      .filter_mask(mask.share())
                      .select({"a"});
        const dstd::String plan = lf.explain();
        CHECK(plan.find("select [a]") != dstd::String::npos);
        CHECK(plan.find("filter_mask") != dstd::String::npos);

        DataFrame eg = dftu_utils_test::ok(filtered.filter(mask).select(
            dftu_utils_test::span_of<dstd::String>({"a"})));
        DataFrame lz = run(lf.collect(2));
        REQUIRE(lz.num_rows() == eg.num_rows());
        check_columns_match(lz, eg, {{"a", Cmp::Int}});
    }

    TEST_CASE("sample / is_duplicated / group_by_dynamic") {
        DataFrame s = run(make_df().lazy().sample(3, 42).collect(2));
        CHECK(s.num_rows() == 3);

        // Streaming min-hash sample must match eager DataFrame::sample exactly,
        // across a multi-morsel scan (bounded state, same survivors + order).
        dstd::Vector<std::int64_t> big(100);
        for (std::int64_t i = 0; i < 100; ++i)
            big[static_cast<std::size_t>(i)] = i;
        DataFrame bf =
            test_types::frame({"x"}, Series::flat_i64(big.data(), 100));
        DataFrame lz = run(bf.lazy().sample(7, 123).collect(8));  // morsel 8
        DataFrame eg = bf.sample(7, 123);
        REQUIRE(lz.num_rows() == eg.num_rows());
        REQUIRE(lz.num_rows() == 7);
        const std::int64_t* lp = lz.column("x").data<std::int64_t>();
        const std::int64_t* ep = eg.column("x").data<std::int64_t>();
        for (std::int64_t i = 0; i < 7; ++i) CHECK(lp[i] == ep[i]);

        // is_duplicated / is_unique: two-pass, per-row mask in input order.
        // Must match eager across a multi-morsel scan.
        dstd::Vector<std::int64_t> d{1, 1, 2, 3, 2, 1};
        DataFrame df = test_types::frame({"x"}, Series::flat_i64(d.data(), 6));
        DataFrame du = run(df.lazy().is_duplicated().collect(2));
        CHECK(dstd::to_strings(du.names) ==
              dstd::Vector<dstd::String>{"is_duplicated"});
        REQUIRE(du.num_rows() == 6);
        Series ed = dftu_utils_test::ok(df.is_duplicated());
        for (std::int64_t i = 0; i < 6; ++i)
            CHECK(bit(du.column("is_duplicated"), i) == bit(ed, i));

        DataFrame uq = run(df.lazy().is_unique().collect(2));
        CHECK(dstd::to_strings(uq.names) ==
              dstd::Vector<dstd::String>{"is_unique"});
        Series eu = dftu_utils_test::ok(df.is_unique());
        for (std::int64_t i = 0; i < 6; ++i)
            CHECK(bit(uq.column("is_unique"), i) == bit(eu, i));

        dstd::Vector<std::int64_t> t{0, 1, 2, 3}, v{1, 1, 1, 1};
        DataFrame tf =
            test_types::frame({"t", "v"}, Series::flat_i64(t.data(), 4),
                              Series::flat_i64(v.data(), 4));
        dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "sum", 0.0}};
        DataFrame gd =
            run(tf.lazy().group_by_dynamic("t", 2, 2, aggs).collect(2));
        CHECK(dstd::to_strings(gd.names) ==
              dstd::Vector<dstd::String>{"t", "sum"});
        CHECK(gd.num_rows() == 2);  // windows [0,2), [2,4)
        CHECK(gd.column("sum").data<std::int64_t>()[0] == 2);

        // Streaming windowed agg must match eager across a multi-morsel scan,
        // including a sliding window (period > every). Ascending time.
        dstd::Vector<std::int64_t> bt(60), bv(60);
        for (std::int64_t i = 0; i < 60; ++i) {
            bt[static_cast<std::size_t>(i)] = i;
            bv[static_cast<std::size_t>(i)] = i * 2;
        }
        DataFrame wf =
            test_types::frame({"t", "v"}, Series::flat_i64(bt.data(), 60),
                              Series::flat_i64(bv.data(), 60));
        dstd::Vector<GroupAgg> wa{{Agg::Sum, "v", "s", 0.0},
                                  {Agg::Count, "", "c", 0.0}};
        DataFrame wl = run(
            wf.lazy().group_by_dynamic("t", 5, 12, wa).collect(7));  // sliding
        DataFrame we = dftu_utils_test::ok(wf.group_by_dynamic("t", 5, 12, wa));
        REQUIRE(wl.num_rows() == we.num_rows());
        const std::int64_t* lt = wl.column("t").data<std::int64_t>();
        const std::int64_t* et = we.column("t").data<std::int64_t>();
        const std::int64_t* ls = wl.column("s").data<std::int64_t>();
        const std::int64_t* es = we.column("s").data<std::int64_t>();
        const std::int64_t* lc = wl.column("c").data<std::int64_t>();
        const std::int64_t* ec = we.column("c").data<std::int64_t>();
        for (std::int64_t i = 0; i < wl.num_rows(); ++i) {
            CHECK(lt[i] == et[i]);
            CHECK(ls[i] == es[i]);
            CHECK(lc[i] == ec[i]);
        }
    }

    TEST_CASE("data-dependent schema: pivot / to_dummies / describe") {
        // to_dummies: one Int8 column per distinct value of "g".
        dstd::Vector<std::int64_t> g{0, 1, 0};
        DataFrame gf = test_types::frame({"g"}, Series::flat_i64(g.data(), 3));
        LazyFrame dl = gf.lazy().to_dummies("g");
        CHECK(dl.schema().empty());    // unknown until run
        DataFrame d = run(dl.collect(2));
        DataFrame dd = dftu_utils_test::ok(gf.to_dummies("g"));
        REQUIRE(d.names == dd.names);  // g_0, g_1 in ascending order
        REQUIRE(d.num_rows() == dd.num_rows());
        for (const dstd::SharedString& cn : d.names) {
            const std::int8_t* a = d.column(cn).data<std::int8_t>();
            const std::int8_t* b = dd.column(cn).data<std::int8_t>();
            for (std::int64_t r = 0; r < d.num_rows(); ++r) CHECK(a[r] == b[r]);
        }

        // pivot: rows = distinct index, one value column per distinct "on".
        dstd::Vector<std::int64_t> i{0, 0, 1, 1}, k{10, 20, 10, 20},
            v{1, 2, 3, 4};
        DataFrame pf = test_types::frame(
            {"i", "k", "v"}, Series::flat_i64(i.data(), 4),
            Series::flat_i64(k.data(), 4), Series::flat_i64(v.data(), 4));
        DataFrame p = run(pf.lazy().pivot("i", "k", "v", "sum").collect(2));
        DataFrame pe = dftu_utils_test::ok(pf.pivot("i", "k", "v", "sum"));
        REQUIRE(p.names == pe.names);  // i, 10, 20 (ascending on-values)
        REQUIRE(p.num_rows() == pe.num_rows());
        check_int_columns_match(p, pe);

        // describe: streaming stats must match eager, across small morsels.
        DataFrame ds = run(make_df().lazy().describe().collect(2));
        DataFrame de = make_df().describe();
        REQUIRE(ds.names == de.names);
        REQUIRE(ds.num_rows() == de.num_rows());  // 6 statistics
        for (const dstd::String& cn : {dstd::String("a"), dstd::String("b")}) {
            const double* s = ds.column(cn).data<double>();
            const double* e = de.column(cn).data<double>();
            for (std::int64_t r = 0; r < ds.num_rows(); ++r)
                CHECK(s[r] == doctest::Approx(e[r]));
        }
    }

    TEST_CASE("two-pass sinks spill the input under a tiny budget") {
        // memory_budget(1) forces the input spool to disk between passes; the
        // results must still match the in-memory path.
        dstd::Vector<std::int64_t> x{5, 3, 5, 1, 3, 5, 2, 1};
        DataFrame df = test_types::frame({"x"}, Series::flat_i64(x.data(), 8));
        DataFrame du =
            run(df.lazy().memory_budget(1).is_duplicated().collect(2));
        Series ed = dftu_utils_test::ok(df.is_duplicated());
        REQUIRE(du.num_rows() == 8);
        for (std::int64_t i = 0; i < 8; ++i)
            CHECK(bit(du.column("is_duplicated"), i) == bit(ed, i));

        dstd::Vector<std::int64_t> i2{0, 0, 1, 1}, k2{10, 20, 10, 20},
            v2{1, 2, 3, 4};
        DataFrame pf = test_types::frame(
            {"i", "k", "v"}, Series::flat_i64(i2.data(), 4),
            Series::flat_i64(k2.data(), 4), Series::flat_i64(v2.data(), 4));
        DataFrame p = run(
            pf.lazy().memory_budget(1).pivot("i", "k", "v", "sum").collect(2));
        DataFrame pe = dftu_utils_test::ok(pf.pivot("i", "k", "v", "sum"));
        REQUIRE(p.names == pe.names);
        check_int_columns_match(p, pe);
    }

    TEST_CASE(
        "pivot under a tiny budget matches eager over many index values") {
        const std::int64_t n = 3000;
        dstd::Vector<std::int64_t> k(n), v(n);
        dstd::Vector<dstd::String> i(n);
        for (std::int64_t r = 0; r < n; ++r) {
            const std::int64_t h = (r * 2654435761LL) % 1009;
            i[static_cast<std::size_t>(r)] = dstd::fmt<"row{}">(h);
            k[static_cast<std::size_t>(r)] = (r * 7 + h) % 5;
            v[static_cast<std::size_t>(r)] = r;
        }
        DataFrame pf = test_types::frame({"i", "k", "v"}, Series::strings(i),
                                         Series::flat_i64(k.data(), n),
                                         Series::flat_i64(v.data(), n));
        for (const char* agg : {"first", "last", "sum", "max"}) {
            DataFrame p = run(pf.lazy()
                                  .memory_budget(1)
                                  .pivot("i", "k", "v", agg)
                                  .collect(7));
            DataFrame pe = dftu_utils_test::ok(pf.pivot("i", "k", "v", agg));
            REQUIRE(p.names == pe.names);
            REQUIRE(p.num_rows() == pe.num_rows());
            for (std::int64_t r = 0; r < p.num_rows(); ++r)
                CHECK(p.column("i").string_at(r) ==
                      pe.column("i").string_at(r));
            for (std::size_t c = 1; c < p.names.size(); ++c) {
                const Series& a = p.columns[c];
                const Series& b = pe.columns[c];
                for (std::int64_t r = 0; r < p.num_rows(); ++r) {
                    REQUIRE(a.is_null(r) == b.is_null(r));
                    if (!a.is_null(r))
                        CHECK(a.data<std::int64_t>()[r] ==
                              b.data<std::int64_t>()[r]);
                }
            }
        }
    }

    TEST_CASE("a comparison the column type cannot take throws") {
        dstd::Vector<dstd::String> names{"a", "b", "c"};
        DataFrame f = test_types::frame({"name"}, Series::strings(names));
        LazyFrame lf = f.lazy().with_column("big", col(0) > std::int64_t{25});
        dftu_utils_test::expect_error(
            run_result(lf.collect()),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("predicate pushdown keeps a dependent filter after with_column") {
        // Filter on 'c' (col 2, the added column) must NOT move up.
        auto lf = make_df()
                      .lazy()
                      .with_column("c", col(0) + col(1))
                      .filter(col(2) > std::int64_t{50});  // c > 50
        const dstd::String plan = lf.explain();
        CHECK(plan.find("with_column") < plan.find("filter"));

        DataFrame r = run(lf.collect());
        // c = a+b in {11,22,33,44,55,66}; c > 50 -> rows 5,6 (c=55,66).
        CHECK(r.num_rows() == 2);
        CHECK(r.column("c").data<std::int64_t>()[0] == 55);
    }

    TEST_CASE(
        "InMemorySource projection pushdown returns only wanted columns") {
        InMemorySource src(make_df());  // columns a, b
        CHECK(src.names() == dstd::Vector<dstd::String>{"a", "b"});

        ScanRequest req;
        req.projection = {"b"};
        req.filters.push_back(col(0) > std::int64_t{1});
        ScanResult r = dftu_utils_test::ok(src.scan(req));

        // The whole-column engine applies the predicate, so the source leaves
        // it.
        REQUIRE(r.filters.size() == 1);
        CHECK(r.filters[0] == Pushed::No);

        DataFrame got =
            dftu_utils_test::ok(dftracer::utils::default_runtime()
                                    .submit(drain_cursor(std::move(r.cursor)))
                                    .get());
        REQUIRE(got.num_columns() == 1);  // only "b" was harvested
        REQUIRE(got.num_rows() == 6);
        const std::int64_t* bv = got.columns[0].data<std::int64_t>();
        CHECK(bv[0] == 10);
        CHECK(bv[5] == 60);
    }

    TEST_CASE("InMemorySource schema() round-trips a nested Struct column") {
        dstd::Vector<std::int64_t> lo{1, 2};
        dstd::Vector<double> hi{1.5, 2.5};
        dstd::Vector<Series> fields;
        fields.push_back(Series::flat_i64(lo.data(), 2));
        fields.push_back(Series::flat_f64(hi.data(), 2));
        Series st = Series::structs({"lo", "hi"}, std::move(fields));

        DataFrame df;
        df.names = dstd::make_shared_strings({"a", "range"});
        df.columns.push_back(Series::flat_i64(lo.data(), 2));
        df.columns.push_back(std::move(st));

        InMemorySource src(std::move(df));
        Schema schema = src.schema();
        REQUIRE(schema.fields.size() == 2);
        CHECK(schema.fields[0].name == "a");
        CHECK(schema.fields[0].type.id == TypeId::Int64);
        CHECK(schema.fields[1].name == "range");
        REQUIRE(schema.fields[1].type.id == TypeId::Struct);
        REQUIRE(schema.fields[1].type.fields.size() == 2);
        CHECK(schema.fields[1].type.fields[0].name == "lo");
        CHECK(schema.fields[1].type.fields[0].type.id == TypeId::Int64);
        CHECK(schema.fields[1].type.fields[1].name == "hi");
        CHECK(schema.fields[1].type.fields[1].type.id == TypeId::Float64);
    }

    TEST_CASE("streaming source with per-morsel schema reconciles by name") {
        auto source = dstd::make_shared<RaggedSource>();
        DataFrame r = run(LazyFrame::scan(source).collect());

        REQUIRE(r.num_rows() == 3);
        REQUIRE(r.column_index("a") >= 0);
        REQUIRE(r.column_index("b") >= 0);
        REQUIRE(r.column_index("c") >= 0);

        const Series& a =
            r.columns[static_cast<std::size_t>(r.column_index("a"))];
        CHECK(a.type() == dftracer::utils::dataframe::TypeId::Float64);
        const double* av = a.data<double>();
        CHECK(av[0] == doctest::Approx(1.0));
        CHECK(av[1] == doctest::Approx(2.0));
        CHECK(av[2] == doctest::Approx(3.5));

        const Series& b =
            r.columns[static_cast<std::size_t>(r.column_index("b"))];
        CHECK_FALSE(b.is_null(0));
        CHECK_FALSE(b.is_null(1));
        CHECK(b.is_null(2));

        const Series& c =
            r.columns[static_cast<std::size_t>(r.column_index("c"))];
        CHECK(c.is_null(0));
        CHECK(c.is_null(1));
        CHECK_FALSE(c.is_null(2));
        CHECK(c.string_at(2) == "x");
    }

    TEST_CASE("stream() yields morsels and collect() equals draining it") {
        auto lf = make_df().lazy().filter(col(0) > std::int64_t{3});

        auto [chunk_rows, streamed] = run_stream_probe(lf.stream(2));

        DataFrame collected = run(lf.collect(2));

        REQUIRE(chunk_rows.size() == 2);
        CHECK(chunk_rows[0] == 1);
        CHECK(chunk_rows[1] == 2);
        REQUIRE(streamed.num_rows() == 3);
        REQUIRE(streamed.num_rows() == collected.num_rows());
        REQUIRE(streamed.column_index("a") >= 0);
        const Series& a =
            streamed
                .columns[static_cast<std::size_t>(streamed.column_index("a"))];
        CHECK(a.data<std::int64_t>()[0] == 4);
        CHECK(a.data<std::int64_t>()[2] == 6);
    }

    TEST_CASE("DataFrame::stream() yields fixed-size row slices") {
        DataFrame df = make_df().slice(0, 5);  // 6 rows -> a 5-row prefix

        auto [chunk_rows, streamed] = run_stream_probe(df.stream(2));

        REQUIRE(chunk_rows.size() == 3);
        CHECK(chunk_rows[0] == 2);
        CHECK(chunk_rows[1] == 2);
        CHECK(chunk_rows[2] == 1);
        REQUIRE(streamed.num_rows() == 5);
        const Series& a =
            streamed
                .columns[static_cast<std::size_t>(streamed.column_index("a"))];
        const Series& orig_a =
            df.columns[static_cast<std::size_t>(df.column_index("a"))];
        for (std::int64_t i = 0; i < 5; ++i)
            CHECK(a.data<std::int64_t>()[i] == orig_a.data<std::int64_t>()[i]);
    }

    TEST_CASE("DataFrame::stream() yields nothing for an empty frame") {
        DataFrame df = make_df().slice(0, 0);
        auto [chunk_rows, streamed] = run_stream_probe(df.stream(2));
        CHECK(chunk_rows.empty());
        CHECK(streamed.num_columns() == 0);
    }

    TEST_CASE("a frame with no column gives a typed null and no column 0") {
        const DataFrame none;
        const auto typed =
            dftracer::utils::default_runtime()
                .submit(none.lazy()
                            .with_column("n", expr_lit_null(TypeId::Int64))
                            .collect())
                .get();
        REQUIRE(typed.has_value());
        REQUIRE(typed->num_columns() == 1);
        CHECK(typed->columns[0].type() == TypeId::Int64);
        CHECK(typed->num_rows() == 0);
        const auto copied =
            dftracer::utils::default_runtime()
                .submit(none.lazy().with_column("copy", col(0)).collect())
                .get();
        CHECK_FALSE(copied.has_value());
    }
}
