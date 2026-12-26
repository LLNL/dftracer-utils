// SPDX-License-Identifier: MIT
// Source planning hooks: the SourceAbsorption rule offers ops bottom up to
// Source::apply_*. A C++ fake exercises the planner contract.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/failing.h>
#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::frame;
using test_types::i64s;

namespace {

dstd::Vector<std::uint8_t> flags_of(dstd::Vector<bool> flags) {
    dstd::Vector<std::uint8_t> out;
    for (bool f : flags) out.push_back(f ? 1 : 0);
    return out;
}

template <class T>
T run(coro::CoroTask<dstd::Result<T>> t) {
    T out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
    if constexpr (std::is_same_v<T, DataFrame>)
        for (Series& c : out.columns) c = c.materialize();
    return out;
}

DataFrame share(const DataFrame& df) {
    DataFrame out;
    out.names = df.names;
    for (const Series& c : df.columns) out.columns.push_back(c.share());
    return out;
}

DataFrame make_df() {
    return frame({"a", "b", "g"}, i64s({1, 2, 3, 4, 5, 6}),
                 i64s({60, 50, 40, 30, 20, 10}), i64s({1, 1, 2, 2, 3, 3}));
}

dstd::Vector<std::int64_t> ints(const DataFrame& df, dstd::StringView name) {
    const Series& c = df.column(name);
    const std::int64_t* p = c.data<std::int64_t>();
    return dstd::Vector<std::int64_t>(p, p + c.length());
}

enum class Kind {
    Filter,
    Projection,
    Aggregation,
    Sort,
    TopN,
    Limit,
    Tail,
    Join
};

struct Log {
    dstd::Vector<Kind> offered;
    dstd::Optional<AggregateSpec> last_agg;
    dstd::Optional<SortSpec> last_sort;
    std::int64_t last_k = -1;
};

struct Policy {
    dstd::Set<Kind> accept;
    ApplyStatus filter_status = ApplyStatus::Exact;
    bool return_same_handle = false;
    bool projection_inexact = false;
};

// An in-memory source that absorbs ops by computing them eagerly. An Inexact
// filter leaves the rows unchanged and remembers the predicate so a repeat
// offer is refused.
class SmartSource final : public Source,
                          public std::enable_shared_from_this<SmartSource> {
   public:
    SmartSource(DataFrame df, dstd::SharedPtr<Log> log,
                dstd::SharedPtr<const Policy> policy,
                dstd::Set<std::uint64_t> seen = {})
        : inner_(share(df)),
          frame_(std::move(df)),
          log_(std::move(log)),
          policy_(std::move(policy)),
          seen_(std::move(seen)) {}

    Schema schema() const override { return inner_.schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        return inner_.scan(req);
    }
    const DataFrame* as_frame() const override { return inner_.as_frame(); }

    dstd::Optional<SourceApplication> apply_filter(
        const Expr& predicate) const override {
        log_->offered.push_back(Kind::Filter);
        const std::uint64_t fp = expr_fingerprint(predicate);
        if (!accepts(Kind::Filter) || seen_.count(fp)) return dstd::nullopt;
        dstd::Set<std::uint64_t> seen = seen_;
        seen.insert(fp);
        if (policy_->filter_status == ApplyStatus::Inexact)
            return derive(share(frame_), ApplyStatus::Inexact, std::move(seen));
        dstd::Vector<const Series*> in;
        for (const Series& c : frame_.columns) in.push_back(&c);
        return derive(frame_.filter(dftu_utils_test::eval_ok(predicate, in)),
                      ApplyStatus::Exact, std::move(seen));
    }

    dstd::Optional<SourceApplication> apply_projection(
        dstd::Span<const NamedExpr> exprs) const override {
        log_->offered.push_back(Kind::Projection);
        if (!accepts(Kind::Projection)) return dstd::nullopt;
        dstd::Vector<dstd::String> names;
        for (const NamedExpr& e : exprs)
            names.emplace_back(
                frame_.names[static_cast<std::size_t>(expr_col_index(e.expr))]
                    .view());
        return derive(dftu_utils_test::ok(frame_.select(names)),
                      policy_->projection_inexact ? ApplyStatus::Inexact
                                                  : ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_aggregation(
        const AggregateSpec& spec) const override {
        log_->offered.push_back(Kind::Aggregation);
        log_->last_agg = spec;
        if (!accepts(Kind::Aggregation)) return dstd::nullopt;
        dstd::Vector<dstd::String> keys;
        for (const NamedExpr& k : spec.keys) keys.push_back(k.name);
        dstd::Vector<GroupAgg> aggs;
        for (const auto& a : spec.aggs) {
            GroupAgg ga;
            ga.op = a.op;
            ga.out = a.out;
            ga.param = a.param;
            if (a.input.valid())
                ga.column = frame_.names[static_cast<std::size_t>(
                    expr_col_index(a.input))];
            aggs.push_back(ga);
        }
        return derive(
            dftu_utils_test::ok(dftu_utils_test::ok(frame_.group_by(keys, aggs))
                                    .sort_by(keys.front())),
            ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_sort(
        const SortSpec& spec) const override {
        log_->offered.push_back(Kind::Sort);
        log_->last_sort = spec;
        if (!accepts(Kind::Sort)) return dstd::nullopt;
        return derive(dftu_utils_test::ok(frame_.sort_by_multi(
                          spec.by, flags_of(spec.descending))),
                      ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_topn(
        const SortSpec& spec, std::int64_t k) const override {
        log_->offered.push_back(Kind::TopN);
        log_->last_sort = spec;
        log_->last_k = k;
        if (!accepts(Kind::TopN)) return dstd::nullopt;
        return derive(
            dftu_utils_test::ok(
                frame_.sort_by_multi(spec.by, flags_of(spec.descending)))
                .head(k),
            ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_limit(
        std::int64_t offset, std::int64_t n) const override {
        log_->offered.push_back(Kind::Limit);
        if (!accepts(Kind::Limit)) return dstd::nullopt;
        return derive(frame_.slice(offset, n), ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_tail(
        std::int64_t n) const override {
        log_->offered.push_back(Kind::Tail);
        if (!accepts(Kind::Tail)) return dstd::nullopt;
        return derive(frame_.tail(n), ApplyStatus::Exact);
    }

    dstd::Optional<SourceApplication> apply_join(
        const JoinSpec& spec) const override {
        log_->offered.push_back(Kind::Join);
        const auto* other = dynamic_cast<const SmartSource*>(spec.other.get());
        if (!accepts(Kind::Join) || !other) return dstd::nullopt;
        auto joined = frame_.join(other->frame_, spec.left_on, spec.right_on,
                                  spec.how, spec.suffix);
        if (!joined) return dstd::nullopt;
        return derive(std::move(*joined), ApplyStatus::Exact);
    }

   private:
    bool accepts(Kind k) const { return policy_->accept.count(k) != 0; }

    dstd::Optional<SourceApplication> derive(
        DataFrame df, ApplyStatus status,
        dstd::Optional<dstd::Set<std::uint64_t>> seen = dstd::nullopt) const {
        if (policy_->return_same_handle)
            return SourceApplication{shared_from_this(), status};
        return SourceApplication{
            dstd::make_shared<SmartSource>(std::move(df), log_, policy_,
                                           seen ? std::move(*seen) : seen_),
            status};
    }

    InMemorySource inner_;
    DataFrame frame_;
    dstd::SharedPtr<Log> log_;
    dstd::SharedPtr<const Policy> policy_;
    dstd::Set<std::uint64_t> seen_;
};

struct Smart {
    dstd::SharedPtr<Log> log;
    LazyFrame lf;
};

Smart smart(Policy policy) {
    auto log = dstd::make_shared<Log>();
    LazyFrame lf = LazyFrame::scan(dstd::make_shared<SmartSource>(
        make_df(), log, dstd::make_shared<Policy>(std::move(policy))));
    return Smart{std::move(log), std::move(lf)};
}

dstd::Vector<double> nums(const DataFrame& df, dstd::StringView name) {
    const Series& c = df.column(name);
    dstd::Vector<double> out;
    for (std::int64_t i = 0; i < c.length(); ++i)
        out.push_back(c.type() == TypeId::Float64
                          ? c.data<double>()[i]
                          : static_cast<double>(c.data<std::int64_t>()[i]));
    return out;
}

dstd::Set<Kind> all_kinds() {
    return {Kind::Filter, Kind::Projection, Kind::Aggregation, Kind::Sort,
            Kind::TopN,   Kind::Limit,      Kind::Tail,        Kind::Join};
}

}  // namespace

TEST_SUITE("source_hooks") {
    TEST_CASE("a plain source keeps every op and its plan") {
        LazyFrame lf = make_df()
                           .lazy()
                           .filter(col(0) > std::int64_t{2})
                           .sort_by("b")
                           .head(2);
        CHECK(dataframe::detail::plan_fingerprint(
                  dataframe::detail::apply_plan_rule(
                      lf, dataframe::detail::PlanRule::SourceAbsorption)) ==
              dataframe::detail::plan_fingerprint(lf));
    }

    TEST_CASE("an exact filter, sort and limit leave no residual ops") {
        Smart s = smart({all_kinds()});
        LazyFrame lf =
            s.lf.filter(col(0) > std::int64_t{2}).sort_by("b").head(2);
        const dstd::String plan = lf.explain();
        CHECK(plan.find("filter") == dstd::String::npos);
        CHECK(plan.find("sort_by") == dstd::String::npos);
        CHECK(plan.find("slice") == dstd::String::npos);
        DataFrame r = run(lf.collect());
        CHECK(ints(r, "a") == dstd::Vector<std::int64_t>{6, 5});
    }

    TEST_CASE("an inexact filter stays above the derived source") {
        Policy p{all_kinds()};
        p.filter_status = ApplyStatus::Inexact;
        Smart s = smart(p);
        LazyFrame lf = s.lf.filter(col(0) > std::int64_t{2})
                           .filter(col(1) > std::int64_t{20})
                           .sort_by("a");
        const dstd::String plan = lf.explain();
        CHECK(plan.find("filter") != dstd::String::npos);
        CHECK(plan.find("sort_by") != dstd::String::npos);
        DataFrame r = run(lf.collect());
        CHECK(ints(r, "a") == dstd::Vector<std::int64_t>{3, 4});
    }

    TEST_CASE("after an inexact filter only filters are offered") {
        Policy p{all_kinds()};
        p.filter_status = ApplyStatus::Inexact;
        Smart s = smart(p);
        s.log->offered.clear();
        dataframe::detail::apply_plan_rule(
            s.lf.filter(col(0) > std::int64_t{2})
                .filter(col(1) > std::int64_t{20})
                .sort_by("a"),
            dataframe::detail::PlanRule::SourceAbsorption);
        CHECK(s.log->offered == dstd::Vector<Kind>{Kind::Filter, Kind::Filter});
    }

    TEST_CASE("a refused op ends the walk") {
        Smart s = smart({{Kind::Filter, Kind::Limit}});
        s.log->offered.clear();
        LazyFrame lf =
            s.lf.filter(col(0) > std::int64_t{1}).sort_by("b").head(2);
        LazyFrame out = dataframe::detail::apply_plan_rule(
            lf, dataframe::detail::PlanRule::SourceAbsorption);
        CHECK(s.log->offered == dstd::Vector<Kind>{Kind::Filter, Kind::Sort});
        const dstd::String plan = out.explain();
        CHECK(plan.find("sort_by") != dstd::String::npos);
        CHECK(plan.find("slice") != dstd::String::npos);
        CHECK(ints(run(lf.collect()), "a") == dstd::Vector<std::int64_t>{6, 5});
    }

    TEST_CASE("a projection changes the source schema for later ops") {
        Smart s = smart({all_kinds()});
        LazyFrame lf = s.lf.select({"b", "a"}).filter(col(1) > std::int64_t{4});
        const dstd::String plan = lf.explain();
        CHECK(plan.rfind("scan [b, a]", 0) == 0);
        CHECK(plan.find("filter") == dstd::String::npos);
        DataFrame r = run(lf.collect());
        CHECK(dstd::to_strings(r.names) ==
              dstd::Vector<dstd::String>{"b", "a"});
        CHECK(ints(r, "a") == dstd::Vector<std::int64_t>{5, 6});
    }

    TEST_CASE("an aggregation arrives as positional expressions") {
        Smart s = smart({all_kinds()});
        LazyFrame lf =
            s.lf.group_by(dstd::Vector<dstd::String>{"g"},
                          {{Agg::Count, "", "n"}, {Agg::Sum, "b", "sum_b"}});
        DataFrame r = run(lf.collect());
        REQUIRE(s.log->last_agg);
        const AggregateSpec& spec = *s.log->last_agg;
        // Projection pushdown runs first and narrows the source to [b, g],
        // so the offered expressions index into that.
        REQUIRE(spec.keys.size() == 1);
        CHECK(spec.keys[0].name == "g");
        CHECK(expr_col_index(spec.keys[0].expr) == 1);
        REQUIRE(spec.aggs.size() == 2);
        CHECK(spec.aggs[0].op == Agg::Count);
        CHECK_FALSE(spec.aggs[0].input.valid());
        CHECK(spec.aggs[1].op == Agg::Sum);
        CHECK(expr_col_index(spec.aggs[1].input) == 0);
        CHECK(spec.aggs[1].out == "sum_b");
        CHECK(lf.explain().find("group_by") == dstd::String::npos);
        CHECK(dstd::to_strings(r.names) ==
              dstd::Vector<dstd::String>{"g", "n", "sum_b"});
        CHECK(nums(r, "sum_b") == dstd::Vector<double>{110, 70, 30});
    }

    TEST_CASE("topk arrives as a descending top-n") {
        Smart s = smart({all_kinds()});
        DataFrame r = run(s.lf.topk("b", 2, true).collect());
        REQUIRE(s.log->last_sort);
        CHECK(s.log->last_sort->by == dstd::Vector<dstd::String>{"b"});
        CHECK(s.log->last_sort->descending == dstd::Vector<bool>{true});
        CHECK(s.log->last_k == 2);
        CHECK(ints(r, "b") == dstd::Vector<std::int64_t>{60, 50});
    }

    TEST_CASE("the pipeline is idempotent with a smart source") {
        Policy p{all_kinds()};
        p.filter_status = ApplyStatus::Inexact;
        Smart s = smart(p);
        LazyFrame once = dataframe::detail::optimize_plan(
            s.lf.filter(col(0) > std::int64_t{2}).select({"a"}));
        CHECK(dataframe::detail::plan_fingerprint(
                  dataframe::detail::optimize_plan(once)) ==
              dataframe::detail::plan_fingerprint(once));
    }

    TEST_CASE("tail reaches the source") {
        Smart s = smart({all_kinds()});
        LazyFrame lf = s.lf.tail(2);
        CHECK(lf.explain().find("tail") == dstd::String::npos);
        CHECK(ints(run(lf.collect()), "a") == dstd::Vector<std::int64_t>{5, 6});
    }

    TEST_CASE("a join with a fully absorbed right side is absorbed") {
        Smart left = smart({all_kinds()});
        Smart right = smart({all_kinds()});
        LazyFrame lf =
            left.lf.join(right.lf.filter(col(0) > std::int64_t{4}), {"a"});
        CHECK(lf.explain().find("join") == dstd::String::npos);
        DataFrame got = run(lf.collect());
        DataFrame want = run(
            make_df()
                .lazy()
                .join(make_df().lazy().filter(col(0) > std::int64_t{4}), {"a"})
                .collect());
        CHECK(got.names == want.names);
        CHECK(ints(got, "a") == ints(want, "a"));
    }

    TEST_CASE("a join that matches null keys is not offered to a source") {
        Smart left = smart({all_kinds()});
        Smart right = smart({all_kinds()});
        LazyFrame lf = left.lf.join(right.lf, {"a"},
                                    dftracer::utils::dataframe::JoinHow::Inner,
                                    "_right", true);
        // The source's join has the SQL rule for null keys, so the host runs
        // this one: the join stays in the plan and is never offered.
        CHECK(lf.explain().find("join") != dstd::String::npos);
        CHECK(lf.explain().find("nulls_equal") != dstd::String::npos);
        CHECK(left.log->offered.empty());
    }

    TEST_CASE("a join whose right side keeps ops is not offered") {
        Smart left = smart({all_kinds()});
        Smart right = smart({{Kind::Filter}});
        left.log->offered.clear();
        LazyFrame lf = left.lf.join(right.lf.sort_by("b"), {"a"});
        CHECK(lf.explain().find("join") != dstd::String::npos);
        CHECK(left.log->offered.empty());
        CHECK(run(lf.collect()).num_rows() == 6);
    }

    TEST_CASE("a join with a different kind of source is refused") {
        Smart left = smart({all_kinds()});
        LazyFrame lf = left.lf.join(make_df().lazy(), {"a"});
        CHECK(lf.explain().find("join") != dstd::String::npos);
        CHECK(left.log->offered == dstd::Vector<Kind>{Kind::Join});
    }

    TEST_CASE("a hook returning the same handle ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        Policy p{all_kinds()};
        p.return_same_handle = true;
        Smart s = smart(p);
        (void)dataframe::detail::apply_plan_rule(
            s.lf.filter(col(0) > std::int64_t{1}),
            dataframe::detail::PlanRule::SourceAbsorption);
    }

    TEST_CASE("a hook returning the same handle is fatal") {
        auto result = fresh_process::run(
            "a hook returning the same handle ends the process");
        CHECK(result.aborted_with(
            "source planning hook accepted an op without a new source"));
    }

    TEST_CASE("an inexact schema change ends the process" * doctest::skip()) {
        fresh_process::announce_abort();
        Policy p{all_kinds()};
        p.projection_inexact = true;
        Smart s = smart(p);
        (void)dataframe::detail::apply_plan_rule(
            s.lf.select({"a"}), dataframe::detail::PlanRule::SourceAbsorption);
    }

    TEST_CASE("an inexact schema change is fatal") {
        auto result =
            fresh_process::run("an inexact schema change ends the process");
        CHECK(result.aborted_with(
            "source planning hook accepted an op as inexact, but it changes "
            "the schema"));
    }
}

namespace {

struct BatchLog {
    bool fail_batch = false;
    bool fail_open = false;
    bool undeclared = false;
    int opened = 0;
    int scans = 0;
    int batches = 0;
    std::size_t last_members = 0;
    std::size_t last_opened = 0;
};

// An in-memory source that reports a batch key, and counts how it is read.
class KeyedSource final : public Source {
   public:
    KeyedSource(DataFrame df, dstd::String key, dstd::SharedPtr<BatchLog> log,
                bool streams = true)
        : inner_(share(df)),
          frame_(std::move(df)),
          key_(std::move(key)),
          log_(std::move(log)),
          streams_(streams) {}

    Schema schema() const override { return inner_.schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ++log_->scans;
        return inner_.scan(req);
    }
    dstd::Optional<dstd::String> batch_key() const override { return key_; }
    bool streams_in_batch() const override { return streams_; }
    bool undeclared_columns() const override { return log_->undeclared; }
    dstd::Result<dstd::Optional<
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>>>>
    open_batch(dstd::Vector<dstd::SharedPtr<const Source>> members,
               std::uint64_t) const override {
        ++log_->opened;
        log_->last_opened = members.size();
        if (log_->fail_open)
            return dftracer::utils::common::make_error<"open boom">(
                dftracer::utils::common::ErrorCode::Io);
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>> out;
        for (const auto& m : members)
            out.push_back(dftu_utils_test::ok(
                              static_cast<const KeyedSource&>(*m).inner_.scan(
                                  ScanRequest{}))
                              .cursor);
        return out;
    }
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> collect_batch(
        dstd::Vector<dstd::SharedPtr<const Source>> members) const override {
        ++log_->batches;
        if (log_->fail_batch) co_await coro_test::failing_task("batch boom");
        log_->last_members = members.size();
        dstd::Vector<DataFrame> out;
        for (const auto& m : members)
            out.push_back(share(static_cast<const KeyedSource&>(*m).frame_));
        co_return out;
    }

   private:
    InMemorySource inner_;
    DataFrame frame_;
    dstd::String key_;
    dstd::SharedPtr<BatchLog> log_;
    bool streams_;
};

LazyFrame keyed(dstd::StringView key, dstd::SharedPtr<BatchLog> log,
                bool streams = true) {
    return LazyFrame::scan(dstd::make_shared<KeyedSource>(
        make_df(), dstd::String(key), std::move(log), streams));
}

}  // namespace

TEST_SUITE("batched leaves") {
    TEST_CASE("a join of two same-key sources reads through one batch") {
        auto log = dstd::make_shared<BatchLog>();
        LazyFrame lf =
            keyed("k", log).join(keyed("k", log).select({"a", "g"}), {"a"});
        DataFrame got = run(lf.collect());
        CHECK(log->batches == 1);
        CHECK(log->last_members == 2);
        CHECK(log->scans == 0);
        DataFrame want =
            run(make_df()
                    .lazy()
                    .join(make_df().lazy().select({"a", "g"}), {"a"})
                    .collect());
        CHECK(got.names == want.names);
        CHECK(ints(got, "a") == ints(want, "a"));
    }

    TEST_CASE("a concat shares the batch and keeps each side's ops") {
        auto log = dstd::make_shared<BatchLog>();
        LazyFrame lf =
            keyed("k", log)
                .filter(col(0) > std::int64_t{4})
                .concat(keyed("k", log).filter(col(0) < std::int64_t{2}));
        DataFrame got = run(lf.collect());
        CHECK(log->batches == 1);
        CHECK(ints(got, "a") == dstd::Vector<std::int64_t>{5, 6, 1});
    }

    TEST_CASE("different keys do not batch") {
        auto log = dstd::make_shared<BatchLog>();
        DataFrame got =
            run(keyed("x", log).join(keyed("y", log), {"a"}).collect());
        CHECK(log->batches == 0);
        CHECK(log->scans == 2);
        CHECK(got.num_rows() == 6);
    }

    TEST_CASE("collect_all streams a group of top-level plans") {
        auto log = dstd::make_shared<BatchLog>();
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {keyed("k", log).filter(col(0) > std::int64_t{3}),
                 keyed("k", log).head(2), keyed("k", log)}));
        // The plan with a head reads its own scan, in order; the others stream
        // together.
        CHECK(log->opened == 1);
        CHECK(log->batches == 0);
        CHECK(log->scans == 1);
        CHECK(ints(out[0], "a") == dstd::Vector<std::int64_t>{4, 5, 6});
        CHECK(out[1].num_rows() == 2);
        CHECK(out[2].num_rows() == 6);
    }

    TEST_CASE("a leading projection streams with the group") {
        auto log = dstd::make_shared<BatchLog>();
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {keyed("k", log).select({"g", "a"}), keyed("k", log)}));
        CHECK(log->opened == 1);
        CHECK(log->batches == 0);
        const DataFrame want =
            run(make_df().lazy().select({"g", "a"}).collect());
        CHECK(out[0].names == want.names);
        CHECK(ints(out[0], "a") == ints(want, "a"));
        CHECK(out[1].num_rows() == 6);
    }

    TEST_CASE("a lone member that finds its columns shares one read") {
        auto log = dstd::make_shared<BatchLog>();
        log->undeclared = true;
        const auto rows = keyed("k", log);
        const auto out = run(dftracer::utils::dataframe::collect_all(
            {rows, keyed("k", log, false)}));
        CHECK(log->batches == 1);
        CHECK(log->opened == 0);
        CHECK(log->scans == 0);
        CHECK(out[0].num_rows() == 6);
        CHECK(out[1].num_rows() == 6);
    }

    TEST_CASE("a member that cannot stream does not hold the others back") {
        auto log = dstd::make_shared<BatchLog>();
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {keyed("k", log).filter(col(0) > std::int64_t{3}),
                 keyed("k", log, false).head(2), keyed("k", log),
                 keyed("k", log, false)}));
        // Two stream together; the head reads its own scan, in order, and the
        // one other that cannot stream reads alone.
        CHECK(log->opened == 1);
        CHECK(log->last_opened == 2);
        CHECK(log->batches == 0);
        CHECK(log->scans == 2);
        CHECK(ints(out[0], "a") == dstd::Vector<std::int64_t>{4, 5, 6});
        CHECK(out[1].num_rows() == 2);
        CHECK(out[2].num_rows() == 6);
        CHECK(out[3].num_rows() == 6);
    }

    TEST_CASE("a concat arm that a head can leave unread reads alone") {
        auto log = dstd::make_shared<BatchLog>();
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {make_df().lazy().concat(keyed("k", log)).head(1),
                 keyed("k", log).null_count()}));
        CHECK(log->batches == 0);
        CHECK(log->opened == 0);
        CHECK(log->scans == 1);
        CHECK(ints(out[0], "a") == dstd::Vector<std::int64_t>{1});
        CHECK(out[1].num_rows() == 1);
    }

    TEST_CASE("a plan that reads its rows by place takes no streamed rows") {
        // An opened read hands rows out as they come. The first of a group
        // after a join reads them by place, so it does not stream.
        using dftracer::utils::dataframe::Agg;
        using dftracer::utils::dataframe::GroupAgg;
        auto log = dstd::make_shared<BatchLog>();
        const auto grouped = [&](Agg op) {
            return keyed("k", log)
                .join(make_df().lazy().select({"g"}), {"g"})
                .group_by("g", {GroupAgg{op, "a", "out"}});
        };
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {grouped(Agg::First), grouped(Agg::Sum), keyed("k", log)}));
        CHECK(log->opened == 1);
        CHECK(log->last_opened == 2);
        CHECK(log->scans == 1);
        CHECK(ints(out[0], "out") == dstd::Vector<std::int64_t>{1, 3, 5});
        CHECK(ints(out[1], "out") == dstd::Vector<std::int64_t>{6, 14, 22});
        CHECK(out[2].num_rows() == 6);
    }

    TEST_CASE("a single member that can stream reads with the others") {
        auto log = dstd::make_shared<BatchLog>();
        run(dftracer::utils::dataframe::collect_all(
            {keyed("k", log), keyed("k", log, false)}));
        CHECK(log->opened == 0);
        CHECK(log->batches == 1);
        CHECK(log->last_members == 2);
    }

    TEST_CASE("collect_all batches leaves across roots and their children") {
        auto log = dstd::make_shared<BatchLog>();
        dstd::Vector<DataFrame> out =
            run(dftracer::utils::dataframe::collect_all(
                {keyed("k", log).join(keyed("k", log), {"a"}),
                 keyed("k", log).head(2)}));
        // The plan with a head reads its own scan, in order. The join's two
        // sides share one buffered read, as the join's other side is no root.
        CHECK(log->opened == 0);
        CHECK(log->batches == 1);
        CHECK(log->last_members == 2);
        CHECK(log->scans == 1);
        CHECK(out[0].num_rows() == 6);
        CHECK(out[1].num_rows() == 2);
    }
}

namespace {

enum class BatchFault { NoCollect, ShortCollect, ShortOpen };

// A keyed source that breaks the batch contract the way `fault` says: it keeps
// the default collect_batch, returns too few frames, or opens too few cursors.
class FaultBatchSource final : public Source {
   public:
    FaultBatchSource(DataFrame df, BatchFault fault)
        : inner_(share(df)), frame_(std::move(df)), fault_(fault) {}

    Schema schema() const override { return inner_.schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        return inner_.scan(req);
    }
    dstd::Optional<dstd::String> batch_key() const override { return "k"; }
    bool streams_in_batch() const override {
        return fault_ == BatchFault::ShortOpen;
    }
    dstd::Result<dstd::Optional<
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>>>>
    open_batch(dstd::Vector<dstd::SharedPtr<const Source>>,
               std::uint64_t) const override {
        if (fault_ != BatchFault::ShortOpen)
            return dstd::Optional<dstd::Vector<
                dstd::UniquePtr<dftracer::utils::dataframe::Cursor>>>{};
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>> out;
        out.push_back(dftu_utils_test::ok(inner_.scan(ScanRequest{})).cursor);
        return out;
    }
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> collect_batch(
        dstd::Vector<dstd::SharedPtr<const Source>> members) const override {
        if (fault_ == BatchFault::NoCollect) {
            auto base = Source::collect_batch(std::move(members));
            co_return co_await std::move(base);
        }
        dstd::Vector<DataFrame> out;
        out.push_back(share(frame_));
        co_return out;
    }

   private:
    InMemorySource inner_;
    DataFrame frame_;
    BatchFault fault_;
};

void collect_faulty_batch(BatchFault fault) {
    auto leaf = [&] {
        return LazyFrame::scan(
            dstd::make_shared<FaultBatchSource>(make_df(), fault));
    };
    (void)dftracer::utils::default_runtime()
        .submit(dftracer::utils::dataframe::collect_all({leaf(), leaf()}))
        .get();
}

}  // namespace

TEST_SUITE("batch contract") {
    TEST_CASE("a batch source without collect_batch ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        collect_faulty_batch(BatchFault::NoCollect);
    }

    TEST_CASE("a batch source without collect_batch is fatal") {
        auto result = fresh_process::run(
            "a batch source without collect_batch ends the process");
        CHECK(result.aborted_with(
            "Source::collect_batch: a source with a batch_key() must "
            "override it"));
    }

    TEST_CASE("a collect_batch with too few frames ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        collect_faulty_batch(BatchFault::ShortCollect);
    }

    TEST_CASE("a collect_batch with too few frames is fatal") {
        auto result = fresh_process::run(
            "a collect_batch with too few frames ends the process");
        CHECK(result.aborted_with(
            "Source::collect_batch returned a frame count that differs from "
            "its member count"));
    }

    TEST_CASE("an open_batch with too few cursors ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        collect_faulty_batch(BatchFault::ShortOpen);
    }

    TEST_CASE("an open_batch with too few cursors is fatal") {
        auto result = fresh_process::run(
            "an open_batch with too few cursors ends the process");
        CHECK(result.aborted_with(
            "Source::open_batch returned a cursor count that differs from "
            "its member count"));
    }
}

namespace {

enum class SourceFault { Fail, Stop, ScanFails };

class FaultyCursor final : public dftracer::utils::dataframe::Cursor {
   public:
    explicit FaultyCursor(SourceFault fault) : fault_(fault) {}
    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (fault_ == SourceFault::Fail)
            co_await coro_test::failing_task("source boom");
        co_await coro::stop_here();
        co_return MorselResult(dstd::nullopt);
    }

   private:
    SourceFault fault_;
};

// A source from outside the dataframe library: its task throws or stops.
class FaultySource final : public Source {
   public:
    explicit FaultySource(SourceFault fault) : fault_(fault) {}
    Schema schema() const override {
        return {{dftracer::utils::dataframe::Field{
            "a", dftracer::utils::dataframe::scalar(TypeId::Int64), true}}};
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        if (fault_ == SourceFault::ScanFails)
            return dftracer::utils::common::make_error<"scan boom">(
                dftracer::utils::common::ErrorCode::Io);
        ScanResult r;
        r.cursor = dstd::make_unique<FaultyCursor>(fault_);
        r.filters.assign(req.filters.size(),
                         dftracer::utils::dataframe::Pushed::No);
        return r;
    }

   private:
    SourceFault fault_;
};

LazyFrame faulty(SourceFault fault) {
    return LazyFrame::scan(dstd::make_shared<FaultySource>(fault));
}

struct ParkLog {
    std::atomic<int> alive{0};
    std::atomic<int> parked{0};
    std::atomic<std::size_t> read_at_once{0};
    std::uint64_t budget = 0;
    coro::StopSource stop;
    coro::AsyncEvent never;
};

// Waits for ever in next(). The last of a pair to get there stops the query.
class ParkedCursor final : public dftracer::utils::dataframe::Cursor {
   public:
    explicit ParkedCursor(dstd::SharedPtr<ParkLog> log) : log_(std::move(log)) {
        ++log_->alive;
    }
    ~ParkedCursor() override { --log_->alive; }
    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (++log_->parked == 2) log_->stop.request_stop();
        co_await log_->never.wait();
        co_return MorselResult(dstd::nullopt);
    }

   private:
    dstd::SharedPtr<ParkLog> log_;
};

// A batch source that finds columns as it reads.
class ParkedSource final : public Source {
   public:
    explicit ParkedSource(dstd::SharedPtr<ParkLog> log, bool has_output = false)
        : log_(std::move(log)), has_output_(has_output) {}
    bool has_output() const override { return has_output_; }
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> collect_batch(
        dstd::Vector<dstd::SharedPtr<const Source>> members) const override {
        log_->read_at_once = members.size();
        co_return dftracer::utils::common::make_error<"read at once">(
            dftracer::utils::common::ErrorCode::Io);
    }
    Schema schema() const override {
        return {{dftracer::utils::dataframe::Field{
            "a", dftracer::utils::dataframe::scalar(TypeId::Int64), true}}};
    }
    bool undeclared_columns() const override { return true; }
    dstd::Optional<dstd::String> batch_key() const override { return "k"; }
    dstd::Result<ScanResult> scan(const ScanRequest&) const override {
        return dftracer::utils::common::make_error<"not one batch">(
            dftracer::utils::common::ErrorCode::Io);
    }
    dstd::Result<dstd::Optional<
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>>>>
    open_batch(dstd::Vector<dstd::SharedPtr<const Source>> members,
               std::uint64_t budget) const override {
        log_->budget = budget;
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>> out;
        for (std::size_t i = 0; i < members.size(); ++i)
            out.push_back(dstd::make_unique<ParkedCursor>(log_));
        return out;
    }

   private:
    dstd::SharedPtr<ParkLog> log_;
    bool has_output_;
};

}  // namespace

TEST_SUITE("source that fails") {
    TEST_CASE("a source whose task throws ends the collect with an error") {
        const auto collected = dftracer::utils::default_runtime()
                                   .submit(faulty(SourceFault::Fail).collect())
                                   .get();
        REQUIRE_FALSE(collected.has_value());
        CHECK(dstd::String(collected.error().c_str()).find("source boom") !=
              dstd::String::npos);
    }

    TEST_CASE("a source whose task throws fails the ops over it the same way") {
        const auto filtered = dftracer::utils::default_runtime()
                                  .submit(faulty(SourceFault::Fail)
                                              .filter(col(0) > std::int64_t{1})
                                              .head(3)
                                              .collect())
                                  .get();
        REQUIRE_FALSE(filtered.has_value());
        CHECK(dstd::String(filtered.error().c_str()).find("source boom") !=
              dstd::String::npos);
        const auto joined = dftracer::utils::default_runtime()
                                .submit(faulty(SourceFault::Fail)
                                            .join(make_df().lazy(), {"a"})
                                            .collect())
                                .get();
        REQUIRE_FALSE(joined.has_value());
        CHECK(dstd::String(joined.error().c_str()).find("source boom") !=
              dstd::String::npos);
    }

    TEST_CASE("a source whose task throws ends the stream with an error") {
        auto stream_error =
            [](LazyFrame lf) -> coro::CoroTask<dstd::Result<void>> {
            auto g = lf.stream();
            while (true) {
                auto df = co_await g.next();
                if (!df) break;
                if (!*df) co_return df->error();
            }
            co_return dstd::Result<void>();
        };
        const auto result = dftracer::utils::default_runtime()
                                .submit(stream_error(faulty(SourceFault::Fail)))
                                .get();
        REQUIRE_FALSE(result.has_value());
        CHECK(dstd::String(result.error().c_str()).find("source boom") !=
              dstd::String::npos);
    }

    TEST_CASE("a scan that fails ends the collect with its error") {
        const auto collected = dftracer::utils::default_runtime()
                                   .submit(faulty(SourceFault::ScanFails)
                                               .filter(col(0) > std::int64_t{1})
                                               .collect())
                                   .get();
        dftu_utils_test::expect_error(
            collected, dftracer::utils::common::ErrorCode::Io, "scan boom");
    }

    TEST_CASE("two plans that fail in one collect end it with an error") {
        const auto collected =
            dftracer::utils::default_runtime()
                .submit(dftracer::utils::dataframe::collect_all(
                    {faulty(SourceFault::ScanFails),
                     faulty(SourceFault::ScanFails)}))
                .get();
        dftu_utils_test::expect_error(
            collected, dftracer::utils::common::ErrorCode::Io, "scan boom");
    }

    TEST_CASE("an open_batch that fails ends the collect with its error") {
        auto log = dstd::make_shared<BatchLog>();
        log->fail_open = true;
        const auto collected =
            dftracer::utils::default_runtime()
                .submit(dftracer::utils::dataframe::collect_all(
                    {keyed("k", log), keyed("k", log)}))
                .get();
        CHECK(log->opened == 1);
        dftu_utils_test::expect_error(
            collected, dftracer::utils::common::ErrorCode::Io, "open boom");
    }

    TEST_CASE("a collect_batch that throws ends the collect with an error") {
        auto log = dstd::make_shared<BatchLog>();
        log->fail_batch = true;
        const auto collected =
            dftracer::utils::default_runtime()
                .submit(keyed("k", log)
                            .join(keyed("k", log).select({"a", "g"}), {"a"})
                            .collect())
                .get();
        CHECK(log->batches == 1);
        REQUIRE_FALSE(collected.has_value());
        CHECK(dstd::String(collected.error().c_str()).find("batch boom") !=
              dstd::String::npos);
    }

    TEST_CASE("a stopped join of one batch leaves no cursor behind") {
        auto log = dstd::make_shared<ParkLog>();
        const auto leaf = LazyFrame::scan(dstd::make_shared<ParkedSource>(log));
        auto joining = leaf.join(leaf, {"a"}).collect();
        const auto collected = dftracer::utils::default_runtime()
                                   .submit(coro::with_stop_token(
                                       std::move(joining), log->stop.token()))
                                   .get();
        CHECK(log->parked == 2);
        CHECK(log->alive == 0);
        REQUIRE_FALSE(collected.has_value());
        CHECK(collected.error().condition() == dstd::Condition::Cancelled);
    }

    TEST_CASE("a join over a source with an output reads it before it ends") {
        auto log = dstd::make_shared<ParkLog>();
        const auto leaf =
            LazyFrame::scan(dstd::make_shared<ParkedSource>(log, true));
        auto joining = leaf.join(leaf, {"a"}).collect();
        const auto got = dftracer::utils::default_runtime()
                             .submit(coro::with_stop_token(std::move(joining),
                                                           log->stop.token()))
                             .get();
        REQUIRE_FALSE(got.has_value());
        CHECK(dstd::String(got.error().c_str()).find("read at once") !=
              dstd::String::npos);
        CHECK(log->parked == 0);
    }

    TEST_CASE("a budget keeps one read for a nested plan and an output") {
        auto log = dstd::make_shared<ParkLog>();
        const auto leaf =
            LazyFrame::scan(dstd::make_shared<ParkedSource>(log, true));
        const auto got = dftracer::utils::default_runtime()
                             .submit(coro::with_stop_token(
                                 dftracer::utils::dataframe::collect_all(
                                     {frame({"a"}, i64s({1}))
                                          .lazy()
                                          .concat(leaf.memory_budget(4096)),
                                      leaf}),
                                 log->stop.token()))
                             .get();
        REQUIRE_FALSE(got.has_value());
        CHECK(log->read_at_once == 2);
    }

    TEST_CASE("the plans in a plan that must not spill get no limit") {
        constexpr std::uint64_t NO_SPILL =
            dftracer::utils::memory::NO_SPILL_BUDGET;
        const auto given = [](std::uint64_t budget) {
            auto log = dstd::make_shared<ParkLog>();
            const auto leaf =
                LazyFrame::scan(dstd::make_shared<ParkedSource>(log));
            auto collecting = leaf.concat(leaf).memory_budget(budget).collect();
            const auto got = dftracer::utils::default_runtime()
                                 .submit(coro::with_stop_token(
                                     std::move(collecting), log->stop.token()))
                                 .get();
            CHECK_FALSE(got.has_value());
            CHECK(log->parked == 2);
            return log->budget;
        };
        CHECK(given(NO_SPILL) == NO_SPILL);
        CHECK(given(std::uint64_t{64} << 20) < std::uint64_t{64} << 20);
    }

    TEST_CASE("a source that stops ends the collect stopped") {
        const auto collected = dftracer::utils::default_runtime()
                                   .submit(faulty(SourceFault::Stop).collect())
                                   .get();
        REQUIRE_FALSE(collected.has_value());
        CHECK(collected.error().condition() == dstd::Condition::Cancelled);
    }
}
