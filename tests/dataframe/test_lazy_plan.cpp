// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/hooked_source.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::frame;
using test_types::i64s;

#if DFTRACER_UTILS_TEST_PROBES
namespace dftracer::utils::dataframe {
extern thread_local std::uint64_t t_schema_step_count;
}
#endif

namespace {

// Counts schema() calls. A trace view can only answer them by reading its
// whole input.
class SchemaCountingSource final : public test_types::HookedSource {
   public:
    explicit SchemaCountingSource(std::int64_t* calls)
        : HookedSource(
              1, 4, {"a", "b"},
              [](std::int64_t c, std::int64_t r) { return c * 10 + r; },
              [](std::int64_t) {}),
          calls_(calls) {}

    Schema schema() const override {
        ++*calls_;
        return HookedSource::schema();
    }

   private:
    std::int64_t* calls_;
};

DataFrame run(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

DataFrame make_df() {
    return frame({"a", "b", "c"}, i64s({1, 2, 3, 4, 5, 6}),
                 i64s({10, 20, 30, 40, 50, 60}), i64s({7, 7, 8, 8, 9, 9}));
}

dstd::Vector<LazyFrame> sample_plans(const LazyFrame& base) {
    return {
        base,
        base.with_column("d", col(0) + col(1)).filter(col(0) > std::int64_t{2}),
        base.filter(col(0) > std::int64_t{2}).select({"a"}),
        base.with_column("d", col(0) + col(2))
            .filter(col(3) > std::int64_t{8})
            .select({"d"}),
        base.sort_by("b", true).filter(col(1) > std::int64_t{15}),
        base.filter(col(2) > std::int64_t{7})
            .group_by(dstd::Vector<dstd::String>{"c"},
                      {{dftracer::utils::dataframe::Agg::Sum, "a", "sum_a"}})
            .sort_by("c"),
        base.select({"b", "a"}).filter(col(1) > std::int64_t{1}),
        base.join(base.select({"a", "c"}), {"a"})
            .filter(col(0) > std::int64_t{1}),
    };
}

// Two aggregates of one name that differ in the type of their result.
template <TypeId RESULT>
struct NamedAgg {
    static constexpr const char* NAME = "lazy_plan_named";
    static constexpr UdafFlag FLAGS = UdafFlag::None;
    struct State {
        std::int64_t count = 0;
    };
    static dstd::Result<dstd::UniquePtr<NamedAgg>> bind(UdfBind& bind) {
        bind.result(RESULT);
        return dstd::make_unique<NamedAgg>();
    }
    dstd::Result<void> update(UdafStateSet<State>&, const UdfBatch&) const {
        return {};
    }
    dstd::Result<void> combine(State&, const State&) const { return {}; }
    dstd::Result<Column> finalize(UdafStateSet<State>&) const {
        return common::make_error(common::ErrorCode::Internal, "not run");
    }
};

}  // namespace

TEST_SUITE("lazy_plan") {
    TEST_CASE("a join after an aggregate follows a new registration") {
        const auto base = make_df().lazy();
        GroupAgg named{Agg::Udaf, "b", "m"};
        named.fn = NamedAgg<TypeId::String>::NAME;
        dstd::Vector<LazyFrame> plans;
        {
            const auto reg = make_udaf<NamedAgg<TypeId::String>>();
            REQUIRE(reg);
            for (const auto& grouped :
                 {base.group_by("a", {named}),
                  base.group_by_dynamic("a", 1, 1, {named})}) {
                plans.push_back(
                    grouped.join(base.select({"a"}), {"a"})
                        .join(base.select({"a"}), {"a"}, JoinHow::Semi));
                REQUIRE(plans.back().status());
                CHECK(plans.back().output_schema().fields[1].type.id ==
                      TypeId::String);
            }
        }
        const auto reg = make_udaf<NamedAgg<TypeId::Int64>>();
        REQUIRE(reg);
        for (const auto& plan : plans)
            CHECK(plan.output_schema().fields[1].type.id == TypeId::Int64);
    }

    TEST_CASE("group keys and aggregate names need no source schema") {
        std::int64_t calls = 0;
        const auto base =
            LazyFrame::scan(dstd::make_shared<SchemaCountingSource>(&calls));
        const auto grouped = base.group_by("a", {{Agg::Sum, "b", "total"}});
        CHECK(grouped.schema() == dstd::Vector<dstd::String>{"a", "total"});
        CHECK(calls == 0);
        CHECK(grouped.output_schema().fields.back().type.id == TypeId::Int64);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("resolving new names does not infer all previous column types") {
        LazyFrame plan = make_df().lazy();
        const auto before = t_schema_step_count;
        constexpr int COLUMN_COUNT = 64;
        for (int i = 0; i < COLUMN_COUNT; ++i) {
            const auto name = dstd::fmt<"v{}">(i);
            plan = plan.with_column(name, col(0) + col(1));
            const auto names = plan.schema();
            REQUIRE(names.size() == static_cast<std::size_t>(i + 4));
            CHECK(names.back() == name);
        }
        CHECK(t_schema_step_count - before <= COLUMN_COUNT);
        CHECK(plan.with_column("a", col(1)).schema() == plan.schema());
    }
#endif

    TEST_CASE("a growing join plan reads each schema step at most once") {
        std::int64_t calls = 0;
        LazyFrame plan =
            LazyFrame::scan(dstd::make_shared<SchemaCountingSource>(&calls));
        constexpr int JOIN_COUNT = 64;
#if DFTRACER_UTILS_TEST_PROBES
        const auto before = t_schema_step_count;
#endif
        for (int i = 0; i < JOIN_COUNT; ++i) {
            const auto right =
                frame({"a", dstd::fmt<"v{}">(i)}, i64s({1}), i64s({i}));
            plan = plan.join(right.lazy(), {"a"});
            REQUIRE(plan.status());
        }
        const Schema result = plan.output_schema();
        REQUIRE(result.fields.size() == JOIN_COUNT + 2);
        CHECK(result.fields.back().name == "v63");
        CHECK(result.fields.back().type.id == TypeId::Int64);
        CHECK(calls == 1);
#if DFTRACER_UTILS_TEST_PROBES
        CHECK(t_schema_step_count - before <= JOIN_COUNT);
#endif
        CHECK_FALSE(plan.join(make_df().lazy(), {"missing"}, {"a"}).status());
        CHECK(plan.join(make_df().lazy(), {"v63"}, {"a"}).status());
    }

    TEST_CASE("a join keeps its input schema when a branch replaces a type") {
        const auto base = make_df().lazy();
        const auto joined = base.join(base.select({"a", "b"}), {"a"});
        const auto right =
            frame({"a", "b"}, i64s({1}), Series::nulls(TypeId::String, 1));
        const auto lookup = joined.join(right.lazy(), {"a"}, JoinHow::Lookup);
        REQUIRE(lookup.status());
        const auto fields = lookup.output_schema().fields;
        REQUIRE(fields.size() == 4);
        CHECK(fields[1].type.id == TypeId::String);
        CHECK(fields[3].name == "b_right");
        CHECK(joined.output_schema().fields[1].type.id == TypeId::Int64);
        const auto rebased = dataframe::detail::rebase(
            joined, dstd::make_shared<InMemorySource>(
                        frame({"a", "x"}, i64s({1}), i64s({2}))));
        CHECK(rebased.schema() == dstd::Vector<dstd::String>{"a", "x", "b"});
    }

    TEST_CASE("a plan with no ops does not read its source schema") {
        std::int64_t calls = 0;
        LazyFrame lf =
            LazyFrame::scan(dstd::make_shared<SchemaCountingSource>(&calls));
        std::int64_t before = calls;
        (void)dataframe::detail::optimize_plan(lf);
        CHECK(calls == before);

        LazyFrame filtered = lf.filter(col(0) > std::int64_t{1});
        before = calls;
        (void)dataframe::detail::optimize_plan(filtered);
        CHECK(calls > before);
    }

    TEST_CASE("pipeline runs predicate, projection, then source absorption") {
        REQUIRE(dataframe::detail::PLAN_PIPELINE.size() == 3);
        CHECK(dataframe::detail::PLAN_PIPELINE[0] ==
              dataframe::detail::PlanRule::PredicatePushdown);
        CHECK(dataframe::detail::PLAN_PIPELINE[1] ==
              dataframe::detail::PlanRule::ProjectionPushdown);
        CHECK(dataframe::detail::PLAN_PIPELINE[2] ==
              dataframe::detail::PlanRule::SourceAbsorption);
        CHECK(dstd::String(dataframe::detail::plan_rule_name(
                  dataframe::detail::PlanRule::SourceAbsorption)) ==
              "source_absorption");
        CHECK(dstd::String(dataframe::detail::plan_rule_name(
                  dataframe::detail::PlanRule::PredicatePushdown)) ==
              "predicate_pushdown");
        CHECK(dstd::String(dataframe::detail::plan_rule_name(
                  dataframe::detail::PlanRule::ProjectionPushdown)) ==
              "projection_pushdown");
    }

    TEST_CASE("fingerprint is structural") {
        LazyFrame base = make_df().lazy();
        auto build = [&](std::int64_t lit) {
            return base.with_column("d", col(0) + col(1))
                .filter(col(0) > lit)
                .select({"a", "d"});
        };
        CHECK(dataframe::detail::plan_fingerprint(build(3)) ==
              dataframe::detail::plan_fingerprint(build(3)));
        CHECK(dataframe::detail::plan_fingerprint(build(3)) !=
              dataframe::detail::plan_fingerprint(build(4)));
        CHECK(dataframe::detail::plan_fingerprint(base.select({"a", "b"})) !=
              dataframe::detail::plan_fingerprint(base.select({"b", "a"})));
        CHECK(dataframe::detail::plan_fingerprint(base.sort_by("a", true)) !=
              dataframe::detail::plan_fingerprint(base.sort_by("a", false)));
        CHECK(dataframe::detail::plan_fingerprint(
                  base.filter(col(0) > std::int64_t{1})) !=
              dataframe::detail::plan_fingerprint(
                  base.filter(col(1) > std::int64_t{1})));
    }

    TEST_CASE("fingerprint covers child plans") {
        LazyFrame base = make_df().lazy();
        LazyFrame r1 = base.filter(col(0) > std::int64_t{1});
        LazyFrame r2 = base.filter(col(0) > std::int64_t{2});
        CHECK(dataframe::detail::plan_fingerprint(base.concat(r1)) ==
              dataframe::detail::plan_fingerprint(
                  base.concat(base.filter(col(0) > std::int64_t{1}))));
        CHECK(dataframe::detail::plan_fingerprint(base.concat(r1)) !=
              dataframe::detail::plan_fingerprint(base.concat(r2)));
        CHECK(dataframe::detail::plan_fingerprint(base.join(r1, {"a"})) !=
              dataframe::detail::plan_fingerprint(base.join(r2, {"a"})));
    }

    TEST_CASE("fingerprint separates sources") {
        CHECK(dataframe::detail::plan_fingerprint(make_df().lazy()) !=
              dataframe::detail::plan_fingerprint(make_df().lazy()));
    }

    TEST_CASE("predicate pushdown alone hoists the filter") {
        LazyFrame lf = make_df()
                           .lazy()
                           .with_column("d", col(0) + col(1))
                           .filter(col(0) > std::int64_t{3});
        LazyFrame moved = dataframe::detail::apply_plan_rule(
            lf, dataframe::detail::PlanRule::PredicatePushdown);
        CHECK(dataframe::detail::plan_fingerprint(moved) !=
              dataframe::detail::plan_fingerprint(lf));
        const dstd::String plan = moved.explain();
        CHECK(plan.find("filter") < plan.find("with_column"));
        CHECK(dataframe::detail::plan_fingerprint(
                  dataframe::detail::apply_plan_rule(
                      lf, dataframe::detail::PlanRule::ProjectionPushdown)) ==
              dataframe::detail::plan_fingerprint(lf));
    }

    TEST_CASE("projection pushdown alone inserts the source projection") {
        LazyFrame lf =
            make_df().lazy().filter(col(0) > std::int64_t{2}).select({"a"});
        LazyFrame pruned = dataframe::detail::apply_plan_rule(
            lf, dataframe::detail::PlanRule::ProjectionPushdown);
        CHECK(dataframe::detail::plan_fingerprint(pruned) !=
              dataframe::detail::plan_fingerprint(lf));
        CHECK(dataframe::detail::plan_fingerprint(
                  dataframe::detail::apply_plan_rule(
                      lf, dataframe::detail::PlanRule::PredicatePushdown)) ==
              dataframe::detail::plan_fingerprint(lf));
        DataFrame got = run(pruned.collect());
        DataFrame want = run(lf.collect());
        REQUIRE(got.num_rows() == want.num_rows());
        CHECK(got.names == want.names);
    }

    TEST_CASE("projection pushdown keeps only what each with_column reads") {
        // a and c reach the group-by through d and the filter; b is never
        // read. The filter reads the old c, the with_column replaces it.
        LazyFrame lf =
            make_df()
                .lazy()
                .filter(col(2) > std::int64_t{7})
                .with_column("d", col(0) + col(0))
                .with_column("c", col(2) + col(2))
                .group_by(dstd::Vector<dstd::String>{"c"},
                          {{dftracer::utils::dataframe::Agg::Max, "d", "m"}});
        LazyFrame pruned = dataframe::detail::apply_plan_rule(
            lf, dataframe::detail::PlanRule::ProjectionPushdown);
        CHECK(dataframe::detail::plan_fingerprint(pruned) !=
              dataframe::detail::plan_fingerprint(lf));
        const dstd::String plan = pruned.explain();
        CHECK(plan.find("select") < plan.find("filter"));
        DataFrame got = run(pruned.collect());
        DataFrame want = run(make_df()
                                 .lazy()
                                 .filter(col(2) > std::int64_t{7})
                                 .with_column("d", col(0) + col(0))
                                 .with_column("c", col(2) + col(2))
                                 .collect());
        REQUIRE(got.num_rows() == 2);
        const std::int64_t want_keys[] = {16, 18};
        const std::int64_t want_max[] = {8, 12};
        for (std::size_t i = 0; i < 2; ++i) {
            CHECK(got.column("c").data<std::int64_t>()[i] == want_keys[i]);
            CHECK(got.column("m").data<std::int64_t>()[i] == want_max[i]);
        }
        CHECK(want.num_rows() == 4);
    }

    TEST_CASE("optimize_plan equals the pipeline applied rule by rule") {
        LazyFrame base = make_df().lazy();
        for (const LazyFrame& lf : sample_plans(base)) {
            LazyFrame stepwise = lf;
            for (dataframe::detail::PlanRule rule :
                 dataframe::detail::PLAN_PIPELINE)
                stepwise = dataframe::detail::apply_plan_rule(stepwise, rule);
            CHECK(dataframe::detail::plan_fingerprint(
                      dataframe::detail::optimize_plan(lf)) ==
                  dataframe::detail::plan_fingerprint(stepwise));
        }
    }

    TEST_CASE("every rule and the pipeline are idempotent") {
        LazyFrame base = make_df().lazy();
        for (const LazyFrame& lf : sample_plans(base)) {
            for (dataframe::detail::PlanRule rule :
                 dataframe::detail::PLAN_PIPELINE) {
                LazyFrame once = dataframe::detail::apply_plan_rule(lf, rule);
                CHECK(dataframe::detail::plan_fingerprint(
                          dataframe::detail::apply_plan_rule(once, rule)) ==
                      dataframe::detail::plan_fingerprint(once));
            }
            LazyFrame once = dataframe::detail::optimize_plan(lf);
            CHECK(dataframe::detail::plan_fingerprint(
                      dataframe::detail::optimize_plan(once)) ==
                  dataframe::detail::plan_fingerprint(once));
        }
    }

    TEST_CASE("an optimized plan returns the same rows") {
        LazyFrame base = make_df().lazy();
        for (const LazyFrame& lf : sample_plans(base)) {
            DataFrame want = run(lf.collect());
            DataFrame got = run(dataframe::detail::optimize_plan(lf).collect());
            CHECK(got.names == want.names);
            REQUIRE(got.num_rows() == want.num_rows());
            for (std::size_t c = 0; c < want.columns.size(); ++c) {
                REQUIRE(got.columns[c].type() == want.columns[c].type());
                if (want.columns[c].type() != TypeId::Int64) continue;
                for (std::int64_t r = 0; r < want.num_rows(); ++r)
                    CHECK(got.columns[c].data<std::int64_t>()[r] ==
                          want.columns[c].data<std::int64_t>()[r]);
            }
        }
    }

    TEST_CASE("visit_plan reaches join and concat children depth first") {
        LazyFrame base = make_df().lazy();
        LazyFrame inner = base.concat(base.filter(col(0) > std::int64_t{1}));
        LazyFrame root =
            base.join(inner, {"a"}).filter(col(0) > std::int64_t{2});
        dstd::Vector<dstd::Pair<std::uint64_t, int>> seen;
        dataframe::detail::visit_plan(root, [&](const LazyFrame& lf,
                                                int depth) {
            seen.emplace_back(dataframe::detail::plan_fingerprint(lf), depth);
        });
        REQUIRE(seen.size() == 3);
        CHECK(seen[0] == dstd::Pair<std::uint64_t, int>{
                             dataframe::detail::plan_fingerprint(root), 0});
        CHECK(seen[1] == dstd::Pair<std::uint64_t, int>{
                             dataframe::detail::plan_fingerprint(inner), 1});
        CHECK(seen[2].second == 2);
    }

    TEST_CASE("visit_plan on a leaf plan visits only the root") {
        int calls = 0;
        dataframe::detail::visit_plan(make_df().lazy().select({"a"}),
                                      [&](const LazyFrame&, int depth) {
                                          CHECK(depth == 0);
                                          ++calls;
                                      });
        CHECK(calls == 1);
    }
}
