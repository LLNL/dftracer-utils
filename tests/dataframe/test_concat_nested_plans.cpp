// SPDX-License-Identifier: MIT
// A concat of concats: whatever the nesting, the rows, the order and the work
// are those of one concat of the same leaves, and the depth takes no stack.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <memory/fresh_process.h>
#include <runtime/cap_wait.h>
#endif

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::frame;
using test_types::i64s;
using test_types::ints;
using test_types::materialized;

namespace {

constexpr int DEEP = 10000;
// The default of a macOS thread, the smallest of the platforms.
constexpr std::size_t SMALL_STACK = std::size_t{512} << 10;

enum class Nesting : std::uint8_t { Right, Left, Mixed };

constexpr Nesting NESTINGS[] = {Nesting::Right, Nesting::Left, Nesting::Mixed};

// Two rows, `at` and -`at`.
LazyFrame leaf(std::int64_t at) {
    return lazy(frame({"k", "v"}, i64s({at, -at}), i64s({at * 10, at * 10})));
}

struct Nested {
    LazyFrame plan;
    // The k column of its rows.
    dstd::Vector<std::int64_t> keys;
};

// `depth` concats, each of one more leaf that `make` gives.
template <class Make>
Nested nested(Nesting nesting, int depth, Make make) {
    LazyFrame plan = make(std::int64_t{0});
    dstd::Deque<std::int64_t> order{0};
    for (std::int64_t at = 1; at <= depth; ++at) {
        const bool is_right = nesting == Nesting::Right ||
                              (nesting == Nesting::Mixed && at % 3 != 0);
        plan = is_right ? make(at).concat(plan) : plan.concat(make(at));
        if (is_right)
            order.push_front(at);
        else
            order.push_back(at);
    }
    dstd::Vector<std::int64_t> keys;
    for (const std::int64_t at : order) {
        keys.push_back(at);
        keys.push_back(-at);
    }
    return {std::move(plan), std::move(keys)};
}

dstd::Vector<std::int64_t> keys_of(const DataFrame& df) {
    return ints(materialized(df, "k"));
}

DataFrame collected(const LazyFrame& plan, std::int64_t batch_size = 0) {
    return test_types::run(plan.collect(batch_size));
}

std::atomic<std::uint64_t> g_finished{0};

// The coroutines that a collect of `plan` runs.
std::uint64_t coroutines_of(const LazyFrame& plan) {
    const std::uint64_t before = g_finished.load();
    (void)dftu_utils_test::ok(dftu_utils_test::run_here(plan.collect()));
    return g_finished.load() - before;
}

const coro::CoroutineHooks& counting_hooks() {
    static const coro::CoroutineHooks hooks = [] {
        coro::CoroutineHooks h;
        h.enqueue = [](void*, const void*, coro::CoroutineOrigin) {};
        h.resume = [](void*, const void*) {};
        h.suspend = [](void*, const void*) {};
        h.finish = [](void*, const void*) { ++g_finished; };
        return h;
    }();
    return hooks;
}

// Counts coroutines while it lives, then puts the earlier hooks back.
class CountingScope {
   public:
    CountingScope() { coro::set_coroutine_hooks(&counting_hooks()); }
    ~CountingScope() { coro::set_coroutine_hooks(previous_); }
    CountingScope(const CountingScope&) = delete;
    CountingScope& operator=(const CountingScope&) = delete;

   private:
    const coro::CoroutineHooks* previous_ = coro::coroutine_hooks();
};

// Runs `fn` on a thread with a small stack.
template <class Fn>
void on_small_stack(Fn fn) {
    dstd::Thread(std::move(fn), "small-stack", SMALL_STACK).join();
}

// One morsel of a declared column k and a column x that the schema lacks.
class WiderSource final : public Source {
   public:
    explicit WiderSource(std::int64_t at) : at_(at) {}

    Schema schema() const override {
        Schema s;
        s.fields.push_back(Field{"k", scalar(TypeId::Int64), true});
        return s;
    }
    bool undeclared_columns() const override { return true; }
    dstd::Optional<dstd::Vector<dstd::String>> held_names() const override {
        return dstd::Vector<dstd::String>{"k", "x"};
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Once>(at_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    class Once final : public Cursor {
       public:
        explicit Once(std::int64_t at) : at_(at) {}
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (is_done_) co_return MorselResult(dstd::nullopt);
            is_done_ = true;
            Morsel m;
            m.rows = 2;
            auto& dyn = m.dyn_state();
            dyn.intern = intern_;
            for (const char* name : {"k", "x"})
                dyn.name_ids.push_back(intern_->get_or_insert(name));
            m.columns.push_back(i64s({at_, -at_}));
            m.columns.push_back(i64s({at_ + 1, at_ + 2}));
            co_return MorselResult(std::move(m));
        }

       private:
        std::int64_t at_;
        dstd::SharedPtr<dstd::StringIntern> intern_ =
            dstd::make_shared<dstd::StringIntern>();
        bool is_done_ = false;
    };

    std::int64_t at_;
};

LazyFrame wider_leaf(std::int64_t at) {
    return LazyFrame::scan(dstd::make_shared<WiderSource>(at));
}

// One row a morsel, without end. A cursor of it reads its source when it goes.
class WatchedSource final : public Source {
   public:
    struct Seen {
        int late_close_count = 0;
        int close_count = 0;
        bool is_source_gone = false;
    };

    explicit WatchedSource(dstd::SharedPtr<Seen> seen)
        : seen_(std::move(seen)) {}
    ~WatchedSource() override { seen_->is_source_gone = true; }

    Schema schema() const override { return leaf(0).output_schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Endless>(seen_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    class Endless final : public Cursor {
       public:
        explicit Endless(dstd::SharedPtr<Seen> seen) : seen_(std::move(seen)) {}
        ~Endless() override {
            ++seen_->close_count;
            if (seen_->is_source_gone) ++seen_->late_close_count;
        }
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            Morsel m;
            m.rows = 1;
            m.columns.push_back(i64s({1}));
            m.columns.push_back(i64s({2}));
            co_return MorselResult(std::move(m));
        }

       private:
        dstd::SharedPtr<Seen> seen_;
    };

    dstd::SharedPtr<Seen> seen_;
};

}  // namespace

TEST_SUITE("concat_nested_plans") {
    TEST_CASE("the work of a collect grows with the leaves, not the depth") {
        const CountingScope counting;
        for (const Nesting nesting : NESTINGS) {
            CAPTURE(nesting);
            const std::uint64_t shallow =
                coroutines_of(nested(nesting, 50, leaf).plan);
            const std::uint64_t deep =
                coroutines_of(nested(nesting, 400, leaf).plan);
            REQUIRE(shallow > 50);
            // Eight times the leaves.
            CHECK(deep <= 9 * shallow);
        }
    }

    TEST_CASE("a deep plan runs, explains and goes on a small stack") {
        for (const Nesting nesting : NESTINGS) {
            CAPTURE(nesting);
            on_small_stack([nesting] {
                using dftu_utils_test::ok;
                using dftu_utils_test::run_here;
                Nested deep = nested(nesting, DEEP, leaf);
                CHECK(keys_of(ok(run_here(deep.plan.collect()))) == deep.keys);
                CHECK(keys_of(ok(run_here(
                          deep.plan.memory_budget(1 << 20).collect(1)))) ==
                      deep.keys);
                CHECK(deep.plan.explain().starts_with("scan [k, v]\nconcat"));
                const dstd::String analyzed =
                    ok(run_here(deep.plan.explain_analyze()));
                const dstd::String all =
                    dstd::fmt<"rows out {},">(deep.keys.size());
                CHECK(analyzed.find(all) != dstd::String::npos);
                dstd::Vector<LazyFrame> both{deep.plan, deep.plan.head(3)};
                const auto frames = ok(run_here(collect_all(both)));
                CHECK(keys_of(frames.front()) == deep.keys);
                CHECK(frames.back().num_rows() == 3);
                const auto state = ok(run_here(deep.plan.collect_group_state(
                    {}, {GroupAgg{Agg::Count, "k", "n"}})));
                CHECK(state != nullptr);
            });
        }
    }

    TEST_CASE("a cursor dropped in a side closes before the source goes") {
        for (const bool is_nested : {false, true}) {
            CAPTURE(is_nested);
            const auto seen = dstd::make_shared<WatchedSource::Seen>();
            const auto open = [&] {
                LazyFrame side =
                    LazyFrame::scan(dstd::make_shared<WatchedSource>(seen));
                if (is_nested) side = leaf(2).concat(side);
                return dftu_utils_test::ok(leaf(1).concat(side).open_cursor());
            };
            dstd::UniquePtr<Cursor> cursor = open();
            for (int i = 0; i < 5; ++i)
                REQUIRE(dftu_utils_test::ok(
                    dftu_utils_test::run_here(cursor->next(0))));
            CHECK_FALSE(seen->is_source_gone);
            CHECK(seen->close_count == 0);
            cursor.reset();
            CHECK(seen->is_source_gone);
            CHECK(seen->close_count == 1);
            CHECK(seen->late_close_count == 0);
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("fresh: a plan goes with no room left under the cap" *
              doctest::skip()) {
        fresh_process::announce();
        // Below and past the depth from which the ops go through one list.
        for (const std::int64_t depth : {20, 60}) {
            LazyFrame plan = leaf(0);
            for (int i = 0; i < 8000; ++i) plan = plan.head(1);
            for (std::int64_t at = 1; at <= depth; ++at)
                plan = leaf(at).head(1).concat(plan);
            const cap_wait::CapRoom cap(0);
            const LazyFrame last = std::move(plan);
        }
    }

    TEST_CASE("a plan needs no memory to go") {
        CHECK(fresh_process::run("fresh: a plan goes with no room left under "
                                 "the cap")
                  .ok());
    }
#endif

    TEST_CASE(
        "a deep plan with an index keeps it and a leaf without one "
        "drops it") {
        const auto labelled = [](std::int64_t at) {
            return dftu_utils_test::ok(leaf(at).with_index({"k"}));
        };
        on_small_stack([&] {
            const Nested deep = nested(Nesting::Right, DEEP, labelled);
            CHECK(deep.plan.index_names() == dstd::Vector<dstd::String>{"k"});
            const DataFrame got = dftu_utils_test::ok(
                dftu_utils_test::run_here(deep.plan.collect()));
            CHECK(keys_of(got) == deep.keys);
            CHECK(got.index_names().size() == 1);
            const LazyFrame mixed = deep.plan.concat(leaf(DEEP + 1));
            CHECK(mixed.index_names().empty());
            const DataFrame plain =
                dftu_utils_test::ok(dftu_utils_test::run_here(mixed.collect()));
            CHECK(plain.num_rows() ==
                  static_cast<std::int64_t>(deep.keys.size()) + 2);
            CHECK(plain.index_names().empty());
        });
    }

    TEST_CASE("a long chain of joins is replaced on a small stack") {
        constexpr int JOIN_COUNT = 1200;
        const LazyFrame start = leaf(1);
        const LazyFrame right = leaf(1);
        LazyFrame plan = start;
        for (int i = 0; i < JOIN_COUNT; ++i)
            plan = plan.join(right, {"k"}, {"k"}, JoinHow::Left,
                             dstd::fmt<"_{}">(i));
        REQUIRE(plan.status());
        CHECK(plan.schema().size() == JOIN_COUNT + 2);
        constexpr std::size_t STACK_SIZE = std::size_t{96} << 10;
        dstd::Thread([&] { plan = start; }, "small-stack", STACK_SIZE).join();
        CHECK(plan.schema().size() == 2);
    }

    TEST_CASE("a deep plan whose leaves have columns past their schema") {
        for (const Nesting nesting : NESTINGS) {
            CAPTURE(nesting);
            on_small_stack([nesting] {
                Nested deep = nested(nesting, DEEP, wider_leaf);
                const DataFrame got = dftu_utils_test::ok(
                    dftu_utils_test::run_here(deep.plan.collect()));
                CHECK(keys_of(got) == deep.keys);
                CHECK(ints(materialized(got, "x")).front() ==
                      deep.keys.front() + 1);
                // Both sides name x only when they run.
                const DataFrame joined =
                    dftu_utils_test::ok(dftu_utils_test::run_here(
                        wider_leaf(7).join(deep.plan, {"k"}, {"k"}).collect()));
                CHECK(dstd::to_strings(joined.names) ==
                      dstd::Vector<dstd::String>{"k", "x", "x_right"});
                CHECK(keys_of(joined) == dstd::Vector<std::int64_t>{7, -7});
            });
        }
    }

    TEST_CASE("every nesting gives the rows of the leaves in turn") {
        for (const Nesting nesting : NESTINGS) {
            CAPTURE(nesting);
            const Nested plan = nested(nesting, 7, leaf);
            const dstd::Vector<std::int64_t>& keys = plan.keys;
            const auto part = [&](std::size_t from, std::size_t count) {
                return dstd::Vector<std::int64_t>(
                    keys.begin() + static_cast<std::ptrdiff_t>(from),
                    keys.begin() + static_cast<std::ptrdiff_t>(from + count));
            };
            for (const std::int64_t batch : {0, 1, 4096}) {
                CAPTURE(batch);
                CHECK(keys_of(collected(plan.plan, batch)) == keys);
                CHECK(keys_of(collected(plan.plan.head(5), batch)) ==
                      part(0, 5));
                CHECK(keys_of(collected(plan.plan.tail(5), batch)) ==
                      part(keys.size() - 5, 5));
                CHECK(keys_of(collected(plan.plan.slice(3, 6), batch)) ==
                      part(3, 6));
                const DataFrame numbered =
                    collected(plan.plan.with_row_index("i"), batch);
                CHECK(ints(materialized(numbered, "i")).back() ==
                      static_cast<std::int64_t>(keys.size()) - 1);
                CHECK(keys_of(numbered) == keys);
                CHECK(keys_of(
                          collected(plan.plan.filter(col(0) >= std::int64_t{0}),
                                    batch))
                          .size() == 9);
                // The first row of a group is found by its place.
                CHECK(
                    keys_of(collected(plan.plan.unique({"v"}), batch)).size() ==
                    8);
            }
        }
    }

    TEST_CASE("steps between the concats apply to the plans below them") {
        const LazyFrame inner = leaf(1).concat(leaf(2)).head(3);
        const LazyFrame plan = leaf(3)
                                   .concat(inner)
                                   .concat(leaf(4))
                                   .filter(col(0) > std::int64_t{0})
                                   .concat(inner.concat(leaf(5)));
        const dstd::Vector<std::int64_t> want{3, 1, 2, 4, 1, -1, 2, 5, -5};
        for (const std::int64_t batch : {0, 1, 4096})
            CHECK(keys_of(collected(plan, batch)) == want);
        CHECK(keys_of(collected(plan.memory_budget(1), 0)) == want);
    }

    TEST_CASE("a mask step below nested concats still checks its length") {
        const dstd::Vector<std::uint8_t> bits{0xff};
        const Series three = Series::flat(TypeId::Bool, bits.data(), 3);
        LazyFrame plan = leaf(0).filter_mask(three.share());
        for (std::int64_t at = 1; at <= 5; ++at) plan = leaf(at).concat(plan);
        CHECK_FALSE(default_runtime().submit(plan.collect()).get());
        CHECK_FALSE(default_runtime().submit(plan.head(2).collect()).get());
    }

    TEST_CASE("explain keeps a line for each concat of the plan itself") {
        CHECK(leaf(0).concat(leaf(1)).concat(leaf(2)).explain() ==
              "scan [k, v]\nconcat\nconcat");
        CHECK(leaf(0).concat(leaf(1).concat(leaf(2))).explain() ==
              "scan [k, v]\nconcat");
    }

    TEST_CASE("the analysis counts the rows after each concat") {
        const auto analyzed = [](const LazyFrame& plan) {
            return dftu_utils_test::ok(
                default_runtime().submit(plan.explain_analyze()).get());
        };
        const auto in_order = [](dstd::StringView text,
                                 dstd::Span<const dstd::StringView> lines) {
            std::size_t at = 0;
            for (const dstd::StringView line : lines) {
                CAPTURE(line);
                at = text.find(line, at);
                REQUIRE(at != dstd::StringView::npos);
                at += line.size();
            }
        };
        const dstd::StringView left[] = {
            "scan: rows out 2,", "concat: rows in 2, rows out 4,",
            "concat: rows in 4, rows out 6,", "filter: rows in 6, rows out 3,"};
        in_order(analyzed(leaf(1).concat(leaf(2)).concat(leaf(3)).filter(
                     col(0) > std::int64_t{0})),
                 left);
        const dstd::StringView right[] = {"scan: rows out 2,",
                                          "concat: rows in 2, rows out 6,"};
        in_order(analyzed(leaf(1).concat(leaf(2).concat(leaf(3)))), right);
    }
}
