// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/hooked_source.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <numeric>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
// No fraction of this budget is reached by the data below, so every spill in
// these tests comes from the governor.
constexpr std::uint64_t LAZY_BUDGET = std::uint64_t{1} << 30;

struct Budget {
    explicit Budget(std::size_t bytes) { set(bytes); }
    explicit Budget(const memory::Config& c) { set(c); }
    ~Budget() { memory::configure(memory::Config{}); }
    static void set(std::size_t bytes) {
        memory::Config c;
        c.budget = bytes;
        set(c);
    }
    static void set(const memory::Config& c) {
        // The env settings apply once, at the first runtime start; applied
        // here first, they cannot later replace this budget.
        REQUIRE(common::configure_memory_from_env());
        memory::configure(c);
    }
};

// Distinct keys, ten rows per key in a full frame. A group-by or a set of the
// keys needs state that grows with this.
constexpr std::int64_t KEYS = 6553;

std::int64_t key_of(std::int64_t i) { return (i * 7919) % KEYS; }

std::int64_t cell_of(std::int64_t column, std::int64_t row) {
    return column == 0 ? key_of(row) : column == 1 ? row : row % 4;
}

// `morsels` morsels of `rows` rows: k, a scrambled key, and v = the row
// number, and p = v % 4.
class Hooked : public test_types::HookedSource {
   public:
    Hooked(std::int64_t morsels, std::int64_t rows, Hook hook,
           bool typed = true)
        : HookedSource(morsels, rows, {"k", "v", "p"}, cell_of, std::move(hook),
                       typed) {}
};

dstd::Vector<std::int64_t> ints(const DataFrame& f, dstd::StringView name) {
    const auto it = std::find(f.names.begin(), f.names.end(), name);
    REQUIRE(it != f.names.end());
    const Series c =
        f.columns[static_cast<std::size_t>(it - f.names.begin())].materialize();
    const std::int64_t* p = c.data<std::int64_t>();
    return dstd::Vector<std::int64_t>(p, p + c.length());
}

// The open pools whose path ends in `tail`.
dstd::Vector<memory::detail::PoolStats> pools_named(dstd::StringView tail) {
    dstd::Vector<memory::detail::PoolStats> out;
    for (memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.path.ends_with(tail)) out.push_back(std::move(p));
    return out;
}

std::size_t reserved_of(std::uint16_t id) {
    for (const memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.id == id) return p.reserved;
    return 0;
}

// Reserves more than the budget leaves from a pool of its own, so the
// manager posts the shortfall to the holders. Returns the status.
memory::Status hog(std::size_t bytes) {
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("hog");
    REQUIRE(pool);
    return memory::detail::PoolAccess::reserve(*pool, bytes).status();
}

// Every row of `f` as one line of its cells, in order or sorted.
dstd::Vector<dstd::String> rows_of(const DataFrame& f, bool sorted) {
    dstd::Vector<dstd::String> out(static_cast<std::size_t>(f.num_rows()));
    for (const Series& c : f.columns)
        for (std::int64_t i = 0; i < f.num_rows(); ++i)
            out[static_cast<std::size_t>(i)] += dstd::fmt<"{}|">(
                (c.is_null(i) ? dstd::String("null") : cell_to_string(c, i)));
    if (sorted) std::sort(out.begin(), out.end());
    return out;
}

constexpr std::int64_t MORSELS = 64;
constexpr std::int64_t ROWS = 1024;
static_assert(MORSELS * ROWS >= 10 * KEYS);
constexpr std::int64_t ASK_AT = 32;
// A global budget the state at ASK_AT is a fair share of, and that the whole
// frame stays under.
constexpr std::uint64_t BUDGET = 4 * MIB;

using Plan = dstd::Function<LazyFrame(LazyFrame)>;

struct Asked {
    DataFrame plain;
    DataFrame asked;
    memory::Status status = memory::Status::Ok;
    std::size_t before = 0;
    std::size_t after = SIZE_MAX;
};

// Runs `plan` over a fresh source twice, once as is and once with a request
// for half of what the budget holds posted at morsel ASK_AT. `before` and
// `after` are the reservation of the pool ending in `tail` then and its
// smallest one later.
Asked run_asked(const Plan& plan, dstd::StringView tail, bool typed = true) {
    Asked r;
    r.plain =
        dftu_utils_test::ok(plan(LazyFrame::scan(dstd::make_shared<Hooked>(
                                     MORSELS, ROWS, nullptr, typed)))
                                .memory_budget(LAZY_BUDGET)
                                .collect()
                                .get());
    std::uint16_t id = 0;
    auto source = dstd::make_shared<Hooked>(
        MORSELS, ROWS,
        [&](std::int64_t i) {
            if (i == ASK_AT) {
                const dstd::Vector<memory::detail::PoolStats> pools =
                    pools_named(tail);
                REQUIRE(pools.size() == 1);
                id = pools.front().id;
                r.before = pools.front().reserved;
                const std::size_t held =
                    memory::detail::Manager::get().root().reserved();
                r.status =
                    hog(memory::detail::Manager::get().budget() - held / 2);
            }
            if (i > ASK_AT && id != 0)
                r.after = std::min(r.after, reserved_of(id));
        },
        typed);
    r.asked = dftu_utils_test::ok(dftu_utils_test::run_here(
        plan(LazyFrame::scan(source)).memory_budget(LAZY_BUDGET).collect()));
    return r;
}

LazyFrame window_of(const LazyFrame& plan,
                    dstd::Vector<dftu_window_spec> specs) {
    const char* part[] = {"p"};
    const char* order[] = {"v"};
    OpArgs args;
    args.strlist(1, {part, 1}).strlist(2, {order, 1}).winlist(3, specs);
    dstd::Vector<dstd::String> names = plan.schema();
    for (const dftu_window_spec& spec : specs) names.emplace_back(spec.out);
    return plan.frame_op("dftu.frame.window", args, {}, std::move(names));
}

LazyFrame window_lag(const LazyFrame& plan) {
    dftu_window_spec lag{};
    lag.func = DFTU_WINDOW_LAG;
    lag.value = "k";
    lag.out = "lag_k";
    lag.param.offset = 1;
    return window_of(plan, {lag});
}

// Of all the rows of a partition, so its rows are held and read again.
LazyFrame window_variance(const LazyFrame& plan) {
    dftu_window_spec var{};
    var.func = DFTU_WINDOW_FRAME_VAR;
    var.value = "k";
    var.out = "var_k";
    var.param.frame.min_count = 1;
    var.param.frame.preceding = DFTU_WINDOW_UNBOUNDED;
    var.param.frame.following = DFTU_WINDOW_UNBOUNDED;
    var.param.frame.mode = DFTU_WINDOW_FRAME_ROWS;
    return window_of(plan, {var});
}

// Two running functions of one column, which keep the partitions whole.
LazyFrame window_extremes(const LazyFrame& plan) {
    dftu_window_spec low{};
    low.func = DFTU_WINDOW_RUNNING_MIN;
    low.value = "k";
    low.out = "low";
    dftu_window_spec high = low;
    high.func = DFTU_WINDOW_RUNNING_MAX;
    high.out = "high";
    return window_of(plan, {low, high});
}

// Gives a sorted plan to `run` and checks that the source makes each morsel in
// the pool of the query, and that the query leaves no pool open.
void check_runs_in_query_pool(const dstd::Function<void(LazyFrame)>& run) {
    std::int64_t seen = 0;
    auto source = dstd::make_shared<Hooked>(4, ROWS, [&](std::int64_t) {
        ++seen;
        CHECK(memory::detail::current_pool().path() == "root/query");
        CHECK(pools_named("root/query/sort").size() == 1);
    });
    run(LazyFrame::scan(source).sort_by("k").memory_budget(LAZY_BUDGET));
    CHECK(seen == 4);
    CHECK(pools_named("root/query").empty());
    CHECK_FALSE(memory::detail::Manager::get().leaked());
}

}  // namespace

TEST_CASE("a request posted to a sort makes it spill at the next morsel") {
    Budget budget(BUDGET);
    std::uint16_t sort_pool = 0;
    std::size_t before = 0;
    std::size_t after = SIZE_MAX;
    memory::Status asked = memory::Status::Ok;
    auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
        if (i == ASK_AT) {
            const dstd::Vector<memory::detail::PoolStats> sorts =
                pools_named("query/sort");
            REQUIRE(sorts.size() == 1);
            sort_pool = sorts.front().id;
            before = sorts.front().reserved;
            asked = hog(BUDGET - BUDGET / 16);
        }
        if (i > ASK_AT) after = std::min(after, reserved_of(sort_pool));
    });
    const DataFrame got = dftu_utils_test::ok(
        dftu_utils_test::run_here(LazyFrame::scan(source)
                                      .sort_by("k")
                                      .memory_budget(LAZY_BUDGET)
                                      .collect()));
    CHECK(before > 0);
    CHECK(asked == memory::Status::Pending);
    CHECK(after == 0);
    const DataFrame want =
        dftu_utils_test::ok(source->whole().sort_by("k", false));
    CHECK(ints(got, "k") == ints(want, "k"));
    CHECK(ints(got, "v") == ints(want, "v"));
}

TEST_CASE("a request posted to a group by makes it spill at the next morsel") {
    Budget budget(BUDGET);
    std::uint16_t group_pool = 0;
    std::size_t before = 0;
    std::size_t after = SIZE_MAX;
    memory::Status asked = memory::Status::Ok;
    auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
        if (i == ASK_AT) {
            const dstd::Vector<memory::detail::PoolStats> groups =
                pools_named("query/group_by");
            REQUIRE(groups.size() == 1);
            group_pool = groups.front().id;
            before = groups.front().reserved;
            asked = hog(BUDGET - before / 2);
        }
        if (i > ASK_AT) after = std::min(after, reserved_of(group_pool));
    });
    const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Sum, "v", "s"}};
    const DataFrame got = dftu_utils_test::ok(
        dftu_utils_test::ok(
            dftu_utils_test::run_here(LazyFrame::scan(source)
                                          .group_by("k", aggs)
                                          .memory_budget(LAZY_BUDGET)
                                          .collect()))
            .sort_by("k", false));
    CHECK(before > 0);
    CHECK(asked == memory::Status::Pending);
    CHECK(after == 0);
    const DataFrame want = dftu_utils_test::ok(
        dftu_utils_test::ok(source->whole().group_by("k", aggs))
            .sort_by("k", false));
    CHECK(ints(got, "k") == ints(want, "k"));
    CHECK(ints(got, "s") == ints(want, "s"));
}

TEST_CASE(
    "a second query's reservation over the budget makes the first spill") {
    Budget budget(8 * BUDGET);
    constexpr std::int64_t SECOND_ROWS = MORSELS * ROWS;
    std::uint16_t first_pool = 0;
    std::size_t before = 0;
    std::size_t after = SIZE_MAX;
    DataFrame second_got;
    dstd::SharedPtr<Hooked> second_source;
    auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
        if (i == ASK_AT) {
            const dstd::Vector<memory::detail::PoolStats> sorts =
                pools_named("query/sort");
            REQUIRE(sorts.size() == 1);
            first_pool = sorts.front().id;
            before = sorts.front().reserved;
            // Room for less than a quarter of the second query's first
            // morsel. Its own reservation cannot cover the shortfall, so
            // the rest is posted to the first query.
            Budget::set(memory::detail::Manager::get().root().reserved() +
                        BUDGET / 32);
            second_source = dstd::make_shared<Hooked>(1, SECOND_ROWS, nullptr);
            second_got = dftu_utils_test::ok(
                dftu_utils_test::run_here(LazyFrame::scan(second_source)
                                              .sort_by("k")
                                              .memory_budget(LAZY_BUDGET)
                                              .collect()));
        }
        if (i > ASK_AT) after = std::min(after, reserved_of(first_pool));
    });
    const DataFrame got = dftu_utils_test::ok(
        dftu_utils_test::run_here(LazyFrame::scan(source)
                                      .sort_by("k")
                                      .memory_budget(LAZY_BUDGET)
                                      .collect()));
    CHECK(before > 0);
    CHECK(after == 0);
    const DataFrame want =
        dftu_utils_test::ok(source->whole().sort_by("k", false));
    CHECK(ints(got, "k") == ints(want, "k"));
    CHECK(ints(got, "v") == ints(want, "v"));
    REQUIRE(second_source);
    const DataFrame second_want =
        dftu_utils_test::ok(second_source->whole().sort_by("k", false));
    CHECK(ints(second_got, "k") == ints(second_want, "k"));
    CHECK(ints(second_got, "v") == ints(second_want, "v"));
}

TEST_CASE("explain analyze makes its morsels in the pool of the query") {
    check_runs_in_query_pool([](LazyFrame plan) {
        const dstd::String text = dftu_utils_test::ok(
            dftu_utils_test::run_here(plan.explain_analyze()));
        CHECK(text.find("rows out 4096") != dstd::String::npos);
    });
}

TEST_CASE("the analysis after a waiting op makes its morsels in a query pool") {
    check_runs_in_query_pool([](LazyFrame plan) {
        const LazyFrame waiting = defer_frame(
            Hooked(1, ROWS, nullptr).whole().lazy(), "same",
            [](DataFrame f) -> dstd::Result<DataFrame> { return f; });
        const dstd::String text = dftu_utils_test::ok(dftu_utils_test::run_here(
            waiting.concat(std::move(plan)).explain_analyze()));
        CHECK(text.find("tail:") != dstd::String::npos);
    });
}

TEST_CASE("a group state reads its morsels in the pool of the query") {
    check_runs_in_query_pool([](LazyFrame plan) {
        const memory::Pool* const outside = &memory::detail::current_pool();
        const AggStatePtr state = dftu_utils_test::ok(dftu_utils_test::run_here(
            plan.collect_group_state({"p"}, {GroupAgg{Agg::Sum, "v", "s"}})));
        CHECK(state);
        CHECK(&memory::detail::current_pool() == outside);
    });
}

TEST_CASE("a run's pools close and its live bytes return to zero") {
    memory::Pool& root = memory::detail::Manager::get().root();
    const std::size_t adopted_before =
        memory::detail::PoolAccess::adopted(root);
    std::size_t run_live = 0;
    std::size_t scratch = 0;
    auto source = dstd::make_shared<Hooked>(16, 4096, [&](std::int64_t i) {
        if (i != 8) return;
        const dstd::Vector<memory::detail::PoolStats> runs =
            pools_named("root/query");
        REQUIRE(runs.size() == 1);
        run_live = runs.front().live;
        scratch = pools_named("root/query/sort").size();
    });
    {
        const DataFrame got = dftu_utils_test::ok(
            dftu_utils_test::run_here(LazyFrame::scan(source)
                                          .sort_by("k")
                                          .memory_budget(LAZY_BUDGET)
                                          .collect()));
        CHECK(got.num_rows() == 16 * 4096);
        CHECK(pools_named("root/query").empty());
    }
    CHECK(run_live > 0);
    CHECK(scratch == 1);
    CHECK(memory::detail::PoolAccess::adopted(root) == adopted_before);
    CHECK_FALSE(memory::detail::Manager::get().leaked());
}

TEST_CASE(
    "a request posted to the other stateful cursors keeps their results") {
    Budget budget(BUDGET);

    SUBCASE("topk hands its best rows to a sort") {
        const Asked r = run_asked(
            [](LazyFrame lf) { return lf.topk("k", KEYS / 2); }, "query/topk");
        CHECK(r.before > 0);
        CHECK(r.status == memory::Status::Pending);
        CHECK(r.after == 0);
        CHECK(rows_of(r.asked, true) == rows_of(r.plain, true));
    }
    SUBCASE("is_duplicated") {
        const Asked r = run_asked(
            [](LazyFrame lf) { return lf.select({"k"}).is_duplicated(); },
            "query/is_duplicated");
        CHECK(r.before > 0);
        CHECK(r.status == memory::Status::Pending);
        CHECK(r.after == 0);
        CHECK(rows_of(r.asked, false) == rows_of(r.plain, false));
    }
    SUBCASE("pivot") {
        const Asked r = run_asked(
            [](LazyFrame lf) { return lf.pivot("k", "p", "v", "sum"); },
            "query/pivot");
        CHECK(r.before > 0);
        CHECK(r.status == memory::Status::Pending);
        CHECK(r.after == 0);
        CHECK(r.asked.names == r.plain.names);
        CHECK(rows_of(r.asked, false) == rows_of(r.plain, false));
    }
    SUBCASE("compare_agg") {
        const Asked r = run_asked(
            [](LazyFrame lf) {
                // The request lands on the left side's state, so a small
                // right side keeps the check and the run short.
                return lf.compare_agg(LazyFrame::scan(dstd::make_shared<Hooked>(
                                          4, ROWS, nullptr, false)),
                                      1);
            },
            "query/compare_agg", false);
        CHECK(r.before > 0);
        CHECK(r.status == memory::Status::Pending);
        CHECK(r.after == 0);
        CHECK(rows_of(r.asked, true) == rows_of(r.plain, true));
    }
    SUBCASE("window keeps its result; its chunk cannot leave memory") {
        const Asked r = run_asked(window_lag, "query/window");
        CHECK(r.status == memory::Status::Pending);
        CHECK(rows_of(r.asked, false) == rows_of(r.plain, false));
    }
}

TEST_CASE("a request posted to a join's build side turns it to grace") {
    Budget budget(BUDGET);
    DataFrame left;
    left.names = dstd::make_shared_strings({"k", "w"});
    dstd::Vector<std::int64_t> k, w;
    for (std::int64_t i = 0; i < KEYS / 5; ++i) {
        k.push_back(i * 5);
        w.push_back(i);
    }
    const auto n = static_cast<std::int64_t>(k.size());
    left.columns.push_back(Series::flat_i64(k.data(), n));
    left.columns.push_back(Series::flat_i64(w.data(), n));
    const Asked r = run_asked(
        [&](LazyFrame right) { return left.lazy().join(right, {"k"}); },
        "query/join");
    CHECK(r.before > 0);
    CHECK(r.status == memory::Status::Pending);
    CHECK(r.after == 0);
    CHECK(r.plain.num_rows() > 0);
    CHECK(rows_of(r.asked, true) == rows_of(r.plain, true));
}

namespace {

// Spill files go to a folder of this test while it lives.
struct SpillFolder {
    SpillFolder() {
        dstd::fs::remove_all(dir).has_value();
        dstd::fs::create_directories(dir).has_value();
    }
    ~SpillFolder() { dstd::fs::remove_all(dir).has_value(); }
    SpillFolder(const SpillFolder&) = delete;
    SpillFolder& operator=(const SpillFolder&) = delete;
    // The spill directories open now.
    std::size_t entries() const {
        return dftu_utils_test::list_dir(dir).size();
    }

    const dstd::Path dir = dstd::fs::temp_directory() /
                           (dstd::fmt<"dftu_governor_{}">(::getpid()));
    const dftu_utils_test::ScopedEnv var{"DFTRACER_UTILS_SPILL_DIR", dir};
};

}  // namespace

TEST_CASE("unique and head_by keep their results when a grow is refused") {
    // The external path opens a spill directory of its own while it runs;
    // the in-memory path opens none.
    const SpillFolder folder;
    auto run = [&](const Plan& plan, std::size_t& seen) {
        auto source =
            dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
                if (i == MORSELS - 1) seen = folder.entries();
            });
        return dftu_utils_test::ok(
            dftu_utils_test::run_here(plan(LazyFrame::scan(source))
                                          .memory_budget(LAZY_BUDGET)
                                          .collect()));
    };
    for (const Plan& plan :
         {Plan([](LazyFrame lf) { return lf.unique({"k"}); }),
          Plan([](LazyFrame lf) { return lf.head_by({"k"}, 2); })}) {
        DataFrame plain;
        std::size_t plain_dirs = 0;
        {
            Budget roomy(8 * BUDGET);
            plain = run(plan, plain_dirs);
        }
        // Below the key set, so its grow is refused.
        std::size_t tight_dirs = 0;
        Budget tight(BUDGET / 64);
        const DataFrame got = run(plan, tight_dirs);
        CHECK(plain.num_rows() > 0);
        CHECK(plain_dirs == 0);
        CHECK(tight_dirs > 0);
        CHECK(rows_of(got, false) == rows_of(plain, false));
    }
}

TEST_CASE("a spool spilled on request replays every morsel in order") {
    spill::Spool spool(LAZY_BUDGET);
    std::uint64_t bytes = 0;
    auto add = [&](std::int64_t first) {
        dstd::Vector<std::int64_t> v{first, first + 1};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(v.data(), 2));
        bytes += spill::columns_bytes(cols);
        dftu_utils_test::ok(spool.add(std::move(cols), 2));
    };
    add(0);
    add(2);
    add(4);
    CHECK(spool.memory_bytes() == bytes);
    CHECK(dftu_utils_test::ok(spool.spill()) == bytes);
    CHECK(spool.memory_bytes() == 0);
    CHECK(spool.spilled());
    add(6);
    add(8);
    CHECK(dftu_utils_test::ok(spool.spill()) == 0);

    auto values = [](dstd::Result<dstd::UniquePtr<Cursor>> opened) {
        dstd::UniquePtr<Cursor> c = dftu_utils_test::ok(std::move(opened));
        dstd::Vector<std::int64_t> out;
        for (;;) {
            auto m = dftu_utils_test::ok(c->next(16).get());
            if (!m) break;
            const std::int64_t* p = m->columns[0].data<std::int64_t>();
            out.insert(out.end(), p, p + m->rows);
        }
        return out;
    };
    CHECK(values(spool.reader()) ==
          dstd::Vector<std::int64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
    CHECK(values(spool.reverse_reader()) ==
          dstd::Vector<std::int64_t>{8, 9, 6, 7, 4, 5, 2, 3, 0, 1});
}

namespace {

struct Held {
    std::size_t live = 0;
    std::size_t reserved = 0;
};

// The largest live and reserved bytes of the pool ending in `tail` after the
// first output morsel, streaming the plan to its end.
coro::CoroTask<Held> held_while_streaming(LazyFrame lf, dstd::String tail) {
    Held held;
    auto g = lf.stream(4096);
    bool first = true;
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        if (!first) continue;
        first = false;
        for (const memory::detail::PoolStats& p : pools_named(tail)) {
            held.live = std::max(held.live, p.live);
            held.reserved = std::max(held.reserved, p.reserved);
        }
    }
    co_return held;
}

}  // namespace

TEST_CASE("unique keeps its table in its own pool") {
    const LazyFrame lf =
        LazyFrame::scan(dstd::make_shared<Hooked>(MORSELS, ROWS, nullptr))
            .unique({"k"})
            .memory_budget(LAZY_BUDGET);
    CHECK(dftu_utils_test::ok(held_while_streaming(lf, "query/unique").get())
              .live > 0);
    CHECK(pools_named("query/unique").empty());
    CHECK_FALSE(memory::detail::Manager::get().leaked());
}

TEST_CASE("is_duplicated reserves its counts on its pool while it emits") {
    dstd::Set<std::int64_t> keys;
    for (std::int64_t i = 0; i < MORSELS * ROWS; ++i) keys.insert(key_of(i));
    const LazyFrame lf =
        LazyFrame::scan(dstd::make_shared<Hooked>(MORSELS, ROWS, nullptr))
            .select({"k"})
            .is_duplicated()
            .memory_budget(LAZY_BUDGET);
    // A key takes at least its string and its count.
    const std::size_t entries =
        keys.size() * sizeof(dstd::Pair<dstd::String, std::int64_t>);
    CHECK(dftu_utils_test::ok(
              held_while_streaming(lf, "query/is_duplicated").get())
              .reserved >= entries);
    CHECK(pools_named("query/is_duplicated").empty());
    CHECK_FALSE(memory::detail::Manager::get().leaked());
}

TEST_CASE("a request goes to state that can spill, not to state that cannot") {
    Budget budget(64 * MIB);
    memory::PoolHandle query =
        memory::detail::Manager::get().root().child("query");
    REQUIRE(query);
    memory::detail::Scope scope{*query};
    Governor keys("keys");
    Governor spool("spool");
    // The key set is larger than the shortfall below and cannot leave memory;
    // the spool can.
    CHECK(keys.check(16 * MIB, 0) == 0);
    CHECK(spool.check(4 * MIB) == 0);
    // A shortfall of 2 MiB, which the key set alone could have covered.
    const std::size_t held = memory::detail::Manager::get().root().reserved();
    REQUIRE(held < memory::detail::Manager::get().budget());
    CHECK(hog(memory::detail::Manager::get().budget() - held + 2 * MIB) ==
          memory::Status::Pending);
    CHECK(spool.check(4 * MIB) > 0);
    CHECK(keys.check(16 * MIB, 0) == 0);
}

namespace {

// A Scope on a pool of its own at the top, as a query has.
struct QueryPool {
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("query");
    memory::detail::Scope scope{*pool};
};

// Holds `bytes` of the budget in a pool of its own until released.
struct Holder {
    explicit Holder(std::size_t bytes)
        : pool(memory::detail::Manager::get().root().child("holder")),
          held(memory::detail::PoolAccess::reserve(*pool, bytes)) {
        REQUIRE(held);
    }
    memory::PoolHandle pool;
    memory::Reservation held;
};

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
using memory::detail::CapProbe;

// Runs `body` the `nth` time this thread reaches `point`, once, while it lives.
class AtProbe {
   public:
    AtProbe(CapProbe point, int nth, dstd::Function<void()> body)
        : point_(point), left_(nth), body_(std::move(body)) {
        t_at = this;
        memory::detail::set_cap_probe(&AtProbe::hit);
    }
    ~AtProbe() {
        memory::detail::set_cap_probe(nullptr);
        t_at = nullptr;
    }
    AtProbe(const AtProbe&) = delete;
    AtProbe& operator=(const AtProbe&) = delete;
    bool ran() const { return left_ == 0; }

   private:
    static void hit(CapProbe point) noexcept {
        AtProbe* at = t_at;
        if (at == nullptr || point != at->point_ || at->left_ == 0) return;
        if (--at->left_ == 0) at->body_();
    }

    static thread_local AtProbe* t_at;
    CapProbe point_;
    int left_;
    dstd::Function<void()> body_;
};
thread_local AtProbe* AtProbe::t_at = nullptr;
#endif

}  // namespace

TEST_CASE("a state that fits the budget is never told to spill") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    // Past 76 MiB the step ahead no longer fits, and each exact size does.
    for (std::uint64_t held = MIB; held <= 94 * MIB; held += MIB) {
        CAPTURE(held / MIB);
        CHECK(state.check(held) == 0);
        CHECK(state.reserved() >= held);
    }
}

TEST_CASE("a step ahead that does not fit asks no peer") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor peer("peer");
    CHECK(peer.check(16 * MIB) == 0);
    Governor state("state");
    for (std::uint64_t held = MIB; held <= 72 * MIB; held += MIB) {
        CAPTURE(held / MIB);
        CHECK(state.check(held, 0) == 0);
        CHECK(peer.check(16 * MIB) == 0);
    }
}

TEST_CASE("the spill that answers a refusal is ordered once") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(64 * MIB) == 0);
    CHECK(state.check(128 * MIB) == 128 * MIB);
    state.spilled(0);
    CHECK(state.check(4 * MIB) == 0);
}

TEST_CASE("a join whose build side fits the budget does not turn to grace") {
    constexpr std::int64_t SIDE_MORSELS = 40;
    constexpr std::int64_t SIDE_ROWS = 1 << 14;
    constexpr std::uint64_t SIDE_BYTES =
        SIDE_MORSELS * SIDE_ROWS * 3 * sizeof(std::int64_t);
    static_assert(SIDE_BYTES == 15 * MIB);
    Budget budget(16 * MIB);
    std::uint64_t reserved = 0;
    const auto right =
        dstd::make_shared<Hooked>(SIDE_MORSELS, SIDE_ROWS, [&](std::int64_t i) {
            if (i != SIDE_MORSELS - 1) return;
            const dstd::Vector<memory::detail::PoolStats> joins =
                pools_named("query/join");
            REQUIRE(joins.size() == 1);
            reserved = joins.front().reserved;
        });
    DataFrame left;
    left.names = dstd::make_shared_strings({"v"});
    const std::int64_t one = 1;
    left.columns.push_back(Series::flat_i64(&one, 1));
    const DataFrame got = dftu_utils_test::ok(
        dftu_utils_test::run_here(left.lazy()
                                      .join(LazyFrame::scan(right), {"v"})
                                      .memory_budget(LAZY_BUDGET)
                                      .collect()));
    CHECK(got.num_rows() == 1);
    CHECK(reserved >= SIDE_BYTES / SIDE_MORSELS * (SIDE_MORSELS - 1));
}

TEST_CASE("a peer that can give is still asked") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor peer("peer");
    Governor state("state");
    CHECK(peer.check(60 * MIB) == 0);

    SUBCASE("for a state that cannot leave memory") {
        CHECK(state.check(16 * MIB, 0) == 0);
        CHECK(state.check(64 * MIB, 0) != 0);
        CHECK(peer.check(60 * MIB) > 0);
    }
    SUBCASE("for more than a spill of the state gives back") {
        CHECK(state.check(4 * MIB) == 0);
        CHECK(state.check(64 * MIB) != 0);
        CHECK(peer.check(60 * MIB) > 0);
    }
    SUBCASE("not for what a spill of the larger state gives back") {
        state.spilled(0);
        peer.spilled(30 * MIB);
        CHECK(state.check(56 * MIB) == 0);
        CHECK(state.check(72 * MIB) != 0);
        CHECK(peer.check(30 * MIB) == 0);
    }
    SUBCASE("and its own request to the state is answered") {
        peer.spilled(8 * MIB);
        CHECK(state.check(24 * MIB) == 0);
        CHECK(peer.check(90 * MIB, 0) != 0);
        CHECK(state.check(25 * MIB) > 0);
    }
}

TEST_CASE("a spill made before the next check answers a request") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(40 * MIB) == 0);
    CHECK(hog(80 * MIB) == memory::Status::Pending);
    SUBCASE("in full") {
        state.spilled(0);
        CHECK(state.check(4 * MIB) == 0);
    }
    SUBCASE("in part") {
        const std::uint64_t reserved = state.reserved();
        state.spilled(reserved - 10 * MIB);
        const std::uint64_t rest = state.check(reserved - 10 * MIB);
        CHECK(rest > 0);
        CHECK(rest < 30 * MIB);
        state.spilled(0);
        CHECK(state.check(4 * MIB) == 0);
    }
}

TEST_CASE("rows that leave with the output answer their part of a request") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(40 * MIB) == 0);
    const std::uint64_t held = state.reserved();
    CHECK(state.check(held) == 0);
    memory::detail::Manager& m = memory::detail::Manager::get();
    CHECK(hog(m.budget() - m.root().reserved() + 16 * MIB) ==
          memory::Status::Pending);
    CHECK(state.check(held) == 16 * MIB);
    SUBCASE("and a spill can give the rest") {
        state.gave_out(held - 4 * MIB, held - 4 * MIB);
        CHECK(state.reserved() == held - 4 * MIB);
        CHECK(state.check(held - 4 * MIB) == 12 * MIB);
    }
    SUBCASE("and nothing is left to spill") {
        state.gave_out(held - 4 * MIB, 0);
        CHECK(state.check(held - 4 * MIB) == 0);
    }
}

TEST_CASE("a request that comes in during a spill is not lost") {
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(20 * MIB);
    Governor state("state");
    CHECK(state.check(40 * MIB) == 0);
    const std::uint64_t held = state.reserved();
    CHECK(state.check(held) == 0);
    memory::detail::Manager& m = memory::detail::Manager::get();
    // Asks for `bytes` more than the budget has left.
    const auto ask = [&](std::uint64_t bytes) {
        return hog(m.budget() - m.root().reserved() + bytes);
    };
    SUBCASE("for bytes that the spill does not free") {
        CHECK(ask(16 * MIB) == memory::Status::Pending);
        CHECK(state.check(held) == 16 * MIB);
        CHECK(ask(12 * MIB) == memory::Status::Pending);
        state.spilled(held - 16 * MIB);
        CHECK(state.check(held - 16 * MIB) == 12 * MIB);
        state.spilled(held - 28 * MIB);
        CHECK(state.check(held - 28 * MIB) == 0);
    }
    SUBCASE("and goes to a peer when the spill frees all") {
        Governor peer("peer");
        CHECK(peer.check(8 * MIB) == 0);
        CHECK(ask(held) == memory::Status::Pending);
        CHECK(state.check(held) == held);
        // A large request is rounded up, so the peer can get the rest of it.
        peer.check(8 * MIB);
        CHECK(peer.check(8 * MIB) == 0);
        CHECK(ask(4 * MIB) == memory::Status::Pending);
        state.spilled(0);
        CHECK(peer.check(8 * MIB) > 0);
    }
}

TEST_CASE("a state that must spill for a request does not grow first") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(40 * MIB) == 0);
    const std::uint64_t reserved = state.reserved();
    CHECK(hog(80 * MIB) == memory::Status::Pending);
    CHECK(state.check(reserved + 8 * MIB) > 0);
    CHECK(state.reserved() == reserved);
    CHECK(state.check(reserved + 8 * MIB) == 0);
    CHECK(state.reserved() >= reserved + 8 * MIB);
}

TEST_CASE("a refused state is counted again when room comes back") {
    Budget budget(256 * MIB);
    QueryPool query;
    dstd::Optional<Holder> other;
    other.emplace(220 * MIB);
    Governor state("state");
    std::uint64_t held = MIB;
    while (state.check(held, 0) == 0) held += MIB;
    CHECK(held <= 40 * MIB);
    const std::uint64_t granted = state.reserved();
    CHECK(granted < held);

    SUBCASE("as it grows") {
        other.reset();
        for (; held <= 200 * MIB; held += MIB) {
            CHECK(state.check(held, 0) == 0);
            CHECK(state.reserved() + held / 4 >= held);
        }
        CHECK(state.reserved() >= 160 * MIB);
    }
    SUBCASE("at the size it was refused at") {
        other.reset();
        CHECK(state.check(held, 0) == 0);
        CHECK(state.reserved() == held);
    }
    SUBCASE("as it grows from a smaller size than it was refused at") {
        for (; held <= 160 * MIB; held += MIB) CHECK(state.check(held, 0) == 0);
        CHECK(state.reserved() == granted);
        other.reset();
        for (held = 8 * MIB; held <= 100 * MIB; held += MIB)
            CHECK(state.check(held, 0) == 0);
        CHECK(state.reserved() >= 80 * MIB);
    }
}

TEST_CASE("the rows a refused unique spools stay bounded or are counted") {
    constexpr std::int64_t UNIQUE_ROWS = 8 * ROWS;
    constexpr std::uint64_t MORSEL_BYTES =
        UNIQUE_ROWS * 3 * sizeof(std::int64_t);
    // Once refused, unique opens one directory. A spool on disk has another.
    const SpillFolder folder;
    Budget budget(64 * MIB);
    dstd::Optional<Holder> other;
    other.emplace(62 * MIB);
    bool room_back = false;
    std::int64_t refused_at = 0;
    std::size_t live_then = 0;
    std::size_t live_max = 0;
    std::size_t dirs = 0;
    std::size_t reserved = 0;
    const auto source =
        dstd::make_shared<Hooked>(MORSELS, UNIQUE_ROWS, [&](std::int64_t i) {
            const std::size_t live =
                memory::detail::Manager::get().root().live();
            dirs = folder.entries();
            if (refused_at == 0 && dirs != 0) {
                refused_at = i;
                live_then = live;
                if (room_back) other.reset();
            }
            live_max = std::max(live_max, live);
            if (i != MORSELS - 1) return;
            const dstd::Vector<memory::detail::PoolStats> pools =
                pools_named("query/unique");
            REQUIRE(pools.size() == 1);
            reserved = pools.front().reserved;
        });
    const auto run = [&] {
        const DataFrame got = dftu_utils_test::ok(
            dftu_utils_test::run_here(LazyFrame::scan(source)
                                          .unique({"v"})
                                          .memory_budget(LAZY_BUDGET)
                                          .collect()));
        CHECK(ints(got, "v") == ints(source->whole(), "v"));
        REQUIRE(refused_at > 0);
        REQUIRE(refused_at < MORSELS / 4);
    };
    const auto spooled = [&] {
        return static_cast<std::uint64_t>(MORSELS - 1 - refused_at) *
               MORSEL_BYTES;
    };
    SUBCASE("on disk while the pressure lasts") {
        run();
        CHECK(dirs == 2);
        CHECK(live_max - live_then < spooled() / 4);
        CHECK(reserved <= 2 * MIB);
    }
    SUBCASE("in memory when room comes back") {
        room_back = true;
        run();
        CHECK(dirs == 1);
        CHECK(live_max - live_then >= spooled() * 3 / 4);
        // At most a quarter of the state is left out of the count.
        CHECK(reserved >= spooled() * 3 / 4);
    }
}

TEST_CASE("a new try that fails asks no peer again") {
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(70 * MIB);
    Governor peer("peer");
    CHECK(peer.check(8 * MIB) == 0);
    Governor state("state");
    std::uint64_t held = MIB;
    while (state.check(held, 0) == 0) held += MIB;
    CHECK(peer.check(8 * MIB) > 0);
    const std::uint64_t granted = state.reserved();

    SUBCASE("and orders no spill of a state with nothing to give") {
        for (; held <= 200 * MIB; held += MIB) {
            CHECK(state.check(held, 0) == 0);
            CHECK(peer.check(8 * MIB) == 0);
        }
    }
    SUBCASE("and orders a spill of what can leave at each quarter of growth") {
        std::uint64_t since = held;
        int orders = 0;
        for (; held <= 200 * MIB; held += MIB) {
            const bool grew = held > since + since / 4;
            CHECK((state.check(held, held / 2) != 0) == grew);
            CHECK(peer.check(8 * MIB) == 0);
            if (!grew) continue;
            since = held;
            ++orders;
        }
        CHECK(orders > 4);
    }
    SUBCASE("and orders no spill when other bytes were given back") {
        other.held.release();
        other.held = memory::detail::PoolAccess::reserve(*other.pool, 68 * MIB);
        REQUIRE(other.held);
        CHECK(state.check(held, held / 2) == 0);
        CHECK(peer.check(8 * MIB) == 0);
    }
    CHECK(state.reserved() == granted);
}

TEST_CASE("a state whose fixed part stays refused spills now and then") {
    constexpr std::uint64_t KEYS_HELD = 8 * MIB;
    constexpr std::uint64_t STEP = MIB / 4;
    constexpr int STEPS = 400;
    Budget budget(64 * MIB);
    QueryPool query;
    dstd::Optional<Holder> other;
    other.emplace(62 * MIB);
    Governor state("state");
    CHECK(state.check(KEYS_HELD, 0) != 0);
    std::uint64_t spool = 0;
    std::uint64_t spool_max = 0;
    int spills = 0;
    for (int i = 0; i < STEPS; ++i) {
        spool += STEP;
        spool_max = std::max(spool_max, spool);
        if (state.check(KEYS_HELD + spool, spool) == 0) continue;
        ++spills;
        spool = 0;
        state.spilled(KEYS_HELD, spool);
    }
    CHECK(spool_max <= KEYS_HELD / 4 + STEP);
    CHECK(spills > 0);
    CHECK(spills <= static_cast<int>(STEPS * STEP / (KEYS_HELD / 4)));
    // The fixed part alone: no order for what cannot leave.
    for (int i = 0; i < STEPS; ++i) CHECK(state.check(KEYS_HELD, 0) == 0);
    CHECK(state.reserved() == 0);
    // Room for the fixed part: it is counted, and the state spills no more.
    other.reset();
    for (int i = 0; i < STEPS / 4; ++i) {
        spool += STEP;
        CHECK(state.check(KEYS_HELD + spool, spool) == 0);
        CHECK(state.reserved() >= KEYS_HELD + spool);
    }
}

TEST_CASE("a refused state that shrank is tried again as it grows") {
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(60 * MIB);
    Governor state("state");
    CHECK(state.check(24 * MIB, 0) == 0);
    const std::uint64_t granted = state.reserved();
    CHECK(state.check(80 * MIB, 0) != 0);
    CHECK(state.check(24 * MIB, 0) == 0);
    Holder more(8 * MIB);
    // A quarter past the smallest size since the refusal, not past 80 MiB.
    CHECK(state.check(64 * MIB, 32 * MIB) != 0);
    CHECK(state.reserved() == granted);
}

TEST_CASE("a refused state offers only what a spill gives back") {
    constexpr std::uint64_t STAYS = 4 * MIB;
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(60 * MIB);
    Governor peer("peer");
    CHECK(peer.check(8 * MIB) == 0);
    Governor state("state");
    CHECK(state.check(16 * MIB, 0) == 0);
    CHECK(state.check(60 * MIB, 0) != 0);
    CHECK(peer.check(8 * MIB) > 0);
    // The peer does not spill, so its next check drops the order.
    CHECK(peer.check(8 * MIB) == 0);
    CHECK(state.check(70 * MIB, 70 * MIB - STAYS) == 0);
    const std::size_t root = memory::detail::Manager::get().root().reserved();
    const std::uint64_t given = state.reserved() - STAYS;

    SUBCASE("and a peer is asked for the rest") {
        CHECK(hog(100 * MIB - root + given + 2 * MIB) ==
              memory::Status::Pending);
        CHECK(state.check(70 * MIB, 70 * MIB - STAYS) == given);
        CHECK(peer.check(8 * MIB) > 0);
    }
    SUBCASE("and nothing when the part that stays holds the reservation") {
        CHECK(state.check(70 * MIB, 70 * MIB - state.reserved()) == 0);
        CHECK(hog(100 * MIB - root + 4 * MIB) == memory::Status::Pending);
        CHECK(state.check(70 * MIB, 70 * MIB - state.reserved()) == 0);
        CHECK(peer.check(8 * MIB) > 0);
    }
    SUBCASE("and nothing after the spill") {
        state.spilled(20 * MIB, 0);
        CHECK(hog(100 * MIB - root + 4 * MIB) == memory::Status::Pending);
        CHECK(peer.check(8 * MIB) > 0);
    }
}

namespace {

struct AfterFirst {
    std::size_t reserved = 0;
    std::uint64_t peer_asked = 0;
};

// Asks for a little more than the budget has when the plan gave its first
// rows that come once `ready`: what the pool ending in `tail` holds then, and
// what a peer that can spill is asked for.
coro::CoroTask<AfterFirst> ask_after_first(
    LazyFrame lf, dstd::String tail,
    dstd::Function<bool()> ready = [] { return true; }) {
    constexpr std::uint64_t PEER_HOLDS = 256 << 10;
    AfterFirst out;
    Governor peer("peer");
    CHECK(peer.check(PEER_HOLDS) == 0);
    auto g = lf.stream(1024);
    bool found = false;
    while (!found) {
        auto df = co_await g.next();
        CHECK(df.has_value());
        if (!df) co_return out;
        CHECK(df->has_value());
        found = ready();
    }
    for (const memory::detail::PoolStats& p : pools_named(tail))
        out.reserved += p.reserved;
    memory::detail::Manager& m = memory::detail::Manager::get();
    CHECK(hog(m.budget() - m.root().reserved() + PEER_HOLDS / 4) ==
          memory::Status::Pending);
    out.peer_asked = peer.check(PEER_HOLDS);
    co_return out;
}

}  // namespace

TEST_CASE("a step that gives out its rows does not offer them") {
    Budget budget(64 * MIB);
    const auto scanned = [](bool typed = true) {
        return LazyFrame::scan(
            dstd::make_shared<Hooked>(MORSELS, 4 * ROWS, nullptr, typed));
    };
    const dstd::Pair<Plan, dstd::String> cases[] = {
        {[](LazyFrame lf) { return lf.sort_by("k"); }, "query/sort"},
        {[](LazyFrame lf) {
             return lf.group_by("v", {GroupAgg{Agg::Sum, "k", "s"}});
         },
         "query/group_by"},
        {[&](LazyFrame lf) { return lf.join(scanned(), {"v"}); }, "query/join"},
        {[](LazyFrame lf) { return lf.pivot("k", "p", "v"); }, "query/sort"},
        {[&](LazyFrame lf) { return lf.compare_agg(scanned(false), 1); },
         "query/compare_agg"},
        {window_variance, "query/window"},
        {window_extremes, "query/window"},
        // Every right row is active at the one point, the last of them too.
        {[](LazyFrame lf) {
             const std::int64_t at = std::int64_t{1} << 30;
             DataFrame points;
             points.names = dstd::make_shared_strings({"at"});
             points.columns.push_back(Series::flat_i64(&at, 1));
             return points.lazy().interval(
                 lf.with_column("hi", col(1) + lit(at)), "at", "v", "hi", {});
         },
         "query/interval"}};
    for (const auto& [plan, tail] : cases) {
        CAPTURE(tail);
        const AfterFirst r = dftu_utils_test::ok(
            ask_after_first(plan(scanned()).memory_budget(LAZY_BUDGET), tail)
                .get());
        // An offer of it would go before the smaller one of the peer.
        CHECK(r.reserved > 4 * MIB);
        CHECK(r.peer_asked > 0);
    }
}

TEST_CASE("unique and head_by do not offer the rows they read back") {
    constexpr std::int64_t MANY = 4 * MORSELS;
    Budget budget(64 * MIB);
    const dstd::Pair<Plan, dstd::String> cases[] = {
        {[](LazyFrame lf) { return lf.unique({"v"}); }, "query/unique"},
        {[](LazyFrame lf) { return lf.head_by({"v"}, 1); }, "query/head_by"}};
    for (const auto& [plan, tail] : cases) {
        CAPTURE(tail);
        bool all_read = false;
        const LazyFrame scanned = LazyFrame::scan(dstd::make_shared<Hooked>(
            MANY, 4 * ROWS, [&](std::int64_t i) { all_read = i == MANY - 1; }));
        const AfterFirst r = dftu_utils_test::ok(
            ask_after_first(plan(scanned).memory_budget(24 * MIB), tail, [&] {
                return all_read;
            }).get());
        CHECK(r.reserved > 4 * MIB);
        CHECK(r.peer_asked > 0);
    }
}

namespace {

struct WindowRows {
    DataFrame rows;
    std::uint64_t spills = 0;
    memory::Status status = memory::Status::Ok;
};

// The rows of `lf`, with a request for a little more than the budget has after
// the first ones when `ask` is set.
coro::CoroTask<WindowRows> window_rows(LazyFrame lf, bool ask) {
    WindowRows out;
    const std::uint64_t before = lazy_internal::window_spills();
    dstd::Vector<DataFrame> parts;
    auto g = lf.stream(1024);
    for (;;) {
        auto df = co_await g.next();
        if (!df) break;
        CHECK(df->has_value());
        if (!*df) co_return out;
        parts.push_back(std::move(**df));
        if (!ask || parts.size() != 1) continue;
        memory::detail::Manager& m = memory::detail::Manager::get();
        out.status = hog(m.budget() - m.root().reserved() + (64 << 10));
    }
    dstd::Vector<const DataFrame*> all;
    for (const DataFrame& p : parts) all.push_back(&p);
    out.rows = dftu_utils_test::ok(concat(all));
    out.spills = lazy_internal::window_spills() - before;
    co_return out;
}

}  // namespace

TEST_CASE("a request posted to a window writes the partition it holds") {
    Budget budget(64 * MIB);
    // A chunk is a quarter of the budget. The first two partitions are more
    // than one, and each alone is less.
    constexpr std::uint64_t WINDOW_BUDGET = 8 * MIB;
    constexpr std::int64_t FIRST = 40000;
    constexpr std::int64_t SECOND = 70000;
    constexpr std::int64_t COUNT = FIRST + SECOND + FIRST;
    dstd::Vector<std::int64_t> p, v, k;
    for (std::int64_t i = 0; i < COUNT; ++i) {
        p.push_back(i < FIRST ? 0 : i < FIRST + SECOND ? 1 : 2);
        v.push_back(i);
        k.push_back(key_of(i));
    }
    DataFrame df;
    df.names = dstd::make_shared_strings({"p", "v", "k"});
    for (const auto* cells : {&p, &v, &k})
        df.columns.push_back(Series::flat_i64(cells->data(), COUNT));
    const auto run = [&](bool ask) {
        return dftu_utils_test::ok(
            window_rows(window_extremes(df.lazy()).memory_budget(WINDOW_BUDGET),
                        ask)
                .get());
    };
    const WindowRows plain = run(false);
    CHECK(plain.spills == 0);
    const WindowRows asked = run(true);
    CHECK(asked.status == memory::Status::Pending);
    CHECK(asked.spills == 1);
    CHECK(rows_of(asked.rows, false) == rows_of(plain.rows, false));
}

namespace {

// The morsels of `inner`, then an error in place of the end.
class EndsInError : public Source {
   public:
    explicit EndsInError(dstd::SharedPtr<const Source> inner)
        : inner_(std::move(inner)) {}
    Schema schema() const override { return inner_->schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        auto r = inner_->scan(req);
        if (r) r->cursor = dstd::make_unique<Rows>(std::move(r->cursor));
        return r;
    }

   private:
    class Rows : public Cursor {
       public:
        explicit Rows(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}
        coro::CoroTask<MorselResult> next(std::int64_t rows) override {
            auto task = in_->next(rows);
            auto m = co_await std::move(task);
            if (m && !*m)
                co_return common::make_error(common::ErrorCode::Io,
                                             "the disk is gone");
            co_return m;
        }

       private:
        dstd::UniquePtr<Cursor> in_;
    };
    dstd::SharedPtr<const Source> inner_;
};

struct Ended {
    bool failed = false;
    std::size_t rows = 0;
    std::size_t open = 0;
    // Live bytes of the pools of every query.
    std::size_t live = 0;
};

// Streams the plan to its last frame or its error, and keeps the stream.
coro::CoroTask<Ended> open_at_end(LazyFrame lf, dstd::String tail) {
    Ended out;
    auto g = lf.stream(1024);
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        out.failed = !df->has_value();
        if (out.failed) {
            (void)df->error();
            break;
        }
        out.rows += static_cast<std::size_t>((*df)->num_rows());
    }
    out.open = pools_named(tail).size();
    for (const memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.path.find("query") != dstd::String::npos) out.live += p.live;
    co_return out;
}

// What the pool ending in `tail` has reserved as each frame leaves.
coro::CoroTask<dstd::Vector<std::size_t>> reserved_at_frames(
    LazyFrame lf, dstd::String tail) {
    dstd::Vector<std::size_t> out;
    auto g = lf.stream(1024);
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        CHECK(df->has_value());
        if (!*df) break;
        df = dstd::nullopt;
        std::size_t reserved = 0;
        for (const memory::detail::PoolStats& p : pools_named(tail))
            reserved += p.reserved;
        out.push_back(reserved);
    }
    co_return out;
}

// Whether `reserved` falls under `low` after it was at `high` or more.
bool falls(dstd::Span<const std::size_t> reserved, std::size_t high,
           std::size_t low) {
    const auto top = std::find_if(reserved.begin(), reserved.end(),
                                  [&](std::size_t r) { return r >= high; });
    return std::any_of(top, reserved.end(),
                       [&](std::size_t r) { return r < low; });
}

}  // namespace

TEST_CASE("a stream kept after its end holds nothing of its plan") {
    const auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, nullptr);
    for (const auto& [plan, tail] :
         {dstd::Pair<Plan, dstd::String>{
              [](LazyFrame lf) { return lf.sort_by("k"); }, "query/sort"},
          dstd::Pair<Plan, dstd::String>{
              [](LazyFrame lf) { return lf.topk("k", 8); }, "query/topk"},
          dstd::Pair<Plan, dstd::String>{
              [](LazyFrame lf) { return lf.select({"k"}).is_duplicated(); },
              "query/is_duplicated"}}) {
        CAPTURE(tail);
        const Ended ended = dftu_utils_test::ok(
            open_at_end(
                plan(LazyFrame::scan(source)).memory_budget(LAZY_BUDGET), tail)
                .get());
        CHECK_FALSE(ended.failed);
        CHECK(ended.rows > 0);
        CHECK(ended.open == 0);
        const Ended broken = dftu_utils_test::ok(
            open_at_end(
                plan(LazyFrame::scan(dstd::make_shared<EndsInError>(source)))
                    .memory_budget(LAZY_BUDGET),
                tail)
                .get());
        CHECK(broken.failed);
        CHECK(broken.open == 0);
        // Nor a frame of the read that failed: only the error is more.
        CHECK(broken.live < ended.live + 512);
    }
}

TEST_CASE("a window gives back the partitions it gave out") {
    // A chunk is a quarter of the budget and holds two partitions and a part
    // of the third.
    constexpr std::uint64_t WINDOW_BUDGET = 8 * MIB;
    constexpr std::int64_t PARTITION = 40000;
    const auto source = dstd::make_shared<test_types::HookedSource>(
        120, 1000, std::initializer_list<dstd::StringView>{"k", "v", "p"},
        [](std::int64_t column, std::int64_t row) {
            return column == 2 ? row / PARTITION : cell_of(column, row);
        },
        nullptr);
    const dstd::Vector<std::size_t> reserved = dftu_utils_test::ok(
        reserved_at_frames(window_extremes(LazyFrame::scan(source))
                               .memory_budget(WINDOW_BUDGET),
                           "query/window")
            .get());
    // The last output holds one partition.
    CHECK(falls(reserved, 2 * MIB, 3 * MIB / 2));
}

TEST_CASE("is_duplicated gives its counts back when they pass its share") {
    dstd::Vector<std::size_t> reserved;
    const auto source =
        dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t) {
            std::size_t sum = 0;
            for (const memory::detail::PoolStats& p :
                 pools_named("query/is_duplicated"))
                sum += p.reserved;
            reserved.push_back(sum);
        });
    const DataFrame got =
        dftu_utils_test::ok(dftu_utils_test::run_here(LazyFrame::scan(source)
                                                          .select({"k"})
                                                          .is_duplicated()
                                                          .memory_budget(MIB)
                                                          .collect()));
    CHECK(got.num_rows() == MORSELS * ROWS);
    const std::size_t top = *std::max_element(reserved.begin(), reserved.end());
    CHECK(top > 0);
    CHECK(falls(reserved, top, top));
}

TEST_CASE("a spilled group by gives a part back before the next one") {
    constexpr std::int64_t GROUPS = 60000;
    constexpr std::int64_t LONG_EVERY = GROUPS / 4;
    constexpr std::size_t LONG = 2 * MIB;
    dstd::Vector<dstd::String> texts(static_cast<std::size_t>(GROUPS));
    for (std::int64_t i = 0; i < GROUPS; ++i)
        texts[static_cast<std::size_t>(i)] =
            dstd::String(i % LONG_EVERY == 0 ? LONG : 64, 'x');
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(GROUPS));
    std::iota(keys.begin(), keys.end(), 0);
    DataFrame df;
    df.names = dstd::make_shared_strings({"k", "t"});
    df.columns.push_back(Series::flat_i64(keys.data(), GROUPS));
    df.columns.push_back(Series::strings(texts));
    const auto reserved = dftu_utils_test::ok(
        reserved_at_frames(df.lazy()
                               .group_by("k", {GroupAgg{Agg::First, "t", "t"}})
                               .memory_budget(8 * MIB),
                           "query/group_by")
            .get());
    CHECK(falls(reserved, LONG, LONG / 2));
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a request that comes in during a grow is not lost") {
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(8 * MIB);
    Governor state("state");
    // The step ahead does not fit, so the next grow is one exact try.
    CHECK(state.check(76 * MIB) == 0);
    CHECK(state.reserved() == 76 * MIB);
    for (const std::uint64_t spillable : {4 * MIB, 40 * MIB, 80 * MIB}) {
        CAPTURE(spillable / MIB);
        memory::Status asked = memory::Status::Ok;
        const std::uint64_t held = state.reserved() + MIB;
        AtProbe during(CapProbe::CapRead, 1, [&] { asked = hog(20 * MIB); });
        CHECK(state.check(held, spillable) == 0);
        CHECK(during.ran());
        CHECK(asked == memory::Status::Pending);
        CHECK(state.reserved() == held);
        CHECK(state.check(held, spillable) > 0);
        CHECK(state.check(held, spillable) == 0);
    }
}

TEST_CASE("a request that comes in as a grow is refused is answered once") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(64 * MIB) == 0);
    memory::Status asked = memory::Status::Ok;
    AtProbe refused(CapProbe::ReserveRefused, 1,
                    [&] { asked = hog(40 * MIB); });
    CHECK(state.check(128 * MIB) == 128 * MIB);
    CHECK(refused.ran());
    CHECK(asked == memory::Status::Pending);
    // That spill answers the request too.
    state.spilled(0);
    CHECK(state.check(4 * MIB) == 0);
}

TEST_CASE("a spill takes its offer back before it gives the bytes back") {
    Budget budget(100 * MIB);
    QueryPool query;
    Governor peer("peer");
    CHECK(peer.check(8 * MIB) == 0);
    Governor state("state");
    CHECK(state.check(16 * MIB) == 0);
    memory::Status asked = memory::Status::Ok;
    memory::detail::Manager& m = memory::detail::Manager::get();
    // A release looks at the wait queue only when a holder waits. This one
    // waits for its own pool.
    memory::PoolHandle full =
        m.root().child("full", memory::PoolKind::Scratch, {MIB});
    REQUIRE(full);
    const memory::Reservation all = full->try_reserve(MIB);
    REQUIRE(all);
    memory::detail::ReserveWait* waiter = memory::detail::ReserveWait::create(
        *full, MIB, [](void*) noexcept {}, nullptr);
    REQUIRE(waiter != nullptr);
    REQUIRE(waiter->push() == memory::Status::Pending);
    AtProbe woken(CapProbe::GrantPass, 1, [&] {
        asked = hog(m.budget() - m.root().reserved() + 4 * MIB);
    });
    state.spilled(0);
    waiter->drop();
    CHECK(woken.ran());
    CHECK(asked == memory::Status::Pending);
    CHECK(peer.check(8 * MIB) > 0);
}

TEST_CASE("a grow that fits at its second try leaves no request of its own") {
    for (const std::uint64_t spillable : {4 * MIB, 40 * MIB, 80 * MIB}) {
        CAPTURE(spillable / MIB);
        Budget budget(100 * MIB);
        QueryPool query;
        dstd::Optional<Holder> other;
        other.emplace(20 * MIB);
        Governor state("state");
        CHECK(state.check(76 * MIB, spillable) == 0);
        CHECK(state.reserved() == 76 * MIB);
        AtProbe between(CapProbe::CapRead, 2, [&] { other.reset(); });
        CHECK(state.check(90 * MIB, spillable) == 0);
        CHECK(between.ran());
        CHECK(state.reserved() == 90 * MIB);
        CHECK(state.check(90 * MIB, spillable) == 0);
    }
}

TEST_CASE("room that comes back as a grow is refused is seen") {
    Budget budget(100 * MIB);
    QueryPool query;
    dstd::Optional<Holder> other;
    other.emplace(70 * MIB);
    Governor state("state");
    AtProbe refused(CapProbe::ReserveRefused, 1, [&] { other.reset(); });
    CHECK(state.check(40 * MIB, 0) != 0);
    CHECK(refused.ran());
    CHECK(state.reserved() == 0);
    CHECK(state.check(40 * MIB, 0) == 0);
    CHECK(state.reserved() == 40 * MIB);
    // The refusal has passed, so the state grows a quarter ahead again.
    CHECK(state.check(41 * MIB, 0) == 0);
    CHECK(state.reserved() >= 41 * MIB * 5 / 4);
}

TEST_CASE("room that comes back after a reserve during the grow is seen") {
    Budget budget(100 * MIB);
    QueryPool query;
    Holder other(50 * MIB);
    Governor state("state");
    // The step ahead does not fit, so the next grow is one exact try.
    CHECK(state.check(24 * MIB, 0) == 0);
    CHECK(state.check(39 * MIB, 0) == 0);
    CHECK(state.reserved() == 39 * MIB);
    dstd::Optional<Holder> late;
    AtProbe during(CapProbe::CapRead, 1, [&] { late.emplace(5 * MIB); });
    CHECK(state.check(42 * MIB, 0) != 0);
    CHECK(during.ran());
    CHECK(state.check(42 * MIB, 0) == 0);
    CHECK(state.reserved() == 39 * MIB);
    late.reset();
    CHECK(state.check(42 * MIB, 0) == 0);
    CHECK(state.reserved() == 42 * MIB);
}
#endif

TEST_CASE("room that comes back after a higher second pressure is seen") {
    Budget budget(32 * MIB);
    QueryPool query;
    Governor state("state");
    CHECK(state.check(40 * MIB, 0) != 0);
    Budget::set(200 * MIB);
    dstd::Optional<Holder> other;
    dstd::Optional<Holder> more;
    other.emplace(60 * MIB);
    more.emplace(130 * MIB);
    CHECK(state.check(60 * MIB, 0) == 0);
    CHECK(state.reserved() == 0);
    // The first refusal was at fewer bytes than these.
    more.reset();
    CHECK(state.check(60 * MIB, 0) == 0);
    CHECK(state.reserved() == 60 * MIB);
}

TEST_CASE("a refused holder with nothing to give does not trim on each check") {
    if (memory::detail::active_backend() != memory::Backend::PageHeap ||
        memory::config().decay_ms == 0 || memory::detail::debug_enabled()) {
        MESSAGE("skipped: this heap keeps no freed pages to trim");
        return;
    }
    // Keeps freed pages in the heap, so a trim shows as a drop.
    const auto trims = [](const dstd::Function<void()>& run) {
        void* p = memory::detail::allocate(MIB, 16);
        memory::detail::deallocate(p);
        const std::size_t before = memory::detail::backed_total();
        run();
        return memory::detail::backed_total() + MIB / 2 < before;
    };
    memory::detail::trim(memory::detail::Mode::All);
    CHECK(trims([] { memory::detail::trim(memory::detail::Mode::All); }));
    CHECK_FALSE(trims([] {}));

    const std::size_t base = memory::detail::backed_total();
    memory::Config capped;
    capped.hard_cap = base + 512 * MIB;
    capped.budget = 2048 * MIB;
    Budget budget(capped);
    QueryPool query;
    const std::size_t room = memory::detail::fallible_cap() - base;
    REQUIRE(room > 64 * MIB);
    Holder other(room - 48 * MIB);
    Governor state("state");
    // The step ahead does not fit, and the exact size does.
    CHECK(state.check(40 * MIB, 0) == 0);
    int near_full = 0;
    for (std::uint64_t held = 40 * MIB; held <= 44 * MIB; held += MIB / 4)
        near_full += trims([&] { CHECK(state.check(held, 0) == 0); });
    CHECK(near_full == 0);
    CHECK(state.reserved() == 44 * MIB);
    CHECK(state.check(80 * MIB, 0) != 0);
    // Less than was refused, and still too much: one try finds that out.
    int same = 0;
    for (int i = 0; i < 8; ++i)
        same += trims([&] { CHECK(state.check(60 * MIB, 0) == 0); });
    CHECK(same == 1);
    int after = 0;
    for (std::uint64_t held = 60 * MIB; held <= 200 * MIB; held += MIB)
        after += trims([&] { CHECK(state.check(held, 0) == 0); });
    // One try each time the state grew by a quarter.
    CHECK(after > 0);
    CHECK(after <= 7);

    // A fixed part that stays refused, beside rows that a spill frees.
    state.spilled(200 * MIB, 0);
    int spills = 0;
    int spilling = 0;
    for (std::uint64_t i = 0, rows = 0; i < 400; ++i) {
        rows += MIB;
        spilling += trims([&] {
            if (state.check(200 * MIB + rows, rows) == 0) return;
            ++spills;
            rows = 0;
            state.spilled(200 * MIB, rows);
        });
    }
    CHECK(spills > 0);
    CHECK(spills <= 8);
    // The try that fails before each spill and one of what stays after it.
    CHECK(spilling <= 2 * spills + 1);
}

TEST_CASE("one budget covers the group by, join and sort of a query") {
    using dftu_utils_test::ok;
    using dftu_utils_test::run_here;
    std::size_t reserved = 0;
    const auto sample = [&](std::int64_t) {
        reserved = std::max(reserved, memory::root_pool().reserved());
    };
    const LazyFrame left =
        LazyFrame::scan(dstd::make_shared<Hooked>(MORSELS, ROWS, sample));
    const LazyFrame right =
        LazyFrame::scan(dstd::make_shared<Hooked>(10, 16 * ROWS, sample));
    const auto plan = left.group_by("k", {GroupAgg{Agg::Sum, "v", "s"}})
                          .join(right, {"k"}, {"v"}, JoinHow::Inner)
                          .sort_by("k");
    const DataFrame want = ok(run_here(plan.collect()));
    REQUIRE(want.num_rows() == KEYS);
    const LazyFrame limited = plan.memory_budget(BUDGET);
    reserved = 0;
    dstd::Vector<DataFrame> got;
    std::size_t expected = 1;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        SUBCASE("collect") { got.push_back(ok(run_here(limited.collect()))); }
        SUBCASE("collect_all") {
            expected = 2;
            dstd::Vector<LazyFrame> plans{limited,
                                          plan.memory_budget(2 * BUDGET)};
            got = ok(run_here(collect_all(std::move(plans))));
        }
        SUBCASE("stream") {
            got.push_back(ok(exec::join_parts_now(
                run_here(test_types::stream_all(limited, ROWS, {})))));
        }
        SUBCASE("open_cursor") {
            auto cursor = ok(limited.open_cursor());
            dstd::Vector<DataFrame> parts;
            while (auto part = ok(run_here(cursor->next(ROWS))))
                parts.push_back(
                    DataFrame{want.names, std::move(part->columns)});
            got.push_back(ok(exec::join_parts_now(std::move(parts))));
        }
    });
    MESSAGE("peak live " << peak << " reserved " << reserved);
    CHECK(reserved > 0);
    CHECK(reserved <= BUDGET);
    CHECK(peak < 2 * BUDGET);
    CHECK(memory::root_pool().reserved() == 0);
    REQUIRE(got.size() == expected);
    for (const DataFrame& frame : got) {
        CHECK(frame.names == want.names);
        CHECK(rows_of(frame, false) == rows_of(want, false));
    }
}

TEST_CASE("a plan with no budget keeps its room beside one with a budget") {
    using dftu_utils_test::ok;
    using dftu_utils_test::run_here;
    dstd::Vector<std::int64_t> values(3 * MIB);
    std::iota(values.begin(), values.end(), std::int64_t{0});
    DataFrame frame;
    frame.names.emplace_back("k");
    frame.columns.push_back(Series::flat_i64(
        values.data(), static_cast<std::int64_t>(values.size())));
    const LazyFrame one = defer_frame(
        frame.lazy().filter(expr_cmp(CmpOp::Eq, col(0), i64(7))), "keep",
        [](DataFrame in) -> dstd::Result<DataFrame> { return in; },
        dstd::Vector<dstd::String>{"k"});
    dstd::Vector<LazyFrame> plans{one,
                                  frame.lazy().head(1).memory_budget(2 * MIB)};
    const auto got = ok(run_here(collect_all(std::move(plans))));
    REQUIRE(got.size() == 2);
    REQUIRE(got[0].num_rows() == 1);
    CHECK(got[0].columns[0].data<std::int64_t>()[0] == 7);
    CHECK(got[1].num_rows() == 1);
}

TEST_CASE("a full query spills its sort but a query in its scan still fits") {
    using dftu_utils_test::ok;
    using dftu_utils_test::run_here;
    Budget budget(64 * MIB);
    const SpillFolder folder;
    const auto inner = LazyFrame::scan(dstd::make_shared<Hooked>(
                                           4, ROWS,
                                           [&](std::int64_t i) {
                                               if (i == 3)
                                                   CHECK(folder.entries() == 0);
                                           }))
                           .sort_by("v")
                           .memory_budget(BUDGET);
    memory::Reservation held;
    DataFrame nested;
    bool spilled = false;
    const auto source = dstd::make_shared<Hooked>(4, ROWS, [&](std::int64_t i) {
        if (i == 0) {
            held = memory::detail::current_pool().try_reserve(BUDGET);
            REQUIRE(held);
            nested = ok(run_here(inner.collect()));
        }
        if (i == 3) {
            spilled = folder.entries() > 0;
            held.release();
        }
    });
    const auto plan = LazyFrame::scan(source).sort_by("v");
    const auto first = ok(run_here(plan.collect()));
    CHECK_FALSE(spilled);
    const auto got = ok(run_here(plan.memory_budget(BUDGET).collect()));
    CHECK(spilled);
    REQUIRE(got.num_rows() == 4 * ROWS);
    CHECK(rows_of(got, false) == rows_of(first, false));
    CHECK(rows_of(nested, false) == rows_of(first, false));
}

TEST_CASE("a full query leaves room for a nested whole-frame filter") {
    const auto inner =
        Hooked(1, 2, nullptr).whole().lazy().filter(col(1) > std::int64_t{0});
    bool filtered = false;
    auto source = dstd::make_shared<Hooked>(1, 1, [&](std::int64_t) {
        auto held = memory::detail::current_pool().try_reserve(BUDGET);
        CHECK(held);
        if (!held) return;
        auto got = dftu_utils_test::run_here(inner.collect());
        filtered = got && got->num_rows() == 1;
    });
    const auto plan = LazyFrame::scan(source).memory_budget(BUDGET);
    CHECK(dftu_utils_test::ok(dftu_utils_test::run_here(plan.collect()))
              .num_rows() == 1);
    CHECK(filtered);
}

TEST_CASE("a join leaves its probe room after rounding the build charge") {
    const SpillFolder folder;
    std::int64_t seen = 0;
    bool spilled = false;
    auto left =
        LazyFrame::scan(dstd::make_shared<Hooked>(32, ROWS, [&](std::int64_t) {
            ++seen;
            spilled |= folder.entries() != 0;
        }));
    // Three columns, then a hash, a null flag, a link and a slot of the index.
    constexpr std::uint64_t ROW_BYTES = 6 * sizeof(std::int64_t) + 1;
    const auto right = LazyFrame::scan(
        dstd::make_shared<Hooked>(1, 5 * MIB / (2 * ROW_BYTES), nullptr));
    const auto plan = left.group_by("p", {GroupAgg{Agg::Sum, "v", "s"},
                                          GroupAgg{Agg::First, "k", "first"}})
                          .join(right, {"p"}, {"v"}, JoinHow::Inner)
                          .memory_budget(BUDGET);
    const auto got =
        dftu_utils_test::ok(dftu_utils_test::run_here(plan.collect()));
    CHECK(got.num_rows() == 4);
    CHECK(seen == 32);
    CHECK_FALSE(spilled);
}

TEST_CASE("a group built on first pull charges the query under a hard cap") {
    memory::Config capped;
    capped.hard_cap = memory::detail::backed_total() + 512 * MIB;
    Budget budget(capped);
    bool charged = false;
    const auto source = dstd::make_shared<Hooked>(8, ROWS, [&](std::int64_t) {
        const auto runs = pools_named("root/query");
        CHECK(runs.size() == 1);
        if (runs.size() != 1) return;
        charged |= runs.front().reserved > 0;
        CHECK(runs.front().reserved <= BUDGET);
    });
    const auto scan = LazyFrame::scan(source);
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "v", "s"},
                                      GroupAgg{Agg::First, "k", "first"}};
    dstd::Optional<LazyFrame> plan;
    std::int64_t rows = 4;
    SUBCASE("group_by") { plan = scan.group_by("p", aggs); }
    SUBCASE("group_by_dynamic") {
        rows = 8;
        plan = scan.group_by_dynamic("v", ROWS, ROWS, aggs);
    }
    const auto got = dftu_utils_test::ok(
        dftu_utils_test::run_here(plan->memory_budget(BUDGET).collect()));
    CHECK(got.num_rows() == rows);
    CHECK(charged);
}

TEST_CASE("only holders below the refusing pool can help a grow") {
    Budget budget(64 * MIB);
    QueryPool other;
    Governor outside("outside");
    REQUIRE(outside.check(4 * MIB) == 0);
    std::size_t extra = 0;
    SUBCASE("a full query asks its sibling") {}
    SUBCASE("half a quantum free cannot fit the next charge") {
        extra = MIB / 2;
    }
    auto run = memory::root_pool().child("limited", memory::PoolKind::Results,
                                         {2 * MIB + extra});
    REQUIRE(run);
    memory::detail::Scope scope{*run};
    Governor idle("idle");
    Governor growing("growing");
    REQUIRE(idle.check(MIB / 4) == 0);
    REQUIRE(growing.check(MIB / 2, 0) == 0);
    CHECK(growing.check(MIB + 1, 0) > 0);
    CHECK(outside.check(4 * MIB) == 0);
    CHECK(idle.check(MIB / 4) > 0);
    idle.spilled(0);
    REQUIRE(outside.check(8 * MIB) == 0);
    CHECK(growing.check(MIB + 1, 0) == 0);
    CHECK(growing.reserved() >= MIB + 1);
}

TEST_CASE("cancelling collect_all keeps the query open for a paused sort") {
    struct Paused : Hooked {
        Paused() : Hooked(1, ROWS, nullptr) {}
        mutable coro::AsyncEvent started, release, finished;
        mutable bool resumed = false;
        struct Rows : Cursor {
            Rows(const Paused& owner, dstd::UniquePtr<Cursor> input)
                : source(owner), in(std::move(input)) {}
            ~Rows() override { source.finished.set(); }
            coro::CoroTask<MorselResult> next(std::int64_t n) override {
                source.started.set();
                co_await source.release.wait();
                source.resumed = true;
                co_return co_await in->next(n);
            }
            const Paused& source;
            dstd::UniquePtr<Cursor> in;
        };
        dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
            auto result = Hooked::scan(req);
            if (result)
                result->cursor =
                    dstd::make_unique<Rows>(*this, std::move(result->cursor));
            return result;
        }
    };
    const auto source = dstd::make_shared<Paused>();
    Runtime rt(1);
    auto run = [&]() -> coro::CoroTask<void> {
        coro::Scope scope;
        dstd::Vector<LazyFrame> plans{
            LazyFrame::scan(source).sort_by("v").memory_budget(BUDGET)};
        auto future = scope.spawn_future(collect_all(std::move(plans)));
        co_await source->started.wait();
        future.cancel();
        auto settled = co_await coro::settle_in_place(future);
        CHECK(settled.stopped);
        co_await scope.join();
        CHECK(pools_named("root/query").size() == 1);
        source->release.set();
        co_await source->finished.wait();
    };
    dftu_utils_test::ok(rt.block_on(run()));
    rt.shutdown();
    CHECK(source->resumed);
    CHECK(pools_named("root/query").empty());
    CHECK(memory::root_pool().reserved() == 0);
}
