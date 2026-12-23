// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/hooked_source.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/spill.h>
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
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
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
    ~Budget() { memory::configure(memory::Config{}); }
    static void set(std::size_t bytes) {
        // The env settings apply once, at the first runtime start; applied
        // here first, they cannot later replace this budget.
        REQUIRE(common::configure_memory_from_env());
        memory::Config c;
        c.budget = bytes;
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

LazyFrame window_lag(const LazyFrame& plan) {
    const char* part[] = {"p"};
    const char* order[] = {"v"};
    dstd::Vector<dftu_window_spec> specs(1);
    specs[0] = dftu_window_spec{};
    specs[0].func = DFTU_WINDOW_LAG;
    specs[0].value = "k";
    specs[0].out = "lag_k";
    specs[0].param.offset = 1;
    OpArgs args;
    args.strlist(1, {part, 1}).strlist(2, {order, 1}).winlist(3, specs);
    dstd::Vector<dstd::String> names = plan.schema();
    names.emplace_back("lag_k");
    return plan.frame_op("dftu.frame.window", args, {}, std::move(names));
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

TEST_CASE("unique and head_by keep their results when a grow is refused") {
    // The external path opens a spill directory of its own while it runs;
    // the in-memory path opens none.
    const dstd::Path dir = dstd::fs::temp_directory() /
                           (dstd::fmt<"dftu_governor_{}">(::getpid()));
    dstd::fs::remove_all(dir).has_value();
    dstd::fs::create_directories(dir).has_value();
    ::setenv("DFTRACER_UTILS_SPILL_DIR", dir.c_str(), 1);
    auto entries = [&] {
        std::size_t n = 0;
        for (const auto& e : dftu_utils_test::list_dir(dir)) {
            (void)e;
            ++n;
        }
        return n;
    };
    auto run = [&](const Plan& plan, std::size_t& seen) {
        auto source =
            dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
                if (i == MORSELS - 1) seen = entries();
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
    ::unsetenv("DFTRACER_UTILS_SPILL_DIR");
    dstd::fs::remove_all(dir).has_value();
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

TEST_CASE("unique and is_duplicated keep their tables in their own pool") {
    for (const auto& [plan, tail] :
         {dstd::Pair<Plan, dstd::String>{
              [](LazyFrame lf) { return lf.unique({"k"}); }, "query/unique"},
          dstd::Pair<Plan, dstd::String>{
              [](LazyFrame lf) { return lf.select({"k"}).is_duplicated(); },
              "query/is_duplicated"}}) {
        CAPTURE(tail);
        const LazyFrame lf = plan(LazyFrame::scan(dstd::make_shared<Hooked>(
                                      MORSELS, ROWS, nullptr)))
                                 .memory_budget(LAZY_BUDGET);
        CHECK(dftu_utils_test::ok(held_while_streaming(lf, tail).get()).live >
              0);
        CHECK(pools_named(tail).empty());
        CHECK_FALSE(memory::detail::Manager::get().leaked());
    }
}

TEST_CASE("is_duplicated reserves its counts on its pool while it emits") {
    dstd::Set<std::int64_t> keys;
    for (std::int64_t i = 0; i < MORSELS * ROWS; ++i) keys.insert(key_of(i));
    const LazyFrame lf =
        LazyFrame::scan(dstd::make_shared<Hooked>(MORSELS, ROWS, nullptr))
            .select({"k"})
            .is_duplicated()
            .memory_budget(LAZY_BUDGET);
    // One map entry is at least a key string and its count.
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
