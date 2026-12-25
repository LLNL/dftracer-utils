// SPDX-License-Identifier: MIT
// Planner level 1: the plugin set feeds the UNION of every plugin's plan_duql
// into the scan's index prune. Covers the union-query construction (dedup, bail
// on a no-query or unparseable plugin, single-vs-multi) and the end-to-end
// property that pruning skips files no plugin wants without changing any
// plugin's result.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/plugins_internal.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <plugins/test_plugin_common.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <array>
#include <atomic>
#include <cstdint>

using namespace dftracer::utils;

using View = dftracer::utils::trace::views::View;
using ViewFile = dftracer::utils::trace::views::ViewFile;
using ExportStats = dftracer::utils::trace::views::ExportStats;

namespace {

dstd::Vector<const char*> qs(dstd::Vector<const char*> v) { return v; }

// A plugin that counts the events its own filter keeps. on_batch sees events
// already filtered by plan_duql, so its count is invariant to host pruning;
// on_finalize (once, on the merged master slice) publishes the total.
struct CountState {
    const char* query = nullptr;
    std::atomic<std::uint64_t> total{0};
};
struct CountSlice {
    CountState* st = nullptr;
    std::uint64_t n = 0;
};

const char* count_plan_duql(void* self) {
    return static_cast<CountState*>(self)->query;
}
dftu_status count_make_slice(dftu_ctx*, void* self, void** out) {
    auto* s = new CountSlice();
    s->st = static_cast<CountState*>(self);
    *out = s;
    return DFTU_OK;
}
dftu_status count_on_batch(dftu_ctx*, void* slice, const dftu_dataframe* df,
                           const dftu_plugin_host*) {
    static_cast<CountSlice*>(slice)->n +=
        static_cast<std::uint64_t>(dftu_dataframe_num_rows(df));
    return DFTU_OK;
}
dftu_status count_merge(dftu_ctx*, void* into, void* other) {
    static_cast<CountSlice*>(into)->n += static_cast<CountSlice*>(other)->n;
    return DFTU_OK;
}
dftu_status count_on_finalize(dftu_ctx*, void* slice, const dftu_plugin_host*,
                              dftu_task**) {
    auto* s = static_cast<CountSlice*>(slice);
    s->st->total.store(s->n);
    return DFTU_OK;
}
void count_destroy_slice(void* slice) {
    delete static_cast<CountSlice*>(slice);
}
void count_destroy(void*) {}

dftu_plugin make_count_plugin(CountState* st) {
    dftu_plugin p{};
    p.struct_size = sizeof(p);
    p.self = st;
    p.plan_duql = count_plan_duql;
    p.make_slice = count_make_slice;
    p.on_batch = count_on_batch;
    p.merge = count_merge;
    p.on_finalize = count_on_finalize;
    p.destroy_slice = count_destroy_slice;
    p.destroy = count_destroy;
    return p;
}

// Sums the column the bare name `b` gives, over the events the plugin gets.
struct SumSlice {
    std::int64_t sum = 0;

    explicit SumSlice(const plugins::Config&) {}

    static auto reads() { return std::array<const char*, 1>{"b"}; }

    void step(dataframe::FrameView df, plugins::Host) {
        const auto column = df.column("args.b");
        if (!column) return;
        const auto flat = column->flat();
        if (!flat.has_value()) return;
        const dataframe::ColumnView view{flat->get()};
        const auto values = view.values<std::int64_t>();
        for (std::size_t i = 0; i < values.size(); ++i)
            if (!view.is_null(static_cast<std::int64_t>(i))) sum += values[i];
    }
    void merge(SumSlice& other) { sum += other.sum; }
    dstd::Result<void> finalize(plugins::Host h) {
        return h.emit_result("sum", dstd::to_string(sum));
    }
};

// A single-category, single-name trace so a cat filter prunes the whole file.
dstd::String make_homog_trace(dftu_utils_test::TestEnvironment& env,
                              dstd::CStringView tag, dstd::StringView name,
                              dstd::StringView cat, int n) {
    return test_plugin_common::write_events_trace(env, tag, n, name, cat);
}

ExportStats run_host(dstd::Vector<dftu_plugin*> plugins,
                     dstd::Vector<ViewFile> files) {
    auto set = plugins::host::build_injected_plugins(std::move(plugins));
    REQUIRE(set.has_value());
    View view = View::from_files(std::move(files));
    ExportStats stats;
    Runtime rt(4);
    auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        auto run = co_await set->run(view);
        if (run) stats = run->stats;
        co_return;
    });
    dftu_utils_test::ok(rt.submit(std::move(task), "plugin-planner").wait());
    rt.shutdown();
    return stats;
}

// A branch that attaches `set` and keeps the stats of its scan.
auto attach_branch(plugins::host::Plugins& set, ExportStats& scan) {
    return [&](trace::views::ViewSession& s) {
        trace::views::Deferred<plugins::host::PluginRun> h = set.attach(s);
        return dstd::Function<void(const ExportStats&)>(
            [&scan, h](const ExportStats& stats) mutable {
                h.get();
                scan = stats;
            });
    };
}

// The trace of make_homog_trace, indexed.
ViewFile homog_file(dftu_utils_test::TestEnvironment& env,
                    dstd::CStringView tag, dstd::StringView name,
                    dstd::StringView cat, int n) {
    return test_plugin_common::index_trace(
        make_homog_trace(env, tag, name, cat, n));
}

// Homogeneous trace files of `n` events each, indexed, in a fresh environment.
struct HomogFiles {
    dftu_utils_test::TestEnvironment env{0};
    int n;
    dstd::Vector<ViewFile> files;

    explicit HomogFiles(int count) : n(count) { REQUIRE(env.is_valid()); }

    void add(dstd::CStringView tag, dstd::StringView name,
             dstd::StringView cat) {
        files.push_back(homog_file(env, tag, name, cat, n));
    }
};

// One count plugin filtering by `query`, injected into a set that attach()
// can feed, over a View of `files`.
struct AttachedPlugin {
    CountState st;
    dftu_plugin plugin;
    dstd::Result<plugins::host::Plugins> set;
    View base;
    ExportStats scan{};

    AttachedPlugin(dstd::CStringView query, dstd::Vector<ViewFile> files)
        : st{query.c_str()},
          plugin(make_count_plugin(&st)),
          set(plugins::host::build_injected_plugins({&plugin})),
          base(View::from_files(std::move(files))) {
        REQUIRE(set.has_value());
    }
};

}  // namespace

TEST_SUITE("PluginPlannerUnion") {
    TEST_CASE("no plugins yields no prune") {
        CHECK_FALSE(
            plugins::host::detail::plugin_union_prune_query({}).has_value());
    }

    TEST_CASE("a single query is the union verbatim") {
        auto u = plugins::host::detail::plugin_union_prune_query(
            qs({R"(cat == "STDIO")"}));
        REQUIRE(u.has_value());
        CHECK(u->source() == R"(cat == "STDIO")");
    }

    TEST_CASE("distinct queries disjoin into a real OR") {
        auto u = plugins::host::detail::plugin_union_prune_query(
            qs({R"(cat == "STDIO")", R"(cat == "POSIX")"}));
        REQUIRE(u.has_value());
        // The parenthesized union must parse to a disjunction that keeps events
        // either side selects.
        CHECK(u->references("cat"));
        dftracer::utils::duql::ValueMap posix;
        posix["cat"] = dstd::String("POSIX");
        dftracer::utils::duql::ValueMap stdio;
        stdio["cat"] = dstd::String("STDIO");
        dftracer::utils::duql::ValueMap other;
        other["cat"] = dstd::String("OTHER");
        CHECK(u->evaluate(posix));
        CHECK(u->evaluate(stdio));
        CHECK_FALSE(u->evaluate(other));
    }

    TEST_CASE("identical queries collapse (no repeated term)") {
        const char* q = R"(cat == "STDIO")";
        auto u = plugins::host::detail::plugin_union_prune_query(qs({q, q, q}));
        REQUIRE(u.has_value());
        CHECK(u->source() == dstd::String(q));
    }

    TEST_CASE("a plugin without a plan_duql disables the prune") {
        CHECK_FALSE(plugins::host::detail::plugin_union_prune_query(
                        qs({R"(cat == "STDIO")", nullptr}))
                        .has_value());
        CHECK_FALSE(plugins::host::detail::plugin_union_prune_query(
                        qs({R"(cat == "STDIO")", ""}))
                        .has_value());
    }

    TEST_CASE("an unparseable plan_duql disables the prune") {
        CHECK_FALSE(plugins::host::detail::plugin_union_prune_query(
                        qs({R"(cat == "STDIO")", "cat =="}))
                        .has_value());
    }
}

TEST_SUITE("PluginPlannerScan") {
    TEST_CASE("a plugin reads a bare name at the event root first") {
        dftu_utils_test::TestEnvironment env;
        const dstd::Path pfw = env.dir() / "root.pfw";
        const dstd::Path gz = env.dir() / "root.pfw.gz";
        REQUIRE(
            dstd::fs::write_file(
                pfw,
                R"({"ph":1,"name":"r","ts":1,"b":5,"c":7,"args":{"b":1,"c":5}})"
                "\n"
                R"({"ph":1,"name":"r","ts":2,"args":{"b":2}})"
                "\n"
                R"({"ph":1,"name":"r","ts":3,"b":7,"c":5,"args":{"b":5,"c":1}})"
                "\n")
                .has_value());
        dftu_utils_test::compress_file_to_gzip(pfw.str(), gz);
        const View view =
            View::from_files({test_plugin_common::index_trace(gz)});
        const auto sum_of = [&](decltype(dftu_plugin::plan_duql) query) {
            dftu_plugin* plugin = plugins::make_plugin<SumSlice>(nullptr);
            plugin->plan_duql = query;
            dstd::String sum;
            {
                auto set = plugins::host::build_injected_plugins({plugin});
                REQUIRE(set.has_value());
                auto run = test_plugin_common::run_set(*set, view);
                const auto it = run.results.results().find("sum");
                REQUIRE(it != run.results.results().end());
                const auto& bytes =
                    std::get<dstd::Vector<std::byte>>(it->second);
                sum.assign(reinterpret_cast<const char*>(bytes.data()),
                           bytes.size());
            }
            plugin->destroy(plugin->self);
            return sum;
        };
        CHECK(sum_of(nullptr) == "14");
        CHECK(sum_of([](void*) { return "b == 5"; }) == "5");
        CHECK(sum_of([](void*) { return "args.b == 5"; }) == "7");
        // The plugin declares no `c`, so only the query asks for it.
        CHECK(sum_of([](void*) { return "c == 5"; }) == "7");
        CHECK(sum_of([](void*) { return "args.c == 5"; }) == "5");
    }

    // Two homogeneous files: STDIO-only and POSIX-only. A cat=="STDIO" union
    // must prune the POSIX file (fewer events scanned) while every plugin's
    // filtered count stays identical to an unpruned run.
    TEST_CASE("union prune skips unwanted files without changing results") {
        const int N = 40;
        HomogFiles homog(N);
        homog.add("stdio", "fwrite", "STDIO");
        homog.add("posix", "read", "POSIX");
        const dstd::Vector<ViewFile>& files = homog.files;

        const char* stdio_q = R"(cat == "STDIO")";

        CountState p_a{stdio_q}, p_b{stdio_q};
        dftu_plugin a = make_count_plugin(&p_a), b = make_count_plugin(&p_b);
        ExportStats pruned = run_host({&a, &b}, files);

        // Baseline: a plugin with no plan_duql forces a full scan (no prune).
        CountState q_a{stdio_q}, q_all{nullptr};
        dftu_plugin c = make_count_plugin(&q_a), d = make_count_plugin(&q_all);
        ExportStats full = run_host({&c, &d}, files);

        // Every STDIO-filtering plugin sees exactly the STDIO events either
        // way.
        CHECK(p_a.total.load() == N);
        CHECK(p_b.total.load() == N);
        CHECK(q_a.total.load() == N);
        CHECK(p_a.total.load() == q_a.total.load());
        // The unfiltered plugin sees every event, proving the baseline scanned
        // both files.
        CHECK(q_all.total.load() == 2 * N);

        // Prune evidence: the POSIX file was skipped, so fewer events scanned.
        CHECK(pruned.events_scanned < full.events_scanned);
        CHECK(full.events_scanned == 2 * N);
        CHECK(pruned.events_scanned == N);
    }

    // Result equality cannot see a dead prune: a scan that reads every chunk
    // and filters afterwards returns exactly the same rows. Only the chunk
    // counter distinguishes them, so the prune is asserted on that.
    TEST_CASE("the prune skips index chunks, not just rows") {
        const int N = 200;
        HomogFiles homog(N);
        homog.add("s1", "fwrite", "STDIO");
        homog.add("p1", "read", "POSIX");
        homog.add("p2", "write", "POSIX");
        const dstd::Vector<ViewFile>& files = homog.files;

        CountState keeps_stdio{R"(cat == "STDIO")"};
        dftu_plugin a = make_count_plugin(&keeps_stdio);
        ExportStats pruned = run_host({&a}, files);

        CountState same_filter{R"(cat == "STDIO")"}, no_filter{nullptr};
        dftu_plugin b = make_count_plugin(&same_filter);
        dftu_plugin c = make_count_plugin(&no_filter);
        ExportStats full = run_host({&b, &c}, files);

        CHECK(pruned.chunks_skipped > 0);
        CHECK(full.chunks_skipped == 0);
        CHECK(pruned.chunks_scanned < full.chunks_scanned);
        CHECK(keeps_stdio.total.load() == same_filter.total.load());
    }
}

// Plugins::attach() returns a Deferred<PluginRun> handle and owns applying the
// index prune itself. Unlike run() (which always owns the whole scan it
// drives), attach() shares the ViewSession a View::branch() callback is given,
// with no way for this call to see whether another branch is, or will be,
// registered on it - so attach() never chunk-prunes the shared scan (run()
// above is the only path that does).
TEST_SUITE("PluginAttachHandle") {
    static double col_sum(const dftracer::utils::dataframe::DataFrame& df,
                          dstd::StringView name) {
        using T = dftracer::utils::dataframe::TypeId;
        auto s = df.column(name);
        double total = 0;
        for (std::int64_t i = 0; i < s.length(); ++i)
            total += s.type() == T::Int64
                         ? static_cast<double>(s.data<std::int64_t>()[i])
                         : static_cast<double>(s.data<std::uint64_t>()[i]);
        return total;
    }

    TEST_CASE("reading the handle before execute() ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        dftu_utils_test::TestEnvironment env(0);
        REQUIRE(env.is_valid());
        dstd::Vector<ViewFile> files{
            homog_file(env, "early", "read", "POSIX", 5)};
        CountState st{nullptr};
        dftu_plugin p = make_count_plugin(&st);
        auto set = plugins::host::build_injected_plugins({&p});
        REQUIRE(set.has_value());

        View base = View::from_files(files);
        dftracer::utils::dataframe::LazyResult<plugins::host::PluginRun>
            plugin_result = base.branch<plugins::host::PluginRun>(
                [&](trace::views::ViewSession& s) { return set->attach(s); });
        trace::views::TraceSession sess = base.session();
        trace::views::Deferred<plugins::host::PluginRun> h =
            sess.collect(plugin_result);
        static_cast<void>(h->results);
    }

    TEST_CASE("reading the handle before execute() is fatal") {
        auto result = fresh_process::run(
            "reading the handle before execute() ends the process");
        CHECK(result.aborted_with(
            "ViewSession result read before execute() resolved it"));
    }

    // A sole plugin branch still resolves correctly through attach(); it just
    // does not get run()'s index-skip fast path (see the suite comment above).
    TEST_CASE(
        "attach on a sole plugin branch resolves without narrowing the "
        "shared scan") {
        const int N = 200;
        HomogFiles homog(N);
        homog.add("solo1", "fwrite", "STDIO");
        homog.add("solo2", "read", "POSIX");
        homog.add("solo3", "write", "POSIX");
        AttachedPlugin a(R"(cat == "STDIO")", std::move(homog.files));

        auto plugin_branch = attach_branch(*a.set, a.scan);
        dftracer::utils::dataframe::LazyFrame plan =
            a.base.branch(plugin_branch);

        test_plugin_common::collect_on_runtime(plan, "plugin-attach-solo");

        CHECK(a.st.total.load() == N);  // the plugin's own filter still applies
        // Sole branch, so execute() applies the narrowing attach() offered and
        // the index skips whole chunks. Read it from the branch's own
        // ExportStats: PluginRun::stats is not populated on the attach path,
        // so asserting through the handle would pass whether or not the
        // prune ran.
        CHECK(a.scan.chunks_skipped > 0);
    }

    // The regression that matters: a plugin with a narrow plan_duql must not
    // starve a co-scanning collect() branch of events it is entitled to.
    TEST_CASE(
        "attach co-scanning with a collect branch never narrows the "
        "shared scan") {
        const int N = 50;
        HomogFiles homog(N);
        homog.add("mix1", "fwrite", "STDIO");
        homog.add("mix2", "read", "POSIX");
        // the plugin only wants STDIO
        AttachedPlugin a(R"(cat == "STDIO")", std::move(homog.files));

        auto plugin_branch = attach_branch(*a.set, a.scan);
        dftracer::utils::dataframe::LazyFrame plugin_plan =
            a.base.branch(plugin_branch);
        dftracer::utils::dataframe::LazyResult<
            dftracer::utils::dataframe::DataFrame>
            all_plan = a.base.branch<dftracer::utils::dataframe::DataFrame>(
                [](trace::views::ViewSession& s) {
                    return s.collect({},
                                     {{trace::views::AggOp::Count, "", "n"}});
                });

        dftracer::utils::dataframe::DataFrame all;
        Runtime rt(4);
        auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
            all = std::get<1>(dftu_utils_test::ok(
                co_await dftracer::utils::dataframe::collect_all(plugin_plan,
                                                                 all_plan)));
            co_return;
        });
        dftu_utils_test::ok(
            rt.submit(std::move(task), "plugin-attach-coscan").wait());
        rt.shutdown();

        CHECK(a.st.total.load() == N);  // plugin's own filter is unaffected
        // The collect branch joined, so execute() drops the narrowing attach()
        // offered: nothing is skipped, and the branch sees both files. Had the
        // prune applied, it would have missed the POSIX file entirely.
        CHECK(a.scan.chunks_skipped == 0);
        REQUIRE(all.num_rows() == 1);
        CHECK(col_sum(all, "n") == 2 * N);
    }
}
