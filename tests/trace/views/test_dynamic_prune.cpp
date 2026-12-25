// SPDX-License-Identifier: MIT
// Dynamic filter pushdown: once a scan is already open, nothing could
// previously narrow what remains. dataframe::Cursor::narrow() is the advisory
// hook; views::detail::DynamicPrune is the state ViewSource's streaming cursor
// writes into so a running fuse() scan can skip units it has not claimed yet
// without the caller re-planning.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builder.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/plan/chunk_pruner.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>
#include <dftracer/utils/trace/views/view_source.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <fstream>
#include <memory>
#include <mutex>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace::views::detail;
using namespace dftracer::utils::trace;

namespace {

// Collects the interned `name` of every event this fold sees, plus how many
// units it saw sealed (fully scanned end to end), so a test can compare row
// content and scan work between a narrowed and unnarrowed run.
struct NameCollectorFold : Fold {
    dstd::Vector<std::uint32_t> name_ids;
    std::uint64_t sealed_units = 0;

    bool accepts(const ScanShape&) const override { return true; }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<NameCollectorFold>();
    }
    dstd::Result<void> step(const FoldBatch& b) override {
        for (const auto& e : b.events) name_ids.push_back(e.name_id);
        return {};
    }
    void seal_unit(const ScanUnit&) override { ++sealed_units; }
    void drop_unit(const ScanUnit&) override {}
    dstd::Result<void> merge(Fold& other) override {
        auto& o = static_cast<NameCollectorFold&>(other);
        name_ids.insert(name_ids.end(), o.name_ids.begin(), o.name_ids.end());
        sealed_units += o.sealed_units;
        return {};
    }
    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }
};

dstd::Vector<dstd::String> matching_names(const NameCollectorFold& f,
                                          dstd::StringIntern& intern,
                                          dstd::StringView want) {
    dstd::Vector<dstd::String> out;
    for (std::uint32_t id : f.name_ids) {
        dstd::String n(intern.resolve(id));
        if (n == want) out.push_back(std::move(n));
    }
    std::sort(out.begin(), out.end());
    return out;
}

// Three named groups (pid 1/2/3, name alpha/beta/gamma in lockstep), each far
// bigger than the checkpoint size the test builds the index with, so only the
// (few) checkpoints straddling a group boundary can ever mix values - every
// other checkpoint is single-valued and a bloom/dictionary prune on it is
// exact. `pid` (numeric) is what narrow()'s Expr predicate targets - the
// existing col-vs-scalar translator (translate_leaf) only handles numeric
// comparisons, so a string-equality predicate is not representable via
// dataframe::Expr today; `name` stays only for the fold-level test, which
// builds its duql::Query directly and so is not subject to that limit.
// `per_name` events for each of three names, one pid per name. The tests that
// narrow a scan already in flight pass a larger count: the prune can only skip
// what the producer has not claimed yet, and the producer runs ahead by a
// roughly fixed number of rows, so at 40 it pruned 8 rows of 158 and a fast
// machine lost the race outright. At 200 it prunes about half.
dstd::Path create_grouped_trace(TestEnvironment& env, int per_name = 40) {
    dstd::Path pfw = env.dir() / "grouped.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    std::uint64_t ts = 1000;
    int pid = 1;
    for (const char* name : {"alpha", "beta", "gamma"}) {
        for (int i = 0; i < per_name; ++i) {
            ofs << R"({"ph":1,"name":")" << name << R"(","cat":"POSIX","pid":)"
                << pid << R"(,"tid":1,"ts":)" << ts << R"(,"dur":)" << (10 + i)
                << "}\n";
            ts += 100;
        }
        ++pid;
    }
    ofs.close();
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 200);
    dstd::fs::remove(pfw).discard();
    return gz;
}

struct GroupedIndex {
    dstd::Path gz;
    dstd::Path idx;

    views::detail::scan::ScanPlan plan() const {
        return views::detail::scan::from_file(dstd::Path(gz), idx);
    }
};

GroupedIndex index_grouped_trace(TestEnvironment& env, dstd::StringView stem,
                                 int per_name = 40) {
    GroupedIndex g;
    g.gz = create_grouped_trace(env, per_name);
    const dstd::Path idx_dir = env.dir() / (dstd::String(stem) + ".dftindex");
    REQUIRE(dftu_utils_test::build_index(g.gz, idx_dir,
                                         /*checkpoint_size=*/256));
    g.idx = determine_index_path(g.gz, idx_dir.str());
    return g;
}

// Wraps a Source so a test can count the rows its cursor actually produced
// and see whether a narrow() reached it; everything else passes through.
struct CountingCursor : dataframe::Cursor {
    dstd::UniquePtr<dataframe::Cursor> inner;
    std::size_t* rows;
    std::size_t* narrows;
    CountingCursor(dstd::UniquePtr<dataframe::Cursor> in, std::size_t* r,
                   std::size_t* n)
        : inner(std::move(in)), rows(r), narrows(n) {}
    coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t max_rows) override {
        auto m = co_await inner->next(max_rows);
        if (m && *m) *rows += static_cast<std::size_t>((*m)->rows);
        co_return m;
    }
    coro::CoroTask<bool> narrow(const dataframe::Expr& predicate) override {
        ++*narrows;
        co_return co_await inner->narrow(predicate);
    }
};

struct CountingSource : dataframe::Source {
    dstd::SharedPtr<const dataframe::Source> inner;
    mutable std::size_t rows = 0;
    mutable std::size_t narrows = 0;
    explicit CountingSource(dstd::SharedPtr<const dataframe::Source> in)
        : inner(std::move(in)) {}
    dataframe::Schema schema() const override { return inner->schema(); }
    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        auto scanned = inner->scan(req);
        if (!scanned) return scanned.error();
        dataframe::ScanResult r = std::move(*scanned);
        r.cursor = dstd::make_unique<CountingCursor>(std::move(r.cursor), &rows,
                                                     &narrows);
        return r;
    }
};

// Events one unit yields through ViewScannerUtility, driven to completion.
coro::CoroTask<std::uint64_t> scan_unit_events(ScanUnit unit,
                                               ViewDefinition vdef) {
    ViewScannerUtility scanner;
    std::uint64_t matched = 0;
    const ViewScannerInput input =
        make_scanner_input(unit, vdef, dstd::nullopt);
    auto gen = dftu_utils_test::ok_items(scanner(input));
    while (true) {
        auto batch = co_await gen.next();
        if (!batch) break;
        matched += batch->events_matched;
    }
    co_return matched;
}

}  // namespace

TEST_SUITE("Dynamic filter pushdown") {
    TEST_CASE(
        "a narrow() prune reads strictly fewer chunks and the same rows") {
        TestEnvironment env(200);
        const auto grouped = index_grouped_trace(env, "grouped");
        views::detail::scan::ScanPlan plan_ptr = grouped.plan();
        const ViewPlan& plan = *plan_ptr;
        ViewDefinition vdef =
            dftu_utils_test::ok(make_vdef(plan, /*for_aggregation=*/false));

        std::uint64_t static_skipped = 0;
        auto units = run(gather_units(plan, vdef, static_skipped));
        // The small checkpoint size must actually have produced more than one
        // chunk, or this test would not exercise anything.
        REQUIRE(units.size() > 1);

        dstd::StringIntern intern_a;
        NameCollectorFold fold_a;
        std::array<Fold*, 1> folds_a{&fold_a};
        ExportStats baseline = run(fuse(plan, vdef, folds_a, intern_a));
        CHECK(baseline.chunks_scanned == units.size());

        // Build the same narrowing ViewSource::scan()/Cursor::narrow() would:
        // a bloom/dictionary prune of every remaining checkpoint against
        // name == "gamma", turned into per-file exclusions.
        duql::Expr e =
            duql::field_cmp("name", duql::CompareOp::Eq,
                            duql::LiteralNode{dstd::String("gamma")});
        auto built = std::move(e).build();
        REQUIRE(built.has_value());
        duql::Query narrow_query = std::move(built.value());

        DynamicPrune dyn_prune;
        for (const ViewFile& f : plan.files) {
            dftracer::utils::trace::index::plan::ChunkPrunerInput pin{
                dstd::Path(f.index_path), dstd::Path(f.file_path),
                narrow_query};
            dftracer::utils::trace::index::plan::ChunkPruner pruner;
            auto out = run(pruner(pin));
            REQUIRE(out.success);
            dstd::Set<std::uint64_t> keep(out.candidate_checkpoints.begin(),
                                          out.candidate_checkpoints.end());
            dstd::Vector<std::uint64_t> excluded;
            for (std::uint64_t c = 0; c < out.total_checkpoints; ++c)
                if (!keep.count(c)) excluded.push_back(c);
            // The prune must find at least one chunk it can rule out, or the
            // "strictly fewer chunks" assertion below would be vacuous.
            REQUIRE_FALSE(excluded.empty());
            dyn_prune.exclude_checkpoints(f.file_path, excluded);
        }

        dstd::StringIntern intern_b;
        NameCollectorFold fold_b;
        std::array<Fold*, 1> folds_b{&fold_b};
        ExportStats narrowed =
            run(fuse(plan, vdef, folds_b, intern_b, nullptr, 0, &dyn_prune));

        // The hook was accepted AND actually used, not just called: fewer
        // units were sealed (real work skipped), and the stats say so.
        CHECK(dyn_prune.skipped() > 0);
        CHECK(narrowed.chunks_skipped > baseline.chunks_skipped);
        CHECK(fold_b.sealed_units < fold_a.sealed_units);

        // Soundness: every "gamma" row the unnarrowed scan saw is still there
        // in the narrowed one - the prune only ever drops chunks that cannot
        // contain a match, never a chunk that does. (The exact count is not
        // asserted: tight checkpointing can replay a boundary chunk's events
        // in more than one unit, which is a property of the index's chunk
        // layout, not of narrowing - the two scans still must agree.)
        auto gamma_a = matching_names(fold_a, intern_a, "gamma");
        auto gamma_b = matching_names(fold_b, intern_b, "gamma");
        CHECK(gamma_a.size() >= 40);
        CHECK(gamma_a == gamma_b);
    }

    TEST_CASE("cursors opened after the shutdown" * doctest::skip()) {
        memory::detail::set_exit_check(false);
        TestEnvironment env(200);
        const auto grouped = index_grouped_trace(env, "after_exit", 20);
        const views::detail::scan::ScanPlan plan = grouped.plan();
        REQUIRE(views::detail::resolve_record_schema(*plan).has_value());
        const auto src = dstd::make_shared<ViewSource>(plan);
        fresh_process::announce();
        dstd::shutdown();
        dataframe::ScanRequest req;
        req.projection = {"pid"};
        dstd::Vector<dstd::UniquePtr<dataframe::Cursor>> cursors;
        cursors.push_back(
            std::move(dftu_utils_test::ok(src->scan(req)).cursor));
        auto batch = dftu_utils_test::ok(src->open_batch({src, src}, 1 << 20));
        REQUIRE(batch.has_value());
        for (auto& cursor : *batch) cursors.push_back(std::move(cursor));
        Runtime rt(1);
        for (auto& cursor : cursors) {
            REQUIRE(cursor);
            CHECK_FALSE(rt.submit(cursor->next(8)).get().has_value());
        }
    }

    TEST_CASE("a cursor opened after the shutdown ends with an error") {
        CHECK(fresh_process::run("cursors opened after the shutdown", 60000)
                  .ok());
    }

    TEST_CASE(
        "ViewSource's streaming cursor narrow() drives DynamicPrune and "
        "keeps results correct") {
        TestEnvironment env(200);
        const auto grouped = index_grouped_trace(env, "grouped2", 200);
        views::detail::scan::ScanPlan plan_ptr = grouped.plan();
        ViewSource src(plan_ptr);
        // A pushed projection fixes every morsel's columns to exactly this
        // list, in this order (see ScanRequest::projection); the unselected
        // path instead lets a morsel's columns vary batch to batch, which
        // would make "column 0 is pid" an assumption this test cannot make.
        // A tight memory_budget throttles the scan to about one checkpoint
        // in flight at a time (AsyncSemaphore gates each unit's byte range
        // before it is claimed), so "narrow partway" below is deterministic
        // instead of racing a scan that a handful of worker threads could
        // otherwise finish before the test ever calls narrow().
        dataframe::ScanRequest req;
        req.projection = {"pid"};
        req.memory_budget = 300;
        dataframe::ScanResult res = dftu_utils_test::ok(src.scan(req));
        REQUIRE(res.cursor);

        // Pull the first morsel before narrowing, exactly like a plugin that
        // learns a bound partway through a scan already in flight.
        auto first = run(res.cursor->next(8));
        REQUIRE(first.has_value());

        // A translatable, index-pushable predicate over the cursor's own
        // schema (pid is column 0, the sole projected column). Numeric,
        // unlike name/cat: translate_leaf (the col-vs-scalar translator both
        // scan() and narrow() share) only understands a numeric scalar today.
        dataframe::Expr pred =
            dataframe::expr_cmp(dataframe::CmpOp::Eq, dataframe::col(0),
                                dataframe::to_scalar(std::int64_t{3}));
        bool did_narrow = run(res.cursor->narrow(pred));
        CHECK(did_narrow);

        // narrow() prunes whole CHUNKS, not rows - it never filters a row
        // itself (that stays the engine's job), so a surviving chunk can still
        // carry a non-pid-3 event. The one thing it must never do is drop a
        // pid-3 event: count every pid across the first morsel plus the rest
        // of the drain.
        auto count_pid3 = [](const dataframe::Morsel& m, std::size_t* total,
                             std::size_t* matched) {
            const dataframe::Series& pid_col = m.columns[0];
            const std::int64_t* pids = pid_col.data<std::int64_t>();
            for (std::int64_t i = 0; i < m.rows; ++i) {
                ++*total;
                if (pids[i] == 3) ++*matched;
            }
        };
        std::size_t total_rows = 0, pid3_rows = 0;
        count_pid3(*first, &total_rows, &pid3_rows);
        for (;;) {
            auto m = run(res.cursor->next(64));
            if (!m.has_value()) break;
            count_pid3(*m, &total_rows, &pid3_rows);
        }

        CHECK(pid3_rows >= 200);

        // The prune must have actually skipped some of the pure non-pid-3
        // chunks, or this only shows narrow() was accepted, not used. Compare
        // against a fresh, unnarrowed scan of the same file/config rather
        // than the nominal 120 events: tight checkpointing can replay a
        // boundary chunk in more than one unit, inflating even a full scan
        // past the nominal count.
        dataframe::ScanResult unnarrowed = dftu_utils_test::ok(src.scan(req));
        REQUIRE(unnarrowed.cursor);
        std::size_t full_total = 0, full_pid3 = 0;
        for (;;) {
            auto m = run(unnarrowed.cursor->next(64));
            if (!m.has_value()) break;
            count_pid3(*m, &full_total, &full_pid3);
        }
        CHECK(total_rows < full_total);
    }

    TEST_CASE(
        "a source that ignores narrow() entirely still returns correct "
        "results") {
        std::array<std::int64_t, 5> xs{1, 2, 3, 4, 5};
        dataframe::DataFrame df;
        df.names = dstd::make_shared_strings({"x"});
        df.columns.push_back(dataframe::Series::flat_i64(xs.data(), xs.size()));

        auto source =
            dstd::make_shared<dataframe::InMemorySource>(std::move(df));
        dataframe::ScanRequest req;
        dataframe::ScanResult res = dftu_utils_test::ok(source->scan(req));
        REQUIRE(res.cursor);

        // The base Cursor::narrow() a source does not override: it must be
        // honest that it did nothing.
        bool did = run(res.cursor->narrow(dataframe::col(0) > std::int64_t{2}));
        CHECK_FALSE(did);

        // Correctness never depended on the source acting on it: the engine
        // still applies the filter itself over every row the cursor yields.
        dataframe::DataFrame filtered =
            run(dataframe::LazyFrame::scan(source)
                    .filter(dataframe::col(0) > std::int64_t{2})
                    .collect());
        REQUIRE(filtered.num_rows() == 3);
    }

    TEST_CASE(
        "a lazy join over a trace scan narrows the scan to its build keys") {
        TestEnvironment env(200);
        const auto grouped = index_grouped_trace(env, "grouped3", 200);
        views::detail::scan::ScanPlan plan_ptr = grouped.plan();

        // The build side: one key, pid 3, the last of the three groups, in
        // the scan's own key type.
        std::array<std::uint64_t, 1> key{3};
        dataframe::DataFrame right;
        right.names = dstd::make_shared_strings({"pid"});
        right.columns.push_back(
            dataframe::Series::flat(dataframe::TypeId::Uint64, key.data(), 1));

        // The same tight budget as the cursor-level test above, so the
        // producer cannot run the whole scan before the join's first pull
        // sends the narrowing.
        auto joined_src = dstd::make_shared<CountingSource>(
            dstd::make_shared<ViewSource>(plan_ptr));
        dataframe::DataFrame out =
            run(dataframe::LazyFrame::scan(joined_src)
                    .select({"pid"})
                    .join(right.lazy(), {"pid"}, dataframe::JoinHow::Inner)
                    .memory_budget(300)
                    .collect());
        CHECK(joined_src->narrows == 1);
        REQUIRE(out.num_rows() >= 200);
        const auto pid_col = out.columns[0].materialize();
        const std::uint64_t* pids = pid_col.data<std::uint64_t>();
        for (std::int64_t i = 0; i < out.num_rows(); ++i) CHECK(pids[i] == 3);

        // Against a plain scan: the join read strictly fewer rows from the
        // source, and every pid-3 row the full scan has is in the join.
        auto full_src = dstd::make_shared<CountingSource>(
            dstd::make_shared<ViewSource>(plan_ptr));
        dataframe::DataFrame full = run(dataframe::LazyFrame::scan(full_src)
                                            .select({"pid"})
                                            .memory_budget(300)
                                            .collect());
        CHECK(full_src->narrows == 0);
        std::int64_t full_pid3 = 0;
        const auto all_col = full.columns[0].materialize();
        const std::uint64_t* all = all_col.data<std::uint64_t>();
        for (std::int64_t i = 0; i < full.num_rows(); ++i)
            if (all[i] == 3) ++full_pid3;
        CHECK(out.num_rows() == full_pid3);
        CHECK(joined_src->rows < full_src->rows);
    }

    TEST_CASE("threads planning and scanning on their own never stall") {
        TestEnvironment env(200);
        const auto grouped = index_grouped_trace(env, "stall", 200);
        // Each call plans over its own ViewPlan, so threads share the index
        // and nothing else.
        auto scan_all = [&]() -> dstd::Result<std::uint64_t> {
            views::detail::scan::ScanPlan plan_ptr = grouped.plan();
            const ViewPlan& plan = *plan_ptr;
            auto vdef = make_vdef(plan, /*for_aggregation=*/false);
            if (!vdef) return dstd::Unexpected<dstd::Error>(vdef.error());
            std::uint64_t skipped = 0;
            std::uint64_t matched = 0;
            auto units = gather_units(plan, *vdef, skipped).get();
            if (!units) return dstd::Unexpected<dstd::Error>(units.error());
            for (const ScanUnit& u : *units) {
                auto events = scan_unit_events(u, *vdef).get();
                if (!events)
                    return dstd::Unexpected<dstd::Error>(events.error());
                matched += *events;
            }
            return matched;
        };
        const std::uint64_t expected = dftu_utils_test::ok(scan_all());
        REQUIRE(expected > 0);

        constexpr int THREADS = 8;
        constexpr int ROUNDS = 6;
        std::atomic<int> wrong{0};
        std::atomic<int> failed{0};
        dstd::String first_error;
        std::mutex error_mutex;
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < THREADS; ++t)
            threads.emplace_back([&] {
                for (int r = 0; r < ROUNDS; ++r) {
                    const auto matched = scan_all();
                    if (!matched) {
                        if (failed++ == 0) {
                            std::lock_guard<std::mutex> lock(error_mutex);
                            first_error = matched.error().c_str();
                        }
                    } else if (*matched != expected) {
                        ++wrong;
                    }
                }
            });
        for (auto& t : threads) t.join();
        INFO(first_error);
        CHECK(failed == 0);
        CHECK(wrong == 0);
    }
}
