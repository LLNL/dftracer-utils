// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_source.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>
#include <memory>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

// A multi-member trace whose members carry different arg keys (x on the
// first half, y on the second), so a per-batch morsel's columns differ and
// the streaming path must exercise name-based reconciliation.
dstd::Path create_mixed_arg_trace(TestEnvironment& env) {
    dstd::Path pfw = env.dir() / "mixed_args.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < 25; ++i)
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":)" << (10 + i)
            << R"(,"args":{"x":)" << i << R"(}})" << "\n";
    for (int i = 0; i < 25; ++i)
        ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (4000 + i * 100) << R"(,"dur":)" << (10 + i)
            << R"(,"args":{"y":)" << i << R"(}})" << "\n";
    ofs.close();
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    // A small member size forces the x-events and y-events into separate
    // gzip members, so the scan splits them into separate batches/morsels.
    dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 512);
    dstd::fs::remove(pfw).discard();
    return gz;
}

// (name, x, y) tuples, sorted for order-independent comparison across the
// streaming (fan-out order) and buffered (accumulate-then-build) paths.
dstd::Vector<dstd::Tuple<dstd::String, double, double>> row_key_set(
    const dataframe::DataFrame& df) {
    dstd::Vector<dstd::Tuple<dstd::String, double, double>> rows;
    const bool has_x = bhas(df, "args.x");
    const bool has_y = bhas(df, "args.y");
    for (std::int64_t i = 0; i < df.num_rows(); ++i) {
        const double x =
            has_x && !df.columns[static_cast<std::size_t>(bcol(df, "args.x"))]
                          .is_null(i)
                ? bnum(df, i, "args.x")
                : -1.0;
        const double y =
            has_y && !df.columns[static_cast<std::size_t>(bcol(df, "args.y"))]
                          .is_null(i)
                ? bnum(df, i, "args.y")
                : -1.0;
        rows.emplace_back(bstr(df, i, "name"), x, y);
    }
    std::sort(rows.begin(), rows.end());
    return rows;
}

// 40 events whose args carry exactly `keys`, in a trace named `name`.
dstd::Path create_args_trace(TestEnvironment& env, dstd::StringView name,
                             dstd::Vector<dstd::String> keys) {
    const dstd::Path pfw = env.dir() / (dstd::String(name) + ".pfw");
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < 40; ++i) {
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":)" << (10 + i) << R"(,"args":{)";
        for (std::size_t k = 0; k < keys.size(); ++k)
            ofs << (k ? "," : "") << '"' << keys[k] << R"(":)" << i;
        ofs << "}}\n";
    }
    ofs.close();
    const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 512);
    dstd::fs::remove(pfw).has_value();
    return gz;
}

dstd::Set<dstd::String> arg_columns(const dataframe::DataFrame& df) {
    dstd::Set<dstd::String> out;
    for (const dstd::SharedString& n : df.names)
        if (n.view().rfind("args.", 0) == 0) out.insert(dstd::String(n.view()));
    return out;
}

}  // namespace

using namespace dftracer::utils::trace;

namespace {

constexpr int DISTINCT_EVENTS = 900;

dstd::String distinct_run(int i) {
    const auto u = static_cast<unsigned>(i);
    return "r" + dstd::to_string((u * u) % 17);
}
dstd::String distinct_metric(int i) {
    return "m" + dstd::to_string((i / 7 + i % 5) % 9);
}

// 900 events whose (run, metric) pairs first appear at scattered rows, written
// into many small gzip members and indexed with a tiny checkpoint size, so the
// scan has many units and first occurrences land in different ones.
dstd::Path create_distinct_trace(TestEnvironment& env,
                                 dstd::StringView idx_dir) {
    dstd::Path pfw = env.dir() / "distinct.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < DISTINCT_EVENTS; ++i) {
        static const char* const NAMES[] = {"read", "write", "open", "lseek"};
        ofs << R"({"ph":1,"name":")" << NAMES[i % 4]
            << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" << (1000 + i)
            << R"(,"dur":1,"run":")" << distinct_run(i) << R"(","metric":")"
            << distinct_metric(i) << R"(","val":)" << (i % 5) << "}\n";
    }
    ofs.close();
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    dftu_utils_test::compress_file_to_gzip_multimember(pfw.str(), gz, 512);
    dstd::fs::remove(pfw).has_value();
    REQUIRE(dftu_utils_test::build_index(gz, idx_dir,
                                         /*checkpoint_size=*/256));
    return gz;
}

void check_run_metric_rows(
    const dataframe::DataFrame& df,
    dstd::Span<const dstd::Pair<dstd::String, dstd::String>> want) {
    REQUIRE(df.num_rows() == static_cast<std::int64_t>(want.size()));
    for (std::int64_t i = 0; i < df.num_rows(); ++i) {
        CHECK(bstr(df, i, "args.run") ==
              want[static_cast<std::size_t>(i)].first);
        CHECK(bstr(df, i, "args.metric") ==
              want[static_cast<std::size_t>(i)].second);
    }
}

void check_name_and_args_x_schema(const dataframe::Schema& schema,
                                  dataframe::TypeId args_x_type) {
    REQUIRE(schema.fields.size() == 2);
    CHECK(schema.fields[0].name == "name");
    CHECK(schema.fields[1].name == "args.x");
    CHECK(schema.fields[0].type.id == dataframe::TypeId::String);
    CHECK(schema.fields[1].type.id == args_x_type);
}

struct DistinctTrace {
    dstd::Path gz;
    dstd::Path idx;

    views::detail::scan::ScanPlan select(
        dstd::Vector<dstd::String> columns) const {
        return views::detail::scan::select(
            views::detail::scan::from_file(dstd::Path(gz), idx),
            std::move(columns));
    }
};

DistinctTrace make_distinct_trace(TestEnvironment& env) {
    const dstd::Path idx_dir = env.dir() / "distinct.dftindex";
    DistinctTrace d;
    d.gz = create_distinct_trace(env, idx_dir.str());
    d.idx = determine_index_path(d.gz, idx_dir.str());
    return d;
}

views::detail::scan::ScanPlan mixed_args_scan(TestEnvironment& env) {
    const dstd::Path gz = create_mixed_arg_trace(env);
    const dstd::Path idx = determine_index_path(gz);
    return views::detail::scan::from_file(dstd::Path(gz), idx);
}

// The chunk count and total rows of a stream of `v` in chunks of `chunk_rows`.
dstd::Pair<std::size_t, std::int64_t> stream_counts(
    const views::detail::scan::ScanPlan& v, std::size_t chunk_rows) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime()
            .submit(
                [](views::detail::scan::ScanPlan vv, std::size_t rows_per)
                    -> coro::CoroTask<dstd::Pair<std::size_t, std::int64_t>> {
                    std::size_t n = 0;
                    std::int64_t nrows = 0;
                    auto gen = dftu_utils_test::ok_items(
                        views::detail::scan::stream(vv, rows_per));
                    while (true) {
                        auto chunk = co_await gen.next();
                        if (!chunk) break;
                        ++n;
                        nrows += chunk->num_rows();
                    }
                    co_return dstd::make_pair(n, nrows);
                }(v, chunk_rows))
            .get());
}

views::detail::scan::ScanPlan wide_plan(TestEnvironment& env,
                                        std::size_t file_count = 16) {
    const auto gz = create_mixed_trace(env, 8192, 0);
    const auto idx = determine_index_path(gz);
    StringSink sink;
    ok(View::from_file(gz, idx).sink_json(sink).get());
    return views::detail::scan::from_files(
        dstd::Vector<ViewFile>(file_count, ViewFile{gz, idx}));
}

views::detail::scan::ScanPlan shared_plan() {
    const auto& s = shared_trace();
    return views::detail::scan::from_file(dstd::Path(s.gz), s.idx);
}

int column_index(const ViewSource& src, dstd::StringView name) {
    const dstd::Vector<dstd::String> names = src.names();
    int found = -1;
    for (int i = 0; i < static_cast<int>(names.size()); ++i)
        if (names[i] == name) found = i;
    REQUIRE(found >= 0);
    return found;
}

}  // namespace

TEST_SUITE("trace scan - streaming row query") {
    TEST_CASE("an unrestricted pull returns the rest of a sliced batch") {
        ViewSource source(shared_plan());
        dataframe::ScanRequest req;
        req.ordered = true;
        req.projection = {"pid"};
        req.memory_budget = 1;
        auto scan = ok(source.scan(req));
        auto first = run(scan.cursor->next(1));
        REQUIRE(first);
        CHECK(first->rows == 1);
        auto rest = run(scan.cursor->next(0));
        REQUIRE(rest);
        CHECK(rest->rows == 49);
        CHECK(rest->batch_index == 1);
        CHECK(rest->ordering == dataframe::Ordering::Sequence);
        CHECK_FALSE(run(scan.cursor->next(0)));
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a stop during a same-trace join releases both scans") {
        TestEnvironment env(200);
        const auto rows =
            views::detail::scan::collect(wide_plan(env)).select({"ts"});
        const auto plan = rows.join(rows, {"ts"}, dataframe::JoinHow::Semi)
                              .memory_budget(4096);
        static dstd::Optional<coro::StopSource> stop;
        static std::atomic<bool> has_stopped;
        stop.emplace();
        has_stopped = false;
        views::detail::g_scan_unit_probe =
            [](const views::detail::ScanUnit& unit, bool sealed) {
                if (!sealed || unit.seq != 1) return;
                stop->request_stop();
                has_stopped = true;
                has_stopped.notify_all();
            };
        auto reset = dstd::defer([] {
            views::detail::g_scan_unit_probe = nullptr;
            default_runtime().wait_all();
            // The query can end before the call that stopped it returns.
            if (stop->token().stop_requested()) has_stopped.wait(false);
            stop.reset();
        });
        auto& runtime = default_runtime();
        auto result =
            runtime.submit(coro::with_stop_token(plan.collect(), stop->token()))
                .get();
        CHECK(stop->token().stop_requested());
        expect_condition(result, dstd::Condition::Cancelled);
    }

    TEST_CASE("a batch that lost every reader ends its scan") {
        TestEnvironment env(200);
        const auto counter = dstd::make_shared<ScanCounter>();
        const auto plan =
            views::detail::scan::count_scans(wide_plan(env), counter);
        static std::atomic<bool> is_closed;
        static std::atomic<int> sealed_units;
        for (const bool has_tree : {false, true}) {
            CAPTURE(has_tree);
            is_closed = false;
            sealed_units = 0;
            // Each unit waits after its first rows until no reader is left.
            views::detail::g_scan_unit_probe =
                [](const views::detail::ScanUnit&, bool sealed) {
                    if (sealed)
                        ++sealed_units;
                    else
                        is_closed.wait(false);
                };
            const auto reset = dstd::defer([] {
                is_closed = true;
                is_closed.notify_all();
                views::detail::g_scan_unit_probe = nullptr;
            });
            const auto rows = dstd::make_shared<const ViewSource>(plan);
            const dstd::Vector<dstd::SharedPtr<const dataframe::Source>>
                members = {rows, has_tree ? dstd::make_shared<const ViewSource>(
                                                plan, TraceOutput::CallTree)
                                          : rows};
            const auto holders = counter.use_count();
            auto opened = ok(rows->open_batch(members, std::uint64_t{1} << 20));
            REQUIRE(opened);
            opened->clear();
            is_closed = true;
            is_closed.notify_all();
            // The scan holds the counter until it ends.
            while (counter.use_count() > holders) std::this_thread::yield();
            CHECK(sealed_units == 0);
        }
    }

    TEST_CASE("an export that lost its reader still flushes its sink") {
        struct CountingSink : StringSink {
            std::atomic<int> flushes = 0;
            void flush() override { ++flushes; }
        };
        TestEnvironment env(200);
        const auto counter = dstd::make_shared<ScanCounter>();
        const auto plan =
            views::detail::scan::count_scans(wide_plan(env, 1), counter);
        const auto sink = dstd::make_shared<CountingSink>();
        const auto rows = dstd::make_shared<const ViewSource>(plan);
        const dstd::Vector<dstd::SharedPtr<const dataframe::Source>> members = {
            rows, dstd::make_shared<const ViewSource>(
                      plan, TraceOutput::ExportJson, ContainmentArgs{}, sink)};
        const auto holders = counter.use_count();
        auto opened = ok(rows->open_batch(members, std::uint64_t{1} << 20));
        REQUIRE(opened);
        opened->clear();
        // The scan holds the counter until it ends.
        while (sink->flushes == 0 && counter.use_count() > holders)
            std::this_thread::yield();
        // The flush comes after the last line, so the lines are safe to read.
        REQUIRE(sink->flushes == 1);
        CHECK(sink->lines().size() == 8192);
        while (counter.use_count() > holders) std::this_thread::yield();
    }

    TEST_CASE("a slow first unit bounds the live bytes of late rows") {
        TestEnvironment env(200);
        ViewSource source(wide_plan(env));
        dataframe::ScanRequest req;
        req.ordered = true;
        req.memory_budget = 48ULL << 20;
        // Each unit expands to 16 MiB of numeric columns.
        req.projection.assign(256, "pid");
        static coro::AsyncEvent paused;
        paused.reset();
        views::detail::g_scan_unit_probe = [](const views::detail::ScanUnit& u,
                                              bool sealed) {
            if (u.seq == 0 && !sealed) {
                paused.set();
                ::usleep(800000);
            }
        };
        auto reset =
            dstd::defer([] { views::detail::g_scan_unit_probe = nullptr; });
        auto start =
            [&]() -> coro::CoroTask<dstd::Result<dataframe::ScanResult>> {
            co_return source.scan(req);
        };
        const auto peak = peak_of([&] {
            auto scan = run(start());
            int parts = 0;
            while (auto part = run(scan.cursor->next(0))) {
                CHECK(part->batch_index == parts++);
                CHECK(part->rows == 8192);
                CHECK(part->columns.size() == 256);
            }
            CHECK(parts == 16);
        });
        REQUIRE(paused.is_set());
        MESSAGE("ordered scan peak bytes ", peak);
        CHECK(peak < (128ULL << 20));
    }
#endif

    TEST_CASE("a same-trace join keeps arguments missing from some batches") {
        TestEnvironment env(200);
        const auto plan = mixed_args_scan(env);
        const auto rows = views::detail::scan::collect(plan);
        const auto joined = rows.join(rows.select({"ts"}), {"ts"});
        const auto result = run(joined.memory_budget(4096).collect());
        REQUIRE(result.num_rows() == 50);
        CHECK(row_key_set(result) ==
              row_key_set(run(views::detail::scan::collect_frame(plan))));
    }

    TEST_CASE("a same-trace semi join bounds both inputs") {
        TestEnvironment env(200);
        constexpr int FILE_COUNT = 32;
        const auto rows =
            views::detail::scan::collect(wide_plan(env, FILE_COUNT));
        const auto plan = rows.join(rows, {"ts"}, dataframe::JoinHow::Semi)
                              .memory_budget(16ULL << 20);
        const auto peak = peak_of([&] {
            const auto result = run(plan.collect());
            CHECK(result.num_rows() == FILE_COUNT * 8192);
        });
        MESSAGE("semi join peak bytes ", peak);
        CHECK(peak < (64ULL << 20));
    }

    TEST_CASE("row branches share one queue budget and survive a peer drop") {
        TestEnvironment env(200);
        auto plan = wide_plan(env);
        auto source = dstd::make_shared<ViewSource>(views::detail::scan::select(
            views::detail::scan::memory_budget(plan, 48ULL << 20),
            dstd::Vector<dstd::String>(128, "pid")));
        const auto peak = peak_of([&] {
            auto batch = ok(source->open_batch({source, source, source, source},
                                               48ULL << 20));
            REQUIRE(batch);
            auto& cursor = batch->front();
            auto first = run(cursor->next(0));
            REQUIRE(first);
            auto rows = first->rows;
            ::usleep(800000);
            batch->resize(1);
            while (auto part = run(cursor->next(0))) rows += part->rows;
            CHECK(rows == 16 * 8192);
        });
        MESSAGE("shared scan peak bytes ", peak);
        CHECK(peak < (128ULL << 20));
    }

    TEST_CASE("a select-all frame holds only its own trace's args columns") {
        TestEnvironment env(200);
        const dstd::Path gz_a = create_args_trace(env, "trace_a", {"a", "b"});
        const dstd::Path gz_b = create_args_trace(env, "trace_b", {"c"});
        const dstd::Set<dstd::String> only_a{"args.a", "args.b"};
        const dstd::Set<dstd::String> only_b{"args.c"};

        const auto plan_a = views::detail::scan::from_file(
            dstd::Path(gz_a), determine_index_path(gz_a));
        CHECK(arg_columns(run(
                  views::detail::scan::collect(plan_a).collect())) == only_a);

        const auto plan_b = views::detail::scan::from_file(
            dstd::Path(gz_b), determine_index_path(gz_b));
        CHECK(arg_columns(run(
                  views::detail::scan::collect(plan_b).collect())) == only_b);
        CHECK(arg_columns(run(views::detail::scan::collect_frame(plan_b))) ==
              only_b);

        // The schema a plan declares comes from the index it reads, which
        // here holds both traces.
        dstd::Vector<dstd::String> schema_b;
        for (const auto& name :
             dftu_utils_test::ok(views::detail::scan::columns(plan_b)))
            schema_b.emplace_back(name);
        CHECK(std::find(schema_b.begin(), schema_b.end(), "a") ==
              schema_b.end());
        CHECK(std::find(schema_b.begin(), schema_b.end(), "c") !=
              schema_b.end());
        dataframe::Schema declared = ViewSource(plan_b).schema();
        dstd::Set<dstd::String> declared_args;
        for (const auto& f : declared.fields)
            if (f.name.rfind("args.", 0) == 0)
                declared_args.insert(dstd::String(f.name));
        CHECK(declared_args == only_b);
    }

    TEST_CASE("traces sharing one index root keep their own args columns") {
        TestEnvironment env(200);
        const dstd::Path gz_a = create_args_trace(env, "trace_a", {"a", "b"});
        const dstd::Path gz_b = create_args_trace(env, "trace_b", {"c"});
        const dstd::Path idx_dir = env.dir() / "shared.dftindex";
        REQUIRE(dftu_utils_test::build_index(gz_a, idx_dir, 256));
        REQUIRE(dftu_utils_test::build_index(gz_b, idx_dir, 256));

        const auto plan_a = views::detail::scan::from_file(
            dstd::Path(gz_a), determine_index_path(gz_a, idx_dir.str()));
        CHECK(
            arg_columns(run(views::detail::scan::collect(plan_a).collect())) ==
            dstd::Set<dstd::String>{"args.a", "args.b"});
        const auto plan_b = views::detail::scan::from_file(
            dstd::Path(gz_b), determine_index_path(gz_b, idx_dir.str()));
        CHECK(
            arg_columns(run(views::detail::scan::collect(plan_b).collect())) ==
            dstd::Set<dstd::String>{"args.c"});
        CHECK(arg_columns(run(views::detail::scan::collect_frame(plan_b))) ==
              dstd::Set<dstd::String>{"args.c"});
    }

    TEST_CASE(
        "collect() streaming row query matches the buffered collect_frame()") {
        TestEnvironment env(200);
        dstd::Path gz = create_mixed_arg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan v =
            views::detail::scan::from_file(dstd::Path(gz), idx);

        dataframe::DataFrame via_lazy =
            run(views::detail::scan::collect(v).collect());
        dataframe::DataFrame via_eager =
            run(views::detail::scan::collect_frame(v));

        REQUIRE(via_lazy.num_rows() == 50);
        REQUIRE(via_lazy.num_rows() == via_eager.num_rows());
        CHECK(bhas(via_lazy, "args.x"));
        CHECK(bhas(via_lazy, "args.y"));
        CHECK(bhas(via_eager, "args.x"));
        CHECK(bhas(via_eager, "args.y"));

        CHECK(row_key_set(via_lazy) == row_key_set(via_eager));
    }

    TEST_CASE("scan::stream() drained matches scan::collect()") {
        TestEnvironment env(200);
        dstd::Path gz = create_mixed_arg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan v =
            views::detail::scan::from_file(dstd::Path(gz), idx);

        auto drain = [](const views::detail::scan::ScanPlan& view) {
            return dftracer::utils::default_runtime()
                .submit([](views::detail::scan::ScanPlan vv)
                            -> coro::CoroTask<dstd::Vector<
                                dstd::Tuple<dstd::String, double, double>>> {
                    dstd::Vector<dstd::Tuple<dstd::String, double, double>>
                        rows;
                    auto gen = dftu_utils_test::ok_items(
                        views::detail::scan::stream(vv));
                    while (true) {
                        auto chunk = co_await gen.next();
                        if (!chunk) break;
                        auto part = row_key_set(*chunk);
                        rows.insert(rows.end(), part.begin(), part.end());
                    }
                    co_return rows;
                }(view))
                .get();
        };

        dstd::Vector<dstd::Tuple<dstd::String, double, double>> via_stream =
            dftu_utils_test::ok(drain(v));
        std::sort(via_stream.begin(), via_stream.end());
        dataframe::DataFrame via_collect =
            run(views::detail::scan::collect(v).collect());

        REQUIRE(static_cast<std::int64_t>(via_stream.size()) ==
                via_collect.num_rows());
        CHECK(via_stream == row_key_set(via_collect));
    }

    TEST_CASE("collect() falls back to buffered collect_frame() with select") {
        const auto& s = shared_trace();
        views::detail::scan::ScanPlan v = views::detail::scan::select(
            views::detail::scan::from_file(s.gz, s.idx), {"cat", "name"});

        dataframe::DataFrame via_lazy =
            run(views::detail::scan::collect(v).collect());
        dataframe::DataFrame via_eager =
            run(views::detail::scan::collect_frame(v));

        REQUIRE(via_lazy.num_rows() == via_eager.num_rows());
        CHECK(via_lazy.columns.size() == 2);
        CHECK(row_key_set(via_lazy) == row_key_set(via_eager));
    }

    TEST_CASE(
        "scan::stream() bounds a buffered select-plan into multiple chunks") {
        const auto& s = shared_trace();  // 50 rows
        views::detail::scan::ScanPlan v = views::detail::scan::select(
            views::detail::scan::from_file(s.gz, s.idx), {"cat", "name"});

        auto [chunks, rows] = stream_counts(v, 10);

        dataframe::DataFrame via_collect =
            run(views::detail::scan::collect(v).collect());
        CHECK(chunks > 1);
        CHECK(rows == via_collect.num_rows());
    }

    TEST_CASE(
        "scan::stream() with select+sort+limit streams multiple bounded "
        "chunks matching collect()") {
        const auto& s = shared_trace();  // 50 rows
        views::detail::scan::ScanPlan v = views::detail::scan::limit(
            views::detail::scan::sort_by(
                views::detail::scan::select(
                    views::detail::scan::from_file(s.gz, s.idx),
                    {"cat", "name", "dur"}),
                "dur", /*descending=*/true),
            20);

        auto [chunks, rows] = stream_counts(v, 5);

        dataframe::DataFrame via_collect =
            run(views::detail::scan::collect(v).collect());
        CHECK(chunks > 1);
        CHECK(rows == via_collect.num_rows());
        REQUIRE(via_collect.num_rows() == 20);
        REQUIRE(via_collect.columns.size() == 3);
        // sort_by(dur, desc) then limit(20): the top 20 durations, descending.
        for (std::int64_t i = 1; i < via_collect.num_rows(); ++i)
            CHECK(bnum(via_collect, i - 1, "dur") >=
                  bnum(via_collect, i, "dur"));
    }

    TEST_CASE(
        "aggregated trace scan sort_by+limit is identical whether run via "
        "collect() or collect_frame()") {
        TestEnvironment env(200);
        dstd::Path gz = create_mixed_arg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan v = views::detail::scan::limit(
            views::detail::scan::sort_by(
                views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(dstd::Path(gz), idx),
                        {GroupKey::name()}),
                    {{AggOp::Count, "", "n"}}),
                "n", /*descending=*/true),
            1);

        dataframe::DataFrame via_lazy =
            run(views::detail::scan::collect(v).collect());
        dataframe::DataFrame via_eager =
            run(views::detail::scan::collect_frame(v));

        REQUIRE(via_lazy.num_rows() == 1);
        REQUIRE(via_lazy.num_rows() == via_eager.num_rows());
        // n is the deterministic max count; the winning name can tie, and
        // limit(1) then picks one arbitrarily, so the two paths may keep a
        // different max-count name. Assert the count, not the tied name.
        CHECK(bnum(via_lazy, 0, "n") == bnum(via_eager, 0, "n"));
    }

    TEST_CASE("a ViewSource whose scan fails returns the error, not a throw") {
        TestEnvironment env(200);
        views::detail::scan::ScanPlan v = views::detail::scan::agg(
            views::detail::scan::group_by(mixed_args_scan(env),
                                          {GroupKey::name()}),
            {{AggOp::Count, "", "n"}});
        auto src = dstd::make_shared<ViewSource>(v);

        dataframe::ScanRequest req;
        req.projection = {"no_such_column"};
        const auto scanned = src->scan(req);
        REQUIRE_FALSE(scanned.has_value());
        CHECK(
            dstd::StringView(scanned.error().c_str()).find("no_such_column") !=
            dstd::StringView::npos);
    }

    TEST_CASE("ViewSource pushdown: col filter -> Query (Exact), matches") {
        const views::detail::scan::ScanPlan v = shared_plan();
        auto src = dstd::make_shared<ViewSource>(v);
        const int di = column_index(*src, "dur");

        // Direct scan(): the predicate is translatable and fully applied by the
        // trace scan, so it comes back Exact.
        dataframe::ScanRequest req;
        req.filters.push_back(dataframe::col(di) > std::int64_t{25});
        dataframe::ScanResult sr = dftu_utils_test::ok(src->scan(req));
        REQUIRE(sr.filters.size() == 1);
        CHECK(sr.filters[0] == dataframe::Pushed::Exact);

        // End-to-end: the pushed-down result equals engine-applied filtering
        // over the unfiltered events.
        dataframe::DataFrame filtered =
            run(dataframe::LazyFrame::scan(src)
                    .filter(dataframe::col(di) > std::int64_t{25})
                    .collect());
        dataframe::DataFrame all =
            run(views::detail::scan::collect(v).collect());
        std::int64_t expect = 0;
        for (std::int64_t i = 0; i < all.num_rows(); ++i)
            if (bnum(all, i, "dur") > 25) ++expect;
        CHECK(expect > 0);
        CHECK(filtered.num_rows() == expect);
        for (std::int64_t i = 0; i < filtered.num_rows(); ++i)
            CHECK(bnum(filtered, i, "dur") > 25);
    }

    TEST_CASE("a filter on an escaped column keeps the row of its key") {
        // A column name escapes a bracket, a backslash and a NUL of its key.
        // A filter the scan cannot name in its query stays with the engine
        // (Pushed::No); a pushed one names the key itself. Either keeps the
        // one row whose key holds the value.
        TestEnvironment env(200);
        const dstd::Path gz = create_args_trace(
            env, "escaped", {"a[0]b", "]", "k\\u0000z", "k\\\\u0000z", "a"});
        const dstd::Path idx_dir = env.dir() / "escaped.dftindex";
        REQUIRE(dftu_utils_test::build_index(gz, idx_dir, 256));
        const auto plan = views::detail::scan::from_file(
            gz, determine_index_path(gz, idx_dir.str()));
        auto src = dstd::make_shared<ViewSource>(plan);
        for (const dstd::StringView name :
             {"args.a\\[0\\]b", "args.\\]", "args.k\\u0000z",
              "args.k\\\\u0000z", "args.a"}) {
            CAPTURE(name);
            const int ci = column_index(*src, name);
            for (const std::int64_t value :
                 {std::int64_t{11}, std::int64_t{99}}) {
                CAPTURE(value);
                const auto pred = [&] {
                    return dataframe::expr_cmp(
                        dataframe::CmpOp::Eq, dataframe::col(ci),
                        dataframe::detail::expr_scalar_i(value));
                };
                dataframe::ScanRequest req;
                req.filters.push_back(pred());
                dataframe::ScanResult sr = dftu_utils_test::ok(src->scan(req));
                REQUIRE(sr.filters.size() == 1);
                if (name == "args.a")
                    CHECK(sr.filters[0] == dataframe::Pushed::Exact);
                const dataframe::DataFrame kept = run(
                    dataframe::LazyFrame::scan(src).filter(pred()).collect());
                CHECK(kept.num_rows() == (value == 11 ? 1 : 0));
            }
        }
    }

    TEST_CASE("ViewSource pushdown: non-translatable filter falls back (No)") {
        const views::detail::scan::ScanPlan v = shared_plan();
        auto src = dstd::make_shared<ViewSource>(v);
        const int di = column_index(*src, "dur");

        // (dur + dur) > 50 is not a bare col-cmp-scalar, so it cannot be
        // translated to a Query; the engine applies it instead.
        dataframe::Expr pred =
            (dataframe::col(di) + dataframe::col(di)) > std::int64_t{50};
        dataframe::ScanRequest req;
        req.filters.push_back(pred);
        dataframe::ScanResult sr = dftu_utils_test::ok(src->scan(req));
        REQUIRE(sr.filters.size() == 1);
        CHECK(sr.filters[0] == dataframe::Pushed::No);

        dataframe::DataFrame got =
            run(dataframe::LazyFrame::scan(src).filter(pred).collect());
        dataframe::DataFrame all =
            run(views::detail::scan::collect(v).collect());
        std::int64_t expect = 0;
        for (std::int64_t i = 0; i < all.num_rows(); ++i)
            if (2 * bnum(all, i, "dur") > 50) ++expect;
        CHECK(expect > 0);
        CHECK(got.num_rows() == expect);
        for (std::int64_t i = 0; i < got.num_rows(); ++i)
            CHECK(2 * bnum(got, i, "dur") > 50);
    }

    TEST_CASE("ViewSource pushdown: string predicates and is_in") {
        auto src = dstd::make_shared<ViewSource>(shared_plan());

        const int ni = column_index(*src, "name");

        auto pushed_as = [&](const dataframe::Expr& pred) {
            dataframe::ScanRequest req;
            req.filters.push_back(pred);
            dataframe::ScanResult sr = dftu_utils_test::ok(src->scan(req));
            REQUIRE(sr.filters.size() == 1);
            return sr.filters[0];
        };
        auto scanned = [&](const dataframe::Expr& pred) {
            dataframe::DataFrame out =
                run(dataframe::LazyFrame::scan(src).filter(pred).collect());
            dstd::Map<dstd::String, std::int64_t> by_name;
            for (std::int64_t i = 0; i < out.num_rows(); ++i)
                ++by_name[bstr(out, i, "name")];
            return by_name;
        };
        using M = dstd::Map<dstd::String, std::int64_t>;

        auto check_str = [&](dataframe::StrPredOp op, dstd::StringView lit,
                             dataframe::Pushed want_push, const M& want_scan) {
            dataframe::Expr pred =
                dataframe::expr_str_pred(op, dataframe::col(ni), lit);
            CHECK(pushed_as(pred) == want_push);
            CHECK(scanned(pred) == want_scan);
        };

        SUBCASE("like pushes exactly") {
            check_str(dataframe::StrPredOp::Like, "fw%",
                      dataframe::Pushed::Exact, M{{"fwrite", 20}});
        }
        SUBCASE("starts_with and ends_with push as an escaped like") {
            check_str(dataframe::StrPredOp::StartsWith, "re",
                      dataframe::Pushed::Exact, M{{"read", 30}});
            check_str(dataframe::StrPredOp::EndsWith, "ite",
                      dataframe::Pushed::Exact, M{{"fwrite", 20}});
            // A wildcard in the literal is escaped, so it matches nothing here
            // rather than everything.
            check_str(dataframe::StrPredOp::StartsWith, "%",
                      dataframe::Pushed::Exact, M{});
        }
        SUBCASE("contains pushes as a case-insensitive superset, Inexact") {
            check_str(dataframe::StrPredOp::Contains, "ea",
                      dataframe::Pushed::Inexact, M{{"read", 30}});
            // The engine re-applies the case-sensitive form over the superset.
            check_str(dataframe::StrPredOp::Contains, "EA",
                      dataframe::Pushed::Inexact, M{});
        }
        SUBCASE("regex stays with the engine") {
            check_str(dataframe::StrPredOp::Search, "^f", dataframe::Pushed::No,
                      M{{"fwrite", 20}});
        }
        SUBCASE("is_in pushes exactly") {
            dataframe::Expr pred = dataframe::expr_is_in(
                dataframe::col(ni),
                dataframe::Series::strings(
                    dftu_utils_test::span_of<dstd::StringView>({"read", "x"})));
            CHECK(pushed_as(pred) == dataframe::Pushed::Exact);
            CHECK(scanned(pred) == M{{"read", 30}});
            CHECK(pushed_as(~pred) == dataframe::Pushed::Exact);
            CHECK(scanned(~pred) == M{{"fwrite", 20}});
        }
    }

    TEST_CASE("ViewSource pushdown: AND/OR/NOT of col filters") {
        const views::detail::scan::ScanPlan v = shared_plan();
        auto src = dstd::make_shared<ViewSource>(v);
        const int di = column_index(*src, "dur");
        const int ti = column_index(*src, "ts");
        REQUIRE(ti >= 0);

        dataframe::DataFrame all =
            run(views::detail::scan::collect(v).collect());

        auto pushed_as = [&](const dataframe::Expr& pred) {
            dataframe::ScanRequest req;
            req.filters.push_back(pred);
            dataframe::ScanResult sr = dftu_utils_test::ok(src->scan(req));
            REQUIRE(sr.filters.size() == 1);
            return sr.filters[0];
        };
        auto rows_matching = [&](auto keep) {
            std::int64_t n = 0;
            for (std::int64_t i = 0; i < all.num_rows(); ++i)
                if (keep(bnum(all, i, "dur"), bnum(all, i, "ts"))) ++n;
            return n;
        };
        auto scanned = [&](const dataframe::Expr& pred) {
            return run(dataframe::LazyFrame::scan(src).filter(pred).collect())
                .num_rows();
        };

        SUBCASE("both conjuncts translate, so the AND is Exact") {
            dataframe::Expr pred = (dataframe::col(di) > std::int64_t{25}) &
                                   (dataframe::col(di) < std::int64_t{45});
            CHECK(pushed_as(pred) == dataframe::Pushed::Exact);
            const std::int64_t want = rows_matching(
                [](double d, double) { return d > 25 && d < 45; });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE(
            "one untranslatable conjunct leaves the other pushed, Inexact") {
            // The pushed half selects a superset, so the engine must re-apply
            // the predicate; marking this Exact would return the superset.
            dataframe::Expr pred =
                (dataframe::col(di) > std::int64_t{25}) &
                ((dataframe::col(di) + dataframe::col(di)) > std::int64_t{70});
            CHECK(pushed_as(pred) == dataframe::Pushed::Inexact);
            const std::int64_t want = rows_matching(
                [](double d, double) { return d > 25 && 2 * d > 70; });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE("both disjuncts translate, so the OR is Exact") {
            dataframe::Expr pred = (dataframe::col(di) < std::int64_t{15}) |
                                   (dataframe::col(di) > std::int64_t{45});
            CHECK(pushed_as(pred) == dataframe::Pushed::Exact);
            const std::int64_t want = rows_matching(
                [](double d, double) { return d < 15 || d > 45; });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE("one untranslatable disjunct sinks the whole OR") {
            // Pushing only the translatable side would drop every row the
            // other side keeps, so nothing is pushed at all.
            dataframe::Expr pred =
                (dataframe::col(di) > std::int64_t{45}) |
                ((dataframe::col(di) + dataframe::col(di)) < std::int64_t{30});
            CHECK(pushed_as(pred) == dataframe::Pushed::No);
            const std::int64_t want = rows_matching(
                [](double d, double) { return d > 45 || 2 * d < 30; });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE("NOT of an exact predicate is Exact") {
            dataframe::Expr pred = ~(dataframe::col(di) > std::int64_t{25});
            CHECK(pushed_as(pred) == dataframe::Pushed::Exact);
            // Regression: the chunk pruner used to answer a NotNode with the
            // set-difference complement of its operand's may-match chunks,
            // which dropped every chunk holding events on both sides of the
            // comparison. This came back empty.
            const std::int64_t want =
                rows_matching([](double d, double) { return !(d > 25); });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE("NOT of a merely-superset predicate is not pushed") {
            // Negating a superset yields a SUBSET, which would drop rows the
            // predicate keeps, so the whole NOT falls back to the engine.
            dataframe::Expr pred = ~(
                (dataframe::col(di) > std::int64_t{25}) &
                ((dataframe::col(di) + dataframe::col(di)) > std::int64_t{70}));
            CHECK(pushed_as(pred) == dataframe::Pushed::No);
            const std::int64_t want = rows_matching(
                [](double d, double) { return !(d > 25 && 2 * d > 70); });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }

        SUBCASE("two columns combine") {
            dataframe::Expr pred = (dataframe::col(di) > std::int64_t{25}) &
                                   (dataframe::col(ti) > std::int64_t{0});
            CHECK(pushed_as(pred) == dataframe::Pushed::Exact);
            const std::int64_t want = rows_matching(
                [](double d, double t) { return d > 25 && t > 0; });
            CHECK(want > 0);
            CHECK(scanned(pred) == want);
        }
    }

    TEST_CASE(
        "ViewSource pushdown: projection harvests only selected columns") {
        auto src = dstd::make_shared<ViewSource>(shared_plan());

        dataframe::DataFrame proj = run(
            dataframe::LazyFrame::scan(src).select({"cat", "name"}).collect());
        REQUIRE(proj.columns.size() == 2);
        CHECK(bhas(proj, "cat"));
        CHECK(bhas(proj, "name"));
        CHECK(proj.num_rows() == 50);
        for (std::int64_t i = 0; i < proj.num_rows(); ++i) {
            const dstd::String cat = bstr(proj, i, "cat");
            CHECK((cat == "POSIX" || cat == "STDIO"));
        }
    }

    TEST_CASE("ViewSource head(10) early-stops the scan (cancellation)") {
        auto src = dstd::make_shared<ViewSource>(shared_plan());

        dataframe::DataFrame h =
            run(dataframe::LazyFrame::scan(src).head(10).collect());
        CHECK(h.num_rows() == 10);
    }

    TEST_CASE(
        "ViewSource schema() types match the actually collected columns "
        "for a statically-known select") {
        const auto& s = shared_trace();
        views::detail::scan::ScanPlan v = views::detail::scan::select(
            views::detail::scan::from_file(s.gz, s.idx),
            {"name", "cat", "pid", "ts", "dur"});
        auto src = dstd::make_shared<ViewSource>(v);

        dataframe::Schema schema = src->schema();
        REQUIRE(schema.fields.size() == 5);

        dataframe::DataFrame got =
            run(dataframe::LazyFrame::scan(src).collect());
        REQUIRE(got.columns.size() == schema.fields.size());
        for (std::size_t i = 0; i < schema.fields.size(); ++i) {
            const std::int64_t ci = bcol(got, schema.fields[i].name);
            REQUIRE(ci >= 0);
            CHECK(schema.fields[i].type.id ==
                  got.columns[static_cast<std::size_t>(ci)].type());
        }
    }

    TEST_CASE(
        "ViewSource schema() reports every column, marking a data-dependent "
        "args.* value Unknown") {
        TestEnvironment env(200);
        views::detail::scan::ScanPlan v = views::detail::scan::select(
            mixed_args_scan(env), {"name", "args.x"});
        auto src = dstd::make_shared<ViewSource>(v);

        dataframe::Schema schema = src->schema();
        // A column whose type the scan infers per batch says so rather than
        // silencing the whole schema.
        check_name_and_args_x_schema(schema, dataframe::TypeId::Unknown);

        // schema() may report Unknown for a data-dependent column, but the
        // collected frame always resolves to a concrete type.
        dataframe::DataFrame got =
            run(dataframe::LazyFrame::scan(src).collect());
        for (const dataframe::Series& c : got.columns)
            CHECK(c.type() != dataframe::TypeId::Unknown);
    }

    TEST_CASE(
        "ViewSource schema() types match the buffered frame for an "
        "aggregated view") {
        TestEnvironment env(200);
        views::detail::scan::ScanPlan v = views::detail::scan::agg(
            views::detail::scan::group_by(mixed_args_scan(env),
                                          {GroupKey::name()}),
            {{AggOp::Count, "", "n"}});
        auto src = dstd::make_shared<ViewSource>(v);

        dataframe::Schema schema = src->schema();
        dataframe::DataFrame buf = run(views::detail::scan::collect_frame(v));
        REQUIRE(schema.fields.size() == buf.names.size());
        for (std::size_t i = 0; i < buf.columns.size(); ++i) {
            CHECK(schema.fields[i].name == buf.names[i]);
            CHECK(schema.fields[i].type.id == buf.columns[i].type());
        }
    }

    TEST_CASE("scan::stream() over a histogram aggregation yields one chunk") {
        TestEnvironment env(200);
        dstd::Path gz = create_mixed_arg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan v = views::detail::scan::agg(
            views::detail::scan::group_by(
                views::detail::scan::from_file(dstd::Path(gz), idx),
                {GroupKey::cat()}),
            {{AggOp::Hist, "dur", "h"}});

        std::size_t chunks =
            dftu_utils_test::ok(dftracer::utils::default_runtime()
                                    .submit([](views::detail::scan::ScanPlan vv)
                                                -> coro::CoroTask<std::size_t> {
                                        std::size_t n = 0;
                                        auto gen =
                                            views::detail::scan::stream(vv, 1);
                                        while (true) {
                                            auto chunk = co_await gen.next();
                                            if (!chunk) break;
                                            ++n;
                                        }
                                        co_return n;
                                    }(v))
                                    .get());

        CHECK(chunks == 1);
    }

    TEST_CASE(
        "ViewSource schema() reports a concrete type for an args column once "
        "the index has harvested it") {
        TestEnvironment env(200);
        dstd::Path gz = create_mixed_arg_trace(env);
        dstd::Path idx = determine_index_path(gz);

        // Build the index (and its harvested column types) before asking for
        // the schema, so the "x" arg's type is known from the index rather
        // than data-dependent.
        {
            StringSink sink;
            dftu_utils_test::ok(
                views::detail::scan::export_json(
                    views::detail::scan::from_file(dstd::Path(gz), idx), sink)
                    .get());
        }

        views::detail::scan::ScanPlan v = views::detail::scan::select(
            views::detail::scan::from_file(dstd::Path(gz), idx),
            {"name", "args.x"});
        auto src = dstd::make_shared<ViewSource>(v);

        dataframe::Schema schema = src->schema();
        // The index harvested "x" as an integer column; schema() must report
        // that concretely instead of falling back to Unknown.
        check_name_and_args_x_schema(schema, dataframe::TypeId::Int64);
    }

    TEST_CASE("ViewSource distinct pushdown is absorbed and matches the host") {
        TestEnvironment env(200);
        const DistinctTrace d = make_distinct_trace(env);
        views::detail::scan::ScanPlan v = d.select({"run", "metric"});
        {
            const auto& plan = *v;
            auto vdef = ok(dftracer::utils::trace::views::detail::make_vdef(
                plan, /*for_aggregation=*/false));
            std::uint64_t skipped = 0;
            auto units =
                run(dftracer::utils::trace::views::detail::gather_units(
                    plan, vdef, skipped));
            REQUIRE(units.size() > 8);
        }

        // Expected: the first row of each key in file order.
        dstd::Vector<dstd::Pair<dstd::String, dstd::String>> want;
        dstd::Set<dstd::Pair<dstd::String, dstd::String>> seen;
        for (int i = 0; i < DISTINCT_EVENTS; ++i) {
            dstd::Pair<dstd::String, dstd::String> k{distinct_run(i),
                                                     distinct_metric(i)};
            if (seen.insert(k).second) want.push_back(k);
        }
        REQUIRE(want.size() > 20);

        dataframe::LazyFrame lf = views::detail::scan::collect(v);
        // The plan says the source does the distinct.
        CHECK(lf.unique().explain().find("unique") == dstd::String::npos);
        CHECK(lf.drop_duplicates().explain().find("unique") ==
              dstd::String::npos);

        for (int round = 0; round < 3; ++round) {
            dataframe::DataFrame pushed = run(lf.unique().collect());
            check_run_metric_rows(pushed, want);
        }

        // A subset keys only that column and keeps the first row per key.
        dataframe::LazyFrame lf2 =
            views::detail::scan::collect(d.select({"run", "metric"}));
        CHECK(lf2.unique({"args.run"}).explain().find("unique") ==
              dstd::String::npos);
        dataframe::DataFrame sub = run(lf2.unique({"args.run"}).collect());
        dstd::Vector<dstd::Pair<dstd::String, dstd::String>> want_sub;
        dstd::Set<dstd::String> seen_run;
        for (int i = 0; i < DISTINCT_EVENTS; ++i)
            if (seen_run.insert(distinct_run(i)).second)
                want_sub.emplace_back(distinct_run(i), distinct_metric(i));
        check_run_metric_rows(sub, want_sub);
    }

    TEST_CASE("ViewSource refuses a distinct over a computed column") {
        TestEnvironment env(200);
        const DistinctTrace d = make_distinct_trace(env);
        const dstd::Path& gz = d.gz;
        const dstd::Path& idx = d.idx;
        views::detail::scan::ScanPlan v = d.select({"io_cat"});
        dataframe::LazyFrame lf = views::detail::scan::collect(v);
        CHECK(lf.unique().explain().find("unique") != dstd::String::npos);
        // io_cat comes from the event name, which a scan key cannot read as
        // a field, so the host cursor must see the real categories.
        const std::int64_t host =
            dftu_utils_test::ok(
                run(views::detail::scan::collect(
                        views::detail::scan::select(
                            views::detail::scan::from_file(dstd::Path(gz),
                                                           dstd::Path(idx)),
                            {"io_cat"}))
                        .collect())
                    .unique())
                .num_rows();
        CHECK(host > 1);
        CHECK(run(lf.unique().collect()).num_rows() == host);
    }
}
