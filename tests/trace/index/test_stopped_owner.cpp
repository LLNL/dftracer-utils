// SPDX-License-Identifier: MIT
// A stop while a worker parses a piece must not free the driver, the folds or
// the intern that the parse borrows.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/owner_watch.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_scanner.h>
#include <dftracer/utils/trace/index/write_feed.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <dftracer/utils/trace/writer/sink_plan.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>

#include <atomic>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;
using dftu_utils_test::ok;
using dftu_utils_test::TestEnvironment;

namespace {

std::atomic<coro_test::OwnerWatch*> g_watch{nullptr};

// Watches the drivers of the builds that run while it lives.
struct DriverWatch {
    coro_test::OwnerWatch watch;

    DriverWatch() {
        g_watch = &watch;
        index::build::g_parse_probe = [](std::size_t) {
            if (auto* w = g_watch.load()) w->hold();
        };
        index::build::g_driver_end_probe = [] {
            if (auto* w = g_watch.load()) w->owner_gone();
        };
    }
    ~DriverWatch() {
        index::build::g_parse_probe = nullptr;
        index::build::g_driver_end_probe = nullptr;
        g_watch = nullptr;
    }

    void check() const {
        CHECK(watch.held());
        CHECK(watch.gone());
    }
};

dataframe::DataFrame ints(std::int64_t count) {
    dstd::Vector<std::int64_t> values;
    for (std::int64_t k = 0; k < count; ++k) values.push_back(k);
    dataframe::DataFrame frame;
    frame.names.push_back(dstd::SharedString("i"));
    frame.columns.push_back(dataframe::Series::flat(dataframe::TypeId::Int64,
                                                    values.data(), count));
    return frame;
}

}  // namespace

TEST_SUITE("StoppedOwner") {
    TEST_CASE("a stopped build keeps a file until its parses end") {
        TestEnvironment env(0);
        const dstd::Path file = build_batch_helpers::write_synthetic_trace(
            env.dir(), "stop", 0, 20000);
        DriverWatch drivers;
        Runtime rt(4);
        auto config = dstd::make_shared<index::build::IndexBuildBatchConfig>();
        config->file_paths.emplace_back(file);
        config->index_dir = env.dir() / "idx";
        config->parallelism = 4;
        CHECK(ok(rt.block_on(drivers.watch.run(
            index::build::BatchBuilder::process(std::move(config))))));
        rt.shutdown();
        drivers.check();
    }

    TEST_CASE("a stopped member scan keeps its hits until its reads end") {
        TestEnvironment env(0);
        const dstd::Path path = build_batch_helpers::write_synthetic_trace(
            env.dir(), "scan", 0, 2000);
        const auto file = ok(dstd::File::open(path, {}));
        const std::uint64_t size = ok(dstd::fs::file_size(path));
        coro_test::OwnerWatch watch;
        g_watch = &watch;
        index::gzip::g_member_scan_probe = [] {
            if (auto* w = g_watch.load()) w->hold();
        };
        Runtime rt(4);
        auto body = [&]() -> coro::CoroTask<void> {
            coro_test::OwnerWatch::Owner owner(watch);
            dstd::Vector<index::gzip::GzipMember> found;
            auto scanning = index::gzip::enumerate_gzip_member_candidates(
                file.native_handle(), size, found);
            co_await std::move(scanning);
        };
        CHECK(ok(rt.block_on(watch.run(body()))));
        rt.shutdown();
        index::gzip::g_member_scan_probe = nullptr;
        g_watch = nullptr;
        CHECK(watch.held());
        CHECK(watch.gone());
    }

    TEST_CASE("a feed whose scope stopped keeps a file until its parses end") {
        TestEnvironment env(0);
        DriverWatch drivers;
        Runtime rt(4);
        dstd::String text;
        for (int i = 0; i < 200; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"op\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1}\n">(text, i, i);
        auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            drivers.watch.stop_with([&scope] { scope.request_stop(); });
            index::IndexerOptions options;
            options.index_dir = env.dir() / "idx";
            auto feed = ok(index::WriteFeed::open(std::move(options)));
            auto* file = ok(feed.add_file(env.dir() / "fed.pfw.gz"));
            for (int member = 0; member < 3; ++member) {
                auto feeding = feed.lines(*file, text, scope);
                ok(co_await std::move(feeding));
                auto closing = feed.end_member(*file, scope);
                ok(co_await std::move(closing));
            }
            auto abandoning = feed.abandon();
            co_await std::move(abandoning);
        };
        auto fed = coro::with_scope(body);
        ok(rt.block_on(std::move(fed)));
        rt.shutdown();
        drivers.check();
    }

    TEST_CASE("a stopped sink plan keeps its writer until the parses end") {
        TestEnvironment env(0);
        dstd::Vector<dstd::Pair<dstd::String, dstd::String>> options;
        options.emplace_back("member_size", "4000");
        auto plan = ok(writer::output_sink_plan(
            dataframe::LazyFrame::scan(
                dstd::make_shared<dataframe::InMemorySource>(ints(40000))),
            writer::OutputRows::Records, env.dir() / "sink.pfw.gz",
            std::move(options)));
        DriverWatch drivers;
        Runtime rt(4);
        CHECK(ok(rt.block_on(drivers.watch.run(plan.collect()))));
        rt.shutdown();
        drivers.check();
        CHECK_FALSE(ok(dstd::fs::exists(env.dir() / "sink.pfw.gz")));
    }

    TEST_CASE("a stopped write without a bound scope joins its own") {
        TestEnvironment env(0);
        writer::OutputOptions options;
        options.path = env.dir() / "own.pfw.gz";
        options.header_args_json =
            "{\"format\":\"dftu.table\",\"format_version\":\"1.0\","
            "\"table\":\"t\",\"index\":[],\"index_names\":[],\"fields\":[{"
            "\"name\":\"i\",\"dtype\":\"int64\"}],\"meta\":{}}";
        options.member_size = 4000;
        DriverWatch drivers;
        Runtime rt(4);
        auto body = [&]() -> coro::CoroTask<void> {
            auto out = ok(writer::OutputWriter::open(std::move(options)));
            const dataframe::DataFrame frame = ints(40000);
            auto writing = out.write(frame);
            ok(co_await std::move(writing));
        };
        CHECK(ok(rt.block_on(drivers.watch.run(body()))));
        rt.shutdown();
        drivers.check();
        CHECK_FALSE(ok(dstd::fs::exists(env.dir() / "own.pfw.gz")));
    }
}
