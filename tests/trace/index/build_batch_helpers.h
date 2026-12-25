// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_BUILD_BATCH_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_BUILD_BATCH_HELPERS_H
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>

namespace build_batch_helpers {

// A gzip trace of `events` synthetic events named `<prefix><n>.pfw.gz`.
inline dftracer::utils::dstd::Path write_synthetic_trace(
    dftracer::utils::dstd::PathView dir,
    dftracer::utils::dstd::StringView prefix, int n, int events) {
    dftracer::utils::dstd::String out;
    out += "[\n";
    for (int i = 0; i < events; ++i) {
        dftracer::utils::dstd::fmt_append<
            "{\"id\":{},\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":{},\"tid\":"
            "{},\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{\"fname\":\"/data/"
            "d{}/f{}\",\"size\":{},\"hhash\":\"h{}\"}}\n">(
            out, i, (i + n) % 40, 1 + n % 7, 10 + i % 5, 1000 + i * 10 + n * 7,
            3 + i % 50, n % 9, (i * 31 + n) % 700, (i * 17) % 4096, n);
    }
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dir / (dftracer::utils::dstd::String(prefix) +
               dftracer::utils::dstd::String(
                   dftracer::utils::dstd::to_string(n)) +
               ".pfw.gz"),
        out);
}

// Sets the mtime of `path` to a fixed second, `later` seconds on.
inline void set_fixed_mtime(const dftracer::utils::dstd::Path& path,
                            int later = 0) {
    constexpr std::uint64_t FIXED_MTIME = 1700000000;
    const std::uint64_t seconds =
        FIXED_MTIME + static_cast<std::uint64_t>(later);
    REQUIRE(
        dftracer::utils::dstd::fs::set_mtime_ns(path, seconds * 1'000'000'000));
}

// A stored (uncompressed-member) gzip trace `<dir>/trace.pfw.gz` of `body`
// whose mtime is fixed, so a run over it hashes the same each time.
inline dftracer::utils::dstd::Path write_fixed_mtime_gz(
    dftracer::utils::dstd::PathView dir,
    dftracer::utils::dstd::StringView body) {
    const dftracer::utils::dstd::Path path =
        dftu_utils_test::write_stored_gz_trace(dir / "trace.pfw.gz", body);
    set_fixed_mtime(path);
    return path;
}

// Builds `files` into `index_dir` on a runtime of `workers`; `configure`
// sets the rest of the batch config.
template <class Configure>
dftracer::utils::trace::index::build::IndexBuildBatchResult run_batch_build(
    std::size_t workers, dftracer::utils::dstd::StringView name,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::Path> files,
    dftracer::utils::dstd::PathView index_dir, Configure&& configure) {
    dftracer::utils::trace::index::build::IndexBuildBatchResult result;
    dftracer::utils::Runtime rt(workers);
    auto task = dftracer::utils::coro::with_scope(
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            auto config = dftracer::utils::dstd::make_shared<
                dftracer::utils::trace::index::build::IndexBuildBatchConfig>();
            for (const auto& file : files)
                config->file_paths.emplace_back(file);
            config->index_dir = dftracer::utils::dstd::Path(index_dir);
            configure(*config);
            result = co_await dftracer::utils::trace::index::build::
                BatchBuilder::process(std::move(config));
        });
    dftu_utils_test::ok(rt.submit(std::move(task), name).wait());
    rt.shutdown();
    return result;
}

// The most live bytes `body` holds above what was live when it started.
template <class Body>
std::size_t peak_live_above_start(Body&& body) {
    std::atomic<bool> done{false};
    std::atomic<std::size_t> peak{0};
    const std::size_t base =
        dftracer::utils::memory::detail::Manager::get().stats().live;
    dftracer::utils::dstd::Thread sampler([&] {
        while (!done.load(std::memory_order_relaxed)) {
            const auto live =
                dftracer::utils::memory::detail::Manager::get().stats().live;
            auto seen = peak.load(std::memory_order_relaxed);
            while (live > seen && !peak.compare_exchange_weak(
                                      seen, live, std::memory_order_relaxed)) {
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    body();
    done.store(true);
    sampler.join();
    const auto top = peak.load();
    return top > base ? top - base : 0;
}

// Indexes the one `file` into `index_dir` on four workers; a nonzero
// `checkpoint_size` overrides the default.
inline dftracer::utils::trace::index::build::IndexBuildBatchResult
build_one_file(dftracer::utils::dstd::StringView name,
               dftracer::utils::dstd::PathView file,
               dftracer::utils::dstd::PathView index_dir,
               std::size_t checkpoint_size = 0) {
    const dftracer::utils::dstd::Path files[] = {
        dftracer::utils::dstd::Path(file)};
    const auto result = run_batch_build(
        4, name, files, index_dir,
        [&](dftracer::utils::trace::index::build::IndexBuildBatchConfig&
                config) {
            config.parallelism = 4;
            if (checkpoint_size > 0) config.checkpoint_size = checkpoint_size;
        });
    REQUIRE(result.indexed == 1);
    return result;
}

}  // namespace build_batch_helpers

#endif
