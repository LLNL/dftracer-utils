// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <runtime/cap_wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>
#include <trace/index/trace_index_helpers.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

// `events` events over small gzip members. Each event carries a few of
// `paths` distinct args keys (numbers and strings), names from a small set,
// and a time jump halfway, so chunks differ in every kind.
dstd::Path write_trace(dstd::PathView dir, dstd::StringView name, int events,
                       int paths, std::size_t member_bytes = 16 * 1024) {
    dstd::String out;
    out += "[\n";
    std::uint64_t ts = 1000000;
    for (int i = 0; i < events; ++i) {
        ts += 7 + static_cast<std::uint64_t>(i % 13);
        if (i == events / 2) ts += 500000;
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op{}\",\"cat\":\"C{}\",\"pid\":{},\"tid\":{}"
            ",\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{">(
            out, i, (i / 50) % 7, i % 3, 1 + i % 4, 10 + i % 4, ts, 5 + i % 97);
        for (int k = 0; k < 3; ++k) {
            const int p = (i * 7 + k * 131) % paths;
            if (k) out += ",";
            dstd::fmt_append<"\"k{}\":">(out, p);
            if (p % 2)
                dstd::fmt_append<"{}">(out, i % 50);
            else
                dstd::fmt_append<"\"v{}\"">(out, i % 11);
        }
        out += "}}\n";
    }
    out += "]\n";
    return trace_index_helpers::write_multimember_gz(
        dir, dstd::String(name) + ".pfw", out, member_bytes);
}

trace::index::build::IndexBuildBatchResult run_build(
    dstd::Vector<dstd::Path> files, dstd::PathView index_dir,
    std::uint64_t memory_budget, std::size_t path_budget = 0,
    std::size_t parallelism = 4) {
    const auto out = build_batch_helpers::run_batch_build(
        4, "test-build-memory", files, index_dir,
        [&](trace::index::build::IndexBuildBatchConfig& config) {
            config.parallelism = parallelism;
            config.memory_budget = memory_budget;
            config.bloom_config.path_budget = path_budget;
        });
    for (const auto& file : out.results)
        if (!file.success) MESSAGE("build failed: " << file.error_message);
    return out;
}

// Every live record of every family, in order.
dstd::Vector<dftu_utils_test::IndexRecord> contents(dstd::PathView index_path) {
    return dftu_utils_test::dump_index(index_path);
}

dstd::Path index_of(dstd::PathView trace, dstd::PathView dir) {
    return trace::internal::determine_index_path(trace, dir);
}

constexpr std::uint64_t MIB = std::uint64_t{1} << 20;

struct Budget {
    explicit Budget(std::size_t bytes) {
        memory::Config c;
        c.budget = bytes;
        memory::configure(c);
    }
    ~Budget() { memory::configure(memory::Config{}); }
};

// Fails when anything else is reserved and posts the shortfall to the holders.
memory::Status ask_for_budget() {
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("ask");
    REQUIRE(pool);
    return memory::detail::PoolAccess::reserve(
               *pool, memory::detail::Manager::get().budget())
        .status();
}

#if DFTRACER_UTILS_TEST_PROBES
// Publishes another build's bloom copy of `trace` once, right after the first
// spilled run of a build of it staged.
struct PublishAtRun {
    static inline dstd::Path trace;
    static inline dstd::Path index_path;
    static inline std::atomic<int> fired{0};

    static void probe(dstd::StringView) {
        if (fired.fetch_add(1) != 0) return;
        // The commit blocks on the runtime, so it runs off its workers.
        dstd::Thread publisher([] {
            auto opened = dftu_utils_test::open_test_index(index_path);
            auto build = dftu_utils_test::index_take(opened.build(
                dftu_utils_test::index_key(trace), SourceStat{1, 2, 3}));
            put_path(build, trace::index::store::IndexExtension::Bloom,
                     "other.path");
            build.finish(trace::index::store::IndexExtension::Bloom, 0);
            dftu_utils_test::ok(default_runtime().submit(build.commit()).get());
        });
        publisher.join();
    }
};
#endif

coro::CoroTask<void> admit_one(trace::index::build::FileAdmission* admission,
                               std::uint64_t plaintext,
                               std::atomic<int>* admitted) {
    auto ticket = co_await admission->admit(plaintext);
    admitted->store(ticket ? 1 : -1, std::memory_order_release);
}

}  // namespace

TEST_SUITE("IndexBuildMemory") {
    TEST_CASE("a file waits for a full cap and small-block frees admit it") {
        Runtime rt(2);
        cap_wait::StepThread holder;
        cap_wait::Blocks blocks;
        holder.run([&] { blocks.add(20 * cap_wait::KIB, 4 * cap_wait::KIB); });
        trace::index::build::FileAdmission admission(512 * MIB, 2, 0, 1);
        const std::uint64_t want =
            trace::index::build::FileAdmission::estimate(MIB).total;
        REQUIRE(want > MIB);
        REQUIRE(want < 64 * MIB);
        std::atomic<int> admitted{0};
        TaskHandle task;
        {
            cap_wait::CapRoom cap(MIB);
            task = rt.submit(admit_one(&admission, MIB, &admitted));
            CHECK(cap_wait::until(
                [] { return memory::detail::cap_wait_parked(); }));
            CHECK(admitted.load() == 0);
            holder.run([&] { blocks.free_all(); });
            CHECK(cap_wait::until([&] { return admitted.load() != 0; },
                                  std::chrono::seconds(10)));
            CHECK(admitted.load() == 1);
        }
        dftu_utils_test::ok(task.get());
    }

    TEST_CASE("files are admitted by the bytes they hold, not one per worker") {
        dftu_utils_test::TestEnvironment env(10);
        // Sinks of 32 MiB leave the tight budget room for fewer files than
        // workers.
        struct SinkLimit {
            std::size_t previous =
                trace::index::build::g_max_sink_bytes.exchange(std::size_t{32}
                                                               << 20);
            ~SinkLimit() {
                trace::index::build::g_max_sink_bytes.store(previous);
            }
        } sink_limit;
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < 4; ++i)
            files.push_back(
                write_trace(env.dir(), "t" + dstd::to_string(i), 2000, 20));
        constexpr std::size_t WORKERS = 4;
        constexpr std::uint64_t HELD_QUANTUM = MIB;
        const std::uint64_t held =
            (trace::index::build::FileAdmission::estimate(
                 trace::index::build::FileAdmission::plaintext_estimate(
                     0, dstd::fs::file_size(files[0]).value()))
                 .total +
             HELD_QUANTUM - 1) /
            HELD_QUANTUM * HELD_QUANTUM;
        const std::uint64_t tight =
            4 * common::constants::file_admission::MIN_SINK_BYTES *
            common::constants::file_admission::SINK_BUDGET_DIVISOR;
        const auto plan = trace::index::build::FileAdmission::plan_sinks(
            tight, WORKERS, trace::index::build::g_max_sink_bytes.load());
        const std::uint64_t room =
            tight - plan.workers * plan.sink_bytes -
            tight / common::constants::file_admission::UNTRACKED_DIVISOR;
        REQUIRE(room / held < WORKERS);
        const auto few = run_build(files, env.dir() / "few", tight);
        const auto many = run_build(files, env.dir() / "many", 32 * tight);
        REQUIRE(few.indexed == 4);
        REQUIRE(many.indexed == 4);
        CHECK(few.failed == 0);
        CHECK(few.metrics.max_files_in_flight >= 1);
        CHECK(few.metrics.max_files_in_flight <=
              std::max<std::uint64_t>(room / held, 1));
        CHECK(many.metrics.max_files_in_flight >= 2);
    }

    TEST_CASE("parsing ahead writes the same index as one parse at a time") {
        dftu_utils_test::TestEnvironment env(10);
        // Small members are one parse piece each; a 6 MB member is several
        // pieces of one checkpoint.
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "small", 6000, 600),
            write_trace(env.dir(), "large", 60000, 600, 6u << 20)};
        for (const auto& file : files) {
            for (std::uint64_t budget :
                 {memory::NO_SPILL_BUDGET, std::uint64_t{64 << 10}}) {
                CAPTURE(file);
                CAPTURE(budget);
                const auto tag = dstd::String(dstd::PathView(file).stem()) +
                                 dstd::to_string(static_cast<int>(
                                     budget == memory::NO_SPILL_BUDGET));
                const auto serial_dir =
                    env.dir() / (dstd::String("serial") + tag);
                const auto ahead_dir =
                    env.dir() / (dstd::String("ahead") + tag);
                const auto serial = run_build({file}, serial_dir, budget, 0, 1);
                const auto ahead = run_build({file}, ahead_dir, budget, 0, 4);
                REQUIRE(serial.indexed == 1);
                REQUIRE(ahead.indexed == 1);
                CHECK(contents(index_of(file, serial_dir)) ==
                      contents(index_of(file, ahead_dir)));
            }
        }
    }

    TEST_CASE("a spill of thousands of chunks writes the same index") {
        // 2 KB members give about 1200 chunks, so the last spill writes them
        // into several runs at once.
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "many", 12000, 600, 2048)};
        const auto big_dir = env.dir() / "big";
        const auto big = run_build(files, big_dir, memory::NO_SPILL_BUDGET);
        REQUIRE(big.indexed == 1);
        const auto expect = contents(index_of(files[0], big_dir));
        REQUIRE_FALSE(expect.empty());
        // A budget far below one file's state is slow, not wrong. The spill
        // share has a floor, so the runs stay few.
        for (std::uint64_t budget : {1 * MIB, 8 * MIB}) {
            CAPTURE(budget);
            const auto dir =
                env.dir() / (dstd::String("small") + dstd::to_string(budget));
            const auto small = run_build(files, dir, budget);
            REQUIRE(small.indexed == 1);
            CHECK(small.failed == 0);
            CHECK(small.metrics.files_spilled == 1);
            CHECK(small.metrics.max_spill_runs >= 1);
            CHECK(small.metrics.max_spill_runs <=
                  common::constants::file_admission::MAX_SPILL_RUNS);
            const auto got = contents(index_of(files[0], dir));
            REQUIRE(got.size() == expect.size());
            CHECK(got == expect);
        }
    }

    TEST_CASE("the size of a spill run grows so the run count stays bounded") {
        constexpr std::uint64_t SHARE = 1 * MIB;
        constexpr std::uint64_t TIER =
            common::constants::file_admission::MAX_SPILL_TIER_BYTES;
        std::uint64_t written = 0;
        std::size_t runs = 0;
        for (; written < TIER; ++runs)
            written += extensions::BloomFold::run_limit(SHARE, runs);
        CHECK(runs <= common::constants::file_admission::MAX_SPILL_RUNS);
        CHECK(extensions::BloomFold::run_limit(SHARE, 0) ==
              common::constants::file_admission::MIN_SPILL_RUN_BYTES);
        CHECK(extensions::BloomFold::run_limit(64 * MIB, 0) == 16 * MIB);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE(
        "a publish between the spilled runs of a rebuild leaves it whole") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "raced", 6000, 12)};
        const auto big_dir = env.dir() / "big";
        const auto small_dir = env.dir() / "small";
        REQUIRE(run_build(files, big_dir, memory::NO_SPILL_BUDGET).indexed ==
                1);
        REQUIRE(run_build(files, small_dir, memory::NO_SPILL_BUDGET).indexed ==
                1);
        PublishAtRun::trace = files[0];
        PublishAtRun::index_path = index_of(files[0], small_dir);
        PublishAtRun::fired = 0;
        extensions::g_bloom_run_staged_probe = &PublishAtRun::probe;
        const auto small = build_batch_helpers::run_batch_build(
            4, "test-build-memory", files, small_dir,
            [](trace::index::build::IndexBuildBatchConfig& config) {
                config.parallelism = 4;
                config.memory_budget = 64 * 1024;
                config.force_rebuild = true;
            });
        extensions::g_bloom_run_staged_probe = nullptr;
        // A run was staged before the other publish.
        REQUIRE(PublishAtRun::fired.load() >= 1);
        REQUIRE(small.indexed == 1);
        CHECK(small.metrics.files_spilled == 1);
        // The build that published last, whole: no path of the other copy
        // and none of its runs missing.
        const auto a = contents(index_of(files[0], big_dir));
        const auto b = contents(index_of(files[0], small_dir));
        CHECK(a.size() == b.size());
        CHECK(a == b);
    }
#endif

    TEST_CASE("a spilled build writes the same index as an unbounded one") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "narrow", 6000, 12),
            write_trace(env.dir(), "wide", 6000, 600)};
        for (std::size_t path_budget : {std::size_t{0}, std::size_t{40}}) {
            CAPTURE(path_budget);
            const auto big_dir = env.dir() / (dstd::String("big") +
                                              dstd::to_string(path_budget));
            const auto small_dir = env.dir() / (dstd::String("small") +
                                                dstd::to_string(path_budget));
            const auto big =
                run_build(files, big_dir, memory::NO_SPILL_BUDGET, path_budget);
            const auto small =
                run_build(files, small_dir, 64 * 1024, path_budget);
            REQUIRE(big.indexed == 2);
            REQUIRE(small.indexed == 2);
            CHECK(big.metrics.files_spilled == 0);
            CHECK(small.metrics.files_spilled == 2);
            const auto a = contents(index_of(files[0], big_dir));
            const auto b = contents(index_of(files[0], small_dir));
            CHECK(a.size() == b.size());
            CHECK(a == b);
            CHECK_FALSE(
                dstd::fs::exists(dftu_utils_test::with_suffix(
                                     index_of(files[0], small_dir), ".spill"))
                    .value());
        }
    }

    TEST_CASE("idle fold buffers are freed when a reservation asks for bytes") {
        Budget budget(64 * MIB);
        trace::index::build::FoldBufferPool buffers;
        dstd::Vector<
            dstd::UniquePtr<trace::index::build::FoldBufferPool::EventBuffer>>
            out;
        for (int b = 0; b < 4; ++b) {
            out.push_back(buffers.take());
            for (int e = 0; e < 1000; ++e) out.back()->append();
        }
        for (auto& b : out) buffers.give(std::move(b));
        REQUIRE(buffers.idle() == 4);

        memory::PoolHandle hold =
            memory::detail::Manager::get().root().child("hold");
        memory::Reservation held =
            memory::detail::PoolAccess::reserve(*hold, 32 * MIB);
        REQUIRE(held);
        const std::uint64_t freed =
            trace::index::build::g_fold_buffers_freed.load();
        CHECK(ask_for_budget() == memory::Status::Pending);
        auto again = buffers.take();
        CHECK(buffers.idle() == 0);
        CHECK(trace::index::build::g_fold_buffers_freed.load() == freed + 4);
        buffers.give(std::move(again));
        CHECK(buffers.idle() == 1);
    }

    TEST_CASE(
        "a build whose fold buffers are asked for writes the same index") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "asked", 60000, 600, 1u << 20)};
        const auto plain_dir = env.dir() / "plain";
        const auto asked_dir = env.dir() / "asked";
        const auto plain = run_build(files, plain_dir, memory::NO_SPILL_BUDGET);
        REQUIRE(plain.indexed == 1);

        Budget budget(64 * MIB);
        memory::PoolHandle hold =
            memory::detail::Manager::get().root().child("hold");
        memory::Reservation held =
            memory::detail::PoolAccess::reserve(*hold, MIB);
        REQUIRE(held);
        const std::uint64_t freed =
            trace::index::build::g_fold_buffers_freed.load();
        std::atomic<bool> done{false};
        dstd::Thread asker([&] {
            while (!done.load(std::memory_order_acquire)) {
                (void)ask_for_budget();
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
        const auto asked = run_build(files, asked_dir, memory::NO_SPILL_BUDGET);
        done.store(true, std::memory_order_release);
        asker.join();
        REQUIRE(asked.indexed == 1);
        CHECK(trace::index::build::g_fold_buffers_freed.load() > freed);
        CHECK(contents(index_of(files[0], plain_dir)) ==
              contents(index_of(files[0], asked_dir)));
    }
}
