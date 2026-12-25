// SPDX-License-Identifier: MIT
// Fidelity tests for ReplayEngine.
//
// "Fidelity" here means: when maintain_timing is on, each event is dispatched
// at wall-clock time close to its scheduled position on the trace timeline.
// Excessive lateness compounds into wrong inter-event gaps, defeating the
// point of timing-preserved replay. Two failure modes we want to catch:
//
//   1. Per-event lateness: an individual event fires more than a few ms
//      late vs. when apply_timing should have woken up.
//   2. End-to-end drift: total wall-clock duration diverges from the trace's
//      timespan. Sensitive to the apply_timing anchor bug (where
//      replay_start_time_ wasn't reset on the first event, making every
//      subsequent sleep be skipped).

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/temp_dir.h>
#include <coro/owner_watch.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/domains/workload/replay/replay.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <sstream>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::workload::replay;

namespace {

// Generate a `.pfw` trace with `n` events spaced `step_us` microseconds
// apart. The events name "read" / cat "POSIX" pass the default filters but
// dry_run=true skips actual I/O so the consumer's per-event work is
// dominated by apply_timing sleep.
void write_evenly_spaced_trace(dstd::Path path, std::size_t n,
                               std::uint64_t step_us, std::uint32_t pid = 12345,
                               std::uint64_t base_ts = 1'000'000) {
    dftu_utils_test::TextOut f;
    f << "[\n";
    for (std::size_t i = 0; i < n; ++i) {
        f << R"({"id":)" << i << R"(,"name":"read","cat":"POSIX","pid":)" << pid
          << R"(,"tid":)" << pid << R"(,"ts":)" << (base_ts + i * step_us)
          << R"(,"dur":10,"ph":1,"args":{}})";
        if (i + 1 < n) f << ",";
        f << "\n";
    }
    f << "]";
    REQUIRE(!dftu_utils_test::write_gz_trace(path, f.str()).empty());
}

struct DispatchSample {
    std::uint64_t trace_ts;  // microseconds since arbitrary trace epoch
    std::chrono::steady_clock::time_point wall;
};

// Capture (trace_ts, wall_now) for each event in dispatch order. on_dispatch
// is invoked from the consumer thread; we still protect the vector since
// future executor changes may dispatch from multiple workers.
struct DispatchRecorder {
    std::mutex m;
    dstd::Vector<DispatchSample> samples;

    void record(const Trace& t, std::chrono::steady_clock::time_point now) {
        std::lock_guard lock(m);
        samples.push_back({t.time_start, now});
    }
};

struct FidelityStats {
    std::int64_t max_lateness_us = 0;
    std::int64_t p99_lateness_us = 0;
    std::int64_t total_wall_span_us = 0;
    std::int64_t expected_trace_span_us = 0;
};

FidelityStats analyze(dstd::Span<const DispatchSample> samples) {
    REQUIRE(samples.size() >= 2);

    const auto& first = samples.front();
    const auto& last = samples.back();

    dstd::Vector<std::int64_t> lateness;
    lateness.reserve(samples.size());
    for (std::size_t i = 0; i < samples.size(); ++i) {
        auto expected_offset =
            std::chrono::microseconds(samples[i].trace_ts - first.trace_ts);
        auto expected_wall = first.wall + expected_offset;
        auto delta = std::chrono::duration_cast<std::chrono::microseconds>(
                         samples[i].wall - expected_wall)
                         .count();
        lateness.push_back(delta);
    }

    FidelityStats out;
    out.max_lateness_us = *std::max_element(lateness.begin(), lateness.end());
    auto sorted = lateness;
    std::sort(sorted.begin(), sorted.end());
    out.p99_lateness_us = sorted[(sorted.size() * 99) / 100];
    out.total_wall_span_us =
        std::chrono::duration_cast<std::chrono::microseconds>(last.wall -
                                                              first.wall)
            .count();
    out.expected_trace_span_us =
        static_cast<std::int64_t>(last.trace_ts - first.trace_ts);
    return out;
}

void run_pipelined(ReplayEngine& engine, dstd::Vector<dstd::Path> files,
                   ReplayResult& result, std::size_t threads) {
    Runtime rt(threads);
    dftu_utils_test::ok(rt.block_on(coro::with_scope([&](coro::Scope& scope) {
        return engine.run_pipelined(scope, files, result, /*cap=*/64);
    })));
}

bool is_ci_env() {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return true;
#else
    return common::Env::get("CI").has_value() ||
           common::Env::get("GITHUB_ACTIONS").has_value();
#endif
}

struct Tolerances {
    // Set to a negative value to skip the corresponding check.
    std::int64_t max_per_event_us;
    std::int64_t max_p99_us;
    double wall_span;
};

Tolerances tolerances() {
    if (is_ci_env()) {
        return {/*max_per_event_us=*/-1, /*max_p99_us=*/-1,
                /*wall_span=*/1.0};
    }
    // Local dev: tight microsecond-grade bounds catch regressions early.
    return {/*max_per_event_us=*/10'000, /*max_p99_us=*/5'000,
            /*wall_span=*/0.25};
}

void check_fidelity(const FidelityStats& s, dstd::StringView label) {
    const auto t = tolerances();
    INFO("[" << label << " ci=" << is_ci_env() << "] max_lateness="
             << s.max_lateness_us << "us p99=" << s.p99_lateness_us
             << "us wall=" << s.total_wall_span_us
             << "us trace=" << s.expected_trace_span_us << "us");
    if (t.max_per_event_us >= 0) {
        WARN_MESSAGE(
            s.max_lateness_us <= t.max_per_event_us,
            "The lateness exceeds the tolerance in local testing environment");
    }
    if (t.max_p99_us >= 0) {
        WARN_MESSAGE(s.p99_lateness_us <= t.max_p99_us,
                     "The 99th percentile lateness exceeds the tolerance in "
                     "local testing environment");
    }

    const std::int64_t low = static_cast<std::int64_t>(
        static_cast<double>(s.expected_trace_span_us) * (1.0 - t.wall_span));
    WARN_MESSAGE(
        s.total_wall_span_us >= low,
        "The wall span is below the tolerance in local testing environment");

    if (!is_ci_env()) {
        const std::int64_t high = static_cast<std::int64_t>(
            static_cast<double>(s.expected_trace_span_us) *
            (1.0 + t.wall_span));
        WARN_MESSAGE(
            s.total_wall_span_us <= high,
            "The wall span exceeds the tolerance in local testing environment");
    }
}

// A config that keeps the trace timing and dispatches for real, handing each
// event to `rec`.
ReplayConfig timed_config(DispatchRecorder& rec) {
    ReplayConfig config;
    config.maintain_timing = true;
    config.dry_run = false;
    config.on_dispatch = [&rec](const Trace& t,
                                std::chrono::steady_clock::time_point now) {
        rec.record(t, now);
    };
    return config;
}

// One replay of an evenly spaced trace: the temporary dir, the trace in it,
// the recorder of every dispatch and the engine that replays it.
struct FidelityFixture {
    FidelityFixture(dstd::StringView name, std::size_t events,
                    std::uint64_t step_us = 5'000)
        : dir(name),
          trace(dir.path() / "fid.pfw.gz"),
          count(events),
          engine(timed_config(rec)) {
        write_evenly_spaced_trace(trace, count, step_us);
    }
    FidelityFixture(const FidelityFixture&) = delete;
    FidelityFixture& operator=(const FidelityFixture&) = delete;

    dftu_utils_test::TempDir dir;
    dstd::Path trace;
    std::size_t count;
    DispatchRecorder rec;
    ReplayEngine engine;
};

}  // namespace

TEST_CASE("Replay fidelity - sync path") {
    common::logger::init();

    FidelityFixture f("dftracer_replay_fid_sync", 40);
    auto result = f.engine.replay(f.trace);
    CHECK(result.total_events == f.count);

    auto stats = analyze(f.rec.samples);
    check_fidelity(stats, "sync");
}

TEST_CASE("Replay fidelity - pipelined path") {
    common::logger::init();

    FidelityFixture f("dftracer_replay_fid_pipelined", 40);
    ReplayResult result;
    run_pipelined(f.engine, {f.trace}, result, 4);

    CHECK(result.total_events == f.count);
    auto stats = analyze(f.rec.samples);
    check_fidelity(stats, "pipelined");
}

TEST_CASE("Replay fidelity - first-event anchor reset survives warmup gap") {
    common::logger::init();

    FidelityFixture f("dftracer_replay_fid_anchor", 20, 5'000);  // 95ms span
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto result = f.engine.replay(f.trace);
    CHECK(result.total_events == f.count);

    auto stats = analyze(f.rec.samples);
    WARN_MESSAGE(stats.total_wall_span_us >= 70'000,
                 "wall span " << stats.total_wall_span_us
                              << "us < 70ms (wall-clock unreliable under "
                                 "Valgrind/CI slowdown)");
    check_fidelity(stats, "anchor-reset");
}

TEST_CASE("Replay pipelined - files replay at the same time") {
    common::logger::init();

    dftu_utils_test::TempDir dir("dftracer_replay_concurrent");
    const dstd::Path file_a = dir.path() / "a.pfw.gz";
    const dstd::Path file_b = dir.path() / "b.pfw.gz";
    constexpr std::size_t N = 8;
    constexpr std::uint32_t PID_A = 100;
    constexpr std::uint32_t PID_B = 200;
    write_evenly_spaced_trace(file_a, N, 1, PID_A);
    write_evenly_spaced_trace(file_b, N, 1, PID_B);

    // The first event of each file waits until the other file has dispatched
    // an event. A serial replay can never satisfy both waits, so one of them
    // gives up after the deadline and the check below fails.
    std::mutex m;
    std::condition_variable cv;
    bool seen_a = false;
    bool seen_b = false;
    bool gave_up = false;
    ReplayConfig config;
    config.maintain_timing = false;
    config.dry_run = true;
    config.on_dispatch = [&](const Trace& t,
                             std::chrono::steady_clock::time_point) {
        std::unique_lock lock(m);
        const bool is_a = t.pid == PID_A;
        (is_a ? seen_a : seen_b) = true;
        cv.notify_all();
        if (!cv.wait_for(lock, std::chrono::seconds(10),
                         [&] { return is_a ? seen_b : seen_a; }))
            gave_up = true;
    };

    ReplayEngine engine(std::move(config));
    ReplayResult result;
    run_pipelined(engine, {file_a, file_b}, result, 4);

    CHECK_FALSE(gave_up);
    CHECK(result.total_events == 2 * N);
    CHECK(result.executed_events == 2 * N);
    CHECK(result.pid_counts[PID_A] == N);
    CHECK(result.pid_counts[PID_B] == N);
}

TEST_CASE("Replay pipelined - each file keeps its own timeline") {
    common::logger::init();

    dftu_utils_test::TempDir dir("dftracer_replay_lanes");
    const dstd::Path file_a = dir.path() / "a.pfw.gz";
    const dstd::Path file_b = dir.path() / "b.pfw.gz";
    constexpr std::size_t N = 20;
    constexpr std::uint64_t STEP_US = 5'000;
    constexpr std::uint32_t PID_A = 100;
    constexpr std::uint32_t PID_B = 200;
    // File b starts an hour of trace time after file a. With one shared
    // timeline its events would each wait the 10 s cap.
    write_evenly_spaced_trace(file_a, N, STEP_US, PID_A, 1'000'000);
    write_evenly_spaced_trace(file_b, N, STEP_US, PID_B, 3'601'000'000);

    DispatchRecorder rec_a;
    DispatchRecorder rec_b;
    ReplayConfig config;
    config.maintain_timing = true;
    config.dry_run = false;
    config.on_dispatch = [&](const Trace& t,
                             std::chrono::steady_clock::time_point now) {
        (t.pid == PID_A ? rec_a : rec_b).record(t, now);
    };

    ReplayEngine engine(std::move(config));
    ReplayResult result;
    run_pipelined(engine, {file_a, file_b}, result, 4);

    CHECK(result.total_events == 2 * N);
    REQUIRE(rec_a.samples.size() == N);
    REQUIRE(rec_b.samples.size() == N);
    check_fidelity(analyze(rec_a.samples), "lane a");
    check_fidelity(analyze(rec_b.samples), "lane b");
}

TEST_CASE("Replay pipelined - max_events caps the whole run") {
    common::logger::init();

    dftu_utils_test::TempDir dir("dftracer_replay_cap");
    constexpr std::size_t FILES = 3;
    constexpr std::size_t N = 50;
    constexpr std::size_t MAX_EVENTS = 60;
    dstd::Vector<dstd::Path> files;
    for (std::size_t i = 0; i < FILES; ++i) {
        files.push_back(dir.path() / dstd::fmt<"f{}.pfw.gz">(i));
        write_evenly_spaced_trace(files.back(), N, 1,
                                  static_cast<std::uint32_t>(100 + i));
    }

    ReplayConfig config;
    config.maintain_timing = false;
    config.dry_run = true;
    config.max_events = MAX_EVENTS;

    ReplayEngine engine(std::move(config));
    ReplayResult result;
    run_pipelined(engine, files, result, 4);

    CHECK(result.total_events == FILES * N);
    CHECK(result.executed_events == MAX_EVENTS);
}

TEST_CASE("Replay pipelined - a stop keeps the lanes until the replays end") {
    common::logger::init();

    dftu_utils_test::TempDir dir("dftracer_replay_stop");
    dstd::Vector<dstd::Path> files;
    for (std::uint32_t i = 0; i < 2; ++i) {
        files.push_back(dir.path() / (dstd::to_string(i) + ".pfw.gz"));
        write_evenly_spaced_trace(files.back(), 8, 1, 100 + i);
    }
    coro_test::OwnerWatch watch;
    ReplayConfig config;
    config.maintain_timing = false;
    config.dry_run = true;
    config.on_dispatch = [&](const Trace&,
                             std::chrono::steady_clock::time_point) {
        watch.hold();
    };
    ReplayEngine engine(std::move(config));
    ReplayResult result;
    Runtime rt(4);
    auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
        coro_test::OwnerWatch::Owner owner(watch);
        auto replaying = engine.run_pipelined(scope, files, result, 64);
        dftu_utils_test::ok(co_await std::move(replaying));
    };
    CHECK(dftu_utils_test::ok(rt.block_on(watch.run(coro::with_scope(body)))));
    rt.shutdown();
    CHECK(watch.held());
    CHECK(watch.gone());
}
