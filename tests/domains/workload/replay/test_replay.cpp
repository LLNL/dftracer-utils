// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/workload/replay/replay.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <domains/workload/replay/gz_trace_writer.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <chrono>
#include <sstream>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::workload::replay;

namespace {

// Every replay below starts from this config: dftracer mode on, timing not
// maintained. `tweak` then sets the one option the subcase is about.
template <typename Tweak>
ReplayConfig tuned_config(Tweak tweak) {
    ReplayConfig config;
    config.dftracer_mode = true;
    config.maintain_timing = false;
    tweak(config);
    return config;
}

// Replay `path` once with `tweak` applied to the defaults above.
template <typename Tweak>
ReplayResult replay_with(dstd::PathView path, Tweak tweak) {
    ReplayEngine engine(tuned_config(tweak));
    return engine.replay(path);
}

// The one line a subcase prints: how much of the trace it replayed.
void report_run(dstd::StringView label, const ReplayResult& result) {
    std::cout << label << ": " << result.executed_events << "/"
              << result.total_events << " executed, " << result.filtered_events
              << " filtered" << std::endl;
}

enum class ReplayEntry { Directory, CallTree };

// Replay `path` once, timed, with `tweak` on top of the defaults; `entry` picks
// how the case reads it.
template <typename Tweak>
ReplayResult replay_timed(dstd::PathView path, ReplayEntry entry, Tweak tweak,
                          std::chrono::microseconds& elapsed) {
    ReplayConfig config = tuned_config(tweak);
    ReplayEngine engine(std::move(config));
    const auto start = dstd::steady_now();
    ReplayResult result = entry == ReplayEntry::CallTree
                              ? engine.replay_with_call_tree(path)
                              : engine.replay(path);
    elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        dstd::steady_now() - start);
    return result;
}

// The trace `events` written to `path`, replayed with `tweak` applied.
template <std::size_t N, typename Tweak>
ReplayResult replay_events(dstd::PathView path,
                           const dftu_utils_test::ReplayEvent (&events)[N],
                           Tweak tweak) {
    dftu_utils_test::write_replay_trace(path, events);
    return replay_with(path, tweak);
}

template <typename Tweak>
ReplayResult replay_events(
    dstd::PathView path, dstd::Span<const dftu_utils_test::ReplayEvent> events,
    Tweak tweak) {
    dftu_utils_test::write_replay_trace(path, events, true);
    return replay_with(path, tweak);
}

// `count` read events, one millisecond apart.
dstd::Vector<dftu_utils_test::ReplayEvent> reads(int count) {
    dstd::Vector<dftu_utils_test::ReplayEvent> events;
    for (int i = 0; i < count; ++i) {
        events.push_back({i, "read", "POSIX", 1000000L + i * 1000L, 100, "{}"});
    }
    return events;
}

// The result of one timed replay and the whole milliseconds it took.
struct TimedReplay {
    ReplayResult result;
    std::chrono::milliseconds elapsed;
};

template <typename Tweak>
TimedReplay replay_timed_ms(dstd::PathView path, ReplayEntry entry,
                            Tweak tweak) {
    std::chrono::microseconds elapsed;
    ReplayResult result = replay_timed(path, entry, tweak, elapsed);
    return TimedReplay{
        std::move(result),
        std::chrono::duration_cast<std::chrono::milliseconds>(elapsed)};
}

// The fast-mode timed replay of the real trace at `path`, or nothing when this
// checkout has no trace_short data for it.
dstd::Optional<TimedReplay> fast_real_replay(dstd::PathView path,
                                             ReplayEntry entry,
                                             bool path_is_directory) {
    const bool present = path_is_directory
                             ? dstd::fs::is_directory(path).value()
                             : dstd::fs::exists(path).value();
    if (!present) return dstd::nullopt;
    return replay_timed_ms(path, entry, [entry](ReplayConfig& config) {
        config.no_sleep = true;
        if (entry == ReplayEntry::CallTree) {
            config.use_call_tree = true;
            config.hierarchical_replay = false;
        }
    });
}

}  // namespace

TEST_CASE("DFTracer Replay - Basic functionality") {
    dftracer::utils::common::logger::init();

    // Create a temporary trace file with sample data
    dstd::Path temp_dir =
        dftu_utils_test::make_unique_test_path("dftracer_replay_test");
    REQUIRE(dstd::fs::create_directories(temp_dir).has_value());

    dstd::Path trace_file = temp_dir / "test_trace.pfw.gz";

    SUBCASE("Create sample trace file") {
        // Sample trace entries based on the DFTracer format
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "opendir", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","level":1})"},
            {2, "read", "POSIX", 1002000, 2500,
             R"({"fhash":"def456","size":1024,"level":1})"},
            {3, "write", "POSIX", 1005000, 3000,
             R"({"fhash":"ghi789","size":2048,"level":1})"},
            {4, "fopen", "STDIO", 1009000, 500,
             R"({"fhash":"jkl012","level":1})"}};
        REQUIRE(dftu_utils_test::write_replay_trace(trace_file, events));

        REQUIRE(dstd::fs::exists(trace_file).value());
    }

    SUBCASE("Test DFTracer sleep-based replay mode") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","size":1024})"},
            {2, "write", "POSIX", 1002000, 2500,
             R"({"fhash":"def456","size":2048})"}};
        dftu_utils_test::write_replay_trace(trace_file, events);

        std::chrono::microseconds duration;
        ReplayResult result = replay_timed(
            trace_file, ReplayEntry::Directory, [](ReplayConfig&) {}, duration);

        CHECK(result.total_events > 0);
        CHECK(result.executed_events > 0);
        CHECK(result.failed_events == 0);
        CHECK(result.executed_events == result.total_events);

        std::cout << "Processed " << result.total_events << " events in "
                  << duration.count() << " microseconds" << std::endl;
    }

    SUBCASE("Test dry run mode") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","size":1024})"}};
        ReplayResult result =
            replay_events(trace_file, events, [](ReplayConfig& config) {
                config.dftracer_mode = false;
                config.dry_run = true;
            });

        CHECK(result.total_events > 0);
        CHECK(result.executed_events > 0);
        CHECK(result.failed_events == 0);

        report_run("Dry run", result);
    }

    SUBCASE("Test filter by category") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500, "{}"},
            {2, "fopen", "STDIO", 1002000, 500, "{}"},
            {3, "write", "POSIX", 1003000, 2000, "{}"}};
        ReplayResult result =
            replay_events(trace_file, events, [](ReplayConfig& config) {
                config.filter_categories.insert("POSIX");
            });

        CHECK(result.total_events == 3);
        CHECK(result.executed_events == 2);  // Only POSIX events
        CHECK(result.filtered_events == 1);  // STDIO event filtered

        report_run("Category filter", result);
    }

    SUBCASE("Test filter by function") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500, "{}"},
            {2, "write", "POSIX", 1002000, 2500, "{}"},
            {3, "open", "POSIX", 1005000, 500, "{}"}};
        ReplayResult result =
            replay_events(trace_file, events, [](ReplayConfig& config) {
                config.filter_functions.insert("read");
                config.filter_functions.insert("write");
            });

        CHECK(result.total_events == 3);
        CHECK(result.executed_events == 2);  // Only read and write
        CHECK(result.filtered_events == 1);  // open filtered

        report_run("Function filter", result);
    }

    SUBCASE("Test max events limit") {
        const dstd::Vector<dftu_utils_test::ReplayEvent> events = reads(10);
        ReplayResult result =
            replay_events(trace_file, events,
                          [](ReplayConfig& config) { config.max_events = 5; });

        CHECK(result.executed_events <= 5);

        report_run("Max events limit", result);
    }

    SUBCASE("Test sampling") {
        const dstd::Vector<dftu_utils_test::ReplayEvent> events = reads(100);
        ReplayResult result =
            replay_events(trace_file, events, [](ReplayConfig& config) {
                config.sampling_rate = 0.5;  // 50% sampling
                config.sample_deterministic = true;
            });

        // With 50% sampling, we expect roughly half the events
        // Allow some variance
        CHECK(result.executed_events > 30);
        CHECK(result.executed_events < 70);

        report_run("Sampling (50%)", result);
    }

    // Cleanup
    dstd::fs::remove_all(temp_dir).discard();
}

TEST_CASE("DFTracer Replay - Trace structure") {
    dftracer::utils::common::logger::init();

    SUBCASE("Test Trace struct defaults") {
        Trace trace;

        CHECK(trace.pid == 0);
        CHECK(trace.tid == 0);
        CHECK(trace.time_start == 0);
        CHECK(trace.duration == 0.0);
        CHECK(trace.size == -1);
        CHECK(trace.offset == -1);
        CHECK(trace.is_valid == false);
        CHECK(trace.type == TraceType::Regular);
        CHECK(trace.is_metadata() == false);
    }

    SUBCASE("Test Trace helpers") {
        Trace trace;
        trace.time_start = 1000000;
        trace.duration = 500.0;
        trace.time_end = 1000500;
        trace.size = 1024;

        CHECK(trace.has_size() == true);
        CHECK(trace.has_offset() == false);
        CHECK(trace.has_valid_timing() == true);
        CHECK(trace.end_time() == 1000500);
    }
}

TEST_CASE("DFTracer Replay - ReplayResult statistics") {
    dftracer::utils::common::logger::init();

    SUBCASE("Test result aggregation") {
        ReplayResult result;
        result.total_events = 100;
        result.executed_events = 80;
        result.filtered_events = 15;
        result.failed_events = 5;
        result.function_counts["read"] = 50;
        result.function_counts["write"] = 30;
        result.category_counts["POSIX"] = 80;
        result.total_bytes_read = 1024 * 1024;
        result.total_bytes_written = 512 * 1024;

        // Test print_summary doesn't crash
        result.print_summary();
    }
}

TEST_CASE("DFTracer Replay - Real trace files") {
    dftracer::utils::common::logger::init();

    // Test with real traces from trace_short directory
    dstd::String trace_dir = "trace_short/bert_v100-1.pfw";

    SUBCASE("Test with bert trace file") {
        const dstd::Optional<TimedReplay> replay =
            fast_real_replay(trace_dir, ReplayEntry::Directory, false);
        if (!replay.has_value()) {
            MESSAGE("Skipping real trace test - file not found: ", trace_dir);
            return;
        }
        const ReplayResult& result = replay->result;
        const auto duration = replay->elapsed;

        CHECK(result.total_events > 0);

        std::cout << "Processed " << result.total_events
                  << " events from bert trace in " << duration.count() << " ms"
                  << std::endl;
        std::cout << "Executed: " << result.executed_events
                  << ", Failed: " << result.failed_events << std::endl;
    }
}

TEST_CASE("DFTracer Replay - unreadable trace directory is an error") {
    ReplayConfig config;
    config.no_sleep = true;
    config.use_call_tree = true;
    ReplayEngine engine(std::move(config));
    ReplayResult result =
        engine.replay_with_call_tree("/nonexistent/dftracer_replay_dir");
    REQUIRE(result.error_messages.size() == 1);
    CHECK(result.error_messages[0].find("Cannot list trace directory") !=
          dstd::String::npos);
}

TEST_CASE("DFTracer Replay - Call tree integration") {
    dftracer::utils::common::logger::init();

    // Test with trace_short/cosmoflow_h100/nodes-1 directory
    dstd::String trace_dir = "trace_short/cosmoflow_h100/nodes-1";

    SUBCASE("Test call tree replay") {
        const dstd::Optional<TimedReplay> replay =
            fast_real_replay(trace_dir, ReplayEntry::CallTree, true);
        if (!replay.has_value()) {
            MESSAGE("Skipping call tree test - directory not found: ",
                    trace_dir);
            return;
        }
        const ReplayResult& result = replay->result;
        const auto duration = replay->elapsed;

        CHECK(result.total_events > 0);
        CHECK(result.total_nodes > 0);

        std::cout << "Call tree replay: " << result.total_nodes << " nodes, "
                  << result.executed_events << " executed in "
                  << duration.count() << " ms" << std::endl;
    }
}

namespace {

dftracer::utils::coro::CoroTask<dstd::Vector<Trace>> streamed_traces(
    ReplayEngine& engine, dstd::Path file) {
    dstd::Vector<Trace> out;
    auto gen = engine.stream_traces(std::move(file));
    for (;;) {
        auto opt = co_await gen.next();
        if (!opt || !*opt) break;
        out.push_back(**opt);
    }
    co_return out;
}

}  // namespace

TEST_CASE("DFTracer Replay - a field is read by its unescaped name") {
    // Each escaped name comes before a plain one of the same name, and the
    // first member of a name is the one an event takes.
    const dstd::Path dir = dftu_utils_test::make_unique_test_path("replay_esc");
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    const dstd::Path gz = dir / "trace.pfw.gz";
    dftu_utils_test::write_gz_trace(
        gz,
        "{\"id\":0,\"n\\u0061me\":\"read\",\"name\":\"x\",\"cat\":\"POSIX\","
        "\"p\\u0069d\":7,\"pid\":8,\"tid\":1,\"\\u0074s\":100,\"ts\":200,"
        "\"d\\u0075r\":5,\"dur\":6,\"ph\":\"X\",\"args\":{\"si\\u007ae\":3}}"
        "\n");
    for (bool indexed : {false, true}) {
        CAPTURE(indexed);
        if (indexed) REQUIRE(dftu_utils_test::build_index(gz));
        ReplayEngine engine(tuned_config([](ReplayConfig&) {}));
        const dstd::Vector<Trace> traces =
            dftu_utils_test::ok(streamed_traces(engine, gz).get());
        REQUIRE(traces.size() == 1);
        CHECK(traces[0].func_name == "read");
        CHECK(traces[0].pid == 7);
        CHECK(traces[0].time_start == 100);
        CHECK(traces[0].duration == 5.0);
        CHECK(traces[0].size == 3);
    }
}
