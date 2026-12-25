// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/build/index_batch_writer.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <index_test_helpers.h>
#include <runtime/cap_wait.h>
#include <scoped_env.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/agg_rows_helpers.h>
#include <trace/index/build_batch_helpers.h>
#include <trace/index/trace_index_helpers.h>

#include <array>
#include <atomic>
#include <chrono>
#include <limits>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

// `events` events over small gzip members. Each event carries a few of
// `paths` distinct args keys (numbers and strings), names from a small set,
// and a time jump halfway, so chunks differ in every kind.
// `late_keys` events at the end each name an args key no earlier event has.
dstd::Path write_trace(dstd::PathView dir, dstd::StringView name, int events,
                       int paths, std::size_t member_bytes = 16 * 1024,
                       int late_keys = 0) {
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
    for (int k = 0; k < late_keys; ++k) {
        ts += 7;
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op0\",\"cat\":\"C0\",\"pid\":1,"
            "\"tid\":10,\"ph\":1,\"ts\":{},\"dur\":5,\"args\":{\"late{}\":"
            "\"v{}\"}}\n">(out, events + k, ts, k, k);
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

#if DFTRACER_UTILS_TEST_PROBES
// A trace of 100 small lines and one of `line_bytes`.
dstd::Path long_line_trace(dstd::PathView dir, std::size_t line_bytes) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < 100; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op\",\"cat\":\"C0\",\"pid\":1,"
            "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1}\n">(out, i, 1000 + i);
    out +=
        "{\"id\":100,\"name\":\"big\",\"cat\":\"C0\",\"pid\":1,"
        "\"tid\":1,\"ph\":1,\"ts\":2000,\"dur\":1,\"args\":{"
        "\"blob\":\"";
    out.append(line_bytes, 'x');
    out += "\"}}\n]\n";
    return build_batch_helpers::write_fixed_mtime_gz(dir, out);
}
#endif

dstd::Path index_of(dstd::PathView trace, dstd::PathView dir) {
    return trace::internal::determine_index_path(trace, dir);
}

// The catalog entries and the records of the first, a middle and the last
// path each pruning extension indexed.
dstd::Vector<dstd::String> sampled_records(dstd::PathView trace,
                                           dstd::PathView index_path) {
    using trace::index::store::IndexExtension;
    const auto snapshot = dftu_utils_test::index_snapshot(index_path);
    const auto file = dftu_utils_test::require_indexed_file(snapshot, trace);
    dstd::Vector<dstd::String> out;
    auto sample = [](std::size_t n) {
        return dstd::Vector<std::size_t>{0, n / 2, n - 1};
    };
    const auto catalog =
        dftu_utils_test::index_take(trace::index::catalog(snapshot, file));
    if (!catalog.empty())
        for (const std::size_t at : sample(catalog.size()))
            out.push_back(dstd::fmt<"catalog {} {} {} {}">(
                catalog[at].first, static_cast<int>(catalog[at].second.type),
                catalog[at].second.seen, catalog[at].second.count));
    for (auto ext : {IndexExtension::Zonemap, IndexExtension::Bloom,
                     IndexExtension::Counts, IndexExtension::Postings}) {
        const auto paths = dftu_utils_test::index_take(
            trace::index::paths(snapshot, file, ext));
        if (paths.empty()) continue;
        for (const std::size_t at : sample(paths.size())) {
            const dstd::String& path = paths[at];
            out.push_back(dstd::fmt<"{} path {}">(static_cast<int>(ext), path));
            for (auto& [chunk, bytes] : dftu_utils_test::index_take(
                     trace::index::granules(snapshot, file, ext, path)))
                out.push_back(dstd::fmt<"{} {} {} {}">(
                    static_cast<int>(ext), path, chunk,
                    dstd::StringView(bytes.data(), bytes.size())));
            if (auto whole = dftu_utils_test::index_take(
                    trace::index::path_file(snapshot, file, ext, path)))
                out.push_back(dstd::fmt<"{} {} file {}">(static_cast<int>(ext),
                                                         path, *whole));
        }
    }
    return out;
}

constexpr std::uint64_t MIB = std::uint64_t{1} << 20;

using dftu_utils_test::SLOW_BUILD;

// The args keys of a trace of thousands of chunks, whose records are read back
// in full.
constexpr int MANY_PATHS = SLOW_BUILD ? 100 : 600;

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

#if DFTRACER_UTILS_TEST_PROBES
// Files that another build grows and indexes while a build of them is parsed
// and not yet written, once in each of its first `look_count` looks. It reads
// its files in order, so call i of the probe is for file i % 3 in look i / 3.
// Each time asks the pools for more memory than is free.
struct GrowAtWrite {
    static inline dstd::Vector<dstd::Path> files;
    static inline dstd::String tail;
    static inline dstd::Path index_dir;
    static inline int look_count = 0;
    // Whether each file grows once more after the last other build.
    static inline bool should_grow_last = false;
    static inline std::atomic<bool> is_busy{false};
    static inline std::atomic<int> call_count{0};

    ~GrowAtWrite() {
        files = dstd::Vector<dstd::Path>();
        tail = dstd::String();
        index_dir = dstd::Path();
    }

    static void append(const dstd::Path& file, int append_count) {
        REQUIRE(dstd::fs::append_file(file, tail).has_value());
        // The mtime is in the index, so it follows the number of appends.
        build_batch_helpers::set_fixed_mtime(file, append_count);
    }

    static void probe() {
        // The other build calls it too.
        if (is_busy.exchange(true)) return;
        const int call = call_count.fetch_add(1);
        const int look = call / 3;
        if (look < look_count) {
            dstd::Thread([call, look] {
                const dstd::Path& file =
                    files[static_cast<std::size_t>(call % 3)];
                append(file, 2 * look + 1);
                const auto other =
                    run_build({file}, index_dir, memory::NO_SPILL_BUDGET);
                CHECK(other.indexed == 1);
                CHECK(ask_for_budget() != memory::Status::Ok);
                if (look + 1 < look_count || should_grow_last)
                    append(file, 2 * look + 2);
            }).join();
        }
        is_busy = false;
    }

    static trace::index::build::IndexBuildBatchResult run(
        std::uint64_t memory_budget) {
        call_count = 0;
        trace::index::build::g_before_write_probe.store(&probe);
        auto result = run_build(files, index_dir, memory_budget, 0, 1);
        trace::index::build::g_before_write_probe.store(nullptr);
        return result;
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

    // Each event names a string of its own, so the file's string table,
    // which stays for the whole file, grows far past a small budget: the
    // build ends with MemoryBudgetExceeded and publishes nothing of the file.
    TEST_CASE("a file whose state passes its budget ends cleanly") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::String out = "[\n";
        const dstd::String tail(160, 'n');
        for (int i = 0; i < 200000; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"{}{}\",\"cat\":\"C\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1}\n">(out, i, tail, i,
                                                             1000 + i);
        out += "]\n";
        const dstd::Path file = trace_index_helpers::write_multimember_gz(
            env.dir(), "unique.pfw", out, 256 * 1024);
        const auto dir = env.dir() / "small";
        const auto built = run_build({file}, dir, 4 * MIB);
        CHECK(built.indexed == 0);
        CHECK(built.failed == 1);
        REQUIRE(built.results.size() == 1);
        INFO(built.results[0].error_message);
        CHECK(dstd::StringView(built.results[0].error_message)
                  .find("past its budget") != dstd::StringView::npos);
        for (const auto& record : contents(index_of(file, dir))) {
            CAPTURE(record.name);
            for (const char* family : {"bloom", "zonemap", "stats", "agg"})
                CHECK(record.name.find(family) == dstd::String::npos);
        }
    }

    TEST_CASE("a file's value table turns at a share of its cap") {
        using trace::index::build::IndexFoldDriver;
        const std::uint64_t piece = trace::index::build::ParseGate::piece_bytes(
            IndexFoldDriver::PARSE_PIECE_BYTES);
        CHECK(IndexFoldDriver::value_turn_bytes(nullptr) == piece);
        const trace::index::FileCharge small(piece);
        CHECK(IndexFoldDriver::value_turn_bytes(&small) == piece);
        constexpr std::uint64_t CAP = std::uint64_t{1} << 30;
        constexpr std::uint64_t SHARE =
            CAP / common::constants::file_admission::VALUE_TABLE_DIVISOR;
        trace::index::FileCharge big(CAP);
        CHECK(IndexFoldDriver::value_turn_bytes(&big) == SHARE);

        // A file with no spare workers turns at the same share: a table that
        // turns at each piece interns the values of each piece again.
        CHECK_FALSE(IndexFoldDriver::value_turn_due(piece, &big));
        CHECK(IndexFoldDriver::value_turn_due(SHARE, &big));
        // A file that parses one piece at a time turns by a few pieces, and
        // at one piece once its last chunk brought mostly new values.
        constexpr std::uint64_t ALONE =
            common::constants::file_admission::VALUE_TABLE_ALONE_PIECES;
        CHECK(IndexFoldDriver::value_turn_bytes(&big, true) == ALONE * piece);
        CHECK(IndexFoldDriver::value_turn_bytes(&small, true) == piece);
        CHECK(IndexFoldDriver::value_turn_due(ALONE * piece, &big, true));
        CHECK_FALSE(IndexFoldDriver::value_turn_due(piece, &big, true));
        CHECK(IndexFoldDriver::value_turn_due(piece, &big, true, true));
        CHECK_FALSE(IndexFoldDriver::value_turn_due(piece, &big, false, true));
        CHECK_FALSE(
            IndexFoldDriver::value_turn_due(piece - 1, &big, true, true));

        // Past its mark the file turns at one piece.
        big.set_headroom(2 * MIB);
        auto room = big.open(CAP - MIB);
        REQUIRE(room);
        CHECK(big.due());
        CHECK(IndexFoldDriver::value_turn_due(piece, &big));
        CHECK_FALSE(IndexFoldDriver::value_turn_due(piece - 1, &big));
        room->end();
        CHECK_FALSE(big.due());
        CHECK(IndexFoldDriver::value_turn_due(piece, nullptr));
    }

    // Each event names a value of its own. The values go to a table the
    // file lets go of every few chunks, so the file holds the values of a
    // few chunks, not of all, and fits a budget far below their sum.
    TEST_CASE("a file of unique values fits a budget below their sum") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::String out = "[\n";
        const dstd::String pad(120, 'v');
        constexpr int EVENTS = 400000;
        for (int i = 0; i < EVENTS; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1,\"args\":{\"fname\":"
                "\"/d/{}{}\",\"fhash\":\"f{}\",\"hhash\":\"h{}\",\"size\":{}}}"
                "\n">(out, i, 1000 + i, pad, i, i % 5000, i % 3, i % 64);
        out += "]\n";
        const dstd::Path file = trace_index_helpers::write_multimember_gz(
            env.dir(), "values.pfw", out, 256 * 1024);
        constexpr std::uint64_t BUDGET = 32 * MIB;
        // The values alone pass the budget.
        REQUIRE(EVENTS * (pad.size() + 8) > BUDGET);
        const auto big_dir = env.dir() / "big";
        const auto big = run_build({file}, big_dir, memory::NO_SPILL_BUDGET);
        REQUIRE(big.indexed == 1);
        const auto small_dir = env.dir() / "small";
        const std::uint64_t turns =
            trace::index::build::g_value_table_turns.load();
        const auto small = run_build({file}, small_dir, BUDGET);
        REQUIRE(small.indexed == 1);
        CHECK(trace::index::build::g_value_table_turns.load() > turns);
        CHECK(contents(index_of(file, big_dir)) ==
              contents(index_of(file, small_dir)));
    }

#if DFTRACER_UTILS_TEST_PROBES
    // Only one piece at a time inserts into a value table or a piece's own
    // table, so a value takes no lock on its way in.
    TEST_CASE("a file build interns its values with no lock per row") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::String out = "[\n";
        constexpr std::uint64_t EVENTS = 20000;
        for (std::uint64_t i = 0; i < EVENTS; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1,\"args\":{\"fname\":"
                "\"/d/{}\"}}\n">(out, i, 1000 + i, i);
        out += "]\n";
        const dstd::Path file = trace_index_helpers::write_multimember_gz(
            env.dir(), "values.pfw", out, 64 * 1024);
        auto& locks = dstd::detail::g_intern_insert_locks;
        const std::uint64_t before = locks.load();
        const auto built =
            run_build({file}, env.dir() / "idx", memory::NO_SPILL_BUDGET);
        REQUIRE(built.indexed == 1);
        CHECK(locks.load() - before < EVENTS / 10);
    }
#endif

    // The same names and values come back after each turn under new ids:
    // the folds that key by value (bloom, aggregation, plugin columns) must
    // see them by text.
    TEST_CASE("value tables that turn at each chunk write the same index") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::String out = "[\n";
        constexpr int EVENTS = 30000;
        for (int i = 0; i < EVENTS; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":{},"
                "\"tid\":1,\"ph\":\"X\",\"ts\":{},\"dur\":{},\"args\":{"
                "\"fname\":\"/d/f{}\",\"fhash\":\"f{}\",\"hhash\":\"h{}\","
                "\"size\":{}}}\n">(out, i, i % 7, 1 + i % 3, 1000 + i * 23,
                                   1 + i % 13, i % 900, (i * 7) % 900, i % 5,
                                   i % 64);
        out += "]\n";
        const dstd::Path file = trace_index_helpers::write_multimember_gz(
            env.dir(), "turns.pfw", out, 16 * 1024);
        // The index, with its aggregation tier, of a build whose value
        // tables turn once they hold `turn_bytes`, and the turns it made.
        auto build = [&](dstd::StringView name, std::uint64_t turn_bytes) {
            trace::index::build::g_value_table_turn_bytes = turn_bytes;
            const std::uint64_t turns =
                trace::index::build::g_value_table_turns.load();
            const dstd::Path dir = env.dir() / name;
            const dstd::Path path = index_of(file, dir);
            schemas::dft::agg::AggregationConfig agg;
            agg.time_interval_us = 100'000;
            auto run = dftu_utils_test::ok(build::start_aggregation(path, agg));
            const dstd::Path files[] = {file};
            auto result = build_batch_helpers::run_batch_build(
                4, "test-build-memory", files, dir,
                [&](build::IndexBuildBatchConfig& config) {
                    config.parallelism = 4;
                    config.agg_fold_factory = std::move(run.factory);
                });
            trace::index::build::g_value_table_turn_bytes = 0;
            REQUIRE(result.indexed == 1);
            dftu_utils_test::ok(build::finish_aggregation(run, result));
            return dstd::make_pair(
                contents(path),
                trace::index::build::g_value_table_turns.load() - turns);
        };
        const auto [kept, kept_turns] =
            build("kept", std::numeric_limits<std::uint64_t>::max());
        const auto [turned, turned_turns] = build("turned", 1);
        CHECK(kept_turns == 0);
        CHECK(turned_turns > 10);
        std::size_t agg_rows = 0;
        for (const auto& record : kept)
            if (record.name.find("agg") != dstd::String::npos) ++agg_rows;
        CHECK(agg_rows > 100);
        CHECK(kept == turned);
    }

    TEST_CASE("a file of thousands of chunks writes the same index") {
        // 2 KB members give about 1200 chunks, so the last spill writes them
        // into several runs at once.
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "many", 12000, MANY_PATHS, 2048)};
        const auto big_dir = env.dir() / "big";
        const auto big = run_build(files, big_dir, memory::NO_SPILL_BUDGET);
        REQUIRE(big.indexed == 1);
        const auto expect = contents(index_of(files[0], big_dir));
        REQUIRE_FALSE(expect.empty());
#if DFTRACER_UTILS_TEST_PROBES
        // A file past its ticket while the build has room takes that room:
        // its cap grows, and it writes the same index.
        {
            const std::uint64_t extended = trace::index::extended_caps();
            const auto roomy_dir = env.dir() / "roomy";
            build::g_stray_bytes.store(64 * MIB);
            const auto roomy = run_build(files, roomy_dir, 512 * MIB);
            build::g_stray_bytes.store(0);
            REQUIRE(roomy.indexed == 1);
            CHECK(trace::index::extended_caps() > extended);
            CHECK(contents(index_of(files[0], roomy_dir)) == expect);
        }
#endif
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

#if DFTRACER_UTILS_TEST_PROBES
    // Keys that only the last chunk has owe an absence record in every
    // spilled chunk. The last write puts them chunk by chunk and stages the
    // build whenever its batches pass their charge, so the puts past that
    // point stay below one bounded part.
    TEST_CASE("the last write of a spilled file stages between its parts") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr int LATE_KEYS = 32;
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "late", 12000, 12, 2048, LATE_KEYS)};
        const auto big_dir = env.dir() / "big";
        const auto big = run_build(files, big_dir, memory::NO_SPILL_BUDGET);
        REQUIRE(big.indexed == 1);
        const auto expect = contents(index_of(files[0], big_dir));
        bool late_kept = false;
        for (const auto& record : expect)
            late_kept |= record.key.find("late0") != dstd::String::npos;
        REQUIRE(late_kept);
        event_cost::g_due_put_peak.store(0);
        const auto dir = env.dir() / "small";
        const auto small = run_build(files, dir, 1 * MIB);
        REQUIRE(small.indexed == 1);
        CHECK(small.metrics.files_spilled == 1);
        CHECK(contents(index_of(files[0], dir)) == expect);
        MESSAGE("due put peak " << event_cost::g_due_put_peak.load());
        CHECK(event_cost::g_due_put_peak.load() <= 2 * MIB);
    }

    // A file of many paths puts its postings and catalog in steps; the build
    // stages between them, so no step's puts wait past the stage line. The
    // test above compares a staged index with an unbounded one; a full read of
    // this one takes minutes, so it checks the puts only.
    TEST_CASE("the last write of a file of many paths stages between steps") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr int PATHS = SLOW_BUILD ? 15000 : 40000;
        constexpr int EVENTS = SLOW_BUILD ? 20000 : 60000;
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "wide", EVENTS, PATHS, 2048)};
        event_cost::g_due_put_peak.store(0);
        extensions::g_spill_runs_peak.store(0);
        const auto dir = env.dir() / "small";
        const auto small = run_build(files, dir, (SLOW_BUILD ? 64 : 96) * MIB);
        REQUIRE(small.indexed == 1);
        CHECK(small.metrics.files_spilled == 1);
        MESSAGE("due put peak " << event_cost::g_due_put_peak.load()
                                << " spill runs "
                                << extensions::g_spill_runs_peak.load());
        CHECK(event_cost::g_due_put_peak.load() <= 2 * MIB);
        // A file past its mark writes few large runs, not one per edge.
        CHECK(extensions::g_spill_runs_peak.load() <=
              common::constants::file_admission::MAX_SPILL_RUNS);
        // The first, a middle and the last paths read as an unbounded build
        // writes them.
        const auto big_dir = env.dir() / "big";
        REQUIRE(run_build(files, big_dir, memory::NO_SPILL_BUDGET).indexed ==
                1);
        const auto expect =
            sampled_records(files[0], index_of(files[0], big_dir));
        MESSAGE("sampled records " << expect.size());
        REQUIRE(expect.size() > 12);
        CHECK(sampled_records(files[0], index_of(files[0], dir)) == expect);
    }
#endif

#if DFTRACER_UTILS_TEST_PROBES
    // Turns on the reads a test audits a build with, and off at its end.
    struct PoolAudit {
        PoolAudit() {
            audit::g_general_peak.store(0);
            audit::g_build_root_peak.store(0);
            audit::g_unnamed_peak.store(0);
            event_cost::g_charge_peak.store(0);
            audit::g_largest_unit.store(0);
            audit::g_unit_over.store(std::numeric_limits<std::int64_t>::min());
            audit::g_pool_audit.store(true);
            audit::g_unit_reads.store(true);
        }
        ~PoolAudit() {
            audit::g_pool_audit.store(false);
            audit::g_unit_reads.store(false);
            build::g_stray_bytes.store(0);
            build::g_stray_general.store(false);
            build::g_stray_child.store(false);
        }
        PoolAudit(const PoolAudit&) = delete;
        PoolAudit& operator=(const PoolAudit&) = delete;
    };

    static std::int64_t general_bytes() {
        return memory::detail::PoolAccess::own_bytes(
            memory::detail::Manager::get().general());
    }

    // What a build may add to the general pool and hold in its own pool, past
    // the pools its state is in: the runtime's frames and the batch's lists.
    constexpr std::int64_t GENERAL_BOUND = std::int64_t{4} << 20;
    constexpr std::int64_t BUILD_ROOT_BOUND = std::int64_t{4} << 20;
    constexpr std::int64_t UNNAMED_BOUND = std::int64_t{4} << 20;
    // A build of `run_build` runs 4 workers and the thread that waits.
    constexpr std::int64_t BUILD_SLACK =
        5 * memory::detail::PoolAccess::UNFLUSHED_PER_THREAD;

    // A line longer than many pieces is carried from piece to piece. Its
    // carry asks for room before the buffer grows, so no unit of a
    // one-worker build passes its cap and allowance by more than the slack.
    TEST_CASE("a line longer than many pieces is carried under its cap") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr std::size_t LINE_BYTES = std::size_t{48} << 20;
        const dstd::Path files[] = {long_line_trace(env.dir(), LINE_BYTES)};
        const PoolAudit audited;
        const auto built = build_batch_helpers::run_batch_build(
            1, "long-line", files, env.dir() / "idx",
            [](trace::index::build::IndexBuildBatchConfig& config) {
                config.parallelism = 1;
                config.memory_budget = std::uint64_t{1} << 30;
            });
        CHECK(built.indexed == 1);
        MESSAGE("unit over " << audit::g_unit_over.load());
        CHECK(audit::g_unit_over.load() <=
              2 * memory::detail::PoolAccess::UNFLUSHED_PER_THREAD);
        // The parser library allocates outside the pools, and its buffers for
        // the line are most of what the piece takes.
        CHECK(audit::g_largest_unit.load() >=
              build::dom_parser_bytes(LINE_BYTES));
    }

    // Another build of the process parses a long line: its parser holds more
    // than this build's budget, and is no use of this build.
    TEST_CASE("a build is not charged for the parsers of another build") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "kept", 6000, 60)};
        const PoolAudit audited;
        REQUIRE(run_build(files, env.dir() / "clean", 8 * MIB).indexed == 1);
        const auto plain = event_cost::g_charge_peak.exchange(0);
        const auto other = dstd::make_shared<FileCharge>(
            std::uint64_t{1} << 30, nullptr, FileCharge::Level::Build);
        const build::ParserLease lease(other.get());
        REQUIRE_FALSE((*lease).parser.allocate(16 * MIB));
        (*lease).record();
        REQUIRE(other->exact() >= 200 * MIB);
        event_cost::g_charge_peak.store(0);
        const auto beside = run_build(files, env.dir() / "beside", 8 * MIB);
        CHECK(beside.indexed == 1);
        CHECK(event_cost::g_charge_peak.load() < plain + 16 * MIB);
    }

    TEST_CASE("two builds at once with small budgets both finish") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Vector<dstd::Path>> files(2);
        for (const int at : {0, 1})
            for (int i = 0; i < 4; ++i)
                files[at].push_back(write_trace(
                    env.dir(), dstd::fmt<"b{}_{}">(at, i), 6000, 60));
        std::array<std::size_t, 2> indexed{};
        for (int round = 0; round < 3; ++round) {
            dstd::Vector<dstd::Thread> builds;
            for (const int at : {0, 1})
                builds.emplace_back([&, at] {
                    indexed[at] =
                        run_build(files[at],
                                  env.dir() / dstd::fmt<"i{}_{}">(at, round),
                                  8 * MIB)
                            .indexed;
                });
            for (auto& build : builds) build.join();
            CHECK(indexed[0] == 4);
            CHECK(indexed[1] == 4);
        }
    }

    // Each thread of a process may leave a parser. They stay within a fixed
    // bound, and a build past its mark frees them.
    TEST_CASE("idle parsers make way for a build of a small budget") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "small", 6000, 60)};
        {
            dstd::Vector<dstd::UniquePtr<build::ParserLease>> leases;
            for (int i = 0; i < 150; ++i) {
                leases.push_back(dstd::make_unique<build::ParserLease>());
                (**leases.back()).reserve(trace::PARSE_BATCH_BYTES);
            }
        }
        CHECK(build::idle_parser_bytes() > 32 * MIB);
        CHECK(build::idle_parser_bytes() <= 64 * MIB);
        const auto trims = audit::g_due_trims.load();
        const auto built = run_build(files, env.dir() / "idx", 64 * 1024);
        CHECK(built.indexed == 1);
        CHECK(audit::g_due_trims.load() > trims);
        CHECK(build::idle_parser_bytes() < 32 * MIB);
    }

    // A line past the budget ends the build once its next buffer finds no
    // room, not once the line is whole.
    TEST_CASE("a line past the budget fails while it is carried") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr std::size_t LINE_BYTES = std::size_t{48} << 20;
        const dstd::Vector<dstd::Path> files = {
            long_line_trace(env.dir(), LINE_BYTES)};
        const PoolAudit audited;
        const auto built = run_build(files, env.dir() / "idx", 8 * MIB, 0, 1);
        CHECK(built.indexed == 0);
        REQUIRE(built.results.size() == 1);
        CHECK(built.results[0].error_message.find("a carried line") !=
              dstd::String::npos);
        INFO("charge peak ", event_cost::g_charge_peak.load());
        CHECK(event_cost::g_charge_peak.load() < LINE_BYTES);
    }

    // A gzip stream with a restart point each block keeps an inflate window
    // per point until its last write. They live in the file's pool, and go to
    // the store a portion at a time.
    TEST_CASE("the restart windows of a file are measured and put in parts") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr std::size_t CHECKPOINT = std::size_t{64} << 10;
        dstd::String out;
        out += "[\n";
        for (int i = 0; out.size() < 64 * MIB; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"op\",\"cat\":\"C0\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1}\n">(out, i, 1000 + i);
        out += "]\n";
        const dstd::Path files[] = {
            build_batch_helpers::write_fixed_mtime_gz(env.dir(), out)};
        const PoolAudit audited;
        event_cost::g_due_put_peak.store(0);
        g_stage_line_bytes.store(1 * MIB);
        // Read once the reader ended and before the last write.
        static std::uint64_t in_file = 0;
        static std::uint64_t in_reader = 0;
        in_file = in_reader = 0;
        build::g_before_write_probe.store([] {
            for (const auto& pool : memory::detail::pool_stats()) {
                const dstd::StringView path(pool.path);
                if (path.ends_with("/index file")) in_file += pool.live;
                if (path.ends_with("/index read")) in_reader += pool.live;
            }
        });
        const auto built = build_batch_helpers::run_batch_build(
            4, "windows", files, env.dir() / "idx",
            [](trace::index::build::IndexBuildBatchConfig& config) {
                config.parallelism = 4;
                config.checkpoint_size = CHECKPOINT;
                config.memory_budget = 64 * MIB;
            });
        build::g_before_write_probe.store(nullptr);
        g_stage_line_bytes.store(0);
        REQUIRE(built.indexed == 1);
        const auto snapshot = dftu_utils_test::index_snapshot(
            index_of(files[0], env.dir() / "idx"));
        const auto file =
            dftu_utils_test::require_indexed_file(snapshot, files[0]);
        std::uint64_t windows = 0;
        for (const auto& member : dftu_utils_test::index_take(
                 trace::index::members(snapshot, file))) {
            const auto window =
                dftu_utils_test::index_take(trace::index::restart_window(
                    snapshot, file, member.member_idx));
            if (window) windows += window->size();
        }
        INFO("windows ", windows, " in the file's pool ", in_file - in_reader,
             " in the reader's ", in_reader);
        REQUIRE(windows >= 16 * MIB);
        CHECK(in_reader <= windows / 4);
        CHECK(in_file - in_reader >= windows);
        MESSAGE("due put peak " << event_cost::g_due_put_peak.load());
        CHECK(event_cost::g_due_put_peak.load() > 0);
        CHECK(event_cost::g_due_put_peak.load() <= 2 * MIB);
    }

    // A file whose steps find no room, with its pieces parsed ahead: the driver
    // releases, the step goes on where it stopped and later pieces wait for it.
    TEST_CASE("a file whose steps stop writes the same index") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "stops", 60000, 60, 1u << 20)};
        auto build_with = [&](dstd::PathView dir, std::uint64_t budget,
                              std::size_t parallelism) {
            const auto path = index_of(files[0], dir);
            auto run = dftu_utils_test::ok(build::start_aggregation(
                path, schemas::dft::agg::standard_aggregation_config()));
            auto result = build_batch_helpers::run_batch_build(
                4, "test-build-memory", files, dir,
                [&](build::IndexBuildBatchConfig& config) {
                    config.parallelism = parallelism;
                    config.memory_budget = budget;
                    config.agg_fold_factory = std::move(run.factory);
                });
            REQUIRE(result.indexed == 1);
            dftu_utils_test::ok(build::finish_aggregation(run, result));
            return path;
        };
        const auto plain =
            build_with(env.dir() / "plain", memory::NO_SPILL_BUDGET, 4);
        const auto expect = contents(plain);
        const auto rows = agg_rows_helpers::agg_rows_at(plain, files[0]);
        REQUIRE_FALSE(rows.empty());
        struct Case {
            std::size_t parallelism;
            // Every nth unit of a step stops it.
            std::uint64_t stop_every;
            // The slots past which a step writes a run, inside a chunk.
            std::uint64_t slots;
        };
        for (const Case c : {Case{1, 1, 0}, Case{4, 1, 0}, Case{4, 1, 4}}) {
            CAPTURE(c.parallelism);
            CAPTURE(c.slots);
            const auto stops = schemas::dft::agg::g_agg_stops.load();
            const auto parked = build::g_agg_parked.load();
            build::g_max_parse_in_flight.store(0);
            build::g_probe_parse.store(true);
            schemas::dft::agg::g_agg_slot_limit.store(c.slots);
            schemas::dft::agg::g_agg_stop_every.store(c.stop_every);
            const auto got = build_with(
                env.dir() / dstd::fmt<"stops{}_{}">(c.parallelism, c.slots),
                256 * MIB, c.parallelism);
            schemas::dft::agg::g_agg_stop_every.store(0);
            schemas::dft::agg::g_agg_slot_limit.store(0);
            build::g_probe_parse.store(false);
            CHECK(schemas::dft::agg::g_agg_stops.load() > stops);
            if (c.parallelism > 1) {
                CHECK(build::g_max_parse_in_flight.load() > 1);
                CHECK(build::g_agg_parked.load() > parked);
            }
            if (c.slots == 0)
                CHECK(contents(got) == expect);
            else
                agg_rows_helpers::check_spilled_rows(
                    agg_rows_helpers::agg_rows_at(got, files[0]), rows);
        }
    }

    // Builds `files` with a budget no unit fits, so the finished member
    // records leave each time they grow.
    static std::size_t build_refused(dstd::Vector<dstd::Path> files,
                                     dstd::PathView dir) {
        const auto flushes = gzip::g_member_flushes.load();
        audit::g_refuse_open.store(true);
        const auto built = run_build(std::move(files), dir, 256 * MIB);
        audit::g_refuse_open.store(false);
        CHECK(gzip::g_member_flushes.load() > flushes);
        return built.indexed;
    }

    static void check_members(dstd::PathView trace, dstd::PathView got_dir,
                              dstd::PathView want_dir) {
        const auto got =
            dftu_utils_test::indexed_members(index_of(trace, got_dir), trace);
        const auto want =
            dftu_utils_test::indexed_members(index_of(trace, want_dir), trace);
        REQUIRE(got.size() == want.size());
        std::size_t same = 0;
        for (std::size_t i = 0; i < got.size(); ++i)
            same += got[i].member_idx == want[i].member_idx &&
                    got[i].c_offset == want[i].c_offset &&
                    got[i].c_size == want[i].c_size &&
                    got[i].uc_offset == want[i].uc_offset &&
                    got[i].uc_size == want[i].uc_size &&
                    got[i].first_line_num == want[i].first_line_num &&
                    got[i].last_line_num == want[i].last_line_num &&
                    got[i].kind == want[i].kind &&
                    got[i].opens_mid_line == want[i].opens_mid_line;
        CHECK(same == want.size());
    }

    // The member gzip writes for no input.
    static constexpr dstd::StringView EMPTY_MEMBER{
        "\x1f\x8b\x08\0\0\0\0\0\0\x03\x03\0\0\0\0\0\0\0\0\0", 20};

    // Copies `from` to `to` with `n` copies of a gzip member at its end.
    static void pad_with_members(dstd::PathView from, dstd::PathView to,
                                 dstd::StringView member, std::size_t n) {
        dstd::String bytes = dftu_utils_test::read_text(from);
        for (std::size_t i = 0; i < n; ++i) bytes += member;
        dftu_utils_test::FileOut out(to);
        out << bytes;
    }

    // The most a build held outside its store, read every millisecond, so a
    // list that no meter counts shows too.
    struct LivePeak {
        LivePeak() {
            // The records of a file hold two buffers while they move to a
            // bigger one. That is over too fast for the reader to always see.
            grown = 0;
            gzip::g_records_grow_probe = [](std::uint64_t bytes) {
                event_cost::note_max(grown, now() + bytes);
            };
            reader = dstd::Thread([this] {
                while (!done.load()) {
                    most = std::max(most, now());
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            });
        }
        ~LivePeak() {
            if (reader.joinable()) stop();
        }
        std::uint64_t stop() {
            done.store(true);
            reader.join();
            gzip::g_records_grow_probe = nullptr;
            return std::max(most, grown.load());
        }
        static std::uint64_t now() {
            std::uint64_t held = 0;
            std::uint64_t store = 0;
            for (const auto& pool : memory::detail::pool_stats()) {
                const dstd::StringView path(pool.path);
                if (path.ends_with("/index build")) held += pool.live;
                if (path.ends_with("/index store")) store += pool.live;
            }
            return held > store ? held - store : 0;
        }
        static inline std::atomic<std::uint64_t> grown{0};
        std::uint64_t most = 0;
        std::atomic<bool> done{false};
        dstd::Thread reader;
    };

    // How the members of a file reach its index: all at once, one read per
    // member, or appended to the file after its first build.
    enum class Members { Plain, Whole, Append };
    static constexpr Members MEMBER_KINDS[] = {Members::Plain, Members::Whole,
                                               Members::Append};

    struct PaddedBuild {
        std::uint64_t charged = 0;  // The most its meter read.
        std::uint64_t live = 0;     // The most it held in all.
        std::uint64_t flushes = 0;
        std::uint64_t copies = 0;
    };

    // Builds the index of `file`, a copy of `from` with `n` copies of `member`
    // at its end, with 4 workers.
    static PaddedBuild build_padded(Members kind, dstd::PathView from,
                                    dstd::PathView file, dstd::PathView dir,
                                    dstd::StringView member, std::size_t n) {
        auto build = [&] {
            const dstd::Path files[] = {dstd::Path(file)};
            return build_batch_helpers::run_batch_build(
                4, "test-padded-members", files, dir,
                [&](build::IndexBuildBatchConfig& config) {
                    config.parallelism = 4;
                    config.memory_budget = 8 * MIB;
                    config.whole_members = kind == Members::Whole;
                });
        };
        if (kind == Members::Append) {
            pad_with_members(from, file, member, 0);
            REQUIRE(build().indexed == 1);
        }
        pad_with_members(from, file, member, n);
        const PoolAudit audited;
        PaddedBuild out;
        const auto flushes = gzip::g_member_flushes.load();
        const auto copies = gzip::g_texts_copied.load();
        LivePeak live;
        const auto built = build();
        out.live = live.stop();
        out.charged = event_cost::g_charge_peak.load();
        out.flushes = gzip::g_member_flushes.load() - flushes;
        out.copies = gzip::g_texts_copied.load() - copies;
        REQUIRE(built.indexed == 1);
        CHECK(built.results[0].was_appended == (kind == Members::Append));
        CHECK(
            dftu_utils_test::indexed_members(index_of(file, dir), file).size() >
            n);
        return out;
    }

    // A member of no data is a record all the same. They leave when they find
    // no room, so many times the members do not take more memory.
    TEST_CASE("empty members take no memory that grows with them") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr std::size_t FEW = SLOW_BUILD ? 150'000 : 300'000;
        constexpr std::size_t MANY = SLOW_BUILD ? 350'000 : 2'400'000;
        // Fewer records than this fit in the memory of the file.
        constexpr std::size_t LEAVES = 300'000;
        // The buffers of the ranges that only the longer file has in flight.
        constexpr std::uint64_t BUFFERS = 4 * MIB;
        // The records a full list still holds while it copies them to a larger
        // one, which a read each millisecond sees or misses.
        constexpr std::uint64_t COPIED = 8 * MIB;
        // Even a list of 8 bytes a member shows; in a slow build, of 64.
        constexpr std::size_t LISTED = SLOW_BUILD ? 64 : 8;
        static_assert((MANY - FEW) * LISTED > BUFFERS + COPIED);
        const dstd::Path small = write_trace(env.dir(), "few", 100, 6);
        for (const Members kind : MEMBER_KINDS) {
            const int tag = static_cast<int>(kind);
            CAPTURE(tag);
            auto build = [&](std::size_t empty) {
                CAPTURE(empty);
                const auto built = build_padded(
                    kind, small,
                    env.dir() / dstd::fmt<"empty{}_{}.pfw.gz">(tag, empty),
                    env.dir() / "idx", EMPTY_MEMBER, empty);
                if (empty >= LEAVES) CHECK(built.flushes > 0);
                return built;
            };
            const PaddedBuild few = build(FEW);
            const PaddedBuild many = build(MANY);
            // What the meter saw, and what the build held in all.
            MESSAGE("charged " << few.charged << " " << many.charged << " live "
                               << few.live << " " << many.live);
            CHECK(many.charged <= few.charged + BUFFERS);
            CHECK(many.live <= few.live + BUFFERS + COPIED);
            CHECK(many.live <= 64 * MIB);
        }
    }

    // A decoded member waits in a range's queue with the buffer it is in. A
    // buffer each for members of one line would be megabytes for a few bytes.
    TEST_CASE("small members take no buffer each while they wait") {
        dftu_utils_test::TestEnvironment env(10);
        // The smallest ranges, so each worker has some.
        const dftu_utils_test::ScopedEnv ranges(
            common::constants::indexer::INDEX_RANGE_BYTES_ENV, "65536");
        constexpr std::size_t SMALL = SLOW_BUILD ? 2000 : 4000;
        const dstd::Path few = write_trace(env.dir(), "few", 100, 6);
        const dstd::String line =
            dftu_utils_test::read_text(dftu_utils_test::write_stored_gz_trace(
                env.dir() / "line.gz",
                "{\"id\":1,\"name\":\"op\",\"cat\":\"C0\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":2000000,\"dur\":1}\n"));
        REQUIRE(line.size() * SMALL > 2 * 65536);
        for (const Members kind : MEMBER_KINDS) {
            const int tag = static_cast<int>(kind);
            CAPTURE(tag);
            for (const std::size_t n : {SMALL, 2 * SMALL}) {
                CAPTURE(n);
                const auto built = build_padded(
                    kind, few, env.dir() / dstd::fmt<"small{}_{}.gz">(tag, n),
                    env.dir() / "idx", line, n);
                MESSAGE("kind " << tag << " members " << n << " live "
                                << built.live << " charged " << built.charged
                                << " copies " << built.copies);
                CHECK(built.copies >= n);
                CHECK(built.live <= 64 * MIB);
            }
        }
    }

    // The records a build could not put would leave a short member list behind
    // a success, so the file fails and the next build indexes it.
    TEST_CASE("a file whose member records fail their put is not published") {
        dftu_utils_test::TestEnvironment env(10);
        const auto dir = env.dir() / "idx";
        const dstd::Path file = write_trace(env.dir(), "put", 4000, 60, 4096);
        gzip::g_fail_members_put.store(true);
        const auto failed = run_build({file}, dir, 256 * MIB);
        gzip::g_fail_members_put.store(false);
        CHECK(failed.indexed == 0);
        REQUIRE(failed.results.size() == 1);
        CHECK_FALSE(failed.results[0].success);
        CHECK(dstd::StringView(failed.results[0].error_message)
                  .find("the put of the member records failed") !=
              dstd::StringView::npos);
        REQUIRE(run_build({file}, dir, 256 * MIB).indexed == 1);
        REQUIRE(run_build({file}, env.dir() / "clean", memory::NO_SPILL_BUDGET)
                    .indexed == 1);
        check_members(file, dir, env.dir() / "clean");
    }

    TEST_CASE("records and windows that leave early read as the rest do") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path members =
            write_trace(env.dir(), "members", 20000, 60, 4096);
        REQUIRE(run_build({members}, env.dir() / "all", memory::NO_SPILL_BUDGET)
                    .indexed == 1);
        REQUIRE(build_refused({members}, env.dir() / "early") == 1);
        check_members(members, env.dir() / "early", env.dir() / "all");
        CHECK(contents(index_of(members, env.dir() / "early")) ==
              contents(index_of(members, env.dir() / "all")));

        dstd::String out = "[\n";
        for (int i = 0; out.size() < 8 * MIB; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"op\",\"cat\":\"C0\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":1}\n">(out, i, 1000 + i);
        out += "]\n";
        const dstd::Path one[] = {
            build_batch_helpers::write_fixed_mtime_gz(env.dir(), out)};
        auto windows_of = [&](dstd::PathView tag, std::uint64_t budget) {
            const auto built = build_batch_helpers::run_batch_build(
                4, "windows", one, env.dir() / tag,
                [&](trace::index::build::IndexBuildBatchConfig& config) {
                    config.parallelism = 4;
                    config.checkpoint_size = std::size_t{64} << 10;
                    config.memory_budget = budget;
                });
            REQUIRE(built.indexed == 1);
            const auto snapshot = dftu_utils_test::index_snapshot(
                index_of(one[0], env.dir() / tag));
            const auto file =
                dftu_utils_test::require_indexed_file(snapshot, one[0]);
            dstd::Vector<dstd::String> windows;
            for (const auto& member : dftu_utils_test::index_take(
                     trace::index::members(snapshot, file)))
                if (auto window = dftu_utils_test::index_take(
                        trace::index::restart_window(snapshot, file,
                                                     member.member_idx)))
                    windows.push_back(std::move(*window));
            return windows;
        };
        const auto expect = windows_of("w_all", memory::NO_SPILL_BUDGET);
        REQUIRE(expect.size() > 16);
        const auto flushes = gzip::g_member_flushes.load();
        audit::g_refuse_open.store(true);
        const auto got = windows_of("w_early", 256 * MIB);
        audit::g_refuse_open.store(false);
        CHECK(gzip::g_member_flushes.load() > flushes);
        CHECK(got == expect);
        check_members(one[0], env.dir() / "w_early", env.dir() / "w_all");
    }

    // The members appended to a file go on from the offsets and lines of the
    // ones its index holds, also when their records leave early.
    TEST_CASE("appended records that leave early keep their offsets") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path head = write_trace(env.dir(), "head", 4000, 60, 4096);
        const dstd::Path tail = write_trace(env.dir(), "tail", 4000, 60, 4096);
        const dstd::String joined =
            dftu_utils_test::read_text(head) + dftu_utils_test::read_text(tail);
        REQUIRE(run_build({head}, env.dir() / "grown", memory::NO_SPILL_BUDGET)
                    .indexed == 1);
        {
            dftu_utils_test::FileOut out(head);
            out << joined;
        }
        REQUIRE(build_refused({head}, env.dir() / "grown") == 1);
        REQUIRE(run_build({head}, env.dir() / "fresh", memory::NO_SPILL_BUDGET)
                    .indexed == 1);
        check_members(head, env.dir() / "grown", env.dir() / "fresh");
    }

    // A build that failed left member records in the store. The next build of
    // the file, now a shorter one, publishes its own only.
    TEST_CASE("the records of a failed build join no later build") {
        dftu_utils_test::TestEnvironment env(10);
        const auto dir = env.dir() / "idx";
        const dstd::Path file =
            write_trace(env.dir(), "again", 20000, 60, 4096);
        build::g_final_stray_bytes.store(std::uint64_t{1} << 30);
        CHECK(build_refused({file}, dir) == 0);
        build::g_final_stray_bytes.store(0);
        const dstd::Path again = write_trace(env.dir(), "again", 500, 60, 4096);
        REQUIRE(again == file);
        REQUIRE(run_build({file}, dir, memory::NO_SPILL_BUDGET).indexed == 1);
        REQUIRE(run_build({file}, env.dir() / "clean", memory::NO_SPILL_BUDGET)
                    .indexed == 1);
        check_members(file, dir, env.dir() / "clean");
    }

    // Every pool a build's state lives in is measured. The audit reads the
    // general pool and the build's own pool at each piece edge and each unit
    // end: neither grows past its bound, and no unit passes its cap and
    // allowance by more than the slack.
    TEST_CASE("an index build keeps its state in the pools it measures") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "audit", 6000, 60),
            write_trace(env.dir(), "audit2", 6000, 60)};
        const PoolAudit audited;
        const std::int64_t before = general_bytes();
        const auto built = run_build(files, env.dir() / "clean", 8 * MIB);
        REQUIRE(built.indexed == 2);
        MESSAGE("general growth "
                << audit::g_general_peak.load() - before << " build root "
                << audit::g_build_root_peak.load() << " unit over "
                << audit::g_unit_over.load());
        CHECK(audit::g_general_peak.load() - before <= GENERAL_BOUND);
        CHECK(audit::g_build_root_peak.load() <= BUILD_ROOT_BOUND);
        CHECK(audit::g_unnamed_peak.load() <= UNNAMED_BOUND);
        CHECK(audit::g_unit_over.load() <= BUILD_SLACK);
    }

    // State put in the general pool escapes the meter: the build passes, and
    // the audit sees the growth.
    TEST_CASE("the audit finds state a build holds in the general pool") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "stray", 6000, 60)};
        const PoolAudit audited;
        const std::int64_t before = general_bytes();
        build::g_stray_bytes.store(64 * MIB);
        build::g_stray_general.store(true);
        const auto built = run_build(files, env.dir() / "stray", 8 * MIB);
        CHECK(built.indexed == 1);
        CHECK(audit::g_general_peak.load() - before > GENERAL_BOUND);
    }

    // So does state in a pool below the build's that no meter names.
    TEST_CASE("the audit finds state a build holds in an unnamed pool") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "child", 6000, 60)};
        const PoolAudit audited;
        build::g_stray_bytes.store(64 * MIB);
        build::g_stray_child.store(true);
        const auto built = run_build(files, env.dir() / "child", 8 * MIB);
        CHECK(built.indexed == 1);
        CHECK(audit::g_unnamed_peak.load() > UNNAMED_BOUND);
    }

    // A file that holds more than its cap and its build's and has nothing
    // to release ends with a budget error and writes no index.
    TEST_CASE("a file past its cap with nothing to release fails") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "held", 6000, 60)};
        const PoolAudit audited;
        build::g_stray_bytes.store(64 * MIB);
        const auto built = run_build(files, env.dir() / "held", 8 * MIB);
        CHECK(built.indexed == 0);
        REQUIRE(built.results.size() == 1);
        CHECK_FALSE(built.results[0].success);
        CHECK(built.results[0].error_message.find("released what it could") !=
              dstd::String::npos);
        for (const auto& record :
             contents(index_of(files[0], env.dir() / "held"))) {
            CAPTURE(record.name);
            for (const char* family : {"bloom", "zonemap", "stats", "agg"})
                CHECK(record.name.find(family) == dstd::String::npos);
        }
    }
#endif

#if DFTRACER_UTILS_TEST_PROBES
    // The error that failed the file is the one a user can act on, not that
    // the file is over its cap too.
    TEST_CASE("the last check of the cap keeps the first error of a file") {
        dftu_utils_test::TestEnvironment env(10);
        const memory::PoolHandle pool = memory::detail::current_pool().child(
            "test first error", memory::PoolKind::Results);
        FileCharge charge(1 * MIB);
        charge.measure(pool.get());
        {
            const memory::detail::Scope in_pool(*pool);
            const dstd::String held(4 * MIB, 'h');
            CHECK_FALSE(charge.settle(0, "the final write"));
            auto opened = dftu_utils_test::open_test_index(env.dir() / "idx");
            auto build = dftu_utils_test::index_take(
                opened.build("file", SourceStat{1, 2, 3}));
            build::ParsedIndexJob job;
            job.error_message = "the first error";
            CHECK_FALSE(build::fill_index_job(build, job, &charge));
            CHECK_FALSE(job.success);
            CHECK(job.error_message == "the first error");
        }
        charge.measure(nullptr);
    }

    TEST_CASE("a file past its cap at its last write is not published") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), "late", 6000, 60)};
        build::g_final_stray_bytes.store(64 * MIB);
        const auto built = run_build(files, env.dir() / "late", 8 * MIB);
        build::g_final_stray_bytes.store(0);
        CHECK(built.indexed == 0);
        REQUIRE(built.results.size() == 1);
        CHECK_FALSE(built.results[0].success);
        CHECK(built.results[0].error_message.find("the final write") !=
              dstd::String::npos);
        for (const auto& record :
             contents(index_of(files[0], env.dir() / "late"))) {
            CAPTURE(record.name);
            for (const char* family : {"bloom", "zonemap", "stats", "agg"})
                CHECK(record.name.find(family) == dstd::String::npos);
        }
    }
#endif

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
            write_trace(env.dir(), "raced", 20000, MANY_PATHS, 2048)};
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
                config.memory_budget = 4 * MIB;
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

    TEST_CASE("a spilled build of files that grow meanwhile keeps every row") {
        dftu_utils_test::TestEnvironment env(10);
        const GrowAtWrite clears_at_end;
        GrowAtWrite::files = {write_trace(env.dir(), "narrow", 3000, 12),
                              write_trace(env.dir(), "wide", 3000, 300),
                              write_trace(env.dir(), "late", 2000, 40, 2048)};
        GrowAtWrite::tail = dftu_utils_test::ok(
            dstd::fs::read_file(write_trace(env.dir(), "tail", 300, 90, 4096)));
        dstd::Vector<dstd::String> first;
        for (const auto& file : GrowAtWrite::files)
            first.push_back(dftu_utils_test::ok(dstd::fs::read_file(file)));
        using Records = dstd::Vector<dftu_utils_test::IndexRecord>;
        const auto drop_row_sets = [](Records& records) {
            return std::erase_if(records, [](const auto& record) {
                return record.name == "dftu.idx.core.rowset";
            });
        };
        struct Race {
            // The files the build indexes itself.
            std::size_t indexed_count;
            // The first looks of the build that another build gets ahead of.
            int look_count;
            bool should_grow_last;
            // The last write of a file adds to what another build wrote.
            bool is_append;
        };
        for (const Race& race : {Race{3, 1, true, true}, Race{3, 2, true, true},
                                 // The last look reads each file whole.
                                 Race{3, 3, true, false},
                                 // The other build has the last rows: it is
                                 // ahead of the last look.
                                 Race{0, 4, false, true}}) {
            CAPTURE(race.look_count);
            CAPTURE(race.should_grow_last);
            GrowAtWrite::look_count = race.look_count;
            GrowAtWrite::should_grow_last = race.should_grow_last;
            // The records of the index of each file.
            dstd::Vector<Records> want;
            for (const std::uint64_t budget :
                 {memory::NO_SPILL_BUDGET, std::uint64_t{64 << 10}, 1 * MIB}) {
                CAPTURE(budget);
                for (std::size_t i = 0; i < first.size(); ++i) {
                    const dstd::Path& file = GrowAtWrite::files[i];
                    REQUIRE(dstd::fs::write_file(file, first[i]).has_value());
                    build_batch_helpers::set_fixed_mtime(file);
                }
                GrowAtWrite::index_dir =
                    env.dir() /
                    dstd::fmt<"index_{}_{}_{}">(
                        race.look_count, race.should_grow_last ? 1 : 0, budget);
                const Budget asked(64 * MIB);
                memory::PoolHandle hold =
                    memory::detail::Manager::get().root().child("hold");
                const memory::Reservation held =
                    memory::detail::PoolAccess::reserve(*hold, MIB);
                REQUIRE(held);
                const std::uint64_t freed_count =
                    trace::index::build::g_fold_buffers_freed.load();
                const auto built = GrowAtWrite::run(budget);
                // The smallest budget keeps no buffer that a request could get.
                if (budget == 1 * MIB)
                    CHECK(trace::index::build::g_fold_buffers_freed.load() >
                          freed_count);
                CHECK(built.failed == 0);
                CHECK(built.indexed == race.indexed_count);
                CHECK(built.skipped == 3 - race.indexed_count);
                CHECK(GrowAtWrite::call_count ==
                      3 * (race.look_count + (race.should_grow_last ? 1 : 0)));
                // A look spills 3 files at most, so a count above that of the
                // looks before the last one means that the last one spilled.
                if (budget != memory::NO_SPILL_BUDGET)
                    CHECK(built.metrics.files_spilled >
                          static_cast<std::uint64_t>(GrowAtWrite::call_count -
                                                     3));
                if (want.empty()) {
                    const auto fresh_dir =
                        env.dir() /
                        dstd::fmt<"fresh_{}_{}">(race.look_count,
                                                 race.should_grow_last ? 1 : 0);
                    REQUIRE(run_build(GrowAtWrite::files, fresh_dir,
                                      memory::NO_SPILL_BUDGET)
                                .indexed == 3);
                    for (const auto& file : GrowAtWrite::files) {
                        Records records = contents(index_of(file, fresh_dir));
                        const std::size_t record_count = records.size();
                        // A build that appends to a file stores no row sets for
                        // it.
                        if (race.is_append) CHECK(drop_row_sets(records) > 0);
                        CHECK(records.size() > record_count / 2);
                        want.push_back(std::move(records));
                    }
                }
                for (std::size_t i = 0; i < want.size(); ++i) {
                    CAPTURE(i);
                    const auto got = contents(index_of(GrowAtWrite::files[i],
                                                       GrowAtWrite::index_dir));
                    CHECK(got.size() == want[i].size());
                    CHECK(got == want[i]);
                }
            }
        }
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
