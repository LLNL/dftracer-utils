// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/build/parse_gate.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

constexpr std::size_t SINK_LIMIT = std::size_t{2} << 20;
constexpr std::size_t BUDGET = std::size_t{160} << 20;
constexpr std::size_t SLACK = std::size_t{24} << 20;
constexpr int SMALL_FILES = 96;
constexpr int SMALL_EVENTS = 3000;

dstd::Path small_trace(dstd::PathView dir, int n) {
    return build_batch_helpers::write_synthetic_trace(dir, "s", n,
                                                      SMALL_EVENTS);
}

// Each segment walks the same names in another order, so the first appearance
// of a string depends on which segment is read first.
constexpr int SEGMENT_LINES = 4096;
constexpr int NAMES = 61;

dstd::Path big_trace(dstd::PathView dir, dstd::StringView stem, int lines,
                     int variant) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < lines; ++i) {
        const int seg = i / SEGMENT_LINES;
        const int step = 2 * ((seg * 7 + variant) % 29) + 1;
        const int pick = (i * step + seg * 13) % NAMES;
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op{}\",\"cat\":\"c{}\",\"pid\":{},\"tid\":{}"
            ",\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{\"fname\":\"/data/"
            "s{}/f{}\",\"size\":{},\"hhash\":\"h{}\",\"path\":\"/p{}/q{}/"
            "r{}\",\"note\":\"abcdefghijklmnopqrstuvwxyz0123456789\"}}\n">(
            out, i, pick, (pick * 3 + seg) % 11, 1 + (i + seg) % 7, 10 + i % 5,
            1000 + i * 10, 3 + i % 50, seg, (i * step) % 97, (i * 17) % 4096,
            (pick + variant) % 17, seg % 5, (pick * 5 + i) % 53, i % 31);
    }
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dir / (dstd::String(stem) + ".pfw.gz"), out);
}

trace::index::build::IndexBuildBatchResult build_with(
    dstd::Span<const dstd::Path> files, dstd::PathView index_dir,
    std::size_t workers, std::uint64_t budget) {
    return build_batch_helpers::run_batch_build(
        workers, "design-a", files, index_dir,
        [&](trace::index::build::IndexBuildBatchConfig& config) {
            config.parallelism = workers;
            config.memory_budget = budget;
        });
}

struct Peak {
    std::size_t bytes = 0;
    std::size_t in_flight = 0;
};

Peak peak_of_build(dstd::Span<const dstd::Path> files, dstd::PathView index_dir,
                   std::size_t workers, std::uint64_t budget) {
    trace::index::build::IndexBuildBatchResult result;
    const auto bytes = build_batch_helpers::peak_live_above_start(
        [&] { result = build_with(files, index_dir, workers, budget); });
    REQUIRE(result.indexed == files.size());
    return {bytes, result.metrics.max_files_in_flight};
}

using Family = dstd::Vector<dstd::Pair<dstd::String, dstd::String>>;
using Dump = dstd::Map<dstd::String, Family>;

Dump dump_index(dstd::CStringView first_file, dstd::PathView index_dir) {
    const auto path =
        trace::internal::determine_index_path(first_file, index_dir);
    Dump out;
    for (auto& record : dftu_utils_test::dump_index(path))
        out[record.name].emplace_back(record.scope + record.key,
                                      std::move(record.value));
    return out;
}

void check_same(const Dump& a, const Dump& b, dstd::StringView what) {
    REQUIRE(a.size() == b.size());
    for (const auto& [name, rows] : a) {
        const auto it = b.find(name);
        REQUIRE(it != b.end());
        INFO(what << ": family " << name);
        REQUIRE(rows.size() == it->second.size());
        for (std::size_t i = 0; i < rows.size(); ++i) {
            if (rows[i] != it->second[i]) {
                FAIL("row " << i << " differs in " << name << " (" << what
                            << ")");
            }
        }
    }
}

}  // namespace

// Blocks of a test pool. A block past the flush size counts in its pool at
// once, so the fast read sees it.
class PoolBytes {
   public:
    explicit PoolBytes(dstd::StringView name)
        : pool_(memory::detail::current_pool().child(
              name, memory::PoolKind::Results)) {}
    PoolBytes(const PoolBytes&) = delete;
    PoolBytes& operator=(const PoolBytes&) = delete;
    ~PoolBytes() { free(); }

    memory::Pool* pool() const { return pool_.get(); }
    void add(std::uint64_t bytes) {
        blocks_.push_back(memory::detail::allocate(
            static_cast<std::size_t>(bytes), 16, *pool_));
        held_ += bytes;
    }
    std::uint64_t held() const { return held_; }
    void free() {
        for (void* p : blocks_) memory::detail::deallocate(p);
        blocks_.clear();
        held_ = 0;
    }

   private:
    memory::PoolHandle pool_;
    dstd::Vector<void*> blocks_;
    std::uint64_t held_ = 0;
};

TEST_SUITE("FileCharge") {
    using trace::index::FileCharge;
    constexpr std::uint64_t MIB = std::uint64_t{1} << 20;

    TEST_CASE("a file's meter reads the bytes its pool holds") {
        PoolBytes bytes("meter file");
        auto charge = dstd::make_shared<FileCharge>(64 * MIB);
        charge->measure(bytes.pool());
        bytes.add(4 * MIB);
        CHECK(charge->fast() >= 4 * MIB);
        CHECK(charge->exact() >= charge->fast());
        CHECK(charge->exact() <= 4 * MIB + charge->slack());
        CHECK(charge->peak() >= 4 * MIB);
        bytes.free();
        CHECK(charge->exact() < MIB);
        // A pool about to close leaves the meter, which then reads nothing.
        bytes.add(4 * MIB);
        charge->measure(nullptr);
        CHECK(charge->fast() == 0);
        CHECK(charge->exact() == 0);
    }

    TEST_CASE("a unit's room opens only when it fits with the open rooms") {
        PoolBytes bytes("meter file");
        auto charge = dstd::make_shared<FileCharge>(16 * MIB);
        charge->measure(bytes.pool());
        bytes.add(8 * MIB);
        auto first = charge->open(4 * MIB);
        REQUIRE(first.has_value());
        CHECK(charge->open_bytes() == 4 * MIB);
        CHECK_FALSE(charge->open(8 * MIB).has_value());
        CHECK_FALSE(charge->fits(8 * MIB));
        first->end();
        CHECK(charge->open_bytes() == 0);
        // The room is a gate, not a charge: it ends at the unit's edge.
        auto second = charge->open(6 * MIB);
        CHECK(second.has_value());
        second.reset();
        CHECK(charge->open_bytes() == 0);
        charge->measure(nullptr);
    }

    TEST_CASE("relief is due past the mark and stops below it") {
        PoolBytes bytes("meter file");
        auto charge = dstd::make_shared<FileCharge>(16 * MIB);
        charge->measure(bytes.pool());
        charge->set_headroom(4 * MIB);
        REQUIRE(charge->mark() == 12 * MIB);
        bytes.add(8 * MIB);
        CHECK_FALSE(charge->due());
        CHECK(charge->under_mark());
        bytes.add(5 * MIB);
        CHECK(charge->due());
        CHECK_FALSE(charge->under_mark());
        bytes.free();
        CHECK(charge->under_mark());
        // The headroom is a share of the cap at most.
        charge->set_headroom(std::uint64_t{1} << 40);
        CHECK(charge->mark() ==
              16 * MIB -
                  16 * MIB /
                      common::constants::file_admission::PIECE_ROOM_DIVISOR);
        charge->measure(nullptr);
    }

    TEST_CASE("a build counts what its files publish and its own pools") {
        PoolBytes shared("meter build");
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        build->measure(shared.pool());
        auto file = dstd::make_shared<FileCharge>(32 * MIB, build);
        file->measure(state.pool());
        state.add(8 * MIB);
        shared.add(4 * MIB);
        // The file's use reaches its build at the file's exact read.
        CHECK(build->fast() < 8 * MIB);
        REQUIRE(file->exact() >= 8 * MIB);
        CHECK(build->fast() >= 12 * MIB);
        CHECK(build->exact() <= 12 * MIB + 2 * build->slack());
        // A file leaves its build when its pool leaves its meter.
        file->measure(nullptr);
        CHECK(build->fast() < 8 * MIB);
        CHECK(build->fast() >= 4 * MIB);
    }

    TEST_CASE("a pool many files add to their build counts once") {
        PoolBytes shared("meter build");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        shared.add(4 * MIB);
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < 4; ++t)
            threads.emplace_back([&] {
                for (int i = 0; i < 100; ++i) build->measure(shared.pool());
            });
        for (auto& t : threads) t.join();
        CHECK(build->fast() >= 4 * MIB);
        CHECK(build->fast() < 8 * MIB);
    }

    TEST_CASE("a file past its estimate takes room its build has") {
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(8 * MIB, build);
        file->measure(state.pool());
        state.add(8 * MIB);
        const std::uint64_t extended = trace::index::extended_caps();
        const std::uint64_t passed = trace::index::passed_items();
        CHECK(file->fits(4 * MIB));
        CHECK(trace::index::extended_caps() == extended + 1);
        CHECK(file->cap() >= 12 * MIB);
        CHECK(file->settle(0, "a test").has_value());
        CHECK(trace::index::passed_items() == passed);
        file->measure(nullptr);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // Two lifts of one file at once: the one that loses the race reads the
    // build again and lifts past the cap the other set.
    TEST_CASE("a lift that loses a race retries on the new cap") {
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(256 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(8 * MIB, build);
        file->measure(state.pool());
        state.add(8 * MIB);
        static FileCharge* racer = nullptr;
        racer = file.get();
        trace::index::g_lift_probe.store([] {
            trace::index::g_lift_probe.store(nullptr);
            REQUIRE(racer->fits(16 * MIB));
        });
        const std::uint64_t extended = trace::index::extended_caps();
        CHECK(file->fits(64 * MIB));
        trace::index::g_lift_probe.store(nullptr);
        CHECK(trace::index::extended_caps() == extended + 2);
        CHECK(file->cap() >= 72 * MIB);
        file->measure(nullptr);
    }
#endif

#if DFTRACER_UTILS_TEST_PROBES
    // A second publish of a file lands between the two updates of its first,
    // so it takes out what the first did not add yet.
    TEST_CASE("two publishes of a file that cross keep the build's sum") {
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(32 * MIB, build);
        file->measure(state.pool());
        static FileCharge* crossed = nullptr;
        static FileCharge* sum = nullptr;
        static PoolBytes* bytes = nullptr;
        static std::uint64_t between = 0;
        crossed = file.get();
        sum = build.get();
        bytes = &state;
        between = 0;
        state.add(8 * MIB);
        trace::index::g_publish_probe.store([] {
            trace::index::g_publish_probe.store(nullptr);
            bytes->free();
            crossed->exact();
            between = sum->fast();
        });
        file->exact();
        trace::index::g_publish_probe.store(nullptr);
        CHECK(between < MIB);
        CHECK(build->fast() < MIB);
        CHECK(build->fits(32 * MIB));
        file->measure(nullptr);
    }

    // A lift needs the file's open units, which its build counts too.
    TEST_CASE("a file with an open unit is lifted to the last of its build") {
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(8 * MIB, build);
        const auto open = file->open(16 * MIB);
        REQUIRE(open);
        CHECK(file->fits(48 * MIB));
        CHECK(file->cap() == 64 * MIB);
        CHECK_FALSE(file->fits(48 * MIB + 1));
    }
#endif

    // The slack of many threads passes the mark of a small file: an exact
    // read decides, so a file well under its mark is not due.
    TEST_CASE("a small file under its mark is not due on its slack alone") {
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(256 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        build->set_threads(16);
        auto file = dstd::make_shared<FileCharge>(8 * MIB, build);
        file->measure(state.pool());
        state.add(1 * MIB);
        REQUIRE(file->fast() + file->slack() > file->mark());
        CHECK_FALSE(file->due());
        state.add(8 * MIB);
        CHECK(file->due());
        file->measure(nullptr);
    }

    // Idle bytes go before a fold is told to write. A share of the cap may
    // stay, so a build at its mark keeps a few.
    TEST_CASE("a build past its mark on idle bytes is not due") {
        PoolBytes state("meter file");
        PoolBytes idle("meter idle");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(64 * MIB, build);
        file->measure(state.pool());
        build->measure(idle.pool());
        build->trim_with(
            [](void* bytes) { return static_cast<PoolBytes*>(bytes)->held(); },
            [](void* bytes) { static_cast<PoolBytes*>(bytes)->free(); }, &idle);
        idle.add(80 * MIB);
        CHECK_FALSE(file->due());
        CHECK(idle.held() == 0);
        idle.add(4 * MIB);
        state.add(62 * MIB);
        CHECK(file->due());
        CHECK(idle.held() == 4 * MIB);
        file->measure(nullptr);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // A build past its mark reads due at each edge. The parsers it uses are no
    // idle bytes, so none of those reads trims.
    TEST_CASE("bytes in use never start a trim") {
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(64 * MIB, build);
        PoolBytes idle("meter idle");
        build->measure(idle.pool());
        build->trim_with(
            [](void* bytes) { return static_cast<PoolBytes*>(bytes)->held(); },
            [](void* bytes) { static_cast<PoolBytes*>(bytes)->free(); }, &idle);
        idle.add(4 * MIB);
        file->count_outside(static_cast<std::int64_t>(80 * MIB));
        const auto trims = trace::index::audit::g_due_trims.load();
        for (int i = 0; i < 10; ++i) CHECK(file->due());
        CHECK(trace::index::audit::g_due_trims.load() == trims);
        CHECK(idle.held() == 4 * MIB);
        file->count_outside(-static_cast<std::int64_t>(80 * MIB));
        CHECK_FALSE(file->due());
    }
#endif

    // A file under its own mark takes no exact read, so only its edges tell
    // the build what it holds.
    TEST_CASE("a file under its mark makes its build due at an edge") {
        PoolBytes shared("meter build");
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(64 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        build->measure(shared.pool());
        auto file = dstd::make_shared<FileCharge>(48 * MIB, build);
        file->measure(state.pool());
        state.add(30 * MIB);
        shared.add(40 * MIB);
        REQUIRE(file->fast() + file->slack() < file->mark());
        CHECK(file->due());
        CHECK(build->fast() >= 70 * MIB);
        file->measure(nullptr);
    }

    TEST_CASE("a build past its cap lends nothing and fails its file") {
        PoolBytes shared("meter build");
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(16 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        build->measure(shared.pool());
        auto file = dstd::make_shared<FileCharge>(4 * MIB, build);
        file->measure(state.pool());
        shared.add(14 * MIB);
        state.add(4 * MIB);
        CHECK_FALSE(file->fits(4 * MIB));
        CHECK(file->cap() == 4 * MIB);
        const auto settled = file->settle(0, "a test edge");
        REQUIRE_FALSE(settled.has_value());
        CHECK(settled.error().is_code(common::ErrorCode::MemoryBudgetExceeded));
        CHECK(dstd::String(settled.error().message()).find("a test edge") !=
              dstd::String::npos);
        // One unit past by at most its allowance goes on, counted.
        const std::uint64_t passed = trace::index::passed_items();
        CHECK(file->settle(4 * MIB, "a test edge").has_value());
        CHECK(trace::index::passed_items() == passed + 1);
        file->measure(nullptr);
    }

    TEST_CASE("settle passes a unit by its allowance and fails past it") {
        PoolBytes state("meter file");
        auto charge = dstd::make_shared<FileCharge>(4 * MIB);
        charge->measure(state.pool());
        state.add(3 * MIB);
        CHECK(charge->settle(0, "an edge").has_value());
        state.add(3 * MIB);
        const std::uint64_t passed = trace::index::passed_items();
        CHECK(charge->settle(3 * MIB, "an edge").has_value());
        CHECK(trace::index::passed_items() == passed + 1);
        dftu_utils_test::expect_error(charge->settle(MIB, "an edge"),
                                      common::ErrorCode::MemoryBudgetExceeded);
        charge->measure(nullptr);
    }

    TEST_CASE("an oversized unit runs alone on its build's token") {
        PoolBytes state("meter file");
        auto build = dstd::make_shared<FileCharge>(32 * MIB, nullptr,
                                                   FileCharge::Level::Build);
        auto file = dstd::make_shared<FileCharge>(4 * MIB, build);
        file->measure(state.pool());
        REQUIRE(file->token().try_acquire(1));
        const std::uint64_t passed = trace::index::passed_items();
        auto room = file->open_oversized(16 * MIB, "a big unit");
        REQUIRE(room.has_value());
        CHECK(trace::index::passed_items() == passed + 1);
        CHECK(build->open_bytes() == 16 * MIB);
        // The token stays taken while the unit runs, and its end gives it
        // back.
        CHECK_FALSE(file->token().try_acquire(1));
        room->end();
        CHECK(build->open_bytes() == 0);
        REQUIRE(file->token().try_acquire(1));
        // Past what the build has room for: an error that names the unit,
        // with the token still the caller's.
        const auto refused = file->open_oversized(64 * MIB, "a big unit");
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().is_code(common::ErrorCode::MemoryBudgetExceeded));
        CHECK(dstd::String(refused.error().message()).find("a big unit") !=
              dstd::String::npos);
        CHECK_FALSE(file->token().try_acquire(1));
        file->token().release(1);
        file->measure(nullptr);
    }

    TEST_CASE("a file's ticket moves the mark below its spill window") {
        constexpr std::uint64_t BUDGET = std::uint64_t{256} << 20;
        trace::index::build::FileAdmission admission(BUDGET, 1, 0, 1);
        // A file much larger than the ticket spills most of what it holds.
        auto ticket = dftu_utils_test::ok(
            dftracer::utils::default_runtime()
                .submit(admission.admit(std::uint64_t{64} << 30))
                .get());
        const auto& build = ticket.charge()->parent();
        REQUIRE(build);
        const std::uint64_t pieces =
            2 * trace::index::build::ParseGate::piece_bytes(
                    trace::index::build::IndexFoldDriver::PARSE_PIECE_BYTES);
        const std::uint64_t window = std::max(
            ticket.elastic_bytes() /
                common::constants::file_admission::SPILL_WINDOW_DIVISOR,
            common::constants::file_admission::MIN_SPILL_RUN_BYTES);
        REQUIRE(window >
                common::constants::file_admission::MIN_SPILL_RUN_BYTES);
        REQUIRE(pieces + window <
                build->cap() /
                    common::constants::file_admission::PIECE_ROOM_DIVISOR);
        CHECK(build->mark() == build->cap() - pieces - window);
    }
}

TEST_SUITE("DesignA") {
    TEST_CASE("the peak stays under the budget at 2 and at 16 workers") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < SMALL_FILES; ++i)
            files.push_back(small_trace(env.dir(), i));

        const auto limit =
            trace::index::build::g_max_sink_bytes.exchange(SINK_LIMIT);
        const auto few = peak_of_build(files, env.dir() / "idx2", 2, BUDGET);
        const auto many = peak_of_build(files, env.dir() / "idx16", 16, BUDGET);
        trace::index::build::g_max_sink_bytes.store(limit);
        MESSAGE("peak live bytes: 2 workers "
                << few.bytes << " (" << few.in_flight
                << " files at once), 16 workers " << many.bytes << " ("
                << many.in_flight << " files at once)");
        CHECK(few.bytes < BUDGET + SLACK);
        CHECK(many.bytes < BUDGET + SLACK);
        CHECK(many.in_flight >= 4);
        CHECK(many.in_flight < 16);
        CHECK(few.in_flight <= 2);
    }

    TEST_CASE("one large file is granted a parse window of most workers") {
        constexpr std::size_t WORKERS = 8;
        // With one file in flight the gate grants a slot and the bytes for
        // every other worker, and no more.
        trace::index::build::ParseGate gate(nullptr, WORKERS);
        gate.file_in();
        REQUIRE(gate.spare_workers());
        std::size_t pieces = 0;
        memory::Reservation unused;
        gate.take_slot();
        ++pieces;
        while (gate.try_slot() && gate.try_piece(0, unused)) ++pieces;
        CHECK(pieces == WORKERS);
        CHECK_FALSE(gate.try_slot());
        for (std::size_t i = 0; i < pieces; ++i) gate.give_slot();

        trace::index::build::ParseGate busy(nullptr, WORKERS);
        for (std::size_t i = 0; i < WORKERS; ++i) busy.file_in();
        CHECK_FALSE(busy.spare_workers());
    }

    TEST_CASE(
        "a file's plaintext estimate is one function for index and view") {
        constexpr std::uint64_t PACKED = 3 << 20;
        CHECK(trace::index::build::FileAdmission::plaintext_estimate(
                  0, PACKED) == PACKED * common::constants::file_admission::
                                             PLAINTEXT_PER_COMPRESSED_BYTE);
        CHECK(trace::index::build::FileAdmission::plaintext_estimate(
                  50 << 20, PACKED) == (std::uint64_t{50} << 20));
    }

    TEST_CASE("the parse probes cost nothing and count only when enabled") {
        constexpr int BIG_LINES = SEGMENT_LINES * 8;
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        files.push_back(big_trace(env.dir(), "big", BIG_LINES, 0));

        trace::index::build::g_probe_parse.store(false);
        trace::index::build::g_max_parse_in_flight.store(0);
        const auto off = build_with(files, env.dir() / "off", 4, 0);
        REQUIRE(off.indexed == 1);
        CHECK(trace::index::build::g_max_parse_in_flight.load() == 0);

        trace::index::build::g_probe_parse.store(true);
        const auto on = build_with(files, env.dir() / "on", 4, 0);
        trace::index::build::g_probe_parse.store(false);
        REQUIRE(on.indexed == 1);
        CHECK(trace::index::build::g_max_parse_in_flight.load() >= 1);
        CHECK(trace::index::build::g_max_parse_in_flight.load() <= 5);
    }

    TEST_CASE("a parallel build equals a one worker build byte for byte") {
        constexpr std::size_t WORKERS = 8;
        constexpr int LINES = SEGMENT_LINES * 12;
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        files.push_back(big_trace(env.dir(), "a", LINES, 1));
        files.push_back(small_trace(env.dir(), 0));

        trace::index::build::g_probe_intern_order.store(true);
        trace::index::build::g_intern_order_digest.store(0);
        const auto one = build_with(files, env.dir() / "idx1", 1, 0);
        REQUIRE(one.indexed == files.size());
        const auto order = trace::index::build::g_intern_order_digest.load();
        const auto expect = dump_index(files[0], env.dir() / "idx1");
        for (int run = 0; run < 3; ++run) {
            const auto dir =
                env.dir() / (dstd::String("idx_par") + dstd::to_string(run));
            trace::index::build::g_intern_order_digest.store(0);
            const auto many = build_with(files, dir, WORKERS, 0);
            REQUIRE(many.indexed == files.size());
            check_same(expect, dump_index(files[0], dir), "8 workers");
            CHECK(trace::index::build::g_intern_order_digest.load() == order);
        }
        trace::index::build::g_probe_intern_order.store(false);
    }
}
