// SPDX-License-Identifier: MIT
// Spill files show their live bytes in the "spill" external slot. On a disk
// they are reported only, so they never take budget from a reservation.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/hooked_source.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <stdlib.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::int64_t MORSELS = 64;
constexpr std::int64_t ROWS = 2048;
constexpr std::int64_t LOOK_AT = 60;
// The sort holds MORSELS * ROWS * 16 bytes = 2 MiB: half the global budget and
// four times the sort's own.
constexpr std::size_t GLOBAL_BUDGET = MIB;
constexpr std::size_t SORT_BUDGET = GLOBAL_BUDGET / 2;
constexpr std::size_t SMALL_SORT_BUDGET = SORT_BUDGET / 4;

std::size_t spill_slot_bytes() {
    std::size_t total = 0;
    for (const memory::detail::ExternalStats& e :
         memory::detail::external_stats())
        if (e.name == "spill") total += e.bytes;
    return total;
}

// One splitmix64 step to spread bits, so spill files do not compress and their
// size follows the row count on every codec.
std::int64_t mix(std::uint64_t x) {
    return static_cast<std::int64_t>(dstd::hash::splitmix64(x));
}

std::int64_t cell_of(std::int64_t column, std::int64_t row) {
    return column == 0 ? mix(static_cast<std::uint64_t>(row))
                       : mix(~static_cast<std::uint64_t>(row));
}

// `morsels` morsels of `rows` rows of two columns of mixed bits. `hook` runs
// before morsel i is made.
class Hooked : public test_types::HookedSource {
   public:
    Hooked(std::int64_t morsels, std::int64_t rows, Hook hook)
        : HookedSource(morsels, rows, {"k", "v"}, cell_of, std::move(hook)) {}
};

struct Budget {
    explicit Budget(std::size_t bytes) {
        memory::Config c;
        c.budget = bytes;
        memory::configure(c);
    }
    ~Budget() { memory::configure(memory::Config{}); }
};

// A spill directory under the working directory, which is a disk in a build
// tree. The system temp directory may be tmpfs.
struct SpillDirVar {
    dstd::Path dir;
    dstd::Optional<dftu_utils_test::ScopedEnv> var;
    SpillDirVar() {
        dir = dstd::fs::current_path().value() /
              (dstd::fmt<"spill_external_{}">(::getpid()));
        REQUIRE(dstd::fs::remove_all(dir).has_value());
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        var.emplace("DFTRACER_UTILS_SPILL_DIR", dir);
    }
    ~SpillDirVar() { dstd::fs::remove_all(dir).discard(); }
};

}  // namespace

TEST_CASE("spill bytes show as external") {
    SpillDirVar var;
    const bool on_disk = !dftracer::utils::common::is_memory_filesystem(
        dftracer::utils::common::filesystem_kind(dstd::String(var.dir.str())));
    Budget budget(GLOBAL_BUDGET);
    REQUIRE(spill_slot_bytes() == 0);

    std::size_t seen = 0;
    std::size_t stats_external = 0;
    std::size_t free_budget = 0;
    memory::Status reserved = memory::Status::SlotTableFull;
    auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
        if (i != LOOK_AT) return;
        seen = spill_slot_bytes();
        stats_external = memory::detail::Manager::get().stats().external;
        memory::detail::Manager& m = memory::detail::Manager::get();
        const std::size_t held = m.root().reserved();
        free_budget = m.budget() > held ? m.budget() - held : 0;
        memory::PoolHandle pool = m.root().child("probe");
        REQUIRE(pool);
        reserved = pool->try_reserve(free_budget / 2).status();
    });
    {
        const DataFrame out = dftu_utils_test::ok(
            dftu_utils_test::run_here(LazyFrame::scan(source)
                                          .sort_by("k")
                                          .memory_budget(SORT_BUDGET)
                                          .collect()));
        CHECK(out.num_rows() == MORSELS * ROWS);
    }

    CHECK(seen > 0);
    CHECK(stats_external >= seen);
    if (on_disk) {
        // The spilled bytes exceed what the budget had left, so a reserve
        // that fits only succeeds when they are not counted.
        REQUIRE(seen > free_budget);
        CHECK(reserved == memory::Status::Ok);
    } else {
        MESSAGE("the working directory is tmpfs; spill bytes count there");
    }
    CHECK(spill_slot_bytes() == 0);
}

TEST_CASE("merged sort runs leave the spill slot before the query ends") {
    SpillDirVar var;
    REQUIRE(spill_slot_bytes() == 0);
    std::size_t before_merge = 0;
    auto source = dstd::make_shared<Hooked>(MORSELS, ROWS, [&](std::int64_t i) {
        if (i == MORSELS - 1) before_merge = spill_slot_bytes();
    });
    // The small budget cuts about 64 runs and merges them four at a time, so
    // two merge passes run before the first row comes out.
    dstd::UniquePtr<Cursor> cursor =
        dftu_utils_test::ok(LazyFrame::scan(source)
                                .sort_by("k")
                                .memory_budget(SMALL_SORT_BUDGET)
                                .open_cursor());
    dstd::Optional<Morsel> first = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(cursor->next(ROWS)).get());
    REQUIRE(first.has_value());
    const std::size_t after_merge = spill_slot_bytes();
    REQUIRE(before_merge > 0);
    CHECK(after_merge > 0);
    // Without a release the merged runs add to the runs they replace, which
    // at least doubles the gauge. With it the gauge holds about one copy.
    CHECK(after_merge < before_merge + before_merge / 2);
    first.reset();
    cursor.reset();
    CHECK(spill_slot_bytes() == 0);
}
