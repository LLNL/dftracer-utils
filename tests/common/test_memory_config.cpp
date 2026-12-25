// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <doctest/doctest.h>
#include <scoped_env.h>

#include <cstdlib>

using namespace dftracer::utils;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

void clear_memory_env() {
    for (const char* name :
         {dftracer::utils::common::constants::memory_settings::BUDGET_ENV,
          dftracer::utils::common::constants::memory_settings::HARD_LIMIT_ENV,
          dftracer::utils::common::constants::memory_settings::
              LIMIT_HEADROOM_ENV,
          dftracer::utils::common::constants::memory_settings::
              SPILL_HEADROOM_ENV}) {
        ::unsetenv(name);
    }
}

/// The four memory variables, each set until this goes out of scope.
struct MemoryEnv {
    MemoryEnv(dstd::CStringView budget, dstd::CStringView cap,
              dstd::CStringView limit, dstd::CStringView spill)
        : budget_var(
              dftracer::utils::common::constants::memory_settings::BUDGET_ENV,
              budget),
          cap_var(dftracer::utils::common::constants::memory_settings::
                      HARD_LIMIT_ENV,
                  cap),
          limit_var(dftracer::utils::common::constants::memory_settings::
                        LIMIT_HEADROOM_ENV,
                    limit),
          spill_var(dftracer::utils::common::constants::memory_settings::
                        SPILL_HEADROOM_ENV,
                    spill) {}
    dftu_utils_test::ScopedEnv budget_var;
    dftu_utils_test::ScopedEnv cap_var;
    dftu_utils_test::ScopedEnv limit_var;
    dftu_utils_test::ScopedEnv spill_var;
};

}  // namespace

TEST_CASE("unset variables leave every field at its default") {
    clear_memory_env();
    auto config = common::memory_config_from_env();
    REQUIRE(config);
    CHECK(config->budget == 0);
    CHECK(config->hard_cap == 0);
    CHECK(config->limit_headroom == 0);
    CHECK(config->spill_headroom == 0);
}

TEST_CASE("values read as bytes or with a unit") {
    clear_memory_env();
    MemoryEnv env("67108864", "1GiB", "300MB", "5MB");
    auto config = common::memory_config_from_env();
    REQUIRE(config);
    CHECK(config->budget == 64 * MIB);
    CHECK(config->hard_cap == 1024 * MIB);
    CHECK(config->limit_headroom == 300 * MIB);
    CHECK(config->spill_headroom == 5 * MIB);
}

TEST_CASE("a bad value is refused and names its variable") {
    clear_memory_env();
    for (const char* name :
         {dftracer::utils::common::constants::memory_settings::BUDGET_ENV,
          dftracer::utils::common::constants::memory_settings::HARD_LIMIT_ENV,
          dftracer::utils::common::constants::memory_settings::
              LIMIT_HEADROOM_ENV,
          dftracer::utils::common::constants::memory_settings::
              SPILL_HEADROOM_ENV}) {
        for (const char* bad : {"12 parsecs", "-5", "lots"}) {
            dftu_utils_test::ScopedEnv var(name, bad);
            auto config = common::memory_config_from_env();
            REQUIRE_FALSE(config);
            CHECK(config.error().is_code(common::ErrorCode::InvalidArgument));
            CHECK(config.error().message().find(name) != dstd::String::npos);
            CHECK(config.error().message().find(bad) != dstd::String::npos);
        }
    }
}

TEST_CASE("memory statuses map to error codes") {
    static_assert(common::error_code_of(memory::Status::OverBudget) ==
                  dftracer::utils::common::ErrorCode::MemoryBudgetExceeded);
    const dstd::Pair<memory::Status, common::ErrorCode> cases[] = {
        {memory::Status::OverBudget, common::ErrorCode::MemoryBudgetExceeded},
        {memory::Status::OverCap, common::ErrorCode::MemoryBudgetExceeded},
        {memory::Status::Pending, common::ErrorCode::MemoryBudgetExceeded},
        {memory::Status::PoolTableFull, common::ErrorCode::Internal},
        {memory::Status::SlotTableFull, common::ErrorCode::Internal},
        {memory::Status::Ok, common::ErrorCode::Unknown},
        {memory::Status::Cancelled, common::ErrorCode::Unknown},
    };
    for (const auto& [status, code] : cases) {
        CAPTURE(static_cast<int>(status));
        CHECK(common::error_code_of(status) == code);
    }

    CHECK(dstd::String(common::error_code_name(
              dftracer::utils::common::ErrorCode::MemoryBudgetExceeded)) ==
          "MEMORY_BUDGET_EXCEEDED");
    CHECK(common::condition_of(
              dftracer::utils::common::ErrorCode::MemoryBudgetExceeded) ==
          dstd::Condition::OutOfMemory);
}

TEST_CASE("a failed reservation maps to the budget error") {
    memory::Config c;
    c.budget = 64 * MIB;
    memory::configure(c);
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("config");
    memory::Reservation over =
        memory::detail::PoolAccess::reserve(*pool, 65 * MIB);
    REQUIRE_FALSE(over);
    CHECK(common::error_code_of(over.status()) ==
          common::ErrorCode::MemoryBudgetExceeded);
    memory::configure(memory::Config{});
}

// The only test case that calls configure_memory_from_env: it applies once
// per process.
TEST_CASE("env values reach memory::configure once per process") {
    clear_memory_env();
    MemoryEnv env("512MB", "8GB", "10MB", "5MB");
    REQUIRE(common::configure_memory_from_env());
    memory::Config applied = memory::config();
    CHECK(applied.budget == 512 * MIB);
    CHECK(applied.hard_cap == 8 * 1024 * MIB);
    CHECK(applied.limit_headroom == 10 * MIB);
    CHECK(applied.spill_headroom == 5 * MIB);

    ::setenv(dftracer::utils::common::constants::memory_settings::BUDGET_ENV,
             "nonsense", 1);
    CHECK(common::configure_memory_from_env());
    CHECK(memory::config().budget == 512 * MIB);
    memory::configure(memory::Config{});
}
