// SPDX-License-Identifier: MIT
// Every task runs on the one process runtime. An explicit eager or elastic
// setting sets the mode of its pool, a configure that sets none keeps it, and
// DFTRACER_UTILS_ELASTIC decides the mode of a new runtime. The observable is
// the live worker count.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;

namespace {

constexpr std::size_t THREADS = 4;

std::size_t live_workers() {
    return default_runtime().progress().workers.size();
}

// An eager pool starts at its full compute width. Nothing clamps that to the
// core count - a pool asked for THREADS workers runs THREADS of them even on a
// host with fewer cores (blocking coroutines need a real thread each). Valgrind
// mode is the one exception: it caps the pool at 2 to bound thread churn.
std::size_t eager_full_width() {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return THREADS < 2 ? THREADS : 2;
#else
    return THREADS;
#endif
}

// Waits up to five seconds for the pool to reach `want` live workers.
bool settles_at(std::size_t want) {
    const auto deadline = dstd::steady_now() + std::chrono::seconds(5);
    while (live_workers() != want) {
        if (dstd::steady_now() > deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return true;
}

// In a fork child, which makes its own runtime: the live workers of the first
// configure under `env`, as the exit status.
std::size_t first_runtime_workers(dstd::CStringView env) {
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        const dftu_utils_test::ScopedEnv set("DFTRACER_UTILS_ELASTIC", env);
        configure_default_runtime({.threads = THREADS});
        ::_exit(static_cast<int>(live_workers()));
    }
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    REQUIRE(WIFEXITED(status));
    return static_cast<std::size_t>(WEXITSTATUS(status));
}

}  // namespace

TEST_SUITE("RuntimeElasticity") {
    TEST_CASE("eager runs the full width and unset keeps it") {
        configure_default_runtime({.threads = THREADS, .eager = true});
        CHECK(live_workers() == eager_full_width());
        configure_default_runtime({.threads = THREADS});
        CHECK(live_workers() == eager_full_width());
    }

    TEST_CASE("elastic lets an eager pool settle at its floor") {
        configure_default_runtime({.threads = THREADS, .eager = true});
        REQUIRE(live_workers() == eager_full_width());
        configure_default_runtime({.threads = THREADS, .eager = false});
        CHECK(settles_at(1));
    }

    TEST_CASE("the env decides the mode of a new runtime") {
#ifdef DFTRACER_UTILS_TSAN_ENABLED
        // ThreadSanitizer stops a child of a multi-threaded fork that starts
        // a thread, which this child must.
        MESSAGE("not run under ThreadSanitizer");
        return;
#endif
        CHECK(first_runtime_workers("0") == eager_full_width());
        CHECK(first_runtime_workers("1") == 1);
    }
}
