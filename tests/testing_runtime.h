// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TESTING_RUNTIME_H
#define DFTRACER_UTILS_TESTS_TESTING_RUNTIME_H

// Runtime plumbing shared by the tests that drive coroutines. Kept out of
// testing_utilities.h so the 160-odd tests that never touch the runtime do not
// pay for its headers.

#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/runtime.h>
#include <task_result.h>

#include <cstddef>
#include <type_traits>
#include <utility>

namespace dftu_utils_test {

/// The width a pool of @p n threads gets. Valgrind mode caps every compute and
/// I/O pool at two threads, so a test that checks a width asks for this one.
constexpr std::size_t pool_width(std::size_t n) {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return n < 2 ? n : 2;
#else
    return n;
#endif
}

/// True in a sanitizer build and in Valgrind mode, where a step takes 5 to 50
/// times as long. A test of much data takes less of it there, and a wait for
/// another thread gets no short limit.
#if defined(DFTRACER_UTILS_VALGRIND_MODE) || defined(__SANITIZE_THREAD__) || \
    defined(__SANITIZE_ADDRESS__)
inline constexpr bool SLOW_BUILD = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
inline constexpr bool SLOW_BUILD = true;
#else
inline constexpr bool SLOW_BUILD = false;
#endif
#else
inline constexpr bool SLOW_BUILD = false;
#endif

/// Run `fn` as a coroutine on a private Runtime and block until it finishes.
/// The runtime is shut down before returning, so anything the body spawned has
/// completed by then. `tag` names the submission in the runtime's logs.
template <typename Fn>
void run_coro(Fn&& fn, dftracer::utils::dstd::StringView tag = "test") {
    dftracer::utils::Runtime rt(4);
    ok(rt.submit(dftracer::utils::coro::with_scope(std::forward<Fn>(fn)), tag)
           .wait());
    rt.shutdown();
}

/// Runs `fn` in a task scope as the task `name` on a private Runtime of the
/// default width, blocks until it ends and ends the test when it failed.
template <typename Fn>
void block_on_scope(dftracer::utils::dstd::StringView name, Fn&& fn) {
    dftracer::utils::Runtime rt;
    ok(rt.block_on(dftracer::utils::coro::named(
        name, dftracer::utils::coro::with_scope(std::forward<Fn>(fn)))));
}

/// Drives the task on the calling thread, as get() did before it used the
/// process pool. Gives the value of the task, and ends the test when the task
/// stopped.
template <class T>
T run_here(dftracer::utils::coro::CoroTask<T> task) {
    dftracer::utils::coro::RunLoop loop;
    dftracer::utils::coro::CurrentScope bind{loop};
    auto result = task.get();
    if constexpr (std::is_same_v<decltype(result), T>) {
        return result;
    } else {
        return ok(std::move(result));
    }
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_TESTING_RUNTIME_H
