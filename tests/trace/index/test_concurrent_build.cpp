// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_write_lock.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

std::mutex g_mutex;
std::condition_variable g_cv;
int g_arrived = 0;
bool g_overlapped = false;

// The first build to parse its file waits here for a second one to parse a
// file, as long as the second one can. A second build that waits for the first
// on the lock does not come, so the first goes on after the delay.
void hold_first_build() {
    std::unique_lock<std::mutex> lock(g_mutex);
    const int mine = ++g_arrived;
    g_cv.notify_all();
    if (mine == 1) {
        g_cv.wait_for(lock, std::chrono::seconds(1),
                      [] { return g_arrived >= 2; });
        g_overlapped = g_arrived >= 2;
    }
}

// Runs `first`, and `second` once the first is held at the probe. Both must
// succeed, and the second must not have reached the probe while the first was
// held.
template <class First, class Second>
void run_overlapping(First first, Second second, dstd::StringView what) {
    INFO(doctest::String(what.data(), static_cast<unsigned>(what.size())));
    g_arrived = 0;
    g_overlapped = false;
    trace::index::build::g_before_write_probe.store(&hold_first_build);
    bool first_ok = false;
    bool second_ok = false;
    dstd::Thread first_thread([&] { first_ok = first(); });
    {
        std::unique_lock<std::mutex> lock(g_mutex);
        REQUIRE(g_cv.wait_for(lock, std::chrono::seconds(30),
                              [] { return g_arrived >= 1; }));
    }
    dstd::Thread second_thread([&] { second_ok = second(); });
    first_thread.join();
    second_thread.join();
    trace::index::build::g_before_write_probe.store(nullptr);
    CHECK(first_ok);
    CHECK(second_ok);
    CHECK_FALSE(g_overlapped);
}

bool build_files(Runtime& rt, dstd::StringView file) {
    IndexerOptions options;
    options.runtime = &rt;
    auto opened = Indexer::open({dstd::String(file)}, options);
    if (!opened) return false;
    auto built = opened->build();
    return built.has_value() && built->needs_work.empty();
}

bool build_directory(Runtime& rt, dstd::PathView directory) {
    trace::index::build::ResolveAndBuildInput in;
    in.directory = dstd::Path(directory);
    in.require_checkpoints = true;
    return rt
        .submit(trace::index::build::resolve_and_build_index(std::move(in)))
        .get()
        .has_value();
}

}  // namespace

TEST_SUITE("trace/index/concurrent_build") {
    // A store that an earlier case left open stays in a child on purpose.
    TEST_CASE("idle tables at a fork" * doctest::skip()) {
        fresh_process::announce();
        build::index_write_mutex("free");
        SUBCASE("after idle schema detection") {
            dftu_utils_test::TestEnvironment env;
            REQUIRE(
                detect_file_schema(env.create_dft_test_file(1)).has_value());
        }
        SUBCASE("without schema detection") {}
        const pid_t child = ::fork();
        if (child == 0) {
            memory::detail::set_exit_check(true);
            ::exit(0);
        }
        REQUIRE(child > 0);
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        REQUIRE_MESSAGE(WIFEXITED(status), "child wait status ", status);
        CHECK(WEXITSTATUS(status) == 0);
    }

    TEST_CASE("a child frees the index locks that no one held at the fork") {
        CHECK(fresh_process::run("idle tables at a fork").ok());
    }

    TEST_CASE("a child builds an index while a parent thread holds its lock") {
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = env.create_dft_test_gzip_file(20);
        const auto root = trace::internal::determine_index_path(trace);
        auto& mutex = build::index_write_mutex(build::index_write_key(root));
        const auto take = [&]() -> coro::CoroTask<void> {
            co_await mutex.lock();
        };
        dftu_utils_test::run_here(take());
        const coro::AsyncMutexGuard held(mutex);
        pid_t child = -1;
        dstd::Thread other([&] {
            child = ::fork();
            if (child == 0) {
                ::alarm(dftu_utils_test::SLOW_BUILD ? 120 : 30);
                Runtime rt(2);
                dftu_utils_test::exit_forked_child(
                    build_files(rt, trace.str()) ? 0 : 1);
            }
        });
        other.join();
        REQUIRE(child > 0);
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        REQUIRE_MESSAGE(WIFEXITED(status), "child wait status ", status);
        CHECK(WEXITSTATUS(status) == 0);
    }

    TEST_CASE("a build that starts while another builds the same index waits") {
        Runtime rt(4);
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = env.create_dft_test_gzip_file(2000);
        const dstd::String path{dstd::StringView(trace.str())};
        run_overlapping([&] { return build_files(rt, path); },
                        [&] { return build_files(rt, path); }, "same spelling");
        auto ix = dftu_utils_test::ok(Indexer::open({path}, [&] {
            IndexerOptions o;
            o.runtime = &rt;
            return o;
        }()));
        CHECK(dftu_utils_test::ok(ix.status()).needs_work.empty());
        rt.shutdown();
    }

    TEST_CASE("two builds of one directory input wait for each other") {
        Runtime rt(4);
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = env.create_dft_test_gzip_file(2000);
        const dstd::String dir{dstd::Path(trace).view().parent().str()};
        run_overlapping([&] { return build_directory(rt, dir); },
                        [&] { return build_directory(rt, dir); }, "directory");
        rt.shutdown();
    }

    TEST_CASE("two spellings of one index root share one lock") {
        Runtime rt(4);
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = env.create_dft_test_gzip_file(2000);
        const dstd::PathView file{dstd::StringView(trace.str())};
        const dstd::String parent{file.parent().str()};
        const dstd::String name{file.filename()};
        const dstd::String plain{file.str()};
        const dstd::Path dotted = dstd::PathView(parent) / "." / name;
        REQUIRE(plain != dotted.str());
        run_overlapping([&] { return build_files(rt, plain); },
                        [&] { return build_files(rt, dotted.str()); },
                        "dotted");

        // Another file, by a path relative to the working directory and by its
        // absolute path.
        const auto other = env.create_dft_test_gzip_file(2100);
        // The working directory is a real path, so the relative and the
        // absolute spelling name one directory for the store too.
        char* real = ::realpath(dstd::String(other.str()).c_str(), nullptr);
        REQUIRE(real != nullptr);
        const dstd::String absolute{real};
        ::free(real);
        const dstd::PathView other_file{absolute};
        const dstd::String above{other_file.parent().parent().str()};
        const dstd::Path relative =
            dstd::PathView(other_file.parent().filename()) /
            other_file.filename();
        char* here = ::getcwd(nullptr, 0);
        REQUIRE(here != nullptr);
        REQUIRE(::chdir(above.c_str()) == 0);
        run_overlapping([&] { return build_files(rt, relative.str()); },
                        [&] { return build_files(rt, absolute); }, "relative");
        REQUIRE(::chdir(here) == 0);
        ::free(here);
        rt.shutdown();
    }
}
