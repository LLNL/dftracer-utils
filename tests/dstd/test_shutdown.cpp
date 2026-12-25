// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstddef>

using namespace dftracer::utils;

namespace {

dstd::Vector<dstd::String> g_ran;

void record(dstd::StringView what) { g_ran.emplace_back(what); }

void close_once() noexcept { record("close once"); }

}  // namespace

TEST_CASE("shutdown runs the stages in order and each stage in reverse") {
    CHECK(dstd::add_shutdown_hook(dstd::ShutdownStage::CloseStores,
                                  []() noexcept { record("close 1"); }));
    dstd::add_shutdown_hook(dstd::ShutdownStage::StopRuntime,
                            []() noexcept { record("stop 1"); });
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                            []() noexcept { record("free 1"); });
    dstd::add_shutdown_hook(dstd::ShutdownStage::CloseStores,
                            []() noexcept { record("close 2"); });
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                            []() noexcept { record("free 2"); });
    dstd::add_shutdown_hook(dstd::ShutdownStage::StopRuntime,
                            []() noexcept { record("stop 2"); });
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches, []() noexcept {
        record("nested");
        dstd::shutdown();
        record("nested done");
    });

    for (int i = 0; i < 2; ++i)
        CHECK(dstd::add_shutdown_hook(dstd::ShutdownStage::CloseStores,
                                      &close_once));

    dstd::shutdown();

    const dstd::Vector<dstd::String> want = {
        "close once", "close 2",     "close 1", "stop 2", "stop 1",
        "nested",     "nested done", "free 2",  "free 1"};
    CHECK(g_ran == want);
}

TEST_CASE("a second shutdown runs nothing") {
    const dstd::Vector<dstd::String> after_first = g_ran;

    CHECK(dstd::shutdown_started());
    CHECK_FALSE(dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                                        []() noexcept { record("late"); }));
    dstd::shutdown();

    CHECK(g_ran == after_first);
}

TEST_CASE("a child of a fork can add a hook while threads of its parent did") {
    // Once shutdown began, an add only takes the lock.
    dstd::shutdown();
    const auto add = [] {
        return dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                                       []() noexcept {});
    };
    std::atomic<bool> done{false};
    const auto run = [&] {
        while (!done.load()) add();
    };
    dstd::Thread first(run);
    dstd::Thread second(run);
    int status = 0;
    for (int i = 0; i < 200 && status == 0; ++i) {
        const pid_t pid = ::fork();
        if (pid == 0) {
            ::alarm(10);
            ::_exit(add() ? 1 : 0);
        }
        if (pid < 0 || ::waitpid(pid, &status, 0) != pid) status = -1;
    }
    done.store(true);
    first.join();
    second.join();
    // SIGALRM is a child that hung on the lock.
    INFO("signal=" << WTERMSIG(status) << " exit code=" << WEXITSTATUS(status));
    CHECK(status == 0);
}
