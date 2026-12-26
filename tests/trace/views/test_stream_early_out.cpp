// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_source.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <trace/views/test_view_common.h>
#include <unistd.h>

#include <chrono>
#include <memory>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

namespace {

// A sentinel captured by the source View's cancel predicate. The predicate is
// copied into the plan, the plan into the View the scan coroutine owns, so the
// last strong reference dies with that coroutine's frame: the weak_ptr expiring
// means the producer actually finished.
struct ProducerSentinel {
    dstd::SharedPtr<int> strong = dstd::make_shared<int>(0);
    dstd::WeakPtr<int> weak = strong;
};

bool wait_until_expired(const dstd::WeakPtr<int>& w) {
    for (int i = 0; i < 400 && !w.expired(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    return w.expired();
}

trace::views::detail::ScanPlan repeated_trace() {
    const auto& t = test_view_common::shared_trace();
    return trace::views::detail::scan::from_files(
        dstd::Vector<ViewFile>(12, ViewFile{t.gz, t.idx}));
}

}  // namespace

TEST_SUITE("View - streaming early-out") {
    TEST_CASE("a parked ordered scan stops without another pull") {
        auto stop = dstd::make_shared<coro::AsyncEvent>();
        ProducerSentinel sentinel;
        dataframe::ScanRequest req;
        req.ordered = true;
        req.memory_budget = 1;
        req.projection = {"pid"};
        auto cursor = ok(ViewSource(trace::views::detail::scan::cancel_when(
                                        repeated_trace(),
                                        [stop, keep = sentinel.strong] {
                                            return stop->is_set();
                                        }))
                             .scan(req))
                          .cursor;
        sentinel.strong.reset();
        auto first = ok(cursor->next(1).get());
        REQUIRE(first);
        CHECK(first->rows == 1);
        ::usleep(20000);
        REQUIRE_FALSE(sentinel.weak.expired());
        SUBCASE("drop") {
            cursor.reset();
            CHECK(wait_until_expired(sentinel.weak));
        }
        SUBCASE("predicate") {
            stop->set();
            CHECK(wait_until_expired(sentinel.weak));
            auto rows = first->rows;
            while (auto part = ok(cursor->next(0).get())) rows += part->rows;
            CHECK(rows >= 50);
            CHECK(rows < 600);
        }
    }

    TEST_CASE("stopping a pending pull stops its ordered producer") {
        auto release = dstd::make_shared<coro::AsyncEvent>();
        ProducerSentinel sentinel;
        dataframe::ScanRequest req;
        req.ordered = true;
        req.memory_budget = 1;
        req.projection = {"pid"};
        auto cursor = ok(ViewSource(trace::views::detail::scan::cancel_when(
                                        repeated_trace(),
                                        [release, keep = sentinel.strong] {
                                            while (!release->is_set())
                                                ::usleep(1000);
                                            return false;
                                        }))
                             .scan(req))
                          .cursor;
        sentinel.strong.reset();
        Runtime reader(1);
        coro::StopSource cancel;
        coro::AsyncEvent started;
        auto pull = [&]() -> coro::CoroTask<dataframe::MorselResult> {
            started.set();
            co_return co_await cursor->next(1);
        };
        auto read =
            reader.submit(coro::with_stop_token(pull(), cancel.token()));
        for (int i = 0; i < 4000 && !started.is_set(); ++i) ::usleep(1000);
        // The one worker takes this task only once the pull waits for rows.
        auto idle = []() -> coro::CoroTask<void> { co_return; };
        dftu_utils_test::ok(reader.submit(idle()).get());
        cancel.request_stop(reader.executor());
        release->set();
        REQUIRE(started.is_set());
        expect_condition(read.get(), dstd::Condition::Cancelled);
        CHECK(wait_until_expired(sentinel.weak));
        // A stopped pull lost its place: the next one must not look like the
        // end.
        expect_condition(reader.submit(cursor->next(1)).get(),
                         dstd::Condition::Cancelled);
    }

    TEST_CASE("ordered stream on temporary loops" * doctest::skip()) {
        fresh_process::announce();
        auto plan = trace::views::detail::scan::ordered(repeated_trace());
        auto gen = trace::views::detail::scan::stream(
            trace::views::detail::scan::memory_budget(plan, 1), 50);
        auto pull = [&]() -> coro::CoroTask<int> {
            auto part = co_await gen.next();
            if (!part) co_return 0;
            REQUIRE(part->has_value());
            co_return static_cast<int>((*part)->num_rows());
        };
        coro::set_blocking_executor(nullptr);
        REQUIRE(ok(pull().get()) == 50);
        auto& pool = default_runtime();
        for (int i = 1; i < 12; ++i) CHECK(ok(pool.submit(pull()).get()) == 50);
        CHECK(ok(pool.submit(pull()).get()) == 0);
    }

    TEST_CASE("an ordered producer survives the loop that opened it") {
        CHECK(fresh_process::run("ordered stream on temporary loops", 15000)
                  .ok());
    }

    TEST_CASE("abandoning a stream stops the scan behind it") {
        TestEnvironment env(200);
        // Enough members that a whole-trace scan needs many units, and a byte
        // budget small enough that the producer must wait on the consumer.
        dstd::Path gz =
            test_view_common::create_multimember_trace(env, 4000, 512);
        dstd::Path idx = determine_index_path(gz);

        ProducerSentinel sentinel;
        {
            View v =
                View::from_file(dstd::Path(gz), idx)
                    .memory_budget(4096)
                    .cancel_when([keep = sentinel.strong] { return false; });

            auto pulled = dftu_utils_test::ok(
                dftracer::utils::default_runtime()
                    .submit([](View vv) -> coro::CoroTask<std::int64_t> {
                        auto gen = vv.stream(64);
                        auto first = co_await gen.next();
                        co_return first
                            ? dftu_utils_test::ok(std::move(*first)).num_rows()
                            : 0;
                    }(v))
                    .get());
            CHECK(pulled > 0);
        }
        sentinel.strong.reset();

        // Before the fix the producer kept scanning into a channel nobody
        // drained and then parked forever in the budget semaphore, so this
        // reference never dropped.
        CHECK(wait_until_expired(sentinel.weak));
    }

    TEST_CASE("a fully drained stream still returns every row") {
        TestEnvironment env(200);
        dstd::Path gz =
            test_view_common::create_multimember_trace(env, 500, 512);
        dstd::Path idx = determine_index_path(gz);
        View v = View::from_file(dstd::Path(gz), idx).memory_budget(4096);

        const std::int64_t rows = dftu_utils_test::ok(
            dftracer::utils::default_runtime()
                .submit([](View vv) -> coro::CoroTask<std::int64_t> {
                    std::int64_t n = 0;
                    auto gen = vv.stream(64);
                    while (true) {
                        auto chunk = co_await gen.next();
                        if (!chunk) break;
                        n += dftu_utils_test::ok(std::move(*chunk)).num_rows();
                    }
                    co_return n;
                }(v))
                .get());
        CHECK(rows == 500);
    }
}
