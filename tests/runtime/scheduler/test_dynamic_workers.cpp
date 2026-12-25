// SPDX-License-Identifier: MIT
// Phase-1 mechanism test for the elastic runtime: add_worker/retire_worker on
// ThreadPoolExecutor must be safe under a live stream of work - no stranded
// task, no crash, no UB. Run under the asan/tsan presets for the real value:
// worker churn while the shared run queue is being drained.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/cpu_limits.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/scheduler/thread_pool_executor.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <runtime/scheduler/gated_tasks.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <thread>

using namespace dftracer::utils;

namespace {

using scheduler_test::bump;
using scheduler_test::gated;

constexpr std::size_t HALF_RUN = memory::detail::HEAP_PAGE_SIZE + 5000;
constexpr int HALF_BLOCKS = 64;

enum class Hold : int { No, Still, Busy };

// Holds its worker until *go, then leaves that worker's heap with idle pages:
// every other block is freed, so its spans stay in the heap. It then stays as
// long as `hold` says, and takes and frees a block all the time with Busy.
coro::CoroTask<void> hold_half(std::atomic<int>* started, std::atomic<bool>* go,
                               std::atomic<int>* done,
                               dstd::Vector<void*>* kept,
                               int count = HALF_BLOCKS,
                               std::atomic<Hold>* hold = nullptr) {
    started->fetch_add(1, std::memory_order_acq_rel);
    while (!go->load(std::memory_order_acquire)) std::this_thread::yield();
    void* blocks[HALF_BLOCKS];
    for (int i = 0; i < count; ++i) {
        blocks[i] = memory::detail::page_allocate(HALF_RUN, 16);
        std::memset(blocks[i], 1, HALF_RUN);
    }
    for (int i = 0; i < count; ++i) {
        if (i % 2 == 0)
            memory::detail::page_deallocate(blocks[i], HALF_RUN);
        else
            kept->push_back(blocks[i]);
    }
    done->fetch_add(1, std::memory_order_release);
    while (hold != nullptr) {
        const Hold now = hold->load(std::memory_order_acquire);
        if (now == Hold::No) break;
        if (now == Hold::Still)
            std::this_thread::yield();
        else
            memory::detail::page_deallocate(
                memory::detail::page_allocate(HALF_RUN, 16), HALF_RUN);
    }
    co_return;
}

// Leaves idle pages in the heap of each of up to `most` workers and then asks
// for most of them at a cap that is full, as a step in memory does after one
// that went through disk. Meanwhile the workers park, or free with Hold::Busy.
// A refusal ends the process.
void take_idle_pages_of(int most, Hold meanwhile) {
    constexpr std::size_t PAGE = memory::detail::HEAP_PAGE_SIZE;
    // Below the bound past which a heap purges as it frees.
    constexpr int IDLE_PAGES = 256;
    // The first block of this thread maps nothing at the full cap.
    memory::detail::deallocate(memory::detail::allocate(HALF_RUN, 16));
    Runtime rt(ExecutorConfig{
        .thread_count = common::default_worker_threads(
            static_cast<std::size_t>(most), common::thread_room()),
        .io_pool_size = 1});
    // A limit of the host or DFTRACER_UTILS_THREADS can give another count.
    const std::size_t count =
        static_cast<ThreadPoolExecutor*>(rt.executor())->live_workers();
    const int workers = static_cast<int>(count);
    REQUIRE(workers > 0);
    const int blocks = std::clamp(IDLE_PAGES / workers, 2, HALF_BLOCKS);
    std::atomic<int> started{0};
    std::atomic<bool> go{false};
    std::atomic<int> done{0};
    dstd::Vector<dstd::Vector<void*>> kept(count);
    for (auto& k : kept) k.reserve(HALF_BLOCKS);
    // Still until the cap is set, so no worker parks and purges before that.
    std::atomic<Hold> hold{Hold::Still};
    for (auto& k : kept)
        rt.submit(hold_half(&started, &go, &done, &k, blocks, &hold));
    while (started.load(std::memory_order_acquire) < workers)
        std::this_thread::yield();
    go.store(true, std::memory_order_release);
    while (done.load(std::memory_order_acquire) < workers)
        std::this_thread::yield();
    const std::size_t idle = memory::detail::page_idle_backed();
    memory::detail::set_hard_cap(memory::detail::backed_total() + PAGE);
    CHECK(idle >= static_cast<std::size_t>(workers * blocks) * PAGE / 2);
    hold.store(meanwhile, std::memory_order_release);
    // Half of what is idle, in runs that no worker's heap can hand over.
    dstd::Vector<void*> got;
    const std::size_t runs = idle / 2 / (8 * PAGE);
    got.reserve(runs);
    for (std::size_t i = 0; i < runs; ++i)
        got.push_back(memory::detail::allocate(8 * PAGE, 16));
    hold.store(Hold::No, std::memory_order_release);
    rt.wait_all();
    memory::configure(memory::Config{});
    for (void* p : got) memory::detail::deallocate(p);
    for (auto& k : kept)
        for (void* b : k) memory::detail::page_deallocate(b, HALF_RUN);
}

// Submits a gated burst and returns the largest pool seen before the release.
std::size_t peak_under_backlog(Runtime& rt, ThreadPoolExecutor* exec,
                               std::atomic<int>* done, int n) {
    std::atomic<bool> go{false};
    for (int i = 0; i < n; ++i) rt.submit(gated(&go, done));
    auto deadline = dstd::steady_now() + std::chrono::seconds(10);
    std::size_t peak = exec->live_workers();
    while (peak <= 1 && dstd::steady_now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        peak = std::max(peak, exec->live_workers());
    }
    go.store(true, std::memory_order_release);
    rt.wait_all();
    return peak;
}

// Waits on the pool, as a blocking get() inside a task does, for an event
// that only the blocked worker sets.
coro::CoroTask<void> event_wait(coro::AsyncEvent* event) {
    co_await event->wait();
}

coro::CoroTask<void> get_event(coro::AsyncEvent* event) {
    dftu_utils_test::ok(event_wait(event).get());
    co_return;
}

coro::CoroTask<void> block_then_set(Runtime* rt, coro::AsyncEvent* event,
                                    TaskHandle* waiter) {
    *waiter = rt->submit(get_event(event));
    {
        // Long past the handoff, so a second worker runs the waiter and parks.
        coro::BlockingRegion region;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    event->set();
    co_return;
}

#if DFTRACER_UTILS_TEST_PROBES
// Leaves its worker with system heap credit, and records the idle parks
// before the worker can park again.
coro::CoroTask<void> take_credit(ThreadPoolExecutor* exec,
                                 std::atomic<std::size_t>* held,
                                 std::atomic<std::size_t>* parks) {
    memory::detail::system_deallocate(memory::detail::system_allocate(48, 16),
                                      48);
    held->store(memory::detail::system_thread_credit(),
                std::memory_order_release);
    parks->store(exec->idle_parks(), std::memory_order_release);
    co_return;
}
#endif

}  // namespace

TEST_SUITE("DynamicWorkers") {
#if DFTRACER_UTILS_TEST_PROBES
    // Credit a parked worker kept would stay counted against the cap while it
    // sleeps.
    TEST_CASE("a worker gives back its system credit before it parks") {
        // Only this test's blocks use the system heap here.
        if (memory::config().backend == memory::Backend::System) return;
        Runtime rt(1);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        const std::size_t before = memory::detail::system_credit_total();
        std::atomic<std::size_t> held{0};
        std::atomic<std::size_t> parks{0};
        rt.submit(take_credit(exec, &held, &parks));
        rt.wait_all();
        REQUIRE(held.load() != 0);
        // The worker's next idle park, before its wait. The bound only ends a
        // hang.
        const auto limit = dstd::steady_now() + std::chrono::seconds(30);
        while (exec->idle_parks() == parks.load(std::memory_order_acquire) &&
               dstd::steady_now() < limit)
            std::this_thread::yield();
        REQUIRE(exec->idle_parks() != parks.load(std::memory_order_acquire));
        CHECK(memory::detail::system_credit_total() == before);
    }
#endif

    TEST_CASE("add/retire under a stream of work strands nothing") {
        Runtime rt(4);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        REQUIRE(exec->live_workers() == 4);

        std::atomic<int> done{0};
        std::atomic<bool> stop{false};

        // Two churners oscillate the pool 2..4 while work drains.
        dstd::Vector<dstd::Thread> churn;
        for (int t = 0; t < 2; ++t)
            churn.emplace_back([&] {
                while (!stop.load(std::memory_order_relaxed)) {
                    exec->retire_worker();
                    exec->add_worker();
                }
            });

        const int N = 50000;
        for (int i = 0; i < N; ++i) rt.submit(bump(&done));
        rt.wait_all();

        stop.store(true, std::memory_order_relaxed);
        for (auto& c : churn) c.join();

        CHECK(done.load() == N);
        CHECK(exec->live_workers() >= 1);
        CHECK(exec->live_workers() <= 4);
    }

    TEST_CASE("a shrunk pool still drains all work") {
        Runtime rt(4);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());

        // Retire down to a single worker.
        exec->retire_worker();
        exec->retire_worker();
        exec->retire_worker();
        CHECK(exec->live_workers() == 1);

        std::atomic<int> done{0};
        const int N = 20000;
        for (int i = 0; i < N; ++i) rt.submit(bump(&done));
        rt.wait_all();
        CHECK(done.load() == N);  // one worker drained everything

        // Grow back up; the cap holds.
        exec->add_worker();
        exec->add_worker();
        exec->add_worker();
        CHECK(exec->live_workers() == 4);
        exec->add_worker();  // at cap -> no-op
        CHECK(exec->live_workers() == 4);
    }

    TEST_CASE("nested blocking regions keep every permit") {
        Runtime rt(ExecutorConfig{.thread_count = 2}, false);
        auto nested = []() -> coro::CoroTask<void> {
            {
                coro::BlockingRegion outer;
                coro::BlockingRegion inner;
            }
            co_return;
        };
        for (int round = 0; round < 4; ++round)
            dftu_utils_test::ok(rt.block_on(nested()));

        // A lost permit leaves room for one task at a time.
        std::atomic<int> arrived{0};
        auto meet = [](std::atomic<int>& count) -> coro::CoroTask<bool> {
            count.fetch_add(1, std::memory_order_acq_rel);
            const auto limit = dstd::steady_now() + std::chrono::seconds(10);
            while (count.load(std::memory_order_acquire) < 2 &&
                   dstd::steady_now() < limit) {
                std::this_thread::yield();
            }
            co_return count.load(std::memory_order_acquire) >= 2;
        };
        auto first = rt.submit(meet(arrived));
        auto second = rt.submit(meet(arrived));
        CHECK(dftu_utils_test::ok(first.get()));
        CHECK(dftu_utils_test::ok(second.get()));
    }

    TEST_CASE("retire while idle (parked worker observes retire)") {
        Runtime rt(4);
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        // No work submitted: all workers park in wait(). Retiring must still
        // wake and join them.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        exec->retire_worker();
        exec->retire_worker();
        CHECK(exec->live_workers() == 2);
    }

    TEST_CASE("elastic pool grows under load and shrinks when idle") {
        // Floor 1, cap 4: starts small (HPC politeness), grows on demand.
        Runtime rt(ExecutorConfig{.thread_count = 4, .min_workers = 1});
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        REQUIRE(exec->live_workers() == 1);  // starts at the floor

        std::atomic<int> done{0};
        const int N = 64;
        CHECK(peak_under_backlog(rt, exec, &done, N) > 1);
        CHECK(done.load() == N);

        // Idle now: the monitor idle-retires back down to the floor.
        auto deadline = dstd::steady_now() + std::chrono::seconds(3);
        while (exec->live_workers() > 1 && dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        CHECK(exec->live_workers() == 1);  // shrank back to the floor
    }

    TEST_CASE("warm elastic keeps the pool warm past a short idle") {
        // A long keep-alive holds grown workers parked-and-ready across idle
        // gaps instead of retiring them, for near-eager latency.
        Runtime rt(
            ExecutorConfig{.thread_count = 4,
                           .min_workers = 1,
                           .elastic_keepalive = std::chrono::seconds(30)});
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());

        std::atomic<int> done{0};
        REQUIRE(peak_under_backlog(rt, exec, &done, 64) > 1);

        // Idle well under the keep-alive: workers must not have retired yet.
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        CHECK(exec->live_workers() > 1);  // still warm
    }

    // A pool that retires workers wakes every parked one, so a park that never
    // times out must still let an idle worker give its pages back.
    TEST_CASE("idle workers give back their pages while retires wake them") {
        if (memory::config().backend != memory::Backend::PageHeap) return;
        constexpr int WORKERS = 8;
        Runtime rt(ExecutorConfig{.thread_count = WORKERS});
        auto* exec = static_cast<ThreadPoolExecutor*>(rt.executor());
        REQUIRE(exec->live_workers() == WORKERS);
        std::atomic<int> started{0};
        std::atomic<bool> go{false};
        std::atomic<int> done{0};
        dstd::Vector<void*> kept[WORKERS];
        for (auto& k : kept) k.reserve(HALF_BLOCKS);
        const std::size_t idle_before = memory::detail::page_idle_backed();
        for (int i = 0; i < WORKERS; ++i)
            rt.submit(hold_half(&started, &go, &done, &kept[i]));
        // Each task holds its worker until all have started, so every worker,
        // the ones kept as well as the retired ones, ends with idle pages.
        const auto limit = dstd::steady_now() + std::chrono::seconds(10);
        while (started.load(std::memory_order_acquire) < WORKERS &&
               dstd::steady_now() < limit)
            std::this_thread::yield();
        REQUIRE(started.load() == WORKERS);
        go.store(true, std::memory_order_release);
        rt.wait_all();
        REQUIRE(done.load() == WORKERS);
        const std::size_t idle_after_work = memory::detail::page_idle_backed();
        for (int i = 0; i < 5; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            exec->retire_worker();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        const std::size_t idle = memory::detail::page_idle_backed();
        for (auto& k : kept)
            for (void* b : k) memory::detail::page_deallocate(b, HALF_RUN);
        CHECK(idle_after_work >= WORKERS * memory::detail::HEAP_PAGE_SIZE);
        CHECK(idle < idle_before + 32 * memory::detail::HEAP_PAGE_SIZE);
    }

    TEST_CASE("idle pages of 4 parked workers" * doctest::skip()) {
        fresh_process::announce_abort();
        take_idle_pages_of(4, Hold::No);
    }

    TEST_CASE("idle pages of 96 parked workers" * doctest::skip()) {
        fresh_process::announce_abort();
        take_idle_pages_of(96, Hold::No);
    }

    TEST_CASE("idle pages of 4 busy workers" * doctest::skip()) {
        fresh_process::announce_abort();
        take_idle_pages_of(4, Hold::Busy);
    }

    // Only its own thread may purge a heap, so a request at a full cap waits
    // for the workers to do it.
    TEST_CASE("a request at a full cap takes the idle pages of workers") {
        if (memory::config().backend != memory::Backend::PageHeap) return;
        constexpr int LIMIT_MS = 60'000;
        for (const char* held : {"idle pages of 4 parked workers",
                                 "idle pages of 96 parked workers",
                                 "idle pages of 4 busy workers"}) {
            CAPTURE(doctest::String(held));
            CHECK(fresh_process::run(held, LIMIT_MS).ok());
        }
    }

    TEST_CASE("a parked driver gives its permit to a worker leaving a block") {
        Runtime rt(1);
        coro::AsyncEvent event;
        TaskHandle waiter;
        auto setter = rt.submit(block_then_set(&rt, &event, &waiter));
        const auto limit = dstd::steady_now() + std::chrono::seconds(10);
        while (!setter.done() && dstd::steady_now() < limit)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        REQUIRE(setter.done());
        dftu_utils_test::ok(waiter.wait());
        CHECK(waiter.done());
    }
}
