// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/pool_resume.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/run_on.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <mutex>
#include <set>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

using namespace dftracer::utils;
using namespace dftracer::utils::coro;

namespace {

constexpr std::size_t BLOCK = 256;
// Past the per-thread batching bound, so it reaches the pool counters at once
// and stands out from anything else the general pool holds.
constexpr std::size_t BIG_BLOCK = std::size_t{16} << 20;
constexpr std::size_t ALIGN = 16;
constexpr int ROUNDS = 16;

// Resumes the coroutine from a plain thread that has a scope of its own, as an
// I/O completion or a timer does: the pool must come from the task, not from
// the thread that enqueues it.
struct Hops {
    memory::Pool* enqueuer_pool = nullptr;
    std::mutex mutex;
    std::vector<std::thread> threads;
    std::atomic<bool> resumed{false};

    void join() {
        for (std::thread& t : threads) t.join();
        threads.clear();
    }
};

struct ResumeFromThread {
    Hops& hops;

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) {
        coro::Executor* exec = coro::Executor::current();
        if (exec == nullptr) std::terminate();
        std::lock_guard<std::mutex> lock(hops.mutex);
        hops.threads.emplace_back([exec, h, pool = hops.enqueuer_pool] {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            memory::detail::Scope scope{*pool};
            exec->post(h);
        });
    }
    void await_resume() const noexcept {}
};

struct Blocks {
    std::size_t size = BLOCK;
    std::vector<void*> held;
    bool moved = false;

    void free_all() {
        for (void* p : held) memory::detail::deallocate(p, size);
        held.clear();
    }
};

// Holds its worker until the coroutine resumes, so another worker must resume
// it. A pool wakes the warmest worker, which is often this one.
struct ResumeOnOtherWorker {
    Hops& hops;

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) {
        coro::Executor* exec = coro::Executor::current();
        if (exec == nullptr) std::terminate();
        Hops& shared = hops;
        shared.resumed.store(false);
        {
            std::lock_guard<std::mutex> lock(shared.mutex);
            shared.threads.emplace_back([exec, h, pool = shared.enqueuer_pool] {
                memory::detail::Scope scope{*pool};
                exec->post(h);
            });
        }
        while (!shared.resumed.load()) std::this_thread::yield();
    }
    void await_resume() const noexcept { hops.resumed.store(true); }
};

CoroTask<void> allocate_across_workers(Blocks* out, Hops* hops) {
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
    const std::thread::id first = std::this_thread::get_id();
    ResumeOnOtherWorker awaiter{*hops};
    co_await awaiter;
    out->moved = std::this_thread::get_id() != first;
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
}

CoroTask<void> allocate_and_yield(Blocks* out, std::set<std::thread::id>* seen,
                                  std::mutex* seen_mutex) {
    for (int i = 0; i < ROUNDS; ++i) {
        out->held.push_back(memory::detail::allocate(out->size, ALIGN));
        {
            std::lock_guard<std::mutex> lock(*seen_mutex);
            seen->insert(std::this_thread::get_id());
        }
        co_await yield();
    }
}

CoroTask<void> allocate_and_yield_once(Blocks* out) {
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
    co_await yield();
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
}

CoroTask<void> hop_then_allocate(Blocks* out, Hops* hops) {
    ResumeFromThread awaiter{*hops};
    co_await awaiter;
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
}

CoroTask<void> parent_with_children(Blocks* direct, Blocks* spawned, Hops* hops,
                                    coro::Executor* exec) {
    co_await hop_then_allocate(direct, hops);
    auto op = coro::run_on(
        *exec,
        coro::with_scope([spawned, hops](coro::Scope& s) -> CoroTask<void> {
            s.spawn([spawned, hops]() -> CoroTask<void> {
                co_await hop_then_allocate(spawned, hops);
            });
            co_return;
        }));
    co_await op;
}

// A coroutine with its frame outside its pool, as when the compiler puts the
// frame on the stack of the caller: the frame does not keep the slot of the
// pool in use.
struct Detached {
    struct promise_type {
        coro::detail::RunContext context;

        Detached get_return_object() {
            return {std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        coro::detail::EnterPoolOnStart initial_suspend() noexcept {
            return {&context};
        }
        std::suspend_always final_suspend() noexcept { return {}; }
        template <typename U>
        auto await_transform(U&& awaitable) noexcept {
            return coro::detail::in_pool(std::forward<U>(awaitable), context);
        }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };

    std::coroutine_handle<promise_type> handle;
};

Detached wait_then_allocate(Blocks* out,
                            dstd::Optional<CoroTask<void>>* child) {
    std::suspend_always wait;
    co_await wait;
    out->held.push_back(memory::detail::allocate(out->size, ALIGN));
    child->emplace(allocate_and_yield_once(out));
}

memory::PoolHandle open_pool(dstd::StringView name) {
    memory::PoolHandle pool = memory::detail::Manager::get().root().child(name);
    REQUIRE(pool);
    return pool;
}

template <typename Make>
auto under(memory::Pool& pool, Make make) {
    memory::detail::Scope scope{pool};
    return make();
}

// A worker destroys a finished frame shortly after get() returns, so a pool
// that held it reaches `want` blocks a little later. A leaked block never goes
// away, so the wait still fails then.
bool settles_at(const memory::Pool& pool, std::size_t want) {
    const auto deadline = dstd::steady_now() + std::chrono::seconds(5);
    while (pool.blocks() != want) {
        if (dstd::steady_now() > deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

}  // namespace

TEST_CASE(
    "a task that moves to another worker charges both blocks to its pool") {
    Runtime rt(4);
    memory::PoolHandle pool = open_pool("task");
    memory::PoolHandle enqueuer = open_pool("enqueuer");
    Hops hops;
    hops.enqueuer_pool = enqueuer.get();
    Blocks blocks;

    CoroTask<void> task =
        under(*pool, [&] { return allocate_across_workers(&blocks, &hops); });
    dftu_utils_test::ok(rt.submit(std::move(task)).get());
    hops.join();

    REQUIRE(blocks.moved);
    CHECK(pool->blocks() == 2);
    CHECK(pool->live() >= 2 * BLOCK);
    CHECK(enqueuer->blocks() == 0);
    blocks.free_all();
    CHECK(pool->live() == 0);
}

TEST_CASE("two tasks with different pools on one worker do not mix") {
    Runtime rt(1);
    memory::PoolHandle pool_a = open_pool("a");
    memory::PoolHandle pool_b = open_pool("b");
    Blocks blocks_a;
    Blocks blocks_b;
    std::set<std::thread::id> seen;
    std::mutex seen_mutex;

    CoroTask<void> a = under(*pool_a, [&] {
        return allocate_and_yield(&blocks_a, &seen, &seen_mutex);
    });
    CoroTask<void> b = under(*pool_b, [&] {
        return allocate_and_yield(&blocks_b, &seen, &seen_mutex);
    });
    TaskHandle ha = rt.submit(std::move(a));
    TaskHandle hb = rt.submit(std::move(b));
    dftu_utils_test::ok(ha.get());
    dftu_utils_test::ok(hb.get());

    CHECK(seen.size() == 1);
    CHECK(pool_a->blocks() == ROUNDS);
    CHECK(pool_b->blocks() == ROUNDS);
    blocks_a.free_all();
    blocks_b.free_all();
    CHECK(pool_a->live() == 0);
    CHECK(pool_b->live() == 0);
}

TEST_CASE("a task made without a scope charges the general pool") {
    Runtime rt(2);
    memory::Pool& general = memory::detail::Manager::get().general();
    memory::PoolHandle submitter = open_pool("submitter");
    memory::PoolHandle enqueuer = open_pool("enqueuer");
    Hops hops;
    hops.enqueuer_pool = enqueuer.get();
    Blocks blocks;
    blocks.size = BIG_BLOCK;

    const std::size_t before = general.live();
    CoroTask<void> task = hop_then_allocate(&blocks, &hops);
    {
        memory::detail::Scope scope{*submitter};
        dftu_utils_test::ok(rt.submit(std::move(task)).get());
    }
    hops.join();

    REQUIRE(blocks.held.size() == 1);
    const std::size_t added = general.live() - before;
    CHECK(added >= BIG_BLOCK);
    CHECK(added < 2 * BIG_BLOCK);
    CHECK(settles_at(*submitter, 0));
    CHECK(enqueuer->blocks() == 0);
    blocks.free_all();
}

TEST_CASE("children awaited or spawned inside a task take its pool") {
    Runtime rt(4);
    memory::PoolHandle pool = open_pool("parent");
    memory::PoolHandle enqueuer = open_pool("enqueuer");
    Hops hops;
    hops.enqueuer_pool = enqueuer.get();
    Blocks direct;
    Blocks spawned;

    CoroTask<void> task = under(*pool, [&] {
        return parent_with_children(&direct, &spawned, &hops, rt.executor());
    });
    dftu_utils_test::ok(rt.submit(std::move(task)).get());
    hops.join();

    REQUIRE(direct.held.size() == 1);
    REQUIRE(spawned.held.size() == 1);
    CHECK(settles_at(*pool, 2));
    CHECK(enqueuer->blocks() == 0);
    direct.free_all();
    spawned.free_all();
    CHECK(pool->live() == 0);
}

TEST_CASE("get() charges the task's pool and keeps the caller's scope") {
    memory::PoolHandle pool = open_pool("task");
    memory::PoolHandle caller = open_pool("caller");
    Blocks blocks;

    {
        CoroTask<void> task =
            under(*pool, [&] { return allocate_and_yield_once(&blocks); });
        memory::detail::Scope scope{*caller};
        dftu_utils_test::ok(task.get());
        CHECK(memory::detail::PoolAccess::id(memory::detail::current_pool()) ==
              memory::detail::PoolAccess::id(*caller));
    }

    CHECK(pool->blocks() == 2);
    CHECK(caller->blocks() == 0);
    blocks.free_all();
}

TEST_CASE("a task whose pool closed before it ran charges the general pool") {
    memory::Pool& general = memory::detail::Manager::get().general();
    // A Results pool may close with the task's frame still live.
    memory::PoolHandle pool = memory::detail::Manager::get().root().child(
        "closed", memory::PoolKind::Results);
    REQUIRE(pool);
    Blocks blocks;
    blocks.size = BIG_BLOCK;

    CoroTask<void> task =
        under(*pool, [&] { return allocate_and_yield_once(&blocks); });
    pool.close();
    const std::size_t before = general.live();
    dftu_utils_test::ok(task.get());

    const std::size_t added = general.live() - before;
    CHECK(added >= 2 * BIG_BLOCK);
    CHECK(added < 3 * BIG_BLOCK);
    blocks.free_all();
}

TEST_CASE("a task does not charge the pool that took the slot of its own") {
    memory::PoolHandle pool = open_pool("task");
    const std::uint16_t slot = memory::detail::PoolAccess::id(*pool);
    Blocks blocks;
    dstd::Optional<CoroTask<void>> child;
    Detached task =
        under(*pool, [&] { return wait_then_allocate(&blocks, &child); });
    under(memory::detail::Manager::get().general(),
          [&] { task.handle.resume(); });
    pool.close();
    memory::PoolHandle next = open_pool("next");
    REQUIRE(memory::detail::PoolAccess::id(*next) == slot);

    under(*next, [&] { task.handle.resume(); });
    REQUIRE(task.handle.done());
    CHECK(next->blocks() == 0);
    REQUIRE(child);
    dftu_utils_test::ok(child->get());
    CHECK(blocks.held.size() == 3);
    CHECK(next->blocks() == 0);
    task.handle.destroy();
    blocks.free_all();
}
