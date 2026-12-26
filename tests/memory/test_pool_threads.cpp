// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <pthread.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <random>
#include <thread>
#include <utility>
#include <vector>

using namespace dftracer::utils;
using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t KIB = std::size_t{1} << 10;
constexpr std::size_t MIB = std::size_t{1} << 20;

struct Item {
    void* p;
    std::size_t size;
};

class Mailbox {
   public:
    void push(Item item) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            queue_.push_back(item);
        }
        ready_.notify_one();
    }
    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        ready_.notify_all();
    }
    bool pop(Item& out) {
        std::unique_lock<std::mutex> lock(mutex_);
        ready_.wait(lock, [&] { return closed_ || !queue_.empty(); });
        if (queue_.empty()) return false;
        out = queue_.front();
        queue_.pop_front();
        return true;
    }

   private:
    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Item> queue_;
    bool closed_ = false;
};

Pool& root() { return Manager::get().root(); }

std::size_t random_size(std::mt19937_64& rng) {
    std::size_t roll = rng() % 1000;
    if (roll < 800) return 1 + rng() % (32 * KIB);
    if (roll < 990) return 32 * KIB + 1 + rng() % (MIB - 32 * KIB);
    return MIB + 1 + rng() % (3 * MIB);
}

/// Pools under the root, with the live bytes and blocks of the root before
/// them.
struct Children {
    template <std::size_t N>
    Children(int count, const char (&name)[N]) {
        for (int i = 0; i < count; ++i) pools.push_back(root().child(name));
        before = root().live();
        before_blocks = root().blocks();
    }

    /// Checks that each pool and the root hold what they held at the start.
    void check_returned() const {
        for (const PoolHandle& p : pools) {
            CHECK(p->blocks() == 0);
            CHECK(p->live() == 0);
        }
        CHECK(root().live() == before);
        CHECK(root().blocks() == before_blocks);
    }

    std::vector<PoolHandle> pools;
    std::size_t before = 0;
    std::size_t before_blocks = 0;
};

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
int g_report_count = 0;

/// Moves the count of one thread step by step while another thread reads it.
/// Step 0 is before the move, 1 and 2 are halfway and MOVED is after it.
struct CountMove {
    static constexpr int MOVED = 3;

    static inline thread_local bool t_is_moving = false;
    static inline std::atomic<int> reached{0};
    static inline std::atomic<int> allowed{0};
    static inline thread_local int t_remaining_read_count = 0;
    static inline thread_local int t_next_step = 0;

    CountMove() {
        reached.store(0);
        allowed.store(0);
        set_cap_probe(on_probe);
    }
    ~CountMove() { set_cap_probe(nullptr); }
    CountMove(const CountMove&) = delete;
    CountMove& operator=(const CountMove&) = delete;

    static void wait_for(const std::atomic<int>& value, int step) noexcept {
        while (value.load(std::memory_order_acquire) < step)
            std::this_thread::yield();
    }
    /// Lets the other thread go on until it stands at @p step.
    static void go_to(int step) noexcept {
        allowed.store(step, std::memory_order_release);
        wait_for(reached, step);
    }
    /// Lets it go to @p step once this thread's next read passed @p read_count
    /// places.
    static void go_during_read(int step, int read_count) noexcept {
        t_next_step = step;
        t_remaining_read_count = read_count;
    }
    /// Runs @p move on this thread, one step for each @ref go_to.
    template <class Move>
    static void run(Move move) {
        wait_for(allowed, 1);
        t_is_moving = true;
        move();
        t_is_moving = false;
        reached.store(MOVED, std::memory_order_release);
    }

   private:
    static void on_probe(CapProbe point) noexcept {
        if (point == CapProbe::CountMoving && t_is_moving) {
            const int step = reached.load(std::memory_order_relaxed) + 1;
            reached.store(step, std::memory_order_release);
            wait_for(allowed, step + 1);
        }
        if (point == CapProbe::CountRead && t_remaining_read_count > 0 &&
            --t_remaining_read_count == 0)
            go_to(t_next_step);
    }
};

/// Runs a function on another thread and stops it at its first @p point, until
/// finish().
class StoppedAt {
   public:
    template <class Body>
    StoppedAt(CapProbe point, Body body) {
        stop_point = point;
        is_stopped.store(false);
        may_go.store(false);
        set_cap_probe(on_probe);
        thread_ = std::thread([body = std::move(body)]() mutable {
            t_will_stop = true;
            body();
            CHECK_FALSE(t_will_stop);
            is_stopped.store(true, std::memory_order_release);
        });
        while (!is_stopped.load(std::memory_order_acquire))
            std::this_thread::yield();
    }
    ~StoppedAt() { finish(); }
    StoppedAt(const StoppedAt&) = delete;
    StoppedAt& operator=(const StoppedAt&) = delete;

    void finish() {
        if (!thread_.joinable()) return;
        may_go.store(true, std::memory_order_release);
        thread_.join();
        set_cap_probe(nullptr);
    }

   private:
    static void on_probe(CapProbe point) noexcept {
        if (!t_will_stop || point != stop_point) return;
        t_will_stop = false;
        is_stopped.store(true, std::memory_order_release);
        while (!may_go.load(std::memory_order_acquire))
            std::this_thread::yield();
    }

    static inline CapProbe stop_point{};
    static inline std::atomic<bool> is_stopped{false};
    static inline std::atomic<bool> may_go{false};
    static inline thread_local bool t_will_stop = false;
    std::thread thread_;
};

/// Opens pools in a forked child until the table is full, and ends it with
/// status 2 when one of the slots @p first and @p second was never free.
void take_every_slot(std::uint16_t first, std::uint16_t second) {
    static PoolHandle taken[std::size_t{1} << 16];
    int found = 0;
    for (PoolHandle& pool : taken) {
        pool = root().child("taken");
        if (!pool) break;
        const std::uint16_t id = PoolAccess::id(*pool);
        if (id == first || id == second) ++found;
    }
    if (found != 2) ::_exit(2);
}

/// A thread can take over the cache of one that ended, with counts that wait
/// there for a flush.
void flush_all(AttribCache& cache) {
    attrib_flush(cache.hot);
    for (AttribEntry& entry : cache.entries) attrib_flush(entry);
}
#endif

/// Allocates @p count blocks of random sizes in @p pool, giving each to
/// @p sink.
template <class Sink>
void allocate_in(Pool& pool, unsigned seed, int count, Sink sink) {
    std::mt19937_64 rng(seed);
    Scope scope{pool};
    for (int i = 0; i < count; ++i) {
        std::size_t size = random_size(rng);
        sink(Item{allocate(size, 16), size});
    }
}

}  // namespace

TEST_CASE("blocks freed on other threads credit the pool that was charged") {
    constexpr int THREADS = 6;
    constexpr int PER_THREAD = 3000;
    const Children children(THREADS, "worker");

    std::vector<std::vector<Item>> made(THREADS);
    std::vector<std::size_t> asked(THREADS, 0);
    {
        std::vector<std::thread> producers;
        for (int t = 0; t < THREADS; ++t) {
            producers.emplace_back([&, t] {
                const auto at = static_cast<std::size_t>(t);
                allocate_in(*children.pools[at],
                            1000 + static_cast<unsigned>(t), PER_THREAD,
                            [&](const Item& item) {
                                made[at].push_back(item);
                                asked[at] += item.size;
                            });
            });
        }
        for (std::thread& th : producers) th.join();
    }
    std::size_t total = 0;
    for (int t = 0; t < THREADS; ++t) {
        auto i = static_cast<std::size_t>(t);
        CHECK(children.pools[i]->blocks() == PER_THREAD);
        CHECK(children.pools[i]->live() >= asked[i]);
        total += children.pools[i]->live();
    }
    CHECK(root().live() == children.before + total);
    CHECK(root().blocks() == children.before_blocks + THREADS * PER_THREAD);

    {
        std::vector<std::thread> consumers;
        for (int t = 0; t < THREADS; ++t) {
            consumers.emplace_back([&, t] {
                // Each thread frees the blocks of the next thread's pool.
                auto owner = static_cast<std::size_t>((t + 1) % THREADS);
                for (const Item& item : made[owner]) deallocate(item.p);
            });
        }
        for (std::thread& th : consumers) th.join();
    }
    children.check_returned();
}

TEST_CASE("producers and consumers running together end exact") {
    constexpr int PAIRS = 4;
    constexpr int PER_PRODUCER = 20000;
    const Children children(PAIRS, "pair");

    std::vector<Mailbox> boxes(PAIRS);
    std::vector<std::thread> threads;
    for (int t = 0; t < PAIRS; ++t) {
        threads.emplace_back([&, t] {
            const auto at = static_cast<std::size_t>(t);
            allocate_in(*children.pools[at], 77 + static_cast<unsigned>(t),
                        PER_PRODUCER,
                        [&](const Item& item) { boxes[at].push(item); });
            boxes[at].close();
        });
        threads.emplace_back([&, t] {
            // A consumer with its own scope still credits the producer's pool.
            Scope scope{
                *children.pools[static_cast<std::size_t>((t + 1) % PAIRS)]};
            Item item;
            while (boxes[static_cast<std::size_t>(t)].pop(item)) {
                deallocate(item.p);
            }
        });
    }
    for (std::thread& th : threads) th.join();

    children.check_returned();
}

TEST_CASE("pools opened and closed on many threads end with clean slots") {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 400;
    std::size_t before = root().live();
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < ROUNDS; ++i) {
                PoolHandle pool = root().child("churn");
                if (!pool) {
                    ++failures;
                    continue;
                }
                void* p;
                {
                    Scope scope{*pool};
                    p = allocate(256, 16);
                }
                if (pool->live() == 0) ++failures;
                deallocate(p);
                if (pool->blocks() != 0) ++failures;
            }
        });
    }
    for (std::thread& th : threads) th.join();
    CHECK(failures.load() == 0);
    CHECK(root().live() == before);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a count that moves during a read adds no byte and hides no block") {
    constexpr std::size_t SIZE = 448 * KIB;
    constexpr int STOP = -1;
    enum class Move { Flush, Leave, LeaveAndReturn, Replace };
    const PoolHandle pool = root().child("moved");
    bool is_free = false;
    Move move = Move::Flush;
    std::atomic<int> round{0};
    std::atomic<int> ready{0};
    std::atomic<int> ended{0};
    const auto wait_change = [](const std::atomic<int>& value, int seen) {
        while (value.load(std::memory_order_acquire) == seen)
            std::this_thread::yield();
        return value.load(std::memory_order_acquire);
    };
    const CountMove steps;

    // The pool holds one block of SIZE. The count that moves is that block, or
    // the free of a second one. Replace frees the second one, leaves the scope
    // and takes a new one there. One thread serves each round, because each new
    // thread is one more place to read.
    std::thread worker([&] {
        AttribCache& cache = attrib_local();
        flush_all(cache);
        for (int seen = 0; (seen = wait_change(round, seen)) != STOP;) {
            const Scope scope{*pool};
            void* const kept = allocate(SIZE, 16);
            void* second = nullptr;
            if (is_free) {
                second = allocate(SIZE, 16);
                attrib_flush(cache.hot);
                if (move != Move::Replace) deallocate(second, SIZE);
            }
            ready.store(seen, std::memory_order_release);
            CountMove::run([&] {
                if (move == Move::Flush) {
                    attrib_flush(cache.hot);
                    return;
                }
                if (move == Move::Replace) deallocate(second, SIZE);
                attrib_set_scope(cache, GENERAL_POOL_ID);
                if (move == Move::Replace) second = allocate(SIZE, 16);
                if (move == Move::LeaveAndReturn)
                    attrib_set_scope(cache, PoolAccess::id(*pool));
            });
            CountMove::wait_for(CountMove::allowed, CountMove::MOVED + 1);
            if (move == Move::Replace) deallocate(second, SIZE);
            attrib_set_scope(cache, PoolAccess::id(*pool));
            deallocate(kept, SIZE);
            flush_all(cache);
            ended.store(seen, std::memory_order_release);
        }
    });

    // Reads with the move at one more place in each round, until the read ends
    // before that place.
    const auto check_moves = [&](int from, int to, auto check) {
        for (int read_count = 1;; ++read_count) {
            CountMove::reached.store(0);
            CountMove::allowed.store(0);
            const int now = round.load() + 1;
            round.store(now, std::memory_order_release);
            wait_change(ready, now - 1);
            const std::ptrdiff_t total = attrib_live_total();
            CountMove::go_to(from);
            if (to != from) CountMove::go_during_read(to, read_count);
            CAPTURE(is_free);
            CAPTURE(static_cast<int>(move));
            CAPTURE(from);
            CAPTURE(to);
            CAPTURE(read_count);
            check(total);
            const bool is_last =
                to == from || CountMove::t_remaining_read_count > 0;
            CountMove::t_remaining_read_count = 0;
            CountMove::go_to(CountMove::MOVED);
            CountMove::allowed.store(CountMove::MOVED + 1);
            wait_change(ended, now - 1);
            if (is_last) return;
        }
    };
    for (int kind = 0; kind < 7; ++kind) {
        is_free = kind % 2 != 0 || kind == 6;
        move = std::array{Move::Flush, Move::Leave, Move::LeaveAndReturn,
                          Move::Replace}[static_cast<std::size_t>(kind) / 2];
        for (int from = 0; from <= CountMove::MOVED; ++from) {
            for (int to = from; to <= CountMove::MOVED; ++to) {
                check_moves(from, to, [](std::ptrdiff_t total) {
                    CHECK(attrib_live_total() <= total);
                });
                // Until its free, the second block is in the pool.
                if (move == Move::Replace) continue;
                check_moves(from, to, [&](std::ptrdiff_t) {
                    CHECK(pool->live() <= SIZE);
                });
                check_moves(from, to, [&](std::ptrdiff_t) {
                    CHECK(pool->blocks() >= 1);
                });
                check_moves(from, to, [&](std::ptrdiff_t) {
                    CHECK(PoolAccess::own_bytes(*pool) <=
                          static_cast<std::ptrdiff_t>(SIZE));
                });
            }
        }
    }
    round.store(STOP, std::memory_order_release);
    worker.join();
    CHECK(pool->live() == 0);
    CHECK(pool->blocks() == 0);
}

enum class Moving { NewBlock, LastFree, FreeBesideBlock };

/// Runs @p close at each step of a flush or a scope switch in a pool of
/// @p kind. The count that moves is a new block, the free of the last block,
/// or the free of a large block while a small one stays live.
template <class Close>
void close_during_moves(PoolKind kind, Moving moving, Close close) {
    constexpr std::size_t SIZE = 448 * KIB;
    constexpr std::size_t SMALL_SIZE = 128;
    const bool is_free = moving != Moving::NewBlock;
    for (const bool is_flush : {false, true}) {
        for (int step = 0; step <= CountMove::MOVED; ++step) {
            CAPTURE(is_flush);
            CAPTURE(step);
            const CountMove steps;
            PoolHandle pool = root().child("closed", kind);
            const std::uint16_t id = PoolAccess::id(*pool);
            std::atomic<bool> is_ready{false};
            std::thread worker([&] {
                AttribCache& cache = attrib_local();
                flush_all(cache);
                attrib_set_scope(cache, id);
                void* const block = allocate(SIZE, 16);
                void* const small = moving == Moving::FreeBesideBlock
                                        ? allocate(SMALL_SIZE, 16)
                                        : nullptr;
                if (is_free) {
                    attrib_set_scope(cache, GENERAL_POOL_ID);
                    attrib_set_scope(cache, id);
                    deallocate(block, SIZE);
                }
                is_ready.store(true, std::memory_order_release);
                CountMove::run([&] {
                    if (is_flush)
                        attrib_flush(cache.hot);
                    else
                        attrib_set_scope(cache, GENERAL_POOL_ID);
                });
                CountMove::wait_for(CountMove::allowed, CountMove::MOVED + 1);
                attrib_set_scope(cache, GENERAL_POOL_ID);
                if (!is_free) deallocate(block, SIZE);
                if (small != nullptr) deallocate(small, SMALL_SIZE);
            });
            while (!is_ready.load(std::memory_order_acquire))
                std::this_thread::yield();
            CountMove::go_to(step);
            close(pool, step);
            CountMove::go_to(CountMove::MOVED);
            CountMove::allowed.store(CountMove::MOVED + 1);
            worker.join();
        }
    }
}

TEST_CASE("pools closed while a count moves" * doctest::skip()) {
    fresh_process::announce();
    // The leaks are planned. The first use of the manager reads the setting
    // from the environment, so it comes before.
    static_cast<void>(Manager::get());
    set_exit_check(false);
    const Reporter previous =
        set_reporter([](auto) noexcept { ++g_report_count; });
    close_during_moves(PoolKind::Results, Moving::NewBlock,
                       [](PoolHandle& pool, int) {
                           const std::uint16_t id = PoolAccess::id(*pool);
                           pool.close();
                           const PoolHandle later = root().child("later");
                           CHECK(PoolAccess::id(*later) != id);
                       });
    for (const Moving moving : {Moving::NewBlock, Moving::FreeBesideBlock}) {
        CAPTURE(static_cast<int>(moving));
        close_during_moves(PoolKind::Scratch, moving,
                           [](PoolHandle& pool, int) {
                               g_report_count = 0;
                               pool.close();
                               CHECK(g_report_count == 1);
                           });
    }
    close_during_moves(PoolKind::Scratch, Moving::LastFree,
                       [](PoolHandle& pool, int step) {
                           g_report_count = 0;
                           pool.close();
                           // Inside the move of its free, a block can look
                           // live.
                           if (step == 0 || step == CountMove::MOVED)
                               CHECK(g_report_count == 0);
                       });
    PoolHandle pool = root().child("empty block");
    void* block = nullptr;
    {
        const Scope scope{*pool};
        block = allocate(0, 16);
    }
    g_report_count = 0;
    pool.close();
    CHECK(g_report_count == 1);
    deallocate(block);
    set_reporter(previous);
}

TEST_CASE("a pool closed while a count moves keeps and reports a live block") {
    CHECK(fresh_process::run("pools closed while a count moves", 120000).ok());
}

TEST_CASE("a pool that closes keeps its slot until its report is done") {
    PoolHandle outer = root().child("outer", PoolKind::Results);
    PoolHandle inner = outer->child("inner");
    const std::uint16_t id = PoolAccess::id(*outer);
    g_report_count = 0;
    const Reporter previous =
        set_reporter([](auto) noexcept { ++g_report_count; });
    {
        StoppedAt closing(CapProbe::CountRead, [&] { outer.close(); });
        // The last child of a closed pool gives the slot of that pool back.
        inner.close();
        const PoolHandle first = root().child("first");
        const PoolHandle second = root().child("second");
        CHECK(PoolAccess::id(*first) != id);
        CHECK(PoolAccess::id(*second) != id);
        const PoolHandle below_first = first->child("below");
        const PoolHandle below_second = second->child("below");
        closing.finish();
        CHECK(PoolAccess::id(*root().child("next")) == id);
    }
    set_reporter(previous);
    CHECK(g_report_count == 0);
    CHECK_FALSE(Manager::get().leaked());
}

TEST_CASE("a forked child can use the slot of a close that the fork cut") {
    static PoolHandle outer;
    static PoolHandle inner;
    static std::uint16_t outer_id;
    static std::uint16_t inner_id;
    for (const CapProbe point : {CapProbe::CountRead, CapProbe::ReapTaken}) {
        CAPTURE(static_cast<int>(point));
        outer = root().child("outer", PoolKind::Results);
        inner = outer->child("inner", PoolKind::Results);
        outer_id = PoolAccess::id(*outer);
        inner_id = PoolAccess::id(*inner);
        int status = -1;
        {
            StoppedAt closing(point, [] { inner.close(); });
            status = memory_test::run_in_child(
                [] {
                    outer.close();
                    take_every_slot(outer_id, inner_id);
                },
                60);
        }
        outer.close();
        CHECK(status == 0);
    }
}
#endif

namespace {

// Another thread holds a block of the pool until give_back(). Neither a
// std::thread nor its stack holds the last pointer: a forked child would leak
// the state and the block, which Valgrind turns into a failed exit.
class HeldBlock {
   public:
    explicit HeldBlock(Pool& pool) : pool_(pool) {
        REQUIRE(::pthread_create(&thread_, nullptr, &HeldBlock::hold, this) ==
                0);
        while (!is_held_.load(std::memory_order_acquire))
            std::this_thread::yield();
    }
    ~HeldBlock() { give_back(); }
    HeldBlock(const HeldBlock&) = delete;
    HeldBlock& operator=(const HeldBlock&) = delete;

    void give_back() {
        if (may_free_.exchange(true, std::memory_order_acq_rel)) return;
        ::pthread_join(thread_, nullptr);
    }

   private:
    static void* hold(void* self) {
        auto* held = static_cast<HeldBlock*>(self);
        {
            const Scope scope{held->pool_};
            held->block_ = allocate(4 * KIB, 16);
        }
        held->is_held_.store(true, std::memory_order_release);
        while (!held->may_free_.load(std::memory_order_acquire))
            std::this_thread::yield();
        deallocate(held->block_, 4 * KIB);
        return nullptr;
    }

    Pool& pool_;
    void* block_ = nullptr;
    std::atomic<bool> is_held_{false};
    std::atomic<bool> may_free_{false};
    pthread_t thread_{};
};

}  // namespace

TEST_CASE("a handle that ends in a forked child reports no leak there") {
    static PoolHandle pool;
    static PoolHandle sibling;
    static PoolHandle above;
    static int report_count;
    static bool own_reported;
    above = root().child("above");
    pool = above->child("forked");
    sibling = above->child("sibling");
    HeldBlock held{*pool};
    int status = memory_test::run_in_child(
        [] {
            set_reporter([](auto text) noexcept {
                ++report_count;
                own_reported =
                    text.find("root/own closed with 1 open children") !=
                    text.npos;
            });
            pool.close();
            if (report_count != 0) ::_exit(2);
            // The sibling that no thread closes here is no leak either.
            above.close();
            if (report_count != 0) ::_exit(3);
            if (Manager::get().leaked()) ::_exit(4);
            // A pool of the child itself still reports its leak.
            PoolHandle own = root().child("own");
            const PoolHandle left = own->child("left");
            own.close();
            if (!own_reported) ::_exit(5);
        },
        30);
    held.give_back();
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    pool.close();
    sibling.close();
    above.close();
    CHECK_FALSE(Manager::get().leaked());
}

TEST_CASE("a pool closed beside its last child" * doctest::skip()) {
    fresh_process::announce();
    constexpr int ROUNDS = 2000;
    // The root and the general pool hold the first two slots, and no more than
    // four other pools are open at once.
    constexpr std::uint16_t LAST_ID = 5;
    static_cast<void>(Manager::get());
    // Each round closes a pool that can have an open child.
    set_exit_check(false);
    const Reporter previous = set_reporter([](auto) noexcept {});
    PoolHandle inner;
    std::atomic<int> opened{0};
    std::atomic<int> closed{0};
    std::thread other([&] {
        for (int round = 1; round <= ROUNDS; ++round) {
            while (opened.load(std::memory_order_acquire) != round)
                std::this_thread::yield();
            inner.close();
            {
                const PoolHandle later = root().child("later");
                const PoolHandle below = later->child("below");
                CHECK(PoolAccess::id(*later) <= LAST_ID);
                CHECK(PoolAccess::id(*below) <= LAST_ID);
            }
            closed.store(round, std::memory_order_release);
        }
    });
    for (int round = 1; round <= ROUNDS; ++round) {
        PoolHandle outer = root().child("outer", PoolKind::Results);
        inner = outer->child("inner", PoolKind::Results);
        CHECK(PoolAccess::id(*outer) <= LAST_ID);
        CHECK(PoolAccess::id(*inner) <= LAST_ID);
        opened.store(round, std::memory_order_release);
        outer.close();
        while (closed.load(std::memory_order_acquire) != round)
            std::this_thread::yield();
    }
    other.join();
    set_reporter(previous);
}

TEST_CASE("a pool closed beside its last child gives both slots back") {
    CHECK(
        fresh_process::run("a pool closed beside its last child", 120000).ok());
}

// Blocks freed on another thread leave a charge in the cache of each thread.
// The owners flush those charges while the pool closes, and the close must not
// report a leak from a read that saw a charge neither in the cache nor in the
// total.
TEST_CASE("closing a pool while threads flush their charges reports no leak") {
    constexpr int WORKERS = 6;
    constexpr std::chrono::seconds RUN_FOR{5};
    constexpr std::size_t EVICTORS = 64;
    std::vector<PoolHandle> evictors;
    for (std::size_t i = 0; i < EVICTORS; ++i) {
        evictors.push_back(root().child("evictor", PoolKind::Results));
    }
    std::atomic<Pool*> current{nullptr};
    std::atomic<int> round{0};
    std::atomic<int> charged{0};
    std::atomic<bool> stop{false};
    std::vector<std::atomic<void*>> blocks(WORKERS);
    std::vector<std::thread> workers;
    for (int w = 0; w < WORKERS; ++w) {
        workers.emplace_back([&, w] {
            int seen = 0;
            std::size_t next = static_cast<std::size_t>(w);
            while (!stop.load(std::memory_order_acquire)) {
                const int now = round.load(std::memory_order_acquire);
                if (now != seen) {
                    seen = now;
                    Scope scope{*current.load(std::memory_order_acquire)};
                    blocks[static_cast<std::size_t>(w)].store(
                        allocate(64 + 64 * static_cast<std::size_t>(w), 16),
                        std::memory_order_release);
                    charged.fetch_add(1, std::memory_order_acq_rel);
                }
                Scope evict{*evictors[next++ % EVICTORS]};
                deallocate(allocate(64, 16), 64);
            }
        });
    }
    const auto end = dstd::steady_now() + RUN_FOR;
    for (int r = 1; dstd::steady_now() < end; ++r) {
        PoolHandle pool = root().child("flushed");
        current.store(pool.get(), std::memory_order_release);
        charged.store(0, std::memory_order_release);
        round.store(r, std::memory_order_release);
        while (charged.load(std::memory_order_acquire) != WORKERS) {
        }
        for (std::size_t w = 0; w < WORKERS; ++w) {
            deallocate(blocks[w].load(std::memory_order_acquire), 64 + 64 * w);
        }
        pool.close();
    }
    stop.store(true, std::memory_order_release);
    for (auto& t : workers) t.join();
    evictors.clear();
    CHECK_FALSE(Manager::get().leaked());
}
