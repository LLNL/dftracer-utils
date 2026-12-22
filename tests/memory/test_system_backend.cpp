// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <pthread.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = 1024 * 1024;

const std::vector<std::size_t> SIZES = {
    0,  1,    7,    15,   16,      17,          63,      64,
    65, 4095, 4096, 4097, 1 * MIB, 1 * MIB + 1, 64 * MIB};

std::vector<std::size_t> alignments() {
    std::vector<std::size_t> out;
    for (std::size_t a = 1; a <= 4096; a *= 2) out.push_back(a);
    return out;
}

// The bytes the C library backs for a block: its size, its header and its
// alignment prefix.
std::size_t backed_for(std::size_t size, std::size_t align) {
    return (align > SYSTEM_HEADER_SIZE ? align : SYSTEM_HEADER_SIZE) + size;
}

std::size_t page_bytes() {
    return static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
}

// A hard cap, with the whole cap open to fallible requests; NO_HARD_CAP is
// none. The cap goes back to none after.
struct CapSettings {
    explicit CapSettings(std::size_t hard_cap) {
        set_fallible_reserve_max(0);
        Config c;
        c.hard_cap = hard_cap;
        configure(c);
    }
    ~CapSettings() {
        Config c;
        c.hard_cap = NO_HARD_CAP;
        configure(c);
        set_fallible_reserve_max(64 * MIB);
    }
    CapSettings(const CapSettings&) = delete;
    CapSettings& operator=(const CapSettings&) = delete;
};

// Waits for a flag without a sleep; gives up after a long bound so a flag
// that is never set fails the test instead of hanging it.
bool wait_for(const std::atomic<bool>& flag) {
    const std::uint64_t end =
        dftracer::utils::dstd::steady_now_ns() + 30'000'000'000ULL;
    while (!flag.load(std::memory_order_acquire)) {
        if (dftracer::utils::dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

// The bytes blocks and cache pages use: the counters less every thread's
// credit. Exact while no thread allocates or frees.
std::size_t real_backed() { return backed_total() - system_credit_total(); }

// A live thread that made and freed a block with no cap, so it holds credit
// until it exits. Not a std::thread: a forked child would leak its state, which
// Valgrind turns into a failed exit.
class CreditHolder {
   public:
    CreditHolder() {
        REQUIRE(::pthread_create(&thread_, nullptr, &CreditHolder::hold,
                                 this) == 0);
        REQUIRE(wait_for(ready_));
    }
    ~CreditHolder() {
        done_.store(true, std::memory_order_release);
        ::pthread_join(thread_, nullptr);
    }
    CreditHolder(const CreditHolder&) = delete;
    CreditHolder& operator=(const CreditHolder&) = delete;

   private:
    static void* hold(void* self) {
        auto* holder = static_cast<CreditHolder*>(self);
        deallocate(allocate(48, 16));
        holder->ready_.store(true, std::memory_order_release);
        static_cast<void>(wait_for(holder->done_));
        return nullptr;
    }

    std::atomic<bool> ready_{false};
    std::atomic<bool> done_{false};
    pthread_t thread_{};
};

}  // namespace

TEST_CASE("the test runs on the system backend") {
    CHECK(config().backend == Backend::System);
}

TEST_CASE("every alignment from 1 to 4096 and size from 0 to 64 MiB") {
    for (std::size_t align : alignments()) {
        for (std::size_t size : SIZES) {
            CAPTURE(align);
            CAPTURE(size);
            void* p = allocate(size, align);
            REQUIRE(p != nullptr);
            CHECK(reinterpret_cast<std::uintptr_t>(p) % align == 0);
            if (size > 0) {
                std::memset(p, 0xab, size);
                CHECK(static_cast<unsigned char*>(p)[0] == 0xab);
                CHECK(static_cast<unsigned char*>(p)[size - 1] == 0xab);
            }
            if (size % 2 == 0) {
                deallocate(p, size);
            } else {
                deallocate(p);
            }
        }
    }
}

TEST_CASE("the header holds the size, the scope pool id and the offset") {
    PoolHandle pool = Manager::get().root().child("header");
    constexpr std::uint16_t GENERAL = 1;
    for (std::size_t align : alignments()) {
        for (std::size_t size : SIZES) {
            CAPTURE(align);
            CAPTURE(size);
            void* p = allocate(size, align);
            const detail::SystemHeader* h = detail::system_header(p);
            CHECK(h->size == size);
            CHECK(h->pool_id == GENERAL);
            std::size_t offset = align > detail::SYSTEM_HEADER_SIZE
                                     ? align
                                     : detail::SYSTEM_HEADER_SIZE;
            CHECK(h->offset == offset);
            auto base = reinterpret_cast<std::uintptr_t>(p) - h->offset;
            CHECK(base % offset == 0);
            if (size > 0) std::memset(p, 0, size);
            CHECK(detail::system_header(p)->size == size);
            deallocate(p, size);

            void* scoped;
            {
                Scope scope{*pool};
                scoped = allocate(size, align);
            }
            CHECK(detail::system_header(scoped)->pool_id ==
                  PoolAccess::id(*pool));
            deallocate(scoped, size);
        }
    }
}

namespace {

// The counters less every thread's credit, while no other thread allocates
// or frees.
std::size_t used_backed() { return backed_total() - system_credit_total(); }

}  // namespace

TEST_CASE("every block is charged with its header and alignment prefix") {
    CapSettings settings(std::size_t{1} << 60);
    deallocate(allocate(64, 16));
    const std::size_t before = used_backed();
    struct Case {
        std::size_t size;
        std::size_t align;
    };
    const Case cases[] = {{0, 16},   {1, 16},       {4096, 16}, {0, 4096},
                          {1, 4096}, {2 * MIB, 16}, {64, 1024}, {MIB + 1, 64}};
    constexpr std::size_t COUNT = sizeof(cases) / sizeof(cases[0]);
    std::size_t sum = 0;
    void* blocks[COUNT] = {};
    for (std::size_t i = 0; i < COUNT; ++i) {
        const Case& c = cases[i];
        CAPTURE(c.size);
        CAPTURE(c.align);
        blocks[i] = allocate(c.size, c.align);
        sum += backed_for(c.size, c.align);
        CHECK(used_backed() == before + sum);
    }
    for (std::size_t i = 0; i < COUNT; ++i)
        deallocate(blocks[i], cases[i].size);
    CHECK(used_backed() == before);
}

TEST_CASE("a hard cap counts the prefix of zero-size and aligned blocks") {
    deallocate(allocate(64, 16));
    trim(Mode::All);
    const std::size_t before = backed_total();
    {
        // Room for less than a header.
        CapSettings settings(backed_total() + SYSTEM_HEADER_SIZE - 1);
        CHECK(try_allocate(0, 16) == nullptr);
        CHECK(backed_total() == before);
    }
    {
        // Room for the byte, not for its 4096-byte alignment prefix.
        CapSettings settings(backed_total() + 2048);
        CHECK(try_allocate(1, 4096) == nullptr);
        CHECK(backed_total() == before);
        void* fits = try_allocate(1, 1024);
        CHECK(fits != nullptr);
        CHECK(backed_total() == before + backed_for(1, 1024));
        deallocate(fits, 1);
    }
    trim(Mode::All);
    CHECK(backed_total() == before);
}

TEST_CASE("a cap set later counts the blocks made before it") {
    constexpr std::size_t BLOCK = 512 * 1024;
    constexpr int BLOCKS = 16;
    std::vector<void*> early;
    early.reserve(BLOCKS);
    trim(Mode::All);
    const std::size_t base = backed_total();
    for (int i = 0; i < BLOCKS; ++i) early.push_back(allocate(BLOCK, 16));
    CHECK(backed_total() == base + BLOCKS * backed_for(BLOCK, 16));
    {
        CapSettings settings(base + 4 * MIB);
        // The 8 MiB of early blocks leave no room for 1 MiB more.
        Pool& root = detail::Manager::get().root();
        CHECK_FALSE(root.try_reserve(MIB));
        for (void* p : early) deallocate(p, BLOCK);
        Reservation after = root.try_reserve(MIB);
        CHECK(after);
    }
    CHECK(backed_total() == base);
}

// In a fresh process no thread has exited, so a new thread maps a cache.
TEST_CASE("cold system thread under a full cap" * doctest::skip()) {
    fresh_process::announce();
    void* block = allocate(64, 16);
    trim(Mode::All);
    const std::size_t before = backed_total();
    void* got = reinterpret_cast<void*>(1);
    std::size_t backed_refused = 0;
    std::size_t backed_freed = 0;
    {
        // Room for the block, not for the page of a new cache.
        CapSettings settings(backed_total() + page_bytes() / 2);
        std::thread cold([&] {
            got = try_allocate(64, 16);
            backed_refused = backed_total();
            deallocate(block, 64);
            backed_freed = backed_total();
        });
        cold.join();
    }
    CHECK(got == nullptr);
    CHECK(backed_refused == before);
    CHECK(backed_freed == before - backed_for(64, 16));
}

TEST_CASE("a cold thread's cache page meets the cap and its free needs none") {
    auto result =
        fresh_process::run("cold system thread under a full cap", 60000);
    CHECK(result.ok());
}

namespace {

// Maps the calling thread's cache page, which stays charged, and gives
// its credit back, so the counters hold only what a test makes next.
void warm_and_trim() {
    deallocate(allocate(48, 16), 48);
    trim(Mode::All);
}

// A thread made for one test: it runs each step it is given and waits for
// the next, so a test orders its work against other threads.
class Stepper {
   public:
    Stepper()
        : thread_([this] {
              for (;;) {
                  if (!wait_for(posted_)) return;
                  posted_.store(false, std::memory_order_relaxed);
                  if (quit_.load(std::memory_order_acquire)) return;
                  call_(arg_);
                  done_.store(true, std::memory_order_release);
              }
          }) {}
    ~Stepper() {
        quit_.store(true, std::memory_order_release);
        posted_.store(true, std::memory_order_release);
        thread_.join();
    }
    Stepper(const Stepper&) = delete;
    Stepper& operator=(const Stepper&) = delete;

    template <class Fn>
    void run(Fn fn) {
        // run() waits for the step, so @p fn outlives it.
        arg_ = &fn;
        call_ = [](void* f) { (*static_cast<Fn*>(f))(); };
        done_.store(false, std::memory_order_relaxed);
        posted_.store(true, std::memory_order_release);
        REQUIRE(wait_for(done_));
    }

   private:
    void (*call_)(void*) = nullptr;
    void* arg_ = nullptr;
    std::atomic<bool> posted_{false};
    std::atomic<bool> done_{false};
    std::atomic<bool> quit_{false};
    std::thread thread_;
};

}  // namespace

TEST_CASE("a capped small block draws a chunk within the cap") {
    warm_and_trim();
    CapSettings settings(backed_total() + 4 * MIB);
    const std::size_t before = backed_total();
    void* p = allocate(48, 16);
    CHECK(system_thread_credit() == SYSTEM_CREDIT_CHUNK - backed_for(48, 16));
    CHECK(backed_total() == before + SYSTEM_CREDIT_CHUNK);
    deallocate(p, 48);
    CHECK(system_thread_credit() == SYSTEM_CREDIT_CHUNK);
    CHECK(backed_total() == before + SYSTEM_CREDIT_CHUNK);
    trim(Mode::All);
    CHECK(backed_total() == before);
}

TEST_CASE("a fallible small block draws a chunk within the cap") {
    warm_and_trim();
    CapSettings settings(backed_total() + 4 * MIB);
    const std::size_t before = backed_total();
    void* p = try_allocate(48, 16);
    REQUIRE(p != nullptr);
    CHECK(system_thread_credit() == SYSTEM_CREDIT_CHUNK - backed_for(48, 16));
    CHECK(backed_total() == before + SYSTEM_CREDIT_CHUNK);
    deallocate(p, 48);
    trim(Mode::All);
    CHECK(backed_total() == before);
}

TEST_CASE("a fallible small block with no room for a chunk is exact") {
    warm_and_trim();
    CapSettings settings(backed_total() + 1000);
    const std::size_t before = backed_total();
    void* p = try_allocate(48, 16);
    REQUIRE(p != nullptr);
    CHECK(system_thread_credit() == 0);
    CHECK(backed_total() == before + backed_for(48, 16));
    deallocate(p, 48);
    trim(Mode::All);
    CHECK(backed_total() == before);
}

TEST_CASE("a cap keeps a thread's credit and its next draw meets the cap") {
    constexpr std::size_t PART = 16 * 1024 - SYSTEM_HEADER_SIZE;
    warm_and_trim();
    void* first = allocate(48, 16);
    void* parts[3];
    for (void*& p : parts) p = allocate(PART, 16);
    const std::size_t spare = system_thread_credit();
    REQUIRE(spare < PART + SYSTEM_HEADER_SIZE);
    REQUIRE(spare != 0);
    const std::size_t held = backed_total();
    void* last = nullptr;
    {
        // Room for one more part, not for a chunk.
        CapSettings settings(held + 20000);
        CHECK(system_thread_credit() == spare);
        CHECK(backed_total() == held);
        last = allocate(PART, 16);
        // The chunk was refused: the spare credit went back and the block
        // was charged exactly.
        CHECK(system_thread_credit() == 0);
        CHECK(backed_total() == held - spare + backed_for(PART, 16));
    }
    deallocate(last, PART);
    for (void* p : parts) deallocate(p, PART);
    deallocate(first, 48);
    trim(Mode::All);
}

TEST_CASE("another thread's draw meets a cap set while it held credit") {
    constexpr std::size_t PART = 16 * 1024 - SYSTEM_HEADER_SIZE;
    Stepper other;
    void* blocks[5] = {};
    std::size_t spare = 0;
    other.run([&] {
        trim_thread();
        blocks[0] = allocate(48, 16);
        for (int i = 1; i < 4; ++i) blocks[i] = allocate(PART, 16);
        spare = system_thread_credit();
    });
    REQUIRE(spare != 0);
    REQUIRE(spare < PART + SYSTEM_HEADER_SIZE);
    trim(Mode::All);
    const std::size_t held = backed_total();
    std::size_t after_credit = 1;
    {
        // Room for the block once the spare credit is back, not for a chunk.
        CapSettings settings(held + 1000);
        // A cap change takes no other thread's credit.
        CHECK(system_credit_total() == spare + system_thread_credit());
        other.run([&] {
            blocks[4] = allocate(PART, 16);
            after_credit = system_thread_credit();
        });
    }
    CHECK(blocks[4] != nullptr);
    CHECK(after_credit == 0);
    CHECK(backed_total() == held - spare + backed_for(PART, 16));
    other.run([&] {
        deallocate(blocks[0], 48);
        for (int i = 1; i < 5; ++i) deallocate(blocks[i], PART);
        trim_thread();
    });
    CHECK(backed_total() ==
          held - spare - 3 * backed_for(PART, 16) - backed_for(48, 16));
}

TEST_CASE("a large block is charged and freed exactly with no credit") {
    constexpr std::size_t BLOCK = SYSTEM_CREDIT_CHUNK / 2;
    warm_and_trim();
    CapSettings settings(NO_HARD_CAP);
    const std::size_t before = backed_total();
    void* p = allocate(BLOCK, 16);
    CHECK(system_thread_credit() == 0);
    CHECK(backed_total() == before + backed_for(BLOCK, 16));
    deallocate(p, BLOCK);
    CHECK(system_thread_credit() == 0);
    CHECK(backed_total() == before);
}

namespace {

// A small block beside a reservation of the whole fallible room: the
// reservation holds pool room only, so the block spends the thread's
// credit and the reservation keeps its bytes.
void small_block_beside_reservation(bool capped) {
    constexpr std::size_t PROMISED = 4096;
    constexpr std::size_t BLOCK = 1000;
    trim(Mode::All);
    deallocate(allocate(48, 16), 48);
    Pool& root = detail::Manager::get().root();
    const std::size_t reserved0 = root.reserved();
    CapSettings settings(capped ? backed_total() + PROMISED : NO_HARD_CAP);
    Reservation r = root.try_reserve(PROMISED);
    REQUIRE(r);
    const std::size_t backed = backed_total();
    const std::size_t held = system_thread_credit();
    REQUIRE(held >= backed_for(BLOCK, 16));
    void* p = try_allocate(BLOCK, 16);
    REQUIRE(p != nullptr);
    CHECK(system_thread_credit() == held - backed_for(BLOCK, 16));
    CHECK(backed_total() == backed);
    CHECK(root.reserved() == reserved0 + PROMISED);
    r = Reservation{};
    CHECK(root.reserved() == reserved0);
    deallocate(p, BLOCK);
    CHECK(backed_total() == backed);
    trim(Mode::All);
}

}  // namespace

TEST_CASE("a small block beside an open reservation is backed once") {
    small_block_beside_reservation(true);
}

TEST_CASE("a small block beside an open reservation draws no chunk") {
    small_block_beside_reservation(false);
}

TEST_CASE("frees on other threads never take the counters below zero") {
    constexpr int THREADS = 4;
    constexpr int ROUNDS = 2000;
    constexpr int BATCH = 32;
    static std::atomic<void*> slots[THREADS][BATCH];
    std::atomic<bool> low{false};
    std::vector<std::thread> threads;
    threads.reserve(THREADS);
    // Each thread's cache page stays charged, so the caches exist first:
    // the threads hold their caches together, so each maps its own.
    std::atomic<int> warm{0};
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&warm] {
            deallocate(allocate(48, 16), 48);
            warm.fetch_add(1);
            while (warm.load() < THREADS) std::this_thread::yield();
        });
    }
    for (std::thread& th : threads) th.join();
    threads.clear();
    trim(Mode::All);
    const std::size_t backed = backed_total();
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            // Each thread makes blocks into its slots and frees the blocks
            // its neighbour made.
            auto& mine = slots[t];
            auto& theirs = slots[(t + 1) % THREADS];
            for (int round = 0; round < ROUNDS; ++round) {
                for (int i = 0; i < BATCH; ++i) {
                    const std::size_t size = 16 + 97 * ((round + i) % 300);
                    void* fresh = allocate(size, 16);
                    void* old = mine[i].exchange(fresh);
                    if (old != nullptr) deallocate(old);
                    if (void* gone = theirs[i].exchange(nullptr))
                        deallocate(gone);
                }
                if (backed_total() > (std::size_t{1} << 62)) low.store(true);
            }
        });
    }
    for (std::thread& th : threads) th.join();
    for (auto& row : slots)
        for (auto& slot : row)
            if (void* p = slot.exchange(nullptr)) deallocate(p);
    trim(Mode::All);
    CHECK_FALSE(low.load());
    // The threads exited and gave their credit back.
    CHECK(system_credit_total() == 0);
    CHECK(backed_total() == backed);
}

TEST_CASE("trim_thread gives the calling thread's credit back") {
    Stepper other;
    std::size_t held = 0;
    other.run([&] {
        deallocate(allocate(48, 16), 48);
        held = system_thread_credit();
    });
    REQUIRE(held != 0);
    deallocate(allocate(48, 16), 48);
    const std::size_t own = system_thread_credit();
    REQUIRE(own != 0);
    const std::size_t before = backed_total();
    trim_thread();
    CHECK(system_thread_credit() == 0);
    CHECK(system_credit_total() == held);
    CHECK(backed_total() == before - own);
    other.run([] { trim_thread(); });
    CHECK(system_credit_total() == 0);
}

TEST_CASE("a free on another thread goes to the freeing thread's credit") {
    void* block = nullptr;
    std::thread maker([&] { block = allocate(48, 16); });
    maker.join();
    trim(Mode::All);
    REQUIRE(system_credit_total() == 0);
    const std::size_t backed = backed_total();
    deallocate(block, 48);
    CHECK(system_thread_credit() == backed_for(48, 16));
    CHECK(backed_total() == backed);
    trim(Mode::All);
    CHECK(backed_total() == backed - backed_for(48, 16));
}

TEST_CASE("a thread's exit returns its credit") {
    std::size_t held = 0;
    std::thread worker([&] {
        deallocate(allocate(48, 16));
        held = system_thread_credit();
    });
    worker.join();
    CHECK(held != 0);
    CHECK(system_credit_total() == system_thread_credit());
}

TEST_CASE("a forked child gives back the credit of threads it lost") {
    detail::Manager::get();
    CreditHolder holder;
    deallocate(allocate(48, 16));
    REQUIRE(system_credit_total() > system_thread_credit());
    const std::size_t real = real_backed();
    const std::size_t own = system_thread_credit();
    const pid_t pid = ::fork();
    if (pid == 0) {
        const bool exact =
            system_credit_total() == own && backed_total() == real + own;
        ::_exit(exact ? 0 : 1);
    }
    REQUIRE(pid > 0);
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE("a thread keeps at most two chunks of credit") {
    constexpr std::size_t BLOCK = 256;
    constexpr std::size_t COUNT = 2048;
    static_assert(COUNT * BLOCK > 4 * SYSTEM_CREDIT_CHUNK);
    std::size_t most = 0;
    bool exact = false;
    std::thread worker([&] {
        static void* blocks[COUNT];
        // The thread's cache page stays charged once mapped.
        deallocate(allocate(BLOCK, 16), BLOCK);
        const std::size_t before = real_backed();
        for (void*& p : blocks) p = allocate(BLOCK, 16);
        for (void* p : blocks) {
            deallocate(p, BLOCK);
            most = std::max(most, system_thread_credit());
        }
        exact = real_backed() == before;
    });
    worker.join();
    CHECK(most > SYSTEM_CREDIT_CHUNK);
    CHECK(most <= 2 * SYSTEM_CREDIT_CHUNK);
    CHECK(exact);
}

// Run by "a fork before the manager exists gives back lost credit" in a new
// process, where nothing has made the manager.
TEST_CASE("system fork before the manager" * doctest::skip()) {
    fresh_process::announce();
    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};
    std::thread holder([&] {
        deallocate(allocate(48, 16));
        ready.store(true, std::memory_order_release);
        static_cast<void>(wait_for(done));
    });
    const bool held = wait_for(ready);
    deallocate(allocate(48, 16));
    const std::size_t real = real_backed();
    const std::size_t own = system_thread_credit();
    const pid_t pid = ::fork();
    if (pid == 0) {
        const bool exact =
            system_credit_total() == own && backed_total() == real + own;
        ::_exit(exact ? 0 : 1);
    }
    int status = 0;
    const bool waited = pid > 0 && ::waitpid(pid, &status, 0) == pid;
    done.store(true, std::memory_order_release);
    holder.join();
    REQUIRE(held);
    REQUIRE(waited);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE("a fork before the manager exists gives back lost credit") {
    auto result = fresh_process::run("system fork before the manager", 60000);
    CHECK(result.ok());
}

TEST_CASE("cold system infallible block at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    CapSettings settings(backed_total() + page_bytes() / 2);
    std::thread cold([] { deallocate(allocate(64, 16)); });
    cold.join();
}

TEST_CASE("an infallible block on a cold thread at a full cap aborts") {
    auto result = fresh_process::run(
        "cold system infallible block at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 64 bytes"));
}

TEST_CASE("cold system pool block at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    CapSettings settings(backed_total() + page_bytes() / 2);
    std::thread cold([] {
        Pool& pool = Manager::get().general();
        deallocate(allocate(64, 16, pool));
    });
    cold.join();
}

TEST_CASE("a pool block on a cold thread at a full cap names its size") {
    auto result =
        fresh_process::run("cold system pool block at a full hard cap", 60000);
    // The message names the request, not the cache page it needed.
    CHECK(result.aborted_with("out of memory allocating 64 bytes"));
}

TEST_CASE("cold system reallocate at a full hard cap" * doctest::skip()) {
    fresh_process::announce_abort();
    void* block = allocate(64, 16);
    trim(Mode::All);
    CapSettings settings(backed_total() + page_bytes() / 2);
    std::thread cold([block] { deallocate(reallocate(block, 64, 4096, 16)); });
    cold.join();
}

TEST_CASE("a reallocate on a cold system thread at a full cap names its size") {
    auto result =
        fresh_process::run("cold system reallocate at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 4096 bytes"));
}

TEST_CASE("cold system zero-byte pool block at a full hard cap" *
          doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    CapSettings settings(backed_total() + page_bytes() / 2);
    std::thread cold([] {
        Pool& pool = Manager::get().general();
        deallocate(allocate(0, 16, pool));
    });
    cold.join();
}

TEST_CASE("a zero-byte pool block on a cold thread at a full cap names 0") {
    auto result = fresh_process::run(
        "cold system zero-byte pool block at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 0 bytes"));
}

TEST_CASE("cold system reallocate to zero at a full hard cap" *
          doctest::skip()) {
    fresh_process::announce_abort();
    void* block = allocate(64, 16);
    trim(Mode::All);
    CapSettings settings(backed_total() + page_bytes() / 2);
    std::thread cold([block] { deallocate(reallocate(block, 64, 0, 16)); });
    cold.join();
}

TEST_CASE("a reallocate to zero on a cold system thread names 0") {
    auto result = fresh_process::run(
        "cold system reallocate to zero at a full hard cap", 60000);
    CHECK(result.aborted_with("out of memory allocating 0 bytes"));
}

TEST_CASE("a config of zero gives the default cap") {
    Config c;
    c.hard_cap = 0;
    configure(c);
    CHECK(hard_cap() == default_hard_cap());
    CHECK(hard_cap() != 0);
    CHECK(config().hard_cap == 0);
    CHECK(explicit_hard_cap() == 0);
    c.hard_cap = NO_HARD_CAP;
    configure(c);
    CHECK(hard_cap() == 0);
    CHECK(config().hard_cap == NO_HARD_CAP);
    CHECK(explicit_hard_cap() == 0);
    // A saved config keeps the cap off when restored.
    configure(config());
    CHECK(hard_cap() == 0);
    c.hard_cap = 64 * MIB;
    configure(c);
    CHECK(hard_cap() == 64 * MIB);
    CHECK(config().hard_cap == 64 * MIB);
    CHECK(explicit_hard_cap() == 64 * MIB);
    c.hard_cap = NO_HARD_CAP;
    configure(c);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

namespace {

thread_local bool t_pause = false;
std::atomic<bool> g_paused{false};
std::atomic<bool> g_resume{false};

void pause_at_cap_read(CapProbe point) noexcept {
    if (point != CapProbe::CapRead || !t_pause) return;
    t_pause = false;
    g_paused.store(true, std::memory_order_release);
    static_cast<void>(wait_for(g_resume));
}

// Runs @p body on a warm thread that pauses at its first cap read and runs
// @p change while it is paused.
template <class Body, class Change>
void cap_change_during(Body body, Change change) {
    std::atomic<bool> warm{false};
    std::atomic<bool> start{false};
    g_paused.store(false);
    g_resume.store(false);
    std::thread worker([&] {
        deallocate(allocate(64, 16));
        warm.store(true, std::memory_order_release);
        if (!wait_for(start)) return;
        t_pause = true;
        body();
        t_pause = false;
    });
    REQUIRE(wait_for(warm));
    set_cap_probe(pause_at_cap_read);
    start.store(true, std::memory_order_release);
    REQUIRE(wait_for(g_paused));
    change();
    g_resume.store(true, std::memory_order_release);
    worker.join();
    set_cap_probe(nullptr);
}

// Past the credit, so the block reads the cap and is charged exactly.
constexpr std::size_t LARGE = 256 * 1024;

}  // namespace

TEST_CASE("a large block keeps the cap it read when it is cleared") {
    std::size_t before = 0;
    void* block = nullptr;
    {
        CapSettings settings(backed_total() + 64 * MIB);
        cap_change_during(
            [&] {
                // The worker's credit goes back at its exit.
                before = backed_total() - system_thread_credit();
                block = allocate(LARGE, 16);
            },
            [] { set_hard_cap(0); });
    }
    REQUIRE(block != nullptr);
    CHECK(backed_total() == before + backed_for(LARGE, 16));
    deallocate(block, LARGE);
    CHECK(backed_total() == before);
}

TEST_CASE("a large block keeps the cap it read when it is lowered") {
    std::size_t before = 0;
    void* block = nullptr;
    {
        CapSettings settings(backed_total() + 64 * MIB);
        cap_change_during(
            [&] {
                // The worker's credit goes back at its exit.
                before = backed_total() - system_thread_credit();
                block = allocate(LARGE, 16);
            },
            [] { set_hard_cap(backed_total()); });
    }
    REQUIRE(block != nullptr);
    CHECK(backed_total() == before + backed_for(LARGE, 16));
    deallocate(block, LARGE);
    CHECK(backed_total() == before);
}

TEST_CASE("a cold thread's cache and block meet one cap read") {
    constexpr std::size_t BLOCK = MIB;
    PoolHandle pool = Manager::get().root().child("cold");
    REQUIRE(pool);
    trim(Mode::All);
    void* got = nullptr;
    std::atomic<bool> done{false};
    {
        // Room for a cache page, not for the block.
        CapSettings settings(backed_total() + 2 * page_bytes());
        g_paused.store(false);
        g_resume.store(false);
        set_cap_probe(pause_at_cap_read);
        std::thread cold([&] {
            t_pause = true;
            got = try_allocate_at(BLOCK, 16, *pool, nullptr);
            t_pause = false;
            done.store(true, std::memory_order_release);
        });
        REQUIRE(wait_for(g_paused));
        set_hard_cap(std::size_t{1} << 60);
        g_resume.store(true, std::memory_order_release);
        cold.join();
        set_cap_probe(nullptr);
    }
    CHECK(done.load());
    CHECK(got == nullptr);
    deallocate(got);
}

// Run by "an infallible refusal names the cap it read" in a new process.
TEST_CASE("system refusal under the cap it read" * doctest::skip()) {
    fresh_process::announce_abort();
    deallocate(allocate(64, 16));
    trim(Mode::All);
    const std::size_t cap = backed_total() + MIB;
    set_hard_cap(cap);
    cap_change_during([] { deallocate(allocate(2 * MIB, 16)); },
                      [] { set_hard_cap(std::size_t{1} << 60); });
}

TEST_CASE("an infallible refusal names the cap it read and the backed bytes") {
    auto result =
        fresh_process::run("system refusal under the cap it read", 60000);
    CHECK(result.aborted_with("out of memory allocating 2097152 bytes"));
    CHECK(result.aborted_with("bytes backed"));
    CHECK_FALSE(result.aborted_with("charged"));
    // The cap the block read, not the one set while it paused.
    CHECK_FALSE(result.aborted_with("is 1152921504606846976 bytes"));
}

namespace {

std::atomic<bool> g_exit_at_lock{false};
std::atomic<bool> g_fork_locked{false};
std::atomic<int> g_child_status{-1};
std::atomic<std::size_t> g_real{0};
std::atomic<std::size_t> g_own{0};
thread_local bool t_forker = false;
std::atomic<bool> g_exit_ready{false};
std::atomic<bool> g_exit_now{false};
std::atomic<bool> g_forked{false};
// Not thread_local: macOS can free thread-local storage before the cache's
// exit hook runs, and a later read sees it new.
std::atomic<bool> g_exit_pause{false};
// Waits in the hook that gave up, and returns that waited for the fork.
std::atomic<int> g_waits_lost{0};
std::atomic<int> g_exit_waited{0};

// The fork holds its lock until the exiting thread reached it. Only the
// parent sets the flags these waits read, so the forking thread, the only
// thread of the child, never waits on them there.
void exit_while_fork_locked(CapProbe point) noexcept {
    if (point == CapProbe::ForkLocked && t_forker) {
        g_fork_locked.store(true, std::memory_order_release);
        if (!wait_for(g_exit_at_lock)) g_waits_lost.fetch_add(1);
    } else if (point == CapProbe::CreditExit &&
               g_fork_locked.load(std::memory_order_acquire)) {
        g_exit_at_lock.store(true, std::memory_order_release);
    } else if (point == CapProbe::CreditTaken && !t_forker &&
               g_exit_pause.exchange(false)) {
        // A return the fork did not wait for would be half done in the child.
        if (wait_for(g_forked)) {
            g_exit_waited.fetch_add(1);
        } else {
            g_waits_lost.fetch_add(1);
        }
    }
}

// Raw threads: no block of this library is made or freed between the real
// use read and the fork but the credit return under test.
void* exiting_thread(void*) {
    deallocate(allocate(48, 16));
    g_exit_ready.store(true, std::memory_order_release);
    static_cast<void>(wait_for(g_exit_now));
    g_exit_pause.store(true);
    return nullptr;
}

void* forking_thread(void*) {
    t_forker = true;
    const pid_t pid = ::fork();
    if (pid == 0) {
        // The exiting thread's credit is back in the counters, or it is
        // still in its cache, where the child gives it back.
        const bool exact = system_credit_total() == 0 &&
                           backed_total() == g_real.load() + g_own.load();
        ::_exit(exact ? 0 : 1);
    }
    g_forked.store(true, std::memory_order_release);
    int status = -1;
    if (pid > 0 && ::waitpid(pid, &status, 0) == pid)
        g_child_status.store(status);
    return nullptr;
}

}  // namespace

// Run by "a thread exit waits for a fork that holds the lock" in a new
// process.
TEST_CASE("system exit during a fork" * doctest::skip()) {
    fresh_process::announce();
    detail::Manager::get();
    pthread_t exiting;
    pthread_t forking;
    REQUIRE(::pthread_create(&exiting, nullptr, exiting_thread, nullptr) == 0);
    const bool ready = wait_for(g_exit_ready);
    trim(Mode::All);
    g_real.store(real_backed());
    g_own.store(0);
    set_cap_probe(exit_while_fork_locked);
    const std::uint64_t start = dftracer::utils::dstd::steady_now_ns();
    REQUIRE(::pthread_create(&forking, nullptr, forking_thread, nullptr) == 0);
    const bool locked = wait_for(g_fork_locked);
    g_exit_now.store(true, std::memory_order_release);
    ::pthread_join(forking, nullptr);
    ::pthread_join(exiting, nullptr);
    const std::uint64_t took = dftracer::utils::dstd::steady_now_ns() - start;
    set_cap_probe(nullptr);
    REQUIRE(ready);
    REQUIRE(locked);
    CHECK(g_waits_lost.load() == 0);
    CHECK(g_exit_waited.load() == 1);
    CHECK(took < 1'000'000'000ULL);
    int status = g_child_status.load();
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    // In the parent the exited thread gave its credit back.
    CHECK(system_credit_total() == system_thread_credit());
    CHECK(backed_total() == g_real.load() + system_thread_credit());
}

TEST_CASE("a thread exit waits for a fork that holds the lock") {
    auto result = fresh_process::run("system exit during a fork", 60000);
    CHECK(result.ok());
}

namespace {

// What a fork's child reads from its counters, sent back through a pipe.
struct ChildCounters {
    std::size_t backed = 0;
    std::size_t credit = 0;
    std::size_t own = 0;
};

// A CapSettings set after its owner was made: the cap goes back to none
// when it goes away.
class LateCap {
   public:
    LateCap() = default;
    ~LateCap() {
        if (!set_) return;
        Config c;
        c.hard_cap = NO_HARD_CAP;
        configure(c);
        set_fallible_reserve_max(64 * MIB);
    }
    LateCap(const LateCap&) = delete;
    LateCap& operator=(const LateCap&) = delete;
    void set(std::size_t hard_cap) {
        set_ = true;
        set_fallible_reserve_max(0);
        Config c;
        c.hard_cap = hard_cap;
        configure(c);
    }

   private:
    bool set_ = false;
};

thread_local bool t_mover = false;
thread_local bool t_fork_thread = false;
std::atomic<CapProbe> g_move_point{CapProbe::CreditTaken};
std::atomic<bool> g_move_paused{false};
std::atomic<bool> g_move_resume{false};
std::atomic<bool> g_move_released{false};
std::atomic<bool> g_fork_saw_move{false};
std::atomic<bool> g_forked_parent{false};

// Waits for either flag, with the same bound as wait_for().
bool wait_for_either(const std::atomic<bool>& a, const std::atomic<bool>& b) {
    const std::uint64_t end =
        dftracer::utils::dstd::steady_now_ns() + 30'000'000'000ULL;
    while (!a.load(std::memory_order_acquire) &&
           !b.load(std::memory_order_acquire)) {
        if (dftracer::utils::dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

// The mover pauses once at its transfer point, and the fork lets it go on
// from its prepare. The mover then stays in the transfer until the fork saw
// it in flight, or forked without waiting, which copies it half done.
void fork_during_move(CapProbe point) noexcept {
    if (point == CapProbe::ForkLocked && t_fork_thread) {
        g_move_resume.store(true, std::memory_order_release);
        return;
    }
    if (point == CapProbe::ForkSawMove && t_fork_thread) {
        g_fork_saw_move.store(true, std::memory_order_release);
        return;
    }
    if (!t_mover || point != g_move_point.load(std::memory_order_acquire))
        return;
    t_mover = false;
    g_move_paused.store(true, std::memory_order_release);
    if (!wait_for(g_move_resume)) return;
    if (!wait_for_either(g_fork_saw_move, g_forked_parent)) return;
    g_move_released.store(true, std::memory_order_release);
}

// Forks from a thread with no cache of its own; the child sends its
// counters and exits.
bool fork_and_read(ChildCounters& got) {
    int fds[2];
    if (::pipe(fds) != 0) return false;
    bool read_ok = false;
    int status = -1;
    std::thread forker([&] {
        t_fork_thread = true;
        const pid_t pid = ::fork();
        if (pid == 0) {
            const ChildCounters c{backed_total(), system_credit_total(),
                                  system_thread_credit()};
            const bool sent =
                ::write(fds[1], &c, sizeof c) == static_cast<ssize_t>(sizeof c);
            ::_exit(sent ? 0 : 1);
        }
        g_forked_parent.store(true, std::memory_order_release);
        if (pid > 0) {
            read_ok = ::read(fds[0], &got, sizeof got) ==
                      static_cast<ssize_t>(sizeof got);
            if (::waitpid(pid, &status, 0) != pid) status = -1;
        }
    });
    forker.join();
    ::close(fds[0]);
    ::close(fds[1]);
    return read_ok && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

// Runs @p prepare on a mover, @p between here, then @p step on the mover; a
// fork lands while the mover sits at @p point inside its transfer. The child's
// counters equal the parent's live blocks after the step (or that less @p
// block, charged after the transfer) plus the child's own credit.
template <class Prepare, class Between, class Step>
void check_fork_during(CapProbe point, Prepare prepare, Between between,
                       Step step, std::size_t block = 0) {
    std::atomic<bool> prepared{false};
    std::atomic<bool> go{false};
    std::atomic<bool> stepped{false};
    std::atomic<bool> finish{false};
    g_move_point.store(point, std::memory_order_release);
    g_move_paused.store(false);
    g_move_resume.store(false);
    g_move_released.store(false);
    g_fork_saw_move.store(false);
    g_forked_parent.store(false);
    std::thread mover([&] {
        auto finish_step = prepare();
        prepared.store(true, std::memory_order_release);
        if (!wait_for(go)) return;
        t_mover = true;
        step(finish_step);
        t_mover = false;
        stepped.store(true, std::memory_order_release);
        static_cast<void>(wait_for(finish));
        finish_step();
        trim_thread();
    });
    REQUIRE(wait_for(prepared));
    between();
    set_cap_probe(fork_during_move);
    go.store(true, std::memory_order_release);
    const bool paused = wait_for(g_move_paused);
    ChildCounters child;
    const bool forked = paused && fork_and_read(child);
    const bool done = wait_for(stepped);
    set_cap_probe(nullptr);
    const std::size_t real = real_backed();
    finish.store(true, std::memory_order_release);
    mover.join();
    REQUIRE(paused);
    REQUIRE(forked);
    REQUIRE(done);
    CHECK(g_move_released.load());
    CHECK(g_fork_saw_move.load());
    // The child lost the mover, so only its own credit is left.
    CHECK(child.own == 0);
    CHECK(child.credit == child.own);
    const std::size_t child_real = child.backed - child.credit;
    CAPTURE(child_real);
    CAPTURE(real);
    CHECK((child_real == real || (block != 0 && child_real == real - block)));
}

}  // namespace

TEST_CASE("a fork waits for a credit return in flight") {
    check_fork_during(
        CapProbe::CreditTaken,
        [] {
            deallocate(allocate(48, 16), 48);
            REQUIRE(system_thread_credit() != 0);
            return [] {};
        },
        [] {}, [](auto&) { trim_thread(); });
}

TEST_CASE("a fork waits for a chunk draw in flight") {
    void* block = nullptr;
    check_fork_during(
        CapProbe::CreditDrawn,
        [&] {
            deallocate(allocate(48, 16), 48);
            trim_thread();
            return [&] { deallocate(block, 48); };
        },
        [] {}, [&](auto&) { block = allocate(48, 16); });
    CHECK(block != nullptr);
}

TEST_CASE("a fork waits for a high-water credit return in flight") {
    constexpr std::size_t BLOCK = 256;
    constexpr std::size_t COUNT = 1024;
    static_assert(COUNT * BLOCK > 3 * SYSTEM_CREDIT_CHUNK);
    static void* blocks[COUNT];
    std::size_t freed = 0;
    check_fork_during(
        CapProbe::CreditTaken,
        [&] {
            trim_thread();
            for (void*& p : blocks) p = allocate(BLOCK, 16);
            return [&] {
                for (std::size_t i = freed; i < COUNT; ++i)
                    deallocate(blocks[i], BLOCK);
            };
        },
        [] {},
        [&](auto&) {
            // Up to the free that crossed the high water and no further.
            while (freed < COUNT &&
                   !g_move_paused.load(std::memory_order_acquire)) {
                deallocate(blocks[freed++], BLOCK);
            }
        });
    CHECK(freed < COUNT);
}

TEST_CASE("a fork waits for a refused draw's credit return in flight") {
    constexpr std::size_t PART = 16 * 1024 - SYSTEM_HEADER_SIZE;
    void* first = nullptr;
    void* parts[4] = {};
    std::size_t spare = 0;
    LateCap settings;
    check_fork_during(
        CapProbe::CreditTaken,
        [&] {
            trim_thread();
            first = allocate(48, 16);
            for (int i = 0; i < 3; ++i) parts[i] = allocate(PART, 16);
            spare = system_thread_credit();
            return [&] {
                for (void* p : parts) deallocate(p, PART);
                deallocate(first, 48);
            };
        },
        // Room for one more part, not for a chunk.
        [&] { settings.set(backed_total() + 20000); },
        [&](auto&) { parts[3] = allocate(PART, 16); }, backed_for(PART, 16));
    CHECK(spare != 0);
    CHECK(spare < backed_for(PART, 16));
    CHECK(parts[3] != nullptr);
}

namespace {

std::atomic<bool> g_scan_armed{false};
std::atomic<bool> g_flag_start{false};
std::atomic<bool> g_flag_raised{false};
std::atomic<bool> g_flag_go{false};
thread_local bool t_flagger = false;

// The armed fork, after its wait for the moves in flight, lets a mover raise
// its flag and forks while the mover stops before it reads the fork flag.
void flag_after_scan(CapProbe point) noexcept {
    if (point == CapProbe::ForkScanned && g_scan_armed.exchange(false)) {
        g_flag_start.store(true, std::memory_order_release);
        static_cast<void>(wait_for(g_flag_raised));
        return;
    }
    if (point == CapProbe::MoveFlagged && t_flagger) {
        t_flagger = false;
        g_flag_raised.store(true, std::memory_order_release);
        static_cast<void>(wait_for(g_flag_go));
    }
}

}  // namespace

TEST_CASE("a child forks again after a fork that copied a raised move flag") {
    std::atomic<bool> ready{false};
    std::thread mover([&] {
        deallocate(allocate(48, 16), 48);
        ready.store(true, std::memory_order_release);
        if (!wait_for(g_flag_start)) return;
        t_flagger = true;
        trim_thread();
        t_flagger = false;
    });
    REQUIRE(wait_for(ready));
    g_scan_armed.store(true);
    set_cap_probe(flag_after_scan);
    int status = -1;
    std::thread forker([&] {
        const pid_t pid = ::fork();
        if (pid == 0) {
            // The child's own fork waits for no lost thread's move. A hang
            // ends in SIGALRM, not in a stuck test.
            ::alarm(10);
            const pid_t again = ::fork();
            if (again == 0) ::_exit(0);
            int inner = -1;
            const bool ok = again > 0 && ::waitpid(again, &inner, 0) == again &&
                            WIFEXITED(inner) && WEXITSTATUS(inner) == 0;
            ::_exit(ok ? 0 : 1);
        }
        g_flag_go.store(true, std::memory_order_release);
        if (pid > 0 && ::waitpid(pid, &status, 0) != pid) status = -1;
    });
    forker.join();
    mover.join();
    set_cap_probe(nullptr);
    CHECK(g_flag_raised.load());
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

#endif

TEST_CASE("zero-size blocks are distinct") {
    std::set<void*> seen;
    std::vector<void*> blocks;
    for (int i = 0; i < 64; ++i) {
        void* p = allocate(0, 16);
        CHECK(seen.insert(p).second);
        blocks.push_back(p);
    }
    for (void* p : blocks) deallocate(p, 0);
}

TEST_CASE("null frees are no-ops") {
    deallocate(nullptr);
    deallocate(nullptr, 0);
}

// Run only by the ctest memory_asan_overrun, which expects ASan to report it.
TEST_CASE("planted overrun" * doctest::skip()) {
    REQUIRE(config().backend == Backend::System);
    constexpr std::size_t size = 24;
    auto* p = static_cast<volatile char*>(allocate(size, 16));
    p[size] = 1;
    deallocate(const_cast<char*>(p), size);
}
