// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/reading_cache.h>
#include <doctest/doctest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

using dftracer::utils::memory::detail::ReadingCache;

namespace {
constexpr std::uint64_t AGE = 50;
}

TEST_CASE("a reading is held for its age and read again after") {
    ReadingCache cache(AGE);
    int reads = 0;
    auto read_as = [&](std::size_t value) {
        return [&reads, value] {
            ++reads;
            return value;
        };
    };
    CHECK(cache.get(100, read_as(1)) == 1);
    CHECK(reads == 1);
    CHECK(cache.get(100 + AGE - 1, read_as(2)) == 1);
    CHECK(reads == 1);
    CHECK(cache.get(100 + AGE, read_as(3)) == 3);
    CHECK(reads == 2);
    CHECK(cache.get(100 + AGE + 1, read_as(4)) == 3);
    CHECK(reads == 2);
}

TEST_CASE("a clock that reads earlier than the held reading holds it") {
    ReadingCache cache(AGE);
    CHECK(cache.get(500, [] { return std::size_t{7}; }) == 7);
    CHECK(cache.get(400, [] { return std::size_t{8}; }) == 7);
}

TEST_CASE("a slow refresh does not put its old value under a newer time") {
    ReadingCache cache(AGE);
    std::atomic<bool> slow_started{false};
    std::atomic<bool> release_slow{false};
    std::size_t slow_got = 0;
    std::thread slow([&] {
        slow_got = cache.get(100, [&] {
            slow_started.store(true);
            while (!release_slow.load()) std::this_thread::yield();
            return std::size_t{1};
        });
    });
    while (!slow_started.load()) std::this_thread::yield();
    CHECK(cache.get(200, [] { return std::size_t{2}; }) == 2);
    release_slow.store(true);
    slow.join();
    CHECK(slow_got == 1);

    int reads = 0;
    const std::size_t later = cache.get(210, [&] {
        ++reads;
        return std::size_t{99};
    });
    CHECK(later == 2);
    CHECK(reads == 0);
}

TEST_CASE(
    "a value read from the cache is the value of a refresh within its age") {
    // The value of a refresh is the time it started. A reader at time `now`
    // gets a value that is no older than the age, or one that a reader of a
    // later time read: a value is never held under the time of a later refresh.
    constexpr std::uint64_t AGE_TICKS = 64;
    constexpr int THREADS = 6;
    constexpr int ROUNDS = 20000;
    ReadingCache cache(AGE_TICKS);
    std::atomic<std::uint64_t> clock{1};
    std::atomic<std::uint64_t> torn{0};
    std::vector<std::thread> workers;
    for (int w = 0; w < THREADS; ++w) {
        workers.emplace_back([&, w] {
            for (int i = 0; i < ROUNDS; ++i) {
                const std::uint64_t now = clock.fetch_add(1);
                const std::size_t got = cache.get(now, [&] {
                    if ((i + w) % 7 == 0)
                        for (int spin = 0; spin < 50; ++spin)
                            std::this_thread::yield();
                    return static_cast<std::size_t>(now);
                });
                if (got <= now && now - got >= AGE_TICKS) torn.fetch_add(1);
            }
        });
    }
    for (std::thread& t : workers) t.join();
    CHECK(torn.load() == 0);
}
