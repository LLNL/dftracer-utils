// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <stdexcept>

using namespace dftracer::utils;

using Status = dstd::StringIntern::InsertStatus;

TEST_SUITE("StringIntern") {
    TEST_CASE("StringIntern - a table of a few strings costs a few KB") {
        // A build makes one table per file, so a fixed cost per table grows
        // with the file count.
        memory::PoolHandle pool =
            memory::detail::Manager::get().general().child("intern size");
        {
            dstd::StringIntern intern(pool.get());
            for (int i = 0; i < 100; ++i)
                intern.get_or_insert(dstd::fmt<"s{}">(i));
            MESSAGE("bytes for 100 strings: " << pool->live());
            CHECK(pool->live() < 128 * 1024);
        }
        CHECK(pool->live() == 0);
    }

    TEST_CASE("StringIntern - counts what it allocates, long strings too") {
        // A build charges the table's growth by this count. The pool counts
        // whole spans, so it bounds the count from above.
        memory::PoolHandle pool =
            memory::detail::Manager::get().general().child("intern count");
        {
            dstd::StringIntern intern(pool.get());
            // One long string in 16, where a sample of every 16th misses it.
            const dstd::String tail(8192, 'x');
            std::uint64_t text = 0;
            for (int i = 0; i < 20000; ++i) {
                const dstd::String s = i % 16 == 1 ? dstd::fmt<"{}{}">(tail, i)
                                                   : dstd::fmt<"s{}">(i);
                text += s.size();
                intern.get_or_insert(s);
            }
            INFO("count ", intern.allocated_bytes(), " text ", text, " live ",
                 pool->live());
            CHECK(intern.allocated_bytes() >= text);
            CHECK(intern.allocated_bytes() <= pool->live());
        }
        CHECK(pool->live() == 0);
    }

    TEST_CASE("StringIntern - round trips every string it is given") {
        dstd::StringIntern intern;
        dstd::Vector<std::uint32_t> ids;
        constexpr int N = 200000;
        for (int i = 0; i < N; ++i)
            ids.push_back(intern.get_or_insert(dstd::fmt<"value_{}">(i)));
        for (int i = 0; i < N; ++i) {
            CHECK(intern.resolve(ids[i]) == dstd::fmt<"value_{}">(i));
        }
        CHECK(intern.get_or_insert("value_7") == ids[7]);
    }

    TEST_CASE("StringIntern - find gives the id of a held string only") {
        dstd::StringIntern intern;
        CHECK(intern.find("dur") == dstd::StringIntern::NO_ID);
        const auto dur = intern.get_or_insert("dur");
        const auto size = intern.get_or_insert("size");
        CHECK(intern.find("dur") == dur);
        CHECK(intern.find("size") == size);
        CHECK(intern.find("du") == dstd::StringIntern::NO_ID);
        CHECK(intern.find("dur_sum") == dstd::StringIntern::NO_ID);
        CHECK(intern.find("") == dstd::StringIntern::NO_ID);
        CHECK(intern.get_or_insert("dur") == dur);
    }

    TEST_CASE("StringIntern - a free slot inside the table is empty") {
        dstd::StringIntern intern;
        auto id = intern.get_or_insert("a");
        CHECK(intern.resolve(id) == "a");
        CHECK(intern.resolve(id + 1).empty());
    }

    TEST_CASE("StringIntern - resolve past the table ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        dstd::StringIntern intern;
        intern.resolve(dstd::StringIntern::FAST_CAPACITY);
    }

    TEST_CASE("StringIntern - ids beyond the table are reported, not empty") {
        auto result = fresh_process::run(
            "StringIntern - resolve past the table ends the process");
        CHECK(result.aborted_with("string intern: id is out of range"));
    }

    TEST_CASE("StringIntern - insert_at_id preserves loaded ids") {
        dstd::StringIntern intern;
        CHECK(intern.insert_at_id(5000000, "loaded") == Status::Ok);
        CHECK(intern.resolve(5000000) == "loaded");
        CHECK(intern.get_or_insert("loaded") == 5000000);
        CHECK(intern.insert_at_id(5000000, "loaded") == Status::Ok);
        CHECK(intern.resolve(5000000) == "loaded");
        // Ids are index-local, so a second dictionary claiming the same id
        // must not silently take over or be silently dropped.
        CHECK(intern.insert_at_id(5000000, "other") == Status::Conflict);
        CHECK(intern.resolve(5000000) == "loaded");
    }

    TEST_CASE("StringIntern - insert_at_id reports an id past the table") {
        dstd::StringIntern intern;
        CHECK(intern.insert_at_id(dstd::StringIntern::FAST_CAPACITY, "x") ==
              Status::OutOfRange);
        CHECK(intern.size() == 0u);
    }

    TEST_CASE("StringIntern - new strings never reuse a loaded id") {
        dstd::StringIntern intern;
        CHECK(intern.insert_at_id(42, "loaded") == Status::Ok);
        for (int i = 0; i < 100; ++i) {
            auto id = intern.get_or_insert(dstd::fmt<"fresh_{}">(i));
            CHECK(id != 42u);
            CHECK(intern.resolve(id) == dstd::fmt<"fresh_{}">(i));
        }
        CHECK(intern.resolve(42) == "loaded");
    }

    TEST_CASE("StringIntern - ids loaded near the top leave the space free") {
        dstd::StringIntern intern;
        const auto top =
            static_cast<std::uint32_t>(dstd::StringIntern::FAST_CAPACITY - 1);
        REQUIRE(intern.insert_at_id(top, "last") == Status::Ok);
        REQUIRE(intern.insert_at_id(1, "early") == Status::Ok);
        for (std::uint32_t i = 0; i < 5000; ++i) {
            const dstd::String text = dstd::fmt<"fresh_{}">(i);
            const auto id = intern.get_or_insert(text);
            // Dense but for the loaded one.
            CHECK(id == (i == 0 ? 0 : i + 1));
            CHECK(intern.resolve(id) == text);
        }
        CHECK(intern.resolve(top) == "last");
        CHECK(intern.resolve(1) == "early");
        CHECK(intern.size() == 5002);
        CHECK(intern.entry_count() == 5002);
    }

    TEST_CASE("StringIntern - inserts pass ids that another thread loads") {
        constexpr std::uint32_t LOADED = 20000;
        constexpr int THREADS = 4;
        constexpr int PER_THREAD = 10000;
        dstd::StringIntern intern;
        dstd::Vector<Status> loads(LOADED, Status::Ok);
        dstd::Vector<dstd::Vector<std::uint32_t>> ids(THREADS);
        dstd::Vector<dstd::Thread> threads;
        threads.emplace_back([&] {
            for (std::uint32_t i = 0; i < LOADED; ++i)
                loads[i] = intern.insert_at_id(i * 2, dstd::fmt<"l{}">(i));
        });
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < PER_THREAD; ++i)
                    ids[t].push_back(
                        intern.get_or_insert(dstd::fmt<"{}_{}">(t, i)));
            });
        }
        for (auto& th : threads) th.join();
        for (int t = 0; t < THREADS; ++t)
            for (int i = 0; i < PER_THREAD; ++i)
                REQUIRE(intern.resolve(ids[t][i]) == dstd::fmt<"{}_{}">(t, i));
        std::size_t held = 0;
        for (std::uint32_t i = 0; i < LOADED; ++i) {
            const bool is_loaded = intern.resolve(i * 2) == dstd::fmt<"l{}">(i);
            REQUIRE(is_loaded == (loads[i] == Status::Ok));
            held += is_loaded ? 1 : 0;
        }
        CHECK(intern.entry_count() ==
              held + static_cast<std::size_t>(THREADS) * PER_THREAD);
    }

    TEST_CASE("StringIntern - insertion log enumerates only real entries") {
        // Loaded ids are sparse over the whole id space, so anything
        // persisting the dictionary must walk the log, not the id range.
        dstd::StringIntern intern;
        dstd::Vector<dstd::String> inserted;
        for (std::uint32_t i = 0; i < 1000; ++i) {
            inserted.push_back(dstd::fmt<"value_{}">(i));
            REQUIRE(intern.insert_at_id(i * 7919, inserted.back()) ==
                    Status::Ok);
        }
        intern.get_or_insert("value_0");
        REQUIRE(intern.entry_count() == inserted.size());
        for (std::size_t n = 0; n < intern.entry_count(); ++n) {
            CHECK(intern.resolve(intern.entry_id(n)) == inserted[n]);
        }
    }

    TEST_CASE("StringIntern - concurrent inserts all resolve") {
        dstd::StringIntern intern;
        constexpr int THREADS = 8;
        constexpr int PER_THREAD = 20000;
        dstd::Vector<dstd::Thread> threads;
        dstd::Vector<dstd::Vector<std::uint32_t>> ids(THREADS);
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < PER_THREAD; ++i)
                    ids[t].push_back(
                        intern.get_or_insert(dstd::fmt<"{}_{}">(t, i)));
            });
        }
        for (auto& th : threads) th.join();
        for (int t = 0; t < THREADS; ++t) {
            for (int i = 0; i < PER_THREAD; ++i) {
                CHECK(intern.resolve(ids[t][i]) == dstd::fmt<"{}_{}">(t, i));
            }
        }
    }

    TEST_CASE("StringIntern - a single writer gives the ids of a locked one") {
        dstd::StringIntern locked;
        dstd::StringIntern single;
        single.set_single_writer();
        constexpr int N = 100000;
        constexpr int READERS = 4;
        auto name = [](int i) { return dstd::fmt<"v{}">(i % (N / 2)); };
        std::atomic<bool> done{false};
        std::atomic<int> wrong{0};
        dstd::Vector<dstd::Thread> readers;
        for (int t = 0; t < READERS; ++t) {
            readers.emplace_back([&, t] {
                for (int i = t; !done.load(std::memory_order_acquire);
                     i = (i + 7919) % (N / 2)) {
                    const auto id = single.find(name(i));
                    if (id != dstd::StringIntern::NO_ID &&
                        single.resolve(id) != name(i))
                        wrong.fetch_add(1);
                }
            });
        }
        dstd::Thread writer([&] {
            for (int i = 0; i < N; ++i) {
                if (single.get_or_insert(name(i)) !=
                    locked.get_or_insert(name(i)))
                    wrong.fetch_add(1);
            }
            done.store(true, std::memory_order_release);
        });
        writer.join();
        for (auto& th : readers) th.join();
        CHECK(wrong.load() == 0);
        CHECK(single.size() == locked.size());
        REQUIRE(single.entry_count() == locked.entry_count());
        for (std::size_t n = 0; n < single.entry_count(); ++n)
            CHECK(single.entry_id(n) == locked.entry_id(n));
    }

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("StringIntern - a single writer inserts with no lock") {
        auto& locks = dstd::detail::g_intern_insert_locks;
        constexpr std::uint64_t N = 1000;
        dstd::StringIntern locked;
        auto before = locks.load();
        for (std::uint64_t i = 0; i < N; ++i)
            locked.get_or_insert(dstd::fmt<"v{}">(i));
        CHECK(locks.load() - before == N);
        dstd::StringIntern single;
        single.set_single_writer();
        before = locks.load();
        for (std::uint64_t i = 0; i < N; ++i)
            single.get_or_insert(dstd::fmt<"v{}">(i));
        CHECK(locks.load() - before == 0);
    }
#endif

    TEST_CASE("StringIntern - a chunk outlives the intern") {
        dstd::SharedPtr<dstd::StringIntern::Chunk> chunk;
        std::uint32_t len, off;
        {
            dstd::StringIntern intern;
            auto id = intern.get_or_insert("kept alive");
            auto loc = intern.locate(id);
            REQUIRE(loc.data != nullptr);
            chunk = intern.chunk(loc.chunk);
            len = loc.len;
            off = loc.offset;
        }
        CHECK(dstd::StringView(chunk->data() + off, len) == "kept alive");
    }

    TEST_CASE("StringIntern - locate agrees with resolve under threads") {
        dstd::StringIntern intern;
        constexpr int THREADS = 8;
        constexpr int PER_THREAD = 100000;
        dstd::Vector<dstd::Thread> threads;
        dstd::Vector<dstd::Vector<std::uint32_t>> ids(THREADS);
        auto name = [](int t, int i) {
            return dstd::fmt<"s{}">((t % 2) * 1000000 + i);
        };
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < PER_THREAD; ++i) {
                    auto id = intern.get_or_insert(name(t, i));
                    ids[t].push_back(id);
                    auto loc = intern.locate(id);
                    if (dstd::StringView(loc.data, loc.len) != name(t, i))
                        ids[t].push_back(dstd::StringIntern::NO_ID);
                }
            });
        }
        for (auto& th : threads) th.join();
        for (int t = 0; t < THREADS; ++t) {
            std::size_t k = 0;
            for (int i = 0; i < PER_THREAD; ++i) {
                auto id = ids[t][k++];
                REQUIRE(id != dstd::StringIntern::NO_ID);
                auto loc = intern.locate(id);
                CHECK(dstd::StringView(loc.data, loc.len) == name(t, i));
                CHECK(intern.resolve(id) == name(t, i));
                auto c = intern.chunk(loc.chunk);
                CHECK(c->data() + loc.offset == loc.data);
            }
        }
        CHECK(intern.size() == 2u * PER_THREAD);
    }

    TEST_CASE("StringIntern - a string over a chunk gets its own chunk") {
        dstd::StringIntern intern;
        auto small = intern.get_or_insert("small");
        dstd::String big(dstd::StringIntern::CHUNK_BYTES + 1000, 'x');
        big[12345] = 'y';
        auto big_id = intern.get_or_insert(big);
        auto after = intern.get_or_insert("after");
        auto lb = intern.locate(big_id);
        CHECK(lb.len == big.size());
        CHECK(lb.offset == 8);
        CHECK(dstd::StringView(lb.data, lb.len) == big);
        CHECK(intern.chunk(lb.chunk)->size() >= big.size());
        CHECK(lb.chunk != intern.locate(small).chunk);
        CHECK(intern.resolve(after) == "after");
        CHECK(intern.resolve(small) == "small");
        CHECK(intern.get_or_insert(big) == big_id);
    }

    TEST_CASE("StringIntern - records stay inside their chunk") {
        dstd::StringIntern intern;
        dstd::String v(1000, 'a');
        dstd::Vector<std::uint32_t> ids;
        for (int i = 0; i < 3000; ++i) {
            v[0] = static_cast<char>('a' + i % 26);
            v[1] = static_cast<char>('a' + (i / 26) % 26);
            v[2] = static_cast<char>('a' + (i / 676) % 26);
            ids.push_back(intern.get_or_insert(v));
        }
        std::uint32_t max_chunk = 0;
        for (auto id : ids) {
            auto loc = intern.locate(id);
            CHECK(loc.offset + loc.len <= intern.chunk(loc.chunk)->size());
            max_chunk = std::max(max_chunk, loc.chunk);
        }
        CHECK(max_chunk >= 2);
    }

    TEST_CASE("StringIntern - overlapping concurrent inserts agree on ids") {
        dstd::StringIntern intern;
        constexpr int THREADS = 14;
        constexpr int PER_THREAD = 100000;
        constexpr int STRIDE = 5000;
        auto name = [](int k) { return dstd::fmt<"overlap_{}">(k); };
        dstd::Vector<dstd::Thread> threads;
        dstd::Vector<dstd::Vector<std::uint32_t>> ids(THREADS);
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([&, t] {
                ids[t].reserve(PER_THREAD);
                for (int i = 0; i < PER_THREAD; ++i)
                    ids[t].push_back(
                        intern.get_or_insert(name(t * STRIDE + i)));
            });
        }
        for (auto& th : threads) th.join();

        dstd::Map<int, std::uint32_t> id_of;
        for (int t = 0; t < THREADS; ++t) {
            for (int i = 0; i < PER_THREAD; ++i) {
                const int k = t * STRIDE + i;
                const auto [it, fresh] = id_of.emplace(k, ids[t][i]);
                if (!fresh) REQUIRE(it->second == ids[t][i]);
                REQUIRE(intern.resolve(ids[t][i]) == name(k));
            }
        }
        dstd::Set<std::uint32_t> distinct_ids;
        for (const auto& [k, id] : id_of) distinct_ids.insert(id);
        CHECK(distinct_ids.size() == id_of.size());
        CHECK(intern.entry_count() == id_of.size());
        CHECK(intern.size() == id_of.size());

        dstd::Set<std::uint32_t> logged;
        for (std::size_t n = 0; n < intern.entry_count(); ++n)
            logged.insert(intern.entry_id(n));
        CHECK(logged == distinct_ids);
    }

    TEST_CASE("StringIntern - insert_at_id aliases a known string") {
        dstd::StringIntern intern;
        const auto first = intern.get_or_insert("shared");
        CHECK(intern.insert_at_id(first + 7, "shared") == Status::Ok);
        CHECK(intern.resolve(first) == "shared");
        CHECK(intern.resolve(first + 7) == "shared");
        CHECK(intern.get_or_insert("shared") == first);
        CHECK(intern.size() == 2);
        const auto next = intern.get_or_insert("after the loaded id");
        CHECK(next != first);
        CHECK(next != first + 7);
        CHECK(intern.resolve(next) == "after the loaded id");
    }

    TEST_CASE("StringIntern - the log is in insertion order") {
        dstd::StringIntern intern;
        dstd::Vector<std::uint32_t> ids;
        for (int i = 0; i < 5000; ++i)
            ids.push_back(intern.get_or_insert(dstd::fmt<"ordered_{}">(i)));
        intern.get_or_insert("ordered_3");
        REQUIRE(intern.entry_count() == ids.size());
        for (std::size_t n = 0; n < ids.size(); ++n)
            CHECK(intern.entry_id(n) == ids[n]);
    }

    TEST_CASE("StringIntern - readers see every logged entry resolve") {
        dstd::StringIntern intern;
        std::atomic<bool> done{false};
        std::atomic<int> bad{0};
        dstd::Thread reader([&] {
            while (!done.load()) {
                const auto count = intern.entry_count();
                for (std::size_t n = 0; n < count; ++n)
                    if (intern.resolve(intern.entry_id(n)).empty()) ++bad;
            }
        });
        dstd::Vector<dstd::Thread> writers;
        for (int t = 0; t < 4; ++t) {
            writers.emplace_back([&, t] {
                for (int i = 0; i < 5000; ++i)
                    intern.get_or_insert(dstd::fmt<"{}_w_{}">(t, i));
            });
        }
        for (auto& w : writers) w.join();
        done = true;
        reader.join();
        CHECK(bad.load() == 0);
        CHECK(intern.entry_count() == 20000u);
    }

    TEST_CASE("StringIntern - a value id resolves through its attached table") {
        dstd::StringIntern keys;
        dstd::StringIntern values;
        const std::uint32_t key = keys.get_or_insert("fname");
        const std::uint32_t local = values.get_or_insert("/data/a.h5");
        constexpr std::size_t SLOT = 3;
        const std::uint32_t id = dstd::StringIntern::value_id(SLOT, local);
        CHECK(dstd::StringIntern::is_value_id(id));
        CHECK_FALSE(dstd::StringIntern::is_value_id(key));
        CHECK_FALSE(dstd::StringIntern::is_value_id(dstd::StringIntern::NO_ID));
        CHECK(dstd::StringIntern::value_slot(id) == SLOT);
        CHECK((id & dstd::StringIntern::VALUE_ID_MASK) == local);
        keys.attach_values(SLOT, &values);
        CHECK(keys.attached_values(SLOT) == &values);
        CHECK(keys.resolve(id) == "/data/a.h5");
        CHECK(keys.resolve(key) == "fname");
        // A column reader finds the bytes and their chunk through the key
        // table, a value id's in the attached table.
        const std::uint32_t long_id =
            values.get_or_insert("/data/a_long_path_past_the_inline_size.h5");
        const auto loc =
            keys.locate(dstd::StringIntern::value_id(SLOT, long_id));
        REQUIRE(loc.data != nullptr);
        CHECK(dstd::StringView(loc.data, loc.len) ==
              "/data/a_long_path_past_the_inline_size.h5");
        const auto chunk = keys.chunk(loc.chunk);
        CHECK(chunk->data() + loc.offset == loc.data);
        CHECK(chunk ==
              values.chunk(loc.chunk & dstd::StringIntern::VALUE_ID_MASK));
        keys.attach_values(SLOT, nullptr);
        CHECK(keys.attached_values(SLOT) == nullptr);
    }
}
