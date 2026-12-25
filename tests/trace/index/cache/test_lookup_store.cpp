// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/cache/lookup_store.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

using namespace dftracer::utils::trace;

dstd::Path indexed_trace(TestEnvironment& env, int posix_n) {
    const dstd::Path gz = create_mixed_trace(env, posix_n, 20);
    REQUIRE(dftu_utils_test::build_index(gz));
    return gz;
}

auto plan_of(dstd::PathView gz) {
    auto p = views::detail::scan::from_file(dstd::Path(gz),
                                            determine_index_path(gz));
    dftracer::utils::trace::views::detail::plan_record_schema(*p);
    return p;
}

dstd::SharedPtr<trace::index::cache::CacheStore> store_in(
    TestEnvironment& env) {
    return trace::index::cache::open_lookup_db(
        (env.dir() / "lookups").str(),
        trace::index::cache::CacheStore::Mode::ReadWrite);
}

dstd::Path lookup_trace(TestEnvironment& env) {
    const dstd::Path plain = env.dir() / "side.ndjson";
    {
        dftu_utils_test::FileOut o(plain);
        o << R"({"type":"run","run":1,"app":"laghos"})" << "\n";
        o << R"({"type":"run","run":2,"app":"amg"})" << "\n";
        for (int i = 0; i < 4; ++i)
            o << R"({"type":"ev","i":)" << i << R"(,"run":)" << i % 2 + 1
              << "}\n";
    }
    const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
    dftu_utils_test::compress_file_to_gzip(plain.str(), gz);
    dstd::fs::remove(plain).discard();
    REQUIRE(dftu_utils_test::build_index(gz));
    return gz;
}

dstd::String lookup_query() {
    return "let runs = where type == \"run\" | select run, app; where type "
           "== \"ev\" | lookup runs on run | select i, app";
}

// Usage records hold last use in microseconds; keep successive uses apart.
void tick() { std::this_thread::sleep_for(std::chrono::milliseconds(2)); }

// Key, value, key and usage record, as persist_lookup counts an entry.
std::uint64_t entry_bytes(std::size_t value_size) {
    return 9 + value_size + 9 + 16;
}

struct BudgetedStore {
    dstd::SharedPtr<trace::index::cache::CacheStore> db;
    dstd::String value;
};

BudgetedStore store_with_two_sides(TestEnvironment& env) {
    BudgetedStore b{store_in(env), dstd::String(1000, 'v')};
    REQUIRE(b.db);
    ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
             dstd::to_string(2 * entry_bytes(b.value.size())).c_str(), 1);
    dftu_utils_test::ok(trace::index::cache::persist_lookup(*b.db, 1, b.value));
    tick();
    dftu_utils_test::ok(trace::index::cache::persist_lookup(*b.db, 2, b.value));
    tick();
    return b;
}

void expect_sides_kept(trace::index::cache::CacheStore& db, bool first,
                       bool second, bool third) {
    CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(db, 1)) ==
          first);
    CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(db, 2)) ==
          second);
    CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(db, 3)) ==
          third);
}

#if DFTRACER_UTILS_TEST_PROBES
// Runs `body` on a thread of its own and ends the process when it does not
// return: a deadlock cannot be joined.
template <typename Body>
void run_or_exit(Body body, dstd::CStringView what) {
    coro::BlockingRegion blocking;
    std::mutex mutex;
    std::condition_variable cv;
    bool done = false;
    dstd::Thread worker([&] {
        body();
        std::lock_guard<std::mutex> lock(mutex);
        done = true;
        cv.notify_all();
    });
    std::unique_lock<std::mutex> lock(mutex);
    if (!cv.wait_for(lock, std::chrono::seconds(30), [&] { return done; })) {
        std::fputs(what.c_str(), stderr);
        std::_Exit(EXIT_FAILURE);
    }
    lock.unlock();
    worker.join();
}

std::atomic<int> g_held_passes{0};
std::atomic<int> g_touch_at{0};
std::atomic<trace::index::cache::CacheStore*> g_touched{nullptr};

// At the chosen pass of a held fence, another thread reads side 1, which
// touches it.
void touch_at_held(store::internal::FencePoint point) {
    if (point != store::internal::FencePoint::Held) return;
    if (++g_held_passes != g_touch_at.load()) return;
    run_or_exit(
        [] {
            CHECK(dftu_utils_test::ok(
                      trace::index::cache::read_lookup(*g_touched.load(), 1))
                      .has_value());
        },
        "the touch inside the eviction deadlocked\n");
}

std::atomic<bool> g_second_started{false};
std::mutex g_started_mutex;
std::condition_variable g_started_cv;

// The close of the stale handle waits until the queued open runs.
void wait_for_second(store::internal::FencePoint point) {
    if (point != store::internal::FencePoint::CloseSettled) return;
    coro::BlockingRegion blocking;
    std::unique_lock<std::mutex> lock(g_started_mutex);
    if (!g_started_cv.wait_for(lock, std::chrono::seconds(30),
                               [] { return g_second_started.load(); })) {
        std::fputs("the queued open never ran\n", stderr);
        std::_Exit(EXIT_FAILURE);
    }
}
#endif

}  // namespace

TEST_SUITE("LookupStore") {
    TEST_CASE("a lookup signature of an unresolved plan ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        views::detail::ViewPlan plan;
        (void)trace::index::cache::lookup_signature(plan, "side");
    }

    TEST_CASE("a lookup signature of an unresolved plan is fatal") {
        auto result = fresh_process::run(
            "a lookup signature of an unresolved plan ends the process");
        CHECK(result.aborted_with("the plan's record schema is not resolved"));
    }

    TEST_CASE("a stored side reads back inside the index root") {
        TestEnvironment env(200);
        const auto gz = indexed_trace(env, 30);
        const auto plan = plan_of(gz);
        const auto path = trace::index::cache::lookup_cache_path(*plan);
        CHECK(path == dftracer::utils::trace::index::lookups_dir(
                          determine_index_path(gz)));
        const auto sig = trace::index::cache::lookup_signature(
            *plan, "where type == \"run\"");
        REQUIRE(sig);
        CHECK(trace::index::cache::lookup_signature(
                  *plan, "where type == \"job\"") != sig);

        auto db = trace::index::cache::open_lookup_db(
            path, trace::index::cache::CacheStore::Mode::ReadWrite);
        REQUIRE(db);
        CHECK_FALSE(
            dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, *sig)));
        CHECK_FALSE(
            dftu_utils_test::ok(trace::index::cache::read_lookup(*db, *sig)));
        dftu_utils_test::ok(trace::index::cache::persist_lookup(
            *db, *sig, dstd::String("ipc\0bytes", 9)));
        CHECK(
            dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, *sig)));
        CHECK(dftu_utils_test::ok(trace::index::cache::read_lookup(
                  *db, *sig)) == dstd::String("ipc\0bytes", 9));
    }

    TEST_CASE("a side stored when a bare name read the arg first is not used") {
        const dstd::StringView query =
            "let t = from all | select u = ts, p = pid, w = b; "
            "lookup t on pid == p asof ts == u | select ts, w";
        for (const bool is_old : {false, true}) {
            CAPTURE(is_old);
            TestEnvironment env(10);
            const dstd::Path pfw = env.dir() / "t.pfw";
            {
                FileOut out(pfw);
                out << R"({"ph":1,"name":"r","cat":"c","pid":1,"tid":1,)"
                    << R"("ts":1,"dur":5,"b":5,"args":{"b":1}})" << "\n";
            }
            const dstd::Path gz = gzip_pfw(pfw);
            REQUIRE(dftu_utils_test::build_index(gz));
            const auto plan = plan_of(gz);
            const auto program = duql::compile_program(
                query, {}, nullptr, plan->record_schema->source);
            REQUIRE(program.has_value());
            // The row sets of the source come first.
            const duql::Side& side = program->sides.back();
            REQUIRE(dstd::StringView(side.name) == "t");
            const auto now = views::duql_detail::cache_key(
                *plan, side.pipeline.input.kind, side.key);
            REQUIRE(now);
            // The text of a side over all records was its whole key.
            REQUIRE(side.pipeline.input.kind == duql::InputKind::All);
            const auto old =
                trace::index::cache::lookup_signature(*plan, side.key);
            REQUIRE(old);
            const dstd::String stale = ok(dataframe::frame_to_native(flat_frame(
                view_of(gz).duql("select u = ts, p = pid, w = args.b"))));
            {
                const auto db = trace::index::cache::open_lookup_db(
                    now->path,
                    trace::index::cache::CacheStore::Mode::ReadWrite);
                REQUIRE(db);
                ok(trace::index::cache::persist_lookup(
                    *db, is_old ? *old : now->sig, stale));
            }
            // The rows under the signature of now are served, so the old ones
            // would be too.
            const auto got = flat_frame(view_of(gz).duql(query));
            REQUIRE(got.num_rows() == 1);
            CHECK(cell_text(got, 0, "w") == dstd::String(is_old ? "5" : "1"));
        }
    }

    TEST_CASE("the store evicts the least recently used side") {
        TestEnvironment env(200);
        const auto [db_owner, value] = store_with_two_sides(env);
        auto* db = db_owner.get();
        CHECK(dftu_utils_test::ok(trace::index::cache::read_lookup(*db, 1)) ==
              dstd::String(dstd::StringView(value)));
        tick();
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 3, value));
        ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
        expect_sides_kept(*db, true, false, true);
    }

    TEST_CASE("without a read the oldest side goes first") {
        TestEnvironment env(200);
        const auto [db_owner, value] = store_with_two_sides(env);
        auto* db = db_owner.get();
        CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, 1)));
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 3, value));
        ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
        expect_sides_kept(*db, false, true, true);
    }

    TEST_CASE("a side larger than the whole budget is not kept") {
        TestEnvironment env(200);
        auto db = store_in(env);
        REQUIRE(db);
        ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES", "100", 1);
        dftu_utils_test::ok(trace::index::cache::persist_lookup(
            *db, 1, dstd::String(1000, 'v')));
        CHECK_FALSE(
            dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, 1)));
        dftu_utils_test::ok(
            trace::index::cache::persist_lookup(*db, 2, "small"));
        ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
        CHECK(dftu_utils_test::ok(trace::index::cache::read_lookup(*db, 2)) ==
              "small");
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("an eviction can drop a side touched after its choice") {
        TestEnvironment env(200);
        // A slow commit asks for a record in the background, whose fence would
        // count too.
        store::internal::hold_record_tasks(true);
        auto db = store_in(env);
        REQUIRE(db);
        const dstd::String value(1000, 'v');
        ::setenv("DFTRACER_UTILS_CACHE_MAX_BYTES",
                 dstd::to_string(3 * entry_bytes(value.size())).c_str(), 1);
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 1, value));
        tick();
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 2, value));
        tick();
        // A put under the budget counts the fences of a put alone.
        g_held_passes = 0;
        g_touch_at = 0;
        store::internal::set_fence_probe(&touch_at_held);
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 4, value));
        const int put_passes = g_held_passes.load();
        tick();
        // The next fence after those of the put is the first drop of its
        // eviction, which chose side 1 before the touch.
        g_held_passes = 0;
        g_touched = db.get();
        g_touch_at = put_passes + 1;
        dftu_utils_test::ok(trace::index::cache::persist_lookup(*db, 3, value));
        store::internal::set_fence_probe(nullptr);
        store::internal::hold_record_tasks(false);
        g_touched = nullptr;
        ::unsetenv("DFTRACER_UTILS_CACHE_MAX_BYTES");
        CHECK(g_held_passes.load() > put_passes);
        expect_sides_kept(*db, false, true, true);
        CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, 4)));
        bool listed = false;
        for (const auto& use : dftu_utils_test::ok(db->usage()))
            listed = listed || use.sig == 1;
        CHECK_FALSE(listed);
    }

    TEST_CASE(
        "a reopen of a removed folder lets a queued open run on one "
        "worker") {
        TestEnvironment env(200);
        const std::size_t previous = default_runtime().threads();
        configure_default_runtime({.threads = 1, .eager = true});
        const dstd::String removed((env.dir() / "removed").str());
        const dstd::String other((env.dir() / "other").str());
        {
            auto db = trace::index::cache::open_lookup_db(
                removed, trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(db);
            dftu_utils_test::ok(
                trace::index::cache::persist_lookup(*db, 1, "rows"));
        }
        REQUIRE(dstd::fs::remove_all(dstd::PathView(removed)).has_value());
        g_second_started = false;
        store::internal::set_fence_probe(&wait_for_second);
        auto first = [&]() -> coro::CoroTask<bool> {
            co_return trace::index::cache::open_lookup_db(
                removed, trace::index::cache::CacheStore::Mode::ReadWrite) !=
                nullptr;
        };
        auto second = [&]() -> coro::CoroTask<bool> {
            {
                std::lock_guard<std::mutex> lock(g_started_mutex);
                g_second_started = true;
            }
            g_started_cv.notify_all();
            co_return trace::index::cache::open_lookup_db(
                other, trace::index::cache::CacheStore::Mode::ReadWrite) !=
                nullptr;
        };
        auto& runtime = default_runtime();
        auto reopened = runtime.submit(first());
        auto queued = runtime.submit(second());
        run_or_exit(
            [&] {
                auto a = reopened.get();
                auto b = queued.get();
                CHECK((a.has_value() && *a));
                CHECK((b.has_value() && *b));
            },
            "the reopen and the queued open deadlocked\n");
        store::internal::set_fence_probe(nullptr);
        configure_default_runtime({.threads = previous});
    }
#endif

    TEST_CASE("re-indexing a file with new records changes the signature") {
        TestEnvironment env(200);
        const auto gz = indexed_trace(env, 30);
        const auto before =
            trace::index::cache::lookup_signature(*plan_of(gz), "side");
        REQUIRE(before);
        CHECK(trace::index::cache::lookup_signature(*plan_of(gz), "side") ==
              before);

        create_mixed_trace(env, 40, 20);
        const auto after =
            trace::index::cache::lookup_signature(*plan_of(gz), "side");
        REQUIRE(after);
        CHECK(*after != *before);
    }

    TEST_CASE("a deleted cache folder reopens empty") {
        TestEnvironment env(200);
        const auto gz = indexed_trace(env, 30);
        const auto plan = plan_of(gz);
        const auto path = trace::index::cache::lookup_cache_path(*plan);
        const auto sig = trace::index::cache::lookup_signature(*plan, "side");
        REQUIRE(sig);
        {
            auto db = trace::index::cache::open_lookup_db(
                path, trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(db);
            dftu_utils_test::ok(
                trace::index::cache::persist_lookup(*db, *sig, "rows"));
        }
        dstd::fs::remove_all(path).discard();

        CHECK_FALSE(trace::index::cache::open_lookup_db(
            path, trace::index::cache::CacheStore::Mode::ReadOnly));
        auto db = trace::index::cache::open_lookup_db(
            path, trace::index::cache::CacheStore::Mode::ReadWrite);
        REQUIRE(db);
        CHECK_FALSE(
            dftu_utils_test::ok(trace::index::cache::lookup_exists(*db, *sig)));
        dftu_utils_test::ok(
            trace::index::cache::persist_lookup(*db, *sig, "rows"));
        CHECK(dftu_utils_test::ok(
                  trace::index::cache::read_lookup(*db, *sig)) == "rows");
    }

    TEST_CASE("a cache folder replaced under a retained handle reopens on it") {
        TestEnvironment env(200);
        const auto gz = indexed_trace(env, 30);
        const auto plan = plan_of(gz);
        const auto path = trace::index::cache::lookup_cache_path(*plan);
        const dstd::Path staged = env.dir() / "staged_cache";
        const auto sig = trace::index::cache::lookup_signature(*plan, "side");
        REQUIRE(sig);
        const dstd::Pair<dstd::PathView, dstd::StringView> stores[] = {
            {path.view(), "old"}, {staged.view(), "new"}};
        for (const auto& [where, rows] : stores) {
            auto db = trace::index::cache::open_lookup_db(
                where, trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(db);
            dftu_utils_test::ok(
                trace::index::cache::persist_lookup(*db, *sig, rows));
        }
        // The handle of `path` stays retained, on the root that the replace
        // retires.
        REQUIRE(store::Store::close_all().has_value());
        REQUIRE(
            store::internal::replace_dir(trace::index::store_dir(staged.view()),
                                         trace::index::store_dir(path.view()))
                .has_value());
        auto db = trace::index::cache::open_lookup_db(
            path, trace::index::cache::CacheStore::Mode::ReadWrite);
        REQUIRE(db);
        CHECK(dftu_utils_test::ok(
                  trace::index::cache::read_lookup(*db, *sig)) == "new");
        dftu_utils_test::ok(
            trace::index::cache::persist_lookup(*db, *sig, "newer"));
        CHECK(dftu_utils_test::ok(
                  trace::index::cache::read_lookup(*db, *sig)) == "newer");
    }

    TEST_CASE("repeated queries that hit a stored side add one data file") {
        TestEnvironment env(200);
        const dstd::Path gz = lookup_trace(env);
        const dstd::String q = lookup_query();
        for (int query = 0; query < 20; ++query) {
            const View v = view_of(gz);
            const auto g = run(v.duql(q).lazy().collect());
            CHECK(g.num_rows() == 4);
        }
        const auto store = dftracer::utils::trace::index::store_dir(
            dftracer::utils::trace::index::lookups_dir(
                determine_index_path(gz)));
        REQUIRE(dstd::fs::exists(store).value());
        std::size_t files = 0;
        for (const auto& entry : dftu_utils_test::list_dir(store))
            if (entry.path.view().extension() == ".dfs") ++files;
        CHECK(files == 1);
    }

    TEST_CASE("a store written after reads is seen by the next read") {
        TestEnvironment env(200);
        const dstd::Path path = env.dir() / "lookups";
        {
            auto db = trace::index::cache::open_lookup_db(
                path.str(), trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(db);
            dftu_utils_test::ok(
                trace::index::cache::persist_lookup(*db, 1, "one"));
        }
        {
            auto ro = trace::index::cache::open_lookup_db(
                path.str(), trace::index::cache::CacheStore::Mode::ReadOnly);
            REQUIRE(ro);
            CHECK(dftu_utils_test::ok(
                trace::index::cache::lookup_exists(*ro, 1)));
            CHECK_FALSE(dftu_utils_test::ok(
                trace::index::cache::lookup_exists(*ro, 2)));
        }
        {
            auto rw = trace::index::cache::open_lookup_db(
                path.str(), trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(rw);
            dftu_utils_test::ok(
                trace::index::cache::persist_lookup(*rw, 2, "two"));
        }
        auto ro = trace::index::cache::open_lookup_db(
            path.str(), trace::index::cache::CacheStore::Mode::ReadOnly);
        REQUIRE(ro);
        CHECK(dftu_utils_test::ok(trace::index::cache::lookup_exists(*ro, 2)));
    }

    TEST_CASE("a store that cannot be opened is null") {
        TestEnvironment env(200);
        const dstd::Path blocker = env.dir() / "blocker";
        dftu_utils_test::FileOut(blocker) << "x";
        CHECK_FALSE(trace::index::cache::open_lookup_db(
            (blocker / "lookups").str(),
            trace::index::cache::CacheStore::Mode::ReadWrite));
    }
}
