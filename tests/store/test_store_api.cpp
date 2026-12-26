// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/scheduler/thread_pool_executor.h>
#include <dftracer/utils/store/open_count.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/store_id.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <store/test_support.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

void put_all(Store& store, const Namespace& ns, const ScopeKey& scope,
             dstd::Span<const dstd::Pair<dstd::String, dstd::String>> rows,
             bool building = false) {
    Batch batch =
        building ? store.building_batch(ns, scope) : store.batch(ns, scope);
    for (const auto& [key, value] : rows) {
        batch.put(view_of(key), view_of(value));
    }
    REQUIRE(run(store.commit(std::move(batch))).has_value());
}

void put_all(Store& store, const Namespace& ns, const ScopeKey& scope,
             std::initializer_list<dstd::Pair<dstd::String, dstd::String>> rows,
             bool building = false) {
    put_all(store, ns, scope,
            dstd::Span<const dstd::Pair<dstd::String, dstd::String>>(
                rows.begin(), rows.size()),
            building);
}

dstd::Optional<dstd::String> get_value(Store& store, const Namespace& ns,
                                       const ScopeKey& scope,
                                       dstd::StringView key) {
    auto snapshot = store.snapshot();
    REQUIRE(snapshot.has_value());
    auto found = snapshot->get(ns, scope, view_of(key));
    REQUIRE(found.has_value());
    if (!found->has_value()) return dstd::nullopt;
    return to_std((*found)->bytes());
}

// Flushed and visible to the next snapshot, or the case fails.
void flush_store(Store& store) { REQUIRE(run(store.flush()).has_value()); }

// `key` reads back as exactly `value`.
void check_get(Store& store, const Namespace& ns, const ScopeKey& scope,
               dstd::StringView key, dstd::StringView value) {
    CHECK(get_value(store, ns, scope, key) ==
          dstd::Optional<dstd::String>(dstd::String(value)));
}

// `key` has no value.
void check_absent(Store& store, const Namespace& ns, const ScopeKey& scope,
                  dstd::StringView key) {
    CHECK_FALSE(get_value(store, ns, scope, key).has_value());
}

// The names a case works with: its own directory, the store opened in it, the
// namespace it registers and the scope its keys land in.
struct StoreCase {
    StoreCase(dstd::StringView dir_name, dstd::StringView ns_name,
              dstd::StringView scope_path)
        : dir(dir_name),
          store(open_store(dir)),
          ns(register_ns(store, spec_of(ns_name))),
          scope(scope_of(scope_path)) {}

    dftu_utils_test::ScopedTestDir dir;
    Store store;
    Namespace ns;
    ScopeKey scope;
};

dstd::Vector<dstd::Pair<dstd::String, dstd::String>> collect(Cursor cursor) {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> rows;
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        rows.emplace_back(to_std(cursor.key()), to_std(*value));
        cursor.next();
    }
    CHECK_FALSE(cursor.error().has_value());
    return rows;
}

dstd::Vector<dstd::String> names_in(const dftu_utils_test::ScopedTestDir& dir) {
    dstd::Vector<dstd::String> names;
    auto opened = dstd::Dir::open(dir.path().view());
    REQUIRE(opened.has_value());
    auto listing = opened->entries();
    REQUIRE(listing.has_value());
    for (const dstd::DirEntry& entry : *listing) names.emplace_back(entry.name);
    return names;
}

std::size_t count_suffix(dstd::Span<const dstd::String> names,
                         dstd::StringView suffix) {
    std::size_t count = 0;
    for (const dstd::String& name : names) {
        if (dstd::PathView(name).extension() == suffix) ++count;
    }
    return count;
}

dstd::String store_id_of(const dftu_utils_test::ScopedTestDir& dir) {
    auto text = dstd::fs::read_file(dstd::PathView(dir.file("store.id")));
    REQUIRE(text.has_value());
    return std::move(*text);
}

void write_one(Store& store) {
    const Namespace ns = register_ns(store, spec_of("dftu.test.marker"));
    put_all(store, ns, scope_of("/a"), {{"k", "v"}});
    REQUIRE(run(store.close()).has_value());
}

using Rows = dstd::Vector<dstd::Pair<dstd::String, dstd::String>>;

// Read once by the first snapshot of the process, so set before main.
const int REFRESH_EVERY_SNAPSHOT = [] {
    ::setenv(
        dftracer::utils::common::constants::indexer::INDEX_STORE_REFRESH_MS_ENV,
        "0", 1);
    return 0;
}();

/// A store of one write whose store.id and marker files are removed, as a
/// store of an older version leaves it.
void write_one_without_markers(const dftu_utils_test::ScopedTestDir& dir) {
    {
        Store first = open_store(dir);
        write_one(first);
    }
    for (const dstd::String& name : names_in(dir)) {
        if (name == "store.id" || dstd::PathView(name).extension() == ".mark") {
            REQUIRE(
                dstd::fs::remove(dstd::PathView(dir.file(name))).has_value());
        }
    }
}

}  // namespace

TEST_SUITE("store api") {
    TEST_CASE("two opens of one directory share one state") {
        dftu_utils_test::ScopedTestDir dir("store_api_shared");
        Store first = open_store(dir);
        auto second_open =
            Store::open(dstd::StringView((dstd::fmt<"{}/">(dir.path())).data(),
                                         dir.path().str().size() + 1));
        REQUIRE(second_open.has_value());
        Store second = std::move(*second_open);

        const NamespaceSpec spec = spec_of("dftu.test.shared");
        const Namespace a = register_ns(first, spec);
        const Namespace b = register_ns(second, spec);
        CHECK(a.id == b.id);

        const Namespace c = register_ns(second, spec_of("dftu.test.other"));
        const Namespace d = register_ns(first, spec_of("dftu.test.other"));
        CHECK(c.id == d.id);
        CHECK(c.id != a.id);

        const ScopeKey scope = scope_of("/traces/a.pfw");
        put_all(first, a, scope, {{"k", "v"}});
        REQUIRE(run(first.flush()).has_value());
        check_get(second, b, scope, "k", "v");
    }

    TEST_CASE("a namespace registered twice gives one handle") {
        dftu_utils_test::ScopedTestDir dir("store_api_ns");
        Store store = open_store(dir);
        const Namespace a = register_ns(store, spec_of("dftu.test.one"));
        const Namespace b = register_ns(store, spec_of("dftu.test.one"));
        const Namespace c = register_ns(store, spec_of("dftu.test.two"));
        CHECK(a.id == b.id);
        CHECK(a.id != c.id);

        NamespaceSpec other = spec_of("dftu.test.one");
        other.format_version = 3;
        CHECK_FALSE(store.ns(other).has_value());
        CHECK_FALSE(store.ns(spec_of("")).has_value());
    }

    TEST_CASE("a commit is visible to the next snapshot after a flush") {
        StoreCase c("store_api_commit", "dftu.test.put", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        check_absent(store, ns, scope, "k");
        put_all(store, ns, scope, {{"k", "v1"}, {"j", "v2"}});
        flush_store(store);
        check_get(store, ns, scope, "k", "v1");
        check_get(store, ns, scope, "j", "v2");
        check_absent(store, ns, scope, "x");

        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        CHECK(snapshot->copy_info(ns, scope).state == ScopeState::Ready);
    }

    TEST_CASE("multi_get answers in key order and leaves a hole for a miss") {
        StoreCase c("store_api_multi", "dftu.test.multi", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"a", "1"}, {"b", "2"}, {"c", "3"}});
        flush_store(store);

        const dstd::String key_c = "c", missing = "zz", key_a = "a";
        const dstd::Vector<dstd::ByteView> keys{
            view_of(key_c), view_of(missing), view_of(key_a)};
        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        auto values = snapshot->multi_get(
            ns, scope,
            dstd::Span<const dstd::ByteView>(keys.data(), keys.size()));
        REQUIRE(values.has_value());
        REQUIRE(values->size() == 3);
        REQUIRE((*values)[0].has_value());
        CHECK(to_std((*values)[0]->bytes()) == "3");
        CHECK_FALSE((*values)[1].has_value());
        REQUIRE((*values)[2].has_value());
        CHECK(to_std((*values)[2]->bytes()) == "1");
    }

    TEST_CASE("scans read a prefix, a range and every scope") {
        dftu_utils_test::ScopedTestDir dir("store_api_scan");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.scan"));
        const ScopeKey first = scope_of("/traces/a.pfw");
        const ScopeKey second = scope_of("/traces/b.pfw");
        put_all(store, ns, first,
                {{"ab1", "x"}, {"ab2", "y"}, {"ac1", "z"}, {"b1", "w"}});
        put_all(store, ns, second, {{"ab9", "q"}});
        flush_store(store);

        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        const dstd::String prefix = "ab";
        CHECK(collect(snapshot->scan(ns, first, view_of(prefix))) ==
              Rows{{"ab1", "x"}, {"ab2", "y"}});
        const dstd::String begin = "ab2", end = "b1";
        CHECK(
            collect(snapshot->scan(ns, first, view_of(begin), view_of(end))) ==
            Rows{{"ab2", "y"}, {"ac1", "z"}});
        const dstd::String low, high;
        CHECK(collect(snapshot->scan_all(ns, view_of(low), view_of(high))) ==
              Rows{{"ab1", "x"},
                   {"ab2", "y"},
                   {"ac1", "z"},
                   {"b1", "w"},
                   {"ab9", "q"}});
        const dstd::Vector<ScopeKey> both{second, first};
        CHECK(collect(snapshot->scan(
                  ns, dstd::Span<const ScopeKey>(both.data(), both.size()),
                  view_of(low), view_of(high))) == Rows{{"ab9", "q"},
                                                        {"ab1", "x"},
                                                        {"ab2", "y"},
                                                        {"ac1", "z"},
                                                        {"b1", "w"}});

        auto scopes = snapshot->scopes(ns);
        REQUIRE(scopes.has_value());
        CHECK(scopes->size() == 2);
        auto declared = snapshot->namespaces();
        REQUIRE(declared.has_value());
        REQUIRE(declared->size() == 1);
        CHECK(to_std(dstd::ByteView{declared->front().name.data(),
                                    declared->front().name.size()}) ==
              "dftu.test.scan");
    }

    TEST_CASE("a cursor keeps its snapshot alive") {
        StoreCase c("store_api_cursor", "dftu.test.cursor", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"k1", "v1"}, {"k2", "v2"}});
        flush_store(store);

        const dstd::String low, high;
        Cursor cursor = [&] {
            auto snapshot = store.snapshot();
            REQUIRE(snapshot.has_value());
            return snapshot->scan(ns, scope, view_of(low), view_of(high));
        }();
        put_all(store, ns, scope, {{"k3", "v3"}});
        flush_store(store);
        CHECK(collect(std::move(cursor)) == Rows{{"k1", "v1"}, {"k2", "v2"}});
    }

    TEST_CASE("a building copy stays hidden until publish") {
        StoreCase c("store_api_building", "dftu.test.building",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        put_all(store, ns, scope, {{"k", "old"}});
        put_all(store, ns, scope, {{"k", "new"}, {"n", "added"}}, true);
        flush_store(store);
        check_get(store, ns, scope, "k", "old");
        check_absent(store, ns, scope, "n");

        const dstd::Vector<SourceStat> sources{SourceStat{1, 2, 3}};
        const Publish target{&ns, &scope, 7, &sources};
        REQUIRE(run(store.publish({&target, 1})).has_value());
        check_get(store, ns, scope, "k", "new");
        check_get(store, ns, scope, "n", "added");
        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        const store::CopyInfo info = snapshot->copy_info(ns, scope);
        CHECK(info.params_hash == 7);
        REQUIRE(info.sources.size() == 1);
        CHECK(info.sources[0].hash == 3);
    }

    TEST_CASE("a publish of copies in two namespaces is all or nothing") {
        dftu_utils_test::ScopedTestDir dir("store_api_publish");
        Store store = open_store(dir);
        const Namespace left = register_ns(store, spec_of("dftu.test.left"));
        const Namespace right = register_ns(store, spec_of("dftu.test.right"));
        const ScopeKey scope = scope_of("/traces/a.pfw");
        const ScopeKey unbuilt = scope_of("/traces/never.pfw");

        put_all(store, left, scope, {{"k", "l"}}, true);
        put_all(store, right, scope, {{"k", "r"}}, true);
        flush_store(store);

        const Publish bad[] = {{&left, &scope, 0, nullptr},
                               {&right, &unbuilt, 0, nullptr}};
        CHECK_FALSE(run(store.publish(bad)).has_value());
        check_absent(store, left, scope, "k");
        check_absent(store, right, scope, "k");

        const Publish null_target[] = {{&left, nullptr, 0, nullptr}};
        CHECK_FALSE(run(store.publish(null_target)).has_value());

        const Publish good[] = {{&left, &scope, 0, nullptr},
                                {&right, &scope, 0, nullptr}};
        REQUIRE(run(store.publish(good)).has_value());
        check_get(store, left, scope, "k", "l");
        check_get(store, right, scope, "k", "r");
    }

    TEST_CASE("a publish applies a drop, a fail and a new copy together") {
        dftu_utils_test::ScopedTestDir dir("store_api_changes");
        Store store = open_store(dir);
        const Namespace gone = register_ns(store, spec_of("dftu.test.gone"));
        const Namespace bad = register_ns(store, spec_of("dftu.test.bad"));
        const Namespace fresh = register_ns(store, spec_of("dftu.test.fresh"));
        const ScopeKey scope = scope_of("/traces/a.pfw");
        const ScopeKey unbuilt = scope_of("/traces/never.pfw");

        put_all(store, gone, scope, {{"k", "old"}});
        put_all(store, bad, scope, {{"k", "old"}});
        put_all(store, fresh, scope, {{"k", "new"}}, true);
        flush_store(store);
        auto before = store.snapshot();
        REQUIRE(before.has_value());

        const Publish refused[] = {
            {&gone, &scope, 0, nullptr, Publish::Change::Dropped},
            {&fresh, &unbuilt, 0, nullptr, Publish::Change::Ready}};
        CHECK_FALSE(run(store.publish(refused)).has_value());
        check_get(store, gone, scope, "k", "old");

        const Publish changes[] = {
            {&gone, &scope, 0, nullptr, Publish::Change::Dropped},
            {&bad, &scope, 5, nullptr, Publish::Change::Failed},
            {&fresh, &scope, 9, nullptr, Publish::Change::Ready}};
        REQUIRE(run(store.publish(changes)).has_value());

        auto after = store.snapshot();
        REQUIRE(after.has_value());
        CHECK(after->copy_info(gone, scope).state == ScopeState::Absent);
        CHECK(after->copy_info(bad, scope).state == ScopeState::Failed);
        CHECK(after->copy_info(bad, scope).params_hash == 5);
        CHECK(after->copy_info(fresh, scope).state == ScopeState::Ready);
        CHECK(after->copy_info(fresh, scope).params_hash == 9);
        check_get(store, fresh, scope, "k", "new");
        check_absent(store, gone, scope, "k");

        CHECK(before->copy_info(gone, scope).state == ScopeState::Ready);
        CHECK(before->copy_info(bad, scope).state == ScopeState::Ready);
        CHECK(before->copy_info(fresh, scope).state != ScopeState::Ready);
    }

    TEST_CASE("a copy failed while building takes plain batches again") {
        StoreCase c("store_api_fail_building", "dftu.test.fb", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        put_all(store, ns, scope, {{"k", "half"}}, true);
        const Publish failed[] = {
            {&ns, &scope, 3, nullptr, Publish::Change::Failed}};
        REQUIRE(run(store.publish(failed)).has_value());
        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        CHECK(snapshot->copy_info(ns, scope).state == ScopeState::Failed);
        check_absent(store, ns, scope, "k");

        put_all(store, ns, scope, {{"k", "whole"}});
        flush_store(store);
        check_get(store, ns, scope, "k", "whole");
    }

    TEST_CASE("fold namespaces fold, and a plain put on one is refused") {
        dftu_utils_test::ScopedTestDir dir("store_api_fold");
        Store store = open_store(dir);
        const Namespace ns =
            register_ns(store, spec_of("dftu.test.sum", FoldKind::SumI64));
        const ScopeKey scope = scope_of("/traces/a.pfw");

        const auto eight = [](std::int64_t value) {
            dstd::String bytes(8, '\0');
            dstd::write_u64_le(reinterpret_cast<std::uint8_t*>(bytes.data()),
                               static_cast<std::uint64_t>(value));
            return bytes;
        };
        for (const std::int64_t amount : {2, 5}) {
            Batch batch = store.batch(ns, scope);
            batch.fold(view_of("k"), view_of(eight(amount)));
            REQUIRE(run(store.commit(std::move(batch))).has_value());
        }
        flush_store(store);
        CHECK(get_value(store, ns, scope, "k") ==
              dstd::Optional<dstd::String>(eight(7)));

        Batch refused = store.batch(ns, scope);
        refused.put(view_of("k"), view_of(eight(1)));
        CHECK_FALSE(run(store.commit(std::move(refused))).has_value());
    }

    TEST_CASE("drop, erase and fail change what a reader sees") {
        dftu_utils_test::ScopedTestDir dir("store_api_drop");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.drop"));
        const ScopeKey erased = scope_of("/traces/erase.pfw");
        const ScopeKey dropped = scope_of("/traces/drop.pfw");
        const ScopeKey failed = scope_of("/traces/fail.pfw");
        put_all(store, ns, erased, {{"a", "1"}, {"b", "2"}, {"c", "3"}});
        put_all(store, ns, dropped, {{"a", "1"}});
        flush_store(store);
        CHECK(get_value(store, ns, dropped, "a").has_value());

        const dstd::String begin = "b", end = "c";
        REQUIRE(
            store.erase(ns, erased, view_of(begin), view_of(end)).has_value());
        REQUIRE(store.drop(ns, dropped).has_value());
        REQUIRE(store.fail(ns, failed, 11).has_value());
        flush_store(store);

        CHECK(get_value(store, ns, erased, "a").has_value());
        check_absent(store, ns, erased, "b");
        CHECK(get_value(store, ns, erased, "c").has_value());
        check_absent(store, ns, dropped, "a");

        auto snapshot = store.snapshot();
        REQUIRE(snapshot.has_value());
        CHECK(snapshot->copy_info(ns, dropped).state == ScopeState::Absent);
        const store::CopyInfo info = snapshot->copy_info(ns, failed);
        CHECK(info.state == ScopeState::Failed);
        CHECK(info.params_hash == 11);
    }

    TEST_CASE("erase refuses a copy another writer wrote") {
        dftu_utils_test::ScopedTestDir dir("store_api_erase_foreign");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.erase"));
        const ScopeKey written = scope_of("/traces/written.pfw");
        const ScopeKey absent = scope_of("/traces/absent.pfw");
        put_all(store, ns, written, {{"a", "1"}, {"b", "2"}});
        REQUIRE(run(store.close()).has_value());

        const Namespace again = register_ns(store, spec_of("dftu.test.erase"));
        const dstd::String begin = "a", end = "c";
        auto refused =
            store.erase(again, written, view_of(begin), view_of(end));
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().condition() == dstd::Condition::Unsupported);
        CHECK(store.erase(again, absent, view_of(begin), view_of(end))
                  .has_value());
        flush_store(store);
        check_get(store, again, written, "a", "1");
        check_get(store, again, written, "b", "2");
    }

    TEST_CASE("a batch erases keys and range, and its own puts stay") {
        StoreCase c("store_api_batch_erase", "dftu.test.berase",
                    "/traces/erase.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope,
                {{"a", "1"}, {"b", "2"}, {"c", "3"}, {"d", "4"}, {"e", "5"}});
        flush_store(store);

        Batch batch = store.batch(ns, scope);
        const dstd::String a = "a", b = "b", d = "d", none, renewed = "new";
        batch.put(view_of(a), view_of(renewed));
        batch.erase(view_of(a));
        batch.erase(view_of(b));
        batch.erase_range(view_of(d), view_of(none));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        flush_store(store);

        const auto check = [&](const Namespace& handle) {
            check_get(store, handle, scope, "a", "new");
            check_absent(store, handle, scope, "b");
            check_get(store, handle, scope, "c", "3");
            check_absent(store, handle, scope, "d");
            check_absent(store, handle, scope, "e");
        };
        check(ns);
        REQUIRE(run(store.close()).has_value());
        check(register_ns(store, spec_of("dftu.test.berase")));
    }

    TEST_CASE("a later batch shows an erased key again") {
        StoreCase c("store_api_batch_erase_only", "dftu.test.eonly",
                    "/traces/erase.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"a", "1"}, {"b", "2"}});

        Batch erase_only = store.batch(ns, scope);
        const dstd::String a = "a";
        erase_only.erase(view_of(a));
        REQUIRE(run(store.commit(std::move(erase_only))).has_value());
        flush_store(store);
        check_absent(store, ns, scope, "a");
        CHECK(get_value(store, ns, scope, "b").has_value());

        put_all(store, ns, scope, {{"a", "again"}});
        flush_store(store);
        check_get(store, ns, scope, "a", "again");
    }

    TEST_CASE("a reader sees the erases and the puts of a batch together") {
        StoreCase c("store_api_batch_erase_atomic", "dftu.test.eatomic",
                    "/traces/erase.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"old", "1"}});
        flush_store(store);

        Batch batch = store.batch(ns, scope);
        const dstd::String old_key = "old", new_key = "new", value = "2";
        batch.erase(view_of(old_key));
        batch.put(view_of(new_key), view_of(value));
        REQUIRE(run(store.commit(std::move(batch))).has_value());

        for (int i = 0; i < 200; ++i) {
            const bool has_old = get_value(store, ns, scope, "old").has_value();
            const bool has_new = get_value(store, ns, scope, "new").has_value();
            CHECK(has_old != has_new);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        flush_store(store);
        check_absent(store, ns, scope, "old");
        CHECK(get_value(store, ns, scope, "new").has_value());
    }

    TEST_CASE("a batch erase refuses a copy another writer wrote") {
        dftu_utils_test::ScopedTestDir dir("store_api_batch_erase_foreign");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.eforeign"));
        const ScopeKey written = scope_of("/traces/written.pfw");
        const ScopeKey absent = scope_of("/traces/absent.pfw");
        put_all(store, ns, written, {{"a", "1"}});
        REQUIRE(run(store.close()).has_value());

        const Namespace again =
            register_ns(store, spec_of("dftu.test.eforeign"));
        const dstd::String a = "a", b = "b";
        Batch refused = store.batch(again, written);
        refused.erase(view_of(a));
        auto result = run(store.commit(std::move(refused)));
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().condition() == dstd::Condition::Unsupported);

        Batch nothing_to_hide = store.batch(again, absent);
        nothing_to_hide.erase(view_of(a));
        REQUIRE(run(store.commit(std::move(nothing_to_hide))).has_value());
        flush_store(store);
        auto no_copy = store.snapshot();
        REQUIRE(no_copy.has_value());
        CHECK(no_copy->copy_info(again, absent).state == ScopeState::Absent);

        Batch with_put = store.batch(again, absent);
        with_put.erase(view_of(a));
        with_put.put(view_of(b), view_of(a));
        REQUIRE(run(store.commit(std::move(with_put))).has_value());
        flush_store(store);
        check_get(store, again, written, "a", "1");
        check_get(store, again, absent, "b", "a");
    }

    TEST_CASE("an owned building batch erases in its own copy") {
        dftu_utils_test::ScopedTestDir dir("store_api_owned_erase");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.oerase"));
        const ScopeKey written = scope_of("/traces/written.pfw");
        const ScopeKey fresh = scope_of("/traces/fresh.pfw");
        put_all(store, ns, written, {{"a", "old"}});
        REQUIRE(run(store.close()).has_value());

        // Another data file holds the copy readers see of `written`, and no
        // file holds one of `fresh`.
        const Namespace again = register_ns(store, spec_of("dftu.test.oerase"));
        const std::uint64_t build = Store::new_build();
        const dstd::String a = "a", x = "x", y = "y";
        for (const ScopeKey* scope : {&written, &fresh}) {
            Batch staged = store.building_batch(again, *scope, build);
            staged.put(view_of(a), view_of(y));
            staged.put(view_of(x), view_of(y));
            REQUIRE(run(store.commit(std::move(staged))).has_value());
            Batch erasing = store.building_batch(again, *scope, build);
            erasing.erase(view_of(x));
            REQUIRE(run(store.commit(std::move(erasing))).has_value());
        }
        const OwnedPublish targets[] = {
            {Publish{&again, &written, 1, nullptr}, build},
            {Publish{&again, &fresh, 1, nullptr}, build}};
        REQUIRE(run(store.publish_owned(targets)).has_value());
        for (const ScopeKey* scope : {&written, &fresh}) {
            check_get(store, again, *scope, "a", "y");
            check_absent(store, again, *scope, "x");
        }
    }

    TEST_CASE("the store's own build and an owned build each publish whole") {
        StoreCase c("store_api_own_and_owned", "dftu.test.own",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        using Rows = dstd::Vector<dstd::Pair<dstd::String, dstd::String>>;
        const auto rows = [&] {
            auto snapshot = store.snapshot();
            REQUIRE(snapshot.has_value());
            return collect(snapshot->scan(ns, scope, dstd::ByteView{}));
        };
        const auto stage_owned = [&](std::uint64_t build,
                                     dstd::StringView key) {
            Batch batch = store.building_batch(ns, scope, build);
            batch.put(view_of(key), view_of(dstd::StringView("owned")));
            REQUIRE(run(store.commit(std::move(batch))).has_value());
        };
        const Publish own{&ns, &scope, 1, nullptr};

        // A batch of the store's own build on each side of an owned publish.
        const std::uint64_t first = Store::new_build();
        put_all(store, ns, scope, {{"l1", "own"}}, true);
        stage_owned(first, "o1");
        const OwnedPublish owned{Publish{&ns, &scope, 2, nullptr}, first};
        REQUIRE(run(store.publish_owned({&owned, 1})).has_value());
        CHECK(rows() == Rows{{"o1", "owned"}});
        put_all(store, ns, scope, {{"l2", "own"}}, true);
        REQUIRE(run(store.publish({&own, 1})).has_value());
        CHECK(rows() == Rows{{"l1", "own"}, {"l2", "own"}});

        // An owned batch on each side of a publish of the store's own build.
        const std::uint64_t second = Store::new_build();
        stage_owned(second, "o2");
        put_all(store, ns, scope, {{"l3", "own"}}, true);
        REQUIRE(run(store.publish({&own, 1})).has_value());
        CHECK(rows() == Rows{{"l3", "own"}});
        stage_owned(second, "o3");
        const OwnedPublish later{Publish{&ns, &scope, 3, nullptr}, second};
        REQUIRE(run(store.publish_owned({&later, 1})).has_value());
        CHECK(rows() == Rows{{"o2", "owned"}, {"o3", "owned"}});
        CHECK_FALSE(run(store.publish_owned({&later, 1})).has_value());
    }

    TEST_CASE("an erase with no build hides keys in the store's staged copy") {
        StoreCase c("store_api_legacy_erase", "dftu.test.lerase",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"x", "old"}});
        put_all(store, ns, scope, {{"x", "new"}, {"y", "new"}}, true);
        const dstd::String x = "x", after_x = dstd::fmt<"x\0">();
        REQUIRE(
            store.erase(ns, scope, view_of(x), view_of(after_x)).has_value());
        // A build that staged nothing of the scope hides nothing.
        REQUIRE(store
                    .erase(ns, scope, view_of(x), view_of(after_x),
                           Store::new_build())
                    .has_value());
        flush_store(store);
        check_get(store, ns, scope, "x", "old");

        const Publish own{&ns, &scope, 1, nullptr};
        REQUIRE(run(store.publish({&own, 1})).has_value());
        check_absent(store, ns, scope, "x");
        check_get(store, ns, scope, "y", "new");
    }

    TEST_CASE("fail and drop end the staged copy of their build, not others") {
        StoreCase c("store_api_retire", "dftu.test.retire", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        enum class End : std::uint8_t { Fail, Drop, PublishFail, PublishDrop };
        for (const End end :
             {End::Fail, End::Drop, End::PublishFail, End::PublishDrop}) {
            CAPTURE(static_cast<int>(end));
            const std::uint64_t other = Store::new_build();
            Batch kept = store.building_batch(ns, scope, other);
            kept.put(view_of(dstd::StringView("k")),
                     view_of(dstd::StringView("other")));
            REQUIRE(run(store.commit(std::move(kept))).has_value());
            put_all(store, ns, scope, {{"k", "half"}}, true);
            switch (end) {
                case End::Fail:
                    REQUIRE(store.fail(ns, scope, 3).has_value());
                    break;
                case End::Drop:
                    REQUIRE(store.drop(ns, scope).has_value());
                    break;
                case End::PublishFail:
                case End::PublishDrop: {
                    const Publish ended{&ns, &scope, 3, nullptr,
                                        end == End::PublishFail
                                            ? Publish::Change::Failed
                                            : Publish::Change::Dropped};
                    REQUIRE(run(store.publish({&ended, 1})).has_value());
                    break;
                }
            }
            // Nothing of the store's build is left to publish.
            const Publish own{&ns, &scope, 1, nullptr};
            CHECK_FALSE(run(store.publish({&own, 1})).has_value());

            // The other build still stages the scope, so a plain batch waits
            // for its publish.
            Batch early = store.batch(ns, scope);
            early.put(view_of(dstd::StringView("k")),
                      view_of(dstd::StringView("plain")));
            CHECK_FALSE(run(store.commit(std::move(early))).has_value());
            const OwnedPublish theirs{Publish{&ns, &scope, 0, nullptr}, other};
            REQUIRE(run(store.publish_owned({&theirs, 1})).has_value());
            check_get(store, ns, scope, "k", "other");
            put_all(store, ns, scope, {{"k", "plain"}});
            flush_store(store);
            check_get(store, ns, scope, "k", "plain");
        }
    }

    TEST_CASE("a plain batch waits for the publish of a staged copy") {
        StoreCase c("store_api_plain_refused", "dftu.test.plain",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;
        put_all(store, ns, scope, {{"k", "old"}});
        put_all(store, ns, scope, {{"k", "new"}}, true);
        Batch early = store.batch(ns, scope);
        early.put(view_of(dstd::StringView("p")),
                  view_of(dstd::StringView("plain")));
        CHECK_FALSE(run(store.commit(std::move(early))).has_value());
        flush_store(store);
        check_get(store, ns, scope, "k", "old");

        const Publish own{&ns, &scope, 0, nullptr};
        REQUIRE(run(store.publish({&own, 1})).has_value());
        put_all(store, ns, scope, {{"p", "plain"}});
        flush_store(store);
        check_get(store, ns, scope, "k", "new");
        check_get(store, ns, scope, "p", "plain");
    }

    TEST_CASE("Batch and Publish keep the layout callers were built with") {
        // The members of each type before builds owned their copies.
        struct BatchLayout {
            std::uint64_t writer_serial;
            std::uint32_t namespace_id;
            ScopeKey scope;
            std::uint64_t params_hash;
            dstd::Vector<SourceStat> sources;
            FoldKind fold;
            dstd::Optional<dstd::Error> error;
            bool building;
            dstd::Vector<dstd::Pair<dstd::ByteView, dstd::ByteView>> entries;
            dstd::Vector<dstd::Pair<dstd::ByteView, dstd::ByteView>> erases;
            dstd::UniquePtr<std::uint8_t> arena;
        };
        struct PublishLayout {
            const Namespace* ns;
            const ScopeKey* scope;
            std::uint64_t params_hash;
            const dstd::Vector<SourceStat>* sources;
            Publish::Change change;
            bool replaces_older;
        };
        static_assert(sizeof(Batch) == sizeof(BatchLayout));
        static_assert(alignof(Batch) == alignof(BatchLayout));
        static_assert(sizeof(Publish) == sizeof(PublishLayout));
        static_assert(alignof(Publish) == alignof(PublishLayout));
        CHECK(sizeof(Publish) == sizeof(PublishLayout));
    }

    TEST_CASE("a write after close opens a new writer") {
        StoreCase c("store_api_close", "dftu.test.close", "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        const ScopeKey kept = scope_of("/traces/kept.pfw");

        put_all(store, ns, kept, {{"before", "1"}});
        REQUIRE(run(store.close()).has_value());
        check_get(store, ns, kept, "before", "1");

        put_all(store, ns, scope, {{"after", "2"}});
        flush_store(store);
        check_get(store, ns, kept, "before", "1");
        check_get(store, ns, scope, "after", "2");

        const Namespace later = register_ns(store, spec_of("dftu.test.later"));
        put_all(store, later, scope, {{"x", "y"}});
        flush_store(store);
        check_get(store, later, scope, "x", "y");

        REQUIRE(Store::close_all().has_value());
        put_all(store, ns, scope, {{"again", "3"}});
        flush_store(store);
        check_get(store, ns, scope, "again", "3");
        REQUIRE(run(store.close()).has_value());
    }

    TEST_CASE("a snapshot follows the group commit of the commit interval") {
        StoreCase c("store_api_interval", "dftu.test.interval",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        // Enough bytes to seal extents on their own, so the committer records
        // them at its interval with no flush.
        Rows rows;
        for (int i = 0; i < 512; ++i) {
            const dstd::String key = dstd::fmt<"k{}">(1000 + i);
            rows.emplace_back(
                key,
                dstd::String(16 * 1024, static_cast<char>('a' + (i % 26))));
        }
        put_all(store, ns, scope, rows);
        dstd::Optional<dstd::String> seen =
            get_value(store, ns, scope, "k1000");
        const auto deadline = dstd::steady_now() + std::chrono::seconds(5);
        while (!seen && dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            seen = get_value(store, ns, scope, "k1000");
        }
        CHECK(seen == dstd::Optional<dstd::String>(rows[0].second));
    }

    TEST_CASE("a batch made before a close is refused after it") {
        StoreCase c("store_api_stale_batch", "dftu.test.stale",
                    "/traces/a.pfw");
        auto& [dir, store, ns, scope] = c;

        Batch stale = store.batch(ns, scope);
        stale.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.close()).has_value());
        CHECK_FALSE(run(store.commit(std::move(stale))).has_value());

        put_all(store, ns, scope, {{"k", "fresh"}});
        flush_store(store);
        check_get(store, ns, scope, "k", "fresh");
    }

    TEST_CASE("a directory reopens after every handle is gone") {
        dftu_utils_test::ScopedTestDir dir("store_api_reopen");
        const NamespaceSpec spec = spec_of("dftu.test.reopen");
        const ScopeKey scope = scope_of("/traces/a.pfw");
        {
            Store store = open_store(dir);
            const Namespace ns = register_ns(store, spec);
            put_all(store, ns, scope, {{"k", "v"}});
            flush_store(store);
        }
        Store again = open_store(dir);
        const Namespace ns = register_ns(again, spec);
        check_get(again, ns, scope, "k", "v");
        put_all(again, ns, scope, {{"k2", "v2"}});
        REQUIRE(run(again.flush()).has_value());
        check_get(again, ns, scope, "k2", "v2");
    }

    TEST_CASE("a data file another writer adds is picked up") {
        dftu_utils_test::ScopedTestDir dir("store_api_foreign");
        Store store = open_store(dir);
        const NamespaceSpec spec = spec_of("dftu.test.foreign");
        const Namespace ns = register_ns(store, spec);
        const ScopeKey own = scope_of("/traces/own.pfw");
        const ScopeKey other = scope_of("/traces/other.pfw");

        put_all(store, ns, own, {{"k", "own"}});
        flush_store(store);
        check_absent(store, ns, other, "k");

        auto created = store::engine::Writer::create(
            dstd::StringView(dir.path().str().data(), dir.path().str().size()),
            *dftracer::utils::default_runtime().executor());
        REQUIRE(created.has_value());
        auto& writer = **created;
        auto id = writer.add_namespace(spec);
        REQUIRE(id.has_value());
        Batch batch = writer.batch(*id, other, 0);
        batch.put(view_of("k"), view_of("foreign"));
        REQUIRE(writer.commit(std::move(batch)).has_value());
        REQUIRE(dftracer::utils::default_runtime()
                    .submit(writer.close())
                    .get()
                    .has_value());

        check_get(store, ns, other, "k", "foreign");
        check_get(store, ns, own, "k", "own");
    }

    TEST_CASE("flush and close finish when the caller drives them itself") {
        // get() on a thread with no executor drives the task on a RunLoop,
        // which only waits when the store's waits register as parked.
        dftu_utils_test::ScopedTestDir dir("store_api_run_loop");
        Store store = open_store(dir);
        const Namespace ns = register_ns(store, spec_of("dftu.test.loop"));
        const ScopeKey scope = ScopeKey::file("/traces/loop.pfw");
        for (int round = 0; round < 4; ++round) {
            Batch batch = store.batch(ns, scope);
            for (int i = 0; i < 256; ++i) {
                const dstd::String key = dstd::fmt<"k{}">(round * 1000 + i);
                const dstd::String value(4096, static_cast<char>('a' + round));
                batch.put(view_of(key), view_of(value));
            }
            REQUIRE(store.commit(std::move(batch)).get().has_value());
            REQUIRE(store.flush().get().has_value());
        }
        CHECK(get_value(store, ns, scope, "k3000") ==
              dstd::Optional<dstd::String>(dstd::String(4096, 'd')));
        REQUIRE(store.close().get().has_value());
    }

    TEST_CASE(
        "a store whose directory was deleted is replaced by the next open") {
        dftu_utils_test::ScopedTestDir dir("store_api_replaced");
        Store first = open_store(dir);
        const Namespace ns = register_ns(first, spec_of("dftu.test.replaced"));
        put_all(first, ns, scope_of("/a"), {{"k", "v"}});
        CHECK(first.is_current());

        const std::uint64_t opens = internal::opens();
        Store same = open_store(dir);
        CHECK(same.generation() == first.generation());
        CHECK(internal::opens() == opens);

        REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
        CHECK_FALSE(first.is_current());
        Store second = open_store(dir);
        CHECK(second.is_current());
        CHECK(second.generation() != first.generation());
        CHECK_FALSE(first.is_current());
        CHECK(internal::opens() == opens + 1);
    }

    TEST_CASE("a store with no writer sees a directory made again") {
        dftu_utils_test::ScopedTestDir dir("store_api_recreated");
        Store first = open_store(dir);
        REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
        REQUIRE(dstd::fs::create_directories(dir.path().view()).has_value());
        CHECK_FALSE(first.is_current());
        Store second = open_store(dir);
        CHECK(second.generation() != first.generation());
    }

    TEST_CASE(
        "a replaced store refuses to write or read into the new directory") {
        dftu_utils_test::ScopedTestDir dir("store_api_refuses");
        Store first = open_store(dir);
        const Namespace ns = register_ns(first, spec_of("dftu.test.refuses"));
        REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
        Store second = open_store(dir);
        const Namespace own = register_ns(second, spec_of("dftu.test.refuses"));

        Batch batch = first.batch(ns, scope_of("/a"));
        batch.put(view_of("k"), view_of("stale"));
        auto written = run(first.commit(std::move(batch)));
        REQUIRE_FALSE(written.has_value());
        CHECK(written.error().condition() == dstd::Condition::NotFound);
        CHECK_FALSE(first.snapshot().has_value());

        put_all(second, own, scope_of("/a"), {{"k", "fresh"}});
        REQUIRE(run(second.flush()).has_value());
        check_get(second, own, scope_of("/a"), "k", "fresh");

        auto opened = dstd::Dir::open(dir.path().view());
        REQUIRE(opened.has_value());
        auto listing = opened->entries();
        REQUIRE(listing.has_value());
        std::size_t data_files = 0;
        for (const dstd::DirEntry& entry : *listing) {
            if (dstd::PathView(entry.name).extension() == ".dfs") ++data_files;
        }
        CHECK(data_files == 1);
    }

    TEST_CASE(
        "the last owner of a stale store drops while another thread opens") {
        dftu_utils_test::ScopedTestDir dir("store_api_stale_drop");
        constexpr int ROUNDS = 400;
        for (int round = 0; round < ROUNDS; ++round) {
            dstd::Optional<Store> held;
            held.emplace(open_store(dir));
            REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
            std::atomic<bool> go{false};
            std::atomic<bool> opened{false};
            dstd::Thread opener([&] {
                while (!go.load(std::memory_order_acquire))
                    std::this_thread::yield();
                opened.store(
                    Store::open(dstd::StringView(dir.path().str().data(),
                                                 dir.path().str().size()))
                        .has_value(),
                    std::memory_order_release);
            });
            go.store(true, std::memory_order_release);
            held.reset();
            opener.join();
            CHECK(opened.load(std::memory_order_acquire));
        }
    }

    TEST_CASE("a store has one marker, shared by every process that opens it") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_shared");
        Store first = open_store(dir);
        write_one(first);
        const dstd::String id = store_id_of(dir);
        REQUIRE(id.size() == 16);
        CHECK(count_suffix(names_in(dir), ".mark") == 1);

        const pid_t pid = ::fork();
        REQUIRE(pid >= 0);
        if (pid == 0) {
            ::alarm(60);
            auto opened = Store::open(dstd::StringView(
                dir.path().str().data(), dir.path().str().size()));
            if (!opened || !opened->is_current())
                dftu_utils_test::exit_forked_child(1);
            const Namespace ns = [&] {
                auto added = opened->ns(spec_of("dftu.test.marker"));
                return added.has_value() ? *added : Namespace{};
            }();
            Batch batch = opened->batch(ns, scope_of("/child"));
            batch.put(view_of("k"), view_of("child"));
            if (!run(opened->commit(std::move(batch))))
                dftu_utils_test::exit_forked_child(2);
            if (!run(opened->close())) dftu_utils_test::exit_forked_child(3);
            auto text =
                dstd::fs::read_file(dstd::PathView(dir.file("store.id")));
            if (!text || *text != id) dftu_utils_test::exit_forked_child(4);
            dftu_utils_test::exit_forked_child(0);
        }
        int status = 0;
        REQUIRE(::waitpid(pid, &status, 0) == pid);
        REQUIRE(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
        CHECK(store_id_of(dir) == id);
        CHECK(count_suffix(names_in(dir), ".mark") == 1);
        CHECK(first.is_current());
    }

    TEST_CASE("a directory deleted and built again gets a new marker") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_new");
        dstd::String before;
        {
            Store first = open_store(dir);
            write_one(first);
            before = store_id_of(dir);
        }
        REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
        Store second = open_store(dir);
        write_one(second);
        CHECK(store_id_of(dir) != before);
        CHECK(count_suffix(names_in(dir), ".mark") == 1);
    }

    TEST_CASE("a store with no marker gets one from its first writer") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_old");
        write_one_without_markers(dir);
        Store reader = open_store(dir);
        CHECK(reader.is_current());
        CHECK(count_suffix(names_in(dir), ".mark") == 0);
        CHECK_FALSE(dstd::fs::exists(dstd::PathView(dir.file("store.id")))
                        .value_or(true));
        write_one(reader);
        CHECK(count_suffix(names_in(dir), ".mark") == 1);
        CHECK(store_id_of(dir).size() == 16);
        CHECK(reader.is_current());
    }

    TEST_CASE("open and close cycles leave one marker, not one per open") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_cycles");
        for (int cycle = 0; cycle < 50; ++cycle) {
            Store store = open_store(dir);
            write_one(store);
        }
        const auto names = names_in(dir);
        CHECK(count_suffix(names, ".mark") == 1);
        std::size_t ids = 0;
        for (const dstd::String& name : names) ids += name == "store.id";
        CHECK(ids == 1);
    }

    TEST_CASE("a stale-looking failure of the check leaves the store current") {
        dftu_utils_test::ScopedTestDir dir("store_api_check_error");
        Store store = open_store(dir);
        write_one(store);
        // The classifier: only a missing path says the directory is gone.
        CHECK(store::detail::path_is_gone(
            dstd::Error(dstd::Condition::NotFound)));
        CHECK_FALSE(
            store::detail::path_is_gone(dstd::Error(dstd::Condition::Io)));
        CHECK_FALSE(
            store::detail::path_is_gone(dstd::Error(dstd::Condition::Timeout)));
        CHECK_FALSE(store::detail::path_is_gone(
            dstd::Error(dstd::Condition::InvalidArgument)));
        // A path below a file is not a directory, which is also "gone".
        dir.create_file("plain", "x");
        const auto below = dstd::fs::stat(dstd::PathView(dir.file("plain/x")));
        REQUIRE_FALSE(below.has_value());
        CHECK(store::detail::path_is_gone(below.error()));

        // A directory that cannot be searched makes stat fail with EACCES.
        if (::geteuid() != 0) {
            REQUIRE(::chmod(dir.path().c_str(), 0) == 0);
            const bool current = store.is_current();
            REQUIRE(::chmod(dir.path().c_str(), 0755) == 0);
            CHECK(current);
        }
        CHECK(store.is_current());
    }

    TEST_CASE("a deleted marker is made again while the store id is kept") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_heal");
        Store store = open_store(dir);
        write_one(store);
        const dstd::String id = store_id_of(dir);
        auto mark_files = [&] {
            dstd::Vector<dstd::String> marks;
            for (const dstd::String& name : names_in(dir)) {
                if (dstd::PathView(name).extension() == ".mark")
                    marks.push_back(name);
            }
            return marks;
        };
        const auto marks = mark_files();
        REQUIRE(marks.size() == 1);

        REQUIRE(
            dstd::fs::remove(dstd::PathView(dir.file(marks[0]))).has_value());
        CHECK(store.is_current());
        CHECK(mark_files() == marks);
        CHECK(store_id_of(dir) == id);

        // With store.id gone too, the store was replaced.
        REQUIRE(
            dstd::fs::remove(dstd::PathView(dir.file(marks[0]))).has_value());
        REQUIRE(
            dstd::fs::remove(dstd::PathView(dir.file("store.id"))).has_value());
        CHECK_FALSE(store.is_current());

        // And so it is when store.id holds another id.
        Store again = open_store(dir);
        write_one(again);
        const dstd::String other = store_id_of(dir);
        CHECK(other != id);
        REQUIRE(dstd::fs::remove(dstd::PathView(dir.file(dstd::String("id-") +
                                                         other + ".mark")))
                    .has_value());
        REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")),
                                     "0123456789abcdef")
                    .has_value());
        CHECK_FALSE(again.is_current());
    }

    TEST_CASE("a reader of an older store takes the id a writer made later") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_reader");
        write_one_without_markers(dir);
        Store reader = open_store(dir);
        REQUIRE(reader.snapshot().has_value());
        CHECK(count_suffix(names_in(dir), ".mark") == 0);

        const pid_t pid = ::fork();
        REQUIRE(pid >= 0);
        if (pid == 0) {
            ::alarm(60);
            auto writer = Store::open(dstd::StringView(
                dir.path().str().data(), dir.path().str().size()));
            if (!writer) dftu_utils_test::exit_forked_child(1);
            const Namespace ns = [&] {
                auto added = writer->ns(spec_of("dftu.test.marker"));
                return added.has_value() ? *added : Namespace{};
            }();
            Batch batch = writer->batch(ns, scope_of("/child"));
            batch.put(view_of("k"), view_of("child"));
            if (!run(writer->commit(std::move(batch))))
                dftu_utils_test::exit_forked_child(2);
            dftu_utils_test::exit_forked_child(run(writer->close()) ? 0 : 3);
        }
        int status = 0;
        REQUIRE(::waitpid(pid, &status, 0) == pid);
        REQUIRE(WIFEXITED(status));
        REQUIRE(WEXITSTATUS(status) == 0);
        const dstd::String id = store_id_of(dir);

        // The reader sees the new data file, opens a snapshot again, and takes
        // the id. Deleting the marker then shows it: it comes back.
        REQUIRE(reader.refresh().has_value());
        REQUIRE(reader.snapshot().has_value());
        const dstd::String mark = dstd::String("id-") + id + ".mark";
        REQUIRE(dstd::fs::remove(dstd::PathView(dir.file(mark))).has_value());
        CHECK(reader.is_current());
        CHECK(count_suffix(names_in(dir), ".mark") == 1);
    }

    TEST_CASE("a copy of the directory put in its place is not current") {
        dftu_utils_test::ScopedTestDir dir("store_api_copied_root");
        dftu_utils_test::ScopedTestDir aside("store_api_copied_aside");
        Store store = open_store(dir);
        write_one(store);
        REQUIRE(store.is_current());
        const dstd::Path old = aside.file("old");
        REQUIRE(dstd::fs::rename(dir.path().view(), old.view()).has_value());
        REQUIRE(dstd::fs::create_directories(dir.path().view()).has_value());
        // The copy keeps the id and the marker of the old directory.
        auto opened = dstd::Dir::open(old.view());
        REQUIRE(opened.has_value());
        auto listing = opened->entries();
        REQUIRE(listing.has_value());
        std::size_t copied = 0;
        for (const dstd::DirEntry& entry : *listing) {
            const dstd::String name(entry.name);
            if (name != "store.id" &&
                dstd::PathView(name).extension() != ".mark")
                continue;
            auto text = dstd::fs::read_file((old / name).view());
            REQUIRE(text.has_value());
            REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file(name)), *text)
                        .has_value());
            ++copied;
        }
        REQUIRE(copied == 2);
        CHECK_FALSE(store.is_current());
        Store again = open_store(dir);
        CHECK(again.is_current());
    }

    TEST_CASE("a reader reads an invalid store.id once") {
        dftu_utils_test::ScopedTestDir dir("store_api_marker_junk");
        write_one_without_markers(dir);
        REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")),
                                     "not an id")
                    .has_value());
        Store reader = open_store(dir);
        REQUIRE(reader.snapshot().has_value());
        // The id is fixed by hand. The reader does not look again, so it stays
        // on the directory's inode and makes no marker.
        REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")),
                                     "0123456789abcdef")
                    .has_value());
        REQUIRE(reader.refresh().has_value());
        REQUIRE(reader.snapshot().has_value());
        CHECK(reader.is_current());
        CHECK(count_suffix(names_in(dir), ".mark") == 0);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE(
        "the last owner of a stale store drops between lookup and check") {
        dftu_utils_test::ScopedTestDir dir("store_api_stale_hook");
        static dstd::Optional<Store>* held = nullptr;
        dstd::Optional<Store> handle;
        handle.emplace(open_store(dir));
        held = &handle;
        REQUIRE(dstd::fs::remove_all(dir.path().view()).has_value());
        internal::set_open_probe([] {
            if (held != nullptr) held->reset();
        });
        auto reopened = Store::open(
            dstd::StringView(dir.path().str().data(), dir.path().str().size()));
        internal::set_open_probe(nullptr);
        held = nullptr;
        // Before the fix the stale state was destroyed under the registry
        // lock that its destructor takes, and this call never returned.
        REQUIRE(reopened.has_value());
        CHECK(reopened->is_current());
    }
#endif
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

std::mutex g_waiting_mutex;
std::condition_variable g_waiting_cv;
bool g_open_waits = false;
bool g_second_started = false;
/// The pool of the one-worker runtime.
ThreadPoolExecutor* g_pool = nullptr;

// The open says that it waits on a held lock.
void on_contended(internal::FencePoint point) {
    if (point != internal::FencePoint::Contended) return;
    {
        std::lock_guard<std::mutex> lock(g_waiting_mutex);
        g_open_waits = true;
    }
    g_waiting_cv.notify_all();
}

/// The steps of the two-root schedule on one worker, each set once.
struct TwoRoots {
    std::mutex mutex;
    std::condition_variable changed;
    dstd::Thread::Id committer;
    dstd::Thread::Id adopter;
    bool held = false;
    bool go_held = false;
    bool admitted = false;
    bool released = false;
    bool land_wait = false;
    bool local_wait = false;
    bool lifecycle_wait = false;
};

TwoRoots& two_roots() {
    static TwoRoots steps;
    return steps;
}

void on_two_roots(internal::FencePoint point) {
    TwoRoots& steps = two_roots();
    std::unique_lock<std::mutex> lock(steps.mutex);
    switch (point) {
        case internal::FencePoint::Held:
            // The first fence after the probe is the publish's: it stops
            // there until a batch was admitted after its settle.
            if (steps.held) return;
            steps.held = true;
            steps.changed.notify_all();
            steps.changed.wait(lock, [&] { return steps.go_held; });
            return;
        case internal::FencePoint::Admitted:
            // Only the batch of the committer thread stops here.
            if (dstd::Thread::current_id() != steps.committer) return;
            steps.admitted = true;
            steps.changed.notify_all();
            steps.changed.wait(lock, [&] { return steps.released; });
            return;
        case internal::FencePoint::LandWait:
            steps.land_wait = true;
            break;
        case internal::FencePoint::LocalWait:
            // Another task of the store can wait for the same fence, before
            // the adopt holds its lifecycle locks.
            if (dstd::Thread::current_id() != steps.adopter) return;
            steps.local_wait = true;
            break;
        case internal::FencePoint::LifecycleWait:
            steps.lifecycle_wait = true;
            break;
        default:
            return;
    }
    steps.changed.notify_all();
}

/// Waits up to 30 s for `ready`, and ends the test when it never comes: a
/// deadlocked worker cannot be joined.
template <typename Ready>
void wait_step(Ready ready, dstd::StringView what) {
    TwoRoots& steps = two_roots();
    std::unique_lock<std::mutex> lock(steps.mutex);
    if (!steps.changed.wait_for(lock, std::chrono::seconds(30), ready)) {
        std::fprintf(stderr, "the two-root schedule hung at %.*s\n",
                     static_cast<int>(what.size()), what.data());
        std::_Exit(EXIT_FAILURE);
    }
}

}  // namespace

TEST_SUITE("store open on one worker") {
    TEST_CASE(
        "an open that makes the root under a caller lock ends while a queued "
        "task waits for that lock") {
        dftu_utils_test::ScopedTestDir root("api_open_caller_lock");
        const dstd::Path made = dstd::Path(root.path()) / "made";
        ScopedDefaultRuntime one_worker(1);
        std::mutex caller;
        std::atomic<bool> second_queued{false};
        auto first = [&]() -> coro::CoroTask<bool> {
            std::lock_guard<std::mutex> lock(caller);
            while (!second_queued.load()) std::this_thread::yield();
            co_return Store::open(made).has_value();
        };
        auto second = [&]() -> coro::CoroTask<bool> {
            {
                std::lock_guard<std::mutex> lock(g_waiting_mutex);
                g_second_started = true;
            }
            g_waiting_cv.notify_all();
            std::lock_guard<std::mutex> lock(caller);
            co_return true;
        };
        // The open waits on the root lock that this thread holds, so the
        // queued task runs while the open is still inside its root lock.
        auto root_lock =
            dstd::File::open(dstd::Path(root.path()) / ".made.root.lock",
                             {.access = dstd::Access::ReadWrite,
                              .creation = dstd::Creation::IfNeeded});
        REQUIRE(root_lock.has_value());
        REQUIRE(root_lock->lock().has_value());
        g_open_waits = false;
        g_second_started = false;
        auto& runtime = default_runtime();
        g_pool = static_cast<ThreadPoolExecutor*>(runtime.executor());
        const std::size_t handoffs_before = g_pool->handoffs();
        internal::set_fence_probe(&on_contended);
        auto opened = runtime.submit(first());
        auto waited = runtime.submit(second());
        second_queued.store(true);
        // The unlock comes only once the open waits inside its root lock,
        // and its worker gave its run slot to a stand-in, which runs the
        // queued task. That task then waits for the caller lock.
        {
            std::unique_lock<std::mutex> lock(g_waiting_mutex);
            const bool waits = g_waiting_cv.wait_for(
                lock, std::chrono::seconds(30),
                [] { return g_open_waits && g_second_started; });
            REQUIRE(waits);
            CHECK(g_pool->handoffs() > handoffs_before);
        }
        internal::set_fence_probe(nullptr);
        g_pool = nullptr;
        REQUIRE(root_lock->unlock().has_value());
        const auto deadline = dstd::steady_now() + std::chrono::seconds(30);
        while (!(opened.done() && waited.done()) &&
               dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (!(opened.done() && waited.done())) {
            // A deadlocked worker cannot be joined, so the test ends here.
            std::fputs("the open and the queued task deadlocked\n", stderr);
            std::_Exit(EXIT_FAILURE);
        }
        auto open_result = opened.get();
        REQUIRE(open_result.has_value());
        CHECK(*open_result);
        auto wait_result = waited.get();
        REQUIRE(wait_result.has_value());
        CHECK(*wait_result);
    }

    TEST_CASE(
        "a cold open on one worker waits for a root lock whose holder waits "
        "for a fence held by a task of that worker") {
        dftu_utils_test::ScopedTestDir root("api_two_roots_one_worker");
        const dstd::Path from = dstd::Path(root.path()) / "a";
        const dstd::Path into = dstd::Path(root.path()) / "b";
        ScopedDefaultRuntime one_worker(1);
        auto& runtime = default_runtime();
        auto opened = Store::open(from);
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = register_ns(store, spec_of("dftu.test.tworoots"));
        const ScopeKey scope = scope_of("/s");
        const std::uint64_t build = Store::new_build();
        {
            Batch staged = store.building_batch(ns, scope, build);
            staged.put(view_of("k"), view_of("v"));
            REQUIRE(runtime.submit(store.commit(std::move(staged)))
                        .get()
                        .has_value());
        }
        TwoRoots& steps = two_roots();
        // Not at the end: a task of the store can still be in the probe then,
        // and would stop at a cleared step.
        {
            std::lock_guard<std::mutex> lock(steps.mutex);
            steps.committer = dstd::Thread::Id();
            steps.adopter = dstd::Thread::Id();
            steps.held = steps.go_held = false;
            steps.admitted = steps.released = steps.land_wait = false;
            steps.local_wait = steps.lifecycle_wait = false;
        }
        internal::set_fence_probe(&on_two_roots);
        // The publish settles and holds the fence of the root.
        const OwnedPublish target{
            Publish{&ns, &scope, 0, nullptr, Publish::Change::Ready}, build};
        auto publishing = runtime.submit(
            store.publish_owned(dstd::Span<const OwnedPublish>(&target, 1)));
        wait_step([&] { return steps.held; }, "the publish fence");
        // A batch of the copy is admitted on a thread of its own and stops
        // before it lands.
        std::atomic<int> committed{-1};
        dstd::Thread committer([&] {
            {
                std::lock_guard<std::mutex> lock(steps.mutex);
                steps.committer = dstd::Thread::current_id();
            }
            // On a loop of this thread, not on the one worker.
            coro::RunLoop loop;
            coro::CurrentScope bound(loop);
            Batch late = store.building_batch(ns, scope, build);
            late.put(view_of("k2"), view_of("v2"));
            committed.store(
                store.commit(std::move(late)).get().has_value() ? 1 : 0);
        });
        wait_step([&] { return steps.admitted || committed.load() >= 0; },
                  "the admitted batch");
        INFO(committed.load());
        REQUIRE(steps.admitted);
        // The flush of the publish waits inside the fence, as a task of the
        // one worker, for that batch to land.
        {
            std::lock_guard<std::mutex> lock(steps.mutex);
            steps.go_held = true;
        }
        steps.changed.notify_all();
        wait_step([&] { return steps.land_wait; }, "the publish");
        // The adopt holds the lifecycle locks of both roots and waits for
        // the fence of its source. The source has an open data file, so
        // under the fence the adopt refuses it.
        std::atomic<int> adopted{-1};
        dstd::Thread adopter([&] {
            {
                std::lock_guard<std::mutex> lock(steps.mutex);
                steps.adopter = dstd::Thread::current_id();
            }
            auto result = internal::adopt_retire(from.view(), into.view());
            const bool refused = !result.has_value() &&
                                 result.error().message().find(
                                     "is not closed") != dstd::StringView::npos;
            adopted.store(result.has_value() ? 1 : (refused ? 2 : 0));
        });
        wait_step([&] { return steps.local_wait || adopted.load() >= 0; },
                  "the adopt");
        INFO(adopted.load());
        REQUIRE(steps.local_wait);
        // A cold open of the destination waits on the one worker for its
        // lifecycle lock.
        auto open_into = [](dstd::Path dir) -> coro::CoroTask<bool> {
            co_return Store::open(dir).has_value();
        };
        auto opening = runtime.submit(open_into(into));
        wait_step([&] { return steps.lifecycle_wait; }, "the cold open");
        // The batch lands; the publish goes on only on a stand-in worker.
        {
            std::lock_guard<std::mutex> lock(steps.mutex);
            steps.released = true;
        }
        steps.changed.notify_all();
        const auto deadline = dstd::steady_now() + std::chrono::seconds(30);
        while (!(publishing.done() && opening.done() && adopted.load() >= 0 &&
                 committed.load() >= 0) &&
               dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (!(publishing.done() && opening.done() && adopted.load() >= 0 &&
              committed.load() >= 0)) {
            std::fputs("the two-root schedule deadlocked\n", stderr);
            std::_Exit(EXIT_FAILURE);
        }
        committer.join();
        adopter.join();
        internal::set_fence_probe(nullptr);
        CHECK(committed.load() == 1);
        CHECK(adopted.load() == 2);
        auto published = publishing.get();
        REQUIRE(published.has_value());
        auto open_result = opening.get();
        REQUIRE(open_result.has_value());
        CHECK(*open_result);
    }

    TEST_CASE(
        "a remove on one worker ends while a cold open of its root waits for "
        "the root lock") {
        dftu_utils_test::ScopedTestDir root("api_remove_one_worker");
        const dstd::Path dir = dstd::Path(root.path()) / "store";
        REQUIRE(Store::open(dir).has_value());
        ScopedDefaultRuntime one_worker(1);
        static const dstd::Path* target = nullptr;
        static std::atomic<bool> open_started{false};
        static std::atomic<bool> open_done{false};
        static dstd::Optional<TypedTaskHandle<bool>> opening;
        target = &dir;
        open_started.store(false);
        open_done.store(false);
        // With the root lock held, an open of the root starts on the one
        // worker and waits for that lock, ahead of anything the remove
        // would queue.
        internal::set_fence_probe([](internal::FencePoint point) {
            if (point != internal::FencePoint::RetireLocked) return;
            auto open = []() -> coro::CoroTask<bool> {
                open_started.store(true);
                const bool opened = Store::open(*target).has_value();
                open_done.store(true);
                co_return opened;
            };
            opening.emplace(default_runtime().submit(open()));
            while (!open_started.load()) std::this_thread::yield();
        });
        std::atomic<int> removed{-1};
        dstd::Thread remover([&removed, &dir] {
            auto done = internal::remove_root(dir);
            removed.store(done.has_value() && *done ? 1 : 0);
        });
        const auto deadline = dstd::steady_now() + std::chrono::seconds(30);
        while (removed.load() < 0 && dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (removed.load() < 0) {
            // A deadlocked worker cannot be joined, so the test ends here.
            std::fputs("the remove and the queued open deadlocked\n", stderr);
            std::_Exit(EXIT_FAILURE);
        }
        remover.join();
        internal::set_fence_probe(nullptr);
        CHECK(removed.load() == 1);
        REQUIRE(opening.has_value());
        auto opened = opening->get();
        REQUIRE(opened.has_value());
        CHECK(*opened);
        CHECK(open_done.load());
        opening.reset();
        target = nullptr;
    }

    TEST_CASE(
        "a remove ends while the only worker waits for it outside a region") {
        dftu_utils_test::ScopedTestDir root("api_remove_pinned_worker");
        const dstd::Path dir = dstd::Path(root.path()) / "store";
        REQUIRE(Store::open(dir).has_value());
        ScopedDefaultRuntime one_worker(1);
        // The task holds the one worker with no blocking region, so no
        // stand-in runs: the local fence of the retire must not need a task
        // of the pool.
        static std::atomic<bool> pinned{false};
        static std::atomic<bool> released{false};
        pinned.store(false);
        released.store(false);
        auto pin = []() -> coro::CoroTask<bool> {
            pinned.store(true);
            while (!released.load()) std::this_thread::yield();
            co_return true;
        };
        auto pinning = default_runtime().submit(pin());
        while (!pinned.load()) std::this_thread::yield();
        std::atomic<int> removed{-1};
        dstd::Thread remover([&removed, &dir] {
            auto done = internal::remove_root(dir);
            removed.store(done.has_value() && *done ? 1 : 0);
        });
        const auto deadline = dstd::steady_now() + std::chrono::seconds(30);
        while (removed.load() < 0 && dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (removed.load() < 0) {
            // A deadlocked worker cannot be joined, so the test ends here.
            std::fputs("the remove waited for the pinned worker\n", stderr);
            std::_Exit(EXIT_FAILURE);
        }
        released.store(true);
        remover.join();
        CHECK(removed.load() == 1);
        auto unpinned = pinning.get();
        REQUIRE(unpinned.has_value());
        CHECK(*unpinned);
    }
}
#endif
