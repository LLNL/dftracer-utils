// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

#include <cstddef>
#include <optional>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;

dstd::ByteView view_of(dstd::StringView bytes) {
    return {bytes.data(), bytes.size()};
}

dstd::StringView sv(dstd::StringView text) {
    return dstd::StringView(text.data(), text.size());
}

NamespaceSpec spec_of(dstd::StringView name) {
    NamespaceSpec spec;
    spec.name = dstd::String(name.data(), name.size());
    return spec;
}

dstd::Expected<void, dstd::Error> run(
    coro::CoroTask<dstd::Expected<void, dstd::Error>> task) {
    return dftracer::utils::default_runtime().submit(std::move(task)).get();
}

Store open_store(dstd::PathView dir) {
    auto opened = Store::open(sv(dir));
    REQUIRE(opened.has_value());
    return std::move(*opened);
}

void write_scope(Store& store, const NamespaceSpec& spec, dstd::PathView path,
                 dstd::StringView value) {
    auto ns = store.ns(spec);
    REQUIRE(ns.has_value());
    auto batch = store.batch(*ns, ScopeKey::file(dstd::StringView(
                                      path.str().data(), path.str().size())));
    batch.put(view_of("k"), view_of(value));
    REQUIRE(run(store.commit(std::move(batch))).has_value());
    REQUIRE(run(store.close()).has_value());
}

dstd::Optional<dstd::String> read_scope(Store& store, const NamespaceSpec& spec,
                                        dstd::PathView path) {
    auto ns = store.ns(spec);
    REQUIRE(ns.has_value());
    auto snapshot = store.snapshot();
    REQUIRE(snapshot.has_value());
    auto found = snapshot->get(
        *ns,
        ScopeKey::file(dstd::StringView(path.str().data(), path.str().size())),
        view_of("k"));
    REQUIRE(found.has_value());
    if (!found->has_value()) return dstd::nullopt;
    const auto bytes = (*found)->bytes();
    return dstd::String(reinterpret_cast<const char*>(bytes.data()),
                        bytes.size());
}

NamespaceSpec shared_spec(dstd::StringView name) {
    NamespaceSpec spec = spec_of(name);
    spec.shared = true;
    return spec;
}

struct Row {
    dstd::StringView key;
    dstd::StringView value;
};

/// Publishes `rows` as a Ready copy of the file scope `path`.
void publish_rows(Store& store, const NamespaceSpec& spec,
                  dstd::StringView path, dstd::Span<const Row> rows,
                  std::uint64_t params = 0, std::uint64_t mtime = 1,
                  bool replaces_older = false) {
    auto ns = store.ns(spec);
    REQUIRE(ns.has_value());
    const ScopeKey scope = ScopeKey::file(path);
    const std::uint64_t build = Store::new_build();
    auto batch = store.building_batch(*ns, scope, build);
    for (const Row& row : rows) batch.put(view_of(row.key), view_of(row.value));
    REQUIRE(run(store.commit(std::move(batch))).has_value());
    const dstd::Vector<SourceStat> sources{SourceStat{mtime, 2, 3}};
    const OwnedPublish target{Publish{&*ns, &scope, params, &sources,
                                      Publish::Change::Ready, replaces_older},
                              build};
    REQUIRE(run(store.publish_owned(dstd::Span<const OwnedPublish>(&target, 1)))
                .has_value());
}

/// The rows a reader sees, as "k=v;" in key order, after its state and params.
dstd::String shown(Store& store, const NamespaceSpec& spec,
                   dstd::StringView path) {
    auto ns = store.ns(spec);
    REQUIRE(ns.has_value());
    REQUIRE(store.refresh().has_value());
    auto snapshot = store.snapshot();
    REQUIRE(snapshot.has_value());
    const ScopeKey scope = ScopeKey::file(path);
    const CopyInfo info = snapshot->copy_info(*ns, scope);
    dstd::String out =
        dstd::fmt<"{}/{}:">(static_cast<int>(info.state), info.params_hash);
    auto rows = snapshot->scan(*ns, scope, dstd::ByteView{}, dstd::ByteView{});
    const auto text = [](dstd::ByteView bytes) {
        return dstd::StringView(reinterpret_cast<const char*>(bytes.data()),
                                bytes.size());
    };
    for (; !rows.at_end(); rows.next()) {
        auto value = rows.value();
        REQUIRE(value.has_value());
        out += dstd::fmt<"{}={};">(text(rows.key()), text(*value));
    }
    REQUIRE_FALSE(rows.error().has_value());
    return out;
}

void close(Store& store) { REQUIRE(run(store.close()).has_value()); }

/// Copies every clashing scope of `from` into `into`, then closes both.
void copy_clashes(Store& from, Store& into, std::size_t expected) {
    REQUIRE(from.refresh().has_value());
    REQUIRE(into.refresh().has_value());
    auto taken = from.snapshot();
    auto seen = into.snapshot();
    REQUIRE(taken.has_value());
    REQUIRE(seen.has_value());
    auto clashes = internal::clashing_scopes(*taken, *seen);
    REQUIRE(clashes.has_value());
    CHECK(clashes->size() == expected);
    auto copied =
        run(internal::copy_scopes(into, *taken, *seen,
                                  dstd::Span<const internal::ScopeCopy>(
                                      clashes->data(), clashes->size())));
    if (!copied) FAIL(copied.error().format().c_str());
    close(from);
    close(into);
}

/// As the index merges: copies the clashes of `from`, then moves its files with
/// the list of what it copied.
void merge_settled(Store& from, Store& into, dstd::PathView from_dir,
                   dstd::PathView into_dir) {
    REQUIRE(from.refresh().has_value());
    REQUIRE(into.refresh().has_value());
    auto taken = from.snapshot();
    auto seen = into.snapshot();
    REQUIRE(taken.has_value());
    REQUIRE(seen.has_value());
    auto clashes = internal::clashing_scopes(*taken, *seen);
    REQUIRE(clashes.has_value());
    REQUIRE_FALSE(clashes->empty());
    for (internal::ScopeCopy& clash : *clashes) clash.keeps_keys = false;
    const dstd::Span<const internal::ScopeCopy> settled(clashes->data(),
                                                        clashes->size());
    auto copied = run(internal::copy_scopes(into, *taken, *seen, settled));
    if (!copied) FAIL(copied.error().format().c_str());
    auto moved = internal::adopt_retire(from_dir, into_dir, settled);
    if (!moved) FAIL(moved.error().format().c_str());
}

void drop_scope(Store& store, const NamespaceSpec& spec,
                dstd::StringView path) {
    auto ns = store.ns(spec);
    REQUIRE(ns.has_value());
    REQUIRE(store.drop(*ns, ScopeKey::file(path)).has_value());
}

/// Two stores next to each other and the adopt of one into the other.
struct Pair {
    dftu_utils_test::ScopedTestDir root{"store_adopt"};
    dstd::Path from_dir = root.path() / "from";
    dstd::Path into_dir = root.path() / "to";
    Store from = open_store(from_dir.str());
    Store into = open_store(into_dir.str());

    dstd::Expected<std::size_t, dstd::Error> adopt() {
        return Store::adopt(from_dir, into_dir);
    }

    void check_clash() {
        auto refused = adopt();
        REQUIRE_FALSE(refused.has_value());
        CHECK(internal::is_scope_clash(refused.error()));
        CHECK(refused.error().is(dstd::Condition::InvalidArgument));
    }
};

constexpr dstd::StringView FILE_PATH = "/traces/a.pfw";

}  // namespace

TEST_SUITE("store adopt") {
    TEST_CASE("adopt moves the data files and an open target sees them") {
        dftu_utils_test::ScopedTestDir root("store_adopt");
        const dstd::Path from = root.path() / "from";
        const dstd::Path to = root.path() / "to";
        const NamespaceSpec spec = spec_of("dftu.test.adopt");

        Store target = open_store(to.str());
        write_scope(target, spec, "/traces/own.pfw", "own");
        // The first snapshot arms the interval before the next look at the
        // folder.
        CHECK(read_scope(target, spec, "/traces/moved.pfw") == dstd::nullopt);

        {
            Store source = open_store(from.str());
            write_scope(source, spec, "/traces/moved.pfw", "moved");
        }
        auto moved = Store::adopt(sv(from.str()), sv(to.str()));
        REQUIRE(moved.has_value());
        CHECK(*moved == 1);

        CHECK(read_scope(target, spec, "/traces/moved.pfw") ==
              dstd::Optional<dstd::String>("moved"));
        CHECK(read_scope(target, spec, "/traces/own.pfw") ==
              dstd::Optional<dstd::String>("own"));

        auto again = Store::adopt(sv(from.str()), sv(to.str()));
        REQUIRE(again.has_value());
        CHECK(*again == 0);
    }

    TEST_CASE(
        "adopt of a folder that cannot be listed is an Io error and makes no "
        "destination") {
        dftu_utils_test::ScopedTestDir root("store_adopt_missing");
        const dstd::Path from = root.path() / "absent";
        const dstd::Path to = root.path() / "to";
        auto moved = Store::adopt(sv(from.str()), sv(to.str()));
        REQUIRE_FALSE(moved.has_value());
        CHECK(moved.error().is(dstd::Condition::Io));
        CHECK_FALSE(dstd::fs::exists(to.view()).value_or(true));
    }

    TEST_CASE("a key of a shared namespace that one side lacks is no clash") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.test.union");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"b", "2"}, {"d", "4"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "2"}, {"c", "3"}, {"e", "5"}});
        close(stores.from);
        close(stores.into);
        auto moved = stores.adopt();
        REQUIRE(moved.has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) ==
              "1/0:a=1;b=2;c=3;d=4;e=5;");
    }

    TEST_CASE("a key that one side lacks is a clash in a plain namespace") {
        Pair stores;
        const NamespaceSpec spec = spec_of("dftu.test.plain");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"b", "2"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "2"}, {"c", "3"}});
        close(stores.from);
        close(stores.into);
        stores.check_clash();
        copy_clashes(stores.from, stores.into, 1);
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:b=2;c=3;");
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:b=2;c=3;");
    }

    TEST_CASE("one key with two values takes the value of the source") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.test.union");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"b", "old"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "new"}, {"c", "3"}});
        close(stores.from);
        close(stores.into);
        stores.check_clash();
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=old;");
        copy_clashes(stores.from, stores.into, 1);
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=new;c=3;");
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=new;c=3;");
    }

    // The source replaced its copy several times, so its drop is newer than
    // the only copy of the target and would hide the key that only that holds.
    TEST_CASE("a drop of the source hides no key of a shared namespace") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.test.union");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"b", "2"}});
        for (int i = 0; i < 4; ++i)
            publish_rows(stores.from, spec, FILE_PATH,
                         dstd::Vector<Row>{{"b", "2"}, {"c", "3"}}, 0, 1, true);
        close(stores.from);
        close(stores.into);
        stores.check_clash();
        copy_clashes(stores.from, stores.into, 1);
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=2;c=3;");
    }

    TEST_CASE("a copy takes the params, the sources and a state with no rows") {
        Pair stores;
        const NamespaceSpec params = spec_of("dftu.test.params");
        const NamespaceSpec failed = spec_of("dftu.test.failed");
        const NamespaceSpec dropped = spec_of("dftu.test.dropped");
        const NamespaceSpec erased = spec_of("dftu.test.erased");
        const dstd::Vector<Row> rows{{"a", "1"}};
        for (const NamespaceSpec* spec : {&params, &failed, &dropped, &erased})
            publish_rows(stores.into, *spec, FILE_PATH, rows);
        publish_rows(stores.from, params, FILE_PATH, rows, 9, 8);
        publish_rows(stores.from, dropped, FILE_PATH, rows);
        drop_scope(stores.from, dropped, FILE_PATH);
        publish_rows(stores.from, erased, FILE_PATH, rows);
        const ScopeKey scope = ScopeKey::file(FILE_PATH);
        auto failed_ns = stores.from.ns(failed);
        auto erased_ns = stores.from.ns(erased);
        REQUIRE(failed_ns.has_value());
        REQUIRE(erased_ns.has_value());
        REQUIRE(stores.from.fail(*failed_ns, scope, 6).has_value());
        REQUIRE(stores.from.erase(*erased_ns, scope, view_of("a"), view_of("b"))
                    .has_value());
        close(stores.from);
        close(stores.into);
        CHECK(shown(stores.from, erased, FILE_PATH) == "1/0:");
        stores.check_clash();
        copy_clashes(stores.from, stores.into, 4);
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, params, FILE_PATH) == "1/9:a=1;");
        CHECK(shown(stores.into, failed, FILE_PATH) == "2/6:");
        CHECK(shown(stores.into, dropped, FILE_PATH) == "0/0:");
        CHECK(shown(stores.into, erased, FILE_PATH) == "1/0:");
        auto snapshot = stores.into.snapshot();
        REQUIRE(snapshot.has_value());
        auto ns = stores.into.ns(params);
        REQUIRE(ns.has_value());
        const CopyInfo info = snapshot->copy_info(*ns, scope);
        REQUIRE(info.sources.size() == 1);
        CHECK(info.sources[0].mtime == 8);
    }

    TEST_CASE("the stamp of a copied scope is the one of the source") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.idx.test.stamp");
        publish_rows(
            stores.into, spec, FILE_PATH,
            dstd::Vector<Row>{{"a", "1"}, {internal::STAMP_KEY, "old"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "2"}});
        close(stores.from);
        close(stores.into);
        stores.check_clash();
        copy_clashes(stores.from, stores.into, 1);
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=2;");
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=2;");
    }

    TEST_CASE("a scope that changed since the look stops the whole copy") {
        Pair stores;
        const NamespaceSpec one = spec_of("dftu.test.one");
        const NamespaceSpec two = spec_of("dftu.test.two");
        for (const NamespaceSpec* spec : {&one, &two}) {
            publish_rows(stores.into, *spec, FILE_PATH,
                         dstd::Vector<Row>{{"a", "old"}});
            publish_rows(stores.from, *spec, FILE_PATH,
                         dstd::Vector<Row>{{"a", "new"}});
        }
        REQUIRE(stores.from.refresh().has_value());
        auto taken = stores.from.snapshot();
        auto seen = stores.into.snapshot();
        REQUIRE(taken.has_value());
        REQUIRE(seen.has_value());
        auto clashes = internal::clashing_scopes(*taken, *seen);
        REQUIRE(clashes.has_value());
        REQUIRE(clashes->size() == 2);
        publish_rows(stores.into, two, FILE_PATH,
                     dstd::Vector<Row>{{"a", "newest"}});
        auto refused =
            run(internal::copy_scopes(stores.into, *taken, *seen,
                                      dstd::Span<const internal::ScopeCopy>(
                                          clashes->data(), clashes->size())));
        REQUIRE_FALSE(refused.has_value());
        CHECK(internal::is_conflict(refused.error()));
        CHECK(shown(stores.into, one, FILE_PATH) == "1/0:a=old;");
        CHECK(shown(stores.into, two, FILE_PATH) == "1/0:a=newest;");
        // A copy left building would refuse a plain batch.
        auto ns = stores.into.ns(one);
        REQUIRE(ns.has_value());
        const dstd::Vector<SourceStat> sources{SourceStat{1, 2, 3}};
        auto batch =
            stores.into.batch(*ns, ScopeKey::file(FILE_PATH), 0, &sources);
        batch.put(view_of("b"), view_of("plain"));
        REQUIRE(run(stores.into.commit(std::move(batch))).has_value());
        close(stores.into);
        CHECK(shown(stores.into, one, FILE_PATH) == "1/0:a=old;b=plain;");
    }

    TEST_CASE("a copied scope larger than one batch keeps every row") {
        Pair stores;
        const NamespaceSpec spec = spec_of("dftu.test.large");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}});
        dstd::Vector<dstd::String> keys;
        dstd::Vector<dstd::String> values;
        for (int i = 0; i < 400; ++i) {
            keys.push_back(dstd::fmt<"key{:04}">(i));
            values.emplace_back(100000, static_cast<char>('a' + i % 26));
        }
        dstd::Vector<Row> rows;
        for (std::size_t i = 0; i < keys.size(); ++i)
            rows.push_back({keys[i], values[i]});
        publish_rows(stores.from, spec, FILE_PATH, rows);
        const dstd::String want = shown(stores.from, spec, FILE_PATH);
        copy_clashes(stores.from, stores.into, 1);
        REQUIRE(stores.adopt().has_value());
        CHECK((shown(stores.into, spec, FILE_PATH) == want));
    }

    TEST_CASE("a settled scope passes the move and no other scope does") {
        Pair stores;
        const NamespaceSpec one = spec_of("dftu.test.one");
        const NamespaceSpec two = spec_of("dftu.test.two");
        for (const NamespaceSpec* spec : {&one, &two}) {
            publish_rows(stores.into, *spec, FILE_PATH,
                         dstd::Vector<Row>{{"a", "old"}});
            publish_rows(stores.from, *spec, FILE_PATH,
                         dstd::Vector<Row>{{"a", "new"}});
        }
        close(stores.from);
        auto taken = stores.from.snapshot();
        auto seen = stores.into.snapshot();
        REQUIRE(taken.has_value());
        REQUIRE(seen.has_value());
        // The rows given take the place of those of the source.
        const dstd::Vector<internal::ScopeRow> rows{{"a", "joined"}};
        dstd::Vector<internal::ScopeCopy> settled{
            {one, ScopeKey::file(FILE_PATH), false, &rows}};
        REQUIRE(run(internal::copy_scopes(stores.into, *taken, *seen, settled))
                    .has_value());
        CHECK(shown(stores.into, one, FILE_PATH) == "1/0:a=joined;");
        auto refused =
            internal::adopt_retire(stores.from_dir, stores.into_dir, settled);
        REQUIRE_FALSE(refused.has_value());
        CHECK(internal::is_scope_clash(refused.error()));
        CHECK(refused.error().message().find("dftu.test.two") !=
              dstd::StringView::npos);

        // A list alone settles nothing: the copy of the target must be newer.
        dstd::Vector<internal::ScopeCopy> listed = settled;
        listed.push_back({two, ScopeKey::file(FILE_PATH), false});
        refused =
            internal::adopt_retire(stores.from_dir, stores.into_dir, listed);
        REQUIRE_FALSE(refused.has_value());
        CHECK(internal::is_scope_clash(refused.error()));

        REQUIRE(stores.into.refresh().has_value());
        seen = stores.into.snapshot();
        REQUIRE(seen.has_value());
        REQUIRE(run(internal::copy_scopes(
                        stores.into, *taken, *seen,
                        dstd::Span<const internal::ScopeCopy>(&listed[1], 1)))
                    .has_value());
        // A later write to a listed scope is newer than the source too.
        publish_rows(stores.into, one, FILE_PATH,
                     dstd::Vector<Row>{{"a", "later"}});
        REQUIRE(internal::adopt_retire(stores.from_dir, stores.into_dir, listed)
                    .has_value());
        CHECK(shown(stores.into, one, FILE_PATH) == "1/0:a=later;");
        CHECK(shown(stores.into, two, FILE_PATH) == "1/0:a=new;");
    }

    TEST_CASE("a failed copy over older rows of a shared scope settles") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.idx.test.failed");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"k", "two"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"k", "one"}});
        auto ns = stores.from.ns(spec);
        REQUIRE(ns.has_value());
        REQUIRE(
            stores.from.fail(*ns, ScopeKey::file(FILE_PATH), 6).has_value());
        close(stores.from);
        merge_settled(stores.from, stores.into, stores.from_dir,
                      stores.into_dir);
        CHECK(shown(stores.into, spec, FILE_PATH) == "2/6:");
    }

    TEST_CASE("a stamp that only an older copy of the source holds settles") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.idx.test.stamp");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "old"}});
        publish_rows(
            stores.from, spec, FILE_PATH,
            dstd::Vector<Row>{{"a", "1"}, {internal::STAMP_KEY, "v1"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"b", "2"}});
        close(stores.from);
        merge_settled(stores.from, stores.into, stores.from_dir,
                      stores.into_dir);
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;b=2;");
    }

    TEST_CASE("the keys of two builds of an index scope do not mix") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.idx.test.build");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"b", "2"}});
        publish_rows(stores.from, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}, {"c", "2"}});
        close(stores.from);
        auto refused = internal::adopt_retire(stores.from_dir, stores.into_dir);
        REQUIRE_FALSE(refused.has_value());
        CHECK(internal::is_scope_clash(refused.error()));
        merge_settled(stores.from, stores.into, stores.from_dir,
                      stores.into_dir);
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;c=2;");
    }

    TEST_CASE("a copy that was never published is no clash") {
        Pair stores;
        const NamespaceSpec spec = shared_spec("dftu.test.abandoned");
        publish_rows(stores.into, spec, FILE_PATH,
                     dstd::Vector<Row>{{"a", "1"}});
        publish_rows(stores.from, spec, "/traces/b.pfw",
                     dstd::Vector<Row>{{"b", "2"}});
        auto ns = stores.from.ns(spec);
        REQUIRE(ns.has_value());
        const std::uint64_t build = Store::new_build();
        auto batch =
            stores.from.building_batch(*ns, ScopeKey::file(FILE_PATH), build);
        batch.put(view_of("a"), view_of("lost"));
        REQUIRE(run(stores.from.commit(std::move(batch))).has_value());
        stores.from.abandon(build);
        close(stores.from);
        REQUIRE(stores.adopt().has_value());
        CHECK(shown(stores.into, spec, FILE_PATH) == "1/0:a=1;");
        CHECK(shown(stores.into, spec, "/traces/b.pfw") == "1/0:b=2;");
    }
}
