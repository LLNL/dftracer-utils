// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/io_fault.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <store/test_support.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr std::uint32_t EXTENT = 4096;
constexpr std::size_t BIG_VALUE = engine::BIG_VALUE_BYTES + 4096;

/// Records only when a flush or a close asks for one.
engine::WriterOptions quiet_options() {
    engine::WriterOptions options;
    options.extent_size = EXTENT;
    options.commit_bytes = std::uint64_t{1} << 40;
    options.commit_interval = std::chrono::hours(1);
    return options;
}

dstd::Expected<void, dstd::Error> commit_all(engine::Writer& writer,
                                             dstd::Vector<Batch>& group) {
    const dstd::Span<Batch> batches(group.data(), group.size());
    auto done = writer.commit_group(batches);
    while (!done && is_busy(done.error())) {
        dftu_utils_test::ok(store_runtime().submit(writer.space()).get());
        done = writer.commit_group(batches);
    }
    return done;
}

/// Two namespaces of one writer and one scope in each.
struct TwoSpaces {
    explicit TwoSpaces(engine::Writer& to, bool durable = false) : writer(to) {
        if (durable) second = durable_spec("dftu.test.second");
        first_id = require_ns(writer, first);
        second_id = require_ns(writer, second);
    }

    Batch batch(engine::NamespaceId id, dstd::StringView value,
                std::uint64_t params = 0) {
        Batch made = writer.batch(id, scope, params);
        put_text(made, "k", value);
        return made;
    }
    /// A group that puts `value` at "k" in both namespaces.
    dstd::Vector<Batch> group(dstd::StringView value) {
        dstd::Vector<Batch> out;
        out.push_back(batch(first_id, value));
        out.push_back(batch(second_id, value));
        return out;
    }

    engine::Writer& writer;
    NamespaceSpec first = put_spec("dftu.test.first");
    NamespaceSpec second = put_spec("dftu.test.second");
    engine::NamespaceId first_id;
    engine::NamespaceId second_id;
    ScopeKey scope = file_scope("/data/group.dft");
};

/// The value of "k", or "-" when a reader sees none.
dstd::String seen(const engine::Snapshot& snapshot, const NamespaceSpec& spec,
                  const ScopeKey& scope) {
    auto found = snapshot.get(spec, scope, view_of(dstd::StringView("k")));
    REQUIRE(found.has_value());
    return found->has_value() ? to_std((*found)->bytes()) : dstd::String("-");
}

/// What a reader that opens the store now sees at "k" in both namespaces.
void check_both(dstd::PathView root, const TwoSpaces& spaces,
                dstd::StringView expected) {
    const auto snapshot = open_snapshot(root);
    CHECK(seen(*snapshot, spaces.first, spaces.scope) == expected);
    CHECK(seen(*snapshot, spaces.second, spaces.scope) == expected);
}

}  // namespace

TEST_CASE("a group of three namespaces is one record") {
    dftu_utils_test::ScopedTestDir dir("store_group_record");
    auto writer = make_writer(dir, quiet_options());
    const ScopeKey scope = file_scope("/data/record.dft");
    const NamespaceSpec specs[] = {put_spec("dftu.test.a"),
                                   put_spec("dftu.test.b"),
                                   fold_spec("dftu.test.c", FoldKind::SumI64)};
    dstd::Vector<Batch> group;
    for (const NamespaceSpec& spec : specs) {
        Batch batch = writer->batch(require_ns(*writer, spec), scope, 0);
        if (spec.fold == FoldKind::None) {
            put_text(batch, "k", spec.name);
        } else {
            fold_text(batch, "k", i64_bytes(7));
        }
        group.push_back(std::move(batch));
    }
    const std::uint64_t before = writer->committed_records();
    REQUIRE(commit_all(*writer, group).has_value());
    CHECK(writer->committed_records() == before);
    flush_ok(*writer);
    CHECK(writer->committed_records() == before + 1);
    {
        const auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, specs[0], scope, "k", specs[0].name);
        check_text(*snapshot, specs[1], scope, "k", specs[1].name);
        check_text(*snapshot, specs[2], scope, "k", i64_bytes(7));
    }
    close_ok(*writer);
    const auto closed = open_snapshot(dir.path());
    check_text(*closed, specs[0], scope, "k", specs[0].name);
    check_text(*closed, specs[2], scope, "k", i64_bytes(7));
}

TEST_CASE("a reader never sees a part of a group while others commit") {
    dftu_utils_test::ScopedTestDir dir("store_group_race");
    engine::WriterOptions options;
    options.extent_size = EXTENT;
    options.commit_bytes = 1024;
    options.commit_interval = std::chrono::milliseconds(1);
    auto writer = make_writer(dir, options);
    TwoSpaces spaces(*writer);
    constexpr int ROUNDS = 300;
    std::atomic<bool> stop{false};
    std::atomic<int> failures{0};
    // Other batches fill the extents of both namespaces, so an extent of one
    // closes at any point of a group.
    dstd::Thread filler([&] {
        const ScopeKey other = file_scope("/data/filler.dft");
        for (int i = 0; !stop.load(std::memory_order_acquire); ++i) {
            const engine::NamespaceId id =
                i % 3 == 0 ? spaces.second_id : spaces.first_id;
            Batch batch = writer->batch(id, other, 0);
            const dstd::String key = dstd::fmt<"f{}">(i);
            batch.put(view_of(key), view_of(padded("f", 700)));
            auto done = writer->commit(std::move(batch));
            if (!done && !is_busy(done.error())) failures.fetch_add(1);
            std::this_thread::yield();
        }
    });
    dstd::Thread committer([&] {
        for (int i = 0; i < ROUNDS; ++i) {
            const dstd::String value = dstd::fmt<"{}">(i);
            dstd::Vector<Batch> group = spaces.group(value);
            if (!commit_all(*writer, group)) failures.fetch_add(1);
        }
        stop.store(true, std::memory_order_release);
    });
    int looks = 0;
    int torn = 0;
    while (!stop.load(std::memory_order_acquire)) {
        const auto snapshot = open_snapshot(dir.path());
        ++looks;
        if (seen(*snapshot, spaces.first, spaces.scope) !=
            seen(*snapshot, spaces.second, spaces.scope)) {
            ++torn;
        }
    }
    committer.join();
    filler.join();
    CHECK(looks > 0);
    CHECK(torn == 0);
    CHECK(failures.load() == 0);
    flush_ok(*writer);
    check_both(dir.path(), spaces, dstd::fmt<"{}">(ROUNDS - 1));
    close_ok(*writer);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

std::atomic<void*> g_between{nullptr};

struct Between {
    engine::Writer& writer;
    TwoSpaces& spaces;
    bool committed = false;
};

/// Commits a group of its own from another thread, once.
void commit_between() {
    auto* const between = static_cast<Between*>(g_between.exchange(nullptr));
    if (between == nullptr) return;
    dstd::Thread other([between] {
        dstd::Vector<Batch> group = between->spaces.group("other");
        between->committed = commit_all(between->writer, group).has_value();
    });
    other.join();
}

}  // namespace

TEST_CASE("no other commit gets an order number inside a group") {
    dftu_utils_test::ScopedTestDir dir("store_group_ordinals");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    dstd::Vector<Batch> before = spaces.group("before");
    REQUIRE(commit_all(*writer, before).has_value());
    Between between{*writer, spaces};
    g_between.store(&between);
    engine::g_member_ordinal_probe.store(&commit_between);
    dstd::Vector<Batch> group = spaces.group("group");
    const bool committed = commit_all(*writer, group).has_value();
    engine::g_member_ordinal_probe.store(nullptr);
    REQUIRE(committed);
    REQUIRE(between.committed);
    flush_ok(*writer);
    // The other group took its numbers after all of this one.
    check_both(dir.path(), spaces, "other");
    close_ok(*writer);
}
#endif

TEST_CASE("a refused batch refuses its group and changes no copy") {
    dftu_utils_test::ScopedTestDir dir("store_group_refused");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    const auto refused = [&](dstd::Vector<Batch>& group) {
        const std::uint64_t live = engine::CommitterTestHook::live_batches();
        const std::size_t scopes = engine::WriterTestHook::scopes(*writer);
        auto done = commit_all(*writer, group);
        REQUIRE_FALSE(done.has_value());
        CHECK(done.error().is(dstd::Condition::InvalidArgument));
        CHECK(engine::WriterTestHook::scopes(*writer) == scopes);
        CHECK(engine::CommitterTestHook::live_batches() == live);
        flush_ok(*writer);
    };

    SUBCASE("the second joins a copy with other parameters") {
        commit_ok(*writer, spaces.batch(spaces.second_id, "old", 5));
        flush_ok(*writer);
        dstd::Vector<Batch> group;
        group.push_back(spaces.batch(spaces.first_id, "new", 1));
        group.push_back(spaces.batch(spaces.second_id, "new", 6));
        refused(group);
        const auto snapshot = open_snapshot(dir.path());
        CHECK(seen(*snapshot, spaces.first, spaces.scope) == "-");
        CHECK(seen(*snapshot, spaces.second, spaces.scope) == "old");
        // The refused group started no copy in the first namespace, so one
        // with other parameters may start it now.
        commit_ok(*writer, spaces.batch(spaces.first_id, "later", 2));
    }
    SUBCASE("two batches of one new copy have other parameters") {
        dstd::Vector<Batch> group;
        group.push_back(spaces.batch(spaces.first_id, "new", 1));
        group.push_back(spaces.batch(spaces.first_id, "new", 2));
        refused(group);
        check_both(dir.path(), spaces, "-");
    }
    SUBCASE("the second names a namespace that does not exist") {
        dstd::Vector<Batch> group;
        group.push_back(spaces.batch(spaces.first_id, "new"));
        group.push_back(spaces.batch(engine::NamespaceId{99}, "new"));
        refused(group);
        check_both(dir.path(), spaces, "-");
    }
    SUBCASE("the second holds a write error") {
        dstd::Vector<Batch> group = spaces.group("new");
        fold_text(group[1], "k", "not a fold");
        refused(group);
        check_both(dir.path(), spaces, "-");
    }
    SUBCASE("the second was made by another writer") {
        dftu_utils_test::ScopedTestDir other_dir("store_group_other");
        auto other = make_writer(other_dir, quiet_options());
        TwoSpaces elsewhere(*other);
        dstd::Vector<Batch> group;
        group.push_back(spaces.batch(spaces.first_id, "new"));
        group.push_back(elsewhere.batch(elsewhere.second_id, "new"));
        refused(group);
        check_both(dir.path(), spaces, "-");
        close_ok(*other);
    }
    SUBCASE("the scope of the second is being built") {
        Batch staged =
            writer->building_batch(spaces.second_id, spaces.scope, 3);
        put_text(staged, "k", "staged");
        commit_ok(*writer, std::move(staged));
        dstd::Vector<Batch> group = spaces.group("new");
        refused(group);
        check_both(dir.path(), spaces, "-");
    }
    SUBCASE("the group mixes a building and a plain batch") {
        dstd::Vector<Batch> group;
        group.push_back(spaces.batch(spaces.first_id, "new"));
        group.push_back(
            writer->building_batch(spaces.second_id, spaces.scope, 3));
        put_text(group[1], "k", "new");
        refused(group);
        check_both(dir.path(), spaces, "-");
    }
    SUBCASE("the second of two new scopes joins with other parameters") {
        const ScopeKey fresh = file_scope("/data/unseen.dft");
        dstd::Vector<Batch> group;
        for (const std::uint64_t params : {1U, 2U}) {
            group.push_back(writer->batch(spaces.first_id, fresh, params));
            put_text(group.back(), "k", "new");
        }
        refused(group);
        // The same scope in two namespaces is two copies of one scope.
        dstd::Vector<Batch> next;
        next.push_back(writer->batch(spaces.first_id, fresh, 1));
        next.push_back(writer->batch(spaces.second_id, fresh, 2));
        const std::size_t scopes = engine::WriterTestHook::scopes(*writer);
        for (Batch& batch : next) put_text(batch, "k", "next");
        REQUIRE(commit_all(*writer, next).has_value());
        CHECK(engine::WriterTestHook::scopes(*writer) == scopes + 1);
        flush_ok(*writer);
        const auto snapshot = open_snapshot(dir.path());
        CHECK(seen(*snapshot, spaces.first, fresh) == "next");
        CHECK(seen(*snapshot, spaces.second, fresh) == "next");
    }
    // The writer still works, and the next group is whole.
    close_ok(*writer);
}

TEST_CASE("a failed step of a group leaves the state before it") {
    // Each case fails one step for real or through the committer hook. A
    // reader that opens the store after it sees the first group and nothing of
    // the second.
    dftu_utils_test::ScopedTestDir dir("store_group_failure");
    engine::CommitterTestHook::reset();
    const std::uint64_t live = engine::CommitterTestHook::live_batches();
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer, true);
    dstd::Vector<Batch> before = spaces.group("before");
    REQUIRE(commit_all(*writer, before).has_value());
    flush_ok(*writer);
    check_both(dir.path(), spaces, "before");
    const auto stop_writes = [&] {
        engine::DataFileWriterTestHook::reopen_read_only(
            engine::WriterTestHook::file(*writer),
            dstd::String(writer->path()));
    };
    dstd::Vector<Batch> group = spaces.group("after");
    bool accepted = true;
    const auto check_failed = [&](dstd::Expected<void, dstd::Error> done) {
        REQUIRE_FALSE(done.has_value());
        CHECK(done.error().is(dstd::Condition::Io));
        check_both(dir.path(), spaces, "before");
        // The error stays: a later group is refused and shows nothing.
        dstd::Vector<Batch> late = spaces.group("late");
        CHECK_FALSE(commit_all(*writer, late).has_value());
        CHECK_FALSE(
            writer->erase(spaces.first_id, spaces.scope, {}, {}).has_value());
        CHECK_FALSE(writer->drop(spaces.first_id, spaces.scope).has_value());
        CHECK_FALSE(writer->fail(spaces.first_id, spaces.scope, 0).has_value());
        // With no accepted batch lost, a flush has nothing to report.
        CHECK(flush_writer(*writer).has_value() == !accepted);
        CHECK_FALSE(close_writer(*writer).has_value());
        check_both(dir.path(), spaces, "before");
        CHECK(engine::CommitterTestHook::live_batches() == live);
    };

    SUBCASE("the write of a big value") {
        put_text(group[1], "z", padded("z", BIG_VALUE));
        stop_writes();
        accepted = false;
        check_failed(commit_all(*writer, group));
    }
    SUBCASE("the write of a run, in the commit") {
        for (int i = 0; i < 64; ++i) {
            put_text(group[1], dstd::fmt<"r{}">(i), padded("r", 200));
        }
        stop_writes();
        auto done = commit_all(*writer, group);
        check_failed(done ? flush_writer(*writer) : done);
    }
    SUBCASE("the write of the extent") {
        REQUIRE(commit_all(*writer, group).has_value());
        stop_writes();
        check_failed(flush_writer(*writer));
    }
    SUBCASE("the sync before the record") {
        REQUIRE(commit_all(*writer, group).has_value());
        engine::CommitterTestHook::fail_next_sync(true);
        check_failed(flush_writer(*writer));
    }
    SUBCASE("the write of the record") {
        REQUIRE(commit_all(*writer, group).has_value());
        engine::CommitterTestHook::fail_next_record(true);
        check_failed(flush_writer(*writer));
    }
    engine::CommitterTestHook::reset();
}

TEST_CASE("a failed background write refuses every later change") {
    dftu_utils_test::ScopedTestDir dir("store_group_background");
    engine::CommitterTestHook::reset();
    const std::uint64_t live = engine::CommitterTestHook::live_batches();
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    dstd::Vector<Batch> before = spaces.group("before");
    REQUIRE(commit_all(*writer, before).has_value());
    flush_ok(*writer);
    engine::DataFileWriterTestHook::reopen_read_only(
        engine::WriterTestHook::file(*writer), dstd::String(writer->path()));
    // The second batch closes the extent of the first, whose write then fails
    // with nobody waiting for it.
    for (int i = 0; i < 2; ++i) {
        Batch batch =
            writer->batch(spaces.first_id, file_scope("/data/filler.dft"), 0);
        put_text(batch, dstd::fmt<"f{}">(i), padded("f", 3000));
        commit_ok(*writer, std::move(batch));
    }
    const auto deadline = dstd::steady_now() + std::chrono::seconds(20);
    while (writer->status().has_value() && dstd::steady_now() < deadline) {
        std::this_thread::yield();
    }
    CHECK_FALSE(writer->status().has_value());

    const std::size_t scopes = engine::WriterTestHook::scopes(*writer);
    const auto refused_group = [&] {
        dstd::Vector<Batch> group;
        for (const engine::NamespaceId id :
             {spaces.first_id, spaces.second_id}) {
            group.push_back(
                writer->batch(id, file_scope("/data/unseen.dft"), 0));
            put_text(group.back(), "k", "after");
        }
        auto done = commit_all(*writer, group);
        REQUIRE_FALSE(done.has_value());
        CHECK(done.error().is(dstd::Condition::Io));
        CHECK(engine::WriterTestHook::scopes(*writer) == scopes);
    };
    const auto refused_changes = [&] {
        auto erased = writer->erase(spaces.first_id, spaces.scope, {}, {});
        REQUIRE_FALSE(erased.has_value());
        CHECK(erased.error().is(dstd::Condition::Io));
        CHECK_FALSE(writer->drop(spaces.first_id, spaces.scope).has_value());
        CHECK_FALSE(writer->fail(spaces.first_id, spaces.scope, 0).has_value());
        CHECK_FALSE(
            writer->add_namespace(put_spec("dftu.test.late")).has_value());
    };
    SUBCASE("a group commit first") {
        refused_group();
        refused_changes();
    }
    SUBCASE("an erase first") {
        refused_changes();
        refused_group();
    }
    CHECK_FALSE(close_writer(*writer).has_value());
    check_both(dir.path(), spaces, "before");
    writer.reset();
    CHECK(engine::CommitterTestHook::live_batches() == live);
}

TEST_CASE("a kill at any write shows all of a group or nothing") {
    dftu_utils_test::ScopedTestDir dir("store_group_kill");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer, true);
    const dstd::Path path(writer->path());
    const dstd::Vector<std::uint8_t> start = read_file(path);
    engine::io_fault::start(engine::WriterTestHook::file(*writer).fd());
    constexpr int GROUPS = 4;
    for (int i = 0; i < GROUPS; ++i) {
        dstd::Vector<Batch> group = spaces.group(dstd::fmt<"{}">(i));
        // One group carries a big value and one is a run of its own.
        if (i == 1) put_text(group[0], "z", padded("z", BIG_VALUE));
        if (i == 2)
            put_text(group[1], "y", padded("y", std::size_t{2} * EXTENT));
        REQUIRE(commit_all(*writer, group).has_value());
        flush_ok(*writer);
    }
    const auto log = engine::io_fault::stop();
    const dstd::Vector<std::uint8_t> whole = read_file(path);
    close_ok(*writer);

    dstd::Vector<dstd::String> states;
    dstd::Vector<std::uint8_t> image = start;
    for (std::size_t killed = 0; killed <= log.size(); ++killed) {
        dftu_utils_test::ScopedTestDir reopened("store_group_kill_image");
        write_file(reopened.path() / path.view().filename(),
                   dstd::Span<const std::uint8_t>(image.data(), image.size()));
        // A new process opens the store: a writer first, then a reader.
        auto next = make_writer(reopened, quiet_options());
        close_ok(*next);
        const auto snapshot = open_snapshot(reopened.path());
        const dstd::String first = seen(*snapshot, spaces.first, spaces.scope);
        CHECK(first == seen(*snapshot, spaces.second, spaces.scope));
        if (states.empty() || states.back() != first) states.push_back(first);
        if (killed == log.size()) break;

        const engine::io_fault::Event& event = log[killed];
        if (event.type != engine::io_fault::Event::Type::Write) continue;
        const auto at = static_cast<std::size_t>(event.offset);
        const auto length = static_cast<std::size_t>(event.length);
        image.resize(std::max(image.size(), at + length));
        const std::uint8_t* from =
            event.bytes.empty() ? whole.data() + at : event.bytes.data();
        std::memcpy(image.data() + at, from, length);
    }
    CHECK(states == dstd::Vector<dstd::String>{"-", "0", "1", "2", "3"});
}

TEST_CASE("the batches of a group apply in their order") {
    dftu_utils_test::ScopedTestDir dir("store_group_order");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    dstd::Vector<Batch> group;
    group.push_back(spaces.batch(spaces.first_id, "one"));
    group.push_back(spaces.batch(spaces.second_id, "two"));
    group.push_back(writer->batch(spaces.first_id, spaces.scope, 0));
    group.push_back(spaces.batch(spaces.first_id, "two"));
    REQUIRE(commit_all(*writer, group).has_value());
    flush_ok(*writer);
    check_both(dir.path(), spaces, "two");
    // A group of nothing is no change and no error.
    dstd::Vector<Batch> none;
    CHECK(commit_all(*writer, none).has_value());
    none.push_back(writer->batch(spaces.first_id, spaces.scope, 0));
    const std::uint64_t records = writer->committed_records();
    CHECK(commit_all(*writer, none).has_value());
    flush_ok(*writer);
    CHECK(writer->committed_records() == records);
    close_ok(*writer);
}

TEST_CASE("a group larger than an extent or its slots is one record") {
    dftu_utils_test::ScopedTestDir dir("store_group_large");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    dstd::Vector<Batch> group;
    std::size_t rows = 0;
    SUBCASE("more bytes than an extent holds") {
        group = spaces.group("large");
        for (Batch& batch : group) {
            for (int i = 0; i < 40; ++i) {
                put_text(batch, dstd::fmt<"r{}">(i), padded("r", 300));
            }
        }
        rows = 41;
    }
    SUBCASE("more batches than an extent has slots") {
        constexpr int BATCHES = 0x8000;
        for (int i = 0; i < BATCHES; ++i) {
            Batch batch =
                writer->batch(i % 2 == 0 ? spaces.first_id : spaces.second_id,
                              spaces.scope, 0);
            put_text(batch, dstd::fmt<"r{}">(i / 2), "v");
            group.push_back(std::move(batch));
        }
        rows = BATCHES / 2;
    }
    const std::uint64_t records = writer->committed_records();
    REQUIRE(commit_all(*writer, group).has_value());
    flush_ok(*writer);
    CHECK(writer->committed_records() == records + 1);
    const auto snapshot = open_snapshot(dir.path());
    CHECK(scan_all(*snapshot, spaces.first, spaces.scope).size() == rows);
    CHECK(scan_all(*snapshot, spaces.second, spaces.scope).size() == rows);
    close_ok(*writer);
}

TEST_CASE("a building group stays hidden until its publish") {
    dftu_utils_test::ScopedTestDir dir("store_group_building");
    auto writer = make_writer(dir, quiet_options());
    TwoSpaces spaces(*writer);
    dstd::Vector<Batch> group;
    for (const engine::NamespaceId id : {spaces.first_id, spaces.second_id}) {
        group.push_back(writer->building_batch(id, spaces.scope, 3));
        put_text(group.back(), "k", "built");
    }
    REQUIRE(commit_all(*writer, group).has_value());
    flush_ok(*writer);
    check_both(dir.path(), spaces, "-");
    dstd::Vector<engine::CopyChange> changes(2);
    changes[0].namespace_id = spaces.first_id;
    changes[1].namespace_id = spaces.second_id;
    for (engine::CopyChange& change : changes) {
        change.scope = &spaces.scope;
        change.build = 3;
    }
    REQUIRE(writer
                ->apply(dstd::Span<const engine::CopyChange>(changes.data(),
                                                             changes.size()))
                .has_value());
    flush_ok(*writer);
    check_both(dir.path(), spaces, "built");
    close_ok(*writer);
}

TEST_CASE("a busy commit leaves its group whole") {
    dftu_utils_test::ScopedTestDir dir("store_group_busy");
    engine::WriterOptions options = quiet_options();
    options.extent_quota_bytes = 1024;
    auto writer = make_writer(dir, options);
    TwoSpaces spaces(*writer);
    Batch held = writer->batch(spaces.first_id, file_scope("/data/held"), 0);
    put_text(held, "k", padded("h", 900));
    commit_ok(*writer, std::move(held));
    dstd::Vector<Batch> group = spaces.group(padded("v", 600));
    auto done =
        writer->commit_group(dstd::Span<Batch>(group.data(), group.size()));
    REQUIRE_FALSE(done.has_value());
    REQUIRE(is_busy(done.error()));
    REQUIRE(commit_all(*writer, group).has_value());
    flush_ok(*writer);
    check_both(dir.path(), spaces, padded("v", 600));
    close_ok(*writer);
}

namespace {

/// Two namespaces of one store that hold "k" and "old" in one scope.
struct StorePair {
    explicit StorePair(dstd::StringView name) : dir(name) {
        dstd::Vector<Batch> group;
        for (const Namespace& ns : {first, second}) {
            group.push_back(store.batch(ns, scope));
            put_text(group.back(), "k", "before");
            put_text(group.back(), "old", "before");
        }
        REQUIRE(commit(group).has_value());
        REQUIRE(run(store.flush()).has_value());
    }

    dstd::Expected<void, dstd::Error> commit(dstd::Vector<Batch>& group) {
        return run(store.commit(dstd::Span<Batch>(group.data(), group.size())));
    }
    /// What a reader of its own sees at `key`, or "-".
    dstd::String at(const Namespace& ns, dstd::StringView key) {
        const auto snapshot = open_snapshot(dir.path());
        auto found = snapshot->get(ns.spec, scope, view_of(key));
        REQUIRE(found.has_value());
        return found->has_value() ? to_std((*found)->bytes())
                                  : dstd::String("-");
    }

    dftu_utils_test::ScopedTestDir dir;
    Store store = open_store(dir);
    Namespace first = register_ns(store, spec_of("dftu.test.first"));
    Namespace second = register_ns(store, spec_of("dftu.test.second"));
    ScopeKey scope = scope_of("/data/pair.dft");
};

}  // namespace

TEST_CASE("the erases and puts of a store group show together") {
    StorePair pair("store_group_erase");
    dstd::Vector<Batch> group;
    group.push_back(pair.store.batch(pair.first, pair.scope));
    group.push_back(pair.store.batch(pair.second, pair.scope));

    SUBCASE("one batch erases and the other puts") {
        group[0].erase(view_of(dstd::StringView("old")));
        put_text(group[1], "k", "after");
        REQUIRE(pair.commit(group).has_value());
        CHECK(pair.at(pair.first, "old") == "-");
        CHECK(pair.at(pair.first, "k") == "before");
        CHECK(pair.at(pair.second, "k") == "after");
    }
    SUBCASE("every batch only erases") {
        group[0].erase(view_of(dstd::StringView("old")));
        group[1].erase(view_of(dstd::StringView("k")));
        REQUIRE(pair.commit(group).has_value());
        CHECK(pair.at(pair.first, "old") == "-");
        CHECK(pair.at(pair.second, "k") == "-");
        CHECK(pair.at(pair.second, "old") == "before");
    }
    SUBCASE("a batch erases a key that an earlier one of the group put") {
        const ScopeKey fresh = scope_of("/data/fresh.dft");
        dstd::Vector<Batch> ordered;
        ordered.push_back(pair.store.batch(pair.first, fresh));
        put_text(ordered[0], "gone", "x");
        put_text(ordered[0], "stays", "x");
        ordered.push_back(pair.store.batch(pair.first, fresh));
        ordered[1].erase(view_of(dstd::StringView("gone")));
        REQUIRE(pair.commit(ordered).has_value());
        const auto snapshot = open_snapshot(pair.dir.path());
        check_missing(*snapshot, pair.first.spec, fresh, "gone");
        check_text(*snapshot, pair.first.spec, fresh, "stays", "x");
    }
    REQUIRE(run(pair.store.close()).has_value());
}

TEST_CASE("an erase of another writer's copy refuses the whole store group") {
    StorePair pair("store_group_foreign");
    // The next writer of the store holds no copy, so the current copies are
    // those of the closed file.
    REQUIRE(run(pair.store.close()).has_value());
    const Namespace first = register_ns(pair.store, spec_of("dftu.test.first"));
    const Namespace second =
        register_ns(pair.store, spec_of("dftu.test.second"));
    dstd::Vector<Batch> group;
    group.push_back(pair.store.batch(first, pair.scope));
    put_text(group[0], "k", "after");
    group.push_back(pair.store.batch(second, pair.scope));
    group[1].erase(view_of(dstd::StringView("old")));
    auto done = pair.commit(group);
    REQUIRE_FALSE(done.has_value());
    CHECK(done.error().is(dstd::Condition::Unsupported));
    REQUIRE(run(pair.store.flush()).has_value());
    CHECK(pair.at(first, "k") == "before");
    CHECK(pair.at(second, "old") == "before");
    REQUIRE(run(pair.store.close()).has_value());
}
