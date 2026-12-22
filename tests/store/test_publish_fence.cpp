// SPDX-License-Identifier: MIT
// Visibility changes from two store processes. Each process is a fork and
// exec of publish_fence_helper, so the two share no registry, writer or
// snapshot cache, only the directory.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/store_id.h>
#include <dftracer/utils/store/transaction.h>
#include <doctest/doctest.h>
#include <store/fence_process.h>
#include <sys/stat.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::store;
using dftu_fence_test::all_distinct;
using dftu_fence_test::condition_of;
using dftu_fence_test::gens_of;
using dftu_fence_test::Helper;
using dftu_fence_test::Info;
using dftu_fence_test::info_of;
using dftu_fence_test::value_of;

namespace {

/// How long an adopt is given before the test calls it hung.
constexpr int ADOPT_GUARD_MS = 30000;

constexpr int READY = static_cast<int>(ScopeState::Ready);
constexpr int ABSENT = static_cast<int>(ScopeState::Absent);
constexpr int FAILED = static_cast<int>(ScopeState::Failed);

dstd::ByteView view_of(dstd::StringView bytes) {
    return {bytes.data(), bytes.size()};
}

template <typename T>
coro::TaskResult<T> run(coro::CoroTask<T> task) {
    return default_runtime().submit(std::move(task)).get();
}

#if DFTRACER_UTILS_TEST_PROBES
/// The line a helper says when its command reaches `point`.
dstd::String at_line(internal::FencePoint point) {
    return dstd::fmt<"AT {}">(static_cast<int>(point));
}

/// Lines of several threads, whose order no test fixes, in sorted order.
dstd::Vector<dstd::String> sorted(dstd::Vector<dstd::String> lines) {
    std::sort(lines.begin(), lines.end());
    return lines;
}

/// The size of the summary file of the root `dir`, 0 when it has none.
std::uint64_t summary_size(const dstd::Path& dir) {
    const auto found =
        dstd::fs::stat((dir / store::engine::SUMMARY_FILE_NAME).view());
    return found ? found->size : 0;
}
#endif

const dstd::String STAMP_KEY(internal::STAMP_KEY);

Namespace make_ns(Store& store, dstd::StringView name) {
    NamespaceSpec spec;
    spec.name = dstd::String(name);
    spec.shared = true;
    auto made = store.ns(spec);
    REQUIRE(made.has_value());
    return *made;
}

/// One published copy of `scope` with `entries` (key, value), in a data file
/// of its own, so pack later merges the files.
using Entry = dstd::Pair<dstd::StringView, dstd::StringView>;

void publish_copy(Store& store, const Namespace& ns, const ScopeKey& scope,
                  dstd::Span<const Entry> entries, bool replaces_older) {
    const std::uint64_t build = Store::new_build();
    Batch batch = store.building_batch(ns, scope, build);
    for (const auto& [key, value] : entries) {
        batch.put(view_of(key), view_of(value));
    }
    REQUIRE(run(store.commit(std::move(batch))).has_value());
    const OwnedPublish target{Publish{&ns, &scope, 0, nullptr,
                                      Publish::Change::Ready, replaces_older},
                              build};
    REQUIRE(run(store.publish_owned(dstd::Span<const OwnedPublish>(&target, 1)))
                .has_value());
    REQUIRE(run(store.close()).has_value());
}

dstd::Optional<dstd::String> text_of(
    const dstd::Expected<dstd::Optional<Value>, dstd::Error>& found) {
    REQUIRE(found.has_value());
    if (!found->has_value()) return dstd::nullopt;
    const dstd::ByteView bytes = (*found)->bytes();
    return dstd::String(reinterpret_cast<const char*>(bytes.data()),
                        bytes.size());
}

/// The names in `dir`.
dstd::Vector<dstd::String> names_in(dstd::PathView dir) {
    auto opened = dstd::Dir::open(dir);
    REQUIRE(opened.has_value());
    auto listing = opened->entries();
    REQUIRE(listing.has_value());
    dstd::Vector<dstd::String> names;
    for (const dstd::DirEntry& entry : *listing) {
        names.push_back(dstd::String(entry.name));
    }
    return names;
}

#if DFTRACER_UTILS_TEST_PROBES
/// The change count in the publish lock of the root `dir`.
std::uint64_t change_count(const dstd::Path& dir) {
    auto opened = dstd::File::open(dir / dstd::StringView(".publish.lock"),
                                   dstd::OpenOptions{});
    REQUIRE(opened.has_value());
    std::uint64_t count = 0;
    auto read = opened->read_at(
        0, dstd::Span<std::uint8_t>(reinterpret_cast<std::uint8_t*>(&count),
                                    sizeof(count)));
    REQUIRE(read.has_value());
    return *read == sizeof(count) ? count : 0;
}

/// True when another open file holds the publish lock of the root `dir`;
/// this process takes it for a moment when it is free.
bool fence_busy(const dstd::Path& dir) {
    auto opened = dstd::File::open(dir / dstd::StringView(".publish.lock"),
                                   dstd::OpenOptions{});
    REQUIRE(opened.has_value());
    auto took = opened->try_lock();
    REQUIRE(took.has_value());
    return !*took;
}

/// A probe that stops the first fence hold after `pause_next` is set until
/// `release`, and notes a wait on the process-local fence.
struct AliasProbe {
    std::mutex mutex;
    std::condition_variable changed;
    std::atomic<bool> pause_next{false};
    bool held = false;
    bool waited = false;
    bool released = false;
};

AliasProbe& alias_probe() {
    static AliasProbe probe;
    return probe;
}

void on_alias_point(internal::FencePoint point) {
    AliasProbe& probe = alias_probe();
    if (point == internal::FencePoint::LocalWait) {
        std::lock_guard<std::mutex> lock(probe.mutex);
        probe.waited = true;
        probe.changed.notify_all();
        return;
    }
    if (point != internal::FencePoint::Held) return;
    bool expected = true;
    if (!probe.pause_next.compare_exchange_strong(expected, false)) return;
    std::unique_lock<std::mutex> lock(probe.mutex);
    probe.held = true;
    probe.changed.notify_all();
    probe.changed.wait(lock, [&] { return probe.released; });
}

/// Stops the first pass of one point until release, when the points that
/// the same thread passed just before are `after`, most recent first. The
/// steps of one task run on one thread between two waits, so this tells a
/// flush that wrote its own record from one whose record task came first.
struct PointPause {
    std::mutex mutex;
    std::condition_variable changed;
    int point = -1;
    dstd::Vector<int> after;
    bool stopped = false;
    bool released = false;
    int seen[64] = {};
};

PointPause& point_pause() {
    static PointPause pause;
    return pause;
}

/// The last two points this thread passed, the most recent first.
thread_local int t_last[2] = {-1, -1};

void on_point_pause(internal::FencePoint point) {
    PointPause& pause = point_pause();
    const int at = static_cast<int>(point);
    const int last[2] = {t_last[0], t_last[1]};
    t_last[1] = t_last[0];
    t_last[0] = at;
    std::unique_lock<std::mutex> lock(pause.mutex);
    ++pause.seen[at];
    pause.changed.notify_all();
    if (pause.point != at) return;
    for (std::size_t i = 0; i < pause.after.size(); ++i) {
        if (i >= 2 || last[i] != pause.after[i]) return;
    }
    pause.point = -1;
    pause.stopped = true;
    pause.changed.notify_all();
    pause.changed.wait(lock, [&] { return pause.released; });
}

void arm_pause(internal::FencePoint point,
               dstd::Span<const internal::FencePoint> after = {}) {
    PointPause& pause = point_pause();
    {
        std::lock_guard<std::mutex> lock(pause.mutex);
        pause.point = static_cast<int>(point);
        pause.after.clear();
        for (const internal::FencePoint before : after) {
            pause.after.push_back(static_cast<int>(before));
        }
        pause.stopped = false;
        pause.released = false;
        for (int& count : pause.seen) count = 0;
    }
    internal::set_fence_probe(&on_point_pause);
}

bool wait_seen(internal::FencePoint point, int times = 1) {
    PointPause& pause = point_pause();
    std::unique_lock<std::mutex> lock(pause.mutex);
    return pause.changed.wait_for(lock, std::chrono::seconds(60), [&] {
        return pause.seen[static_cast<int>(point)] >= times;
    });
}

void release_pause() {
    PointPause& pause = point_pause();
    {
        std::lock_guard<std::mutex> lock(pause.mutex);
        pause.point = -1;
        pause.released = true;
    }
    pause.changed.notify_all();
}

/// Waits until the armed pause stopped a step.
bool wait_stopped() {
    PointPause& pause = point_pause();
    std::unique_lock<std::mutex> lock(pause.mutex);
    return pause.changed.wait_for(lock, std::chrono::seconds(60),
                                  [&] { return pause.stopped; });
}

/// Set to fail the record of the next fence hold.
std::atomic<bool>& teardown_armed() {
    static std::atomic<bool> armed{false};
    return armed;
}

void on_teardown_point(internal::FencePoint point) {
    if (point == internal::FencePoint::Held &&
        teardown_armed().exchange(false)) {
        engine::CommitterTestHook::fail_next_record(true);
    }
    on_point_pause(point);
}

/// Set to let the fence work again once the next close settles.
std::atomic<bool>& identity_clear() {
    static std::atomic<bool> armed{false};
    return armed;
}

void on_identity_point(internal::FencePoint point) {
    if (point == internal::FencePoint::CloseSettled &&
        identity_clear().exchange(false)) {
        internal::set_lock_errno(0);
    }
    on_point_pause(point);
}

/// Set to fail every floor read from the next floor check on.
std::atomic<bool>& floors_fault() {
    static std::atomic<bool> armed{false};
    return armed;
}

void on_floors_point(internal::FencePoint point) {
    on_point_pause(point);
    if (point == internal::FencePoint::FloorsChecked &&
        floors_fault().exchange(false)) {
        internal::fail_floor_reads(true);
    }
}

/// The name of the container of a removal of `tree` in `dir`, if any.
dstd::Optional<dstd::String> container_in(const dstd::Path& dir,
                                          dstd::StringView tree) {
    for (const dstd::String& name : names_in(dir)) {
        const auto removed = internal::removed_tree_name(name);
        if (removed && *removed == tree) return name;
    }
    return dstd::nullopt;
}

/// The name of a stage of a removal of `tree` in `dir`, if any.
dstd::Optional<dstd::String> stage_in(const dstd::Path& dir,
                                      dstd::StringView tree) {
    const dstd::String prefix = dstd::fmt<".{}.stage.">(tree);
    for (const dstd::String& name : names_in(dir)) {
        if (name.starts_with(prefix)) return name;
    }
    return dstd::nullopt;
}

/// A plain folder of a tree removal becomes a store whose fence another
/// process holds while the delete stops at `point` in that folder: none of
/// the store's files go and a later sweep removes the box.
void late_root_at(dstd::StringView point, dstd::StringView test_dir) {
    dftu_utils_test::ScopedTestDir root(test_dir);
    const dstd::Path tree = root.file("shard");
    root.create_file("shard/sub/plain", "x");
    // The delete is in the box, then the tree, then the folder sub.
    Helper remover(root.file("remover"));
    remover.send(dstd::fmt<"pause {}#3 removetree {}">(point, tree.str()));
    REQUIRE(remover.reply() == "PAUSED");
    const auto box = container_in(root.path(), "shard");
    REQUIRE(box.has_value());
    const dstd::Path late = root.path() / dstd::StringView(*box) /
                            dstd::StringView("tree") / dstd::StringView("sub");
    Helper holder(late);
    holder.ok("put shared /s a 1");
    holder.send("pause held put shared /s b 2");
    REQUIRE(holder.reply() == "PAUSED");
    remover.send("GO");
    const auto stopped = remover.line_within(ADOPT_GUARD_MS);
    REQUIRE(stopped.has_value());
    INFO(*stopped);
    CHECK(stopped->starts_with("ERR"));
    CHECK(stopped->find("stays for a later sweep") != dstd::String::npos);
    for (const dstd::StringView file :
         {store::detail::STORE_ID_FILE,
          dstd::StringView(
              common::constants::store::STORE_PUBLISH_LOCK_NAME)}) {
        INFO(file);
        CHECK(dstd::fs::exists((late / file).view()).value_or(false));
    }
    holder.send("GO");
    CHECK(holder.reply() == "OK");
    CHECK(value_of(holder, "shared", "/s", "a") == "1");
    CHECK(value_of(holder, "shared", "/s", "b") == "2");
    Helper sweeper(root.file("sweeper"));
    CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
    CHECK_FALSE(container_in(root.path(), "shard").has_value());
}

/// Sets STORE_SINGLE_WRITER_ENV while it lives, for the helpers made then.
struct SingleWriter {
    explicit SingleWriter(bool on) : on_(on) {
        if (on_) {
            ::setenv(common::constants::store::STORE_SINGLE_WRITER_ENV, "1", 1);
        }
    }
    SingleWriter(const SingleWriter&) = delete;
    SingleWriter& operator=(const SingleWriter&) = delete;
    ~SingleWriter() {
        if (on_) ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
    }

   private:
    bool on_;
};

/// A tree removal whose rmdir of a retired root fails reads the root again
/// and takes none of its locks again: it ends, with no new publish lock.
void held_root_second_round(bool single, dstd::StringView test_dir) {
    const SingleWriter mode(single);
    dftu_utils_test::ScopedTestDir root(test_dir);
    const dstd::Path tree = root.file("shard");
    {
        Helper s(tree / dstd::StringView("sub"));
        s.ok("put shared /s a 1");
        s.ok("close");
    }
    // The delete read the box, the tree and the root sub.
    Helper remover(root.file("remover"));
    remover.send(dstd::fmt<"pause deleteread#3 removetree {}">(tree.str()));
    REQUIRE(remover.reply() == "PAUSED");
    const auto box = container_in(root.path(), "shard");
    REQUIRE(box.has_value());
    const dstd::Path sub = root.path() / dstd::StringView(*box) /
                           dstd::StringView("tree") / dstd::StringView("sub");
    // An entry the read did not see makes the rmdir of sub fail.
    root.create_file(dstd::fmt<"{}/tree/sub/late">(dstd::StringView(*box)),
                     "x");
    remover.send("pause deleteread pid");
    (void)remover.reply();
    remover.send("GO");
    const auto again = remover.line_within(ADOPT_GUARD_MS);
    REQUIRE(again.has_value());
    REQUIRE(*again == "PAUSED");
    CHECK_FALSE(
        dstd::fs::exists(
            (sub / common::constants::store::STORE_PUBLISH_LOCK_NAME).view())
            .value_or(true));
    remover.send("GO");
    CHECK(remover.line_within(ADOPT_GUARD_MS) == "OK");
    CHECK_FALSE(container_in(root.path(), "shard").has_value());
}

/// The operations that retire a root into a removal box of their own.
enum class Retirer { Adopt, Replace, Remove };

/// Two stores, "dst" and "src", with no scope in common.
void two_roots(dftu_utils_test::ScopedTestDir& root) {
    {
        Helper d(root.file("dst"));
        d.ok("put raw /a k old");
        d.ok("close");
    }
    {
        Helper n(root.file("src"));
        n.ok("put raw /b k new");
        n.ok("close");
    }
}

/// The command by which `op` retires "dst", with `point` paused when given.
dstd::String retire_command(dftu_utils_test::ScopedTestDir& root, Retirer op,
                            dstd::StringView point) {
    const dstd::Path dst = root.file("dst");
    const dstd::Path src = root.file("src");
    dstd::String command =
        op == Retirer::Adopt
            ? dstd::fmt<"adoptretire {} {}">(dst.str(), src.str())
        : op == Retirer::Replace
            ? dstd::fmt<"replace {} {}">(src.str(), dst.str())
            : dstd::fmt<"removeroot {}">(dst.str());
    if (point.empty()) return command;
    return dstd::fmt<"pause {} {}">(point, command);
}

/// A replace or a removal of "dst" whose delete meets a store inside the
/// retired root with its fence held stops there: the box stays with that
/// store, and a later sweep of "dst" removes it once the fence is free.
void busy_stop_leaves_box(Retirer op, dstd::StringView test_dir) {
    dftu_utils_test::ScopedTestDir root(test_dir);
    two_roots(root);
    const dstd::Path dst = root.file("dst");
    Helper holder(dst / dstd::StringView("child"));
    holder.ok("put shared /s a 1");
    holder.send("pause held put shared /s b 2");
    REQUIRE(holder.reply() == "PAUSED");
    Helper retirer(root.file("retirer"));
    retirer.send(retire_command(root, op, ""));
    const auto done = retirer.line_within(ADOPT_GUARD_MS);
    REQUIRE(done.has_value());
    CHECK(*done == (op == Retirer::Remove ? "OK removed" : "OK"));
    const auto box = container_in(root.path(), "dst");
    REQUIRE(box.has_value());
    const dstd::Path kept = root.path() / dstd::StringView(*box) /
                            dstd::StringView("tree") /
                            dstd::StringView("child");
    CHECK(dstd::fs::exists(
              (kept / common::constants::store::STORE_PUBLISH_LOCK_NAME).view())
              .value_or(false));
    holder.send("GO");
    CHECK(holder.reply() == "OK");
    {
        // The store moved with the old root and lost nothing.
        Helper reader(kept);
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }
    Helper sweeper(root.file("sweeper"));
    CHECK(sweeper.call(dstd::fmt<"sweep {}">(dst.str())) == "OK");
    CHECK_FALSE(container_in(root.path(), "dst").has_value());
    if (op == Retirer::Replace) {
        Helper reader(dst);
        CHECK(value_of(reader, "raw", "/b", "k") == "new");
    }
}

/// An operation that retires "dst" stops at `point` with its box made: a
/// sweep leaves the box, whose claim the operation holds, and the
/// operation then removes it.
void live_box_kept(Retirer op, dstd::StringView point,
                   dstd::StringView test_dir) {
    dftu_utils_test::ScopedTestDir root(test_dir);
    two_roots(root);
    Helper retirer(root.file("retirer"));
    retirer.send(retire_command(root, op, point));
    REQUIRE(retirer.reply() == "PAUSED");
    const auto box = container_in(root.path(), "dst");
    REQUIRE(box.has_value());
    const dstd::Path tree =
        root.path() / dstd::StringView(*box) / dstd::StringView("tree");
    const bool moved = op != Retirer::Adopt;
    CHECK(dstd::fs::exists(tree.view()).value_or(false) == moved);
    Helper sweeper(root.file("sweeper"));
    CHECK(sweeper.call(dstd::fmt<"sweep {}">(root.file("dst").str())) == "OK");
    CHECK(container_in(root.path(), "dst") == box);
    CHECK(dstd::fs::exists(tree.view()).value_or(false) == moved);
    retirer.send("GO");
    const auto done = retirer.line_within(ADOPT_GUARD_MS);
    REQUIRE(done.has_value());
    CHECK(*done == (op == Retirer::Remove ? "OK removed" : "OK"));
    CHECK_FALSE(container_in(root.path(), "dst").has_value());
}

/// The retired root "dst" in its removal box.
dstd::Path retired_root(dftu_utils_test::ScopedTestDir& root) {
    const auto box = container_in(root.path(), "dst");
    REQUIRE(box.has_value());
    return root.path() / dstd::StringView(*box) / dstd::StringView("tree");
}

/// An operation that retires "dst" stops after the first clear of the
/// retired root in its box. Another process that opens that root waits for
/// the root lock of the delete, then has a store of its own.
void opener_kept_out(Retirer op, dstd::StringView test_dir) {
    dftu_utils_test::ScopedTestDir root(test_dir);
    two_roots(root);
    Helper retirer(root.file("retirer"));
    retirer.send(retire_command(root, op, "deletecleared"));
    REQUIRE(retirer.reply() == "PAUSED");
    const dstd::Path tree = retired_root(root);
    Helper opener(root.file("opener"));
    opener.send(dstd::fmt<"report contended open {}">(tree.str()));
    REQUIRE(opener.reply() == at_line(internal::FencePoint::Contended));
    retirer.send("GO");
    const auto done = retirer.line_within(ADOPT_GUARD_MS);
    REQUIRE(done.has_value());
    CHECK(*done == (op == Retirer::Remove ? "OK removed" : "OK"));
    const auto opened = opener.line_within(ADOPT_GUARD_MS);
    REQUIRE(opened.has_value());
    INFO(*opened);
    REQUIRE(*opened == "OK");
    CHECK(value_of(opener, "raw", "/a", "k") == "-");
    opener.ok("put shared /s a 1");
    CHECK(value_of(opener, "shared", "/s", "a") == "1");
}

/// A durable namespace of the same name as the helper's "durable".
Namespace durable_ns(Store& store) {
    NamespaceSpec spec;
    spec.name = "dftu.fence.durable";
    spec.durable = true;
    auto made = store.ns(spec);
    REQUIRE(made.has_value());
    return *made;
}

void put_one(Store& store, const Namespace& ns, dstd::StringView path,
             dstd::StringView key, dstd::StringView value) {
    Batch batch = store.batch(ns, ScopeKey::file(path));
    batch.put(view_of(key), view_of(value));
    REQUIRE(run(store.commit(std::move(batch))).has_value());
}

/// A value of 2 MiB at `big` in `path`, which goes to the data file at
/// commit. Its segment waits in an open extent as any other.
const dstd::String BIG_VALUE(std::size_t{2} << 20, 'b');

void put_big(Store& store, const Namespace& ns, dstd::StringView path) {
    Batch batch = store.batch(ns, ScopeKey::file(path));
    batch.put(view_of("big"), view_of(BIG_VALUE));
    REQUIRE(run(store.commit(std::move(batch))).has_value());
}

/// Two values below the big size whose segment fills more than an extent.
const dstd::String RUN_VALUE(std::size_t{600} << 10, 'r');

/// A batch at `path` written as an extent of its own, which the writer
/// queues for the next record once the write ends.
void put_run(Store& store, const Namespace& ns, dstd::StringView path) {
    const std::uint64_t queued = engine::CommitterTestHook::entries();
    Batch batch = store.batch(ns, ScopeKey::file(path));
    batch.put(view_of("r1"), view_of(RUN_VALUE));
    batch.put(view_of("r2"), view_of(RUN_VALUE));
    REQUIRE(run(store.commit(std::move(batch))).has_value());
    for (int i = 0; i < 6000; ++i) {
        if (engine::CommitterTestHook::entries() > queued) return;
        ::usleep(10'000);
    }
    FAIL("the extent of the batch was never queued");
}

/// The points a flush passes between its own record and FlushRecorded.
constexpr internal::FencePoint AFTER_DRAIN[] = {
    internal::FencePoint::FenceLeft, internal::FencePoint::PendingDrained};
/// The points a flush passes just before it syncs its own record. A fence
/// that skipped its change passes no FenceLeft.
constexpr internal::FencePoint AFTER_RECORD[] = {
    internal::FencePoint::FlushRecorded, internal::FencePoint::FenceLeft};

/// A flush that stops at `point` once it wrote its own record: the record
/// task of the commit interval may record the batch first, so it tries a
/// few times, each with a new batch.
struct OwnFlush {
    dstd::Optional<dstd::Thread> thread;
    std::atomic<int> result{-1};

    bool start(Store& store, const Namespace& ns, internal::FencePoint point,
               dstd::Span<const internal::FencePoint> after) {
        for (int round = 0; round < 8; ++round) {
            put_one(store, ns, "/d", dstd::fmt<"k{}">(round), "v");
            result.store(-1);
            arm_pause(point, after);
            thread.emplace(
                [&] { result.store(run(store.flush()).has_value() ? 1 : 0); });
            PointPause& pause = point_pause();
            bool stopped = false;
            {
                std::unique_lock<std::mutex> lock(pause.mutex);
                pause.changed.wait_for(lock, std::chrono::seconds(60), [&] {
                    return pause.stopped || result.load() >= 0;
                });
                stopped = pause.stopped;
            }
            if (stopped) return true;
            release_pause();
            thread->join();
            thread.reset();
            internal::set_fence_probe(nullptr);
        }
        return false;
    }

    int finish() {
        release_pause();
        thread->join();
        thread.reset();
        internal::set_fence_probe(nullptr);
        return result.load();
    }
};

/// One staged and published copy of `path` with k = v.
bool publish_one(Store& store, const Namespace& ns, dstd::StringView path) {
    const ScopeKey scope = ScopeKey::file(path);
    const std::uint64_t build = Store::new_build();
    Batch batch = store.building_batch(ns, scope, build);
    batch.put(view_of("k"), view_of("v"));
    if (!run(store.commit(std::move(batch))).has_value()) return false;
    const OwnedPublish target{
        Publish{&ns, &scope, 0, nullptr, Publish::Change::Ready}, build};
    return run(store.publish_owned(dstd::Span<const OwnedPublish>(&target, 1)))
        .has_value();
}
#endif

/// The data files in `dir`.
dstd::Vector<dstd::Path> data_files_in(const dstd::Path& dir) {
    dstd::Vector<dstd::Path> files;
    for (const dstd::String& name : names_in(dir)) {
        if (name.ends_with(".dfs"))
            files.push_back(dir / dstd::StringView(name));
    }
    return files;
}

}  // namespace

TEST_SUITE("store private copy keys") {
    TEST_CASE(
        "an index stamp is read from the current copy and pack keeps it "
        "there") {
        dftu_utils_test::ScopedTestDir root("fence_private_key");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.idx.fence.stamp");
        const ScopeKey unstamped = ScopeKey::file("/unstamped");
        const ScopeKey restamped = ScopeKey::file("/restamped");
        const Entry old_a[] = {{STAMP_KEY, "old"}, {"a", "1"}};
        const Entry only_b[] = {{"b", "2"}};
        const Entry new_b[] = {{STAMP_KEY, "new"}, {"b", "2"}};
        publish_copy(store, ns, unstamped, old_a, true);
        publish_copy(store, ns, unstamped, only_b, false);
        publish_copy(store, ns, restamped, old_a, true);
        publish_copy(store, ns, restamped, new_b, false);

        auto before = store.snapshot();
        REQUIRE(before.has_value());
        // The shared lookup inherits the key of the older copy.
        CHECK(text_of(before->get(ns, unstamped, view_of(STAMP_KEY))) ==
              dstd::Optional<dstd::String>("old"));
        CHECK_FALSE(text_of(internal::get_current_copy(*before, ns, unstamped,
                                                       view_of(STAMP_KEY)))
                        .has_value());
        CHECK(text_of(internal::get_current_copy(*before, ns, restamped,
                                                 view_of(STAMP_KEY))) ==
              dstd::Optional<dstd::String>("new"));

        PackOptions options;
        options.keep_seconds = 0;
        auto packed = run(store.pack(options));
        REQUIRE(packed.has_value());
        CHECK(packed->copies_written == 2);
        REQUIRE(store.refresh().has_value());
        auto after = store.snapshot();
        REQUIRE(after.has_value());
        CHECK_FALSE(text_of(internal::get_current_copy(*after, ns, unstamped,
                                                       view_of(STAMP_KEY)))
                        .has_value());
        CHECK_FALSE(
            text_of(after->get(ns, unstamped, view_of(STAMP_KEY))).has_value());
        CHECK(text_of(after->get(ns, unstamped, view_of("a"))) ==
              dstd::Optional<dstd::String>("1"));
        CHECK(text_of(after->get(ns, unstamped, view_of("b"))) ==
              dstd::Optional<dstd::String>("2"));
        CHECK(text_of(internal::get_current_copy(*after, ns, restamped,
                                                 view_of(STAMP_KEY))) ==
              dstd::Optional<dstd::String>("new"));
    }

    TEST_CASE("pack keeps keys that start with 0xFE in a general namespace") {
        dftu_utils_test::ScopedTestDir root("fence_raw_fe");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.raw_fe");
        const ScopeKey scope = ScopeKey::file("/s");
        const dstd::String raw_fe(
            "\xFE"
            "raw");
        const Entry first[] = {
            {raw_fe, "old"}, {STAMP_KEY, "kept"}, {"a", "1"}};
        const Entry only_b[] = {{"b", "2"}};
        publish_copy(store, ns, scope, first, true);
        publish_copy(store, ns, scope, only_b, false);

        PackOptions options;
        options.keep_seconds = 0;
        auto packed = run(store.pack(options));
        REQUIRE(packed.has_value());
        CHECK(packed->copies_written == 1);
        REQUIRE(store.refresh().has_value());
        auto after = store.snapshot();
        REQUIRE(after.has_value());
        CHECK(text_of(after->get(ns, scope, view_of(raw_fe))) ==
              dstd::Optional<dstd::String>("old"));
        CHECK(text_of(after->get(ns, scope, view_of(STAMP_KEY))) ==
              dstd::Optional<dstd::String>("kept"));
        CHECK(text_of(after->get(ns, scope, view_of("a"))) ==
              dstd::Optional<dstd::String>("1"));
        CHECK(text_of(after->get(ns, scope, view_of("b"))) ==
              dstd::Optional<dstd::String>("2"));
    }
}

TEST_SUITE("store publish fence") {
#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE(
        "a file system without flock refuses a publish of several "
        "writers") {
        dftu_utils_test::ScopedTestDir root("fence_no_flock");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.stamp");
        const ScopeKey scope = ScopeKey::file("/s");
        const std::uint64_t build = Store::new_build();
        Batch batch = store.building_batch(ns, scope, build);
        batch.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        const OwnedPublish target{
            Publish{&ns, &scope, 0, nullptr, Publish::Change::Ready}, build};
        const dstd::Span<const OwnedPublish> targets(&target, 1);

        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
        internal::set_lock_errno(ENOTSUP);
        auto refused = run(store.publish_owned(targets));
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().is(dstd::Condition::Unsupported));
        CHECK(refused.error().format().find(
                  common::constants::store::STORE_SINGLE_WRITER_ENV) !=
              dstd::String::npos);
        auto dropped = store.drop(ns, ScopeKey::file("/other"));
        CHECK_FALSE(dropped.has_value());
        auto view = store.snapshot();
        REQUIRE(view.has_value());
        CHECK(view->copy_info(ns, scope).state == ScopeState::Absent);

        ::setenv(common::constants::store::STORE_SINGLE_WRITER_ENV, "1", 1);
        auto single = run(store.publish_owned(targets));
        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
        internal::set_lock_errno(0);
        CHECK(single.has_value());
        auto later = store.snapshot();
        REQUIRE(later.has_value());
        CHECK(later->copy_info(ns, scope).state == ScopeState::Ready);
    }

    TEST_CASE("a full lock table is tried again, then is a busy error") {
        dftu_utils_test::ScopedTestDir root("fence_no_locks_left");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.stamp");
        const ScopeKey first = ScopeKey::file("/first");
        const ScopeKey second = ScopeKey::file("/second");
        const std::uint64_t build = Store::new_build();
        for (const ScopeKey* scope : {&first, &second}) {
            Batch batch = store.building_batch(ns, *scope, build);
            batch.put(view_of("k"), view_of("v"));
            REQUIRE(run(store.commit(std::move(batch))).has_value());
        }
        const OwnedPublish first_target{
            Publish{&ns, &first, 0, nullptr, Publish::Change::Ready}, build};
        const OwnedPublish second_target{
            Publish{&ns, &second, 0, nullptr, Publish::Change::Ready}, build};
        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);

        // A table that frees up within the retries is never seen.
        internal::set_lock_errno(ENOLCK, 2);
        auto retried = run(store.publish_owned(
            dstd::Span<const OwnedPublish>(&first_target, 1)));
        CHECK(retried.has_value());

        internal::set_lock_errno(ENOLCK);
        auto busy = run(store.publish_owned(
            dstd::Span<const OwnedPublish>(&second_target, 1)));
        internal::set_lock_errno(0);
        REQUIRE_FALSE(busy.has_value());
        CHECK(busy.error().is(dstd::Condition::Timeout));
        CHECK_FALSE(busy.error().is(dstd::Condition::Unsupported));
        store.abandon(build);
        auto view = store.snapshot();
        REQUIRE(view.has_value());
        CHECK(view->copy_info(ns, first).state == ScopeState::Ready);
        CHECK(view->copy_info(ns, second).state == ScopeState::Absent);
    }
#endif

    TEST_CASE("a fenced change after a local close reads the directory again") {
        dftu_utils_test::ScopedTestDir root("fence_view_epoch");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        NamespaceSpec spec;
        spec.name = "dftu.fence.epoch";
        auto ns = store.ns(spec);
        REQUIRE(ns.has_value());
        const auto put = [&](dstd::StringView path) {
            Batch batch = store.batch(*ns, ScopeKey::file(path));
            batch.put(view_of("k"), view_of("v"));
            REQUIRE(run(store.commit(std::move(batch))).has_value());
            // A first plain batch takes the fence only at its flush.
            REQUIRE(run(store.flush()).has_value());
        };
        put("/a");
        const std::uint64_t first = internal::fence_stats().views;
        // No other process changed the store, so the view is reused.
        put("/b");
        CHECK(internal::fence_stats().views == first);
        REQUIRE(run(store.close()).has_value());
        put("/c");
        CHECK(internal::fence_stats().views == first + 1);
    }

    TEST_CASE("a later publish of another process gets a higher generation") {
        dftu_utils_test::ScopedTestDir root("fence_generation");
        Helper first(root.path());
        Helper second(root.path());
        // Both writers open, and read the scope's generations, before either
        // publishes.
        first.ok("touch raw /other");
        second.ok("touch raw /other");
        first.ok("stage raw /s k first");
        first.ok("publish raw /s 0");
        const Info after_first = info_of(first, "raw", "/s");
        second.ok("stage raw /s k second");
        second.ok("publish raw /s 0");
        const Info after_second = info_of(second, "raw", "/s");
        CHECK(after_second.generation > after_first.generation);
        CHECK(value_of(first, "raw", "/s", "k") == "second");
    }

    TEST_CASE("a publish after a change of another process reads it again") {
        dftu_utils_test::ScopedTestDir root("fence_reread");
        Helper first(root.path());
        Helper second(root.path());
        // The first publish leaves a fenced snapshot without /s.
        first.ok("put raw /a k v");
        second.ok("stage raw /s k second");
        second.ok("publish raw /s 0");
        const Info before = info_of(second, "raw", "/s");
        first.ok("stage raw /s k first");
        first.ok("publish raw /s 0");
        CHECK(info_of(second, "raw", "/s").generation > before.generation);
        CHECK(value_of(second, "raw", "/s", "k") == "first");
    }

    TEST_CASE("a writer made after a close reads the scope again") {
        dftu_utils_test::ScopedTestDir root("fence_new_writer");
        Helper writer(root.path());
        writer.ok("put raw /a k v");
        writer.ok("put raw /s k one");
        const Info before = info_of(writer, "raw", "/s");
        writer.ok("close");
        writer.ok("put raw /s k two");
        CHECK(info_of(writer, "raw", "/s").generation > before.generation);
        CHECK(value_of(writer, "raw", "/s", "k") == "two");
    }

    TEST_CASE(
        "plain batches of two processes in live copies never share a "
        "generation") {
        dftu_utils_test::ScopedTestDir root("fence_plain_live");
        Helper a(root.path());
        Helper b(root.path());
        Helper reader(root.path());
        a.ok("put shared /s a1 1");
        b.ok("put shared /s b1 1");
        a.ok("putnf shared /s a2 2");
        b.ok("putnf shared /s b2 2");
        a.ok("flush");
        b.ok("flush");
        a.ok("close");
        b.ok("put shared /s b3 3");
        a.ok("put shared /s a3 3");
        const auto gens = gens_of(reader, "shared", "/s");
        CHECK(gens.size() == 3);
        CHECK(all_distinct(gens));
        for (const char* key : {"a1", "a2", "a3", "b1", "b2", "b3"}) {
            INFO(key);
            CHECK(value_of(reader, "shared", "/s", key) != "-");
        }
    }

    TEST_CASE(
        "first plain batches of two processes in one new scope show at their "
        "flushes") {
        dftu_utils_test::ScopedTestDir root("fence_plain_first");
        Helper a(root.path());
        Helper b(root.path());
        Helper reader(root.path());
        // A commit alone shows nothing to another process.
        a.ok("putnf shared /n a 1");
        b.ok("putnf shared /n b 1");
        CHECK(value_of(reader, "shared", "/n", "a") == "-");
        CHECK(value_of(reader, "shared", "/n", "b") == "-");
        a.ok("flush");
        b.ok("flush");
        const auto gens = gens_of(reader, "shared", "/n");
        CHECK(gens.size() == 2);
        CHECK(all_distinct(gens));
        CHECK(value_of(reader, "shared", "/n", "a") == "1");
        CHECK(value_of(reader, "shared", "/n", "b") == "1");
        // In a namespace of one copy the generation comes at the flush, so
        // the later flush wins over the later commit.
        a.ok("putnf raw /r k from-a");
        b.ok("putnf raw /r k from-b");
        b.ok("flush");
        a.ok("flush");
        CHECK(value_of(reader, "raw", "/r", "k") == "from-a");
        CHECK(info_of(reader, "raw", "/r").state == READY);
    }

    TEST_CASE("an empty plain batch takes no generation") {
        dftu_utils_test::ScopedTestDir root("fence_empty_batch");
        Helper a(root.path());
        Helper b(root.path());
        Helper reader(root.path());
        a.ok("empty shared /s");
        b.ok("put shared /s k from-b");
        a.ok("put shared /s j from-a");
        const auto gens = gens_of(reader, "shared", "/s");
        CHECK(gens.size() == 2);
        CHECK(all_distinct(gens));
        CHECK(value_of(reader, "shared", "/s", "k") == "from-b");
        CHECK(value_of(reader, "shared", "/s", "j") == "from-a");
        // In a namespace of one copy the later write wins.
        a.ok("empty raw /r");
        b.ok("put raw /r k from-b");
        a.ok("put raw /r k from-a");
        CHECK(value_of(reader, "raw", "/r", "k") == "from-a");
        CHECK(info_of(reader, "raw", "/r").state == READY);
    }

    TEST_CASE("an erase in a copy that another process replaced is refused") {
        dftu_utils_test::ScopedTestDir root("fence_erase_superseded");
        Helper a(root.path());
        Helper b(root.path());
        a.ok("put raw /e k from-a");
        b.ok("put raw /e k from-b");
        const dstd::String refused = a.call("erase raw /e k");
        CHECK(condition_of(refused) ==
              static_cast<int>(dstd::Condition::Unsupported));
        CHECK(value_of(b, "raw", "/e", "k") == "from-b");
    }

    TEST_CASE("a publish after an adopt reads the adopted scope") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_reread");
        const dstd::Path into = root.file("into");
        const dstd::Path from = root.file("from");
        Helper writer(into);
        writer.ok("put raw /a k v");
        {
            // Two publishes put the adopted copy above what a first publish
            // of the writer takes.
            Helper other(from);
            for (int i = 0; i < 2; ++i) {
                other.ok("stage raw /z k from");
                other.ok("publish raw /z 0");
            }
            other.ok("close");
        }
        REQUIRE(Store::adopt(from, into).has_value());
        // The writer reads nothing between the adopt and its publish.
        Helper reader(into);
        const Info adopted = info_of(reader, "raw", "/z");
        REQUIRE(adopted.state == READY);
        writer.ok("stage raw /z k into");
        writer.ok("publish raw /z 0");
        CHECK(info_of(reader, "raw", "/z").generation > adopted.generation);
        CHECK(value_of(reader, "raw", "/z", "k") == "into");
    }

    TEST_CASE("an adopt of a root into itself or its alias returns") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_alias");
        const dstd::Path into = root.file("into");
        const dstd::Path alias = root.file("alias");
        {
            Helper writer(into);
            writer.ok("put raw /x k v");
            writer.ok("close");
        }
        REQUIRE(::symlink(into.c_str(), alias.c_str()) == 0);
        Helper adopter(root.file("adopter"));
        for (const auto& [from, to] :
             {dstd::Pair<dstd::PathView, dstd::PathView>{into, into},
              dstd::Pair<dstd::PathView, dstd::PathView>{alias, into},
              dstd::Pair<dstd::PathView, dstd::PathView>{into, alias}}) {
            adopter.send(dstd::fmt<"adopt {} {}">(from.str(), to.str()));
            const auto got = adopter.line_within(ADOPT_GUARD_MS);
            INFO(from.str());
            REQUIRE(got.has_value());
            CHECK(*got == "OK");
        }
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/x", "k") == "v");
    }

    TEST_CASE("two cold builds staged at once publish whole, the last wins") {
        dftu_utils_test::ScopedTestDir root("fence_cold_builds");
        Helper first(root.path());
        Helper second(root.path());
        first.ok("stage shared /s a from-first");
        second.ok("stage shared /s b from-second");
        first.ok("publish shared /s 1");
        second.ok("publish shared /s 1");
        CHECK(value_of(first, "shared", "/s", "b") == "from-second");
        CHECK(value_of(first, "shared", "/s", "a") == "-");
        // The other order on a second scope.
        first.ok("stage shared /t a from-first");
        second.ok("stage shared /t b from-second");
        second.ok("publish shared /t 1");
        first.ok("publish shared /t 1");
        CHECK(value_of(second, "shared", "/t", "a") == "from-first");
        CHECK(value_of(second, "shared", "/t", "b") == "-");
    }

    TEST_CASE("drop and fail of an older writer hide a newer foreign copy") {
        dftu_utils_test::ScopedTestDir root("fence_drop_fail");
        Helper old_writer(root.path());
        Helper other(root.path());
        old_writer.ok("touch raw /other");
        other.ok("stage raw /d k v");
        other.ok("publish raw /d 0");
        other.ok("stage raw /f k v");
        other.ok("publish raw /f 0");
        old_writer.ok("drop raw /d");
        old_writer.ok("fail raw /f 7");
        CHECK(info_of(other, "raw", "/d").state == ABSENT);
        CHECK(info_of(other, "raw", "/f").state == FAILED);
    }

    TEST_CASE("a live erase is visible to another process when it returns") {
        dftu_utils_test::ScopedTestDir root("fence_erase");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put raw /e k v");
        CHECK(value_of(reader, "raw", "/e", "k") == "v");
        writer.ok("erase raw /e k");
        CHECK(value_of(reader, "raw", "/e", "k") == "-");
    }

    TEST_CASE("a plain batch that starts a copy wins over an older publish") {
        dftu_utils_test::ScopedTestDir root("fence_plain");
        Helper old_writer(root.path());
        Helper other(root.path());
        old_writer.ok("touch raw /other");
        other.ok("stage raw /p k from-publish");
        other.ok("publish raw /p 0");
        old_writer.ok("put raw /p k from-plain");
        const Info info = info_of(other, "raw", "/p");
        CHECK(info.state == READY);
        CHECK(value_of(other, "raw", "/p", "k") == "from-plain");
    }

    TEST_CASE("adopt refuses directories that both hold one scope") {
        dftu_utils_test::ScopedTestDir root("fence_adopt");
        const dstd::Path into = root.file("into");
        const dstd::Path from = root.file("from");
        {
            Helper a(into);
            Helper b(from);
            a.ok("put raw /same k into");
            b.ok("put raw /same k from");
            b.ok("put raw /only k from");
            a.ok("close");
            b.ok("close");
        }
        auto adopted = Store::adopt(from, into);
        REQUIRE_FALSE(adopted.has_value());
        CHECK(adopted.error().is(dstd::Condition::InvalidArgument));
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/same", "k") == "into");
        CHECK(value_of(reader, "raw", "/only", "k") == "-");
    }

    TEST_CASE("adopt takes a scope that reads the same in both directories") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_same");
        const dstd::Path into = root.file("into");
        const dstd::Path from = root.file("from");
        {
            Helper a(into);
            Helper b(from);
            for (Helper* side : {&a, &b}) {
                side->ok("put raw /same k v");
                side->ok("put shared /both k v");
            }
            b.ok("put raw /only k from");
            a.ok("close");
            b.ok("close");
        }
        REQUIRE(Store::adopt(from, into).has_value());
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/same", "k") == "v");
        CHECK(value_of(reader, "shared", "/both", "k") == "v");
        CHECK(value_of(reader, "raw", "/only", "k") == "from");
    }

    TEST_CASE("one group of a publish fails alone when its scope changed") {
        dftu_utils_test::ScopedTestDir root("fence_groups");
        Helper grouped(root.path());
        Helper other(root.path());
        grouped.send("groups /a /b");
        REQUIRE(grouped.reply() == "READY");
        other.ok("stage raw /a k other");
        other.ok("publish raw /a 0");
        grouped.send("GO");
        CHECK(grouped.reply() == "OK conflict ok");
        CHECK(value_of(other, "raw", "/a", "k") == "other");
        CHECK(value_of(other, "raw", "/b", "k") == "grouped");
    }

    TEST_CASE("a fenced view that cannot read a data file refuses to decide") {
        if (::geteuid() == 0) return;  // root reads a file of mode 0
        dftu_utils_test::ScopedTestDir root("fence_unreadable");
        Helper b(root.path());
        b.ok("stage raw /s k v");
        const dstd::Vector<dstd::String> before = names_in(root.path());
        // The file of a writer that is still open is read, not summarized.
        Helper a(root.path());
        a.ok("put raw /a k v");
        // Only files the second process never opened: one it holds open
        // stays readable.
        dstd::Vector<dstd::Path> data_files;
        for (const dstd::String& name : names_in(root.path())) {
            if (name.ends_with(".dfs") &&
                std::find(before.begin(), before.end(), name) == before.end())
                data_files.push_back(root.file(name));
        }
        REQUIRE_FALSE(data_files.empty());
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0) == 0);
        }
        const dstd::String refused = b.call("publish raw /s 0");
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0644) == 0);
        }
        INFO(refused);
        CHECK(condition_of(refused) ==
              static_cast<int>(dstd::Condition::Timeout));
        b.ok("publish raw /s 0");
        CHECK(value_of(b, "raw", "/s", "k") == "v");
        CHECK(value_of(b, "raw", "/a", "k") == "v");
    }

    TEST_CASE(
        "an adopt with an unreadable data file in its source moves nothing") {
        if (::geteuid() == 0) return;  // root reads a file of mode 0
        dftu_utils_test::ScopedTestDir root("fence_adopt_unreadable");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper f(from);
            f.ok("put raw /x k from");
            f.ok("close");
            Helper i(into);
            i.ok("put raw /x k into");
            i.ok("close");
        }
        // /x reads differently in each root, and only the unreadable file
        // says so. Without its summary the file is opened, so the open
        // fails and the view leaves it out instead of failing a later read.
        REQUIRE(dstd::fs::remove(from / dstd::StringView("summary.dfsum"))
                    .value_or(false));
        const dstd::Vector<dstd::Path> from_files = data_files_in(from);
        const dstd::Vector<dstd::Path> into_files = data_files_in(into);
        REQUIRE_FALSE(from_files.empty());
        for (const dstd::Path& file : from_files)
            REQUIRE(::chmod(file.c_str(), 0) == 0);
        auto adopted = Store::adopt(from, into);
        for (const dstd::Path& file : from_files)
            REQUIRE(::chmod(file.c_str(), 0644) == 0);
        REQUIRE_FALSE(adopted.has_value());
        INFO(adopted.error().format());
        CHECK(adopted.error().is(dstd::Condition::Timeout));
        CHECK(data_files_in(from).size() == from_files.size());
        CHECK(data_files_in(into).size() == into_files.size());
        auto readable = Store::adopt(from, into);
        REQUIRE_FALSE(readable.has_value());
        CHECK(readable.error().is(dstd::Condition::InvalidArgument));
    }

    TEST_CASE(
        "a foreign publish after a foreign drop takes a higher generation") {
        dftu_utils_test::ScopedTestDir root("fence_drop_then_publish");
        Helper a(root.path());
        Helper b(root.path());
        Helper reader(root.path());
        // The publisher's last fenced change leaves a view without /f.
        a.ok("put raw /a k v");
        // Two copies and two drops put the last drop two generations above
        // what the publisher's own stage and publish take.
        b.ok("put raw /f k1 b");
        b.ok("drop raw /f");
        b.ok("put raw /f k2 b");
        const Info foreign = info_of(reader, "raw", "/f");
        REQUIRE(foreign.state == READY);
        b.ok("drop raw /f");
        CHECK(info_of(reader, "raw", "/f").state == ABSENT);
        // The publisher read nothing since the foreign copies and drops.
        a.ok("stage raw /f k3 x");
        a.ok("publish raw /f 0");
        const Info after = info_of(reader, "raw", "/f");
        CHECK(after.state == READY);
        // Above the last drop, which is above the last foreign copy.
        CHECK(after.generation > foreign.generation + 1);
        CHECK(value_of(reader, "raw", "/f", "k3") == "x");
    }

    TEST_CASE("a staged erase after the publish that ends the copy is fenced") {
        dftu_utils_test::ScopedTestDir root("fence_erase_after_publish");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("stage raw /s k v");
        writer.ok("stage raw /s k2 v2");
        writer.ok("publish raw /s 0");
        // No building copy is left, so the erase goes to the live copy
        // inside the fence and shows when it returns.
        writer.ok("erase raw /s k");
        CHECK(value_of(reader, "raw", "/s", "k") == "-");
        CHECK(value_of(reader, "raw", "/s", "k2") == "v2");
    }

    TEST_CASE("a writer whose root was removed closes and lets go") {
        dftu_utils_test::ScopedTestDir root("fence_close_gone");
        const dstd::Path dir = root.file("gone");
        auto opened = Store::open(dir);
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.gone");
        Batch batch = store.batch(ns, ScopeKey::file("/g"));
        batch.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        REQUIRE(dstd::fs::remove_all(dir.view()).has_value());
        // The files of the writer went with the root, so no fence can show
        // them and a retry would fail the same way.
        auto closed = run(store.close());
        INFO((closed ? dstd::String() : closed.error().format()));
        CHECK(closed.has_value());
        CHECK(Store::close_all().has_value());
    }

    TEST_CASE("a removed root whose lock file has another link is retired") {
        dftu_utils_test::ScopedTestDir root("fence_close_linked");
        const dstd::Path dir = root.file("gone");
        const dstd::Path kept = root.file("kept.lock");
        auto opened = Store::open(dir);
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.linked");
        Batch batch = store.batch(ns, ScopeKey::file("/g"));
        batch.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        REQUIRE(run(store.flush()).has_value());
        const dstd::Path lock =
            dir /
            dstd::StringView(common::constants::store::STORE_PUBLISH_LOCK_NAME);
        // The old lock file keeps a link, so only the link count of the
        // pinned root shows that the root was removed.
        REQUIRE(::link(lock.c_str(), kept.c_str()) == 0);
        REQUIRE(dstd::fs::remove_all(dir.view()).has_value());
        REQUIRE(dstd::fs::create_directory(dir.view()).has_value());
        root.create_file(dstd::fmt<"gone/{}">(
                             common::constants::store::STORE_PUBLISH_LOCK_NAME),
                         "");
        auto closed = run(store.close());
        INFO((closed ? dstd::String() : closed.error().format()));
        CHECK(closed.has_value());
        CHECK(Store::close_all().has_value());
    }

    TEST_CASE("two installs with a forced staging name clash keep both trees") {
        dftu_utils_test::ScopedTestDir root("fence_install_clash");
        const dstd::Path built = root.file("built");
        const dstd::Path dst = root.file("dst");
        {
            Helper b(built);
            b.ok("put raw /a k built");
            b.ok("close");
        }
        Helper installer(root.file("installer"));
        const dstd::String pid = installer.call("pid");
        REQUIRE(pid.starts_with("OK "));
        // The tree of a builder on another host whose process got the same
        // id, staged under the name a pid and a counter give.
        const dstd::Path foreign =
            root.file(dstd::fmt<".dst.install-{}-0">(pid.substr(3)));
        REQUIRE(dstd::fs::create_directory(foreign.view()).has_value());
        root.create_file(
            dstd::fmt<".dst.install-{}-0/foreign.txt">(pid.substr(3)),
            "foreign");
        CHECK(installer.call(dstd::fmt<"install {} {}">(
                  built.str(), dst.str())) == "OK won");
        CHECK(
            dstd::fs::exists((foreign / dstd::StringView("foreign.txt")).view())
                .value_or(false));
        Helper reader(dst);
        CHECK(value_of(reader, "raw", "/a", "k") == "built");
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a publish of another process waits for the fence") {
        dftu_utils_test::ScopedTestDir root("fence_wait");
        Helper holder(root.path());
        Helper other(root.path());
        holder.ok("put raw /a k v");
        holder.send("pause held drop raw /a");
        REQUIRE(holder.reply() == "PAUSED");
        other.send("report contended put raw /s k v");
        // The other process finds the lock held before the holder lets go.
        REQUIRE(other.reply() == at_line(internal::FencePoint::Contended));
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(other.reply() == "OK");
        CHECK(value_of(holder, "raw", "/s", "k") == "v");
        CHECK(info_of(holder, "raw", "/a").state == ABSENT);
    }

    TEST_CASE("a plain batch in a live copy shows only at its fenced record") {
        dftu_utils_test::ScopedTestDir root("fence_live_record");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        // The commit returns at once, and the flush records the batch inside
        // the fence.
        writer.ok("putnf shared /s b 2");
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("pause held flush");
        REQUIRE(writer.reply() == "PAUSED");
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(gens_of(reader, "shared", "/s").size() == 1);
    }

    TEST_CASE("the commit interval shows a live join only through the fence") {
        dftu_utils_test::ScopedTestDir root("fence_timer_record");
        // Small extents, so one batch fills some.
        ::setenv(common::constants::store::STORE_EXTENT_BYTES_ENV, "4096", 1);
        Helper writer(root.path());
        ::unsetenv(common::constants::store::STORE_EXTENT_BYTES_ENV);
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        // The commit returns without a fence. No flush follows: the
        // committer's timer asks for the record of the full extents, which
        // stops in the fence.
        writer.send("pause held putmany shared /s k 200");
        REQUIRE(writer.replies(2) ==
                dstd::Vector<dstd::String>{"OK", "PAUSED"});
        CHECK(value_of(reader, "shared", "/s", "k0") == "-");
        writer.send("GO");
        // The flush waits for the record that the timer drained.
        writer.ok("flush");
        CHECK(value_of(reader, "shared", "/s", "k0") == dstd::String(100, 'v'));
        CHECK(value_of(reader, "shared", "/s", "k199") ==
              dstd::String(100, 'v'));
        CHECK(gens_of(reader, "shared", "/s").size() == 1);
    }

    TEST_CASE(
        "a close syncs a durable join outside the fence and marks the file "
        "closed inside it") {
        dftu_utils_test::ScopedTestDir root("fence_close_footer");
        {
            Helper a(root.path());
            a.ok("put raw /p1 k one");
            a.ok("close");
        }
        auto data_files = [&] {
            dstd::Vector<dstd::String> names;
            for (const dstd::String& name : names_in(root.path())) {
                if (dstd::PathView(name).extension() == ".dfs")
                    names.push_back(name);
            }
            return names;
        };
        const dstd::Vector<dstd::String> closed = data_files();
        REQUIRE(closed.size() == 1);
        Helper writer(root.path());
        Helper reader(root.path());
        Helper packer(root.path());
        writer.ok("put durable /d a 1");
        writer.ok("putnf durable /d b 2");
        dstd::String own;
        for (const dstd::String& name : data_files()) {
            if (name != closed[0]) own = name;
        }
        REQUIRE_FALSE(own.empty());
        // The close stops before it syncs the durable join: no record shows
        // it yet.
        writer.send("pause closesyncing close");
        REQUIRE(writer.reply() == "PAUSED");
        CHECK(value_of(reader, "durable", "/d", "b") == "-");
        // Pack takes the fence while the close syncs, and leaves the open
        // file alone.
        const dstd::String early = packer.call("pack");
        INFO(early);
        CHECK(early.starts_with("OK "));
        const dstd::Vector<dstd::String> during = data_files();
        CHECK(std::find(during.begin(), during.end(), own) != during.end());
        // The footer record goes in under the second fence of the close,
        // after the fence of its last record, and a pack waits there.
        writer.send("pause held#2 pid");
        CHECK(writer.reply().starts_with("OK "));
        writer.send("GO");
        REQUIRE(writer.reply() == "PAUSED");
        packer.send("report contended pack");
        CHECK(packer.reply() == at_line(internal::FencePoint::Contended));
        CHECK(value_of(reader, "durable", "/d", "b") == "2");
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        const dstd::String late = packer.reply();
        INFO(late);
        CHECK(late.starts_with("OK "));
        // Now closed, the file merges at the next pack.
        CHECK(packer.call("pack").starts_with("OK "));
        const dstd::Vector<dstd::String> after = data_files();
        CHECK(std::find(after.begin(), after.end(), own) == after.end());
        CHECK(value_of(reader, "durable", "/d", "a") == "1");
        CHECK(value_of(reader, "durable", "/d", "b") == "2");
        CHECK(value_of(reader, "raw", "/p1", "k") == "one");
    }

    TEST_CASE("a close shows the batches of a live copy inside the fence") {
        dftu_utils_test::ScopedTestDir root("fence_close_record");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        writer.send("pause held close");
        REQUIRE(writer.reply() == "PAUSED");
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE(
        "a local drop or fail between the two writer checks still fences the "
        "batch") {
        dftu_utils_test::ScopedTestDir root("fence_batch_checked");
        Helper writer(root.path());
        Helper reader(root.path());
        Helper other(root.path());
        for (const char* change : {"drop", "fail"}) {
            INFO(change);
            const dstd::String scope = dstd::fmt<"/{}">(change);
            writer.ok(dstd::fmt<"put raw {} k v">(scope));
            const Info before = info_of(reader, "raw", scope);
            writer.send(
                dstd::fmt<"pause batchchecked put raw {} k2 v2">(scope));
            REQUIRE(writer.reply() == "PAUSED");
            // Runs while the batch waits before the writer picks its copy.
            const dstd::String local = dstd::fmt<"{} raw {}{}">(
                change, scope, dstd::StringView(change) == "fail" ? " 7" : "");
            CHECK(writer.call(local) == "OK");
            // Another process publishes the scope meanwhile, so only the
            // fence gives the batch a generation above it.
            other.ok(dstd::fmt<"stage raw {} k3 other">(scope));
            other.ok(dstd::fmt<"publish raw {} 0">(scope));
            const Info published = info_of(reader, "raw", scope);
            writer.send("GO");
            CHECK(writer.reply() == "OK");
            const Info after = info_of(reader, "raw", scope);
            CHECK(after.state == READY);
            CHECK(after.generation > before.generation);
            CHECK(after.generation > published.generation);
            CHECK(value_of(reader, "raw", scope, "k3") == "-");
            CHECK(value_of(reader, "raw", scope, "k2") == "v2");
            CHECK(value_of(reader, "raw", scope, "k") == "-");
        }
    }

    TEST_CASE(
        "a close that races a fenced publish leaves the next copy above") {
        dftu_utils_test::ScopedTestDir root("fence_close_race");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /a k v");
        writer.send("pause held put shared /s k one");
        REQUIRE(writer.reply() == "PAUSED");
        // The close waits on the fence that the publish holds.
        writer.send("report localwait bg close");
        CHECK(writer.replies(2) ==
              dstd::Vector<dstd::String>{
                  at_line(internal::FencePoint::LocalWait), "OK"});
        writer.send("GO");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"BG OK", "OK"});
        writer.ok("put shared /s k two");
        const auto gens = gens_of(reader, "shared", "/s");
        CHECK(gens.size() == 2);
        CHECK(all_distinct(gens));
        CHECK(value_of(reader, "shared", "/s", "k") == "two");
    }

    TEST_CASE("pack abandons a scope that another process changed") {
        dftu_utils_test::ScopedTestDir root("fence_pack");
        {
            // Two small closed files, so pack merges them.
            Helper a(root.path());
            a.ok("put raw /p1 k old");
            a.ok("put raw /p2 k old");
            a.ok("close");
            Helper b(root.path());
            b.ok("put raw /p3 k old");
            b.ok("close");
        }
        Helper packer(root.path());
        Helper other(root.path());
        packer.send("pause packstaged pack");
        REQUIRE(packer.reply() == "PAUSED");
        other.ok("stage raw /p1 k new");
        other.ok("publish raw /p1 0");
        other.ok("drop raw /p2");
        packer.send("GO");
        const dstd::String packed = packer.reply();
        INFO(packed);
        REQUIRE(packed.starts_with("OK "));
        CHECK(value_of(other, "raw", "/p1", "k") == "new");
        CHECK(info_of(other, "raw", "/p2").state == ABSENT);
        CHECK(value_of(other, "raw", "/p3", "k") == "old");
    }

    TEST_CASE("pack deletes the files it merged inside the fence") {
        dftu_utils_test::ScopedTestDir root("fence_pack_delete");
        {
            Helper a(root.path());
            a.ok("put raw /p1 k one");
            a.ok("close");
            Helper b(root.path());
            b.ok("put raw /p2 k two");
            b.ok("close");
        }
        auto data_files = [&] {
            dstd::Vector<dstd::String> names;
            for (const dstd::String& name : names_in(root.path())) {
                if (dstd::PathView(name).extension() == ".dfs")
                    names.push_back(name);
            }
            return names;
        };
        const dstd::Vector<dstd::String> merged = data_files();
        REQUIRE(merged.size() == 2);
        Helper packer(root.path());
        Helper other(root.path());
        // The delete proves the files dead on a fresh view and removes them
        // under the same lock.
        packer.send("pause packproved pack");
        REQUIRE(packer.reply() == "PAUSED");
        CHECK(data_files().size() == 3);
        // A change of another process waits for that fence.
        other.send("report contended put raw /p1 k new");
        CHECK(other.reply() == at_line(internal::FencePoint::Contended));
        packer.send("GO");
        const dstd::String packed = packer.reply();
        INFO(packed);
        CHECK(packed.starts_with("OK "));
        CHECK(other.reply() == "OK");
        const dstd::Vector<dstd::String> after = data_files();
        for (const dstd::String& name : merged) {
            INFO(name);
            CHECK(std::find(after.begin(), after.end(), name) == after.end());
        }
        // The merged file and the data file of the other process.
        CHECK(after.size() == 2);
        CHECK(value_of(other, "raw", "/p1", "k") == "new");
        CHECK(value_of(other, "raw", "/p2", "k") == "two");
    }

    TEST_CASE("a root replacement waits for the fence of another process") {
        dftu_utils_test::ScopedTestDir root("fence_replace");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
        }
        Helper holder(live);
        Helper replacer(root.file("replacer"));
        holder.ok("put raw /x k live");
        holder.send("pause held drop raw /x");
        REQUIRE(holder.reply() == "PAUSED");
        replacer.send(dstd::fmt<"report contended replace {} {}">(staged.str(),
                                                                  live.str()));
        // The replacer found the lock of the live root held.
        REQUIRE(replacer.reply() == at_line(internal::FencePoint::Contended));
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(replacer.reply() == "OK");
        // The old handle of the replaced root refuses to write into it.
        const dstd::String late = holder.call("put raw /y k late");
        CHECK(late.starts_with("ERR"));
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "staged");
        CHECK(value_of(reader, "raw", "/y", "k") == "-");
    }

    TEST_CASE("a publish that waits on a root replacement lands nowhere") {
        dftu_utils_test::ScopedTestDir root("fence_replace_waiter");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
        }
        Helper publisher(live);
        publisher.ok("put raw /x k live");
        Helper replacer(root.file("replacer"));
        replacer.send(dstd::fmt<"pause replaced replace {} {}">(staged.str(),
                                                                live.str()));
        REQUIRE(replacer.reply() == "PAUSED");
        publisher.send("report contended put raw /y k late");
        // The publisher waits on the lock the replacer holds.
        REQUIRE(publisher.reply() == at_line(internal::FencePoint::Contended));
        replacer.send("GO");
        CHECK(replacer.reply() == "OK");
        CHECK(publisher.reply().starts_with("ERR"));
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "staged");
        CHECK(value_of(reader, "raw", "/y", "k") == "-");
        for (const dstd::String& name : names_in(root.path())) {
            INFO(name);
            // The root lifecycle lock file stays, as .publish.lock does.
            if (name == ".live.root.lock") continue;
            CHECK_FALSE(name.starts_with(".live."));
        }
    }

    TEST_CASE("the loser of two cold installs leaves the winner whole") {
        // "1": no rename that refuses to replace, so the fallback checks the
        // destination and renames under the lifecycle lock.
        for (const char* no_exchange : {"0", "1"}) {
            INFO(no_exchange);
            dftu_utils_test::ScopedTestDir root(
                dstd::fmt<"fence_install_{}">(no_exchange));
            const dstd::Path first = root.file("first");
            const dstd::Path second = root.file("second");
            const dstd::Path dst = root.file("dst");
            {
                Helper a(first);
                a.ok("put raw /a k first");
                a.ok("close");
                Helper b(second);
                b.ok("put raw /b k second");
                b.ok("close");
            }
            Helper loser(root.file("loser"));
            Helper winner(root.file("winner"));
            loser.ok(dstd::fmt<"noexchange {}">(no_exchange));
            winner.ok(dstd::fmt<"noexchange {}">(no_exchange));
            loser.send(dstd::fmt<"pause installstaged install {} {}">(
                first.str(), dst.str()));
            REQUIRE(loser.reply() == "PAUSED");
            CHECK(winner.call(dstd::fmt<"install {} {}">(
                      second.str(), dst.str())) == "OK won");
            loser.send("GO");
            CHECK(loser.reply() == "OK lost");
            Helper reader(dst);
            CHECK(value_of(reader, "raw", "/b", "k") == "second");
            CHECK(value_of(reader, "raw", "/a", "k") == "-");
            // The loser removed only its own staged tree.
            for (const dstd::String& name : names_in(root.path())) {
                INFO(name);
                // The root lifecycle lock file stays, as .publish.lock does.
                if (name == ".dst.root.lock") continue;
                CHECK_FALSE(name.starts_with(".dst."));
            }
        }
    }

    TEST_CASE(
        "a close that cannot take the fence keeps the row hidden until a "
        "fenced close") {
        dftu_utils_test::ScopedTestDir root("fence_close_enolck");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        // A live join: it shows only at a fenced record.
        writer.ok("putnf shared /s b 2");
        writer.ok("lockerrno enolck");
        const dstd::String refused = writer.call("close");
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.ok("lockerrno none");
        writer.ok("close");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
    }

    TEST_CASE("a writer that cannot take the fence at exit shows nothing") {
        dftu_utils_test::ScopedTestDir root("fence_exit_enolck");
        {
            Helper writer(root.path());
            writer.ok("put shared /s a 1");
            writer.ok("putnf shared /s b 2");
            writer.ok("lockerrno enolck");
            CHECK(writer.call("close").starts_with("ERR"));
            // The exit closes the writer again, fails the same way and lets
            // it go with nothing shown.
        }
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        Helper next(root.path());
        next.ok("put shared /s c 3");
        CHECK(value_of(reader, "shared", "/s", "c") == "3");
    }

    TEST_CASE("a join after settle is sealed by the close inside the fence") {
        dftu_utils_test::ScopedTestDir root("fence_close_join");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        const std::uint64_t before = change_count(root.path());
        writer.send("pause closesettled close");
        REQUIRE(writer.reply() == "PAUSED");
        // Joins the live copy after the close found nothing to show.
        CHECK(writer.call("putnf shared /s b 2") == "OK");
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        CHECK(change_count(root.path()) > before);
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE(
        "a staged erase at enqueue is recorded before the publish that ends "
        "the copy") {
        dftu_utils_test::ScopedTestDir root("fence_erase_enqueue");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("stage raw /s k v");
        writer.ok("stage raw /s k2 v2");
        writer.send("pause stagederase erase raw /s k");
        REQUIRE(writer.reply() == "PAUSED");
        // The publish that ends the building copy starts while the erase
        // holds the copy it picked.
        CHECK(writer.call("bg publish raw /s 0") == "OK");
        writer.send("GO");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"BG OK", "OK"});
        CHECK(value_of(reader, "raw", "/s", "k") == "-");
        CHECK(value_of(reader, "raw", "/s", "k2") == "v2");
    }

    TEST_CASE("a store open between the two renames of a replacement waits") {
        dftu_utils_test::ScopedTestDir root("fence_replace_gap");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
            Helper l(live);
            l.ok("put raw /x k live");
            l.ok("close");
        }
        Helper replacer(root.file("replacer"));
        Helper contender(root.file("contender"));
        replacer.ok("noexchange 1");
        replacer.send(dstd::fmt<"pause replacemoved replace {} {}">(
            staged.str(), live.str()));
        REQUIRE(replacer.reply() == "PAUSED");
        // The live path names nothing now. The open waits on the lifecycle
        // lock instead of making a root there.
        contender.send(dstd::fmt<"report contended open {}">(live.str()));
        REQUIRE(contender.reply() == at_line(internal::FencePoint::Contended));
        replacer.send("GO");
        CHECK(replacer.reply() == "OK");
        CHECK(contender.reply() == "OK");
        CHECK(value_of(contender, "raw", "/x", "k") == "staged");
        for (const dstd::String& name : names_in(root.path())) {
            INFO(name);
            if (name == ".live.root.lock") continue;
            CHECK_FALSE(name.starts_with(".live."));
        }
    }

    TEST_CASE("an adopt waits for a replacement of its source") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_replace");
        const dstd::Path from = root.file("from");
        const dstd::Path staged = root.file("staged");
        const dstd::Path into = root.file("into");
        {
            Helper s(staged);
            s.ok("put raw /n k new");
            s.ok("close");
            Helper f(from);
            f.ok("put raw /o k old");
            f.ok("close");
        }
        Helper replacer(root.file("replacer"));
        Helper adopter(root.file("adopter"));
        replacer.ok("noexchange 1");
        replacer.send(dstd::fmt<"pause replacemoved replace {} {}">(
            staged.str(), from.str()));
        REQUIRE(replacer.reply() == "PAUSED");
        adopter.send(
            dstd::fmt<"report contended adopt {} {}">(from.str(), into.str()));
        REQUIRE(adopter.reply() == at_line(internal::FencePoint::Contended));
        replacer.send("GO");
        CHECK(replacer.reply() == "OK");
        CHECK(adopter.reply() == "OK");
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/n", "k") == "new");
        CHECK(value_of(reader, "raw", "/o", "k") == "-");
    }

    TEST_CASE("a forced rebuild waits for the fence of another process") {
        dftu_utils_test::ScopedTestDir root("fence_remove_root");
        const dstd::Path live = root.file("live");
        Helper holder(live);
        Helper remover(root.file("remover"));
        holder.ok("put raw /x k v");
        holder.send("pause held drop raw /x");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send(dstd::fmt<"report contended removeroot {}">(live.str()));
        REQUIRE(remover.reply() == at_line(internal::FencePoint::Contended));
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(remover.reply() == "OK removed");
        CHECK_FALSE(dstd::fs::exists(live.view()).value_or(true));
        // The old handle refuses to write into the removed root.
        CHECK(holder.call("put raw /y k late").starts_with("ERR"));
        for (const dstd::String& name : names_in(root.path())) {
            INFO(name);
            if (name == ".live.root.lock") continue;
            CHECK_FALSE(name.starts_with(".live."));
        }
    }

    TEST_CASE("a close that waits for a foreign retire closes as retired") {
        dftu_utils_test::ScopedTestDir root("fence_close_retired");
        const dstd::Path live = root.file("live");
        Helper holder(live);
        Helper remover(root.file("remover"));
        holder.ok("put raw /x k v");
        // The root is in the container, so its lock file still has a link.
        remover.send(dstd::fmt<"pause retiremoved removeroot {}">(live.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // The close finds no root at the path and waits for the lifecycle
        // lock that the remover holds until the container is gone.
        holder.send("report contended close");
        REQUIRE(holder.reply() == at_line(internal::FencePoint::Contended));
        remover.send("GO");
        CHECK(remover.reply() == "OK removed");
        CHECK(holder.reply() == "OK");
    }

    TEST_CASE("adopt and replace are refused without flock") {
        dftu_utils_test::ScopedTestDir root("fence_no_flock_roots");
        const dstd::Path from = root.file("from");
        const dstd::Path staged = root.file("staged");
        const dstd::Path into = root.file("into");
        {
            Helper f(from);
            f.ok("put raw /a k from");
            f.ok("close");
            Helper s(staged);
            s.ok("put raw /a k staged");
            s.ok("close");
        }
        ::setenv(common::constants::store::STORE_SINGLE_WRITER_ENV, "1", 1);
        internal::set_lock_errno(ENOTSUP);
        auto adopted = Store::adopt(from, into);
        auto replaced = internal::replace_dir(staged, from);
        internal::set_lock_errno(0);
        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
        REQUIRE_FALSE(adopted.has_value());
        CHECK(adopted.error().is(dstd::Condition::Unsupported));
        REQUIRE_FALSE(replaced.has_value());
        CHECK(replaced.error().is(dstd::Condition::Unsupported));
        CHECK_FALSE(dstd::fs::exists(into.view()).value_or(true));
        // The refused replacement gave its tree back.
        Helper reader(from);
        CHECK(value_of(reader, "raw", "/a", "k") == "from");
        Helper kept(staged);
        CHECK(value_of(kept, "raw", "/a", "k") == "staged");
    }

    TEST_CASE("store aliases in one process share one fence without flock") {
        dftu_utils_test::ScopedTestDir root("fence_alias_local");
        const dstd::Path real = root.file("real");
        const dstd::Path alias = root.file("alias");
        REQUIRE(dstd::fs::create_directory(real.view()).has_value());
        REQUIRE(::symlink(real.c_str(), alias.c_str()) == 0);
        ::setenv(common::constants::store::STORE_SINGLE_WRITER_ENV, "1", 1);
        internal::set_lock_errno(ENOTSUP);
        {
            auto opened_real = Store::open(real);
            auto opened_alias = Store::open(alias);
            REQUIRE(opened_real.has_value());
            REQUIRE(opened_alias.has_value());
            Store& first = *opened_real;
            Store& second = *opened_alias;
            const Namespace ns_first = make_ns(first, "dftu.fence.alias");
            const Namespace ns_second = make_ns(second, "dftu.fence.alias");
            AliasProbe& probe = alias_probe();
            probe.pause_next.store(true);
            internal::set_fence_probe(&on_alias_point);
            std::atomic<bool> first_ok{false};
            std::atomic<bool> second_ok{false};
            std::atomic<bool> second_done{false};
            dstd::Thread holder(
                [&] { first_ok = publish_one(first, ns_first, "/a"); });
            bool held = false;
            {
                std::unique_lock<std::mutex> lock(probe.mutex);
                held = probe.changed.wait_for(lock, std::chrono::seconds(60),
                                              [&] { return probe.held; });
            }
            CHECK(held);
            dstd::Thread other([&] {
                second_ok = publish_one(second, ns_second, "/b");
                std::lock_guard<std::mutex> lock(probe.mutex);
                second_done = true;
                probe.changed.notify_all();
            });
            bool waited = false;
            {
                std::unique_lock<std::mutex> lock(probe.mutex);
                probe.changed.wait_for(lock, std::chrono::seconds(60), [&] {
                    return probe.waited || second_done.load();
                });
                waited = probe.waited;
                probe.released = true;
                probe.changed.notify_all();
            }
            holder.join();
            other.join();
            internal::set_fence_probe(nullptr);
            CHECK(waited);
            CHECK(first_ok.load());
            CHECK(second_ok.load());
        }
        internal::set_lock_errno(0);
        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
    }

    TEST_CASE("close_all reports a failure when two closes cannot fence") {
        dftu_utils_test::ScopedTestDir root("fence_close_all_fail");
        auto one = Store::open(root.file("one"));
        auto two = Store::open(root.file("two"));
        REQUIRE(one.has_value());
        REQUIRE(two.has_value());
        CHECK(publish_one(*one, make_ns(*one, "dftu.fence.closeall"), "/a"));
        CHECK(publish_one(*two, make_ns(*two, "dftu.fence.closeall"), "/b"));
        internal::set_lock_errno(ENOLCK);
        auto failed = Store::close_all();
        internal::set_lock_errno(0);
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().is(dstd::Condition::Timeout));
        // Both writers stayed, and a close with the fence ends them.
        CHECK(Store::close_all().has_value());
    }

    TEST_CASE("a publish waits for a building batch admitted before it") {
        dftu_utils_test::ScopedTestDir root("fence_admitted_publish");
        Helper writer(root.path());
        Helper reader(root.path());
        for (const char* form : {"put", "erase"}) {
            INFO(form);
            const bool erase = dstd::StringView(form) == "erase";
            const dstd::String scope = dstd::fmt<"/{}">(form);
            writer.ok(dstd::fmt<"stage raw {} k v">(scope));
            // The batch has its copy and has not appended or queued yet.
            writer.send(
                erase ? dstd::fmt<"pause admitted stageerase raw {} k">(scope)
                      : dstd::fmt<"pause admitted stage raw {} k2 v2">(scope));
            REQUIRE(writer.reply() == "PAUSED");
            writer.send(
                dstd::fmt<"report landwait bg publish raw {} 0">(scope));
            CHECK(writer.replies(2) ==
                  dstd::Vector<dstd::String>{
                      at_line(internal::FencePoint::LandWait), "OK"});
            writer.send("GO");
            CHECK(writer.replies(2) ==
                  dstd::Vector<dstd::String>{"BG OK", "OK"});
            CHECK(info_of(reader, "raw", scope).state == READY);
            if (erase) {
                CHECK(value_of(reader, "raw", scope, "k") == "-");
            } else {
                CHECK(value_of(reader, "raw", scope, "k") == "v");
                CHECK(value_of(reader, "raw", scope, "k2") == "v2");
            }
        }
    }

    TEST_CASE("a close waits for a join admitted before its seal") {
        dftu_utils_test::ScopedTestDir root("fence_admitted_close");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        // The close settled, so its settle waits for nothing; the join is
        // admitted after it and before the close freezes the writer.
        writer.send("pause closesettled bg close");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.send("pause admitted bg putnf shared /s b 2");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.call("report landwait pid");
        writer.send("GO closesettled");
        CHECK(writer.reply() == at_line(internal::FencePoint::LandWait));
        // The close froze the writer: a later join is refused or goes to a
        // writer of its own, and is never sealed out.
        const dstd::String later = writer.call("putnf shared /s c 3");
        INFO(later);
        writer.send("GO admitted");
        CHECK(writer.replies(2) ==
              dstd::Vector<dstd::String>{"BG OK", "BG OK"});
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        if (later == "OK") {
            writer.ok("close");
            CHECK(value_of(reader, "shared", "/s", "c") == "3");
        } else {
            CHECK(condition_of(later) ==
                  static_cast<int>(dstd::Condition::InvalidArgument));
            CHECK(value_of(reader, "shared", "/s", "c") == "-");
        }
    }

    TEST_CASE("a flush waits for shown batches that another record drained") {
        dftu_utils_test::ScopedTestDir root("fence_pending_drained");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        // One flush settled and has not checked for shown batches yet.
        writer.send("pause flushsettled bg flush");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // Another flush took the shown batch off the queue inside the fence
        // and has not written its record.
        writer.send("pause pendingdrained bg flush");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        const dstd::String pid = writer.call("report localwait pid");
        REQUIRE(pid.starts_with("OK "));
        // The first flush still finds the drained batch and waits for the
        // fence, so it cannot return before the record is down.
        writer.send("GO flushsettled");
        CHECK(writer.reply() == at_line(internal::FencePoint::LocalWait));
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("GO pendingdrained");
        CHECK(writer.replies(2) ==
              dstd::Vector<dstd::String>{"BG OK", "BG OK"});
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE(
        "a failed second rename that rolls back keeps both trees and the old "
        "handle") {
        dftu_utils_test::ScopedTestDir root("fence_replace_rollback");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
        }
        Helper holder(live);
        holder.ok("put shared /s a 1");
        // A live join that only a fenced record shows.
        holder.ok("putnf shared /s b 2");
        Helper replacer(root.file("replacer"));
        replacer.ok("noexchange 1");
        replacer.ok("failrename");
        // The old root is out of its path, and the new one is not in place.
        replacer.send(dstd::fmt<"pause replacemoved replace {} {}">(
            staged.str(), live.str()));
        REQUIRE(replacer.reply() == "PAUSED");
        // A close in the gap waits for the fence that the replace holds.
        holder.send("report contended bg close");
        CHECK(sorted(holder.replies(2)) ==
              sorted({at_line(internal::FencePoint::Contended), "OK"}));
        replacer.send("GO");
        const dstd::String refused = replacer.reply();
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // The rollback put the old root back, so the close finds it and
        // its join shows.
        CHECK(holder.reply() == "BG OK");
        // The staged tree went back to its place.
        Helper kept(staged);
        CHECK(value_of(kept, "raw", "/x", "k") == "staged");
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK(value_of(reader, "raw", "/x", "k") == "-");
    }

    TEST_CASE(
        "a replacement through a symlink moves the target and an open of the "
        "alias between the renames makes nothing") {
        dftu_utils_test::ScopedTestDir root("fence_replace_alias");
        const dstd::Path live = root.file("live");
        const dstd::Path alias = root.file("alias");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
            Helper l(live);
            l.ok("put raw /x k live");
            l.ok("close");
        }
        REQUIRE(::symlink(live.c_str(), alias.c_str()) == 0);
        Helper replacer(root.file("replacer"));
        Helper contender(root.file("contender"));
        replacer.ok("noexchange 1");
        replacer.send(dstd::fmt<"pause replacemoved replace {} {}">(
            staged.str(), alias.str()));
        REQUIRE(replacer.reply() == "PAUSED");
        // The alias names nothing now. Its open neither makes a root in the
        // gap nor takes a lifecycle lock of its own name.
        const dstd::String gap =
            contender.call(dstd::fmt<"open {}">(alias.str()));
        INFO(gap);
        CHECK(condition_of(gap) ==
              static_cast<int>(dstd::Condition::InvalidArgument));
        replacer.send("GO");
        CHECK(replacer.reply() == "OK");
        struct stat link_stat{};
        REQUIRE(::lstat(alias.c_str(), &link_stat) == 0);
        CHECK(S_ISLNK(link_stat.st_mode));
        Helper reader(alias);
        CHECK(value_of(reader, "raw", "/x", "k") == "staged");
        for (const dstd::String& name : names_in(root.path())) {
            INFO(name);
            CHECK(name != ".alias.root.lock");
            if (name == ".live.root.lock") continue;
            CHECK_FALSE(name.starts_with(".live."));
        }
    }

    TEST_CASE("a root swap between the writer check and its file create") {
        dftu_utils_test::ScopedTestDir root("fence_writer_swap");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
            Helper l(live);
            l.ok("put raw /x k live");
            l.ok("close");
        }
        const std::size_t staged_files = data_files_in(staged).size();
        Helper writer(live);
        Helper replacer(root.file("replacer"));
        // The first put of this process makes its writer. It does not flush:
        // a publish after the lifecycle lock is let go can lose the fence to
        // the replace.
        writer.send("pause writerchecked putnf raw /y k late");
        REQUIRE(writer.reply() == "PAUSED");
        // The writer makes its data file under the lifecycle lock of the
        // root, so the replace waits until the file is in the old root.
        replacer.send(dstd::fmt<"report contended replace {} {}">(staged.str(),
                                                                  live.str()));
        CHECK(replacer.reply() == at_line(internal::FencePoint::Contended));
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        CHECK(replacer.reply() == "OK");
        // The old root went with its file, and its handle refuses to write.
        const dstd::String late = writer.call("put raw /z k later");
        INFO(late);
        CHECK(late.starts_with("ERR"));
        // No data file of the old root's writer landed in the new root.
        CHECK(data_files_in(live).size() == staged_files);
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "staged");
        CHECK(value_of(reader, "raw", "/y", "k") == "-");
    }

    TEST_CASE("two closes of one store share one close, in either order") {
        dftu_utils_test::ScopedTestDir root("fence_one_close");
        Helper writer(root.path());
        Helper reader(root.path());
        for (const bool close_first : {true, false}) {
            INFO(close_first);
            const dstd::String scope = close_first ? "/s1" : "/s2";
            writer.ok(dstd::fmt<"put shared {} a 1">(scope));
            // A join holds the admission window of the close.
            writer.send(dstd::fmt<"pause admitted putnf shared {} b 2">(scope));
            REQUIRE(writer.reply() == "PAUSED");
            const dstd::String first = close_first ? "close" : "closeall";
            const dstd::String second = close_first ? "closeall" : "close";
            writer.send(dstd::fmt<"report landwait bg {}">(first));
            CHECK(sorted(writer.replies(2)) ==
                  sorted({at_line(internal::FencePoint::LandWait), "OK"}));
            // The second close waits for the first and returns its result.
            writer.send(dstd::fmt<"report closewait bg {}">(second));
            CHECK(sorted(writer.replies(2)) ==
                  sorted({at_line(internal::FencePoint::CloseWait), "OK"}));
            CHECK(value_of(reader, "shared", scope, "b") == "-");
            writer.send("GO");
            CHECK(sorted(writer.replies(3)) ==
                  sorted({"BG OK", "BG OK", "OK"}));
            CHECK(value_of(reader, "shared", scope, "a") == "1");
            CHECK(value_of(reader, "shared", scope, "b") == "2");
        }
    }

    TEST_CASE("a flush waits for a plain batch admitted before it") {
        dftu_utils_test::ScopedTestDir root("fence_admitted_flush");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.send("pause admitted putnf shared /s b 2");
        REQUIRE(writer.reply() == "PAUSED");
        writer.send("report landwait bg flush");
        CHECK(sorted(writer.replies(2)) ==
              sorted({at_line(internal::FencePoint::LandWait), "OK"}));
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        writer.send("GO");
        CHECK(sorted(writer.replies(2)) == sorted({"BG OK", "OK"}));
        // The flush returned after the batch, so a reader sees it.
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE("a close waits for a big value admitted before its write") {
        dftu_utils_test::ScopedTestDir root("fence_admitted_big");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.send("pause bigwrite bigput shared /s big");
        REQUIRE(writer.reply() == "PAUSED");
        writer.send("report landwait bg close");
        CHECK(sorted(writer.replies(2)) ==
              sorted({at_line(internal::FencePoint::LandWait), "OK"}));
        writer.send("GO");
        CHECK(sorted(writer.replies(2)) == sorted({"BG OK", "OK"}));
        CHECK(value_of(reader, "shared", "/s", "big") ==
              dstd::String(std::size_t{2} << 20, 'b'));
    }

    TEST_CASE("a close appends its summary in its own root") {
        dftu_utils_test::ScopedTestDir root("fence_summary_root");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper s(staged);
            s.ok("put raw /x k staged");
            s.ok("close");
        }
        const std::uint64_t staged_summary = summary_size(staged);
        REQUIRE(staged_summary > 0);
        Helper writer(live);
        writer.ok("put raw /y k v");
        // The footer record is down and the data file is not closed.
        writer.send("pause footermarked close");
        REQUIRE(writer.reply() == "PAUSED");
        Helper replacer(root.file("replacer"));
        CHECK(replacer.call(dstd::fmt<"replace {} {}">(staged.str(),
                                                       live.str())) == "OK");
        writer.send("GO");
        CHECK(writer.reply() == "OK");
        // The summary of the old root's writer went with the old root.
        CHECK(summary_size(live) == staged_summary);
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "staged");
    }

    TEST_CASE("a retire whose rename fails leaves the root and its handles") {
        dftu_utils_test::ScopedTestDir root("fence_retire_fails");
        const dstd::Path live = root.file("live");
        // The remover is the holder's process, so a retired mark would reach
        // the holder's handle.
        Helper holder(live);
        holder.ok("put shared /s a 1");
        // A live join that only a fenced record shows.
        holder.ok("putnf shared /s b 2");
        holder.ok("failretire");
        const dstd::String refused =
            holder.call(dstd::fmt<"removeroot {}">(live.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // The root stays at its path and its handle is still current.
        holder.ok("close");
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE("an adopt whose source rename fails leaves the source handles") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_retire_fails");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put shared /s a 1");
        holder.ok("putnf shared /s b 2");
        holder.ok("failretire");
        const dstd::String refused =
            holder.call(dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(dstd::fs::exists(from.view()).value_or(false));
        // The adopt moved the data file back, so the handle of the source
        // closes in its own root and the destination has none of its rows.
        holder.ok("close");
        Helper source(from);
        CHECK(value_of(source, "shared", "/s", "a") == "1");
        CHECK(value_of(source, "shared", "/s", "b") == "2");
        Helper reader(into);
        CHECK(value_of(reader, "shared", "/s", "a") == "-");
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
        CHECK(value_of(reader, "raw", "/b", "k") == "into");
    }

    TEST_CASE("a tree removal whose store retire fails keeps the tree") {
        dftu_utils_test::ScopedTestDir root("fence_tree_retire_fails");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / "store";
        Helper holder(live);
        holder.ok("put shared /s a 1");
        holder.ok("putnf shared /s b 2");
        holder.ok("failretire");
        const dstd::String refused =
            holder.call(dstd::fmt<"removetree {} {}">(tree.str(), live.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(dstd::fs::exists(live.view()).value_or(false));
        holder.ok("close");
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE(
        "an erase of a copy that no record showed takes a generation above "
        "another process") {
        dftu_utils_test::ScopedTestDir root("fence_erase_deferred");
        Helper a(root.path());
        Helper b(root.path());
        Helper reader(root.path());
        // A's copy has no generation from a fence yet, and its extent is
        // open.
        a.ok("putnf shared /s k1 1");
        b.ok("put shared /s x 1");
        // The erase is queued before A's extent is sealed.
        a.ok("erase shared /s k1");
        const auto gens = gens_of(reader, "shared", "/s");
        REQUIRE(gens.size() == 2);
        CHECK(gens[0] != gens[1]);
        CHECK(value_of(reader, "shared", "/s", "x") == "1");
        CHECK(value_of(reader, "shared", "/s", "k1") == "-");
    }

    TEST_CASE("a flush whose fenced view cannot open keeps its batches") {
        if (::geteuid() == 0) return;  // root reads a file of mode 0
        dftu_utils_test::ScopedTestDir root("fence_flush_view_retry");
        Helper b(root.path());
        // B's writer opens before A's file exists, so B holds it not open.
        b.ok("putnf shared /s k v");
        Helper a(root.path());
        a.ok("put raw /a k v");
        const dstd::Vector<dstd::String> before = names_in(root.path());
        dstd::Vector<dstd::Path> data_files;
        for (const dstd::String& name : before) {
            if (name.ends_with(".dfs")) data_files.push_back(root.file(name));
        }
        REQUIRE(data_files.size() == 2);
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0) == 0);
        }
        const dstd::String refused = b.call("flush");
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0644) == 0);
        }
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // Nothing latched and nothing was lost: the next flush records it.
        b.ok("flush");
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "k") == "v");
        CHECK(value_of(reader, "raw", "/a", "k") == "v");
    }

    TEST_CASE("a copied root with the same store id retires the old handle") {
        dftu_utils_test::ScopedTestDir root("fence_copied_root");
        const dstd::Path live = root.file("live");
        const dstd::Path copy = root.file("copy");
        Helper holder(live);
        holder.ok("put raw /x k live");
        REQUIRE(dstd::fs::copy_tree(live.view(), copy.view(),
                                    dstd::fs::CopyMode::Overwrite)
                    .has_value());
        Helper replacer(root.file("replacer"));
        CHECK(replacer.call(
                  dstd::fmt<"replace {} {}">(copy.str(), live.str())) == "OK");
        // The new root has the old id and the old marker, but not the old
        // inode, so the old handle refuses to write into it.
        CHECK(holder.call("put raw /y k late").starts_with("ERR"));
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "live");
        CHECK(value_of(reader, "raw", "/y", "k") == "-");
    }

    TEST_CASE("an adopt refuses a source with a data file still open") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_live");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        Helper writer(from);
        writer.ok("put raw /a k from");
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper adopter(root.file("adopter"));
        const dstd::String refused = adopter.call(
            dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("is not closed") != dstd::String::npos);
        // Nothing moved and the source stays live.
        writer.ok("put raw /z k late");
        writer.ok("flush");
        CHECK(value_of(writer, "raw", "/z", "k") == "late");
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "-");
        CHECK(value_of(reader, "raw", "/b", "k") == "into");
    }

    TEST_CASE("a writer of an adopted source between the move and the retire") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_retire");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        Helper writer(from);
        writer.ok("put raw /a k from");
        // Adopt moves closed files only. The next put opens a new writer,
        // after the adopt listed the files.
        writer.ok("close");
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper adopter(root.file("adopter"));
        adopter.send(dstd::fmt<"pause adoptmoved adoptretire {} {}">(
            from.str(), into.str()));
        REQUIRE(adopter.reply() == "PAUSED");
        // The writer's flush waits on the fence that the adopt holds.
        writer.send("report contended put raw /z k late");
        REQUIRE(writer.reply() == at_line(internal::FencePoint::Contended));
        adopter.send("GO");
        CHECK(adopter.reply() == "OK");
        // The source is retired: the late put is refused, not lost silently.
        const dstd::String late = writer.reply();
        INFO(late);
        CHECK(late.starts_with("ERR"));
        CHECK_FALSE(dstd::fs::exists(from.view()).value_or(true));
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "from");
        CHECK(value_of(reader, "raw", "/b", "k") == "into");
        CHECK(value_of(reader, "raw", "/z", "k") == "-");
    }

    TEST_CASE(
        "a remove without flock waits for an in-process publisher in the "
        "fence") {
        dftu_utils_test::ScopedTestDir root("fence_remove_no_flock");
        const dstd::Path dir = root.file("live");
        ::setenv(common::constants::store::STORE_SINGLE_WRITER_ENV, "1", 1);
        internal::set_lock_errno(ENOTSUP);
        {
            auto opened = Store::open(dir);
            REQUIRE(opened.has_value());
            Store store = std::move(*opened);
            const Namespace ns = make_ns(store, "dftu.fence.remove");
            AliasProbe& probe = alias_probe();
            {
                std::lock_guard<std::mutex> lock(probe.mutex);
                probe.held = false;
                probe.waited = false;
                probe.released = false;
            }
            probe.pause_next.store(true);
            internal::set_fence_probe(&on_alias_point);
            std::atomic<bool> published{false};
            dstd::Thread holder(
                [&] { published = publish_one(store, ns, "/a"); });
            bool held = false;
            {
                std::unique_lock<std::mutex> lock(probe.mutex);
                held = probe.changed.wait_for(lock, std::chrono::seconds(60),
                                              [&] { return probe.held; });
            }
            CHECK(held);
            std::atomic<bool> removed_done{false};
            dstd::Expected<bool, dstd::Error> removed = false;
            dstd::Thread remover([&] {
                removed = internal::remove_root(dir);
                std::lock_guard<std::mutex> lock(probe.mutex);
                removed_done = true;
                probe.changed.notify_all();
            });
            bool waited = false;
            {
                std::unique_lock<std::mutex> lock(probe.mutex);
                probe.changed.wait_for(lock, std::chrono::seconds(60), [&] {
                    return probe.waited || removed_done.load();
                });
                waited = probe.waited;
                // The removal has not run while the publisher holds the
                // fence.
                CHECK_FALSE(removed_done.load());
                probe.released = true;
                probe.changed.notify_all();
            }
            holder.join();
            remover.join();
            internal::set_fence_probe(nullptr);
            CHECK(waited);
            CHECK(published.load());
            REQUIRE(removed.has_value());
            CHECK(*removed);
            CHECK_FALSE(dstd::fs::exists(dir.view()).value_or(true));
            // The handle of the removed root refuses to write.
            CHECK_FALSE(publish_one(store, ns, "/b"));
        }
        internal::set_lock_errno(0);
        ::unsetenv(common::constants::store::STORE_SINGLE_WRITER_ENV);
    }

    TEST_CASE("a flush that waits for a record that fails returns its error") {
        dftu_utils_test::ScopedTestDir root("fence_latched_wait");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.latchwait");
        REQUIRE(publish_one(store, ns, "/a"));
        Batch batch = store.batch(ns, ScopeKey::file("/b"));
        batch.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        AliasProbe& probe = alias_probe();
        {
            std::lock_guard<std::mutex> lock(probe.mutex);
            probe.held = false;
            probe.waited = false;
            probe.released = false;
        }
        probe.pause_next.store(true);
        engine::CommitterTestHook::fail_next_record(true);
        internal::set_fence_probe(&on_alias_point);
        std::atomic<bool> first_failed{false};
        std::atomic<bool> second_failed{false};
        std::atomic<bool> second_done{false};
        // The first flush holds the fence before its record, which fails.
        dstd::Thread first(
            [&] { first_failed = !run(store.flush()).has_value(); });
        bool held = false;
        {
            std::unique_lock<std::mutex> lock(probe.mutex);
            held = probe.changed.wait_for(lock, std::chrono::seconds(60),
                                          [&] { return probe.held; });
        }
        CHECK(held);
        // The second flush saw the batch pending and waits for the fence.
        // When it gets the fence nothing is left to show.
        dstd::Thread second([&] {
            second_failed = !run(store.flush()).has_value();
            std::lock_guard<std::mutex> lock(probe.mutex);
            second_done = true;
            probe.changed.notify_all();
        });
        bool waited = false;
        {
            std::unique_lock<std::mutex> lock(probe.mutex);
            probe.changed.wait_for(lock, std::chrono::seconds(60), [&] {
                return probe.waited || second_done.load();
            });
            waited = probe.waited;
            probe.released = true;
            probe.changed.notify_all();
        }
        first.join();
        second.join();
        internal::set_fence_probe(nullptr);
        engine::CommitterTestHook::fail_next_record(false);
        CHECK(waited);
        CHECK(first_failed.load());
        CHECK(second_failed.load());
        engine::CommitterTestHook::reset();
        // The close reports the error that the failed record latched.
        CHECK_FALSE(run(store.close()).has_value());
    }

    TEST_CASE(
        "a flush with nothing to show returns the error a record latched") {
        dftu_utils_test::ScopedTestDir root("fence_latched_error");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.latched");
        REQUIRE(publish_one(store, ns, "/a"));
        Batch batch = store.batch(ns, ScopeKey::file("/b"));
        batch.put(view_of("k"), view_of("v"));
        REQUIRE(run(store.commit(std::move(batch))).has_value());
        engine::CommitterTestHook::fail_next_record(true);
        auto first = run(store.flush());
        engine::CommitterTestHook::fail_next_record(false);
        CHECK_FALSE(first.has_value());
        // Nothing is left to show, and the error stays.
        auto second = run(store.flush());
        CHECK_FALSE(second.has_value());
        engine::CommitterTestHook::reset();
        // The close reports the error that the failed record latched.
        CHECK_FALSE(run(store.close()).has_value());
    }

    TEST_CASE(
        "a flush that finds the record of another flush unsynced syncs it") {
        dftu_utils_test::ScopedTestDir root("fence_ticket_join");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = durable_ns(store);
        put_one(store, ns, "/d", "first", "v");
        // Flush A wrote its record inside the fence and let the fence go,
        // and has not synced the record.
        OwnFlush first;
        REQUIRE(first.start(store, ns, internal::FencePoint::FlushRecorded,
                            AFTER_DRAIN));
        const std::uint64_t at_pause = engine::CommitterTestHook::syncs();
        // Flush B finds nothing to record, and still returns only once a
        // sync covered the record of A.
        CHECK(run(store.flush()).has_value());
        CHECK(engine::CommitterTestHook::syncs() > at_pause);
        CHECK(first.finish() == 1);
        CHECK(run(store.close()).has_value());
    }

    TEST_CASE("a flush whose file closes between its record and its sync") {
        dftu_utils_test::ScopedTestDir root("fence_ticket_close");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = durable_ns(store);
        put_one(store, ns, "/d", "first", "v");
        OwnFlush first;
        REQUIRE(first.start(store, ns, internal::FencePoint::FlushRecorded,
                            AFTER_DRAIN));
        // The close syncs, records, writes its footer and lets the data
        // file go. The flush then finds its record synced by the close.
        CHECK(run(store.close()).has_value());
        CHECK(first.finish() == 1);
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/d", "k0") == "v");
    }

    TEST_CASE("the release of a data file waits for the sync of a flush") {
        dftu_utils_test::ScopedTestDir root("fence_ticket_release");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = durable_ns(store);
        put_one(store, ns, "/d", "first", "v");
        // Flush A holds the sync lock and has not synced.
        OwnFlush first;
        REQUIRE(first.start(store, ns, internal::FencePoint::TicketSync,
                            AFTER_RECORD));
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        // The close reaches the release of the descriptor and waits there.
        CHECK(wait_seen(internal::FencePoint::ReleaseWait));
        CHECK(closed.load() == -1);
        CHECK(first.finish() == 1);
        closer.join();
        CHECK(closed.load() == 1);
    }

    TEST_CASE("a close whose data sync fails shows none of its batches") {
        dftu_utils_test::ScopedTestDir root("fence_prepare_fails");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = durable_ns(store);
        put_one(store, ns, "/s", "a", "1");
        REQUIRE(run(store.flush()).has_value());
        put_one(store, ns, "/s", "b", "2");
        const std::uint64_t count = change_count(root.path());
        // The sync of the queued data in the close fails.
        engine::CommitterTestHook::reset();
        internal::set_fence_probe([](internal::FencePoint point) {
            if (point == internal::FencePoint::CloseSyncing) {
                engine::CommitterTestHook::fail_next_sync(true);
            }
        });
        CHECK_FALSE(run(store.close()).has_value());
        internal::set_fence_probe(nullptr);
        engine::CommitterTestHook::reset();
        // The data was never synced, so no record names it and nothing was
        // counted; the writer is gone, and a second close has nothing to do.
        CHECK(change_count(root.path()) == count);
        CHECK(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/s", "a") == "1");
        CHECK(value_of(reader, "durable", "/s", "b") == "-");
    }

    TEST_CASE("a close that waits for a failed close returns its error") {
        dftu_utils_test::ScopedTestDir root("fence_close_wait_error");
        Helper writer(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        // The first close wrote its last record and footer blocks.
        writer.send("pause closerecorded bg close");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // close_all finds the close in flight, though the writer is off the
        // state, and waits for it.
        writer.send("report closewait bg closeall");
        CHECK(sorted(writer.replies(2)) ==
              sorted({at_line(internal::FencePoint::CloseWait), "OK"}));
        // The footer record cannot take the fence, so the first close fails.
        writer.ok("lockerrno enolck");
        writer.send("GO");
        const dstd::Vector<dstd::String> ends = writer.replies(2);
        writer.ok("lockerrno none");
        INFO(ends[0]);
        INFO(ends[1]);
        CHECK(ends[0].starts_with("BG ERR"));
        CHECK(ends[0] == ends[1]);
    }

    TEST_CASE("a close leaves a writer made after it started") {
        dftu_utils_test::ScopedTestDir root("fence_close_generation");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        writer.send("pause closerecorded bg close");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.send("report closewait bg close");
        CHECK(sorted(writer.replies(2)) ==
              sorted({at_line(internal::FencePoint::CloseWait), "OK"}));
        // A batch after both closes started makes a writer of its own.
        writer.ok("putnf shared /s c 3");
        writer.send("GO");
        CHECK(writer.replies(2) ==
              dstd::Vector<dstd::String>{"BG OK", "BG OK"});
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        const std::uint64_t summary = summary_size(root.path());
        writer.ok("close");
        CHECK(summary_size(root.path()) > summary);
        CHECK(value_of(reader, "shared", "/s", "c") == "3");
    }

    TEST_CASE(
        "a close that took its scope before a writer was made leaves it") {
        dftu_utils_test::ScopedTestDir root("fence_close_scope");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        writer.send("pause closestart bg close");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // While the first close waits before its look at the state, another
        // close ends the writer it saw and a batch makes a new one.
        writer.ok("close");
        writer.ok("putnf shared /s c 3");
        const std::uint64_t summary = summary_size(root.path());
        writer.send("GO");
        CHECK(writer.reply() == "BG OK");
        CHECK(summary_size(root.path()) == summary);
        writer.ok("close");
        CHECK(summary_size(root.path()) > summary);
        CHECK(value_of(reader, "shared", "/s", "c") == "3");
    }

    TEST_CASE("a close whose fenced view cannot open keeps its batches") {
        if (::geteuid() == 0) return;  // root reads a file of mode 0
        dftu_utils_test::ScopedTestDir root("fence_close_view_retry");
        Helper b(root.path());
        // B's writer opens before A's file exists, so B holds it not open.
        b.ok("putnf shared /s k v");
        Helper a(root.path());
        a.ok("put raw /a k v");
        dstd::Vector<dstd::Path> data_files;
        for (const dstd::String& name : names_in(root.path())) {
            if (name.ends_with(".dfs")) data_files.push_back(root.file(name));
        }
        REQUIRE(data_files.size() == 2);
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0) == 0);
        }
        const std::uint64_t count = change_count(root.path());
        const dstd::String refused = b.call("close");
        for (const dstd::Path& file : data_files) {
            REQUIRE(::chmod(file.c_str(), 0644) == 0);
        }
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // The close failed before its count, and the writer stays with its
        // batches, so the retry records them.
        CHECK(change_count(root.path()) == count);
        b.ok("close");
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "k") == "v");
        CHECK(value_of(reader, "raw", "/a", "k") == "v");
    }

    TEST_CASE(
        "a close waits for a big batch between its values and its append") {
        dftu_utils_test::ScopedTestDir root("fence_big_placed");
        Helper writer(root.path());
        Helper reader(root.path());
        writer.ok("put shared /s a 1");
        writer.send("pause closesettled bg close");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // The big value is in the data file, and the rest of the batch is
        // not in an extent yet.
        writer.send("pause bigplaced bg bigput shared /s big");
        CHECK(sorted(writer.replies(2)) ==
              dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.call("report landwait pid");
        // The close sets its flag and waits for the batch to land.
        writer.send("GO closesettled");
        CHECK(writer.reply() == at_line(internal::FencePoint::LandWait));
        writer.send("GO bigplaced");
        CHECK(writer.replies(2) ==
              dstd::Vector<dstd::String>{"BG OK", "BG OK"});
        CHECK(value_of(reader, "shared", "/s", "big") ==
              dstd::String(std::size_t{2} << 20, 'b'));
    }

    TEST_CASE("an adopt whose data file move fails moves nothing") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_move_fails");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        holder.ok("put raw /b k 2");
        holder.ok("close");
        REQUIRE(data_files_in(from).size() == 2);
        holder.ok("failmove 2");
        const dstd::String refused =
            holder.call(dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // The first file, which moved, went back.
        CHECK(data_files_in(from).size() == 2);
        Helper source(from);
        CHECK(value_of(source, "raw", "/a", "k") == "1");
        CHECK(value_of(source, "raw", "/b", "k") == "2");
        Helper target(into);
        CHECK(value_of(target, "raw", "/a", "k") == "-");
        CHECK(value_of(target, "raw", "/b", "k") == "-");
        CHECK(value_of(target, "raw", "/c", "k") == "into");
    }

    TEST_CASE("a tree removal leaves a store opened after its rename") {
        dftu_utils_test::ScopedTestDir root("fence_tree_moved");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / "store";
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {} {}">(tree.str(),
                                                                   live.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // The tree left its path with the lock files of its roots; an open
        // now makes a tree and a store of its own.
        {
            Helper later(live);
            later.ok("put shared /s b 2");
            later.ok("close");
        }
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "-");
    }

    TEST_CASE("a copied tree with a hard-linked lock file is another root") {
        dftu_utils_test::ScopedTestDir root("fence_linked_lock");
        const dstd::Path live = root.file("live");
        const dstd::Path copy = root.file("copy");
        const dstd::Path aside = root.file("aside");
        Helper holder(live);
        holder.ok("put raw /x k live");
        REQUIRE(dstd::fs::copy_tree(live.view(), copy.view(),
                                    dstd::fs::CopyMode::Overwrite)
                    .has_value());
        // The copy has the lock file of the live root under its name.
        const dstd::Path copy_lock = copy / dstd::StringView(".publish.lock");
        const dstd::Path live_lock = live / dstd::StringView(".publish.lock");
        REQUIRE(::unlink(copy_lock.c_str()) == 0);
        REQUIRE(::link(live_lock.c_str(), copy_lock.c_str()) == 0);
        REQUIRE(::rename(live.c_str(), aside.c_str()) == 0);
        REQUIRE(::rename(copy.c_str(), live.c_str()) == 0);
        // The lock file at the path is the one the holder took, but the
        // directory is not its root, so the holder refuses to write.
        CHECK(holder.call("put raw /y k late").starts_with("ERR"));
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/x", "k") == "live");
        CHECK(value_of(reader, "raw", "/y", "k") == "-");
    }

    TEST_CASE("a durable erase syncs its record after the fence") {
        dftu_utils_test::ScopedTestDir root("fence_erase_sync_after");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/e", "k", "v");
        REQUIRE(run(store.flush()).has_value());
        Helper other(root.path());
        arm_pause(internal::FencePoint::TicketSync);
        std::atomic<int> erased{-1};
        dstd::Thread eraser([&] {
            dstd::String end("k");
            end += '\0';
            erased.store(store.erase(durable, ScopeKey::file("/e"),
                                     view_of("k"), view_of(end))
                                 .has_value()
                             ? 1
                             : 0);
        });
        REQUIRE(wait_stopped());
        // The erase holds the sync lock and no fence, so another process
        // publishes meanwhile.
        other.ok("stage raw /p k v");
        other.send("publish raw /p 0");
        const auto published = other.line_within(ADOPT_GUARD_MS);
        CHECK(published == dstd::Optional<dstd::String>("OK"));
        CHECK(erased.load() == -1);
        release_pause();
        eraser.join();
        internal::set_fence_probe(nullptr);
        CHECK(erased.load() == 1);
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/e", "k") == "-");
        CHECK(value_of(reader, "raw", "/p", "k") == "v");
    }

    TEST_CASE(
        "a durable plain batch that enters the fence syncs after the fence") {
        dftu_utils_test::ScopedTestDir root("fence_plain_durable");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/p", "a", "1");
        REQUIRE(run(store.flush()).has_value());
        Helper other(root.path());
        arm_pause(internal::FencePoint::TicketSync);
        const std::uint64_t before = engine::CommitterTestHook::syncs();
        std::atomic<int> committed{-1};
        dstd::Thread committer([&] {
            Batch batch = store.batch(durable, ScopeKey::file("/p"));
            batch.put(view_of("b"), view_of("2"));
            batch.erase(view_of("a"));
            committed.store(
                run(store.commit(std::move(batch))).has_value() ? 1 : 0);
        });
        REQUIRE(wait_stopped());
        // The record is written and the fence is gone, with no sync inside
        // it: another process publishes while the sync waits.
        CHECK(engine::CommitterTestHook::syncs() == before);
        other.ok("stage raw /q k v");
        other.send("publish raw /q 0");
        CHECK(other.line_within(ADOPT_GUARD_MS) ==
              dstd::Optional<dstd::String>("OK"));
        CHECK(committed.load() == -1);
        release_pause();
        committer.join();
        internal::set_fence_probe(nullptr);
        CHECK(committed.load() == 1);
        CHECK(engine::CommitterTestHook::syncs() == before + 1);
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/p", "b") == "2");
        CHECK(value_of(reader, "durable", "/p", "a") == "-");
        CHECK(value_of(reader, "raw", "/q", "k") == "v");
        REQUIRE(run(store.close()).has_value());
    }

    TEST_CASE("a flush that finds the writer taken by a close waits for it") {
        dftu_utils_test::ScopedTestDir root("fence_flush_joins_close");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/s", "a", "1");
        arm_pause(internal::FencePoint::CloseLastRecord);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        // The close wrote its last record and has not synced it, so the
        // flush returns only once the close is done.
        CHECK(wait_seen(internal::FencePoint::FlushJoined));
        CHECK(flushed.load() == -1);
        release_pause();
        closer.join();
        flusher.join();
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 1);
        CHECK(flushed.load() == 1);
    }

    TEST_CASE("a close whose floor read fails changes nothing") {
        dftu_utils_test::ScopedTestDir root("fence_floor_read_fails");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/a", "k", "first");
        REQUIRE(run(store.flush()).has_value());
        // A new copy whose generation is decided at its record.
        put_one(store, ns, "/f", "k", "v");
        const std::uint64_t count = change_count(root.path());
        internal::fail_floor_reads(true);
        auto refused = run(store.close());
        internal::fail_floor_reads(false);
        CHECK_FALSE(refused.has_value());
        // The floors are read before the count, so nothing was counted, and
        // the writer keeps the batch for the next close.
        CHECK(change_count(root.path()) == count);
        CHECK(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/f", "k") == "v");
        CHECK(value_of(reader, "shared", "/a", "k") == "first");
    }

    TEST_CASE("a flush reads the floor of each new copy once") {
        dftu_utils_test::ScopedTestDir root("fence_floor_read_once");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/a", "k", "1");
        put_one(store, ns, "/b", "k", "2");
        put_one(store, ns, "/c", "k", "3");
        const std::uint64_t before = internal::floor_reads();
        REQUIRE(run(store.flush()).has_value());
        // The check before the count reads each floor, and the record takes
        // the floor it read from the same view.
        CHECK(internal::floor_reads() - before == 3);
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/b", "k") == "2");
    }

    TEST_CASE("a batch with an erase whose floor read fails changes nothing") {
        dftu_utils_test::ScopedTestDir root("fence_plain_floor_fails");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/a", "k", "first");
        REQUIRE(run(store.flush()).has_value());
        // A new copy in the open extent, whose floor is read at its record.
        put_one(store, ns, "/f", "k", "v");
        const std::uint64_t count = change_count(root.path());
        Batch batch = store.batch(ns, ScopeKey::file("/a"));
        batch.erase(view_of("k"));
        batch.put(view_of("j"), view_of("second"));
        internal::fail_floor_reads(true);
        const bool committed = run(store.commit(std::move(batch))).has_value();
        internal::fail_floor_reads(false);
        CHECK_FALSE(committed);
        // The batch with the erase enters the fence after the open extent
        // is queued, so the floor of /f fails before the count.
        CHECK(change_count(root.path()) == count);
        CHECK(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/a", "k") == "first");
        CHECK(value_of(reader, "shared", "/a", "j") == "-");
        CHECK(value_of(reader, "shared", "/f", "k") == "v");
    }

    TEST_CASE("an erase whose floor read fails changes nothing") {
        dftu_utils_test::ScopedTestDir root("fence_erase_floor_fails");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/a", "k", "first");
        REQUIRE(run(store.flush()).has_value());
        // A new copy whose generation is decided at the next record.
        put_one(store, ns, "/f", "k", "v");
        const std::uint64_t count = change_count(root.path());
        dstd::String end("k");
        end += '\0';
        internal::fail_floor_reads(true);
        const bool erased =
            store.erase(ns, ScopeKey::file("/a"), view_of("k"), view_of(end))
                .has_value();
        internal::fail_floor_reads(false);
        CHECK_FALSE(erased);
        // The floors are read from the fenced view before the count.
        CHECK(change_count(root.path()) == count);
        CHECK(store.erase(ns, ScopeKey::file("/a"), view_of("k"), view_of(end))
                  .has_value());
        CHECK(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/f", "k") == "v");
        CHECK(value_of(reader, "shared", "/a", "k") == "-");
    }

    TEST_CASE(
        "a close that started during another takes that close's outcome") {
        dftu_utils_test::ScopedTestDir root("fence_close_captured_run");
        Helper writer(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        // Close A wrote its last record and its footer blocks.
        writer.send("pause closerecorded bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // Close B started while A runs, so A's run is its scope.
        writer.send("pause closestart bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // The footer record of A cannot take the fence, so A fails.
        writer.ok("lockerrno enolck");
        writer.send("GO closerecorded");
        const dstd::String first = writer.reply();
        INFO(first);
        CHECK(first.starts_with("BG ERR"));
        writer.ok("lockerrno none");
        // B runs after A left the state, and reports A's error.
        writer.send("GO closestart");
        CHECK(writer.reply() == first);
    }

    TEST_CASE("a close reads the outcome of the run it waited for once done") {
        dftu_utils_test::ScopedTestDir root("fence_close_outcome_done");
        Helper writer(root.path());
        writer.ok("put shared /s a 1");
        writer.ok("putnf shared /s b 2");
        writer.send("pause closerecorded bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.send("pause closestart bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // Close A fails at its footer and stops right after its run is done.
        writer.ok("pause closerundone lockerrno enolck");
        writer.send("GO closerecorded");
        CHECK(writer.reply() == "PAUSED");
        writer.ok("lockerrno none");
        // Close B wakes on the done run while A still stops, so the outcome
        // is there before the run is done.
        writer.send("GO closestart");
        const dstd::String second = writer.reply();
        INFO(second);
        CHECK(second.starts_with("BG ERR"));
        writer.send("GO closerundone");
        CHECK(writer.reply() == second);
    }

    TEST_CASE("a close does not wait for the close of a later writer") {
        dftu_utils_test::ScopedTestDir root("fence_close_later_run");
        Helper writer(root.path());
        writer.ok("putnf shared /s a 1");
        // Close B started while writer 1 was open.
        writer.send("pause closestart bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // Another close closes writer 1, and writer 2 starts a close.
        writer.ok("close");
        writer.ok("putnf shared /s b 2");
        writer.send("pause closerecorded bg close");
        CHECK(writer.replies(2) == dstd::Vector<dstd::String>{"OK", "PAUSED"});
        // Writer 1 of B's scope is closed, so B returns while the close of
        // writer 2 stops.
        writer.send("GO closestart");
        CHECK(writer.line_within(ADOPT_GUARD_MS) ==
              dstd::Optional<dstd::String>("BG OK"));
        writer.send("GO closerecorded");
        CHECK(writer.reply() == "BG OK");
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE("a teardown close discards only the writer it closed") {
        dftu_utils_test::ScopedTestDir root("fence_teardown_discard");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/s", "a", "1");
        engine::CommitterTestHook::reset();
        teardown_armed().store(true);
        arm_pause(internal::FencePoint::CloseDiscard);
        internal::set_fence_probe(&on_teardown_point);
        // The record of the close at exit fails, so its writer is discarded.
        dstd::Thread closer([] { internal::close_all_at_exit(); });
        REQUIRE(wait_stopped());
        engine::CommitterTestHook::reset();
        // Writer 2 starts while the discard waits.
        put_one(store, ns, "/s", "b", "2");
        release_pause();
        closer.join();
        internal::set_fence_probe(nullptr);
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "-");
    }

    TEST_CASE("a teardown leaves the writer of a later close in its scope") {
        dftu_utils_test::ScopedTestDir root("fence_teardown_identity");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/s", "a", "1");
        // Close A of writer 1 wrote its last record and its footer blocks.
        arm_pause(internal::FencePoint::CloseRecorded);
        internal::set_fence_probe(&on_identity_point);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        // Writer 2 takes a batch, and the teardown takes A as its run.
        put_one(store, ns, "/s", "b", "2");
        dstd::Thread teardown([] { internal::close_all_at_exit(); });
        CHECK(wait_seen(internal::FencePoint::CloseWait));
        // The footer record of A cannot take the fence, so A fails. The
        // fence works again once a close of writer 2 starts.
        internal::set_lock_errno(ENOLCK);
        identity_clear().store(true);
        release_pause();
        closer.join();
        teardown.join();
        internal::set_lock_errno(0);
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 0);
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
    }

    TEST_CASE("a flush whose writer a close takes after it read it joins") {
        dftu_utils_test::ScopedTestDir root("fence_flush_detach");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/s", "a", "1");
        arm_pause(internal::FencePoint::FlushTook);
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        // The close takes and closes the writer the flush read.
        REQUIRE(run(store.close()).has_value());
        release_pause();
        flusher.join();
        internal::set_fence_probe(nullptr);
        CHECK(flushed.load() == 1);
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/s", "a") == "1");
    }

    TEST_CASE("a flush during a close of its writer joins that close") {
        dftu_utils_test::ScopedTestDir root("fence_flush_close_attached");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/s", "a", "1");
        // The close runs and still holds the writer on the state.
        arm_pause(internal::FencePoint::CloseSettled);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        CHECK(wait_seen(internal::FencePoint::FlushJoined));
        CHECK(flushed.load() == -1);
        release_pause();
        closer.join();
        flusher.join();
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 1);
        CHECK(flushed.load() == 1);
    }

    TEST_CASE("a fence that ends leaves the floors of the next one") {
        dftu_utils_test::ScopedTestDir root("fence_floors_fence_local");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/a", "k", "1");
        // Flush A let its fence go and has not returned.
        arm_pause(internal::FencePoint::FenceLeft);
        internal::set_fence_probe(&on_floors_point);
        internal::hold_record_tasks(true);
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        // Close B of the same writer reads the floor of a new copy, then A
        // ends, then B records with no floor read left to fail.
        put_one(store, ns, "/g", "k", "2");
        floors_fault().store(true);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        // A passed the point before it stopped, B now.
        CHECK(wait_seen(internal::FencePoint::FloorsChecked, 2));
        release_pause();
        flusher.join();
        closer.join();
        internal::fail_floor_reads(false);
        internal::hold_record_tasks(false);
        internal::set_fence_probe(nullptr);
        CHECK(flushed.load() == 1);
        CHECK(closed.load() == 1);
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/a", "k") == "1");
        CHECK(value_of(reader, "shared", "/g", "k") == "2");
    }

    TEST_CASE("a publish leaves a durable batch that came after its floors") {
        dftu_utils_test::ScopedTestDir root("fence_publish_late_durable");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        const Namespace durable = durable_ns(store);
        REQUIRE(publish_one(store, ns, "/old"));
        const ScopeKey scope = ScopeKey::file("/old");
        const Publish target{&ns, &scope, 0, nullptr, Publish::Change::Dropped};
        internal::hold_record_tasks(true);
        arm_pause(internal::FencePoint::FloorsChecked);
        std::atomic<int> published{-1};
        dstd::Thread publisher([&] {
            published.store(
                run(store.publish(dstd::Span<const Publish>(&target, 1)))
                        .has_value()
                    ? 1
                    : 0);
        });
        REQUIRE(wait_stopped());
        // A durable batch that came after the floor reads: the publish
        // neither records nor syncs it. A big value and a queued extent of
        // its own stay too.
        put_one(store, durable, "/d", "k", "v");
        put_big(store, ns, "/h");
        put_run(store, durable, "/r");
        const std::uint64_t syncs = engine::CommitterTestHook::syncs();
        release_pause();
        publisher.join();
        internal::set_fence_probe(nullptr);
        CHECK(published.load() == 1);
        CHECK(engine::CommitterTestHook::syncs() == syncs);
        {
            Helper reader(root.path());
            CHECK(value_of(reader, "durable", "/d", "k") == "-");
            CHECK(value_of(reader, "shared", "/h", "big") == "-");
            CHECK(value_of(reader, "durable", "/r", "r1") == "-");
        }
        internal::hold_record_tasks(false);
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/d", "k") == "v");
        CHECK(value_of(reader, "shared", "/h", "big").size() ==
              BIG_VALUE.size());
        CHECK(value_of(reader, "durable", "/r", "r1").size() ==
              RUN_VALUE.size());
    }

    TEST_CASE("a close of a quiet writer counts its record and its footer") {
        dftu_utils_test::ScopedTestDir root("fence_close_counts");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/s", "a", "1");
        REQUIRE(run(store.flush()).has_value());
        // Nothing is queued when the close starts.
        const std::uint64_t count = change_count(root.path());
        arm_pause(internal::FencePoint::CloseRecorded);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        CHECK(change_count(root.path()) == count + 1);
        release_pause();
        closer.join();
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 1);
        CHECK(change_count(root.path()) == count + 2);
    }

    TEST_CASE("a retiring publish reads its floors from the view it checked") {
        dftu_utils_test::ScopedTestDir root("fence_retire_floor_view");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        REQUIRE(publish_one(store, ns, "/old"));
        // A new copy whose generation the publish's record decides.
        put_one(store, ns, "/f", "k", "v");
        const std::uint64_t views = internal::fence_stats().views;
        const ScopeKey scope = ScopeKey::file("/old");
        const Publish target{&ns, &scope, 0, nullptr, Publish::Change::Dropped};
        REQUIRE(run(store.publish(dstd::Span<const Publish>(&target, 1)))
                    .has_value());
        // The drop moves the epoch, and the record still reads its floors
        // from the view the fence checked, so no view opens again.
        CHECK(internal::fence_stats().views == views);
        REQUIRE(run(store.flush()).has_value());
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/f", "k") == "v");
    }

    TEST_CASE("a publish leaves a copy that came after its floor reads") {
        dftu_utils_test::ScopedTestDir root("fence_floor_view_late");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        REQUIRE(publish_one(store, ns, "/old"));
        put_one(store, ns, "/f", "k", "v");
        const std::uint64_t views = internal::fence_stats().views;
        const std::uint64_t count = change_count(root.path());
        const ScopeKey scope = ScopeKey::file("/old");
        const Publish target{&ns, &scope, 0, nullptr, Publish::Change::Dropped};
        internal::hold_record_tasks(true);
        arm_pause(internal::FencePoint::FloorsChecked);
        std::atomic<int> published{-1};
        dstd::Thread publisher([&] {
            published.store(
                run(store.publish(dstd::Span<const Publish>(&target, 1)))
                        .has_value()
                    ? 1
                    : 0);
        });
        REQUIRE(wait_stopped());
        // A new copy that came after the floor reads, whose floor cannot be
        // read now: the record of the publish leaves it queued, so the
        // counted publish never needs its floor. A building batch admitted
        // now lands in an extent of building copies, which the publish
        // seals, and the extent of the live copy stays open.
        put_one(store, ns, "/g", "k", "w");
        put_big(store, ns, "/h");
        put_run(store, ns, "/r");
        const ScopeKey staged = ScopeKey::file("/b");
        Batch building = store.building_batch(ns, staged, Store::new_build());
        building.put(view_of("k"), view_of("b"));
        REQUIRE(run(store.commit(std::move(building))).has_value());
        const std::uint64_t seals = internal::lane_seals();
        internal::fail_floor_reads(true);
        release_pause();
        publisher.join();
        internal::fail_floor_reads(false);
        internal::set_fence_probe(nullptr);
        CHECK(published.load() == 1);
        // The publish seals only the extent of building copies, so the open
        // extent of the late copy stays open.
        CHECK(internal::lane_seals() == seals + 1);
        CHECK(change_count(root.path()) == count + 1);
        CHECK(internal::fence_stats().views == views);
        {
            Helper reader(root.path());
            CHECK(value_of(reader, "shared", "/f", "k") == "v");
            CHECK(value_of(reader, "shared", "/g", "k") == "-");
            CHECK(value_of(reader, "shared", "/h", "big") == "-");
            CHECK(value_of(reader, "shared", "/r", "r1") == "-");
        }
        internal::hold_record_tasks(false);
        REQUIRE(run(store.flush()).has_value());
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/f", "k") == "v");
        CHECK(value_of(reader, "shared", "/g", "k") == "w");
        CHECK(value_of(reader, "shared", "/h", "big").size() ==
              BIG_VALUE.size());
        CHECK(value_of(reader, "shared", "/r", "r1").size() ==
              RUN_VALUE.size());
    }

    TEST_CASE("an adopt refuses a data file name that both roots have") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_collision");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        holder.ok("put raw /b k 2");
        holder.ok("close");
        dstd::Vector<dstd::Path> files = data_files_in(from);
        REQUIRE(files.size() == 2);
        std::sort(files.begin(), files.end(),
                  [](const dstd::Path& a, const dstd::Path& b) {
                      return a.str() < b.str();
                  });
        // The first file to move has a copy in the destination.
        const dstd::Path copy = into / files[0].view().filename();
        REQUIRE(dstd::fs::copy_file(files[0].view(), copy.view(),
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());
        const auto copied = dstd::fs::stat(copy.view());
        REQUIRE(copied.has_value());
        holder.ok("failmove 2");
        const dstd::String refused =
            holder.call(dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        holder.ok("failmove 0");
        // The destination's file is the one it had.
        const auto kept = dstd::fs::stat(copy.view());
        REQUIRE(kept.has_value());
        CHECK(kept->ino == copied->ino);
        CHECK(data_files_in(from).size() == 2);
        Helper source(from);
        CHECK(value_of(source, "raw", "/a", "k") == "1");
        CHECK(value_of(source, "raw", "/b", "k") == "2");
        Helper target(into);
        CHECK(value_of(target, "raw", "/c", "k") == "into");
    }

    TEST_CASE("an adopt collision is refused before any file moves") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_collision_first");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        holder.ok("put raw /b k 2");
        holder.ok("close");
        dstd::Vector<dstd::Path> files = data_files_in(from);
        REQUIRE(files.size() == 2);
        std::sort(files.begin(), files.end(),
                  [](const dstd::Path& a, const dstd::Path& b) {
                      return a.str() < b.str();
                  });
        // The second file to move has a copy in the destination, and a
        // move back would fail.
        const dstd::Path copy = into / files[1].view().filename();
        REQUIRE(dstd::fs::copy_file(files[1].view(), copy.view(),
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());
        holder.ok("failundo 1");
        const dstd::String refused =
            holder.call(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        holder.ok("failundo 0");
        // Nothing moved, so nothing had to move back.
        CHECK(data_files_in(from).size() == 2);
        CHECK(data_files_in(into).size() == 2);
    }

    TEST_CASE("an adopt never moves a data file over one that appeared") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_appeared");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        const dstd::Vector<dstd::Path> files = data_files_in(from);
        REQUIRE(files.size() == 1);
        // The check for names in both roots passed, and no file moved.
        holder.send(dstd::fmt<"pause adoptchecked adopt {} {}">(from.str(),
                                                                into.str()));
        REQUIRE(holder.reply() == "PAUSED");
        const dstd::Path copy = into / files[0].view().filename();
        REQUIRE(dstd::fs::copy_file(files[0].view(), copy.view(),
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());
        const auto copied = dstd::fs::stat(copy.view());
        REQUIRE(copied.has_value());
        holder.send("GO");
        const dstd::String refused = holder.reply();
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        const auto kept = dstd::fs::stat(copy.view());
        REQUIRE(kept.has_value());
        CHECK(kept->ino == copied->ino);
        CHECK(data_files_in(from).size() == 1);
        Helper source(from);
        CHECK(value_of(source, "raw", "/a", "k") == "1");
    }

    TEST_CASE(
        "a failed adopt moves back every file it can and names the rest") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_undo_fails");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        const dstd::StringView paths[] = {"/a", "/b", "/d"};
        for (const dstd::StringView path : paths) {
            holder.ok(dstd::fmt<"put raw {} k 1">(path));
            holder.ok("close");
        }
        REQUIRE(data_files_in(from).size() == 3);
        // The third move fails, and the first move back, of the second
        // file, fails too.
        holder.ok("failmove 3");
        holder.ok("failundo 1");
        const dstd::String refused =
            holder.call(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("stayed") != dstd::String::npos);
        holder.ok("failmove 0");
        holder.ok("failundo 0");
        // The first file went back past the failed one.
        CHECK(data_files_in(from).size() == 2);
        CHECK(data_files_in(into).size() == 2);
    }

    TEST_CASE("an adopt into a folder inside its source is refused") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_inside");
        const dstd::Path from = root.file("from");
        const dstd::Path inside = from / dstd::StringView("inner");
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        const dstd::String refused = holder.call(
            dstd::fmt<"adoptretire {} {}">(from.str(), inside.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(data_files_in(from).size() == 1);
        CHECK_FALSE(dstd::fs::exists(inside.view()).value_or(true));
        CHECK(value_of(holder, "raw", "/a", "k") == "1");
    }

    TEST_CASE("an adopt of two roots that share one lock file is refused") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_shared_lock");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /c k into");
            i.ok("close");
        }
        Helper holder(from);
        holder.ok("put raw /a k 1");
        holder.ok("close");
        const dstd::Path from_lock = from / dstd::StringView(".publish.lock");
        const dstd::Path into_lock = into / dstd::StringView(".publish.lock");
        REQUIRE(::unlink(into_lock.c_str()) == 0);
        REQUIRE(::link(from_lock.c_str(), into_lock.c_str()) == 0);
        holder.send(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
        const auto refused = holder.line_within(ADOPT_GUARD_MS);
        REQUIRE(refused.has_value());
        INFO(*refused);
        CHECK(refused->starts_with("ERR"));
        CHECK(data_files_in(from).size() == 1);
    }

    TEST_CASE("a replace whose new root shares the old lock file is refused") {
        dftu_utils_test::ScopedTestDir root("fence_replace_shared_lock");
        const dstd::Path live = root.file("live");
        const dstd::Path staged = root.file("staged");
        {
            Helper holder(live);
            holder.ok("put raw /a k live");
            holder.ok("close");
        }
        REQUIRE(dstd::fs::create_directories(staged.view()).has_value());
        const dstd::Path live_lock = live / dstd::StringView(".publish.lock");
        const dstd::Path staged_lock =
            staged / dstd::StringView(".publish.lock");
        REQUIRE(::link(live_lock.c_str(), staged_lock.c_str()) == 0);
        Helper replacer(root.file("replacer"));
        replacer.send(dstd::fmt<"replace {} {}">(staged.str(), live.str()));
        const auto refused = replacer.line_within(ADOPT_GUARD_MS);
        REQUIRE(refused.has_value());
        INFO(*refused);
        CHECK(refused->starts_with("ERR"));
        CHECK(refused->find("shares its publish lock file") !=
              dstd::String::npos);
        Helper reader(live);
        CHECK(value_of(reader, "raw", "/a", "k") == "live");
    }

    TEST_CASE("a tree removal waits for the fence of a root made before it") {
        dftu_utils_test::ScopedTestDir root("fence_tree_forced_order");
        const dstd::Path tree = root.file("shard");
        const dstd::Path late = tree / dstd::StringView("late");
        Helper remover(root.file("remover"));
        // The roots are named, here none, and the tree has not moved.
        remover.send(dstd::fmt<"pause treelocked removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // A root made inside the tree now holds its fence.
        Helper holder(late);
        holder.send("pause held put shared /s a 1");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("GO");
        // The walk after the move finds the root, and its retire waits for
        // the fence.
        CHECK_FALSE(remover.line_within(500).has_value());
        // The change of the holder ends with its root out of the path: it
        // shows nothing, and the removal goes on once the fence is free.
        holder.send("GO");
        const dstd::String put = holder.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
        CHECK(holder.call("put shared /s b 2").starts_with("ERR"));
    }

    TEST_CASE("a tree removal retires a root inside another root first") {
        dftu_utils_test::ScopedTestDir root("fence_tree_nested");
        const dstd::Path tree = root.file("shard");
        const dstd::Path outer = tree / dstd::StringView("outer");
        const dstd::Path inner = outer / dstd::StringView("inner");
        {
            Helper o(outer);
            o.ok("put shared /s a 1");
            o.ok("close");
        }
        Helper holder(inner);
        holder.send("pause held put shared /s a 1");
        REQUIRE(holder.reply() == "PAUSED");
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"removetree {}">(tree.str()));
        // The inner root goes first, under its fence, which the holder has.
        CHECK_FALSE(remover.line_within(500).has_value());
        holder.send("GO");
        const dstd::String put = holder.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
    }

    TEST_CASE(
        "a tree removal holds the lifecycle locks of the roots it names") {
        dftu_utils_test::ScopedTestDir root("fence_tree_known_locks");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treelocked removetree {} {}">(
            tree.str(), live.str()));
        REQUIRE(remover.reply() == "PAUSED");
        Helper opener(root.file("opener"));
        opener.send(dstd::fmt<"open {}">(live.str()));
        CHECK_FALSE(opener.line_within(500).has_value());
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        // The open waited for the removal and made a store of its own.
        CHECK(opener.reply() == "OK");
        CHECK(value_of(opener, "shared", "/s", "a") == "-");
    }

    TEST_CASE("a tree removal whose walk fails deletes nothing") {
        if (::geteuid() == 0) return;
        dftu_utils_test::ScopedTestDir root("fence_tree_walk_fails");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        const dstd::Path closed_dir = tree / dstd::StringView("closed");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        REQUIRE(dstd::fs::create_directories(closed_dir.view()).has_value());
        REQUIRE(dstd::fs::set_permissions(closed_dir.view(), 0).has_value());
        Helper remover(root.file("remover"));
        const dstd::String refused =
            remover.call(dstd::fmt<"removetree {} {}">(tree.str(), live.str()));
        REQUIRE(dstd::fs::set_permissions(closed_dir.view(), 0700).has_value());
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // The tree went back to its path.
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "a tree removal that cannot finish leaves its container for a sweep") {
        if (::geteuid() == 0) return;
        dftu_utils_test::ScopedTestDir root("fence_tree_left_for_sweep");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        REQUIRE(dstd::fs::create_directories(
                    (tree / dstd::StringView("closed")).view())
                    .has_value());
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {} {}">(tree.str(),
                                                                   live.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto name = container_in(root.path(), "shard");
        REQUIRE(name.has_value());
        const dstd::Path closed_dir = root.path() / dstd::StringView(*name) /
                                      dstd::StringView("tree") /
                                      dstd::StringView("closed");
        REQUIRE(dstd::fs::set_permissions(closed_dir.view(), 0).has_value());
        // A store made at the path after the move takes the path.
        {
            Helper later(live);
            later.ok("put shared /s b 2");
            later.ok("close");
        }
        remover.send("GO");
        const dstd::String refused = remover.reply();
        REQUIRE(dstd::fs::set_permissions(closed_dir.view(), 0700).has_value());
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(container_in(root.path(), "shard") == name);
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "b") == "2");
        CHECK(value_of(reader, "shared", "/s", "a") == "-");
    }

    TEST_CASE("a sweep finishes the removal of a process that ended") {
        dftu_utils_test::ScopedTestDir root("fence_tree_crash_sweep");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        {
            Helper remover(root.file("remover"));
            remover.send(dstd::fmt<"pause treemoved removetree {} {}">(
                tree.str(), live.str()));
            REQUIRE(remover.reply() == "PAUSED");
            remover.send("crash");
        }
        REQUIRE(container_in(root.path(), "shard").has_value());
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("a sweep leaves the container of a live removal") {
        dftu_utils_test::ScopedTestDir root("fence_tree_sweep_live");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {} {}">(tree.str(),
                                                                   live.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto name = container_in(root.path(), "shard");
        REQUIRE(name.has_value());
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK(container_in(root.path(), "shard") == name);
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "an adopt whose source tree moved and was made again moves nothing") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_ancestor_moved");
        const dstd::Path tree = root.file("tree");
        const dstd::Path part = tree / dstd::StringView("part");
        const dstd::Path into = root.file("into");
        {
            Helper p(part);
            p.ok("put raw /a k old");
            p.ok("close");
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper adopter(root.file("adopter"));
        adopter.send(dstd::fmt<"pause adoptheld adoptretire {} {}">(
            part.str(), into.str()));
        REQUIRE(adopter.reply() == "PAUSED");
        // The remover moves the tree and waits for the lifecycle lock of
        // the part, which the adopter holds.
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"report contended removetree {}">(tree.str()));
        REQUIRE(remover.reply() == at_line(internal::FencePoint::Contended));
        CHECK_FALSE(dstd::fs::exists(part.view()).value_or(true));
        // A store made again at the path holds its own fence.
        Helper fresh(part);
        fresh.ok("put raw /n k new");
        fresh.send("pause held put raw /n k2 later");
        REQUIRE(fresh.reply() == "PAUSED");
        adopter.send("GO");
        const dstd::String adopted = adopter.reply();
        INFO(adopted);
        CHECK(adopted.starts_with("ERR"));
        CHECK(adopted.find("left its path") != dstd::String::npos);
        fresh.send("GO");
        CHECK(fresh.reply() == "OK");
        CHECK(remover.reply() == "OK");
        // The new store keeps its rows, and nothing of the old part moved.
        CHECK(value_of(fresh, "raw", "/n", "k") == "new");
        CHECK(value_of(fresh, "raw", "/n", "k2") == "later");
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "-");
        CHECK(value_of(reader, "raw", "/b", "k") == "into");
    }

    TEST_CASE(
        "a tree removal whose later retire fails retires none of its roots") {
        dftu_utils_test::ScopedTestDir root("fence_tree_retire_none");
        const dstd::Path tree = root.file("shard");
        const dstd::Path a = tree / dstd::StringView("a");
        const dstd::Path b = tree / dstd::StringView("b");
        Helper ha(a);
        ha.ok("put shared /s k 1");
        {
            Helper hb(b);
            hb.ok("put shared /s k 2");
            hb.ok("close");
        }
        // The removal runs in the process of a, whose handle a retire
        // marks. The retire of b comes after the fence of a is held.
        ha.ok(dstd::fmt<"failretireof {}">(b.str()));
        const dstd::String refused =
            ha.call(dstd::fmt<"removetree {}">(tree.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        // Nothing was retired, and the tree is back at its path.
        ha.ok("put shared /s k2 3");
        CHECK(value_of(ha, "shared", "/s", "k2") == "3");
        Helper rb(b);
        CHECK(value_of(rb, "shared", "/s", "k") == "2");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("a tree removal whose delete fails never puts the tree back") {
        if (::geteuid() == 0) return;  // root unlinks in a read-only folder
        dftu_utils_test::ScopedTestDir root("fence_tree_delete_fails");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        const dstd::Path stuck = tree / dstd::StringView("stuck");
        Helper holder(live);
        holder.ok("put shared /s a 1");
        REQUIRE(dstd::fs::create_directories(stuck.view()).has_value());
        REQUIRE(
            dstd::fs::write_file((stuck / dstd::StringView("x")).view(), "x")
                .has_value());
        REQUIRE(dstd::fs::set_permissions(stuck.view(), 0500).has_value());
        Helper remover(root.file("remover"));
        const dstd::String refused =
            remover.call(dstd::fmt<"removetree {}">(tree.str()));
        const auto name = container_in(root.path(), "shard");
        if (name) {
            dstd::fs::set_permissions(
                (root.path() / dstd::StringView(*name) /
                 dstd::StringView("tree") / dstd::StringView("stuck"))
                    .view(),
                0700)
                .discard();
        }
        dstd::fs::set_permissions(stuck.view(), 0700).discard();
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        REQUIRE(name.has_value());
        // The root was retired, so the tree stays out of its path.
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
        CHECK(holder.call("put shared /s b 2").starts_with("ERR"));
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "a sweep removes the empty container of a removal that stopped before "
        "its rename") {
        dftu_utils_test::ScopedTestDir root("fence_tree_empty_box");
        const dstd::Path tree = root.file("shard");
        const dstd::Path box =
            root.path() / dstd::StringView(".shard.removed.AbC123");
        REQUIRE(dstd::fs::create_directories(box.view()).has_value());
        REQUIRE(
            dstd::fs::write_file((box / dstd::StringView(".claim")).view(), "")
                .has_value());
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("a tree removal that overlaps a live removal inside is refused") {
        dftu_utils_test::ScopedTestDir root("fence_tree_overlap");
        const dstd::Path tree = root.file("shard");
        const dstd::Path inner = tree / dstd::StringView("inner");
        const dstd::Path live = inner / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper first(root.file("first"));
        first.send(dstd::fmt<"pause treemoved removetree {}">(inner.str()));
        REQUIRE(first.reply() == "PAUSED");
        Helper second(root.file("second"));
        const dstd::String refused =
            second.call(dstd::fmt<"removetree {}">(tree.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("live removal") != dstd::String::npos);
        // The outer tree went back, with the live removal inside it.
        CHECK(dstd::fs::exists(tree.view()).value_or(false));
        CHECK(container_in(tree, "inner").has_value());
        first.send("GO");
        CHECK(first.reply() == "OK");
        CHECK(second.call(dstd::fmt<"removetree {}">(tree.str())) == "OK");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
    }

    TEST_CASE(
        "an adopt refuses a dangling symlink at a data file name and never "
        "replaces an entry") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_symlink");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        for (const dstd::StringView row :
             {"put raw /a k 1", "put raw /b k 2"}) {
            Helper writer(from);
            writer.ok(row);
            writer.ok("close");
        }
        {
            Helper i(into);
            i.ok("put raw /c k 3");
            i.ok("close");
        }
        const dstd::Vector<dstd::Path> files = data_files_in(from);
        REQUIRE(files.size() == 2);
        dstd::Vector<dstd::String> names;
        for (const dstd::Path& file : files) {
            names.emplace_back(file.view().filename());
        }
        std::sort(names.begin(), names.end());
        // A dangling symlink at the second name in sorted order.
        const dstd::Path link = into / dstd::StringView(names[1]);
        REQUIRE(dstd::fs::create_symlink(dstd::PathView("nowhere"), link.view())
                    .has_value());
        Helper adopter(root.file("adopter"));
        for (const dstd::StringView support : {"0", "1", "2"}) {
            adopter.ok(dstd::fmt<"movesupport {}">(support));
            const dstd::String refused =
                adopter.call(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
            INFO(refused);
            CHECK(refused.find("both have the data file") !=
                  dstd::String::npos);
            CHECK(data_files_in(from).size() == 2);
            const auto kept = dstd::fs::lstat(link.view());
            REQUIRE(kept.has_value());
            CHECK(kept->kind == dstd::fs::FileKind::Symlink);
        }
        // With neither a rename that does not replace nor a hard link, no
        // file moves.
        REQUIRE(dstd::fs::remove(link.view()).value_or(false));
        adopter.ok("movesupport 2");
        const dstd::String closed =
            adopter.call(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
        INFO(closed);
        CHECK(closed.starts_with("ERR"));
        CHECK(data_files_in(from).size() == 2);
        // A hard link and an unlink move them.
        adopter.ok("movesupport 1");
        CHECK(adopter.call(dstd::fmt<"adopt {} {}">(from.str(), into.str())) ==
              "OK");
        adopter.ok("movesupport 0");
        CHECK(data_files_in(from).empty());
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "1");
        CHECK(value_of(reader, "raw", "/b", "k") == "2");
        CHECK(value_of(reader, "raw", "/c", "k") == "3");
    }

    TEST_CASE(
        "a sweep takes an unclaimed stage and the removal makes another") {
        dftu_utils_test::ScopedTestDir root("fence_tree_box_birth");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(
            dstd::fmt<"pause removalstaged removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        REQUIRE(stage_in(root.path(), "shard").has_value());
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        // No claim held the stage, so the sweep removed it; the tree stays.
        CHECK_FALSE(stage_in(root.path(), "shard").has_value());
        CHECK(dstd::fs::exists(live.view()).value_or(false));
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("an adopt and retire of a source that holds a store refuses") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_nested");
        const dstd::Path from = root.file("from");
        const dstd::Path nested = from / dstd::StringView("sub");
        const dstd::Path into = root.file("into");
        for (const dstd::Path* dir : {&from, &nested, &into}) {
            Helper writer(*dir);
            writer.ok("put raw /a k 1");
            writer.ok("close");
        }
        Helper adopter(root.file("adopter"));
        const dstd::String refused = adopter.call(
            dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("holds another store root") != dstd::String::npos);
        CHECK(data_files_in(from).size() == 1);
        Helper reader(nested);
        CHECK(value_of(reader, "raw", "/a", "k") == "1");
    }

    TEST_CASE("a fenced view of a root whose tree moved names the stale root") {
        dftu_utils_test::ScopedTestDir root("fence_view_tree_moved");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        const dstd::Path away = root.file("away");
        Helper holder(live);
        holder.ok("put shared /s a 1");
        holder.ok("stage shared /t k v");
        // A change of another process makes the next fence read a fresh
        // view.
        {
            Helper other(live);
            other.ok("put shared /o k v");
        }
        holder.send("pause held publish shared /t 0");
        REQUIRE(holder.reply() == "PAUSED");
        REQUIRE(dstd::fs::rename(tree.view(), away.view()).has_value());
        holder.send("GO");
        const dstd::String stale = holder.reply();
        REQUIRE(dstd::fs::rename(away.view(), tree.view()).has_value());
        INFO(stale);
        CHECK(stale.starts_with("ERR"));
        // The store names its root as resolved at open, which a TMPDIR with
        // a symlink or a doubled slash changes.
        const auto shown = dstd::fs::weakly_canonical(live.view());
        REQUIRE(shown.has_value());
        CHECK(stale.find(shown->str()) != dstd::String::npos);
        CHECK(stale.find("names another directory") != dstd::String::npos);
    }

    TEST_CASE(
        "a store whose tree moved away is stale and works when the tree is "
        "back") {
        dftu_utils_test::ScopedTestDir root("fence_tree_moved_back");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        const dstd::Path away = root.file("away");
        Helper holder(live);
        holder.ok("put shared /s a 1");
        REQUIRE(dstd::fs::rename(tree.view(), away.view()).has_value());
        const dstd::String stale = holder.call("put shared /s b 2");
        INFO(stale);
        CHECK(stale.starts_with("ERR"));
        CHECK(stale.find("names another directory") != dstd::String::npos);
        // The move was not a removal, so nothing latched.
        REQUIRE(dstd::fs::rename(away.view(), tree.view()).has_value());
        holder.ok("put shared /s c 3");
        CHECK(value_of(holder, "shared", "/s", "c") == "3");
    }

    TEST_CASE("an adopt across two file systems is refused and moves nothing") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_cross_device");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        for (const dstd::Path* dir : {&from, &into}) {
            Helper writer(*dir);
            writer.ok(dstd::fmt<"put raw /{} k 1">(dir->view().filename()));
            writer.ok("close");
        }
        Helper adopter(root.file("adopter"));
        adopter.ok("movesupport 3");
        const dstd::String refused =
            adopter.call(dstd::fmt<"adopt {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("two file systems") != dstd::String::npos);
        CHECK(data_files_in(from).size() == 1);
        adopter.ok("movesupport 0");
        CHECK(adopter.call(dstd::fmt<"adopt {} {}">(from.str(), into.str())) ==
              "OK");
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/from", "k") == "1");
    }

    TEST_CASE(
        "a tree removal walks a folder that replaced a file at its path") {
        dftu_utils_test::ScopedTestDir root("fence_tree_file_swap");
        const dstd::Path tree = root.file("shard");
        const dstd::Path late = tree / dstd::StringView("late");
        REQUIRE(dstd::fs::write_file(tree.view(), "x").has_value());
        Helper remover(root.file("remover"));
        remover.send(
            dstd::fmt<"pause removalstaged removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // The file the removal looked at is now a folder with a root that
        // holds its fence.
        REQUIRE(dstd::fs::remove(tree.view()).value_or(false));
        Helper holder(late);
        holder.send("pause held put shared /s a 1");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("GO");
        // The walk of the moved folder finds the root, and its retire waits
        // for the fence.
        CHECK_FALSE(remover.line_within(500).has_value());
        holder.send("GO");
        const dstd::String put = holder.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
    }

    TEST_CASE(
        "a tree removal refuses a live removal in a folder that replaced a "
        "file at its path") {
        dftu_utils_test::ScopedTestDir root("fence_tree_file_swap_busy");
        const dstd::Path tree = root.file("shard");
        const dstd::Path inner = tree / dstd::StringView("inner");
        const dstd::Path live = inner / dstd::StringView("store");
        REQUIRE(dstd::fs::write_file(tree.view(), "x").has_value());
        Helper remover(root.file("remover"));
        remover.send(
            dstd::fmt<"pause removalstaged removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // The file the removal looked at is now a folder that holds a live
        // removal.
        REQUIRE(dstd::fs::remove(tree.view()).value_or(false));
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper first(root.file("first"));
        first.send(dstd::fmt<"pause treemoved removetree {}">(inner.str()));
        REQUIRE(first.reply() == "PAUSED");
        remover.send("GO");
        const auto refused = remover.line_within(10'000);
        CHECK(container_in(tree, "inner").has_value());
        first.send("GO");
        CHECK(first.reply() == "OK");
        REQUIRE(refused.has_value());
        INFO(*refused);
        CHECK(refused->starts_with("ERR"));
        CHECK(refused->find("live removal") != dstd::String::npos);
    }

    TEST_CASE(
        "a tree removal whose ancestor moved while it waited is refused") {
        dftu_utils_test::ScopedTestDir root("fence_tree_ancestor_moved");
        const dstd::Path up = root.file("up");
        const dstd::Path tree = up / dstd::StringView("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        const dstd::Path away = root.file("away");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treelocked removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        REQUIRE(dstd::fs::rename(up.view(), away.view()).has_value());
        remover.send("GO");
        const dstd::String refused = remover.reply();
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("an ancestor moved") != dstd::String::npos);
        // The tree that moved is left whole.
        Helper reader(away / dstd::StringView("shard/store"));
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
    }

    TEST_CASE(
        "two removals that each name a root inside the other both finish") {
        dftu_utils_test::ScopedTestDir root("fence_tree_cross_roots");
        const dstd::Path one = root.file("one");
        const dstd::Path two = root.file("two");
        const dstd::Path q = one / dstd::StringView("q");
        const dstd::Path r = two / dstd::StringView("r");
        for (const dstd::Path* dir : {&q, &r}) {
            Helper writer(*dir);
            writer.ok("put shared /s a 1");
            writer.ok("close");
        }
        // b holds the lifecycle lock of q, then a that of r, and each walk
        // finds the root whose lock the other holds.
        Helper b(root.file("b"));
        b.send(
            dstd::fmt<"pause treelocked removetree {} {}">(two.str(), q.str()));
        REQUIRE(b.reply() == "PAUSED");
        Helper a(root.file("a"));
        a.send(
            dstd::fmt<"pause treemoved removetree {} {}">(one.str(), r.str()));
        REQUIRE(a.reply() == "PAUSED");
        b.send("GO");
        a.send("GO");
        CHECK(a.reply() == "OK");
        CHECK(b.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists(one.view()).value_or(true));
        CHECK_FALSE(dstd::fs::exists(two.view()).value_or(true));
    }

    TEST_CASE(
        "an adopt retire takes the fence of a store made in it after its "
        "walk") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_late_child");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        const dstd::Path child = from / dstd::StringView("child");
        {
            Helper f(from);
            f.ok("put raw /a k from");
            f.ok("close");
        }
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper adopter(root.file("adopter"));
        adopter.send(
            dstd::fmt<"pause adoptheld report contended adoptretire {} {}">(
                from.str(), into.str()));
        REQUIRE(adopter.reply() == "PAUSED");
        // A store made inside the source after the walk holds its fence.
        Helper holder(child);
        holder.ok("put shared /s a 1");
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        adopter.send("GO");
        // The delete of the retired source meets the store, finds its fence
        // held and stops at once: none of its files go.
        CHECK(adopter.line_within(ADOPT_GUARD_MS) == "OK");
        holder.send("GO");
        (void)holder.reply();
        CHECK_FALSE(dstd::fs::exists(from.view()).value_or(true));
        const auto box = container_in(root.path(), "from");
        REQUIRE(box.has_value());
        const dstd::Path kept = root.path() / dstd::StringView(*box) /
                                dstd::StringView("tree") /
                                dstd::StringView("child");
        CHECK(dstd::fs::exists(
                  (kept / common::constants::store::STORE_PUBLISH_LOCK_NAME)
                      .view())
                  .value_or(false));
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "from");
        // The box is a removal box, which a sweep of the source removes.
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(from.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "from").has_value());
    }

    TEST_CASE("a tree removal takes the fence of a store opened in its box") {
        dftu_utils_test::ScopedTestDir root("fence_tree_box_late");
        const dstd::Path tree = root.file("shard");
        {
            Helper s(tree / dstd::StringView("first"));
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(
            dstd::fmt<"pause retireheld report contended removetree {}">(
                tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // Every walk is done. A store opened in the box now holds its fence.
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path late = root.path() / dstd::StringView(*box) /
                                dstd::StringView("tree") /
                                dstd::StringView("late");
        Helper holder(late);
        holder.ok("put shared /s a 1");
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("GO");
        // The delete meets the store, finds its fence held and stops at once;
        // the box stays for a later sweep.
        const auto stopped = remover.line_within(ADOPT_GUARD_MS);
        REQUIRE(stopped.has_value());
        INFO(*stopped);
        CHECK(stopped->starts_with("ERR"));
        CHECK(stopped->find("stays for a later sweep") != dstd::String::npos);
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(value_of(holder, "shared", "/s", "b") == "2");
        CHECK_FALSE(dstd::fs::exists(tree.view()).value_or(true));
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("a tree removal reads a directory again when its rmdir fails") {
        dftu_utils_test::ScopedTestDir root("fence_tree_rmdir_again");
        const dstd::Path tree = root.file("shard");
        root.create_file("shard/plain", "x");
        // The delete read the box, then the tree, and removed nothing of it.
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause deleteread#2 removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path late = root.path() / dstd::StringView(*box) /
                                dstd::StringView("tree") /
                                dstd::StringView("late");
        Helper holder(late);
        holder.ok("put shared /s a 1");
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("report deleteread pid");
        (void)remover.reply();
        remover.send("GO");
        // The rmdir of the tree fails and the delete reads the tree again at
        // once, then meets the store there with its fence held and stops.
        CHECK(remover.line_within(ADOPT_GUARD_MS) ==
              at_line(internal::FencePoint::DeleteRead));
        const dstd::String stopped = remover.reply();
        INFO(stopped);
        CHECK(stopped.starts_with("ERR"));
        CHECK(stopped.find("stays for a later sweep") != dstd::String::npos);
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(value_of(holder, "shared", "/s", "b") == "2");
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("an old fence refuses a new store made at the path of its root") {
        dftu_utils_test::ScopedTestDir root("fence_tree_new_at_path");
        const dstd::Path tree = root.file("shard");
        const dstd::Path part = tree / dstd::StringView("part");
        Helper holder(part);
        holder.ok("put shared /s a old");
        holder.ok("stage shared /t k v");
        // A change of another process makes the next fence read a fresh
        // view.
        {
            Helper other(part);
            other.ok("put shared /o k v");
        }
        holder.send("pause held publish shared /t 0");
        REQUIRE(holder.reply() == "PAUSED");
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"report contended removetree {}">(tree.str()));
        REQUIRE(remover.reply() == at_line(internal::FencePoint::Contended));
        // A new store at the same path, which the old fence must not read.
        {
            Helper fresh(part);
            fresh.ok("put shared /s a new");
            fresh.ok("close");
        }
        holder.send("GO");
        const dstd::String put = holder.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK(put.find("names another directory") != dstd::String::npos);
        CHECK(remover.reply() == "OK");
        Helper reader(part);
        CHECK(value_of(reader, "shared", "/s", "a") == "new");
        CHECK(value_of(reader, "shared", "/t", "k") == "-");
    }

    TEST_CASE("a tree removal refuses two roots that share a publish lock") {
        dftu_utils_test::ScopedTestDir root("fence_tree_shared_fence");
        const dstd::Path tree = root.file("shard");
        const dstd::Path a = tree / dstd::StringView("a");
        const dstd::Path b = tree / dstd::StringView("b");
        for (const dstd::Path* dir : {&a, &b}) {
            Helper writer(*dir);
            writer.ok("put shared /s k 1");
            writer.ok("close");
        }
        const dstd::Path a_lock = a / dstd::StringView(".publish.lock");
        const dstd::Path b_lock = b / dstd::StringView(".publish.lock");
        REQUIRE(::unlink(b_lock.c_str()) == 0);
        REQUIRE(::link(a_lock.c_str(), b_lock.c_str()) == 0);
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"removetree {}">(tree.str()));
        const auto refused = remover.line_within(ADOPT_GUARD_MS);
        REQUIRE(refused.has_value());
        INFO(*refused);
        CHECK(refused->starts_with("ERR"));
        CHECK(refused->find("shares its publish lock file") !=
              dstd::String::npos);
        Helper reader(a);
        CHECK(value_of(reader, "shared", "/s", "k") == "1");
    }

    TEST_CASE("a tree removal refuses two roots that share a root lock") {
        dftu_utils_test::ScopedTestDir root("fence_tree_shared_root_lock");
        const dstd::Path tree = root.file("shard");
        const dstd::Path a = tree / dstd::StringView("a");
        const dstd::Path b = tree / dstd::StringView("b");
        for (const dstd::Path* dir : {&a, &b}) {
            Helper writer(*dir);
            writer.ok("put shared /s k 1");
            writer.ok("close");
        }
        const dstd::Path a_lock = tree / dstd::StringView(".a.root.lock");
        const dstd::Path b_lock = tree / dstd::StringView(".b.root.lock");
        REQUIRE(::unlink(b_lock.c_str()) == 0);
        REQUIRE(::link(a_lock.c_str(), b_lock.c_str()) == 0);
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"removetree {}">(tree.str()));
        const auto refused = remover.line_within(ADOPT_GUARD_MS);
        REQUIRE(refused.has_value());
        INFO(*refused);
        CHECK(refused->starts_with("ERR"));
        CHECK(refused->find("shares its root lock file") != dstd::String::npos);
        Helper reader(b);
        CHECK(value_of(reader, "shared", "/s", "k") == "1");
    }

    TEST_CASE("a flush ends after a close that took its writer and failed") {
        dftu_utils_test::ScopedTestDir root("fence_flush_close_fails");
        Helper writer(root.path());
        const dstd::Vector<dstd::String> paused{"OK", "PAUSED"};
        // The flush wrote its own record and has not synced it. The record
        // task of the interval may record a batch first, so it tries again
        // with a new batch.
        bool stopped = false;
        for (int round = 0; round < 8 && !stopped; ++round) {
            writer.ok(dstd::fmt<"putnf durable /s k{} v">(round));
            writer.send("pause flushrecorded bg flush");
            stopped = writer.replies(2) == paused;
        }
        REQUIRE(stopped);
        // The close took the writer and synced its blocks; its footer record
        // cannot take the fence.
        writer.send("pause closerecorded bg close");
        REQUIRE(writer.replies(2) == paused);
        writer.ok("lockerrno enolck");
        writer.send("report flushjoined pid");
        REQUIRE(writer.reply().starts_with("OK"));
        writer.send("GO flushrecorded");
        CHECK(writer.reply() == at_line(internal::FencePoint::FlushJoined));
        writer.send("GO closerecorded");
        const dstd::Vector<dstd::String> both = sorted(writer.replies(2));
        INFO(both[0]);
        INFO(both[1]);
        CHECK(both[0].starts_with("BG ERR"));
        CHECK(both[1].starts_with("BG ERR"));
        writer.ok("lockerrno none");
    }

    TEST_CASE("a flush finds the close of its writer after a later close") {
        dftu_utils_test::ScopedTestDir root("fence_flush_two_closes");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/s", "a", "1");
        arm_pause(internal::FencePoint::FlushTook);
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        // Writer 1 closes, writer 2 takes a batch and its close fails: the
        // flush reads the close of writer 1, not the last one.
        REQUIRE(run(store.close()).has_value());
        put_one(store, durable, "/t", "b", "2");
        internal::set_lock_errno(ENOLCK);
        CHECK_FALSE(run(store.close()).has_value());
        internal::set_lock_errno(0);
        release_pause();
        flusher.join();
        internal::set_fence_probe(nullptr);
        CHECK(flushed.load() == 1);
        REQUIRE(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "durable", "/s", "a") == "1");
        CHECK(value_of(reader, "durable", "/t", "b") == "2");
    }

    TEST_CASE("a flush of a new writer waits for the close of the last one") {
        dftu_utils_test::ScopedTestDir root("fence_flush_new_writer");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace durable = durable_ns(store);
        put_one(store, durable, "/s", "a", "1");
        // The close detached writer 1 and has not synced its last record.
        arm_pause(internal::FencePoint::CloseLastRecord);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        put_one(store, durable, "/s", "b", "2");
        std::atomic<int> flushed{-1};
        dstd::Thread flusher(
            [&] { flushed.store(run(store.flush()).has_value() ? 1 : 0); });
        CHECK(wait_seen(internal::FencePoint::FlushJoined));
        CHECK(flushed.load() == -1);
        release_pause();
        closer.join();
        flusher.join();
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 1);
        CHECK(flushed.load() == 1);
    }

    TEST_CASE("a teardown discards each writer whose close failed") {
        dftu_utils_test::ScopedTestDir root("fence_teardown_two_failed");
        auto opened = Store::open(root.path());
        REQUIRE(opened.has_value());
        Store store = std::move(*opened);
        const Namespace ns = make_ns(store, "dftu.fence.shared");
        put_one(store, ns, "/s", "a", "1");
        arm_pause(internal::FencePoint::CloseRecorded);
        std::atomic<int> closed{-1};
        dstd::Thread closer(
            [&] { closed.store(run(store.close()).has_value() ? 1 : 0); });
        REQUIRE(wait_stopped());
        put_one(store, ns, "/s", "b", "2");
        dstd::Thread teardown([] { internal::close_all_at_exit(); });
        CHECK(wait_seen(internal::FencePoint::CloseWait));
        // The fence stays out of reach: close A fails, and the close of
        // writer 2 in the teardown fails before it detaches that writer.
        internal::set_lock_errno(ENOLCK);
        release_pause();
        closer.join();
        teardown.join();
        internal::set_lock_errno(0);
        internal::set_fence_probe(nullptr);
        CHECK(closed.load() == 0);
        // Writer 2 was discarded too, so a later close records nothing of b.
        CHECK(run(store.close()).has_value());
        Helper reader(root.path());
        CHECK(value_of(reader, "shared", "/s", "b") == "-");
    }

    TEST_CASE("an adopt refuses a file whose close failed in this process") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_failed_close");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper writer(from);
        writer.ok("put raw /a k 1");
        writer.send("pause closerecorded bg close");
        REQUIRE(writer.replies(2) ==
                dstd::Vector<dstd::String>{"OK", "PAUSED"});
        writer.ok("lockerrno enolck");
        writer.send("GO");
        const dstd::String failed = writer.reply();
        INFO(failed);
        CHECK(failed.starts_with("BG ERR"));
        writer.ok("lockerrno none");
        // The file has its records and no footer, and no writer holds it.
        const dstd::String refused =
            writer.call(dstd::fmt<"adoptretire {} {}">(from.str(), into.str()));
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("is not closed") != dstd::String::npos);
        CHECK(data_files_in(from).size() == 1);
    }

    TEST_CASE("a retire scan keeps a store whose last handle goes meanwhile") {
        dftu_utils_test::ScopedTestDir root("fence_scan_keeps");
        const dstd::Path src = root.file("src");
        auto other_opened = Store::open(root.file("a_other"));
        REQUIRE(other_opened.has_value());
        dstd::Optional<Store> other(std::move(*other_opened));
        {
            auto src_opened = Store::open(src);
            REQUIRE(src_opened.has_value());
            Store store = std::move(*src_opened);
            const Namespace ns = make_ns(store, "dftu.fence.shared");
            put_one(store, ns, "/s", "a", "1");
            REQUIRE(run(store.close()).has_value());
        }
        {
            const Namespace ns = make_ns(*other, "dftu.fence.shared");
            put_one(*other, ns, "/s", "a", "1");
        }
        // The scan took its reference to the other store, the first by path.
        arm_pause(internal::FencePoint::RegistryScan);
        std::atomic<bool> done{false};
        dstd::Thread remover([&] {
            internal::remove_root(src.view()).discard();
            PointPause& pause = point_pause();
            std::lock_guard<std::mutex> lock(pause.mutex);
            done.store(true);
            pause.changed.notify_all();
        });
        REQUIRE(wait_stopped());
        other.reset();
        release_pause();
        PointPause& pause = point_pause();
        {
            std::unique_lock<std::mutex> lock(pause.mutex);
            pause.changed.wait_for(lock, std::chrono::seconds(60),
                                   [&] { return done.load(); });
        }
        REQUIRE(done.load());
        remover.join();
        internal::set_fence_probe(nullptr);
        CHECK_FALSE(dstd::fs::exists(src.view()).value_or(true));
        Helper reader(root.file("a_other"));
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
    }

    TEST_CASE(
        "a sweep removes the stage of a removal that ended before its claim") {
        dftu_utils_test::ScopedTestDir root("fence_tree_stage_crash");
        const dstd::Path tree = root.file("shard");
        const dstd::Path live = tree / dstd::StringView("store");
        {
            Helper holder(live);
            holder.ok("put shared /s a 1");
            holder.ok("close");
        }
        {
            Helper remover(root.file("remover"));
            remover.send(
                dstd::fmt<"pause removalstaged removetree {}">(tree.str()));
            REQUIRE(remover.reply() == "PAUSED");
            remover.send("crash");
        }
        REQUIRE(stage_in(root.path(), "shard").has_value());
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(stage_in(root.path(), "shard").has_value());
        Helper reader(live);
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
    }

    TEST_CASE(
        "a tree removal retires a root whose parent another process moved") {
        dftu_utils_test::ScopedTestDir root("fence_tree_parent_moved");
        const dstd::Path outer = root.file("outer");
        const dstd::Path inner = outer / dstd::StringView("inner");
        const dstd::Path sub = inner / dstd::StringView("sub");
        const dstd::Path away = root.file("away");
        {
            Helper s(sub);
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        Helper holder(sub);
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        Helper remover(root.file("remover"));
        remover.send(
            dstd::fmt<"pause rootslocked report retireheld removetree {}">(
                inner.str()));
        REQUIRE(remover.reply() == "PAUSED");
        REQUIRE(::rename(outer.c_str(), away.c_str()) == 0);
        remover.send("GO");
        // The retire reaches the root by descriptor and waits for its fence
        // before any root is retired.
        CHECK_FALSE(remover.line_within(500).has_value());
        holder.send("GO");
        (void)holder.reply();
        CHECK(remover.reply() == at_line(internal::FencePoint::RetireHeld));
        CHECK(remover.reply() == "OK");
        CHECK_FALSE(dstd::fs::exists((away / dstd::StringView("inner")).view())
                        .value_or(true));
    }

    TEST_CASE("a tree removal whose ancestor moved makes no directory there") {
        dftu_utils_test::ScopedTestDir root("fence_tree_no_mkdir");
        const dstd::Path outer = root.file("outer");
        const dstd::Path inner = outer / dstd::StringView("inner");
        const dstd::Path sub = inner / dstd::StringView("sub");
        const dstd::Path away = root.file("away");
        {
            Helper s(sub);
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {}">(inner.str()));
        REQUIRE(remover.reply() == "PAUSED");
        REQUIRE(::rename(outer.c_str(), away.c_str()) == 0);
        remover.send("GO");
        const dstd::String refused = remover.reply();
        INFO(refused);
        CHECK(refused.starts_with("ERR"));
        CHECK(refused.find("ancestor moved") != dstd::String::npos);
        CHECK_FALSE(dstd::fs::exists(outer.view()).value_or(true));
        // The tree went back into the moved parent.
        Helper reader(away / dstd::StringView("inner") /
                      dstd::StringView("sub"));
        CHECK(value_of(reader, "shared", "/s", "a") == "1");
    }

    TEST_CASE(
        "a tree removal holds the fence of each root it retired until its "
        "delete ends") {
        dftu_utils_test::ScopedTestDir root("fence_tree_retired_held");
        const dstd::Path tree = root.file("shard");
        {
            Helper s(tree / dstd::StringView("first"));
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        // A store opened in the box before the removal locked it.
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path first = root.path() / dstd::StringView(*box) /
                                 dstd::StringView("tree") /
                                 dstd::StringView("first");
        Helper other(first);
        remover.send("pause retireheld pid");
        (void)remover.reply();
        remover.send("GO");
        REQUIRE(remover.reply() == "PAUSED");
        CHECK(fence_busy(first));
        remover.send("pause deleteread pid");
        (void)remover.reply();
        remover.send("GO");
        REQUIRE(remover.reply() == "PAUSED");
        // The delete runs and the fence of the retired root is still held.
        CHECK(fence_busy(first));
        other.send("report contended put shared /s b 2");
        REQUIRE(other.reply() == at_line(internal::FencePoint::Contended));
        CHECK_FALSE(other.line_within(500).has_value());
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        const dstd::String put = other.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK_FALSE(dstd::fs::exists(first.view()).value_or(true));
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "a sweep holds the fence of each root it retired until its delete "
        "ends") {
        dftu_utils_test::ScopedTestDir root("fence_sweep_retired_held");
        const dstd::Path tree = root.file("shard");
        {
            Helper s(tree / dstd::StringView("first"));
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        {
            Helper remover(root.file("remover"));
            remover.send(
                dstd::fmt<"pause treemoved removetree {}">(tree.str()));
            REQUIRE(remover.reply() == "PAUSED");
            remover.send("crash");
        }
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path first = root.path() / dstd::StringView(*box) /
                                 dstd::StringView("tree") /
                                 dstd::StringView("first");
        Helper other(first);
        Helper sweeper(root.file("sweeper"));
        sweeper.send(dstd::fmt<"pause retireheld sweep {}">(tree.str()));
        REQUIRE(sweeper.reply() == "PAUSED");
        CHECK(fence_busy(first));
        sweeper.send("pause deleteread pid");
        (void)sweeper.reply();
        sweeper.send("GO");
        REQUIRE(sweeper.reply() == "PAUSED");
        CHECK(fence_busy(first));
        other.send("report contended put shared /s b 2");
        REQUIRE(other.reply() == at_line(internal::FencePoint::Contended));
        CHECK_FALSE(other.line_within(500).has_value());
        sweeper.send("GO");
        CHECK(sweeper.reply() == "OK");
        const dstd::String put = other.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK_FALSE(dstd::fs::exists(first.view()).value_or(true));
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE("an adopt retire holds its fences until its delete ends") {
        dftu_utils_test::ScopedTestDir root("fence_adopt_retired_held");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Helper f(from);
            f.ok("put raw /a k from");
            f.ok("close");
        }
        {
            Helper i(into);
            i.ok("put raw /b k into");
            i.ok("close");
        }
        Helper other(from);
        Helper adopter(root.file("adopter"));
        adopter.send(dstd::fmt<"pause adoptheld adoptretire {} {}">(
            from.str(), into.str()));
        REQUIRE(adopter.reply() == "PAUSED");
        CHECK(fence_busy(from));
        CHECK(fence_busy(into));
        adopter.send("pause deleteread pid");
        (void)adopter.reply();
        adopter.send("GO");
        REQUIRE(adopter.reply() == "PAUSED");
        // The source sits in its removal box; both fences are still held.
        const auto box = container_in(root.path(), "from");
        REQUIRE(box.has_value());
        CHECK(fence_busy(root.path() / dstd::StringView(*box) /
                         dstd::StringView("tree")));
        CHECK(fence_busy(into));
        other.send("report contended put shared /s b 2");
        REQUIRE(other.reply() == at_line(internal::FencePoint::Contended));
        CHECK_FALSE(other.line_within(500).has_value());
        adopter.send("GO");
        CHECK(adopter.reply() == "OK");
        const dstd::String put = other.reply();
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK_FALSE(container_in(root.path(), "from").has_value());
        Helper reader(into);
        CHECK(value_of(reader, "raw", "/a", "k") == "from");
    }

    TEST_CASE(
        "a tree removal locks a folder that became a root after its parent "
        "was read") {
        dftu_utils_test::ScopedTestDir root("fence_tree_late_root_dir");
        const dstd::Path tree = root.file("shard");
        root.create_file("shard/a/x", "x");
        root.create_file("shard/sub/y", "y");
        // The delete read the box, the tree and the folder a.
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause deleteread#3 removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path late = root.path() / dstd::StringView(*box) /
                                dstd::StringView("tree") /
                                dstd::StringView("sub");
        Helper holder(late);
        holder.ok("put shared /s a 1");
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("GO");
        const dstd::String stopped = remover.reply();
        INFO(stopped);
        CHECK(stopped.starts_with("ERR"));
        CHECK(stopped.find("stays for a later sweep") != dstd::String::npos);
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(value_of(holder, "shared", "/s", "b") == "2");
        CHECK(dstd::fs::exists((late / dstd::StringView("y")).view())
                  .value_or(false));
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "a tree removal checks a folder for a root again after its rmdir "
        "fails") {
        dftu_utils_test::ScopedTestDir root("fence_tree_late_root_round");
        const dstd::Path tree = root.file("shard");
        root.create_file("shard/sub/plain", "x");
        // The delete read the box, the tree and the folder sub.
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause deleteread#3 removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path late = root.path() / dstd::StringView(*box) /
                                dstd::StringView("tree") /
                                dstd::StringView("sub");
        Helper holder(late);
        holder.ok("put shared /s a 1");
        holder.send("pause held put shared /s b 2");
        REQUIRE(holder.reply() == "PAUSED");
        remover.send("GO");
        // The rmdir of sub fails, and its next read finds a root there.
        const dstd::String stopped = remover.reply();
        INFO(stopped);
        CHECK(stopped.starts_with("ERR"));
        CHECK(stopped.find("stays for a later sweep") != dstd::String::npos);
        holder.send("GO");
        CHECK(holder.reply() == "OK");
        CHECK(value_of(holder, "shared", "/s", "b") == "2");
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tree.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
    }

    TEST_CASE(
        "two removals that each hold a root the other meets late both end") {
        dftu_utils_test::ScopedTestDir root("fence_tree_cross_late");
        const dstd::Path ta = root.file("ta");
        const dstd::Path tb = root.file("tb");
        const dstd::Path ra = tb / dstd::StringView("ra");
        root.create_file("ta/a/x", "x");
        root.create_file("tb/ra/y", "y");
        // A holds the lock of ra, a folder in the tree of B.
        Helper a(root.file("a_op"));
        a.send(dstd::fmt<"pause rootslocked removetree {} {}">(ta.str(),
                                                               ra.str()));
        REQUIRE(a.reply() == "PAUSED");
        const auto a_box = container_in(root.path(), "ta");
        REQUIRE(a_box.has_value());
        const dstd::Path a_tree =
            root.path() / dstd::StringView(*a_box) / dstd::StringView("tree");
        const dstd::Path rb = a_tree / dstd::StringView("rb");
        root.create_file(dstd::fmt<"{}/tree/rb/z">(dstd::StringView(*a_box)),
                         "z");
        // B holds the lock of rb, a folder in the box of A.
        Helper b(root.file("b_op"));
        b.send(dstd::fmt<"pause rootslocked removetree {} {}">(tb.str(),
                                                               rb.str()));
        REQUIRE(b.reply() == "PAUSED");
        const auto b_box = container_in(root.path(), "tb");
        REQUIRE(b_box.has_value());
        const dstd::Path b_tree =
            root.path() / dstd::StringView(*b_box) / dstd::StringView("tree");
        // Both deletes read their trees, then go on together.
        Helper* const both[] = {&a, &b};
        for (Helper* one : both) {
            one->send("pause deleteread#2 pid");
            (void)one->reply();
            one->send("GO");
            REQUIRE(one->reply() == "PAUSED");
        }
        a.send("GO");
        b.send("GO");
        const auto a_done = a.line_within(ADOPT_GUARD_MS);
        const auto b_done = b.line_within(ADOPT_GUARD_MS);
        REQUIRE(a_done.has_value());
        REQUIRE(b_done.has_value());
        INFO(*a_done);
        INFO(*b_done);
        const bool a_stopped = a_done->starts_with("ERR");
        const bool b_stopped = b_done->starts_with("ERR");
        CHECK((a_stopped || b_stopped));
        // A root another holds is never deleted.
        if (a_stopped) {
            CHECK(a_done->find("stays for a later sweep") !=
                  dstd::String::npos);
            CHECK(dstd::fs::exists((rb / dstd::StringView("z")).view())
                      .value_or(false));
        }
        if (b_stopped) {
            CHECK(b_done->find("stays for a later sweep") !=
                  dstd::String::npos);
            CHECK(dstd::fs::exists(
                      (b_tree / dstd::StringView("ra") / dstd::StringView("y"))
                          .view())
                      .value_or(false));
        }
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(ta.str())) == "OK");
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(tb.str())) == "OK");
        CHECK_FALSE(container_in(root.path(), "ta").has_value());
        CHECK_FALSE(container_in(root.path(), "tb").has_value());
    }

    TEST_CASE(
        "an old fence reads its own root while its path names another "
        "folder") {
        dftu_utils_test::ScopedTestDir root("fence_view_by_descriptor");
        const dstd::Path part = root.file("part");
        const dstd::Path away = root.file("away");
        const dstd::Path decoy = root.file("decoy");
        Helper holder(part);
        holder.ok("put raw /e k from-a");
        // A copy of the root in which the copy of the holder is current.
        REQUIRE(dstd::fs::copy_tree(part.view(), decoy.view(),
                                    dstd::fs::CopyMode::Overwrite)
                    .has_value());
        {
            Helper other(part);
            other.ok("put raw /e k from-b");
        }
        holder.send("pause held erase raw /e k");
        REQUIRE(holder.reply() == "PAUSED");
        // While the view opens, the path names the copy.
        REQUIRE(::rename(part.c_str(), away.c_str()) == 0);
        REQUIRE(::rename(decoy.c_str(), part.c_str()) == 0);
        holder.send("pause fencedviewread pid");
        (void)holder.reply();
        holder.send("GO");
        REQUIRE(holder.reply() == "PAUSED");
        // The root is back at its path before the fence checks it.
        REQUIRE(::rename(part.c_str(), decoy.c_str()) == 0);
        REQUIRE(::rename(away.c_str(), part.c_str()) == 0);
        holder.send("GO");
        // The view of its own root shows the copy of the other process.
        const dstd::String refused = holder.reply();
        INFO(refused);
        CHECK(condition_of(refused) ==
              static_cast<int>(dstd::Condition::Unsupported));
        Helper reader(part);
        CHECK(value_of(reader, "raw", "/e", "k") == "from-b");
    }

    TEST_CASE("a tree removal reads a folder before it checks it for a root") {
        late_root_at("deleteopened", "fence_tree_read_then_check");
    }

    TEST_CASE("a tree removal checks a folder for a root after its read") {
        late_root_at("deletelisted", "fence_tree_check_after_read");
    }

    TEST_CASE("a tree removal reads a held root again and takes nothing new") {
        held_root_second_round(false, "fence_tree_held_root_again");
    }

    TEST_CASE("a single writer tree removal reads a held root again and ends") {
        held_root_second_round(true, "fence_tree_held_root_single");
    }

    TEST_CASE("a replace that stops at a busy store leaves a box for a sweep") {
        busy_stop_leaves_box(Retirer::Replace, "fence_replace_busy_box");
    }

    TEST_CASE(
        "a root removal that stops at a busy store leaves a box for a "
        "sweep") {
        busy_stop_leaves_box(Retirer::Remove, "fence_remove_busy_box");
    }

    TEST_CASE("a sweep leaves the box of a live adopt retire") {
        live_box_kept(Retirer::Adopt, "adoptmoved", "fence_adopt_live_box");
    }

    TEST_CASE("a sweep leaves the box of a live replace") {
        live_box_kept(Retirer::Replace, "replaced", "fence_replace_live_box");
    }

    TEST_CASE("a sweep leaves the box of a live root removal") {
        live_box_kept(Retirer::Remove, "retiremoved", "fence_remove_live_box");
    }

    TEST_CASE("a root removal keeps an opener of its box out until it ends") {
        opener_kept_out(Retirer::Remove, "fence_remove_opener_out");
    }

    TEST_CASE("a replace keeps an opener of its box out until it ends") {
        opener_kept_out(Retirer::Replace, "fence_replace_opener_out");
    }

    TEST_CASE("a root removal tries a publish lock made in its held root") {
        dftu_utils_test::ScopedTestDir root("fence_remove_new_fence");
        two_roots(root);
        Helper retirer(root.file("retirer"));
        retirer.send(retire_command(root, Retirer::Remove, "deletecleared"));
        REQUIRE(retirer.reply() == "PAUSED");
        // The first clear unlinked the publish lock of the retired root; a
        // new one appears there, held by this process.
        const dstd::Path fence =
            retired_root(root) /
            common::constants::store::STORE_PUBLISH_LOCK_NAME;
        auto file = dstd::File::open(fence.view(),
                                     {.access = dstd::Access::ReadWrite,
                                      .creation = dstd::Creation::IfNeeded});
        REQUIRE(file.has_value());
        REQUIRE(file->try_lock().value_or(false));
        retirer.send("GO");
        CHECK(retirer.line_within(ADOPT_GUARD_MS) == "OK removed");
        CHECK(dstd::fs::exists(fence.view()).value_or(false));
        file->close().discard();
        Helper sweeper(root.file("sweeper"));
        CHECK(sweeper.call(dstd::fmt<"sweep {}">(root.file("dst").str())) ==
              "OK");
        CHECK_FALSE(container_in(root.path(), "dst").has_value());
    }

    TEST_CASE("a handle in a removed box makes no folder when it writes") {
        dftu_utils_test::ScopedTestDir root("fence_box_handle_no_folder");
        const dstd::Path tree = root.file("shard");
        {
            Helper s(tree / dstd::StringView("first"));
            s.ok("put shared /s a 1");
            s.ok("close");
        }
        Helper remover(root.file("remover"));
        remover.send(dstd::fmt<"pause treemoved removetree {}">(tree.str()));
        REQUIRE(remover.reply() == "PAUSED");
        const auto box = container_in(root.path(), "shard");
        REQUIRE(box.has_value());
        const dstd::Path first = root.path() / dstd::StringView(*box) /
                                 dstd::StringView("tree") /
                                 dstd::StringView("first");
        Helper other(first);
        remover.send("GO");
        CHECK(remover.reply() == "OK");
        // The writer of the handle takes the root lock of a folder that is
        // gone.
        const dstd::String put = other.call("put shared /s b 2");
        INFO(put);
        CHECK(put.starts_with("ERR"));
        CHECK_FALSE(container_in(root.path(), "shard").has_value());
        CHECK_FALSE(
            dstd::fs::exists((root.path() / dstd::StringView(*box)).view())
                .value_or(true));
    }
#endif
}
