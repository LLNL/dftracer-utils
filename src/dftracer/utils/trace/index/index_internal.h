// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_INDEX_INTERNAL_H
#define DFTRACER_UTILS_TRACE_INDEX_INDEX_INTERNAL_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/index.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::trace::index {

struct FileRef::Data {
    dstd::String path;
    dftracer::utils::store::ScopeKey scope;
    SourceStat stat;
};

struct Index::Impl {
    dstd::Path root;
    dstd::Path store_dir;
    std::mutex mutex;
    dstd::Optional<dftracer::utils::store::Store> store;

    /// Opens the store, which creates its directory.
    dstd::Expected<dftracer::utils::store::Store, dstd::Error> open_store();
    /// The store when it exists on disk, else nothing.
    dstd::Expected<dstd::Optional<dftracer::utils::store::Store>, dstd::Error>
    find_store();
    /// False when the store this handle opened is not the one on disk now.
    bool is_current();
};

/// Whether an index of `path` with the stat `own` covers only a first part of
/// what one with the stat `live` covers, while the file still holds both. Every
/// publish asks this about the live copy that its fence shows.
bool is_older_part(dstd::PathView path, const SourceStat& own,
                   const SourceStat& live);

/// The drops a remove picks inside the publish fence: drop i is the copy of
/// `scopes[i]` in `namespaces[i]`.
struct FencedDrops {
    dstd::Vector<dftracer::utils::store::Namespace> namespaces;
    dstd::Vector<dftracer::utils::store::ScopeKey> scopes;

    void add(const dftracer::utils::store::Namespace& ns,
             dftracer::utils::store::ScopeKey scope);
};

/// The newest declared version of every index namespace that holds a copy of
/// `scope` in `taken`, registered with `store`.
dstd::Expected<dstd::Vector<dftracer::utils::store::Namespace>, dstd::Error>
held_copies(dftracer::utils::store::Store& store,
            const dftracer::utils::store::Snapshot& taken,
            const dftracer::utils::store::ScopeKey& scope);

/// Picks the drops from `fenced`, the snapshot of the fence, so a copy that
/// another process published after the caller looked is still seen.
using PickDrops = dstd::Expected<void, dstd::Error> (*)(
    void* context, dftracer::utils::store::Store& store,
    const dftracer::utils::store::Snapshot& fenced, FencedDrops& drops);

/// The context of resolve_picked().
struct DropRun {
    dftracer::utils::store::Store* store = nullptr;
    PickDrops pick = nullptr;
    void* context = nullptr;
    FencedDrops drops;
};

/// A PublishGroup::resolve that adds the drops which the pick of a DropRun
/// chooses. The run must outlive the publish.
dstd::Expected<void, dstd::Error> resolve_picked(
    void* context, const dftracer::utils::store::Snapshot& fenced,
    dstd::Vector<dftracer::utils::store::OwnedPublish>& more);

/// Publishes, in one record, the drops that `pick` chooses inside the fence.
/// No drop is no change.
coro::CoroTask<dstd::Expected<void, dstd::Error>> drop_in_fence(
    dftracer::utils::store::Store store, PickDrops pick, void* context);

struct Snapshot::Impl {
    /// Empty when the index has no store directory yet.
    dstd::Optional<dftracer::utils::store::Snapshot> snap;
};

struct FileBuild::Impl {
    static constexpr std::size_t EXTENSION_SLOTS = 16;

    struct Copy {
        dftracer::utils::store::Namespace ns;
        /// Opened by the first put, and again by the first put after a stage.
        dstd::Optional<dftracer::utils::store::Batch> batch;
        std::uint64_t params_hash = 0;
        /// Puts since the last stage, and puts the stages already committed.
        std::size_t puts = 0;
        std::size_t staged_puts = 0;
        /// The batch's layout as put_to counts it: its entry vector's
        /// capacity and its arena's open block.
        std::size_t entry_capacity = 0;
        std::size_t arena_block = 0;
        std::size_t arena_used = 0;
        bool finished = false;
        bool failed = false;
    };

    dstd::Path root;
    dftracer::utils::store::Store store;
    dftracer::utils::store::ScopeKey scope;
    /// The store build that owns the building copies of this build, so no
    /// other build of the file adds to them or publishes them.
    std::uint64_t build_id = 0;
    /// Held by the fold task that puts and stages a spilled run, so two tasks
    /// never write the copies below at once.
    coro::AsyncMutex write_mutex;
    dstd::Vector<SourceStat> sources;
    dstd::Vector<Copy> copies;
    /// The position in `copies` of each built-in extension, or -1.
    std::array<std::int16_t, EXTENSION_SLOTS> ext_copy;
    /// Extensions whose copy of the file the commit drops.
    dstd::Vector<dftracer::utils::store::Namespace> cleared;
    /// Also drop every copy of the file the build did not write, but the ones
    /// named in `kept`.
    bool drop_unwritten = false;
    dstd::Vector<dstd::String> kept;
    /// A written copy stands for the whole file and hides older ones. False
    /// for new members of a grown file.
    bool replaces_older = true;
    /// What the written keys add to, or what allowed the build. Its copies must
    /// still be the current ones when the build publishes.
    dstd::Optional<dftracer::utils::store::Snapshot> base;
    /// A copy that must not change either, written or not.
    dstd::Optional<dftracer::utils::store::Namespace> watched;
    /// Set by refuse_shorter().
    dstd::Optional<SourceStat> seen_stat;
    /// The first error of a put or a finish, reported by commit.
    dstd::Optional<dstd::Error> error;
    bool committed = false;
    /// The file's meter. A put reads it now and then, and past the mark the
    /// next claim stages first.
    dstd::SharedPtr<trace::index::FileCharge> charge;
    /// What the puts since the last stage hold, counted by put_to().
    std::uint64_t pending_bytes = 0;
    std::uint64_t checked_bytes = 0;
    std::uint32_t pending_puts = 0;
    /// Erasures the store queued since the last stage, in its own pool.
    std::uint32_t pending_erases = 0;
    bool stage_due = false;
    /// The pool the batches grow in and stage from, or null for the caller's.
    memory::Pool* pool = nullptr;
#if DFTRACER_UTILS_TEST_PROBES
    /// The bytes put since stage_due was set.
    std::uint64_t due_bytes = 0;
#endif

    Impl(dstd::Path index_root, dftracer::utils::store::Store s,
         dftracer::utils::store::ScopeKey key, const SourceStat& stat);
    /// Forgets the building copies a commit did not publish.
    ~Impl();

    Copy* copy_of(const dftracer::utils::store::NamespaceSpec& spec);
    Copy* copy_of(store::IndexExtension ext);
    void put_to(Copy* copy, dstd::ByteView key, dstd::ByteView value);
    /// Reads the meter after the put of `bytes` when a check is due.
    void note_put(std::uint64_t bytes);
    void clear_pending() noexcept {
        pending_bytes = 0;
        checked_bytes = 0;
        pending_puts = 0;
        stage_due = false;
    }

    /// Writes the batches and appends the publish targets of the build.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> prepare(
        Impl& build,
        dstd::Vector<dftracer::utils::store::OwnedPublish>& targets);
    /// Adds the drops of `cleared`, and of the copies a drop_unwritten build
    /// did not write, from the snapshot of the publish fence. `context` is
    /// the Impl.
    static dstd::Expected<void, dstd::Error> resolve_drops(
        void* context, const dftracer::utils::store::Snapshot& fenced,
        dstd::Vector<dftracer::utils::store::OwnedPublish>& more);
    /// Whether `fenced` shows a copy that refuse_shorter() keeps.
    bool is_shorter_than_live(
        const dftracer::utils::store::Snapshot& fenced) const;
    /// The written copies and `watched` as `base` shows them. Empty with no
    /// base.
    dstd::Expected<dstd::Vector<dftracer::utils::store::internal::ScopeExpect>,
                   dstd::Error>
    expected_copies() const;
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> commit_task(
        dstd::SharedPtr<Impl> self);
    static coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>>
    commit_group_task(dstd::Vector<dstd::SharedPtr<Impl>> group);
};

/// The state behind the public index classes, for tables.cpp and index.cpp.
/// Not public: no other area may use it.
struct IndexAccess {
    static FileRef make_file(dstd::String path,
                             dftracer::utils::store::ScopeKey scope,
                             const SourceStat& stat);
    static Snapshot make_snapshot(
        dstd::Optional<dftracer::utils::store::Snapshot> snap);
    static FileBuild make_build(dstd::Path root,
                                dftracer::utils::store::Store store,
                                dftracer::utils::store::ScopeKey scope,
                                const SourceStat& stat);
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> remove_task(
        dstd::SharedPtr<Index::Impl> impl, dstd::String path);

    /// Null when the snapshot has no store.
    static const dftracer::utils::store::Snapshot* store_snapshot(
        const Snapshot& snapshot);
    static const dftracer::utils::store::ScopeKey& scope(const FileRef& file);
    /// The one rule for a copy written from the file's data: Ready and
    /// recorded from the members the snapshot holds for `file` (mtime, size
    /// and hash). A copy with no recorded source is current unless
    /// `needs_source`.
    static bool copy_current(const dftracer::utils::store::CopyInfo& info,
                             const FileRef& file, bool needs_source);

    static void put(FileBuild& build,
                    const dftracer::utils::store::NamespaceSpec& spec,
                    dstd::ByteView key, dstd::ByteView value);
    /// As above for a built-in extension, which finds its copy without
    /// building the spec.
    static void put(FileBuild& build, store::IndexExtension ext,
                    dstd::ByteView key, dstd::ByteView value);
    static void finish(FileBuild& build,
                       const dftracer::utils::store::NamespaceSpec& spec,
                       std::uint64_t params_hash);
    static void fail(FileBuild& build,
                     const dftracer::utils::store::NamespaceSpec& spec,
                     std::uint64_t params_hash);
    static void settle(FileBuild& build,
                       const dftracer::utils::store::NamespaceSpec& spec,
                       std::uint64_t params_hash, bool failed);
    static void record_error(FileBuild& build, dstd::Error error);
    static void drop_unwritten(
        FileBuild& build,
        dstd::Span<const dftracer::utils::store::NamespaceSpec> kept);
    static void clear(FileBuild& build,
                      const dftracer::utils::store::NamespaceSpec& spec);
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> stage(
        FileBuild& build);
    static coro::AsyncMutex& write_mutex(FileBuild& build);
    static void charge_to(FileBuild& build,
                          dstd::SharedPtr<trace::index::FileCharge> charge);
    static void stage_in(FileBuild& build, memory::Pool* pool);
    static memory::Pool* pool_of(const FileBuild& build);
    static bool stage_due(const FileBuild& build);
    static coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>>
    commit_group(dstd::Span<FileBuild* const> builds);
    /// Erases the keys in [begin, end) of a copy the build holds. A copy it
    /// does not hold needs no erasing.
    static void erase(FileBuild& build,
                      const dftracer::utils::store::NamespaceSpec& spec,
                      dstd::ByteView begin, dstd::ByteView end);

    static dstd::PathView root(const Index& index);
    static bool is_current(const Index& index);
    /// Whether no thread holds the lock of `index`.
    static bool is_idle(const Index& index) noexcept;
    static bool same(const Index& a, const Index& b);
    /// Opens the store, which creates its directory.
    static dstd::Expected<dftracer::utils::store::Store, dstd::Error>
    open_store(const Index& index);
    /// The store when it exists on disk, else nothing.
    static dstd::Expected<dstd::Optional<dftracer::utils::store::Store>,
                          dstd::Error>
    find_store(const Index& index);
};

}  // namespace dftracer::utils::trace::index

#endif  // DFTRACER_UTILS_TRACE_INDEX_INDEX_INTERNAL_H
