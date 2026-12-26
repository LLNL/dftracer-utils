// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_TRANSACTION_H
#define DFTRACER_UTILS_STORE_TRANSACTION_H

// The publish transaction of a store for the index code; not public API.
// Each change that other processes can see runs under an flock on
// <dir>/.publish.lock until it is on disk, with its targets, preconditions
// and generation decided inside that fence.

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store.h>

#include <cstdint>

namespace dftracer::utils::store::internal {

/// The stamp key of a copy in a namespace that owns_stamp() accepts. It is
/// private to the copy that holds it: read it with get_current_copy(), never
/// with Snapshot::get or a scan, which in a shared namespace give the stamp
/// of an older copy when the current copy lacks one. Store::pack keeps it
/// only from the current copy. Every other key, also one that starts with
/// 0xFE, is an ordinary key.
inline constexpr dstd::StringView STAMP_KEY =
    "\xFE"
    "dftu.copy.stamp";

/// The namespaces whose name starts with this own STAMP_KEY: those of the
/// trace index.
inline constexpr dstd::StringView STAMP_NAMESPACE_PREFIX = "dftu.idx.";

inline bool owns_stamp(const NamespaceSpec& spec) {
    return dstd::StringView(spec.name.data(), spec.name.size())
        .starts_with(STAMP_NAMESPACE_PREFIX);
}

/// The value of `key` in the current copy of `scope` alone.
dstd::Expected<dstd::Optional<Value>, dstd::Error> get_current_copy(
    const Snapshot& view, const Namespace& ns, const ScopeKey& scope,
    dstd::ByteView key);

/// Which copies a read of one scope used: their files, ids, generations,
/// states, commits and erases, and the drops. Absent and Failed scopes have
/// marks too.
struct ScopeMark {
    dstd::Vector<std::uint64_t> words;

    friend bool operator==(const ScopeMark& a, const ScopeMark& b) {
        return a.words == b.words;
    }
};

dstd::Expected<ScopeMark, dstd::Error> mark(const Snapshot& view,
                                            const Namespace& ns,
                                            const ScopeKey& scope);

/// A scope that must still read as `seen` when its group is applied.
struct ScopeExpect {
    const Namespace* ns = nullptr;
    const ScopeKey* scope = nullptr;
    ScopeMark seen;
};

/// The changes of one unit, such as the copies of one trace file. A group is
/// applied whole or not at all, and never fails another group.
struct PublishGroup {
    using Resolve = dstd::Expected<void, dstd::Error> (*)(
        void* context, const Snapshot& fenced,
        dstd::Vector<OwnedPublish>& more);

    dstd::Span<const OwnedPublish> targets;
    dstd::Span<const ScopeExpect> expects;
    /// Runs inside the fence with its snapshot, after the expectations held,
    /// and may add targets, such as the drops of the scopes a rebuild did
    /// not write. The added targets must stay valid until the publish ends.
    Resolve resolve = nullptr;
    void* context = nullptr;
    /// Set, `resolve` is left out while no copy of this scope was ever
    /// published, which costs no fresh snapshot of the store.
    const Namespace* known_ns = nullptr;
    const ScopeKey* known_scope = nullptr;
};

/// Publishes every group in one record, one result per group. A group whose
/// expectation does not hold gets an error that is_conflict() accepts, and a
/// group with an invalid target gets InvalidArgument: neither changes
/// anything. An error of the fence, the snapshot or the write goes to every
/// group that was to be applied.
coro::CoroTask<dstd::Vector<dstd::Expected<void, dstd::Error>>> publish_groups(
    Store& store, dstd::Span<const PublishGroup> groups);

bool is_conflict(const dstd::Error& error);
/// The error that is_conflict() accepts, for a PublishGroup::Resolve that
/// refuses its group.
dstd::Error conflict_error();

struct ScopeRow {
    dstd::String key;
    dstd::String value;
};

/// One scope that copy_scopes() writes over the copy of another store.
struct ScopeCopy {
    NamespaceSpec spec;
    ScopeKey scope;
    /// Keeps the keys that only the written store holds. For a shared
    /// namespace.
    bool keeps_keys = false;
    /// Rows to write in place of those of a Ready scope, when not null.
    const dstd::Vector<ScopeRow>* rows = nullptr;
    /// Writes what `seen` shows of the scope again, so the written store keeps
    /// its own copy as the newest one.
    bool keeps_own = false;
};

/// The scopes that keep the data files of `from` out of the store of `into`:
/// those for which adopt_retire() with the same `settled` is refused with
/// is_scope_clash().
dstd::Expected<dstd::Vector<ScopeCopy>, dstd::Error> clashing_scopes(
    const Snapshot& from, const Snapshot& into,
    dstd::Span<const ScopeCopy> settled = {});

/// Writes what `from` shows of each of `scopes` into `store` as the newest
/// copy, with its rows, state, params, sources and stamp, all in one record.
/// The copies also stay the newest ones once the data files of `from` are in
/// the same directory. `seen` is a snapshot of `store`: a scope that changed
/// since then gives an error that is_conflict() accepts, and nothing changes.
/// A Failed scope shows no rows afterwards. `from` is only read. `resolve` is
/// PublishGroup::resolve. The rows go in batches, never as a whole scope in
/// memory. Everything named must outlive the task.
coro::CoroTask<dstd::Expected<void, dstd::Error>> copy_scopes(
    Store& store, const Snapshot& from, const Snapshot& seen,
    dstd::Span<const ScopeCopy> scopes, PublishGroup::Resolve resolve = nullptr,
    void* context = nullptr);

/// Whether an adopt was refused because both stores hold a scope that reads
/// differently in each.
bool is_scope_clash(const dstd::Error& error);

/// Installs the store directory `src` as `dst` when `dst` does not exist:
/// `src` moves, or is copied when it is on another file system, into a
/// private container next to `dst` (a TempDir), then a rename that replaces
/// nothing puts it in place under the root lifecycle lock of `dst`. False
/// when `dst` exists, such as the store of a build that won: `dst` is left
/// as it is and `src` is removed. On an error `src` moves back, or stays in
/// the container that the error names. Only the container is ever removed.
dstd::Expected<bool, dstd::Error> install_dir(dstd::PathView src,
                                              dstd::PathView dst);

/// Replaces the live store directory `dst` with `src`. `src` moves into a
/// private container next to `dst`. Under the root lifecycle lock of `dst`,
/// with the new root's publish lock and the fence of `dst` held, the two
/// roots swap in one step where the file system can, else `dst` moves into
/// the container and the new root into place; a failed second rename moves
/// the old root back, and both stay in the container when that fails too. A
/// publish that waited on the old lock finds the new one, held until the swap
/// is done, and a store open of `dst` waits on the lifecycle lock. A handle
/// of the old `dst` then refuses to write. With no `dst`, the same as
/// install_dir(). Unsupported on a file system without advisory locks. A
/// refusal before the swap moves `src` back, or leaves it in the container
/// that the error names; so does a failed second rename whose rollback put
/// the old root back. After a swap every handle of the old root is retired
/// and the old root is removed before the lifecycle lock is released. A
/// final symlink in `dst` is followed, so the lock and the renames name one
/// directory.
dstd::Expected<void, dstd::Error> replace_dir(dstd::PathView src,
                                              dstd::PathView dst);

/// Retires the store directory `dir`: under its root lifecycle lock and then
/// its fence (the process side first, which alone orders this process
/// without flock), the root moves by descriptor into a private container
/// next to it, every open handle of the root is marked retired, and the
/// container is removed before the lifecycle lock is released. False when
/// `dir` does not exist. A handle of the old `dir` then refuses to write,
/// and its close lets its writer go. The one way to remove a store root
/// that may have writers.
dstd::Expected<bool, dstd::Error> remove_root(dstd::PathView dir);

/// Removes the directory `tree` and each store root inside it. Under the
/// lifecycle lock of `tree` and those of `roots`, `tree` moves in one rename
/// into a container that is claimed from its birth. A strict walk finds the
/// roots, one sorted take locks them all, and every fence is held before
/// any root is retired. A failure up to there retires nothing and puts the
/// tree back; after it the tree never goes back. The delete goes by
/// descriptor and takes the locks of each root it meets, also of one opened
/// after the walks; a failed delete leaves the container for
/// sweep_removed(). An overlap with another live removal is TreeBusy.
dstd::Expected<void, dstd::Error> remove_tree(
    dstd::PathView tree, dstd::Span<const dstd::PathView> roots);

/// The name of the tree whose removal made the container named `name`,
/// such as "t" for ".t.removed.AbC123", else nothing.
dstd::Optional<dstd::StringView> removed_tree_name(dstd::StringView name);

/// removed_tree_name(), also for a container that its maker did not claim yet,
/// such as "t" for ".t.stage.AbC123".
dstd::Optional<dstd::StringView> container_tree_name(dstd::StringView name);

/// Whether a store makes a file with this name in its directory or in the
/// container of a removal.
bool is_store_file(dstd::StringView name);

/// Finishes the removal in the container `container` that remove_tree()
/// left: it takes the claim of the container first, retires each store root
/// inside as remove_tree() does it and removes the container, an empty one
/// too, before the claim goes. False, with nothing changed, when a live
/// removal holds the claim or the file system has no advisory locks.
dstd::Expected<bool, dstd::Error> remove_container(dstd::PathView container);

/// remove_container() of each container of a removal of `tree` next to it,
/// and of each stage whose maker ended before it claimed it.
dstd::Expected<void, dstd::Error> sweep_removed(dstd::PathView tree);

/// Store::adopt() of `from` into `to`, then the retire of `from` as
/// remove_root() does it, under the same locks, so no writer of `from`
/// records between the move and the removal. The number of data files
/// moved. A source that holds another store root is TreeBusy. A scope of
/// `settled`, such as one that copy_scopes() wrote, is no clash while the
/// copies of `to` hide every copy and drop that `from` holds of it. In a
/// namespace that owns_stamp() accepts, a key that only one side holds is a
/// clash, since two builds of one file give their keys no shared meaning.
dstd::Expected<std::size_t, dstd::Error> adopt_retire(
    dstd::PathView from, dstd::PathView to,
    dstd::Span<const ScopeCopy> settled = {});

/// The fence holds of this process since it started.
struct FenceStats {
    std::uint64_t holds = 0;
    std::uint64_t total_ns = 0;
    std::uint64_t max_ns = 0;
    /// Fenced views read from the directory, not reused.
    std::uint64_t views = 0;
};

FenceStats fence_stats() noexcept;

/// The points where a test probe may run.
enum class FencePoint : std::uint8_t {
    /// Inside the fence, before the snapshot of the fence opens.
    Held,
    /// Store::pack staged its copies and has not entered the fence yet.
    PackStaged,
    /// A lock attempt that does not wait found the publish lock held, and
    /// the caller waits for it now.
    Contended,
    /// Store::commit of a plain batch, before the writer picks its copy.
    BatchChecked,
    /// install_dir() moved its tree next to the destination and has not
    /// renamed it into place yet.
    InstallStaged,
    /// replace_dir() swapped the roots and still holds both locks.
    Replaced,
    /// A fence of this process found the fence of its root held by another
    /// state of this process, and waits for it now.
    LocalWait,
    /// A close settled its hidden records and has not entered the fence.
    CloseSettled,
    /// replace_dir() without an exchange moved the old root aside and has not
    /// put the new one in place.
    ReplaceMoved,
    /// Store::adopt holds both lifecycle locks and both fences.
    AdoptHeld,
    /// A record of only what shows nothing took the entries it records and
    /// has not recorded them.
    Drained,
    /// erase_staged() found the building copy and has not queued the erase.
    StagedErase,
    /// flush() settled its hidden records and has not checked for shown ones.
    FlushSettled,
    /// Any other record took the entries it records and has not recorded
    /// them.
    PendingDrained,
    /// A batch picked its copy and was admitted, and has not appended or
    /// queued its bytes.
    Admitted,
    /// A publish or a close waits for admitted batches to land.
    LandWait,
    /// A writer open checked the root and has not made its data file.
    WriterChecked,
    /// An adopt moved the data files and still holds both locks.
    AdoptMoved,
    /// The retire path holds the lifecycle locks and the fences of the roots
    /// it retires and has not retired them.
    RetireHeld,
    /// A close wrote its last record and its footer blocks, and has not
    /// entered the fence for the footer record.
    CloseRecorded,
    /// The delete of Store::pack proved its files dead inside the fence and
    /// has not removed them.
    PackProved,
    /// The retire path holds the lifecycle lock of a root and has not taken
    /// its fence.
    RetireLocked,
    /// A close found another close of the same store running and waits for
    /// its result.
    CloseWait,
    /// A close wrote the footer record and has not closed the data file.
    FooterMarked,
    /// A batch with big values was admitted and has not written them.
    BigWrite,
    /// A close sealed its data and has not synced it.
    CloseSyncing,
    /// The retire path moved a root into its container and let its fence
    /// go, and has not removed the container.
    RetireMoved,
    /// A flush wrote its record inside the fence and let the fence go, and
    /// has not synced the record.
    FlushRecorded,
    /// A sync of the records that wait for one holds the sync lock and has
    /// not synced.
    TicketSync,
    /// A release of the data file found a sync running and waits for it.
    ReleaseWait,
    /// A plain batch with big values wrote them and has not appended the
    /// rest of its bytes.
    BigPlaced,
    /// remove_tree() renamed the tree into its container and still holds
    /// the lifecycle locks.
    TreeMoved,
    /// A lifecycle lock of this process is held by another thread, and the
    /// caller waits for it now.
    LifecycleWait,
    /// A close took its scope of writers and has not looked at the state.
    CloseStart,
    /// A sync of queued items found a durable one and has not taken the
    /// sync lock.
    QueuedSync,
    /// A flush found the writer taken by a close and waits for that close.
    FlushJoined,
    /// A close wrote its last record and let the fence go, and has not
    /// synced it.
    CloseLastRecord,
    /// A teardown close failed and has not discarded its writer.
    CloseDiscard,
    /// remove_tree() holds the lifecycle locks of the tree and of the roots
    /// it was given and has not moved the tree.
    TreeLocked,
    /// An adopt found no data file name in both roots and has moved none.
    AdoptChecked,
    /// A close that owned its run set the run done and has not returned.
    CloseRunDone,
    /// A change read the floors of its record and is not counted yet.
    FloorsChecked,
    /// A flush read the writer and the close of the state and has not
    /// acted on them.
    FlushTook,
    /// A fenced change let its fence go and has not returned.
    FenceLeft,
    /// remove_tree() made its container under a stage name and has not
    /// claimed it.
    RemovalStaged,
    /// remove_tree() locked the roots in its container and found its parent
    /// in place, and has not retired them.
    RootsLocked,
    /// A delete of the retire path read the entries of a directory and has
    /// removed none of them.
    DeleteRead,
    /// A retire took a strong reference to an open store while it scans the
    /// open stores for the root it retires.
    RegistryScan,
    /// A fence read its fresh view of the root and has not checked that the
    /// root is still at its path.
    FencedViewRead,
    /// A delete of the retire path opened a directory and has not read it.
    DeleteOpened,
    /// A delete of the retire path read a directory and has not checked
    /// whether it is a root.
    DeleteListed,
    /// A delete of the retire path removed the entries it read of a
    /// directory and has not removed the directory.
    DeleteCleared
};

#if DFTRACER_UTILS_TEST_PROBES
/// Called at each FencePoint, or nothing with nullptr. Process-wide.
void set_fence_probe(void (*probe)(FencePoint point)) noexcept;
/// The flock of the fence fails with this errno `times` times, or until
/// reset with 0 when `times` is 0. ENOLCK reads as a full lock table, other
/// values as no flock support.
void set_lock_errno(int error, std::uint32_t times = 0) noexcept;
/// replace_dir() finds no exchange of two directories and install_dir() no
/// rename that refuses to replace, as on a file system that has neither.
void set_no_exchange(bool simulated) noexcept;
/// The next rename of replace_dir() that puts the new root in place after
/// the old one moved aside fails.
void fail_next_second_rename() noexcept;
/// The next retire of a root fails before it takes effect.
void fail_next_retire_rename() noexcept;
/// The next retire of the store root `root`, by its path or its identity,
/// fails before it takes effect.
void fail_retire_rename_of(dstd::PathView root);
/// 1 makes an adopt find no rename that does not replace, so it moves each
/// data file with a hard link and an unlink, 2 also no hard link, and 3
/// makes the source read as on another file system. 4 fails each hard link of
/// a move that keeps its source with Condition::Io. 0 turns it off.
void set_data_move_support(int level) noexcept;
/// The `nth` rename of a data file by adopt from now fails, from 1. 0 turns
/// it off.
void fail_data_move(std::uint32_t nth) noexcept;
/// The `nth` rename that moves a data file back after a failed adopt fails,
/// from 1. 0 turns it off.
void fail_undo_move(std::uint32_t nth) noexcept;
/// While set, every floor read of a snapshot fails.
void fail_floor_reads(bool fail) noexcept;
/// While set, the record gate of every writer starts no record task, so
/// only the caller's flush, publish or close shows data.
void hold_record_tasks(bool hold) noexcept;
/// The count of floor reads of every snapshot so far.
std::uint64_t floor_reads() noexcept;
/// The count of open extents that an explicit seal of every writer sealed
/// so far.
std::uint64_t lane_seals() noexcept;
/// The close of every live store that runs at exit, with the discard of a
/// writer that cannot close.
void close_all_at_exit() noexcept;
/// The count of stores of this process that did not end yet.
std::size_t live_stores() noexcept;
#endif

}  // namespace dftracer::utils::store::internal

#endif  // DFTRACER_UTILS_STORE_TRANSACTION_H
