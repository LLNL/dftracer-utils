// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_INDEX_H
#define DFTRACER_UTILS_TRACE_INDEX_INDEX_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/store/file.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::index {

using SourceStat = dftracer::utils::store::SourceStat;

/// True when the file at `path`, now `size` bytes, holds more than `stored` and
/// its first `stored.size` bytes still match the sampled hash in `stored`. The
/// bytes past `stored.size` are not read and may be short or bad.
bool is_append_of(dstd::PathView path, std::uint64_t size,
                  const SourceStat& stored);

/// One recorded source equals another: mtime, size and hash.
bool same_source(const SourceStat& a, const SourceStat& b);

/// What a snapshot knows about a file or one of its extensions.
enum class Freshness : std::uint8_t { Current, Stale, Missing, Failed };

struct IndexAccess;

/// One indexed trace file of a Snapshot. Small and copyable. It is valid only
/// with the Snapshot it came from.
class FileRef {
   public:
    dstd::StringView path() const;
    const SourceStat& stat() const;

   private:
    friend struct IndexAccess;

    struct Data;

    explicit FileRef(dstd::SharedPtr<const Data> data)
        : data_(std::move(data)) {}

    dstd::SharedPtr<const Data> data_;
};

/// The index as it was when the snapshot was taken, for one query or one build
/// check. Cheap to copy and thread safe. A commit after the snapshot is not
/// visible in it.
class Snapshot {
   public:
    /// Null when the index holds no usable copy of the file.
    dstd::Optional<FileRef> file(dstd::StringView path) const;
    /// Every indexed file, in path order.
    dstd::Expected<dstd::Vector<FileRef>, dstd::Error> files() const;
    /// Compares the stored stat with `now`. Only mtime and size count, for a
    /// caller that stats a file without hashing it.
    Freshness freshness(dstd::StringView path, const SourceStat& now) const;
    /// True when the index holds Ready members of `path` recorded with exactly
    /// `recorded`, as @ref same_source compares.
    bool holds_members(dstd::StringView path, const SourceStat& recorded) const;
    /// Current when the copy is current for the file, as extension_current
    /// decides, and built with `params_hash`. A plugin extension is always
    /// Missing here.
    Freshness extension(const FileRef& file, store::IndexExtension ext,
                        std::uint64_t params_hash) const;

   private:
    friend struct IndexAccess;

    struct Impl;

    explicit Snapshot(dstd::SharedPtr<const Impl> impl)
        : impl_(std::move(impl)) {}

    dstd::SharedPtr<const Impl> impl_;
};

/// The data of one trace file, collected until commit() publishes it. Nothing
/// is visible before the commit, and a build that is never committed leaves no
/// trace. Not thread safe.
class FileBuild {
   public:
    /// Marks the extension complete for `params_hash`. An extension that was
    /// written must be finished before commit().
    void finish(store::IndexExtension ext, std::uint64_t params_hash);

    /// Keeps the older copies of the file, so the written keys add to them and
    /// replace only the same keys. By default a written extension stands for
    /// the whole file. Call before commit().
    void keep_older_copies();
    /// keep_older_copies() for keys that add to what `base` shows. The commit
    /// fails with a conflict error, and changes nothing, when another build
    /// changed an extension that this one writes since `base` was taken.
    void keep_older_copies(const Snapshot& base);

    /// For a build that `base` allowed. The commit fails with a conflict error,
    /// and changes nothing, when another build changed an extension that this
    /// one writes, or the schema of the evidence, since `base` was taken.
    void refuse_changed(const Snapshot& base);

    /// For a build that writes the whole file. The commit fails with a
    /// conflict error, and changes nothing, when the file grew and the index
    /// holds a longer part of it than this build, unless the caller saw that
    /// copy: `seen` is the stat the index had, or a default one for no copy.
    void refuse_shorter(const SourceStat& seen);

    /// Drops the file's copy of the extension in the same record as the
    /// commit. An extension the build neither writes nor clears keeps its
    /// copy. Writing and clearing one extension is an error.
    void clear(store::IndexExtension ext);

    /// Publishes every extension of the build, the failed ones and the cleared
    /// ones in one record, so a reader sees all of them or none. The build must
    /// stay alive until the task ends.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> commit();

   private:
    friend struct IndexAccess;

    struct Impl;

    explicit FileBuild(dstd::SharedPtr<Impl> impl) : impl_(std::move(impl)) {}

    dstd::SharedPtr<Impl> impl_;
};

/// The index of one root directory. Cheap to copy and thread safe.
class Index {
   public:
    /// `root` is the index directory. Nothing is created until the first
    /// build.
    static dstd::Expected<Index, dstd::Error> open(dstd::PathView root);

    dstd::Expected<Snapshot, dstd::Error> snapshot() const;

    /// Makes the next snapshot() show what other processes committed until
    /// now, which it otherwise looks for at most once per second.
    dstd::Expected<void, dstd::Error> refresh() const;

    /// Starts the data of `path`, which is named as snapshots name it, with
    /// the stat of the trace file the data is read from.
    dstd::Expected<FileBuild, dstd::Error> build(dstd::StringView path,
                                                 const SourceStat& stat) const;

    /// Drops every extension of `path`. Removing a file the index does not hold
    /// is not an error.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> remove(
        dstd::StringView path) const;

   private:
    friend struct IndexAccess;

    struct Impl;

    explicit Index(dstd::SharedPtr<Impl> impl) : impl_(std::move(impl)) {}

    dstd::SharedPtr<Impl> impl_;
};

/// Closes the kept handle of one index root so a later open sees a fresh
/// root. Call it before the root is deleted or rebuilt.
void release_root(dstd::PathView root);
/// Closes the store writer that this process holds for the index root, so its
/// data files are complete for another process, then release_root(). A failed
/// close keeps the writer, so another call can close it. A root with no store
/// is no error. No build of the root may run.
coro::CoroTask<dstd::Expected<void, dstd::Error>> close_root(dstd::Path root);
/// Moves the data files of the index root `from` into the index root `into` and
/// retires the store of `from`. The number of data files moved. Where a file or
/// a record differs, the copy of `from` wins: a file with other chunks loses
/// every extension that `from` lacks, but the time bounds of one aggregation
/// config become the union. A file of which `into` covers more keeps the copies
/// of `into`, so a late adopt never makes an index shorter, and the aggregation
/// config and time bounds of `into` stay with it when the configs differ or no
/// file of `from` wins. `from` is only read, so a later call finishes after a
/// failure or a crash. A conflict error means that other writers changed the
/// same records of `into` in every round. Every writer of `from` must be
/// closed. A build of another file in `into` may be open. Release both roots
/// first. Blocking.
dstd::Expected<std::size_t, dstd::Error> adopt_root(dstd::PathView from,
                                                    dstd::PathView into);
/// Installs the store directory `src` as `dst` when no store is there. False
/// when another process installed one first: `src` is gone and the store of
/// `dst` is that process's. The missing parents of `dst` are made, but with
/// `in_shard_run` only its index root, so a late task of a build that ended
/// does not make the folder of its run again. Release both roots first.
dstd::Expected<bool, dstd::Error> install_store_dir(dstd::PathView src,
                                                    dstd::PathView dst,
                                                    bool in_shard_run = false);
/// Removes the store directory `store` under its lifecycle lock and its
/// fence, so no change of another process is cut in half. False when it does
/// not exist. Release the root first.
dstd::Expected<bool, dstd::Error> remove_store_dir(dstd::PathView store);
/// Removes the directory `tree` and each store directory inside it, as
/// store::internal::remove_tree() does it. `roots` names the store
/// directories the caller knows of, whose lifecycle locks are held before
/// the tree moves. Release the roots first.
dstd::Expected<void, dstd::Error> remove_store_tree(
    dstd::PathView tree, dstd::Span<const dstd::PathView> roots = {});
/// Closes every kept root, every cache folder and every store writer, for an
/// exit while the runtime still runs. Each step is safe to repeat.
void release_all_roots();

}  // namespace dftracer::utils::trace::index

#endif  // DFTRACER_UTILS_TRACE_INDEX_INDEX_H
