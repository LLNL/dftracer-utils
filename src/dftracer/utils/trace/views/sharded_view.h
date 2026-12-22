// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_SHARDED_VIEW_H
#define DFTRACER_UTILS_TRACE_VIEWS_SHARDED_VIEW_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>

namespace dftracer::utils::trace::views {

/// Query a set of immutable, read-only index shards as one logical index.
///
/// Each shard is a self-contained `.dftindex` covering its own set of trace
/// files. A ShardedView enumerates every shard's files, applies the caller's
/// View configuration to a single-index View per shard (so each shard keeps its
/// aggregation fast path, which the executor only takes when all files share
/// one index), runs the per-shard `aggregate_partial()`, and reduces the
/// partials with `merge_partials_to_table()` / `merge_counter_partials()`. This
/// is the in-process form of the distributed MPI reduce in `dftracer_view`.
///
/// Fully read-only. Every shard is opened read-only for file enumeration and
/// for the per-shard `aggregate_partial()` (the tier read opens the aggregation
/// DB read-only; the scan fallback reads the index without writing). It never
/// builds, rebuilds, or persists a rollup - unlike `collect()`/`materialize()`,
/// which do - so it takes no index write lock and is safe against shards on a
/// read-only mount or NFS.
class ShardedView {
   public:
    /// Applies the caller's view options to a base View and returns it, as
    /// the `configure` lambda in `dftracer_view` does. The same configuration
    /// is applied to every shard and to the merger, so all partials are
    /// compatible.
    using Configure = dstd::Function<View(View)>;

    /// Discover shards by reading `<root>/shards.json`; each shard's `path`
    /// resolves relative to `root`. Empty shards are dropped. An Io error
    /// result when the manifest is absent or unreadable, and an
    /// InvalidArgument one when it was built with a schema version this build
    /// cannot read.
    static dstd::Result<ShardedView> from_manifest(dstd::PathView root);

    /// Use an explicit set of shard index directories, bypassing the manifest.
    static ShardedView from_shard_dirs(dstd::Vector<dstd::Path> shard_dirs);

    dstd::Span<const dstd::Path> shard_dirs() const {
        return dstd::Span<const dstd::Path>(shard_dirs_.data(),
                                            shard_dirs_.size());
    }

    /// Aggregate (group_by/agg) across all shards into one table. `configure`
    /// must set an aggregation; a raw-event configuration has no partial to
    /// merge. The error of a shard that cannot be read or aggregated is the
    /// result.
    coro::CoroTask<dstd::Result<dftracer::utils::dataframe::DataFrame>>
    aggregate(Configure configure) const;

    /// Aggregate a counter query across all shards, emitting the merged rows as
    /// ph=2 counter events into `sink`.
    coro::CoroTask<dstd::Result<ExportStats>> aggregate_counters(
        Configure configure, ExportSink& sink) const;

   private:
    explicit ShardedView(dstd::Vector<dstd::Path> shard_dirs)
        : shard_dirs_(std::move(shard_dirs)) {}

    dstd::Result<dstd::Vector<ViewFile>> shard_view_files(
        dstd::PathView shard_dir) const;
    dstd::Result<dstd::Vector<View>> shards(const Configure& configure) const;

    dstd::Vector<dstd::Path> shard_dirs_;
};

/// Write the root's `shards.json` manifest cataloging `shard_dirs` as the
/// shards of one index root. Each shard directory is opened read-only to record
/// its file count. A shard path is stored relative to `root` when it lives
/// under it, so a shard under `<root>/shards/` is stored as `shards/<n>`, else
/// absolute. Overwrites any existing manifest atomically. A later
/// `ShardedView::from_manifest(root)` reads the set back. The error of a shard
/// that cannot be opened, or of the manifest write, is the result.
dstd::Result<void> write_shard_set(dstd::PathView root,
                                   dstd::Span<const dstd::Path> shard_dirs);

/// Merge the shards the root's `shards.json` names into the root's own store,
/// and return the number of trace files the shards indexed. A shard of new
/// trace files moves its data files. A shard that replaces an indexed trace
/// publishes its records through the destination writer, in bounded batches,
/// so its scope generations supersede the previous copies. Removes the
/// manifest and the shard directories after every shard succeeds.
///
/// An Io error result when the root has no manifest, and the error of the move
/// when a file cannot move or publish: the remaining data stays in its shard,
/// with the manifest and the shard directories, so a later call retries the
/// merge without a rebuild. Releases the handles of the root and of every
/// shard.
dstd::Result<std::size_t> consolidate_shard_set(dstd::PathView root);

/// Merge a shard set's aggregation tiers into one consolidated tier index at
/// `out_root` WITHOUT re-reading traces. Each shard's tier is re-keyed into a
/// unified intern dictionary and combined by the merge operator, so the result
/// answers tier-covered queries from one index, while the shards stay in place.
/// Returns the number of files cataloged, or the error of the manifest, a shard
/// or the write.
dstd::Result<std::size_t> merge_shard_set(dstd::PathView root,
                                          dstd::PathView out_root);

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_SHARDED_VIEW_H
