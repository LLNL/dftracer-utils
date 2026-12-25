// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_STORE_SHARD_MANIFEST_H
#define DFTRACER_UTILS_TRACE_INDEX_STORE_SHARD_MANIFEST_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::trace::index::store {

/// One immutable index shard of an index root. `path` names the shard's own
/// index root, relative to the root holding the manifest. `file_count` counts
/// the trace files the shard indexes and `event_count` its event count.
struct IndexShardEntry {
    dstd::String path;
    std::uint64_t file_count = 0;
    std::uint64_t event_count = 0;

    bool empty() const noexcept { return file_count == 0; }
};

/// Catalog of the immutable shards one index root collects before its merge.
/// Persisted as `shards.json` in the root and published atomically, so a reader
/// sees either the whole previous manifest or the whole new one, never a torn
/// file. `format_version` is the index FORMAT_VERSION the shards were built
/// with; a reader rejects a manifest whose version it cannot read.
struct IndexShardManifest {
    dstd::Optional<std::uint32_t> format_version;
    dstd::Vector<IndexShardEntry> shards;
};

/// Serialize to the on-disk JSON representation.
dstd::String to_json(const IndexShardManifest& manifest);

/// Parse the on-disk JSON representation. Returns a Parse error on malformed
/// input.
dstd::Result<IndexShardManifest> parse_manifest(dstd::StringView json);

/// Write `manifest` to the root's `shards.json`, creating `root` if needed.
/// Writes a temporary file beside it and renames it into place so a concurrent
/// reader never observes a partial manifest. Returns an Io error on I/O
/// failure. The manifest's `format_version` must be set.
dstd::Result<void> write_shard_manifest(dstd::PathView root,
                                        const IndexShardManifest& manifest);

/// Read the root's `shards.json`. Returns dstd::nullopt when the file is
/// absent; returns an Io or Parse error when it exists but cannot be read or
/// parsed.
dstd::Result<dstd::Optional<IndexShardManifest>> read_shard_manifest(
    dstd::PathView root);

/// Resolve the index root under `target` that holds a manifest, else empty.
/// Accepts the root itself or the directory its `.dftindex` sits in, so a tool
/// autodetects a shard set by pointing at the trace directory.
dstd::Path resolve_shard_set_root(dstd::PathView target);

}  // namespace dftracer::utils::trace::index::store

#endif  // DFTRACER_UTILS_TRACE_INDEX_STORE_SHARD_MANIFEST_H
