// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_STORE_ROOT_LAYOUT_H
#define DFTRACER_UTILS_TRACE_INDEX_STORE_ROOT_LAYOUT_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::trace::index {

inline constexpr dstd::StringView INDEX_ROOT_NAME = ".dftindex";
inline constexpr dstd::StringView STORE_DIR = "store";
inline constexpr dstd::StringView ROLLUPS_DIR = "rollups";
inline constexpr dstd::StringView LOOKUPS_DIR = "lookups";
inline constexpr dstd::StringView PHASE_SEEDS_DIR = "phase_seeds";
inline constexpr dstd::StringView VIEWS_DIR = "views";
inline constexpr dstd::StringView VIEW_PARTS_DIR = "parts";
inline constexpr dstd::StringView SHARDS_DIR = "shards";
// `shards/run-<id>/<n>` is a shard of one build, `shards/<n>` one of a rank.
inline constexpr dstd::StringView SHARD_RUN_PREFIX = "run-";
inline constexpr dstd::StringView SHARD_MANIFEST = "shards.json";
inline constexpr dstd::StringView SPILL_DIR = "spill";

// The index root `path` names: the `.dftindex` directory itself, the one beside
// a file or inside a directory, or the enclosing view or shard root.
// It looks at the disk only for a path with an extension.
dstd::Path normalize_index_root(dstd::PathView path);
// The same for a path that is known to name a directory, which may not exist
// yet. It never looks at the disk.
dstd::Path index_root_in(dstd::PathView directory);
dstd::Path store_dir(dstd::PathView root);
// The store directory under the root `path` names, normalized first, so a plain
// directory names its own `.dftindex`. Empty `path` names nothing.
dstd::Path store_of(dstd::PathView path);
dstd::Path rollups_dir(dstd::PathView root);
dstd::Path lookups_dir(dstd::PathView root);
dstd::Path phase_seeds_dir(dstd::PathView root);
dstd::Path views_dir(dstd::PathView root);
dstd::Path view_root(dstd::PathView root, dstd::StringView slug);
dstd::Path view_parts_dir(dstd::PathView view_root);
dstd::Path shards_dir(dstd::PathView root);
dstd::Path shard_root(dstd::PathView root, std::size_t n);
dstd::Path shard_manifest_path(dstd::PathView root);
dstd::Path spill_dir(dstd::PathView root);

// The nearest ancestor-or-self of `path` that is a view or shard root, that is
// `<x>/.dftindex/{views,shards}/<name>` or `<x>/.dftindex/shards/run-<id>/<n>`.
// Lexical only.
dstd::Optional<dstd::Path> nested_root_of(dstd::PathView path);

}  // namespace dftracer::utils::trace::index

#endif
