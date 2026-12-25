// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_FOLD_FINALIZE_H
#define DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_FOLD_FINALIZE_H

// Steps the folds share when they write their extension after a scan.
// Internal to the extensions; not installed.

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

namespace dftracer::utils::trace::index::extensions {

/// The snapshot of the index at @p index_path, taken once and kept in
/// @p snapshots. Null, with a warning that names @p what, when the index
/// cannot be opened or read.
inline const trace::index::Snapshot* held_snapshot(
    dstd::HashMap<dstd::String, trace::index::Snapshot>& snapshots,
    dstd::PathView index_path, dstd::StringView what) {
    auto at = snapshots.find(index_path.str());
    if (at != snapshots.end()) return &at->second;
    const auto checked = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!checked) {
        DFTRACER_UTILS_LOG_WARN("{} check failed for {}: {}", what,
                                index_path.str(), checked.error().format());
        return nullptr;
    }
    auto taken = checked->snapshot();
    if (!taken) {
        DFTRACER_UTILS_LOG_WARN("{} check failed for {}: {}", what,
                                index_path.str(), taken.error().format());
        return nullptr;
    }
    return &snapshots.emplace(dstd::String(index_path.str()), std::move(*taken))
                .first->second;
}

/// Whether the index at @p index_path holds @p logical and a scan is to write
/// its @p extension, as @ref lacks_scan_copy. False too when the index cannot
/// be read, with a warning that names @p what.
inline bool lacks_extension(
    dstd::HashMap<dstd::String, trace::index::Snapshot>& snapshots,
    dstd::PathView index_path, dstd::StringView what, dstd::StringView logical,
    trace::index::store::IndexExtension extension) {
    const trace::index::Snapshot* held =
        held_snapshot(snapshots, index_path, what);
    if (!held) return false;
    const auto ref = held->file(logical);
    return ref && trace::index::lacks_scan_copy(*held, *ref, extension);
}

/// The logical path of @p file when its @p extension is to be written: the
/// fold has data for it, the scan read the file whole (@p is_covered), and the
/// index at @p index_path lacks a current @p extension.
inline dstd::Optional<dstd::String> pending_extension(
    dstd::HashMap<dstd::String, trace::index::Snapshot>& snapshots,
    bool is_covered, dstd::PathView file, dstd::PathView index_path,
    bool has_data, dstd::StringView what,
    trace::index::store::IndexExtension extension) {
    if (index_path.empty() || !has_data || !is_covered) return dstd::nullopt;
    dstd::String logical = fileio::get_logical_path(file);
    if (!lacks_extension(snapshots, index_path, what, logical, extension))
        return dstd::nullopt;
    return logical;
}

}  // namespace dftracer::utils::trace::index::extensions

#endif  // DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_FOLD_FINALIZE_H
