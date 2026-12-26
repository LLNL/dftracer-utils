// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/index/store/root_layout.h>

namespace dftracer::utils::trace::index {

dstd::Path store_dir(dstd::PathView root) { return root / STORE_DIR; }

namespace {

// The root that the text of `path` alone gives.
dstd::Optional<dstd::Path> spelled_root(dstd::PathView path) {
    if (auto nested = nested_root_of(path)) return nested;
    // A trailing separator leaves the last component empty, so it is neither
    // the index directory nor a file with an extension.
    const dstd::StringView text = path.str();
    if (!text.empty() &&
        dstd::path_detail::is_separator(text.back(), dstd::HOST_PATH_STYLE)) {
        dstd::StringView stripped = text;
        while (stripped.size() > 1 &&
               dstd::path_detail::is_separator(stripped.back(),
                                               dstd::HOST_PATH_STYLE)) {
            stripped.remove_suffix(1);
        }
        const dstd::PathView base(stripped);
        if (base.filename() == INDEX_ROOT_NAME) return dstd::Path(stripped);
        return base / INDEX_ROOT_NAME;
    }
    if (path.filename() == INDEX_ROOT_NAME) return dstd::Path(text);
    if (path.parent().filename() == INDEX_ROOT_NAME) {
        return dstd::Path(path.parent());
    }
    return dstd::nullopt;
}

}  // namespace

dstd::Path normalize_index_root(dstd::PathView path) {
    if (auto root = spelled_root(path)) return std::move(*root);
    if (!path.extension().empty() &&
        !dstd::fs::is_directory(path).value_or(true)) {
        return path.parent() / INDEX_ROOT_NAME;
    }
    return path / INDEX_ROOT_NAME;
}

dstd::Path index_root_in(dstd::PathView directory) {
    if (auto root = spelled_root(directory)) return std::move(*root);
    return directory / INDEX_ROOT_NAME;
}

dstd::Path store_of(dstd::PathView path) {
    if (path.empty()) return {};
    return store_dir(normalize_index_root(path));
}

dstd::Path rollups_dir(dstd::PathView root) { return root / ROLLUPS_DIR; }

dstd::Path lookups_dir(dstd::PathView root) { return root / LOOKUPS_DIR; }

dstd::Path phase_seeds_dir(dstd::PathView root) {
    return root / PHASE_SEEDS_DIR;
}

dstd::Path views_dir(dstd::PathView root) { return root / VIEWS_DIR; }

dstd::Path view_root(dstd::PathView root, dstd::StringView slug) {
    return views_dir(root) / slug;
}

dstd::Path view_parts_dir(dstd::PathView view_root) {
    return view_root / VIEW_PARTS_DIR;
}

dstd::Path shards_dir(dstd::PathView root) { return root / SHARDS_DIR; }

dstd::Path shard_root(dstd::PathView root, std::size_t n) {
    return shards_dir(root) / dstd::to_string(n);
}

dstd::Path shard_manifest_path(dstd::PathView root) {
    return root / SHARD_MANIFEST;
}

dstd::Path spill_dir(dstd::PathView root) { return root / SPILL_DIR; }

dstd::Optional<dstd::Path> nested_root_of(dstd::PathView path_view) {
    const dstd::StringView path = path_view.str();
    // Runs for every index path a query resolves, so it scans the text and
    // allocates only for a match. The deepest match wins.
    dstd::Optional<dstd::StringView> found;
    std::size_t from = 0;
    while (from < path.size()) {
        const std::size_t at = path.find(INDEX_ROOT_NAME, from);
        if (at == dstd::StringView::npos) break;
        from = at + 1;
        if (at != 0 && path[at - 1] != '/') continue;
        std::size_t kind = at + INDEX_ROOT_NAME.size();
        if (kind >= path.size() || path[kind] != '/') continue;
        ++kind;
        dstd::StringView rest = path.substr(kind);
        std::size_t name = 0;
        if (rest.starts_with(VIEWS_DIR) && rest.size() > VIEWS_DIR.size() &&
            rest[VIEWS_DIR.size()] == '/') {
            name = kind + VIEWS_DIR.size() + 1;
        } else if (rest.starts_with(SHARDS_DIR) &&
                   rest.size() > SHARDS_DIR.size() &&
                   rest[SHARDS_DIR.size()] == '/') {
            name = kind + SHARDS_DIR.size() + 1;
            if (path.substr(name).starts_with(SHARD_RUN_PREFIX)) {
                const std::size_t shard = path.find('/', name);
                if (shard == dstd::StringView::npos) continue;
                name = shard + 1;
            }
        } else {
            continue;
        }
        const std::size_t end = path.find('/', name);
        if (end == name || name >= path.size()) continue;
        found =
            path.substr(0, end == dstd::StringView::npos ? path.size() : end);
    }
    if (!found) return dstd::nullopt;
    return dstd::Path(*found);
}

}  // namespace dftracer::utils::trace::index
