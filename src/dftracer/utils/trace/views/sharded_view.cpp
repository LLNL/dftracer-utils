// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/shard_manifest.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/sharded_view.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <utility>

namespace dftracer::utils::trace::views {

namespace {

// Each shard's aggregate_partial, run concurrently in waves as wide as the
// spill budget allows, the budget split evenly across a wave.
coro::CoroTask<dstd::Result<dstd::Vector<dstd::String>>> collect_partials(
    dstd::Result<dstd::Vector<View>> found) {
    if (!found) co_return found.error();
    dstd::Vector<View>& shards = *found;
    dstd::Vector<dstd::String> partials;
    if (shards.empty()) co_return partials;
    const std::uint64_t configured = shards.front().memory_budget_bytes();
    const std::size_t ways =
        common::concurrent_spill_ways(configured, shards.size());
    const std::uint64_t share = common::share_spill_budget(configured, ways);
    partials.reserve(shards.size());
    for (std::size_t at = 0; at < shards.size(); at += ways) {
        const std::size_t end = std::min(shards.size(), at + ways);
        dstd::Vector<dataframe::LazyResult<dstd::String>> plans;
        plans.reserve(end - at);
        for (std::size_t i = at; i < end; ++i)
            plans.push_back(shards[i].memory_budget(share).aggregate_partial());
        dstd::Vector<coro::CoroTask<dstd::Result<dstd::String>>> runs;
        runs.reserve(plans.size());
        for (const auto& p : plans) runs.push_back(p.collect());
        auto done = co_await coro::when_all(std::move(runs));
        for (auto& d : done) {
            if (!d) co_return d.error();
            partials.push_back(std::move(*d));
        }
    }
    co_return partials;
}

// The shards' partials, merged by `merge` on `merger`.
template <class T, class Merge>
coro::CoroTask<dstd::Result<T>> merge_shard_partials(
    dstd::Result<dstd::Vector<View>> found, View merger, Merge merge) {
    auto collecting = collect_partials(std::move(found));
    auto collected = co_await collecting;
    if (!collected) co_return collected.error();
    dstd::Vector<dstd::StringView> pv(collected->begin(), collected->end());
    co_return merge(merger, dstd::Span<const dstd::StringView>(pv));
}

dstd::Result<
    dstd::Optional<dftracer::utils::trace::index::store::IndexShardManifest>>
manifest_at(dstd::PathView root) {
    return dftracer::utils::trace::index::store::read_shard_manifest(root);
}

// The path without links, `.` and `..`, so two names of a folder compare equal.
dstd::Path real_path(dstd::PathView path) {
    auto real = dstd::fs::weakly_canonical(path);
    if (real) return std::move(*real);
    auto full = dstd::fs::absolute(path);
    return dstd::normalize(full ? full->view() : path);
}

// `shard_dirs` without a second name of the same index root.
dstd::Vector<dstd::Path> distinct_shards(
    dstd::Span<const dstd::Path> shard_dirs) {
    dstd::Vector<dstd::Path> distinct;
    distinct.reserve(shard_dirs.size());
    dstd::Set<dstd::Path> seen;
    for (const auto& dir : shard_dirs) {
        if (seen.insert(real_path(trace::index::normalize_index_root(dir)))
                .second)
            distinct.push_back(dir);
    }
    return distinct;
}

}  // namespace

ShardedView ShardedView::from_shard_dirs(dstd::Vector<dstd::Path> shard_dirs) {
    return ShardedView(distinct_shards(shard_dirs));
}

dstd::Result<ShardedView> ShardedView::from_manifest(dstd::PathView root) {
    auto read = manifest_at(root);
    if (!read) return read.error();
    const auto& manifest = *read;
    if (!manifest) {
        return common::make_error<"no shard manifest at {}">(
            common::ErrorCode::Io,
            dftracer::utils::trace::index::shard_manifest_path(root).str());
    }
    constexpr std::uint32_t INDEX_FORMAT_VERSION =
        static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION);
    if (manifest->format_version !=
        dstd::Optional<std::uint32_t>(INDEX_FORMAT_VERSION)) {
        const dstd::String found =
            manifest->format_version
                ? dstd::to_string(*manifest->format_version)
                : dstd::String("(missing)");
        return common::make_error<
            "shard manifest format version {} does not match this build's {}">(
            common::ErrorCode::InvalidArgument, found, INDEX_FORMAT_VERSION);
    }

    dstd::Vector<dstd::Path> dirs;
    dirs.reserve(manifest->shards.size());
    for (const auto& shard : manifest->shards) {
        if (shard.empty()) continue;
        dirs.push_back(root / shard.path);
    }
    return ShardedView(std::move(dirs));
}

dstd::Result<dstd::Vector<ViewFile>> ShardedView::shard_view_files(
    dstd::PathView shard_dir) const {
    // A shard's Members scopes store each file's full canonical path, so it
    // locates the trace directly and the index may live apart from it.
    auto snapshot =
        dftracer::utils::trace::index::plan::open_snapshot(shard_dir);
    if (!snapshot) return snapshot.error();
    const auto indexed = snapshot->files();
    if (!indexed) return indexed.error();
    dstd::Vector<ViewFile> files;
    files.reserve(indexed->size());
    for (const auto& file : *indexed) {
        ViewFile vf;
        vf.file_path = dstd::Path(file.path());
        vf.index_path = dstd::Path(shard_dir);
        files.push_back(std::move(vf));
    }
    return files;
}

dstd::Result<dstd::Vector<View>> ShardedView::shards(
    const Configure& configure) const {
    dstd::Vector<View> out;
    out.reserve(shard_dirs_.size());
    for (const auto& dir : shard_dirs_) {
        auto listed = shard_view_files(dir);
        if (!listed) return listed.error();
        if (listed->empty()) continue;
        out.push_back(configure(View::from_files(std::move(*listed))));
    }
    return out;
}

coro::CoroTask<dstd::Result<dftracer::utils::dataframe::DataFrame>>
ShardedView::aggregate(Configure configure) const {
    return merge_shard_partials<dftracer::utils::dataframe::DataFrame>(
        shards(configure), configure(View::from_files({})),
        [](const View& merger, dstd::Span<const dstd::StringView> pv) {
            return merger.merge_partials(pv);
        });
}

coro::CoroTask<dstd::Result<ExportStats>> ShardedView::aggregate_counters(
    Configure configure, ExportSink& sink) const {
    return merge_shard_partials<ExportStats>(
        shards(configure), configure(View::from_files({})),
        [&sink](const View& merger, dstd::Span<const dstd::StringView> pv) {
            return merger.merge_counter_partials(pv, sink);
        });
}

namespace {

constexpr dstd::StringView SHARD_SET_LOCK = ".shard_set.lock";
constexpr dstd::StringView SHARD_RUN_LOCK = ".lock";

// The flock of the shard set of `root`. A manifest write and a consolidate
// hold it, so a consolidate keeps the set from the adopt to the cleanup.
dstd::Result<dstd::File> lock_shard_set(dstd::PathView root) {
    // A directory that cannot be made fails the open below.
    dstd::fs::create_directories(root).discard();
    const dstd::Path path = root / SHARD_SET_LOCK;
    auto opened =
        dstd::File::open(path, {.access = dstd::Access::ReadWrite,
                                .creation = dstd::Creation::IfNeeded});
    if (!opened) {
        return common::make_error<"cannot open the shard set lock {}: {}">(
            common::ErrorCode::Io, path.str(), opened.error().message());
    }
    auto locked = opened->lock();
    // Without flock the set has no guard across processes, as the store
    // itself under its single writer setting.
    if (!locked && !locked.error().is(dstd::Condition::Unsupported)) {
        return common::make_error<"cannot lock the shard set {}: {}">(
            common::ErrorCode::Io, path.str(), locked.error().message());
    }
    return std::move(*opened);
}

using trace::index::store::IndexShardManifest;

// `path` relative to `base`, or empty when it lies elsewhere or is `base`.
// Both are real paths.
dstd::Path path_below(dstd::PathView path, dstd::PathView base) {
    dstd::Path rel = dstd::relative(path, base);
    if (rel.str() == "." || rel.str() == ".." || rel.str().starts_with("../"))
        return {};
    return rel;
}

// The index root of a shard of the set, which its entry may name by the
// folder of its traces.
dstd::Path root_of_shard(dstd::PathView root,
                         const trace::index::store::IndexShardEntry& shard) {
    return real_path(trace::index::normalize_index_root(root / shard.path));
}

// The caller holds the lock of the set.
dstd::Result<IndexShardManifest> catalog_shards(
    dstd::PathView root, dstd::Span<const dstd::Path> shard_dirs) {
    IndexShardManifest manifest;
    manifest.format_version =
        static_cast<std::uint32_t>(DFTRACER_UTILS_INDEX_FORMAT_VERSION);
    manifest.shards.reserve(shard_dirs.size());
    const dstd::Path real_root = real_path(root);
    for (const auto& dir : distinct_shards(shard_dirs)) {
        auto snapshot = trace::index::plan::open_snapshot(dir);
        if (!snapshot) return snapshot.error();
        const auto indexed = snapshot->files();
        if (!indexed) return indexed.error();

        trace::index::store::IndexShardEntry entry;
        entry.file_count = static_cast<std::uint64_t>(indexed->size());
        entry.path = dstd::String(path_below(real_path(dir), real_root).str());
        // A reader joins the entry to the root, so a shard elsewhere is
        // absolute, and so is one whose folder below the root would name
        // another index. It keeps its links, since the name tells an index from
        // a folder of traces.
        if (entry.path.empty() ||
            root_of_shard(root, entry) !=
                real_path(trace::index::normalize_index_root(dir))) {
            auto full = dstd::fs::absolute(dir);
            if (!full) return full.error();
            entry.path = dstd::String(full->str());
        }
        manifest.shards.push_back(std::move(entry));
    }
    auto written = trace::index::store::write_shard_manifest(root, manifest);
    if (!written) return written.error();
    return manifest;
}

// The folders of `shards`, the real path of the shards folder of `root`, that
// hold a shard of its manifest. A path that cannot be resolved is an error, so
// no caller takes its folder for one that nobody names.
dstd::Result<dstd::Set<dstd::String>> named_folders(dstd::PathView root,
                                                    dstd::PathView shards) {
    dstd::Set<dstd::String> names;
    const auto manifest = manifest_at(root);
    if (!manifest) return manifest.error();
    if (!*manifest) return names;
    for (const auto& shard : (*manifest)->shards) {
        const auto real = dstd::fs::weakly_canonical(
            trace::index::normalize_index_root(root / shard.path));
        if (!real) return real.error();
        const dstd::Path below = path_below(*real, shards);
        if (!below.empty())
            names.emplace(below.str().substr(0, below.str().find('/')));
    }
    return names;
}

// The names in the folder `dir`, none when it does not exist.
dstd::Result<dstd::Vector<dstd::String>> names_in(dstd::PathView dir) {
    dstd::Vector<dstd::String> names;
    const auto opened = dstd::Dir::open(dir);
    if (!opened) {
        if (opened.error().is(dstd::Condition::NotFound)) return names;
        return opened.error();
    }
    auto entries = opened->entries();
    if (!entries) return entries.error();
    for (const dstd::DirEntry& entry : *entries) names.emplace_back(entry.name);
    if (entries->error() != 0) {
        return common::make_error<"cannot list {}">(common::ErrorCode::Io,
                                                    dir.str());
    }
    return names;
}

// Whether `path` is a folder and not a link to one.
bool is_folder(dstd::PathView path) {
    const auto held = dstd::fs::lstat(path);
    return held && held->kind == dstd::fs::FileKind::Directory;
}

// Removes the folder `dir` when it is empty. A file or a link that took its
// name stays.
void remove_empty(dstd::PathView dir) {
    if (const auto parent = dstd::Dir::open(dir.parent()))
        parent->remove_dir(dir.filename()).discard();
}

// Whether a store made each file below `store`. A file in the place of the
// folder holds nothing of a user, and the merge says what is wrong with it.
bool holds_only_store_files(dstd::PathView store) {
    bool own = true;
    const auto walked = dstd::fs::walk(
        store, [&](dstd::PathView path, dstd::fs::FileKind kind) {
            if (kind == dstd::fs::FileKind::Directory)
                return dstd::fs::WalkAction::Continue;
            own = path.str() == store.str() ||
                  (kind == dstd::fs::FileKind::File &&
                   store::internal::is_store_file(path.filename()));
            return own ? dstd::fs::WalkAction::Continue
                       : dstd::fs::WalkAction::Stop;
        });
    return walked.has_value() && own;
}

// Removes the store of a shard, unless a merge took it, then the folder when it
// holds only empty folders and lock files of the index. A user may keep files
// there, so nothing else goes, and the lock files go last. `shard_root` is a
// real path. Only a merge follows a link in the place of the store.
void remove_shard(dstd::PathView shard_root, bool merged) {
    const dstd::Path named = trace::index::store_dir(shard_root);
    const dstd::Path store = real_path(named);
    if (!merged && dstd::fs::lstat(named).has_value()) {
        trace::index::release_root(shard_root);
        if (store != named || !holds_only_store_files(store) ||
            !trace::index::remove_store_dir(store).has_value()) {
            DFTRACER_UTILS_LOG_WARN(
                "shard set: keep {}: it is a link, or a file in it is not of a "
                "store or cannot be removed",
                named.str());
            return;
        }
    }
    // A merge that died may have left the container of its removal.
    store::internal::sweep_removed(store).discard();
    const auto dir = dstd::Dir::open(shard_root);
    if (!dir) return;
    for (const dstd::StringView part :
         {trace::index::ROLLUPS_DIR, trace::index::LOOKUPS_DIR,
          trace::index::VIEWS_DIR, trace::index::PHASE_SEEDS_DIR})
        dir->remove_dir(part).discard();
    const auto left = names_in(shard_root);
    if (!left) return;
    const dstd::String store_lock =
        dstd::fmt<".{}.root.lock">(trace::index::STORE_DIR);
    for (const dstd::String& name : *left)
        if (name != store_lock && name != SHARD_SET_LOCK) return;
    for (const dstd::String& name : *left) dir->unlink(name).discard();
    remove_empty(shard_root);
}

// The start of the name of a run folder of the root `real_root` that has no
// task: one with no lock file yet, or one that is on its way out. Its maker
// holds the lock of the set.
dstd::String run_stage_prefix(dstd::PathView real_root) {
    return dstd::fmt<".new-{:016x}-">(dstd::hash::xxh3_64(real_root.str()));
}

// How the caller of a sweep ended its own run.
struct EndedRun {
    dstd::StringView name;
    bool writers_ended = false;
};

dstd::Unexpected<dstd::Error> stays(dstd::StringView why) {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(dstd::Condition::Cancelled, why));
}

// The one way a run folder of the root `real_root` goes: whole, once nobody can
// write there. A Cancelled error tells why it stays.
dstd::Result<void> remove_run(dstd::PathView run, dstd::PathView real_root,
                              bool is_proven, const EndedRun& ended) {
    const dstd::StringView name = run.filename();
    const bool is_ended = name == ended.name;
    const bool writers_ended = is_ended && ended.writers_ended;
    const dstd::Path lock_path = run / SHARD_RUN_LOCK;
    auto lock =
        dstd::File::open(lock_path, {.access = dstd::Access::ReadWrite});
    if (!lock && is_ended && lock.error().is(dstd::Condition::NotFound)) {
        // start_shard_run() did not make it, so its shards go as those of a
        // user, and what is no folder stays.
        const auto shards = names_in(run);
        if (!shards) return shards.error();
        for (const dstd::String& shard : *shards)
            if (is_folder(run / shard)) remove_shard(run / shard, false);
        remove_empty(run);
        return {};
    }
    if (!is_proven && !writers_ended)
        return stays("its file system may hide a lock from another node");
    const auto made_for = dstd::fs::read_file(lock_path);
    if (!made_for || !lock || *made_for != real_root.str())
        return stays("its lock does not name this index");
    const auto locked = lock->try_lock();
    if (locked.has_value()
            ? !*locked
            : !writers_ended ||
                  !locked.error().is(dstd::Condition::Unsupported))
        return stays("a task may still write there");
    const dstd::Path aside =
        run.parent() /
        dstd::fmt<"{}{}">(run_stage_prefix(real_root),
                          name.substr(trace::index::SHARD_RUN_PREFIX.size()));
    if (auto moved = dstd::fs::rename(run, aside); !moved) return moved.error();
    // NFS keeps the name of an open file, and the folder with it.
    lock->close().discard();
    return store::internal::remove_tree(aside, {});
}

// Removes what the ended calls of `root` left in its shards folder, then the
// folder once it is empty. One that is a link stays, since the next build
// writes through it. Gives the error of the run `ended`. The caller holds the
// lock of the set.
dstd::Result<void> sweep_shards_dir(dstd::PathView root,
                                    const EndedRun& ended = {}) {
    const dstd::Path real_root = real_path(root);
    const auto resolved =
        dstd::fs::weakly_canonical(trace::index::shards_dir(root));
    if (!resolved) return resolved.error();
    const dstd::Path& shards = *resolved;
    const auto names = names_in(shards);
    if (!names) return names.error();
    // A lock that another node does not see proves nothing about its calls.
    const bool is_proven = common::has_cluster_flock(shards) &&
                           common::has_cluster_flock(real_root);
    const auto named = named_folders(root, shards);
    const bool is_known = named.has_value();
    const dstd::String staged = run_stage_prefix(real_root);
    const bool is_own = shards == trace::index::shards_dir(real_root);
    dstd::Result<void> outcome;
    for (const dstd::String& name : *names) {
        const auto tree = store::internal::container_tree_name(name);
        const bool of_stage = tree && tree->starts_with(staged);
        // The name of a run does not tell its root, and other roots may share a
        // folder that a link leads to.
        const bool of_run =
            tree && is_own && tree->starts_with(trace::index::SHARD_RUN_PREFIX);
        const bool is_stage = name.starts_with(staged);
        const bool is_run = name.starts_with(trace::index::SHARD_RUN_PREFIX);
        const dstd::Path left = shards / name;
        if (!(of_stage || of_run || is_stage || is_run) || !is_folder(left))
            continue;
        // The removal of a stage takes its containers too.
        if (of_stage &&
            std::find(names->begin(), names->end(), *tree) != names->end())
            continue;
        dstd::Result<void> gone;
        if (!is_known) {
            gone = named.error();
        } else if (named->contains(name)) {
            gone = stays("the manifest names a shard in it");
        } else if (is_run) {
            gone = remove_run(left, real_root, is_proven, ended);
        } else if (!is_proven) {
            gone = stays("its file system may hide a lock from another node");
        } else if (is_stage) {
            gone = store::internal::remove_tree(left, {});
        } else if (auto swept = store::internal::remove_container(left);
                   !swept.has_value()) {
            gone = swept.error();
        }
        if (gone) continue;
        const bool is_kept = gone.error().is(dstd::Condition::Cancelled);
        if (is_kept && name != ended.name) {
            DFTRACER_UTILS_LOG_DEBUG("shard set: {} stays: {}", left.str(),
                                     gone.error().message());
        } else {
            DFTRACER_UTILS_LOG_WARN("shard set: {} stays: {}", left.str(),
                                    gone.error().message());
        }
        if (!is_kept && name == ended.name) outcome = gone.error();
    }
    if (is_own) remove_empty(shards);
    return outcome;
}

// Cleans up after the shards of a manifest that is gone: `merged`, or given up
// with their stores. A failed removal leaves only stray files.
void remove_shards(dstd::PathView root, const IndexShardManifest& manifest,
                   bool merged) {
    const dstd::Path real_root = real_path(root);
    const dstd::Path shards = real_path(trace::index::shards_dir(root));
    for (const auto& shard : manifest.shards) {
        const dstd::Path shard_root = root_of_shard(root, shard);
        // A root that is one of its own shards holds the merged index now.
        if (shard_root == real_root) continue;
        const bool inside = !path_below(shard_root, shards).empty();
        if (!inside && !merged) continue;
        remove_shard(shard_root, merged);
        // A run folder with no lock file goes with its last shard.
        const dstd::PathView run = shard_root.view().parent();
        if (inside && !path_below(run, shards).empty()) remove_empty(run);
    }
    sweep_shards_dir(root).discard();
}

// The caller holds the lock of the set.
dstd::Result<std::size_t> merge_shards(dstd::PathView root,
                                       const IndexShardManifest& manifest) {
    dstd::Vector<dstd::Path> shard_roots;
    shard_roots.reserve(manifest.shards.size());
    std::size_t files = 0;
    for (const auto& shard : manifest.shards) {
        // An entry with no file too: a rank may have built into the shard
        // again since the manifest was written.
        shard_roots.push_back(root_of_shard(root, shard));
        files += shard.file_count;
    }

    trace::index::release_root(root);
    for (const auto& shard_root : shard_roots) {
        // The adopt removes the folder of the store with all that is in it.
        const dstd::Path store = real_path(trace::index::store_dir(shard_root));
        if (dstd::fs::lstat(store).has_value() &&
            !holds_only_store_files(store)) {
            return common::make_error<
                "{} holds a file that no index makes, move it away and merge "
                "again">(common::ErrorCode::Io, store.str());
        }
    }

    // Each adopt retires its shard store under the lifecycle lock and the
    // fence of that store, so a writer of the shard fails and does not write
    // into a directory that the cleanup removes.
    for (const auto& shard_root : shard_roots) {
        trace::index::release_root(shard_root);
        auto adopted = trace::index::adopt_root(shard_root, root);
        if (!adopted) return adopted.error();
    }
    trace::index::release_root(root);

    // A manifest that stays lets the next call finish.
    auto unlisted = dstd::fs::remove(trace::index::shard_manifest_path(root));
    if (!unlisted.has_value()) return unlisted.error();
    remove_shards(root, manifest, true);
    return files;
}

}  // namespace

dstd::Result<ShardRun> start_shard_run(dstd::PathView root) {
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    sweep_shards_dir(root).discard();
    const dstd::Path shards = trace::index::shards_dir(root);
    if (auto made = dstd::fs::create_directories(shards); !made.has_value())
        return made.error();
    // A merge links or renames the files of a shard, which one file system
    // holds.
    auto into = dstd::fs::stat(trace::index::store_dir(root));
    if (!into) into = dstd::fs::stat(root);
    if (!into) return into.error();
    const auto shared = dstd::fs::stat(shards);
    if (!shared) return shared.error();
    if (shared->dev != into->dev) {
        return common::make_error<
            "{} is on another file system than the index, so no shard in it "
            "can be merged">(common::ErrorCode::InvalidArgument, shards.str());
    }
    const dstd::Path real_root = real_path(root);
    const dstd::String prefix = run_stage_prefix(real_root);
    auto stage = dstd::TempDir::create(prefix, shards);
    if (!stage) return stage.error();
    // A new temporary folder is private, but others may share the index.
    auto opened_up =
        dstd::fs::set_permissions(stage->path(), shared->mode & 0777);
    if (!opened_up) return opened_up.error();
    auto lock = dstd::File::open(stage->path() / SHARD_RUN_LOCK,
                                 {.access = dstd::Access::ReadWrite,
                                  .creation = dstd::Creation::OnlyIfNew});
    if (!lock) return lock.error();
    auto named = lock->write_all_at(0, dstd::ByteView(real_root.str()));
    if (!named) return named.error();
    const auto locked = lock->try_lock_shared();
    if (!locked.has_value() && !locked.error().is(dstd::Condition::Unsupported))
        return locked.error();
    // The folder takes the name of a run only with its lock held.
    dstd::Path run = stage->path().view().parent() /
                     dstd::fmt<"{}{}">(
                         trace::index::SHARD_RUN_PREFIX,
                         stage->path().view().filename().substr(prefix.size()));
    if (auto renamed = dstd::fs::rename(stage->path(), run); !renamed)
        return renamed.error();
    stage->release();
    return ShardRun{std::move(run), std::move(*lock)};
}

dstd::Result<dstd::File> hold_shard_run(dstd::PathView run_dir) {
    const auto gone = [&](dstd::StringView why) {
        return common::make_error<"cannot build in the shard run {}: {}">(
            common::ErrorCode::Io, run_dir.str(), why);
    };
    auto lock = dstd::File::open(run_dir / SHARD_RUN_LOCK,
                                 {.access = dstd::Access::ReadWrite});
    if (!lock) return gone(lock.error().message());
    const auto locked = lock->try_lock_shared();
    if (!locked.has_value() && !locked.error().is(dstd::Condition::Unsupported))
        return gone(locked.error().message());
    // A removal between the open and the lock takes the name away. NFS may
    // still count a link then.
    const auto named = dstd::fs::stat(run_dir / SHARD_RUN_LOCK);
    if (!named || (locked.has_value() && !*locked))
        return gone("its call has ended");
    const auto held = lock->stat();
    if (!held || held->dev != named->dev || held->ino != named->ino)
        return gone("its call has ended");
    return std::move(*lock);
}

dstd::Result<bool> has_unfinished_run(dstd::PathView root) {
    const auto shards =
        dstd::fs::weakly_canonical(trace::index::shards_dir(root));
    if (!shards) return shards.error();
    const auto named = named_folders(root, *shards);
    if (!named) return named.error();
    return std::any_of(named->begin(), named->end(), [](const auto& name) {
        return name.starts_with(trace::index::SHARD_RUN_PREFIX);
    });
}

dstd::Result<void> write_shard_set(dstd::PathView root,
                                   dstd::Span<const dstd::Path> shard_dirs) {
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    const auto unfinished = has_unfinished_run(root);
    if (!unfinished.has_value()) return unfinished.error();
    if (*unfinished) {
        return common::make_error<
            "{} names the shards of a build whose merge did not end, finish it "
            "with consolidate_shard_set or drop it with discard_shard_set">(
            common::ErrorCode::InvalidArgument,
            trace::index::shard_manifest_path(root).str());
    }
    auto manifest = catalog_shards(root, shard_dirs);
    if (!manifest) return manifest.error();
    return {};
}

dstd::Result<std::size_t> consolidate_shard_set(dstd::PathView root) {
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    auto read = manifest_at(root);
    if (!read) return read.error();
    if (!*read) {
        return common::make_error<"no shard manifest at {}">(
            common::ErrorCode::Io,
            trace::index::shard_manifest_path(root).str());
    }
    return merge_shards(root, **read);
}

dstd::Result<std::size_t> consolidate_shard_set(
    dstd::PathView root, dstd::Span<const dstd::Path> shard_dirs) {
    const auto found = manifest_at(root);
    if (!found) return found.error();
    if (shard_dirs.empty() && !*found) {
        // The lock makes the root directory, so a new root is left alone.
        const auto shards = dstd::fs::exists(trace::index::shards_dir(root));
        if (!shards.has_value() || !*shards) return 0;
        // Only a sweep is left to do, which a read-only root can go without.
        auto set_lock = lock_shard_set(root);
        if (set_lock) sweep_shards_dir(root).discard();
        return 0;
    }
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();

    std::size_t files = 0;
    dstd::Set<dstd::Path> merged;
    auto pending = manifest_at(root);
    if (!pending) return pending.error();
    if (*pending) {
        auto finished = merge_shards(root, **pending);
        if (!finished) return finished.error();
        files += *finished;
        for (const auto& shard : (*pending)->shards)
            merged.insert(root_of_shard(root, shard));
    }

    // Ranks use the same folders in every run, so the first merge may have
    // taken what they built.
    dstd::Vector<dstd::Path> left;
    left.reserve(shard_dirs.size());
    for (const auto& dir : shard_dirs) {
        const dstd::Path shard_root =
            real_path(trace::index::normalize_index_root(dir));
        const auto held = dstd::fs::exists(trace::index::store_dir(shard_root));
        if (!held.has_value()) return held.error();
        if (*held) {
            left.push_back(dir);
        } else if (!merged.contains(shard_root)) {
            return common::make_error<"no index store in shard {}">(
                common::ErrorCode::Io, dir.str());
        }
    }
    if (left.empty()) return files;
    auto manifest = catalog_shards(root, left);
    if (!manifest) return manifest.error();
    auto own = merge_shards(root, *manifest);
    if (!own) return own.error();
    return files + *own;
}

dstd::Result<void> discard_shard_set(dstd::PathView root) {
    // The lock makes the root directory, so a root with no set is left alone.
    if (const auto found = manifest_at(root); found && !*found) return {};
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    auto read = manifest_at(root);
    // A manifest that cannot be parsed names no shard, and goes as well.
    if (!read && !read.error().is(dstd::Condition::Parse)) return read.error();
    const IndexShardManifest named =
        read && *read ? std::move(**read) : IndexShardManifest{};
    // The manifest first, so no later merge reads a set that is half gone.
    auto unlisted = dstd::fs::remove(trace::index::shard_manifest_path(root));
    if (!unlisted.has_value()) return unlisted.error();
    remove_shards(root, named, false);
    return {};
}

dstd::Result<void> discard_shard_run(dstd::PathView root,
                                     dstd::PathView run_dir,
                                     bool writers_ended) {
    const dstd::Path shards = real_path(trace::index::shards_dir(root));
    const dstd::Path run = real_path(run_dir);
    if (run.view().parent().str() != shards.str() ||
        !run.view().filename().starts_with(trace::index::SHARD_RUN_PREFIX)) {
        return common::make_error<"{} is not a run folder in {}">(
            common::ErrorCode::InvalidArgument, run_dir.str(), shards.str());
    }
    auto there = dstd::fs::exists(run);
    if (!there.has_value()) return there.error();
    if (!*there) return {};
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    return sweep_shards_dir(root, {run.view().filename(), writers_ended});
}

namespace {

// Copies the partials, per-file partials, column blocks and texts of one file.
// The ids mean something only inside the file, so they stay as they are.
dstd::Result<void> copy_agg_data(const trace::index::Snapshot& source_db,
                                 const trace::index::FileRef& source_file,
                                 trace::index::FileBuild& build) {
    dstd::Optional<dstd::Error> malformed;
    const auto valid_partial = [&](dstd::Span<const std::uint8_t> body,
                                   dstd::StringView what) {
        if (trace::index::schemas::dft::agg::AggPartial::deserialize(body))
            return true;
        malformed = dstd::Error(common::ErrorCode::Parse, what);
        return false;
    };
    auto walked = trace::index::for_each_agg_partial(
        source_db, source_file,
        [&](std::uint64_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t host, std::uint32_t extra,
            trace::index::schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> body) {
            if (!valid_partial(body, "aggregation partial: malformed record"))
                return false;
            trace::index::put_agg_partial(
                build, chunk, cat, name, host, extra,
                static_cast<std::uint8_t>(kind),
                dstd::StringView(reinterpret_cast<const char*>(body.data()),
                                 body.size()));
            return true;
        });
    if (!walked) return walked.error();
    if (malformed) return *malformed;

    walked = trace::index::for_each_agg_file_partial(
        source_db, source_file,
        [&](std::uint64_t chunk, std::uint32_t file_id,
            trace::index::schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> body) {
            if (!valid_partial(body,
                               "aggregation file partial: malformed record"))
                return false;
            trace::index::put_agg_file_partial(
                build, chunk, file_id, static_cast<std::uint8_t>(kind),
                dstd::StringView(reinterpret_cast<const char*>(body.data()),
                                 body.size()));
            return true;
        });
    if (!walked) return walked.error();
    if (malformed) return *malformed;

    dstd::Vector<std::uint8_t> bytes;
    walked = trace::index::for_each_agg_chunk_columns(
        source_db, source_file,
        [&](std::uint64_t chunk,
            const trace::index::schemas::dft::agg::ChunkColumns& block) {
            bytes.clear();
            trace::index::schemas::dft::agg::encode_chunk_columns(
                block, block.columns.size(), bytes);
            trace::index::put_agg_chunk_columns(
                build, chunk,
                dstd::StringView(reinterpret_cast<const char*>(bytes.data()),
                                 bytes.size()));
            return true;
        });
    if (!walked) return walked.error();

    dstd::HashMap<std::uint32_t, dstd::String> texts;
    auto read = trace::index::agg_file_texts(source_db, source_file, texts);
    if (!read) return read.error();
    for (const auto& [id, text] : texts)
        trace::index::put_agg_dictionary_entry(build, id, text);
    return {};
}

}  // namespace

dstd::Result<std::size_t> merge_shard_set(dstd::PathView root,
                                          dstd::PathView out_root) {
    auto read = manifest_at(root);
    if (!read) return read.error();
    const auto& manifest = *read;
    if (!manifest) {
        return common::make_error<"no shard manifest at {}">(
            common::ErrorCode::Io,
            dftracer::utils::trace::index::shard_manifest_path(root).str());
    }

    const dstd::Path out_idx = internal::determine_index_path("x", out_root);

    std::size_t files = 0;
    dstd::Optional<trace::index::schemas::dft::agg::tier::Config> config;

    auto merged = default_runtime().block_on(
        coro::named("shard merge", [&]() -> coro::CoroTask<dstd::Result<void>> {
            auto opened = trace::index::Index::open(out_idx);
            if (!opened) co_return opened.error();
            trace::index::Index out = std::move(*opened);

            for (const auto& shard : manifest->shards) {
                if (shard.empty()) continue;
                const dstd::Path idx = root / shard.path;
                auto snapshot = trace::index::plan::open_snapshot(idx);
                if (!snapshot) co_return snapshot.error();
                const auto indexed = snapshot->files();
                if (!indexed) co_return indexed.error();
                if (indexed->empty()) continue;
                const auto shard_config =
                    trace::index::schemas::dft::agg::tier::read_config(
                        *snapshot);
                if (!shard_config) co_return shard_config.error();
                if (*shard_config) {
                    if (!config) {
                        config = *shard_config;
                        auto written =
                            trace::index::schemas::dft::agg::tier::write_config(
                                out, *config);
                        if (!written) co_return written.error();
                    } else if (config->params_hash !=
                               (*shard_config)->params_hash) {
                        co_return common::make_error<
                            "shard {} was aggregated with another config than "
                            "the first shard">(
                            common::ErrorCode::InvalidArgument, shard.path);
                    }
                }

                for (const auto& file : *indexed) {
                    auto build = out.build(file.path(), file.stat());
                    if (!build) co_return build.error();

                    if (config &&
                        snapshot->extension(
                            file, trace::index::store::IndexExtension::Agg,
                            config->params_hash) ==
                            trace::index::Freshness::Current) {
                        auto copied = copy_agg_data(*snapshot, file, *build);
                        if (!copied) co_return copied.error();
                        build->finish(trace::index::store::IndexExtension::Agg,
                                      config->params_hash);
                    }
                    build->finish(trace::index::store::IndexExtension::Members,
                                  0);
                    auto committed = co_await build->commit();
                    if (!committed) co_return committed.error();
                    ++files;
                }
            }
            co_return dstd::Result<void>{};
        }()));
    if (!merged) return merged.error();

    return files;
}

}  // namespace dftracer::utils::trace::views
