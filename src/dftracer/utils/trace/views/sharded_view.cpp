// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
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

}  // namespace

ShardedView ShardedView::from_shard_dirs(dstd::Vector<dstd::Path> shard_dirs) {
    return ShardedView(std::move(shard_dirs));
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

// The flock of the shard set of `root`. A manifest write and a consolidate
// hold it, so a consolidate keeps the set from the adopt to the cleanup.
dstd::Result<dstd::File> lock_shard_set(dstd::PathView root) {
    // A directory that cannot be made fails the open below.
    dstd::fs::create_directories(root).discard();
    const dstd::Path path = root / ".shard_set.lock";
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

// The path without links, `.` and `..`, so two names of a folder compare equal.
dstd::Path real_path(dstd::PathView path) {
    auto real = dstd::fs::weakly_canonical(path);
    if (real) return std::move(*real);
    auto full = dstd::fs::absolute(path);
    return dstd::normalize(full ? full->view() : path);
}

// `path` relative to `base`, or empty when it lies elsewhere or is `base`.
// Both are real paths.
dstd::Path path_below(dstd::PathView path, dstd::PathView base) {
    dstd::Path rel = dstd::relative(path, base);
    if (rel.str() == "." || rel.str().starts_with("..")) return {};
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
    for (const auto& dir : shard_dirs) {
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

// Removes the shards folder of `root` once it is empty. One that is a link
// stays, since the next build writes through it.
void remove_empty_shards_dir(dstd::PathView root) {
    const dstd::Path shards = trace::index::shards_dir(real_path(root));
    if (real_path(shards) == shards) dstd::fs::remove(shards).discard();
}

// Removes the index root of each shard with what is left of its store. A store
// made again after its adopt is retired with its tree, under its lifecycle
// lock and the shard set lock, so no open of the store sees its tree half
// removed. A failed removal leaves only stray files.
void remove_shards(dstd::PathView root, const IndexShardManifest& manifest,
                   bool with_outside) {
    const dstd::Path real_root = real_path(root);
    const dstd::Path shards = real_path(trace::index::shards_dir(root));
    for (const auto& shard : manifest.shards) {
        const dstd::Path shard_root = root_of_shard(root, shard);
        // A root that is one of its own shards holds the merged index now.
        if (shard_root == real_root) continue;
        const bool inside = !path_below(shard_root, shards).empty();
        if (!inside && !with_outside) continue;
        const dstd::Path store = trace::index::store_dir(shard_root);
        const dstd::PathView stores[] = {store.view()};
        auto removed =
            dftracer::utils::store::internal::remove_tree(shard_root, stores);
        if (!removed) {
            DFTRACER_UTILS_LOG_WARN("shard set: keep {}: {}", shard_root.str(),
                                    removed.error().format());
        }
        // The run folder of the shard goes with its last shard.
        const dstd::PathView run = shard_root.view().parent();
        if (inside && !path_below(run, shards).empty())
            dstd::fs::remove(run).discard();
    }
    remove_empty_shards_dir(root);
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
    for (const auto& shard_root : shard_roots)
        trace::index::release_root(shard_root);

    // Each adopt retires its shard store under the lifecycle lock and the
    // fence of that store, so a writer of the shard fails and does not write
    // into a directory that the cleanup removes.
    for (const auto& shard_root : shard_roots) {
        auto adopted = trace::index::adopt_root(shard_root, root);
        if (!adopted) return adopted.error();
    }
    trace::index::release_root(root);

    dstd::fs::remove(trace::index::shard_manifest_path(root)).discard();
    remove_shards(root, manifest, true);
    return files;
}

}  // namespace

dstd::Result<void> write_shard_set(dstd::PathView root,
                                   dstd::Span<const dstd::Path> shard_dirs) {
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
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
    // The lock makes the root directory, so a new root is left alone.
    if (shard_dirs.empty() && !trace::index::store::has_shard_manifest(root))
        return 0;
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
    if (!trace::index::store::has_shard_manifest(root)) return {};
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    auto read = manifest_at(root);
    // A manifest that cannot be read names no shard, and goes as well.
    const IndexShardManifest named =
        read && *read ? std::move(**read) : IndexShardManifest{};
    // The manifest first, so no later merge reads a set that is half gone.
    auto unlisted = dstd::fs::remove(trace::index::shard_manifest_path(root));
    if (!unlisted.has_value()) return unlisted.error();
    remove_shards(root, named, false);
    return {};
}

dstd::Result<void> discard_shard_run(dstd::PathView root,
                                     dstd::PathView run_dir) {
    const dstd::Path shards = real_path(trace::index::shards_dir(root));
    const dstd::Path run = real_path(run_dir);
    if (path_below(run, shards).empty()) {
        return common::make_error<"{} is not a folder below {}">(
            common::ErrorCode::InvalidArgument, run_dir.str(), shards.str());
    }
    auto there = dstd::fs::exists(run);
    if (!there.has_value()) return there.error();
    if (!*there) return {};
    auto set_lock = lock_shard_set(root);
    if (!set_lock) return set_lock.error();
    auto read = manifest_at(root);
    if (!read) return read.error();
    if (*read) {
        for (const auto& shard : (*read)->shards)
            if (!path_below(root_of_shard(root, shard), run).empty()) return {};
    }
    auto removed = dftracer::utils::store::internal::remove_tree(run, {});
    if (!removed) return removed.error();
    remove_empty_shards_dir(root);
    return {};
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

                const auto indexed = snapshot->files();
                if (!indexed) co_return indexed.error();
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
