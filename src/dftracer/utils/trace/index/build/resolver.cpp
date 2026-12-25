// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/extensions/extension_registry.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <cstdint>

namespace dftracer::utils::trace::index::build {

namespace {

using trace::index::FileRef;
using trace::index::Snapshot;
using trace::index::store::IndexExtension;

struct PendingFile {
    std::size_t file_index;
    dstd::Path file_path;
    dstd::String logical_path;
    std::uint64_t mtime;
    std::uint64_t size;
};

struct ResolveGroupInput {
    dstd::Path index_path;
    dstd::Vector<PendingFile> files;
    bool require_checkpoints;
    bool require_bloom;
    bool tail_is_current = false;
    std::size_t checkpoint_size = 0;
    dstd::Optional<ChunkIndexerConfig> bloom_config;
    dstd::String schema;
    trace::index::schemas::dft::agg::AggregationConfig aggregation_config =
        trace::index::schemas::dft::agg::standard_aggregation_config();
};

struct ResolveGroupOutput {
    dstd::Vector<FileWorkItem> needs_checkpoint;
    dstd::Vector<FileWorkItem> needs_bloom;
    dstd::Vector<FileWorkItem> needs_aggregation;
    dstd::Vector<ResolvedFile> cached;

    bool needs_augmentation = false;
    std::uint64_t stored_time_interval_us = 0;
    bool stale_detected = false;
    bool aggregation_stale = false;
    dstd::Path index_path;
};

// The file's copy of `ext` is current for it, and built with `params_hash`.
bool ready_with_params(const Snapshot& snapshot, const FileRef& file,
                       IndexExtension ext, std::uint64_t params_hash) {
    return snapshot.extension(file, ext, params_hash) ==
           trace::index::Freshness::Current;
}

// Whether the file's rows are in the tier, built with `params_hash`.
bool agg_current(const Snapshot& snapshot, const FileRef& file,
                 std::uint64_t params_hash) {
    return ready_with_params(snapshot, file, IndexExtension::Agg, params_hash);
}

// Paths the file's pruning tier indexed by value (bloom), range (zonemap) or
// count (counts).
dstd::Result<dstd::Vector<dstd::String>> indexed_paths(const Snapshot& snapshot,
                                                       const FileRef& file) {
    dstd::Vector<dstd::String> out;
    for (auto ext : {IndexExtension::Bloom, IndexExtension::Zonemap,
                     IndexExtension::Counts}) {
        auto listed = trace::index::paths(snapshot, file, ext);
        if (!listed) return listed.error();
        for (auto& p : *listed) out.emplace_back(p.data(), p.size());
    }
    return out;
}

bool covers(dstd::Span<const dstd::String> indexed,
            dstd::Span<const dstd::String> fields) {
    for (const dstd::String& f : fields)
        if (std::find(indexed.begin(), indexed.end(), f) == indexed.end())
            return false;
    return true;
}

// The file's recorded schema is current and, when `wanted` is set, is it.
dstd::Result<bool> schema_current(const Snapshot& snapshot, const FileRef& file,
                                  dstd::StringView wanted) {
    const auto recorded = trace::index::schema(snapshot, file);
    if (!recorded) return recorded.error();
    if (!*recorded) return false;
    const dstd::String id((*recorded)->data(), (*recorded)->size());
    if (!wanted.empty() && id != wanted) return false;
    const auto found = find_schema(id);
    if (!found) return found.error();
    const RecordSchema* schema = *found;
    if (!schema) return false;
    const auto state =
        trace::index::extension_state(snapshot, file, IndexExtension::Profile);
    return state && state->params_hash == schema->params_hash();
}

// The tier extensions of the file that are missing or were built with other
// settings than `base` gives its schema.
dstd::Result<trace::index::store::ExtensionMask> stale_tier(
    const Snapshot& snapshot, const FileRef& file,
    const dstd::Optional<ChunkIndexerConfig>& base,
    const RecordSchema* schema) {
    trace::index::store::ExtensionMask stale;
    for (auto ext : {IndexExtension::Stats, IndexExtension::Catalog,
                     IndexExtension::Metadata})
        if (!trace::index::extension_current(snapshot, file, ext))
            stale.add(ext);
    if (!base) {
        if (!stale.empty()) stale.add(trace::index::store::PRUNING_EXTENSIONS);
        return stale;
    }
    const dstd::Optional<ChunkIndexerConfig> config =
        schema ? for_schema(*base, *schema) : *base;
    for (auto ext : trace::index::store::ALL_EXTENSIONS) {
        if (!trace::index::store::PRUNING_EXTENSIONS.has(ext) ||
            !config->extensions.has(ext))
            continue;
        if (!ready_with_params(snapshot, file, ext, config->params_hash(ext)))
            stale.add(ext);
    }
    const bool paths = config->extensions.has(IndexExtension::Bloom) ||
                       config->extensions.has(IndexExtension::Zonemap) ||
                       config->extensions.has(IndexExtension::Counts);
    if (paths) {
        const auto indexed = indexed_paths(snapshot, file);
        if (!indexed) return indexed.error();
        // A dimension whose built-in summaries are all refused leaves no path.
        dstd::Vector<dstd::String> wanted;
        for (const dstd::String& dim : config->extra_dimensions)
            if (config->builds(dim, IndexExtension::Bloom) ||
                config->builds(dim, IndexExtension::Zonemap) ||
                config->builds(dim, IndexExtension::Counts))
                wanted.push_back(dim);
        if (!covers(*indexed, wanted)) {
            for (auto ext : {IndexExtension::Bloom, IndexExtension::Zonemap,
                             IndexExtension::Counts})
                if (config->extensions.has(ext)) stale.add(ext);
        }
    }
    const auto registered = trace::index::extensions::registered_extensions();
    if (!registered.empty()) {
        const auto listed = trace::index::plugins(snapshot, file);
        if (!listed) return listed.error();
        const auto& copies = *listed;
        for (const auto& ext : registered) {
            const trace::index::PluginCopy* copy = nullptr;
            for (const auto& candidate : copies)
                if (dstd::StringView(candidate.name.data(),
                                     candidate.name.size()) == ext->name())
                    copy = &candidate;
            if (copy == nullptr ||
                !ext->current(trace::index::store::ExtensionState{
                    copy->version, copy->params_hash, copy->ready})) {
                stale.add(IndexExtension::Plugin);
                break;
            }
        }
    }
    return stale;
}

// Files per parallel_for chunk of the fresh check.
constexpr std::int64_t DECIDE_GRAIN = 16;

// What the fresh check found for one file. Kind Aggregate is a current file
// whose tier rows must be built.
struct FileDecision {
    enum class Kind : std::uint8_t {
        NotIndexed,
        Stale,
        Grown,
        NeedsCheckpoint,
        Bloom,
        Aggregate,
        Cached
    };
    dstd::String schema;
    trace::index::store::ExtensionMask tier;
    Kind kind = Kind::NotIndexed;
    bool agg_candidate = false;
    bool agg_current = false;
};

// Reads only. Safe to run for many files at once on one snapshot.
dstd::Result<FileDecision> decide(const Snapshot& snapshot,
                                  const PendingFile& f,
                                  const ResolveGroupInput& input,
                                  std::uint64_t params) {
    FileDecision d;
    const auto file = snapshot.file(f.logical_path);
    if (!file) return d;

    // Stat-only staleness using mtime/size captured during the scan
    // (no extra metadata op). Rebuild if the source changed since it
    // was indexed, or the record predates mtime/size tracking.
    const auto& stored_stat = file->stat();
    std::uint64_t size = f.size;
    std::uint64_t mtime = f.mtime;
    // A build reads what a writer added after the scan, so a record can hold
    // more than the scan saw. Only a new look tells that from a shorter file.
    if (size < stored_stat.size) {
        common::InputFileStat now;
        if (common::stat_input(f.file_path, now)) {
            size = now.size;
            mtime = static_cast<std::uint64_t>(now.mtime);
        }
    }
    const bool has_grown =
        trace::index::is_append_of(f.file_path, size, stored_stat);
    if (has_grown && !input.tail_is_current) {
        d.kind = FileDecision::Kind::Grown;
        return d;
    }
    if (!has_grown &&
        (stored_stat.mtime != mtime || stored_stat.size != size)) {
        DFTRACER_UTILS_LOG_WARN(
            "Index stale for {} (source changed since indexing); rebuilding",
            f.file_path);
        d.kind = FileDecision::Kind::Stale;
        return d;
    }

    bool has_checkpoints = trace::index::extension_current(
        snapshot, *file, IndexExtension::Members);
    if (has_checkpoints) {
        const auto current = schema_current(snapshot, *file, input.schema);
        if (!current.has_value()) return current.error();
        has_checkpoints = *current;
    }
    if (input.require_checkpoints && !has_checkpoints) {
        d.kind = FileDecision::Kind::NeedsCheckpoint;
        return d;
    }

    // A changed checkpoint size re-checkpoints the file. The build path
    // stores the requested size verbatim, so an exact compare suffices
    // (no file read). Zero on either side means "unspecified": skip.
    if (input.require_checkpoints && input.checkpoint_size != 0) {
        const auto metadata = trace::index::file_metadata(snapshot, *file);
        if (!metadata) return metadata.error();
        const std::uint64_t stored_ckpt =
            *metadata ? (*metadata)->checkpoint_size : 0;
        if (stored_ckpt != 0 && stored_ckpt != input.checkpoint_size) {
            d.kind = FileDecision::Kind::NeedsCheckpoint;
            return d;
        }
    }

    const auto recorded = trace::index::schema(snapshot, *file);
    if (!recorded) return recorded.error();
    if (*recorded) d.schema.assign((*recorded)->data(), (*recorded)->size());
    bool needs_agg = false;
    const auto schema_found = find_schema(d.schema);
    if (!schema_found) return schema_found.error();
    if (*schema_found) {
        d.agg_candidate = true;
        d.agg_current = agg_current(snapshot, *file, params);
        needs_agg = !d.agg_current;
    }
    if (input.require_bloom) {
        auto tier =
            stale_tier(snapshot, *file, input.bloom_config, *schema_found);
        if (!tier) return tier.error();
        d.tier = *tier;
        if (!d.tier.empty()) {
            d.kind = FileDecision::Kind::Bloom;
            return d;
        }
    }
    d.kind =
        needs_agg ? FileDecision::Kind::Aggregate : FileDecision::Kind::Cached;
    return d;
}

// Decides every file of the group on one snapshot. An error is a read of the
// index that failed; the caller rebuilds the group.
dstd::Result<void> decide_group(ResolveGroupInput& input,
                                ResolveGroupOutput& result) {
    {
        const auto snapshot_result =
            trace::index::plan::open_snapshot(input.index_path);
        if (!snapshot_result) return snapshot_result.error();
        const auto& snapshot = *snapshot_result;

        auto serving = trace::index::schemas::dft::agg::tier::serving_config(
            snapshot, input.aggregation_config);
        if (!serving) return serving.error();
        input.aggregation_config = std::move(*serving);
        const std::uint64_t params = input.aggregation_config.params_hash();
        const auto config =
            trace::index::schemas::dft::agg::tier::read_config(snapshot);
        if (!config) return config.error();
        if (const auto& stored = *config) {
            result.stored_time_interval_us = stored->time_interval_us;
            if (stored->params_hash != params) {
                result.aggregation_stale = true;
                auto same_interval = input.aggregation_config;
                same_interval.time_interval_us = stored->time_interval_us;
                result.needs_augmentation =
                    same_interval.params_hash() == stored->params_hash;
            }
        } else {
            // Partials with no config record may have keys in another layout,
            // so they are never read and the tier is built again.
            const auto listed = snapshot.files();
            if (!listed) return listed.error();
            for (const auto& file : *listed) {
                if (trace::index::extension_state(snapshot, file,
                                                  IndexExtension::Agg)) {
                    result.aggregation_stale = true;
                    break;
                }
            }
        }
        dstd::Vector<FileDecision> decisions(input.files.size());
        dstd::Vector<dstd::Optional<dstd::Error>> failures(input.files.size());
        auto ran = default_runtime().parallel_for(
            static_cast<std::int64_t>(input.files.size()), DECIDE_GRAIN,
            [&](std::int64_t begin, std::int64_t end) {
                for (std::int64_t i = begin; i < end; ++i) {
                    const auto at = static_cast<std::size_t>(i);
                    auto decided =
                        decide(snapshot, input.files[at], input, params);
                    if (decided)
                        decisions[at] = std::move(*decided);
                    else
                        failures[at] = decided.error();
                }
            });
        if (!ran) return ran.error();
        for (const auto& failure : failures)
            if (failure) return *failure;

        dstd::Vector<dstd::Pair<FileWorkItem, bool>> agg_candidates;
        for (std::size_t i = 0; i < input.files.size(); ++i) {
            PendingFile& f = input.files[i];
            FileDecision& d = decisions[i];
            switch (d.kind) {
                case FileDecision::Kind::Stale:
                    result.stale_detected = true;
                    [[fallthrough]];
                case FileDecision::Kind::Grown:
                case FileDecision::Kind::NotIndexed:
                case FileDecision::Kind::NeedsCheckpoint:
                    result.needs_checkpoint.push_back(FileWorkItem{
                        f.file_index, std::move(f.file_path), {}, {}});
                    continue;
                default:
                    break;
            }
            if (d.agg_candidate)
                agg_candidates.emplace_back(
                    FileWorkItem{f.file_index, f.file_path, {}, d.schema},
                    d.agg_current);
            if (d.kind == FileDecision::Kind::Bloom) {
                result.needs_bloom.push_back(
                    FileWorkItem{f.file_index, std::move(f.file_path), d.tier,
                                 std::move(d.schema)});
            } else if (d.kind == FileDecision::Kind::Cached) {
                result.cached.push_back(ResolvedFile{
                    f.file_index, std::move(f.file_path), std::move(d.schema)});
            }
        }
        // A file already current must be aggregated again when the tier is
        // cleared; it then is not cached.
        for (auto& [item, current] : agg_candidates) {
            if (current && !result.aggregation_stale) continue;
            if (current)
                std::erase_if(result.cached, [&](const ResolvedFile& c) {
                    return c.file_index == item.file_index;
                });
            result.needs_aggregation.push_back(std::move(item));
        }
    }
    return {};
}

dstd::Result<ResolveGroupOutput> resolve_group_sync(ResolveGroupInput input) {
    ResolveGroupOutput result;
    result.index_path = input.index_path;
    if (!input.index_path.empty()) {
        if (auto loaded = load_index_schemas(input.index_path); !loaded)
            return loaded.error();
    }

    bool has_store = false;
    if (!input.index_path.empty()) {
        const auto present = dstd::fs::exists(
            dstd::PathView(trace::index::store_of(input.index_path)));
        if (!present.has_value()) return present.error();
        has_store = *present;
    }
    if (!has_store) {
        for (auto& f : input.files) {
            result.needs_checkpoint.push_back(
                FileWorkItem{f.file_index, std::move(f.file_path), {}, {}});
        }
        return result;
    }

    const auto decided = decide_group(input, result);
    if (!decided) {
        DFTRACER_UTILS_LOG_WARN(
            "Index resolve failed ({}); falling back to full rebuild",
            decided.error().message());
        // The tier may be what failed to read, so it is cleared.
        result.aggregation_stale = true;
        for (auto& f : input.files) {
            result.needs_checkpoint.push_back(
                FileWorkItem{f.file_index, std::move(f.file_path), {}, {}});
        }
    }
    return result;
}

}  // namespace

dstd::Result<bool> can_append(const Snapshot& snapshot, const FileRef& file,
                              const ChunkTiers& tiers) {
    if (!trace::index::extension_current(snapshot, file,
                                         IndexExtension::Members))
        return false;
    const auto decoded = schema_current(snapshot, file, tiers.schema->id);
    if (!decoded.has_value() || !*decoded) return decoded;
    if (tiers.aggregation && !agg_current(snapshot, file, *tiers.aggregation))
        return false;
    if (!tiers.bloom_config) return true;
    const auto stale =
        stale_tier(snapshot, file, tiers.bloom_config, tiers.schema);
    if (!stale) return stale.error();
    // An append leaves out a catalog the old members lack, and without one the
    // other evidence prunes nothing.
    return std::none_of(std::begin(trace::index::store::ALL_EXTENSIONS),
                        std::end(trace::index::store::ALL_EXTENSIONS),
                        [&](IndexExtension ext) { return stale->has(ext); });
}

dstd::Vector<runtime::fs::FoundFile> scanned_entries(
    const ResolverResult& result) {
    dstd::Vector<runtime::fs::FoundFile> out;
    out.reserve(result.all_files.size());
    for (std::size_t i = 0; i < result.all_files.size(); ++i) {
        runtime::fs::FoundFile entry;
        entry.path = result.all_files[i];
        entry.size = result.all_file_sizes[i];
        entry.mtime_ns =
            result.all_file_mtimes[i] * runtime::fs::NANOS_PER_SECOND;
        out.push_back(std::move(entry));
    }
    return out;
}

dstd::Vector<runtime::fs::FoundFile> scanned_entries(
    const ResolverResult& result, dstd::Span<const FileWorkItem> items) {
    dstd::Vector<runtime::fs::FoundFile> out;
    out.reserve(items.size());
    for (const auto& item : items) {
        runtime::fs::FoundFile entry;
        entry.path = item.file_path;
        entry.size = result.all_file_sizes[item.file_index];
        entry.mtime_ns = result.all_file_mtimes[item.file_index] *
                         runtime::fs::NANOS_PER_SECOND;
        out.push_back(std::move(entry));
    }
    return out;
}

coro::CoroTask<dstd::Result<dstd::Vector<runtime::fs::FoundFile>>>
find_input_files(coro::Scope& scope, dstd::PathView directory) {
    runtime::fs::FindOptions options;
    options.patterns =
        runtime::fs::names_of(common::constants::indexer::INPUT_FILE_PATTERNS);
    options.skip_dirs =
        runtime::fs::names_of(common::constants::indexer::SCAN_SKIP_DIRS);
    options.skip_unreadable = true;
    co_return co_await runtime::fs::find_all(scope, directory,
                                             std::move(options));
}

static ResolveGroupInput make_group_input(const ResolverInput& input,
                                          dstd::Path index_path,
                                          dstd::Vector<PendingFile> files) {
    ResolveGroupInput group_input;
    group_input.index_path = std::move(index_path);
    group_input.files = std::move(files);
    group_input.tail_is_current = input.tail_is_current;
    group_input.require_checkpoints = input.require_checkpoints;
    group_input.require_bloom = input.require_bloom;
    group_input.checkpoint_size = input.checkpoint_size;
    group_input.bloom_config = input.bloom_config;
    group_input.schema = input.schema;
    group_input.aggregation_config = input.aggregation_config;
    return group_input;
}

coro::CoroTask<dstd::Result<ResolverResult>> Resolver::operator()(
    coro::Scope& ctx, const ResolverInput& input) const {
    DFTRACER_UTILS_TRACE_SCOPE("resolve index");
    ResolverResult result;

    if (!input.entries.empty()) {
        result.all_files.reserve(input.entries.size());
        result.all_file_sizes.reserve(input.entries.size());
        result.all_file_mtimes.reserve(input.entries.size());
        for (const auto& entry : input.entries) {
            result.all_files.push_back(entry.path);
            result.all_file_sizes.push_back(entry.size);
            result.all_file_mtimes.push_back(entry.mtime_seconds());
        }
    } else if (!input.directory.empty()) {
        auto found = co_await find_input_files(ctx, input.directory);
        if (!found) co_return found.error();
        const dstd::Vector<runtime::fs::FoundFile>& matched = *found;
        result.all_files.reserve(matched.size());
        result.all_file_sizes.reserve(matched.size());
        result.all_file_mtimes.reserve(matched.size());
        for (const auto& entry : matched) {
            result.all_files.push_back(entry.path);
            result.all_file_sizes.push_back(entry.size);
            result.all_file_mtimes.push_back(entry.mtime_seconds());
        }
    } else {
        result.all_files = input.files;
        result.all_file_sizes.assign(input.files.size(), 0);
        result.all_file_mtimes.assign(input.files.size(), 0);
        dstd::Vector<dstd::Path> missed;
        dstd::Vector<std::size_t> missed_at;
        for (std::size_t i = 0; i < input.files.size(); ++i) {
            common::InputFileStat kept;
            if (!common::cached_input(input.files[i], kept)) {
                missed.emplace_back(input.files[i]);
                missed_at.push_back(i);
            } else if (kept.is_regular_file) {
                result.all_file_sizes[i] = kept.size;
                result.all_file_mtimes[i] =
                    static_cast<std::uint64_t>(kept.mtime);
            }
        }
        auto stat_task = runtime::fs::stat_many(
            dstd::Span<const dstd::Path>(missed.data(), missed.size()));
        auto stats = co_await std::move(stat_task);
        for (std::size_t j = 0; j < stats.size(); ++j) {
            if (!stats[j] || stats[j]->kind != dstd::fs::FileKind::File)
                continue;
            const std::size_t i = missed_at[j];
            result.all_file_sizes[i] = stats[j]->size;
            result.all_file_mtimes[i] =
                stats[j]->mtime_ns / runtime::fs::NANOS_PER_SECOND;
        }
    }

    if (result.all_files.empty()) {
        co_return result;
    }

    result.index_path = trace::internal::determine_index_path(
        result.all_files.front(), input.index_dir);

    dstd::StringViewMap<dstd::Vector<PendingFile>> groups;
    for (std::size_t i = 0; i < result.all_files.size(); ++i) {
        const auto& file_path = result.all_files[i];
        auto idx_path =
            trace::internal::determine_index_path(file_path, input.index_dir);
        auto logical = fileio::get_logical_path(file_path);
        groups[idx_path.str()].push_back(
            PendingFile{i, file_path, std::move(logical),
                        result.all_file_mtimes[i], result.all_file_sizes[i]});
    }

    dstd::Vector<ResolveGroupOutput> outputs;
    outputs.reserve(groups.size());

    if (groups.size() > 1) {
        dstd::Vector<coro::SpawnFuture<dstd::Result<ResolveGroupOutput>>>
            futures;
        futures.reserve(groups.size());

        for (auto& [idx_path, files] : groups) {
            ResolveGroupInput group_input =
                make_group_input(input, dstd::Path(idx_path), std::move(files));

            futures.push_back(ctx.spawn_future(
                [gi = std::move(group_input)]() mutable
                    -> coro::CoroTask<dstd::Result<ResolveGroupOutput>> {
                    co_return resolve_group_sync(std::move(gi));
                }));
        }

        for (auto& f : futures) {
            auto resolved = co_await f;
            if (!resolved) co_return resolved.error();
            outputs.push_back(std::move(*resolved));
        }
    } else {
        for (auto& [idx_path, files] : groups) {
            ResolveGroupInput group_input =
                make_group_input(input, dstd::Path(idx_path), std::move(files));

            auto resolved = resolve_group_sync(std::move(group_input));
            if (!resolved) co_return resolved.error();
            outputs.push_back(std::move(*resolved));
        }
    }

    for (auto& out : outputs) {
        for (auto& item : out.needs_checkpoint) {
            result.needs_checkpoint.push_back(std::move(item));
        }
        for (auto& item : out.needs_bloom) {
            result.needs_bloom.push_back(std::move(item));
        }
        for (auto& item : out.needs_aggregation) {
            result.needs_aggregation.push_back(std::move(item));
        }
        for (auto& item : out.cached) {
            result.cached.push_back(std::move(item));
        }
        // All groups share the same global config, so this is not a conflict.
        if (out.needs_augmentation) {
            result.needs_augmentation = true;
        }
        if (out.stored_time_interval_us != 0) {
            result.stored_time_interval_us = out.stored_time_interval_us;
        }
        if (out.stale_detected) {
            result.stale_detected = true;
        }
        if (out.aggregation_stale)
            result.stale_aggregation_roots.push_back(out.index_path);
    }

    DFTRACER_UTILS_LOG_INFO(
        "Resolver: {} total, {} cached, {} need checkpoint, {} need bloom, {} "
        "need aggregation",
        result.all_files.size(), result.cached.size(),
        result.needs_checkpoint.size(), result.needs_bloom.size(),
        result.needs_aggregation.size());

    co_return result;
}

}  // namespace dftracer::utils::trace::index::build
