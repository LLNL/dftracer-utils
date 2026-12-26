// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/corrupt_index.h>
#include <dftracer/utils/trace/index/build/index_write_lock.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_drain.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <algorithm>
#include <atomic>
#include <system_error>

namespace dftracer::utils::trace::index::build {

namespace {

// Adds the failed files of `results` to `failures`, or gives the error of a
// failed index when the caller wants no report of it.
dstd::Result<void> take_failures(
    dstd::Span<const IndexBuildResult> results,
    const ResolveAndBuildInput& input,
    dstd::Vector<ResolverResult::Failure>& failures) {
    for (const auto& r : results) {
        if (r.success || r.was_skipped) continue;
        if (r.index_error && !input.report_failed_roots) return *r.index_error;
        failures.push_back({r.file_path, r.error_message});
    }
    return {};
}

// The files in `failures`, as views of their paths.
dstd::HashSet<dstd::StringView> failed_files(
    dstd::Span<const ResolverResult::Failure> failures) {
    dstd::HashSet<dstd::StringView> out;
    for (const auto& failure : failures) out.insert(failure.file_path.str());
    return out;
}

// Rewrites only `tier` for files whose members are current, leaving their
// members, hash tables and aggregation as they are. `tier` holds the union of
// the files' stale extensions; rewriting a current one is correct, only
// slower.
coro::CoroTask<dstd::Result<dstd::Vector<ResolverResult::Failure>>> build_tier(
    dstd::Vector<dstd::Path> files, const ResolveAndBuildInput& input,
    trace::index::store::ExtensionMask tier, dstd::String schema,
    std::size_t parallelism) {
    auto config = dstd::make_shared<IndexBuildBatchConfig>();
    config->file_paths = std::move(files);
    config->index_dir = input.index_dir;
    config->checkpoint_size = input.checkpoint_size;
    config->parallelism = parallelism;
    config->tier_only = true;
    config->memory_budget = input.memory_budget;
    config->schema = std::move(schema);
    config->bloom_config = input.bloom_config;
    config->bloom_config.extensions = tier;
    DFTRACER_UTILS_LOG_INFO("Building the index tier for {} files",
                            config->file_paths.size());
    auto batch = co_await BatchBuilder::process(std::move(config));
    dstd::Vector<ResolverResult::Failure> failures;
    auto taken = take_failures(batch.results, input, failures);
    if (!taken) co_return taken.error();
    co_return failures;
}

// Aggregates files whose members are current, leaving every other extension.
coro::CoroTask<dstd::Result<dstd::Vector<ResolverResult::Failure>>>
build_aggregation(dstd::Vector<dstd::Path> files,
                  const ResolveAndBuildInput& input, dstd::String schema,
                  std::size_t parallelism) {
    auto config = dstd::make_shared<IndexBuildBatchConfig>();
    config->file_paths = std::move(files);
    config->index_dir = input.index_dir;
    config->checkpoint_size = input.checkpoint_size;
    config->parallelism = parallelism;
    config->tier_only = true;
    config->build_bloom = false;
    config->memory_budget = input.memory_budget;
    config->schema = std::move(schema);
    DFTRACER_UTILS_LOG_INFO("Aggregating {} files", config->file_paths.size());
    auto batch = co_await BatchBuilder::process(std::move(config),
                                                &input.aggregation_config);
    dstd::Vector<ResolverResult::Failure> failures;
    auto taken = take_failures(batch.results, input, failures);
    if (!taken) co_return taken.error();
    co_return failures;
}

coro::CoroTask<dstd::Result<ResolverResult>> resolve_and_build_once(
    ResolveAndBuildInput input) {
    std::size_t parallelism = input.parallelism;
    if (parallelism == 0) parallelism = default_runtime().threads();

    Resolver resolver;
    ResolverInput resolve_input;
    resolve_input.directory = std::move(input.directory);
    resolve_input.files = std::move(input.files);
    resolve_input.entries = std::move(input.entries);
    resolve_input.index_dir = input.index_dir;
    resolve_input.require_checkpoints = input.require_checkpoints;
    resolve_input.require_bloom = input.require_bloom;
    resolve_input.checkpoint_size = input.checkpoint_size;
    resolve_input.aggregation_config = input.aggregation_config;
    resolve_input.schema = input.schema;
    if (input.build_bloom) resolve_input.bloom_config = input.bloom_config;

    auto resolved = co_await resolver(std::move(resolve_input));
    if (!resolved) co_return resolved.error();
    ResolverResult result = std::move(*resolved);
    if (result.all_files.empty()) {
        co_return result;
    }

    // A stale tier is the index-wide config or layout, so the whole root is
    // cleared. A forced rebuild rebuilds only its own files, so it clears only
    // their rows: a trace folder that shares the root keeps its tier.
    const dstd::Set<dstd::Path> stale_tiers(
        result.stale_aggregation_roots.begin(),
        result.stale_aggregation_roots.end());
    for (const auto& root : stale_tiers) {
        auto cleared = clear_aggregation(root);
        if (!cleared) co_return cleared.error();
    }
    if (input.force_rebuild) {
        dstd::Map<dstd::Path, dstd::Vector<dstd::Path>> forced_by_root;
        for (const auto& file : result.all_files) {
            auto root =
                trace::internal::determine_index_path(file, input.index_dir);
            if (stale_tiers.contains(root)) continue;
            forced_by_root[std::move(root)].push_back(file);
        }
        for (const auto& [root, files] : forced_by_root) {
            const dstd::Path store_path = trace::index::store_dir(root);
            auto checking = runtime::fs::exists(store_path);
            auto has_store = co_await std::move(checking);
            if (!has_store.has_value()) co_return has_store.error();
            if (!*has_store) continue;
            auto cleared = clear_aggregation_files(root, files);
            if (!cleared) co_return cleared.error();
        }
    }

    dstd::Vector<dstd::Path> files_needing_work;
    if (input.force_rebuild) {
        files_needing_work = result.all_files;
    } else {
        dstd::Set<dstd::Path> files_needing_work_set;
        for (const auto& item : result.needs_checkpoint) {
            files_needing_work_set.insert(item.file_path);
        }
        files_needing_work.assign(files_needing_work_set.begin(),
                                  files_needing_work_set.end());

        // One tier build per recorded schema, which decodes its files.
        dstd::Map<dstd::String, dstd::Pair<dstd::Vector<dstd::Path>,
                                           trace::index::store::ExtensionMask>>
            tier_by_schema;
        for (const auto& item : result.needs_bloom) {
            auto& [files, tier] = tier_by_schema[item.schema];
            files.push_back(item.file_path);
            tier.add(item.extensions);
            tier.add(input.rebuild_extensions);
        }
        if (!input.rebuild_extensions.empty())
            for (const auto& item : result.cached) {
                auto& [files, tier] = tier_by_schema[item.schema];
                files.push_back(item.file_path);
                tier.add(input.rebuild_extensions);
            }
        for (auto& [schema, group] : tier_by_schema) {
            auto failures =
                co_await build_tier(std::move(group.first), input, group.second,
                                    schema, parallelism);
            if (!failures) co_return failures.error();
            for (auto& f : *failures) result.failures.push_back(std::move(f));
        }

        dstd::Map<dstd::String, dstd::Vector<dstd::Path>> agg_by_schema;
        for (const auto& item : result.needs_aggregation)
            agg_by_schema[item.schema].push_back(item.file_path);
        for (auto& [schema, files] : agg_by_schema) {
            auto failures = co_await build_aggregation(std::move(files), input,
                                                       schema, parallelism);
            if (!failures) co_return failures.error();
            for (auto& f : *failures) result.failures.push_back(std::move(f));
        }
    }

    if (!files_needing_work.empty()) {
        DFTRACER_UTILS_LOG_INFO(
            "Building index for {} files (checkpoint: {}, aggregation: {})",
            files_needing_work.size(), result.needs_checkpoint.size(),
            result.needs_aggregation.size());

        // Build a fresh single-root index on node-local scratch when the
        // destination is a slow filesystem, then publish it back. Incremental
        // and multi-root builds run in place.
        dstd::Path build_index_dir = input.index_dir;
        dstd::Path build_index_path;
        dstd::Path staged_final_path;
        dstd::Optional<common::ScratchSession> scratch;
        const auto root = trace::internal::determine_index_path(
            files_needing_work.front(), input.index_dir);
        if (common::should_stage(root) &&
            trace::internal::group_by_index_root(files_needing_work,
                                                 input.index_dir)
                    .size() == 1) {
            const auto store = trace::index::store_dir(root);
            auto exists = co_await runtime::fs::exists(store);
            if (!exists.has_value()) co_return exists.error();
            if (!*exists) {
                auto staged = common::staged_build_scratch(files_needing_work);
                if (staged) {
                    staged_final_path = root;
                    build_index_dir = staged->dir();
                    build_index_path = trace::internal::determine_index_path(
                        files_needing_work.front(), build_index_dir);
                    DFTRACER_UTILS_LOG_INFO("Staging index build at {} -> {}",
                                            build_index_path.str(),
                                            staged_final_path.str());
                    scratch.emplace(std::move(*staged));
                }
            }
        }
        const bool staging = scratch && scratch->valid();

        const auto make_batch_config = [&]() {
            auto batch_config =
                dstd::make_shared<trace::index::build::IndexBuildBatchConfig>();
            batch_config->file_paths = files_needing_work;
            if (result.all_file_sizes.size() == result.all_files.size()) {
                dstd::HashMap<dstd::StringView, std::uint64_t> size_of;
                size_of.reserve(result.all_files.size());
                for (std::size_t i = 0; i < result.all_files.size(); ++i)
                    size_of.emplace(result.all_files[i].str(),
                                    result.all_file_sizes[i]);
                for (const auto& f : files_needing_work)
                    batch_config->file_costs.push_back(size_of[f.str()]);
            }
            batch_config->index_dir = build_index_dir;
            batch_config->checkpoint_size = input.checkpoint_size;
            batch_config->parallelism = parallelism;
            batch_config->force_rebuild = input.force_rebuild;
            batch_config->whole_members = input.whole_members;
            batch_config->build_bloom = input.build_bloom;
            batch_config->memory_budget = input.memory_budget;
            batch_config->schema = input.schema;
            batch_config->bloom_config = input.bloom_config;
            batch_config->bloom_dimensions.assign(
                trace::index::build::DEFAULT_BLOOM_DIMENSIONS.begin(),
                trace::index::build::DEFAULT_BLOOM_DIMENSIONS.end());
            batch_config->bloom_dimensions.insert(
                batch_config->bloom_dimensions.end(),
                input.bloom_config.extra_dimensions.begin(),
                input.bloom_config.extra_dimensions.end());

            return batch_config;
        };
        auto building = BatchBuilder::process(make_batch_config(),
                                              &input.aggregation_config);
        auto batch_result = co_await std::move(building);
        // New members with a false header or a hole cost a second inflate here
        // only: the walk keeps those before the first bad one.
        auto walk_config = make_batch_config();
        walk_config->file_paths.clear();
        walk_config->file_costs.clear();
        walk_config->walk_members = true;
        for (const auto& r : batch_result.results)
            if (r.needs_member_walk)
                walk_config->file_paths.push_back(r.file_path);
        if (!walk_config->file_paths.empty()) {
            std::erase_if(batch_result.results,
                          [](const auto& r) { return r.needs_member_walk; });
            auto walked = co_await BatchBuilder::process(
                std::move(walk_config), &input.aggregation_config);
            auto taken = take_failures(walked.results, input, result.failures);
            if (!taken) co_return taken.error();
            for (const auto& r : walked.results)
                if (r.was_appended) ++result.appended_count;
        }
        auto taken =
            take_failures(batch_result.results, input, result.failures);
        if (!taken) co_return taken.error();
        for (const auto& r : batch_result.results)
            if (r.was_appended) ++result.appended_count;

        // Publish once every handle to the staged store is closed, so the
        // re-resolve below reads the destination.
        if (staging) {
            trace::index::release_root(build_index_path);
            trace::index::release_root(staged_final_path);
        }
        // A failed index leaves no store to publish, and each of its files is a
        // failure already.
        const bool has_store = std::none_of(
            batch_result.results.begin(), batch_result.results.end(),
            [](const auto& r) { return r.index_error.has_value(); });
        if (staging && has_store) {
            auto installed = trace::index::install_store_dir(
                trace::index::store_dir(build_index_path),
                trace::index::store_dir(staged_final_path), input.in_shard_run);
            if (!installed.has_value()) {
                if (!input.report_failed_roots) co_return installed.error();
                dstd::Vector<ResolverResult::Failure> unwritten;
                const auto failed = failed_files(result.failures);
                for (const auto& file : files_needing_work)
                    if (!failed.contains(file.str()))
                        unwritten.push_back(
                            {file, dstd::String(installed.error().message())});
                for (auto& f : unwritten)
                    result.failures.push_back(std::move(f));
            } else if (!*installed) {
                // Another process installed its store first. Its store is
                // the one to use: resolve every file again against it, in
                // place, so only the files it does not hold are built.
                DFTRACER_UTILS_LOG_INFO(
                    "Index at {} was installed by another process; resolving "
                    "again",
                    staged_final_path.str());
                scratch.reset();
                input.files = result.all_files;
                input.entries.clear();
                input.directory = {};
                input.force_rebuild = false;
                auto again = co_await resolve_and_build_once(std::move(input));
                co_return again;
            }
        }

        // Refresh_input queries the index for the files just indexed.
        ResolverInput refresh_input;
        refresh_input.entries =
            scanned_entries(result, result.needs_checkpoint);
        refresh_input.index_dir = input.index_dir;
        refresh_input.require_checkpoints = true;
        refresh_input.tail_is_current = true;

        if (!refresh_input.entries.empty()) {
            auto refreshed = co_await resolver(refresh_input);
            if (!refreshed) co_return refreshed.error();

            for (auto& entry : refreshed->cached) {
                result.cached.push_back(std::move(entry));
            }

            result.needs_checkpoint = std::move(refreshed->needs_checkpoint);
        }

        result.needs_aggregation.clear();
    }

    DFTRACER_UTILS_LOG_INFO(
        "Resolve complete: {} total, {} cached, {} failed checkpoint",
        result.all_files.size(), result.cached.size(),
        result.needs_checkpoint.size());

    co_return result;
}

}  // namespace

dstd::Vector<dstd::Path> files_without_failure(const ResolverResult& result) {
    const auto failed = failed_files(result.failures);
    dstd::Vector<dstd::Path> files;
    files.reserve(result.all_files.size());
    for (const auto& file : result.all_files)
        if (!failed.contains(file.str())) files.push_back(file);
    return files;
}

coro::CoroTask<dstd::Result<IndexWork>> files_needing_index(
    ResolverInput input) {
    Resolver resolver;
    auto resolved = co_await resolver(std::move(input));
    if (!resolved) co_return resolved.error();
    auto& result = *resolved;
    dstd::Vector<FileWorkItem> items;
    dstd::HashSet<std::size_t> seen;
    for (const auto* group : {&result.needs_checkpoint, &result.needs_bloom,
                              &result.needs_aggregation})
        for (const auto& item : *group)
            if (seen.insert(item.file_index).second) items.push_back(item);
    IndexWork work;
    work.files = scanned_entries(result, items);
    work.stale_aggregation_roots = std::move(result.stale_aggregation_roots);
    co_return work;
}

coro::CoroTask<dstd::Result<void>> ensure_indexes_fresh(
    dstd::Path directory, dstd::Vector<dstd::Path> files, dstd::Path index_dir,
    bool force_rebuild) {
    ResolveAndBuildInput in;
    in.directory = std::move(directory);
    in.files = std::move(files);
    in.index_dir = std::move(index_dir);
    in.require_checkpoints = true;
    in.force_rebuild = force_rebuild;
    auto built = co_await resolve_and_build_index(std::move(in));
    if (!built) co_return built.error();
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<void>> ensure_index_fresh(dstd::Path directory,
                                                      dstd::Path file,
                                                      dstd::Path index_dir,
                                                      bool force_rebuild) {
    dstd::Vector<dstd::Path> files;
    if (!file.empty()) files.push_back(std::move(file));
    auto fresh =
        co_await ensure_indexes_fresh(std::move(directory), std::move(files),
                                      std::move(index_dir), force_rebuild);
    co_return fresh;
}

namespace {

bool mentions_corruption(dstd::StringView text) {
    return text.find("is corrupt") != dstd::StringView::npos;
}

}  // namespace

// A corrupt aggregation tier holds only data derived from the traces, so the
// build clears it and aggregates again, once. Corruption that persists reaches
// the caller with the index directories named. Any other error is passed on.
coro::CoroTask<dstd::Result<ResolverResult>> resolve_and_build_index(
    ResolveAndBuildInput input) {
    // The files of a directory are found once, here, so the roots they write
    // to are known before the first lock and the resolver does not walk again.
    if (input.entries.empty() && input.files.empty() &&
        !input.directory.empty()) {
        auto walking = coro::with_scope([&](coro::Scope& scope) {
            return find_input_files(scope, input.directory);
        });
        auto found = co_await std::move(walking);
        if (!found) co_return found.error();
        input.entries = std::move(*found);
        input.directory = {};
    }
    dstd::Set<dstd::Path> roots;
    for (const auto& file : input.files)
        roots.insert(
            trace::internal::determine_index_path(file, input.index_dir));
    for (const auto& entry : input.entries)
        roots.insert(
            trace::internal::determine_index_path(entry.path, input.index_dir));
    if (!input.index_dir.empty())
        roots.insert(
            trace::internal::determine_index_path("", input.index_dir));
    dstd::Set<dstd::String> keys;
    for (const auto& root : roots) keys.insert(index_write_key(root));
    dstd::Vector<coro::AsyncMutexGuard> writing;
    for (const auto& key : keys) {
        coro::AsyncMutex& mutex = index_write_mutex(key);
        co_await mutex.lock();
        writing.push_back(coro::AsyncMutexGuard(mutex));
    }
    auto first = co_await resolve_and_build_once(input);
    if (first) co_return std::move(first);
    if (!mentions_corruption(first.error().message())) co_return first.error();
    DFTRACER_UTILS_LOG_WARN(
        "the aggregation tier of {} index(es) is corrupt ({}); clearing it and "
        "aggregating again",
        roots.size(), first.error().message());
    for (const auto& root : roots) {
        const dstd::Path store_path = trace::index::store_dir(root);
        auto checking = runtime::fs::exists(store_path);
        auto has_store = co_await std::move(checking);
        if (!has_store.has_value()) co_return has_store.error();
        if (*has_store) {
            trace::index::release_root(root);
            auto target = trace::index::Index::open(
                trace::index::normalize_index_root(root));
            if (!target) co_return target.error();
            auto cleared =
                trace::index::schemas::dft::agg::tier::clear(*target);
            if (!cleared) co_return cleared.error();
        }
    }
    auto retry = co_await resolve_and_build_once(std::move(input));
    if (retry) co_return std::move(retry);
    if (!mentions_corruption(retry.error().message())) co_return retry.error();
    co_return common::make_error(
        common::ErrorCode::Aggregation,
        corrupt_index_message(roots, dstd::String(retry.error().message()),
                              true));
}

}  // namespace dftracer::utils::trace::index::build
