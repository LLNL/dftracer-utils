// SPDX-License-Identifier: MIT
#include <dftracer/utils/cli/common_cli.h>
#include <dftracer/utils/common/archive_format.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/common/timer.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>

#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::index::build;
using dftracer::utils::trace::index::gzip::CheckpointIndexerFactory;

class InfoArgParse : public cli::ArgParse {
   public:
    cli::InputArgs inputs{
        cli::DirMode::DefaultEmpty,
        "Compressed files to inspect (GZIP, TAR.GZ) or a folder of them"};
    cli::RuntimeArgs runtime_args;
    cli::IndexingArgs indexing;

    dstd::StringView report = "summary";

    explicit InfoArgParse(cli::ArgParser& p) : ArgParse(p) {
        indexing.index_dir_help =
            "Directory to store index files (default: next to each trace file)";
        schema(inputs, runtime_args, indexing);
    }

   protected:
    void register_args() override {
        parser().option(report, {"--report"},
                        "Report type: summary (aggregate all files, default) "
                        "or detailed (per-file output)");
    }
};

static dstd::Result<MetadataCollectorUtilityOutput> read_file_info(
    const trace::index::Snapshot& snapshot, dstd::PathView index_path,
    dstd::PathView path, bool summary_mode) {
    MetadataCollectorUtilityOutput meta;
    const auto file = snapshot.file(fileio::get_logical_path(path));
    if (!file)
        return common::make_error<"No index entry for {}">(
            common::ErrorCode::NotFound, path.str());
    auto metadata_result = trace::index::file_metadata(snapshot, *file);
    if (!metadata_result) return metadata_result.error();
    const auto& metadata = *metadata_result;
    if (!metadata)
        return common::make_error<"No file metadata for {}">(
            common::ErrorCode::NotFound, path.str());
    meta.line_count = metadata->line_count;
    meta.valid_events = meta.line_count;
    meta.uncompressed_size = metadata->max_bytes;
    meta.success = true;
    if (summary_mode) {
        auto summary = trace::index::scalar_stats(snapshot, *file);
        if (!summary) return summary.error();
        if (*summary) meta.valid_events = (*summary)->stats.total_events;
    } else {
        meta.file_path = dstd::Path(path);
        meta.index_path = dstd::Path(index_path);
        meta.has_index = true;
        meta.index_valid = true;
        meta.format = CheckpointIndexerFactory::detect_format(path);
        meta.compressed_size = 0;
        meta.checkpoint_size = metadata->checkpoint_size;
        meta.size_mb =
            static_cast<double>(meta.uncompressed_size) / (1024.0 * 1024.0);
        meta.start_line = 1;
        meta.end_line = meta.line_count;

        if (meta.checkpoint_size > 0 && meta.uncompressed_size > 0) {
            meta.checkpoint_count =
                (meta.uncompressed_size + meta.checkpoint_size - 1) /
                meta.checkpoint_size;
        }

        auto merged_result =
            trace::index::schemas::dft::merged_statistics(snapshot, *file);
        if (!merged_result) return merged_result.error();
        const auto& merged = *merged_result;
        if (merged) {
            meta.valid_events = merged->stats.total_events;
            if (merged->chunk_count > 0) {
                meta.checkpoint_count = merged->chunk_count;
            }
        }

        meta.size_per_line =
            (meta.valid_events > 0)
                ? meta.size_mb / static_cast<double>(meta.valid_events)
                : 0.0;
    }
    return meta;
}

// The file's manifest: each extension built for it, and whether it is usable.
static void print_extensions(const MetadataCollectorUtilityOutput& info,
                             const trace::index::Snapshot& snapshot) {
    using dftracer::utils::trace::index::store::ALL_EXTENSIONS;
    using dftracer::utils::trace::index::store::extension_name;
    const auto file = snapshot.file(fileio::get_logical_path(info.file_path));
    if (!file) return;
    auto schema = trace::index::schema(snapshot, *file);
    if (!schema) {
        std::printf("  Extensions: unreadable (%s)\n", schema.error().c_str());
        return;
    }
    auto plugins = trace::index::plugins(snapshot, *file);
    if (!plugins) {
        std::printf("  Extensions: unreadable (%s)\n", plugins.error().c_str());
        return;
    }
    if (*schema) std::printf("  Schema: %s\n", (*schema)->c_str());
    std::printf("  Extensions:");
    for (auto ext : ALL_EXTENSIONS) {
        const auto name = extension_name(ext);
        if (trace::index::extension_current(snapshot, *file, ext)) {
            std::printf(" %.*s", static_cast<int>(name.size()), name.data());
            continue;
        }
        // An extension built at another format version reads as absent.
        const auto state = snapshot.extension(*file, ext, 0);
        if (state == trace::index::Freshness::Missing) continue;
        const char* note = state == trace::index::Freshness::Failed
                               ? " (failed)"
                               : " (outdated)";
        std::printf(" %.*s%s", static_cast<int>(name.size()), name.data(),
                    note);
    }
    // No plugin is loaded here, so a plugin extension's currency is
    // unknown.
    for (const auto& plugin : *plugins)
        std::printf(" %s (plugin%s)", plugin.name.c_str(),
                    plugin.ready ? "" : ", failed");
    std::printf("\n");
}

static void print_file_info(const MetadataCollectorUtilityOutput& info,
                            const trace::index::Snapshot& snapshot,
                            bool detailed) {
    std::printf("========================================\n");
    std::printf("File: %s\n", info.file_path.c_str());
    std::printf("========================================\n");

    if (!info.success) {
        std::printf("  Status: ERROR - %s\n", info.error_message.c_str());
        std::printf("\n");
        return;
    }

    std::printf("Basic Information:\n");
    std::printf("  Format: %s\n", common::get_format_name(info.format));
    std::printf("  Status: %s\n", "OK");

    std::printf("\nFile Size:\n");
    if (info.compressed_size > 0) {
        std::printf("  Compressed:   %12s (%llu bytes)\n",
                    common::human_bytes(
                        static_cast<double>(info.compressed_size), "", 2)
                        .c_str(),
                    (unsigned long long)info.compressed_size);
    }
    std::printf(
        "  Uncompressed: %12s (%llu bytes)\n",
        common::human_bytes(static_cast<double>(info.uncompressed_size), "", 2)
            .c_str(),
        (unsigned long long)info.uncompressed_size);

    if (info.compressed_size > 0 && info.uncompressed_size > 0 &&
        info.compressed_size != info.uncompressed_size) {
        double ratio =
            100.0 * (1.0 - static_cast<double>(info.compressed_size) /
                               static_cast<double>(info.uncompressed_size));
        std::printf("  Savings:      %.2f%% reduction\n", ratio);
    }

    std::printf("\nContent:\n");
    std::printf("  Total Lines: %llu\n", (unsigned long long)info.line_count);
    std::printf("  Valid Events: %zu\n", info.valid_events);

    if (info.has_index && info.index_valid) {
        std::printf("\nIndex Information:\n");
        std::printf("  Index Store: %s\n", info.index_path.c_str());
        std::printf("  Checkpoint Size: %s\n",
                    common::human_bytes(
                        static_cast<double>(info.checkpoint_size), "", 2)
                        .c_str());
        std::printf("  Checkpoints: %zu\n", info.checkpoint_count);
        print_extensions(info, snapshot);
    }

    if (detailed) {
        std::printf("\nDetailed Statistics:\n");
        std::printf("  Start Line: %zu\n", info.start_line);
        std::printf("  End Line: %zu\n", info.end_line);
        std::printf("  Size (MB): %.6f\n", info.size_mb);
        std::printf("  MB per Event: %.8f\n", info.size_per_line);

        if (info.checkpoint_count > 0 && info.line_count > 0) {
            auto lines_per_ckpt = info.line_count / info.checkpoint_count;
            std::printf("\nRandom Access Performance:\n");
            std::printf("  Worst-case lines to scan: %llu (1 checkpoint)\n",
                        (unsigned long long)lines_per_ckpt);
            std::printf("  Avg lines to scan: %llu (0.5 checkpoint)\n",
                        (unsigned long long)(lines_per_ckpt / 2));
        }
    }

    std::printf("\n");
}

static coro::CoroTask<int> run_info(const InfoArgParse* cli) {
    const bool summary_mode = cli->report != "detailed";
    common::Timer stages_storage("dftracer_info");
    common::Timer* stages =
        cli->runtime_args.time_profiling ? &stages_storage : nullptr;
    common::Timer overall(true);

    dstd::Vector<dstd::Path> files;
    std::size_t bad = 0;
    {
        common::ScopedTimer timer(stages, "collect_and_classify");
        ResolveAndBuildInput input;
        input.directory = dstd::Path(cli->inputs.directory);
        for (const auto file : cli->inputs.files)
            input.files.emplace_back(file.str());
        input.index_dir = dstd::Path(cli->indexing.index_dir);
        input.force_rebuild = cli->indexing.force;
        input.checkpoint_size = cli->indexing.checkpoint_size;
        input.parallelism = cli->runtime_args.executor_threads;
        input.report_failed_roots = true;
        auto resolved = co_await resolve_and_build_index(std::move(input));
        if (!resolved) co_return cli::report_error(resolved.error());
        for (const auto& failure : resolved->failures)
            DFTRACER_UTILS_LOG_ERROR("Error: {}: {}", failure.file_path,
                                     failure.message);
        files = files_without_failure(*resolved);
        bad = resolved->all_files.size() - files.size();
    }
    const std::size_t file_count = files.size() + bad;
    if (file_count == 0) {
        DFTRACER_UTILS_LOG_ERROR("{}", "No files found. Use --help for usage.");
        co_return 1;
    }

    std::uint64_t total_uncompressed = 0;
    std::uint64_t total_lines = 0;
    std::uint64_t total_events = 0;
    {
        common::ScopedTimer timer(stages, "index_batch_read");
        const auto groups =
            internal::group_by_index_root(files, cli->indexing.index_dir);
        for (const auto& [root, positions] : groups) {
            auto snapshot = trace::index::plan::open_snapshot(root);
            if (!snapshot) co_return cli::report_error(snapshot.error());
            for (auto i : positions) {
                auto info =
                    read_file_info(*snapshot, root, files[i], summary_mode);
                if (!info) {
                    cli::report_error(info.error());
                    ++bad;
                    continue;
                }
                if (!summary_mode) print_file_info(*info, *snapshot, true);
                total_uncompressed += info->uncompressed_size;
                total_lines += info->line_count;
                total_events += info->valid_events;
            }
        }
    }
    if (stages) stages->print_stages();
    const auto ok = file_count - bad;
    if (summary_mode) {
        std::printf("==========================================\n");
        std::printf("DFTracer File Info Summary\n");
        std::printf("==========================================\n");
        std::printf("  Total Files:        %zu\n", file_count);
        std::printf("  Successful:         %zu\n", ok);
        std::printf("  Failed:             %zu\n", bad);
        std::printf("  Total Lines:        %llu\n",
                    (unsigned long long)total_lines);
        std::printf("  Valid Events:       %llu\n",
                    (unsigned long long)total_events);
        std::printf(
            "  Total Uncompressed: %s (%llu bytes)\n",
            common::human_bytes(static_cast<double>(total_uncompressed), "", 2)
                .c_str(),
            (unsigned long long)total_uncompressed);

        if (total_events > 0) {
            std::printf("  Avg Bytes/Event:    %.2f bytes\n",
                        static_cast<double>(total_uncompressed) /
                            static_cast<double>(total_events));
        }

        std::printf("  Processing Time:    %.2f ms\n",
                    static_cast<double>(overall.elapsed()) / 1e6);
        std::printf("==========================================\n");

        co_return (bad == 0) ? 0 : 1;
    }

    if (file_count > 1) {
        std::printf("==========================================\n");
        std::printf("Summary\n");
        std::printf("==========================================\n");
        std::printf("Total Files: %zu\n", file_count);
        std::printf("Successful: %zu\n", ok);
        std::printf("Failed: %zu\n", bad);
        std::printf("Total Lines: %llu\n", (unsigned long long)total_lines);
        std::printf(
            "Total Uncompressed: %s\n",
            common::human_bytes(static_cast<double>(total_uncompressed), "", 2)
                .c_str());
        std::printf("Processing Time: %.2f ms\n",
                    static_cast<double>(overall.elapsed()) / 1e6);
    }

    co_return bad == 0 ? 0 : 1;
}

int main(int argc, char** argv) {
    return cli::cli_main<InfoArgParse>(
        argc, argv, "dftracer_info",
        "Display metadata and index information for DFTracer compressed files "
        "using composable utilities",
        [](InfoArgParse& cli) {
            return cli::exit_code_of(
                cli::run_on_pool("DFTracer Info", cli.runtime_args,
                                 [&cli](coro::Scope&) -> coro::CoroTask<int> {
                                     co_return co_await run_info(&cli);
                                 }));
        });
}
