// SPDX-License-Identifier: MIT
#include <dftracer/utils/cli/common_cli.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/common/timer.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/analysis/statistics/detail_stats_view.h>
#include <dftracer/utils/domains/analysis/statistics/detailed_statistics.h>
#include <dftracer/utils/domains/analysis/statistics/statistics_query_utility.h>
#include <dftracer/utils/domains/analysis/statistics/stats_view.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/json.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_batch_writer.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/plan/view_resolver.h>
#include <dftracer/utils/trace/index/schemas/dft/bloom_core.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>
#include <dftracer/utils/trace/index/store/queries.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::index::store;
using namespace dftracer::utils::domains::analysis::statistics;
using namespace dftracer::utils::trace::index::build;
using namespace dftracer::utils::trace::index::schemas::dft;
using dftracer::utils::trace::index::schemas::dft::ChunkStatistics;
using duql::Query;

struct StatsConfig {
    dstd::Path directory;
    dstd::Vector<dstd::Path> files;
    dstd::Path index_dir;
    bool json_output = false;
    std::uint64_t top_n = 0;
    std::uint64_t top_n_pid_tid = 10;
    bool no_auto_index = false;
    std::size_t checkpoint_size = 0;
    std::size_t executor_threads = 0;
    dstd::Optional<Query> query;
    dstd::Vector<dstd::String> filter_names;
    dstd::Vector<dstd::String> filter_cats;
    dstd::Vector<dstd::String> group_by;
    StatisticsQueryType report_type = StatisticsQueryType::Summary;
};

class StatsArgParse : public dftracer::utils::cli::ArgParse {
   public:
    dftracer::utils::cli::InputArgs inputs{
        dftracer::utils::cli::DirMode::DefaultEmpty,
        "Trace files (.pfw.gz) or a folder of them"};
    dftracer::utils::cli::RuntimeArgs runtime_args;
    dftracer::utils::cli::IndexingArgs indexing;
    dftracer::utils::cli::DuqlArgs duql_args;

    bool json_output = false;
    dstd::StringView report_str = "summary";
    std::uint64_t top_n = 0;
    std::uint64_t top_n_pid_tid = 10;
    bool no_auto_index = false;
    dstd::Vector<dstd::StringView> group_by;
    dstd::Vector<dstd::StringView> filter_names;
    dstd::Vector<dstd::StringView> filter_cats;

    explicit StatsArgParse(cli::ArgParser& p) : ArgParse(p) {
        indexing.with_force = false;
        indexing.index_dir_help =
            "Directory where .dftindex stores are created";
        schema(inputs, runtime_args, indexing, duql_args);
    }

    bool to_config(StatsConfig& config) const {
        config.directory = dstd::Path(inputs.directory);
        for (const auto file : inputs.files)
            config.files.emplace_back(file.str());
        config.index_dir = dstd::Path(indexing.index_dir);
        config.json_output = json_output;
        config.top_n = top_n;
        config.top_n_pid_tid = top_n_pid_tid;
        config.no_auto_index = no_auto_index;
        config.checkpoint_size = indexing.checkpoint_size;
        config.executor_threads = runtime_args.executor_threads;
        for (const auto name : filter_names)
            config.filter_names.emplace_back(name);
        for (const auto cat : filter_cats) config.filter_cats.emplace_back(cat);
        for (const auto dim : group_by) config.group_by.emplace_back(dim);

        const auto duql_str = duql_args.duql;
        if (!duql_str.empty()) {
            auto result = Query::from_string(dstd::String(duql_str));
            if (!result) {
                DFTRACER_UTILS_LOG_ERROR("Invalid --query: {}",
                                         result.error().format());
                return false;
            }
            config.query = std::move(*result);
        }

        config.report_type = parse_report_type_str(report_str);

        if (config.report_type == StatisticsQueryType::Detailed &&
            config.group_by.empty()) {
            config.group_by.push_back("name");
        }

        return true;
    }

   protected:
    void register_args() override {
        parser().flag(json_output, {"--json"}, "Output in JSON format");

        parser().option(report_str, {"--report"},
                        "Report type: summary, categories, names, pid_tids, "
                        "time_range, "
                        "duration, top-names, top-categories, detailed");

        parser().option(top_n, {"--top-n"},
                        "Number of results for top-N queries (0 = show all, "
                        "default: 0)");

        parser().option(
            top_n_pid_tid, {"--top-n-pid-tid"},
            "Max PID:TID pairs to display (0 = show all, default: 10)");

        parser().flag(
            no_auto_index, {"--no-auto-index"},
            "Disable automatic index building for files missing .dftindex");

        parser()
            .option(
                group_by, {"--group-by"},
                "Group detailed statistics by dimension(s): name, cat, pid, "
                "tid, fhash, hhash, pid_tid. Multiple values create composite "
                "keys.")
            .at_least_one();

        parser().option(filter_names, {"--filter-names"},
                        "Filter by event names");

        parser().option(filter_cats, {"--filter-cats"},
                        "Filter by event categories");
    }

    bool validate() override {
        const dstd::Vector<dstd::StringView> valid_reports = {
            "summary",   "categories",     "names",
            "pid_tids",  "time_range",     "duration",
            "top-names", "top-categories", "detailed"};
        if (std::find(valid_reports.begin(), valid_reports.end(), report_str) ==
            valid_reports.end()) {
            DFTRACER_UTILS_LOG_ERROR("Invalid --report value: {}",
                                     dstd::String(report_str));
            return false;
        }

        const dstd::Vector<dstd::StringView> valid_dims = {
            "name", "cat", "pid", "tid", "fhash", "hhash", "pid_tid"};
        for (const auto& dim : group_by) {
            if (std::find(valid_dims.begin(), valid_dims.end(), dim) ==
                valid_dims.end()) {
                DFTRACER_UTILS_LOG_ERROR(
                    "Invalid --group-by dimension: {}. Valid: name, cat, pid, "
                    "tid, fhash, hhash, pid_tid",
                    dstd::String(dim));
                return false;
            }
        }

        return true;
    }

   private:
    static StatisticsQueryType parse_report_type_str(dstd::StringView s) {
        struct Named {
            dstd::StringView name;
            StatisticsQueryType type;
        };
        static constexpr Named TYPES[] = {
            {"summary", StatisticsQueryType::Summary},
            {"categories", StatisticsQueryType::Categories},
            {"names", StatisticsQueryType::Names},
            {"pid_tids", StatisticsQueryType::PidTids},
            {"time_range", StatisticsQueryType::TimeRange},
            {"duration", StatisticsQueryType::DurationStats},
            {"top-names", StatisticsQueryType::TopNNames},
            {"top-categories", StatisticsQueryType::TopNCategories},
            {"detailed", StatisticsQueryType::Detailed}};
        for (const Named& t : TYPES)
            if (s == t.name) return t.type;
        return StatisticsQueryType::Summary;
    }
};

using dftracer::utils::trace::index::build::FileWorkItem;
using dftracer::utils::trace::index::build::ResolvedFile;
using dftracer::utils::trace::index::build::Resolver;
using dftracer::utils::trace::index::build::ResolverInput;
using dftracer::utils::trace::index::build::ResolverResult;

struct IndexPartition {
    dstd::Vector<FileWorkItem> files_needing_index;
    dstd::Vector<ResolvedFile> indexed_entries;
    ResolverResult resolver_result;
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>> precomputed_failures;
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>>
        precomputed_successes;
};

struct AggregateStatsResult {
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>> indexed_stats;
    TraceStatistics total;
    std::size_t successful_count = 0;
    std::size_t failed_count = 0;
    std::int64_t read_elapsed_ns = 0;
    dstd::HashMap<dstd::String, std::uint64_t> read_counters;
};

struct IndexedRootSnapshot {
    dstd::Vector<dstd::String> logical_files;
    IndexPartition partition;
};

static void append_failed_stats_result(
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>>& results,
    std::size_t file_index, dstd::PathView file_path,
    dstd::StringView error_message) {
    TraceStatistics failed;
    failed.file_path = dstd::Path(file_path);
    failed.success = false;
    failed.error_message.assign(error_message.data(), error_message.size());
    results.emplace_back(file_index, std::move(failed));
}

static void append_empty_indexed_stats_result(
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>>& results,
    std::size_t file_index, dstd::PathView file_path,
    dstd::PathView index_path) {
    TraceStatistics stats;
    stats.file_path = dstd::Path(file_path);
    stats.index_path = dstd::Path(index_path);
    stats.success = true;
    stats.chunk_count = 0;
    results.emplace_back(file_index, std::move(stats));
}

static double ns_to_ms(std::uint64_t ns) {
    return static_cast<double>(ns) / 1'000'000.0;
}

using CountPair = dstd::Pair<dstd::String, std::uint64_t>;

template <typename Map>
static dstd::Vector<CountPair> sorted_by_count_desc(const Map& counts) {
    dstd::Vector<CountPair> sorted(counts.begin(), counts.end());
    std::sort(sorted.begin(), sorted.end(),
              [](const CountPair& a, const CountPair& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });
    return sorted;
}

// Build a DetailedStatistics from TraceStatistics (summary path).
// Per-op distributions come from ChunkStatistics in-memory sketches
// (populated during live scanning, empty when loaded from index).
static DetailedStatistics to_detailed(const TraceStatistics& stats) {
    DetailedStatistics d;
    const auto& m = stats.merged;

    // Global duration
    d.duration.sketch = m.duration_sketch;
    d.duration.histogram = m.duration_histogram;
    d.duration.sum = static_cast<double>(m.duration_sum_us);

    // Per-operation distributions
    for (const auto& [name, sketch] : m.name_duration_sketches) {
        auto& dist = d.grouped_duration[name];
        dist.sketch = sketch;
        auto hist_it = m.name_duration_histograms.find(name);
        if (hist_it != m.name_duration_histograms.end()) {
            dist.histogram = hist_it->second;
        }
        auto sum_it = m.name_duration_sums.find(name);
        if (sum_it != m.name_duration_sums.end()) {
            dist.sum = sum_it->second;
        }
        auto sq_it = m.name_duration_sum_sqs.find(name);
        if (sq_it != m.name_duration_sum_sqs.end()) {
            dist.sum_sq = sq_it->second;
        }
    }

    for (const auto& [name, category] : m.name_category)
        d.group_key_category[name] = category;
    d.events_scanned = m.total_events;
    d.chunks_scanned = stats.chunk_count;
    d.chunks_skipped = 0;

    return d;
}

// Resolve a group key for display, looking up hash values if needed
static dstd::String resolve_display_key(
    dstd::StringView key,
    const dstd::HashMap<dstd::String, dstd::String>& hash_resolutions) {
    if (!hash_resolutions.empty()) {
        auto it = hash_resolutions.find(key);
        if (it != hash_resolutions.end()) {
            return it->second;
        }
    }
    return dstd::String(key);
}

// resolve_display_key cut to 30 columns.
static dstd::String shortened_display_key(
    dstd::StringView key,
    const dstd::HashMap<dstd::String, dstd::String>& hash_resolutions) {
    dstd::String display_key = resolve_display_key(key, hash_resolutions);
    if (display_key.size() > 30)
        display_key = dstd::fmt<"{}...">(display_key.substr(0, 27));
    return display_key;
}

// Header plus the optional summary sections (time span, categories, PID:TID).
static void print_detailed_header(dstd::PathView file_path,
                                  const DetailedStatistics& detailed,
                                  std::uint64_t total_chunks,
                                  const TraceStatistics* summary,
                                  std::uint64_t top_n_pid_tid) {
    std::printf("========================================\n");
    const dstd::StringView file_text = file_path.str();
    std::printf("File: %.*s\n", static_cast<int>(file_text.size()),
                file_text.data());
    std::printf("========================================\n");
    std::printf("  Chunks: %llu (scanned: %llu, skipped: %llu)\n",
                (unsigned long long)total_chunks,
                (unsigned long long)detailed.chunks_scanned,
                (unsigned long long)detailed.chunks_skipped);
    std::printf("  Events Scanned: %llu\n",
                (unsigned long long)detailed.events_scanned);

    // Summary sections (categories, PID:TID, time span)
    if (summary && summary->success) {
        if (summary->time_span_seconds() > 0.0) {
            std::printf("  Time Span: %.6f seconds\n",
                        summary->time_span_seconds());
        }

        // Category breakdown
        const auto& cat_counts = summary->merged.category_counts;
        auto sorted_cats_summary = sorted_by_count_desc(cat_counts);
        std::printf("\n  Categories (%zu):\n", cat_counts.size());
        for (const auto& [name, count] : sorted_cats_summary) {
            std::printf("    %-40s %llu\n", name.c_str(),
                        (unsigned long long)count);
        }

        // PID:TID breakdown
        const auto& pid_tid_counts = summary->merged.pid_tid_counts;
        auto sorted_pid_tids = sorted_by_count_desc(pid_tid_counts);
        std::size_t pid_tids_to_show =
            (top_n_pid_tid == 0)
                ? sorted_pid_tids.size()
                : std::min(static_cast<std::size_t>(top_n_pid_tid),
                           sorted_pid_tids.size());
        if (pid_tids_to_show < sorted_pid_tids.size()) {
            std::printf("\n  Process/Thread Pairs (%zu of %zu):\n",
                        pid_tids_to_show, sorted_pid_tids.size());
        } else {
            std::printf("\n  Process/Thread Pairs (%zu):\n",
                        sorted_pid_tids.size());
        }
        for (std::size_t i = 0; i < pid_tids_to_show; ++i) {
            std::printf("    %-40s %llu\n", sorted_pid_tids[i].first.c_str(),
                        (unsigned long long)sorted_pid_tids[i].second);
        }
    }
}

// Global (ungrouped) duration distribution and histogram.
static void print_detailed_global_duration(const DetailedStatistics& detailed) {
    if (detailed.duration.count() > 0) {
        const auto& d = detailed.duration;
        std::printf("\n  Duration (all events):\n");
        std::printf(
            "    Count: %llu   Sum: %.1f us   Mean: %.1f us"
            "   Stddev: %.1f us\n",
            (unsigned long long)d.count(), d.sum, d.mean(), d.stddev());

        if (!d.sketch.empty()) {
            std::printf("    Min: %.1f us   Max: %.1f us\n", d.sketch.min(),
                        d.sketch.max());
            std::printf(
                "    p10: %.1f   p25: %.1f   p50: %.1f"
                "   p75: %.1f   p90: %.1f   p95: %.1f"
                "   p99: %.1f us\n",
                d.sketch.quantile(0.1), d.sketch.quantile(0.25),
                d.sketch.quantile(0.5), d.sketch.quantile(0.75),
                d.sketch.quantile(0.9), d.sketch.quantile(0.95),
                d.sketch.quantile(0.99));
        }

        std::printf("\n  Duration Histogram:\n");
        std::printf("%s", d.histogram.render_blocks(20, "us").c_str());
    }
}

// Per-group duration table, split by category.
static void print_detailed_grouped_duration(
    const DetailedStatistics& detailed, std::uint64_t top_n,
    const dstd::HashMap<dstd::String, dstd::String>& hash_resolutions) {
    if (!detailed.grouped_duration.empty()) {
        using DurPair = dstd::Pair<dstd::String, const DistributionStats*>;

        // Group entries by category
        dstd::Map<dstd::String, dstd::Vector<DurPair>> by_category;
        for (const auto& [key, dist] : detailed.grouped_duration) {
            auto cat_it = detailed.group_key_category.find(key);
            dstd::String cat = (cat_it != detailed.group_key_category.end())
                                   ? cat_it->second
                                   : "other";
            by_category[cat].emplace_back(key, &dist);
        }

        // Sort categories by total event count descending
        using CatPair = dstd::Pair<dstd::String, dstd::Vector<DurPair>*>;
        dstd::Vector<CatPair> sorted_cats;
        sorted_cats.reserve(by_category.size());
        for (auto& [cat, entries] : by_category) {
            // Sort entries within category by count descending
            std::sort(entries.begin(), entries.end(),
                      [](const DurPair& a, const DurPair& b) {
                          return a.second->count() > b.second->count();
                      });
            sorted_cats.emplace_back(cat, &entries);
        }
        std::sort(sorted_cats.begin(), sorted_cats.end(),
                  [](const CatPair& a, const CatPair& b) {
                      std::uint64_t sum_a = 0, sum_b = 0;
                      for (const auto& e : *a.second)
                          sum_a += e.second->count();
                      for (const auto& e : *b.second)
                          sum_b += e.second->count();
                      return sum_a > sum_b;
                  });

        for (const auto& [cat, entries_ptr] : sorted_cats) {
            const auto& entries = *entries_ptr;

            std::size_t show =
                (top_n == 0)
                    ? entries.size()
                    : std::min(static_cast<std::size_t>(top_n), entries.size());

            if (show < entries.size()) {
                std::printf("\n  Duration [%s] (top %zu of %zu):\n",
                            cat.c_str(), show, entries.size());
            } else {
                std::printf("\n  Duration [%s] (%zu):\n", cat.c_str(),
                            entries.size());
            }
            std::printf(
                "    %-30s %10s %14s %10s %10s %10s"
                " %10s %10s %10s %10s %10s %10s %10s %10s\n",
                "Name", "Count", "Sum us", "Mean us", "Stddev us", "Min us",
                "p10 us", "p25 us", "p50 us", "p75 us", "p90 us", "p95 us",
                "p99 us", "Max us");

            for (std::size_t i = 0; i < show; ++i) {
                const auto& [key, dist] = entries[i];
                const dstd::String display_key =
                    shortened_display_key(key, hash_resolutions);

                bool has_sketch = !dist->sketch.empty();
                double sk_min = has_sketch ? dist->sketch.min() : 0.0;
                double sk_max = has_sketch ? dist->sketch.max() : 0.0;
                double p10 = has_sketch ? dist->sketch.quantile(0.1) : 0.0;
                double p25 = has_sketch ? dist->sketch.quantile(0.25) : 0.0;
                double p50 = has_sketch ? dist->sketch.quantile(0.5) : 0.0;
                double p75 = has_sketch ? dist->sketch.quantile(0.75) : 0.0;
                double p90 = has_sketch ? dist->sketch.quantile(0.9) : 0.0;
                double p95 = has_sketch ? dist->sketch.quantile(0.95) : 0.0;
                double p99 = has_sketch ? dist->sketch.quantile(0.99) : 0.0;

                std::printf(
                    "    %-30s %10llu %14.1f %10.1f %10.1f %10.1f"
                    " %10.1f %10.1f %10.1f %10.1f %10.1f %10.1f"
                    " %10.1f %10.1f\n",
                    display_key.c_str(), (unsigned long long)dist->count(),
                    dist->sum, dist->mean(), dist->stddev(), sk_min, p10, p25,
                    p50, p75, p90, p95, p99, sk_max);

                // Inline histogram after each operation
                if (dist->histogram.total_count() > 0) {
                    std::printf(
                        "%s", dist->histogram.render_blocks(20, "us", "      ")
                                  .c_str());
                }
            }
        }
    }
}

// Per-group I/O metrics table (or simple global I/O stats when ungrouped).
static void print_detailed_grouped_io(
    const DetailedStatistics& detailed, std::uint64_t top_n,
    const dstd::HashMap<dstd::String, dstd::String>& hash_resolutions) {
    if (!detailed.grouped_io.empty()) {
        // Check if this is the global (no grouping) case
        bool is_global = (detailed.grouped_io.size() == 1 &&
                          detailed.grouped_io.count("__global__") == 1);

        using IOPair = dstd::Pair<dstd::String, const IOEventMetrics*>;
        dstd::Vector<IOPair> sorted_io;
        sorted_io.reserve(detailed.grouped_io.size());
        for (const auto& [key, io] : detailed.grouped_io) {
            sorted_io.emplace_back(key, &io);
        }
        std::sort(sorted_io.begin(), sorted_io.end(),
                  [](const IOPair& a, const IOPair& b) {
                      return a.second->size.count() > b.second->size.count();
                  });

        std::size_t show =
            (top_n == 0)
                ? sorted_io.size()
                : std::min(static_cast<std::size_t>(top_n), sorted_io.size());

        if (is_global) {
            std::printf("\n  I/O Statistics:\n");
        } else if (show < sorted_io.size()) {
            std::printf("\n  I/O Events by group (top %zu of %zu):\n", show,
                        sorted_io.size());
        } else {
            std::printf("\n  I/O Events by group (%zu):\n", sorted_io.size());
        }

        if (is_global) {
            // Simple global I/O stats
            const auto& io = *sorted_io[0].second;
            std::printf("    Count: %llu   Size Mean: %s",
                        (unsigned long long)io.size.count(),
                        common::human_bytes(io.size.mean()).c_str());
            if (!io.size.sketch.empty()) {
                std::printf(
                    "   Size p50: %s",
                    common::human_bytes(io.size.sketch.quantile(0.5)).c_str());
            }
            if (io.bandwidth.count() > 0 && !io.bandwidth.sketch.empty()) {
                std::printf(
                    "   BW p50: %s",
                    common::human_bytes(io.bandwidth.sketch.quantile(0.5), "/s")
                        .c_str());
            }
            std::printf("\n");

            // Size histogram
            if (io.size.count() > 0) {
                std::printf("\n  I/O Size Distribution:\n");
                std::printf("%s",
                            io.size.histogram.render_ascii(40, "B").c_str());
                if (!io.size.sketch.empty()) {
                    std::printf("  I/O Size Percentiles:\n");
                    std::printf(
                        "    p50: %s  p90: %s  p99: %s\n",
                        common::human_bytes(io.size.sketch.quantile(0.5))
                            .c_str(),
                        common::human_bytes(io.size.sketch.quantile(0.9))
                            .c_str(),
                        common::human_bytes(io.size.sketch.quantile(0.99))
                            .c_str());
                }
            }
        } else {
            // Per-group I/O table
            std::printf("    %-30s %12s %12s %12s %12s %12s\n", "Key", "Count",
                        "Size Mean", "Size p50", "BW p50", "Offset p50");

            for (std::size_t i = 0; i < show; ++i) {
                const auto& [key, io] = sorted_io[i];
                const dstd::String display_key =
                    shortened_display_key(key, hash_resolutions);

                const dstd::String size_mean =
                    common::human_bytes(io->size.mean());
                const dstd::String size_p50 =
                    io->size.sketch.empty()
                        ? "-"
                        : common::human_bytes(io->size.sketch.quantile(0.5));
                const dstd::String bw_p50 =
                    (io->bandwidth.count() == 0 || io->bandwidth.sketch.empty())
                        ? "-"
                        : common::human_bytes(
                              io->bandwidth.sketch.quantile(0.5), "/s");
                const dstd::String offset_p50 =
                    (io->offset.count() == 0 || io->offset.sketch.empty())
                        ? "-"
                        : common::human_bytes(io->offset.sketch.quantile(0.5));

                std::printf("    %-30s %12llu %12s %12s %12s %12s\n",
                            display_key.c_str(),
                            (unsigned long long)io->size.count(),
                            size_mean.c_str(), size_p50.c_str(), bw_p50.c_str(),
                            offset_p50.c_str());
            }

            // Print I/O size histogram for top event
            if (!sorted_io.empty() && sorted_io[0].second->size.count() > 0) {
                const auto& [top_key, top_io] = sorted_io[0];
                dstd::String display_key =
                    resolve_display_key(top_key, hash_resolutions);
                std::printf("\n  I/O Size Histogram (top: %s):\n",
                            display_key.c_str());
                std::printf(
                    "%s", top_io->size.histogram.render_ascii(40, "B").c_str());
            }
        }
    }
}

static void print_text_detailed(
    dstd::PathView file_path, const DetailedStatistics& detailed,
    std::uint64_t total_chunks, std::uint64_t top_n,
    const dstd::HashMap<dstd::String, dstd::String>& hash_resolutions,
    const TraceStatistics* summary = nullptr,
    std::uint64_t top_n_pid_tid = 10) {
    print_detailed_header(file_path, detailed, total_chunks, summary,
                          top_n_pid_tid);
    print_detailed_global_duration(detailed);
    print_detailed_grouped_duration(detailed, top_n, hash_resolutions);
    print_detailed_grouped_io(detailed, top_n, hash_resolutions);
    std::printf("\n");
}

// The first failure of any worker; the others stop taking files once it is set.
struct DetailedFailure {
    std::mutex mutex;
    dstd::String message;
    std::atomic<bool> failed{false};

    void set(dstd::String text) {
        std::lock_guard<std::mutex> lock(mutex);
        if (failed.load(std::memory_order_relaxed)) return;
        message = std::move(text);
        failed.store(true, std::memory_order_release);
    }
};

// Per-file detailed stats coroutine. Folds the file's events into a
// DetailedStatistics over a View's index-pruned parallel scan, then resolves
// hashes and produces output.
static coro::CoroTask<dstd::Result<void>> process_file_detailed(
    dstd::Path file_path, std::size_t fi, dstd::Path index_dir,
    bool needs_hash_resolution, bool json_output, std::uint64_t top_n,
    const duql::Query* query_ptr,
    const dstd::Vector<dstd::String>* filter_names_ptr,
    const dstd::Vector<dstd::String>* filter_cats_ptr,
    const dstd::Vector<dstd::String>* group_by_ptr,
    DetailedStatistics* aggregate_detailed_ptr, std::mutex* aggregate_mutex_ptr,
    std::mutex* output_mutex_ptr,
    dstd::Vector<dstd::Pair<std::size_t, dstd::String>>* json_results_ptr) {
    const dstd::Path index_path =
        trace::internal::determine_index_path(file_path, index_dir);

    DetailNeeds detail_needs;
    detail_needs.group_by = group_by_ptr;
    detail_needs.filter_names = filter_names_ptr;
    detail_needs.filter_categories = filter_cats_ptr;
    detail_needs.query = query_ptr;

    auto collected = co_await DetailStatsView::from_file(file_path, index_path)
                         .collect(detail_needs);
    if (!collected) co_return collected.error();
    DetailedStatistics file_detailed = std::move(*collected);

    // Hash resolution (sequential, all chunks done)
    dstd::HashMap<dstd::String, dstd::String> hash_resolutions;
    bool has_store = false;
    if (needs_hash_resolution) {
        auto store_exists = dstd::fs::exists(
            dftracer::utils::trace::index::store_dir(index_path));
        if (!store_exists.has_value()) co_return store_exists.error();
        has_store = *store_exists;
    }
    if (has_store) {
        using dftracer::utils::trace::index::plan::GroupResolver;
        const dstd::Vector<dftracer::utils::trace::index::plan::RowSetFile>
            files{{file_path, index_path}};
        auto resolve_hashes = [&](const GroupResolver::Column& column) {
            const GroupResolver r(
                files, dstd::Span<const GroupResolver::Column>(&column, 1));
            const auto* values = r.column(column.name);
            if (!values) return;
            auto add = [&](const auto& grouped) {
                for (const auto& [key, _] : grouped) {
                    const dstd::String k{dstd::StringView(key)};
                    if (hash_resolutions.count(k) == 0)
                        if (auto it = values->find(key); it != values->end())
                            hash_resolutions[k] = dstd::String(
                                it->second.data(), it->second.size());
                }
            };
            add(file_detailed.grouped_duration);
            add(file_detailed.grouped_io);
        };

        for (const auto& dim : *group_by_ptr) {
            if (dim == "fhash") {
                resolve_hashes({"file", "files", "fhash", "path"});
            } else if (dim == "hhash") {
                resolve_hashes({"host", "hosts", "hhash", "name"});
            }
        }
    }

    // Output per-file results
    if (json_output) {
        dstd::String detail_json = file_detailed.to_json();
        dstd::String json_obj =
            dstd::fmt<"{\"file_path\": \"{}\", \"detailed\": {}}">(file_path,
                                                                   detail_json);
        std::lock_guard<std::mutex> lock(*output_mutex_ptr);
        json_results_ptr->emplace_back(fi, std::move(json_obj));
    } else {
        std::lock_guard<std::mutex> lock(*output_mutex_ptr);
        print_text_detailed(
            file_path, file_detailed,
            file_detailed.chunks_scanned + file_detailed.chunks_skipped, top_n,
            hash_resolutions);
    }

    {
        std::lock_guard<std::mutex> lock(*aggregate_mutex_ptr);
        aggregate_detailed_ptr->merge(file_detailed);
    }

    co_return dstd::Result<void>();
}

static void run_detailed_query_workers(
    coro::Scope& scope, const dstd::Vector<dstd::Path>* files_ptr,
    std::size_t executor_threads, const dstd::Path* index_dir_ptr,
    bool needs_hash_resolution, bool json_output, std::size_t top_n,
    const duql::Query* qp, const dstd::Vector<dstd::String>* fn,
    const dstd::Vector<dstd::String>* fc, const dstd::Vector<dstd::String>* gb,
    DetailedStatistics* ad, std::mutex* am, std::mutex* om,
    dstd::Vector<dstd::Pair<std::size_t, dstd::String>>* jr,
    DetailedFailure* failure) {
    auto file_chan = coro::make_channel<std::size_t>(executor_threads * 2);

    scope.spawn([ch = file_chan->producer(),
                 files_ptr]() mutable -> coro::CoroTask<void> {
        auto guard = ch.guard();
        for (std::size_t fi = 0; fi < files_ptr->size(); ++fi) {
            const auto send_ok = co_await ch.send(fi);
            if (!send_ok) {
                co_return;
            }
        }
        co_return;
    });

    for (std::size_t w = 0; w < executor_threads; ++w) {
        scope.spawn([ch = file_chan->consumer(), files_ptr, index_dir_ptr,
                     needs_hash_resolution, json_output, top_n, qp, fn, fc, gb,
                     ad, am, om, jr, failure]() -> coro::CoroTask<void> {
            for (;;) {
                if (failure->failed.load(std::memory_order_acquire)) break;
                auto fi_opt = co_await ch.receive();
                if (!fi_opt) break;
                std::size_t fi = *fi_opt;
                dstd::Path file_path = (*files_ptr)[fi];
                auto done = co_await process_file_detailed(
                    std::move(file_path), fi, *index_dir_ptr,
                    needs_hash_resolution, json_output, top_n, qp, fn, fc, gb,
                    ad, am, om, jr);
                if (!done) {
                    failure->set(done.error().format());
                    break;
                }
            }
            co_return;
        });
    }
}

static void print_text_query_output(const TraceStatistics& stats,
                                    const StatisticsQueryOutput& output) {
    std::printf("========================================\n");
    std::printf("File: %s\n", stats.file_path.c_str());
    std::printf("========================================\n");
    std::printf("  Chunks: %llu\n", (unsigned long long)stats.chunk_count);
    std::printf("  Events Scanned: %llu\n",
                (unsigned long long)output.total_events);

    switch (
        output.query_type_name == "categories" ? StatisticsQueryType::Categories
        : output.query_type_name == "names"    ? StatisticsQueryType::Names
        : output.query_type_name == "pid_tids" ? StatisticsQueryType::PidTids
        : output.query_type_name == "time_range"
            ? StatisticsQueryType::TimeRange
        : output.query_type_name == "duration_stats"
            ? StatisticsQueryType::DurationStats
        : output.query_type_name == "top_n_names"
            ? StatisticsQueryType::TopNNames
        : output.query_type_name == "top_n_categories"
            ? StatisticsQueryType::TopNCategories
            : StatisticsQueryType::Summary) {
        case StatisticsQueryType::Categories:
        case StatisticsQueryType::TopNCategories:
            std::printf("\n  Categories (%zu):\n", output.results.size());
            for (const auto& [name, count] : output.results) {
                std::printf("    %-40s %llu\n", name.c_str(),
                            (unsigned long long)count);
            }
            break;

        case StatisticsQueryType::Names:
        case StatisticsQueryType::TopNNames:
            std::printf("\n  Names (%zu):\n", output.results.size());
            for (const auto& [name, count] : output.results) {
                std::printf("    %-40s %llu\n", name.c_str(),
                            (unsigned long long)count);
            }
            break;

        case StatisticsQueryType::PidTids:
            std::printf("\n  Process/Thread Pairs (%zu):\n",
                        output.results.size());
            for (const auto& [name, count] : output.results) {
                std::printf("    %-40s %llu\n", name.c_str(),
                            (unsigned long long)count);
            }
            break;

        case StatisticsQueryType::TimeRange:
            std::printf("\n  Time Span: %.6f seconds\n",
                        output.time_span_seconds);
            std::printf("  Min Timestamp: %llu us\n",
                        (unsigned long long)output.min_timestamp_us);
            std::printf("  Max Timestamp: %llu us\n",
                        (unsigned long long)output.max_timestamp_us);
            break;

        case StatisticsQueryType::DurationStats:
            std::printf("\n  Duration (all events):\n");
            std::printf("    Count: %llu   Mean: %.1f us   Stddev: %.1f us\n",
                        (unsigned long long)output.duration_count,
                        output.duration_mean_us, output.duration_stddev_us);
            std::printf("    Min: %llu us   Max: %llu us\n",
                        (unsigned long long)output.duration_min_us,
                        (unsigned long long)output.duration_max_us);
            break;

        case StatisticsQueryType::Summary:
        case StatisticsQueryType::Detailed:
            break;
    }
}

static coro::CoroTask<dstd::Result<dstd::Vector<dstd::Path>>> collect_files(
    coro::Scope& ctx, dstd::Vector<dstd::Path> cli_files,
    dstd::Path directory) {
    if (!directory.empty()) {
        if (!common::input_exists(directory)) {
            DFTRACER_UTILS_LOG_ERROR("Directory does not exist: {}", directory);
            co_return dstd::Vector<dstd::Path>{};
        }

        auto scanned =
            co_await dftracer::utils::cli::scan_directory_trace_files(
                ctx, directory, /*recursive=*/true);
        if (!scanned) co_return dstd::Unexpected<dstd::Error>(scanned.error());
        if (scanned->empty()) {
            DFTRACER_UTILS_LOG_ERROR("No trace files found in: {}", directory);
        }
        co_return std::move(*scanned);
    }

    if (cli_files.empty()) {
        DFTRACER_UTILS_LOG_ERROR(
            "{}", "No files or directory specified. Use --help for usage.");
    }
    co_return cli_files;
}

static dstd::Result<dstd::UniquePtr<IndexedRootSnapshot>>
load_index_root_snapshot_impl(dstd::PathView index_path) {
    auto snapshot = dstd::make_unique<IndexedRootSnapshot>();
    auto opened =
        dftracer::utils::trace::index::plan::open_snapshot(index_path);
    if (!opened) return opened.error();
    const auto& index_snapshot = *opened;
    auto listed = index_snapshot.files();
    if (!listed) return listed.error();
    const auto& registry = *listed;

    snapshot->logical_files.reserve(registry.size());
    snapshot->partition.indexed_entries.reserve(registry.size());

    std::size_t file_index = 0;
    for (const auto& file : registry) {
        dstd::String logical_path(file.path());
        const bool has_summary =
            dftracer::utils::trace::index::extension_current(
                index_snapshot, file, IndexExtension::Stats);
        snapshot->logical_files.push_back(logical_path);
        if (!has_summary) {
            append_failed_stats_result(
                snapshot->partition.precomputed_failures, file_index,
                logical_path,
                "File registry entry exists but no file summary data was "
                "found in the shared index");
        } else {
            snapshot->partition.indexed_entries.push_back(
                ResolvedFile{file_index, dstd::Path(logical_path), {}});
        }
        ++file_index;
    }
    snapshot->partition.resolver_result.index_path = dstd::Path(index_path);
    return snapshot;
}

static coro::CoroTask<dstd::Result<dstd::UniquePtr<IndexedRootSnapshot>>>
load_index_root_snapshot(dstd::Path index_path) {
    co_return load_index_root_snapshot_impl(index_path);
}

static IndexPartition build_partition(ResolverResult result) {
    IndexPartition partition;
    partition.files_needing_index = std::move(result.needs_checkpoint);
    partition.indexed_entries = std::move(result.cached);
    partition.resolver_result = std::move(result);

    // Files that have checkpoints but no bloom get empty stats
    for (const auto& entry : partition.resolver_result.needs_bloom) {
        append_empty_indexed_stats_result(partition.precomputed_successes,
                                          entry.file_index, entry.file_path,
                                          partition.resolver_result.index_path);
    }

    return partition;
}

static coro::CoroTask<dstd::Result<IndexPartition>> resolve_index_state(
    dstd::Vector<dstd::Path> files, dstd::Path index_dir,
    StatisticsQueryType report_type) {
    Resolver resolver;
    ResolverInput input;
    input.files = std::move(files);
    input.index_dir = std::move(index_dir);
    input.require_bloom = report_type == StatisticsQueryType::Detailed;
    auto resolving = resolver(input);
    auto result = co_await coro::or_fail(std::move(resolving));
    co_return build_partition(std::move(result));
}

static coro::CoroTask<
    dftracer::utils::trace::index::build::IndexBuildBatchResult>
run_batch_build(
    dstd::SharedPtr<dftracer::utils::trace::index::build::IndexBuildBatchConfig>
        config) {
    co_return co_await dftracer::utils::trace::index::build::BatchBuilder::
        process(std::move(config));
}

static coro::CoroTask<dstd::Result<void>> auto_index_files(
    IndexPartition& partition, dstd::Path index_dir,
    std::size_t checkpoint_size, std::size_t executor_threads) {
    auto index_path = trace::internal::determine_index_path(
        partition.files_needing_index.front().file_path, index_dir);
    dftracer::utils::trace::index::release_root(index_path);

    std::printf("Auto-building index for %zu file(s)...\n",
                partition.files_needing_index.size());

    {
        auto batch_config = dstd::make_shared<
            dftracer::utils::trace::index::build::IndexBuildBatchConfig>();
        batch_config->file_paths.reserve(partition.files_needing_index.size());
        for (const auto& item : partition.files_needing_index) {
            batch_config->file_paths.push_back(item.file_path);
        }
        batch_config->index_dir = index_dir;
        batch_config->checkpoint_size = checkpoint_size;
        batch_config->parallelism = executor_threads;

        auto batch_result = co_await run_batch_build(std::move(batch_config));

        DFTRACER_UTILS_LOG_INFO(
            "Shared root auto-index metrics: root={} files={} enqueued={} "
            "parsed={} written={} parse={:.2f}ms writer_db={:.2f}ms",
            index_path, partition.files_needing_index.size(),
            batch_result.metrics.files_enqueued,
            batch_result.metrics.files_parsed,
            batch_result.metrics.files_written,
            ns_to_ms(batch_result.metrics.parse_ns),
            ns_to_ms(batch_result.metrics.write_ns));

        for (const auto& result : batch_result.results) {
            if (!result.success && !result.error_message.empty()) {
                DFTRACER_UTILS_LOG_ERROR("Auto-indexing failed for {}: {}",
                                         result.file_path,
                                         result.error_message);
            }
        }

        std::printf("Auto-indexing complete: %zu indexed, %zu failed\n",
                    batch_result.indexed, batch_result.failed);
    }

    // Re-resolve newly indexed files
    dstd::Vector<dstd::Path> newly_indexed;
    newly_indexed.reserve(partition.files_needing_index.size());
    for (const auto& item : partition.files_needing_index) {
        newly_indexed.push_back(item.file_path);
    }

    Resolver resolver;
    ResolverInput refresh_input;
    refresh_input.files = std::move(newly_indexed);
    refresh_input.index_dir = index_dir;
    refresh_input.require_checkpoints = true;

    auto refreshing = resolver(refresh_input);
    auto refresh_result = co_await coro::or_fail(std::move(refreshing));

    // Add successfully indexed files
    dstd::Optional<dftracer::utils::trace::index::Snapshot> refreshed;
    if (!refresh_result.cached.empty()) {
        auto reopened = dftracer::utils::trace::index::plan::open_snapshot(
            refresh_result.index_path);
        if (!reopened) co_return reopened.error();
        refreshed.emplace(std::move(*reopened));
    }
    for (auto& entry : refresh_result.cached) {
        const auto file =
            refreshed->file(fileio::get_logical_path(entry.file_path));
        const bool has_bloom =
            file && dftracer::utils::trace::index::extension_current(
                        *refreshed, *file, IndexExtension::Stats);
        if (has_bloom) {
            partition.indexed_entries.push_back(std::move(entry));
        } else {
            append_empty_indexed_stats_result(partition.precomputed_successes,
                                              entry.file_index, entry.file_path,
                                              refresh_result.index_path);
        }
    }

    // Handle files that still need checkpoints (failed to index)
    for (const auto& item : refresh_result.needs_checkpoint) {
        append_failed_stats_result(
            partition.precomputed_failures, item.file_index, item.file_path,
            "Auto-index completed but no readable file summary "
            "data was found in the shared index");
    }

    // Update resolver result
    partition.resolver_result.index_path = refresh_result.index_path;

    co_return dstd::Result<void>();
}

static coro::CoroTask<int> run_detailed_stats(
    const StatsConfig* config_ptr, const dstd::Vector<dstd::Path>* files_ptr) {
    auto start_time = dstd::steady_now();

    bool needs_hash_resolution = false;
    for (const auto& dim : config_ptr->group_by) {
        if (dim == "fhash" || dim == "hhash") {
            needs_hash_resolution = true;
            break;
        }
    }

    auto aggregate_detailed = dstd::make_unique<DetailedStatistics>();
    std::mutex aggregate_mutex;
    std::mutex output_mutex;
    DetailedFailure failure;
    auto json_results = dstd::make_unique<
        dstd::Vector<dstd::Pair<std::size_t, dstd::String>>>();

    auto* filter_names_ptr = &config_ptr->filter_names;
    auto* filter_cats_ptr = &config_ptr->filter_cats;
    auto* group_by_ptr = &config_ptr->group_by;
    auto* aggregate_detailed_ptr = aggregate_detailed.get();
    auto* aggregate_mutex_ptr = &aggregate_mutex;
    auto* output_mutex_ptr = &output_mutex;
    auto* json_results_ptr = json_results.get();
    auto* query_ptr = config_ptr->query ? &*config_ptr->query : nullptr;
    const auto* index_dir_for_detailed_ptr = &config_ptr->index_dir;
    std::size_t executor_threads_for_detailed = config_ptr->executor_threads;
    bool needs_hash_resolution_for_detailed = needs_hash_resolution;
    bool json_output_for_detailed = config_ptr->json_output;
    std::size_t top_n_for_detailed = config_ptr->top_n;

    auto detailed_scope =
        [files_ptr, executor_threads_for_detailed, index_dir_for_detailed_ptr,
         needs_hash_resolution_for_detailed, json_output_for_detailed,
         top_n_for_detailed, query_ptr, filter_names_ptr, filter_cats_ptr,
         group_by_ptr, aggregate_detailed_ptr, aggregate_mutex_ptr,
         output_mutex_ptr, json_results_ptr,
         failure_ptr = &failure](coro::Scope& scope) -> coro::CoroTask<void> {
        run_detailed_query_workers(
            scope, files_ptr, executor_threads_for_detailed,
            index_dir_for_detailed_ptr, needs_hash_resolution_for_detailed,
            json_output_for_detailed, top_n_for_detailed, query_ptr,
            filter_names_ptr, filter_cats_ptr, group_by_ptr,
            aggregate_detailed_ptr, aggregate_mutex_ptr, output_mutex_ptr,
            json_results_ptr, failure_ptr);
        co_return;
    };
    co_await coro::with_scope(detailed_scope);
    if (failure.failed.load(std::memory_order_acquire)) {
        DFTRACER_UTILS_LOG_ERROR("Error: {}", failure.message);
        co_return 1;
    }

    auto end_time = dstd::steady_now();
    std::chrono::duration<double, std::milli> duration = end_time - start_time;

    if (config_ptr->json_output) {
        std::printf("[\n");
        std::sort(
            json_results->begin(), json_results->end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
        for (std::size_t i = 0; i < json_results->size(); ++i) {
            std::printf("%s%s", (*json_results)[i].second.c_str(),
                        i + 1 < json_results->size() ? ",\n" : "\n");
        }
        std::printf("]\n");
    } else {
        std::printf("==========================================\n");
        std::printf("Consolidated Detailed (%zu files)\n", files_ptr->size());
        std::printf("==========================================\n");
        dstd::HashMap<dstd::String, dstd::String> no_resolutions;
        print_text_detailed(config_ptr->directory, *aggregate_detailed,
                            aggregate_detailed->chunks_scanned +
                                aggregate_detailed->chunks_skipped,
                            config_ptr->top_n, no_resolutions);
        std::printf("  Processing Time: %.2f ms\n", duration.count());
        std::printf("==========================================\n");
    }

    co_return 0;
}

// One file's statistics from the per-file rows the index build wrote. The
// duration sketch and histogram stay empty, as on the View path. Nullopt when
// a row the report needs is missing or not current.
static dstd::Result<dstd::Optional<ChunkStatistics>> file_rows_to_statistics(
    const dftracer::utils::trace::index::Snapshot& snapshot,
    const dftracer::utils::trace::index::FileRef& file,
    const MergedStatisticsResult* scalar,
    dstd::StringViewMap<std::uint64_t>* pid_tids, bool cats, bool names) {
    if (!scalar || scalar->chunk_count == 0)
        return dstd::Optional<ChunkStatistics>();
    if ((cats || names) && !dftracer::utils::trace::index::extension_current(
                               snapshot, file, IndexExtension::Counts))
        return dstd::Optional<ChunkStatistics>();

    ChunkStatistics cs;
    const auto& row = scalar->stats;
    cs.total_events = row.total_events;
    cs.min_timestamp_us = row.min_timestamp_us;
    cs.min_nonzero_timestamp_us = row.min_nonzero_timestamp_us;
    cs.max_timestamp_us = row.max_timestamp_us;
    cs.duration_count = row.duration_count;
    cs.duration_sum_us = row.duration_sum_us;
    cs.duration_min_us = row.duration_min_us;
    cs.duration_max_us = row.duration_max_us;
    cs.duration_m2 = row.duration_m2;
    if (cats) {
        // Categories are reported in lower case, as the View path groups them.
        dstd::StringViewMap<std::uint64_t> raw;
        auto added = add_path_counts(snapshot, file, "cat", raw);
        if (!added) return added.error();
        for (const auto& [cat, count] : raw) {
            dstd::String lower(cat);
            ::dftracer::utils::common::detail::lower_ascii(lower);
            cs.category_counts[lower] += count;
        }
    }
    if (names) {
        auto added = add_path_counts(snapshot, file, "name", cs.name_counts);
        if (!added) return added.error();
    }
    if (pid_tids) cs.pid_tid_counts = std::move(*pid_tids);
    return dstd::Optional<ChunkStatistics>(std::move(cs));
}

static views::ViewFile view_file(dstd::Path file, dstd::Path index) {
    views::ViewFile out;
    out.file_path = std::move(file);
    out.index_path = std::move(index);
    return out;
}

static coro::CoroTask<dstd::Result<void>> index_group_body(
    const dstd::Path* index_path_ptr,
    const dstd::Vector<ResolvedFile>* group_ptr,
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>>* indexed_stats_ptr,
    std::mutex* stats_mutex_ptr, bool needs_per_file_results,
    TraceStatistics* total_ptr, std::mutex* total_mutex_ptr,
    std::atomic<std::size_t>* successful_ptr,
    StatisticsQueryType report_type_for_reader) {
    domains::analysis::statistics::StatNeeds needs;
    needs.names = report_type_for_reader == StatisticsQueryType::Names ||
                  report_type_for_reader == StatisticsQueryType::TopNNames;
    needs.pid_tids = report_type_for_reader == StatisticsQueryType::Summary ||
                     report_type_for_reader == StatisticsQueryType::PidTids;
    const bool needs_cats =
        report_type_for_reader == StatisticsQueryType::Summary ||
        report_type_for_reader == StatisticsQueryType::Categories ||
        report_type_for_reader == StatisticsQueryType::TopNCategories;

    // Files whose per-file rows answer the report are read here with no
    // fold and no write. The rest go through the View path below.
    // Release the ReadOnly index handle before materialize(), which opens
    // the same index ReadWrite to persist.
    dstd::HashMap<std::size_t, std::uint64_t> chunk_count_map;
    ChunkStatistics fast_total;
    std::uint64_t fast_chunks = 0;
    std::size_t fast_files = 0;
    dstd::Vector<const ResolvedFile*> slow_files;
    {
        auto opened =
            dftracer::utils::trace::index::plan::open_snapshot(*index_path_ptr);
        if (!opened) co_return opened.error();
        const auto& snapshot = *opened;
        for (const auto& rf : *group_ptr) {
            const auto file =
                snapshot.file(fileio::get_logical_path(rf.file_path));
            if (!file) {
                slow_files.push_back(&rf);
                continue;
            }
            auto scalar_result =
                dftracer::utils::trace::index::scalar_stats(snapshot, *file);
            if (!scalar_result) co_return scalar_result.error();
            auto& scalar = *scalar_result;
            if (scalar) chunk_count_map[rf.file_index] = scalar->chunk_count;
            dstd::Optional<dstd::StringViewMap<std::uint64_t>> pid_tids;
            if (needs.pid_tids) {
                auto counts_result =
                    dftracer::utils::trace::index::pid_tid_counts(snapshot,
                                                                  *file);
                if (!counts_result) co_return counts_result.error();
                auto& counts = *counts_result;
                if (!counts) {
                    slow_files.push_back(&rf);
                    continue;
                }
                pid_tids = std::move(*counts);
            }
            auto cs_result = file_rows_to_statistics(
                snapshot, *file, scalar ? &*scalar : nullptr,
                pid_tids ? &*pid_tids : nullptr, needs_cats, needs.names);
            if (!cs_result) co_return cs_result.error();
            auto& cs = *cs_result;
            if (!cs) {
                slow_files.push_back(&rf);
                continue;
            }
            if (needs_per_file_results) {
                TraceStatistics stats;
                stats.file_path = rf.file_path;
                stats.index_path = *index_path_ptr;
                stats.chunk_count = scalar->chunk_count;
                stats.merged = std::move(*cs);
                stats.success = true;
                std::lock_guard<std::mutex> lock(*stats_mutex_ptr);
                indexed_stats_ptr->emplace_back(rf.file_index,
                                                std::move(stats));
            } else {
                fast_total.merge_from(*cs);
                fast_chunks += scalar->chunk_count;
            }
            ++fast_files;
        }
    }
    auto chunk_count_of = [&](std::size_t file_index) -> std::uint64_t {
        auto it = chunk_count_map.find(file_index);
        return (it != chunk_count_map.end()) ? it->second : 0;
    };

    if (!needs_per_file_results && fast_files > 0) {
        std::lock_guard<std::mutex> lock(*total_mutex_ptr);
        total_ptr->merged.merge_from(fast_total);
        total_ptr->chunk_count += fast_chunks;
        successful_ptr->fetch_add(fast_files, std::memory_order_relaxed);
    }
    if (slow_files.empty()) co_return dstd::Result<void>();

    if (!needs_per_file_results) {
        // Whole-group total: one View aggregation over every file at once.
        dstd::Vector<views::ViewFile> view_files;
        view_files.reserve(slow_files.size());
        std::uint64_t total_chunks = 0;
        for (const auto* rf : slow_files) {
            view_files.push_back(view_file(rf->file_path, *index_path_ptr));
            total_chunks += chunk_count_of(rf->file_index);
        }
        auto sv = domains::analysis::statistics::StatsView::from_files(
            std::move(view_files));
        // Persist the rollups once so later runs read them instead of
        // rescanning; idempotent, so a warm index skips to collect.
        auto materializing = sv.materialize(needs);
        co_await coro::or_fail(std::move(materializing));
        auto collecting = sv.collect(needs);
        domains::analysis::statistics::ViewStats vs =
            co_await coro::or_fail(std::move(collecting));
        TraceStatistics stats;
        stats.index_path = *index_path_ptr;
        stats.chunk_count = total_chunks;
        domains::analysis::statistics::fill_chunk_statistics(stats.merged, vs);
        std::lock_guard<std::mutex> lock(*total_mutex_ptr);
        total_ptr->merged.merge_from(stats.merged);
        total_ptr->chunk_count += stats.chunk_count;
        successful_ptr->fetch_add(slow_files.size(), std::memory_order_relaxed);
        co_return dstd::Result<void>();
    }

    for (const auto* rf : slow_files) {
        TraceStatistics stats;
        stats.file_path = rf->file_path;
        stats.index_path = *index_path_ptr;
        stats.chunk_count = chunk_count_of(rf->file_index);
        auto sv = domains::analysis::statistics::StatsView::from_file(
            rf->file_path, *index_path_ptr);
        auto materializing = sv.materialize(needs);
        co_await coro::or_fail(std::move(materializing));
        auto collecting = sv.collect(needs);
        domains::analysis::statistics::ViewStats vs =
            co_await coro::or_fail(std::move(collecting));
        domains::analysis::statistics::fill_chunk_statistics(stats.merged, vs);
        stats.success = true;
        std::lock_guard<std::mutex> lock(*stats_mutex_ptr);
        indexed_stats_ptr->emplace_back(rf->file_index, std::move(stats));
    }
    co_return dstd::Result<void>();
}

static coro::CoroTask<void> process_index_group(
    const dstd::Path* index_path_ptr,
    const dstd::Vector<ResolvedFile>* group_ptr,
    dstd::Vector<dstd::Pair<std::size_t, TraceStatistics>>* indexed_stats_ptr,
    std::mutex* stats_mutex_ptr, bool needs_per_file_results,
    TraceStatistics* total_ptr, std::mutex* total_mutex_ptr,
    std::atomic<std::size_t>* successful_ptr,
    std::atomic<std::size_t>* failed_ptr,
    StatisticsQueryType report_type_for_reader) {
    auto processing = index_group_body(
        index_path_ptr, group_ptr, indexed_stats_ptr, stats_mutex_ptr,
        needs_per_file_results, total_ptr, total_mutex_ptr, successful_ptr,
        report_type_for_reader);
    auto done = co_await std::move(processing);
    if (done) co_return;
    DFTRACER_UTILS_LOG_ERROR("Indexed stats batch failed for {}: {}",
                             index_path_ptr->c_str(), done.error().c_str());
    if (needs_per_file_results) {
        std::lock_guard<std::mutex> lock(*stats_mutex_ptr);
        for (const auto& entry : *group_ptr) {
            TraceStatistics failed_result;
            failed_result.file_path = entry.file_path;
            failed_result.success = false;
            failed_result.error_message = done.error().c_str();
            indexed_stats_ptr->emplace_back(entry.file_index,
                                            std::move(failed_result));
        }
    }
    failed_ptr->fetch_add(group_ptr->size(), std::memory_order_relaxed);
    co_return;
}

static coro::CoroTask<AggregateStatsResult> run_aggregate_stats(
    coro::Scope& /*ctx*/, const StatsConfig* config_ptr,
    dstd::UniquePtr<IndexPartition> partition_ptr) {
    auto& partition = *partition_ptr;
    auto agg = dstd::make_unique<AggregateStatsResult>();
    agg->total.success = true;
    agg->total.file_path = config_ptr->directory;

    const bool needs_per_file_results = config_ptr->json_output;
    std::atomic<std::size_t> successful{0};
    std::atomic<std::size_t> failed{0};

    if (!partition.precomputed_failures.empty()) {
        if (needs_per_file_results) {
            agg->indexed_stats.insert(
                agg->indexed_stats.end(),
                std::make_move_iterator(partition.precomputed_failures.begin()),
                std::make_move_iterator(partition.precomputed_failures.end()));
        }
        failed.fetch_add(partition.precomputed_failures.size(),
                         std::memory_order_relaxed);
    }
    if (!partition.precomputed_successes.empty()) {
        if (needs_per_file_results) {
            agg->indexed_stats.insert(
                agg->indexed_stats.end(),
                std::make_move_iterator(
                    partition.precomputed_successes.begin()),
                std::make_move_iterator(partition.precomputed_successes.end()));
        }
        successful.fetch_add(partition.precomputed_successes.size(),
                             std::memory_order_relaxed);
    }

    std::mutex stats_mutex;
    std::mutex total_mutex;
    common::Timer read_timer("stats_read_path", true, false);

    auto* indexed_stats_ptr = &agg->indexed_stats;
    auto* stats_mutex_ptr = &stats_mutex;
    auto* indexed_entries_ptr = &partition.indexed_entries;
    const auto* index_path_ptr = &partition.resolver_result.index_path;
    auto* total_ptr = &agg->total;
    auto* total_mutex_ptr = &total_mutex;
    auto* successful_ptr = &successful;
    auto* failed_ptr = &failed;
    StatisticsQueryType report_type_for_reader = config_ptr->report_type;

    if (!indexed_entries_ptr->empty()) {
        co_await process_index_group(
            index_path_ptr, indexed_entries_ptr, indexed_stats_ptr,
            stats_mutex_ptr, needs_per_file_results, total_ptr, total_mutex_ptr,
            successful_ptr, failed_ptr, report_type_for_reader);
    }
    read_timer.stop();

    agg->successful_count = successful.load(std::memory_order_relaxed);
    agg->failed_count = failed.load(std::memory_order_relaxed);
    agg->read_elapsed_ns = read_timer.elapsed();
    agg->read_counters = read_timer.counters();
    co_return std::move(*agg);
}

static coro::CoroTask<int> output_aggregate_stats(
    const StatsConfig* config_ptr, const dstd::Vector<dstd::Path>* files_ptr,
    dstd::UniquePtr<AggregateStatsResult> agg, common::Timer overall) {
    dstd::Vector<TraceStatistics> all_stats;
    if (config_ptr->json_output) {
        std::sort(
            agg->indexed_stats.begin(), agg->indexed_stats.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
        all_stats.reserve(agg->indexed_stats.size());
        for (auto& [_, stats] : agg->indexed_stats) {
            all_stats.push_back(std::move(stats));
        }
    }

    double duration_ms = static_cast<double>(overall.elapsed()) / 1e6;

    if (config_ptr->json_output) {
        StatisticsQueryUtility query_util;
        std::printf("[\n");
        for (std::size_t i = 0; i < all_stats.size(); ++i) {
            const auto& stats = all_stats[i];
            if (!stats.success) {
                std::printf("%s%s", stats.to_json().c_str(),
                            i + 1 < all_stats.size() ? ",\n" : "\n");
                continue;
            }
            StatisticsQueryInput qi;
            qi.stats = stats;
            qi.query_type = config_ptr->report_type;
            qi.top_n = config_ptr->top_n;
            auto output = co_await query_util(qi);
            std::printf("%s%s", output.to_json().c_str(),
                        i + 1 < all_stats.size() ? ",\n" : "\n");
        }
        std::printf("]\n");
    } else {
        const auto displayed_files =
            files_ptr->empty() ? agg->successful_count + agg->failed_count
                               : files_ptr->size();
        std::printf("==========================================\n");
        std::printf("Consolidated (%zu files, %zu successful, %zu failed)\n",
                    displayed_files, agg->successful_count, agg->failed_count);
        std::printf("==========================================\n");
        if (config_ptr->report_type == StatisticsQueryType::Summary) {
            auto detailed = to_detailed(agg->total);
            dstd::HashMap<dstd::String, dstd::String> no_resolutions;
            print_text_detailed(agg->total.file_path, detailed,
                                agg->total.chunk_count, config_ptr->top_n,
                                no_resolutions, &agg->total,
                                config_ptr->top_n_pid_tid);
        } else {
            StatisticsQueryUtility query_util;
            StatisticsQueryInput qi;
            qi.stats = agg->total;
            qi.query_type = config_ptr->report_type;
            qi.top_n = config_ptr->top_n;
            auto output = co_await query_util(qi);
            print_text_query_output(agg->total, output);
        }
        DFTRACER_UTILS_LOG_INFO(
            "Stats read metrics: report={} elapsed={:.2f}ms",
            static_cast<int>(config_ptr->report_type),
            static_cast<double>(agg->read_elapsed_ns) / 1'000'000.0);
        std::printf("  Processing Time: %.2f ms\n", duration_ms);
        std::printf("==========================================\n");
    }

    co_return 0;
}

static coro::CoroTask<dstd::Result<int>> run_stats(coro::Scope& ctx,
                                                   const StatsArgParse* args) {
    StatsConfig config;
    if (!args->to_config(config)) {
        co_return 1;
    }

    common::Timer stages_storage("dftracer_stats");
    common::Timer* stages =
        args->runtime_args.time_profiling ? &stages_storage : nullptr;
    common::Timer overall(true);

    dstd::Vector<dstd::Path> files;
    IndexPartition partition;
    bool used_index_source_of_truth = false;

    {
        common::ScopedTimer _t(stages, "collect_and_classify");
        if (!config.no_auto_index) {
            common::ScopedTimer ef(stages, "ensure_index_fresh");
            dstd::Path index_dir_arg = config.index_dir;
            if (!config.directory.empty()) {
                dstd::Path directory_arg = config.directory;
                auto freshening = ensure_index_fresh(
                    std::move(directory_arg), {}, std::move(index_dir_arg));
                co_await coro::or_fail(std::move(freshening));
            } else {
                dstd::Vector<dstd::Path> to_check = config.files;
                auto freshening = ensure_indexes_fresh(
                    {}, std::move(to_check), std::move(index_dir_arg));
                co_await coro::or_fail(std::move(freshening));
            }
        }
        if (!config.directory.empty() &&
            config.report_type != StatisticsQueryType::Detailed) {
            auto trusted_index_path = trace::internal::determine_index_path(
                config.directory, config.index_dir);
            auto trusted_exists = dstd::fs::exists(
                dftracer::utils::trace::index::store_dir(trusted_index_path));
            if (!trusted_exists.has_value()) co_return trusted_exists.error();
            const bool trusted_index_exists = *trusted_exists;
            DFTRACER_UTILS_LOG_DEBUG(
                "Stats direct-index decision: directory={} index_path={} "
                "exists={} json={} report={}",
                config.directory, trusted_index_path,
                trusted_index_exists ? 1 : 0, config.json_output ? 1 : 0,
                static_cast<int>(config.report_type));
            if (trusted_index_exists) {
                common::ScopedTimer ls(stages, "load_index_snapshot");
                auto loading = load_index_root_snapshot(trusted_index_path);
                auto snapshot = co_await coro::or_fail(std::move(loading));
                for (const auto& logical : snapshot->logical_files)
                    files.emplace_back(logical);
                partition = std::move(snapshot->partition);
                used_index_source_of_truth = true;
            }
        }

        if (!used_index_source_of_truth) {
            {
                common::ScopedTimer cf(stages, "collect_files");
                auto collected =
                    co_await collect_files(ctx, config.files, config.directory);
                if (!collected)
                    co_return dftracer::utils::cli::report_error(
                        collected.error());
                files = std::move(*collected);
            }
            if (files.empty()) {
                co_return 1;
            }
            {
                common::ScopedTimer ri(stages, "resolve_index_state");
                dstd::Vector<dstd::Path> to_resolve = files;
                dstd::Path index_dir_arg = config.index_dir;
                auto resolving = resolve_index_state(std::move(to_resolve),
                                                     std::move(index_dir_arg),
                                                     config.report_type);
                partition = co_await coro::or_fail(std::move(resolving));
            }
        }
    }

    if (!partition.files_needing_index.empty()) {
        if (config.no_auto_index) {
            DFTRACER_UTILS_LOG_ERROR(
                "Missing index for {} file(s) and --no-auto-index is set. Run "
                "dftracer_index first.",
                partition.files_needing_index.size());
            for (const auto& f : partition.files_needing_index) {
                std::fprintf(stderr, "  Missing index: %s\n",
                             f.file_path.c_str());
            }
            co_return 1;
        }
        common::ScopedTimer ai(stages, "auto_index_files");
        auto indexing =
            auto_index_files(partition, config.index_dir,
                             config.checkpoint_size, config.executor_threads);
        co_await coro::or_fail(std::move(indexing));
    }

    if (config.report_type == StatisticsQueryType::Detailed) {
        if (stages) stages->print_stages();
        co_return co_await run_detailed_stats(&config, &files);
    }

    dstd::UniquePtr<AggregateStatsResult> agg_ptr;
    {
        common::ScopedTimer ag(stages, "aggregate_stats");
        auto agg_val = co_await run_aggregate_stats(
            ctx, &config,
            dstd::make_unique<IndexPartition>(std::move(partition)));
        agg_ptr = dstd::make_unique<AggregateStatsResult>(std::move(agg_val));
    }

    if (stages) stages->print_stages();
    co_return co_await output_aggregate_stats(&config, &files,
                                              std::move(agg_ptr), overall);
}

int main(int argc, char** argv) {
    return dftracer::utils::cli::cli_main<StatsArgParse>(
        argc, argv, "dftracer_stats",
        "Display statistics for DFTracer trace files from pre-built "
        ".dftindex databases. Auto-builds indexes if missing. "
        "Zero-cost reads from index metadata, no decompression.",
        [](StatsArgParse& args) {
            return dftracer::utils::cli::exit_code_of(
                dftracer::utils::cli::run_on_pool(
                    "DFTracer Stats Main", args.runtime_args,
                    [&args](
                        coro::Scope& ctx) -> coro::CoroTask<dstd::Result<int>> {
                        co_return co_await run_stats(ctx, &args);
                    }));
        });
}
