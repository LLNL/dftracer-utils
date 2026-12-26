// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_BATCH_BUILDER_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_BATCH_BUILDER_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_drain.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd {
class StringIntern;
}  // namespace dftracer::utils::dstd

namespace dftracer::utils::trace::index::schemas::dft::agg {
struct AggregationConfig;
class AggregationFold;
}  // namespace dftracer::utils::trace::index::schemas::dft::agg

namespace dftracer::utils::trace::index::gzip {
struct GzipMember;
}  // namespace dftracer::utils::trace::index::gzip

namespace dftracer::utils::trace::index::build {

/// Bytes of memory, reserved capacity included, a sink holds before its worker
/// commits it. Every worker holds one, so a large value costs memory per
/// thread.
inline constexpr std::size_t MAX_SINK_BYTES = std::size_t{4} << 20;

/// The limit a build applies. Tests lower it to make small inputs commit.
inline std::atomic<std::size_t> g_max_sink_bytes{MAX_SINK_BYTES};

#if DFTRACER_UTILS_TEST_PROBES
/// Called on the worker of a file that is parsed, before it is written. For
/// tests.
inline std::atomic<void (*)()> g_before_write_probe{nullptr};
#endif

/// Returns the start of each block of consecutive files, then the end. There
/// are about `workers` blocks of equal cost (equal file counts when `costs` is
/// empty).
dstd::Vector<std::size_t> cut_blocks(std::size_t files,
                                     dstd::Span<const std::uint64_t> costs,
                                     std::size_t workers);

inline constexpr std::array<dstd::StringView, 7> DEFAULT_BLOOM_DIMENSIONS = {
    "name", "cat", "pid", "tid", "hhash", "fhash", "shash",
};

struct IndexBuildResult {
    dstd::Path file_path;
    dstd::Path index_path;
    bool success = false;
    bool was_skipped = false;
    bool index_created = false;
    std::size_t events_processed = 0;
    std::size_t chunks_processed = 0;
    std::size_t total_lines = 0;
    /// Lines left out of the index because they could not be read in full.
    std::size_t dropped_lines = 0;
    /// Failed on new members that were not whole. A build with walk_members
    /// finds the part that is.
    bool needs_member_walk = false;
    /// Added new members to the index of the file, without a full rebuild.
    bool was_appended = false;
    dstd::String error_message;
    /// Set when the whole index failed, so each file of its root did.
    dstd::Optional<dstd::Error> index_error;
};

struct IndexBuildBatchConfig {
    dstd::Vector<dstd::Path> file_paths;
    dstd::Path index_dir;
    std::size_t checkpoint_size =
        common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;
    std::size_t parallelism = 1;
    bool force_rebuild = false;
    /// Build the bloom/stats/dimension tier. Off skips the bloom tier, which is
    /// the biggest per-event cost; only the raw-trace query path reads it, so
    /// an aggregation-only index (dfanalyzer) does not need it.
    bool build_bloom = true;
    trace::index::build::ChunkIndexerConfig bloom_config;
    dstd::Vector<dstd::String> bloom_dimensions;
    /// Write only the tier extensions of bloom_config.extensions (none when
    /// build_bloom is off) and, when agg_fold_factory is set, the aggregation
    /// tier, for files whose members are current; members, the file record
    /// and hash tables are left as they are.
    bool tier_only = false;
    /// A new file is indexed up to its last whole gzip member, CRC checked,
    /// with nothing recovered from a cut tail. The file's recorded size is that
    /// end, so the next build goes on from it.
    bool whole_members = false;
    /// Find new members by inflating each one first, see find_new_members_end.
    bool walk_members = false;
    /// Bytes the build may hold at once: 0 resolves through
    /// memory::resolve_spill_budget, memory::NO_SPILL_BUDGET leaves the build
    /// unbounded.
    std::uint64_t memory_budget = 0;
    /// RecordSchema id every file is decoded with; empty detects each file's.
    dstd::String schema;

    /// Factory for the aggregation-tier fold, created once per file with the
    /// fused-scan intern that produced its events. When set, the batch build
    /// steps an AggregationFold in the same single parse as bloom/dict and its
    /// per-file out-of-band outputs land in
    /// IndexBuildBatchResult::agg_outputs.
    using AggFoldFactory = dstd::Function<
        dstd::UniquePtr<trace::index::schemas::dft::agg::AggregationFold>(
            dftracer::utils::dstd::StringIntern& build_intern)>;
    AggFoldFactory agg_fold_factory;

    /// Optional callback with (files_done, total_files) as files finish
    /// parsing. Called from worker threads (throttled); must be thread-safe.
    using ProgressFn =
        dstd::Function<void(std::size_t done, std::size_t total)>;
    ProgressFn progress;

    /// If non-empty, parallel to `file_paths`: an open read-only descriptor of
    /// each file, used instead of opening it. The build takes each one out of
    /// this vector and closes it once the file is parsed. A null entry opens
    /// the file as usual.
    dstd::Vector<dstd::SharedPtr<dstd::File>> input_fds;

    /// If non-empty, parallel to `file_paths`: the relative work of each file,
    /// such as its size in bytes. Runs of consecutive files are cut to equal
    /// work. Empty cuts them to equal file counts.
    dstd::Vector<std::uint64_t> file_costs;
};

struct IndexBuildBatchMetrics {
    std::uint64_t parse_ns = 0;
    std::uint64_t write_ns = 0;
    std::uint64_t schema_ns = 0;
    std::size_t files_enqueued = 0;
    std::size_t files_parsed = 0;
    std::size_t files_written = 0;
    /// Most files parsed at the same time under the memory budget.
    std::size_t max_files_in_flight = 0;
    /// Files whose build state passed their share and spilled to disk.
    std::size_t files_spilled = 0;
    std::size_t max_spill_runs = 0;
};

struct IndexBuildBatchResult {
    dstd::Vector<IndexBuildResult> results;
    std::size_t indexed = 0;
    std::size_t skipped = 0;
    std::size_t failed = 0;
    std::uint64_t total_events = 0;
    IndexBuildBatchMetrics metrics;

    /// Per-file out-of-band outputs (time bounds) for agg_fold_factory. Drained
    /// via aggregators::merge_aggregation_folds.
    dstd::Vector<trace::index::schemas::dft::agg::AggFoldOutput> agg_outputs;
};

class BatchBuilder {
   public:
    /// Builds the index of each root and, with @p aggregation, its aggregation
    /// tier. A root whose index fails does not stop the others: each of its
    /// files is a failure with IndexBuildResult::index_error.
    static coro::CoroTask<IndexBuildBatchResult> process(
        dstd::SharedPtr<IndexBuildBatchConfig> config,
        const schemas::dft::agg::AggregationConfig* aggregation = nullptr);
};

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_BATCH_BUILDER_H
