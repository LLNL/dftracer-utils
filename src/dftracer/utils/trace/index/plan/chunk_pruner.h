// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_PLAN_CHUNK_PRUNER_H
#define DFTRACER_UTILS_TRACE_INDEX_PLAN_CHUNK_PRUNER_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/plan/condition.h>

#include <cstdint>

namespace dftracer::utils::trace::index {
class Snapshot;
struct RecordSchema;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::plan {

using duql::Query;

/// Input for chunk pruning: index path, file path, query, optional snapshot.
///
/// If `snapshot` is non-null the utility reads through it instead of opening
/// the index at `index_path` and taking its own. The caller keeps it alive for
/// the whole query, so many files pruned against one index share one.
struct ChunkPrunerInput {
    dstd::Path index_path;  ///< Path to the `.dftindex` store.
    dstd::Path file_path;   ///< Path to trace file.
    Query query;            ///< Query to evaluate for pruning.
    const trace::index::Snapshot* snapshot = nullptr;  ///< Borrowed.
    /// Borrowed; the schema the index of the file is made with. Null reads it
    /// from the index.
    const trace::index::RecordSchema* schema = nullptr;
    /// The query compares the values as the records write them, not as the
    /// types that the schema declares.
    bool reads_raw = false;
    /// The query looks a bare name up under args too, whatever the schema says.
    bool reads_args = false;
};

/// Result of chunk pruning.
struct ChunkPrunerOutput {
    bool file_may_match = false;          ///< True if any chunk may match.
    dstd::Vector<std::uint64_t>
        candidate_checkpoints;            ///< Matching chunk indices.
    std::uint64_t total_checkpoints = 0;  ///< Total chunks in file.
    bool success = false;  ///< True if pruning completed without error.
};

/// Input for pruning many files that share one `.dftindex` store with one
/// snapshot.
struct ChunkPrunerBatchItem {
    dstd::Path file_path;
    Query query;
};

struct ChunkPrunerBatchInput {
    dstd::Path index_path;
    dstd::Vector<ChunkPrunerBatchItem> items;
    const trace::index::Snapshot* snapshot = nullptr;  ///< Borrowed, as above.
};

struct ChunkPrunerBatchOutput {
    dstd::Vector<ChunkPrunerOutput> outputs;  ///< Parallel to items[].
};

/// Why a query reads the chunks it reads in one file.
struct ChunkExplanation {
    struct ByExtension {
        /// Such as "zonemap", or a plugin extension's registered name.
        dstd::String name;
        /// This extension alone proves no event of the file matches.
        bool file_ruled_out = false;
        /// Chunks this extension alone rules out, ascending.
        dstd::Vector<std::uint64_t> removed;
    };
    /// The file is registered in the index.
    bool indexed = false;
    bool file_may_match = true;
    std::uint64_t total_chunks = 0;
    /// Chunks the query reads, ascending; the same chunks @ref ChunkPruner
    /// returns.
    dstd::Vector<std::uint64_t> read;
    /// One entry per pruning extension current for the file.
    dstd::Vector<ByExtension> by_extension;
    /// What each summary kind skips on each path the query filters: the
    /// summary alone, judging only the leaves on that path.
    dstd::Vector<SummarySkip> by_summary;
};

/// Explains the pruning of `file_path` for `query`. An error when the index
/// cannot be read or holds corrupt evidence, as @ref ChunkPruner returns one.
dstd::Result<ChunkExplanation> explain_file_chunks(
    const trace::index::Snapshot& snapshot, dstd::PathView file_path,
    const Query& query);

/// Chunk pruner over the index's pruning kinds (bloom, postings, counts,
/// zonemap). Walks the Query AST (AND intersects, OR unions, NOT keeps the
/// chunks where not every record is proven to match).
class ChunkPruner {
   public:
    /// An error when the index cannot be opened or read, or holds corrupt
    /// evidence, or `query` compares `ts` with a string that is no integer.
    coro::CoroTask<dstd::Result<ChunkPrunerOutput>> operator()(
        const ChunkPrunerInput& input);

    /// Prune many files against the same index with one snapshot.
    dstd::Result<ChunkPrunerBatchOutput> process_batch(
        const ChunkPrunerBatchInput& input);
};

}  // namespace dftracer::utils::trace::index::plan

#endif
