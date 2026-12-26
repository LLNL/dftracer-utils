// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_AGG_QUERY_H
#define DFTRACER_UTILS_TRACE_AGG_QUERY_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>

#include <cstddef>
#include <cstdint>

// A query over the chunk partials of the aggregation tier. It yields one
// AggPartial row per group key. A chunk is the lines that END in its gzip
// member, as in the index fold, so a member cut inside a line neither doubles
// nor drops that line.

namespace dftracer::utils::trace::index {
class Snapshot;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace {

struct AggQuerySource {
    /// The index store of the files.
    dstd::Path index_path;
    /// Trace paths as the index was built from them.
    dstd::Vector<dstd::Path> files;
    /// The params hash the files of this index were built with. Unset takes
    /// the hash of the index's stored config when that config covers the
    /// query's config, else config.params_hash().
    dstd::Optional<std::uint64_t> params_hash;
    /// Read in place of a new snapshot of `index_path`, so the query sees the
    /// index its caller checked.
    dstd::SharedPtr<const trace::index::Snapshot> snapshot;
};

dstd::Vector<AggQuerySource> make_agg_sources(
    dstd::Span<const dstd::Path> files, dstd::PathView index_dir);

/// The parts of a row that a query keeps. A part left out reads as absent and
/// is not decoded from a stored partial or carried through the merges.
struct AggKeep {
    bool pids = true;
    bool tids = true;
    bool files = true;
    bool pid_tids = true;
    bool pid_files = true;
    bool pid_spans = true;
    bool offset = true;  ///< the offset stat and its quantile store
};

struct AggQuery {
    dstd::Vector<AggQuerySource> sources;

    /// The config the indexes were built with. Its params hash decides
    /// whether a file's partials are usable and its time_interval_us is the
    /// span of a pre-aggregated counter.
    trace::index::schemas::dft::agg::AggregationConfig config;

    bool by_pid = false;
    bool by_tid = false;
    bool by_file = false;
    /// Every group key of the caller is a file key, so by_file rows do not
    /// need the category, name or host of the events. Without a filter, a
    /// category, name or host set, or another group key, the rows then come
    /// from the per-file partials and need no trace.
    bool only_file_keys = false;
    /// Groups by the hhash text of the events. A partial keeps one host.
    bool by_host = false;
    /// Splits events (ph other than C), profiles (counters of a category
    /// other than sys) and the pre-aggregated sys counters into separate rows.
    bool by_kind = false;
    /// Groups by the values of the build's extra group keys, which
    /// config.extra_group_keys names in the order the build had them.
    bool by_extra = false;

    /// 0 for no windows, else the window length. With config.use_relative_time
    /// windows start at multiples of it from config.reference_timestamp.
    std::uint64_t window_us = 0;

    /// Empty keeps all. Categories compare lower-cased.
    dstd::Vector<dstd::String> categories;
    dstd::Vector<dstd::String> names;
    dstd::Vector<std::uint64_t> pids;
    /// The hhash texts to keep. Empty keeps all.
    dstd::Vector<dstd::String> hosts;
    /// Keeps events with ts_begin <= ts < ts_end.
    std::uint64_t ts_begin = 0;
    std::uint64_t ts_end = UINT64_MAX;

    /// Keeps the events the expression holds for (the whole line, with args
    /// fallback). The stored partials cannot answer it, so every chunk is
    /// re-read. The sets above still prune what they can without a read. An
    /// expression on `cat` must compare lower-cased on both sides.
    dstd::Optional<duql::Query> filter;

    /// Tasks that run at once; 0 is the thread count of the executor the
    /// query runs on.
    std::size_t workers = 0;

    /// Bytes for concurrent rereads. Zero uses the process budget.
    std::size_t memory_budget = 0;

    /// Polled before a chunk is read and before a parsed batch is folded. True
    /// stops the query, which answers with the rows it folded so far.
    dstd::SharedPtr<dstd::Function<bool()>> cancelled;

    /// The parts of the rows to keep. Grouping by pid or tid does not need
    /// the ids kept.
    AggKeep keep;

    /// Merge the rows of the files in file order, so floating moments such as
    /// the variance match from run to run. It holds every file's rows until
    /// the last file is read, so set it only for a query with few rows.
    bool ordered = false;

    /// The quantile stores of the rows. Without them none are merged.
    bool quantiles = false;
    /// The rows need only the count and the n and sum of duration and size.
    /// A partial a split would re-read is split by its time bins instead, so
    /// its rows have no times, minima, maxima, moments or distinct ids.
    /// Takes effect only without quantiles, and then the rows are in
    /// AggQueryResult::sums.
    bool sums_only = false;

    /// False reads no chunk: a partial or a file that only a re-read could
    /// answer is counted in AggQueryStats::unanswered and left out.
    bool reread = true;

    /// Folds every event of every file by the rules of the index fold and
    /// ignores the stored partials. A file with no usable
    /// index is read whole. Not served for a plan whose records the dftracer
    /// line parser does not read (a path-decoded schema).
    bool from_trace = false;
};

/// What a row holds, when the query splits them (AggQuery::by_kind).
using AggKind = trace::index::schemas::dft::agg::PartialKind;

struct AggKey {
    std::uint32_t cat = 0xFFFFFFFFu;    ///< id in AggQueryResult::text
    std::uint32_t name = 0xFFFFFFFFu;   ///< id in AggQueryResult::text
    std::uint32_t extra = 0xFFFFFFFFu;  ///< id of the extra values joined by
                                        ///< 0x1F, none when all are absent,
                                        ///< by_extra only
    std::uint32_t host = 0xFFFFFFFFu;   ///< id of the hhash text, by_host only
    /// id of the text of a file hash that is not 16 hex digits, by_file only;
    /// such a hash keeps its text, the others are rendered from `file`.
    std::uint32_t file_text = 0xFFFFFFFFu;
    AggKind kind = AggKind::Event;  ///< Event unless by_kind
    std::uint64_t pid = 0;          ///< 0 unless by_pid
    std::uint64_t tid = 0;          ///< 0 unless by_tid
    std::uint64_t file = 0;         ///< file hash, 0 unless by_file or no file
    std::uint64_t window = 0;       ///< window start, 0 without windows

    bool operator==(const AggKey&) const = default;
};

struct AggKeyHash {
    using is_avalanching = void;
    std::size_t operator()(const AggKey& k) const noexcept {
        using dftracer::utils::dstd::hash::splitmix64;
        std::uint64_t h = splitmix64(k.window ^ k.extra);
        h = splitmix64(h ^ k.file ^ (std::uint64_t{k.file_text} << 1));
        h = splitmix64(h ^ (std::uint64_t{k.host} << 2 |
                            static_cast<std::uint64_t>(k.kind)));
        h = splitmix64(h ^ k.tid);
        h = splitmix64(h ^ k.pid);
        return static_cast<std::size_t>(
            splitmix64(h ^ (std::uint64_t{k.cat} << 32 | k.name)));
    }
};

struct AggQueryStats {
    std::size_t files = 0;
    /// Files that had no usable partials and were read whole.
    std::size_t files_without_partials = 0;
    std::size_t partials_read = 0;
    /// Added whole.
    std::size_t partials_merged = 0;
    /// Dropped by the category, name, pid or time filter without a read.
    std::size_t partials_pruned = 0;
    /// Answered by a re-read of their chunk.
    std::size_t partials_reread = 0;
    /// Split by pid, tid or window through their time bins (see
    /// AggQuery::sums_only).
    std::size_t partials_binned = 0;
    /// Chunk reads. A chunk with several re-read partials is read once.
    std::size_t chunks_reread = 0;
    /// Partials and files that needed a re-read the query did not allow.
    std::size_t unanswered = 0;
    std::uint64_t events_read = 0;
    /// Lines of a re-read that could not be read in full, such as a cropped
    /// one, and are left out of the result.
    std::size_t dropped_lines = 0;
    /// The most events one parse of a re-read decoded into the event buffer.
    std::size_t max_batch_events = 0;
    /// The rows at the end. Rows are never removed, so this is also the most
    /// the result map held at once.
    std::size_t groups = 0;
};

/// The row of a sums_only query: the count and the n and sum of duration and
/// size, a third of the size of a full partial.
struct AggSums {
    std::uint64_t count = 0;
    dataframe::FieldStat duration;
    dataframe::FieldStat size;

    void merge(const AggSums& o) {
        count += o.count;
        duration.merge(o.duration);
        size.merge(o.size);
    }
};

class AggQueryResult {
   public:
    using Rows =
        dstd::HashMap<AggKey, trace::index::schemas::dft::agg::AggPartial,
                      AggKeyHash>;
    using SumRows = dstd::HashMap<AggKey, AggSums, AggKeyHash>;

    AggQueryResult() : strings_(dstd::make_unique<dstd::StringIntern>()) {}

    /// Empty for a sums_only query, which fills `sums`.
    Rows rows;
    SumRows sums;
    AggQueryStats stats;

    /// The text of a cat, name or extra id, and of an arg id in a row.
    dstd::StringView text(std::uint32_t id) const {
        return id == dstd::StringIntern::NO_ID ? dstd::StringView{}
                                               : strings_->resolve(id);
    }
    dstd::StringIntern& strings() { return *strings_; }
    const dstd::StringIntern& strings() const { return *strings_; }

   private:
    dstd::UniquePtr<dstd::StringIntern> strings_;
};

/// Runs `query` on the runtime of the caller, up to `workers` tasks at once.
/// Memory is the result map plus a map of one file's groups per running task.
/// Fails with NotFound for a file that is not in its index, Parse for a
/// malformed partial or block, and what the reader reports for a chunk.
coro::CoroTask<dstd::Result<AggQueryResult>> run_agg_query(
    const AggQuery& query);

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_AGG_QUERY_H
