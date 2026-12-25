// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCAN_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCAN_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

// The scan Source: turn a plan into pruned, member-aligned candidate chunks and
// the per-chunk scanner input. Shared by every terminal, which then feed the
// decoded batches into their sink (export / aggregate / trace / counters).
namespace dftracer::utils::trace::views::detail {

class Fold;

/// What a scan delivers, so an index fold can refuse one that cannot establish
/// its artifact. The planner never widens a scan to make an artifact buildable;
/// it just does not attach. Pruning is absent on purpose: it is decided after
/// attach, so it is a coverage fact, not a requirement.
struct ScanShape {
    bool filtered = false;
    /// Metadata records reach the folds.
    bool include_metadata = false;
    /// A time window drops records outside it.
    bool windowed = false;
};

std::size_t checkpoint_size_or_default(std::size_t s);

// What this scan delivers, for deciding which artifacts it can establish.
ScanShape scan_shape(const ViewDefinition& vdef);

// The index-building folds worth riding along on this scan (dictionary, bloom):
// those the scan can establish, and only while some file still lacks the pruner
// bloom, so a repeat scan of an already-built index attaches nothing. The error
// is that of an index that cannot be read.
dstd::Result<dstd::Vector<dstd::UniquePtr<Fold>>> select_index_folds(
    const ViewPlan& plan, const ViewDefinition& vdef,
    dftracer::utils::dstd::StringIntern& intern);

// The fold that writes the path catalog of the files that lack one, or null
// when every file has it or the scan cannot establish it. Its slot is the first
// full scan of a trace. The error is that of an index that cannot be read.
dstd::Result<dstd::UniquePtr<Fold>> select_catalog_fold(
    const ViewPlan& plan, const ViewDefinition& vdef,
    dftracer::utils::dstd::StringIntern& intern);

// One candidate chunk to scan: a byte range within a file's index.
struct ScanUnit {
    dstd::Path file_path;
    dstd::Path index_path;
    std::size_t checkpoint_size = 0;
    std::uint64_t checkpoint_idx = 0;
    std::size_t start_byte = 0;
    std::size_t end_byte = 0;
    // Place in the scan's unit list: file order, then checkpoint order.
    std::size_t seq = 0;
    // The View query with resolved columns rewritten for this unit's index;
    // null when there was nothing to rewrite.
    dstd::SharedPtr<const duql::Query> query;
    // One per file, so the tasks of a scan load its member table once.
    dstd::SharedPtr<trace::index::gzip::CheckpointIndexer> indexer;
    // The stat of the file's members in the index snapshot that planned the
    // unit; none when no index held the file then.
    dstd::Optional<dftracer::utils::store::SourceStat> members;
};

#if DFTRACER_UTILS_TEST_PROBES
/// Runs in a scan worker before it asks whether to stop at a batch of `unit`
/// (`sealed` false), and once it sealed `unit` (`sealed` true). For tests.
inline std::atomic<void (*)(const ScanUnit& unit, bool sealed)>
    g_scan_unit_probe{nullptr};
#endif

// The bytes a scan unit is admitted by against the plan's memory budget.
// `schema_only`: every fold of the scan reads schema leaves and no rows.
std::uint64_t unit_reserve_bytes(const ScanUnit& unit,
                                 bool schema_only = false);

// The record_schema every file of `plan` was indexed under, or is detected as
// when unindexed; a file without records (empty, or only metadata) takes no
// vote. When the files have none (their record_schemas differ, or an index
// cannot be read) this is dftracer's schema, and resolve_record_schema reports
// why. A terminal calls that first.
const dftracer::utils::trace::index::RecordSchema& plan_record_schema(
    const ViewPlan& plan);

// Whether plan_record_schema is the schema that the files have by themselves,
// also when a caller named it. It can read the start of each file, so it keeps
// the answer, and one serves every file of a scan. Holds a reference to `plan`.
class OwnSchema {
   public:
    explicit OwnSchema(const ViewPlan& plan) : plan_(plan) {}
    bool operator()();

   private:
    const ViewPlan& plan_;
    dstd::Optional<bool> known_;
};

// The error behind plan_record_schema falling back, or success when the files
// have one record_schema: an InvalidArgument error when the record_schemas of
// files with records differ.
dstd::Result<void> resolve_record_schema(const ViewPlan& plan);

// Whether the plan's records are decoded by exact JSON path (a record_schema
// other than dftracer's), so columns and fields are named by path.
bool plan_by_path(const ViewPlan& plan);

// The trace roles an operation reads. DURATION implies TIME.
enum class TraceRole : std::uint8_t { Time, Duration };

// An InvalidArgument error naming `op` when the files' record_schema binds no
// path to `role` (a time role for TIME; time and duration for DURATION), and
// the error of resolve_record_schema.
dstd::Result<void> require_role(const ViewPlan& plan, dstd::StringView op,
                                TraceRole role = TraceRole::Time);

// Fold the phase selector into the query: Events -> ph=="X", Counters ->
// ph=="C", Any -> no constraint. ANDed with any user filter and, for a plan
// with a build step, the key sets that step gives, which runs it: call it
// only when executing the plan. The error is that of the build step, or an
// InvalidArgument one for a phase a path-decoded schema does not have.
dstd::Result<dstd::Optional<duql::Query>> effective_query(const ViewPlan& plan);

// Whether `plan`'s rows include metadata records: phase("metadata") or
// duql's `all`.
bool metadata_rows(const ViewPlan& plan);

// Makes `plan` the one whose rows a saved view of it holds: whole records, with
// the metadata ones when the schema leaves out no others, so that one view
// serves reads with and without them. Its record_schema must be resolved.
void widen_to_saved(ViewPlan& plan);

// Build the scanner's ViewDefinition from a plan. `for_aggregation` drops
// ph=4 metadata (aggregation ignores it); otherwise metadata follows the
// plan's include/emit flags. Every terminal starts from one of these two
// shapes. The errors are those of effective_query.
dstd::Result<ViewDefinition> make_vdef(const ViewPlan& plan,
                                       bool for_aggregation);

bool is_cancelled(const ViewPlan& plan);

// `q` applies unless the unit carries its rewritten query.
ViewScannerInput make_scanner_input(const ScanUnit& u,
                                    const ViewDefinition& vdef,
                                    const dstd::Optional<duql::Query>& q);

// Plan every file in parallel (metadata + prune) and flatten the surviving
// candidates into a single work list; `skipped_out` gets the pruned-chunk
// count. Resolved columns are rewritten once per index before planning, and
// each unit carries the rewritten query. The error is that of the first file
// whose metadata or index cannot be read.
coro::CoroTask<dstd::Result<dstd::Vector<ScanUnit>>> gather_units(
    const ViewPlan& plan, const ViewDefinition& vdef,
    std::uint64_t& skipped_out);

// The shared scan driver: gather candidate chunks and scan them in parallel,
// handing each decoded batch to `on_batch(slot, events)`. `slot_count` worker
// coroutines round-robin the units (0 = one worker per unit); `limit`
// (0 = unlimited) caps total produced events. Every per-slot body a streaming
// terminal needs (write to a sink, fold into a slot map, ...) is the callback;
// the gather + fan-out + per-chunk scan loop lives here once.
// `folds` (optional) ride along: each matched batch is parsed once into owned
// FoldEvents (via `intern`, required when folds are present) and fanned to
// every fold, which is told which units were read end to end and finalized once
// the fan-out joins. They can only ever slow the consumer by what they do per
// batch, never by waiting. Returns artifacts_committed set if any fold wrote.
// The first error of gather_units, a read or a fold step ends the scan and is
// the result.
coro::CoroTask<dstd::Result<ExportStats>> for_each_scanned_batch(
    const ViewPlan& plan, const ViewDefinition& vdef, std::size_t slot_count,
    std::uint64_t limit,
    const dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>&
        on_batch,
    dstd::Span<Fold* const> folds = {},
    dftracer::utils::dstd::StringIntern* intern = nullptr);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCAN_H
