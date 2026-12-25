// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_EXECUTOR_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_EXECUTOR_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/writer/output_writer.h>

#include <atomic>
#include <mutex>

namespace dftracer::utils::dstd {
class StringIntern;
}

namespace dftracer::utils::trace::views::detail {

class Fold;
class DynamicPrune;

// True when a first-touch query would take the raw-gzip bootstrap (answer the
// query and build the index in one pass); the exact gate the export/collect
// terminals apply internally, exposed so the CLI does not duplicate them.
bool export_bootstrap_eligible(const ViewPlan& plan);
bool collect_bootstrap_eligible(const ViewPlan& plan);

#if DFTRACER_UTILS_TEST_PROBES
/// Files the first-touch bootstrap has in flight, for tests: the most at once
/// since the last reset. Each of the first @p hold_until files waits, up to
/// 10 s, until that many are in flight, so a test sees every worker busy
/// at once whatever the scheduler does.
struct BootstrapCounters {
    std::atomic<std::size_t> in_flight{0};
    std::atomic<std::size_t> max_in_flight{0};
    std::atomic<std::size_t> hold_until{0};
    std::atomic<std::size_t> held{0};
    void reset() {
        in_flight.store(0, std::memory_order_relaxed);
        max_in_flight.store(0, std::memory_order_relaxed);
        hold_until.store(0, std::memory_order_relaxed);
        held.store(0, std::memory_order_relaxed);
    }
};
BootstrapCounters& bootstrap_counters();
#endif

// The run_* terminals below end with the first error of the plan's record
// schema, a read, a write or a fold. The ones that serve a rollup or an index
// artifact leave a failure of that cache out: it only means a scan.
coro::CoroTask<dstd::Result<ExportStats>> run_export(const ViewPlan& plan,
                                                     ExportSink& sink);

/// What a line export wrote.
struct LineExport {
    ExportStats stats;
    writer::OutputSummary summary;
};

/// Writes the matching event lines, unchanged unless the plan selects fields,
/// through an output writer opened with `options` (OutputRows::Events, not
/// partitioned). The plan's offset and limit apply in arrival order. A scan or
/// write error, or a cancel, leaves nothing at the target. The files that
/// summary.unindexed lists are for the caller to index.
coro::CoroTask<dstd::Result<LineExport>> run_export_lines(
    const ViewPlan& plan, writer::OutputOptions options,
    const ProgressFn* progress = nullptr);

/// run_export_lines with options from `opts`, then the index of the files
/// the write left unindexed. A scan or write
/// error, or a cancel, leaves nothing at the target. With `opts.build_index`
/// the files are indexed while they are written, with no aggregation tier.
coro::CoroTask<dstd::Result<ExportStats>> run_export_trace(
    const ViewPlan& plan, const TraceWriteOptions& opts,
    const ProgressFn* progress = nullptr);

/// Resolve a min-aligned bucket origin (plan.bucket_origin_min) to the trace's
/// minimum timestamp, read from the index zone maps (no event scan). A no-op
/// (returns `plan` unchanged) when min alignment or bucketing is not
/// requested, so callers can apply it defensively.
ViewPlan resolve_bucket_origin(const ViewPlan& plan);

/// The no-scan fast paths, in order: the first-touch raw-gzip bootstrap, then
/// the aggregation tier. On a hit fills `out` (a mergeable engine AggState,
/// finalize with finalize_engine_result) and returns true; false means the
/// query must scan. The AggState rollup is served separately by
/// try_serve_rollup (it returns a finalized DataFrame). A bootstrap that fails
/// is an error result.
coro::CoroTask<dstd::Result<bool>> try_serve_aggregate_no_scan(
    const ViewPlan& plan, dftracer::utils::dataframe::AggStatePtr& out);

/// Serve `plan` from a subsuming persisted rollup with no scan: re-aggregate
/// the stored AggState partials to `plan`'s grouping and finalize. nullopt when
/// no rollup subsumes it (the query must scan or use another fast path).
dstd::Optional<dftracer::utils::dataframe::DataFrame> try_serve_rollup(
    const ViewPlan& plan);

/// True for a row query (no group_by / agg / numeric-args): collect() returns
/// the matching events, not an aggregate.
bool is_row_query(const ViewPlan& plan);

/// Row-query collect: scan the matching events into one native DataFrame (via
/// NativeRowFold), applying select/sort/topk/offset/limit. Assumes
/// is_row_query(plan).
coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_collect_rows(
    const ViewPlan& plan);

/// Whether every key column (positions of `key_idx` in plan.select) is a plain
/// field or arg the distinct scan can key from the event. False for a computed
/// or token column (io_cat, acc_pat, window, clip, list, agg-engine tokens).
bool distinct_keyable(const ViewPlan& plan,
                      dstd::Span<const std::int64_t> key_idx);

/// Row-query collect with the distinct pushed into the scan: each worker keeps
/// the first row of each key and the rows come out in first-occurrence order,
/// matching the host unique(). Assumes is_row_query(plan) and
/// distinct_keyable(plan, key_idx).
coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_collect_rows_distinct(
    const ViewPlan& plan, dstd::Vector<std::int64_t> key_idx);

/// Scan, buffer the lean containment tuples in a ContainmentFold, then build
/// the call-tree / flamegraph frame. `partition` names the lane keys;
/// ts/dur/name name the interval and label fields (any field, POD scalar or
/// arg/nested).
coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_call_tree(
    const ViewPlan& plan, ContainmentArgs args);
coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_flamegraph(
    const ViewPlan& plan, ContainmentArgs args);
coro::CoroTask<
    dstd::Result<dstd::Pair<dataframe::DataFrame, dataframe::DataFrame>>>
run_containment(const ViewPlan& plan, ContainmentArgs args);
coro::CoroTask<dstd::Result<dstd::String>> run_flamegraph_partial(
    const ViewPlan& plan, ContainmentArgs args);

// Run caller-owned `folds` as one fused scan of `plan`, sharing `intern` so
// their ids agree and per-worker slices merge. `dyn_prune` (optional) is
// forwarded to fuse() so a cursor's narrow() can still prune units not yet
// claimed. With `catalog` false no catalog fold rides along: `folds` hold
// their own.
coro::CoroTask<dstd::Result<ExportStats>> run_folds(
    const ViewPlan& plan, dstd::Span<Fold* const> folds,
    dftracer::utils::dstd::StringIntern& intern,
    DynamicPrune* dyn_prune = nullptr, coro::AsyncSemaphore* gate = nullptr,
    bool catalog = true);

// Build-only terminal: materialize the filtered-trace MV (row query) or the
// rollup (aggregation) and return scan stats. A no-op when the MV already
// exists, so it is an idempotent prewarm. `progress` gets (done, total) units.
coro::CoroTask<dstd::Result<ExportStats>> run_materialize(
    const ViewPlan& plan, const ProgressFn* progress = nullptr);

// Distributed materialize: reduce rank-local partials (from aggregate_partial)
// app-side and persist the rollup, without re-scanning.
coro::CoroTask<dstd::Result<void>> run_materialize_partials(
    const ViewPlan& plan, dstd::Vector<dstd::StringView> partials);

// Read the aggregation index's three record families (regular events,
// aggregated records, counters) from shard range [shard_begin, shard_end).
// Empty tables when the index has no aggregation tier.
coro::CoroTask<dstd::Result<IndexRecords>> run_collect_index_records(
    const ViewPlan& plan, int shard_begin = 0, int shard_end = 4096,
    const ProgressFn* progress = nullptr);

// Return a subsuming rollup as a table, or nullopt on a miss, so a distributed
// caller decides read vs recompute without a scan.
dstd::Result<dstd::Optional<dataframe::DataFrame>> run_reconstruct_if_cached(
    const ViewPlan& plan);

// Streaming, out-of-core counter aggregation under a per-worker memory budget
// (plan.memory_budget): spill to sorted runs, k-way merge, and emit each group
// as a ph=2 event. Peak memory is bounded; budget 0 stays purely in-memory.
coro::CoroTask<dstd::Result<ExportStats>> run_export_counters(
    const ViewPlan& plan, ExportSink& sink);

// Distributed building blocks: rank-local aggregate -> opaque serialized
// partial, and merge partials -> emit. The MPI (or other) transport lives in
// the caller so the View core stays transport-free.
coro::CoroTask<dstd::Result<dstd::String>> run_aggregate_partial(
    const ViewPlan& plan);
/// An Aggregation error for a partial that is empty or has a foreign wire tag,
/// and the error of decoding it.
dstd::Result<ExportStats> merge_counters_partials(
    const ViewPlan& plan, dstd::Span<const dstd::StringView> partials,
    ExportSink& sink);
dstd::Result<dataframe::DataFrame> merge_partials_to_table(
    const ViewPlan& plan, dstd::Span<const dstd::StringView> partials);

// Drive the plan's index-pruned parallel scan; invoke `on_batch(slot, events)`
// per decoded batch on worker slots in [0, slot_count), stopping at `limit`
// (0 = unlimited).
coro::CoroTask<dstd::Result<ExportStats>> run_scan_batches(
    const dstd::SharedPtr<const ViewPlan>& plan, std::size_t slot_count,
    std::uint64_t limit,
    const dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>&
        on_batch);

// The fused-session engine behind ViewSession; internal to the executor.
struct ViewSessionState;

// A cache-hittable aggregation branch: its group_by/agg complete the base plan
// into a full plan whose rollup run_session tries to reconstruct before
// scanning. A hit fills `out` and the branch skips the scan.
struct AggBranch {
    dstd::Vector<GroupKey> group_by;
    dstd::Vector<AggSpec> agg;
    dstd::SharedPtr<dataframe::DataFrame> out;
    // The branch's full plan (collect(const View&)), used directly instead of
    // overlaying group_by/agg on the base. apply_query filters per event on the
    // shared scan, keeping the branch off the no-scan rollup/tier path.
    dstd::SharedPtr<const ViewPlan> plan;
    bool apply_query = false;
    // When set, emits the serialized (raw-keyed) aggregate partial into
    // `partial_out` for a distributed merge instead of a DataFrame into `out`.
    // Forces a scan (raw partial, no rollup relabel).
    dstd::SharedPtr<dstd::String> partial_out;
    // A predicated collect (no branch plan): the per-event filter overlaid onto
    // the base plan, applied by the branch's engine fold (apply_query).
    dstd::Optional<duql::Query> query;
};

// One branch of a fused session: a predicate selecting events, a per-event
// `consume` (slot, parsed event, raw JSON), and a `finalize` that reduces the
// branch's per-slot partials into its result. `agg` is set only for a match-all
// aggregation collect branch, enabling the pre-scan rollup reconstruct.
/// One raw branch of a fused session. `make_consumer` is called once per fuse
/// worker, serially, before the parallel scan starts, and the consumer it
/// returns is never shared between workers, so it needs no locking. `finalize`
/// runs once after the scan and reduces whatever state those consumers hold.
/// A branch's per-worker consumer: the event read on demand from the parse of
/// the line, plus its raw JSON bytes.
using BranchConsumer = dstd::Function<void(json::Value&, dstd::StringView)>;

/// A consumer that also gets the place (ScanUnit::seq) of the scan unit its
/// line is in, so a branch can put its rows back in scan order.
using BranchUnitConsumer =
    dstd::Function<void(json::Value&, dstd::StringView, std::size_t)>;

struct BranchHooks {
    dstd::Optional<duql::Query> predicate;  // nullopt = match all
    /// The predicate comes from the caller and not from a view's plan, so it
    /// reads names as Query::matches() does, whatever the schema says.
    bool matches_alone = false;
    /// Set one of make_consumer and make_unit_consumer.
    dstd::Function<BranchConsumer()> make_consumer;
    dstd::Function<BranchUnitConsumer()> make_unit_consumer;
    dstd::Function<dstd::Result<void>()> finalize;
    dstd::Optional<AggBranch> agg;
    bool wants_metadata = false;  // the consumer reads metadata records as rows
};

void add_fold_branch(ViewSessionState& state, Query predicate,
                     dstd::Function<BranchConsumer()> make_consumer,
                     dstd::Function<dstd::Result<void>()> finalize,
                     bool wants_metadata = false);

// Match-all fold branch (no per-branch predicate): consume every scanned event.
void add_fold_branch(ViewSessionState& state,
                     dstd::Function<BranchConsumer()> make_consumer,
                     dstd::Function<dstd::Result<void>()> finalize,
                     bool wants_metadata = false);

// Fold branch over the events the session's base plan selects (its query and
// phase), as collect_events reads them. An error of the plan's effective query
// is kept in the state and ends run_session.
void add_selection_fold_branch(ViewSessionState& state,
                               dstd::Function<BranchConsumer()> make_consumer,
                               dstd::Function<dstd::Result<void>()> finalize);

// Attach a match-all branch that aggregates (group_by + agg) and, on finalize,
// persists the result as a rollup under the session's base plan overlaid with
// this branch's group_by/agg. Build-only (no Batch), so one scan materializes
// several rollups; a later matching collect()/reconstruct reads them back.
void add_materialize_branch(ViewSessionState& state,
                            dstd::Vector<GroupKey> group_by,
                            dstd::Vector<AggSpec> agg);
dstd::SharedPtr<ViewSessionState> make_view_session_state(
    dstd::SharedPtr<const ViewPlan> plan);
void add_branch(ViewSessionState& state, BranchHooks hooks);

/// Stream the events `plan` selects (its phase and query, over the session's
/// base scan) as morsels of its select into `channel`, throttled by `budget`
/// bytes in flight. The channel closes when the scan ends. Once `dropped` is
/// set, the branch stops sending.
void add_stream_branch(
    ViewSessionState& state, dstd::SharedPtr<const ViewPlan> plan,
    dstd::SharedPtr<coro::UnboundedChannel<dataframe::Morsel>> channel,
    dstd::SharedPtr<coro::AsyncSemaphore> budget,
    dstd::SharedPtr<const std::atomic<bool>> dropped);

/// Offer `q` as a narrowing of the session's shared scan. execute() applies it
/// only when no other branch is registered; see ViewSessionState.
void propose_base_prune(ViewSessionState& state, duql::Query q);

// Attach an externally-built Fold to the session's shared scan: `make`
// constructs it with the scan's intern, `finalize` runs after the merge.
void add_fold_factory(
    ViewSessionState& state,
    dstd::Function<dstd::UniquePtr<Fold>(dftracer::utils::dstd::StringIntern&)>
        make,
    dstd::Function<dstd::Result<void>()> finalize);

/// Runs `pre` with the session's base plan at the start of run_session, before
/// any branch is served or scanned; its error ends the session.
void add_pre_scan(
    ViewSessionState& state,
    dstd::Function<coro::CoroTask<dstd::Result<void>>(const ScanPlan&)> pre);

/// Keeps `error` as the first error of the session, unless it holds one; the
/// session's execute ends with it before it scans.
void keep_session_error(ViewSessionState& state, dstd::Error error);

coro::CoroTask<dstd::Result<ExportStats>> run_session(
    dstd::SharedPtr<ViewSessionState> state);

// Built-in branch terminals; the caller sets `predicate` on the returned hooks.
BranchHooks make_export_branch(ExportSink& sink,
                               dstd::SharedPtr<ExportStats> out);

/// The lock to hold over each call of a sink.
struct SinkAccess {
    static std::mutex& mutex(ExportSink& sink) { return sink.mutex_; }
    static void flush(ExportSink& sink) {
        std::lock_guard<std::mutex> lk(sink.mutex_);
        sink.flush();
    }
};

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_EXECUTOR_H
