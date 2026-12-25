// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_PLAN_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_PLAN_H

#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/store/types.h>
#include <dftracer/utils/trace/views/view.h>

#include <atomic>
#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace::index::extensions {}

namespace dftracer::utils::trace::index {
struct RecordSchema;
class Snapshot;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::plan {
/// Index-backed name maps for resolved-name group keys. Defined in
/// view_resolver.h.
class GroupResolver;
}  // namespace dftracer::utils::trace::index::plan

namespace dftracer::utils::trace::views {

/// The lane, interval and label fields of a containment terminal (see
/// View::flamegraph).
struct ContainmentArgs {
    dstd::Vector<dstd::String> partition{"pid", "tid"};
    dstd::String ts = "ts";
    dstd::String dur = "dur";
    dstd::String name = "name";
    dstd::Vector<dstd::String> group;
    bool operator==(const ContainmentArgs&) const = default;
};

}  // namespace dftracer::utils::trace::views

namespace dftracer::utils::trace::views::detail {

/// A shared pointer that any thread may copy, read, set and reset at once. A
/// plan holds one for its resolver: the fold slices of a scan build it while
/// copies of the plan are made on other threads.
template <class T>
class LockedSharedPtr {
   public:
    LockedSharedPtr() = default;
    LockedSharedPtr(const LockedSharedPtr& other) : ptr_(other.get()) {}
    LockedSharedPtr& operator=(const LockedSharedPtr& other) {
        if (this != &other) set(other.get());
        return *this;
    }

    dstd::SharedPtr<T> get() const {
        const std::lock_guard<std::mutex> lock(mu_);
        return ptr_;
    }
    /// Reads through a copy, which keeps the value alive until the end of the
    /// expression.
    dstd::SharedPtr<T> operator->() const { return get(); }
    explicit operator bool() const { return get() != nullptr; }
    void set(dstd::SharedPtr<T> next) {
        const std::lock_guard<std::mutex> lock(mu_);
        ptr_.swap(next);
    }
    void reset() { set(nullptr); }
    /// Replaces the pointer with `fn(current)` under the lock, so two updates
    /// never lose each other's change.
    template <class Fn>
    void update(Fn&& fn) {
        const std::lock_guard<std::mutex> lock(mu_);
        dstd::SharedPtr<T> next =
            fn(static_cast<const dstd::SharedPtr<T>&>(ptr_));
        ptr_.swap(next);
    }

   private:
    mutable std::mutex mu_;
    dstd::SharedPtr<T> ptr_;
};

/// Query-derived fold schema (distinct agg fields + per-spec mapping), a pure
/// function of the plan. Cached lazily on the plan so the per-event fold builds
/// it once, not per event. Defined in view_aggregate.h.
struct AggSchema;

/// A column computed per event before grouping: `expr` is positional against
/// `inputs`, which name row columns (as a row select would). A group key of
/// kind Expr, or an aggregate's field, names it.
struct ComputedColumn {
    dstd::String name;
    dataframe::Expr expr;
    dstd::Vector<dstd::String> inputs;
};

/// See ViewPlan::build_step. `run` takes the query the scan would use and
/// gives the one to use with the lookups' key sets. It is thread-safe and
/// runs the sides once; a call after a failed one runs them again.
struct BuildStep {
    dstd::Function<dstd::Result<dstd::Optional<duql::Query>>(
        dstd::Optional<duql::Query>)>
        run;
};

/// The path catalog a schema call scanned for a file whose index could not
/// take it, valid only for the file revision it read.
struct ScannedCatalog {
    /// The stat of the file's members the scan read.
    dftracer::utils::store::SourceStat revision;
    dstd::HashMap<dstd::String, dftracer::utils::trace::index::store::PathStat>
        paths;
};

/// The scanned catalogs, by file path.
using ScannedCatalogs = dstd::Map<dstd::String, ScannedCatalog>;

struct ViewPlan;
/// `st`, after adding it to the plan's scan counter.
ExportStats counted(const ViewPlan& plan, ExportStats st);

/// The logical plan a `View` carries. The ops form a linear pipeline, so a flat
/// struct captures it; each builder copies and mutates one field.
struct ViewPlan {
    dstd::Vector<ViewFile> files;
    /// Set when `files` are table files: the plan then reads them through this
    /// source, and the trace fields below mean nothing.
    dstd::SharedPtr<const dataframe::Source> table;

    dstd::Optional<duql::Query> query;
    dstd::Optional<dstd::Pair<double, double>> time_range;
    // Default spans every phase of the source's data; callers that want only
    // ph=1 events (or only ph=2) say so with .phase().
    Phase phase = Phase::Any;
    /// Set by an explicit phase(Any): metadata records are records like any
    /// other, kept, emitted, filtered and aggregated (duql's `all`).
    bool all_records = false;

    std::uint64_t time_bucket_us = 0;
    /// Bucket alignment origin (in the post-time_scale unit): bucket i spans
    /// [origin + i*width, origin + (i+1)*width). 0 = absolute (aligned to 0).
    std::uint64_t bucket_origin_us = 0;
    /// When set, align buckets to the trace's minimum timestamp (read cheaply
    /// from the index zone maps, no scan) instead of 0 or a fixed origin; the
    /// executor resolves it into bucket_origin_us before the fold.
    bool bucket_origin_min = false;
    /// Optional tolerance on the occupancy interval union, microseconds; event
    /// endpoints snap to this grid to bound memory at a small over-estimate.
    /// 0 = exact union (default).
    std::uint64_t occ_cell_us = 0;
    /// Multiply ts/dur/te by this to normalize from the trace's native time
    /// unit to a target (source_ns / target_ns; 1.0 = no scaling). Applied
    /// before time_bucket so bucketing is in the target unit.
    double time_scale = 1.0;
    /// A trace operation (time range, bucket, occupancy, call tree,
    /// flamegraph) reads this plan, so records need a time.
    bool timed = false;
    dstd::Vector<ComputedColumn> computed;
    dstd::Vector<GroupKey> group_by;
    dstd::Vector<AggSpec> agg;
    /// Aggregate every numeric args.* field as a dynamic per-group metric
    /// (skipping metadata/pre-aggregated args). This is how ph=2 counters
    /// aggregate without naming the fields up front. With `numeric_arg_aggs`
    /// empty it emits one bare-named per-arg mean column (legacy). With
    /// reductions listed, it emits one `<op>_<arg>` column per (arg,
    /// reduction).
    bool auto_numeric_metrics = false;
    /// Reductions applied to every discovered numeric arg (op + q; the AggSpec
    /// field is ignored, the reduction runs on each arg key). Empty = the
    /// legacy bare-mean column. Only FieldStat-derivable ops
    /// (Count/Sum/Min/Max/SumSq/ Mean/Var/Std/Skew/Kurt) are supported here;
    /// Pct needs a per-arg sketch.
    dstd::Vector<AggSpec> numeric_arg_aggs;
    /// Out-of-core aggregation budget shared by collect / export_counters /
    /// aggregate_partial: when a worker's in-memory group map grows past this
    /// many bytes it spills to a sorted temp run; the runs are k-way merged at
    /// the end, so the scan/merge peak stays bounded regardless of group
    /// cardinality. 0 (the default) means "auto": ~1/3 of available memory (see
    /// memory::resolve_spill_budget). Set memory::NO_SPILL_BUDGET to disable
    /// spilling. collect() still materializes the final table, so this bounds
    /// intermediate memory only.
    std::uint64_t memory_budget = 0;
    /// Where the scans of this plan add their counts; null counts nothing.
    dstd::SharedPtr<ScanCounter> scan_counter;
    dstd::Vector<dstd::String> select;
    /// Paths a row scan with an empty select names as schema columns after
    /// its own; the scan still returns every path.
    dstd::Vector<dataframe::Field> named_columns;
    /// Of `named_columns`, those that read a list or object value as null.
    dstd::Vector<dstd::String> scalar_columns;

    /// Pagination. `limit` caps the output (0 = unlimited); `offset` skips that
    /// many leading rows/events first. Applied to collect()'s materialized rows
    /// and to the streamed event output. Under a parallel scan the export order
    /// is scan-order, so a stable page needs a deterministic sort first.
    std::uint64_t limit = 0;
    std::uint64_t offset = 0;
    /// A streamed row scan hands out rows in file order, then checkpoint
    /// order, instead of the order workers finish them.
    bool ordered = false;

    /// Post-aggregation ordering of collect()'s result rows, applied before
    /// offset/limit with the vec sort kernels: `sort_col` sorts by that column
    /// (descending if `sort_desc`); `topk_col` then keeps the `topk_k` best
    /// rows (largest unless `!topk_largest`). Empty column = not applied.
    dstd::String sort_col;
    bool sort_desc = false;
    dstd::String topk_col;
    std::int64_t topk_k = -1;
    bool topk_largest = true;

    /// Root holding the rollup cache store. Empty = the files' index root.
    /// Rollups are keyed by the plan signature, so a changed grain (files,
    /// filter, group_by, agg, bucket, range) recomputes instead of matching.
    dstd::Path rollup_root;

    /// Directory holding materialized filtered-trace views, one subdir per
    /// view. Empty = the index root's `views`. Set to relocate MVs (a scratch
    /// dir) away from the dataset.
    dstd::Path views_root;

    /// Persist this query's result as a materialized view (rollup) as a
    /// byproduct of answering it, so a later matching query reads it back.
    /// Opt-in via View::materialize() - a plain collect() never persists.
    bool materialize = false;

    /// Row-MV materialize granularity (bytes): `mv_checkpoint_size` is the
    /// index checkpoint size (one gzip member per checkpoint, so it drives
    /// intra-file read parallelism); `mv_part_size` is the uncompressed size at
    /// which the write rolls to a new part file. 0 = engine defaults.
    std::uint64_t mv_checkpoint_size = 0;
    std::uint64_t mv_part_size = 0;

    /// Cooperative cancellation, polled by every terminal at its loop
    /// boundaries; empty = never cancelled.
    dstd::SharedPtr<dstd::Function<bool()>> cancelled;

    /// Set by a scan that reads a producer aggregate (ph 3), which a frame
    /// takes as one row. Null when the caller does not ask.
    dstd::SharedPtr<std::atomic<bool>> saw_call_totals;

    /// Memoized fold schema (ensure_schema builds it once before the parallel
    /// fold; workers read it race-free). Mutable so a const plan can cache it;
    /// shared_ptr so plan copies share one build.
    mutable LockedSharedPtr<const AggSchema> schema;

    /// Index-backed name maps, built lazily by ensure_resolver when the plan
    /// has a FilePath/HostName group key; used by the post-aggregation re-key
    /// pass.
    mutable LockedSharedPtr<
        const dftracer::utils::trace::index::plan::GroupResolver>
        resolver;

    /// The first step of executing a plan that reads duql lookups, shared by
    /// every copy of the plan: it runs the row sets the lookups read, binds
    /// the lookups to their rows and puts their key sets in the scan filter.
    /// Nothing runs when the plan is built; effective_query runs it when a
    /// terminal executes the plan.
    dstd::SharedPtr<const BuildStep> build_step;

    /// The catalogs ensure_catalog scanned and the index could not take
    /// (read-only or locked). A schema call reads one only when the index
    /// still holds no current catalog of the file at the revision it read.
    /// Copies of the plan share it, so each file is scanned once.
    dstd::SharedPtr<LockedSharedPtr<const ScannedCatalogs>> scanned_catalogs =
        dstd::make_shared<LockedSharedPtr<const ScannedCatalogs>>();

    /// The files' record_schema, memoized by plan_record_schema.
    mutable LockedSharedPtr<const dftracer::utils::trace::index::RecordSchema>
        record_schema;
    /// Whether the caller named record_schema, which can differ from the one of
    /// the files.
    bool names_schema = false;
    /// Why the files have no one record_schema, when plan_record_schema fell
    /// back to dftracer's.
    mutable LockedSharedPtr<const dstd::Error> record_schema_error;
    /// The error a builder met (a refused argument, an unreadable index).
    /// Every copy of the plan keeps it, and a terminal returns it first.
    dstd::SharedPtr<const dstd::Error> error;

    /// Index snapshots by index path, taken where the pins of the files were
    /// read. Every read of those indexes goes through them, so a refresh that
    /// commits later cannot show a view rows past its pin.
    dstd::Vector<dstd::Pair<
        dstd::Path,
        dstd::SharedPtr<const dftracer::utils::trace::index::Snapshot>>>
        index_snapshots;
};

/// The snapshot `plan` holds for `index_path`, else a new one.
dstd::Result<dftracer::utils::trace::index::Snapshot> snapshot_of(
    const ViewPlan& plan, dstd::PathView index_path);

/// The entry of @p snapshots for @p index_path, taken from @ref snapshot_of
/// when not held yet. @p snapshots maps an index path to a snapshot.
dstd::Result<const dftracer::utils::trace::index::Snapshot*> held_snapshot(
    const ViewPlan& plan,
    dstd::Map<dstd::String, dftracer::utils::trace::index::Snapshot>& snapshots,
    dstd::PathView index_path);

/// True when a file of `plan` has a pin (@ref ViewFile::pinned_c_end).
bool has_pin(const ViewPlan& plan);

/// The error of saving the rows of `plan` as a view when a select, a limit or
/// an offset cuts them: a saved view serves reads of whole records.
dstd::Result<void> require_uncut(const ViewPlan& plan, dstd::StringView method);
/// True when the index of a pinned file holds more than its pin, so an answer
/// from the index covers rows the view must leave out. Such a plan reads
/// chunks.
dstd::Result<bool> is_past_pin(const ViewPlan& plan);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_PLAN_H
