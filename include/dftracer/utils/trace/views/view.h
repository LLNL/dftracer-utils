// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/field.h>
#include <dftracer/utils/dataframe/lazy_ops.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/explain_mode.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/time_metric.h>
#include <dftracer/utils/trace/trace_config.h>
#include <dftracer/utils/trace/views/join_type.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd {
class StringIntern;
}

namespace dftracer::utils::trace::index::extensions {}

namespace dftracer::utils::trace::views {

using dftracer::utils::dataframe::field::FieldAggExpr;
using dftracer::utils::dataframe::field::FieldExpr;
using duql::Query;

/// `ph=1` events, `ph=2` counters, `ph=3` aggregated (folded events),
/// `ph=4` metadata, or all (@ref Phase::Any "Any"). The letters X, C, A and M
/// are the legacy form of 1 to 4 and are still read.
enum class Phase { Events, Counters, Aggregated, Metadata, Any };

/// One column of a (possibly composite) group-by key. `Arg` groups on an
/// args-map entry named by `arg`; the rest group on the like-named field.
struct GroupKey {
    /// Fhash/Hhash group on the args file/host hash; IoCat is the dfanalyzer
    /// I/O category derived from the function name; AccPat is the access
    /// pattern (0 today). FilePath/HostName group on the same hash as
    /// Fhash/Hhash but the group key is relabeled to the resolved name after
    /// aggregation (a bijection, so grain is identical), keeping the fold
    /// hash-only.
    enum class Kind {
        Name,
        Cat,
        Pid,
        Tid,
        Fhash,
        Hhash,
        IoCat,
        AccPat,
        FilePath,
        FileName,
        HostName,
        /// Group by pid, relabeled to its rank from the source's `ranks`
        /// row set; rank is stable across runs where pid is not.
        Rank,
        Arg,
        /// Any field by name, resolved top-level then args; `arg` holds the
        /// name. Unlike Arg (args-only) this also sees top-level fields.
        Field,
        /// A column the plan computes per event from other fields; `arg`
        /// names it. Its values keep their type.
        Expr
    };
    /// Value transform applied to the resolved group value, before the
    /// merge key is built. Coarsens the grain (many values fold to one), so
    /// it must be part of any cache identity derived from the plan.
    enum class Transform { None, Dirname, Basename, Lower, Bucket };

    Kind kind = Kind::Name;
    dstd::String arg;
    Transform transform = Transform::None;
    /// Bucket substrings, in priority order; the first one contained in the
    /// value wins and values matching none fold to empty. Bucket only.
    dstd::Vector<dstd::String> transform_args{};

    static GroupKey name() { return {Kind::Name, {}}; }
    static GroupKey cat() { return {Kind::Cat, {}}; }
    static GroupKey pid() { return {Kind::Pid, {}}; }
    static GroupKey tid() { return {Kind::Tid, {}}; }
    static GroupKey fhash() { return {Kind::Fhash, {}}; }
    static GroupKey hhash() { return {Kind::Hhash, {}}; }
    static GroupKey io_cat() { return {Kind::IoCat, {}}; }
    static GroupKey acc_pat() { return {Kind::AccPat, {}}; }
    static GroupKey file_path() { return {Kind::FilePath, {}}; }
    static GroupKey file_name() { return {Kind::FileName, {}}; }
    static GroupKey host_name() { return {Kind::HostName, {}}; }
    static GroupKey rank() { return {Kind::Rank, {}}; }
    static GroupKey of_arg(dstd::String key) {
        return {Kind::Arg, std::move(key)};
    }
    static GroupKey field(dstd::String name) {
        return {Kind::Field, std::move(name)};
    }
};

/// Var/Std are the sample variance / standard deviation of `field` (divided
/// by n - 1 over its present values). Pct is the `q`-quantile of `field`
/// from a DDSketch (q in (0,1)).
enum class AggOp {
    Count,
    Sum,
    Min,
    Max,
    Mean,
    Var,
    Std,
    ArgMax,
    SumSq,
    Pct,
    Skew,      ///< population skewness of `field`
    Kurt,      ///< population excess kurtosis of `field`
    Hist,      ///< raw histogram of `field` from a DDSketch
               ///< (list<struct<lo,hi,count>>)
    SetUnion,  ///< distinct string values of `field`, emitted as a delimiter-
               ///< joined text column (sorted)
    Busy,      ///< occupancy: wall-clock us at least one event was active
               ///< (exact interval union)
    Concurrency,  ///< average parallelism: sum(dur) / busy
    Utilization,  ///< busy / makespan (max_end - min_ts)
    Active        ///< peak concurrent headcount (exact max overlap depth)
};

/// True for the occupancy ops (busy/concurrency/utilization/active): time-
/// interval reductions over [ts, ts+dur), computed in the scan, with no value
/// field.
inline bool is_occupancy_op(AggOp op) {
    return op == AggOp::Busy || op == AggOp::Concurrency ||
           op == AggOp::Utilization || op == AggOp::Active;
}

/// True for the reductions runnable over every discovered numeric arg
/// (agg_numeric_args). Count/Sum/Min/Max/SumSq/Mean/Var/Std/Skew/Kurt come from
/// the per-arg @ref dftracer::utils::dataframe::FieldStat "FieldStat"; Pct
/// additionally collects a per-arg DDSketch. Hist, ArgMax, SetUnion and
/// occupancy need per-event or per-field state, so those stay on a named field.
inline bool is_dyn_reduction(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::Sum:
        case AggOp::Min:
        case AggOp::Max:
        case AggOp::Mean:
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::SumSq:
        case AggOp::Pct:
        case AggOp::Skew:
        case AggOp::Kurt:
            return true;
        case AggOp::ArgMax:
        case AggOp::Hist:
        case AggOp::SetUnion:
        case AggOp::Busy:
        case AggOp::Concurrency:
        case AggOp::Utilization:
        case AggOp::Active:
            return false;
    }
    return false;
}

/// `field` is the field to reduce (ignored for `Count()`; for `ArgMax` it is
/// the value returned, e.g. "name"). `by` is the numeric field maximized over
/// for `ArgMax` (e.g. "dur"). `q` is the quantile for `Pct` (e.g. 0.99).
/// `out_name` names the output column.
struct AggSpec {
    AggOp op = AggOp::Count;
    dstd::String field;
    dstd::String out_name;
    dstd::String by;  ///< ArgMax only: the field whose max selects `field`
    double q = 0.0;   ///< Pct only: the quantile in (0, 1)

    AggSpec() = default;
    AggSpec(AggOp o, dstd::String f = "", dstd::String out = "",
            dstd::String b = "", double quant = 0.0)
        : op(o),
          field(std::move(f)),
          out_name(std::move(out)),
          by(std::move(b)),
          q(quant) {}
};

/// A file and its index. Sizes are optional; zero means read them from the
/// index.
struct ViewFile {
    dstd::Path file_path;
    dstd::Path index_path;
    std::uint64_t uncompressed_size = 0;
    std::size_t checkpoint_count = 0;
    std::size_t checkpoint_size = 0;  ///< 0 = indexer default
    /// An open read-only descriptor of the file, if the caller holds one. The
    /// first build or schema probe reads through it instead of opening the
    /// file again; the view shares it, and it closes with the last copy.
    dstd::SharedPtr<dstd::File> fd = nullptr;
    /// When not 0, the view reads the file up to this compressed end only, and
    /// `pinned_uc_end` is the same point in uncompressed bytes. Members that
    /// the index gains later stay out of the view. The bytes before the pin
    /// must not change.
    std::uint64_t pinned_c_end = 0;
    std::uint64_t pinned_uc_end = 0;
    /// With a pin, the view also leaves out the bytes before this uncompressed
    /// offset, which must be the start of a line.
    std::uint64_t pinned_uc_begin = 0;
    /// The reader of the file by name; empty picks it by content. A View reads
    /// trace files only, so a name other than "jsonl", or a file a plugin file
    /// format claims, makes the View fail.
    dstd::String format = {};
};

/// Makes @ref dataframe::LazyFrame::scan_file open a file the built-in reader
/// claims as the @ref View of that file. Idempotent; every entry point that
/// reads traces calls it once, and a process that never reads a trace file
/// through scan_file needs not.
void register_trace_reader();

struct ExportStats {
    std::uint64_t events_matched = 0;
    std::uint64_t events_scanned = 0;
    /// Lines that are not a JSON object (bad JSON, or nested past the
    /// parser's depth limit); they are skipped.
    std::uint64_t lines_invalid = 0;
    /// Values of declared fields that did not convert to the declared type
    /// and read as null.
    std::uint64_t values_unconverted = 0;
    std::uint64_t chunks_scanned = 0;
    std::uint64_t chunks_skipped = 0;
    /// Chunks read end to end. Below chunks_scanned when the scan stopped
    /// early, so a chunk was touched but not wholly seen.
    std::uint64_t chunks_covered = 0;
    /// Every index artifact riding along on this scan persisted. False when
    /// none was attached, or when one declined (nothing to record, over
    /// budget, a prerequisite artifact missing).
    bool artifacts_committed = false;
    bool truncated = false;  ///< scan stopped early on a limit
    /// This read was served from a materialized view instead of the base
    /// traces (the scan ran over a subsuming filtered-trace MV).
    bool served_from_mv = false;
};

/// The counts of every scan a View runs, added up, for a caller that reads its
/// result through collect(), which returns only a table. Scans that run at the
/// same time may share one counter.
struct ScanCounter {
    std::atomic<std::uint64_t> events_scanned{0};
    std::atomic<std::uint64_t> chunks_scanned{0};
    std::atomic<std::uint64_t> chunks_skipped{0};

    void add(const ExportStats& st) {
        events_scanned.fetch_add(st.events_scanned, std::memory_order_relaxed);
        chunks_scanned.fetch_add(st.chunks_scanned, std::memory_order_relaxed);
        chunks_skipped.fetch_add(st.chunks_skipped, std::memory_order_relaxed);
    }
};

/// Options for sink_trace(): write the view's event lines, unchanged, as a
/// new multi-member trace. `member_size` is the uncompressed bytes per gzip
/// member (0 is the index checkpoint size); `worker_count` is the compression
/// workers (0 is the machine's). Missing parent folders are created. The
/// output is staged beside `output_path` and renamed over it when complete; a
/// failed or cancelled write leaves the target as it was.
struct TraceWriteOptions {
    dstd::Path output_path;
    std::size_t member_size = 0;
    std::size_t worker_count = 0;
    bool compress = true;
    int level = 6;
    /// Index the output while it is written (members, blooms, zonemaps; no
    /// aggregation tier). `index_dir` is the index root; empty is the default
    /// root of `output_path`. Plain output cannot be indexed.
    bool build_index = false;
    dstd::Path index_dir;
    /// 0 writes one file at `output_path`. Otherwise `output_path` is a folder
    /// of `part-NNNNN.pfw.gz` files, each ending at the first line end at or
    /// past this many uncompressed bytes.
    std::size_t part_size = 0;
};

namespace detail {
struct SinkAccess;
}  // namespace detail

/// Streaming output target. Every export into it, of any view, makes its calls
/// one at a time, so an implementation only needs to handle one call at a time.
/// No call may wait for another export into the same sink.
class ExportSink {
   public:
    ExportSink() = default;
    /// A copy is a sink of its own.
    ExportSink(const ExportSink&) noexcept {}
    ExportSink& operator=(const ExportSink&) noexcept { return *this; }
    virtual ~ExportSink() = default;
    virtual void write(dstd::StringView data) = 0;
    /// Called once an export into this sink has written everything, so a
    /// buffering sink can make the output visible. A sink may be written by
    /// several exports, so this is not an end of stream.
    virtual void flush() {}

   private:
    friend struct detail::SinkAccess;
    std::mutex mutex_;
};

enum class ProducerAggregates { Merge, Split };

/// @ref View::collect_index_records groups complete calls in `regular`,
/// profile counters in `aggregated` and system counters in `counters`.
/// A raw scan puts all counters in `counters`. By default, producer totals
/// join `regular` on an index read and go to `aggregated` on a raw scan.
struct IndexRecords {
    dftracer::utils::dataframe::DataFrame regular;
    dftracer::utils::dataframe::DataFrame aggregated;
    dftracer::utils::dataframe::DataFrame counters;
    bool has_producer_aggregates = false;
    /// Only set for @ref ProducerAggregates::Split, even if no ph=3 rows match.
    dstd::Optional<dataframe::DataFrame> producer_aggregates;
};

/// Progress callback for a shard-range read: called with (done, total) shard
/// units as the scan advances through the range.
using ProgressFn = dstd::Function<void(std::size_t, std::size_t)>;

/// Result of map_batches(): the reduced fold `value` plus the `stats` of the
/// scan that produced it.
template <class P>
struct BatchResult {
    P value;
    ExportStats stats;
};

namespace detail {
/// Opaque internal types (view_plan.h / view_aggregate.h / fold.h /
/// view_executor.h); they appear below only as pimpl-style handles or
/// advanced-method parameters. The scan/session engine seams the inline
/// templates below build on are private members of View/@ref ViewSession,
/// defined in the .cpp - no engine surface is exposed in this public header.
struct ViewPlan;
/// A trace scan's immutable plan, shared by the View, its source and the
/// session that runs it. Internal: users hold a View.
using ScanPlan = dstd::SharedPtr<const ViewPlan>;
class Fold;
class DynamicPrune;
struct AggBranch;
struct ViewSessionState;

/// Phase 1 of the scan -> dataframe engine aggregation convergence
/// (view_agg_engine.h/.cpp); builds the
/// raw row-query @ref dftracer::utils::dataframe::LazyFrame "LazyFrame" the
/// streaming group_by runs over.
coro::CoroTask<dstd::Result<dftracer::utils::dataframe::DataFrame>>
run_collect_via_engine(const ViewPlan& plan);

// Builds the engine group-by inputs (and the raw scan plan) for a plan.
struct EnginePrep;
coro::CoroTask<dstd::Result<EnginePrep>> prepare_engine_group(
    const ViewPlan& plan);
}  // namespace detail

/// A result handle from a @ref ViewSession op, resolved when execute()
/// completes. Reading it (get / * / ->) before execute() resolved it, or
/// from an empty handle, ends the process: the value does not exist yet.
/// operator bool reports whether an op was registered; a default-constructed
/// handle is empty, and so is the handle of an op the session refused (the
/// session keeps that error and its execute() returns it).
template <class T>
class Deferred {
   public:
    Deferred() = default;
    Deferred(dstd::SharedPtr<T> value, dstd::SharedPtr<const bool> executed)
        : value_(std::move(value)), executed_(std::move(executed)) {}

    explicit operator bool() const { return static_cast<bool>(value_); }

    T& get() const {
        if (!value_ || !executed_ || !*executed_)
            dstd::fatal("ViewSession result read before execute() resolved it");
        return *value_;
    }
    T& operator*() const { return get(); }
    T* operator->() const { return &get(); }

   private:
    friend class ViewSession;
    dstd::SharedPtr<T> value_;
    dstd::SharedPtr<const bool> executed_;
};

class ViewSource;

/// The two handles a single containment branch yields from one buffered fold.
struct ContainmentHandles {
    Deferred<dftracer::utils::dataframe::DataFrame> call_tree;
    Deferred<dftracer::utils::dataframe::DataFrame> flamegraph;
};

/// A batch of read ops over one shared scan of a base plan. Register ops
/// (collect/materialize/fold/export_json) - each returns a Deferred handle -
/// then execute() runs them together, serving a materialized aggregate from its
/// rollup and scanning only the rest. Unlike View::collect(), which runs
/// at once, the ops here resolve only on execute().
class ViewSession {
   public:
    /// Aggregate the branch's matching events (group_by + agg) into a
    /// @ref dftracer::utils::dataframe::DataFrame "DataFrame".
    Deferred<dftracer::utils::dataframe::DataFrame> collect(
        Query predicate, dstd::Vector<GroupKey> group_by,
        dstd::Vector<AggSpec> agg);

    /// Aggregate ALL of the base view's events (no per-branch predicate) into a
    /// @ref dftracer::utils::dataframe::DataFrame "DataFrame". For a branch
    /// that wants every scanned event, so several distinct group_by/agg
    /// aggregations share the one scan.
    Deferred<dftracer::utils::dataframe::DataFrame> collect(
        dstd::Vector<GroupKey> group_by, dstd::Vector<AggSpec> agg);

    /// Persist the (group_by + agg) aggregation over ALL scanned events as a
    /// rollup, sharing the one scan. Build-only (no handle); a later matching
    /// collect() reads it back.
    void materialize(dstd::Vector<GroupKey> group_by,
                     dstd::Vector<AggSpec> agg);

    /// Stream the branch's matching events verbatim to `sink`.
    Deferred<ExportStats> export_json(Query predicate, ExportSink& sink);

    /// Stream every scanned event to `sink`, sharing the session's scan.
    /// Metadata records are among them only when the base view selects them,
    /// whatever the other branches read.
    Deferred<ExportStats> export_json(ExportSink& sink);

    /// Equi-join two collect branches on their shared leading group keys, after
    /// the one scan. `left` and `right` must be collect() handles from this
    /// session that group the same way. `n_key` (the number of leading key
    /// columns) is inferred from `left`'s group_by when left as -1. Resolved on
    /// execute(), like every other handle here.
    Deferred<dftracer::utils::dataframe::DataFrame> join(
        Deferred<dftracer::utils::dataframe::DataFrame> left,
        Deferred<dftracer::utils::dataframe::DataFrame> right,
        JoinType how = JoinType::Inner, std::int64_t n_key = -1);

    /// FULL-join two collect branches on their shared leading group keys and
    /// append `delta_<m>`/`pct_<m>` per metric, after the one scan. `baseline`
    /// and `variant` must be collect() handles from this session that group and
    /// aggregate the same way. `n_key` is inferred from `baseline` when -1.
    Deferred<dftracer::utils::dataframe::DataFrame> compare(
        Deferred<dftracer::utils::dataframe::DataFrame> baseline,
        Deferred<dftracer::utils::dataframe::DataFrame> variant,
        std::int64_t n_key = -1);

    /// Fold the branch's matching events into a caller partial `P`, one per
    /// scan worker, reduced by `combine`. The fold gets the event as a
    /// @ref dftracer::utils::json::Value read on demand from one parse of the
    /// line, which each fold and each predicate shares, and the raw JSON bytes
    /// (for verbatim passthrough). The value is the root of the event: it is
    /// valid only inside the call, and reading it again restarts it. `P` must
    /// be default-constructible and a default `P` the identity of combine.
    template <class P>
    Deferred<P> fold(Query predicate,
                     dstd::Function<void(P&, json::Value&, dstd::StringView)> f,
                     dstd::Function<P(P&&, P&&)> combine) {
        return fold_into<P>(std::move(predicate), std::move(f),
                            std::move(combine));
    }

    /// fold() over the events the base view selects, as collect() does: its
    /// filters and phase (data events unless phase() selects metadata).
    template <class P>
    Deferred<P> fold(dstd::Function<void(P&, json::Value&, dstd::StringView)> f,
                     dstd::Function<P(P&&, P&&)> combine) {
        return fold_into<P>(dstd::nullopt, std::move(f), std::move(combine));
    }

    /// fold() overload taking a unified field predicate (F("dur") > 1000).
    /// A predicate that is not index-pushable is an error that the session
    /// keeps: the handle is empty and execute() returns it.
    template <class P>
    Deferred<P> fold(const FieldExpr& predicate,
                     dstd::Function<void(P&, json::Value&, dstd::StringView)> f,
                     dstd::Function<P(P&&, P&&)> combine) {
        dstd::Optional<Query> query = pushable(predicate);
        if (!query) return {};
        return fold<P>(std::move(*query), std::move(f), std::move(combine));
    }

    /// Attach an externally-built Fold to the shared scan. `make` constructs it
    /// with the scan's @ref dstd::StringIntern so ids agree and per-worker
    /// slices merge; `finalize` runs after the scan while the fold is still
    /// alive; its error result ends execute(). Forces a scan (a plugin cannot
    /// be served from a rollup). The fold sees the metadata records that
    /// another branch reads, and skips them itself.
    void attach_fold_factory(dstd::Function<dstd::UniquePtr<detail::Fold>(
                                 dftracer::utils::dstd::StringIntern&)>
                                 make,
                             dstd::Function<dstd::Result<void>()> finalize);

    /// Run `pre` at the start of execute(), before any scan, with the session's
    /// base scan plan; an error it returns ends execute() with it. For work
    /// that must finish before the attached folds see their first batch.
    void attach_pre_scan(dstd::Function<coro::CoroTask<dstd::Result<void>>(
                             const detail::ScanPlan&)>
                             pre);

    /// Offer `q` as a narrowing of this session's shared scan, so the index can
    /// skip chunks the attached fold does not want. APPLIED ONLY when no other
    /// branch is registered: the scan feeds every branch, so narrowing it for
    /// one would starve the rest. execute() decides, because branches may be
    /// added after this call and only it knows the final set.
    void propose_base_prune(Query q);

    /// Scan the base once and run every attached branch, resolving every
    /// Deferred handle returned above. The first error of a registration, a
    /// read or a branch is the result; no handle resolves then.
    coro::CoroTask<dstd::Result<ExportStats>> execute();

   private:
    friend class View;
    friend class ViewSource;
    explicit ViewSession(detail::ScanPlan plan);

    // Branches over a plan built off this session's base; View and
    // ViewSource register them.
    /// Register an aggregation view as a branch, carrying its full plan.
    /// `branch` must be built off this session's base view.
    Deferred<dftracer::utils::dataframe::DataFrame> collect(
        const detail::ScanPlan& branch);

    /// Aggregate `branch` into a serialized partial (opaque bytes) for a
    /// distributed merge, over the shared scan. Merge and resolve later.
    Deferred<dstd::String> aggregate_partial(const detail::ScanPlan& branch);

    /// Materialize the branch's matching events into a @ref
    /// dftracer::utils::dataframe::DataFrame "DataFrame" over the shared scan.
    /// The whole matching set is held in memory, so filter to bound it.
    Deferred<dftracer::utils::dataframe::DataFrame> collect_events(
        const detail::ScanPlan& branch);

    /// Stream the records that `branch` selects to `sink`, whole.
    Deferred<ExportStats> export_records(const detail::ScanPlan& branch,
                                         ExportSink& sink);

    /// Containment over the shared scan: the branch's events buffer into a lean
    /// per-event tuple, and the parallel per-lane nesting pass runs on execute.
    /// call_tree returns the events plus level/parent_id; flamegraph returns
    /// the folded node frame. `partition`/`ts`/`dur`/`name` are named fields
    /// (POD scalar fast path, else captured arg/nested).
    Deferred<dftracer::utils::dataframe::DataFrame> call_tree(
        const detail::ScanPlan& branch,
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name");

    Deferred<dftracer::utils::dataframe::DataFrame> flamegraph(
        const detail::ScanPlan& branch,
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name");

    /// Both containment outputs from ONE buffered fold over the shared scan -
    /// the events buffer once and each lane sorts once, feeding both builders.
    ContainmentHandles containment(
        const detail::ScanPlan& branch,
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name");

    template <class P>
    Deferred<P> fold_into(
        dstd::Optional<Query> predicate,
        dstd::Function<void(P&, json::Value&, dstd::StringView)> f,
        dstd::Function<P(P&&, P&&)> combine) {
        auto out = dstd::make_shared<P>();
        auto partials = dstd::make_shared<dstd::Vector<dstd::SharedPtr<P>>>();
        auto fn = dstd::make_shared<
            dstd::Function<void(P&, json::Value&, dstd::StringView)>>(
            std::move(f));
        attach_fold(
            std::move(predicate),
            [fn, partials]() {
                auto p = dstd::make_shared<P>();
                partials->push_back(p);
                return [fn, p](json::Value& jv, dstd::StringView raw) {
                    (*fn)(*p, jv, raw);
                };
            },
            [partials, out, combine = std::move(combine)]() {
                P acc{};
                for (const auto& p : *partials)
                    acc = combine(std::move(acc), std::move(*p));
                *out = std::move(acc);
                return dstd::Result<void>{};
            });
        return {out, executed_};
    }

    /// Type-erased seam behind fold(): attach one branch to the run. The engine
    /// (BranchHooks etc.) stays internal; defined in the .cpp. `make_consumer`
    /// is called once per scan worker, serially, before the scan starts. With
    /// no predicate the branch takes the base view's selection.
    void attach_fold(
        dstd::Optional<Query> predicate,
        dstd::Function<dstd::Function<void(json::Value&, dstd::StringView)>()>
            make_consumer,
        dstd::Function<dstd::Result<void>()> finalize);
    /// `predicate` as a duql query, or the error it is kept as and nullopt.
    dstd::Optional<Query> pushable(const FieldExpr& predicate);
    /// Add an aggregation branch whose output leads with `key_count` keys.
    Deferred<dftracer::utils::dataframe::DataFrame> add_collect(
        detail::AggBranch branch, std::size_t key_count);
    /// Look up the leading key-column count recorded for a collect branch's
    /// output, or -1 if that output was not a collect() of this session.
    std::int64_t key_count_of(const void* out) const;
    bool add_containment_branch(
        const detail::ScanPlan& branch,
        dstd::Span<const dstd::String> partition, dstd::StringView ts,
        dstd::StringView dur, dstd::StringView name,
        dstd::Span<const dstd::String> group,
        dstd::SharedPtr<dftracer::utils::dataframe::DataFrame> out_ct,
        dstd::SharedPtr<dftracer::utils::dataframe::DataFrame> out_fg,
        dstd::SharedPtr<dstd::String> out_partial = nullptr);
    dstd::SharedPtr<detail::ViewSessionState> state_;
    dstd::SharedPtr<bool> executed_ = dstd::make_shared<bool>(false);
    /// Leading key-column count per collect branch, keyed by its output
    /// pointer, so join()/compare() can infer n_key without the caller passing
    /// it.
    dstd::Vector<dstd::Pair<const void*, std::int64_t>> key_counts_;
    /// Post-scan combines (join/compare), run after every branch finalize in
    /// execute() since they read two already-resolved branch outputs.
    dstd::Vector<dstd::Function<dstd::Result<void>()>> combines_;
};

/// A column of the trace schema and its type, as the index reports it.
struct ColumnInfo {
    dstd::String name;  ///< Dotted leaf path (e.g. "hostname", "pos.x").
    dstd::String type;  ///< "int64", "float64", "string" or "json".
};

/// One path of a View's schema tree, from the index.
struct SchemaLeaf {
    /// The JSON path as the records write it (`io.off`, `hosts.1`).
    dstd::String path;
    /// Observed type: "null", "bool", "int", "uint", "float", "string" or
    /// "mixed"; empty when no file holds the path.
    dstd::String type;
    /// Records holding the path non-null, summed over the files; unset for a
    /// json field at an object or array, which the index does not count.
    dstd::Optional<std::uint64_t> count;
    /// The declared field's name and type; empty when undeclared.
    dstd::String field;
    dstd::String declared_type;
};

/// `leaves` as a JSON array of objects with path, type, count, field and
/// declared_type (null when empty or unset).
dstd::String schema_tree_json(dstd::Span<const SchemaLeaf> leaves);

/// Collects several plans together: record them with collect(), then
/// execute() once. Plans over the same trace base share one scan, as
/// dataframe::collect_all() does; each handle resolves on execute().
class View;

/// A caller branch of a trace scan: registers itself on the session that runs
/// the scan and returns the call that publishes its result once that session
/// has executed, given the scan's stats. The branch sees every event the
/// session scans.
using SessionBranch =
    dstd::Function<dstd::Function<void(const ExportStats&)>(ViewSession&)>;

/// Both containment frames of one buffered fold.
struct ContainmentResult {
    dataframe::DataFrame call_tree;
    dataframe::DataFrame flamegraph;
};

/// Selects the deferred overload of a sink: it returns a @ref
/// dftracer::utils::dataframe::LazyResult "LazyResult" for collect_all() or a
/// session instead of running at once.
struct Lazy {};
inline constexpr Lazy LAZY{};

namespace detail {
template <class T>
coro::CoroTask<dstd::Result<void>> resolve_into(
    dstd::SharedPtr<T> out, typename dataframe::LazyResult<T>::Finish finish,
    dstd::Vector<dataframe::DataFrame> frames) {
    auto value = co_await finish(std::move(frames));
    if (!value) co_return value.error();
    *out = std::move(*value);
    co_return dstd::Result<void>{};
}
/// A View over `plan` with no ops above the scan, for the C ABI.
View view_of(ScanPlan plan);
/// `v`, whose row scan names `columns` as schema columns after its own and
/// still returns every path. `v` must still read raw events. The `scalar`
/// columns read a list or object value as null.
View with_named_columns(const View& v, dstd::Vector<dataframe::Field> columns,
                        dstd::Vector<dstd::String> scalar);
/// `lf` with its event scan naming `names` as columns, null in a row that
/// lacks one, when `lf` is over a scan that listed its columns with no
/// catalog. The ops above the scan read the same columns as before, and a
/// name takes the type a catalog gives it. dstd::nullopt for any other plan,
/// for an op that reads whole rows, or for a name the scan gives no column.
/// With `held_only`, each missing catalog is built first and only the names
/// the catalogs list are named, as an indexed scan does; dstd::nullopt when
/// that names none.
dstd::Optional<dataframe::LazyFrame> name_scan_columns(
    const dataframe::LazyFrame& lf, dstd::Span<const dstd::String> names,
    bool held_only = false);
/// The leaves of `v`'s catalogs as they stand; unlike View::schema_tree it
/// builds none.
dstd::Result<dstd::Vector<SchemaLeaf>> catalog_leaves(const View& v);
/// The scan plan `v` was built over, without the ops above the scan. For a
/// host that needs the files the view reads.
ScanPlan scan_plan_of(const View& v);
/// What a save left in the folder of @ref View::materialize for `v`: no
/// complete view, one that a read of `v` does not take, or one that it takes.
enum class SavedView { None, Other, Match };
dstd::Result<SavedView> saved_view_of(const View& v);
}  // namespace detail

/// Plans registered here run together on execute(), as collect_all() runs
/// them: plans over the same trace files share one scan.
class TraceSession {
   public:
    Deferred<dataframe::DataFrame> collect(dataframe::LazyFrame plan);
    template <class T>
    Deferred<T> collect(dataframe::LazyResult<T> result) {
        auto out = dstd::make_shared<T>();
        add(result.plans(), [out, finish = result.finish()](
                                dstd::Vector<dataframe::DataFrame> frames) {
            return detail::resolve_into<T>(out, finish, std::move(frames));
        });
        return {out, executed_};
    }
    /// tv.sink_json(sink, LAZY) and tv.materialize(LAZY), registered.
    Deferred<ExportStats> sink_json(const View& tv, ExportSink& sink);
    Deferred<ExportStats> materialize(const View& tv);
    /// Collects the registered plans together. The first error of a plan, or
    /// of a result's finish step, is the result; no handle resolves then.
    /// Registering after execute() ends the process.
    coro::CoroTask<dstd::Result<void>> execute();

   private:
    using Resolve = dstd::Function<coro::CoroTask<dstd::Result<void>>(
        dstd::Vector<dataframe::DataFrame>)>;
    struct Pending {
        std::size_t count;
        Resolve resolve;
    };
    void add(dstd::Span<const dataframe::LazyFrame> plans, Resolve resolve);

    dstd::Vector<dataframe::LazyFrame> plans_;
    dstd::Vector<Pending> pending_;
    dstd::SharedPtr<bool> executed_ = dstd::make_shared<bool>(false);
};

/// A lazy, composable view over trace files: a @ref
/// dftracer::utils::dataframe::LazyFrame "LazyFrame" whose source is a trace
/// scan. Generic @ref dftracer::utils::dataframe::LazyFrame "LazyFrame"
/// builders (inherited from @ref LazyOps) record ops that the scan absorbs at
/// plan time, so filters, projections and group-bys reach the index; the trace
/// builders below (event filters, phase, time range, time buckets, group keys,
/// trace aggregates) shape the scan itself. Nothing runs until collect(), which
/// returns the @ref dftracer::utils::dataframe::DataFrame "DataFrame".
///
/// A trace builder shapes the events the scan reads, so it may only follow
/// filters: calling one after any other op is an InvalidArgument error naming
/// that op. A builder that refuses returns a View that keeps the error, as a
/// @ref dftracer::utils::dataframe::LazyFrame "LazyFrame" does: @ref status
/// returns it and every terminal ends with it. So does a View built from files
/// whose index cannot be read. Event filters (query / Query / FieldExpr) always
/// select raw events, even after a trace group_by; an Expr filter follows @ref
/// dftracer::utils::dataframe::LazyFrame "LazyFrame" order.
class View : public dataframe::LazyOps<View> {
   public:
    /// An empty view (no files); collects to an empty result.
    View();

    static View from_file(dstd::Path file_path, dstd::Path index_path = {});
    static View from_files(dstd::Vector<ViewFile> files);
    /// A view over every input form: a file, a directory, a glob (`*`, `?`,
    /// `[...]`, `**`), or a list of them. A directory is scanned as
    /// @ref from_directory does, a file is read whatever its name, and a path
    /// that does not exist and has no wildcard is kept, so the view keeps its
    /// error. The files are those of the inputs in order, each once by device
    /// and inode when there are several inputs; one directory or glob lists its
    /// files sorted by path. A glob that matches nothing adds no file. Each
    /// file's index resolves under `index_dir` (empty = beside the trace);
    /// `format` is
    /// @ref ViewFile::format of every file.
    static coro::CoroTask<View> from_inputs(dstd::Vector<dstd::String> inputs,
                                            dstd::Path index_dir = {},
                                            dstd::String format = "");
    /// Scans `dir` recursively for gzip trace files (*.gz),
    /// sorted by path; index, split and schemas
    /// directories are skipped. Each file's index resolves under
    /// `index_dir` (empty = beside the trace). The files with records must
    /// share one record_schema. A directory that cannot be listed is an Io
    /// error, kept as @ref status. `format` is @ref ViewFile::format of every
    /// file.
    static coro::CoroTask<View> from_directory(dstd::Path dir,
                                               dstd::Path index_dir = {},
                                               dstd::String format = "");

    /// The error this view kept: that of a builder that refused, or of the
    /// files whose index could not be read; success when it holds none.
    dstd::Result<void> status() const;

    using LazyOps<View>::filter;
    using LazyOps<View>::group_by;

    /// On raw events with only filters before it, the fields the scan reads:
    /// any field, indexed or not, and a bare arg name reads that arg as
    /// "args.<key>". Otherwise a projection of the plan's
    /// columns.
    View select(dstd::Vector<dstd::String> names) const;
    View filter(Query q) const;
    View filter(const FieldExpr& pred) const;
    /// Apply the duql pipeline `text` with `params` bound: the leading
    /// `where` stages filter the scan, a leading field-only `select` is the
    /// scan projection, and the later stages run on the scanned columns.
    /// A query that does not compile against this view's columns and record
    /// schema is an InvalidArgument error, kept as @ref status. A query with
    /// an `explain` prefix returns a one-column `plan` view of the plan, one
    /// row per line.
    View duql(dstd::StringView text, const duql::Params& params = {}) const;
    /// Apply the builder pipeline `pipe` with its bound parameters. The input
    /// error of `pipe`, when it holds one, is an InvalidArgument error kept as
    /// @ref status.
    View duql(const duql::Pipe& pipe) const;
    /// Same as duql().
    View query(dstd::StringView text, const duql::Params& params = {}) const {
        return duql(text, params);
    }
    View query(const duql::Pipe& pipe) const { return duql(pipe); }
    /// The plan duql() builds, one step per line; nothing is scanned. The
    /// error is that of duql(). With an `explain analyze` prefix on `text` it
    /// also runs the plan and adds what each stage measured (see
    /// @ref dataframe::LazyFrame::explain_analyze).
    dstd::Result<dstd::String> explain_duql(
        dstd::StringView text, const duql::Params& params = {}) const;
    /// Same as explain_duql().
    dstd::Result<dstd::String> explain_query(
        dstd::StringView text, const duql::Params& params = {}) const {
        return explain_duql(text, params);
    }
    View phase(Phase p) const;
    /// Keep the data events that start in [begin, end) (raw ts). Busy,
    /// concurrency, utilization and active instead take every event that
    /// overlaps the window, clipped to it, and utilization divides by
    /// end - begin. Metadata records are not windowed.
    View time_range(double begin, double end) const;
    /// Key each event by the bucket of its start. Occupancy aggregates clip
    /// an event to every bucket it overlaps instead, and utilization divides
    /// by the bucket width.
    View time_bucket(std::uint64_t interval_us) const;
    View time_bucket(std::uint64_t interval_us, std::uint64_t origin_us) const;
    View time_bucket_min(std::uint64_t interval_us) const;
    /// Grid, in microseconds, that the occupancy aggregates (busy,
    /// concurrency, utilization, active) snap interval edges to; 0 is the
    /// exact union.
    View resolution(std::uint64_t cell_us) const;
    /// Multiplies the ts and dur a dftracer trace outputs by `ns_ratio`.
    /// An InvalidArgument error for a path schema, whose fields declare units,
    /// kept as @ref status.
    View time_scale(double ns_ratio) const;
    View group_by(dstd::Vector<GroupKey> keys) const;
    View agg(dstd::Vector<AggSpec> specs) const;
    View agg(dstd::Vector<FieldAggExpr> exprs) const;
    View agg_numeric_args() const;
    View agg_numeric_args(dstd::Vector<AggSpec> reductions) const;
    /// Read the files as the registered record_schema `id` instead of their
    /// recorded or detected one. An unregistered id is an InvalidArgument
    /// error, kept as @ref status.
    View record_schema(dstd::String id) const;
    View rollup_root(dstd::Path dir) const;
    View views_root(dstd::Path dir) const;
    View cancel_when(dstd::Function<bool()> pred) const;
    /// Spill budget for both the trace aggregation and the @ref
    /// dftracer::utils::dataframe::LazyFrame "LazyFrame" ops.
    View memory_budget(std::uint64_t bytes) const;
    /// Add the counts of every scan this View, and each View derived from it,
    /// runs to `counter`, which must outlive those scans.
    View count_scans(dstd::SharedPtr<ScanCounter> counter) const;
    /// This View over a new scan source of events, so its schema reads the
    /// index as it is now rather than as an earlier schema read found it.
    View rescanned() const;

    /// The error that stops the files' record schema from resolving, such as
    /// files of two record schemas; columns(), column_info() and
    /// schema_tree() return it too.
    dstd::Result<void> schema_status() const;
    /// Index metadata only; no trace event is decoded. The error is that of
    /// the plan, of the record schema or of an index that cannot be read.
    dstd::Result<dstd::Vector<dstd::String>> columns() const;
    dstd::Result<dstd::Vector<ColumnInfo>> column_info() const;
    /// Every path the files hold, with types, counts and the record schema's
    /// declared fields (count 0 when no file holds one), sorted by path, from
    /// the index without scanning records.
    dstd::Result<dstd::Vector<SchemaLeaf>> schema_tree() const;
    TimeMetric time_metric() const;
    /// The spill budget set on this view, in bytes (0 = the default).
    std::uint64_t memory_budget_bytes() const;

    TraceSession session() const { return {}; }

    /// True when this viewer's ops all absorb into an aggregating trace scan.
    bool aggregates() const;

    /// Containment terminals: a plan over the events this viewer selects:
    /// call_tree gives the events plus level/parent_id per lane of
    /// `partition`, flamegraph the events folded by name path. The returned
    /// plan chains like any @ref dftracer::utils::dataframe::LazyFrame
    /// "LazyFrame"; the trace methods end here. Each keeps an InvalidArgument
    /// error naming the first op of this viewer that the terminal cannot take
    /// (anything but absorbed filters and projections), as @ref status.
    dataframe::LazyFrame call_tree(
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name") const;
    dataframe::LazyFrame flamegraph(
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name",
        dstd::Vector<dstd::String> group = {}) const;
    /// Both frames from one buffered fold.
    dataframe::LazyResult<ContainmentResult> containment(
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name",
        dstd::Vector<dstd::String> group = {}) const;

    /// Mergeable partials for a distributed run: merge flamegraph partials
    /// with merge_flamegraph_partials(), aggregate partials with
    /// merge_partials() on a viewer of the same aggregation. A trailing head
    /// before flamegraph_partial caps the scan as in for_each_batch.
    dataframe::LazyResult<dstd::String> flamegraph_partial(
        dstd::Vector<dstd::String> partition = {"pid", "tid"},
        dstd::String ts = "ts", dstd::String dur = "dur",
        dstd::String name = "name",
        dstd::Vector<dstd::String> group = {}) const;
    dataframe::LazyResult<dstd::String> aggregate_partial() const;
    static dataframe::DataFrame merge_flamegraph_partials(
        dstd::Span<const dstd::StringView> partials);
    /// An Aggregation error for a partial that is empty or from another
    /// aggregation, and the error of decoding it.
    dstd::Result<dataframe::DataFrame> merge_partials(
        dstd::Span<const dstd::StringView> partials) const;

    /// @ref ProducerAggregates::Split puts ph=3 groups in their own frame.
    dataframe::LazyResult<IndexRecords> index_records(
        int shard_begin = 0, int shard_end = 4096, ProgressFn progress = {},
        ProducerAggregates producers = ProducerAggregates::Merge) const;
    coro::CoroTask<dstd::Result<IndexRecords>> collect_index_records(
        int shard_begin = 0, int shard_end = 4096, ProgressFn progress = {},
        ProducerAggregates producers = ProducerAggregates::Merge) const;

    /// Sinks run when awaited; the LAZY overloads defer for collect_all() or
    /// a session. sink_json writes the selected events (their projection when
    /// one was absorbed) to `sink`, which must outlive the run. materialize
    /// persists this viewer's result for later reads to serve. The first error
    /// of this view, a read, a write or a fold is the result of a sink that
    /// runs when awaited and the error of collecting a LAZY one.
    coro::CoroTask<dstd::Result<ExportStats>> sink_json(ExportSink& sink) const;
    dataframe::LazyResult<ExportStats> sink_json(ExportSink& sink, Lazy) const;
    /// As sink_json(sink, LAZY), with the plan sharing ownership of `sink`.
    dataframe::LazyResult<ExportStats> sink_json(
        dstd::SharedPtr<ExportSink> sink, Lazy) const;
    /// Writes the selected events as a new indexed trace
    /// (multi-member, re-indexable).
    coro::CoroTask<dstd::Result<ExportStats>> sink_trace(
        TraceWriteOptions opts) const;
    dataframe::LazyResult<ExportStats> sink_trace(TraceWriteOptions opts,
                                                  Lazy) const;
    coro::CoroTask<dstd::Result<ExportStats>> materialize(
        std::uint64_t checkpoint_size = 0, std::uint64_t part_size = 0,
        ProgressFn progress = {}) const;
    dataframe::LazyResult<ExportStats> materialize(
        Lazy, std::uint64_t checkpoint_size = 0, std::uint64_t part_size = 0,
        ProgressFn progress = {}) const;

    /// Writes this viewer's aggregation as ph=2 counter events
    /// (a re-indexable counter trace).
    coro::CoroTask<dstd::Result<ExportStats>> sink_counters(
        ExportSink& sink) const;

    /// This viewer's group_by + agg applied to `variant`'s events as well,
    /// joined on the group key: keys, `l_`/`r_` per metric, then
    /// `delta_`/`pct_` (DataFrame::compare_agg). Both sides over the same
    /// files share one scan.
    dataframe::LazyFrame compare(const View& variant) const;

    /// Low-level scans of this view's events, for callers whose work does not
    /// fit a plan. for_each_batch calls `on_batch(slot, events)` with raw
    /// event lines on worker slots [0, slot_count). `limit` (0 = all), or a
    /// trailing head on this view, stops the scan between batches once that
    /// many events were delivered, so a batch may carry more.
    /// map_batches folds each batch into a per-slot partial and reduces them
    /// with `combine`; a default `P` must be the identity of combine.
    coro::CoroTask<dstd::Result<ExportStats>> for_each_batch(
        dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>
            on_batch,
        std::size_t slot_count, std::uint64_t limit = 0) const;
    template <class P>
    coro::CoroTask<dstd::Result<BatchResult<P>>> map_batches(
        dstd::Function<void(P&, dstd::Span<const dstd::StringView>)> fold,
        dstd::Function<P(P&&, P&&)> combine, std::size_t slot_count,
        std::uint64_t limit = 0) const {
        if (slot_count == 0) slot_count = 1;
        dstd::Vector<P> partials(slot_count);
        // A named callback, not a temporary in the co_await: GCC 11-12 destroy
        // such temporaries twice.
        dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>
            on_batch =
                [&partials, &fold](std::size_t slot,
                                   dstd::Span<const dstd::StringView> events) {
                    fold(partials[slot], events);
                };
        auto scanned =
            co_await for_each_batch(std::move(on_batch), slot_count, limit);
        if (!scanned) co_return scanned.error();
        const ExportStats stats = *scanned;
        P acc = std::move(partials[0]);
        for (std::size_t i = 1; i < partials.size(); ++i)
            acc = combine(std::move(acc), std::move(partials[i]));
        co_return BatchResult<P>{std::move(acc), stats};
    }
    /// Run caller-owned folds over one scan of this view's events, sharing
    /// `intern` so their ids agree and per-worker slices merge.
    coro::CoroTask<dstd::Result<ExportStats>> run_folds(
        dstd::Span<detail::Fold* const> folds,
        dftracer::utils::dstd::StringIntern& intern) const;

    /// The trace self-description, one entry per process, from each file's
    /// "end" event (@ref TraceConfig). Ignores this view's filters.
    dstd::Result<dstd::Vector<TraceConfig>> config() const;
    /// True when sink_json / collect() would take the first-touch pass that
    /// answers the query and builds the index at once, so a caller that would
    /// build the index first can skip that.
    dstd::Result<bool> export_would_bootstrap() const;
    dstd::Result<bool> collect_would_bootstrap() const;
    /// Write merged aggregate_partial() output as counter events, with this
    /// view's aggregation. An Aggregation error for a partial that is empty or
    /// from another aggregation, and the error of decoding it.
    dstd::Result<ExportStats> merge_counter_partials(
        dstd::Span<const dstd::StringView> partials, ExportSink& sink) const;

    /// A caller branch of the scan over this viewer's events, as a plan that
    /// yields no columns; `attach` runs once per collect of the plan. It
    /// shares a batch's scan only when this viewer has no filter, since the
    /// branch sees every event that scan reads. A trailing head caps the scan
    /// as in for_each_batch.
    dataframe::LazyFrame branch(SessionBranch attach) const;
    /// branch() for a branch whose result is a Deferred<T>, such as
    /// plugins::host::Plugins::attach. The result is read from a slot the
    /// plan owns, so collect one such result at a time.
    template <class T>
    dataframe::LazyResult<T> branch(
        dstd::Function<Deferred<T>(ViewSession&)> attach) const {
        auto slot = dstd::make_shared<T>();
        dataframe::LazyFrame plan =
            branch([attach = std::move(attach), slot](ViewSession& s) {
                Deferred<T> h = attach(s);
                return dstd::Function<void(const ExportStats&)>(
                    [h, slot](const ExportStats&) mutable {
                        *slot = std::move(h.get());
                    });
            });
        return {{std::move(plan)}, [slot](dstd::Vector<dataframe::DataFrame>) {
                    return dataframe::detail::ready(std::move(*slot));
                }};
    }

    /// The distributed rollup terminals, over this viewer's
    /// aggregation. The bytes behind `partials` must outlive the task.
    coro::CoroTask<dstd::Result<void>> materialize_partials(
        dstd::Vector<dstd::StringView> partials) const;
    dstd::Result<dstd::Optional<dataframe::DataFrame>> reconstruct_if_cached()
        const;

    /// Materialized-view bookkeeping over this viewer's events. Each returns
    /// the error of a view that is not a plain aggregation or events scan.
    dstd::Result<dstd::Vector<dstd::Path>> mv_source() const;
    /// This view over the records that @ref materialize saves for it: whole
    /// ones, with the metadata records unless the record schema leaves out
    /// others too. The parts of a view that several ranks save hold these.
    View saved_records() const;
    dstd::Result<dstd::Path> materialize_dir() const;
    /// An error too when a trace changed after @ref materialize_dir gave `dir`.
    dstd::Result<void> register_materialized(dstd::PathView dir) const;

    /// Whether the files are dftu.table files: the plan then reads them as a
    /// table, so the trace builders (phase, time range, time buckets, group
    /// keys, trace aggregates and terminals) do not apply to it. When the
    /// files mix tables and traces, the tables are left out and this is false.
    bool is_table() const;
    /// The source of a table view, else null.
    dstd::SharedPtr<const dataframe::Source> table_source() const;

    /// The plan: the trace scan as a source plus the ops above it.
    const dataframe::LazyFrame& lazy() const { return lf_; }
    View with_lazy(dataframe::LazyFrame lf) const;
    /// True while a filter still selects raw events: the scan reads events
    /// and the plan holds nothing but filters. Reads no index.
    bool filters_events() const;

   private:
    // EventsWindow: events, optionally followed by one row window (head /
    // slice), which becomes the scan's offset and limit. EventsHead: the
    // same, but the window may not skip rows.
    enum class Need : std::uint8_t {
        Any,
        Events,
        EventsHead,
        EventsWindow,
        Aggregate
    };

    explicit View(detail::ScanPlan plan);
    View(detail::ScanPlan plan, dataframe::LazyFrame lf);
    View reshape(
        dstd::StringView builder,
        const dstd::Function<detail::ScanPlan(const detail::ScanPlan&)>& step)
        const;
    /// The scan plan with every op of this view absorbed into it, for the
    /// terminal `method`; an InvalidArgument error naming the first op that
    /// stays behind, or the error this view kept.
    dstd::Result<detail::ScanPlan> absorbed(dstd::StringView method,
                                            Need need) const;
    /// This view with `error` kept, unless it holds one.
    View failed(dstd::Error error) const;
    friend View detail::view_of(detail::ScanPlan plan);
    friend View detail::with_named_columns(
        const View& v, dstd::Vector<dataframe::Field> columns,
        dstd::Vector<dstd::String> scalar);
    friend dstd::Result<dstd::Vector<SchemaLeaf>> detail::catalog_leaves(
        const View& v);
    friend detail::ScanPlan detail::scan_plan_of(const View& v);
    friend dstd::Result<detail::SavedView> detail::saved_view_of(const View& v);
    dstd::Result<dstd::Pair<View, dstd::Vector<dstd::String>>> duql_plan(
        dstd::StringView text, const duql::Params& params,
        duql::ExplainMode* mode = nullptr) const;

    detail::ScanPlan plan_;
    dataframe::LazyFrame lf_;
};

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_H
