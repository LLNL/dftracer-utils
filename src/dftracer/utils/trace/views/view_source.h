// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_SOURCE_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_SOURCE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>

#include <cstdint>
#include <mutex>

namespace dftracer::utils::trace::views {

/// Cursor over a view's buffered scan result: yields max_rows-sized slices of
/// the buffer, zero-copy. A buffer with any nested (List/Struct) column
/// - a histogram agg produces one - is handed out as a single whole morsel
/// instead, since concat_columns can't rejoin a nested column across chunks.
class ViewCursor : public dftracer::utils::dataframe::Cursor {
   public:
    explicit ViewCursor(
        dstd::SharedPtr<const dftracer::utils::dataframe::DataFrame> buf)
        : buf_(std::move(buf)) {}

    coro::CoroTask<dftracer::utils::dataframe::MorselResult> next(
        std::int64_t max_rows) override;

   private:
    bool has_nested_column() const;

    dstd::SharedPtr<const dftracer::utils::dataframe::DataFrame> buf_;
    std::int64_t offset_ = 0;
    std::int64_t next_index_ = 0;
    mutable dstd::Optional<bool> nested_;
};

/// What a trace source yields: its view's events or aggregate, or one of the
/// trace terminals over the view's events.
enum class TraceOutput : std::uint8_t {
    Events,
    CallTree,
    Flamegraph,
    FlamegraphPartial,
    AggregatePartial,
    ExportJson,
    Branch
};

/// Adapts a scan plan as a LazyFrame Source, so a View can build a
/// LazyFrame without running the scan. An aggregation buffers one cached run
/// of the plan; a plain row query (see can_stream_rows) streams
/// instead, so collect() never buffers the whole matching set.
class ViewSource : public dftracer::utils::dataframe::Source {
   public:
    /// `emit_dyn` makes the streaming cursor add the per-morsel
    /// auto-numeric-arg columns (the aggregation engine's single-scan dyn
    /// feed); it is independent of the plan's row-query classification.

    explicit ViewSource(detail::ScanPlan plan, bool emit_dyn = false)
        : plan_(std::move(plan)),
          view_budget_(plan_->memory_budget),
          emit_dyn_(emit_dyn) {}

    /// A trace terminal over `view` as a plan leaf. A containment output
    /// takes `tree`; ExportJson writes to `sink` and yields its ExportStats as
    /// one row. A partial yields one
    /// Binary row named "partial". Terminal leaves absorb nothing: the ops
    /// above them apply to the terminal's frame.
    ViewSource(detail::ScanPlan plan, TraceOutput output,
               ContainmentArgs tree = {},
               dstd::SharedPtr<ExportSink> sink = nullptr)
        : plan_(std::move(plan)),
          view_budget_(plan_->memory_budget),
          output_(output),
          tree_(std::move(tree)),
          sink_(std::move(sink)) {}

    /// A caller branch of the scan as a plan leaf that yields no columns.
    ViewSource(detail::ScanPlan plan, SessionBranch branch)
        : plan_(std::move(plan)),
          view_budget_(plan_->memory_budget),
          output_(TraceOutput::Branch),
          branch_(std::move(branch)) {}

    /// The raw row scan the view's own aggregation engine groups over. It
    /// never absorbs a group-by: that group-by is the view's execution, and
    /// absorbing it would recurse into the same engine.
    static dstd::SharedPtr<ViewSource> engine_scan(detail::ScanPlan raw,
                                                   bool emit_dyn) {
        auto s = dstd::make_shared<ViewSource>(std::move(raw), emit_dyn);
        s->absorb_aggregation_ = false;
        return s;
    }

    dftracer::utils::dataframe::Schema schema() const override;
    const dftracer::utils::dataframe::DataFrame* as_frame() const override;
    /// An event scan returns every path a batch decodes, declared or not.
    bool undeclared_columns() const override {
        return output_ == TraceOutput::Events;
    }
    /// A column named at the scan that no index typed yet.
    bool named_in_rest(dstd::StringView name) const override;
    /// The columns the indexes of the files list, built first when a file has
    /// none; dstd::nullopt for a scan that is no event scan or an index that
    /// cannot be built.
    dstd::Optional<dstd::Vector<dstd::String>> held_names() const override;
    /// A source over `plan`, made from this one's, that absorbed as much.
    dstd::SharedPtr<ViewSource> over(detail::ScanPlan plan) const;

    /// The smaller of `bytes` and the budget of the view holds.
    dstd::SharedPtr<const dftracer::utils::dataframe::Source>
    with_memory_budget(std::uint64_t bytes) const override;

    /// A row query absorbs a filter (the same translation scan() applies, run
    /// at plan time), a plain column projection, and a group-by on fixed
    /// event fields with simple numeric aggregates. Sort, top-k and limits
    /// stay with the engine above the scan.
    dstd::Optional<dftracer::utils::dataframe::SourceApplication> apply_filter(
        const dftracer::utils::dataframe::Expr& predicate) const override;
    dstd::Optional<dftracer::utils::dataframe::SourceApplication>
    apply_projection(dstd::Span<const dftracer::utils::dataframe::NamedExpr>
                         exprs) const override;
    dstd::Optional<dftracer::utils::dataframe::SourceApplication>
    apply_aggregation(
        const dftracer::utils::dataframe::AggregateSpec& spec) const override;

    /// Distinct rows by `subset` over a streamable row query: the scan keeps,
    /// per worker, the first row of each key and merges by (unit, row) order,
    /// so the result is the host `unique` row for row. Refuses (nullopt) a
    /// non-row or non-Events query, a plan with a sort, top-k, limit or
    /// offset, dynamic columns, a `subset` name the source lacks, and a key
    /// column the event does not hold as a plain field or arg (io_cat,
    /// acc_pat, window, clip, list and agg-engine tokens); the host cursor
    /// then handles it.
    dstd::Optional<dftracer::utils::dataframe::SourceApplication>
    apply_distinct(dstd::Span<const dstd::String> subset) const override;

    /// Equal for sources that read the same files with the same scan
    /// settings (time range and scale, metadata, index roots, spill budget),
    /// so they can share one ViewSession scan. Branch-local shape (filters,
    /// phase, group-by, aggregates, select, time bucket) is not part of it.
    /// None for a plan the session cannot run as a branch.
    dstd::Optional<dstd::String> batch_key() const override;
    coro::CoroTask<
        dstd::Result<dstd::Vector<dftracer::utils::dataframe::DataFrame>>>
    collect_batch(
        dstd::Vector<dstd::SharedPtr<const dftracer::utils::dataframe::Source>>
            members) const override;

    /// Row members stream as branches of one ViewSession scan; an aggregation
    /// member arrives as one frame once the scan ends. dstd::nullopt when a
    /// member's rows cannot stream (a select that needs the name resolver).
    /// Only members with streams_in_batch() are offered.
    dstd::Result<dstd::Optional<
        dstd::Vector<dstd::UniquePtr<dftracer::utils::dataframe::Cursor>>>>
    open_batch(
        dstd::Vector<dstd::SharedPtr<const dftracer::utils::dataframe::Source>>
            members,
        std::uint64_t memory_budget) const override;

    /// False for a row query whose rows cannot stream as a branch.
    bool streams_in_batch() const override;
    /// True for an export into a sink and for a caller's branch.
    bool has_output() const override;

    struct Batch {
        dstd::Vector<dftracer::utils::dataframe::DataFrame> frames;
        ExportStats stats;
    };
    /// Run `members`, which share one batch_key(), as branches of one
    /// ViewSession: an aggregation as collect(), a row query as
    /// collect_events().
    static coro::CoroTask<dstd::Result<Batch>> run_batch(
        dstd::Vector<dstd::SharedPtr<const ViewSource>> members);

    /// The plan this source scans.
    const detail::ScanPlan& scan_plan() const { return plan_; }
    TraceOutput output() const { return output_; }
    /// Push projection into the plan's select and each translatable predicate
    /// into its query (reported Exact - the scan filters events, not just
    /// prunes I/O); the untranslatable rest stay No for the engine to apply.
    dstd::Result<dftracer::utils::dataframe::ScanResult> scan(
        const dftracer::utils::dataframe::ScanRequest& req) const override;

   private:
    /// The session every member of a batch shares: their files and scan
    /// settings, with the smallest budget and no member's own shape. The scan
    /// ends early once `cancelled` returns true.
    static ViewSession base_session(dstd::Span<const ViewSource* const> members,
                                    dstd::Function<bool()> cancelled = {});

    /// Register each member not in `skip` as a branch of `session`; the i-th
    /// call reads member i's frame once the session has executed.
    static dstd::Vector<dstd::Function<
        dftracer::utils::dataframe::DataFrame(const ExportStats&)>>
    add_branches(ViewSession& session,
                 dstd::Span<const ViewSource* const> members,
                 dstd::Span<const std::uint8_t> skip);

    dstd::Result<dftracer::utils::dataframe::Schema> compute_schema() const;

    /// apply_aggregation, with `fixed_keys` grouping an event field such as
    /// pid by the trace aggregation's own key.
    dstd::Optional<dftracer::utils::dataframe::SourceApplication> aggregation(
        const dftracer::utils::dataframe::AggregateSpec& spec,
        bool fixed_keys) const;

    /// A row query with no sort/topk/pagination/select - the post-scan ops
    /// run_collect_rows applies after the fuse, which streaming cannot.
    bool can_stream_rows() const;

    /// True when this source buffers its result but still knows its columns
    /// without scanning (a distinct row query over a fixed select), so
    /// schema()/names() never run the scan at plan time.
    bool static_schema() const;

    /// Best-effort column list for the streaming source's schema(), from index
    /// metadata rather than a scan.
    dstd::Result<dstd::Vector<dstd::String>> row_schema() const;

    /// Open a bounded-channel streaming cursor over `v` (a row query). Used by
    /// scan() once projection + filters are folded into `v`. `fnames` is the
    /// column list the cursor's morsels carry (schema() when no projection
    /// was pushed), so the returned cursor's narrow() can translate a
    /// predicate positional against it the same way scan() does.
    dstd::UniquePtr<dftracer::utils::dataframe::Cursor> open_stream(
        const detail::ScanPlan& v, std::uint64_t memory_budget,
        dstd::Vector<dstd::String> fnames) const;

    /// The frame of a scan of this source's own, kept after the first; an
    /// error is not kept, so the next call runs the scan again.
    dstd::Result<dstd::SharedPtr<const dftracer::utils::dataframe::DataFrame>>
    buffer() const {
        auto held = buf_.get();
        if (!held) {
            auto frame = run_alone().get();
            if (!frame) return frame.error();
            dstd::SharedPtr<const dftracer::utils::dataframe::DataFrame> read =
                dstd::make_shared<const dftracer::utils::dataframe::DataFrame>(
                    std::move(*frame));
            // The first of two reads at once stays: as_frame() handed out a
            // plain pointer to it.
            buf_.update([&](const auto& kept) {
                held = kept ? kept : read;
                return held;
            });
        }
        return held;
    }

    /// This source's frame from a scan of its own.
    coro::CoroTask<dstd::Result<dftracer::utils::dataframe::DataFrame>>
    run_alone() const;

    detail::ScanPlan plan_;
    /// The plan that with_memory_budget() made `plan_` from, else `plan_`.
    detail::ScanPlan origin_ = plan_;
    /// The budget of the plan before with_memory_budget() changed it. Plans
    /// over one view share a scan whatever their own budgets are.
    std::uint64_t view_budget_ = 0;
    TraceOutput output_ = TraceOutput::Events;
    ContainmentArgs tree_;
    dstd::SharedPtr<ExportSink> sink_;
    SessionBranch branch_;
    bool emit_dyn_ = false;
    // Fingerprints of the predicates already absorbed, so offering one again
    // answers "no change".
    dstd::Vector<std::uint64_t> applied_filters_;
    bool absorb_aggregation_ = true;
    // A distinct row scan: buffered, keyed on these positions of `select`
    // (empty when not a distinct scan). Set once by apply_distinct().
    bool distinct_ = false;
    dstd::Vector<std::int64_t> distinct_key_idx_;
    mutable detail::LockedSharedPtr<const dftracer::utils::dataframe::DataFrame>
        buf_;
    // The source never changes, so its schema (index metadata reads for a row
    // query, the buffered result otherwise) is computed once.
    mutable std::mutex schema_mu_;
    /// Set under schema_mu_, and read without it.
    mutable detail::LockedSharedPtr<const dftracer::utils::dataframe::Schema>
        schema_;
};

namespace detail {

/// A partial as the one-row frame a partial terminal yields, and back.
dftracer::utils::dataframe::DataFrame partial_frame(dstd::StringView partial);
dstd::String partial_of(const dftracer::utils::dataframe::DataFrame& frame);

/// ExportStats as the one-row frame a sink terminal yields, and back.
dftracer::utils::dataframe::DataFrame stats_frame(const ExportStats& stats);
ExportStats stats_of(const dftracer::utils::dataframe::DataFrame& frame);

}  // namespace detail

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_SOURCE_H
