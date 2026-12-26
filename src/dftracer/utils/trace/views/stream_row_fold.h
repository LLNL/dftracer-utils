// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROW_FOLD_H
#define DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROW_FOLD_H

#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/row_id_pack.h>
#include <dftracer/utils/trace/views/view_plan.h>

#include <atomic>
#include <cstdint>

namespace dftracer::utils::trace::index::plan {
class GroupResolver;
}  // namespace dftracer::utils::trace::index::plan

namespace dftracer::utils::trace::views::detail {

// A turn stays set until the reader retires the unit and returns its slot.
struct ScanWindow {
    explicit ScanWindow(std::size_t count) : units(count), turns(count) {
        turns.front().set();
    }

    coro::AsyncEvent& turn(std::size_t seq) {
        return turns[seq % turns.size()];
    }

    coro::AsyncSemaphore units;
    dstd::Deque<coro::AsyncEvent> turns;
    coro::AsyncSemaphore head{1};
    coro::AsyncEvent stop;
};

std::uint64_t morsel_bytes(const dataframe::Morsel& m);

/// A row-query Fold that pushes each scanned batch as its own Morsel through a
/// shared channel instead of accumulating every event like NativeRowFold.
/// `budget` throttles in-flight (sent but not yet handed on) morsels by byte
/// size, shared across every slice and the consuming cursor. The channel
/// closes once every fold instance (the original plus each slice) releases
/// its producer registration. With a `branch` plan, the fold serves one branch
/// of a shared session scan: it keeps only the events that plan's phase and
/// query select, as its own scan would. Ordered folds send a unit number
/// for late rows and an empty marker at the end of each unit.
class StreamRowFold : public Fold {
   public:
    StreamRowFold(
        dstd::SharedPtr<coro::UnboundedChannel<dataframe::Morsel>> channel,
        dstd::SharedPtr<coro::AsyncSemaphore> budget,
        dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern,
        dstd::Vector<dstd::String> select, double time_scale = 1.0,
        bool keep_metadata = false, bool emit_dyn = false,
        dstd::SharedPtr<const ViewPlan> branch = nullptr,
        dstd::SharedPtr<const std::atomic<bool>> dropped = nullptr,
        bool by_path = false, bool ordered = false,
        dstd::SharedPtr<const JsonColumns> json = nullptr,
        dstd::Vector<dstd::String> named = {},
        dstd::Vector<dstd::String> scalar = {}, ScanWindow* window = nullptr)
        : channel_(std::move(channel)),
          budget_(std::move(budget)),
          intern_(std::move(intern)),
          select_(std::move(select)),
          time_scale_(time_scale),
          keep_metadata_(keep_metadata),
          emit_dyn_(emit_dyn),
          branch_(std::move(branch)),
          dropped_(std::move(dropped)),
          by_path_(by_path),
          window_(ordered ? window : nullptr),
          json_(std::move(json)),
          named_(select_.empty() ? std::move(named)
                                 : dstd::Vector<dstd::String>{}),
          scalar_(std::move(scalar)),
          guard_(channel_.get()) {}

    bool accepts(const ScanShape&) const override { return true; }
    bool needs_args() const override {
        if (keep_metadata_ || emit_dyn_ || by_path_ || json_ ||
            !row_select_is_arg_free(select_))
            return true;
        if (branch_ && branch_->query)
            for (dstd::StringView f : branch_->query->fields())
                if (!query_field_is_arg_free(f)) return true;
        return false;
    }
    bool wants_metadata() const override { return keep_metadata_; }

    dstd::Vector<dstd::String> extra_captures() const override {
        dstd::Vector<dstd::String> fields = select_;
        // An arg the scan names `args.k` is captured by its key, as a query
        // names it; captured as `args.k` it would come as one more column.
        for (const dstd::String& n : named_)
            fields.push_back(!by_path_ && n.starts_with("args.")
                                 ? arg_key_of(dstd::StringView(n).substr(5))
                                 : n);
        if (branch_) add_query_reads(branch_->query, fields);
        return row_fold_extra_captures(fields);
    }

    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<StreamRowFold>(
            channel_, budget_, intern_, select_, time_scale_, keep_metadata_,
            emit_dyn_, branch_, dropped_, by_path_, window_ != nullptr, json_,
            named_, scalar_, window_);
    }

    dstd::Result<void> step(const FoldBatch& batch) override;

    void seal_unit(const ScanUnit& unit) override { end_unit(unit); }
    void drop_unit(const ScanUnit& unit) override { end_unit(unit); }
    void skip_unit(const ScanUnit& unit) override { end_unit(unit); }
    dstd::Result<void> merge(Fold&) override { return {}; }

    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }

    coro::CoroTask<void>* take_pending() override {
        coro::CoroTask<void>* t = pending_;
        pending_ = nullptr;
        return t;
    }

   private:
    void end_unit(const ScanUnit& unit);

    coro::CoroTask<void> send(dataframe::Morsel m, std::uint64_t bytes) {
        if (!window_) {
            co_await budget_->acquire(bytes);
        } else if (bytes) {
            auto& turn = window_->turn(unit_seq_);
            // Late rows never queue ahead of the head for its one free send.
            if (turn.is_set() || !budget_->try_acquire(bytes)) {
                if (!turn.is_set()) co_await turn.wait();
                if (channel_->is_closed()) co_return;
                co_await window_->head.acquire(1);
                m.batch_index = -1;
                bytes = 0;
            }
        }
        const bool sent = co_await channel_->send(std::move(m));
        if (!sent && bytes) budget_->release(bytes);
    }

    dstd::SharedPtr<coro::UnboundedChannel<dataframe::Morsel>> channel_;
    dstd::SharedPtr<coro::AsyncSemaphore> budget_;
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_;
    dstd::Vector<dstd::String> select_;
    double time_scale_;
    bool keep_metadata_;  // phase("metadata"): keep ph=4 records
    bool emit_dyn_;       // auto_numeric_metrics: emit per-batch dyn columns
    dstd::SharedPtr<const ViewPlan> branch_;
    // Set once the consumer let go; the fold then stops sending to it.
    dstd::SharedPtr<const std::atomic<bool>> dropped_;
    bool by_path_;
    ScanWindow* window_;
    std::size_t unit_seq_ = static_cast<std::size_t>(-1);
    std::size_t unit_rows_ = 0;
    dstd::SharedPtr<const JsonColumns> json_;
    // The columns an empty select still reads whole by name.
    dstd::Vector<dstd::String> named_;
    dstd::Vector<dstd::String> scalar_;
    duql::ValueMap qmap_;
    dstd::String qkeys_;
    coro::UnboundedChannel<dataframe::Morsel>::ProducerGuard guard_;

    // Indices of the batch events the filter keeps, reused across step() calls
    // so a batch costs no vector allocation and no FoldEvent copy.
    dstd::Vector<std::uint32_t> kept_;

    // fuse() awaits take_pending()'s task right after step() and before the
    // next step() on this fold, so one reused slot is enough.
    dstd::Optional<coro::CoroTask<void>> pending_task_;
    coro::CoroTask<void>* pending_ = nullptr;
};

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROW_FOLD_H
