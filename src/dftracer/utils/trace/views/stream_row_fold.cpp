// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/stream_row_fold.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::views::detail {

std::uint64_t morsel_bytes(const dataframe::Morsel& m) {
    std::uint64_t total = 0;
    for (const dataframe::Series& c : m.columns) {
        const dataframe::TypeId t = c.type();
        if (c.encoding() == dataframe::Encoding::Dictionary ||
            c.encoding() == dataframe::Encoding::View) {
            total += static_cast<std::uint64_t>(
                dftu_series_buffer_bytes(c.handle()));
        } else if (t == dataframe::TypeId::String ||
                   t == dataframe::TypeId::Binary) {
            const std::int32_t* off = c.offsets();
            total += off ? static_cast<std::uint64_t>(off[c.length()] - off[0])
                         : static_cast<std::uint64_t>(c.length()) * 16;
        } else if (t == dataframe::TypeId::List ||
                   t == dataframe::TypeId::Struct) {
            total += static_cast<std::uint64_t>(c.length()) * 16;
        } else {
            total += dataframe::buffer_bytes(t, c.length());
        }
    }
    return total;
}

dstd::Result<void> StreamRowFold::step(const FoldBatch& batch) {
    if (dropped_ && dropped_->load(std::memory_order_relaxed)) return {};
    const RecordPhase target =
        branch_ ? agg_phase_target(*branch_) : RecordPhase::Unknown;
    const std::size_t total = batch.events.size();
    kept_.clear();
    kept_.reserve(total);
    for (std::size_t i = 0; i < total; ++i) {
        const FoldEvent& ev = batch.events[i];
        const bool k =
            ev.phase != RecordPhase::Unknown &&
            (keep_metadata_ || ev.phase != RecordPhase::Metadata) &&
            (target == RecordPhase::Unknown || ev.phase == target) &&
            (!branch_ || !branch_->query ||
             pod_matches(*branch_->query, ev, *intern_, qmap_, qkeys_));
        if (k) kept_.push_back(static_cast<std::uint32_t>(i));
    }
    if (kept_.empty()) return {};
    const EventRows events = kept_.size() == total
                                 ? EventRows(batch.events)
                                 : EventRows(batch.events, kept_);

    const ColumnSpec spec{select_, time_scale_, emit_dyn_, by_path_,
                          json_,   named_,      scalar_};
    dataframe::Morsel m = events_to_morsel(events, intern_, spec);
    if (batch.unit.seq != unit_seq_) {
        unit_seq_ = batch.unit.seq;
        unit_rows_ = 0;
    }
    // An ordered fold's rows reach the consumer in unit order, which counts
    // them, so only an unordered one numbers them.
    if (ordered_) {
        m.batch_index = static_cast<std::int64_t>(batch.unit.seq);
    } else {
        auto id = pack_row_id(unit_seq_, unit_rows_,
                              static_cast<std::size_t>(m.rows));
        if (!id) return id.error();
        m.set_row_id(*id);
    }
    unit_rows_ += static_cast<std::size_t>(m.rows);

    const std::uint64_t bytes = morsel_bytes(m);
    pending_task_.emplace(send(std::move(m), bytes));
    pending_ = &*pending_task_;
    return {};
}

void StreamRowFold::end_unit(const ScanUnit& unit) {
    if (!ordered_ || (dropped_ && dropped_->load(std::memory_order_relaxed)))
        return;
    dataframe::Morsel end;
    end.batch_index = static_cast<std::int64_t>(unit.seq);
    pending_task_.emplace(send(std::move(end), 0));
    pending_ = &*pending_task_;
}

}  // namespace dftracer::utils::trace::views::detail
