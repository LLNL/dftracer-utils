// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_ENGINE_AGG_FOLD_H
#define DFTRACER_UTILS_TRACE_VIEWS_ENGINE_AGG_FOLD_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/row_id_pack.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_scan.h>

#include <algorithm>
#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::views::detail {

// The dataframe-engine aggregation as a Fold on the fused scan: one mergeable
// AggState per slice, accumulated per batch through build_agg_input_frame (the
// same derivation the streaming collect uses), merged with agg_merge. The
// per-event phase/metadata/query filter mirrors the collect path so the same
// events reach the aggregation.
class EngineAggFold : public UnitlessFold {
   public:
    EngineAggFold(const ViewPlan& plan,
                  const dftracer::utils::dstd::StringIntern& intern,
                  AggInputSpec spec, bool apply_query = false)
        : plan_(&plan),
          intern_(&intern),
          spec_(std::move(spec)),
          lowered_(dftracer::utils::dataframe::lower_group_aggs(spec_.gaggs)),
          phase_target_(agg_phase_target(plan)),
          keep_metadata_(metadata_rows(plan)),
          apply_query_(apply_query && plan.query.has_value()),
          resolver_(spec_.transform_wants_resolver ? ensure_resolver(plan)
                                                   : nullptr),
          numbered_(any_op(dftracer::utils::dataframe::agg_picks_a_row)),
          ordered_(any_op(dftracer::utils::dataframe::agg_needs_row_order)),
          state_(dftracer::utils::dataframe::agg_new(lowered_.specs,
                                                     spec_.dyn_specs)) {}

    bool accepts(const ScanShape&) const override { return true; }

    // Marking too few args silently drops fields, so stay conservative.
    bool needs_args() const override {
        if (plan_->auto_numeric_metrics || !plan_->computed.empty())
            return true;
        for (const auto& gk : plan_->group_by)
            if (gk.kind == GroupKey::Kind::Arg ||
                gk.kind == GroupKey::Kind::Field)
                return true;
        for (const auto& spec : plan_->agg) {
            if (!arg_free_field(spec.field)) return true;
            if (spec.op == AggOp::ArgMax && !arg_free_field(spec.by))
                return true;
        }
        // A predicated collect filters per event, so the scan must carry any
        // arg field the predicate reads (cat/name/pid/... are arg-free).
        if (apply_query_ && plan_->query)
            for (dstd::StringView f : plan_->query->fields())
                if (!arg_free_field(dstd::String(f))) return true;
        return false;
    }

    // A computed column reads its inputs as a row scan would, a root key
    // of a pfw record included.
    dstd::Vector<dstd::String> extra_captures() const override {
        dstd::Vector<dstd::String> inputs;
        for (const ComputedColumn& c : plan_->computed)
            inputs.insert(inputs.end(), c.inputs.begin(), c.inputs.end());
        return row_fold_extra_captures(inputs);
    }

    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<EngineAggFold>(*plan_, *intern_, spec_,
                                                apply_query_);
    }

    dstd::Result<void> step(const FoldBatch& batch) override {
        dstd::Vector<FoldEvent> keep =
            select_events(batch, [&](const FoldEvent& ev) {
                if (ev.phase == RecordPhase::Metadata && !keep_metadata_ &&
                    phase_target_ != RecordPhase::Metadata)
                    return false;
                if (phase_target_ != RecordPhase::Unknown &&
                    ev.phase != phase_target_)
                    return false;
                if (apply_query_ &&
                    !pod_matches(*plan_->query, ev, *intern_, qmap_, qkeys_))
                    return false;
                if (ev.phase == RecordPhase::Aggregated)
                    saw_call_totals_ = true;
                return true;
            });
        if (keep.empty()) return {};
        auto f = build_agg_input_frame(keep, *intern_, spec_, resolver_.get());
        if (!f) return f.error();
        if (numbered_) {
            auto started = start_rows(batch.unit.seq, keep.size());
            if (!started) return started.error();
        }
        return dftracer::utils::dataframe::agg_accumulate_chunk(
            *state_, *f, spec_.group_key_names, lowered_.value_names,
            spec_.emit_dyn ? spec_.dyn_prefix : dstd::String());
    }

    dstd::Result<void> merge(Fold& other) override {
        auto& o = static_cast<EngineAggFold&>(other);
        saw_call_totals_ = saw_call_totals_ || o.saw_call_totals_;
        if (!ordered_) {
            dftracer::utils::dataframe::agg_merge(*state_, *o.state_);
            return {};
        }
        o.close_part();
        for (auto& part : o.parts_) parts_.push_back(std::move(part));
        o.parts_.clear();
        return {};
    }

    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        settle();
        co_return true;
    }

    /// Whether the fold took a producer aggregate (ph 3) as one row.
    bool saw_call_totals() const { return saw_call_totals_; }

    /// The merged partial; the caller finalizes, serializes, or merges it.
    dftracer::utils::dataframe::AggState& state() {
        settle();
        return *state_;
    }

    /// Hands the state over; the fold takes no more events afterwards.
    dftracer::utils::dataframe::AggStatePtr take_state() {
        settle();
        return std::move(state_);
    }

   private:
    // A run of units, in scan order, that one state holds.
    struct Part {
        std::size_t first_seq;
        dftracer::utils::dataframe::AggStatePtr state;
    };
    static constexpr std::size_t NO_UNIT = static_cast<std::size_t>(-1);

    bool any_op(bool (*pred)(dftracer::utils::dataframe::AggOp)) const {
        return std::any_of(lowered_.specs.begin(), lowered_.specs.end(),
                           [&](const auto& s) { return pred(s.op); }) ||
               std::any_of(spec_.dyn_specs.begin(), spec_.dyn_specs.end(),
                           [&](const auto& s) { return pred(s.op); });
    }

    // Numbers the next `rows` rows of unit `seq` after the rows of the units
    // before it. When the ops need row order, a unit that does not follow the
    // held run starts a new part.
    dstd::Result<void> start_rows(std::size_t seq, std::size_t rows) {
        if (seq != unit_seq_) {
            if (ordered_ && unit_seq_ != NO_UNIT && seq != unit_seq_ + 1) {
                close_part();
                state_ = dftracer::utils::dataframe::agg_new(lowered_.specs,
                                                             spec_.dyn_specs);
            }
            if (ordered_ && part_seq_ == NO_UNIT) part_seq_ = seq;
            unit_seq_ = seq;
            unit_rows_ = 0;
        }
        auto base = pack_row_id(seq, unit_rows_, rows);
        if (!base) return base.error();
        dftracer::utils::dataframe::agg_set_row_base(*state_, *base);
        unit_rows_ += rows;
        return {};
    }

    void close_part() {
        if (part_seq_ == NO_UNIT) return;
        parts_.push_back(Part{part_seq_, std::move(state_)});
        part_seq_ = NO_UNIT;
        unit_seq_ = NO_UNIT;
    }

    // Merges the parts in scan order into one state.
    void settle() {
        if (parts_.empty()) return;
        close_part();
        std::sort(parts_.begin(), parts_.end(),
                  [](const Part& a, const Part& b) {
                      return a.first_seq < b.first_seq;
                  });
        state_ = std::move(parts_.front().state);
        for (std::size_t i = 1; i < parts_.size(); ++i)
            dftracer::utils::dataframe::agg_merge(*state_, *parts_[i].state);
        parts_.clear();
    }

    static bool arg_free_field(dstd::StringView f) {
        return f.empty() || f == "ts" || f == "dur" || f == "te" ||
               f == "cat" || f == "name" || f == "pid" || f == "tid" ||
               f == "fhash" || f == "hhash";
    }

    const ViewPlan* plan_;
    const dftracer::utils::dstd::StringIntern* intern_;
    AggInputSpec spec_;
    dftracer::utils::dataframe::LoweredGroupAggs lowered_;
    RecordPhase phase_target_;
    bool keep_metadata_;
    bool apply_query_ = false;
    bool saw_call_totals_ = false;
    dstd::SharedPtr<const dftracer::utils::trace::index::plan::GroupResolver>
        resolver_;
    bool numbered_ = false;
    bool ordered_ = false;
    dftracer::utils::dataframe::AggStatePtr state_;
    std::size_t part_seq_ = NO_UNIT;
    std::size_t unit_seq_ = NO_UNIT;
    std::size_t unit_rows_ = 0;
    dstd::Vector<Part> parts_;
    duql::ValueMap qmap_;
    dstd::String qkeys_;
};

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_ENGINE_AGG_FOLD_H
