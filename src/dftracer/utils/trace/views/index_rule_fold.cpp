// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/index_rule_fold.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view_agg_partials.h>
#include <dftracer/utils/trace/views/view_scan.h>

#include <array>
#include <utility>

namespace dftracer::utils::trace::views::detail {

IndexRuleFold::Rules::Rules(const ViewPlan& p, AggInputSpec s, AggQuery q,
                            dftracer::utils::dstd::StringIntern& read,
                            bool filter)
    : texts(),
      query(std::move(q)),
      events(query, read, texts),
      spec(std::move(s)),
      plan(&p),
      apply_query(filter) {}

IndexRuleFold::IndexRuleFold(Key, dstd::SharedPtr<Rules> rules)
    : rules_(std::move(rules)), folder_(rules_->events, rows_, stats_) {}

dstd::Result<dstd::UniquePtr<IndexRuleFold>> IndexRuleFold::make(
    const ViewPlan& plan, AggQuery query,
    dftracer::utils::dstd::StringIntern& scan_intern, bool apply_query) {
    auto spec = make_agg_input_spec(plan);
    if (!spec) return spec.error();
    auto rules = dstd::make_shared<Rules>(
        plan, std::move(*spec), std::move(query), scan_intern, apply_query);
    return dstd::make_unique<IndexRuleFold>(Key{}, std::move(rules));
}

dstd::Vector<dstd::String> IndexRuleFold::extra_captures() const {
    dstd::Vector<dstd::String> reads;
    if (rules_->apply_query) add_query_reads(rules_->plan->query, reads);
    return row_fold_extra_captures(reads);
}

dstd::UniquePtr<Fold> IndexRuleFold::slice() const {
    return dstd::make_unique<IndexRuleFold>(Key{}, rules_);
}

dstd::Result<void> IndexRuleFold::step(const FoldBatch& batch) {
    const bool filter = rules_->apply_query && rules_->plan->query.has_value();
    for (const FoldEvent& ev : batch.events) {
        if (filter && !pod_matches(*rules_->plan->query, ev,
                                   rules_->events.read, qmap_, qkeys_))
            continue;
        folder_.add_event(ev, nullptr);
    }
    return {};
}

dstd::Result<void> IndexRuleFold::merge(Fold& other) {
    auto& o = static_cast<IndexRuleFold&>(other);
    rows_.reserve(rows_.size() + o.rows_.size());
    for (auto& [key, partial] : o.rows_) {
        auto it = rows_.find(key);
        if (it == rows_.end())
            rows_.emplace(key, std::move(partial));
        else
            it->second.merge(partial);
    }
    o.rows_ = AggQueryResult::Rows();
    stats_.events_read += o.stats_.events_read;
    return {};
}

coro::CoroTask<dstd::Result<bool>> IndexRuleFold::finalize(const CoverageSet&) {
    state_ = seed_rows(*rules_->plan, rules_->spec, rules_->query,
                       rules_->texts, rows_);
    rows_ = AggQueryResult::Rows();
    co_return true;
}

coro::CoroTask<dstd::Result<dataframe::AggStatePtr>> rule_scan_collect(
    const ViewPlan& plan, AggQuery query) {
    dstd::StringIntern intern;
    auto made = IndexRuleFold::make(plan, std::move(query), intern,
                                    /*apply_query=*/false);
    if (!made) co_return made.error();
    auto vdef = make_vdef(plan, /*for_aggregation=*/true);
    if (!vdef) co_return vdef.error();
    std::array<Fold*, 1> folds{made->get()};
    auto fused = co_await fuse(plan, *vdef, folds, intern);
    if (!fused) co_return fused.error();
    co_return (*made)->take_state();
}

}  // namespace dftracer::utils::trace::views::detail
