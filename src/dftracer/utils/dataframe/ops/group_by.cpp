// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash_map.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe::ops {

using namespace lazy_internal;

namespace {

constexpr std::int64_t FIRST_SLICE_ROWS = 1024;

// The groups agg_merge_many gives a thread at a time.
constexpr std::int64_t MERGE_GRAIN = 1024;

constexpr double SUM_LIMIT = std::numeric_limits<double>::max();

std::atomic<std::uint64_t> g_group_columns_runs{0};

}  // namespace

std::uint64_t group_columns_runs() {
    return g_group_columns_runs.load(std::memory_order_relaxed);
}

#if DFTRACER_UTILS_TEST_PROBES
GroupByProbe& group_by_probe() {
    static GroupByProbe probe;
    return probe;
}
#endif

GroupByOp::GroupByOp(Bound, GroupBySpec spec, std::uint64_t budget,
                     std::int64_t morsel_rows)
    : in_(std::move(spec)),
      budget_(within_hard_cap(budget)),
      morsel_rows_(morsel_rows),
      slice_rows_(has_cap(budget_)
                      ? std::min<std::int64_t>(morsel_rows, FIRST_SLICE_ROWS)
                      : morsel_rows) {}

dstd::Result<dstd::UniquePtr<GroupByOp>> GroupByOp::bind(
    GroupBySpec spec, std::uint64_t budget, std::int64_t morsel_rows) {
    auto op = dstd::make_unique<GroupByOp>(Bound{}, std::move(spec), budget,
                                           morsel_rows);
    const dstd::Vector<dstd::String>& sch = op->in_.columns;
    auto index_in = [&](dstd::StringView n) {
        return require_col(sch, n, "group_by");
    };
    op->key_idx_.reserve(op->in_.keys.size());
    for (const dstd::String& k : op->in_.keys) {
        auto at = index_in(k);
        if (!at) return at.error();
        op->key_idx_.push_back(*at);
    }
    dstd::HashMap<dstd::String, std::int32_t> dedup;
    dstd::Optional<dstd::Error> resolve_error;
    auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
        dstd::String key = agg_value_key(name, raw);
        auto it = dedup.find(key);
        if (it != dedup.end()) return it->second;
        const std::int32_t idx =
            static_cast<std::int32_t>(op->value_idx_.size());
        auto at = index_in(name);
        if (!at) {
            if (!resolve_error) resolve_error = at.error();
            return 0;
        }
        op->value_idx_.push_back(*at);
        dedup.emplace(std::move(key), idx);
        return idx;
    };
    op->specs_.reserve(op->in_.aggs.size());
    for (const GroupAgg& a : op->in_.aggs)
        op->specs_.push_back(*lower_group_agg(a, resolve));
    if (resolve_error) return *resolve_error;

    // Dyn columns are the prefix-tagged plan columns, and the
    // prefix-tagged fields of the rest column.
    const dstd::String& prefix = op->in_.dyn_prefix;
    if (!op->in_.dyn.empty() && !prefix.empty()) {
        for (std::size_t i = 0; i < sch.size(); ++i)
            if (sch[i].rfind(prefix, 0) == 0)
                op->dyn_columns_.emplace_back(static_cast<int>(i),
                                              sch[i].substr(prefix.size()));
        op->rest_dyn_ = has_rest(sch);
    }
    for (const AggDynSpec& d : op->in_.dyn)
        if (d.op == AggOp::Sum || d.op == AggOp::Mean) op->dyn_sums_ = true;
    op->open();
    return op;
}

dstd::UniquePtr<GroupByOp> GroupByOp::bind(dstd::Span<const dstd::String> keys,
                                           std::size_t values,
                                           dstd::Vector<AggSpec> specs,
                                           std::uint64_t budget,
                                           std::int64_t morsel_rows) {
    GroupBySpec spec;
    spec.keys.assign(keys.begin(), keys.end());
    auto op = dstd::make_unique<GroupByOp>(Bound{}, std::move(spec), budget,
                                           morsel_rows);
    op->key_idx_.resize(keys.size());
    std::iota(op->key_idx_.begin(), op->key_idx_.end(), 0);
    op->value_idx_.resize(values);
    std::iota(op->value_idx_.begin(), op->value_idx_.end(),
              static_cast<int>(keys.size()));
    op->specs_ = std::move(specs);
    op->open();
    return op;
}

void GroupByOp::open() {
    sum_cols_ = agg_float_sum_columns(specs_);
    shape_ = agg_new(specs_, in_.dyn);
    serial_ = agg_specs_serial(specs_);
    for (const AggSpec& sp : specs_) {
        if (sp.op != AggOp::Udaf) continue;
        const auto add = [&](std::int32_t v) {
            if (v >= 0)
                udaf_idx_.push_back(value_idx_[static_cast<std::size_t>(v)]);
        };
        add(sp.value_col);
        for (const std::int32_t v : sp.args) add(v);
    }
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().runs.fetch_add(1);
#endif
}

// Whether the fold reads text held by reference in column `at`. A UDAF takes
// flat columns, and a copy that it makes under a hard cap asks for room while
// the run holds the room of the fold.
bool GroupByOp::reads_by_ref(int at) const {
    return memory::explicit_hard_cap() == 0 ||
           std::find(udaf_idx_.begin(), udaf_idx_.end(), at) == udaf_idx_.end();
}

bool GroupByOp::reads_as_is(int at, const Series& c) const {
    return reads_by_ref(at) ? in_place_keep(c) : c.encoding() == Encoding::Flat;
}

std::size_t GroupByOp::copy_bytes(int at, const Series& c) const {
    return reads_as_is(at, c) ? 0 : spill::flat_bytes(c);
}

dstd::Result<void> GroupByOp::make_flat(Morsel& m) const {
    const auto each = [&](dstd::Span<const int> at) -> dstd::Result<void> {
        for (const int i : at) {
            Series& c = m.columns[static_cast<std::size_t>(i)];
            if (reads_as_is(i, c)) continue;
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                const std::size_t need = spill::flat_bytes(c);
                room = memory::detail::current_pool().try_reserve(need);
                if (!room)
                    return dstd::Unexpected(
                        dstd::Error::from_format<"group by: no memory for {} "
                                                 "bytes of flat rows">(
                            dstd::Condition::OutOfMemory, need));
            }
            c = flat_or_ref(c, reads_by_ref(i));
        }
        return {};
    };
    auto made = each(key_idx_);
    if (made) made = each(value_idx_);
    for (std::size_t d = 0; made && d < dyn_columns_.size(); ++d)
        made = each(dstd::Span<const int>(&dyn_columns_[d].first, 1));
    return made;
}

// The columns of a morsel at `at`, in order.
dstd::Vector<const Series*> GroupByOp::pick(const Morsel& m,
                                            dstd::Span<const int> at) const {
    dstd::Vector<const Series*> out;
    out.reserve(at.size());
    for (int i : at) out.push_back(&m.columns[static_cast<std::size_t>(i)]);
    return out;
}

// The dyn inputs of a morsel; `rest` holds the fields read out of its
// rest column and must outlive them.
dstd::Vector<AggDynInput> GroupByOp::dyn_inputs(const Morsel& m,
                                                DataFrame& rest) const {
    dstd::Vector<AggDynInput> dyn;
    if (rest_dyn_) rest = rest_fields(m.columns.back());
    dyn.reserve(dyn_columns_.size() + rest.columns.size());
    for (const auto& [ci, name] : dyn_columns_)
        dyn.push_back({name, &m.columns[static_cast<std::size_t>(ci)]});
    for (std::size_t i = 0; i < rest.columns.size(); ++i)
        if (rest.names[i].view().rfind(in_.dyn_prefix, 0) == 0)
            dyn.push_back({dstd::String{rest.names[i].view().substr(
                               in_.dyn_prefix.size())},
                           &rest.columns[i]});
    return dyn;
}

// The most a fresh partial grows to when it folds `m`.
std::size_t GroupByOp::fold_need(const Morsel& m) const {
    std::size_t dyn_names = dyn_columns_.size();
    std::size_t name_bytes = 0;
    for (const auto& [ci, name] : dyn_columns_) name_bytes += name.size();
    // A rest column's fields are read as flat columns, with the
    // gather index of each field when the rest is not FLAT.
    std::size_t rest_bytes = 0;
    if (rest_dyn_ && !m.columns.empty()) {
        const Series& rest = m.columns.back();
        const std::int64_t fields = rest.num_children();
        dyn_names += static_cast<std::size_t>(fields);
        for (std::int64_t f = 0; f < fields; ++f)
            name_bytes += rest.field_name(f).size();
        if (rest.encoding() != Encoding::Flat)
            rest_bytes = dstd::bits::add_sat(spill::flat_bytes(rest),
                                             spill::child_index_bytes(rest));
    }
    return dstd::bits::add_sat(
        spill::fold_bytes(*shape_, m.rows, pick(m, key_idx_),
                          pick(m, value_idx_), dyn_names, name_bytes),
        rest_bytes);
}

dstd::Pair<double, std::size_t> GroupByOp::float_sums(const Morsel& m) const {
    double growth = 0.0;
    std::size_t bytes = 0;
    const auto add = [&](const Series& c) {
        if (c.type() != TypeId::Float64) return;
        growth = std::max(growth, agg_float_sum_growth(c, m.rows));
        bytes = dstd::bits::add_sat(bytes, agg_wide_part_bytes(c));
    };
    for (const std::int32_t v : sum_cols_)
        add(m.columns[static_cast<std::size_t>(
            value_idx_[static_cast<std::size_t>(v)])]);
    if (!dyn_sums_) return {growth, bytes};
    for (const auto& [at, name] : dyn_columns_)
        add(m.columns[static_cast<std::size_t>(at)]);
    if (rest_dyn_ && !m.columns.empty()) {
        const Series& rest = m.columns.back();
        // A child of a rest that is not flat is a copy, so take the worst.
        if (rest.encoding() != Encoding::Flat)
            return {SUM_LIMIT,
                    dstd::bits::add_sat(bytes, spill::flat_bytes(rest))};
        for (std::int64_t f = 0; f < rest.num_children(); ++f)
            add(rest.child(f));
    }
    return {growth, bytes};
}

std::size_t GroupByOp::need(dstd::Span<const Morsel> batch) const {
    // The base takes the room of a merge: a table that doubles holds its old
    // and new arrays at once, and a base that fills more of the cap would leave
    // no room to write it to disk.
    std::size_t bytes = base_
                            ? merge_room_bytes(agg_approx_bytes(*base_),
                                               agg_sketch_growth_bytes(*base_))
                            : 0;
    double bound = base_ ? base_->float_bound : 0.0;
    for (const Morsel& m : batch) {
        const auto [growth, part_bytes] = float_sums(m);
        bound += growth;
        // Sums that can pass the largest double fold a morsel into a partial
        // and merge it. A morsel that can pass it alone folds into two more,
        // one for each part of its float columns.
        std::size_t folds = bound >= SUM_LIMIT ? 2 : 1;
        if (growth >= SUM_LIMIT) {
            folds += 2;
            bytes = dstd::bits::add_sat(bytes, part_bytes);
        }
        // Groups in key order leave right after the fold, and what it adds is
        // then held twice more. One row cannot be cut, so it is not refused for
        // that.
        if (in_.range.step != 0 && (batch.size() > 1 || m.rows > 1)) folds += 2;
        bytes = dstd::bits::add_sat(bytes,
                                    dstd::bits::mul_sat(fold_need(m), folds));
    }
    return bytes;
}

// Whether the hard cap has room to fold `m`, which is made. A copy can take
// more than its bytes, up to the heap's next size.
bool GroupByOp::can_fold(const Morsel& m) const {
    return memory::explicit_hard_cap() == 0 ||
           memory::detail::current_pool().try_reserve(
               need(dstd::Span<const Morsel>(&m, 1)));
}

dstd::Result<void> GroupByOp::fold(AggState& st, const Morsel& m,
                                   std::int64_t row_base) const {
    agg_set_row_base(st, row_base);
    const dstd::Vector<const Series*> keys = pick(m, key_idx_);
    const dstd::Vector<const Series*> values = pick(m, value_idx_);
    DataFrame rest;
    dstd::Vector<AggDynInput> dyn;
    if (!in_.dyn.empty()) dyn = dyn_inputs(m, rest);
    // need() has the room of the parts.
    st.parts_asked = true;
    return agg_accumulate_exact(st, keys, values, dyn, m.rows);
}

// Under a hard cap a worker's heap pages are not in the room asked, and some
// specs must not be fed by two threads.
bool GroupByOp::folds_in_turn() const {
    return serial_ || memory::explicit_hard_cap() != 0;
}

// Folds the batch into the base in turn, or each morsel into a partial of its
// own on all threads. The partials merge in row order, so the threads change no
// order and no type.
dstd::Result<void> GroupByOp::sink(dstd::Span<const Morsel> batch,
                                   dstd::Span<const std::int64_t> row_base) {
    any_morsel_ = any_morsel_ || !batch.empty();
    std::int64_t rows = 0;
    for (const Morsel& m : batch) rows += m.rows;
    rows_held_ += rows;
    // A partial and its merge cost more than the few rows of a tiny batch.
    const bool tiny = partial_bytes_ != 0 && rows <= TINY_BATCH_ROWS;
    if (batch.size() == 1 || tiny || folds_in_turn()) {
        if (!base_) base_ = agg_new(specs_, in_.dyn);
        for (std::size_t z = 0; z < batch.size(); ++z) {
            auto folded = fold(*base_, batch[z], row_base[z]);
            if (!folded) return folded;
        }
    } else {
        auto folded = fold_partials(batch, row_base);
        if (!folded) return folded;
    }
    // A merge keeps its error in the state, and no piece of the state has it.
    if (base_)
        if (auto merged = agg_check(*base_); !merged) return merged;
    base_bytes_ = base_ ? agg_approx_bytes(*base_) : 0;
    if (has_cap(budget_) && rows_held_ > 0) {
        const std::uint64_t per_row = std::max<std::uint64_t>(
            base_bytes_ / static_cast<std::uint64_t>(rows_held_), 1);
        slice_rows_ = rows_within(budget_ / share::SPILL_STATE / 8, per_row,
                                  morsel_rows_);
    }
    return {};
}

dstd::Result<void> GroupByOp::fold_partials(
    dstd::Span<const Morsel> batch, dstd::Span<const std::int64_t> row_base) {
    dstd::Vector<AggStatePtr> partials(batch.size());
    dstd::Vector<dstd::Optional<dstd::Error>> failed(batch.size());
    parallel_for(static_cast<std::int64_t>(batch.size()), 1,
                 [&](std::int64_t b, std::int64_t e) {
                     for (auto z = static_cast<std::size_t>(b);
                          z < static_cast<std::size_t>(e); ++z) {
                         partials[z] = agg_new(specs_, in_.dyn);
                         auto folded =
                             fold(*partials[z], batch[z], row_base[z]);
                         if (!folded) failed[z] = folded.error();
                     }
                 });
    for (auto& f : failed)
        if (f) return *f;
    partial_bytes_ = 0;
    for (std::size_t z = 0; z < partials.size(); ++z) {
        const std::size_t bytes = agg_approx_bytes(*partials[z]);
        if (bytes <= partial_bytes_) continue;
        partial_bytes_ = bytes;
        partial_rows_ = std::max<std::int64_t>(batch[z].rows, 1);
    }
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t held = 0;
    for (const AggStatePtr& p : partials) held += agg_approx_bytes(*p);
    GroupByProbe& probe = group_by_probe();
    probe.partials.fetch_add(partials.size());
    probe.most_partial_bytes = std::max(probe.most_partial_bytes.load(), held);
#endif
    merge_partials(partials);
    return {};
}

// When the base holds most of the groups, the partials merge into it all at
// once, in parallel over the groups, which takes partials with work for every
// thread. Smaller ones that share their groups merge in pairs. Else most groups
// are new, and one after another is best.
void GroupByOp::merge_partials(dstd::Vector<AggStatePtr>& partials) {
    bool at_once = false;
    std::int64_t largest = 0;
    if (base_) {
        const std::int64_t held = agg_group_count(*base_);
        double bound = base_->float_bound;
        std::int64_t groups = 0;
        // A base with no value yet for a column has no form to widen to.
        bool alike = true;
        for (const AggStatePtr& p : partials) {
            alike = alike && same_forms(*base_, *p);
            bound += p->float_bound;
            groups += agg_group_count(*p);
            largest = std::max(largest, agg_group_count(*p));
        }
        // agg_merge_many merges into the first state with the most groups. That
        // must be the base, or the groups leave their row order.
        at_once = alike && bound < SUM_LIMIT && groups >= held &&
                  largest <= held &&
                  agg_overlap(*base_, *partials.back()) >= 0.5;
    }
    const bool wide =
        largest >= MERGE_GRAIN * static_cast<std::int64_t>(parallel_threads());
    if (partials.size() > 2 && !(at_once && wide) && pairs_pay(partials)) {
        merge_in_pairs(partials);
    } else if (at_once) {
        partials.insert(partials.begin(), std::move(base_));
        base_ = agg_merge_many(partials);
        return;
    }
    for (AggStatePtr& p : partials) {
        if (!p) continue;
        if (base_)
            agg_merge(*base_, *p);
        else
            base_ = std::move(p);
        p.reset();
    }
}

// The bytes a partial of `rows` rows is foreseen to take: those of the largest
// one measured, more for more rows, and no more than all the rows held take.
std::size_t GroupByOp::partial_need(std::int64_t rows) const {
    const auto scaled = [&](std::size_t bytes, std::int64_t of) {
        return rows <= of
                   ? static_cast<double>(bytes)
                   : static_cast<double>(bytes) * static_cast<double>(rows) /
                         static_cast<double>(of);
    };
    double need = scaled(partial_bytes_, partial_rows_);
    if (rows_held_ > 0) need = std::min(need, scaled(base_bytes_, rows_held_));
    return std::max(partial_bytes_, static_cast<std::size_t>(need));
}

// A batch folded in turn makes no partial: it ends as soon as its rows are
// worth a look at the state. Otherwise the partials of the batch are held at
// once, so it ends before they pass their share of the budget. A partial counts
// double, as accumulate_batch() counts it.
bool GroupByOp::batch_full(dstd::Span<const Morsel> in_hand) {
    const std::int64_t rows = in_hand.back().rows;
    if (folds_in_turn()) {
        rows_in_hand_ += rows;
        return rows_in_hand_ > TINY_BATCH_ROWS;
    }
    if (!has_cap(budget_)) return false;
    if (partial_bytes_ == 0)
        return in_hand.size() >= accumulate_batch(budget_, 0);
    const std::size_t next = partial_need(rows);
    partials_in_hand_ = dstd::bits::add_sat(partials_in_hand_, next);
    return dstd::bits::add_sat(partials_in_hand_, next) >
           budget_ / share::CHUNK / 2;
}

bool GroupByOp::over_limit(dstd::Span<const Morsel> in_hand) {
    if (in_hand.empty())
        return has_cap(budget_) &&
               (asked_ || base_bytes_ > budget_ / share::SPILL_STATE ||
                gov_.check(base_bytes_) != 0);
    if (in_hand.size() == 1) {
        in_hand_bytes_ = 0;
        rows_in_hand_ = 0;
        partials_in_hand_ = 0;
    }
    const bool full = batch_full(in_hand);
    if (!has_cap(budget_)) return full;
    in_hand_bytes_ += spill::columns_bytes(in_hand.back().columns);
    asked_ = gov_.check(base_bytes_ + in_hand_bytes_) != 0;
    return asked_ || full;
}

dstd::Result<bool> GroupByOp::spill() {
    const bool wrote = base_ && agg_group_count(*base_) > 0;
    if (wrote) {
        // The write asks for its own room, so under the hard cap the
        // governor's hold on the state is let go first.
        if (memory::explicit_hard_cap() != 0) gov_.spilled(0);
        auto spilled = spill_state(*base_);
        if (!spilled) return spilled.error();
        // A state with no group stays, as it has the types of the columns.
        base_.reset();
        rows_held_ = 0;
        base_bytes_ = 0;
    }
    asked_ = false;
    gov_.spilled(0);
    return wrote;
}

// Under the hard cap, room for the output a state finalizes to and its flat
// copy, asked before either is made. The governor's hold on the state is let go
// first, as the room covers it.
bool GroupByOp::admit_finalize(memory::Reservation& room, const AggState& state,
                               std::size_t copies) {
    if (memory::explicit_hard_cap() == 0) return true;
    gov_.spilled(0);
    const std::size_t need =
        dstd::bits::mul_sat<std::size_t>(copies, agg_approx_bytes(state));
    room = memory::detail::current_pool().try_reserve(need);
    return static_cast<bool>(room);
}

// A morsel of no row with the typed key and value columns, or false when the
// plan gives one of them no type.
bool GroupByOp::empty_input(Morsel& out) const {
    if (!in_.typed) return false;
    const dstd::Vector<Field> fields = in_.typed();
    out.rows = 0;
    out.columns.resize(in_.columns.size());
    const auto bind = [&](int i) {
        const dstd::String& name = in_.columns[static_cast<std::size_t>(i)];
        const auto f =
            std::find_if(fields.begin(), fields.end(),
                         [&](const Field& g) { return g.name == name; });
        if (f == fields.end() || f->type.id == TypeId::Unknown) return false;
        auto column =
            null_column_of(*f, 0, "group_by", "the input has no rows");
        if (!column) return false;
        out.columns[static_cast<std::size_t>(i)] = std::move(*column);
        return true;
    };
    return std::all_of(key_idx_.begin(), key_idx_.end(), bind) &&
           std::all_of(value_idx_.begin(), value_idx_.end(), bind);
}

void GroupByOp::flatten(DataFrame& f) {
    for (Series& c : f.columns) c = c.materialize();
}

// The whole result, or nullopt when it waits in part files.
dstd::Result<dstd::Optional<DataFrame>> GroupByOp::finish() {
    gov_.settle();
    if (!spilled_ && !any_morsel_) {
        // No row came: the state binds to the types the plan gives its
        // columns, as the eager group-by binds to the frame's.
        base_ = agg_new(specs_, in_.dyn);
        Morsel none;
        if (in_.dyn.empty() && empty_input(none)) {
            auto bound = fold(*base_, none, 0);
            if (!bound) return bound.error();
        } else if (in_.keys.empty()) {
            agg_open_global_group(*base_);
        }
    }
    if (!spilled_ && !base_) base_ = std::move(shape_);
    // With no room for the output under the hard cap, the state goes to
    // disk and the parts finalize one at a time.
    memory::Reservation out_room;
    if (spilled_ ||
        (agg_group_count(*base_) > 0 && !admit_finalize(out_room, *base_))) {
        auto spilled = spill();
        if (!spilled.has_value()) return spilled.error();
        auto closed = close_parts();
        if (!closed) return closed.error();
        return dstd::Optional<DataFrame>{};
    }
    DataFrame r = agg_finalize(*base_, in_.keys);
    if (dstd::Result<void> checked = agg_check(*base_); !checked)
        return checked.error();
    base_.reset();
    flatten(r);
    return dstd::Optional<DataFrame>(std::move(r));
}

dstd::Result<dstd::Optional<DataFrame>> GroupByOp::take_through(
    std::int64_t key) {
    if (spilled_ || empty()) return dstd::Optional<DataFrame>{};
    const dstd::Vector<std::int64_t>& keys = base_->ikey_cols.front();
    if (!std::is_sorted(keys.begin(), keys.end())) agg_sort_groups(*base_);
    const auto n = static_cast<std::size_t>(
        std::upper_bound(keys.begin(), keys.end(), key) - keys.begin());
    if (n == 0) return dstd::Optional<DataFrame>{};
    // The fixed cells of the groups that leave are copied once more.
    memory::Reservation room;
    if (!admit_finalize(room, *base_, FINALIZE_COPIES + 1)) {
        auto out = spill();
        if (!out.has_value()) return out.error();
        return dstd::Optional<DataFrame>{};
    }
    const AggStatePtr front =
        n == keys.size() ? std::move(base_) : agg_take_front(*base_, n);
    DataFrame r = agg_finalize(*front, in_.keys);
    if (dstd::Result<void> checked = agg_check(*front); !checked)
        return checked.error();
    if (base_)
        if (auto kept = agg_check(*base_); !kept) return kept.error();
    flatten(r);
    base_bytes_ = base_ ? agg_approx_bytes(*base_) : 0;
    gov_.spilled(base_bytes_);
    return dstd::Optional<DataFrame>(std::move(r));
}

dstd::Result<dstd::Optional<DataFrame>> GroupByOp::finish_next() {
    return finish_next(std::numeric_limits<std::int64_t>::max());
}

dstd::Result<dstd::Optional<DataFrame>> GroupByOp::finish_next(
    std::int64_t rows) {
    if (!finished_) {
        finished_ = true;
        auto whole = finish();
        if (!whole || *whole) return whole;
    }
    return next_piece(rows);
}

namespace {

// The rows of whole columns for `op`, the keys first and then the values, those
// of `computed` made for the rows at hand alone. A frame of no row gives one
// morsel, so the op sees the types.
class ColumnRows final : public Cursor {
   public:
    ColumnRows(dstd::Span<const Series* const> keys,
               dstd::Span<const Series* const> values, const Computed& computed,
               GroupByOp& op, std::uint64_t budget)
        : frame_(dstd::make_shared<DataFrame>()),
          rows_(whole_columns(keys, values)),
          computed_(computed),
          op_(op),
          keys_(keys.size()),
          left_(frame_->num_rows()) {
        std::size_t copies = 0;
        int at = 0;
        for (const dstd::Span<const Series* const> in : {keys, values})
            for (const Series* c : in) {
                if (c)
                    copies = dstd::bits::add_sat(copies, op.copy_bytes(at, *c));
                ++at;
            }
        if (copies != 0 && left_ > 0)
            most_ =
                rows_within(budget / share::CHUNK,
                            copies / static_cast<std::size_t>(left_), left_);
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        MorselResult out;
        try_next(max_rows, out);
        co_return out;
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        if (left_ == 0 && at_ >= 0) {
            out = dstd::Optional<Morsel>();
            return true;
        }
        at_ = std::max<std::int64_t>(at_, 0);
        auto m = op_.read(std::min({max_rows, most_, left_}),
                          [&](std::int64_t n) { return take(n); });
        if (!m) {
            out = m.error();
            return true;
        }
        at_ += m->rows;
        left_ -= m->rows;
        out = dstd::Optional<Morsel>(std::move(*m));
        return true;
    }

   private:
    dstd::SharedPtr<const DataFrame> whole_columns(
        dstd::Span<const Series* const> keys,
        dstd::Span<const Series* const> values) {
        frame_->columns.reserve(keys.size() + values.size());
        for (const dstd::Span<const Series* const> in : {keys, values})
            for (const Series* c : in)
                if (c) frame_->columns.push_back(c->share());
        frame_->names.resize(frame_->columns.size());
        return frame_;
    }

    // The next `n` rows, with a place for each value.
    dstd::Result<Morsel> take(std::int64_t n) {
        Morsel out;
        if (n > 0) {
            rows_.seek(at_);
            MorselResult got;
            rows_.try_next(n, got);
            if (!got) return got.error();
            out = std::move(**got);
        } else {
            for (const Series& c : frame_->columns)
                out.columns.push_back(c.share());
        }
        if (!computed_.any()) return out;
        // A refusal of more than one row is asked again for fewer.
        auto made = computed_.windows->eval_admitted(at_, n, n < 2);
        if (!made) return made.error();
        for (std::size_t j = 0; j < made->size(); ++j)
            out.columns.insert(
                out.columns.begin() +
                    static_cast<std::ptrdiff_t>(keys_ + computed_.slots[j]),
                std::move((*made)[j]));
        return out;
    }

    dstd::SharedPtr<DataFrame> frame_;
    InMemoryCursor rows_;
    const Computed& computed_;
    GroupByOp& op_;
    std::size_t keys_;
    // The row of the next pull, -1 before the first one.
    std::int64_t at_ = -1;
    std::int64_t left_;
    std::int64_t most_ = std::numeric_limits<std::int64_t>::max();
};

}  // namespace

dstd::Result<DataFrame> group_columns(dstd::Span<const Series* const> keys,
                                      dstd::Span<const Series* const> values,
                                      dstd::Vector<AggSpec> specs,
                                      dstd::Span<const dstd::String> key_names,
                                      const AggComputed* computed) {
    g_group_columns_runs.fetch_add(1, std::memory_order_relaxed);
    const auto windows = compile_computed(computed);
    if (!windows) return windows.error();
    const std::uint64_t budget = spill_retry_budget(0);
    auto op = GroupByOp::bind(key_names, values.size(), std::move(specs),
                              budget, DEFAULT_BATCH_SIZE);
    ColumnRows rows(keys, values, *windows, *op, budget);
    auto ran =
        exec::run_sink_now(rows, *op, DEFAULT_BATCH_SIZE, MAX_ACCUMULATE_BATCH);
    if (!ran) return ran.error();
    exec::PartHolder parts(budget);
    while (true) {
        auto piece = op->finish_next();
        if (!piece) return piece.error();
        if (!*piece) break;
        auto added = parts.add(std::move(**piece));
        if (!added) return added.error();
    }
    op.reset();
    return exec::join_parts_now(parts.take());
}

}  // namespace dftracer::utils::dataframe::ops
