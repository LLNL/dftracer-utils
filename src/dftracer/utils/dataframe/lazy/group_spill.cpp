// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <iterator>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The key index a window adds beside its state's arrays: its key, the hash
// entry and bucket, the chain link and its first row.
constexpr std::size_t WINDOW_INDEX_BYTES = 6 * sizeof(std::int64_t);

// Ops whose state is a few running numbers.
constexpr AggOp MOMENT_OPS[] = {
    AggOp::Count, AggOp::Sum,   AggOp::Min,          AggOp::Max,
    AggOp::Mean,  AggOp::Var,   AggOp::Std,          AggOp::Skew,
    AggOp::Kurt,  AggOp::SumSq, AggOp::SkewUnbiased, AggOp::KurtUnbiased,
    AggOp::Prod,
};

// Ops whose state is a fixed sketch, bin array or word.
constexpr AggOp SKETCH_OPS[] = {AggOp::Pct, AggOp::Hist, AggOp::SketchQuantile,
                                AggOp::CountValid, AggOp::BitOr};

template <std::size_t N>
bool listed(const AggOp (&ops)[N], AggOp op) {
    return std::find(std::begin(ops), std::end(ops), op) != std::end(ops);
}

// Whether a state of these specs keeps a copy of the values it folds, such
// as a first, a list or an exact quantile, not only numbers it sums up. The
// co-moment and occupancy ops read a second column but keep fixed slots.
bool keeps_values(dstd::Span<const AggSpec> specs) {
    return std::any_of(specs.begin(), specs.end(), [](const AggSpec& sp) {
        const AggOp op = sp.op;
        const bool fixed = listed(MOMENT_OPS, op) || listed(SKETCH_OPS, op) ||
                           agg_is_bitwise(op) ||
                           (agg_uses_by_col(op) && !agg_uses_raw_value(op));
        return !fixed;
    });
}

// The rows of `in` in slices of at most `cap` rows, so a group-by whose state
// grows fast per row (many dyn names) is checked against its budget before one
// morsel has outgrown it.
class SlicedRows : public Cursor {
   public:
    SlicedRows(Cursor& in, const std::int64_t& cap) : in_(in), cap_(cap) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto fill_task = feed_.fill(in_, max_rows);
        const auto fill_ok = co_await std::move(fill_task).or_fail();
        if (!fill_ok) co_return MorselResult(dstd::nullopt);
        auto m = feed_.try_take(std::min(max_rows, cap_));
        if (!m) co_return m.error();
        co_return MorselResult(std::move(*m));
    }

   private:
    Cursor& in_;
    const std::int64_t& cap_;
    MorselFeed feed_;
};

// The rows of a group-by, folded by ops::GroupByOp on the first pull and given
// at most max_rows at a time.
class GroupByCursor : public Cursor {
   public:
    GroupByCursor(dstd::UniquePtr<Cursor> in, ops::GroupBySpec spec,
                  std::uint64_t budget)
        : in_(std::move(in)), spec_(std::move(spec)), budget_(budget) {}

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

    std::uint64_t resident_bytes() const override {
        return op_ ? op_->resident_bytes() : 0;
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!started_) {
            started_ = true;
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) {
                op_.reset();
                co_return built.error();
            }
        }
        while (chunks_.empty()) {
            if (!op_) co_return MorselResult(dstd::nullopt);
            auto piece = op_->finish_next(max_rows);
            if (!piece || !*piece) op_.reset();
            if (!piece) co_return piece.error();
            if (!*piece) co_return MorselResult(dstd::nullopt);
            out_names_ = dstd::to_strings((*piece)->names);
            Morsel out;
            out.rows = (*piece)->num_rows();
            out.columns = std::move((*piece)->columns);
            chunks_.set(std::move(out));
        }
        co_return MorselResult(
            chunks_.next(max_rows, output_share(within_hard_cap(budget_))));
    }

   private:
    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) {
        auto op = ops::GroupByOp::bind(std::move(spec_), budget_, max_rows);
        if (!op) co_return op.error();
        op_ = std::move(*op);
        SlicedRows sliced(*in_, op_->slice_rows());
        auto running =
            exec::run_sink(sliced, *op_, max_rows, MAX_ACCUMULATE_BATCH);
        co_return co_await std::move(running);
    }

    dstd::UniquePtr<Cursor> in_;
    ops::GroupBySpec spec_;
    std::uint64_t budget_;
    dstd::UniquePtr<ops::GroupByOp> op_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    ResultChunks chunks_;
    bool started_ = false;
};

// Tumbling/sliding time windows over an ascending Int64 time column, grid
// anchored on the first event (the minimum, as the time ascends), matching
// DataFrame::group_by_dynamic. A window [s, s + period) is final once a time of
// s + period has been seen, so it leaves then: the state holds only the open
// windows, about period / every of them. A time below the one before refuses
// the input, since a window it belongs to may have left already.
class GroupByDynamicCursor : public Cursor {
   public:
    GroupByDynamicCursor(dstd::UniquePtr<Cursor> in, dstd::String time_col,
                         int time_idx, dstd::Vector<int> value_idx,
                         dstd::Vector<AggSpec> specs, std::int64_t every,
                         std::int64_t period, std::int64_t origin,
                         bool origin_min, std::uint64_t budget)
        : in_(std::move(in)),
          time_col_(std::move(time_col)),
          time_idx_(time_idx),
          value_idx_(std::move(value_idx)),
          specs_(std::move(specs)),
          every_(every),
          period_(period),
          origin_(origin),
          origin_min_(origin_min),
          budget_(within_hard_cap(budget)),
          state_(agg_new(specs_)),
          keeps_values_(keeps_values(specs_)),
          window_bytes_(has_cap(budget) || memory::explicit_hard_cap() != 0
                            ? AGG_GROWTH_COPIES * (agg_group_bytes(specs_) +
                                                   WINDOW_INDEX_BYTES) +
                                  state_->n_msk * MergeSketch::MAX_BINS *
                                      sizeof(std::uint32_t)
                            : 0) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        // Each row opens up to period / every windows, so a batch is cut to
        // the rows whose windows fit a share of the budget.
        const std::uint64_t per_row = window_bytes_ * windows_per_row();
        const std::int64_t pull =
            has_cap(budget_)
                ? rows_within(budget_ / share::SPILL_STATE, per_row, max_rows)
                : max_rows;
        while (chunks_.empty()) {
            if (eof_) co_return MorselResult(dstd::nullopt);
            auto task = in_->next(pull);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                eof_ = true;
                // With windows sent and none open, nothing is left: an empty
                // state would type its window column by no key and turn the
                // windows sent before to text.
                if (sent_ && agg_group_count(*state_) == 0)
                    co_return MorselResult(dstd::nullopt);
                // The open windows, or a typed result with no rows. Under a
                // hard cap the output and its sorted copy are admitted first.
                memory::Reservation out_room;
                if (memory::explicit_hard_cap() != 0) {
                    const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                        ops::FINALIZE_COPIES, agg_approx_bytes(*state_));
                    out_room = memory::detail::current_pool().try_reserve(need);
                    if (!out_room) co_return windows_out_of_memory(need);
                }
                auto sorted =
                    agg_finalize(*state_, time_col_).sort_by(time_col_, false);
                if (dstd::Result<void> checked = agg_check(*state_); !checked)
                    co_return checked.error();
                if (!sorted) co_return sorted.error();
                chunks_.set(morsel_of(std::move(*sorted)));
                break;
            }
            auto accumulated = accumulate(*m);
            if (!accumulated) co_return accumulated.error();
            auto closed = close_windows();
            if (!closed) co_return closed.error();
        }
        co_return MorselResult(chunks_.next(max_rows, output_share(budget_)));
    }

   private:
    dstd::Result<void> accumulate(const Morsel& m) {
        const Series& tc = m.columns[static_cast<std::size_t>(time_idx_)];
        if (tc.type() != TypeId::Int64)
            return invalid_argument<
                "group_by_dynamic: {} must be an Int64 column">(time_col_);
        const std::int64_t* t = tc.data<std::int64_t>();
        // Under a hard cap the window starts and rows of the batch, at most
        // windows_per_row() a row, are admitted before they are listed.
        const bool capped = memory::explicit_hard_cap() != 0;
        memory::Reservation list_room;
        if (capped) {
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                static_cast<std::size_t>(m.rows),
                dstd::bits::mul_sat<std::size_t>(windows_per_row(),
                                                 2 * sizeof(std::int64_t)));
            list_room = memory::detail::current_pool().try_reserve(need);
            if (!list_room) return windows_out_of_memory(need);
        }
        dstd::Vector<std::int64_t> keyv, rowsv;
        for (std::int64_t i = 0; i < m.rows; ++i) {
            if (tc.is_null(i)) continue;
            const std::int64_t ts = t[i];
            if (seen_ && ts < last_)
                return invalid_argument<
                    "group_by_dynamic: {} must ascend, {} follows {}">(
                    time_col_, ts, last_);
            if (!seen_) {
                if (origin_min_) origin_ = ts;
                start0_ = wrap_add(
                    origin_, floor_to_multiple(wrap_sub(ts, origin_), every_));
                seen_ = true;
            }
            last_ = ts;
            for (std::int64_t k = wrap_sub(ts, start0_) / every_; k >= 0; --k) {
                const std::int64_t s = wrap_add(start0_, wrap_mul(k, every_));
                if (s <= wrap_sub(ts, period_)) break;
                keyv.push_back(s);
                rowsv.push_back(i);
            }
        }
        if (keyv.empty()) return {};
        // The lists are made: the heap counts them now. The windows, the
        // key column and the gathered values are admitted next, since a
        // window's state grows with no way to fail. A row is gathered once
        // per window it opens, so the values cost at most their bytes that
        // many times, also when one long value sits among short ones, and
        // twice that while a window's state keeps a copy of the gathered text.
        list_room.release();
        memory::Reservation room;
        if (capped) {
            std::size_t value_bytes = 0;
            for (int vi : value_idx_) {
                const Series& c = m.columns[static_cast<std::size_t>(vi)];
                value_bytes =
                    dstd::bits::add_sat(value_bytes, spill::flat_bytes(c));
            }
            // A state that keeps values copies the gathered ones again, and
            // the open windows' arrays may double as the new ones join.
            bool text = false;
            for (int vi : value_idx_)
                text |=
                    !byte_width(m.columns[static_cast<std::size_t>(vi)].type());
            const std::size_t copies = keeps_values_ || text ? 2 : 1;
            using dstd::bits::add_sat;
            using dstd::bits::mul_sat;
            // The fold reads a gathered Decimal value as a Float64 copy.
            std::size_t cast_bytes = 0;
            for (std::size_t i = 0; i < value_idx_.size(); ++i)
                if (agg_decimal_as_f64(
                        state_->specs, static_cast<std::int32_t>(i),
                        m.columns[static_cast<std::size_t>(value_idx_[i])]
                            .type()))
                    cast_bytes = add_sat(
                        cast_bytes, mul_sat(rowsv.size(), sizeof(double) + 1));
            const std::size_t need = add_sat<std::size_t>(
                add_sat<std::size_t>(
                    add_sat<std::size_t>(
                        mul_sat<std::size_t>(
                            keyv.size(), window_bytes_ + sizeof(std::int64_t)),
                        mul_sat<std::size_t>(mul_sat(copies, value_bytes),
                                             windows_per_row())),
                    agg_approx_bytes(*state_)),
                cast_bytes);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return windows_out_of_memory(need);
        }
        const Series keyc = Series::flat_i64(
            keyv.data(), static_cast<std::int64_t>(keyv.size()));
        dstd::Vector<Series> gathered;
        gathered.reserve(value_idx_.size());
        for (int vi : value_idx_)
            gathered.push_back(
                m.columns[static_cast<std::size_t>(vi)].take(rowsv));
        dstd::Vector<const Series*> values;
        values.reserve(gathered.size());
        for (const Series& g : gathered) values.push_back(&g);
        agg_set_row_base(*state_, rows_seen_);
        rows_seen_ += static_cast<std::int64_t>(rowsv.size());
        const Series* const key = &keyc;
        return agg_accumulate_exact(
            *state_, dstd::Span<const Series* const>(&key, 1), values,
            dstd::Span<const AggDynInput>{}, keyc.length());
    }

    // Hands on the windows no later row can reach and keeps the others.
    dstd::Result<void> close_windows() {
        if (!seen_ || agg_group_count(*state_) == 0) return {};
        // Under a hard cap the finalized windows, the kept copy of the open
        // ones and the closed rows taken and sorted are admitted first, at
        // most three copies of the state.
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            const std::size_t need = 3 * agg_approx_bytes(*state_);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return windows_out_of_memory(need);
        }
        DataFrame all = agg_finalize(*state_, time_col_);
        if (dstd::Result<void> checked = agg_check(*state_); !checked)
            return checked;
        const std::int64_t* start = all.columns.front().data<std::int64_t>();
        dstd::Vector<std::int64_t> closed, open;
        for (std::int64_t g = 0; g < all.num_rows(); ++g)
            (start[g] <= last_ - period_ ? closed : open).push_back(g);
        if (closed.empty()) return {};
        AggStatePtr kept = agg_new(specs_);
        if (!open.empty()) agg_merge(*kept, *state_, open);
        if (dstd::Result<void> checked = agg_check(*kept); !checked)
            return checked;
        state_ = std::move(kept);
        DataFrame done;
        done.names = all.names;
        for (const Series& c : all.columns)
            done.columns.push_back(c.take(closed));
        auto sorted = done.sort_by(time_col_, false);
        if (!sorted) return sorted.error();
        chunks_.set(morsel_of(std::move(*sorted)));
        sent_ = true;
        return {};
    }

    std::size_t windows_per_row() const {
        // Held to 32 bits; in practice a count that large finds no room.
        const auto n = static_cast<std::uint64_t>((period_ - 1) / every_ + 1);
        return static_cast<std::size_t>(
            std::min<std::uint64_t>(n + 1, UINT32_MAX));
    }

    static dstd::Unexpected<dstd::Error> windows_out_of_memory(
        std::size_t bytes) {
        return dstd::Unexpected(
            dstd::Error::from_format<"group_by_dynamic: no memory for {} "
                                     "bytes of windows">(
                dstd::Condition::OutOfMemory, bytes));
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::String time_col_;
    int time_idx_;
    dstd::Vector<int> value_idx_;
    dstd::Vector<AggSpec> specs_;
    std::int64_t every_, period_;
    std::int64_t origin_;
    bool origin_min_;
    std::uint64_t budget_;
    AggStatePtr state_;
    // Whether a window's state keeps copies of the values it sees.
    bool keeps_values_;
    // The bytes one window adds to the state at most, its arrays growing,
    // and a growing sketch a row can widen to its full size; 0 with no cap
    // and no budget, which never reads it.
    std::size_t window_bytes_;
    ResultChunks chunks_;
    bool seen_ = false;
    bool eof_ = false;
    // Whether closed windows were sent.
    bool sent_ = false;
    std::int64_t start0_ = 0;
    std::int64_t last_ = 0;
    std::int64_t rows_seen_ = 0;
};

}  // namespace

namespace lazy_internal {

CursorResult make_group_by(dstd::UniquePtr<Cursor> in,
                           dstd::Vector<dstd::String> sch,
                           dstd::Vector<dstd::String> keys,
                           dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
                           dstd::Vector<AggDynSpec> dyn,
                           dstd::String dyn_prefix, TypedInput typed) {
    return dstd::make_unique<GroupByCursor>(
        std::move(in),
        ops::GroupBySpec{std::move(sch), std::move(keys), std::move(aggs),
                         std::move(dyn), std::move(dyn_prefix),
                         std::move(typed)},
        budget);
}

CursorResult make_group_by_dynamic(dstd::UniquePtr<Cursor> in,
                                   dstd::Vector<dstd::String> sch,
                                   dstd::String time_col, std::int64_t every,
                                   std::int64_t period,
                                   dstd::Vector<GroupAgg> aggs,
                                   std::int64_t origin, bool origin_min,
                                   std::uint64_t budget) {
    if (every <= 0)
        return invalid_argument<"group_by_dynamic: every must be > 0">();
    for (const GroupAgg& a : aggs)
        if (a.out == time_col)
            return invalid_argument<
                "group_by_dynamic: the aggregate {} has the time column's "
                "name">(a.out);
    auto time_at = require_col(sch, time_col, "group_by_dynamic");
    if (!time_at) return time_at.error();
    const int time_idx = *time_at;
    dstd::Vector<int> value_idx;
    dstd::Vector<dstd::String> used;
    dstd::Optional<dstd::Error> resolve_error;
    const auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
        dstd::String key = agg_value_key(name, raw);
        const auto it = std::find(used.begin(), used.end(), key);
        if (it != used.end())
            return static_cast<std::int32_t>(it - used.begin());
        auto at = require_col(sch, name, "group_by_dynamic");
        if (!at) {
            if (!resolve_error) resolve_error = at.error();
            return 0;
        }
        value_idx.push_back(*at);
        used.push_back(std::move(key));
        return static_cast<std::int32_t>(used.size() - 1);
    };
    dstd::Vector<AggSpec> specs;
    specs.reserve(aggs.size());
    for (const GroupAgg& a : aggs)
        specs.push_back(*lower_group_agg(a, resolve));
    if (resolve_error) return *resolve_error;
    return dstd::make_unique<GroupByDynamicCursor>(
        std::move(in), std::move(time_col), time_idx, std::move(value_idx),
        std::move(specs), every, period <= 0 ? every : period, origin,
        origin_min, budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
