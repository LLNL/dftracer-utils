// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

constexpr std::int64_t NO_LIMIT = std::numeric_limits<std::int64_t>::max();

// The key index a window adds beside its state's arrays: its key, the hash
// entry and bucket, the chain link and its first row.
constexpr std::size_t WINDOW_INDEX_BYTES = 6 * sizeof(std::int64_t);

// A pair takes a key and a row in lists that may double, and the state's group
// number of the row.
constexpr std::size_t PAIR_BYTES = 5 * sizeof(std::int64_t);

// A value is gathered once for each window of its row, and the state may keep
// or cast a second copy.
constexpr std::size_t VALUE_COPIES = 2;

// The most pairs of one fold when the budget allows more.
constexpr std::uint64_t MAX_SLICE_PAIRS = std::uint64_t{1} << 20;

// DataFrame::group_by_dynamic over a stream: each row becomes one (window
// start, row) pair a window it is in, and a group-by folds the pairs in slices.
// A window [s, s + period) leaves once a time of s + period is seen, so a time
// that goes back is an error: a window it belongs to may have left.
class GroupByDynamicCursor : public EndingCursor {
   public:
    // `columns` names the columns `value_idx` of the input, then the window
    // start.
    GroupByDynamicCursor(dstd::UniquePtr<Cursor> in, dstd::String time_col,
                         int time_idx, dstd::Vector<int> value_idx,
                         dstd::Vector<dstd::String> columns,
                         dstd::Vector<GroupAgg> aggs, std::size_t window_bytes,
                         std::int64_t every, std::int64_t period,
                         std::int64_t origin, bool origin_min,
                         std::uint64_t budget, TypedInput typed)
        : in_(std::move(in)),
          typed_(std::move(typed)),
          time_col_(std::move(time_col)),
          time_idx_(time_idx),
          value_idx_(std::move(value_idx)),
          columns_(std::move(columns)),
          aggs_(std::move(aggs)),
          window_bytes_(window_bytes),
          every_(every),
          period_(period),
          origin_(origin),
          origin_min_(origin_min),
          budget_(budget),
          slice_bytes_(has_cap(within_hard_cap(budget))
                           ? within_hard_cap(budget) / share::SMALL
                           : memory::NO_SPILL_BUDGET) {}

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        while (chunks_.empty() && !done_) {
            auto stepping = step(max_rows);
            auto stepped = co_await std::move(stepping);
            if (!stepped) co_return stepped.error();
        }
        if (chunks_.empty()) co_return MorselResult(dstd::nullopt);
        co_return MorselResult(
            chunks_.next(max_rows, output_share(within_hard_cap(budget_))));
    }

    void close() override {
        in_.reset();
        stages_ = dstd::Vector<Stage>();
        morsel_.reset();
        chunks_ = ResultChunks();
        typed_ = TypedInput();
    }

   private:
    // The windows a row at `from` is in.
    struct Windows : TimeWindows {
        std::int64_t from;
        // Inclusive, as the number after it can be no 64-bit number.
        std::uint64_t last() const { return first + count - 1; }
    };

    // The pairs of the morsel up to row `row`, and of that row the first
    // `taken`. `bytes` is an estimate from above of what folding them takes.
    struct Slice {
        std::int64_t row = 0;
        std::uint64_t taken = 0;
        std::uint64_t pairs = 0;
        std::size_t bytes = 0;
    };

    // A group-by and the windows that belong to it. While it is in memory it
    // takes every window. Once it is on disk it takes those up to `until`, and
    // the next stage the ones after, so that its files can be read back and
    // removed as soon as those windows are final.
    struct Stage {
        dstd::UniquePtr<ops::GroupByOp> op;
        std::int64_t until = NO_LIMIT;
        // The pairs of the slice being made.
        dstd::RawBuffer<std::int64_t> starts;
        dstd::RawBuffer<std::int64_t> rows;
        // The pairs of the last slice, until they are folded.
        dstd::Optional<Morsel> pairs;
    };

    // The pairs as the input of a run.
    class Pairs : public Cursor {
       public:
        explicit Pairs(GroupByDynamicCursor& c) : c_(c) {}
        coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
            return c_.next_pairs(max_rows);
        }

       private:
        GroupByDynamicCursor& c_;
    };

    // The stage a morsel of pairs belongs to, as the operator of a run.
    class Fold : public exec::SinkOp {
       public:
        explicit Fold(GroupByDynamicCursor& c) : c_(c) {}
        dstd::StringView name() const override { return "group_by_dynamic"; }
        std::size_t need(dstd::Span<const Morsel> batch) const override {
            return c_.target().op->need(batch);
        }
        dstd::Result<void> sink(
            dstd::Span<const Morsel> batch,
            dstd::Span<const std::int64_t> row_base) override {
            return c_.fold(batch, row_base);
        }
        dstd::Result<void> after_fold() override { return c_.give_final(); }
        bool over_limit(dstd::Span<const Morsel> in_hand) override {
            return c_.target().op->over_limit(in_hand);
        }
        dstd::Result<bool> spill() override {
            // A hard cap is for all of them.
            if (memory::explicit_hard_cap() != 0) return c_.spill_all();
            return c_.spill(c_.target());
        }
        dstd::Result<dstd::Optional<DataFrame>> finish_next() override {
            return dstd::Optional<DataFrame>{};
        }

       private:
        GroupByDynamicCursor& c_;
    };

    Stage& target() { return stages_[target_]; }

    // One piece of the first stage when that is due, else input until some
    // windows are final or a stage is due.
    coro::CoroTask<dstd::Result<void>> step(std::int64_t max_rows) {
        if (ended_ || drain_) co_return drain(max_rows);
        Pairs pairs(*this);
        Fold sink(*this);
        auto running = exec::run_sink(pairs, sink, max_rows, 1);
        co_return co_await std::move(running);
    }

    dstd::Result<void> drain(std::int64_t max_rows) {
        if (stages_.empty()) {
            done_ = sent_;
            // No row is in a window: a stage without one gives the typed
            // columns.
            return sent_ ? dstd::Result<void>{} : open_stage();
        }
        ops::GroupByOp& op = *stages_.front().op;
        if (!sent_ || !op.empty()) {
            auto piece = op.finish_next(max_rows);
            if (!piece) return piece.error();
            if (*piece) return emit(std::move(**piece));
        }
        stages_.erase(stages_.begin());
        drain_ = false;
        return {};
    }

    dstd::Result<void> emit(DataFrame windows) {
        sent_ = true;
        if (windows.num_rows() > 1) {
            const auto starts = windows.columns.front().values<std::int64_t>();
            if (!std::is_sorted(starts.begin(), starts.end())) {
                memory::Reservation room;
                auto asked =
                    ask(room, dstd::bits::mul_sat<std::size_t>(
                                  2, spill::columns_bytes(windows.columns)));
                if (!asked) return asked;
                auto sorted = windows.sort_by(columns_.back(), false);
                if (!sorted) return sorted.error();
                windows = std::move(*sorted);
            }
        }
        chunks_.set(morsel_of(std::move(windows)));
        return {};
    }

    dstd::Result<void> open_stage() {
        ops::GroupBySpec spec;
        spec.columns = columns_;
        spec.keys.push_back(columns_.back());
        spec.aggs = aggs_;
        spec.typed = [this] {
            // First, as a column of the input can have its name.
            dstd::Vector<Field> fields;
            fields.emplace_back().name = columns_.back();
            fields.back().type.id = TypeId::Int64;
            if (typed_)
                for (Field& f : typed_()) fields.push_back(std::move(f));
            return fields;
        };
        // Two periods, so a stage opens after the one before it is done.
        spec.range = {every_, dstd::bits::add_sat(period_, period_)};
        memory::detail::Scope scope{run_};
        auto op =
            ops::GroupByOp::bind(std::move(spec), budget_,
                                 static_cast<std::int64_t>(MAX_SLICE_PAIRS));
        if (!op) return op.error();
        stages_.emplace_back();
        stages_.back().op = std::move(*op);
        return {};
    }

    dstd::Result<bool> spill(Stage& stage) {
        auto wrote = stage.op->spill();
        if (wrote.has_value()) limit(stage);
        return wrote;
    }

    dstd::Result<bool> spill_all() {
        bool any = false;
        for (Stage& stage : stages_) {
            auto wrote = spill(stage);
            if (!wrote.has_value()) return wrote;
            any |= *wrote;
        }
        return any;
    }

    // Room under a hard cap for `bytes` that are allocated next, with all
    // stages on disk when there is none before. The caller lets it go once they
    // are, as the heap counts them then, and before it returns.
    dstd::Result<void> ask(memory::Reservation& room, std::size_t bytes) {
        if (memory::explicit_hard_cap() == 0) return {};
        room = memory::detail::current_pool().try_reserve(bytes);
        if (room) return {};
        auto wrote = spill_all();
        if (!wrote.has_value()) return wrote.error();
        room = memory::detail::current_pool().try_reserve(bytes);
        if (!room) return out_of_memory(bytes);
        return {};
    }

    static void limit(Stage& stage) {
        if (stage.op->spilled()) stage.until = stage.op->last_key();
    }

    // Whether no row at `ts` or later is in a window that starts at `start`.
    bool is_final(std::int64_t start, std::int64_t ts) const {
        return start <= ts && static_cast<std::uint64_t>(ts) -
                                      static_cast<std::uint64_t>(start) >=
                                  static_cast<std::uint64_t>(period_);
    }

    bool due(std::int64_t ts) const {
        return !stages_.empty() && stages_.front().until != NO_LIMIT &&
               is_final(stages_.front().until, ts);
    }

    dstd::Result<void> fold(dstd::Span<const Morsel> batch,
                            dstd::Span<const std::int64_t> row_base) {
        // A morsel that found no room comes in parts.
        for (const Morsel& m : batch) unfolded_ -= m.rows;
        return target().op->sink(batch, row_base);
    }

    // Gives the windows that are final once all pairs of a slice are folded.
    dstd::Result<void> give_final() {
        if (unfolded_ > 0 || target_ != 0) return {};
        if (listed_ < std::numeric_limits<std::int64_t>::min() + period_)
            return {};
        auto closed = target().op->take_through(listed_ - period_);
        if (!closed) return closed.error();
        limit(target());
        return *closed ? emit(std::move(**closed)) : dstd::Result<void>{};
    }

    coro::CoroTask<MorselResult> next_pairs(std::int64_t max_rows) {
        while (chunks_.empty() && !drain_) {
            if (!morsel_) {
                auto pulling = in_->next(max_rows);
                auto m = co_await std::move(pulling).or_fail();
                if (!m) {
                    ended_ = true;
                    in_.reset();
                    break;
                }
                auto opened = open_morsel(std::move(*m));
                if (!opened) co_return opened.error();
            }
            auto pairs = next_slice();
            if (!pairs || *pairs) co_return std::move(pairs);
        }
        co_return MorselResult(dstd::nullopt);
    }

    dstd::Result<void> open_morsel(Morsel m) {
        Series& tc = m.columns[static_cast<std::size_t>(time_idx_)];
        if (tc.type() != TypeId::Int64)
            return invalid_argument<
                "group_by_dynamic: {} must be an Int64 column">(time_col_);
        if (tc.encoding() != Encoding::Flat) {
            memory::Reservation room;
            auto asked = ask(room, spill::flat_bytes(tc));
            if (!asked) return asked;
            tc = tc.materialize();
        }
        times_ = tc.data<std::int64_t>();
        nulls_ = tc.null_count() > 0;
        std::int64_t first = 0;
        while (nulls_ && first < m.rows && tc.is_null(first)) ++first;
        const bool any = first < m.rows;
        if (any) {
            const std::int64_t ts = times_[first];
            if (!seen_) {
                if (origin_min_) origin_ = ts;
                grid_ = WindowGrid(ts, origin_, every_, period_);
                last_ = ts;
                seen_ = true;
            }
        }
        std::int64_t last = last_;
        for (std::int64_t i = first; i < m.rows; ++i) {
            if (nulls_ && tc.is_null(i)) continue;
            const std::int64_t ts = times_[i];
            if (ts < last)
                return invalid_argument<
                    "group_by_dynamic: {} must ascend, {} follows {}">(
                    time_col_, ts, last);
            last = ts;
        }
        last_ = last;
        size_values(m);
        row_ = any ? 0 : m.rows;
        taken_ = 0;
        morsel_ = std::move(m);
        return {};
    }

    // The bytes of the values of a row. Only a Flat column of text or nested
    // values tells them for each row at once; one of another layout has a bound
    // for all its rows.
    void size_values(const Morsel& m) {
        using dstd::bits::add_sat;
        fixed_bytes_ = 0;
        join_bytes_ = 0;
        varied_.clear();
        const auto rows =
            static_cast<std::size_t>(std::max<std::int64_t>(m.rows, 1));
        for (int i : value_idx_) {
            const Series& c = m.columns[static_cast<std::size_t>(i)];
            const auto width = byte_width(c.type());
            if (c.encoding() != Encoding::Flat) {
                fixed_bytes_ = add_sat(
                    fixed_bytes_, spill::take_bytes(c, rows, rows) / rows + 1);
                if (is_nested(c.type()))
                    join_bytes_ =
                        add_sat(join_bytes_, spill::take_bytes(c, 1, rows));
            } else if (width) {
                fixed_bytes_ = add_sat(fixed_bytes_, *width + 1);
            } else {
                varied_.push_back(i);
            }
        }
    }

    std::size_t values_bytes(std::int64_t row, std::int64_t count) const {
        std::size_t bytes =
            dstd::bits::mul_sat(fixed_bytes_, static_cast<std::size_t>(count));
        for (int i : varied_)
            bytes = dstd::bits::add_sat(
                bytes,
                spill::range_gather_bytes(
                    morsel_->columns[static_cast<std::size_t>(i)], row, count));
        return bytes;
    }

    Windows windows_of(std::int64_t ts) const {
        return {grid_.windows_at(ts), ts};
    }

    void set_windows(Windows& w, std::int64_t ts) const {
        if (static_cast<std::uint64_t>(ts) -
                static_cast<std::uint64_t>(w.from) >
            w.same_for)
            w = windows_of(ts);
    }

    // Whether `i` has no time, so it is in no window.
    bool untimed(std::int64_t i) const {
        return nulls_ &&
               morsel_->columns[static_cast<std::size_t>(time_idx_)].is_null(i);
    }

    // The next pairs of the morsel in hand. Nullopt when it has none left, or
    // when a stage must be drained before its next row.
    MorselResult next_slice() {
        if (auto waiting = take_pairs()) return waiting;
        for (; row_ < morsel_->rows; ++row_, taken_ = 0)
            if (!untimed(row_) && taken_ < windows_of(times_[row_]).count)
                break;
        if (row_ == morsel_->rows) {
            morsel_.reset();
            return MorselResult(dstd::nullopt);
        }
        if (due(times_[row_])) {
            drain_ = true;
            return MorselResult(dstd::nullopt);
        }
        if (stages_.empty())
            if (auto opened = open_stage(); !opened) return opened.error();
        // For the lists, the gathered columns of both stages and what the fold
        // of them adds to a state.
        memory::Reservation room;
        auto slice = admit_slice(room);
        if (!slice) return slice.error();
        if (auto listed = list(*slice); !listed) return listed.error();
        for (Stage& stage : stages_) {
            if (!stage.starts.empty()) gather(stage);
            stage.starts = {};
            stage.rows = {};
        }
        return take_pairs();
    }

    // The next slice, with its room under a hard cap asked before it is made:
    // a slice that is refused is cut in halves, then the stages go to disk.
    dstd::Result<Slice> admit_slice(memory::Reservation& room) {
        std::uint64_t most = slice_bytes_;
        while (true) {
            const Slice slice = cut_slice(most);
            if (memory::explicit_hard_cap() == 0) return slice;
            const std::size_t need =
                dstd::bits::add_sat(slice.bytes, join_bytes_);
            if (slice.pairs > 1) {
                room = memory::detail::current_pool().try_reserve(need);
                if (room) return slice;
                most = slice.bytes / 2;
                continue;
            }
            if (auto asked = ask(room, need); !asked) return asked.error();
            return slice;
        }
    }

    // As many pairs from the current place as `most` bytes take, one at least.
    Slice cut_slice(std::uint64_t most) const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        // All the rest of the morsel, when even the most it can take fits.
        const std::uint64_t wide = windows_per_row();
        const std::int64_t rest = morsel_->rows - row_;
        const std::uint64_t pairs =
            mul_sat(static_cast<std::uint64_t>(rest), wide);
        const std::uint64_t opened =
            add_sat((static_cast<std::uint64_t>(last_) -
                     static_cast<std::uint64_t>(times_[row_])) /
                        static_cast<std::uint64_t>(every_),
                    wide);
        const std::uint64_t whole = add_sat(
            add_sat(
                mul_sat<std::uint64_t>(pairs, PAIR_BYTES),
                mul_sat<std::uint64_t>(std::min(pairs, opened), window_bytes_)),
            mul_sat(
                mul_sat<std::uint64_t>(values_bytes(row_, rest), VALUE_COPIES),
                wide));
        if (pairs <= MAX_SLICE_PAIRS && whole <= most)
            return {morsel_->rows, 0, pairs, static_cast<std::size_t>(whole)};

        Slice out{row_, taken_, 0, 0};
        std::uint64_t newest = newest_;
        bool made = made_;
        Windows w = windows_of(times_[row_]);
        for (; out.row < morsel_->rows; ++out.row, out.taken = 0) {
            if (untimed(out.row)) continue;
            set_windows(w, times_[out.row]);
            if (w.count <= out.taken) continue;
            const std::uint64_t left = w.count - out.taken;
            const std::uint64_t fresh = !made ? left
                                        : w.last() > newest
                                            ? std::min(left, w.last() - newest)
                                            : 0;
            const std::uint64_t held = left - fresh;
            const std::uint64_t pair_bytes = add_sat(
                PAIR_BYTES, mul_sat(values_bytes(out.row, 1), VALUE_COPIES));
            const std::uint64_t open_bytes =
                add_sat<std::uint64_t>(pair_bytes, window_bytes_);
            const std::uint64_t room =
                most - std::min<std::uint64_t>(most, out.bytes);
            const std::uint64_t all =
                add_sat(mul_sat(held, pair_bytes), mul_sat(fresh, open_bytes));
            std::uint64_t n = left;
            if (all > room) {
                n = std::min(room / pair_bytes, held);
                if (n == held)
                    n += std::min((room - held * pair_bytes) / open_bytes,
                                  fresh);
            }
            n = std::min(n, MAX_SLICE_PAIRS - out.pairs);
            if (out.pairs == 0) n = std::max<std::uint64_t>(n, 1);
            const std::uint64_t old = std::min(n, held);
            out.pairs += n;
            out.bytes = add_sat<std::size_t>(
                out.bytes, add_sat(mul_sat(old, pair_bytes),
                                   mul_sat(n - old, open_bytes)));
            if (n < left) {
                out.taken += n;
                break;
            }
            newest = std::max(newest, w.last());
            made = true;
        }
        return out;
    }

    std::int64_t start_at(const Windows& w, std::uint64_t i) const {
        return grid_.start_of(w.first + i);
    }

    // Lists the pairs up to the end of `slice`, or to the row that is due. The
    // window starts of a row ascend, so a new window comes after all others.
    dstd::Result<void> list(const Slice& slice) {
        const std::int64_t until = stages_.front().until;
        Windows w = windows_of(times_[row_]);
        const bool past = start_at(w, taken_) > until;
        if (past && stages_.size() == 1)
            if (auto opened = open_stage(); !opened) return opened;
        Stage& into = past ? stages_.back() : stages_.front();
        into.starts.reserve(slice.pairs);
        into.rows.reserve(slice.pairs);
        for (; row_ < morsel_->rows; ++row_, taken_ = 0) {
            if (row_ > slice.row || (row_ == slice.row && slice.taken == 0))
                break;
            if (untimed(row_)) continue;
            const std::int64_t ts = times_[row_];
            if (until != NO_LIMIT && is_final(until, ts)) break;
            set_windows(w, ts);
            const std::uint64_t end = row_ == slice.row ? slice.taken : w.count;
            if (taken_ < end) {
                listed_ = ts;
                const std::int64_t s = start_at(w, taken_);
                const std::int64_t last = start_at(w, end - 1);
                newest_ = std::max(newest_, w.first + end - 1);
                made_ = true;
                const std::uint64_t n = end - taken_;
                std::uint64_t here = n;
                if (last > until) {
                    if (stages_.size() == 1)
                        if (auto opened = open_stage(); !opened) return opened;
                    here = s > until
                               ? 0
                               : (static_cast<std::uint64_t>(until) -
                                  static_cast<std::uint64_t>(s)) /
                                         static_cast<std::uint64_t>(every_) +
                                     1;
                    add_pairs(stages_.back(), start_at(w, taken_ + here),
                              n - here);
                }
                add_pairs(stages_.front(), s, here);
                taken_ = end;
            }
            if (row_ == slice.row) break;
        }
        for (Stage& stage : stages_) stage.op->reach(grid_.start_of(newest_));
        return {};
    }

    // Lists the current row for `n` windows from `start` on.
    void add_pairs(Stage& stage, std::int64_t start, std::uint64_t n) const {
        const std::size_t at = stage.starts.size();
        stage.starts.resize(at + n);
        stage.rows.resize(at + n);
        std::int64_t* const starts = stage.starts.data() + at;
        std::int64_t* const rows = stage.rows.data() + at;
        const std::int64_t row = row_;
        const std::int64_t every = every_;
        for (std::uint64_t i = 0; i < n; ++i) {
            starts[i] =
                wrap_add(start, wrap_mul(static_cast<std::int64_t>(i), every));
            rows[i] = row;
        }
    }

    // The listed pairs of a stage as a morsel: the values of each row, then its
    // window start.
    void gather(Stage& stage) {
        Morsel& out = stage.pairs.emplace();
        out.rows = static_cast<std::int64_t>(stage.starts.size());
        out.columns.reserve(value_idx_.size() + 1);
        const dstd::Span<const std::int64_t> rows(stage.rows.data(),
                                                  stage.rows.size());
        // Rows that follow each other, each in one window, need no copy.
        const bool run =
            period_ <= every_ && rows.back() - rows.front() + 1 == out.rows;
        for (int i : value_idx_) {
            const Series& c = morsel_->columns[static_cast<std::size_t>(i)];
            Series part = run ? c.slice(rows.front(), out.rows) : Series{};
            // Not every layout and nested type has a slice.
            if (!part.valid()) part = c.take(rows);
            if (part.encoding() != Encoding::Flat && !is_text_by_ref(part))
                part = part.materialize();
            out.columns.push_back(std::move(part));
        }
        const std::int64_t* starts = stage.starts.data();
        out.columns.push_back(Series::from_borrowed(
            TypeId::Int64, starts, out.rows, std::move(stage.starts)));
    }

    // Gathered pairs for the next fold, those of the first stage before those
    // of the second.
    dstd::Optional<Morsel> take_pairs() {
        for (std::size_t s = 0; s < stages_.size(); ++s) {
            if (!stages_[s].pairs) continue;
            dstd::Optional<Morsel> out = std::move(stages_[s].pairs);
            stages_[s].pairs.reset();
            out->set_row_id(rows_seen_);
            rows_seen_ += out->rows;
            target_ = s;
            unfolded_ = out->rows;
            return out;
        }
        return dstd::nullopt;
    }

    // The most windows a row is in.
    std::uint64_t windows_per_row() const {
        return static_cast<std::uint64_t>((period_ - 1) / every_) + 1;
    }

    static dstd::Unexpected<dstd::Error> out_of_memory(std::size_t bytes) {
        return dstd::Unexpected(
            dstd::Error::from_format<"group_by_dynamic: no memory for {} "
                                     "bytes of windows">(
                dstd::Condition::OutOfMemory, bytes));
    }

    dstd::UniquePtr<Cursor> in_;
    // The columns of the input, for a run that puts no row in a window.
    TypedInput typed_;
    dstd::String time_col_;
    int time_idx_;
    dstd::Vector<int> value_idx_;
    dstd::Vector<dstd::String> columns_;
    dstd::Vector<GroupAgg> aggs_;
    // The most one window adds to a state, its arrays growing.
    std::size_t window_bytes_;
    std::int64_t every_, period_;
    std::int64_t origin_;
    bool origin_min_;
    std::uint64_t budget_;
    memory::Pool& run_ = memory::detail::current_pool();
    std::uint64_t slice_bytes_;

    // The morsel in hand, with the place of the next pair: a row and the
    // windows of it that are listed.
    dstd::Optional<Morsel> morsel_;
    const std::int64_t* times_ = nullptr;
    // Whether one of its times is null.
    bool nulls_ = false;
    std::int64_t row_ = 0;
    std::uint64_t taken_ = 0;
    // The most bytes of a row in the columns that have one bound for all rows,
    // the other columns, and what a gather of a nested column joins whole.
    std::size_t fixed_bytes_ = 0;
    std::size_t join_bytes_ = 0;
    dstd::Vector<int> varied_;

    // At most two: the windows of a third start when the first is final.
    dstd::Vector<Stage> stages_;
    std::size_t target_ = 0;
    std::int64_t unfolded_ = 0;
    ResultChunks chunks_;

    bool seen_ = false;
    // Whether the first stage is final and on disk.
    bool drain_ = false;
    bool ended_ = false;
    bool done_ = false;
    bool sent_ = false;
    // Whether a window was listed, and the number of the last one.
    bool made_ = false;
    std::uint64_t newest_ = 0;
    WindowGrid grid_;
    // The last time read, and the last one with a pair listed.
    std::int64_t last_ = 0;
    std::int64_t listed_ = 0;
    std::int64_t rows_seen_ = 0;
};

}  // namespace

namespace lazy_internal {

CursorResult make_group_by_dynamic(dstd::UniquePtr<Cursor> in,
                                   dstd::Vector<dstd::String> sch,
                                   dstd::String time_col, std::int64_t every,
                                   std::int64_t period,
                                   dstd::Vector<GroupAgg> aggs,
                                   std::int64_t origin, bool origin_min,
                                   std::uint64_t budget, TypedInput typed) {
    if (every <= 0)
        return invalid_argument<"group_by_dynamic: every must be > 0">();
    for (const GroupAgg& a : aggs)
        if (a.out == time_col)
            return invalid_argument<
                "group_by_dynamic: the aggregate {} has the time column's "
                "name">(a.out);
    auto time_at = require_col(sch, time_col, "group_by_dynamic");
    if (!time_at) return time_at.error();
    const LoweredGroupAggs lowered = lower_group_aggs(aggs);
    dstd::Vector<dstd::String> columns;
    dstd::Vector<int> value_idx;
    for (const dstd::String& name : lowered.value_names) {
        auto at = require_col(sch, name, "group_by_dynamic");
        if (!at) return at.error();
        // Two aggregates can read one column in two forms.
        if (column_index_of(columns, name) >= 0) continue;
        value_idx.push_back(*at);
        columns.push_back(name);
    }
    // An aggregate may read the time column too, so the key has another name.
    dstd::String key = time_col;
    while (column_index_of(columns, key) >= 0) key.push_back('_');
    columns.push_back(std::move(key));
    const std::size_t window_bytes =
        AGG_GROWTH_COPIES *
            (agg_group_bytes(lowered.specs) + WINDOW_INDEX_BYTES) +
        agg_new(lowered.specs)->n_msk * MergeSketch::MAX_BINS *
            sizeof(std::uint32_t);
    return dstd::make_unique<GroupByDynamicCursor>(
        std::move(in), std::move(time_col), *time_at, std::move(value_idx),
        std::move(columns), std::move(aggs), window_bytes, every,
        period <= 0 ? every : period, origin, origin_min, budget,
        std::move(typed));
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
