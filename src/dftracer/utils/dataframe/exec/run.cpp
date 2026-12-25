// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe::exec {

#if DFTRACER_UTILS_TEST_PROBES
SinkRunProbe& sink_run_probe() {
    static SinkRunProbe probe;
    return probe;
}
#endif

namespace {

#if DFTRACER_UTILS_TEST_PROBES
bool chosen(std::int64_t at, std::uint64_t fold) {
    return at == SinkRunProbe::EVERY || at == static_cast<std::int64_t>(fold);
}
#endif

// The batch in hand and the row ids of its morsels.
class SinkRun {
   public:
    SinkRun(SinkOp& op, std::size_t batch_morsels)
        : op_(op), batch_morsels_(batch_morsels) {
        batch_.reserve(batch_morsels);
        row_base_.reserve(batch_morsels);
    }

    // False when the batch ends with this morsel.
    bool take(Morsel m) {
        row_base_.push_back(m.numbered ? m.row_id() : rows_seen_);
        rows_seen_ = std::max(rows_seen_, row_base_.back() + m.rows);
        batch_.push_back(std::move(m));
        if (op_.over_limit(batch_) || batch_.size() >= batch_morsels_)
            return false;
        // The source makes the next morsel, so its room is not taken here.
        return memory::explicit_hard_cap() == 0 ||
               memory::detail::current_pool().try_reserve(dstd::bits::mul_sat(
                   spill::columns_bytes(batch_.back().columns),
                   std::size_t{2}));
    }

    dstd::Result<void> flush() {
        std::size_t lo = 0;
        while (lo < batch_.size()) {
            memory::Reservation room;
            auto admitted = admit(lo, room);
            if (!admitted) return admitted.error();
            const std::size_t count = *admitted;
            auto folded = op_.sink(window<Morsel>(batch_, lo, count),
                                   window<std::int64_t>(row_base_, lo, count));
            if (!folded) return folded;
            room.release();
            auto settled = op_.after_fold();
            if (!settled) return settled;
            bool over = op_.over_limit({});
#if DFTRACER_UTILS_TEST_PROBES
            SinkRunProbe& probe = sink_run_probe();
            over = over || chosen(probe.spill_at, folds_);
            probe.folds.fetch_add(1);
            probe.spills.fetch_add(over ? 1 : 0);
            for (const Morsel& m : window<Morsel>(batch_, lo, count))
                probe.rows.fetch_add(static_cast<std::uint64_t>(m.rows));
            ++folds_;
#endif
            if (over) {
                auto spilled = op_.spill();
                if (!spilled.has_value()) return spilled.error();
            }
            lo += count;
        }
        batch_.clear();
        row_base_.clear();
        return {};
    }

   private:
    template <class T>
    static dstd::Span<const T> window(dstd::Span<const T> all, std::size_t at,
                                      std::size_t count) {
        return all.subspan(at, count);
    }

    // How many morsels from `lo` fold at once, with their room under the hard
    // cap. A refusal changes no state of the op but by a spill.
    dstd::Result<std::size_t> admit(std::size_t lo, memory::Reservation& room) {
        std::size_t count = batch_.size() - lo;
        bool spilled = false;
#if DFTRACER_UTILS_TEST_PROBES
        std::uint64_t asks = 0;
#endif
        while (memory::explicit_hard_cap() != 0) {
            const std::size_t need =
                op_.need(window<Morsel>(batch_, lo, count));
            room = memory::detail::current_pool().try_reserve(need);
#if DFTRACER_UTILS_TEST_PROBES
            SinkRunProbe& probe = sink_run_probe();
            if (chosen(probe.refuse_at, folds_) && asks < probe.refusals)
                room.release();
            probe.most_asks = std::max(probe.most_asks.load(), ++asks);
#endif
            if (room) break;
            if (count > 1) {
                count /= 2;
                continue;
            }
            if (!spilled) {
                spilled = true;
                auto out = op_.spill();
                if (!out.has_value()) return out.error();
                if (*out) continue;
            }
            if (batch_[lo].rows < 2)
                return dstd::Unexpected(
                    dstd::Error::from_format<
                        "{}: no memory to fold a morsel ({} bytes)">(
                        dstd::Condition::OutOfMemory, op_.name(), need));
            auto split = lazy_internal::split_morsel(batch_, row_base_, lo);
            if (!split) return split.error();
#if DFTRACER_UTILS_TEST_PROBES
            sink_run_probe().splits.fetch_add(1);
#endif
        }
        return count;
    }

    SinkOp& op_;
    std::size_t batch_morsels_;
    dstd::Vector<Morsel> batch_;
    dstd::Vector<std::int64_t> row_base_;
    std::int64_t rows_seen_ = 0;
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t folds_ = 0;
#endif
};

}  // namespace

coro::CoroTask<dstd::Result<void>> run_sink(Cursor& source, SinkOp& op,
                                            std::int64_t morsel_rows,
                                            std::size_t batch_morsels) {
    SinkRun run(op, batch_morsels);
    bool eof = false;
    while (!eof) {
        bool more = true;
        while (more) {
            auto next = source.next(morsel_rows);
            auto m = co_await std::move(next).or_fail();
            eof = !m;
            more = m && run.take(std::move(*m));
        }
        auto flushed = run.flush();
        if (!flushed) co_return flushed;
    }
    co_return dstd::Result<void>{};
}

}  // namespace dftracer::utils::dataframe::exec
