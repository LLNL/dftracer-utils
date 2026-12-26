// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstdint>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The rows of `in` as `op` reads them, so a group-by whose state grows fast per
// row (many dyn names) is checked against its budget before one morsel has
// outgrown it.
class SlicedRows : public Cursor {
   public:
    SlicedRows(Cursor& in, ops::GroupByOp& op) : in_(in), op_(op) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto fill_task = feed_.fill(in_, max_rows);
        const auto fill_ok = co_await std::move(fill_task).or_fail();
        if (!fill_ok) co_return MorselResult(dstd::nullopt);
        auto m = op_.read(std::min(max_rows, feed_.remaining()),
                          [&](std::int64_t n) { return feed_.try_peek(n); });
        if (!m) co_return m.error();
        feed_.skip(m->rows);
        co_return MorselResult(std::move(*m));
    }

   private:
    Cursor& in_;
    ops::GroupByOp& op_;
    MorselFeed feed_;
};

// The rows of a group-by, folded by ops::GroupByOp on the first pull and given
// at most max_rows at a time.
class GroupByCursor : public EndingCursor {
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

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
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

    void close() override {
        in_.reset();
        op_.reset();
        chunks_ = ResultChunks();
    }

   private:
    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        {
            memory::detail::Scope scope{run_};
            auto op = ops::GroupByOp::bind(std::move(spec_), budget_, max_rows);
            if (!op) co_return op.error();
            op_ = std::move(*op);
        }
        SlicedRows sliced(*in_, *op_);
        auto running =
            exec::run_sink(sliced, *op_, max_rows, MAX_ACCUMULATE_BATCH);
        auto ran = co_await std::move(running);
        in_.reset();
        co_return ran;
    }

    dstd::UniquePtr<Cursor> in_;
    ops::GroupBySpec spec_;
    std::uint64_t budget_;
    memory::Pool& run_ = memory::detail::current_pool();
    dstd::UniquePtr<ops::GroupByOp> op_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    ResultChunks chunks_;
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

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
