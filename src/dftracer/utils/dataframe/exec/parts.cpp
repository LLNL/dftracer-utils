// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <utility>

namespace dftracer::utils::dataframe::exec {

dstd::Result<void> PartHolder::add(DataFrame&& df) {
    if (budget_ != memory::NO_SPILL_BUDGET) {
        if (!file_)
            held_ = dstd::bits::add_sat<std::uint64_t>(
                held_, spill::new_buffer_bytes(df.columns, seen_));
        if (held_ > budget_) {
            if (!file_) {
                auto file = spill::PartFile::create();
                if (!file) return file.error();
                file_ = std::move(*file);
            }
            auto spilled = file_->append(df.columns);
            if (!spilled) return spilled.error();
            df.columns = std::move(*spilled);
        }
    }
    parts_.push_back(std::move(df));
    return {};
}

PartJoin::PartJoin(dstd::Vector<DataFrame> parts, ConcatPlan plan,
                   memory::Reservation room)
    : room_(std::move(room)), parts_(std::move(parts)), plan_(std::move(plan)) {
    out_.names = plan_.names();
    out_.columns.resize(out_.names.size());
    failed_.resize(out_.columns.size());
}

dstd::Result<PartJoin> PartJoin::make(dstd::Vector<DataFrame> parts) {
    // Room for a chunk of each part and column, with its first row, and two
    // lists of the parts for the column at hand.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0 && !parts.empty()) {
        constexpr std::size_t CHUNK_BYTES =
            sizeof(dftu_series) + lazy_internal::SHARE_BLOCK_BYTES +
            sizeof(dftu_nested) + sizeof(std::int64_t);
        constexpr std::size_t LISTED_BYTES =
            sizeof(Series) + sizeof(dstd::SharedPtr<dftu_series>);
        const std::size_t need = dstd::bits::mul_sat(
            parts.size(),
            dstd::bits::add_sat(
                dstd::bits::mul_sat(parts.front().columns.size(), CHUNK_BYTES),
                LISTED_BYTES));
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"collect: no memory for {} bytes to "
                                         "join {} parts">(
                    dstd::Condition::OutOfMemory, need, parts.size()));
    }
    dstd::Vector<const DataFrame*> ptrs;
    ptrs.reserve(parts.size());
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    auto plan = ConcatPlan::make(ptrs, concat_how_for(parts));
    if (!plan) return plan.error();
    return PartJoin(std::move(parts), std::move(*plan), std::move(room));
}

void PartJoin::join(std::size_t c) {
    auto chunks = plan_.chunks(c);
    if (!chunks) {
        failed_[c] = chunks.error();
        return;
    }
    auto column = chunked_column(std::move(*chunks));
    if (column)
        out_.columns[c] = std::move(*column);
    else
        failed_[c] = column.error();
}

dstd::Result<DataFrame> PartJoin::finish() {
    for (auto& f : failed_)
        if (f) return *f;
    return std::move(out_);
}

dstd::Result<DataFrame> join_parts_now(dstd::Vector<DataFrame> parts) {
    if (parts.empty()) return DataFrame{};
    // Concat cannot rejoin a nested column, which a single part may carry.
    if (parts.size() == 1) return std::move(parts.front());
    auto made = PartJoin::make(std::move(parts));
    if (!made) return made.error();
    for (std::size_t c = 0; c < made->num_columns(); ++c) made->join(c);
    return made->finish();
}

}  // namespace dftracer::utils::dataframe::exec
