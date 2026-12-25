// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H

#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe::exec {

/// Collects parts of one result. Once the parts held in memory pass `budget`,
/// every later part is written to one unlinked spill file and held as mapped
/// columns.
class PartHolder {
   public:
    explicit PartHolder(std::uint64_t budget) : budget_(budget) {}

    dstd::Result<void> add(DataFrame&& df);
    dstd::Vector<DataFrame> take() { return std::move(parts_); }

   private:
    std::uint64_t budget_;
    dstd::Vector<DataFrame> parts_;
    dstd::UniquePtr<spill::PartFile> file_;
    std::uint64_t held_ = 0;
    dstd::HashSet<const void*, dstd::PtrHash> seen_;
};

/// The join of the parts of one result, a chunk of each column for each part.
/// The parts reach ConcatPlan as they arrived and it aligns them to the output
/// schema, so a part that needs a type conversion or a null fill is copied back
/// in memory for that column only. Join each column one time, then finish.
class PartJoin {
   public:
    /// At least two parts. Under a hard cap the join is admitted first, and the
    /// OutOfMemory error comes back when the room is not there.
    static dstd::Result<PartJoin> make(dstd::Vector<DataFrame> parts);

    std::size_t num_columns() const { return out_.columns.size(); }
    /// Safe to call for different columns at once.
    void join(std::size_t c);
    dstd::Result<DataFrame> finish();

   private:
    PartJoin(dstd::Vector<DataFrame> parts, ConcatPlan plan,
             memory::Reservation room);

    memory::Reservation room_;
    dstd::Vector<DataFrame> parts_;
    ConcatPlan plan_;
    DataFrame out_;
    dstd::Vector<dstd::Optional<dstd::Error>> failed_;
};

/// The parts as one frame, joined on this thread. No part gives an empty frame.
dstd::Result<DataFrame> join_parts_now(dstd::Vector<DataFrame> parts);

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
