// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_OP_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_OP_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe::exec {

/// An operator that reads its whole input before it gives a result. It is the
/// one owner of its memory: nothing else is asked for room on its behalf.
class SinkOp {
   public:
    virtual ~SinkOp() = default;

    /// The name that an error of the run starts with.
    virtual dstd::StringView name() const = 0;

    /// Hard cap run only. The most bytes that sink() of the same batch
    /// allocates before the heap counts them. It folds no row.
    virtual std::size_t need(dstd::Span<const Morsel> batch) const = 0;

    /// Folds the batch. `row_base[z]` is the row id of row 0 of `batch[z]`. An
    /// error ends the run.
    virtual dstd::Result<void> sink(
        dstd::Span<const Morsel> batch,
        dstd::Span<const std::int64_t> row_base) = 0;

    /// Called after each sink(), once the room of that fold is let go. What the
    /// operator does here asks for room of its own.
    virtual dstd::Result<void> after_fold() { return {}; }

    /// Asked after each morsel of a batch, with the morsels in hand: true ends
    /// the batch. Asked after a fold with none in hand: true
    /// sends the state to disk.
    virtual bool over_limit(dstd::Span<const Morsel> in_hand) = 0;

    /// Writes the state to disk and empties it. False when it holds nothing.
    virtual dstd::Result<bool> spill() = 0;

    /// After the end of input: the next piece of the result, nullopt after the
    /// last one. A run with nothing on disk gives one piece.
    virtual dstd::Result<dstd::Optional<DataFrame>> finish_next() = 0;
};

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_OP_H
