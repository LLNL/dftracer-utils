// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_RUN_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_RUN_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/exec/op.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/result.h>

#include <cstddef>
#include <cstdint>

#if DFTRACER_UTILS_TEST_PROBES
#include <atomic>
#endif

namespace dftracer::utils::dataframe::exec {

/// Pulls `source` to its end in morsels of at most `morsel_rows` rows and folds
/// them into `op`, at most `batch_morsels` at a time. Under a hard cap a batch
/// that is refused is cut in halves; a refused morsel first sends the state of
/// `op` to disk, one time, and is then split down to one row. It holds no room
/// while it waits for the source. `source` and `op` outlive the task.
coro::CoroTask<dstd::Result<void>> run_sink(Cursor& source, SinkOp& op,
                                            std::int64_t morsel_rows,
                                            std::size_t batch_morsels);

/// @ref run_sink on this thread, with no coroutine, for a source that answers
/// each Cursor::try_next(), such as a frame in memory.
dstd::Result<void> run_sink_now(Cursor& source, SinkOp& op,
                                std::int64_t morsel_rows,
                                std::size_t batch_morsels);

#if DFTRACER_UTILS_TEST_PROBES
/// What the runs of the process did, and what a test makes each of them do. A
/// fold is one call of SinkOp::sink(), counted from 0 in each run.
struct SinkRunProbe {
    static constexpr std::int64_t NONE = -1;
    static constexpr std::int64_t EVERY = -2;

    std::atomic<std::uint64_t> folds{0};
    std::atomic<std::uint64_t> rows{0};
    std::atomic<std::uint64_t> splits{0};
    std::atomic<std::uint64_t> spills{0};
    /// The most times one fold asked for its room.
    std::atomic<std::uint64_t> most_asks{0};

    /// Under a hard cap, refuse the first `refusals` asks of this fold.
    std::atomic<std::int64_t> refuse_at{NONE};
    std::atomic<std::uint64_t> refusals{0};
    /// Send the state to disk after this fold.
    std::atomic<std::int64_t> spill_at{NONE};
};
SinkRunProbe& sink_run_probe();
#endif

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_RUN_H
