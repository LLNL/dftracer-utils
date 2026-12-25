// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_WINDOW_LARGE_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_WINDOW_LARGE_H

#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazy/frame_op.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// What the window over a stream (window_stream.cpp) and the window over one
// partition on disk (window_large.cpp) share.
namespace dftracer::utils::dataframe::lazy_internal {

// One window function of a streaming window, as the cursor needs it: the
// columns it reads, its output name, and how much of the rows around a row it
// reads.
struct WindowSpecInfo {
    dftu_window_func func = DFTU_WINDOW_ROW_NUMBER;
    int value = -1;
    dstd::String out;
    std::size_t result = 0;   // its place among the results of its cursor
    std::int64_t before = 0;  // rows behind (a lag, a row frame)
    std::int64_t after = 0;   // rows ahead (a lead, a row frame)
    bool unbounded = false;   // a bound the cursor cannot cut inside
    bool whole = false;       // a frame over the whole partition
    bool start = false;       // a frame from the partition start
    bool to_end = false;      // a row or range frame to the partition end
    int tail = -1;            // its slot in PartitionStats::tail_specs
    std::int64_t nth = 0;     // nth_value
    bool range = false;       // a RANGE frame, bounded by `pre` and `fol`
    double pre = 0.0;
    double fol = 0.0;
    std::int64_t min_count = 0;
    std::int64_t buckets = 0;  // ntile
    int time = -1;             // sessionize, rate
    int end = -1;
    double gap = 0.0;
    double span = 0.0;
    // The spec as it was given, for a partition answered from disk.
    std::int64_t offset = 0;     // lag, lead, nth_value, ntile
    std::int64_t preceding = 0;  // the bounds of a frame that has them
    std::int64_t following = 0;
    bool from_start = false;     // no preceding bound
    bool to_last = false;        // no following bound
    bool by_value = false;       // a RANGE frame
    int by = -1;                 // arg_min and arg_max
    double q = 0.0;
};

/// A partition under this many bytes is never worth a file.
inline constexpr std::uint64_t LARGE_PARTITION_MIN = std::uint64_t{64} << 10;

// The rows of a session function in order (steps of the window kernel).
struct SessionSteps {
    std::int64_t id = 0;
    double first = 0.0;
    double end = 0.0;

    std::int64_t step(double at, double until, double gap, double span);
};

/// The tile of row `local` of a partition of `size` rows.
std::int64_t ntile_of(std::int64_t local, std::int64_t size,
                      std::int64_t buckets);

// The window over the rows of one partition, already in order, without the
// partition columns as keys, for functions that go on across a cut. Null when
// some of them do not.
dstd::UniquePtr<Cursor> cutting_window(
    dstd::UniquePtr<Cursor> rows, dstd::Vector<dstd::String> sch,
    dstd::Vector<std::size_t> order, dstd::Vector<WindowSpecInfo> specs,
    dstd::StringView name, const OpDesc& op,
    dstd::SharedPtr<const OwnedFrameOpArgs> args, dstd::Span<const Series> head,
    std::uint64_t budget);

/// The rows of one partition on disk. Read it as a cursor after answer().
class SpilledPartition : public Cursor {
   public:
    /// Takes the next rows of the partition.
    virtual dstd::Result<void> add(const Morsel& m) = 0;
    /// Answers every function, after the last add().
    virtual coro::CoroTask<dstd::Result<void>> answer() = 0;
};

/// Whether a partition on disk can answer `w`.
bool answers_from_disk(const WindowSpecInfo& w);

dstd::UniquePtr<SpilledPartition> make_spilled_partition(
    dstd::Vector<dstd::String> sch, dstd::Vector<std::size_t> order,
    dstd::Vector<WindowSpecInfo> specs, dstd::String name, OpDesc op,
    dstd::SharedPtr<const OwnedFrameOpArgs> args, std::uint64_t budget);

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_WINDOW_LARGE_H
