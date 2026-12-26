// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H
#define DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

namespace dftracer::utils::dataframe {

/// A frame, or nothing at the end, or an error.
using FrameResult = dstd::Result<dstd::Optional<DataFrame>>;

/// `parts` as one frame: vertically when they share names and types, else
/// diagonally.
dstd::Result<DataFrame> merge_morsels(dstd::Vector<DataFrame>& parts);

/// The right-side rows a cross join has spooled since the process started. For
/// tests: a cross join whose right side is over a quarter of its budget
/// raises it by the right side's row count, one that fits does not.
std::uint64_t cross_join_spooled_rows();

/// The right-side blocks GraceJoin has read block by block since the process
/// started (for a Nest join, the key groups it has joined one pass each). For
/// tests: a partition that one key fills raises it.
std::uint64_t grace_join_blocks();

#if DFTRACER_UTILS_TEST_PROBES
/// The spooled rows that a split or a nest has read back.
extern std::atomic<std::uint64_t> g_grace_rows_read;
/// The first partitions with a side on disk when their join starts.
extern std::atomic<std::uint64_t> g_grace_disk_part_count;
#endif

/// A join whose right side does not fit the memory budget. Both sides are
/// split on the join key into partitions on disk; each partition then joins
/// in memory with a HashJoin, so the rows and columns equal the in-memory
/// join's. Rows with equal keys meet in one partition, including keys of
/// different number types (the partition is a hash of the value key), and a
/// row with a null key part goes to partition 0 on both sides, or where the
/// hash of its key with the null in it says when nulls match. The output
/// order is by partition. A partition whose right side is still over the
/// budget is split again with another seed, up to a depth limit; one that a
/// split cannot cut (one key holds its rows) is joined block by block: its
/// right side is read in blocks that fit the budget and the whole left
/// partition is probed against each, with the left rows that no block matched
/// emitted once at the end. A Lookup, Semi or Anti join reads such a
/// partition's right side in blocks too, and keeps per key only its first right
/// row and, for Lookup, the first value column in which a later row differs
/// (the conflict), then probes the left partition once against those first
/// rows, so it gives the rows and the error the in-memory join gives. That
/// state is held in memory: it is one row and the key text per distinct key of
/// the partition, and a partition that no split could cut holds few keys. A
/// Nest join reads the right side once to total the bytes of its rows by a hash
/// of their key, and packs the keys into groups of about a block. A few groups
/// of wide rows are read out of the right side one by one. Others are written
/// to files first, so each reads only its rows. Each group is one pass over the
/// left partition: a left row whose key is in it leaves with its list, the
/// others at the end with an empty list. A list holds the key's right rows in
/// their right order, as in memory. One key whose rows pass the budget is a
/// group alone, and its one list passes it, since a list cell is as large as
/// its key's rows. A probe takes as many left rows as the output share allows
/// from what the last ones made, and stops when the share is full, to go on
/// from there at the next call.
///
/// Call add_right() for every right morsel, add_left() for every left
/// morsel, start(), then next() until it gives nothing. Not thread-safe.
/// Not for a cross join, which has no key. add_right() gives an
/// @ref ErrorCode::InvalidArgument error for a morsel whose column names
/// differ from the first right morsel's.
class GraceJoin {
   public:
    /// Gives an @ref ErrorCode::InvalidArgument error for an uneven or empty
    /// key list and an @ref ErrorCode::NotFound error for a key column that
    /// a side lacks.
    static dstd::Result<dstd::UniquePtr<GraceJoin>> make(
        dstd::Vector<dstd::String> left_names,
        dstd::Vector<dstd::String> right_names,
        dstd::Vector<dstd::String> left_on, dstd::Vector<dstd::String> right_on,
        JoinHow how, dstd::String suffix, std::uint64_t budget,
        bool nulls_equal = false);

    /// Use @ref make; the key positions are those it resolved.
    GraceJoin(dstd::Vector<dstd::String> left_names,
              dstd::Vector<dstd::String> right_names,
              dstd::Vector<dstd::String> left_on,
              dstd::Vector<dstd::String> right_on, JoinHow how,
              dstd::String suffix, std::uint64_t budget, bool nulls_equal,
              dstd::SharedPtr<spill::Dir> dir,
              dstd::Vector<std::size_t> left_key,
              dstd::Vector<std::size_t> right_key);

    dstd::Result<void> add_right(const DataFrame& right);

    dstd::Result<void> add_left(const DataFrame& left);

    /// `left_templates` gives one column per left name, read for its type,
    /// for the unmatched right rows of a right or outer join.
    void start(dstd::Vector<Series> left_templates);

    coro::CoroTask<FrameResult> next(std::int64_t max_rows);

   private:
    struct Part {
        Part(std::uint64_t budget, const dstd::SharedPtr<spill::Dir>& dir)
            : right(budget, dir), left(budget, dir) {}
        spill::Spool right;
        spill::Spool left;
        std::int64_t right_rows = 0;
        std::int64_t left_rows = 0;
    };
    struct Work {
        dstd::UniquePtr<Part> part;
        int level = 0;
        bool blocks = false;  // a split cannot cut it: join it block by block
    };
    /// Right rows of a nest: the right side of the partition, or a file of
    /// some of its key groups.
    struct NestRun {
        common::RunFile file;   // no path for the right side of the partition
        int level = 0;          // the seed that splits its keys
        bool is_group = false;  // one group: all its rows are joined at once
    };
    /// The key groups of a run, about a block each, by the hash of the key.
    struct NestGroups {
        static constexpr std::uint32_t NONE =
            std::numeric_limits<std::uint32_t>::max();
        // `votes` is the majority vote of Boyer and Moore, weighted by bytes:
        // the rows of `hash` hold at least `votes`, all others at most
        // `bytes - votes`. The algorithm only, no code is taken:
        // https://www.cs.utexas.edu/~moore/best-ideas/mjrty/
        struct Bucket {
            std::uint64_t bytes = 0;
            std::uint64_t hash = 0;
            std::uint64_t votes = 0;
            std::uint32_t group = NONE;  // of the rows of every other hash
            std::uint32_t alone = NONE;  // of the rows of `hash`
        };
        dstd::Vector<Bucket> buckets;
        // Per group: some keys that are over a block only together, to be
        // split again.
        dstd::Vector<std::uint8_t> mixed;
        int level = 0;
        std::uint64_t rows = 0;
        std::uint64_t bytes = 0;

        void reset(int seed);
        void add(std::uint64_t hash, std::uint64_t row_bytes);
        void pack(std::uint64_t limit);
        // Whether each group is read out of the run, or is written to a file
        // first.
        bool is_reread() const;
        std::uint32_t count() const {
            return static_cast<std::uint32_t>(mixed.size());
        }
        std::uint32_t of(std::uint64_t hash) const;
    };
    struct Current {
        dstd::UniquePtr<Part> part;
        dstd::Optional<HashJoin> join;
        dstd::UniquePtr<Cursor> left;
        dstd::Optional<DataFrame> left_rows;  // the left morsel being probed
        std::int64_t left_at = 0;             // its next row
        dstd::Optional<DataFrame> piece;      // its rows from there, probed
        ProbePlace place;                     // where the probe of them is
        std::int64_t left_base = 0;           // its first row in the partition
        FlushPlace flushed;                   // the unmatched right rows given
        double expansion = 1.0;               // output rows per left row seen
        std::uint64_t out_row_bytes = 0;      // bytes per output row seen
        // Block by block only.
        bool blocks = false;
        dstd::UniquePtr<Cursor> right;       // the right spool, read in blocks
        dstd::Vector<std::uint8_t> matched;  // per left row: a block matched
        // Nest only: the right rows left to join, the last ones next, and the
        // run whose groups are joined now.
        dstd::Vector<NestRun> runs;
        NestRun run;
        NestGroups groups;
        std::uint32_t group = 0;  // its next group
        bool last_pass = false;   // probing done: the deferred left rows leave
    };

    using Parts = dstd::Vector<dstd::UniquePtr<Part>>;

    Parts make_parts(std::size_t n) const;
    dstd::Result<void> split(const DataFrame& rows, bool right_side, int level,
                             Parts& into);
    coro::CoroTask<dstd::Result<void>> split_part(Work work,
                                                  std::int64_t max_rows);
    coro::CoroTask<FrameResult> right_rows(Part& part, std::int64_t max_rows,
                                           JoinIndex& index);
    DataFrame empty_right() const;
    coro::CoroTask<FrameResult> right_block(std::int64_t max_rows);
    bool reads_heads() const;
    coro::CoroTask<dstd::Result<DataFrame>> lookup_heads(
        dstd::Vector<std::int64_t>& conflicts, std::int64_t max_rows);
    dstd::Result<dstd::UniquePtr<Cursor>> open_run() const;
    void drop_run();
    coro::CoroTask<dstd::Result<void>> assign_groups(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> write_groups(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<DataFrame>> read_group(std::uint32_t group,
                                                       std::int64_t max_rows);
    coro::CoroTask<FrameResult> next_group(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<bool>> next_block(std::int64_t max_rows);
    dstd::Result<void> start_join(DataFrame right,
                                  dstd::Optional<JoinIndex> index = {});
    dstd::Result<void> start_deferred();
    coro::CoroTask<FrameResult> probe_left(std::int64_t max_rows);
    coro::CoroTask<FrameResult> deferred_left(std::int64_t max_rows);

    dstd::Vector<dstd::SharedString> left_names_;
    dstd::Vector<dstd::SharedString> right_names_;
    dstd::Vector<dstd::String> left_on_;
    dstd::Vector<dstd::String> right_on_;
    dstd::Vector<std::size_t> left_key_;
    dstd::Vector<std::size_t> right_key_;
    JoinHow how_;
    dstd::String suffix_;
    std::uint64_t budget_;
    bool nulls_equal_ = false;
    dstd::SharedPtr<spill::Dir> dir_;
    Parts top_;
    dstd::Deque<Work> queue_;
    dstd::Optional<Current> cur_;
    dstd::Optional<DataFrame> right_template_;
    dstd::Vector<Series> left_templates_;
    dstd::Vector<Field> left_fields_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H
