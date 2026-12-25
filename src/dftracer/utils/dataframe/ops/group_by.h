// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H
#define DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/exec/op.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>

#if DFTRACER_UTILS_TEST_PROBES
#include <atomic>
#endif

namespace dftracer::utils::dataframe::ops {

/// The values of the one Int64 key of a group-by that wants its groups in key
/// order. They are `step` apart.
struct KeyRange {
    /// 0 for a group-by that asks no order.
    std::int64_t step = 0;
    /// The least distance from the first key on disk to
    /// @ref GroupByOp::last_key.
    std::int64_t width = 0;
};

/// What a group-by computes over the columns `columns` of its input.
struct GroupBySpec {
    dstd::Vector<dstd::String> columns;
    dstd::Vector<dstd::String> keys;
    dstd::Vector<GroupAgg> aggs;
    /// Aggregates of each column, and each field of the rest column, whose name
    /// starts with `dyn_prefix`.
    dstd::Vector<AggDynSpec> dyn;
    dstd::String dyn_prefix;
    /// See @ref lazy_internal::make_group_by.
    lazy_internal::TypedInput typed;
    /// With a range the pieces of @ref GroupByOp::finish_next come in the order
    /// of the key: each key of a piece is above those of the piece before.
    KeyRange range{};
};

/// The output a state finalizes to, and its flat copy, each at most about the
/// state's size.
inline constexpr std::size_t FINALIZE_COPIES = 2;

/// The group-by of a morsel stream. With nothing on disk the groups come in the
/// order the rows first show them. Past the budget the states are cut by a hash
/// of the group key into part files, so every write of a key lands in the same
/// part. Each part is then merged in memory on its own, split again by a salted
/// hash when its merged state still exceeds the budget, and given as one piece.
/// A part that no split makes small enough, such as one group with more values
/// of an exact quantile than the budget, sorts those values on disk.
class GroupByOp final : public exec::SinkOp {
    struct Bound {};

   public:
    /// `morsel_rows` is the most rows of a morsel of the run. A name that is no
    /// column is the error of the group-by.
    static dstd::Result<dstd::UniquePtr<GroupByOp>> bind(
        GroupBySpec spec, std::uint64_t budget, std::int64_t morsel_rows);

    /// The same for rows that hold `keys.size()` key columns and then `values`
    /// value columns, which the specs name by index.
    static dstd::UniquePtr<GroupByOp> bind(dstd::Span<const dstd::String> keys,
                                           std::size_t values,
                                           dstd::Vector<AggSpec> specs,
                                           std::uint64_t budget,
                                           std::int64_t morsel_rows);

    /// Only bind() makes one.
    GroupByOp(Bound, GroupBySpec spec, std::uint64_t budget,
              std::int64_t morsel_rows);

    /// The next rows of a source as the fold reads them, at most `rows` and few
    /// enough that the state of one morsel stays within an eighth of the spill
    /// threshold. `take(n)` gives the next n rows, and the same rows when it is
    /// called again. When a hard cap refuses a step or has no room to fold the
    /// rows, the groups so far go to disk; with none to write, the rows are
    /// halved, down to one.
    template <class Take>
    dstd::Result<Morsel> read(std::int64_t rows, Take take) {
        rows = std::min(rows, slice_rows_);
        // One row goes on with no room to fold it: the rows in hand fold first.
        bool any = false;
        while (true) {
            dstd::Result<Morsel> m = take(rows);
            if (m)
                if (auto flat = make_flat(*m); !flat)
                    m = dstd::Unexpected(flat.error());
            if (m ? any || can_fold(*m)
                  : m.error().condition() != dstd::Condition::OutOfMemory)
                return m;
            // The write takes the room of these rows.
            if (m) *m = Morsel{};
            auto wrote = spill();
            if (!wrote.has_value()) return wrote.error();
            if (*wrote) continue;
            if (rows < 2 && !m) return m;
            any = rows < 2;
            if (rows > 1) rows /= 2;
        }
    }

    /// The bytes read() copies to make column `at` of a morsel, which holds
    /// `c`, flat; 0 when the fold reads it as it is.
    std::size_t copy_bytes(int at, const Series& c) const;

    dstd::StringView name() const override { return "group by"; }
    std::size_t need(dstd::Span<const Morsel> batch) const override;
    dstd::Result<void> sink(dstd::Span<const Morsel> batch,
                            dstd::Span<const std::int64_t> row_base) override;
    bool over_limit(dstd::Span<const Morsel> in_hand) override;
    dstd::Result<bool> spill() override;
    dstd::Result<dstd::Optional<DataFrame>> finish_next() override;
    /// As @ref finish_next, for a reader of `rows` groups: no part of the disk
    /// is read once there are as many.
    dstd::Result<dstd::Optional<DataFrame>> finish_next(std::int64_t rows);

    /// Before the end of the input: finalizes the groups whose key is at most
    /// `key` and lets go of them; the others stay in place. Needs one Int64 key
    /// that no row has null. Rows that show new keys in ascending order save it
    /// a sort of the groups.
    /// Gives nullopt when there is no such group, or the state is on disk: also
    /// when a hard cap has no room for the output and sends it there now.
    dstd::Result<dstd::Optional<DataFrame>> take_through(std::int64_t key);
    /// Whether the state went to disk at least once.
    bool spilled() const { return spilled_; }
    /// With a KeyRange, the key the parts on disk reach to. A key above it goes
    /// to the last part, which no split makes smaller.
    std::int64_t last_key() const { return range_.last; }
    /// Raises last_key() to `key`, until the state goes to disk.
    void reach(std::int64_t key) {
        if (!spilled_) range_.last = std::max(range_.last, key);
    }
    /// Whether no group is held, in memory or on disk.
    bool empty() const {
        return !spilled_ && (!base_ || agg_group_count(*base_) == 0);
    }

    std::uint64_t resident_bytes() const { return gov_.reserved(); }

   private:
    // The least and the greatest key of some groups.
    struct KeySpan {
        std::int64_t first = std::numeric_limits<std::int64_t>::max();
        std::int64_t last = std::numeric_limits<std::int64_t>::min();
    };
    struct Part {
        dstd::Path path;
        std::uint64_t bytes;
        int depth;
        // With a KeyRange, of the groups in the file.
        KeySpan span;
    };

    // The last step of bind(), once the specs are known.
    void open();
    bool reads_by_ref(int at) const;
    bool reads_as_is(int at, const Series& c) const;
    // Makes the columns of `m` that the fold cannot read as they are, such as
    // the selections of a filter, flat. Under a hard cap the OutOfMemory error
    // comes back when a copy has no room.
    dstd::Result<void> make_flat(Morsel& m) const;
    dstd::Vector<const Series*> pick(const Morsel& m,
                                     dstd::Span<const int> at) const;
    dstd::Vector<AggDynInput> dyn_inputs(const Morsel& m,
                                         DataFrame& rest) const;
    std::size_t fold_need(const Morsel& m) const;
    // How much a fold of `m` can add to a float sum, and the bytes of one part
    // of its float columns.
    dstd::Pair<double, std::size_t> float_sums(const Morsel& m) const;
    bool can_fold(const Morsel& m) const;
    dstd::Result<void> fold(AggState& st, const Morsel& m,
                            std::int64_t row_base) const;
    bool folds_in_turn() const;
    dstd::Result<void> fold_partials(dstd::Span<const Morsel> batch,
                                     dstd::Span<const std::int64_t> row_base);
    void merge_partials(dstd::Vector<AggStatePtr>& partials);
    std::size_t partial_need(std::int64_t rows) const;
    bool batch_full(dstd::Span<const Morsel> in_hand);
    bool empty_input(Morsel& out) const;
    dstd::Result<dstd::Optional<DataFrame>> finish();
    static void flatten(DataFrame& f);
    bool admit_finalize(memory::Reservation& room, const AggState& state,
                        std::size_t copies = FINALIZE_COPIES);

    dstd::Result<void> spill_state(const AggState& state);
    dstd::Result<void> close_parts();
    dstd::Vector<dstd::Vector<std::int64_t>> split_groups(
        const AggState& state, std::size_t parts, int salt,
        const KeySpan& span) const;
    dstd::Result<void> write_split(const AggState& state,
                                   dstd::Vector<dstd::File>& out,
                                   dstd::Vector<std::uint64_t>& bytes,
                                   dstd::Vector<KeySpan>& spans, int salt,
                                   const KeySpan& span) const;
    dstd::Result<void> write_slices(const AggState& state, std::int64_t g,
                                    std::size_t others, dstd::File& out,
                                    std::uint64_t& bytes) const;
    template <class F>
    dstd::Result<void> read_batches(const Part& part, std::uint64_t limit,
                                    F&& fn) const;
    AggStatePtr merge_batch(AggStatePtr acc,
                            dstd::Vector<AggStatePtr>& batch) const;
    std::uint64_t batch_bytes() const;
    dstd::Result<void> split_part(const Part& part);
    dstd::Result<void> split_part_into(const Part& part,
                                       dstd::Vector<dstd::Path>& paths,
                                       dstd::Vector<dstd::File>& out);
    dstd::Result<DataFrame> finalize_part(const AggState& merged) const;
    dstd::Result<DataFrame> merge_sorted(const Part& part);
    dstd::Result<dstd::Optional<DataFrame>> merge_next();
    dstd::Result<dstd::Optional<DataFrame>> next_piece(std::int64_t rows);
    void queue_pieces(std::int64_t rows);

    GroupBySpec in_;
    std::uint64_t budget_;
    std::int64_t morsel_rows_;
    dstd::Vector<int> key_idx_;
    dstd::Vector<int> value_idx_;
    // The input columns that a UDAF reads.
    dstd::Vector<int> udaf_idx_;
    dstd::Vector<AggSpec> specs_;
    // The input columns that feed a dyn aggregate, with their names less the
    // prefix.
    dstd::Vector<dstd::Pair<int, dstd::String>> dyn_columns_;
    bool rest_dyn_ = false;
    dstd::Vector<std::int32_t> sum_cols_;
    bool dyn_sums_ = false;

    // A state of the specs that folds no row.
    AggStatePtr shape_;
    // The rows folded since the last spill, with their groups in row order;
    // null when there are none.
    AggStatePtr base_;
    std::int64_t rows_held_ = 0;
    std::size_t base_bytes_ = 0;
    // Two threads must not feed the specs.
    bool serial_ = false;
    // The largest partial of the last batch that made some; 0 until then.
    std::size_t partial_bytes_ = 0;
    std::int64_t partial_rows_ = 1;
    // Of the batch in hand: its bytes, its rows and what its partials are
    // foreseen to take.
    std::size_t in_hand_bytes_ = 0;
    std::int64_t rows_in_hand_ = 0;
    std::size_t partials_in_hand_ = 0;
    std::int64_t slice_rows_;
    // The governor asked for bytes while a batch was read, so spill after it.
    bool asked_ = false;

    bool any_morsel_ = false;
    bool finished_ = false;
    bool spilled_ = false;
    // With a KeyRange, what the first split divides.
    KeySpan range_;
    AggDynLayout layout_;
    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Vector<dstd::Path> part_paths_;
    dstd::Vector<dstd::File> part_out_;
    dstd::Vector<std::uint64_t> part_bytes_;
    dstd::Vector<KeySpan> part_spans_;
    dstd::Vector<Part> todo_;
    // What queue_pieces() read, in the order it leaves.
    dstd::Deque<dstd::Result<DataFrame>> ready_;
    Governor gov_{"group_by"};
};

/// The group-by of whole columns, run by a GroupByOp on this thread, which
/// writes its groups to disk when the hard cap has no room for them. The groups
/// then come in no set order. Each key and value is a column of the same rows,
/// and a null value is one that `computed` supplies, a window of rows at a
/// time.
dstd::Result<DataFrame> group_columns(dstd::Span<const Series* const> keys,
                                      dstd::Span<const Series* const> values,
                                      dstd::Vector<AggSpec> specs,
                                      dstd::Span<const dstd::String> key_names,
                                      const AggComputed* computed = nullptr);

/// How many times group_columns() ran since the process started. For tests: a
/// group-by that a hard cap refuses in memory raises it.
std::uint64_t group_columns_runs();

#if DFTRACER_UTILS_TEST_PROBES
/// What the group-by operators of the process did.
struct GroupByProbe {
    std::atomic<std::uint64_t> runs{0};
    /// Partial states folded, and the most bytes a batch held of them.
    std::atomic<std::uint64_t> partials{0};
    std::atomic<std::uint64_t> most_partial_bytes{0};
    /// States written to disk, and the most that were in flight at once.
    std::atomic<std::uint64_t> states_written{0};
    std::atomic<std::uint64_t> writing{0};
    std::atomic<std::uint64_t> most_writing{0};
    /// The room the last write asked for all its pieces under a hard cap.
    std::atomic<std::uint64_t> split_room{0};
    /// Batches of two or more pieces of a state made at once, and the most
    /// bytes of pieces and blobs that one made.
    std::atomic<std::uint64_t> piece_batches{0};
    std::atomic<std::uint64_t> most_piece_bytes{0};
    /// Groups written in slices, their slices, and the longest blob read back.
    std::atomic<std::uint64_t> sliced_groups{0};
    std::atomic<std::uint64_t> slices{0};
    std::atomic<std::uint64_t> longest_blob{0};
    /// Parts whose quantile values went to a sort on disk, and the runs of the
    /// sorts that ended.
    std::atomic<std::uint64_t> sorted_parts{0};
    std::atomic<std::uint64_t> sorted_runs{0};
    /// The splits a part may take, below 0 for the default, and the bytes of
    /// the sort, 0 for the default.
    std::atomic<int> max_depth{-1};
    std::atomic<std::uint64_t> sort_bytes{0};
    /// Set by a test: a refused eager group-by does not go to disk.
    std::atomic<bool> no_disk{false};
};
GroupByProbe& group_by_probe();
#endif

}  // namespace dftracer::utils::dataframe::ops

#endif  // DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H
