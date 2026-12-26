// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dataframe/lazy/window_large.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <iterator>
#include <limits>
#include <numeric>
#include <type_traits>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

std::atomic<std::uint64_t> window_spills_{0};

// Takes `bytes` of the pool into `room` for a copy made next, asked only under
// the hard cap. False when the pool has not that much.
bool take_room(std::uint64_t bytes, memory::Reservation& room) {
    if (memory::explicit_hard_cap() == 0) return true;
    room = memory::detail::current_pool().try_reserve(
        static_cast<std::size_t>(bytes));
    return static_cast<bool>(room);
}

dstd::Error no_room(std::uint64_t bytes) {
    return dstd::Error::from_format<
        "window: no memory for {} bytes of a large partition">(
        dstd::Condition::OutOfMemory, bytes);
}

// The bytes a sort buffer or a count tree may take: `want`, halved under the
// hard cap until the pool has the room.
std::uint64_t partition_share(std::uint64_t want) {
    want = std::max(want, LARGE_PARTITION_MIN);
    memory::Reservation room;
    while (want > LARGE_PARTITION_MIN && !take_room(want, room)) want /= 2;
    return want;
}

// Adds the rows of `m` to `to` in blocks of about `block` bytes.
dstd::Result<void> add_blocks(spill::Spool& to, const Morsel& m,
                              std::uint64_t block) {
    if (m.rows <= 0) return {};
    const std::int64_t n = rows_within(
        block,
        spill::columns_bytes(m.columns) / static_cast<std::uint64_t>(m.rows),
        m.rows);
    for (std::int64_t off = 0; off < m.rows; off += n) {
        const std::int64_t len = std::min(n, m.rows - off);
        auto part = try_slice_morsel(m, off, len);
        if (!part) return part.error();
        auto added = to.add(std::move(part->columns), len);
        if (!added) return added;
    }
    return {};
}

// Reads the blocks of a spool for a walk whose row number only grows, or only
// falls when it is opened backward. A cell that outlives the block shares it.
class Lane {
   public:
    struct Block {
        dstd::Vector<Series> columns;
        dstd::Vector<dstd::Optional<ColumnReader>> views;
        dstd::Vector<std::uint64_t> row_bytes;  // the mean of each column
        std::int64_t rows = 0;

        // The bytes of one cell of text, or the mean of another type.
        std::uint64_t cell_bytes(std::size_t k, std::int64_t at) const {
            const dstd::Optional<ColumnReader>& v = views[k];
            if (!v || !v->is_bytes()) return row_bytes[k];
            return sizeof(std::int64_t) +
                   (v->is_null(at) ? 0 : v->get_bytes(at).size());
        }
    };

    static dstd::SharedPtr<Block> make_block(Morsel m) {
        auto block = dstd::make_shared<Block>();
        block->rows = m.rows;
        for (Series& c : m.columns) {
            block->views.emplace_back();
            if (ColumnReader::supports(c.type()))
                block->views.back().emplace(c);
            block->row_bytes.push_back(
                spill::columns_bytes({&c, 1}) /
                static_cast<std::uint64_t>(std::max<std::int64_t>(m.rows, 1)));
            block->columns.push_back(std::move(c));
        }
        return block;
    }

    // Asks `in` for blocks of `rows` rows. A spool gives them as they were
    // added.
    void open(dstd::UniquePtr<Cursor> in,
              std::int64_t rows = DEFAULT_BATCH_SIZE) {
        in_ = std::move(in);
        block_rows_ = rows;
        first_ = end_ = 0;
        backward_ = false;
    }
    dstd::Result<void> open(spill::Spool& spool) {
        auto reader = spool.reader();
        if (!reader) return reader.error();
        open(std::move(*reader));
        return {};
    }
    dstd::Result<void> open_backward(spill::Spool& spool, std::int64_t rows) {
        auto reader = spool.reverse_reader(spill::Spool::Reverse::Pieces);
        if (!reader) return reader.error();
        open(std::move(*reader));
        first_ = end_ = rows;
        backward_ = true;
        return {};
    }

    bool holds(std::int64_t row) const { return row >= first_ && row < end_; }

    coro::CoroTask<dstd::Result<void>> seek(std::int64_t row) {
        while (!holds(row)) {
            block_.reset();
            auto task = in_->next(block_rows_);
            auto m = co_await std::move(task).or_fail();
            if (!m) dstd::fatal("window: a spool ends before its rows do");
            if (backward_) {
                end_ = first_;
                first_ -= m->rows;
            } else {
                first_ = end_;
                end_ += m->rows;
            }
            block_ = make_block(std::move(*m));
        }
        co_return dstd::Result<void>{};
    }

    const dstd::SharedPtr<Block>& block() const { return block_; }
    std::int64_t at(std::int64_t row) const { return row - first_; }
    const Series& column(std::size_t k = 0) const { return block_->columns[k]; }
    const ColumnReader& view(std::size_t k = 0) const {
        return *block_->views[k];
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::SharedPtr<Block> block_;
    std::int64_t block_rows_ = DEFAULT_BATCH_SIZE;
    std::int64_t first_ = 0;
    std::int64_t end_ = 0;
    bool backward_ = false;
};

// A cell of a lane's block, kept after the lane has moved on.
struct LaneCell {
    dstd::SharedPtr<Lane::Block> block;
    std::int64_t at = 0;

    void set(const Lane& lane, std::int64_t row) {
        if (block != lane.block()) block = lane.block();
        at = lane.at(row);
    }
    const ColumnReader& view(std::size_t k = 0) const {
        return *block->views[k];
    }
};

// Builds columns of numbers row by row and hands them to a spool in blocks.
class NumberOut {
   public:
    NumberOut(spill::Spool& to, std::uint64_t block, NumClass cls, TypeId type)
        : to_(to), block_(block) {
        add_column(cls, type);
    }
    void add_column(NumClass cls, TypeId type) {
        cols_.push_back({{}, {}, cls, type});
        rows_ = std::max<std::size_t>(
            1, static_cast<std::size_t>(block_ / (9 * cols_.size())));
    }
    // The one column holds ticks of `unit`, none of them null.
    void as_duration(TimeUnit unit) {
        cols_.front().type = TypeId::Duration;
        unit_ = unit;
    }
    void put(std::size_t k, std::uint64_t bits, bool ok = true) {
        cols_[k].bits.push_back(bits);
        cols_[k].ok.push_back(ok ? 1 : 0);
    }
    // Ends a row that has one put() in each column.
    dstd::Result<void> end_row() {
        if (cols_.front().bits.size() < rows_) return {};
        return flush();
    }
    dstd::Result<void> row(std::uint64_t bits, bool ok = true) {
        put(0, bits, ok);
        return end_row();
    }
    dstd::Result<void> flush() {
        const auto n = static_cast<std::int64_t>(cols_.front().bits.size());
        if (n == 0) return {};
        dstd::Vector<Series> out;
        for (Col& c : cols_) {
            if (c.type == TypeId::Duration) {
                out.push_back(Series::flat(c.type, c.bits.data(), n));
                out.back().handle()->set_time_unit(unit_);
            } else {
                out.push_back(make_numeric(c.bits, c.ok, c.cls, c.type));
            }
            c.bits.clear();
            c.ok.clear();
        }
        return to_.add(std::move(out), n);
    }

   private:
    struct Col {
        dstd::Vector<std::uint64_t> bits;
        dstd::Vector<std::uint8_t> ok;
        NumClass cls;
        TypeId type;
    };
    spill::Spool& to_;
    std::uint64_t block_;
    std::size_t rows_ = 1;
    TimeUnit unit_{};
    dstd::Vector<Col> cols_;
};

// Builds a column from cells of blocks, in the order they are picked. It holds
// a few blocks at a time: the rows of an older one are gathered before the
// next opens.
class GatherOut {
   public:
    dstd::Result<void> pick(const dstd::SharedPtr<Lane::Block>& block,
                            std::size_t k, std::int64_t at) {
        auto from = source_of(block, k);
        if (!from) return from.error();
        Source& s = sources_[*from];
        from_.push_back(static_cast<std::uint32_t>(*from));
        at_.push_back(static_cast<std::int64_t>(s.rows.size()));
        s.rows.push_back(at);
        bytes_ += block->cell_bytes(k, at);
        return {};
    }
    // A null of the type of column `k` of `block`.
    dstd::Result<void> null(const dstd::SharedPtr<Lane::Block>& block,
                            std::size_t k) {
        auto from = source_of(block, k);
        if (!from) return from.error();
        from_.push_back(static_cast<std::uint32_t>(*from));
        at_.push_back(-1);
        bytes_ += sizeof(std::int64_t);
        return {};
    }

    std::uint64_t bytes() const { return bytes_; }
    std::int64_t rows() const { return static_cast<std::int64_t>(at_.size()); }

    // The picked rows, or those rows last first, and starts again.
    dstd::Result<Series> take(bool reversed = false) {
        memory::Reservation room;
        const std::uint64_t need =
            dstd::bits::mul_sat<std::uint64_t>(bytes_, 2);
        if (!take_room(need, room)) return no_room(need);
        dstd::Vector<Series> pieces;
        dstd::Vector<std::int64_t> starts;
        std::int64_t total = 0;
        for (Source& s : sources_) {
            starts.push_back(total);
            total += static_cast<std::int64_t>(s.rows.size());
            close(s);
            pieces.push_back(std::move(s.piece));
        }
        dstd::Vector<std::int64_t> order(at_.size());
        for (std::size_t i = 0; i < at_.size(); ++i) {
            const std::size_t j = reversed ? at_.size() - 1 - i : i;
            order[i] = at_[j] < 0 ? -1 : starts[from_[j]] + at_[j];
        }
        auto joined = concat_columns(column_ptrs(pieces));
        if (!joined) return joined.error();
        pieces.clear();
        sources_.clear();
        open_ = 0;
        from_.clear();
        at_.clear();
        bytes_ = 0;
        return joined->take(order).materialize();
    }

   private:
    static constexpr std::size_t OPEN_BLOCKS = 4;

    struct Source {
        dstd::SharedPtr<Lane::Block> block;
        std::size_t k = 0;
        dstd::Vector<std::int64_t> rows;
        Series piece;
    };

    static void close(Source& s) {
        if (!s.block) return;
        s.piece = s.block->columns[s.k].take(s.rows).materialize();
        s.block.reset();
    }

    dstd::Result<std::size_t> source_of(
        const dstd::SharedPtr<Lane::Block>& block, std::size_t k) {
        for (std::size_t i = sources_.size(); i-- > open_;)
            if (sources_[i].block == block && sources_[i].k == k) return i;
        if (sources_.size() - open_ == OPEN_BLOCKS) {
            Source& oldest = sources_[open_];
            memory::Reservation room;
            const std::uint64_t need = spill::take_bytes(
                oldest.block->columns[oldest.k], oldest.rows.size(),
                static_cast<std::size_t>(oldest.block->rows));
            if (!take_room(need, room)) return no_room(need);
            close(oldest);
            ++open_;
        }
        Source s;
        s.block = block;
        s.k = k;
        sources_.push_back(std::move(s));
        return sources_.size() - 1;
    }

    dstd::Vector<Source> sources_;
    std::size_t open_ = 0;  // the first source not gathered yet
    dstd::Vector<std::uint32_t> from_;
    dstd::Vector<std::int64_t> at_;
    std::uint64_t bytes_ = 0;
};

// Hands cells to a spool in blocks, each once with how many rows in a row
// take it, so a value that many rows share is written once (RunCursor).
class RunOut {
   public:
    RunOut(spill::Spool& to, std::uint64_t block) : to_(to), block_(block) {}

    // The cell `at` of a block, a null when it is negative.
    dstd::Result<void> row(const dstd::SharedPtr<Lane::Block>& block,
                           std::size_t k, std::int64_t at) {
        if (!times_.empty() && block == last_block_ && k == last_k_ &&
            at == last_at_) {
            ++times_.back();
            return {};
        }
        if (cells_.bytes() >= block_ || cells_.rows() >= DEFAULT_BATCH_SIZE) {
            auto flushed = flush();
            if (!flushed) return flushed;
        }
        auto picked =
            at < 0 ? cells_.null(block, k) : cells_.pick(block, k, at);
        if (!picked) return picked;
        times_.push_back(1);
        last_block_ = block;
        last_k_ = k;
        last_at_ = at;
        return {};
    }
    dstd::Result<void> flush() {
        if (times_.empty()) return {};
        const auto n = static_cast<std::int64_t>(times_.size());
        auto column = cells_.take();
        if (!column) return column.error();
        dstd::Vector<Series> out;
        out.push_back(std::move(*column));
        out.push_back(Series::flat_i64(times_.data(), n));
        times_.clear();
        return to_.add(std::move(out), n);
    }

   private:
    spill::Spool& to_;
    std::uint64_t block_;
    GatherOut cells_;
    dstd::Vector<std::int64_t> times_;
    dstd::SharedPtr<Lane::Block> last_block_;
    std::size_t last_k_ = 0;
    std::int64_t last_at_ = 0;
};

// The rows of a RunOut spool, in morsels of about `block` bytes.
class RunCursor : public Cursor {
   public:
    RunCursor(dstd::UniquePtr<Cursor> in, std::uint64_t block)
        : in_(std::move(in)), block_(block) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        while (!cells_ || at_ == cells_->rows) {
            cells_.reset();
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return MorselResult(dstd::nullopt);
            cells_ = Lane::make_block(std::move(*m));
            at_ = 0;
            used_ = 0;
        }
        dstd::Vector<std::int64_t> rows;
        std::uint64_t bytes = 0;
        const std::int64_t* times = cells_->columns[1].data<std::int64_t>();
        while (at_ < cells_->rows && bytes < block_ &&
               static_cast<std::int64_t>(rows.size()) < max_rows) {
            const std::uint64_t cell = cells_->cell_bytes(0, at_);
            const std::int64_t n = std::min(
                times[at_] - used_,
                rows_within(block_ - bytes, cell,
                            max_rows - static_cast<std::int64_t>(rows.size())));
            rows.insert(rows.end(), static_cast<std::size_t>(n), at_);
            bytes += static_cast<std::uint64_t>(n) * cell;
            used_ += n;
            if (used_ == times[at_]) {
                ++at_;
                used_ = 0;
            }
        }
        memory::Reservation room;
        if (!take_room(bytes, room)) co_return no_room(bytes);
        Morsel out;
        out.rows = static_cast<std::int64_t>(rows.size());
        out.columns.push_back(cells_->columns[0].take(rows).materialize());
        co_return MorselResult(std::move(out));
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    std::uint64_t block_;
    dstd::SharedPtr<Lane::Block> cells_;
    std::int64_t at_ = 0;    // the cell that the next row takes
    std::int64_t used_ = 0;  // rows that took it already
};

// The rows of several cursors side by side, whatever morsels each cuts them
// into.
class ZipCursor : public Cursor {
   public:
    explicit ZipCursor(dstd::Vector<dstd::UniquePtr<Cursor>> in)
        : in_(std::move(in)), feeds_(in_.size()) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        std::int64_t n = max_rows;
        std::size_t ended = 0;
        for (std::size_t k = 0; k < in_.size(); ++k) {
            auto filling = feeds_[k].fill(*in_[k], max_rows);
            const bool more = co_await std::move(filling).or_fail();
            if (!more) ++ended;
            n = std::min(n, feeds_[k].remaining());
        }
        if (ended == in_.size()) co_return MorselResult(dstd::nullopt);
        if (ended != 0)
            dstd::fatal("window: the columns of a partition differ in length");
        Morsel out;
        out.rows = n;
        for (MorselFeed& f : feeds_) {
            auto part = f.try_take(n);
            if (!part) co_return part.error();
            for (Series& c : part->columns) out.columns.push_back(std::move(c));
        }
        co_return MorselResult(std::move(out));
    }

   private:
    dstd::Vector<dstd::UniquePtr<Cursor>> in_;
    dstd::Vector<MorselFeed> feeds_;
};

// `rows` rows of one column of zeros, for functions that read no column.
class ZerosCursor : public Cursor {
   public:
    explicit ZerosCursor(std::int64_t rows) : left_(rows) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (left_ == 0) co_return MorselResult(dstd::nullopt);
        Morsel out;
        out.rows = std::min(max_rows, left_);
        const dstd::Vector<std::int64_t> zeros(
            static_cast<std::size_t>(out.rows), 0);
        out.columns.push_back(Series::flat_i64(zeros.data(), out.rows));
        left_ -= out.rows;
        co_return MorselResult(std::move(out));
    }

   private:
    std::int64_t left_;
};

// Appends the row number to a one-column cursor.
class NumberedCursor : public Cursor {
   public:
    explicit NumberedCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (m) {
            dstd::Vector<std::int64_t> id(static_cast<std::size_t>(m->rows));
            std::iota(id.begin(), id.end(), at_);
            at_ += m->rows;
            m->columns.push_back(Series::flat_i64(id.data(), m->rows));
        }
        co_return MorselResult(std::move(m));
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    std::int64_t at_ = 0;
};

// How many items each slot holds, and the slot of the k-th item in slot order
// (a binary indexed tree).
class SlotCounts {
   public:
    explicit SlotCounts(std::size_t slots)
        : tree_(slots + 1, 0),
          top_(std::size_t{1} << dstd::bits::ilog2_u64(slots)) {}

    void add(std::size_t slot, std::int64_t by) {
        for (std::size_t i = slot + 1; i < tree_.size(); i += i & (~i + 1))
            tree_[i] += by;
    }
    // The slot of item `k` (from 1), and in `k` its place inside the slot.
    std::size_t find(std::int64_t& k) const {
        std::size_t at = 0;
        for (std::size_t step = top_; step > 0; step >>= 1)
            if (at + step < tree_.size() && tree_[at + step] < k)
                k -= tree_[at += step];
        return at;
    }
    void clear() { std::fill(tree_.begin(), tree_.end(), 0); }

   private:
    dstd::Vector<std::int64_t> tree_;
    std::size_t top_;
};

// Tells of each row of sorted order columns whether it ties with the one
// before.
class TieScan {
   public:
    explicit TieScan(std::size_t columns) : lanes_(columns), last_(columns) {}
    Lane& lane(std::size_t k) { return lanes_[k]; }

    coro::CoroTask<dstd::Result<void>> seek(std::int64_t row) {
        for (Lane& l : lanes_) {
            if (l.holds(row)) continue;
            auto seeking = l.seek(row);
            co_await std::move(seeking).or_fail();
        }
        co_return dstd::Result<void>{};
    }
    bool holds(std::int64_t row) const {
        for (const Lane& l : lanes_)
            if (!l.holds(row)) return false;
        return true;
    }
    // Called for each row in turn.
    bool tie(std::int64_t row) {
        bool same = row > 0;
        for (std::size_t k = 0; k < lanes_.size(); ++k) {
            const ColumnReader& v = lanes_[k].view();
            const std::int64_t at = lanes_[k].at(row);
            if (same) {
                const ColumnReader& w = last_[k].view();
                const bool null = v.is_null(at);
                same = null == w.is_null(last_[k].at) &&
                       (null || v.compare(at, w, last_[k].at) == 0);
            }
            last_[k].set(lanes_[k], row);
        }
        return same;
    }

   private:
    dstd::Vector<Lane> lanes_;
    dstd::Vector<LaneCell> last_;
};

// What a frame function does on the walk of LargePartition::walk. The walk
// holds row `pos` of the entering or leaving lanes when it calls enter or
// leave.
struct FrameWalk {
    dstd::Vector<Lane*> entering, leaving;

    // The frame [lo, hi] of the next row, before its rows enter and leave.
    void bounds(std::int64_t, std::int64_t) {}
    dstd::Result<void> enter(std::int64_t) { return {}; }
    dstd::Result<void> leave(std::int64_t) { return {}; }
    // The lane that must read on to `row` before emit, null when none has to.
    Lane* before_emit(std::int64_t, std::int64_t&) { return nullptr; }
};

// The steps a sum, mean or count over a frame takes, as the window kernel takes
// them.
struct SumWalk : FrameWalk {
    SumWalk(const WindowSpecInfo& w, ColumnReader::Kind kind, bool readable)
        : count_only(w.func == DFTU_WINDOW_FRAME_COUNT),
          mean(w.func == DFTU_WINDOW_FRAME_MEAN),
          is_unsigned(readable && kind == ColumnReader::Kind::Unsigned),
          as_double(!count_only && (mean || kind == ColumnReader::Kind::Float)),
          min_count(w.min_count) {
        entering = {&in};
        leaving = {&out};
    }

    NumClass out_class() const {
        return as_double                    ? NumClass::Float
               : !count_only && is_unsigned ? NumClass::Unsigned
                                            : NumClass::Signed;
    }
    TypeId out_type() const {
        return as_double                    ? TypeId::Float64
               : !count_only && is_unsigned ? TypeId::Uint64
                                            : TypeId::Int64;
    }

    dstd::Result<void> enter(std::int64_t pos) {
        const std::int64_t i = in.at(pos);
        if (in.column().is_null(i)) return {};
        ++count;
        if (count_only) return {};
        if (as_double)
            sum_d.enter(in.view().get_double(i));
        else if (is_unsigned)
            sum_i.enter_u(in.view().get_uint(i));
        else
            sum_i.enter_i(in.view().get_int(i));
        return {};
    }
    dstd::Result<void> leave(std::int64_t pos) {
        const std::int64_t i = out.at(pos);
        if (out.column().is_null(i)) return {};
        --count;
        if (count_only) return {};
        if (as_double)
            sum_d.leave(out.view().get_double(i));
        else if (is_unsigned)
            sum_i.leave_u(out.view().get_uint(i));
        else
            sum_i.leave_i(out.view().get_int(i));
        return {};
    }
    dstd::Result<void> emit(std::int64_t, std::int64_t, std::int64_t) {
        if (count_only) return to->row(static_cast<std::uint64_t>(count));
        if (count == 0 || count < min_count) return to->row(0, false);
        if (as_double)
            return to->row(
                dstd::double_bits(mean ? sum_d.mean(count) : sum_d.sum));
        if (is_unsigned ? !sum_i.fits_u64() : !sum_i.fits_i64())
            overflow.set("FRAME_SUM", is_unsigned ? "uint64" : "int64");
        return to->row(is_unsigned ? sum_i.u64()
                                   : static_cast<std::uint64_t>(sum_i.i64()));
    }

    const bool count_only, mean, is_unsigned, as_double;
    const std::int64_t min_count;
    Lane in, out;
    NumberOut* to = nullptr;
    std::int64_t count = 0;
    steps::FrameSumInt sum_i;
    steps::FrameSumF64 sum_d;
    WindowOverflow overflow;
};

// A variance or deviation over a frame, in the kernel's Welford steps around
// the mean of the partition.
struct VarianceWalk : FrameWalk {
    VarianceWalk(const WindowSpecInfo& w, double partition_mean)
        : root(w.func == DFTU_WINDOW_FRAME_STD),
          min_count(w.min_count),
          shift(partition_mean) {
        entering = {&in};
        leaving = {&out};
    }

    dstd::Result<void> enter(std::int64_t pos) {
        const std::int64_t i = in.at(pos);
        if (in.view().is_null(i)) return {};
        const double value = in.view().get_double(i);
        run = run > 0 && value == last ? run + 1 : 1;
        last = value;
        const double x = value - shift;
        ++n;
        const double d = x - mean;
        mean += d / static_cast<double>(n);
        m2 += d * (x - mean);
        return {};
    }
    dstd::Result<void> leave(std::int64_t pos) {
        const std::int64_t i = out.at(pos);
        if (out.view().is_null(i)) return {};
        const double x = out.view().get_double(i) - shift;
        if (--n == 0) {
            mean = 0.0;
            m2 = 0.0;
            return {};
        }
        const double d = x - mean;
        mean -= d / static_cast<double>(n);
        m2 -= d * (x - mean);
        return {};
    }
    dstd::Result<void> emit(std::int64_t, std::int64_t, std::int64_t) {
        if (n < 2 || n < min_count) return to->row(0, false);
        // `run` present rows up to the last one of the frame are equal.
        const double var =
            run >= n ? 0.0 : std::max(m2, 0.0) / static_cast<double>(n - 1);
        return to->row(dstd::double_bits(root ? std::sqrt(var) : var));
    }

    const bool root;
    const std::int64_t min_count;
    const double shift;
    Lane in, out;
    NumberOut* to = nullptr;
    std::int64_t n = 0;
    std::int64_t run = 0;
    double last = 0.0;
    double mean = 0.0;
    double m2 = 0.0;
};

// The distinct values of a frame, from the rows before and after each row that
// hold its value (LargePartition::neighbours).
struct DistinctWalk : FrameWalk {
    DistinctWalk() {
        entering = {&in};
        leaving = {&out};
    }
    void bounds(std::int64_t, std::int64_t frame_hi) { hi = frame_hi; }
    dstd::Result<void> enter(std::int64_t pos) {
        const std::int64_t i = in.at(pos);
        if (!in.view(0).is_null(i) && in.view(0).get_int(i) < lo) ++distinct;
        return {};
    }
    dstd::Result<void> leave(std::int64_t pos) {
        const std::int64_t i = out.at(pos);
        if (!out.view(1).is_null(i) && out.view(1).get_int(i) > hi) --distinct;
        return {};
    }
    dstd::Result<void> emit(std::int64_t, std::int64_t frame_lo, std::int64_t) {
        lo = frame_lo;
        return to->row(static_cast<std::uint64_t>(distinct));
    }

    Lane in, out;
    NumberOut* to = nullptr;
    std::int64_t lo = 0;  // where the last frame starts
    std::int64_t hi = -1;
    std::int64_t distinct = 0;
};

// Where the stretches of an extreme end: a new one starts with the first frame
// that lies behind the last end, and ends where that frame does. So a frame is
// the tail of one stretch and some of the rows after it.
struct Stretch {
    std::int64_t end = -1;
    // Whether the frame [lo, hi] starts a new stretch.
    bool moves(std::int64_t lo, std::int64_t hi) {
        if (lo <= end) return false;
        end = hi;
        return true;
    }
};

struct StretchWalk : FrameWalk {
    void bounds(std::int64_t lo, std::int64_t hi) {
        if (!stretch.moves(lo, hi)) return;
        ++stretches;
        put = to->row(static_cast<std::uint64_t>(hi));
    }
    dstd::Result<void> emit(std::int64_t, std::int64_t, std::int64_t) {
        return std::move(put);
    }

    Stretch stretch;
    NumberOut* to = nullptr;
    std::int64_t stretches = 0;
    dstd::Result<void> put;
};

// A min, max, arg_min or arg_max. `best` holds the rows that are the best of
// the rest of their stretch: their number, the value compared and, for an arg
// function, the value given (LargePartition::best_rows).
struct ExtremeWalk : FrameWalk {
    ExtremeWalk(const WindowSpecInfo& w, std::int64_t best_count)
        : smallest(w.func == DFTU_WINDOW_FRAME_MIN ||
                   w.func == DFTU_WINDOW_FRAME_ARG_MIN),
          arg(w.by >= 0),
          min_count(w.min_count),
          best_rows(best_count) {
        entering = {&in};
        if (arg) entering.push_back(&in_value);
        leaving = {&out};
    }

    // Whether a row with order `c` to the best before it takes its place. The
    // last of equal values is the min or max, the first the arg.
    static bool later_wins(int c, bool smallest, bool arg) {
        if (arg) return smallest ? c < 0 : c > 0;
        return smallest ? c <= 0 : c >= 0;
    }

    void bounds(std::int64_t lo, std::int64_t hi) {
        frame_lo = lo;
        if (stretch.moves(lo, hi)) have = false;
    }
    dstd::Result<void> enter(std::int64_t pos) {
        const std::int64_t i = in.at(pos);
        if (in.view().is_null(i)) return {};
        ++count;
        if (pos <= stretch.end) return {};
        if (have &&
            !later_wins(in.view().compare(i, by.view(), by.at), smallest, arg))
            return {};
        have = true;
        by.set(in, pos);
        if (arg) value.set(in_value, pos);
        return {};
    }
    dstd::Result<void> leave(std::int64_t pos) {
        if (!out.view().is_null(out.at(pos))) --count;
        return {};
    }
    Lane* before_emit(std::int64_t, std::int64_t& row) {
        while (next_best < best_rows) {
            row = next_best;
            if (!best.holds(row)) return &best;
            best_at = best.view(0).get_int(best.at(row));
            if (best_at >= frame_lo) return nullptr;
            ++next_best;
        }
        return nullptr;
    }
    dstd::Result<void> emit(std::int64_t, std::int64_t, std::int64_t) {
        if (count == 0 || count < min_count)
            return to->row(arg ? in_value.block() : in.block(), 0, -1);
        const bool tail = next_best < best_rows && best_at <= stretch.end;
        const std::int64_t i = tail ? best.at(next_best) : 0;
        if (have &&
            (!tail || later_wins(by.view().compare(by.at, best.view(1), i),
                                 smallest, arg)))
            return arg ? to->row(value.block, 0, value.at)
                       : to->row(by.block, 0, by.at);
        return to->row(best.block(), arg ? 2 : 1, i);
    }

    const bool smallest, arg;
    const std::int64_t min_count;
    const std::int64_t best_rows;
    Lane in, in_value, out, best;
    RunOut* to = nullptr;
    Stretch stretch;
    std::int64_t frame_lo = 0;
    std::int64_t count = 0;
    std::int64_t next_best = 0;
    std::int64_t best_at = 0;
    bool have = false;  // the best of the rows after the stretch
    LaneCell by, value;
};

// A row of a value column in value order, equal values by row number.
struct ValueAt {
    std::uint64_t bits;
    std::uint64_t row;
};

struct ByValue {
    ColumnReader::Kind kind;
    bool operator()(const ValueAt& a, const ValueAt& b) const {
        int c = 0;
        if (kind == ColumnReader::Kind::Float)
            c = compare_doubles(dstd::bits_double(a.bits),
                                dstd::bits_double(b.bits));
        else if (a.bits != b.bits)
            c = (kind == ColumnReader::Kind::Unsigned
                     ? a.bits < b.bits
                     : static_cast<std::int64_t>(a.bits) <
                           static_cast<std::int64_t>(b.bits))
                    ? -1
                    : 1;
        return c != 0 ? c < 0 : a.row < b.row;
    }
};

// Two numbers kept for a row or for a question, sorted back by its number.
struct Numbered {
    std::uint64_t at;
    std::uint64_t a;
    std::uint64_t b;
};

struct ByNumber {
    bool operator()(const Numbered& x, const Numbered& y) const {
        return x.at < y.at;
    }
};

// What happens to the counts of one bucket of ranks, in time order.
struct RankEvent {
    enum Kind : std::uint64_t { Enter, Leave, Ask };
    std::uint64_t order;   // time << 2 | Kind
    std::uint32_t bucket;  // rank / slots
    std::uint32_t slot;    // rank % slots, or the item asked for in the bucket
    std::uint64_t bits;    // the value that enters, or the question's number
};

struct ByBucket {
    bool operator()(const RankEvent& x, const RankEvent& y) const {
        return x.bucket != y.bucket ? x.bucket < y.bucket : x.order < y.order;
    }
};

// The k-th values of each frame. The walk only counts how many rows of a
// bucket of ranks the frame holds, so it knows the bucket of each k-th row.
// What enters, leaves and is asked for in a bucket is written down, and one
// bucket at a time answers later (LargePartition::quantile).
struct QuantileWalk : FrameWalk {
    using Events = common::ExternalSorter<RankEvent, ByBucket>;

    QuantileWalk(const WindowSpecInfo& w, std::size_t bucket_slots,
                 std::size_t buckets, Events& to_events)
        : level(w.q),
          min_count(w.min_count),
          slots(bucket_slots),
          held(buckets),
          events(to_events) {
        entering = {&in};
        leaving = {&out};
    }

    dstd::Result<void> move(const Lane& lane, std::int64_t pos,
                            RankEvent::Kind kind) {
        const std::int64_t i = lane.at(pos);
        if (lane.view(0).is_null(i)) return {};
        const auto rank = static_cast<std::size_t>(lane.view(0).get_int(i));
        const std::int64_t by = kind == RankEvent::Enter ? 1 : -1;
        n += by;
        held.add(rank / slots, by);
        changed = true;
        return note(kind, rank / slots, rank % slots,
                    dstd::double_bits(lane.view(1).get_double(i)));
    }
    dstd::Result<void> enter(std::int64_t pos) {
        return move(in, pos, RankEvent::Enter);
    }
    dstd::Result<void> leave(std::int64_t pos) {
        return move(out, pos, RankEvent::Leave);
    }
    // Asks for item `k` (from 1) of the frame as answer `number`.
    dstd::Result<void> ask(std::int64_t k, std::int64_t number) {
        const std::size_t bucket = held.find(k);
        return note(RankEvent::Ask, bucket, static_cast<std::size_t>(k - 1),
                    static_cast<std::uint64_t>(number));
    }
    // A row's question is (its number, how far to go from the first of its two
    // values to the second). A frame with the rows of the one before asks
    // nothing new.
    dstd::Result<void> emit(std::int64_t, std::int64_t, std::int64_t) {
        if (n == 0 || n < min_count) return question(0, false);
        if (!changed) return question(asked - 1, true);
        changed = false;
        std::int64_t k = 1;
        fraction = -1.0;
        if (level >= 1.0) {
            k = n;
        } else if (level > 0.0) {
            const double pos = level * static_cast<double>(n - 1);
            const auto lo = static_cast<std::int64_t>(pos);
            k = lo + 1;
            if (k < n) fraction = pos - static_cast<double>(lo);
        }
        auto noted = ask(k, 2 * asked);
        if (noted && fraction >= 0.0) noted = ask(k + 1, 2 * asked + 1);
        if (!noted) return noted;
        ++asked;
        return question(asked - 1, true);
    }

    dstd::Result<void> question(std::int64_t number, bool ok) {
        to->put(0, static_cast<std::uint64_t>(number), ok);
        to->put(1, dstd::double_bits(fraction));
        return to->end_row();
    }
    dstd::Result<void> note(RankEvent::Kind kind, std::size_t bucket,
                            std::size_t slot, std::uint64_t bits) {
        return events.add({time++ << 2 | kind,
                           static_cast<std::uint32_t>(bucket),
                           static_cast<std::uint32_t>(slot), bits});
    }

    const double level;
    const std::int64_t min_count;
    const std::size_t slots;
    Lane in, out;
    NumberOut* to = nullptr;
    SlotCounts held;
    Events& events;
    std::uint64_t time = 0;
    std::int64_t n = 0;
    std::int64_t asked = 0;
    double fraction = -1.0;
    bool changed = false;
};

// One partition that does not fit its share of the budget. Its columns go to
// disk, each function is answered alone from them into a spool of its result
// with a few blocks and one sort buffer held, and next() reads those spools
// side by side.
class LargePartition : public SpilledPartition {
   public:
    // One cell of a collect over more than a few rows can hold the partition,
    // and the order that the state of a UDAF merges in sets its bits.
    static bool can_answer(const WindowSpecInfo& w) {
        switch (w.func) {
            case DFTU_WINDOW_FRAME_COLLECT:
                return few_rows(w);
            case DFTU_WINDOW_FRAME_UDAF:
                return false;
            default:
                return true;
        }
    }

    LargePartition(dstd::Vector<dstd::String> sch,
                   dstd::Vector<std::size_t> order,
                   dstd::Vector<WindowSpecInfo> specs, dstd::String name,
                   OpDesc op, dstd::SharedPtr<const OwnedFrameOpArgs> args,
                   std::uint64_t budget)
        : sch_(std::move(sch)),
          order_(std::move(order)),
          specs_(std::move(specs)),
          name_(std::move(name)),
          op_(std::move(op)),
          args_(std::move(args)),
          budget_(budget),
          work_(partition_share(budget / share::SMALL)),
          columns_(sch_.size()) {
        // The output reads every spool at once, and each reader holds its
        // block as stored, as decoded and as handed on.
        constexpr std::uint64_t MAX_BLOCK = std::uint64_t{1} << 20;
        constexpr std::uint64_t MIN_BLOCK = std::uint64_t{16} << 10;
        // The blocks of hundreds of spools stay within the budget, down to
        // this. Spools share the buffers of a file, so each holds one copy.
        constexpr std::uint64_t LEAST_BLOCK = std::uint64_t{1} << 10;
        const std::uint64_t spools = sch_.size() + specs_.size();
        const std::uint64_t all = budget / share::SPILL_STATE / BLOCK_COPIES;
        blocks_ = std::max(all, MAX_FILES * MIN_BLOCK);
        block_ = std::clamp(
            all / spools,
            std::clamp(std::max(budget, MAX_FILES * MIN_BLOCK) / spools,
                       LEAST_BLOCK, MIN_BLOCK),
            MAX_BLOCK);
        dstd::Vector<std::size_t> every(specs_.size());
        std::iota(every.begin(), every.end(), std::size_t{0});
        used_ = columns_of(every);
        for (std::size_t c = 0; c < sch_.size(); ++c)
            if (!std::binary_search(used_.begin(), used_.end(), c))
                rest_.push_back(c);
        window_spills_.fetch_add(1, std::memory_order_relaxed);
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

    // Takes the next rows of the partition.
    dstd::Result<void> add(const Morsel& m) override {
        if (m.rows <= 0) return {};
        if (!dir_) {
            // A refused reservation cannot be waited for, and there is
            // nothing here to spill.
            gov_.check(budget_ / share::SPILL_STATE, 0);
            auto dir = spill::Dir::create();
            if (!dir) return dir.error();
            dir_ = std::move(*dir);
            auto files = run_files();
            for (const std::size_t c : used_)
                columns_[c] = dstd::make_unique<spill::Spool>(block_, files);
            if (!rest_.empty()) others_ = spool();
            auto head = try_slice_morsel(m, 0, 1);
            if (!head) return head.error();
            head_ = std::move(head->columns);
        }
        for (const std::size_t c : used_) {
            Morsel one;
            one.rows = m.rows;
            one.columns.push_back(m.columns[c].share());
            used_bytes_ += spill::columns_bytes(one.columns);
            auto added = add_blocks(*columns_[c], one, block_);
            if (!added) return added;
        }
        if (!rest_.empty()) {
            Morsel others;
            others.rows = m.rows;
            for (const std::size_t c : rest_)
                others.columns.push_back(m.columns[c].share());
            auto added = add_blocks(*others_, others, block_);
            if (!added) return added;
        }
        rows_ += m.rows;
        return {};
    }

    // Answers every function, after the last add().
    coro::CoroTask<dstd::Result<void>> answer() override {
#if DFTRACER_UTILS_TEST_PROBES
        for (const std::size_t c : used_)
            if (value_domain(head_[c].type()) == ValueDomain::Bytes &&
                columns_[c]->total_bytes() > columns_[c]->memory_bytes())
                g_window_disk_text_count.fetch_add(1,
                                                   std::memory_order_relaxed);
#endif
        // The kernel over one row gives the errors of a bad spec.
        DataFrame first;
        for (std::size_t c = 0; c < sch_.size(); ++c) {
            first.names.emplace_back(sch_[c]);
            first.columns.push_back(head_[c].share());
        }
        auto trying =
            run_frame_op(op_.get(), *args_, std::move(first), name_, sch_);
        const DataFrame tried = co_await std::move(trying).or_fail();
        out_names_ = dstd::to_strings(tried.names);

        in_runs_.assign(specs_.size(), 0);
        dstd::Vector<std::size_t> cutting;
        auto files = run_files();
        for (std::size_t k = 0; k < specs_.size(); ++k) {
            results_.push_back(dstd::make_unique<spill::Spool>(block_, files));
            if (cuts(specs_[k])) cutting.push_back(k);
        }
        auto grouped = cut_all(cutting);
        const bool together = co_await std::move(grouped).or_fail();
        for (std::size_t k = 0; k < specs_.size(); ++k) {
            const bool cut =
                std::binary_search(cutting.begin(), cutting.end(), k);
            if (cut && together) continue;
            if (cut) {
                dstd::Vector<std::size_t> one{k};
                auto alone = cut_all(std::move(one));
                const bool done = co_await std::move(alone).or_fail();
                if (done) continue;
            }
            in_runs_[k] = is_other_row(specs_[k]) || is_extreme(specs_[k]);
            auto answering = answer_one(specs_[k], *results_[k]);
            co_await std::move(answering).or_fail();
        }

        dstd::Vector<dstd::UniquePtr<Cursor>> all;
        const auto read = [&](spill::Spool& s) -> dstd::Result<void> {
            auto reader = s.reader();
            if (!reader) return reader.error();
            all.push_back(std::move(*reader));
            return {};
        };
        for (const std::size_t c : used_) {
            auto opened = read(*columns_[c]);
            if (!opened) co_return opened;
        }
        if (others_) {
            auto opened = read(*others_);
            if (!opened) co_return opened;
        }
        for (std::size_t k = 0; k < results_.size(); ++k) {
            auto opened = read(*results_[k]);
            if (!opened) co_return opened;
            if (in_runs_[k])
                all.back() =
                    dstd::make_unique<RunCursor>(std::move(all.back()), block_);
        }
        out_ = dstd::make_unique<ZipCursor>(std::move(all));
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = out_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) co_return MorselResult(dstd::nullopt);
        dstd::Vector<Series> cols(sch_.size());
        std::size_t at = 0;
        for (const std::size_t c : used_) cols[c] = std::move(m->columns[at++]);
        for (const std::size_t c : rest_) cols[c] = std::move(m->columns[at++]);
        const std::size_t results = cols.size() - (has_rest(sch_) ? 1 : 0);
        cols.insert(cols.begin() + static_cast<std::ptrdiff_t>(results),
                    std::make_move_iterator(m->columns.begin() +
                                            static_cast<std::ptrdiff_t>(at)),
                    std::make_move_iterator(m->columns.end()));
        m->columns = std::move(cols);
        co_return MorselResult(std::move(m));
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   private:
    // As many spools as these each have a file of their own.
    static constexpr std::uint64_t MAX_FILES = 32;
    static constexpr std::uint64_t BLOCK_COPIES = 3;

    dstd::UniquePtr<spill::Spool> spool() const {
        return dstd::make_unique<spill::Spool>(block_, dir_);
    }
    // The files of the columns, or of the results.
    dstd::SharedPtr<spill::RunFiles> run_files() const {
        return dstd::make_shared<spill::RunFiles>(dir_, MAX_FILES, blocks_);
    }
    // The columns that the functions `which` read, with the order columns.
    dstd::Vector<std::size_t> columns_of(
        dstd::Span<const std::size_t> which) const {
        dstd::Vector<std::size_t> out(order_.begin(), order_.end());
        for (const std::size_t k : which) {
            const WindowSpecInfo& w = specs_[k];
            for (const int c : {w.value, w.time, w.end, w.by})
                if (c >= 0) out.push_back(static_cast<std::size_t>(c));
        }
        std::sort(out.begin(), out.end());
        out.erase(std::unique(out.begin(), out.end()), out.end());
        return out;
    }
    const Series& head(int column) const {
        return head_[static_cast<std::size_t>(column)];
    }
    spill::Spool& column(int c) const {
        return *columns_[static_cast<std::size_t>(c)];
    }

    static bool is_other_row(const WindowSpecInfo& w) {
        return w.func == DFTU_WINDOW_LAG || w.func == DFTU_WINDOW_LEAD ||
               w.func == DFTU_WINDOW_FIRST_VALUE ||
               w.func == DFTU_WINDOW_LAST_VALUE ||
               w.func == DFTU_WINDOW_NTH_VALUE;
    }
    static bool is_extreme(const WindowSpecInfo& w) {
        return w.func == DFTU_WINDOW_FRAME_MIN ||
               w.func == DFTU_WINDOW_FRAME_MAX ||
               w.func == DFTU_WINDOW_FRAME_ARG_MIN ||
               w.func == DFTU_WINDOW_FRAME_ARG_MAX;
    }

    // Whether `w` is a ROWS frame of a few rows, whatever the partition holds.
    static bool few_rows(const WindowSpecInfo& w) {
        constexpr double MAX_ROWS = 1024.0;  // with the row itself
        return !w.by_value && !w.from_start && !w.to_last &&
               static_cast<double>(w.preceding) +
                       static_cast<double>(w.following) <
                   MAX_ROWS;
    }

    // Whether the cursor of a cut window is the way to answer `w`: a function
    // with a few numbers of state, or a frame of a few rows.
    bool cuts(const WindowSpecInfo& w) const {
        switch (w.func) {
            case DFTU_WINDOW_ROW_NUMBER:
            case DFTU_WINDOW_RANK:
            case DFTU_WINDOW_DENSE_RANK:
            case DFTU_WINDOW_RUNNING_COUNT:
            case DFTU_WINDOW_RUNNING_MIN:
            case DFTU_WINDOW_RUNNING_MAX:
            case DFTU_WINDOW_FILL_FORWARD:
            case DFTU_WINDOW_DELTA:
            case DFTU_WINDOW_RATE:
            case DFTU_WINDOW_FRAME_COLLECT:
                return true;
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN: {
                const double frame = static_cast<double>(w.preceding) +
                                     static_cast<double>(w.following);
                const double row = static_cast<double>(used_bytes_) /
                                   static_cast<double>(rows_);
                return few_rows(w) && frame * row <= static_cast<double>(work_);
            }
            default:
                return false;
        }
    }

    // Answers the functions `which` with one cut window, or gives false when
    // they cannot share one.
    coro::CoroTask<dstd::Result<bool>> cut_all(
        dstd::Vector<std::size_t> which) {
        if (which.empty()) co_return true;
        const dstd::Vector<std::size_t> reads = columns_of(which);
        const auto place = [&](int c) {
            return c < 0 ? -1
                         : static_cast<int>(
                               std::lower_bound(reads.begin(), reads.end(),
                                                static_cast<std::size_t>(c)) -
                               reads.begin());
        };
        dstd::Vector<dstd::String> sch;
        dstd::Vector<Series> first;
        dstd::Vector<dstd::UniquePtr<Cursor>> in;
        for (const std::size_t c : reads) {
            sch.push_back(sch_[c]);
            first.push_back(head_[c].share());
            auto reader = columns_[c]->reader();
            if (!reader) co_return reader.error();
            in.push_back(std::move(*reader));
        }
        if (reads.empty()) {
            const std::int64_t zero = 0;
            sch.emplace_back();
            first.push_back(Series::flat_i64(&zero, 1));
            in.push_back(dstd::make_unique<ZerosCursor>(rows_));
        }
        dstd::Vector<std::size_t> order;
        for (const std::size_t c : order_)
            order.push_back(
                static_cast<std::size_t>(place(static_cast<int>(c))));

        dstd::Vector<dstd::Vector<const char*>> cstrs;
        dstd::Vector<dstd::Vector<dftu_window_spec>> wins;
        dstd::Vector<dstd::Vector<dftu_group_agg>> aggs;
        dftu_op_arg bag = args_->bind(cstrs, wins, aggs);
        dstd::Vector<dftu_window_spec> picked;
        dstd::Vector<WindowSpecInfo> specs;
        for (const std::size_t k : which) {
            picked.push_back(bag.args[3].winlist.items[k]);
            specs.push_back(specs_[k]);
            for (int* c : {&specs.back().value, &specs.back().time,
                           &specs.back().end, &specs.back().by})
                *c = place(*c);
        }
        OpArgs args(bag);
        args.strlist(1, {}).winlist(3, picked);
        auto owned = OwnedFrameOpArgs::make(*op_.get(), args, {});
        if (!owned) co_return owned.error();

        std::int64_t batch = DEFAULT_BATCH_SIZE;
        std::uint64_t memory = budget_ / share::SPILL_STATE;
        // A chunk holds a cell of each result for each of its rows, as the
        // kernel made it, as corrected and as handed on.
        const auto cell = [&](std::size_t c) {
            return columns_[c]->total_bytes() /
                   static_cast<std::uint64_t>(rows_);
        };
        std::uint64_t taken = reads.empty() ? sizeof(std::int64_t) : 1;
        for (const std::size_t c : reads) taken += cell(c);
        std::uint64_t made = 0;
        for (const std::size_t k : which) {
            const int c = specs_[k].value;
            made += std::max<std::uint64_t>(
                sizeof(std::int64_t),
                c < 0 ? 0 : cell(static_cast<std::size_t>(c)));
        }
        const std::int64_t held =
            rows_within(std::max(memory, blocks_ / BLOCK_COPIES), made,
                        std::numeric_limits<std::int64_t>::max());
        batch = std::min(batch, held);
        memory = std::min(memory, dstd::bits::mul_sat<std::uint64_t>(
                                      static_cast<std::uint64_t>(held),
                                      taken * share::CHUNK));
        // A collect makes a list of the rows of its frame for each row.
        for (const WindowSpecInfo& w : specs) {
            if (w.func != DFTU_WINDOW_FRAME_COLLECT) continue;
            const std::int64_t cells = w.preceding + w.following + 1;
            const std::uint64_t list = used_bytes_ /
                                       static_cast<std::uint64_t>(rows_) *
                                       static_cast<std::uint64_t>(cells);
            batch = std::min(batch,
                             std::max(cells, rows_within(work_, list, batch)));
            memory =
                std::min(memory, work_ / static_cast<std::uint64_t>(cells));
        }

        // The results come before a rest column.
        const std::size_t width = sch.size() - (has_rest(sch) ? 1 : 0);
        auto window = make_in_pool(gov_.run(), [&] {
            return cutting_window(dstd::make_unique<ZipCursor>(std::move(in)),
                                  std::move(sch), std::move(order),
                                  std::move(specs), name_, op_,
                                  std::move(*owned), first, memory);
        });
        if (!window) co_return false;
        for (;;) {
            auto task = window->next(batch);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            for (std::size_t j = 0; j < which.size(); ++j) {
                Morsel one;
                one.rows = m->rows;
                one.columns.push_back(std::move(m->columns[width + j]));
                auto added = add_blocks(*results_[which[j]], one, block_);
                if (!added) co_return added.error();
            }
        }
        co_return true;
    }

    coro::CoroTask<dstd::Result<void>> answer_one(const WindowSpecInfo& w,
                                                  spill::Spool& to) {
        if (is_other_row(w)) co_return co_await other_row(w, to);
        if (is_extreme(w)) co_return co_await extreme(w, to);
        switch (w.func) {
            case DFTU_WINDOW_NTILE: {
                NumberOut out(to, block_, NumClass::Signed, TypeId::Int64);
                for (std::int64_t r = 0; r < rows_; ++r) {
                    const bool ok = w.offset > 0;
                    auto put = out.row(ok ? static_cast<std::uint64_t>(
                                                ntile_of(r, rows_, w.offset))
                                          : 0,
                                       ok);
                    if (!put) co_return put;
                }
                co_return out.flush();
            }
            case DFTU_WINDOW_PERCENT_RANK:
            case DFTU_WINDOW_CUME_DIST:
                co_return co_await distribution(w, to);
            case DFTU_WINDOW_RUNNING_SUM:
            case DFTU_WINDOW_RUNNING_PROD:
                co_return co_await running(w, to);
            case DFTU_WINDOW_SESSIONIZE:
                co_return co_await sessions(w, to);
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MEAN:
                co_return co_await sum(w, to);
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
                co_return co_await variance(w, to);
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
                co_return co_await distinct(w, to);
            case DFTU_WINDOW_FRAME_QUANTILE:
                co_return co_await quantile(w, to);
            default:
                co_return invalid_argument<
                    "window: function {} of '{}' has no answer from disk">(
                    static_cast<int>(w.func), w.out);
        }
    }

    // Walks the frames of the rows in order and tells `op` which rows enter
    // and leave, with the bounds and the order of the window kernel. The
    // order column is read where the row, the start and the end of its frame
    // are, so no frame is held.
    template <class Op>
    coro::CoroTask<dstd::Result<void>> walk(const WindowSpecInfo& w, Op& op) {
        Lane here, start, stop;
        if (w.by_value) {
            for (Lane* l : {&here, &start, &stop}) {
                auto opened = l->open(*columns_[order_.front()]);
                if (!opened) co_return opened;
            }
        }
        constexpr double INF = std::numeric_limits<double>::infinity();
        std::int64_t win_lo = 0, win_hi = -1, first_missing = -1;
        for (std::int64_t r = 0; r < rows_; ++r) {
            std::int64_t lo = win_lo, hi = rows_ - 1;
            if (!w.by_value) {
                if (!w.from_start) lo = std::max(lo, r - w.preceding);
                if (!w.to_last && w.following < hi - r) hi = r + w.following;
            } else {
                if (!here.holds(r)) {
                    auto seeking = here.seek(r);
                    co_await std::move(seeking).or_fail();
                }
                if (here.view().is_missing(here.at(r))) {
                    if (first_missing < 0) first_missing = r;
                    lo = std::max(lo, first_missing);
                } else {
                    const double v = here.view().get_double(here.at(r));
                    const double from =
                        w.from_start ? -INF
                                     : v - static_cast<double>(w.preceding);
                    const double to =
                        w.to_last ? INF : v + static_cast<double>(w.following);
                    for (; lo < rows_; ++lo) {
                        if (!start.holds(lo)) {
                            auto seeking = start.seek(lo);
                            co_await std::move(seeking).or_fail();
                        }
                        const std::int64_t i = start.at(lo);
                        if (start.view().is_missing(i) ||
                            !(start.view().get_double(i) < from))
                            break;
                    }
                    hi = std::max(win_hi, r);
                    for (; hi + 1 < rows_; ++hi) {
                        if (!stop.holds(hi + 1)) {
                            auto seeking = stop.seek(hi + 1);
                            co_await std::move(seeking).or_fail();
                        }
                        const std::int64_t i = stop.at(hi + 1);
                        if (stop.view().is_missing(i) ||
                            !(stop.view().get_double(i) <= to))
                            break;
                    }
                }
            }
            op.bounds(lo, hi);
            if (!op.entering.empty()) {
                for (std::int64_t pos = win_hi + 1; pos <= hi; ++pos) {
                    for (Lane* l : op.entering) {
                        if (l->holds(pos)) continue;
                        auto seeking = l->seek(pos);
                        co_await std::move(seeking).or_fail();
                    }
                    auto entered = op.enter(pos);
                    if (!entered) co_return entered;
                }
            }
            if (!op.leaving.empty()) {
                for (std::int64_t pos = win_lo; pos < lo; ++pos) {
                    for (Lane* l : op.leaving) {
                        if (l->holds(pos)) continue;
                        auto seeking = l->seek(pos);
                        co_await std::move(seeking).or_fail();
                    }
                    auto left = op.leave(pos);
                    if (!left) co_return left;
                }
            }
            win_lo = lo;
            win_hi = hi;
            std::int64_t row = 0;
            while (Lane* behind = op.before_emit(r, row)) {
                auto seeking = behind->seek(row);
                co_await std::move(seeking).or_fail();
            }
            auto put = op.emit(r, lo, hi);
            if (!put) co_return put;
        }
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<dstd::Result<void>> sum(const WindowSpecInfo& w,
                                           spill::Spool& to) {
        const Series& like = head(w.value);
        const bool readable = ColumnReader::supports(like.type());
        SumWalk op(
            w,
            readable ? ColumnReader(like).kind() : ColumnReader::Kind::Signed,
            readable);
        for (Lane* l : {&op.in, &op.out}) {
            auto opened = l->open(column(w.value));
            if (!opened) co_return opened;
        }
        NumberOut out(to, block_, op.out_class(), op.out_type());
        op.to = &out;
        auto walking = walk(w, op);
        co_await std::move(walking).or_fail();
        if (op.overflow.hit()) co_return op.overflow.error();
        co_return out.flush();
    }

    coro::CoroTask<dstd::Result<void>> variance(const WindowSpecInfo& w,
                                                spill::Spool& to) {
        double mean = 0.0;
        std::int64_t present = 0;
        Lane all;
        auto all_opened = all.open(column(w.value));
        if (!all_opened) co_return all_opened;
        for (std::int64_t r = 0; r < rows_; ++r) {
            if (!all.holds(r)) {
                auto seeking = all.seek(r);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t i = all.at(r);
            if (all.view().is_null(i)) continue;
            mean += (all.view().get_double(i) - mean) /
                    static_cast<double>(++present);
        }
        VarianceWalk op(w, mean);
        for (Lane* l : {&op.in, &op.out}) {
            auto opened = l->open(column(w.value));
            if (!opened) co_return opened;
        }
        NumberOut out(to, block_, NumClass::Float, TypeId::Float64);
        op.to = &out;
        auto walking = walk(w, op);
        co_await std::move(walking).or_fail();
        co_return out.flush();
    }

    // For each present row of a column, the row before it that holds the same
    // value (-1 for none) and the row after it (the row count for none).
    coro::CoroTask<dstd::Result<void>> neighbours(int c, spill::Spool& to) {
        auto reader = column(c).reader();
        if (!reader) co_return reader.error();
        auto sorting = make_in_pool(gov_.run(), [&] {
            return make_sort_merge(
                dstd::make_unique<NumberedCursor>(std::move(*reader)),
                {"value", "row"}, {"value", "row"}, {false, false},
                budget_ / share::SORT_RUN);
        });
        if (!sorting) co_return sorting.error();
        Lane sorted;
        sorted.open(std::move(*sorting),
                    rows_within(block_,
                                column(c).total_bytes() /
                                        static_cast<std::uint64_t>(rows_) +
                                    sizeof(std::int64_t),
                                DEFAULT_BATCH_SIZE));
        common::ExternalSorter<Numbered, ByNumber> by_row({}, work_);
        LaneCell last;
        Numbered pending{};
        for (std::int64_t i = 0; i < rows_; ++i) {
            if (!sorted.holds(i)) {
                auto seeking = sorted.seek(i);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t at = sorted.at(i);
            if (sorted.view(0).is_null(at)) break;
            const auto row =
                static_cast<std::uint64_t>(sorted.view(1).get_int(at));
            const bool same = last.block && sorted.view(0).compare(
                                                at, last.view(0), last.at) == 0;
            if (last.block) {
                pending.b = same ? row : static_cast<std::uint64_t>(rows_);
                auto added = by_row.add(pending);
                if (!added) co_return added;
            }
            pending.a = same ? pending.at : ~std::uint64_t{0};
            pending.at = row;
            last.set(sorted, i);
        }
        if (last.block) {
            pending.b = static_cast<std::uint64_t>(rows_);
            auto added = by_row.add(pending);
            if (!added) co_return added;
        }
        NumberOut out(to, block_, NumClass::Signed, TypeId::Int64);
        out.add_column(NumClass::Signed, TypeId::Int64);
        co_return by_number(by_row, out);
    }

    // Writes the pairs of `from` as rows, a row of nulls where it has none.
    dstd::Result<void> by_number(
        common::ExternalSorter<Numbered, ByNumber>& from,
        NumberOut& out) const {
        dstd::Result<void> put;
        std::uint64_t next = 0;
        const auto fill = [&](std::uint64_t until) {
            for (; put && next < until; ++next) {
                out.put(0, 0, false);
                out.put(1, 0, false);
                put = out.end_row();
            }
        };
        auto drained = from.drain([&](const Numbered& n) {
            fill(n.at);
            if (!put) return;
            out.put(0, n.a);
            out.put(1, n.b);
            put = out.end_row();
            ++next;
        });
        if (!drained) return drained;
        fill(static_cast<std::uint64_t>(rows_));
        return put ? out.flush() : std::move(put);
    }

    coro::CoroTask<dstd::Result<void>> distinct(const WindowSpecInfo& w,
                                                spill::Spool& to) {
        const auto same = spool();
        auto finding = neighbours(w.value, *same);
        co_await std::move(finding).or_fail();
        DistinctWalk op;
        for (Lane* l : {&op.in, &op.out}) {
            auto opened = l->open(*same);
            if (!opened) co_return opened;
        }
        NumberOut out(to, block_, NumClass::Signed, TypeId::Int64);
        op.to = &out;
        auto walking = walk(w, op);
        co_await std::move(walking).or_fail();
        co_return out.flush();
    }

    // The place of each present row in value order, and its value. Equal
    // values give the value of the first of their rows, which matters for the
    // sign of a zero.
    coro::CoroTask<dstd::Result<std::int64_t>> ranks(int c, spill::Spool& to) {
        const ColumnReader::Kind kind = ColumnReader(head(c)).kind();
        Lane in;
        auto opened = in.open(column(c));
        if (!opened) co_return opened.error();
        common::ExternalSorter<ValueAt, ByValue> by_value(ByValue{kind}, work_);
        for (std::int64_t r = 0; r < rows_; ++r) {
            if (!in.holds(r)) {
                auto seeking = in.seek(r);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t i = in.at(r);
            const ColumnReader& v = in.view();
            if (v.is_null(i)) continue;
            const std::uint64_t bits =
                kind == ColumnReader::Kind::Float
                    ? dstd::double_bits(v.get_double(i))
                : kind == ColumnReader::Kind::Unsigned
                    ? v.get_uint(i)
                    : static_cast<std::uint64_t>(v.get_int(i));
            auto added = by_value.add({bits, static_cast<std::uint64_t>(r)});
            if (!added) co_return added.error();
        }
        common::ExternalSorter<Numbered, ByNumber> by_row({}, work_);
        dstd::Result<void> put;
        std::uint64_t rank = 0;
        double value = 0.0;
        auto drained = by_value.drain([&](const ValueAt& v) {
            if (!put) return;
            const double x =
                kind == ColumnReader::Kind::Float ? dstd::bits_double(v.bits)
                : kind == ColumnReader::Kind::Unsigned
                    ? static_cast<double>(v.bits)
                    : static_cast<double>(static_cast<std::int64_t>(v.bits));
            if (rank == 0 || compare_doubles(value, x) != 0) value = x;
            put = by_row.add({v.row, rank++, dstd::double_bits(value)});
        });
        if (!drained) co_return drained.error();
        if (!put) co_return put.error();
        NumberOut out(to, block_, NumClass::Signed, TypeId::Int64);
        out.add_column(NumClass::Float, TypeId::Float64);
        auto written = by_number(by_row, out);
        if (!written) co_return written.error();
        co_return static_cast<std::int64_t>(rank);
    }

    coro::CoroTask<dstd::Result<void>> quantile(const WindowSpecInfo& w,
                                                spill::Spool& to) {
        const auto ranked = spool();
        auto ranking = ranks(w.value, *ranked);
        const std::int64_t present = co_await std::move(ranking).or_fail();

        // A bucket keeps a count and a value for each of its ranks.
        constexpr std::size_t SLOT_BYTES =
            sizeof(std::int64_t) + sizeof(double);
        const std::size_t slots = std::clamp<std::size_t>(
            static_cast<std::size_t>(present), 1,
            static_cast<std::size_t>(work_ / SLOT_BYTES));
        QuantileWalk::Events events({}, work_);
        const auto questions = spool();
        QuantileWalk op(w, slots, static_cast<std::size_t>(present) / slots + 1,
                        events);
        for (Lane* l : {&op.in, &op.out}) {
            auto opened = l->open(*ranked);
            if (!opened) co_return opened;
        }
        NumberOut asked(*questions, block_, NumClass::Signed, TypeId::Int64);
        asked.add_column(NumClass::Float, TypeId::Float64);
        op.to = &asked;
        auto walking = walk(w, op);
        co_await std::move(walking).or_fail();
        auto flushed = asked.flush();
        if (!flushed) co_return flushed;

        common::ExternalSorter<Numbered, ByNumber> answers({}, work_);
        auto answered = answer_buckets(events, slots, answers);
        if (!answered) co_return answered;
        const auto pairs = spool();
        auto paired = pair_answers(answers, *pairs);
        if (!paired) co_return paired;

        Lane question, pair;
        auto question_opened = question.open(*questions);
        if (!question_opened) co_return question_opened;
        auto pair_opened = pair.open(*pairs);
        if (!pair_opened) co_return pair_opened;
        NumberOut out(to, block_, NumClass::Float, TypeId::Float64);
        for (std::int64_t r = 0; r < rows_; ++r) {
            if (!question.holds(r)) {
                auto seeking = question.seek(r);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t i = question.at(r);
            double value = 0.0;
            const bool ok = !question.view(0).is_null(i);
            if (ok) {
                const std::int64_t number = question.view(0).get_int(i);
                if (!pair.holds(number)) {
                    auto seeking = pair.seek(number);
                    co_await std::move(seeking).or_fail();
                }
                const std::int64_t at = pair.at(number);
                const double fraction = question.view(1).get_double(i);
                value = pair.view(0).get_double(at);
                if (fraction >= 0.0)
                    value = quantile_lerp(value, pair.view(1).get_double(at),
                                          fraction);
            }
            auto put = out.row(dstd::double_bits(value), ok);
            if (!put) co_return put;
        }
        co_return out.flush();
    }

    // Plays the events of each bucket in turn and keeps what was asked.
    static dstd::Result<void> answer_buckets(
        QuantileWalk::Events& events, std::size_t slots,
        common::ExternalSorter<Numbered, ByNumber>& answers) {
        SlotCounts counts(slots);
        dstd::Vector<std::uint64_t> value(slots, 0);
        std::uint32_t bucket = 0;
        dstd::Result<void> put;
        auto drained = events.drain([&](const RankEvent& e) {
            if (!put) return;
            if (e.bucket != bucket) {
                bucket = e.bucket;
                counts.clear();
            }
            switch (static_cast<RankEvent::Kind>(e.order & 3)) {
                case RankEvent::Enter:
                    counts.add(e.slot, 1);
                    value[e.slot] = e.bits;
                    break;
                case RankEvent::Leave:
                    counts.add(e.slot, -1);
                    break;
                case RankEvent::Ask: {
                    std::int64_t k = std::int64_t{e.slot} + 1;
                    put = answers.add({e.bits, value[counts.find(k)], 0});
                    break;
                }
            }
        });
        return drained ? std::move(put) : std::move(drained);
    }

    // The answers of each question side by side: 2 * n and, when the question
    // has a second value, 2 * n + 1.
    dstd::Result<void> pair_answers(
        common::ExternalSorter<Numbered, ByNumber>& answers,
        spill::Spool& to) const {
        NumberOut out(to, block_, NumClass::Float, TypeId::Float64);
        out.add_column(NumClass::Float, TypeId::Float64);
        dstd::Result<void> put;
        bool open = false;
        std::uint64_t first = 0;
        const auto close = [&](std::uint64_t second) {
            if (!open) return;
            out.put(0, first);
            out.put(1, second);
            put = out.end_row();
            open = false;
        };
        auto drained = answers.drain([&](const Numbered& n) {
            if (!put) return;
            if (n.at & 1) {
                close(n.a);
                return;
            }
            close(0);
            first = n.a;
            open = true;
        });
        if (!drained) return drained;
        if (put) close(0);
        return put ? out.flush() : std::move(put);
    }

    // The rows that are the best of the rest of their stretch, by rising row:
    // the row, its compared value and, for an arg function, its given value.
    // `ends` holds the last row of each stretch.
    coro::CoroTask<dstd::Result<std::int64_t>> best_rows(
        const WindowSpecInfo& w, spill::Spool& ends, std::int64_t stretches,
        spill::Spool& to) {
        const bool arg = w.by >= 0;
        const bool smallest = w.func == DFTU_WINDOW_FRAME_MIN ||
                              w.func == DFTU_WINDOW_FRAME_ARG_MIN;
        Lane by, value, end;
        auto by_opened = by.open_backward(column(arg ? w.by : w.value), rows_);
        if (!by_opened) co_return by_opened.error();
        if (arg) {
            auto opened = value.open_backward(column(w.value), rows_);
            if (!opened) co_return opened.error();
        }
        auto end_opened = end.open_backward(ends, stretches);
        if (!end_opened) co_return end_opened.error();

        dstd::Vector<std::int64_t> row_of;
        GatherOut by_out, value_out;
        std::int64_t found = 0;
        // The blocks go out last first and are read back from the end.
        const auto flush = [&]() -> dstd::Result<void> {
            if (row_of.empty()) return {};
            const auto n = static_cast<std::int64_t>(row_of.size());
            std::reverse(row_of.begin(), row_of.end());
            dstd::Vector<Series> out;
            out.push_back(Series::flat_i64(row_of.data(), n));
            row_of.clear();
            for (GatherOut* g : {&by_out, &value_out}) {
                if (g == &value_out && !arg) break;
                auto taken = g->take(true);
                if (!taken) return taken.error();
                out.push_back(std::move(*taken));
            }
            return to.add(std::move(out), n);
        };
        std::int64_t stretch = stretches - 1;
        LaneCell best;
        for (std::int64_t r = rows_ - 1; r >= 0; --r) {
            if (stretch >= 0) {
                if (!end.holds(stretch)) {
                    auto seeking = end.seek(stretch);
                    co_await std::move(seeking).or_fail();
                }
                if (end.view().get_int(end.at(stretch)) == r) {
                    --stretch;
                    best.block.reset();
                }
            }
            // The rows after the last stretch are only ever read forward.
            if (stretch == stretches - 1) continue;
            if (!by.holds(r)) {
                auto seeking = by.seek(r);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t i = by.at(r);
            if (by.view().is_null(i)) continue;
            if (best.block &&
                ExtremeWalk::later_wins(
                    best.view().compare(best.at, by.view(), i), smallest, arg))
                continue;
            best.set(by, r);
            row_of.push_back(r);
            auto picked = by_out.pick(by.block(), 0, i);
            if (picked && arg) {
                if (!value.holds(r)) {
                    auto seeking = value.seek(r);
                    co_await std::move(seeking).or_fail();
                }
                picked = value_out.pick(value.block(), 0, value.at(r));
            }
            if (!picked) co_return picked.error();
            ++found;
            if (by_out.bytes() + value_out.bytes() >= block_ ||
                by_out.rows() >= DEFAULT_BATCH_SIZE) {
                auto flushed = flush();
                if (!flushed) co_return flushed.error();
            }
        }
        auto flushed = flush();
        if (!flushed) co_return flushed.error();
        co_return found;
    }

    coro::CoroTask<dstd::Result<void>> extreme(const WindowSpecInfo& w,
                                               spill::Spool& to) {
        const auto ends = spool();
        StretchWalk cut;
        NumberOut cut_out(*ends, block_, NumClass::Signed, TypeId::Int64);
        cut.to = &cut_out;
        auto cutting = walk(w, cut);
        co_await std::move(cutting).or_fail();
        auto cut_flushed = cut_out.flush();
        if (!cut_flushed) co_return cut_flushed;
        const auto best = spool();
        auto finding = best_rows(w, *ends, cut.stretches, *best);
        const std::int64_t found = co_await std::move(finding).or_fail();

        ExtremeWalk op(w, found);
        const int by = op.arg ? w.by : w.value;
        for (Lane* l : {&op.in, &op.out}) {
            auto opened = l->open(column(by));
            if (!opened) co_return opened;
        }
        auto value_opened = op.in_value.open(column(w.value));
        if (!value_opened) co_return value_opened;
        auto rising = best->reverse_reader();
        if (!rising) co_return rising.error();
        op.best.open(std::move(*rising));
        RunOut out(to, block_);
        op.to = &out;
        auto walking = walk(w, op);
        co_await std::move(walking).or_fail();
        co_return out.flush();
    }

    // percent_rank and cume_dist.
    coro::CoroTask<dstd::Result<void>> distribution(const WindowSpecInfo& w,
                                                    spill::Spool& to) {
        const bool percent = w.func == DFTU_WINDOW_PERCENT_RANK;
        TieScan ties(order_.size());
        for (std::size_t k = 0; k < order_.size(); ++k) {
            auto opened = ties.lane(k).open(*columns_[order_[k]]);
            if (!opened) co_return opened;
        }
        NumberOut out(to, block_, NumClass::Float, TypeId::Float64);
        // Each group of tied rows gives one value: the rows [first, r) end at
        // the first row that does not tie.
        std::int64_t first = 0;
        for (std::int64_t r = 1; r <= rows_; ++r) {
            if (r == 1) {
                auto seeking = ties.seek(0);
                co_await std::move(seeking).or_fail();
                ties.tie(0);
            }
            if (r < rows_) {
                if (!ties.holds(r)) {
                    auto seeking = ties.seek(r);
                    co_await std::move(seeking).or_fail();
                }
                if (ties.tie(r)) continue;
            }
            double value = 0.0;
            if (!percent)
                value = static_cast<double>(r) / static_cast<double>(rows_);
            else if (rows_ > 1)
                value =
                    static_cast<double>(first) / static_cast<double>(rows_ - 1);
            for (; first < r; ++first) {
                auto put = out.row(dstd::double_bits(value));
                if (!put) co_return put;
            }
        }
        co_return out.flush();
    }

    // The value of one other row: lag, lead, first, last and nth value.
    coro::CoroTask<dstd::Result<void>> other_row(const WindowSpecInfo& w,
                                                 spill::Spool& to) {
        Lane in;
        auto opened = in.open(column(w.value));
        if (!opened) co_return opened;
        auto starting = in.seek(0);
        co_await std::move(starting).or_fail();
        const std::int64_t offset = std::clamp(w.offset, -rows_, rows_);
        RunOut out(to, block_);
        for (std::int64_t r = 0; r < rows_; ++r) {
            std::int64_t from = 0;
            switch (w.func) {
                case DFTU_WINDOW_LAG:
                    from = r - offset;
                    break;
                case DFTU_WINDOW_LEAD:
                    from = r + offset;
                    break;
                case DFTU_WINDOW_LAST_VALUE:
                    from = rows_ - 1;
                    break;
                case DFTU_WINDOW_NTH_VALUE:
                    from = w.offset >= 1 && w.offset <= rows_ ? w.offset - 1
                                                              : rows_;
                    break;
                default:
                    break;
            }
            if (from < 0 || from >= rows_) {
                auto put = out.row(in.block(), 0, -1);
                if (!put) co_return put;
                continue;
            }
            if (!in.holds(from)) {
                auto seeking = in.seek(from);
                co_await std::move(seeking).or_fail();
            }
            auto put = out.row(in.block(), 0, in.at(from));
            if (!put) co_return put;
        }
        co_return out.flush();
    }

    template <class Step, class Feed>
    coro::CoroTask<dstd::Result<bool>> run(int c, NumberOut& out, Feed feed) {
        Lane in;
        auto opened = in.open(column(c));
        if (!opened) co_return opened.error();
        Step step;
        for (std::int64_t r = 0; r < rows_; ++r) {
            if (!in.holds(r)) {
                auto seeking = in.seek(r);
                co_await std::move(seeking).or_fail();
            }
            const std::int64_t i = in.at(r);
            if (!in.view().is_null(i)) feed(step, in.view(), i);
            std::uint64_t bits;
            if constexpr (std::is_floating_point_v<decltype(step.acc)>)
                bits = dstd::double_bits(static_cast<double>(step.acc));
            else
                bits = static_cast<std::uint64_t>(step.acc);
            auto put = out.row(bits);
            if (!put) co_return put.error();
        }
        auto flushed = out.flush();
        if (!flushed) co_return flushed.error();
        if constexpr (requires { step.overflowed; }) co_return step.overflowed;
        co_return false;
    }

    // running_sum and running_prod, with the kernel's step for each type.
    coro::CoroTask<dstd::Result<void>> running(const WindowSpecInfo& w,
                                               spill::Spool& to) {
        const Series& like = head(w.value);
        const bool sum = w.func == DFTU_WINDOW_RUNNING_SUM;
        const auto take = [](auto& s, auto cell) {
            if constexpr (requires { s.add(cell); })
                s.add(cell);
            else
                s.mul(cell);
        };
        const auto real = [take](auto& s, const ColumnReader& v,
                                 std::int64_t i) { take(s, v.get_double(i)); };
        const auto natural = [take](auto& s, const ColumnReader& v,
                                    std::int64_t i) { take(s, v.get_uint(i)); };
        const auto whole = [take](auto& s, const ColumnReader& v,
                                  std::int64_t i) { take(s, v.get_int(i)); };
        const int c = w.value;
        const auto one =
            [&](NumberOut& out) -> coro::CoroTask<dstd::Result<bool>> {
            switch (ColumnReader(like).kind()) {
                case ColumnReader::Kind::Float:
                    if (like.type() == TypeId::Float32)
                        return sum ? run<steps::SumF32>(c, out, real)
                                   : run<steps::ProdF32>(c, out, real);
                    return sum ? run<steps::SumF64>(c, out, real)
                               : run<steps::Prod>(c, out, real);
                case ColumnReader::Kind::Unsigned:
                    return sum ? run<steps::SumU64>(c, out, natural)
                               : run<steps::ProdU64>(c, out, natural);
                default:
                    return sum ? run<steps::SumI64>(c, out, whole)
                               : run<steps::ProdI64>(c, out, whole);
            }
        };
        NumClass cls = NumClass::Signed;
        TypeId type = TypeId::Int64;
        switch (ColumnReader(like).kind()) {
            case ColumnReader::Kind::Float:
                cls = NumClass::Float;
                type = like.type() == TypeId::Float32 ? TypeId::Float32
                                                      : TypeId::Float64;
                break;
            case ColumnReader::Kind::Unsigned:
                cls = NumClass::Unsigned;
                type = TypeId::Uint64;
                break;
            default:
                break;
        }
        NumberOut out(to, block_, cls, type);
        // A Duration sums its ticks and stays a Duration of its unit.
        if (sum && like.type() == TypeId::Duration)
            out.as_duration(like.handle()->time_unit());
        auto stepping = one(out);
        const bool overflowed = co_await std::move(stepping).or_fail();
        if (sum && overflowed)
            co_return common::make_error(
                common::ErrorCode::InvalidArgument,
                steps::overflow_message("RUNNING_SUM", cls == NumClass::Unsigned
                                                           ? "uint64"
                                                           : "int64"));
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<dstd::Result<void>> sessions(const WindowSpecInfo& w,
                                                spill::Spool& to) {
        Lane time, end;
        auto time_opened = time.open(column(w.time));
        if (!time_opened) co_return time_opened;
        if (w.end >= 0) {
            auto opened = end.open(column(w.end));
            if (!opened) co_return opened;
        }
        NumberOut out(to, block_, NumClass::Signed, TypeId::Int64);
        SessionSteps steps;
        Lane* const lanes[] = {&time, &end};
        const std::size_t read = w.end >= 0 ? 2 : 1;
        for (std::int64_t r = 0; r < rows_; ++r) {
            for (std::size_t k = 0; k < read; ++k) {
                Lane* const l = lanes[k];
                if (l->holds(r)) continue;
                auto seeking = l->seek(r);
                co_await std::move(seeking).or_fail();
            }
            const bool ok = !time.view().is_null(time.at(r));
            std::int64_t id = 0;
            if (ok) {
                const double at = time.view().get_double(time.at(r));
                double until = at;
                if (w.end >= 0 && !end.view().is_null(end.at(r)))
                    until = std::max(at, end.view().get_double(end.at(r)));
                id = steps.step(at, until, w.gap, w.span);
            }
            auto put = out.row(static_cast<std::uint64_t>(id), ok);
            if (!put) co_return put;
        }
        co_return out.flush();
    }

    dstd::Vector<dstd::String> sch_;
    dstd::Vector<std::size_t> order_;
    dstd::Vector<WindowSpecInfo> specs_;
    dstd::String name_;
    OpDesc op_;
    dstd::SharedPtr<const OwnedFrameOpArgs> args_;
    std::uint64_t budget_;
    std::uint64_t work_;              // of one sort buffer or count tree
    std::uint64_t blocks_;            // of the blocks of all results
    std::uint64_t block_;             // of one block of a spool
    Governor gov_{"window partition"};
    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Vector<std::size_t> used_;  // columns a function reads, rising
    dstd::Vector<std::size_t> rest_;  // the others
    dstd::Vector<dstd::UniquePtr<spill::Spool>> columns_;  // of used_
    dstd::UniquePtr<spill::Spool> others_;
    dstd::Vector<dstd::UniquePtr<spill::Spool>> results_;  // one per function
    dstd::Vector<char> in_runs_;  // a result that RunOut wrote
    dstd::Vector<Series> head_;   // the first row
    std::int64_t rows_ = 0;
    std::uint64_t used_bytes_ = 0;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    dstd::UniquePtr<Cursor> out_;
};

}  // namespace

namespace lazy_internal {

std::int64_t SessionSteps::step(double at, double until, double gap,
                                double span) {
    if (id == 0 || at - end > gap || (span > 0.0 && at - first > span)) {
        ++id;
        first = at;
        end = until;
    } else {
        end = std::max(end, until);
    }
    return id;
}

std::int64_t ntile_of(std::int64_t local, std::int64_t size,
                      std::int64_t buckets) {
    const std::int64_t base = size / buckets;
    const std::int64_t rem = size % buckets;
    const std::int64_t big = rem * (base + 1);
    return local < big ? local / (base + 1) + 1
                       : rem + (local - big) / base + 1;
}

bool answers_from_disk(const WindowSpecInfo& w) {
    return LargePartition::can_answer(w);
}

dstd::UniquePtr<SpilledPartition> make_spilled_partition(
    dstd::Vector<dstd::String> sch, dstd::Vector<std::size_t> order,
    dstd::Vector<WindowSpecInfo> specs, dstd::String name, OpDesc op,
    dstd::SharedPtr<const OwnedFrameOpArgs> args, std::uint64_t budget) {
    return dstd::make_unique<LargePartition>(
        std::move(sch), std::move(order), std::move(specs), std::move(name),
        std::move(op), std::move(args), budget);
}

std::uint64_t window_spills() {
    return window_spills_.load(std::memory_order_relaxed);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
