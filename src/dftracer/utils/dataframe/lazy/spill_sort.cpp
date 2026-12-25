// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The key cells of one run morsel read once into typed arrays, so a merge
// compares plain values instead of calling the column ABI for every cell.
// Integers compare exactly (an unsigned 64-bit value has its sign bit flipped
// to keep its order as a signed one), floats as doubles, strings as views into
// the morsel; nulls sort last in both directions, as in cmp_cell.
struct KeyData {
    enum class Kind { Int, Float, Bytes, Dec128, Dec256 };
    Kind kind = Kind::Int;
    dstd::Vector<std::int64_t> ints;
    dstd::Vector<double> floats;
    dstd::Vector<dstd::StringView> bytes;  // strings, binary and decimal cells
    dstd::Vector<std::uint8_t> nulls;

    // The key is read by its physical type, so a Date, Timestamp, Time or
    // Duration orders as the integer it is stored as.
    explicit KeyData(const Series& c) {
        const std::int64_t n = c.length();
        const auto size = static_cast<std::size_t>(n);
        if (c.null_count() > 0) {
            nulls.resize(size);
            for (std::int64_t i = 0; i < n; ++i)
                nulls[static_cast<std::size_t>(i)] = c.is_null(i) ? 1 : 0;
        }
        const TypeId t = narrow_varwidth_type(physical_type(c.type()));
        switch (t) {
            case TypeId::String:
            case TypeId::Binary:
            case TypeId::FixedSizeBinary:
                kind = Kind::Bytes;
                bytes.resize(size);
                for (std::int64_t i = 0; i < n; ++i)
                    if (!null_at(i))
                        bytes[static_cast<std::size_t>(i)] = read_bytes(c, i);
                break;
            case TypeId::Decimal128:
            case TypeId::Decimal256: {
                const std::size_t width = t == TypeId::Decimal128 ? 16 : 32;
                kind = t == TypeId::Decimal128 ? Kind::Dec128 : Kind::Dec256;
                bytes.resize(size);
                const char* base =
                    reinterpret_cast<const char*>(c.data<std::uint8_t>());
                for (std::size_t i = 0; i < size; ++i)
                    bytes[i] = dstd::StringView(base + i * width, width);
                break;
            }
            case TypeId::Float16:
                kind = Kind::Float;
                floats.resize(size);
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] = static_cast<double>(
                        half_to_float(c.data<std::uint16_t>()[i]));
                break;
            case TypeId::Float32:
                kind = Kind::Float;
                floats.resize(size);
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] =
                        static_cast<double>(c.data<float>()[i]);
                break;
            case TypeId::Float64:
                kind = Kind::Float;
                floats.resize(size);
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] = c.data<double>()[i];
                break;
            default:
                kind = Kind::Int;
                ints.resize(size);
                for (std::int64_t i = 0; i < n; ++i)
                    ints[static_cast<std::size_t>(i)] = int_cell(c, t, i);
        }
    }

    bool null_at(std::int64_t i) const {
        return !nulls.empty() && nulls[static_cast<std::size_t>(i)];
    }

    // Negative when row `i` sorts before row `j` of `o`, ascending. Floats
    // order as the sort kernels do: every NaN equal and above infinity.
    int compare(std::int64_t i, const KeyData& o, std::int64_t j) const {
        const auto a = static_cast<std::size_t>(i);
        const auto b = static_cast<std::size_t>(j);
        switch (kind) {
            case Kind::Int:
                return ints[a] < o.ints[b] ? -1 : (ints[a] > o.ints[b] ? 1 : 0);
            case Kind::Bytes:
                return bytes[a] < o.bytes[b] ? -1
                                             : (bytes[a] > o.bytes[b] ? 1 : 0);
            case Kind::Dec128:
                return compare_decimal128(bytes[a].data(), o.bytes[b].data());
            case Kind::Dec256:
                return compare_decimal256(bytes[a].data(), o.bytes[b].data());
            case Kind::Float:
                break;
        }
        return compare_doubles(floats[a], o.floats[b]);
    }

    static bool is_integer_key(TypeId t) {
        return t == TypeId::Bool || t == TypeId::Int8 || t == TypeId::Int16 ||
               t == TypeId::Int32 || t == TypeId::Int64 || t == TypeId::Uint8 ||
               t == TypeId::Uint16 || t == TypeId::Uint32 ||
               t == TypeId::Uint64;
    }

    static std::int64_t int_cell(const Series& c, TypeId t, std::int64_t i) {
        switch (t) {
            case TypeId::Bool:
            case TypeId::Int8:
            case TypeId::Int16:
            case TypeId::Int32:
            case TypeId::Int64:
                return read_signed_flat(c, t, i);
            case TypeId::Uint8:
                return c.data<std::uint8_t>()[i];
            case TypeId::Uint16:
                return c.data<std::uint16_t>()[i];
            case TypeId::Uint32:
                return c.data<std::uint32_t>()[i];
            case TypeId::Uint64:
                return static_cast<std::int64_t>(c.data<std::uint64_t>()[i] ^
                                                 (std::uint64_t{1} << 63));
            default:
                dstd::fatal("sort: a key of this type has no order");
        }
    }
};

dstd::Result<memory::Reservation> gather_room(std::size_t bytes) {
    if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
    auto room = memory::detail::current_pool().try_reserve(bytes);
    if (room) return room;
    return dstd::Unexpected(
        dstd::Error::from_format<
            "sort: no memory for {} bytes to gather merge rows">(
            dstd::Condition::OutOfMemory, bytes));
}

// A k-way merge of sorted runs by the key columns `key_idx` (each ascending or
// descending; a null last in both directions, or first for a key whose
// `nulls_last` flag is false). On a tie the earlier run comes
// first, so the merge is stable. It holds one morsel per run.
class RunMerger {
   public:
    RunMerger(dstd::Vector<int> key_idx, dstd::Vector<bool> descending,
              dstd::Vector<bool> nulls_last)
        : key_idx_(std::move(key_idx)),
          descending_(std::move(descending)),
          nulls_last_(std::move(nulls_last)) {}

    void add_run(dstd::UniquePtr<Cursor> run) {
        runs_.push_back(std::move(run));
    }

    // Reads the first morsel of every run.
    coro::CoroTask<dstd::Result<void>> open(std::int64_t max_rows) {
        cur_.resize(runs_.size());
        pos_.assign(runs_.size(), 0);
        run_keys_.resize(runs_.size());
        for (std::size_t k = 0; k < runs_.size(); ++k) {
            auto task = runs_[k]->next(max_rows);
            auto first = co_await std::move(task).or_fail();
            auto loaded = load(k, std::move(first));
            if (!loaded) co_return loaded.error();
        }
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) {
        // A heap over the run heads picks the next row; the rows taken from one
        // run morsel are gathered once, and one more gather puts the pieces in
        // order, so the cost per row is a few comparisons, not a morsel.
        const auto after = [&](int a, int b) {
            const auto ia = static_cast<std::size_t>(a);
            const auto ib = static_cast<std::size_t>(b);
            const int c = cmp_rows(ia, pos_[ia], ib, pos_[ib]);
            return c > 0 || (c == 0 && a > b);
        };
        dstd::PriorityQueue<int, decltype(after)> heap(after);
        for (std::size_t k = 0; k < cur_.size(); ++k)
            if (cur_[k] && pos_[k] < cur_[k]->rows)
                heap.push(static_cast<int>(k));

        dstd::Vector<dstd::Vector<Series>> segments;
        dstd::Vector<std::int64_t> segment_rows;
        dstd::Vector<std::int32_t> out_segment;
        dstd::Vector<std::int64_t> out_at;
        dstd::Vector<int> open_segment(cur_.size(), -1);
        const bool capped = memory::explicit_hard_cap() != 0;
        if (capped) {
            const auto rows = static_cast<std::size_t>(max_rows);
            auto room = gather_room(dstd::bits::mul_sat(
                rows, sizeof(std::int32_t) + sizeof(std::int64_t)));
            if (!room) co_return room.error();
            out_segment.reserve(rows);
            out_at.reserve(rows);
        }
        std::int64_t out_rows = 0;

        const auto close_segment = [&](std::size_t k) -> dstd::Result<void> {
            const auto seg = static_cast<std::size_t>(open_segment[k]);
            const auto rows = segment_rows[seg];
            const auto first = pos_[k] - rows;
            dstd::Vector<std::int64_t> picked;
            {
                auto room = gather_room(dstd::bits::mul_sat(
                    static_cast<std::size_t>(rows), sizeof(std::int64_t)));
                if (!room) return room.error();
                picked.resize(static_cast<std::size_t>(rows));
            }
            std::iota(picked.begin(), picked.end(), first);
            dstd::Vector<Series> cols;
            cols.reserve(cur_[k]->columns.size());
            for (const Series& c : cur_[k]->columns) {
                memory::Reservation room;
                if (memory::explicit_hard_cap() != 0) {
                    auto admitted =
                        gather_room(spill::range_gather_bytes(c, first, rows));
                    if (!admitted) return admitted.error();
                    room = std::move(*admitted);
                }
                cols.push_back(c.take(picked));
            }
            segments[seg] = std::move(cols);

            open_segment[k] = -1;
            return {};
        };

        while (out_rows < max_rows && !heap.empty()) {
            const int w = heap.top();
            heap.pop();
            const auto k = static_cast<std::size_t>(w);
            if (open_segment[k] < 0) {
                if (capped && segments.size() == segments.capacity()) {
                    constexpr std::size_t ENTRY =
                        sizeof(dstd::Vector<Series>) + sizeof(std::int64_t);
                    const auto capacity =
                        std::max<std::size_t>(1, segments.size() * 2);
                    auto room =
                        gather_room(dstd::bits::mul_sat(capacity, ENTRY));
                    if (!room) co_return room.error();
                    segments.reserve(capacity);
                    segment_rows.reserve(capacity);
                }
                open_segment[k] = static_cast<int>(segments.size());
                segments.emplace_back();
                segment_rows.push_back(0);
            }
            // The winner keeps going while its rows still sort before the
            // best head of the other runs (ties go to the earlier run).
            const std::int64_t stop =
                std::min(cur_[k]->rows, pos_[k] + (max_rows - out_rows));
            std::int64_t take_n = 1;
            if (heap.empty()) {
                take_n = stop - pos_[k];
            } else {
                const auto t = static_cast<std::size_t>(heap.top());
                const int allowed = w < heap.top() ? 1 : 0;
                while (pos_[k] + take_n < stop &&
                       cmp_rows(k, pos_[k] + take_n, t, pos_[t]) < allowed)
                    ++take_n;
            }
            for (std::int64_t i = 0; i < take_n; ++i) {
                out_segment.push_back(open_segment[k]);
                out_at.push_back(
                    segment_rows[static_cast<std::size_t>(open_segment[k])]++);
            }
            pos_[k] += take_n;
            out_rows += take_n;
            if (pos_[k] >= cur_[k]->rows) {
                auto closed = close_segment(k);
                if (!closed) co_return closed.error();
                auto advancing = advance(w, max_rows);
                auto advanced = co_await std::move(advancing);
                if (!advanced) co_return advanced.error();
                if (cur_[k] && cur_[k]->rows > 0) heap.push(w);
            } else {
                heap.push(w);
            }
        }
        for (std::size_t k = 0; k < cur_.size(); ++k)
            if (open_segment[k] >= 0) {
                auto closed = close_segment(k);
                if (!closed) co_return closed.error();
            }
        if (out_rows == 0) co_return MorselResult(dstd::nullopt);

        Morsel out;
        out.rows = out_rows;
        const std::size_t ncols = segments.front().size();
        if (segments.size() == 1) {
            out.columns = std::move(segments.front());
        } else {
            memory::Reservation order_room;
            if (capped) {
                const auto entries = dstd::bits::add_sat(
                    segments.size(), static_cast<std::size_t>(out_rows));
                auto room = gather_room(
                    dstd::bits::mul_sat(entries, sizeof(std::int64_t)));
                if (!room) co_return room.error();
                order_room = std::move(*room);
            }
            dstd::Vector<std::int64_t> offset(segments.size(), 0);
            for (std::size_t sg = 1; sg < segments.size(); ++sg)
                offset[sg] = offset[sg - 1] + segment_rows[sg - 1];
            dstd::Vector<std::int64_t> order(
                static_cast<std::size_t>(out_rows));
            order_room.release();
            for (std::size_t j = 0; j < order.size(); ++j)
                order[j] = offset[static_cast<std::size_t>(out_segment[j])] +
                           out_at[j];
            out.columns.reserve(ncols);
            for (std::size_t c = 0; c < ncols; ++c) {
                auto col = merge_output_column(segments, c, order);
                if (!col) co_return col.error();
                out.columns.push_back(std::move(*col));
            }
        }
        // The merge always takes the globally smallest key across the whole
        // call sequence (pos_/cur_ persist between next() calls), so the
        // concatenation of every morsel this cursor returns is sorted. The
        // leading key is the one ordering claim a morsel carries.
        if (nulls_last_.front()) {
            out.ordering = Ordering::ByColumn;
            out.ordered_column = key_idx_.front();
            out.ordered_descending = descending_.front();
        }
        co_return MorselResult(std::move(out));
    }

   private:
    // Lexicographic over the keys: negative when the head row `ia` of run `a`
    // sorts before row `ib` of run `b`. A null sorts last in both directions,
    // or first for a key with `nulls_last` false.
    int cmp_rows(std::size_t a, std::int64_t ia, std::size_t b,
                 std::int64_t ib) const {
        for (std::size_t i = 0; i < key_idx_.size(); ++i) {
            const KeyData& x = run_keys_[a][i];
            const KeyData& y = run_keys_[b][i];
            const bool nx = x.null_at(ia);
            const bool ny = y.null_at(ib);
            if (nx || ny) {
                if (nx && ny) continue;
                return (nx == nulls_last_[i]) ? 1 : -1;
            }
            const int r =
                descending_[i] ? -x.compare(ia, y, ib) : x.compare(ia, y, ib);
            if (r != 0) return r;
        }
        return 0;
    }

    // The key cache asks its own room and drops it once it is built.
    dstd::Result<void> load(std::size_t k, dstd::Optional<Morsel> m) {
        memory::Reservation room;
        if (m) {
            auto asked =
                gather_room(merge_key_bytes(m->columns, key_idx_, m->rows));
            if (!asked) return asked.error();
            room = std::move(*asked);
        }
        cur_[k] = std::move(m);
        pos_[k] = 0;
        run_keys_[k].clear();
        if (!cur_[k]) return {};
        for (int idx : key_idx_)
            run_keys_[k].emplace_back(
                cur_[k]->columns[static_cast<std::size_t>(idx)]);
        return {};
    }

    coro::CoroTask<dstd::Result<void>> advance(int k, std::int64_t max_rows) {
        const auto i = static_cast<std::size_t>(k);
        run_keys_[i].clear();
        cur_[i].reset();
        auto task = runs_[i]->next(max_rows);
        auto next_morsel = co_await std::move(task).or_fail();
        co_return load(i, std::move(next_morsel));
    }

    dstd::Vector<int> key_idx_;
    dstd::Vector<bool> descending_;
    dstd::Vector<bool> nulls_last_;
    dstd::Vector<dstd::UniquePtr<Cursor>> runs_;
    dstd::Vector<dstd::Optional<Morsel>> cur_;
    dstd::Vector<dstd::Vector<KeyData>> run_keys_;
    dstd::Vector<std::int64_t> pos_;
};

// External merge sort by one or several keys (lexicographic, each ascending or
// descending). Generates sorted runs bounded by `budget` bytes (spilled to
// disk; budget 0 keeps one in-memory run), then k-way range-merges them into a
// sorted stream. Peak memory is O(budget + one output morsel) when spilling.
// The merge prefers the earlier run on a tie, so the sort is stable.
class SortMergeCursor : public Cursor {
   public:
    // Sorting a run holds its concatenated rows, its sorted copy and the sort
    // permutation at once, and the allocator does not hand the freed morsels
    // back to the sort (one run peaks at several times its data),
    // so a run is cut at this fraction of the budget.
    static constexpr std::uint64_t RUN_MORSEL_BYTES = 128 * 1024;

    SortMergeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                    dstd::Vector<dstd::String> keys,
                    dstd::Vector<bool> descending, std::uint64_t budget,
                    dstd::Vector<bool> nulls_last)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          keys_(std::move(keys)),
          descending_(std::move(descending)),
          nulls_last_(std::move(nulls_last)),
          budget_(budget) {
        if (descending_.empty()) descending_.push_back(false);
        if (descending_.size() == 1)
            descending_.resize(keys_.size(), descending_[0]);
        if (nulls_last_.empty()) nulls_last_.push_back(true);
        if (nulls_last_.size() == 1)
            nulls_last_.resize(keys_.size(), nulls_last_[0]);
    }

    // Sorting commutes with a row-wise narrowing, and the input is untouched
    // until the first next(), which is when a join sends one.
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        if (built_) co_return false;
        co_return co_await in_->narrow(predicate);
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (drained_) {
            if (failed_) co_return *failed_;
            co_return MorselResult(dstd::nullopt);
        }
        if (!built_) {
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) {
                drain(built.error());
                co_return built.error();
            }
        }
        if (merger_) {
            // Each pull stays within the rows the merge room was asked for.
            auto merging = merger_->next(std::min(max_rows, final_rows_));
            MorselResult r = co_await std::move(merging);
            if (!r)
                drain(r.error());
            else if (!*r)
                drain();
            co_return r;
        }
        if (empty_) {
            dstd::Optional<Morsel> m = std::move(empty_);
            empty_.reset();
            co_return MorselResult(std::move(m));
        }
        auto task = single_->next(max_rows);
        MorselResult r = co_await std::move(task);
        if (!r || !*r) {
            if (!r)
                drain(r.error());
            else
                drain();
            co_return r;
        }
        dstd::Optional<Morsel> m = std::move(*r);
        if (nulls_last_.front()) {
            m->ordering = Ordering::ByColumn;
            m->ordered_column = key_idx_.front();
            m->ordered_descending = descending_.front();
        }
        co_return MorselResult(std::move(m));
    }

   private:
    // At the end or on an error the readers go, so a cursor kept after it is
    // done holds no buffers.
    void drain(dstd::Optional<dstd::Error> failed = dstd::nullopt) {
        drained_ = true;
        failed_ = std::move(failed);
        merger_.reset();
        single_.reset();
    }

    dstd::Result<DataFrame> sort_rows(DataFrame df) const {
        if (keys_.size() == 1)
            return df.sort_by(keys_.front(), descending_.front(),
                              nulls_last_.front());
        dstd::Vector<std::uint8_t> desc, last;
        for (std::size_t i = 0; i < keys_.size(); ++i) {
            desc.push_back(descending_[i] ? 1 : 0);
            last.push_back(nulls_last_[i] ? 1 : 0);
        }
        return df.sort_by_multi(keys_, desc, last);
    }

    dstd::Result<DataFrame> concat_pending(
        dstd::Vector<dstd::Vector<Series>>& pending) const {
        DataFrame buf;
        buf.names = dstd::make_shared_strings(sch_);
        buf.columns.reserve(sch_.size());
        for (std::size_t c = 0; c < sch_.size(); ++c) {
            dstd::Vector<const Series*> parts;
            parts.reserve(pending.size());
            for (auto& ch : pending) parts.push_back(&ch[c]);
            auto joined = concat_columns(parts);
            if (!joined) return joined.error();
            buf.columns.push_back(std::move(*joined));
        }
        return buf;
    }

    dstd::Result<void> ensure_dir() {
        if (dir_) return {};
        auto dir = spill::Dir::create();
        if (!dir) return dir.error();
        dir_ = std::move(*dir);
        return {};
    }

    // Under the hard cap, whether the room can sort the held rows with the
    // next morsel, as the budget does not see the cap. The reservation that
    // tracks the held rows stays, as it may be above what the heap holds for
    // them.
    static bool room_to_hold(std::size_t pend_need, std::size_t m_need) {
        if (memory::explicit_hard_cap() == 0) return true;
        return static_cast<bool>(memory::detail::current_pool().try_reserve(
            dstd::bits::add_sat(pend_need, m_need)));
    }

    // What sorting one held morsel adds to its run: the joined and sorted
    // copies and the sort's scratch a row. Zero with no hard cap.
    std::size_t morsel_need(dstd::Span<const Series> cols) const {
        if (memory::explicit_hard_cap() == 0 || cols.empty()) return 0;
        // The scratch a row: its order and the next one, the packed key
        // codes, their column, a gathered key, a 128-bit pack buffer and its
        // sorted copy, a merge buffer and the argsort's result.
        constexpr std::size_t RUN_COPIES = 2;
        constexpr std::size_t SORT_SCRATCH_WORDS = 12;
        // Each key adds a pass column, and a text key also ranks its rows: a
        // rank a row, its slot in the rank map and the sorted values. A key
        // named twice is read twice. The joined run is FLAT, text views or a
        // text dictionary, which the sort reads in place, so it makes no
        // further key copy.
        constexpr std::size_t KEY_WORDS = 1;
        constexpr std::size_t TEXT_RANK_WORDS = 3;
        const auto n = static_cast<std::size_t>(cols.front().length());
        std::size_t held = 0;
        // The copies are FLAT, whatever layout the held columns have, and a
        // nested column also gathers an index for its child values.
        for (const Series& c : cols)
            held = dstd::bits::add_sat(
                held, dstd::bits::add_sat(spill::flat_bytes(c),
                                          spill::child_index_bytes(c)));
        std::size_t bytes = dstd::bits::mul_sat(held, RUN_COPIES);
        std::size_t words = dstd::bits::mul_sat(n, SORT_SCRATCH_WORDS);
        for (const int k : key_idx_) {
            const Series& key = cols[static_cast<std::size_t>(k)];
            const TypeId t = key.type();
            const bool text = t == TypeId::String || t == TypeId::LargeString ||
                              t == TypeId::Binary || t == TypeId::LargeBinary;
            words = dstd::bits::add_sat(
                words, dstd::bits::mul_sat(
                           n, text ? KEY_WORDS + TEXT_RANK_WORDS : KEY_WORDS));
        }
        return dstd::bits::add_sat(
            bytes, dstd::bits::mul_sat(words, sizeof(std::int64_t)));
    }

    // Under the hard cap the room to sort a run of the held rows, asked
    // before its copies are made.
    dstd::Result<memory::Reservation> run_room(
        dstd::Span<const dstd::Vector<Series>> pending) const {
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        std::size_t need = 0;
        for (const dstd::Vector<Series>& cols : pending)
            need = dstd::bits::add_sat(need, morsel_need(cols));
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"sort: no memory for {} bytes to "
                                         "sort a run">(
                    dstd::Condition::OutOfMemory, need));
        return room;
    }

    // Sorts the held rows into a run and lets go of their reservation.
    dstd::Result<void> flush(dstd::Vector<dstd::Vector<Series>>& pending,
                             int id, std::int64_t chunk) {
        // Under the hard cap the heap counts the held rows, so the
        // reservation that tracked them goes before the run asks.
        const bool capped = memory::explicit_hard_cap() != 0;
        if (capped) gov_.spilled(0);
        auto run_ok = spill_run(pending, id, chunk);
        if (!run_ok) return run_ok;
        if (!capped) gov_.spilled(0);
        return {};
    }

    dstd::Result<void> spill_run(dstd::Vector<dstd::Vector<Series>>& pending,
                                 int id, std::int64_t chunk) {
        auto dir_ok = ensure_dir();
        if (!dir_ok) return dir_ok;
        auto room = run_room(pending);
        if (!room) return room.error();
        auto concatenated = concat_pending(pending);
        if (!concatenated) return concatenated.error();
        pending.clear();
        auto sorted_rows = sort_rows(std::move(*concatenated));
        if (!sorted_rows) return sorted_rows.error();
        DataFrame sorted = std::move(*sorted_rows);
        // The heap counts the sorted run now. Each write asks its own room.
        room->release();
        auto opened = spill::Writer::open(dir_->run_path(id));
        if (!opened) return opened.error();
        spill::Writer w = std::move(*opened);
        const std::int64_t total = sorted.num_rows();
        spilled_rows_ += total;
        // Morsels of about RUN_MORSEL_BYTES, so a merge can read many runs.
        if (total > 0) {
            const std::uint64_t bytes = spill::columns_bytes(sorted.columns);
            const std::uint64_t per_row = std::max<std::uint64_t>(
                1, bytes / static_cast<std::uint64_t>(total));
            chunk = std::min(chunk, std::max<std::int64_t>(
                                        256, static_cast<std::int64_t>(
                                                 RUN_MORSEL_BYTES / per_row)));
            run_rows_ = chunk;
        }
        auto wrote = spill::write_run(w, sorted.columns, total, chunk);
        if (!wrote) return wrote.error();
        run_morsel_bytes_ = std::max(run_morsel_bytes_, wrote->bytes);
        record_reader(w, sorted.columns, std::min(chunk, total));
        return w.close();
    }

    // A merge holds one morsel per run it reads (several times
    // the morsel with its keys and read buffers), so when there are
    // more runs than fit the budget, consecutive groups of runs are merged
    // into longer ones first. Consecutive groups keep ties in input order.
    // Under the hard cap the runs a merge reads at once also fit the room.
    // The rows of a merged run's morsel.
    std::int64_t merge_rows(std::int64_t max_rows) const {
        return run_rows_ > 0 ? run_rows_ : max_rows;
    }

    void record_reader(const spill::Writer& writer,
                       dstd::Span<const Series> columns, std::int64_t rows) {
        max_raw_ = std::max(max_raw_, writer.max_raw_bytes());
        max_compressed_ =
            std::max(max_compressed_, writer.max_compressed_bytes());
        max_key_cache_ =
            std::max(max_key_cache_, merge_key_bytes(columns, key_idx_, rows));
        std::size_t validity = 0;
        const auto bitmap = (static_cast<std::size_t>(rows) + 7) / 8;
        for (const Series& c : columns)
            if (!is_nested(c.type()) && c.null_count() > 0)
                validity = dstd::bits::add_sat(validity, bitmap);
        max_validity_ = std::max(max_validity_, validity);
    }

    std::size_t reader_bytes() const {
        using dstd::bits::add_sat;
        return add_sat(add_sat(max_raw_, max_compressed_),
                       add_sat(static_cast<std::size_t>(run_morsel_bytes_),
                               add_sat(max_key_cache_, max_validity_)));
    }

    std::size_t merge_fan_in(std::int64_t out_rows) const {
        const auto per_run = std::max<std::size_t>(reader_bytes(), 1);
        auto fan = static_cast<std::size_t>(
            std::max<std::uint64_t>(4, budget_ / per_run));
        if (memory::explicit_hard_cap() == 0) return fan;
        while (fan > 2 && !admit_runs(fan, out_rows)) fan /= 2;
        return fan;
    }

    // Fan-in and output rows must fit together. The room is a probe only.
    // Each read and each output allocation asks its own room before it grows
    // the heap, so no room stands for bytes already on the heap.
    dstd::Result<memory::Reservation> admit_runs(std::size_t runs,
                                                 std::int64_t out_rows) const {
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        constexpr std::size_t ROW_PICK_BYTES =
            sizeof(std::int32_t) + 3 * sizeof(std::int64_t);
        constexpr std::size_t VECTOR_GROWTH = 2;
        constexpr std::size_t SEGMENT_BYTES =
            sizeof(dstd::Vector<Series>) + 2 * sizeof(std::int64_t);
        constexpr std::size_t MERGE_ROW_BYTES =
            ROW_PICK_BYTES * VECTOR_GROWTH + SEGMENT_BYTES;
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        // An output row is copied by its segment take, the join of the
        // segments and the take in merge order.
        constexpr std::size_t OUTPUT_COPIES = 3;
        const std::size_t row_bytes =
            run_rows_ > 0 ? static_cast<std::size_t>(run_morsel_bytes_) /
                                static_cast<std::size_t>(run_rows_)
                          : 0;
        std::size_t need = mul_sat(runs, reader_bytes());
        if (runs > 1)
            need = add_sat(need,
                           mul_sat(static_cast<std::size_t>(
                                       std::max<std::int64_t>(out_rows, 0)),
                                   add_sat(MERGE_ROW_BYTES,
                                           mul_sat(row_bytes, OUTPUT_COPIES))));
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (room) return room;
        return dstd::Unexpected(
            dstd::Error::from_format<"sort: no memory to merge {} runs ({} "
                                     "bytes)">(dstd::Condition::OutOfMemory,
                                               runs, need));
    }

    coro::CoroTask<dstd::Result<int>> merge_runs(dstd::Vector<int> ids,
                                                 int out_id,
                                                 std::int64_t max_rows) {
        {
            auto admitted = admit_runs(ids.size(), merge_rows(max_rows));
            if (!admitted) co_return admitted.error();
            admitted->release();
            RunMerger merger(key_idx_, descending_, nulls_last_);
            for (int id : ids) {
                auto reader = spill::Reader::open(dir_->run_path(id));
                if (!reader) co_return reader.error();
                merger.add_run(std::move(*reader));
            }
            auto opening = merger.open(max_rows);
            auto opened = co_await std::move(opening);
            if (!opened) co_return opened.error();
            auto writer = spill::Writer::open(dir_->run_path(out_id));
            if (!writer) co_return writer.error();
            spill::Writer w = std::move(*writer);
            // The merged run keeps the morsel size of the runs it replaces, so
            // the fan-in chosen for the first pass holds for every later one.
            const std::int64_t rows = merge_rows(max_rows);
            for (;;) {
                auto task = merger.next(rows);
                auto m = co_await std::move(task).or_fail();
                if (!m) break;
                run_morsel_bytes_ = std::max<std::uint64_t>(
                    run_morsel_bytes_, spill::columns_bytes(m->columns));
                auto wrote = w.write(m->columns, m->rows);
                if (!wrote) co_return wrote.error();
                record_reader(w, m->columns, m->rows);
            }
            auto closed = w.close();
            if (!closed) co_return closed.error();
        }
        for (int id : ids) dir_->remove_run(dir_->run_path(id));
        co_return out_id;
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) {
        for (const dstd::String& key : keys_) {
            auto at = require_col(sch_, key, "sort_by");
            if (!at) co_return at.error();
            key_idx_.push_back(*at);
        }

        dstd::Vector<dstd::UniquePtr<Cursor>> runs;
        dstd::Vector<dstd::Vector<Series>> pending;
        std::size_t pend_bytes = 0;
        std::size_t pend_need = 0;
        int run_id = 0;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::size_t m_bytes = spill::columns_bytes(m->columns);
            const std::size_t m_need = morsel_need(m->columns);
            // The held rows go to a run first when the room cannot also sort
            // this morsel with them, so a run asks no more than what fit.
            const bool full =
                !pending.empty() && !room_to_hold(pend_need, m_need);
            if (full) {
                auto run_ok = flush(pending, run_id++, max_rows);
                if (!run_ok) co_return run_ok;
                pend_bytes = 0;
                pend_need = 0;
            }
            pend_bytes += m_bytes;
            pend_need = dstd::bits::add_sat(pend_need, m_need);
            pending.push_back(std::move(m->columns));
            if (budget_ > 0 &&
                (pend_bytes > budget_ / share::SORT_RUN ||
                 (has_cap(budget_) && gov_.check(pend_bytes) != 0))) {
                auto run_ok = flush(pending, run_id++, max_rows);
                if (!run_ok) co_return run_ok;
                pend_bytes = 0;
                pend_need = 0;
            }
        }

        gov_.settle();
        if (run_id == 0) {  // everything fits in memory: one sorted run
            DataFrame buf;
            const bool any = !pending.empty();
            // Under the hard cap the heap counts the held rows, so the
            // reservation that tracked them goes before the sort asks.
            if (memory::explicit_hard_cap() != 0) gov_.spilled(0);
            auto room = run_room(pending);
            if (!room) co_return room.error();
            if (any) {
                auto concatenated = concat_pending(pending);
                if (!concatenated) co_return concatenated.error();
                buf = std::move(*concatenated);
                // The held morsels are not needed past the join.
                pending.clear();
            }
            if (!any) buf.names = dstd::make_shared_strings(sch_);
            // An input that sent only rowless morsels (a group-by of no rows)
            // still hands its typed columns on.
            if (any && buf.num_rows() == 0) {
                empty_.emplace();
                empty_->columns = std::move(buf.columns);
            }
            DataFrame sorted;
            if (buf.num_rows()) {
                auto sorted_rows = sort_rows(std::move(buf));
                if (!sorted_rows) co_return sorted_rows.error();
                sorted = std::move(*sorted_rows);
            } else {
                sorted = std::move(buf);
            }
            runs.push_back(dstd::make_unique<InMemoryCursor>(
                dstd::make_shared<const DataFrame>(std::move(sorted))));
        } else {
            if (!pending.empty()) {
                auto run_ok = flush(pending, run_id++, max_rows);
                if (!run_ok) co_return run_ok;
            }
            dstd::Vector<int> ids(static_cast<std::size_t>(run_id));
            std::iota(ids.begin(), ids.end(), 0);
            // The probe asks the room of a merged run's morsel, so every merge
            // it admits fits. The final merge halves its output rows down to
            // that size when its room is short.
            const std::int64_t final_rows = std::min(max_rows, spilled_rows_);
            const std::int64_t probe_rows = merge_rows(max_rows);
            while (ids.size() > merge_fan_in(probe_rows)) {
                dstd::Vector<int> next_ids;
                for (std::size_t at = 0; at < ids.size();) {
                    // A merged run can raise the morsel size, so each group
                    // asks the fan-in again.
                    const std::size_t fan_in = merge_fan_in(probe_rows);
                    const std::size_t end = std::min(ids.size(), at + fan_in);
                    const std::size_t begin = at;
                    at = end;
                    if (end - begin == 1) {
                        next_ids.push_back(ids[begin]);
                        continue;
                    }
                    dstd::Vector<int> group(ids.begin() + begin,
                                            ids.begin() + end);
                    auto merging =
                        merge_runs(std::move(group), run_id++, max_rows);
                    auto merged_id = co_await std::move(merging);
                    if (!merged_id) co_return merged_id.error();
                    next_ids.push_back(*merged_id);
                }
                ids = std::move(next_ids);
            }
            // An output morsel holds at most the rows the runs hold. Fewer
            // rows a pull need less room, so a refusal halves them.
            std::int64_t out_rows = std::max<std::int64_t>(final_rows, 1);
            auto admitted = admit_runs(ids.size(), out_rows);
            while (!admitted && out_rows > 1) {
                out_rows /= 2;
                admitted = admit_runs(ids.size(), out_rows);
            }
            if (!admitted) co_return admitted.error();
            admitted->release();
            final_rows_ = out_rows;
            for (int id : ids) {
                auto reader = spill::Reader::open(dir_->run_path(id));
                if (!reader) co_return reader.error();
                runs.push_back(std::move(*reader));
            }
        }
        if (runs.size() == 1) {
            single_ = std::move(runs.front());
        } else {
            merger_.emplace(key_idx_, descending_, nulls_last_);
            for (dstd::UniquePtr<Cursor>& r : runs)
                merger_->add_run(std::move(r));
            auto opening = merger_->open(max_rows);
            auto opened = co_await std::move(opening);
            if (!opened) co_return opened.error();
        }
        built_ = true;
        co_return dstd::Result<void>{};
    }

    std::uint64_t run_morsel_bytes_ = 0;
    std::size_t max_raw_ = 0;
    std::size_t max_compressed_ = 0;
    std::size_t max_key_cache_ = 0;
    std::size_t max_validity_ = 0;
    std::int64_t run_rows_ = 0;
    // The rows written to all runs.
    std::int64_t spilled_rows_ = 0;
    // The most rows a pull of the final merge gives, as its room counts.
    std::int64_t final_rows_ = 1;
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::String> keys_;
    dstd::Vector<bool> descending_;
    dstd::Vector<bool> nulls_last_;
    std::uint64_t budget_;
    bool built_ = false;
    dstd::Vector<int> key_idx_;
    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Optional<RunMerger> merger_;
    bool drained_ = false;
    // The error that ended the cursor, given again on each later call.
    dstd::Optional<dstd::Error> failed_;
    dstd::UniquePtr<Cursor> single_;
    dstd::Optional<Morsel> empty_;
    Governor gov_{"sort"};
};

}  // namespace

namespace lazy_internal {

std::size_t merge_key_bytes(dstd::Span<const Series> columns,
                            dstd::Span<const int> keys, std::int64_t rows) {
    std::size_t per_row = 0;
    for (int index : keys) {
        const auto& c = columns[static_cast<std::size_t>(index)];
        const auto type = physical_type(c.type());
        const bool views = value_domain(type) == ValueDomain::Bytes ||
                           type == TypeId::Decimal128 ||
                           type == TypeId::Decimal256;
        per_row += (views ? sizeof(dstd::StringView) : sizeof(std::int64_t)) +
                   (c.null_count() > 0 ? sizeof(std::uint8_t) : 0);
    }
    return dstd::bits::mul_sat(static_cast<std::size_t>(rows), per_row);
}

dstd::Result<Series> merge_output_column(
    dstd::Span<const dstd::Vector<Series>> segments, std::size_t c,
    dstd::Span<const std::int64_t> order) {
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        std::size_t bytes = 0;
        for (const auto& segment : segments) {
            const Series& part = segment[c];
            bytes = dstd::bits::add_sat(
                bytes, spill::range_gather_bytes(part, 0, part.length()));
        }
        constexpr std::size_t JOIN_AND_TAKE = 2;
        auto admitted = gather_room(dstd::bits::mul_sat(bytes, JOIN_AND_TAKE));
        if (!admitted) return admitted.error();
        room = std::move(*admitted);
    }
    return gather_column(segments, c, order);
}

CursorResult make_sort_merge(dstd::UniquePtr<Cursor> in,
                             dstd::Vector<dstd::String> sch,
                             dstd::Vector<dstd::String> keys,
                             dstd::Vector<bool> descending,
                             std::uint64_t budget,
                             dstd::Vector<bool> nulls_last) {
    return dstd::make_unique<SortMergeCursor>(
        std::move(in), std::move(sch), std::move(keys), std::move(descending),
        budget, std::move(nulls_last));
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
