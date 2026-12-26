// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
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
#include <fcntl.h>
#include <pthread.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <utility>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The key cells of one run morsel read once into typed arrays, so a merge
// compares plain values instead of calling the column ABI for every cell.
// Integers compare exactly (an unsigned 64-bit value has its sign bit flipped
// to keep its order as a signed one), floats as doubles, strings as views into
// the morsel; nulls sort last in both directions, as in cmp_cell.
struct KeyData {
    enum class Kind { Int, Uint64, Float, Bytes, Dec128, Dec256 };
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
                kind = t == TypeId::Uint64 ? Kind::Uint64 : Kind::Int;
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
            case Kind::Uint64:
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
    // `key_names` must outlive the merger.
    RunMerger(dstd::Span<const dstd::String> key_names,
              dstd::Vector<int> key_idx, dstd::Vector<bool> descending,
              dstd::Vector<bool> nulls_last)
        : key_names_(key_names),
          key_kinds_(key_idx.size()),
          key_idx_(std::move(key_idx)),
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

    // Fewer rows than `max_rows` when a hard cap leaves no room to put them all
    // in order. The next call gives the rest.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) {
        if (max_rows <= 0) co_return MorselResult(dstd::nullopt);
        if (block_.given < block_.out_at.size()) co_return give(max_rows);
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

        dstd::Vector<int> open_segment(cur_.size(), -1);
        const bool capped = memory::explicit_hard_cap() != 0;
        if (capped) {
            const auto rows = static_cast<std::size_t>(max_rows);
            auto room = gather_room(dstd::bits::mul_sat(
                rows, sizeof(std::int32_t) + sizeof(std::int64_t)));
            if (!room) co_return room.error();
            block_.out_segment.reserve(rows);
            block_.out_at.reserve(rows);
        }
        std::int64_t out_rows = 0;

        const auto close_segment = [&](std::size_t k) -> dstd::Result<void> {
            const auto seg = static_cast<std::size_t>(open_segment[k]);
            const auto rows = block_.segment_rows[seg];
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
            block_.segments[seg] = std::move(cols);

            open_segment[k] = -1;
            return {};
        };

        while (out_rows < max_rows && !heap.empty()) {
            const int w = heap.top();
            heap.pop();
            const auto k = static_cast<std::size_t>(w);
            if (open_segment[k] < 0) {
                if (capped &&
                    block_.segments.size() == block_.segments.capacity()) {
                    constexpr std::size_t ENTRY =
                        sizeof(dstd::Vector<Series>) + 2 * sizeof(std::int64_t);
                    const auto capacity =
                        std::max<std::size_t>(1, block_.segments.size() * 2);
                    auto room =
                        gather_room(dstd::bits::mul_sat(capacity, ENTRY));
                    if (!room) co_return room.error();
                    block_.segments.reserve(capacity);
                    block_.segment_rows.reserve(capacity);
                    block_.segment_given.reserve(capacity);
                }
                open_segment[k] = static_cast<int>(block_.segments.size());
                block_.segments.emplace_back();
                block_.segment_rows.push_back(0);
                block_.segment_given.push_back(0);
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
                block_.out_segment.push_back(open_segment[k]);
                block_.out_at.push_back(
                    block_.segment_rows[static_cast<std::size_t>(
                        open_segment[k])]++);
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
        co_return give(max_rows);
    }

   private:
    // The next rows of those gathered, at most `max_rows`.
    MorselResult give(std::int64_t max_rows) {
        if (block_.given == block_.out_at.size())
            return MorselResult(dstd::nullopt);
        auto rows = std::min(static_cast<std::size_t>(max_rows),
                             block_.out_at.size() - block_.given);
        dstd::Result<dstd::Vector<Series>> columns = ordered(rows);
        while (!columns && rows > 1 &&
               columns.error().is(dstd::Condition::OutOfMemory)) {
            rows /= 2;
            columns = ordered(rows);
        }
        if (!columns) return columns.error();
        block_.given += rows;
        if (block_.given == block_.out_at.size()) block_ = Block{};

        Morsel out;
        out.rows = static_cast<std::int64_t>(rows);
        out.columns = std::move(*columns);
        // The merge always takes the globally smallest key across the whole
        // call sequence (pos_/cur_ persist between next() calls), so the
        // concatenation of every morsel this cursor returns is sorted. The
        // leading key is the one ordering claim a morsel carries.
        if (nulls_last_.front()) {
            out.ordering = Ordering::ByColumn;
            out.ordered_column = key_idx_.front();
            out.ordered_descending = descending_.front();
        }
        return MorselResult(std::move(out));
    }

    // The next `rows` gathered rows, in merge order.
    dstd::Result<dstd::Vector<Series>> ordered(std::size_t rows) {
        const bool whole = rows == block_.out_at.size();
        if (whole && block_.segments.size() == 1)
            return std::move(block_.segments.front());
        memory::Reservation order_room;
        if (memory::explicit_hard_cap() != 0) {
            constexpr std::size_t SEGMENT_WORDS = 2;
            auto room = gather_room(dstd::bits::mul_sat(
                dstd::bits::add_sat(
                    dstd::bits::mul_sat(block_.segments.size(), SEGMENT_WORDS),
                    rows),
                sizeof(std::int64_t)));
            if (!room) return room.error();
            order_room = std::move(*room);
        }
        // These rows are one range of each segment, from its first one not
        // given yet on.
        dstd::Vector<std::int64_t> counts;
        if (whole)
            counts = block_.segment_rows;
        else
            counts.assign(block_.segments.size(), 0);
        for (std::size_t j = block_.given; !whole && j < block_.given + rows;
             ++j)
            ++counts[static_cast<std::size_t>(block_.out_segment[j])];
        // Rows of one segment are in order there, so they need no second copy.
        if (!whole && std::count(counts.begin(), counts.end(), 0) + 1 ==
                          static_cast<std::ptrdiff_t>(counts.size())) {
            order_room.release();
            auto cutting = cut_segments(counts);
            if (!cutting) return cutting.error();
            for (std::size_t sg = 0; sg < counts.size(); ++sg)
                block_.segment_given[sg] += counts[sg];
            return std::move(cutting->front());
        }
        dstd::Vector<std::int64_t> order(rows);
        dstd::Vector<std::int64_t> offset(block_.segments.size(), 0);
        order_room.release();
        for (std::size_t sg = 1; sg < offset.size(); ++sg)
            offset[sg] = offset[sg - 1] + counts[sg - 1];
        for (std::size_t j = 0; j < rows; ++j) {
            const auto sg =
                static_cast<std::size_t>(block_.out_segment[block_.given + j]);
            order[j] = offset[sg] + block_.out_at[block_.given + j] -
                       block_.segment_given[sg];
        }
        dstd::Vector<dstd::Vector<Series>> cut;
        if (!whole) {
            auto cutting = cut_segments(counts);
            if (!cutting) return cutting.error();
            cut = std::move(*cutting);
        }
        const dstd::Span<const dstd::Vector<Series>> parts =
            whole ? block_.segments : cut;
        dstd::Vector<Series> columns;
        columns.reserve(parts.front().size());
        for (std::size_t c = 0; c < parts.front().size(); ++c) {
            auto col = merge_output_column(parts, c, order);
            if (!col) return col.error();
            columns.push_back(std::move(*col));
        }
        for (std::size_t sg = 0; sg < counts.size(); ++sg)
            block_.segment_given[sg] += counts[sg];
        return columns;
    }

    // The next counts[s] rows of each segment s that has some. A nested column
    // is copied.
    dstd::Result<dstd::Vector<dstd::Vector<Series>>> cut_segments(
        dstd::Span<const std::int64_t> counts) const {
        using dstd::bits::add_sat;
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            std::size_t bytes = 0;
            for (std::size_t sg = 0; sg < counts.size(); ++sg) {
                if (counts[sg] == 0) continue;
                const std::int64_t first = block_.segment_given[sg];
                // The handles go through a frame that shares the columns.
                constexpr std::size_t HANDLES = 3;
                bytes = add_sat(bytes, sizeof(dstd::Vector<Series>));
                for (const Series& c : block_.segments[sg]) {
                    bytes = add_sat(bytes, HANDLES * (sizeof(Series) +
                                                      sizeof(dftu_series)));
                    bytes = add_sat(bytes, slice_repack_bytes(
                                               *c.handle(), first, counts[sg]));
                    if (!is_nested(c.type())) continue;
                    bytes = add_sat(
                        bytes, spill::range_gather_bytes(c, first, counts[sg]));
                    bytes =
                        add_sat(bytes, static_cast<std::size_t>(counts[sg]) *
                                           sizeof(std::int64_t));
                }
            }
            auto asked = gather_room(bytes);
            if (!asked) return asked.error();
            room = std::move(*asked);
        }
        dstd::Vector<dstd::Vector<Series>> cut;
        for (std::size_t sg = 0; sg < counts.size(); ++sg) {
            if (counts[sg] == 0) continue;
            DataFrame part;
            part.columns.reserve(block_.segments[sg].size());
            for (const Series& c : block_.segments[sg])
                part.columns.push_back(c.share());
            cut.push_back(
                slice(part, block_.segment_given[sg], counts[sg]).columns);
        }
        return cut;
    }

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
        for (std::size_t i = 0; i < key_idx_.size(); ++i) {
            const Series& key =
                cur_[k]->columns[static_cast<std::size_t>(key_idx_[i])];
            const KeyData& data = run_keys_[k].emplace_back(key);
            if (key.null_count() == key.length()) continue;
            dstd::Optional<KeyKind>& known = key_kinds_[i];
            if (!known) known = KeyKind{data.kind, key.type()};
            if (known->kind != data.kind)
                return invalid_argument<
                    "sort_by: column '{}' is '{}' in one part of the input and "
                    "'{}' in another, cast it to one type">(
                    key_names_[i], type_name(known->type),
                    type_name(key.type()));
        }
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

    // How a key with values compares, and the type it came with first.
    struct KeyKind {
        KeyData::Kind kind;
        TypeId type;
    };

    dstd::Span<const dstd::String> key_names_;
    dstd::Vector<dstd::Optional<KeyKind>> key_kinds_;
    dstd::Vector<int> key_idx_;
    dstd::Vector<bool> descending_;
    dstd::Vector<bool> nulls_last_;
    dstd::Vector<dstd::UniquePtr<Cursor>> runs_;
    dstd::Vector<dstd::Optional<Morsel>> cur_;
    dstd::Vector<dstd::Vector<KeyData>> run_keys_;
    dstd::Vector<std::int64_t> pos_;
    // The gathered rows: those of each run beside each other, and for each
    // output row its segment and its place there. The first `given` output
    // rows are gone, segment_given[s] of them from segment s.
    struct Block {
        dstd::Vector<dstd::Vector<Series>> segments;
        dstd::Vector<std::int64_t> segment_rows;
        dstd::Vector<std::int64_t> segment_given;
        dstd::Vector<std::int32_t> out_segment;
        dstd::Vector<std::int64_t> out_at;
        std::size_t given = 0;
    };
    Block block_;
};

// The files that merges are about to open, over all sorts of the process.
std::atomic<std::size_t> g_files_to_open{0};

// The merges of the parent do not go on in a forked child.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED =
    ::pthread_atfork(nullptr, nullptr, [] {
        g_files_to_open.store(0, std::memory_order_relaxed);
    }) == 0;

// The part of `want` files that a merge can open now. It says how many it wants
// before it counts the free ones, so a merge that starts later sees them here
// or as open files. It stays until the files are open.
class FileClaim {
   public:
    // With `can_use_spare` the claim takes most of the spare files too when
    // that gives it all it wants.
    FileClaim(std::size_t want, bool can_use_spare) : count_(want) {
        // For the rest of the process, and the run that the merge writes.
        constexpr std::size_t SPARE_FILES = 32;
        // Enough for a merge of MIN_FILES runs beside it.
        constexpr std::size_t LEAST_SPARE_FILES = 8;
        // A merge of two runs at a time would take too many passes.
        constexpr std::size_t MIN_FILES = 4;
        const std::size_t others =
            g_files_to_open.fetch_add(want, std::memory_order_acq_rel);
        const std::size_t kept = others + SPARE_FILES;
        const std::size_t free = free_files(want + kept);
        if (can_use_spare && free >= want + others + LEAST_SPARE_FILES) return;
        count_ =
            std::min(want, std::max(MIN_FILES, free > kept ? free - kept : 0));
        g_files_to_open.fetch_sub(want - count_, std::memory_order_acq_rel);
    }
    ~FileClaim() {
        g_files_to_open.fetch_sub(count_, std::memory_order_acq_rel);
    }
    FileClaim(const FileClaim&) = delete;
    FileClaim& operator=(const FileClaim&) = delete;

    std::size_t count() const { return count_; }

   private:
    // The files this process can still open, counted up to `enough`.
    static std::size_t free_files(std::size_t enough) {
        rlimit limit{};
        if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) return enough;
        std::size_t free = 0;
        for (rlim_t fd = 0; fd < limit.rlim_cur && free < enough; ++fd)
            if (::fcntl(static_cast<int>(fd), F_GETFD) == -1) ++free;
        return free;
    }

    std::size_t count_;
};

// External merge sort by one or several keys (lexicographic, each ascending or
// descending). Generates sorted runs bounded by `budget` bytes (spilled to
// disk; budget 0 keeps one in-memory run), then k-way range-merges them into a
// sorted stream. Peak memory is O(budget + one output morsel) when spilling.
// The merge prefers the earlier run on a tie, so the sort is stable.
class SortMergeCursor : public EndingCursor {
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
        if (!in_) co_return false;
        co_return co_await in_->narrow(predicate);
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (merger_) {
            // Each pull stays within the rows the merge room was asked for.
            auto merging = merger_->next(
                rows_that_fit(merged_runs_, std::min(max_rows, final_rows_)));
            co_return co_await std::move(merging);
        }
        if (empty_) {
            dstd::Optional<Morsel> m = std::move(empty_);
            empty_.reset();
            co_return MorselResult(std::move(m));
        }
        auto task = single_->next(max_rows);
        MorselResult r = co_await std::move(task);
        if (!r || !*r) co_return r;
        dstd::Optional<Morsel> m = std::move(*r);
        if (nulls_last_.front()) {
            m->ordering = Ordering::ByColumn;
            m->ordered_column = key_idx_.front();
            m->ordered_descending = descending_.front();
        }
        co_return MorselResult(std::move(m));
    }

    void close() override {
        in_.reset();
        merger_.reset();
        single_.reset();
        empty_.reset();
        dir_.reset();
        run_bytes_ = dstd::Vector<std::uint64_t>();
        gov_.spilled(0);
    }

   private:
    dstd::Result<DataFrame> sort_rows(DataFrame df) const {
        if (keys_.size() == 1)
            return sort_in_memory(df,
                                  static_cast<std::size_t>(key_idx_.front()),
                                  descending_.front(), nulls_last_.front());
        dstd::Vector<std::uint8_t> desc, last;
        dstd::Vector<const Series*> keys;
        for (std::size_t i = 0; i < keys_.size(); ++i) {
            keys.push_back(&df.columns[static_cast<std::size_t>(key_idx_[i])]);
            desc.push_back(descending_[i] ? 1 : 0);
            last.push_back(nulls_last_[i] ? 1 : 0);
        }
        return sort_in_memory(df, std::move(keys), desc, last);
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
        return close_run(w, id);
    }

    dstd::Result<void> close_run(spill::Writer& w, int id) {
        const auto at = static_cast<std::size_t>(id);
        if (run_bytes_.size() <= at) run_bytes_.resize(at + 1);
        run_bytes_[at] = w.bytes();
        return w.close();
    }

    dstd::Result<dstd::UniquePtr<spill::Reader>> open_run(int id) const {
        return spill::Reader::open(
            {dir_->run_path(id), run_bytes_[static_cast<std::size_t>(id)]});
    }

    // Opens the first of `ids`, as many as this process can open now.
    dstd::Result<dstd::Vector<dstd::UniquePtr<Cursor>>> open_runs(
        dstd::Span<const int> ids, bool can_use_spare) const {
        const FileClaim files(ids.size(), can_use_spare);
        dstd::Vector<dstd::UniquePtr<Cursor>> runs;
        runs.reserve(files.count());
        for (int id : ids.first(files.count())) {
            auto reader = open_run(id);
            if (!reader) return reader.error();
            runs.push_back(std::move(*reader));
        }
        return runs;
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
        return add_sat(max_raw_,
                       add_sat(static_cast<std::size_t>(run_morsel_bytes_),
                               add_sat(max_key_cache_, max_validity_)));
    }

    // How many of `runs` runs fit in memory when a merge reads them at once.
    std::size_t merge_fan_in(std::size_t runs, std::int64_t out_rows) const {
        constexpr std::size_t MIN_FAN_IN = 4;
        // A merge of one run would write it again and end no round.
        constexpr std::size_t MIN_MERGE = 2;
        const auto per_run = std::max<std::size_t>(reader_bytes(), 1);
        auto fan = static_cast<std::size_t>(
            std::max<std::uint64_t>(MIN_FAN_IN, budget_ / per_run));
        if (memory::explicit_hard_cap() != 0)
            while (fan > MIN_MERGE && !admit_runs(fan, out_rows))
                fan = std::max(MIN_MERGE, fan / 2);
        return std::min(fan, runs);
    }

    // The bytes of a merge of `runs` runs while it gives `out_rows` rows.
    std::size_t merge_bytes(std::size_t runs, std::int64_t out_rows) const {
        constexpr std::size_t ROW_PICK_BYTES =
            sizeof(std::int32_t) + 3 * sizeof(std::int64_t);
        constexpr std::size_t VECTOR_GROWTH = 2;
        constexpr std::size_t SEGMENT_BYTES =
            sizeof(dstd::Vector<Series>) + 2 * sizeof(std::int64_t);
        constexpr std::size_t MERGE_ROW_BYTES =
            ROW_PICK_BYTES * VECTOR_GROWTH + SEGMENT_BYTES;
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        // An output row is copied by its segment take while the runs are read,
        // then by the join of the segments and the take in merge order.
        constexpr std::size_t LATE_COPIES = 2;
        const std::size_t row_bytes =
            run_rows_ > 0 ? static_cast<std::size_t>(run_morsel_bytes_) /
                                static_cast<std::size_t>(run_rows_)
                          : 0;
        // One run is read at a time, and it frees its rows and keys first. The
        // late copies start after the last read, beside the rows of every run.
        const std::size_t loaded = reader_bytes();
        std::size_t need = mul_sat(runs > 0 ? runs - 1 : 0, loaded);
        std::size_t late = 0;
        if (runs > 1) {
            const auto rows =
                static_cast<std::size_t>(std::max<std::int64_t>(out_rows, 0));
            need = add_sat(need,
                           mul_sat(rows, add_sat(MERGE_ROW_BYTES, row_bytes)));
            late = mul_sat(rows, mul_sat(row_bytes, LATE_COPIES));
        }
        std::size_t last = add_sat(loaded, late);
        if (max_compressed_ > 0)
            last = std::max(
                last,
                add_sat(max_raw_, spill::decompress_bytes(max_compressed_)));
        return add_sat(need, last);
    }

    // Fan-in and output rows must fit together. The room is a probe only.
    // Each read and each output allocation asks its own room before it grows
    // the heap, so no room stands for bytes already on the heap.
    dstd::Result<memory::Reservation> admit_runs(std::size_t runs,
                                                 std::int64_t out_rows) const {
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        const std::size_t need = merge_bytes(runs, out_rows);
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (room) return room;
        return dstd::Unexpected(
            dstd::Error::from_format<"sort: no memory to merge {} runs ({} "
                                     "bytes)">(dstd::Condition::OutOfMemory,
                                               runs, need));
    }

    // The rows a merge of `runs` runs can give at a time, at most `out_rows`.
    // Fewer rows need less room, so a refusal halves them.
    dstd::Result<std::int64_t> admitted_rows(std::size_t runs,
                                             std::int64_t out_rows) const {
        auto admitted = admit_runs(runs, out_rows);
        while (!admitted && out_rows > 1) {
            out_rows /= 2;
            admitted = admit_runs(runs, out_rows);
        }
        if (!admitted) return admitted.error();
        return out_rows;
    }

    // At most `rows`: those that the open merge of `runs` runs has room for
    // now, as other steps can take memory after the merge was admitted.
    std::int64_t rows_that_fit(std::size_t runs, std::int64_t rows) const {
        if (memory::explicit_hard_cap() == 0) return rows;
        const std::size_t held = dstd::bits::mul_sat(runs, reader_bytes());
        while (rows > 1) {
            const std::size_t all = merge_bytes(runs, rows);
            if (memory::detail::current_pool().try_reserve(all -
                                                           std::min(all, held)))
                break;
            rows /= 2;
        }
        return rows;
    }

    // Merges the first of `ids`, as many as can be open, into run `out_id`.
    // Gives their count.
    coro::CoroTask<dstd::Result<std::size_t>> merge_runs(
        dstd::Vector<int> ids, int out_id, std::int64_t max_rows) {
        {
            // The merged run keeps the morsel size of the runs it replaces when
            // there is room, so the fan-in chosen for the first pass holds for
            // every later one.
            const auto rows = admitted_rows(ids.size(), merge_rows(max_rows));
            if (!rows) co_return rows.error();
            RunMerger merger(keys_, key_idx_, descending_, nulls_last_);
            auto runs = open_runs(ids, /*can_use_spare=*/false);
            if (!runs) co_return runs.error();
            ids.resize(runs->size());
            for (dstd::UniquePtr<Cursor>& run : *runs)
                merger.add_run(std::move(run));
            auto opening = merger.open(max_rows);
            auto opened = co_await std::move(opening);
            if (!opened) co_return opened.error();
            auto writer = spill::Writer::open(dir_->run_path(out_id));
            if (!writer) co_return writer.error();
            spill::Writer w = std::move(*writer);
            for (;;) {
                auto task = merger.next(rows_that_fit(ids.size(), *rows));
                auto m = co_await std::move(task).or_fail();
                if (!m) break;
                run_morsel_bytes_ = std::max<std::uint64_t>(
                    run_morsel_bytes_, spill::columns_bytes(m->columns));
                auto wrote = w.write(m->columns, m->rows);
                if (!wrote) co_return wrote.error();
                record_reader(w, m->columns, m->rows);
            }
            auto closed = close_run(w, out_id);
            if (!closed) co_return closed.error();
        }
        for (int id : ids) dir_->remove_run(dir_->run_path(id));
        co_return ids.size();
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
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
        in_.reset();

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
            const int spilled_runs = run_id;
            dstd::Vector<int> ids(static_cast<std::size_t>(run_id));
            std::iota(ids.begin(), ids.end(), 0);
            // The probe asks the room of a merged run's morsel, so every merge
            // it admits fits. A merge halves its output rows when its room is
            // short.
            const std::int64_t final_rows = std::min(max_rows, spilled_rows_);
            const std::int64_t probe_rows = merge_rows(max_rows);
            // Each round goes over the runs once, from `at` on, and `merged`
            // holds those it is done with.
            dstd::Vector<int> merged;
            std::size_t at = 0;
            for (;;) {
                const std::size_t count = merged.size() + ids.size() - at;
                std::size_t fan_in = merge_fan_in(count, probe_rows);
                if (count <= fan_in) {
                    dstd::Vector<int> last = merged;
                    last.insert(last.end(), ids.begin() + at, ids.end());
                    // An output morsel holds at most the rows the runs hold.
                    const auto out_rows = admitted_rows(
                        count, std::max<std::int64_t>(final_rows, 1));
                    if (!out_rows) co_return out_rows.error();
                    // A sort that has merged no run goes on as it is when it
                    // can open them all. One that merges leaves the spare files
                    // to the steps that read it.
                    auto opened = open_runs(
                        last, /*can_use_spare=*/run_id == spilled_runs);
                    if (!opened) co_return opened.error();
                    if (opened->size() == count) {
                        final_rows_ = *out_rows;
                        runs = std::move(*opened);
                        break;
                    }
                    fan_in = opened->size();
                }
                if (ids.size() - at < 2) {
                    merged.insert(merged.end(), ids.begin() + at, ids.end());
                    ids = std::exchange(merged, {});
                    at = 0;
                }
                // Only the runs that are too many are merged.
                const std::size_t end = std::min(
                    ids.size(), at + std::min(fan_in, count - fan_in + 1));
                dstd::Vector<int> group(ids.begin() + at, ids.begin() + end);
                auto merging = merge_runs(std::move(group), run_id, max_rows);
                const auto taken = co_await std::move(merging);
                if (!taken) co_return taken.error();
                at += *taken;
                merged.push_back(run_id++);
            }
            run_bytes_ = dstd::Vector<std::uint64_t>();
        }
        if (runs.size() == 1) {
            single_ = std::move(runs.front());
        } else {
            merged_runs_ = runs.size();
            merger_.emplace(keys_, key_idx_, descending_, nulls_last_);
            for (dstd::UniquePtr<Cursor>& r : runs)
                merger_->add_run(std::move(r));
            auto opening = merger_->open(max_rows);
            auto opened = co_await std::move(opening);
            if (!opened) co_return opened.error();
        }
        co_return dstd::Result<void>{};
    }

    // The bytes written to each run, by its id.
    dstd::Vector<std::uint64_t> run_bytes_;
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
    // The runs that the final merge reads.
    std::size_t merged_runs_ = 0;
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::String> keys_;
    dstd::Vector<bool> descending_;
    dstd::Vector<bool> nulls_last_;
    std::uint64_t budget_;
    dstd::Vector<int> key_idx_;
    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Optional<RunMerger> merger_;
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
