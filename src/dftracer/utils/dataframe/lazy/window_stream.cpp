// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dataframe/lazy/window_large.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <limits>
#include <numeric>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The order column as doubles, and whether each value is missing (null or NaN,
// which sort last).
void order_values(const Series& col, dstd::Vector<double>& ov,
                  dstd::Vector<char>& miss) {
    NumClass cls = NumClass::Signed;
    if (!num_class(col.type(), cls))
        dstd::fatal("window: a non-numeric order column");
    const NumCells cells = read_cells(col);
    const std::size_t n = cells.bits.size();
    ov.resize(n);
    miss.assign(n, 0);
    for (std::size_t i = 0; i < n; ++i) {
        double v = 0.0;
        switch (cls) {
            case NumClass::Signed:
                v = static_cast<double>(
                    static_cast<std::int64_t>(cells.bits[i]));
                break;
            case NumClass::Unsigned:
                v = static_cast<double>(cells.bits[i]);
                break;
            case NumClass::Float:
                v = dstd::bits_double(cells.bits[i]);
                break;
        }
        ov[i] = v;
        miss[i] = (!cells.ok[i] || v != v) ? 1 : 0;
    }
}

double cell_double(NumClass cls, std::uint64_t bits) {
    return cls == NumClass::Float
               ? dstd::bits_double(bits)
               : (cls == NumClass::Signed
                      ? static_cast<double>(static_cast<std::int64_t>(bits))
                      : static_cast<double>(bits));
}

// Figures per partition for the functions that need the size, the totals or
// the last row of a whole partition before they can answer for its first row.
// They come from the table `add` fills while the window's sort reads its
// input, or, for the figures that depend on the sorted order (the last row, a
// variance shift) and for a window with more partitions than the table holds,
// from one pass over the sorted stream (SortedFigures).
struct PartitionStats {
    struct Col {
        std::int64_t nonnull = 0;
        steps::Extreme min{}, max{};
        steps::FrameSumInt sum{};
        steps::FrameSumF64 fsum{};  // in the window's order only
        double shift = 0.0;
        // A variance over the whole partition, from a second pass in the
        // window's order once `shift` is known.
        std::int64_t wn = 0;
        std::int64_t wapart = 0;  // values unequal to the one before
        double wprev = 0.0;
        double wmean = 0.0;
        double wm2 = 0.0;
        // The same figures over the rows whose order value is present, for a
        // range frame to the partition end (by_order).
        std::int64_t nm_nonnull = 0;
        steps::FrameSumInt nm_sum{};
        steps::FrameSumF64 nm_fsum{};  // in the window's order only
    };
    struct Part {
        std::int64_t rows = 0;
        std::int64_t nm_rows = 0;  // rows with a present order value (by_order)
        dstd::Vector<Col> cols;
        // The float sum of the frame of a row whose order value is missing,
        // one per tail spec.
        dstd::Vector<double> tail_sum;
        dstd::Vector<Series> last;
    };
    // A float sum or mean over a range frame to the partition end: its value
    // column and the preceding bound of its frame.
    struct Tail {
        std::size_t slot;
        double pre;
    };

    dstd::Vector<std::size_t> part_cols;
    dstd::Vector<std::size_t> value_cols;
    dstd::Vector<std::size_t> last_cols;
    std::uint64_t cap_bytes = 0;
    std::uint64_t bytes = 0;
    bool overflow = false;
    bool sorted = false;
    bool whole_var = false;  // a variance over a whole partition: two passes
    bool by_order = false;   // a range frame to the end: split by order value
    std::size_t order_col = 0;
    dstd::Vector<Tail> tail_specs;
    dstd::HashMap<dstd::String, Part> parts;

    const Part* find(dstd::StringView key) const {
        const auto it = parts.find(key);
        return it == parts.end() ? nullptr : &it->second;
    }

    int slot_of(std::size_t column) const {
        for (std::size_t j = 0; j < value_cols.size(); ++j)
            if (value_cols[j] == column) return static_cast<int>(j);
        return -1;
    }

    int last_slot_of(std::size_t column) const {
        for (std::size_t j = 0; j < last_cols.size(); ++j)
            if (last_cols[j] == column) return static_cast<int>(j);
        return -1;
    }

    Part fresh() const {
        Part p;
        p.cols.resize(value_cols.size());
        p.tail_sum.assign(tail_specs.size(), 0.0);
        return p;
    }

    // A figure as it is stored in the spool: the rows, the rows with an order
    // value, the columns' figures and the tail sums, as plain bytes.
    std::size_t figure_bytes() const {
        return 2 * sizeof(std::int64_t) + value_cols.size() * sizeof(Col) +
               tail_specs.size() * sizeof(double);
    }

    dstd::String encode(const Part& p) const {
        dstd::String blob(figure_bytes(), '\0');
        char* at = blob.data();
        std::memcpy(at, &p.rows, sizeof p.rows);
        at += sizeof p.rows;
        std::memcpy(at, &p.nm_rows, sizeof p.nm_rows);
        at += sizeof p.nm_rows;
        if (!value_cols.empty()) {
            std::memcpy(at, p.cols.data(), value_cols.size() * sizeof(Col));
            at += value_cols.size() * sizeof(Col);
        }
        if (!tail_specs.empty())
            std::memcpy(at, p.tail_sum.data(),
                        tail_specs.size() * sizeof(double));
        return blob;
    }

    Part decode(dstd::StringView blob) const {
        if (blob.size() != figure_bytes())
            dstd::fatal("window: a figure of the wrong size");
        Part p = fresh();
        const char* at = blob.data();
        std::memcpy(&p.rows, at, sizeof p.rows);
        at += sizeof p.rows;
        std::memcpy(&p.nm_rows, at, sizeof p.nm_rows);
        at += sizeof p.nm_rows;
        if (!value_cols.empty()) {
            std::memcpy(p.cols.data(), at, value_cols.size() * sizeof(Col));
            at += value_cols.size() * sizeof(Col);
        }
        if (!tail_specs.empty())
            std::memcpy(p.tail_sum.data(), at,
                        tail_specs.size() * sizeof(double));
        return p;
    }

    // The value columns of one morsel read once.
    struct Cells {
        dstd::Vector<NumCells> cells;
        dstd::Vector<NumClass> cls;
        dstd::Vector<char> numeric;
        dstd::Vector<char> omiss;  // the order value is missing (by_order)
    };

    Cells cells_of(const Morsel& m) const {
        const std::size_t nv = value_cols.size();
        Cells c;
        c.cells.resize(nv);
        c.cls.assign(nv, NumClass::Signed);
        c.numeric.assign(nv, 0);
        for (std::size_t j = 0; j < nv; ++j) {
            const Series& col = m.columns[value_cols[j]];
            c.numeric[j] = num_class(col.type(), c.cls[j]) ? 1 : 0;
            if (c.numeric[j]) c.cells[j] = read_cells(col);
        }
        NumClass oc = NumClass::Signed;
        if (by_order && num_class(m.columns[order_col].type(), oc)) {
            dstd::Vector<double> ov;
            order_values(m.columns[order_col], ov, c.omiss);
        }
        return c;
    }

    // Adds row `r` of `m` to `p`. `in_order` says the rows arrive in the
    // order the window reads them, which the shift of a variance depends on.
    void tally(Part& p, const Cells& c, const Morsel& m, std::int64_t r,
               bool in_order) const {
        const std::size_t nv = value_cols.size();
        const auto z = static_cast<std::size_t>(r);
        const bool by_nm = by_order && !(z < c.omiss.size() && c.omiss[z]);
        ++p.rows;
        if (by_nm) ++p.nm_rows;
        for (std::size_t j = 0; j < nv; ++j) {
            const bool ok = c.numeric[j] ? c.cells[j].ok[z] != 0
                                         : !m.columns[value_cols[j]].is_null(r);
            if (!ok) continue;
            Col& col = p.cols[j];
            ++col.nonnull;
            if (by_nm) ++col.nm_nonnull;
            if (!c.numeric[j]) continue;
            const std::uint64_t b = c.cells[j].bits[z];
            double x = 0.0;
            if (c.cls[j] == NumClass::Signed) {
                const auto v = static_cast<std::int64_t>(b);
                col.min.offer_i(v, true);
                col.max.offer_i(v, false);
                col.sum.enter_i(v);
                if (by_nm) col.nm_sum.enter_i(v);
                x = static_cast<double>(v);
            } else if (c.cls[j] == NumClass::Unsigned) {
                col.min.offer_u(b, true);
                col.max.offer_u(b, false);
                col.sum.enter_u(b);
                if (by_nm) col.nm_sum.enter_u(b);
                x = static_cast<double>(b);
            } else {
                x = dstd::bits_double(b);
            }
            if (in_order) {
                col.shift += (x - col.shift) / static_cast<double>(col.nonnull);
                col.fsum.enter(x);
                if (by_nm) col.nm_fsum.enter(x);
            }
        }
    }

    dstd::Result<void> add(const Morsel& m) {
        if (overflow) return {};
        const dstd::Vector<Series> pk = key_columns(m.columns, part_cols);
        const std::size_t nv = value_cols.size();
        const Cells cells = cells_of(m);
        KeyRefusal refusal;
        for (std::int64_t r = 0; r < m.rows; ++r) {
            dstd::String key = row_key(pk, r, refusal);
            auto it = parts.find(key);
            if (it == parts.end()) {
                bytes += key.size() + sizeof(Part) + nv * sizeof(Col) + 64;
                if (bytes > cap_bytes) {
                    overflow = true;
                    parts.clear();
                    if (refusal.refused()) return refusal.error();
                    return {};
                }
                it = parts.emplace(std::move(key), fresh()).first;
            }
            tally(it->second, cells, m, r, false);
        }
        if (refusal.refused()) return refusal.error();
        return {};
    }
};

// Passes morsels through and tallies them into PartitionStats.
// Writes the figures of partitions, in their order, to a spool FIGURE_ROWS at a
// time; decode_figures reads them back.
class FigureWriter {
   public:
    static constexpr std::size_t FIGURE_ROWS = 4096;

    FigureWriter(const PartitionStats& st, std::uint64_t memory)
        : st_(st),
          spool_(dstd::make_unique<spill::Spool>(memory)),
          lasts_(st.last_cols.size()) {}

    dstd::Result<void> add(const PartitionStats::Part& p,
                           dstd::Span<const Series> last) {
        blobs_.push_back(st_.encode(p));
        for (std::size_t j = 0; j < lasts_.size(); ++j)
            lasts_[j].push_back(last[j].share());
        if (blobs_.size() >= FIGURE_ROWS) return flush();
        return {};
    }

    dstd::Result<dstd::UniquePtr<spill::Spool>> finish() {
        auto flushed = flush();
        if (!flushed) return flushed.error();
        return std::move(spool_);
    }

   private:
    dstd::Result<void> flush() {
        if (blobs_.empty()) return {};
        dstd::Vector<Series> cols;
        cols.push_back(Series::strings(blobs_));
        for (dstd::Vector<Series>& l : lasts_) {
            auto joined = concat_columns(column_ptrs(l));
            if (!joined) return joined.error();
            cols.push_back(joined->materialize());
            l.clear();
        }
        auto added = spool_->add(std::move(cols),
                                 static_cast<std::int64_t>(blobs_.size()));
        blobs_.clear();
        return added;
    }

    const PartitionStats& st_;
    dstd::UniquePtr<spill::Spool> spool_;
    dstd::Vector<dstd::String> blobs_;
    dstd::Vector<dstd::Vector<Series>> lasts_;
};

class StatsCursor : public Cursor {
   public:
    StatsCursor(dstd::UniquePtr<Cursor> in,
                dstd::SharedPtr<PartitionStats> stats)
        : in_(std::move(in)), stats_(std::move(stats)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (m) {
            auto added = stats_->add(*m);
            if (!added) co_return added.error();
        }
        co_return MorselResult(std::move(m));
    }

    coro::CoroTask<bool> narrow(const Expr&) override { co_return false; }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::SharedPtr<PartitionStats> stats_;
};

// Each suffix block comes from one body piece and can split further.
class AppendCursor : public Cursor {
   public:
    AppendCursor(dstd::UniquePtr<Cursor> rows, dstd::UniquePtr<Cursor> extra)
        : rows_(std::move(rows)), extra_(std::move(extra)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!body_) {
            auto task = rows_->next(max_rows);
            body_ = co_await std::move(task).or_fail();
            pos_ = 0;
        }
        auto extra_task = extra_->next(max_rows);
        auto e = co_await std::move(extra_task).or_fail();
        if (!body_ && !e) co_return MorselResult(dstd::nullopt);
        if (!body_ || !e || e->rows > body_->rows - pos_)
            dstd::fatal("window: the suffix columns miss the rows");
        Morsel out;
        if (e->rows == body_->rows) {
            out = std::move(*body_);
            body_.reset();
        } else {
            auto part = try_slice_morsel(*body_, pos_, e->rows);
            if (!part) co_return part.error();
            out = std::move(*part);
            pos_ += e->rows;
            if (pos_ == body_->rows) body_.reset();
        }
        for (Series& c : e->columns) out.columns.push_back(std::move(c));
        co_return MorselResult(std::move(out));
    }

   private:
    dstd::UniquePtr<Cursor> rows_;
    dstd::UniquePtr<Cursor> extra_;
    dstd::Optional<Morsel> body_;
    std::int64_t pos_ = 0;
};

dstd::Vector<WindowSpecInfo> window_specs(const OwnedFrameOpArgs& args,
                                          dstd::Span<const dstd::String> sch) {
    dstd::Vector<dstd::Vector<const char*>> cstrs;
    dstd::Vector<dstd::Vector<dftu_window_spec>> wins;
    dstd::Vector<dstd::Vector<dftu_group_agg>> aggs;
    const dftu_op_arg bag = args.bind(cstrs, wins, aggs);
    const auto& list = bag.args[3].winlist;
    const auto index_of = [&](dstd::StringView name) {
        const auto it = std::find(sch.begin(), sch.end(), name);
        return it == sch.end() ? -1 : static_cast<int>(it - sch.begin());
    };
    dstd::Vector<WindowSpecInfo> out;
    for (std::int32_t k = 0; k < list.n; ++k) {
        const dftu_window_spec& w = list.items[k];
        WindowSpecInfo i;
        i.func = w.func;
        i.out = w.out ? w.out : "";
        i.value = w.value ? index_of(w.value) : -1;
        if (is_offset_func(static_cast<WindowFunc>(w.func)))
            i.offset = w.param.offset;
        switch (w.func) {
            case DFTU_WINDOW_LAG:
                i.before = w.param.offset;
                i.unbounded = w.param.offset < 0;
                break;
            case DFTU_WINDOW_LEAD:
                i.after = w.param.offset;
                i.unbounded = w.param.offset < 0;
                break;
            case DFTU_WINDOW_RATE:
                i.time = w.param.rate.time ? index_of(w.param.rate.time) : -1;
                i.before = 1;
                break;
            case DFTU_WINDOW_DELTA:
                i.before = 1;
                break;
            case DFTU_WINDOW_NTILE:
                i.buckets = w.param.offset;
                break;
            case DFTU_WINDOW_NTH_VALUE:
                i.nth = w.param.offset;
                break;
            case DFTU_WINDOW_SESSIONIZE:
                i.time =
                    w.param.session.time ? index_of(w.param.session.time) : -1;
                i.end =
                    w.param.session.end ? index_of(w.param.session.end) : -1;
                i.gap = w.param.session.gap;
                i.span = w.param.session.span;
                i.unbounded = i.time < 0 || !(i.gap >= 0.0) || !(i.span >= 0.0);
                break;
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MEAN:
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN:
            case DFTU_WINDOW_FRAME_COLLECT: {
                const auto& f = w.param.frame;
                const bool up = f.preceding == DFTU_WINDOW_UNBOUNDED;
                const bool uf = f.following == DFTU_WINDOW_UNBOUNDED;
                i.min_count = f.min_count;
                i.from_start = up;
                i.to_last = uf;
                i.by_value = f.mode == DFTU_WINDOW_FRAME_RANGE;
                i.preceding = f.preceding;
                i.following = f.following;
                if (w.func == DFTU_WINDOW_FRAME_ARG_MAX ||
                    w.func == DFTU_WINDOW_FRAME_ARG_MIN)
                    i.by = f.by ? index_of(f.by) : -1;
                i.q = f.q;
                if ((f.preceding < 0 && !up) || (f.following < 0 && !uf) ||
                    f.min_count < 0) {
                    i.unbounded = true;
                } else if (up && uf && i.by_value) {
                    // The rows with an order value and those without are two
                    // frames.
                    i.unbounded = true;
                } else if (up && uf) {
                    i.whole = true;
                } else if (uf) {
                    // A frame to the partition end starts from the
                    // partition's figures and only drops rows behind it.
                    if (f.mode == DFTU_WINDOW_FRAME_RANGE) {
                        if (w.func == DFTU_WINDOW_FRAME_COUNT ||
                            w.func == DFTU_WINDOW_FRAME_SUM ||
                            w.func == DFTU_WINDOW_FRAME_MEAN) {
                            i.to_end = true;
                            i.range = true;
                            i.pre = static_cast<double>(f.preceding);
                        } else {
                            i.unbounded = true;
                        }
                    } else {
                        i.to_end = true;
                        i.before = f.preceding;
                    }
                } else {
                    i.start = up;
                    if (f.mode == DFTU_WINDOW_FRAME_RANGE) {
                        i.range = true;
                        i.pre = up ? 0.0 : static_cast<double>(f.preceding);
                        i.fol = static_cast<double>(f.following);
                    } else {
                        i.before = up ? 0 : f.preceding;
                        i.after = f.following;
                    }
                }
                break;
            }
            default:
                break;
        }
        out.push_back(std::move(i));
    }
    return out;
}

// Whether a window needs the figures of PartitionStats, and for which columns.
bool window_needs_stats(dstd::Vector<WindowSpecInfo>& specs, PartitionStats& st,
                        dstd::Span<const dstd::String> sch,
                        dstd::Span<const Field> fields) {
    bool need = false;
    // A column the plan does not type may be float.
    const auto maybe_float = [&](int column) {
        const dstd::String& name = sch[static_cast<std::size_t>(column)];
        for (const Field& f : fields)
            if (f.name == name)
                return f.type.id == TypeId::Unknown ||
                       f.type.id == TypeId::Float64 ||
                       f.type.id == TypeId::Float32 ||
                       f.type.id == TypeId::Float16;
        return true;
    };
    const auto add = [](dstd::Vector<std::size_t>& cols, int column) {
        const auto c = static_cast<std::size_t>(column);
        if (std::find(cols.begin(), cols.end(), c) == cols.end())
            cols.push_back(c);
    };
    for (WindowSpecInfo& w : specs) {
        switch (w.func) {
            case DFTU_WINDOW_NTILE:
            case DFTU_WINDOW_PERCENT_RANK:
            case DFTU_WINDOW_CUME_DIST:
                need = true;
                break;
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MEAN:
                if (w.to_end && w.value < 0) need = true;
                if (w.to_end && w.range) st.by_order = true;
                if ((w.whole || w.to_end) && w.value >= 0) {
                    need = true;
                    add(st.value_cols, w.value);
                    // A float sum and a mean add in the window's order, and a
                    // min or max to the end reads the sorted spool backwards.
                    const bool in_order = w.func == DFTU_WINDOW_FRAME_MEAN ||
                                          (w.func == DFTU_WINDOW_FRAME_SUM &&
                                           maybe_float(w.value));
                    if (in_order ||
                        (w.to_end && (w.func == DFTU_WINDOW_FRAME_MIN ||
                                      w.func == DFTU_WINDOW_FRAME_MAX)))
                        st.sorted = true;
                    if (in_order && w.to_end && w.range) {
                        w.tail = static_cast<int>(st.tail_specs.size());
                        st.tail_specs.push_back(
                            {static_cast<std::size_t>(st.slot_of(w.value)),
                             w.pre});
                    }
                }
                break;
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
                if (!w.unbounded && w.value >= 0) {
                    need = true;
                    st.sorted = true;
                    st.whole_var = st.whole_var || w.whole || w.to_end;
                    add(st.value_cols, w.value);
                }
                break;
            case DFTU_WINDOW_LAST_VALUE:
                if (w.value >= 0) {
                    need = true;
                    st.sorted = true;
                    add(st.last_cols, w.value);
                }
                break;
            default:
                break;
        }
    }
    return need;
}

// Runs the window over a stream sorted by (partition, order), a chunk of about
// `chunk_bytes` at a time. When every function can continue across a cut, a
// chunk may end inside a partition and the next one is given what the
// functions need from the rows before it, so memory is a chunk and its
// result, whatever the size of a partition:
//   running functions (sum, product, min, max, forward fill) get a seed row
//   that holds their value so far (set_aside); counts and ranks are shifted by
//   the rows already emitted; lag, lead, delta, rate and the frames that are a
//   function of their rows alone (min, max, count, integer sums, quantiles,
//   distinct counts, arg min and max), over a bounded number of rows or a
//   bounded range of the order value, get the rows around the cut as context,
//   and a chunk holds back the rows that still lack their following context.
// Some functions are answered here and not by the kernel: ntile, percent_rank,
// cume_dist, the frames over a whole partition, last_value and the shift of a
// variance from figures per partition; sessionize, first and nth value, the
// frames from the partition start, the float sums and means of a frame, and
// variance, from state carried across the cut (the kernel adds and subtracts as
// the frame slides, so only the same sequence of operations gives the same
// bits). The figures come from the table the sort fills while it reads its
// input, or, when they depend on the sorted order or the table overflowed, from
// one pass over the sorted stream that spools it (sort_pass).
// A frame that ends at the partition end starts from those figures and drops
// the rows behind it. What the figures cannot say comes from more passes over
// the spool: replay_pass (a variance state, and the sum of the frame of the
// rows whose order value is missing, which must follow the kernel's float
// steps), and suffix_pass, which reads the spool backwards and writes, in the
// morsels of the rows, the extreme (min and max) or the count of unequal runs
// (variance) of the rows from each row on; a chunk carries those columns.
// Any other function (a quantile, a distinct count, arg min or max or a collect
// from the partition start or to the partition end, a min or max over a range
// to the partition end, a variance over a range, a float sum over a range from
// the partition start, running functions that share a column or that mix with
// ranks or look-around) needs its whole partition, so a chunk then ends at a
// partition boundary. A partition larger than a chunk is answered from disk
// (SpilledPartition), or held whole when one of its functions cannot be.
// The window kernel is the same in every case: the chunk's rows leave in the
// kernel's own (partition, order) order, which the sort has already given.
class WindowStreamCursor : public EndingCursor {
   public:
    WindowStreamCursor(dstd::UniquePtr<Cursor> sorted,
                       dstd::Vector<dstd::String> sch,
                       dstd::Vector<std::size_t> part,
                       dstd::Vector<std::size_t> order,
                       dstd::Vector<WindowSpecInfo> specs, dstd::String name,
                       OpDesc op, dstd::SharedPtr<const OwnedFrameOpArgs> args,
                       dstd::SharedPtr<PartitionStats> stats,
                       std::uint64_t budget)
        : in_(std::move(sorted)),
          sch_(std::move(sch)),
          part_(std::move(part)),
          order_(std::move(order)),
          name_(std::move(name)),
          op_(std::move(op)),
          args_(std::move(args)),
          stats_(std::move(stats)),
          budget_(budget),
          chunk_bytes_(budget / share::CHUNK),
          can_spill_(has_cap(budget) && std::all_of(specs.begin(), specs.end(),
                                                    answers_from_disk)) {
        for (WindowSpecInfo& w : specs) {
            SpecState s;
            s.info = std::move(w);
            s.info.result = specs_.size();
            specs_.push_back(std::move(s));
        }
    }

    std::uint64_t resident_bytes() const override {
        return gov_.reserved() + (large_ ? large_->resident_bytes() : 0);
    }

    // Plans for rows of the types of `head` and says whether chunks can cut
    // inside a partition. The rows are on disk already, so none go there.
    bool cuts(dstd::Span<const Series> head) {
        can_spill_ = false;
        plan(head, 1);
        planned_ = true;
        return mode_ != Carry::Aligned;
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (std::exchange(output_reserved_, false))
            gov_.gave_out(held_bytes_, partition_bytes());
        while (true) {
            if (large_) {
                auto reading = large_->next(max_rows);
                auto m = co_await std::move(reading).or_fail();
                if (m) co_return MorselResult(std::move(m));
                large_.reset();
            }
            while (!eof_ && !pressed_ &&
                   (held_rows_ <= after_ || held_bytes_ < chunk_bytes_ ||
                    held_bytes_ < grow_to_ || need_more_)) {
                need_more_ = false;
                auto task = in_->next(max_rows);
                auto m = co_await std::move(task).or_fail();
                if (!m) {
                    end_input();
                    break;
                }
                if (!planned_) {
                    plan(m->columns, m->rows);
                    planned_ = true;
                    if (mode_ == Carry::Aligned)
                        DFTRACER_UTILS_LOG_DEBUG(
                            "window: whole partitions, because of {}", why_);
                    else
                        DFTRACER_UTILS_LOG_DEBUG(
                            "window: chunks cut inside partitions ({})",
                            mode_ == Carry::Seed ? "seed row" : "context rows");
                    if (mode_ != Carry::Aligned && seq_) {
                        auto sorting = sort_pass(std::move(*m), max_rows);
                        auto sorted = co_await std::move(sorting);
                        if (!sorted) co_return sorted.error();
                        continue;
                    }
                }
                held_bytes_ += spill::columns_bytes(m->columns);
                held_rows_ += m->rows;
                held_.push_back(std::move(*m));
                auto governed = govern();
                if (!governed) co_return governed.error();
            }
            if (held_rows_ == 0) co_return MorselResult(dstd::nullopt);

            const std::size_t ncols = sch_.size();
            const std::size_t wide = ncols + suffix_.size();
            dstd::Vector<Series> cols;
            cols.reserve(wide);
            for (std::size_t c = 0; c < wide; ++c) {
                dstd::Vector<Series> parts;
                for (const Morsel& m : held_)
                    parts.push_back(m.columns[c].share());
                if (parts.size() == 1) {
                    cols.push_back(parts[0].materialize());
                } else {
                    auto joined = concat_columns(column_ptrs(parts));
                    if (!joined) co_return joined.error();
                    cols.push_back(joined->materialize());
                }
            }
            held_.clear();
            const std::int64_t n = held_rows_;
            const dstd::Vector<Series> pk = key_columns(cols, part_);
            KeyRefusal refusal;
            const auto key = [&](std::int64_t i) {
                return row_key(pk, i, refusal);
            };

            const std::int64_t emit = emit_count(cols, n, key, refusal);
            if (refusal.refused()) co_return refusal.error();
            const bool pressed = std::exchange(pressed_, false);
            // Rows of this partition that left before cannot be read again.
            if (emit <= 0 && can_spill_ &&
                held_bytes_ >=
                    std::max(pressed ? 0 : chunk_bytes_, LARGE_PARTITION_MIN) &&
                (e_ == 0 || key(0) != last_key_) && key(0) == key(n - 1)) {
                Morsel rows;
                rows.rows = n;
                rows.columns = std::move(cols);
                auto spilling =
                    spill_partition(std::move(rows), key(0), max_rows);
                co_await std::move(spilling).or_fail();
                continue;
            }
            if (emit <= 0) {
                // One partition (or tie group) spans everything held: read as
                // much again before looking for its end, so the rows are
                // concatenated O(log) times and not once per morsel.
                Morsel all;
                all.rows = n;
                all.columns = std::move(cols);
                held_.push_back(std::move(all));
                grow_to_ = held_bytes_ * 2;
                need_more_ = true;
                continue;
            }
            grow_to_ = 0;

            const std::int64_t ctx_n = ctx_rows_;
            const std::int64_t take_n = mode_ == Carry::Aligned ? emit : n;
            dstd::Vector<Series> fcols;
            fcols.reserve(ncols);
            for (std::size_t c = 0; c < ncols + aside_.size(); ++c) {
                const Series& from = cols[c < ncols ? c : aside_[c - ncols]];
                Series body = from.share();
                if (take_n < n) {
                    dstd::Vector<std::int64_t> head(
                        static_cast<std::size_t>(take_n));
                    std::iota(head.begin(), head.end(), std::int64_t{0});
                    body = from.take(head).materialize();
                }
                if (ctx_n > 0) {
                    const Series* const pair[] = {&ctx_[c], &body};
                    auto joined = concat_columns(pair);
                    if (!joined) co_return joined.error();
                    fcols.push_back(joined->materialize());
                } else {
                    fcols.push_back(std::move(body));
                }
            }
            if (seq_) {
                auto fetching = fetch_figures(emit, key);
                auto fetched = co_await std::move(fetching);
                if (!fetched) co_return fetched.error();
                if (refusal.refused()) co_return refusal.error();
            }
            if (!aside_.empty() && !kernel_args_) {
                auto set = set_aside();
                if (!set) co_return set.error();
            }
            DataFrame frame;
            frame.names = kernel_names_;
            for (const Series& c : fcols) frame.columns.push_back(c.share());
            auto running =
                run_frame_op(op_.get(), kernel_args_ ? *kernel_args_ : *args_,
                             std::move(frame), name_, sch_);
            DataFrame out = co_await std::move(running).or_fail();
            DataFrame res = out.slice(ctx_n, emit);
            if (!aside_.empty()) {
                const std::size_t at = ncols - (has_rest(sch_) ? 1 : 0);
                const auto drop = [&](auto& list) {
                    const auto first =
                        list.begin() + static_cast<std::ptrdiff_t>(at);
                    list.erase(first, first + static_cast<std::ptrdiff_t>(
                                                  aside_.size()));
                };
                drop(res.names);
                drop(res.columns);
            }
            for (Series& c : res.columns) c = c.materialize();

            if (mode_ != Carry::Aligned) {
                auto carried = carry(cols, fcols, res, key, refusal, n, emit);
                if (!carried) co_return carried.error();
                if (refusal.refused()) co_return refusal.error();
            }

            held_rows_ = n - emit;
            held_bytes_ = 0;
            if (n > emit) {
                dstd::Vector<std::int64_t> tail(
                    static_cast<std::size_t>(n - emit));
                std::iota(tail.begin(), tail.end(), emit);
                Morsel rest;
                rest.rows = n - emit;
                for (std::size_t c = 0; c < wide; ++c)
                    rest.columns.push_back(cols[c].take(tail).materialize());
                held_bytes_ = spill::columns_bytes(rest.columns);
                held_.push_back(std::move(rest));
            }
            // The caller holds the rows of the output until it asks for more,
            // so they stay reserved unless another holder waits for them.
            if (mode_ == Carry::Aligned && has_cap(budget_)) {
                if (pressed)
                    gov_.gave_out(held_bytes_, partition_bytes());
                else
                    gov_.settle(partition_bytes());
                output_reserved_ = !pressed;
            }
            out_names_ = dstd::to_strings(res.names);
            co_return MorselResult(morsel_of(std::move(res)));
        }
    }

    void close() override {
        large_.reset();
        in_.reset();
        figures_reader_.reset();
        figures_.reset();
        body_.reset();
        suffix_spool_.reset();
        stats_.reset();
        specs_ = dstd::Vector<SpecState>();
        figs_buf_ = dstd::Deque<PartitionStats::Part>();
        seq_parts_ = dstd::Vector<PartitionStats::Part>();
        carry_part_ = PartitionStats::Part();
        held_ = dstd::Vector<Morsel>();
        ctx_ = dstd::Vector<Series>();
        gov_.spilled(0);
    }

   private:
    enum class Carry { Aligned, Seed, Halo };
    enum class Acc { None, Seed, PostAdd };
    enum class Kind {
        Kernel,
        Count,
        Rank,
        Dense,
        Percent,
        Cume,
        Ntile,
        Whole,
        Session,
        Frame,
        Pick,
        Last,
        Extreme
    };

    struct SpecState {
        WindowSpecInfo info;
        Acc acc = Acc::None;
        Kind kind = Kind::Kernel;
        int slot = -1;  // the column's slot in PartitionStats
        std::int64_t last_i = 0;
        std::uint64_t last_u = 0;
        // percent_rank
        std::int64_t rank_pos = 0;
        std::int64_t rank_last = 1;
        // sessionize
        SessionSteps session;
        // frames answered from state
        struct Cell {
            double v = 0.0;
            double ov = 0.0;
            std::uint64_t bits = 0;
            bool present = false;
            bool miss = false;
            bool next_diff = false;
        };
        dstd::Deque<Cell> win;
        std::int64_t win_lo = 0;
        std::int64_t win_hi = -1;
        std::int64_t win_count = 0;
        std::int64_t first_missing = -1;
        steps::FrameSumF64 win_sum;
        steps::FrameSumInt win_isum;
        double shift = 0.0;
        double mean = 0.0;
        double m2 = 0.0;
        double prev_v = 0.0;
        std::int64_t apart = 0;
        std::int64_t last_pos = -1;
        bool has_best = false;
        std::uint64_t best = 0;
        // first_value and nth_value: the row carried across the cut
        Series pick;
        bool have_pick = false;
        // EXTREME: the best value so far of the partition, and its rows.
        Series ext;
        bool have_ext = false;
        std::int64_t ext_count = 0;
        // A frame to the partition end that reads a column of suffix_pass:
        // its place among the columns of a chunk, and for a min or max the
        // suffix extremes of the rows behind the cut (a null row first).
        std::size_t ext_at = 0;
        Series hist;
        bool have_hist = false;
    };

    // A column suffix_pass adds to the sorted rows, for a frame to the
    // partition end: the number of runs of unequal values among the rows from
    // each row on (a variance), or the extreme of the values from each row on.
    struct Suffix {
        int value;
        bool apart;
        bool smallest;
    };

    static bool narrow_int(TypeId t) {
        return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
               t == TypeId::Uint8 || t == TypeId::Uint16 || t == TypeId::Uint32;
    }
    static bool any_int(TypeId t) {
        return narrow_int(t) || t == TypeId::Int64 || t == TypeId::Uint64;
    }

    // What the functions of the spec list ask of a cut.
    struct Needs {
        bool acc = false, halo = false, rank = false, rows = false;
        bool need_stats = false, need_sorted = false, range = false;
        bool tie = false;
        bool order = false;  // reads the order value without a context range
        std::int64_t before = 0, after = 0;
        std::int64_t cells = 0;  // rows behind a row that its state keeps
        double rpre = 0.0, rfol = 0.0;
        dstd::Vector<int> acc_cols;
    };

    // The rows or the range of the order value a frame reads around a row.
    static void frame_reach(const WindowSpecInfo& w, Needs& n) {
        if (w.range) {
            n.range = true;
            n.rpre = std::max(n.rpre, w.pre);
            n.rfol = std::max(n.rfol, w.fol);
        } else {
            n.rows = true;
            n.before = std::max(n.before, w.before);
            n.after = std::max(n.after, w.after);
        }
    }

    // A frame this cursor answers from state carried across the cut. Only the
    // rows ahead of a row are read, so the chunk holds those back. A frame
    // from the partition start never drops the rows behind it, so it keeps
    // none, and a range frame that starts there would have to drop them all at
    // the first null order value, in float order: that stays whole.
    static bool frame_native(const WindowSpecInfo& w, Needs& n, bool exact) {
        if (w.start && w.range && !exact) return false;
        if (w.range) {
            n.range = true;
            n.rfol = std::max(n.rfol, w.fol);
        } else {
            n.after = std::max(n.after, w.after);
            n.cells = std::max(n.cells, w.before);
        }
        return true;
    }

    // Whether one function can stream across a cut, and what it needs. Sets
    // `why_` to the reason it cannot.
    bool classify(SpecState& s, dstd::Span<const Series> cols, Needs& n) {
        const WindowSpecInfo& w = s.info;
        why_ =
            dstd::fmt<"function {} of '{}'">(static_cast<int>(w.func), w.out);
        const TypeId vt = w.value >= 0
                              ? cols[static_cast<std::size_t>(w.value)].type()
                              : TypeId::Unknown;
        NumClass cls = NumClass::Signed;
        const bool numeric = w.value >= 0 && num_class(vt, cls);
        if (w.unbounded) return false;
        switch (w.func) {
            case DFTU_WINDOW_ROW_NUMBER:
            case DFTU_WINDOW_RUNNING_COUNT:
                s.kind = Kind::Count;
                break;
            case DFTU_WINDOW_RANK:
                s.kind = Kind::Rank;
                n.rank = true;
                n.before = std::max<std::int64_t>(n.before, 1);
                break;
            case DFTU_WINDOW_DENSE_RANK:
                s.kind = Kind::Dense;
                n.rank = true;
                n.before = std::max<std::int64_t>(n.before, 1);
                break;
            case DFTU_WINDOW_PERCENT_RANK:
                s.kind = Kind::Percent;
                n.need_stats = true;
                n.tie = true;
                break;
            case DFTU_WINDOW_CUME_DIST:
                s.kind = Kind::Cume;
                n.need_stats = true;
                n.tie = true;
                tie_cut_ = true;
                break;
            case DFTU_WINDOW_NTILE:
                s.kind = Kind::Ntile;
                n.need_stats = true;
                break;
            case DFTU_WINDOW_SESSIONIZE: {
                NumClass tc = NumClass::Signed;
                if (!num_class(cols[static_cast<std::size_t>(w.time)].type(),
                               tc))
                    return false;
                if (w.end >= 0 &&
                    !num_class(cols[static_cast<std::size_t>(w.end)].type(),
                               tc))
                    return false;
                s.kind = Kind::Session;
                break;
            }
            case DFTU_WINDOW_RUNNING_SUM:
                if (vt == TypeId::Int64 || vt == TypeId::Uint64 ||
                    vt == TypeId::Float64)
                    s.acc = Acc::Seed;
                else if (narrow_int(vt))
                    s.acc = Acc::PostAdd;
                else
                    return false;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_RUNNING_PROD:
                if (vt != TypeId::Float64 && vt != TypeId::Int64 &&
                    vt != TypeId::Uint64)
                    return false;
                s.acc = Acc::Seed;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_RUNNING_MIN:
            case DFTU_WINDOW_RUNNING_MAX:
            case DFTU_WINDOW_FILL_FORWARD:
                s.acc = Acc::Seed;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_LAG:
            case DFTU_WINDOW_LEAD:
            case DFTU_WINDOW_DELTA:
            case DFTU_WINDOW_RATE:
                n.halo = true;
                n.rows = true;
                n.before = std::max(n.before, w.before);
                n.after = std::max(n.after, w.after);
                break;
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MEAN: {
                const bool is_count = w.func == DFTU_WINDOW_FRAME_COUNT;
                const bool is_sum = w.func == DFTU_WINDOW_FRAME_SUM;
                const bool is_mean = w.func == DFTU_WINDOW_FRAME_MEAN;
                if (w.to_end) {
                    if (!is_count && !is_sum && !is_mean) {
                        // The best of the rows still ahead of the frame's
                        // first row: the sorted spool read backwards gives it
                        // for every row (suffix_pass).
                        if (w.range || w.value < 0 ||
                            !ColumnReader::supports(vt) || !stats_ ||
                            !stats_->sorted)
                            return false;
                    } else if (!is_count && !numeric) {
                        return false;
                    } else if (is_mean || (is_sum && cls == NumClass::Float)) {
                        if (!stats_ || !stats_->sorted) return false;
                        // The float sum of the rows with a missing order
                        // value comes from replay_pass.
                        if (w.range && w.tail < 0) return false;
                        n.need_sorted = true;
                    }
                    if (!is_count && !is_sum && !is_mean) n.need_sorted = true;
                    if (w.range) n.order = true;
                    n.cells = std::max(n.cells, w.before);
                    n.need_stats = true;
                    s.kind = Kind::Frame;
                    break;
                }
                if (w.whole) {
                    const bool in_order = is_mean || (is_sum && numeric &&
                                                      cls == NumClass::Float);
                    if (in_order) {
                        if (!numeric || !stats_ || !stats_->sorted)
                            return false;
                        n.need_sorted = true;
                    } else if (!is_count &&
                               (!numeric || cls == NumClass::Float)) {
                        return false;
                    }
                    s.kind = Kind::Whole;
                    n.need_stats = true;
                    break;
                }
                const bool floating = numeric && cls == NumClass::Float;
                const bool exact = !is_mean && !(is_sum && floating);
                if (!exact) {
                    if (!numeric) return false;
                } else if (w.start) {
                    if (is_sum ? !any_int(vt) : (!is_count && !numeric)) {
                        // A text min or max up to the row, or to a few rows
                        // after it, carries its best value across the cut.
                        if (is_sum || w.range || w.value < 0 ||
                            !ColumnReader::supports(vt))
                            return false;
                        n.after = std::max(n.after, w.after);
                        s.kind = Kind::Extreme;
                        break;
                    }
                } else {
                    if (is_sum && !any_int(vt)) return false;
                    n.halo = true;
                    frame_reach(w, n);
                    break;
                }
                if (!frame_native(w, n, exact)) return false;
                s.kind = Kind::Frame;
                break;
            }
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
                if (w.whole) {
                    if (!numeric || !stats_ || !stats_->whole_var) return false;
                    s.kind = Kind::Whole;
                    n.need_stats = true;
                    n.need_sorted = true;
                    break;
                }
                if (!numeric) return false;
                if (w.to_end) {
                    // Starts from the whole partition's Welford state and
                    // leaves rows behind it; whether the rows left are all
                    // equal comes from suffix_pass.
                    if (!stats_ || !stats_->whole_var) return false;
                    n.cells = std::max(n.cells, w.before);
                    n.need_stats = true;
                } else if (!frame_native(w, n, false)) {
                    return false;
                }
                s.kind = Kind::Frame;
                n.need_sorted = true;
                break;
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN:
            case DFTU_WINDOW_FRAME_COLLECT:
                if (w.whole || w.start || w.to_end) return false;
                n.halo = true;
                frame_reach(w, n);
                break;
            case DFTU_WINDOW_FIRST_VALUE:
            case DFTU_WINDOW_NTH_VALUE:
                if (w.value < 0) return false;
                s.kind = Kind::Pick;
                if (w.func == DFTU_WINDOW_NTH_VALUE && w.nth > 1)
                    n.after = std::max(n.after, w.nth - 1);
                break;
            case DFTU_WINDOW_LAST_VALUE:
                if (w.value < 0) return false;
                s.kind = Kind::Last;
                n.need_sorted = true;
                break;
            default:
                return false;
        }
        return true;
    }

    // Moves the held rows, all of the partition `part_key`, and the rest of
    // that partition to disk and answers it from there. The rows read past
    // its end stay held.
    coro::CoroTask<dstd::Result<void>> spill_partition(Morsel rows,
                                                       dstd::String part_key,
                                                       std::int64_t max_rows) {
        const auto own = static_cast<std::ptrdiff_t>(sch_.size());
        dstd::Vector<WindowSpecInfo> infos;
        for (const SpecState& s : specs_) infos.push_back(s.info);
        auto large = make_in_pool(gov_.run(), [&] {
            return make_spilled_partition(sch_, order_, std::move(infos), name_,
                                          op_, args_, budget_);
        });
        rows.columns.erase(rows.columns.begin() + own, rows.columns.end());
        auto added = large->add(rows);
        if (!added) co_return added;
        rows = Morsel{};
        held_rows_ = 0;
        held_bytes_ = 0;
        gov_.spilled(0);
        while (!eof_ && held_rows_ == 0) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                end_input();
                break;
            }
            const dstd::Vector<Series> pk = key_columns(m->columns, part_);
            KeyRefusal refusal;
            std::int64_t same = 0, other = m->rows;
            while (same < other) {
                const std::int64_t mid = same + (other - same) / 2;
                if (row_key(pk, mid, refusal) == part_key)
                    same = mid + 1;
                else
                    other = mid;
            }
            if (refusal.refused()) co_return refusal.error();
            if (same < m->rows) {
                auto rest = try_slice_morsel(*m, same, m->rows - same);
                if (!rest) co_return rest.error();
                held_rows_ = rest->rows;
                held_bytes_ = spill::columns_bytes(rest->columns);
                held_.push_back(std::move(*rest));
            }
            if (same == 0) continue;
            auto mine = try_slice_morsel(*m, 0, same);
            if (!mine) co_return mine.error();
            mine->columns.erase(mine->columns.begin() + own,
                                mine->columns.end());
            added = large->add(*mine);
            if (!added) co_return added;
        }
        if (seq_) {
            auto reading = read_figures(1);
            co_await std::move(reading).or_fail();
            figs_buf_.pop_front();
        }
        ctx_.clear();
        ctx_rows_ = 0;
        e_ = 0;
        grow_to_ = 0;
        auto answering = large->answer();
        co_await std::move(answering).or_fail();
        out_names_ = large->out_names();
        large_ = std::move(large);
        co_return dstd::Result<void>{};
    }

    // Whether the rows a chunk keeps around a cut would fill a chunk.
    bool keeps_too_much(const Needs& n, dstd::Span<const Series> cols,
                        std::int64_t rows) const {
        const double row = static_cast<double>(spill::columns_bytes(cols)) /
                           static_cast<double>(std::max<std::int64_t>(rows, 1));
        const double kept =
            (static_cast<double>(n.before) + static_cast<double>(n.after)) *
                row +
            static_cast<double>(n.cells) *
                static_cast<double>(sizeof(SpecState::Cell));
        return kept >
               static_cast<double>(std::max(chunk_bytes_, LARGE_PARTITION_MIN));
    }

    // Chooses how a cut may fall from the functions and the column types, of
    // which `cols` holds the first `rows` rows.
    void plan(dstd::Span<const Series> cols, std::int64_t rows) {
        mode_ = Carry::Aligned;
        Needs n;
        for (SpecState& s : specs_)
            if (!classify(s, cols, n)) return;
        why_ = "running functions mixed with ranks or look-around";
        if (n.acc && (n.halo || n.rank)) return;
        why_ = "rank with a look-around of more than one row";
        if (n.rank && n.before > 1) return;
        why_ = "a range frame needs one numeric order column";
        if (n.range || n.order) {
            if (order_.size() != 1) return;
            NumClass oc = NumClass::Signed;
            if (!num_class(cols[order_.front()].type(), oc)) return;
        }
        why_ = "figures for a whole-partition function are missing";
        if ((n.need_stats || n.need_sorted) && !stats_) return;
        why_ = "two running functions read one column";
        std::sort(n.acc_cols.begin(), n.acc_cols.end());
        if (std::adjacent_find(n.acc_cols.begin(), n.acc_cols.end()) !=
            n.acc_cols.end())
            return;
        why_ = "a whole-partition function without figures";
        for (SpecState& s : specs_) {
            const auto value = static_cast<std::size_t>(s.info.value);
            const bool var = s.info.func == DFTU_WINDOW_FRAME_VAR ||
                             s.info.func == DFTU_WINDOW_FRAME_STD;
            if (s.kind == Kind::Whole ||
                (s.kind == Kind::Frame && (var || s.info.to_end)))
                s.slot = stats_->slot_of(value);
            else if (s.kind == Kind::Last)
                s.slot = stats_->last_slot_of(value);
            else
                continue;
            // A row count to the partition end reads the partition's rows.
            if (s.slot < 0 && !(s.info.to_end && s.info.value < 0)) return;
        }
        why_ = "a look-around as large as a chunk";
        if (can_spill_ && keeps_too_much(n, cols, rows)) return;
        seq_ = n.need_sorted ||
               (n.need_stats && (stats_->overflow || stats_->sorted));
        for (SpecState& s : specs_) {
            const WindowSpecInfo& w = s.info;
            if (s.kind != Kind::Frame || !w.to_end) continue;
            const bool apart = w.func == DFTU_WINDOW_FRAME_VAR ||
                               w.func == DFTU_WINDOW_FRAME_STD;
            if (!apart && w.func != DFTU_WINDOW_FRAME_MIN &&
                w.func != DFTU_WINDOW_FRAME_MAX)
                continue;
            s.ext_at = sch_.size() + suffix_.size();
            suffix_.push_back(
                {w.value, apart, w.func == DFTU_WINDOW_FRAME_MIN});
        }
        for (const int c : n.acc_cols) {
            const auto at = static_cast<std::size_t>(c);
            if (std::find(part_.begin(), part_.end(), at) != part_.end() ||
                std::find(order_.begin(), order_.end(), at) != order_.end())
                aside_.push_back(at);
        }
        mode_ = n.acc ? Carry::Seed : Carry::Halo;
        before_ = n.before;
        after_ = n.after;
        range_ = n.range;
        rpre_ = n.rpre;
        rfol_ = n.rfol;
        need_tie_ = n.tie;
    }

    // Gives the kernel a second copy of each column of `aside_` and points the
    // running function over it there. The seed row then keeps the keys of the
    // row before the cut, so it still sorts before the rows after it. A
    // partition on disk has no such copy and takes `args_`.
    dstd::Result<void> set_aside() {
        dstd::Vector<dstd::Vector<const char*>> cstrs;
        dstd::Vector<dstd::Vector<dftu_window_spec>> wins;
        dstd::Vector<dstd::Vector<dftu_group_agg>> aggs;
        OpArgs args(args_->bind(cstrs, wins, aggs));
        dstd::Vector<dstd::String> names;
        for (const std::size_t c : aside_) {
            dstd::String name = sch_[c];
            do name += " so far";
            while (column_index_of(sch_, name) >= 0 ||
                   column_index_of(names, name) >= 0);
            names.push_back(std::move(name));
        }
        dstd::Vector<dftu_window_spec>& specs = wins[3];
        for (std::size_t k = 0; k < specs_.size(); ++k) {
            const auto at =
                std::find(aside_.begin(), aside_.end(),
                          static_cast<std::size_t>(specs_[k].info.value));
            if (specs_[k].acc != Acc::None && at != aside_.end())
                specs[k].value =
                    names[static_cast<std::size_t>(at - aside_.begin())]
                        .c_str();
        }
        args.winlist(3, specs);
        auto owned = OwnedFrameOpArgs::make(*op_.get(), args, {});
        if (!owned) return owned.error();
        kernel_args_ = std::move(*owned);
        for (const dstd::String& name : names)
            kernel_names_.push_back(dstd::SharedString{name});
        return {};
    }

    // Reads the rest of the sorted stream into a spool, tallying the figures
    // of each partition in sorted order into a second spool, and then reads
    // both back in step. `first` is the morsel already read.
    coro::CoroTask<dstd::Result<void>> sort_pass(Morsel first,
                                                 std::int64_t max_rows) {
        static_assert(std::is_trivially_copyable_v<PartitionStats::Col>);
        body_ = dstd::make_unique<spill::Spool>(budget_ / share::SPOOL);
        const PartitionStats& st = *stats_;
        const std::size_t nl = st.last_cols.size();
        FigureWriter figures(st, budget_ / share::SMALL);
        PartitionStats::Part cur;
        bool open = false;
        dstd::String cur_key;
        dstd::Vector<Series> prev_last;
        dstd::Optional<dstd::Error> close_error;
        const auto close = [&](dstd::Span<const Series> last) {
            auto added = figures.add(cur, last);
            if (!added && !close_error) close_error = added.error();
        };
        dstd::Optional<Morsel> m = std::move(first);
        while (m) {
            if (m->rows > 0) {
                const dstd::Vector<Series> pk =
                    key_columns(m->columns, st.part_cols);
                const PartitionStats::Cells cells = st.cells_of(*m);
                KeyRefusal refusal;
                for (std::int64_t r = 0; r < m->rows; ++r) {
                    dstd::String key = row_key(pk, r, refusal);
                    if (!open || key != cur_key) {
                        if (open) {
                            dstd::Vector<Series> last;
                            const std::int64_t at = r - 1;
                            for (std::size_t j = 0; j < nl; ++j)
                                last.push_back(r > 0
                                                   ? m->columns[st.last_cols[j]]
                                                         .take({&at, 1})
                                                         .materialize()
                                                   : prev_last[j].share());
                            close(last);
                        }
                        cur = st.fresh();
                        cur_key = std::move(key);
                        open = true;
                    }
                    st.tally(cur, cells, *m, r, true);
                }
                if (refusal.refused()) co_return refusal.error();
                if (close_error) co_return *close_error;
                prev_last.clear();
                const std::int64_t last_row = m->rows - 1;
                for (std::size_t j = 0; j < nl; ++j)
                    prev_last.push_back(m->columns[st.last_cols[j]]
                                            .take({&last_row, 1})
                                            .materialize());
                auto added = body_->add(std::move(m->columns), m->rows);
                if (!added) co_return added;
                auto governed = govern();
                if (!governed) co_return governed;
            }
            auto task = in_->next(max_rows);
            m = co_await std::move(task).or_fail();
        }
        gov_.settle();
        if (open) close(prev_last);
        if (close_error) co_return *close_error;
        auto finished = figures.finish();
        if (!finished) co_return finished.error();
        figures_ = std::move(*finished);
        if (st.whole_var || !st.tail_specs.empty()) {
            auto replaying = replay_pass(max_rows);
            auto replayed = co_await std::move(replaying);
            if (!replayed) co_return replayed;
        }
        if (suffix_.empty()) {
            auto reader = body_->reader();
            if (!reader) co_return reader.error();
            in_ = std::move(*reader);
        } else {
            auto suffixing = suffix_pass(max_rows);
            auto suffixed = co_await std::move(suffixing);
            if (!suffixed) co_return suffixed;
            gov_.settle();
            auto body_reader = body_->reader();
            if (!body_reader) co_return body_reader.error();
            auto back_reader = suffix_spool_->reverse_reader();
            if (!back_reader) co_return back_reader.error();
            in_ = dstd::make_unique<AppendCursor>(std::move(*body_reader),
                                                  std::move(*back_reader));
        }
        auto figures_read = figures_->reader();
        if (!figures_read) co_return figures_read.error();
        figures_reader_ = std::move(*figures_read);
        co_return dstd::Result<void>{};
    }

    // The second pass over the sorted rows, with the figures of the first,
    // which it writes again with what it adds:
    //   a variance over a whole partition, or a row frame to its end, starts
    //   its Welford steps from the shift the first pass ends with, so the
    //   state of all the rows is only known after it;
    //   a float sum or mean over a range frame to the partition end slides
    //   as the kernel does over the rows with an order value, which leave in
    //   the order they entered, and then adds the rows whose order value is
    //   missing before the rest of the first ones leave: the sum of the frame
    //   of those rows is a figure of the partition (tail_sum).
    coro::CoroTask<dstd::Result<void>> replay_pass(std::int64_t max_rows) {
        const PartitionStats& st = *stats_;
        const std::size_t nv = st.value_cols.size();
        const std::size_t nt = st.tail_specs.size();
        auto body_opened = body_->reader();
        if (!body_opened) co_return body_opened.error();
        auto body = std::move(*body_opened);
        auto old_opened = figures_->reader();
        if (!old_opened) co_return old_opened.error();
        auto old = std::move(*old_opened);
        FigureWriter out(st, budget_ / share::SMALL);
        dstd::Deque<PartitionStats::Part> pending;
        struct Slide {
            dstd::Deque<SpecState::Cell> win;
            steps::FrameSumF64 sum;
            bool tail = false;
        };
        dstd::Vector<Slide> slides(nt);
        PartitionStats::Part cur;
        bool open = false;
        dstd::String cur_key;
        dstd::Optional<dstd::Error> close_error;
        const auto close = [&]() {
            for (std::size_t t = 0; t < nt; ++t) {
                Slide& sl = slides[t];
                if (!sl.tail) continue;
                while (!sl.win.empty()) {
                    const SpecState::Cell c = sl.win.front();
                    sl.win.pop_front();
                    if (c.present) sl.sum.leave(c.v);
                }
                cur.tail_sum[t] = sl.sum.sum;
            }
            auto added = out.add(cur, cur.last);
            if (!added && !close_error) close_error = added.error();
        };
        for (;;) {
            auto task = body->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const dstd::Vector<Series> pk =
                key_columns(m->columns, st.part_cols);
            const PartitionStats::Cells cells = st.cells_of(*m);
            dstd::Vector<double> ov;
            dstd::Vector<char> miss;
            if (nt > 0) order_values(m->columns[st.order_col], ov, miss);
            KeyRefusal refusal;
            for (std::int64_t r = 0; r < m->rows; ++r) {
                dstd::String key = row_key(pk, r, refusal);
                if (!open || key != cur_key) {
                    if (open) close();
                    while (pending.empty()) {
                        auto old_task = old->next(1 << 20);
                        auto f = co_await std::move(old_task).or_fail();
                        if (!f)
                            dstd::fatal(
                                "window: the figures end before the rows do");
                        decode_figures(*f, pending);
                    }
                    cur = std::move(pending.front());
                    pending.pop_front();
                    cur_key = std::move(key);
                    open = true;
                    for (std::size_t t = 0; t < nt; ++t) {
                        slides[t] = Slide{};
                        slides[t].sum = cur.cols[st.tail_specs[t].slot].nm_fsum;
                    }
                }
                const auto z = static_cast<std::size_t>(r);
                if (st.whole_var) {
                    for (std::size_t j = 0; j < nv; ++j) {
                        if (!cells.numeric[j] || !cells.cells[j].ok[z])
                            continue;
                        const double x =
                            cell_double(cells.cls[j], cells.cells[j].bits[z]);
                        PartitionStats::Col& c = cur.cols[j];
                        if (c.wn > 0 && x != c.wprev) ++c.wapart;
                        c.wprev = x;
                        const double y = x - c.shift;
                        const double d = y - c.wmean;
                        c.wmean += d / static_cast<double>(c.wn + 1);
                        c.wm2 += d * (y - c.wmean);
                        ++c.wn;
                    }
                }
                for (std::size_t t = 0; t < nt; ++t) {
                    const PartitionStats::Tail& ts = st.tail_specs[t];
                    Slide& sl = slides[t];
                    SpecState::Cell c;
                    c.present =
                        cells.numeric[ts.slot] && cells.cells[ts.slot].ok[z];
                    if (c.present)
                        c.v = cell_double(cells.cls[ts.slot],
                                          cells.cells[ts.slot].bits[z]);
                    if (miss[z]) {
                        sl.tail = true;
                        if (c.present) sl.sum.enter(c.v);
                        continue;
                    }
                    c.ov = ov[z];
                    sl.win.push_back(c);
                    const double lo_val = c.ov - ts.pre;
                    while (!sl.win.empty() && sl.win.front().ov < lo_val) {
                        const SpecState::Cell f = sl.win.front();
                        sl.win.pop_front();
                        if (f.present) sl.sum.leave(f.v);
                    }
                }
            }
            if (refusal.refused()) co_return refusal.error();
            if (close_error) co_return *close_error;
        }
        if (open) close();
        if (close_error) co_return *close_error;
        auto finished = out.finish();
        if (!finished) co_return finished.error();
        figures_ = std::move(*finished);
        co_return dstd::Result<void>{};
    }

    // The columns of `suffix_`, from the sorted rows read backwards: for each
    // row, what the rows from it to the end of its partition give. They are
    // written in the morsels of the rows, last first, and read back from the
    // end, so they arrive with the rows. For a min or max, the best value
    // among the present rows from the row on, an equal value that comes later
    // winning as in the window kernel; for a variance, the number of places
    // where one present value differs from the next present one.
    coro::CoroTask<dstd::Result<void>> suffix_pass(std::int64_t max_rows) {
        struct Back {
            Series best;        // one row: the best of the rows after
            bool have = false;
            double prev = 0.0;  // the nearest present value after
            std::int64_t runs = 0;
        };
        struct Work {
            NumCells cells;
            NumClass cls = NumClass::Signed;
            dstd::Optional<ColumnReader> view;
            dstd::Optional<ColumnReader> carried_view;
            Series carried;
            dstd::Vector<std::int64_t> out;
            std::int64_t best = -1;  // the row of the best, -1 the carried
        };
        suffix_spool_ = dstd::make_unique<spill::Spool>(budget_ / share::SPOOL);
        dstd::Vector<Back> back(suffix_.size());
        const dstd::Vector<std::int64_t> null_row{-1};
        auto rev_opened = body_->reverse_reader(spill::Spool::Reverse::Pieces);
        if (!rev_opened) co_return rev_opened.error();
        auto rev = std::move(*rev_opened);
        dstd::String cur_key;
        bool open = false;
        for (;;) {
            auto task = rev->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const dstd::Vector<Series> pk = key_columns(m->columns, part_);
            KeyRefusal refusal;
            const auto rows = static_cast<std::size_t>(m->rows);
            dstd::Vector<Work> work(suffix_.size());
            for (std::size_t j = 0; j < suffix_.size(); ++j) {
                const Series& col =
                    m->columns[static_cast<std::size_t>(suffix_[j].value)];
                Work& wk = work[j];
                wk.out.assign(rows, -1);
                if (suffix_[j].apart) {
                    num_class(col.type(), wk.cls);
                    wk.cells = read_cells(col);
                } else {
                    wk.view.emplace(col);
                    wk.carried = back[j].have ? back[j].best.share()
                                              : col.take(null_row);
                    wk.carried_view.emplace(wk.carried);
                }
            }
            for (std::int64_t i = m->rows - 1; i >= 0; --i) {
                dstd::String key = row_key(pk, i, refusal);
                if (!open || key != cur_key) {
                    for (Back& b : back) {
                        b.have = false;
                        b.runs = 0;
                    }
                    for (Work& wk : work) wk.best = -1;
                    cur_key = std::move(key);
                    open = true;
                }
                const auto z = static_cast<std::size_t>(i);
                for (std::size_t j = 0; j < suffix_.size(); ++j) {
                    Back& b = back[j];
                    Work& wk = work[j];
                    if (suffix_[j].apart) {
                        if (wk.cells.ok[z]) {
                            const double x =
                                cell_double(wk.cls, wk.cells.bits[z]);
                            if (b.have && x != b.prev) ++b.runs;
                            b.prev = x;
                            b.have = true;
                        }
                        wk.out[z] = b.runs;
                        continue;
                    }
                    const Series& col =
                        m->columns[static_cast<std::size_t>(suffix_[j].value)];
                    if (!col.is_null(i)) {
                        const int c =
                            !b.have ? 0
                            : wk.best >= 0
                                ? wk.view->compare(i, wk.best)
                                : wk.view->compare(i, *wk.carried_view, 0);
                        if (!b.have || (suffix_[j].smallest ? c < 0 : c > 0)) {
                            wk.best = i;
                            b.have = true;
                        }
                    }
                    if (b.have) wk.out[z] = wk.best >= 0 ? 1 + wk.best : 0;
                }
            }
            if (refusal.refused()) co_return refusal.error();
            dstd::Vector<Series> cols;
            for (std::size_t j = 0; j < suffix_.size(); ++j) {
                const Series& col =
                    m->columns[static_cast<std::size_t>(suffix_[j].value)];
                Work& wk = work[j];
                if (suffix_[j].apart) {
                    cols.push_back(Series::flat_i64(wk.out.data(), m->rows));
                    continue;
                }
                const Series* const pair[] = {&wk.carried, &col};
                auto joined = concat_columns(pair);
                if (!joined) co_return joined.error();
                cols.push_back(
                    joined->materialize().take(wk.out).materialize());
                if (wk.best >= 0)
                    back[j].best = col.take(dstd::Vector<std::int64_t>{wk.best})
                                       .materialize();
            }
            auto added = suffix_spool_->add(std::move(cols), m->rows);
            if (!added) co_return added;
            auto governed = govern();
            if (!governed) co_return governed;
        }
        co_return dstd::Result<void>{};
    }

    std::uint64_t held_and_spooled_bytes() const noexcept {
        return held_bytes_ + (body_ ? body_->memory_bytes() : 0) +
               (suffix_spool_ ? suffix_spool_->memory_bytes() : 0);
    }
    // Every row is read, so what gave them goes. The held rows leave with the
    // output, so none is on offer.
    void end_input() {
        eof_ = true;
        in_.reset();
        body_.reset();
        suffix_spool_.reset();
        gov_.spilled(held_bytes_, 0);
    }

    // The held rows of a partition large enough for SpilledPartition.
    std::uint64_t partition_bytes() const noexcept {
        return can_spill_ && mode_ == Carry::Aligned &&
                       held_bytes_ >= LARGE_PARTITION_MIN
                   ? held_bytes_
                   : 0;
    }
    std::uint64_t spillable_bytes() const noexcept {
        return partition_bytes() + (body_ ? body_->spillable_bytes() : 0) +
               (suffix_spool_ ? suffix_spool_->spillable_bytes() : 0);
    }

    // The rows held for a chunk that cuts partitions cannot leave before the
    // kernel runs. The spools of a sequential pass can, when the governor asks,
    // and so can the rows of a partition that SpilledPartition can answer.
    dstd::Result<void> govern() {
        if (!has_cap(budget_)) return {};
        if (gov_.check(held_and_spooled_bytes(), spillable_bytes()) == 0)
            return {};
        // These rows leave in next(), which answers the governor then.
        pressed_ = partition_bytes() > 0;
        if (pressed_) return {};
        if (body_) {
            auto spilled = body_->spill();
            if (!spilled) return spilled.error();
        }
        if (suffix_spool_) {
            auto spilled = suffix_spool_->spill();
            if (!spilled) return spilled.error();
        }
        gov_.spilled(held_and_spooled_bytes(), spillable_bytes());
        return {};
    }

    void decode_figures(const Morsel& m) { decode_figures(m, figs_buf_); }

    void decode_figures(const Morsel& m,
                        dstd::Deque<PartitionStats::Part>& into) const {
        const std::size_t nl = stats_->last_cols.size();
        for (std::int64_t i = 0; i < m.rows; ++i) {
            PartitionStats::Part p =
                stats_->decode(read_bytes(m.columns[0], i));
            for (std::size_t j = 0; j < nl; ++j)
                p.last.push_back(m.columns[1 + j].take({&i, 1}).materialize());
            into.push_back(std::move(p));
        }
    }

    // Reads the figures of the partitions that start among the first `emit`
    // rows of the held chunk.
    template <class Key>
    coro::CoroTask<dstd::Result<void>> fetch_figures(std::int64_t emit,
                                                     const Key& key) {
        std::int64_t starts = e_ > 0 && key(0) == last_key_ ? 0 : 1;
        dstd::String prev = key(0);
        for (std::int64_t r = 1; r < emit; ++r) {
            dstd::String k = key(r);
            if (k != prev) {
                ++starts;
                prev = std::move(k);
            }
        }
        auto reading = read_figures(starts);
        co_await std::move(reading).or_fail();
        figs_need_ = starts;
        co_return dstd::Result<void>{};
    }

    // Reads until the figures of the next `n` partitions are held.
    coro::CoroTask<dstd::Result<void>> read_figures(std::int64_t n) {
        while (static_cast<std::int64_t>(figs_buf_.size()) < n) {
            auto task = figures_reader_->next(1 << 20);
            auto m = co_await std::move(task).or_fail();
            if (!m) dstd::fatal("window: the figures end before the rows do");
            decode_figures(*m);
        }
        co_return dstd::Result<void>{};
    }

    // The rows of the held chunk that can leave now.
    template <class Key>
    std::int64_t emit_count(dstd::Span<const Series> cols, std::int64_t n,
                            const Key& key, KeyRefusal& refusal) {
        if (mode_ == Carry::Aligned) {
            if (eof_) return n;
            const dstd::String last = key(n - 1);
            std::int64_t emit = n - 1;
            while (emit > 0 && key(emit - 1) == last) --emit;
            return emit;
        }
        if (eof_) return n;
        std::int64_t emit = n - after_;
        if (range_) {
            dstd::Vector<double> ov;
            dstd::Vector<char> miss;
            order_values(cols[order_.front()], ov, miss);
            const dstd::String last = key(n - 1);
            std::int64_t i = n - 1;
            while (i > 0 && key(i - 1) == last) --i;
            std::int64_t done = i;
            const bool last_missing =
                miss[static_cast<std::size_t>(n - 1)] != 0;
            while (done < n && !miss[static_cast<std::size_t>(done)] &&
                   (last_missing || ov[static_cast<std::size_t>(done)] + rfol_ <
                                        ov[static_cast<std::size_t>(n - 1)]))
                ++done;
            emit = std::min(emit, done);
        }
        if (tie_cut_) {
            dstd::Vector<Series> tk = key_columns(cols, part_);
            for (Series& c : key_columns(cols, order_))
                tk.push_back(std::move(c));
            const dstd::String last = row_key(tk, n - 1, refusal);
            std::int64_t t = n - 1;
            while (t > 0 && row_key(tk, t - 1, refusal) == last) --t;
            emit = std::min(emit, t);
        }
        return emit;
    }

    template <class F>
    static Series patched(const Series& col, std::int64_t run, F f) {
        const std::int64_t n = col.length();
        if (col.type() == TypeId::Uint64) {
            dstd::Vector<std::uint64_t> v(col.data<std::uint64_t>(),
                                          col.data<std::uint64_t>() + n);
            for (std::int64_t i = 0; i < run; ++i)
                v[static_cast<std::size_t>(i)] =
                    f(v[static_cast<std::size_t>(i)]);
            return Series::flat(TypeId::Uint64, v.data(), n);
        }
        dstd::Vector<std::int64_t> v(col.data<std::int64_t>(),
                                     col.data<std::int64_t>() + n);
        for (std::int64_t i = 0; i < run; ++i)
            v[static_cast<std::size_t>(i)] = f(v[static_cast<std::size_t>(i)]);
        return Series::flat_i64(v.data(), n);
    }

    // The place of the result of `w` among the columns the kernel gave. By
    // position: an input column or another result can have its name.
    std::size_t result_index(const WindowSpecInfo& w) const {
        return sch_.size() - (has_rest(sch_) ? 1 : 0) + w.result;
    }
    // The column of a native result, with the type the kernel gives it.
    void put(DataFrame& res, const WindowSpecInfo& w, Series col) const {
        res.columns[result_index(w)] = std::move(col);
    }

    // The functions this cursor answers itself, over the emitted rows of the
    // chunk. `cols` holds all `n` rows held (the ones after `emit` are only
    // read ahead), `continuing` says the first row continues the partition
    // emitted before.
    // Per-row facts of one chunk that the native functions read.
    struct RowInfo {
        dstd::Vector<char> new_part, tie_prev;
        dstd::Vector<std::int64_t> pos, group_end, run_last;
        dstd::Vector<const PartitionStats::Part*> part_of;
        dstd::Vector<double> ov;
        dstd::Vector<char> miss;
    };

    void native_ntile(SpecState& s, DataFrame& res, std::size_t ue,
                      const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        dstd::Vector<std::int64_t> v(ue, 0);
        dstd::Vector<std::uint8_t> okv(ue, 1);
        for (std::size_t r = 0; r < ue; ++r) {
            if (w.buckets <= 0) {
                okv[r] = 0;
                continue;
            }
            v[r] = ntile_of(row.pos[r] - 1, row.part_of[r]->rows, w.buckets);
        }
        dstd::Vector<std::uint64_t> bits(ue);
        for (std::size_t r = 0; r < ue; ++r)
            bits[r] = static_cast<std::uint64_t>(v[r]);
        put(res, w, make_numeric(bits, okv, NumClass::Signed, TypeId::Int64));
    }

    void native_distribution(SpecState& s, DataFrame& res, std::size_t ue,
                             const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        dstd::Vector<std::uint64_t> bits(ue);
        const dstd::Vector<std::uint8_t> okv(ue, 1);
        for (std::size_t r = 0; r < ue; ++r) {
            const std::int64_t sz = row.part_of[r]->rows;
            double out = 0.0;
            if (s.kind == Kind::Percent) {
                if (row.new_part[r] || !row.tie_prev[r]) {
                    s.rank_pos = row.pos[r];
                    s.rank_last = row.pos[r];
                }
                out = sz > 1 ? static_cast<double>(s.rank_last - 1) /
                                   static_cast<double>(sz - 1)
                             : 0.0;
            } else {
                out = static_cast<double>(row.group_end[r]) /
                      static_cast<double>(sz);
            }
            bits[r] = dstd::double_bits(out);
        }
        put(res, w, make_numeric(bits, okv, NumClass::Float, TypeId::Float64));
    }

    void native_whole(SpecState& s, dstd::Span<const Series> cols,
                      DataFrame& res, std::size_t ue, const RowInfo& row,
                      WindowOverflow& overflow) {
        const WindowSpecInfo& w = s.info;
        const TypeId vt = cols[static_cast<std::size_t>(w.value)].type();
        NumClass cls = NumClass::Signed;
        const bool numeric = num_class(vt, cls);
        dstd::Vector<std::uint64_t> bits(ue, 0);
        dstd::Vector<std::uint8_t> okv(ue, 1);
        TypeId out_type = TypeId::Int64;
        NumClass out_cls = NumClass::Signed;
        const bool is_mean = w.func == DFTU_WINDOW_FRAME_MEAN;
        const bool var_fn =
            w.func == DFTU_WINDOW_FRAME_VAR || w.func == DFTU_WINDOW_FRAME_STD;
        if (var_fn) {
            for (std::size_t r = 0; r < ue; ++r) {
                const PartitionStats::Col& c =
                    row.part_of[r]->cols[static_cast<std::size_t>(s.slot)];
                if (c.wn < 2 || c.wn < w.min_count) {
                    okv[r] = 0;
                    continue;
                }
                const double var =
                    c.wapart == 0
                        ? 0.0
                        : std::max(c.wm2, 0.0) / static_cast<double>(c.wn - 1);
                bits[r] = std::bit_cast<std::uint64_t>(
                    w.func == DFTU_WINDOW_FRAME_STD ? std::sqrt(var) : var);
            }
            put(res, w,
                make_numeric(bits, okv, NumClass::Float, TypeId::Float64));
            return;
        }
        const bool as_double = is_mean || (w.func == DFTU_WINDOW_FRAME_SUM &&
                                           cls == NumClass::Float);
        for (std::size_t r = 0; r < ue; ++r) {
            const PartitionStats::Col& c =
                row.part_of[r]->cols[static_cast<std::size_t>(s.slot)];
            if (w.func == DFTU_WINDOW_FRAME_COUNT) {
                bits[r] = static_cast<std::uint64_t>(c.nonnull);
                continue;
            }
            if (c.nonnull == 0 || c.nonnull < w.min_count) {
                okv[r] = 0;
                continue;
            }
            if (as_double) {
                bits[r] = std::bit_cast<std::uint64_t>(
                    is_mean ? c.fsum.mean(c.nonnull) : c.fsum.sum);
            } else if (w.func == DFTU_WINDOW_FRAME_SUM) {
                if (cls == NumClass::Unsigned ? !c.sum.fits_u64()
                                              : !c.sum.fits_i64())
                    overflow.set("FRAME_SUM", cls == NumClass::Unsigned
                                                  ? "uint64"
                                                  : "int64");
                bits[r] = cls == NumClass::Unsigned
                              ? c.sum.u64()
                              : static_cast<std::uint64_t>(c.sum.i64());
            } else {
                const steps::Extreme& e =
                    w.func == DFTU_WINDOW_FRAME_MIN ? c.min : c.max;
                bits[r] = cls == NumClass::Unsigned
                              ? e.value.u
                              : static_cast<std::uint64_t>(e.value.i);
            }
        }
        if (as_double) {
            out_cls = NumClass::Float;
            out_type = TypeId::Float64;
        } else if (w.func == DFTU_WINDOW_FRAME_SUM) {
            out_cls = cls;
            out_type =
                cls == NumClass::Unsigned ? TypeId::Uint64 : TypeId::Int64;
        } else if (w.func != DFTU_WINDOW_FRAME_COUNT && numeric) {
            out_cls = cls;
            out_type = vt;
        }
        put(res, w, make_numeric(bits, okv, out_cls, out_type));
    }

    template <class Key>
    dstd::Result<void> native(dstd::Span<const Series> cols, DataFrame& res,
                              std::int64_t n, std::int64_t emit,
                              bool continuing, const Key& key,
                              KeyRefusal& refusal) {
        bool any = false;
        for (const SpecState& s : specs_) any = any || s.kind >= Kind::Percent;
        if (!any) return {};
        WindowOverflow overflow;
        const auto un = static_cast<std::size_t>(n);
        RowInfo row;
        dstd::Vector<char>& new_part = row.new_part;
        dstd::Vector<char>& tie_prev = row.tie_prev;
        dstd::Vector<std::int64_t>& pos = row.pos;
        new_part.assign(un, 0);
        tie_prev.assign(un, 0);
        pos.assign(un, 0);
        const dstd::Vector<Series> ok = key_columns(cols, order_);
        dstd::String prev_key, prev_order;
        for (std::int64_t r = 0; r < n; ++r) {
            const auto z = static_cast<std::size_t>(r);
            dstd::String k = key(r);
            dstd::String o =
                need_tie_ ? row_key(ok, r, refusal) : dstd::String();
            if (r == 0) {
                new_part[z] = continuing ? 0 : 1;
                pos[z] = continuing ? e_ + 1 : 1;
                tie_prev[z] = continuing && o == last_order_key_ ? 1 : 0;
            } else {
                new_part[z] = k != prev_key ? 1 : 0;
                pos[z] = new_part[z] ? 1 : pos[z - 1] + 1;
                tie_prev[z] = !new_part[z] && o == prev_order ? 1 : 0;
            }
            prev_key = std::move(k);
            prev_order = std::move(o);
        }
        // The position of the last row of each row's tie group.
        dstd::Vector<std::int64_t>& group_end = row.group_end;
        group_end.assign(un, 0);
        for (std::int64_t r = n - 1; r >= 0; --r) {
            const auto z = static_cast<std::size_t>(r);
            group_end[z] = (r + 1 < n && !new_part[z + 1] && tie_prev[z + 1])
                               ? group_end[z + 1]
                               : pos[z];
        }
        row.run_last.assign(un, n - 1);
        for (std::int64_t r = n - 2; r >= 0; --r) {
            const auto z = static_cast<std::size_t>(r);
            row.run_last[z] = new_part[z + 1] ? r : row.run_last[z + 1];
        }
        for (const SpecState& s : specs_)
            if (s.kind == Kind::Frame && s.info.range) {
                order_values(cols[order_.front()], row.ov, row.miss);
                break;
            }
        // The stats of the partition of each row.
        dstd::Vector<const PartitionStats::Part*>& part_of = row.part_of;
        part_of.assign(un, nullptr);
        const auto ue = static_cast<std::size_t>(emit);
        if (seq_) {
            seq_parts_.clear();
            seq_parts_.reserve(static_cast<std::size_t>(figs_need_) + 1);
            if (continuing) seq_parts_.push_back(std::move(carry_part_));
            for (std::size_t z = 0; z < ue; ++z) {
                if (new_part[z]) {
                    seq_parts_.push_back(std::move(figs_buf_.front()));
                    figs_buf_.pop_front();
                }
                part_of[z] = &seq_parts_.back();
            }
            const PartitionStats::Part& tail = seq_parts_.back();
            carry_part_.rows = tail.rows;
            carry_part_.nm_rows = tail.nm_rows;
            carry_part_.cols = tail.cols;
            carry_part_.tail_sum = tail.tail_sum;
            carry_part_.last.clear();
            for (const Series& l : tail.last)
                carry_part_.last.push_back(l.share());
        } else if (stats_) {
            const PartitionStats::Part* cur = nullptr;
            for (std::int64_t r = 0; r < n; ++r) {
                const auto z = static_cast<std::size_t>(r);
                if (r == 0 || new_part[z]) cur = stats_->find(key(r));
                part_of[z] = cur;
            }
        }
        for (SpecState& s : specs_) {
            switch (s.kind) {
                case Kind::Ntile:
                    native_ntile(s, res, ue, row);
                    break;
                case Kind::Percent:
                case Kind::Cume:
                    native_distribution(s, res, ue, row);
                    break;
                case Kind::Whole:
                    native_whole(s, cols, res, ue, row, overflow);
                    break;
                case Kind::Session:
                    native_session(s, cols, res, ue, new_part);
                    break;
                case Kind::Frame: {
                    auto framed = native_frame(s, cols, res, ue, row, overflow);
                    if (!framed) return framed;
                    break;
                }
                case Kind::Pick: {
                    auto picked = native_pick(s, cols, res, ue, row);
                    if (!picked) return picked;
                    break;
                }
                case Kind::Extreme: {
                    auto extreme = native_extreme(s, cols, res, ue, row);
                    if (!extreme) return extreme;
                    break;
                }
                case Kind::Last: {
                    auto last = native_last(s, cols, res, ue, row);
                    if (!last) return last;
                    break;
                }
                default:
                    break;
            }
        }
        if (overflow.hit()) return overflow.error();
        if (need_tie_) {
            const dstd::Vector<Series> okc = key_columns(cols, order_);
            last_order_key_ = row_key(okc, emit - 1, refusal);
        }
        return {};
    }

    void native_session(SpecState& s, dstd::Span<const Series> cols,
                        DataFrame& res, std::size_t emit,
                        dstd::Span<const char> new_part) {
        const WindowSpecInfo& w = s.info;
        const NumCells t = read_cells(cols[static_cast<std::size_t>(w.time)]);
        NumClass tc = NumClass::Signed;
        num_class(cols[static_cast<std::size_t>(w.time)].type(), tc);
        NumCells e;
        NumClass ec = NumClass::Signed;
        if (w.end >= 0) {
            e = read_cells(cols[static_cast<std::size_t>(w.end)]);
            num_class(cols[static_cast<std::size_t>(w.end)].type(), ec);
        }
        dstd::Vector<std::uint64_t> bits(emit, 0);
        dstd::Vector<std::uint8_t> okv(emit, 1);
        for (std::size_t r = 0; r < emit; ++r) {
            if (new_part[r]) s.session = SessionSteps{};
            if (!t.ok[r]) {
                okv[r] = 0;
                continue;
            }
            const double at = cell_double(tc, t.bits[r]);
            double end = at;
            if (w.end >= 0 && e.ok[r])
                end = std::max(at, cell_double(ec, e.bits[r]));
            bits[r] = static_cast<std::uint64_t>(
                s.session.step(at, end, w.gap, w.span));
        }
        put(res, w, make_numeric(bits, okv, NumClass::Signed, TypeId::Int64));
    }

    // A frame answered by the kernel's own steps, from the state of the rows
    // that entered it before the cut. Rows enter at the front of the frame and
    // leave at the back in the order the kernel does it, so a float sum, a
    // mean and a variance give the same bits. A frame from the partition start
    // never drops a row, so it keeps none of them.
    dstd::Result<void> native_frame(SpecState& s, dstd::Span<const Series> cols,
                                    DataFrame& res, std::size_t emit,
                                    const RowInfo& row,
                                    WindowOverflow& overflow) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        NumClass cls = NumClass::Signed;
        const bool numeric = num_class(vcol.type(), cls);
        NumCells cells;
        if (numeric) {
            cells = read_cells(vcol);
        } else {
            const auto len = static_cast<std::size_t>(vcol.length());
            cells.bits.assign(len, 0);
            cells.ok.resize(len);
            for (std::size_t i = 0; i < len; ++i)
                cells.ok[i] =
                    vcol.is_null(static_cast<std::int64_t>(i)) ? 0 : 1;
        }
        const bool count_fn = w.func == DFTU_WINDOW_FRAME_COUNT;
        const bool var_fn =
            w.func == DFTU_WINDOW_FRAME_VAR || w.func == DFTU_WINDOW_FRAME_STD;
        const bool mean_fn = w.func == DFTU_WINDOW_FRAME_MEAN;
        const bool sum_fn = w.func == DFTU_WINDOW_FRAME_SUM;
        const bool float_acc = mean_fn || (sum_fn && cls == NumClass::Float);
        const bool smallest = w.func == DFTU_WINDOW_FRAME_MIN;
        const bool extreme_fn = smallest || w.func == DFTU_WINDOW_FRAME_MAX;
        const bool keep = !w.start;
        const auto order_of = [&](std::uint64_t a, std::uint64_t b) {
            switch (cls) {
                case NumClass::Signed: {
                    const auto x = static_cast<std::int64_t>(a);
                    const auto y = static_cast<std::int64_t>(b);
                    return x < y ? -1 : (x > y ? 1 : 0);
                }
                case NumClass::Unsigned:
                    return a < b ? -1 : (a > b ? 1 : 0);
                case NumClass::Float:
                    break;
            }
            return compare_doubles(dstd::bits_double(a), dstd::bits_double(b));
        };
        const bool suffix = w.to_end && extreme_fn;
        NumCells apart_cells;
        if (var_fn && w.to_end) apart_cells = read_cells(cols[s.ext_at]);
        Series hist;
        std::int64_t hist_size = 0;
        dstd::Vector<std::int64_t> src;
        if (suffix) {
            hist = s.have_hist ? s.hist.share()
                               : cols[s.ext_at]
                                     .take(dstd::Vector<std::int64_t>{-1})
                                     .materialize();
            hist_size = hist.length();
            src.assign(emit, -1);
        }
        const auto cell_at = [&](std::size_t i) {
            SpecState::Cell c;
            c.present = cells.ok[i] != 0;
            c.bits = cells.bits[i];
            if (c.present && (float_acc || var_fn))
                c.v = cell_double(cls, c.bits);
            if (var_fn && w.to_end) c.bits = apart_cells.bits[i];
            if (w.range) {
                c.ov = row.ov[i];
                c.miss = row.miss[i] != 0;
            }
            return c;
        };
        const auto enter = [&](std::int64_t q, const SpecState::Cell& c) {
            if (c.present) {
                if (var_fn) {
                    if (s.win_count > 0 && c.v != s.prev_v) {
                        ++s.apart;
                        if (keep)
                            s.win[static_cast<std::size_t>(s.last_pos -
                                                           s.win_lo)]
                                .next_diff = true;
                    }
                    s.prev_v = c.v;
                    s.last_pos = q;
                    const double x = c.v - s.shift;
                    const double d = x - s.mean;
                    s.mean += d / static_cast<double>(s.win_count + 1);
                    s.m2 += d * (x - s.mean);
                } else if (float_acc) {
                    s.win_sum.enter(c.v);
                } else if (sum_fn) {
                    if (cls == NumClass::Unsigned)
                        s.win_isum.enter_u(c.bits);
                    else
                        s.win_isum.enter_i(static_cast<std::int64_t>(c.bits));
                } else if (extreme_fn) {
                    const int o = s.has_best ? order_of(c.bits, s.best) : 0;
                    if (!s.has_best || (smallest ? o <= 0 : o >= 0)) {
                        s.best = c.bits;
                        s.has_best = true;
                    }
                }
                ++s.win_count;
            }
            if (keep) s.win.push_back(c);
        };
        const auto leave = [&]() {
            const SpecState::Cell c = s.win.front();
            s.win.pop_front();
            if (!c.present) return;
            --s.win_count;
            if (var_fn) {
                if (s.win_count == 0) {
                    s.mean = 0.0;
                    s.m2 = 0.0;
                } else {
                    const double x = c.v - s.shift;
                    const double d = x - s.mean;
                    s.mean -= d / static_cast<double>(s.win_count);
                    s.m2 -= d * (x - s.mean);
                }
                if (c.next_diff) --s.apart;
            } else if (float_acc) {
                s.win_sum.leave(c.v);
            } else if (sum_fn) {
                if (cls == NumClass::Unsigned)
                    s.win_isum.leave_u(c.bits);
                else
                    s.win_isum.leave_i(static_cast<std::int64_t>(c.bits));
            }
        };

        dstd::Vector<std::uint64_t> bits(emit, 0);
        dstd::Vector<std::uint8_t> okv(emit, 1);
        const double inf = std::numeric_limits<double>::infinity();
        for (std::size_t r = 0; r < emit; ++r) {
            if (row.new_part[r]) {
                s.win.clear();
                s.win_lo = 0;
                s.win_hi = -1;
                s.win_count = 0;
                s.first_missing = -1;
                s.win_sum = steps::FrameSumF64{};
                s.win_isum = steps::FrameSumInt{};
                s.mean = 0.0;
                s.m2 = 0.0;
                s.apart = 0;
                s.last_pos = -1;
                s.has_best = false;
                if (var_fn)
                    s.shift = row.part_of[r]
                                  ->cols[static_cast<std::size_t>(s.slot)]
                                  .shift;
                if (w.to_end) {
                    // Every row of the partition (of a range frame, every row
                    // with an order value) is in the frame of its first row,
                    // entered in the window's order.
                    const PartitionStats::Part& p = *row.part_of[r];
                    const std::int64_t in_frame = w.range ? p.nm_rows : p.rows;
                    if (s.slot >= 0) {
                        const PartitionStats::Col& c =
                            p.cols[static_cast<std::size_t>(s.slot)];
                        s.win_count = w.range ? c.nm_nonnull : c.nonnull;
                        s.win_isum = w.range ? c.nm_sum : c.sum;
                        s.win_sum = w.range ? c.nm_fsum : c.fsum;
                        if (var_fn) {
                            s.mean = c.wmean;
                            s.m2 = c.wm2;
                        }
                    } else {
                        s.win_count = in_frame;
                    }
                    s.win_hi = in_frame - 1;
                }
            }
            const auto ri = static_cast<std::int64_t>(r);
            const std::int64_t local = row.pos[r] - 1;
            const std::int64_t end = local + (row.run_last[r] - ri);
            const auto at = [&](std::int64_t q) {
                return static_cast<std::size_t>(ri + (q - local));
            };
            std::int64_t lo = 0;
            std::int64_t hi = 0;
            if (w.to_end && w.range && row.miss[r]) {
                // The rows whose order value is missing are peers of each
                // other: the frame of each is those rows, all entered at the
                // first of them, after which the rest of the rows with an
                // order value leave.
                if (s.first_missing < 0) {
                    const PartitionStats::Part& p = *row.part_of[r];
                    s.first_missing = p.nm_rows;
                    s.win.clear();
                    if (s.slot >= 0) {
                        const PartitionStats::Col& c =
                            p.cols[static_cast<std::size_t>(s.slot)];
                        s.win_count = c.nonnull - c.nm_nonnull;
                        s.win_isum.sum = c.sum.sum - c.nm_sum.sum;
                        if (w.tail >= 0)
                            s.win_sum.sum =
                                p.tail_sum[static_cast<std::size_t>(w.tail)];
                    } else {
                        s.win_count = p.rows - p.nm_rows;
                    }
                    s.win_lo = p.nm_rows;
                    s.win_hi = p.rows - 1;
                }
                lo = s.win_lo;
                hi = s.win_hi;
            } else if (w.to_end) {
                s.win.push_back(cell_at(r));
                lo = std::max<std::int64_t>(0, local - w.before);
                if (w.range) {
                    const double lo_val = row.ov[r] - w.pre;
                    lo = s.win_lo;
                    while (lo < local &&
                           s.win[static_cast<std::size_t>(lo - s.win_lo)].ov <
                               lo_val)
                        ++lo;
                }
                hi = s.win_hi;
            } else if (!w.range) {
                lo = w.start ? 0 : std::max<std::int64_t>(0, local - w.before);
                hi = std::min(local + w.after, end);
            } else if (row.miss[r]) {
                if (s.first_missing < 0) {
                    s.first_missing = local;
                    if (!keep) {
                        s.win_count = 0;
                        s.win_isum = steps::FrameSumInt{};
                        s.has_best = false;
                    }
                }
                lo = std::max(s.win_lo, s.first_missing);
                hi = end;
            } else {
                const double ov = row.ov[r];
                const double lo_val = w.start ? -inf : ov - w.pre;
                const double hi_val = ov + w.fol;
                lo = s.win_lo;
                if (keep)
                    while (lo < local) {
                        const SpecState::Cell& c =
                            s.win[static_cast<std::size_t>(lo - s.win_lo)];
                        if (c.miss || !(c.ov < lo_val)) break;
                        ++lo;
                    }
                hi = std::max(s.win_hi, local);
                while (hi + 1 <= end && !row.miss[at(hi + 1)] &&
                       row.ov[at(hi + 1)] <= hi_val)
                    ++hi;
            }
            for (std::int64_t q = s.win_hi + 1; q <= hi; ++q)
                enter(q, cell_at(at(q)));
            if (keep)
                for (std::int64_t q = s.win_lo; q < lo; ++q) leave();
            s.win_lo = lo;
            s.win_hi = hi;

            const std::int64_t cnt = s.win_count;
            if (count_fn) {
                bits[r] = static_cast<std::uint64_t>(cnt);
            } else if (var_fn) {
                if (cnt < 2 || cnt < w.min_count) {
                    okv[r] = 0;
                } else {
                    const bool constant =
                        w.to_end ? s.win.front().bits == 0 : s.apart == 0;
                    const double var = constant
                                           ? 0.0
                                           : std::max(s.m2, 0.0) /
                                                 static_cast<double>(cnt - 1);
                    bits[r] = dstd::double_bits(
                        w.func == DFTU_WINDOW_FRAME_STD ? std::sqrt(var) : var);
                }
            } else if (cnt == 0 || cnt < w.min_count) {
                okv[r] = 0;
            } else if (suffix) {
                src[r] = hist_size + ri - std::min(w.before, local);
            } else if (mean_fn) {
                bits[r] = dstd::double_bits(s.win_sum.mean(cnt));
            } else if (float_acc) {
                bits[r] = dstd::double_bits(s.win_sum.sum);
            } else if (sum_fn) {
                if (cls == NumClass::Unsigned ? !s.win_isum.fits_u64()
                                              : !s.win_isum.fits_i64())
                    overflow.set("FRAME_SUM", cls == NumClass::Unsigned
                                                  ? "uint64"
                                                  : "int64");
                bits[r] = cls == NumClass::Unsigned
                              ? s.win_isum.u64()
                              : static_cast<std::uint64_t>(s.win_isum.i64());
            } else {
                bits[r] = s.best;
            }
        }
        if (suffix) {
            const Series* const pair[] = {&hist, &cols[s.ext_at]};
            auto joined = concat_columns(pair);
            if (!joined) return joined.error();
            const Series all = joined->materialize();
            put(res, w, all.take(src).materialize());
            const auto rows = static_cast<std::int64_t>(emit);
            const std::int64_t keep_n =
                std::min(w.before, hist_size - 1 + rows);
            dstd::Vector<std::int64_t> idx{-1};
            for (std::int64_t i = 0; i < keep_n; ++i)
                idx.push_back(hist_size + rows - keep_n + i);
            s.hist = all.take(idx).materialize();
            s.have_hist = true;
            return {};
        }
        if (count_fn)
            put(res, w,
                make_numeric(bits, okv, NumClass::Signed, TypeId::Int64));
        else if (var_fn || float_acc)
            put(res, w,
                make_numeric(bits, okv, NumClass::Float, TypeId::Float64));
        else if (sum_fn)
            put(res, w,
                cls == NumClass::Unsigned
                    ? make_numeric(bits, okv, NumClass::Unsigned,
                                   TypeId::Uint64)
                    : make_numeric(bits, okv, NumClass::Signed, TypeId::Int64));
        else
            put(res, w, make_numeric(bits, okv, cls, vcol.type()));
        return {};
    }

    // A min or max of a text column from the partition start to the row, or
    // to a few rows after it: the best row entered so far, a later equal value
    // taking its place as in the window kernel. A row of this chunk is read
    // from it, and the best of the rows before the cut from the copy carried
    // across it. A row that a frame reaches ahead of the emitted ones is
    // entered now and not again in the next chunk (`win_hi` is the position of
    // the last one entered).
    dstd::Result<void> native_extreme(SpecState& s,
                                      dstd::Span<const Series> cols,
                                      DataFrame& res, std::size_t emit,
                                      const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        const bool smallest = w.func == DFTU_WINDOW_FRAME_MIN;
        const ColumnReader view(vcol);
        const dstd::Vector<std::int64_t> null_row{-1};
        const Series carried = s.have_ext ? s.ext.share() : vcol.take(null_row);
        const ColumnReader carried_view(carried);
        // 0 is the carried row, 1 + i the row i of the chunk, -1 a null.
        dstd::Vector<std::int64_t> src(emit, -1);
        bool have = s.have_ext;
        std::int64_t best = -1;  // the chunk row of the best, -1 the carried
        std::int64_t count = s.ext_count;
        std::int64_t hi = s.win_hi;
        for (std::size_t r = 0; r < emit; ++r) {
            const auto ri = static_cast<std::int64_t>(r);
            if (row.new_part[r]) {
                have = false;
                best = -1;
                count = 0;
                hi = -1;
            }
            const std::int64_t local = row.pos[r] - 1;
            const std::int64_t to =
                local + std::min(w.after, row.run_last[r] - ri);
            // Rows (hi, to]; written without hi + 1, which GCC 12 reports
            // under -Wstrict-overflow when it folds the bound with the max.
            for (; hi < to;) {
                ++hi;
                const std::int64_t at = ri + (hi - local);
                if (vcol.is_null(at)) continue;
                ++count;
                const int c = !have       ? 0
                              : best >= 0 ? view.compare(at, best)
                                          : view.compare(at, carried_view, 0);
                if (!have || (smallest ? c <= 0 : c >= 0)) {
                    best = at;
                    have = true;
                }
            }
            if (have && count >= w.min_count) src[r] = best >= 0 ? 1 + best : 0;
        }
        const Series* const pair[] = {&carried, &vcol};
        auto joined = concat_columns(pair);
        if (!joined) return joined.error();
        const Series all = joined->materialize();
        put(res, w, all.take(src).materialize());
        s.have_ext = have;
        s.ext_count = count;
        s.win_hi = hi;
        if (best >= 0)
            s.ext = vcol.take(dstd::Vector<std::int64_t>{best}).materialize();
        return {};
    }

    // first_value and nth_value: the row at one position of the partition. A
    // row of this chunk is read from it, and an earlier one from the copy
    // carried across the cut.
    dstd::Result<void> native_pick(SpecState& s, dstd::Span<const Series> cols,
                                   DataFrame& res, std::size_t emit,
                                   const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        const std::int64_t k =
            w.func == DFTU_WINDOW_FIRST_VALUE ? std::int64_t{1} : w.nth;
        const dstd::Vector<std::int64_t> null_row{-1};
        const Series carried =
            s.have_pick ? s.pick.share() : vcol.take(null_row);
        // 0 is the carried row, 1 + i the row i of the chunk, -1 a null.
        dstd::Vector<std::int64_t> src(emit, -1);
        std::int64_t pick_at = -1;
        for (std::size_t r = 0; r < emit && k >= 1; ++r) {
            const auto ri = static_cast<std::int64_t>(r);
            const std::int64_t at = ri + (k - 1) - (row.pos[r] - 1);
            if (at < 0)
                src[r] = s.have_pick ? 0 : -1;
            else if (at <= row.run_last[r])
                src[r] = 1 + at;
            if (r + 1 == emit) pick_at = at;
        }
        const Series* const pair[] = {&carried, &vcol};
        auto joined = concat_columns(pair);
        if (!joined) return joined.error();
        const Series all = joined->materialize();
        put(res, w, all.take(src).materialize());
        if (emit == 0) return {};
        const auto last = static_cast<std::int64_t>(emit) - 1;
        if (row.pos[emit - 1] - 1 <= last) s.have_pick = false;
        if (k >= 1 && pick_at >= 0 && pick_at <= last) {
            s.pick =
                vcol.take(dstd::Vector<std::int64_t>{pick_at}).materialize();
            s.have_pick = true;
        }
        return {};
    }

    // last_value: the last row of the partition, which the figures collected
    // in sorted order hold.
    dstd::Result<void> native_last(SpecState& s, dstd::Span<const Series> cols,
                                   DataFrame& res, std::size_t emit,
                                   const RowInfo& row) {
        (void)cols;
        const WindowSpecInfo& w = s.info;
        dstd::Vector<const Series*> pieces;
        dstd::Vector<std::int64_t> src(emit, 0);
        const PartitionStats::Part* prev = nullptr;
        for (std::size_t r = 0; r < emit; ++r) {
            if (row.part_of[r] != prev) {
                prev = row.part_of[r];
                pieces.push_back(&prev->last[static_cast<std::size_t>(s.slot)]);
            }
            src[r] = static_cast<std::int64_t>(pieces.size()) - 1;
        }
        if (pieces.empty()) return {};
        auto joined = concat_columns(pieces);
        if (!joined) return joined.error();
        put(res, w, joined->take(src).materialize());
        return {};
    }

    // The state after a chunk: the rows of the continuing partition are
    // corrected for the rows before the cut, then the context for the next
    // chunk is taken. `cols` are the chunk's rows, `fcols` the kernel input
    // (context first), `res` the emitted result.
    template <class Key>
    dstd::Result<void> carry(dstd::Span<const Series> cols,
                             dstd::Span<const Series> fcols, DataFrame& res,
                             const Key& key, KeyRefusal& refusal,
                             std::int64_t n, std::int64_t emit) {
        WindowOverflow overflow;
        const std::int64_t ctx_n = ctx_rows_;
        const bool continuing = e_ > 0 && key(0) == last_key_;
        std::int64_t run = 0;
        if (continuing) {
            if (key(emit - 1) == last_key_) {
                run = emit;
            } else {
                std::int64_t lo = 0, hi = emit - 1;
                while (hi - lo > 1) {
                    const std::int64_t mid = lo + (hi - lo) / 2;
                    (key(mid) == last_key_ ? lo : hi) = mid;
                }
                run = hi;
            }
        }
        std::int64_t k_same = 0;
        if (continuing) {
            if (mode_ == Carry::Seed) {
                k_same = 1;
            } else if (ctx_n > 0) {
                const dstd::Vector<Series> ck = key_columns(ctx_, part_);
                while (k_same < ctx_n &&
                       row_key(ck, ctx_n - 1 - k_same, refusal) == last_key_)
                    ++k_same;
            }
        }
        const std::int64_t shift = e_ - k_same;

        for (SpecState& s : specs_) {
            Series& col = res.columns[result_index(s.info)];
            const bool is_rank = s.kind == Kind::Rank;
            const bool is_dense = s.kind == Kind::Dense;
            if (continuing && run > 0) {
                if (s.kind == Kind::Count && shift != 0) {
                    col = patched(col, run,
                                  [&](std::int64_t v) { return v + shift; });
                } else if (is_rank) {
                    col = patched(col, run, [&](std::int64_t v) {
                        return v == 1 ? s.last_i : v + shift;
                    });
                } else if (is_dense) {
                    col = patched(col, run, [&](std::int64_t v) {
                        return v - 1 + s.last_i;
                    });
                } else if (s.acc == Acc::PostAdd) {
                    if (col.type() == TypeId::Uint64)
                        col = patched(col, run, [&](std::uint64_t v) {
                            steps::SumU64 sum{s.last_u};
                            sum.add(v);
                            if (sum.overflowed)
                                overflow.set("RUNNING_SUM", "uint64");
                            return sum.acc;
                        });
                    else
                        col = patched(col, run, [&](std::int64_t v) {
                            steps::SumI64 sum{s.last_i};
                            sum.add(v);
                            if (sum.overflowed)
                                overflow.set("RUNNING_SUM", "int64");
                            return sum.acc;
                        });
                }
            }
            if (is_rank || is_dense || s.acc == Acc::PostAdd) {
                if (col.type() == TypeId::Uint64)
                    s.last_u = col.data<std::uint64_t>()[emit - 1];
                else
                    s.last_i = col.data<std::int64_t>()[emit - 1];
            }
        }

        if (overflow.hit()) return overflow.error();
        auto natived = native(cols, res, n, emit, continuing, key, refusal);
        if (!natived) return natived;

        const dstd::Vector<std::int64_t> last_row{emit - 1};
        const dstd::Vector<std::int64_t> null_row{-1};
        ctx_.clear();
        if (mode_ == Carry::Seed) {
            for (std::size_t k = 0; k < sch_.size() + aside_.size(); ++k) {
                const bool copy = k >= sch_.size();
                const std::size_t c = copy ? aside_[k - sch_.size()] : k;
                // The copy holds the value so far, the key column a key.
                const bool holds =
                    copy ||
                    std::find(aside_.begin(), aside_.end(), c) == aside_.end();
                const SpecState* acc = nullptr;
                for (const SpecState& s : specs_)
                    if (holds && s.acc != Acc::None &&
                        s.info.value == static_cast<int>(c))
                        acc = &s;
                if (!acc)
                    ctx_.push_back(cols[c].take(last_row).materialize());
                else if (acc->acc == Acc::PostAdd)
                    ctx_.push_back(cols[c].take(null_row).materialize());
                else
                    ctx_.push_back(res.columns[result_index(acc->info)]
                                       .take(last_row)
                                       .materialize());
            }
            ctx_rows_ = 1;
        } else if (range_) {
            range_context(fcols, ctx_n, emit, n, refusal);
        } else {
            const std::int64_t total = ctx_n + emit;
            keep_tail(fcols, total, std::min(before_, total));
        }

        const dstd::String new_last = key(emit - 1);
        std::int64_t start = 0;
        if (key(0) != new_last) {
            std::int64_t lo = 0, hi = emit - 1;
            while (hi - lo > 1) {
                const std::int64_t mid = lo + (hi - lo) / 2;
                (key(mid) == new_last ? hi : lo) = mid;
            }
            start = hi;
        }
        e_ = (start == 0 && continuing) ? e_ + emit : emit - start;
        last_key_ = new_last;
        return {};
    }

    // The context of a range frame: the emitted rows of the partition the next
    // row belongs to whose order value is within the preceding bound of it.
    void range_context(dstd::Span<const Series> fcols, std::int64_t ctx_n,
                       std::int64_t emit, std::int64_t n, KeyRefusal& refusal) {
        const std::int64_t total = ctx_n + emit;
        dstd::Vector<double> ov;
        dstd::Vector<char> miss;
        order_values(fcols[order_.front()], ov, miss);
        const dstd::Vector<Series> pk = key_columns(fcols, part_);
        const std::int64_t target = emit < n ? total : total - 1;
        const dstd::String tkey = row_key(pk, target, refusal);
        std::int64_t keep = 0;
        if (row_key(pk, total - 1, refusal) == tkey) {
            const auto zt = static_cast<std::size_t>(target);
            const bool tmiss = miss[zt] != 0;
            const double thr = ov[zt] - rpre_;
            std::int64_t i = total - 1;
            while (i >= 0 && row_key(pk, i, refusal) == tkey) {
                const auto z = static_cast<std::size_t>(i);
                if (tmiss ? !miss[z] : (!miss[z] && ov[z] < thr)) break;
                --i;
            }
            keep = total - 1 - i;
        }
        // Row frames in the same window read the rows behind the cut by count.
        keep = std::max(keep, std::min(before_, total));
        keep_tail(fcols, total, keep);
    }

    // Keeps the last `keep` of the `total` rows of `fcols` as the context.
    void keep_tail(dstd::Span<const Series> fcols, std::int64_t total,
                   std::int64_t keep) {
        ctx_rows_ = keep;
        if (keep <= 0) return;
        dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(keep));
        std::iota(idx.begin(), idx.end(), total - keep);
        for (const Series& c : fcols) ctx_.push_back(c.take(idx).materialize());
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<std::size_t> part_;
    dstd::Vector<std::size_t> order_;
    dstd::String name_;
    OpDesc op_;
    const dstd::SharedPtr<const OwnedFrameOpArgs> args_;
    // What the kernel runs with: `sch_` and `args_`, or those of set_aside.
    dstd::Vector<dstd::SharedString> kernel_names_ =
        dstd::make_shared_strings(sch_);
    dstd::SharedPtr<const OwnedFrameOpArgs> kernel_args_;
    dstd::SharedPtr<PartitionStats> stats_;
    std::uint64_t budget_;
    std::uint64_t chunk_bytes_;
    bool can_spill_;        // a large partition can be answered from disk
    bool pressed_ = false;  // the governor wants the held rows gone
    // The reservation still counts the rows of the last output.
    bool output_reserved_ = false;
    dstd::UniquePtr<SpilledPartition> large_;
    Governor gov_{"window"};
    dstd::Vector<SpecState> specs_;
    dstd::Vector<Suffix> suffix_;
    // The key columns that a running function reads (set_aside).
    dstd::Vector<std::size_t> aside_;
    bool seq_ = false;
    dstd::UniquePtr<spill::Spool> body_;
    dstd::UniquePtr<spill::Spool> suffix_spool_;
    dstd::UniquePtr<spill::Spool> figures_;
    dstd::UniquePtr<Cursor> figures_reader_;
    dstd::Deque<PartitionStats::Part> figs_buf_;
    dstd::Vector<PartitionStats::Part> seq_parts_;
    PartitionStats::Part carry_part_;
    std::int64_t figs_need_ = 0;
    Carry mode_ = Carry::Aligned;
    std::int64_t before_ = 0;
    std::int64_t after_ = 0;
    bool range_ = false;
    double rpre_ = 0.0;
    double rfol_ = 0.0;
    bool need_tie_ = false;
    bool tie_cut_ = false;
    bool planned_ = false;
    dstd::Vector<Morsel> held_;
    std::int64_t held_rows_ = 0;
    std::uint64_t held_bytes_ = 0;
    dstd::Vector<Series> ctx_;
    std::int64_t ctx_rows_ = 0;
    std::int64_t e_ = 0;
    dstd::String last_key_;
    dstd::String last_order_key_;
    dstd::String why_;
    bool eof_ = false;
    bool need_more_ = false;
    std::uint64_t grow_to_ = 0;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
};

}  // namespace

namespace lazy_internal {

dstd::UniquePtr<Cursor> cutting_window(
    dstd::UniquePtr<Cursor> rows, dstd::Vector<dstd::String> sch,
    dstd::Vector<std::size_t> order, dstd::Vector<WindowSpecInfo> specs,
    dstd::StringView name, const OpDesc& op,
    dstd::SharedPtr<const OwnedFrameOpArgs> args, dstd::Span<const Series> head,
    std::uint64_t budget) {
    auto window = dstd::make_unique<WindowStreamCursor>(
        std::move(rows), std::move(sch), dstd::Vector<std::size_t>{},
        std::move(order), std::move(specs), dstd::String(name), op,
        std::move(args), nullptr, budget);
    if (!window->cuts(head)) return nullptr;
    return window;
}

CursorResult make_window(dstd::UniquePtr<Cursor> in,
                         dstd::Span<const dstd::String> sch,
                         dstd::Span<const Field> in_fields,
                         dstd::StringView name, OpDesc op,
                         dstd::SharedPtr<const OwnedFrameOpArgs> args,
                         std::uint64_t budget) {
    const dstd::Vector<dstd::String>& part = args->strings_at(1);
    const dstd::Vector<dstd::String>& order = args->strings_at(2);
    dstd::Vector<dstd::String> sort_keys = part;
    for (const dstd::String& n : order) sort_keys.push_back(n);
    dstd::Vector<std::size_t> part_idx, order_idx;
    for (const dstd::String& n : part) {
        auto at = require_col(sch, n, "window");
        if (!at) return at.error();
        part_idx.push_back(static_cast<std::size_t>(*at));
    }
    for (const dstd::String& n : order) {
        auto at = require_col(sch, n, "window");
        if (!at) return at.error();
        order_idx.push_back(static_cast<std::size_t>(*at));
    }
    dstd::Vector<WindowSpecInfo> specs = window_specs(*args, sch);
    dstd::UniquePtr<Cursor> source = std::move(in);
    dstd::SharedPtr<PartitionStats> stats = dstd::make_shared<PartitionStats>();
    if (window_needs_stats(specs, *stats, sch, in_fields)) {
        stats->part_cols = part_idx;
        if (stats->by_order) {
            if (order_idx.size() == 1)
                stats->order_col = order_idx.front();
            else
                stats->by_order = false;
        }
        stats->cap_bytes =
            std::max<std::uint64_t>(budget / share::SMALL, 1 << 20);
        if (!stats->sorted)
            source = dstd::make_unique<StatsCursor>(std::move(source), stats);
    } else {
        stats.reset();
    }
    dstd::UniquePtr<Cursor> sorted = std::move(source);
    if (!sort_keys.empty()) {
        auto made = make_sort_merge(
            std::move(sorted),
            dstd::Vector<dstd::String>(sch.begin(), sch.end()), sort_keys,
            dstd::Vector<bool>(sort_keys.size(), false), budget);
        if (!made) return made.error();
        sorted = std::move(*made);
    }
    return dstd::make_unique<WindowStreamCursor>(
        std::move(sorted), dstd::Vector<dstd::String>(sch.begin(), sch.end()),
        std::move(part_idx), std::move(order_idx), std::move(specs),
        dstd::String(name), std::move(op), std::move(args), std::move(stats),
        budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
