// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

bool is_bytes_type(TypeId t) {
    const TypeId p = physical_type(t);
    return p == TypeId::String || p == TypeId::Binary ||
           p == TypeId::LargeString || p == TypeId::LargeBinary;
}

// The bytes one row of some columns takes once gathered. A text column whose
// values are of about one length counts the longest for each row. Other text
// and nested columns are read row by row.
class RowWidths {
   public:
    void add(const Series& c) {
        if (const auto width = byte_width(c.data_type())) {
            fixed_ += *width;
        } else if (is_bytes_type(c.type())) {
            add_text(ColumnReader(c));
        } else if (is_nested(c.type()) && c.encoding() == Encoding::Flat) {
            nested_.push_back(c.share());
        } else if (c.length() > 0) {
            fixed_ += spill::columns_bytes(dstd::Span<const Series>(&c, 1)) /
                      static_cast<std::uint64_t>(c.length());
        }
    }
    std::uint64_t at(std::int64_t i) const {
        std::uint64_t n = fixed_;
        for (const ColumnReader& c : text_)
            if (!c.is_null(i)) n += c.get_bytes(i).size();
        for (const Series& c : nested_) n += spill::range_gather_bytes(c, i, 1);
        return n;
    }

   private:
    void add_text(ColumnReader c) {
        constexpr std::uint64_t SHORT = 64;
        constexpr std::uint64_t SKEW = 4;
        std::uint64_t longest = 0;
        std::uint64_t total = 0;
        for (std::int64_t i = 0; i < c.size(); ++i) {
            if (c.is_null(i)) continue;
            const std::uint64_t n = c.get_bytes(i).size();
            longest = std::max(longest, n);
            total += n;
        }
        fixed_ += sizeof(std::int64_t);
        const auto rows = static_cast<std::uint64_t>(c.size());
        if (longest <= SHORT || longest * rows <= SKEW * total)
            fixed_ += longest;
        else
            text_.push_back(std::move(c));
    }

    std::uint64_t fixed_ = 0;
    dstd::Vector<ColumnReader> text_;
    dstd::Vector<Series> nested_;
};

// One sorted morsel of the right side, or a compact copy of active rows of an
// interval join, in memory or read back from disk. The views read the columns
// of `cols`.
struct Seg {
    dstd::Vector<Series> cols;
    dstd::Vector<ColumnReader> keys;
    dstd::Optional<ColumnReader> t;   // asof time, or interval lo
    dstd::Optional<ColumnReader> hi;  // interval hi
    RowWidths width;                  // of the output columns
    std::int64_t rows = 0;
    std::int64_t live = 0;
    std::uint64_t values = 0;         // the bytes of the columns
    std::uint64_t bytes = 0;          // those and the objects that hold them
    std::int64_t slot = -1;  // its place in the copy that is being made
    bool copy = false;
    bool held = false;       // the active set of an interval join owns it
};
using SegPtr = dstd::SharedPtr<Seg>;

// What a column takes beside its values: its handle, its object and the count
// blocks of its buffers. It is most of a morsel of a few rows.
constexpr std::size_t COLUMN_OBJECT_BYTES =
    sizeof(Series) + sizeof(dftu_series) + 3 * SHARE_BLOCK_BYTES;

void count_bytes(Seg& s, dstd::Span<const Series> cols) {
    // Each column has a view beside it at most.
    constexpr std::size_t COLUMN_AND_VIEW = 2;
    s.values = spill::columns_bytes(cols);
    s.bytes = s.values + sizeof(Seg) + SHARE_BLOCK_BYTES +
              cols.size() * COLUMN_AND_VIEW * COLUMN_OBJECT_BYTES;
}

// The bytes a null row of `dt` takes once gathered: its value, or each child a
// struct or fixed-size list fills for it, and a validity bit.
std::size_t null_row_bytes(const DataType& dt) {
    constexpr std::size_t OFFSET_ROW_BYTES = 16;
    if (const auto w = byte_width(dt)) return *w + 1;
    if (dt.id == TypeId::Struct) {
        std::size_t row = 1;
        for (const Field& f : dt.fields)
            row = dstd::bits::add_sat(row, null_row_bytes(f.type));
        return row;
    }
    if (dt.id == TypeId::FixedSizeList && !dt.fields.empty())
        return dstd::bits::add_sat(
            dstd::bits::mul_sat(
                static_cast<std::size_t>(std::max(dt.fixed_size(), 0)),
                null_row_bytes(dt.fields.front().type)),
            std::size_t{1});
    return OFFSET_ROW_BYTES + 1;
}

// As null_row_bytes of the type of `c`, and the child index its gather makes.
std::size_t null_gather_bytes(const Series& c) {
    return dstd::bits::add_sat(null_row_bytes(c.data_type()),
                               spill::null_child_index_bytes(*c.handle()));
}

// Whether spill::range_gather_bytes() tells what each row of `h` takes: a FLAT
// nested column, with no chunked child that a gather joins whole first.
bool nested_by_row(const dftu_series& h) {
    const auto whole = [](const auto& self, const dftu_series& c) -> bool {
        if (c.encoding == Encoding::Chunked) return false;
        for (const dftu_nested& part : c.nested)
            if (part.series && !self(self, *part.series)) return false;
        return true;
    };
    return is_nested(h.type) && h.encoding == Encoding::Flat && whole(whole, h);
}

struct Held {
    SegPtr seg;
    std::int64_t i = -1;
};

struct Ref {
    const Seg* seg = nullptr;
    std::int64_t i = -1;
};

struct Layout {
    dstd::Vector<std::size_t> lby;
    dstd::Vector<std::size_t> rby;
    std::size_t lt = 0;
    std::size_t rt = 0;
    std::size_t rhi = 0;
    bool has_hi = false;
    dstd::Vector<std::size_t> rout;
    dstd::Vector<Field> rfields;
};

struct LeftBlock {
    Morsel m;
    dstd::Vector<ColumnReader> by;
    dstd::Optional<ColumnReader> t;
    RowWidths width;
};

const Field* field_named(dstd::Span<const Field> fs, dstd::StringView n) {
    const auto it = std::find_if(fs.begin(), fs.end(),
                                 [&](const Field& f) { return f.name == n; });
    return it == fs.end() ? nullptr : &*it;
}

// The type checks of the eager ops, over the fields both plans declare. A type
// that is not known yet (Unknown) is checked when the first morsels arrive.
dstd::Result<void> check_field_types(
    dstd::Span<const Field> lf, dstd::Span<const Field> rf,
    dstd::StringView who, dstd::StringView lt_name, dstd::StringView rt_name,
    dstd::Span<const dstd::String> by,
    dstd::Span<const dstd::String> right_also) {
    const auto known = [](const Field* f) {
        return f && f->type.id != TypeId::Unknown;
    };
    const Field* lt = field_named(lf, lt_name);
    const Field* rt = field_named(rf, rt_name);
    if (known(lt) && known(rt) && lt->type.id != rt->type.id)
        return invalid_argument<"{}: point/ts column types differ">(who);
    for (const dstd::String& n : right_also) {
        const Field* f = field_named(rf, n);
        if (known(lt) && known(f) && f->type.id != lt->type.id)
            return invalid_argument<"{}: point/lo/hi types differ">(who);
    }
    for (const dstd::String& n : by) {
        const Field* l = field_named(lf, n);
        const Field* r = field_named(rf, n);
        if (known(l) && known(r) && l->type.id != r->type.id)
            return invalid_argument<"{}: equi column types differ">(who);
        for (const Field* f : {l, r})
            if (known(f) && !ColumnReader::supports(f->type.id))
                return invalid_argument<
                    "{}: column '{}' of type {} has no order">(
                    who, n, dstd::String(type_name(f->type.id)));
    }
    if (known(lt) &&
        (!ColumnReader::supports(lt->type.id) || is_bytes_type(lt->type.id)))
        return invalid_argument<"{}: time columns must be numeric">(who);
    return {};
}

// The names of the left columns, then of the right columns not in `skip`; a
// right name that is taken gets "_right", and a second clash is an error.
dstd::Result<dstd::Vector<dstd::String>> joined_names(
    dstd::Span<const dstd::String> left, dstd::Span<const dstd::String> right,
    dstd::Span<const dstd::String> skip, dstd::StringView who) {
    dstd::Vector<dstd::String> out(left.begin(), left.end());
    const auto taken = [&](dstd::StringView n) {
        return std::find(out.begin(), out.end(), n) != out.end();
    };
    for (const dstd::String& r : right) {
        if (std::find(skip.begin(), skip.end(), r) != skip.end()) continue;
        dstd::String name = r;
        if (taken(name)) {
            name += "_right";
            if (taken(name))
                return invalid_argument<"{}: output column name collision: {}">(
                    who, name);
        }
        out.push_back(std::move(name));
    }
    return out;
}

// Reads the right side in sorted order, one morsel at a time, as Segs.
class RightFeed {
   public:
    RightFeed(LazyFrame sorted, const Layout& lay,
              dstd::Vector<dstd::String> rsch)
        : plan_(std::move(sorted)), lay_(lay), rsch_(std::move(rsch)) {}

    coro::CoroTask<dstd::Result<bool>> fill(std::int64_t max_rows) {
        while (!seg_ || i_ >= seg_->rows) {
            if (done_) co_return false;
            if (!gen_) gen_.emplace(plan_.stream(max_rows));
            auto next_df = co_await gen_->next();
            if (!next_df) {
                done_ = true;
                seg_.reset();
                if (proto_.empty()) {
                    auto proto = empty_proto();
                    if (!proto) co_return proto.error();
                }
                co_return false;
            }
            if (!*next_df) co_return next_df->error();
            const DataFrame* df = &**next_df;
            auto ordered_cols = ordered(*df);
            if (!ordered_cols) co_return ordered_cols.error();
            dstd::Vector<Series> cols = std::move(*ordered_cols);
            if (proto_.empty()) {
                for (std::size_t c : lay_.rout)
                    add_proto(cols[c].take(dstd::Vector<std::int64_t>{}));
            }
            if (df->num_rows() == 0) continue;
            seg_ = make_seg(std::move(cols), df->num_rows());
            i_ = 0;
            ++morsels_;
        }
        co_return true;
    }

    const SegPtr& seg() const { return seg_; }
    std::int64_t i() const { return i_; }
    void advance() { ++i_; }
    const dstd::Vector<Series>& proto() const { return proto_; }
    // What the output columns take for a left row with no match.
    std::uint64_t null_row() const { return null_row_; }
    // The morsels read so far, which names the one in seg().
    std::int64_t morsels() const { return morsels_; }
    // Lets the plan's stream and its files go. No row comes after it.
    void close() {
        gen_.reset();
        seg_.reset();
        done_ = true;
    }

   private:
    dstd::Result<dstd::Vector<Series>> ordered(const DataFrame& df) {
        if (map_.empty()) {
            for (const dstd::String& n : rsch_) {
                const int at = column_index_of(df.names, n);
                if (at < 0)
                    return common::make_error<
                        "asof: the right plan has no '{}' column">(
                        common::ErrorCode::Internal, n);
                map_.push_back(static_cast<std::size_t>(at));
            }
        }
        dstd::Vector<Series> cols;
        cols.reserve(map_.size());
        for (std::size_t at : map_)
            cols.push_back(df.columns[at].is_flat()
                               ? df.columns[at].share()
                               : df.columns[at].materialize());
        return cols;
    }

    SegPtr make_seg(dstd::Vector<Series> cols, std::int64_t rows) const {
        auto s = dstd::make_shared<Seg>();
        s->rows = rows;
        count_bytes(*s, cols);
        for (std::size_t c : lay_.rby) s->keys.emplace_back(cols[c]);
        s->t.emplace(cols[lay_.rt]);
        if (lay_.has_hi) s->hi.emplace(cols[lay_.rhi]);
        for (std::size_t c : lay_.rout) s->width.add(cols[c]);
        s->cols = std::move(cols);
        return s;
    }

    void add_proto(Series c) {
        null_row_ =
            dstd::bits::add_sat<std::uint64_t>(null_row_, null_gather_bytes(c));
        proto_.push_back(std::move(c));
    }

    dstd::Result<void> empty_proto() {
        for (std::size_t c : lay_.rout) {
            auto column = null_column_of(lay_.rfields[c], 0, "asof",
                                         "the right side has no rows");
            if (!column) return column.error();
            add_proto(std::move(*column));
        }
        return {};
    }

    LazyFrame plan_;
    Layout lay_;
    dstd::Vector<dstd::String> rsch_;
    dstd::Vector<std::size_t> map_;
    dstd::Optional<coro::AsyncGenerator<dstd::Result<DataFrame>>> gen_;
    SegPtr seg_;
    dstd::Vector<Series> proto_;
    std::uint64_t null_row_ = 0;
    std::int64_t morsels_ = 0;
    std::int64_t i_ = 0;
    bool done_ = false;
};

// The shared frame of the two joins: both sides arrive sorted by (by, time),
// the left row by row, the right through RightFeed. A subclass decides, for
// each left row, which right rows pair with it.
class OrderedJoin : public Cursor {
   public:
    OrderedJoin(dstd::UniquePtr<Cursor> left, LazyFrame right_sorted,
                const Layout& lay, dstd::Vector<dstd::String> rsch,
                dstd::Vector<dstd::String> names, std::uint64_t budget,
                dstd::String who)
        : left_(std::move(left)),
          feed_(std::move(right_sorted), lay, std::move(rsch)),
          lay_(lay),
          names_(std::move(names)),
          budget_(budget),
          who_(std::move(who)),
          share_(output_share(budget)) {}

    // An error is given again on each later call, as the state it left cannot
    // give the next rows.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (failed_) co_return *failed_;
        if (ended_) co_return MorselResult(dstd::nullopt);
        MorselResult out;
        {
            auto pulling = pull(max_rows);
            out = co_await std::move(pulling);
        }
        if (!out) failed_ = out.error();
        ended_ = out && !*out;
        if (failed_ || ended_) close();
        co_return out;
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return names_;
    }

   protected:
    // An output row's place in out_left_ and in out_ref_.
    static constexpr std::size_t OUTPUT_INDEX_BYTES =
        sizeof(std::int64_t) + sizeof(Ref);

    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) {
        max_rows_ = max_rows;
        for (;;) {
            if (lb_ && (busy() || li_ < lb_->m.rows) && !full()) {
                auto stepping = step();
                auto stepped = co_await std::move(stepping);
                if (!stepped) co_return stepped.error();
                continue;
            }
            if (!out_left_.empty()) co_return flush();
            if (lb_) {
                lb_.reset();
                continue;
            }
            auto loading = load_left();
            const auto load_left_ok = co_await std::move(loading);
            if (!load_left_ok.has_value()) co_return load_left_ok.error();
            if (!load_left_ok.value()) co_return MorselResult(dstd::nullopt);
        }
    }

    // Lets the inputs, the held rows and every file go. A caller can keep the
    // stream long after its last row.
    virtual void close() {
        left_.reset();
        feed_.close();
        lb_.reset();
        rep_.reset();
        out_left_ = dstd::Vector<std::int64_t>();
        out_ref_ = dstd::Vector<Ref>();
        pinned_ = dstd::Vector<SegPtr>();
        pinned_bytes_ = 0;
        out_bytes_ = 0;
    }

    virtual coro::CoroTask<dstd::Result<void>> step() = 0;
    virtual bool busy() const { return false; }
    // Whether the output leaves before it takes one more row.
    virtual bool full() {
        return out_bytes_ >= share_ || pinned_bytes_ > share_ ||
               out_left_.size() >= static_cast<std::size_t>(max_rows_) ||
               (out_left_.size() == out_left_.capacity() && !grow_output());
    }
    virtual dstd::Result<void> after_flush() { return {}; }

    // Whether left row `r` starts a new by-group; if so the right side moves
    // to the first row whose group is not before it.
    coro::CoroTask<dstd::Result<bool>> enter_group(std::int64_t r) {
        const LeftBlock& L = *lb_;
        if (rep_ && ops::compare_keys(L.by, r, rep_->by, rep_row_) == 0)
            co_return false;
        rep_ = lb_;
        rep_row_ = r;
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            const Seg& s = *feed_.seg();
            if (ops::compare_keys(L.by, r, s.keys, feed_.i()) <= 0) break;
            feed_.advance();
        }
        co_return true;
    }

    bool same_group(const LeftBlock& L, std::int64_t r, const Seg& s,
                    std::int64_t j) const {
        return ops::compare_keys(L.by, r, s.keys, j) == 0;
    }

    // Whether right row `j` of `s` is of left row `r`'s group, has a time, and
    // is not after the time of `r`.
    bool right_due(const LeftBlock& L, std::int64_t r, const Seg& s,
                   std::int64_t j) const {
        return same_group(L, r, s, j) && !s.t->is_missing(j) &&
               s.t->compare(j, *L.t, r) <= 0;
    }

    // Doubles the room of the output index. Under the hard cap the room is
    // asked first, and false means there is none and rows are waiting to leave.
    bool grow_output() {
        constexpr std::size_t FIRST_ROWS = 64;
        const std::size_t rows = std::max(FIRST_ROWS, 2 * out_left_.size());
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            room = memory::detail::current_pool().try_reserve(
                rows * OUTPUT_INDEX_BYTES);
            if (!room && !out_left_.empty()) return false;
        }
        out_left_.reserve(rows);
        out_ref_.reserve(rows);
        return true;
    }

    // `left_bytes` is what the left row takes in the output.
    void push_row(std::int64_t r, Ref ref, std::uint64_t left_bytes) {
        push(r, ref, left_bytes + ref.seg->width.at(ref.i));
    }

    // A left row with no match, whose right columns are null.
    void push_unmatched(std::int64_t r, std::uint64_t left_bytes) {
        push(r, Ref{}, left_bytes + feed_.null_row());
    }

    void push(std::int64_t r, Ref ref, std::uint64_t bytes) {
        if (left_contig_ && !out_left_.empty() && out_left_.back() + 1 != r)
            left_contig_ = false;
        out_left_.push_back(r);
        out_ref_.push_back(ref);
        out_bytes_ += bytes + OUTPUT_INDEX_BYTES;
    }

    void pin(const SegPtr& seg) {
        if (!pinned_.empty() && pinned_.back() == seg) return;
        if (std::find(pinned_.begin(), pinned_.end(), seg) != pinned_.end())
            return;
        pinned_.push_back(seg);
        pinned_bytes_ += seg->bytes;
    }

    coro::CoroTask<dstd::Result<bool>> load_left() {
        for (;;) {
            auto task = left_->next(max_rows_);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return false;
            if (m->rows == 0) continue;
            auto b = dstd::make_shared<LeftBlock>();
            for (std::size_t c : lay_.lby) b->by.emplace_back(m->columns[c]);
            b->t.emplace(m->columns[lay_.lt]);
            for (const Series& c : m->columns) b->width.add(c);
            b->m = std::move(*m);
            lb_ = std::move(b);
            li_ = 0;
            bool filled = false;
            if (!checked_) {
                auto filling = feed_.fill(max_rows_);
                filled = co_await std::move(filling).or_fail();
            }
            if (filled) {
                auto typed = check_types(*lb_, *feed_.seg());
                if (!typed) co_return typed.error();
                checked_ = true;
            }
            co_return true;
        }
    }

    dstd::Result<void> check_types(const LeftBlock& L, const Seg& s) const {
        if (L.t->type() != s.t->type())
            return invalid_argument<"{}: point/ts column types differ">(who_);
        if (s.hi && L.t->type() != s.hi->type())
            return invalid_argument<"{}: point/lo/hi types differ">(who_);
        for (std::size_t k = 0; k < L.by.size(); ++k)
            if (L.by[k].type() != s.keys[k].type())
                return invalid_argument<"{}: equi column types differ">(who_);
        if (L.t->is_bytes())
            return invalid_argument<"{}: time columns must be numeric">(who_);
        return {};
    }

    // The output rows, or as many of the first ones as the hard cap has room
    // for.
    MorselResult flush() {
        std::size_t n = out_left_.size();
        auto out = gather_output(n);
        while (!out && n > 1 && out.error().is(dstd::Condition::OutOfMemory)) {
            n /= 2;
            out = gather_output(n);
        }
        if (!out) return out.error();
        const auto cut = static_cast<std::ptrdiff_t>(n);
        out_left_.erase(out_left_.begin(), out_left_.begin() + cut);
        out_ref_.erase(out_ref_.begin(), out_ref_.begin() + cut);
        out_bytes_ = 0;
        if (!out_left_.empty()) {
            for (std::size_t k = 0; k < out_left_.size(); ++k) {
                const Ref& ref = out_ref_[k];
                out_bytes_ +=
                    OUTPUT_INDEX_BYTES + lb_->width.at(out_left_[k]) +
                    (ref.seg ? ref.seg->width.at(ref.i) : feed_.null_row());
            }
            return MorselResult(std::move(*out));
        }
        pinned_.clear();
        pinned_bytes_ = 0;
        left_contig_ = true;
        auto flushed = after_flush();
        if (!flushed) return flushed.error();
        return MorselResult(std::move(*out));
    }

    dstd::Result<Morsel> gather_output(std::size_t n) const {
        const auto left = dstd::Span<const std::int64_t>(out_left_).first(n);
        const auto right = dstd::Span<const Ref>(out_ref_).first(n);
        Morsel out;
        out.rows = static_cast<std::int64_t>(n);
        const Morsel& lm = lb_->m;
        if (left_contig_) {
            auto part = try_slice_morsel(lm, left.front(), out.rows);
            if (!part) return part.error();
            out.columns = std::move(part->columns);
        } else {
            // Under the hard cap the left rows' gather is asked first.
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                std::size_t need = 0;
                for (const Series& c : lm.columns) {
                    if (is_bytes_type(c.type())) {
                        const ColumnReader text(c);
                        for (const std::int64_t r : left)
                            need =
                                dstd::bits::add_sat(need, text_bytes(text, r));
                        continue;
                    }
                    need = dstd::bits::add_sat(
                        need, spill::take_bytes(
                                  c, n, static_cast<std::size_t>(lm.rows)));
                }
                room = memory::detail::current_pool().try_reserve(need);
                if (!room)
                    return dstd::Unexpected(
                        dstd::Error::from_format<"{}: no memory for {} bytes "
                                                 "of left rows">(
                            dstd::Condition::OutOfMemory, who_, need));
            }
            for (const Series& c : lm.columns)
                out.columns.push_back(c.take(left));
        }
        auto gathered = gather(right, lay_.rout);
        if (!gathered) return gathered.error();
        for (Series& c : *gathered) out.columns.push_back(std::move(c));
        return out;
    }

    // What row `i` of a text column takes once gathered: its value, its offset
    // and a view.
    static std::size_t text_bytes(const ColumnReader& c, std::int64_t i) {
        constexpr std::size_t TEXT_ROW_INDEX = 8 + 16;
        return TEXT_ROW_INDEX +
               (i < 0 || c.is_null(i) ? 0 : c.get_bytes(i).size());
    }

    // The right rows of an output or a page by the segment they are in.
    struct Groups {
        dstd::Vector<const Seg*> segs;
        dstd::Vector<std::int64_t> counts;  // the rows in each segment
        dstd::Vector<std::int64_t> which;   // -1 for a row with no match
        std::size_t nulls = 0;
    };

    static Groups group_rows(dstd::Span<const Ref> refs) {
        Groups g;
        g.which.resize(refs.size(), -1);
        const Seg* last = nullptr;
        std::int64_t last_id = -1;
        std::int64_t matched = 0;
        // The rows before the run of `last`, so a run adds to its count once.
        std::int64_t counted = 0;
        for (std::size_t j = 0; j < refs.size(); ++j) {
            const Seg* s = refs[j].seg;
            if (!s) continue;
            if (s != last) {
                if (last)
                    g.counts[static_cast<std::size_t>(last_id)] +=
                        matched - counted;
                counted = matched;
                const auto it = std::find(g.segs.begin(), g.segs.end(), s);
                last_id = it - g.segs.begin();
                if (it == g.segs.end()) {
                    g.segs.push_back(s);
                    g.counts.push_back(0);
                }
                last = s;
            }
            g.which[j] = last_id;
            ++matched;
        }
        if (last)
            g.counts[static_cast<std::size_t>(last_id)] += matched - counted;
        g.nulls = refs.size() - static_cast<std::size_t>(matched);
        return g;
    }

    dstd::Result<memory::Reservation> ask(std::size_t need) const {
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"{}: no memory for {} bytes of right "
                                         "rows">(dstd::Condition::OutOfMemory,
                                                 who_, need));
        return room;
    }

    // Under the hard cap the copies of the grouped rows `refs` are asked first:
    // a take from each segment, their join and the take into the output order.
    dstd::Result<memory::Reservation> gather_room(
        const Groups& g, dstd::Span<const Ref> refs,
        dstd::Span<const std::size_t> cols) const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        constexpr std::size_t GATHER_COPIES = 3;
        std::size_t need =
            mul_sat(mul_sat(g.segs.size(), cols.size()), COLUMN_OBJECT_BYTES);
        for (std::size_t at = 0; at < cols.size(); ++at) {
            const std::size_t k = cols[at];
            const Series& like =
                g.segs.empty() ? feed_.proto()[at] : g.segs.front()->cols[k];
            std::size_t col = mul_sat(null_gather_bytes(like), g.nulls);
            if (is_bytes_type(like.type())) {
                dstd::Vector<ColumnReader> text;
                text.reserve(g.segs.size());
                for (const Seg* s : g.segs) text.emplace_back(s->cols[k]);
                for (std::size_t j = 0; j < refs.size(); ++j)
                    if (g.which[j] >= 0)
                        col = add_sat(
                            col, text_bytes(
                                     text[static_cast<std::size_t>(g.which[j])],
                                     refs[j].i));
            } else if (std::all_of(
                           g.segs.begin(), g.segs.end(), [&](const Seg* s) {
                               return nested_by_row(*s->cols[k].handle());
                           })) {
                for (const Ref& ref : refs)
                    if (ref.seg)
                        col = add_sat(col, spill::range_gather_bytes(
                                               ref.seg->cols[k], ref.i, 1));
            } else {
                for (std::size_t s = 0; s < g.segs.size(); ++s)
                    col = add_sat(
                        col, spill::take_bytes(
                                 g.segs[s]->cols[k],
                                 static_cast<std::size_t>(g.counts[s]),
                                 static_cast<std::size_t>(g.segs[s]->rows)));
            }
            need = add_sat(need, mul_sat(col, GATHER_COPIES));
        }
        return ask(need);
    }

    // The rows `refs` of the columns `cols`, which are the output columns, or
    // any others when every row has a match.
    dstd::Result<dstd::Vector<Series>> gather(
        dstd::Span<const Ref> refs, dstd::Span<const std::size_t> cols) const {
        // Of each row its group, its place in it and in the output, and at most
        // one group and its count.
        constexpr std::size_t ROW_INDEXES = 5;
        const std::size_t n = refs.size();
        memory::Reservation index_room;
        if (memory::explicit_hard_cap() != 0) {
            auto asked = ask(n * ROW_INDEXES * sizeof(std::int64_t));
            if (!asked) return asked.error();
            index_room = std::move(*asked);
        }
        Groups g = group_rows(refs);
        auto room = gather_room(g, refs, cols);
        if (!room) return room.error();
        const dstd::Vector<const Seg*>& segs = g.segs;
        const dstd::Vector<std::int64_t>& which = g.which;
        dstd::Vector<Series> out;
        out.reserve(cols.size());
        if (segs.size() <= 1) {
            dstd::Vector<std::int64_t> idx(n);
            for (std::size_t j = 0; j < n; ++j)
                idx[j] = which[j] < 0 ? -1 : refs[j].i;
            for (std::size_t k = 0; k < cols.size(); ++k)
                out.push_back(segs.empty() ? feed_.proto()[k].take(idx)
                                           : segs[0]->cols[cols[k]].take(idx));
            return out;
        }
        dstd::Vector<dstd::Vector<std::int64_t>> per(segs.size());
        // The counts become the first place of each group in the join.
        dstd::Vector<std::int64_t>& base = g.counts;
        std::int64_t acc = 0;
        for (std::size_t s = 0; s < segs.size(); ++s) {
            per[s].reserve(static_cast<std::size_t>(base[s]));
            const std::int64_t cnt = base[s];
            base[s] = acc;
            acc += cnt;
        }
        dstd::Vector<std::int64_t> perm(n, -1);
        for (std::size_t j = 0; j < n; ++j) {
            if (which[j] < 0) continue;
            const auto s = static_cast<std::size_t>(which[j]);
            perm[j] = base[s] + static_cast<std::int64_t>(per[s].size());
            per[s].push_back(refs[j].i);
        }
        for (std::size_t k = 0; k < cols.size(); ++k) {
            dstd::Vector<Series> pieces;
            pieces.reserve(segs.size());
            for (std::size_t s = 0; s < segs.size(); ++s)
                pieces.push_back(segs[s]->cols[cols[k]].take(per[s]));
            dstd::Vector<const Series*> ptrs;
            for (const Series& p : pieces) ptrs.push_back(&p);
            auto joined = concat_columns(ptrs);
            if (!joined) return joined.error();
            pieces.clear();
            out.push_back(joined->take(perm));
        }
        return out;
    }

    dstd::UniquePtr<Cursor> left_;
    RightFeed feed_;
    Layout lay_;
    dstd::Vector<dstd::String> names_;
    std::uint64_t budget_;
    dstd::String who_;
    // What the output rows may take, and the right morsels they point into.
    std::uint64_t share_;
    std::int64_t max_rows_ = 0;
    dstd::Optional<dstd::Error> failed_;
    bool ended_ = false;

    dstd::SharedPtr<LeftBlock> lb_;
    std::int64_t li_ = 0;
    dstd::SharedPtr<LeftBlock> rep_;
    std::int64_t rep_row_ = 0;
    bool checked_ = false;

    dstd::Vector<std::int64_t> out_left_;
    dstd::Vector<Ref> out_ref_;
    bool left_contig_ = true;
    dstd::Vector<SegPtr> pinned_;
    std::uint64_t pinned_bytes_ = 0;
    std::uint64_t out_bytes_ = 0;
};

// Each left row takes the one right row nearest to it in time within its
// by-group. The right rows at or before the left time are consumed as the left
// time grows, and only the first and the last row of the latest equal-time run
// are kept.
class AsofCursor final : public OrderedJoin {
   public:
    AsofCursor(dstd::UniquePtr<Cursor> left, LazyFrame right_sorted,
               const Layout& lay, dstd::Vector<dstd::String> rsch,
               dstd::Vector<dstd::String> names, std::uint64_t budget,
               AsofDirection direction, dstd::Optional<double> tolerance)
        : OrderedJoin(std::move(left), std::move(right_sorted), lay,
                      std::move(rsch), std::move(names), budget, "asof"),
          direction_(direction),
          tolerance_(tolerance) {}

   protected:
    coro::CoroTask<dstd::Result<void>> step() override {
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_++;
        const std::uint64_t left_bytes = L.width.at(r);
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        if (enter_group_ok) {
            have_back_ = false;
            back_first_ = back_last_ = Held{};
        }
        if (L.t->is_missing(r)) {
            push_unmatched(r, left_bytes);
            co_return dstd::Result<void>{};
        }
        const ColumnReader& lt = *L.t;
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            const SegPtr& s = feed_.seg();
            const std::int64_t j = feed_.i();
            if (!right_due(L, r, *s, j)) break;
            if (!have_back_ ||
                back_last_.seg->t->compare(back_last_.i, *s->t, j) != 0)
                back_first_ = Held{s, j};
            back_last_ = Held{s, j};
            have_back_ = true;
            feed_.advance();
        }
        Held fwd;
        if (direction_ != AsofDirection::Backward) {
            if (have_back_ &&
                back_last_.seg->t->compare(back_last_.i, lt, r) == 0) {
                fwd = back_first_;
            } else {
                auto filling = feed_.fill(max_rows_);
                const bool filled = co_await std::move(filling).or_fail();
                if (filled) {
                    const SegPtr& s = feed_.seg();
                    const std::int64_t j = feed_.i();
                    if (same_group(L, r, *s, j) && !s->t->is_missing(j))
                        fwd = Held{s, j};
                }
            }
        }
        const Held* cand = nullptr;
        if (direction_ == AsofDirection::Backward) {
            if (have_back_) cand = &back_last_;
        } else if (direction_ == AsofDirection::Forward) {
            if (fwd.seg) cand = &fwd;
        } else if (!have_back_) {
            if (fwd.seg) cand = &fwd;
        } else if (!fwd.seg) {
            cand = &back_last_;
        } else {
            cand = ops::closer_or_equal(lt, r, *back_last_.seg->t, back_last_.i,
                                        *fwd.seg->t, fwd.i)
                       ? &back_last_
                       : &fwd;
        }
        if (cand && (!tolerance_ ||
                     ops::within(lt, r, *cand->seg->t, cand->i, *tolerance_))) {
            pin(cand->seg);
            push_row(r, Ref{cand->seg.get(), cand->i}, left_bytes);
        } else {
            push_unmatched(r, left_bytes);
        }
        co_return dstd::Result<void>{};
    }

    void close() override {
        have_back_ = false;
        back_first_ = Held{};
        back_last_ = Held{};
        OrderedJoin::close();
    }

   private:
    AsofDirection direction_;
    dstd::Optional<double> tolerance_;
    bool have_back_ = false;
    Held back_first_;
    Held back_last_;
};

// Each left point pairs with every right interval [lo, hi] that holds it in
// its by-group, in feed order (lo, hi, right position). The active set is the
// intervals that have started and not ended. Past its share of the budget it
// goes to a run file, which each later point reads page by page.
class IntervalCursor final : public OrderedJoin {
   public:
    IntervalCursor(dstd::UniquePtr<Cursor> left, LazyFrame right_sorted,
                   const Layout& lay, dstd::Vector<dstd::String> rsch,
                   dstd::Vector<dstd::String> names, std::uint64_t budget,
                   bool outer)
        : OrderedJoin(std::move(left), std::move(right_sorted), lay,
                      std::move(rsch), std::move(names), budget, "interval"),
          outer_(outer),
          kept_(lay_.rout) {
        kept_.push_back(lay_.rhi);
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

   protected:
    void close() override {
        active_ = dstd::Vector<Entry>();
        ordered_ = dstd::Vector<Entry>();
        chunks_ = dstd::Vector<SegPtr>();
        chunk_bytes_ = morsel_bytes_ = 0;
        drop_run();
        dir_.reset();
        gov_.spilled(0);
        OrderedJoin::close();
    }

    bool busy() const override { return scanning_ || emitting_; }

    // Pairs point into the morsels the feed left, so only a flush lets a
    // sweep copy their rows out or write them.
    bool full() override {
        return OrderedJoin::full() || (!out_left_.empty() && wants_flush());
    }

    dstd::Result<void> after_flush() override { return relieve(); }

    coro::CoroTask<dstd::Result<void>> step() override {
        if (scanning_) {
            auto scanning = scan_run();
            auto scanned = co_await std::move(scanning);
            if (!scanned || scanning_) co_return scanned;
        }
        if (emitting_) {
            emit_more();
            co_return dstd::Result<void>{};
        }
        if (out_left_.empty() &&
            (relieve_ || chunks_.size() > sweep_at_ || left_bytes() > share_)) {
            auto relieved = relieve();
            if (!relieved) co_return relieved;
            sweep_at_ = 2 * chunks_.size() + 64;
        }
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_;
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        if (enter_group_ok) {
            for (const SegPtr& c : chunks_) c->live = 0;
            active_.clear();
            ordered_.clear();
            dirty_ = true;
            drop_run();
        }
        const bool has_point = !L.t->is_missing(r);
        if (has_point) {
            while (!active_.empty() && active_.front().seg->hi->compare(
                                           active_.front().i, *L.t, r) < 0) {
                std::pop_heap(active_.begin(), active_.end(), hi_greater);
                --active_.back().seg->live;
                active_.pop_back();
                dirty_ = true;
            }
            auto admitting = admit(L, r);
            const auto admitted = co_await std::move(admitting).or_fail();
            // The rows wait for room, and the point comes again after it.
            if (!admitted) co_return dstd::Result<void>{};
            if (run_ && 2 * run_->live < run_->rows) {
                if (!out_left_.empty()) {
                    relieve_ = true;
                    co_return dstd::Result<void>{};
                }
                auto compacting = compact(L, r);
                auto compacted = co_await std::move(compacting);
                if (!compacted) co_return compacted;
            }
        }
        ++li_;
        emit_row_ = r;
        emit_bytes_ = L.width.at(r);
        if (!has_point || (active_.empty() && !run_)) {
            if (outer_) push_unmatched(r, emit_bytes_);
            co_return dstd::Result<void>{};
        }
        if (dirty_) {
            ordered_ = active_;
            std::sort(ordered_.begin(), ordered_.end(), earlier);
            dirty_ = false;
        }
        emit_pos_ = 0;
        emitting_ = true;
        matched_ = !active_.empty();
        if (run_) {
            auto opened = open_scan();
            if (!opened) co_return opened;
            auto scanning = scan_run();
            auto scanned = co_await std::move(scanning);
            if (!scanned || scanning_) co_return scanned;
        }
        emit_more();
        co_return dstd::Result<void>{};
    }

   private:
    struct Entry {
        Seg* seg;
        std::int64_t i;
        std::int64_t pos;
    };

    // The active rows on disk, in feed order and all before those in memory.
    struct Run {
        dstd::Path path;
        spill::Writer writer;
        std::int64_t rows = 0;
        // The rows the last scan found live and those written after it.
        std::int64_t live = 0;
    };

    // The size of a page on disk, that of a sort run.
    static constexpr std::uint64_t PAGE_BYTES = 128 * 1024;
    // An entry is in active_ and in ordered_.
    static constexpr std::uint64_t ENTRY_BYTES = 2 * sizeof(Entry);

    // Lambdas, as a sort does not inline a call through a function pointer.
    static constexpr auto hi_greater = [](const Entry& x, const Entry& y) {
        return x.seg->hi->compare(x.i, *y.seg->hi, y.i) > 0;
    };
    static constexpr auto earlier = [](const Entry& x, const Entry& y) {
        return x.pos < y.pos;
    };

    bool wants_flush() const { return relieve_ || left_bytes() > share_; }

    void emit_more() {
        // As full(), but no pair that is added here changes this part of it.
        const bool flush_first = wants_flush();
        while (emit_pos_ < ordered_.size() && !OrderedJoin::full() &&
               !(flush_first && !out_left_.empty())) {
            const Entry& e = ordered_[emit_pos_++];
            push_row(emit_row_, Ref{e.seg, e.i}, emit_bytes_);
        }
        if (emit_pos_ < ordered_.size()) return;
        emitting_ = false;
        if (!matched_ && outer_) push_unmatched(emit_row_, emit_bytes_);
    }

    std::uint64_t feed_bytes() const {
        return feed_.seg() && feed_.seg()->held ? feed_.seg()->bytes : 0;
    }

    // The right morsels the feed left that active rows still point into.
    std::uint64_t left_bytes() const { return morsel_bytes_ - feed_bytes(); }

    // What a spill of the active rows frees.
    std::uint64_t held_bytes() const {
        return chunk_bytes_ - feed_bytes() + active_.capacity() * ENTRY_BYTES;
    }

    // The part of held_bytes() that a copy of the live rows keeps.
    std::uint64_t live_bytes() const {
        std::uint64_t n = active_.size() * ENTRY_BYTES;
        for (const SegPtr& c : chunks_)
            n += c->values / static_cast<std::uint64_t>(c->rows) *
                 static_cast<std::uint64_t>(c->live);
        return n;
    }

    void hold(const SegPtr& s) {
        if (s->held) return;
        s->held = true;
        chunk_bytes_ += s->bytes;
        if (!s->copy) morsel_bytes_ += s->bytes;
        chunks_.push_back(s);
    }

    template <class Drop>
    void drop_chunks(Drop drop) {
        const auto keep = std::remove_if(chunks_.begin(), chunks_.end(),
                                         [&](const SegPtr& c) {
                                             if (!drop(*c)) return false;
                                             c->held = false;
                                             chunk_bytes_ -= c->bytes;
                                             if (!c->copy)
                                                 morsel_bytes_ -= c->bytes;
                                             return true;
                                         });
        chunks_.erase(keep, chunks_.end());
    }

    // Drops the dead rows of the right morsels the feed left, or writes the
    // active rows to disk when they need more than their share. Runs only with
    // no pending pairs.
    dstd::Result<void> relieve() {
        relieve_ = false;
        bool asked = std::exchange(asked_, false);
        drop_chunks([](const Seg& c) { return c.live == 0; });
        // Entries of rows that ended give their room back before a spill.
        if (!emitting_ && held_bytes() > share_ &&
            2 * active_.size() < active_.capacity()) {
            ordered_ = dstd::Vector<Entry>();
            dirty_ = true;
            const bool capped = memory::explicit_hard_cap() != 0;
            memory::Reservation room;
            if (capped) {
                // The old entries are more than both new lists take, and go
                // before the second one is made.
                room = memory::detail::current_pool().try_reserve(
                    active_.size() * sizeof(Entry));
            }
            if (!capped || room) {
                dstd::shrink_to_fit(active_);
                // The next point fills it without asking.
                ordered_.reserve(active_.size());
            } else {
                asked = true;
            }
        }
        const bool over = held_bytes() > share_;
        // The rows a point is emitting stay where they are.
        if (!emitting_ && (asked || (over && live_bytes() > share_ / 2)))
            return spill_active();
        auto copied = copy_active();
        if (!copied.has_value()) return copied.error();
        if (!emitting_ && (!*copied || held_bytes() > share_))
            return spill_active();
        return {};
    }

    // Copies the active rows of the morsels the feed left, and of mostly dead
    // copies, into one copy. False when the hard cap has no room for it.
    dstd::Result<bool> copy_active() {
        dstd::Vector<Seg*> from;
        for (const SegPtr& c : chunks_)
            if (c != feed_.seg() && (!c->copy || 2 * c->live < c->rows)) {
                c->slot = static_cast<std::int64_t>(from.size());
                from.push_back(c.get());
            }
        if (from.empty()) return true;
        auto copied = copy_from(from);
        for (Seg* s : from) s->slot = -1;
        if (copied && *copied) {
            drop_chunks([](const Seg& c) { return c.live == 0; });
            hold(*copied);
        }
        if (!copied) return copied.error();
        return *copied != nullptr;
    }

    // The copy, with the active rows moved to it, or null without room.
    dstd::Result<SegPtr> copy_from(dstd::Span<Seg* const> from) {
        std::int64_t total = 0;
        for (const Seg* s : from) total += s->live;
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            // The pieces and their join.
            constexpr std::size_t FLAT_COPIES = 2;
            // Those and the take that makes the null rows of a struct.
            constexpr std::size_t NESTED_COPIES = 3;
            // The rows taken from a segment and their first place.
            constexpr std::size_t SEGMENT_INDEX =
                sizeof(dstd::Vector<std::int64_t>) + sizeof(std::int64_t);
            std::size_t need = dstd::bits::add_sat(
                dstd::bits::mul_sat(static_cast<std::size_t>(total),
                                    sizeof(std::int64_t)),
                dstd::bits::mul_sat(
                    from.size(),
                    SEGMENT_INDEX + kept_.size() * COLUMN_OBJECT_BYTES));
            // A nested column counts the rows that are copied, so a wide row
            // that ended asks for nothing.
            const auto add = [&](std::size_t bytes, std::size_t copies) {
                need = dstd::bits::add_sat(need,
                                           dstd::bits::mul_sat(bytes, copies));
            };
            dstd::Vector<std::size_t> by_row;
            for (std::size_t c : kept_) {
                const bool nested = is_nested(from.front()->cols[c].type());
                // The row index of that take.
                if (nested)
                    add(sizeof(std::int64_t), static_cast<std::size_t>(total));
                if (std::all_of(from.begin(), from.end(), [&](const Seg* s) {
                        return nested_by_row(*s->cols[c].handle());
                    })) {
                    by_row.push_back(c);
                    continue;
                }
                for (const Seg* s : from)
                    add(dstd::bits::add_sat(
                            spill::part_flat_bytes(
                                s->cols[c], static_cast<std::size_t>(s->live),
                                static_cast<std::size_t>(s->rows)),
                            spill::child_index_bytes(s->cols[c])),
                        nested ? NESTED_COPIES : FLAT_COPIES);
            }
            if (!by_row.empty())
                for (const Entry& e : active_)
                    if (e.seg->slot >= 0)
                        for (std::size_t c : by_row)
                            add(spill::range_gather_bytes(e.seg->cols[c], e.i,
                                                          1),
                                NESTED_COPIES);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return SegPtr();
        }
        dstd::Vector<dstd::Vector<std::int64_t>> rows(from.size());
        for (std::size_t k = 0; k < from.size(); ++k)
            rows[k].reserve(static_cast<std::size_t>(from[k]->live));
        for (const Entry& e : active_)
            if (e.seg->slot >= 0)
                rows[static_cast<std::size_t>(e.seg->slot)].push_back(e.i);
        dstd::Vector<std::int64_t> base(from.size(), 0);
        std::int64_t at = 0;
        for (std::size_t k = 0; k < from.size(); ++k) {
            std::sort(rows[k].begin(), rows[k].end());
            base[k] = at;
            at += static_cast<std::int64_t>(rows[k].size());
        }
        dstd::Vector<Series> cols;
        for (std::size_t col : kept_) {
            dstd::Vector<Series> pieces;
            pieces.reserve(from.size());
            for (std::size_t k = 0; k < from.size(); ++k) {
                Series piece = from[k]->cols[col].take(rows[k]);
                // A text view would keep the text of the dead rows too.
                pieces.push_back(piece.is_flat() ? std::move(piece)
                                                 : piece.materialize());
            }
            if (pieces.size() == 1) {
                cols.push_back(std::move(pieces.front()));
                continue;
            }
            dstd::Vector<const Series*> ptrs;
            for (const Series& p : pieces) ptrs.push_back(&p);
            auto joined = concat_columns(ptrs);
            if (!joined) return joined.error();
            cols.push_back(std::move(*joined));
        }
        SegPtr c = make_copy(std::move(cols), total);
        c->live = total;
        const auto move = [&](Entry& e) {
            if (e.seg->slot < 0) return;
            const auto k = static_cast<std::size_t>(e.seg->slot);
            const dstd::Vector<std::int64_t>& v = rows[k];
            e.i = base[k] +
                  (std::lower_bound(v.begin(), v.end(), e.i) - v.begin());
            e.seg = c.get();
        };
        for (Entry& e : active_) move(e);
        if (emitting_) {
            for (Entry& e : ordered_) move(e);
        } else {
            ordered_.clear();
            dirty_ = true;
        }
        for (Seg* s : from) s->live = 0;
        return c;
    }

    // A Seg over the kept columns only.
    SegPtr make_copy(dstd::Vector<Series> kept, std::int64_t rows) const {
        auto s = dstd::make_shared<Seg>();
        s->rows = rows;
        s->copy = true;
        count_bytes(*s, kept);
        s->cols.resize(lay_.rfields.size());
        for (std::size_t k = 0; k < kept_.size(); ++k)
            s->cols[kept_[k]] = std::move(kept[k]);
        s->hi.emplace(s->cols[lay_.rhi]);
        for (std::size_t c : lay_.rout) s->width.add(s->cols[c]);
        return s;
    }

    // Appends every active row in memory to the run, oldest first.
    dstd::Result<void> spill_active() {
        if (!active_.empty()) {
            if (!run_) {
                if (!dir_) {
                    auto dir = spill::Dir::create();
                    if (!dir) return dir.error();
                    dir_ = std::move(*dir);
                }
                dstd::Path path = dir_->run_path(dir_->next_run());
                auto writer = spill::Writer::open(path);
                if (!writer) return writer.error();
                run_.emplace(Run{std::move(path), std::move(*writer)});
            }
            std::sort(active_.begin(), active_.end(), earlier);
            // The page takes the room that ordered_ gives back.
            ordered_ = dstd::Vector<Entry>();
            dstd::Vector<Ref> page;
            page.reserve(std::min<std::size_t>(active_.size(),
                                               PAGE_BYTES / sizeof(Ref) + 1));
            std::uint64_t bytes = 0;
            for (const Entry& e : active_) {
                page.push_back(Ref{e.seg, e.i});
                bytes += e.seg->width.at(e.i) + sizeof(Ref);
                if (bytes < PAGE_BYTES) continue;
                auto wrote = write_page(page);
                if (!wrote) return wrote;
                page.clear();
                bytes = 0;
            }
            auto wrote = write_page(page);
            if (!wrote) return wrote;
        }
        active_ = dstd::Vector<Entry>();
        ordered_ = dstd::Vector<Entry>();
        dirty_ = true;
        drop_chunks([](Seg& c) {
            c.live = 0;
            return true;
        });
        gov_.spilled(0);
        return {};
    }

    dstd::Result<void> write_page(dstd::Span<const Ref> rows) {
        if (rows.empty()) return {};
        auto cols = gather(rows, kept_);
        if (!cols) return cols.error();
        const auto n = static_cast<std::int64_t>(rows.size());
        auto wrote = run_->writer.write(*cols, n);
        if (!wrote) return wrote;
        run_->rows += n;
        run_->live += n;
#if DFTRACER_UTILS_TEST_PROBES
        g_interval_pages_written.fetch_add(1, std::memory_order_relaxed);
#endif
        return {};
    }

    void drop_run() {
        page_.reset();
        reader_.reset();
        if (run_) dir_->remove_run(run_->path);
        run_.reset();
    }

    // Starts reading the run from its first page.
    dstd::Result<void> open_scan() {
        page_.reset();
        scan_live_ = 0;
        scanning_ = true;
        const std::uint64_t size = run_->writer.bytes();
        if (reader_ && read_size_ == size) return reader_->seek(0);
        auto reader = spill::Reader::open(run_->path);
        if (!reader) return reader.error();
        reader_ = std::move(*reader);
        read_size_ = size;
        return {};
    }

    // The next page of `from`, or null at its end.
    coro::CoroTask<dstd::Result<SegPtr>> read_page(spill::Reader& from) {
        auto reading = from.next(max_rows_);
        auto m = co_await std::move(reading).or_fail();
        if (!m) co_return SegPtr();
#if DFTRACER_UTILS_TEST_PROBES
        g_interval_pages_read.fetch_add(1, std::memory_order_relaxed);
#endif
        co_return make_copy(std::move(m->columns), m->rows);
    }

    // Pairs the point with the rows on disk until the output is full or the run
    // ends.
    coro::CoroTask<dstd::Result<void>> scan_run() {
        const ColumnReader& point = *lb_->t;
        for (;;) {
            if (!page_ || page_i_ >= page_->rows) {
                // The last page goes before the next one is read, also when
                // only the rows waiting to leave still hold it.
                page_.reset();
                if (full()) co_return dstd::Result<void>{};
                auto reading = read_page(*reader_);
                auto page = co_await std::move(reading);
                if (!page && !out_left_.empty() &&
                    page.error().is(dstd::Condition::OutOfMemory)) {
                    relieve_ = true;
                    co_return dstd::Result<void>{};
                }
                if (!page) co_return page.error();
                page_ = std::move(*page);
                page_i_ = 0;
                if (!page_) break;
            }
            for (; page_i_ < page_->rows; ++page_i_) {
                if (page_->hi->compare(page_i_, point, emit_row_) < 0) continue;
                if (full()) co_return dstd::Result<void>{};
                pin(page_);
                push_row(emit_row_, Ref{page_.get(), page_i_}, emit_bytes_);
                ++scan_live_;
            }
        }
        scanning_ = false;
        run_->live = scan_live_;
        matched_ = matched_ || scan_live_ > 0;
        if (scan_live_ == 0) drop_run();
        co_return dstd::Result<void>{};
    }

    // Takes the live rows of the run through the active set again, so what is
    // left of them is in memory or in a new run. Runs only with no pending
    // pairs.
    coro::CoroTask<dstd::Result<void>> compact(const LeftBlock& L,
                                               std::int64_t r) {
        // The rows in memory are later than those on disk.
        auto spilled = spill_active();
        if (!spilled) co_return spilled;
        page_.reset();
        reader_.reset();
        const Run old = std::move(*run_);
        run_.reset();
        auto opened = spill::Reader::open(old.path);
        if (!opened) co_return opened.error();
        const dstd::UniquePtr<spill::Reader> reader = std::move(*opened);
        for (;;) {
            auto reading = read_page(*reader);
            auto read = co_await std::move(reading);
            if (!read && !active_.empty() &&
                read.error().is(dstd::Condition::OutOfMemory)) {
                spilled = spill_active();
                if (!spilled) co_return spilled;
                auto again = read_page(*reader);
                read = co_await std::move(again);
            }
            if (!read) co_return read.error();
            const SegPtr page = std::move(*read);
            if (!page) break;
            for (std::int64_t i = 0; i < page->rows; ++i) {
                if (page->hi->compare(i, *L.t, r) < 0) continue;
                auto added = add_active(page, i);
                if (added.has_value() && !*added) {
                    spilled = spill_active();
                    if (!spilled) co_return spilled;
                    added = add_active(page, i);
                }
                if (!added.has_value()) co_return added.error();
            }
            if (!has_room()) {
                auto relieved = relieve();
                if (!relieved) co_return relieved;
            }
        }
        dir_->remove_run(old.path);
#if DFTRACER_UTILS_TEST_PROBES
        g_interval_compactions.fetch_add(1, std::memory_order_relaxed);
#endif
        co_return dstd::Result<void>{};
    }

    // Whether the active set can take more rows before a relieve().
    bool has_room() {
        const std::uint64_t held = held_bytes();
        if (held == 0) return true;
        if (held > share_) return false;
        if (memory::explicit_hard_cap() != 0) {
            // The heap counts the held rows, so this asks for the room that the
            // sorts and the next page need beside them.
            asked_ = !memory::detail::current_pool().try_reserve(held);
        } else {
            if (2 * held < gov_.reserved()) gov_.spilled(held);
            asked_ = gov_.check(held) != 0;
        }
        return !asked_;
    }

    // Makes row `i` of `s` active. False when the share or the hard cap has no
    // room for its entry until the active rows are written.
    dstd::Result<bool> add_active(const SegPtr& s, std::int64_t i) {
        if (active_.size() == active_.capacity()) {
            constexpr std::size_t FIRST_ENTRIES = 64;
            std::size_t n = std::max(FIRST_ENTRIES, 2 * active_.size());
            if (!active_.empty()) {
                const std::uint64_t used = chunk_bytes_ - feed_bytes();
                n = std::min<std::uint64_t>(
                    n, used < share_ ? (share_ - used) / ENTRY_BYTES : 0);
                if (n <= active_.size()) return false;
            }
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                const std::size_t need = n * ENTRY_BYTES;
                room = memory::detail::current_pool().try_reserve(need);
                if (!room && !active_.empty()) return false;
                if (!room)
                    return dstd::Unexpected(
                        dstd::Error::from_format<
                            "{}: no memory for {} bytes of active rows">(
                            dstd::Condition::OutOfMemory, who_, need));
            }
            active_.reserve(n);
            ordered_.reserve(n);
        }
        hold(s);
        ++s->live;
        active_.push_back(Entry{s.get(), i, seq_++});
        std::push_heap(active_.begin(), active_.end(), hi_greater);
        dirty_ = true;
        return true;
    }

    // Moves every right row with lo <= the point into the active set. False
    // when the set needs a relieve() first, with the feed at the row it stopped
    // before.
    coro::CoroTask<dstd::Result<bool>> admit(const LeftBlock& L,
                                             std::int64_t r) {
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            if (feed_.morsels() != admitted_) {
                relieve_ = !has_room();
                if (relieve_) co_return false;
                admitted_ = feed_.morsels();
            }
            const SegPtr& s = feed_.seg();
            const std::int64_t j = feed_.i();
            if (!right_due(L, r, *s, j)) break;
            // The points come in order, so a row that ended never matches.
            if (!s->hi->is_missing(j) && s->hi->compare(j, *L.t, r) >= 0) {
                auto added = add_active(s, j);
                if (!added.has_value()) co_return added.error();
                if (!*added) {
                    relieve_ = asked_ = true;
                    co_return false;
                }
            }
            feed_.advance();
        }
        co_return true;
    }

    bool outer_;
    dstd::Vector<std::size_t> kept_;  // the columns a copy or a page has
    dstd::Vector<Entry> active_;
    dstd::Vector<Entry> ordered_;
    dstd::Vector<SegPtr> chunks_;
    std::uint64_t chunk_bytes_ = 0;   // of all chunks_
    std::uint64_t morsel_bytes_ = 0;  // of those that are feed morsels
    std::size_t sweep_at_ = 64;
    std::int64_t seq_ = 0;
    std::int64_t admitted_ = 0;  // the last feed morsel that has_room() let in
    bool dirty_ = true;
    bool relieve_ = false;       // admission waits for a relieve()
    bool asked_ = false;         // the relieve() must write the rows

    bool emitting_ = false;
    bool matched_ = false;
    std::int64_t emit_row_ = 0;
    std::uint64_t emit_bytes_ = 0;
    std::size_t emit_pos_ = 0;

    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Optional<Run> run_;
    dstd::UniquePtr<spill::Reader> reader_;
    std::uint64_t read_size_ = 0;  // the bytes of the run that reader_ sees
    bool scanning_ = false;
    SegPtr page_;
    std::int64_t page_i_ = 0;
    std::int64_t scan_live_ = 0;
    Governor gov_{"interval"};
};

constexpr const char* ASOF_WHO = "asof";
constexpr const char* INTERVAL_WHO = "interval";

}  // namespace

namespace lazy_internal {

CursorResult make_ordered_join(dstd::UniquePtr<Cursor>& in,
                               dstd::Span<const dstd::String> sch,
                               dstd::StringView name,
                               const OwnedFrameOpArgs& args_ref,
                               const LazyFrame& other, std::uint64_t budget) {
    const OwnedFrameOpArgs* args = &args_ref;
    if (sch.empty() || has_rest(sch)) return no_cursor();
    const dstd::Vector<dstd::String> rsch = other.schema();
    if (rsch.empty() || has_rest(rsch)) return no_cursor();

    const bool asof = name == ASOF_OP;
    const char* who = asof ? ASOF_WHO : INTERVAL_WHO;
    Layout lay;
    dstd::Vector<dstd::String> by;
    dstd::Vector<dstd::String> lkeys, rkeys, skip;
    dstd::String ltime, rtime;
    dstd::String rhi;
    if (asof) {
        ltime = rtime = args->strings_at(2).front();
        by = args->strings_at(3);
        skip = by;
        skip.push_back(rtime);
    } else {
        ltime = args->strings_at(2).front();
        rtime = args->strings_at(3).front();
        rhi = args->strings_at(4).front();
        by = args->strings_at(5);
        skip = by;
        skip.push_back(rtime);
        skip.push_back(rhi);
        lay.has_hi = true;
    }
    for (const dstd::String& n : by) {
        auto left_at = require_col(sch, n, who);
        if (!left_at) return left_at.error();
        lay.lby.push_back(static_cast<std::size_t>(*left_at));
        auto right_at = require_col(rsch, n, who);
        if (!right_at) return right_at.error();
        lay.rby.push_back(static_cast<std::size_t>(*right_at));
    }
    auto time_at = require_col(sch, ltime, who);
    if (!time_at) return time_at.error();
    lay.lt = static_cast<std::size_t>(*time_at);
    auto rtime_at = require_col(rsch, rtime, who);
    if (!rtime_at) return rtime_at.error();
    lay.rt = static_cast<std::size_t>(*rtime_at);
    if (lay.has_hi) {
        auto hi_at = require_col(rsch, rhi, who);
        if (!hi_at) return hi_at.error();
        lay.rhi = static_cast<std::size_t>(*hi_at);
    }
    for (std::size_t c = 0; c < rsch.size(); ++c)
        if (std::find(skip.begin(), skip.end(), rsch[c]) == skip.end())
            lay.rout.push_back(c);
    lay.rfields = other.output_schema().fields;
    if (lay.rfields.size() != rsch.size()) return no_cursor();
    auto joined = joined_names(sch, rsch, skip, who);
    if (!joined) return joined.error();
    const dstd::Vector<dstd::String> names = std::move(*joined);

    lkeys = by;
    lkeys.push_back(ltime);
    rkeys = by;
    rkeys.push_back(rtime);
    // The interval join takes ties in lo in the order of hi.
    if (lay.has_hi) rkeys.push_back(rhi);
    auto sorted_made = make_sort_merge(
        std::move(in), dstd::Vector<dstd::String>(sch.begin(), sch.end()),
        lkeys, dstd::Vector<bool>(lkeys.size(), false), budget);
    if (!sorted_made) return sorted_made.error();
    dstd::UniquePtr<Cursor> sorted_left = std::move(*sorted_made);
    LazyFrame sorted_right =
        other.sort_by_multi(rkeys, dstd::Vector<bool>(rkeys.size(), false));
    if (asof) {
        const auto direction = static_cast<AsofDirection>(args->i32_at(4));
        dstd::Optional<double> tol;
        const double t = args->f64_at(5);
        if (t >= 0) tol = t;
        return dstd::make_unique<AsofCursor>(std::move(sorted_left),
                                             std::move(sorted_right), lay, rsch,
                                             names, budget, direction, tol);
    }
    return dstd::make_unique<IntervalCursor>(
        std::move(sorted_left), std::move(sorted_right), lay, rsch, names,
        budget, args->i32_at(6) != 0);
}

dstd::Result<LazyFrame> compose_asof(const LazyFrame& left, LazyFrame other,
                                     dstd::StringView on,
                                     dstd::Span<const dstd::String> by,
                                     AsofDirection direction,
                                     dstd::Optional<double> tolerance) {
    if (tolerance && !(*tolerance >= 0))
        return invalid_argument<"asof: tolerance must not be negative">();
    const dstd::Vector<dstd::String> lnames = left.schema();
    const dstd::Vector<dstd::String> rnames = other.schema();
    dstd::Vector<dstd::String> skip(by.begin(), by.end());
    skip.emplace_back(on);
    dstd::Vector<dstd::String> names;
    if (!lnames.empty() && !rnames.empty()) {
        auto left_on = require_col(lnames, on, ASOF_WHO);
        if (!left_on) return left_on.error();
        auto right_on = require_col(rnames, on, ASOF_WHO);
        if (!right_on) return right_on.error();
        for (const dstd::String& n : by) {
            auto left_by = require_col(lnames, n, ASOF_WHO);
            if (!left_by) return left_by.error();
            auto right_by = require_col(rnames, n, ASOF_WHO);
            if (!right_by) return right_by.error();
        }
        auto typed = check_field_types(left.output_schema().fields,
                                       other.output_schema().fields, ASOF_WHO,
                                       on, on, by, {});
        if (!typed) return typed.error();
        auto joined = joined_names(lnames, rnames, skip, ASOF_WHO);
        if (!joined) return joined.error();
        names = std::move(*joined);
    }
    dstd::Vector<const char*> by_ptrs;
    for (const dstd::String& n : by) by_ptrs.push_back(n.c_str());
    OpArgs args;
    args.str(2, on)
        .strlist(3, by_ptrs)
        .i32(4, static_cast<std::int32_t>(direction))
        .f64(5, tolerance ? *tolerance : -1.0);
    LazyFrame out = left.frame_op(ASOF_OP, std::move(args), {std::move(other)},
                                  std::move(names));
    if (auto built = out.status(); !built) return built.error();
    return out;
}

dstd::Result<LazyFrame> compose_interval(const LazyFrame& left, LazyFrame other,
                                         dstd::StringView point,
                                         dstd::StringView lo,
                                         dstd::StringView hi,
                                         dstd::Span<const dstd::String> by,
                                         bool outer) {
    const dstd::Vector<dstd::String> lnames = left.schema();
    const dstd::Vector<dstd::String> rnames = other.schema();
    dstd::Vector<dstd::String> skip(by.begin(), by.end());
    skip.emplace_back(lo);
    skip.emplace_back(hi);
    dstd::Vector<dstd::String> names;
    const dstd::String hi_name(hi);
    if (!lnames.empty() && !rnames.empty()) {
        auto point_at = require_col(lnames, point, INTERVAL_WHO);
        if (!point_at) return point_at.error();
        auto lo_at = require_col(rnames, lo, INTERVAL_WHO);
        if (!lo_at) return lo_at.error();
        auto hi_at = require_col(rnames, hi, INTERVAL_WHO);
        if (!hi_at) return hi_at.error();
        for (const dstd::String& n : by) {
            auto left_by = require_col(lnames, n, INTERVAL_WHO);
            if (!left_by) return left_by.error();
            auto right_by = require_col(rnames, n, INTERVAL_WHO);
            if (!right_by) return right_by.error();
        }
        auto typed = check_field_types(
            left.output_schema().fields, other.output_schema().fields,
            INTERVAL_WHO, point, lo, by,
            dstd::Span<const dstd::String>(&hi_name, 1));
        if (!typed) return typed.error();
        auto joined = joined_names(lnames, rnames, skip, INTERVAL_WHO);
        if (!joined) return joined.error();
        names = std::move(*joined);
    }
    dstd::Vector<const char*> by_ptrs;
    for (const dstd::String& n : by) by_ptrs.push_back(n.c_str());
    OpArgs args;
    args.str(2, point)
        .str(3, lo)
        .str(4, hi)
        .strlist(5, by_ptrs)
        .i32(6, outer ? 1 : 0);
    LazyFrame out = left.frame_op(INTERVAL_OP, std::move(args),
                                  {std::move(other)}, std::move(names));
    if (auto built = out.status(); !built) return built.error();
    return out;
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
