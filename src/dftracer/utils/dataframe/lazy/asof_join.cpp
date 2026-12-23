// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/errors.h>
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

// One sorted morsel of the right side, or a compact copy of the active rows
// of an interval join. The views read the columns of `cols`.
struct Seg {
    dstd::Vector<Series> cols;
    dstd::Vector<ColumnReader> keys;
    dstd::Optional<ColumnReader> t;   // asof time, or interval lo
    dstd::Optional<ColumnReader> hi;  // interval hi
    std::int64_t rows = 0;
    std::int64_t live = 0;
    std::uint64_t bytes = 0;
    bool copy = false;
};
using SegPtr = dstd::SharedPtr<Seg>;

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
};

bool is_bytes_type(TypeId t) {
    const TypeId p = physical_type(t);
    return p == TypeId::String || p == TypeId::Binary ||
           p == TypeId::LargeString || p == TypeId::LargeBinary;
}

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
                    proto_.push_back(
                        cols[c].take(dstd::Vector<std::int64_t>{}));
            }
            if (df->num_rows() == 0) continue;
            seg_ = make_seg(std::move(cols), df->num_rows());
            i_ = 0;
        }
        co_return true;
    }

    const SegPtr& seg() const { return seg_; }
    std::int64_t i() const { return i_; }
    void advance() { ++i_; }
    const dstd::Vector<Series>& proto() const { return proto_; }
    std::uint64_t row_bytes() const {
        return seg_ && seg_->rows > 0
                   ? seg_->bytes / static_cast<std::uint64_t>(seg_->rows)
                   : 0;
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
        s->bytes = spill::columns_bytes(cols);
        for (std::size_t c : lay_.rby) s->keys.emplace_back(cols[c]);
        s->t.emplace(cols[lay_.rt]);
        if (lay_.has_hi) s->hi.emplace(cols[lay_.rhi]);
        s->cols = std::move(cols);
        return s;
    }

    dstd::Result<void> empty_proto() {
        for (std::size_t c : lay_.rout) {
            auto column = null_column_of(lay_.rfields[c], 0, "asof",
                                         "the right side has no rows");
            if (!column) return column.error();
            proto_.push_back(std::move(*column));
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
          who_(std::move(who)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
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

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return names_;
    }

   protected:
    virtual coro::CoroTask<dstd::Result<void>> step() = 0;
    virtual bool busy() const { return false; }
    virtual bool full() const { return out_left_.size() >= row_cap_; }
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

    // Calls `on_row(seg, j)` for each right row, in feed order, that is of
    // left row `r`'s group, has a time, and is not after the time of `r`, and
    // moves the feed past it. Stops at the first row that is not.
    template <class OnRow>
    coro::CoroTask<dstd::Result<void>> take_due_right(const LeftBlock& L,
                                                      std::int64_t r,
                                                      OnRow on_row) {
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            const SegPtr& s = feed_.seg();
            const std::int64_t j = feed_.i();
            if (!right_due(L, r, *s, j)) break;
            on_row(s, j);
            feed_.advance();
        }
        co_return dstd::Result<void>{};
    }

    void push_row(std::int64_t r, Ref ref) {
        if (left_contig_ && !out_left_.empty() && out_left_.back() + 1 != r)
            left_contig_ = false;
        out_left_.push_back(r);
        out_ref_.push_back(ref);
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
            const std::uint64_t lrow = spill::columns_bytes(lb_->m.columns) /
                                       static_cast<std::uint64_t>(lb_->m.rows);
            row_cap_ = static_cast<std::size_t>(rows_within(
                output_share(budget_),
                lrow + std::max<std::uint64_t>(feed_.row_bytes(), 16),
                max_rows_));
            pin_cap_ = output_share(budget_);
            co_return true;
        }
    }

    dstd::Result<void> check_types(const LeftBlock& L, const Seg& s) const {
        if (L.t->type() != s.t->type())
            return invalid_argument<"{}: point/ts column types differ">(who_);
        for (std::size_t k = 0; k < L.by.size(); ++k)
            if (L.by[k].type() != s.keys[k].type())
                return invalid_argument<"{}: equi column types differ">(who_);
        if (L.t->is_bytes())
            return invalid_argument<"{}: time columns must be numeric">(who_);
        return {};
    }

    MorselResult flush() {
        const std::size_t n = out_left_.size();
        Morsel out;
        out.rows = static_cast<std::int64_t>(n);
        const Morsel& lm = lb_->m;
        if (left_contig_) {
            auto part = try_slice_morsel(lm, out_left_.front(), out.rows);
            if (!part) return part.error();
            out.columns = std::move(part->columns);
        } else {
            // Under the hard cap the left rows' gather is asked first.
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                std::size_t need = 0;
                for (const Series& c : lm.columns)
                    need = dstd::bits::add_sat(
                        need, spill::take_bytes(
                                  c, n, static_cast<std::size_t>(lm.rows)));
                room = memory::detail::current_pool().try_reserve(need);
                if (!room)
                    return dstd::Unexpected(
                        dstd::Error::from_format<"{}: no memory for {} bytes "
                                                 "of left rows">(
                            dstd::Condition::OutOfMemory, who_, need));
            }
            for (const Series& c : lm.columns)
                out.columns.push_back(c.take(out_left_));
        }
        auto right_room = gather_room();
        if (!right_room) return right_room.error();
        auto gathered = gather();
        if (!gathered) return gathered.error();
        for (Series& c : *gathered) out.columns.push_back(std::move(c));
        out_left_.clear();
        out_ref_.clear();
        pinned_.clear();
        pinned_bytes_ = 0;
        left_contig_ = true;
        auto flushed = after_flush();
        if (!flushed) return flushed.error();
        return MorselResult(std::move(out));
    }

    // The bytes a null row of `dt` takes once gathered: its value, or each
    // child a struct or fixed-size list fills for it, and a validity bit.
    static std::size_t null_row_bytes(const DataType& dt) {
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

    // Under the hard cap the right rows' copies are asked first: a take from
    // each segment, their join and the take into the output order, each with
    // its index.
    dstd::Result<memory::Reservation> gather_room() const {
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        constexpr std::size_t GATHER_COPIES = 3;
        const std::size_t n = out_ref_.size();
        dstd::Vector<const Seg*> segs;
        for (const auto& ref : out_ref_)
            if (ref.seg &&
                std::find(segs.begin(), segs.end(), ref.seg) == segs.end())
                segs.push_back(ref.seg);
        std::size_t need = dstd::bits::mul_sat(
            dstd::bits::mul_sat(n, sizeof(std::int64_t)), GATHER_COPIES);
        // A row with no match is a null of the column's type. A struct or
        // fixed-size list fills its children for it too.
        for (std::size_t at = 0; at < lay_.rout.size(); ++at) {
            const std::size_t k = lay_.rout[at];
            const TypeId t = feed_.proto()[at].type();
            const bool fills_nulls =
                t == TypeId::Struct || t == TypeId::FixedSizeList;
            std::size_t row = null_row_bytes(feed_.proto()[at].data_type());
            std::size_t col = 0;
            for (const Seg* s : segs) {
                const Series& c = s->cols[k];
                const auto len = static_cast<std::size_t>(c.length());
                // Many left rows can match one right row, so a long text
                // value can repeat in every output row.
                col = dstd::bits::add_sat(col, spill::take_bytes(c, n, len));
                if (fills_nulls)
                    row = std::max(row, spill::flat_bytes(c) /
                                                std::max<std::size_t>(len, 1) +
                                            1);
            }
            col = dstd::bits::add_sat(col, dstd::bits::mul_sat(row, n));
            need = dstd::bits::add_sat(need,
                                       dstd::bits::mul_sat(col, GATHER_COPIES));
        }
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"{}: no memory for {} bytes of right "
                                         "rows">(dstd::Condition::OutOfMemory,
                                                 who_, need));
        return room;
    }

    dstd::Result<dstd::Vector<Series>> gather() const {
        const std::size_t n = out_ref_.size();
        dstd::Vector<const Seg*> segs;
        dstd::Vector<std::int64_t> which(n, -1);
        const Seg* last = nullptr;
        std::int64_t last_id = -1;
        for (std::size_t j = 0; j < n; ++j) {
            const Seg* s = out_ref_[j].seg;
            if (!s) continue;
            if (s != last) {
                const auto it = std::find(segs.begin(), segs.end(), s);
                last_id = it - segs.begin();
                if (it == segs.end()) segs.push_back(s);
                last = s;
            }
            which[j] = last_id;
        }
        dstd::Vector<Series> out;
        out.reserve(lay_.rout.size());
        if (segs.size() <= 1) {
            dstd::Vector<std::int64_t> idx(n);
            for (std::size_t j = 0; j < n; ++j)
                idx[j] = which[j] < 0 ? -1 : out_ref_[j].i;
            for (std::size_t k = 0; k < lay_.rout.size(); ++k)
                out.push_back(segs.empty()
                                  ? feed_.proto()[k].take(idx)
                                  : segs[0]->cols[lay_.rout[k]].take(idx));
            return out;
        }
        dstd::Vector<dstd::Vector<std::int64_t>> per(segs.size());
        dstd::Vector<std::int64_t> base(segs.size(), 0);
        for (std::size_t j = 0; j < n; ++j)
            if (which[j] >= 0) ++base[static_cast<std::size_t>(which[j])];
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
            per[s].push_back(out_ref_[j].i);
        }
        for (std::size_t k = 0; k < lay_.rout.size(); ++k) {
            dstd::Vector<Series> pieces;
            pieces.reserve(segs.size());
            for (std::size_t s = 0; s < segs.size(); ++s)
                pieces.push_back(segs[s]->cols[lay_.rout[k]].take(per[s]));
            dstd::Vector<const Series*> ptrs;
            for (const Series& p : pieces) ptrs.push_back(&p);
            auto joined = concat_columns(ptrs);
            if (!joined) return joined.error();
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
    std::int64_t max_rows_ = 0;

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
    std::uint64_t pin_cap_ = 0;
    std::size_t row_cap_ = 1;
};

// Each left row takes the one right row nearest to it in time within its
// by-group. The right rows at or before the left time are consumed as the left
// time grows, and only the first and the last row of the latest equal-time run
// are kept.
class AsofCursor : public OrderedJoin {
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
    bool full() const override {
        return out_left_.size() >= row_cap_ || pinned_bytes_ > pin_cap_;
    }

    coro::CoroTask<dstd::Result<void>> step() override {
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_++;
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        if (enter_group_ok) {
            have_back_ = false;
            back_first_ = back_last_ = Held{};
        }
        if (L.t->is_missing(r)) {
            push_row(r, Ref{});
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
            push_row(r, Ref{cand->seg.get(), cand->i});
        } else {
            push_row(r, Ref{});
        }
        co_return dstd::Result<void>{};
    }

   private:
    AsofDirection direction_;
    dstd::Optional<double> tolerance_;
    bool have_back_ = false;
    Held back_first_;
    Held back_last_;
};

// Each left point pairs with every right interval [lo, hi] that holds it in
// its by-group, ordered by (lo, hi, right position). The intervals that have
// started and not ended stay as the active set, a min-heap on hi. A sweep
// copies their rows out of the right morsels so a long interval pins none.
class IntervalCursor : public OrderedJoin {
   public:
    IntervalCursor(dstd::UniquePtr<Cursor> left, LazyFrame right_sorted,
                   const Layout& lay, dstd::Vector<dstd::String> rsch,
                   dstd::Vector<dstd::String> names, std::uint64_t budget,
                   bool outer)
        : OrderedJoin(std::move(left), std::move(right_sorted), lay,
                      std::move(rsch), std::move(names), budget, "interval"),
          outer_(outer) {}

   protected:
    bool busy() const override { return emitting_; }

    // Pairs point into the morsels the feed left, so only a flush lets a
    // sweep copy their rows out. Past the pin share the output flushes.
    bool full() const override {
        return out_left_.size() >= row_cap_ ||
               (!out_left_.empty() && left_bytes_ > pin_cap_);
    }

    dstd::Result<void> after_flush() override { return sweep(); }

    coro::CoroTask<dstd::Result<void>> step() override {
        if (busy()) {
            emit_more();
            co_return dstd::Result<void>{};
        }
        if (out_left_.empty() &&
            (chunks_.size() > sweep_at_ || left_bytes_ > pin_cap_)) {
            auto swept = sweep();
            if (!swept) co_return swept;
            sweep_at_ = 2 * chunks_.size() + 64;
        }
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_++;
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        track_left();
        if (enter_group_ok) {
            for (const Entry& e : active_) --e.seg->live;
            active_.clear();
            ordered_.clear();
            dirty_ = true;
        }
        const bool has_point = !L.t->is_missing(r);
        if (has_point) {
            auto admitting = admit(L, r);
            auto admitted = co_await std::move(admitting);
            if (!admitted) co_return admitted;
            track_left();
            while (!active_.empty() && active_.front().seg->hi->compare(
                                           active_.front().i, *L.t, r) < 0) {
                std::pop_heap(active_.begin(), active_.end(), hi_greater);
                --active_.back().seg->live;
                active_.pop_back();
                dirty_ = true;
            }
        }
        if (!has_point || active_.empty()) {
            if (outer_) push_row(r, Ref{});
            co_return dstd::Result<void>{};
        }
        if (dirty_) {
            ordered_ = active_;
            std::sort(ordered_.begin(), ordered_.end(),
                      [](const Entry& x, const Entry& y) {
                          int c = x.seg->t->compare(x.i, *y.seg->t, y.i);
                          if (c != 0) return c < 0;
                          c = x.seg->hi->compare(x.i, *y.seg->hi, y.i);
                          if (c != 0) return c < 0;
                          return x.pos < y.pos;
                      });
            dirty_ = false;
        }
        emit_row_ = r;
        emit_pos_ = 0;
        emitting_ = true;
        emit_more();
        co_return dstd::Result<void>{};
    }

   private:
    struct Entry {
        Seg* seg;
        std::int64_t i;
        std::int64_t pos;
    };

    static bool hi_greater(const Entry& x, const Entry& y) {
        return x.seg->hi->compare(x.i, *y.seg->hi, y.i) > 0;
    }

    void emit_more() {
        while (emit_pos_ < ordered_.size() && !full()) {
            const Entry& e = ordered_[emit_pos_++];
            push_row(emit_row_, Ref{e.seg, e.i});
        }
        if (emit_pos_ >= ordered_.size()) emitting_ = false;
    }

    // Sums the bytes of the right morsels the feed left that active rows still
    // point into, only when the feed or chunks_ changed.
    void track_left() {
        const Seg* at = feed_.seg().get();
        if (at == left_at_ && chunks_.size() == left_n_) return;
        left_at_ = at;
        left_n_ = chunks_.size();
        left_bytes_ = 0;
        for (const SegPtr& c : chunks_)
            if (!c->copy && c.get() != at) left_bytes_ += c->bytes;
    }

    // Runs only with no pending pairs.
    dstd::Result<void> sweep() {
        chunks_.erase(
            std::remove_if(chunks_.begin(), chunks_.end(),
                           [](const SegPtr& c) { return c->live == 0; }),
            chunks_.end());
        auto copied = copy_active();
        if (!copied) return copied;
        left_at_ = nullptr;
        track_left();
        return {};
    }

    // Copies the active rows of the morsels the feed left, and of mostly dead
    // copies, into one copy.
    dstd::Result<void> copy_active() {
        dstd::Vector<const Seg*> from;
        for (const SegPtr& c : chunks_)
            if (c != feed_.seg() && (!c->copy || 2 * c->live < c->rows))
                from.push_back(c.get());
        if (from.empty()) return {};
        const auto slot = [&](const Seg* s) {
            const auto it = std::find(from.begin(), from.end(), s);
            return it == from.end()
                       ? -1
                       : static_cast<std::int64_t>(it - from.begin());
        };
        dstd::Vector<dstd::Vector<std::int64_t>> rows(from.size());
        for (const Entry& e : active_) {
            const std::int64_t k = slot(e.seg);
            if (k >= 0) rows[static_cast<std::size_t>(k)].push_back(e.i);
        }
        dstd::Vector<std::int64_t> base(from.size(), 0);
        std::int64_t total = 0;
        for (std::size_t k = 0; k < from.size(); ++k) {
            std::sort(rows[k].begin(), rows[k].end());
            base[k] = total;
            total += static_cast<std::int64_t>(rows[k].size());
        }
        auto c = dstd::make_shared<Seg>();
        c->cols.resize(from.front()->cols.size());
        dstd::Vector<std::size_t> copied = lay_.rout;
        copied.push_back(lay_.rt);
        copied.push_back(lay_.rhi);
        std::sort(copied.begin(), copied.end());
        copied.erase(std::unique(copied.begin(), copied.end()), copied.end());
        for (std::size_t col : copied) {
            dstd::Vector<Series> pieces;
            pieces.reserve(from.size());
            for (std::size_t k = 0; k < from.size(); ++k)
                pieces.push_back(from[k]->cols[col].take(rows[k]));
            if (pieces.size() == 1) {
                c->cols[col] = std::move(pieces.front());
                continue;
            }
            dstd::Vector<const Series*> ptrs;
            for (const Series& p : pieces) ptrs.push_back(&p);
            auto joined = concat_columns(ptrs);
            if (!joined) return joined.error();
            c->cols[col] = std::move(*joined);
        }
        c->t.emplace(c->cols[lay_.rt]);
        c->hi.emplace(c->cols[lay_.rhi]);
        c->rows = total;
        c->live = total;
        c->copy = true;
        const auto move = [&](Entry& e) {
            const std::int64_t k = slot(e.seg);
            if (k < 0) return;
            const dstd::Vector<std::int64_t>& v =
                rows[static_cast<std::size_t>(k)];
            e.i = base[static_cast<std::size_t>(k)] +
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
        chunks_.erase(
            std::remove_if(chunks_.begin(), chunks_.end(),
                           [&](const SegPtr& x) { return slot(x.get()) >= 0; }),
            chunks_.end());
        chunks_.push_back(std::move(c));
        return {};
    }

    // Moves every right row with lo <= the point into the active set.
    coro::CoroTask<dstd::Result<void>> admit(const LeftBlock& L,
                                             std::int64_t r) {
        return take_due_right(L, r, [this](const SegPtr& s, std::int64_t j) {
            if (s->hi->is_missing(j)) return;
            if (std::find(chunks_.begin(), chunks_.end(), s) == chunks_.end())
                chunks_.push_back(s);
            ++s->live;
            active_.push_back(Entry{s.get(), j, seq_++});
            std::push_heap(active_.begin(), active_.end(), hi_greater);
            dirty_ = true;
        });
    }

    bool outer_;
    dstd::Vector<Entry> active_;
    dstd::Vector<Entry> ordered_;
    dstd::Vector<SegPtr> chunks_;
    std::size_t emit_pos_ = 0;
    std::size_t sweep_at_ = 64;
    bool emitting_ = false;
    std::int64_t emit_row_ = 0;
    std::int64_t seq_ = 0;
    bool dirty_ = true;
    std::uint64_t left_bytes_ = 0;
    const Seg* left_at_ = nullptr;
    std::size_t left_n_ = 0;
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
