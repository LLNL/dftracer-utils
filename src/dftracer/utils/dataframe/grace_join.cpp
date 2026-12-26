// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <limits>
#include <stdexcept>
#include <utility>

namespace dftracer::utils::dataframe {

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_grace_rows_read{0};
std::atomic<std::uint64_t> g_grace_disk_part_count{0};
#endif

namespace {

constexpr std::size_t MIN_PARTS = 2;
constexpr std::size_t MAX_PARTS = 32;
constexpr std::size_t UNMATCHABLE_PARTS = 2;
constexpr int MAX_LEVEL = 4;
// Left rows probed before the first probe has shown how many a row makes.
constexpr std::int64_t FIRST_PROBE_ROWS = 8;
constexpr std::size_t NEST_BUCKETS = 1024;
// To find the group of a row once more costs about what a write of this many
// bytes does. A run of narrow rows is thus written to a file a group, and one
// of wide rows is read again for each group while there are few.
constexpr std::uint64_t ROW_COST_BYTES = 64;
constexpr std::uint32_t MOST_REREADS = 20;
// The most a list of picked rows takes a row while it grows: its old array and
// one of twice the size.
constexpr std::size_t PICK_BYTES = 3 * sizeof(std::int64_t);

std::atomic<std::uint64_t> g_blocks{0};

// The joins whose left rows that no block matched leave once, at the end.
bool defers_left(JoinHow how) {
    return how == JoinHow::Left || how == JoinHow::Outer ||
           how == JoinHow::Nest;
}

// The joins that give the right rows no key matches.
bool keeps_right(JoinHow how) {
    return how == JoinHow::Right || how == JoinHow::Outer;
}

dstd::Result<std::size_t> index_of(dstd::Span<const dstd::String> names,
                                   dstd::StringView name) {
    const auto it = std::find(names.begin(), names.end(), name);
    if (it == names.end()) return not_found<"join: no column named {}">(name);
    return static_cast<std::size_t>(it - names.begin());
}

dstd::Vector<dstd::SharedString> shared_names(
    dstd::Span<const dstd::String> names) {
    dstd::Vector<dstd::SharedString> out;
    out.reserve(names.size());
    for (const dstd::String& n : names) out.emplace_back(dstd::StringView{n});
    return out;
}

std::size_t parts_for(std::uint64_t bytes, std::uint64_t budget) {
    const std::uint64_t target =
        std::max<std::uint64_t>(budget / share::SPILL_STATE, 1);
    std::size_t n = MIN_PARTS;
    while (n < MAX_PARTS && static_cast<std::uint64_t>(n) * target < bytes)
        n *= 2;
    return n;
}

Series flat(const Series& c) {
    return c.encoding() == Encoding::Flat ? c.share() : c.materialize();
}

std::uint64_t block_bytes(std::uint64_t budget) {
    return std::max<std::uint64_t>(budget / share::SPILL_STATE / 4, 1);
}

dstd::Vector<Series> flat_keys(const DataFrame& f,
                               dstd::Span<const std::size_t> key) {
    dstd::Vector<Series> out;
    out.reserve(key.size());
    for (const std::size_t k : key) out.push_back(flat(f.columns[k]));
    return out;
}

// What flat_keys allocates.
std::size_t flat_key_bytes(const DataFrame& f,
                           dstd::Span<const std::size_t> key) {
    if (memory::explicit_hard_cap() == 0) return 0;
    std::size_t need = 0;
    for (const std::size_t k : key)
        if (f.columns[k].encoding() != Encoding::Flat)
            need += spill::flat_bytes(f.columns[k]);
    return need;
}

// Whether `text` can be a JSON string, number or bool, by how it starts.
bool starts_as_scalar(dstd::StringView text) {
    const std::size_t at = text.find_first_not_of(" \t\n\r");
    if (at == dstd::StringView::npos) return false;
    const dstd::StringView from = text.substr(at);
    return from[0] == '"' || from[0] == '-' ||
           (from[0] >= '0' && from[0] <= '9') || from.starts_with("true") ||
           from.starts_with("false");
}

// Appends the key that splits a text cell, JSON or not. A probe can compare it
// by its bytes, by its JSON value, or as a JSON string of it, so all cells that
// one of these finds equal get one key: the value inside of the quotes.
void append_text_key(dstd::String& out, dstd::StringView cell) {
    dstd::String held;
    dstd::String key;
    while (starts_as_scalar(cell)) {
        key.clear();
        if (!dataframe::query::append_json_key(key, cell)) break;
        const auto text = duql::string_key_text(key);
        if (!text) {
            out += key;
            return;
        }
        held.assign(*text);
        cell = held;
    }
    duql::append_string_key(out, cell);
}

// The keys of a side's rows, equal where a probe finds two rows equal: a probe
// of two columns of one type compares the values, any other one the value keys.
class RowKeys {
   public:
    // `columns` are FLAT. With `nulls_match` a null is a key of its own.
    explicit RowKeys(dstd::Vector<Series> columns, bool nulls_match = false)
        : columns_(std::move(columns)), nulls_match_(nulls_match) {
        for (const Series& c : columns_) {
            const TypeId t = c.type();
            const bool is_float = t == TypeId::Float16 ||
                                  t == TypeId::Float32 || t == TypeId::Float64;
            views_.push_back(is_orderable_type(t) && !is_float
                                 ? dstd::Optional<KeyView>(KeyView(c))
                                 : dstd::nullopt);
        }
    }
    // The hash of the key of row `r`; none for a row that no key matches.
    dstd::Optional<std::uint64_t> hash(std::int64_t r) {
        if (!put(r, false)) return dstd::nullopt;
        return dstd::hash::xxh3_64(text_);
    }
    // The key of row `r` as text; null for a row that no key matches.
    const dstd::String* text(std::int64_t r) {
        return put(r, true) ? &text_ : nullptr;
    }

   private:
    // A value without a value key (a time, bytes, a JSON object or array) gives
    // its bytes, or for long ones their hash when not `whole`.
    bool put(std::int64_t r, bool whole) {
        text_.clear();
        for (std::size_t c = 0; c < columns_.size(); ++c) {
            const TypeId t = columns_[c].type();
            const bool is_text =
                (t == TypeId::String || t == TypeId::LargeString) &&
                !columns_[c].is_null(r);
            if (is_text && !whole) {
                append_text_key(text_, columns_[c].string_at(r));
                continue;
            }
            // JSON values that are equal can have different texts.
            const bool is_exact = is_text && columns_[c].is_json();
            if (!is_exact &&
                dataframe::query::append_cell_key(text_, columns_[c], r))
                continue;
            if (nulls_match_ && columns_[c].is_null(r)) {
                text_ += "null:";
                continue;
            }
            const auto& view = views_[c];
            if (!view || view->is_null(r)) return false;
            const bool fixed = view->kind == KeyView::Fixed;
            const dstd::StringView cell =
                fixed ? dstd::StringView(
                            reinterpret_cast<const char*>(view->data) +
                                static_cast<std::size_t>(r) * view->width,
                            view->width)
                      : view->bytes(r);
            text_ += is_exact ? 'j' : 'b';
            text_ += dstd::fmt<"{}:">(cell.size());
            if (whole || cell.size() <= sizeof(std::uint64_t)) {
                text_ += cell;
            } else {
                const std::uint64_t h = dstd::hash::xxh3_64(cell);
                text_.append(reinterpret_cast<const char*>(&h), sizeof(h));
            }
        }
        return true;
    }

    dstd::Vector<Series> columns_;
    bool nulls_match_;
    dstd::Vector<dstd::Optional<KeyView>> views_;
    dstd::String text_;
};

DataFrame morsel_rows(dstd::Span<const dstd::SharedString> names, Morsel&& m) {
    DataFrame f;
    f.names.assign(names.begin(), names.end());
    f.columns = std::move(m.columns);
    return f;
}

// The rows `picks`, which rise, of `columns`: shared when they are all the
// rows, else a copy once there is room for it. DataFrame::take can give a
// slice, which keeps every row in memory.
dstd::Result<dstd::Vector<Series>> take_rows(
    dstd::Span<const Series> columns, dstd::Span<const std::int64_t> picks) {
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    if (!columns.empty() &&
        static_cast<std::int64_t>(picks.size()) == columns.front().length()) {
        for (const Series& c : columns) out.push_back(c.share());
        return out;
    }
    const std::size_t need =
        memory::explicit_hard_cap() == 0 ? 0 : gathered_bytes(columns, picks);
    auto room = join_room(need);
    if (!room) return room.error();
    for (const Series& c : columns) out.push_back(c.take(picks));
    return out;
}

// What concat_columns allocates to join `chunks`: text becomes views of the
// bytes that are there.
std::size_t joined_chunk_bytes(dstd::Span<const Series> chunks) {
    if (memory::explicit_hard_cap() == 0) return 0;
    constexpr std::size_t VIEW_BYTES = 16;
    // The list of null rows, and its old copy as it grows.
    constexpr std::size_t NULL_ROW_BYTES = 3 * sizeof(std::int64_t);
    const TypeId t = narrow_varwidth_type(chunks.front().type());
    const bool is_text = (t == TypeId::String || t == TypeId::Binary) &&
                         std::ranges::all_of(chunks, [&](const Series& c) {
                             return c.is_json() == chunks.front().is_json() &&
                                    fits_view(*c.handle());
                         });
    std::size_t rows = 0;
    std::size_t nulls = 0;
    for (const Series& c : chunks) {
        rows += static_cast<std::size_t>(c.length());
        nulls +=
            static_cast<std::size_t>(std::max<std::int64_t>(c.null_count(), 0));
    }
    return rows + (is_text ? rows * VIEW_BYTES + nulls * NULL_ROW_BYTES
                           : spill::columns_bytes(chunks));
}

// As merge_morsels, and asks for the room first. Parts of the same types lose
// each column once it is joined, so the rows are not in memory twice.
dstd::Result<DataFrame> join_rows(dstd::Vector<DataFrame>& parts) {
    if (parts.size() < 2 || concat_how_for(parts) != ConcatHow::Vertical) {
        std::size_t need = 0;
        if (parts.size() > 1 && memory::explicit_hard_cap() != 0)
            for (const DataFrame& p : parts)
                need += spill::columns_bytes(p.columns);
        auto room = join_room(need);
        if (!room) return room.error();
        return merge_morsels(parts);
    }
    DataFrame out;
    out.names = parts.front().names;
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        dstd::Vector<Series> chunks;
        dstd::Vector<const Series*> ptrs;
        chunks.reserve(parts.size());
        for (DataFrame& p : parts) chunks.push_back(std::move(p.columns[c]));
        for (const Series& chunk : chunks) ptrs.push_back(&chunk);
        auto room = join_room(joined_chunk_bytes(chunks));
        if (!room) return room.error();
        auto column = concat_columns(ptrs);
        if (!column) return column.error();
        out.columns.push_back(std::move(*column));
    }
    return out;
}

// Reads the rows of `opened`, calls `body(frame)` on each morsel named
// `names`, and stops at the first error `body` gives.
template <class Body>
coro::CoroTask<dstd::Result<void>> for_each_morsel(
    dstd::Result<dstd::UniquePtr<Cursor>> opened,
    dstd::Span<const dstd::SharedString> names, std::int64_t max_rows,
    Body body) {
    if (!opened) co_return opened.error();
    auto reader = std::move(*opened);
    for (;;) {
        auto task = reader->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
#if DFTRACER_UTILS_TEST_PROBES
        g_grace_rows_read.fetch_add(static_cast<std::uint64_t>(m->rows),
                                    std::memory_order_relaxed);
#endif
        auto each = body(morsel_rows(names, std::move(*m)));
        if (!each) co_return each.error();
    }
    co_return dstd::Result<void>{};
}

}  // namespace

std::uint64_t grace_join_blocks() {
    return g_blocks.load(std::memory_order_relaxed);
}

dstd::Result<DataFrame> merge_morsels(dstd::Vector<DataFrame>& parts) {
    if (parts.empty()) return DataFrame{};
    if (parts.size() == 1) return std::move(parts[0]);
    dstd::Vector<const DataFrame*> ptrs;
    ptrs.reserve(parts.size());
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    return concat(ptrs, concat_how_for(parts));
}

GraceJoin::GraceJoin(dstd::Vector<dstd::String> left_names,
                     dstd::Vector<dstd::String> right_names,
                     dstd::Vector<dstd::String> left_on,
                     dstd::Vector<dstd::String> right_on, JoinHow how,
                     dstd::String suffix, std::uint64_t budget,
                     bool nulls_equal, dstd::SharedPtr<spill::Dir> dir,
                     dstd::Vector<std::size_t> left_key,
                     dstd::Vector<std::size_t> right_key)
    : left_names_(shared_names(left_names)),
      right_names_(shared_names(right_names)),
      left_on_(std::move(left_on)),
      right_on_(std::move(right_on)),
      left_key_(std::move(left_key)),
      right_key_(std::move(right_key)),
      how_(how),
      suffix_(std::move(suffix)),
      budget_(budget),
      nulls_equal_(nulls_equal),
      dir_(std::move(dir)) {}

dstd::Result<dstd::UniquePtr<GraceJoin>> GraceJoin::make(
    dstd::Vector<dstd::String> left_names,
    dstd::Vector<dstd::String> right_names, dstd::Vector<dstd::String> left_on,
    dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
    std::uint64_t budget, bool nulls_equal) {
    if (left_on.size() != right_on.size() || left_on.empty())
        return invalid_argument<"join: uneven or empty key list">();
    dstd::Vector<std::size_t> left_key;
    for (const auto& n : left_on) {
        auto at = index_of(left_names, n);
        if (!at) return at.error();
        left_key.push_back(*at);
    }
    dstd::Vector<std::size_t> right_key;
    for (const auto& n : right_on) {
        auto at = index_of(right_names, n);
        if (!at) return at.error();
        right_key.push_back(*at);
    }
    auto dir = spill::Dir::create();
    if (!dir) return dir.error();
    return dstd::make_unique<GraceJoin>(
        std::move(left_names), std::move(right_names), std::move(left_on),
        std::move(right_on), how, std::move(suffix), budget, nulls_equal,
        std::move(*dir), std::move(left_key), std::move(right_key));
}

GraceJoin::Parts GraceJoin::make_parts(std::size_t n) const {
    Parts out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i)
        out.push_back(dstd::make_unique<Part>(0, dir_));
    return out;
}

// Splits `rows` by the hash of their value keys into `into`.
dstd::Result<void> GraceJoin::split(const DataFrame& rows, bool right_side,
                                    int level, Parts& into) {
    const std::int64_t n = rows.num_rows();
    if (n == 0) return {};
    const dstd::Vector<std::size_t>& key = right_side ? right_key_ : left_key_;
    // The part of each row, then the row lists at their full size.
    std::size_t need = static_cast<std::size_t>(n) *
                       (sizeof(std::uint8_t) + sizeof(std::int64_t));
    if (memory::explicit_hard_cap() != 0)
        for (const Series& c : rows.columns)
            if (c.encoding() != Encoding::Flat) need += spill::flat_bytes(c);
    auto room = join_room(need);
    if (!room) return room.error();
    dstd::Vector<Series> flats;
    flats.reserve(rows.columns.size());
    for (const Series& c : rows.columns) flats.push_back(flat(c));
    static_assert(MAX_PARTS + UNMATCHABLE_PARTS <
                  std::numeric_limits<std::uint8_t>::max());
    constexpr std::uint8_t NO_PART = std::numeric_limits<std::uint8_t>::max();
    const bool drops_unmatchable = right_side && !keeps_right(how_);
    // The last two first partitions hold the rows that no key matches, one
    // side in each, so that these rows never meet.
    const bool is_first = level == 0;
    const std::size_t hashed_count =
        is_first ? into.size() - UNMATCHABLE_PARTS : into.size();
    const std::size_t unmatchable =
        is_first ? hashed_count + (right_side ? 1 : 0) : 0;
    dstd::Vector<std::uint8_t> part(static_cast<std::size_t>(n));
    dstd::Vector<std::size_t> counts(into.size());
    dstd::Vector<Series> key_columns;
    for (const std::size_t k : key) key_columns.push_back(flats[k].share());
    RowKeys keys(std::move(key_columns), nulls_equal_);
    for (std::int64_t r = 0; r < n; ++r) {
        const auto hash = keys.hash(r);
        if (!hash && drops_unmatchable) {
            part[static_cast<std::size_t>(r)] = NO_PART;
            continue;
        }
        const std::size_t p =
            hash ? dstd::hash::partition_of(*hash, hashed_count, level)
                 : unmatchable;
        part[static_cast<std::size_t>(r)] = static_cast<std::uint8_t>(p);
        ++counts[p];
    }
    dstd::Vector<dstd::Vector<std::int64_t>> picks(into.size());
    for (std::size_t p = 0; p < into.size(); ++p) picks[p].reserve(counts[p]);
    for (std::int64_t r = 0; r < n; ++r)
        if (const std::uint8_t p = part[static_cast<std::size_t>(r)];
            p != NO_PART)
            picks[p].push_back(r);
    part = dstd::Vector<std::uint8_t>{};
    room->release();
    for (std::size_t p = 0; p < into.size(); ++p) {
        if (picks[p].empty()) continue;
        auto taken = take_rows(flats, picks[p]);
        if (!taken) return taken.error();
        dstd::Vector<Series> cols = std::move(*taken);
        const auto count = static_cast<std::int64_t>(picks[p].size());
        picks[p] = dstd::Vector<std::int64_t>{};
        if (right_side) {
            auto added = into[p]->right.add(std::move(cols), count);
            if (!added) return added;
            into[p]->right_rows += count;
        } else {
            auto added = into[p]->left.add(std::move(cols), count);
            if (!added) return added;
            into[p]->left_rows += count;
        }
    }
    return {};
}

dstd::Result<void> GraceJoin::add_right(const DataFrame& right) {
    if (right.names != right_names_)
        return invalid_argument<
            "join: a right side whose columns change between morsels cannot "
            "spill">();
    if (top_.empty()) top_ = make_parts(MAX_PARTS + UNMATCHABLE_PARTS);
    for (const std::size_t k : right_key_)
        DFTRACER_UTILS_TRY_VOID(check_join_key(right.columns[k].type()));
    if (!right_template_) {
        DataFrame t;
        t.names = right_names_;
        for (const Series& c : right.columns)
            t.columns.push_back(c.take(dstd::Vector<std::int64_t>{}));
        right_template_ = std::move(t);
    }
    return split(right, true, 0, top_);
}

dstd::Result<void> GraceJoin::add_left(const DataFrame& left) {
    return split(left, false, 0, top_);
}

void GraceJoin::start(dstd::Vector<Series> left_templates) {
    left_templates_ = std::move(left_templates);
    if (how_ == JoinHow::Nest || how_ == JoinHow::Lookup)
        for (std::size_t i = 0; i < left_key_.size(); ++i)
            left_fields_.push_back(Field{
                left_on_[i], left_templates_[left_key_[i]].data_type(), true});
#if DFTRACER_UTILS_TEST_PROBES
    for (const auto& p : top_)
        if (p->left.total_bytes() > p->left.memory_bytes() ||
            p->right.total_bytes() > p->right.memory_bytes())
            g_grace_disk_part_count.fetch_add(1, std::memory_order_relaxed);
#endif
    for (auto& p : top_) queue_.push_back(Work{std::move(p), 0});
    top_.clear();
}

coro::CoroTask<FrameResult> GraceJoin::right_rows(Part& part,
                                                  std::int64_t max_rows,
                                                  JoinIndex& index) {
    const auto bytes = part.right.total_bytes();
    if (part.right_rows > 1 && bytes > budget_) co_return dstd::nullopt;
    dstd::Vector<DataFrame> parts;
    auto collect = [&](DataFrame f) -> dstd::Result<void> {
        parts.push_back(std::move(f));
        return {};
    };
    auto reading =
        for_each_morsel(part.right.reader(), right_names_, max_rows, collect);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    if (parts.empty()) co_return dstd::Optional<DataFrame>(empty_right());
    const auto peak = join_build_peak(parts, bytes, left_fields_, left_on_,
                                      right_on_, how_, nulls_equal_, index);
    if (part.right_rows > 1 && peak > budget_) co_return dstd::nullopt;
    auto joined = join_rows(parts);
    if (!joined) co_return joined.error();
    co_return dstd::Optional<DataFrame>(std::move(*joined));
}

DataFrame GraceJoin::empty_right() const {
    DataFrame t;
    t.names = right_template_->names;
    for (const Series& c : right_template_->columns)
        t.columns.push_back(c.share());
    return t;
}

// Splits a partition whose right side is over the budget again, with the
// seed of the next level, and queues its parts first.
coro::CoroTask<dstd::Result<void>> GraceJoin::split_part(
    Work work, std::int64_t max_rows) {
    const std::size_t n = parts_for(work.part->right.total_bytes(), budget_);
    Parts subs = make_parts(n);
    const int level = work.level + 1;
    auto split_right = [&](DataFrame f) { return split(f, true, level, subs); };
    auto split_left = [&](DataFrame f) { return split(f, false, level, subs); };
    auto right_task = for_each_morsel(work.part->right.reader(), right_names_,
                                      max_rows, split_right);
    auto right_ok = co_await std::move(right_task);
    if (!right_ok) co_return right_ok;
    auto left_task = for_each_morsel(work.part->left.reader(), left_names_,
                                     max_rows, split_left);
    auto left_ok = co_await std::move(left_task);
    if (!left_ok) co_return left_ok;
    // One key holds the rows when a split leaves them all in one part: that
    // part goes block by block instead of being split again.
    const std::int64_t rows = work.part->right_rows;
    for (auto it = subs.rbegin(); it != subs.rend(); ++it) {
        const bool uncut = (*it)->right_rows == rows;
        queue_.push_front(Work{std::move(*it), level, uncut});
    }
    co_return dstd::Result<void>{};
}

// The next block of the right side of the current partition, about a quarter
// of the budget share; nothing when it is used up.
coro::CoroTask<FrameResult> GraceJoin::right_block(std::int64_t max_rows) {
    dstd::Vector<DataFrame> parts;
    std::uint64_t bytes = 0;
    const std::uint64_t limit = block_bytes(budget_);
    while (bytes < limit) {
        auto task = cur_->right->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        bytes += spill::columns_bytes(m->columns);
        DataFrame f = morsel_rows(right_names_, std::move(*m));
        parts.push_back(std::move(f));
    }
    if (parts.empty()) co_return dstd::nullopt;
    g_blocks.fetch_add(1, std::memory_order_relaxed);
    auto merged = merge_morsels(parts);
    if (!merged) co_return merged.error();
    co_return dstd::Optional<DataFrame>(std::move(*merged));
}

// Whether one right row of each key gives the join.
bool GraceJoin::reads_heads() const {
    return how_ == JoinHow::Lookup || how_ == JoinHow::Semi ||
           how_ == JoinHow::Anti;
}

// For reads_heads(): the first right row of each key, as one frame in order of
// first appearance, and in `conflicts` per row of it the first value column in
// which a later row of its key differs (-1 for none), found across blocks as
// the in-memory join finds it.
coro::CoroTask<dstd::Result<DataFrame>> GraceJoin::lookup_heads(
    dstd::Vector<std::int64_t>& conflicts, std::int64_t max_rows) {
    struct Head {
        std::size_t part;
        std::int64_t row;
    };
    dstd::StringViewMap<std::size_t> index;
    dstd::Vector<Head> heads;
    dstd::Vector<DataFrame> frames;
    dstd::Vector<std::size_t> values;
    for (std::size_t c = 0; c < right_names_.size(); ++c)
        if (std::find(right_key_.begin(), right_key_.end(), c) ==
            right_key_.end())
            values.push_back(c);
    for (;;) {
        auto block_task = right_block(max_rows);
        auto block = co_await std::move(block_task).or_fail();
        if (!block) break;
        RowKeys keys(flat_keys(*block, right_key_), nulls_equal_);
        const std::int64_t n = block->num_rows();
        const std::size_t part = frames.size();
        dstd::Vector<std::int64_t> picks;
        dstd::Vector<std::int64_t> at(static_cast<std::size_t>(n), -1);
        for (std::int64_t r = 0; r < n; ++r) {
            const dstd::String* const text = keys.text(r);
            if (!text) continue;
            const auto [it, fresh] = index.try_emplace(*text, heads.size());
            if (fresh) {
                heads.push_back(
                    Head{part, static_cast<std::int64_t>(picks.size())});
                picks.push_back(r);
                conflicts.push_back(-1);
            }
            at[static_cast<std::size_t>(r)] =
                static_cast<std::int64_t>(it->second);
        }
        if (!picks.empty()) {
            DataFrame f;
            f.names = right_names_;
            for (const Series& c : block->columns)
                f.columns.push_back(c.take(picks));
            frames.push_back(std::move(f));
        }
        for (std::int64_t r = 0; r < n; ++r) {
            const std::int64_t i = at[static_cast<std::size_t>(r)];
            if (i < 0 || conflicts[static_cast<std::size_t>(i)] >= 0) continue;
            const Head& h = heads[static_cast<std::size_t>(i)];
            if (h.part == part && picks[static_cast<std::size_t>(h.row)] == r)
                continue;
            const DataFrame& head = frames[h.part];
            for (const std::size_t c : values)
                if (!dataframe::query::same_cell(head.columns[c], h.row,
                                                 block->columns[c], r)) {
                    conflicts[static_cast<std::size_t>(i)] =
                        static_cast<std::int64_t>(c);
                    break;
                }
        }
    }
    if (frames.empty()) co_return empty_right();
    co_return merge_morsels(frames);
}

void GraceJoin::NestGroups::reset(int seed) {
    level = seed;
    rows = 0;
    bytes = 0;
    buckets.assign(NEST_BUCKETS, Bucket{});
    mixed.clear();
}

void GraceJoin::NestGroups::add(std::uint64_t hash, std::uint64_t row_bytes) {
    ++rows;
    bytes += row_bytes;
    Bucket& b = buckets[dstd::hash::partition_of(hash, NEST_BUCKETS, level)];
    b.bytes += row_bytes;
    if (b.hash == hash) {
        b.votes += row_bytes;
    } else if (b.votes >= row_bytes) {
        b.votes -= row_bytes;
    } else {
        b.hash = hash;
        b.votes = row_bytes - b.votes;
    }
}

void GraceJoin::NestGroups::pack(std::uint64_t limit) {
    std::uint32_t open = NONE;
    std::uint64_t used = 0;
    const auto new_group = [this](bool is_mixed) {
        mixed.push_back(is_mixed);
        return count() - 1;
    };
    for (Bucket& b : buckets) {
        std::uint64_t rest = b.bytes;
        if (b.bytes > limit && b.votes >= limit) {
            b.alone = new_group(false);
            rest -= b.votes;
        }
        if (rest == 0) continue;
        if (rest > limit) {
            b.group = new_group(true);
            continue;
        }
        if (open == NONE || used + rest > limit) {
            open = new_group(false);
            used = 0;
        }
        used += rest;
        b.group = open;
    }
}

bool GraceJoin::NestGroups::is_reread() const {
    if (std::find(mixed.begin(), mixed.end(), 1) != mixed.end()) return false;
    const std::uint32_t n = count();
    return n < 2 ||
           (n <= MOST_REREADS && (n - 1) * ROW_COST_BYTES * rows <= bytes);
}

std::uint32_t GraceJoin::NestGroups::of(std::uint64_t hash) const {
    const Bucket& b =
        buckets[dstd::hash::partition_of(hash, NEST_BUCKETS, level)];
    return b.alone != NONE && b.hash == hash ? b.alone : b.group;
}

dstd::Result<dstd::UniquePtr<Cursor>> GraceJoin::open_run() const {
    if (cur_->run.file.path.empty()) return cur_->part->right.reader();
    auto opened = spill::Reader::open(cur_->run.file);
    if (!opened) return opened.error();
    return dstd::UniquePtr<Cursor>(std::move(*opened));
}

void GraceJoin::drop_run() {
    if (!cur_->run.file.path.empty()) dir_->remove_run(cur_->run.file.path);
    cur_->run = {};
}

// Reads the current run once and packs its keys into groups. A row with a
// null key is in no list, so it has no group.
coro::CoroTask<dstd::Result<void>> GraceJoin::assign_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    c.groups.reset(c.run.level);
    c.group = 0;
    auto add = [&](DataFrame f) -> dstd::Result<void> {
        const std::int64_t n = f.num_rows();
        auto room =
            join_room(static_cast<std::size_t>(n) * sizeof(std::size_t) +
                      flat_key_bytes(f, right_key_));
        if (!room) return room.error();
        const dstd::Vector<std::size_t> bytes =
            gathered_row_bytes(f.columns, n);
        RowKeys keys(flat_keys(f, right_key_));
        for (std::int64_t r = 0; r < n; ++r)
            if (const auto hash = keys.hash(r))
                c.groups.add(*hash, bytes[static_cast<std::size_t>(r)]);
        return {};
    };
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, add);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    c.groups.pack(block_bytes(budget_));
    co_return dstd::Result<void>{};
}

// Writes the rows of the current run to files that hold one group each, or
// some groups that follow each other when there are more groups than files, and
// makes the files the next runs.
coro::CoroTask<dstd::Result<void>> GraceJoin::write_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    const std::size_t groups = c.groups.count();
    const std::size_t files = std::min(groups, MAX_PARTS);
    auto made = spill::HashPartitions::make(*dir_, files);
    if (!made) co_return made.error();
    spill::HashPartitions& out = *made;
    auto write = [&](const DataFrame& f) -> dstd::Result<void> {
        const std::int64_t n = f.num_rows();
        auto room = join_room(static_cast<std::size_t>(n) * PICK_BYTES +
                              flat_key_bytes(f, right_key_));
        if (!room) return room.error();
        RowKeys keys(flat_keys(f, right_key_));
        dstd::Vector<dstd::Vector<std::int64_t>> picks(files);
        for (std::int64_t r = 0; r < n; ++r)
            if (const auto hash = keys.hash(r))
                picks[c.groups.of(*hash) * files / groups].push_back(r);
        room->release();
        for (std::size_t p = 0; p < files; ++p) {
            if (picks[p].empty()) continue;
            auto rows = take_rows(f.columns, picks[p]);
            if (!rows) return rows.error();
            auto wrote =
                out.write(p, *rows, static_cast<std::int64_t>(picks[p].size()));
            if (!wrote) return wrote;
        }
        return {};
    };
    // Small morsels are joined first, so a file is not made of tiny pieces.
    const std::uint64_t limit = block_bytes(budget_);
    dstd::Vector<DataFrame> parts;
    std::uint64_t held = 0;
    auto write_held = [&]() -> dstd::Result<void> {
        if (parts.size() > 1 && concat_how_for(parts) == ConcatHow::Vertical) {
            auto joined = join_rows(parts);
            if (!joined) return joined.error();
            parts.clear();
            parts.push_back(std::move(*joined));
        }
        for (const DataFrame& f : parts) {
            auto wrote = write(f);
            if (!wrote) return wrote;
        }
        parts.clear();
        held = 0;
        return {};
    };
    auto hold = [&](DataFrame f) -> dstd::Result<void> {
        held += spill::columns_bytes(f.columns);
        parts.push_back(std::move(f));
        return held < limit ? dstd::Result<void>{} : write_held();
    };
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, hold);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    auto rest = write_held();
    if (!rest) co_return rest.error();
    auto closed = out.close();
    if (!closed) co_return closed.error();
    std::size_t end = groups;
    for (std::size_t p = files; p-- > 0;) {
        std::size_t first = end;
        while (first > 0 && (first - 1) * files / groups == p) --first;
        const bool is_group = end - first == 1 && !c.groups.mixed[first];
        c.runs.push_back(NestRun{out.file(p), c.run.level + 1, is_group});
        end = first;
    }
    co_return dstd::Result<void>{};
}

// The rows of `group` of the current run, or all of them for NONE, in right
// order.
coro::CoroTask<dstd::Result<DataFrame>> GraceJoin::read_group(
    std::uint32_t group, std::int64_t max_rows) {
    const NestGroups& groups = cur_->groups;
    dstd::Vector<DataFrame> parts;
    auto pick = [&](DataFrame f) -> dstd::Result<void> {
        if (group == NestGroups::NONE) {
            parts.push_back(std::move(f));
            return {};
        }
        const std::int64_t n = f.num_rows();
        auto room = join_room(static_cast<std::size_t>(n) * PICK_BYTES +
                              flat_key_bytes(f, right_key_));
        if (!room) return room.error();
        RowKeys keys(flat_keys(f, right_key_));
        dstd::Vector<std::int64_t> picks;
        for (std::int64_t r = 0; r < n; ++r)
            if (const auto hash = keys.hash(r);
                hash && groups.of(*hash) == group)
                picks.push_back(r);
        room->release();
        if (picks.empty()) return {};
        if (static_cast<std::int64_t>(picks.size()) == n) {
            parts.push_back(std::move(f));
            return {};
        }
        auto rows = take_rows(f.columns, picks);
        if (!rows) return rows.error();
        f.columns = std::move(*rows);
        parts.push_back(std::move(f));
        return {};
    };
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, pick);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    co_return join_rows(parts);
}

// The right rows of the next key group of a nest; nothing after the last one.
coro::CoroTask<FrameResult> GraceJoin::next_group(std::int64_t max_rows) {
    Current& c = *cur_;
    for (;;) {
        std::uint32_t group = NestGroups::NONE;
        if (c.group < c.groups.count()) {
            group = c.group++;
        } else {
            drop_run();
            if (c.runs.empty()) co_return dstd::nullopt;
            c.run = std::move(c.runs.back());
            c.runs.pop_back();
            c.groups.mixed.clear();
        }
        if (group != NestGroups::NONE || c.run.is_group) {
            g_blocks.fetch_add(1, std::memory_order_relaxed);
            auto reading = read_group(group, max_rows);
            DataFrame rows = co_await std::move(reading).or_fail();
            co_return dstd::Optional<DataFrame>(std::move(rows));
        }
        auto assigning = assign_groups(max_rows);
        auto assigned = co_await std::move(assigning);
        if (!assigned) co_return assigned.error();
        if (!c.groups.is_reread()) {
            auto writing = write_groups(max_rows);
            auto wrote = co_await std::move(writing);
            if (!wrote) co_return wrote.error();
            c.groups.mixed.clear();
        }
    }
}

dstd::Result<void> GraceJoin::start_join(DataFrame right,
                                         dstd::Optional<JoinIndex> index) {
    cur_->join.reset();
    auto joined = HashJoin::make(std::move(right), left_on_, right_on_, how_,
                                 suffix_, nulls_equal_, index);
    if (!joined) return joined.error();
    cur_->join.emplace(std::move(*joined));
    auto left = cur_->part->left.reader();
    if (!left) return left.error();
    cur_->left = std::move(*left);
    cur_->left_rows.reset();
    cur_->piece.reset();
    cur_->left_at = 0;
    cur_->left_base = 0;
    cur_->flushed = {};
    return dstd::Result<void>{};
}

// Reads the next block of the right side of a partition joined block by
// block (for Nest, the next key group) and builds its join; the left
// partition is then read again from the start. False when the right side is
// used up.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_block(
    std::int64_t max_rows) {
    // The last block is not held while the next one is read.
    cur_->join.reset();
    dstd::Optional<DataFrame> block;
    if (how_ == JoinHow::Nest) {
        auto group_task = next_group(max_rows);
        block = co_await std::move(group_task).or_fail();
    } else {
        auto block_task = right_block(max_rows);
        block = co_await std::move(block_task).or_fail();
    }
    if (!block) co_return false;
    auto started = start_join(std::move(*block));
    if (!started) co_return started.error();
    co_return true;
}

// The next probe of the current join: as many left rows as the output share
// allows from what the last probes made, or the rest of the matches of the
// last ones. Nothing once the left side is read.
coro::CoroTask<FrameResult> GraceJoin::probe_left(std::int64_t max_rows) {
    Current& c = *cur_;
    while (!c.left_rows || c.left_at >= c.left_rows->num_rows()) {
        if (c.left_rows) c.left_base += c.left_rows->num_rows();
        auto task = c.left->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) {
            c.left_rows.reset();
            co_return dstd::nullopt;
        }
        DataFrame f = morsel_rows(left_names_, std::move(*m));
        c.left_rows = std::move(f);
        c.left_at = 0;
    }
    const std::uint64_t share = lazy_internal::output_share(budget_);
    if (!c.piece) {
        const std::int64_t left = c.left_rows->num_rows() - c.left_at;
        const std::int64_t k =
            c.out_row_bytes == 0
                ? std::min(left, FIRST_PROBE_ROWS)
                : lazy_internal::rows_within(
                      share,
                      static_cast<std::uint64_t>(
                          static_cast<double>(c.out_row_bytes) *
                          std::max(c.expansion, 1.0)),
                      left);
        c.piece = c.left_rows->slice(c.left_at, k);
        c.place = {};
    }
    const std::int64_t from = c.place.left;
    auto probed = c.blocks && defers_left(how_)
                      ? c.join->probe_some(*c.piece, c.place, share, &c.matched,
                                           c.left_base + c.left_at)
                      : c.join->probe_some(*c.piece, c.place, share);
    if (!probed) co_return probed.error();
    DataFrame out = std::move(*probed);
    const std::int64_t k = std::max<std::int64_t>(c.place.left - from, 1);
    if (c.place.left >= c.piece->num_rows()) {
        c.left_at += c.piece->num_rows();
        c.piece.reset();
    }
    const std::int64_t made = out.num_rows();
    const double e = static_cast<double>(made) / static_cast<double>(k);
    c.expansion = std::max(e, c.expansion * 0.5);
    if (made > 0)
        c.out_row_bytes =
            std::max<std::uint64_t>(spill::columns_bytes(out.columns) /
                                        static_cast<std::uint64_t>(made),
                                    1);
    co_return dstd::Optional<DataFrame>(std::move(out));
}

// After the last block: the left rows with no match in any block, one left
// morsel at a time, joined against an empty right side for the join's output
// layout.
coro::CoroTask<FrameResult> GraceJoin::deferred_left(std::int64_t max_rows) {
    Current& c = *cur_;
    for (;;) {
        auto task = c.left->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        DataFrame f = morsel_rows(left_names_, std::move(*m));
        const std::int64_t n = f.num_rows();
        const auto flags = dstd::Span<const std::uint8_t>(c.matched).subspan(
            static_cast<std::size_t>(c.left_base), static_cast<std::size_t>(n));
        c.left_base += n;
        const auto kept =
            static_cast<std::size_t>(std::count(flags.begin(), flags.end(), 0));
        if (kept == 0) continue;
        auto room = join_room(kept * sizeof(std::int64_t));
        if (!room) co_return room.error();
        dstd::Vector<std::int64_t> picks;
        picks.reserve(kept);
        for (std::int64_t i = 0; i < n; ++i)
            if (flags[static_cast<std::size_t>(i)] == 0) picks.push_back(i);
        room->release();
        auto rows = take_rows(f.columns, picks);
        if (!rows) co_return rows.error();
        f.columns = std::move(*rows);
        auto probed = c.join->probe(f);
        if (!probed) co_return probed.error();
        co_return dstd::Optional<DataFrame>(std::move(*probed));
    }
    co_return dstd::nullopt;
}

// An empty right side gives the output layout: every row a probe sees is
// unmatched.
dstd::Result<void> GraceJoin::start_deferred() {
    auto started = start_join(empty_right());
    if (!started) return started.error();
    cur_->last_pass = true;
    return {};
}

coro::CoroTask<FrameResult> GraceJoin::next(std::int64_t max_rows) {
    for (;;) {
        if (!cur_) {
            if (queue_.empty()) co_return dstd::nullopt;
            Work work = std::move(queue_.front());
            queue_.pop_front();
            Part& p = *work.part;
            if (p.right_rows == 0 && p.left_rows == 0) continue;
            JoinIndex index;
            auto right_task = right_rows(p, max_rows, index);
            auto ready = co_await std::move(right_task).or_fail();
            const bool over = !ready;
            if (over && !work.blocks && work.level < MAX_LEVEL) {
                auto splitting = split_part(std::move(work), max_rows);
                auto split_ok = co_await std::move(splitting);
                if (!split_ok) co_return split_ok.error();
                continue;
            }
            cur_.emplace();
            cur_->part = std::move(work.part);
            if (over && reads_heads()) {
                auto right = cur_->part->right.reader();
                if (!right) co_return right.error();
                cur_->right = std::move(*right);
                dstd::Vector<std::int64_t> conflicts;
                auto heads_task = lookup_heads(conflicts, max_rows);
                DataFrame heads = co_await std::move(heads_task).or_fail();
                auto started = start_join(std::move(heads));
                if (!started) co_return started.error();
                if (how_ == JoinHow::Lookup)
                    cur_->join->set_lookup_conflicts(std::move(conflicts));
            } else if (over) {
                cur_->blocks = true;
                auto right = cur_->part->right.reader();
                if (!right) co_return right.error();
                cur_->right = std::move(*right);
                if (defers_left(how_)) {
                    const auto rows =
                        static_cast<std::size_t>(cur_->part->left_rows);
                    auto room = join_room(rows);
                    if (!room) co_return room.error();
                    cur_->matched.assign(rows, 0);
                }
                if (how_ == JoinHow::Nest)
                    cur_->runs.push_back(NestRun{{}, MAX_LEVEL + 1, false});
                auto block_task = next_block(max_rows);
                auto next_block_ok = co_await std::move(block_task);
                if (!next_block_ok.has_value()) co_return next_block_ok.error();
                if (!next_block_ok.value()) {
                    auto deferred = start_deferred();
                    if (!deferred) co_return deferred.error();
                }
            } else {
                auto started = start_join(std::move(*ready), index);
                if (!started) co_return started.error();
            }
        }
        if (cur_->last_pass) {
            auto deferred_task = deferred_left(max_rows);
            auto out = co_await std::move(deferred_task).or_fail();
            if (out) {
                co_return dstd::Optional<DataFrame>(std::move(*out));
            }
            cur_.reset();
            continue;
        }
        if (cur_->left) {
            auto probe_task = probe_left(max_rows);
            auto out = co_await std::move(probe_task).or_fail();
            if (out) {
                if (out->num_rows() > 0)
                    co_return dstd::Optional<DataFrame>(std::move(*out));
                continue;
            }
            cur_->left.reset();
        }
        auto rest =
            cur_->join->flush_some(left_names_, left_templates_, cur_->flushed,
                                   lazy_internal::output_share(budget_));
        if (!rest) co_return rest.error();
        if (rest->num_rows() > 0)
            co_return dstd::Optional<DataFrame>(std::move(*rest));
        bool exhausted = false;
        if (cur_->blocks) {
            auto block_task = next_block(max_rows);
            auto more = co_await std::move(block_task);
            if (!more.has_value()) co_return more.error();
            exhausted = !more.value();
        }
        if (exhausted) {
            if (defers_left(how_)) {
                auto deferred = start_deferred();
                if (!deferred) co_return deferred.error();
            } else {
                cur_.reset();
            }
        } else if (!cur_->blocks) {
            cur_.reset();
        }
    }
}

}  // namespace dftracer::utils::dataframe
