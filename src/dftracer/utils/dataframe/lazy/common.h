// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_COMMON_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_COMMON_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dataframe/agg.h>        // streaming group-by state
#include <dftracer/utils/dataframe/batch_ops.h>  // concat_columns, take, concat
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/field_stat.h>  // FieldStat (describe)
#include <dftracer/utils/dataframe/grace_join.h>  // GraceJoin (join cursor)
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>  // row_key, cell_to_string
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series (typed null templates)
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>  // dataframe_handle_wrap/take
#include <dftracer/utils/dataframe/internal/decimal.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>  // expr_handle_wrap/unwrap
#include <dftracer/utils/dataframe/internal/fingerprint.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/internal/name_cache.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/internal/rest_column.h>
#include <dftracer/utils/dataframe/internal/schema_types.h>  // dftu_schema
#include <dftracer/utils/dataframe/internal/spill.h>  // external-merge spill
#include <dftracer/utils/dataframe/join.h>            // HashJoin (join cursor)
#include <dftracer/utils/dataframe/kernels/field_stat.h>  // field_stat_reduce (SIMD)
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/parallel.h>  // parallel_for (parallel sinks)
#include <dftracer/utils/dataframe/types.h>     // byte_width, buffer_bytes
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/hash.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>  // compute_memory_budget
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <stdexcept>
#include <typeindex>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>

namespace dftracer::utils::dataframe::lazy_internal {

/// A cursor, or the error that stopped it from opening.
using CursorResult = dstd::Result<dstd::UniquePtr<Cursor>>;

/// The result of a factory that has no cursor to give and no error to report.
inline CursorResult no_cursor() {
    return CursorResult{dstd::UniquePtr<Cursor>{}};
}

inline dstd::Vector<const Series*> column_ptrs(dstd::Span<const Series> cols) {
    dstd::Vector<const Series*> in;
    in.reserve(cols.size());
    for (const Series& c : cols) in.push_back(&c);
    return in;
}

template <class Name>
inline int column_index_in(dstd::Span<const Name> names,
                           dstd::StringView name) {
    for (std::size_t i = 0; i < names.size(); ++i)
        if (dstd::StringView{names[i]} == name) return static_cast<int>(i);
    return -1;
}

inline int column_index_of(dstd::Span<const dstd::String> names,
                           dstd::StringView name) {
    return column_index_in<dstd::String>(names, name);
}

inline int column_index_of(dstd::Span<const dstd::SharedString> names,
                           dstd::StringView name) {
    return column_index_in<dstd::SharedString>(names, name);
}

// The index of column `name` of `sch`. A name that is not there is the error of
// the op `op`: NotFound "<op>: no column named <name>".
inline dstd::Result<int> require_col_at(int at, dstd::StringView name,
                                        dstd::StringView op) {
    if (at < 0)
        return common::make_error<"{}: no column named {}">(
            common::ErrorCode::NotFound, op, name);
    return at;
}

inline dstd::Result<int> require_col(dstd::Span<const dstd::String> sch,
                                     dstd::StringView name,
                                     dstd::StringView op) {
    return require_col_at(column_index_of(sch, name), name, op);
}

inline dstd::Result<int> require_col(dstd::Span<const dstd::SharedString> sch,
                                     dstd::StringView name,
                                     dstd::StringView op) {
    return require_col_at(column_index_of(sch, name), name, op);
}

// The first name of `cols` that `sch` lacks, as the error of the op `op`. Every
// caller that allows an open schema (no names yet) checks for the empty schema
// first, because an open schema has no column to match.
inline dstd::Result<void> require_cols(dstd::Span<const dstd::String> sch,
                                       dstd::Span<const dstd::String> cols,
                                       dstd::StringView op) {
    for (const dstd::String& c : cols) {
        auto at = require_col(sch, c, op);
        if (!at) return at.error();
    }
    return {};
}

// Column `c` of every frame in `frames`, rebuilt as one column and reordered by
// `order`.
template <class Frames>
dstd::Result<Series> gather_column(const Frames& frames, std::size_t c,
                                   dstd::Span<const std::int64_t> order) {
    dstd::Vector<const Series*> parts;
    parts.reserve(frames.size());
    for (const auto& f : frames) parts.push_back(&f[c]);
    auto joined = concat_columns(parts);
    if (!joined) return joined.error();
    return joined->take(order);
}

// An all-null column of `rows` rows of the type of `f`, with the type's
// parameters. Refuses a type it cannot rebuild rather than emit a column that
// has silently lost them; `why` says what has no rows to take the type from.
// An empty column of the nested type `dt` (a LIST or a STRUCT, at any depth,
// over leaves that `null_column_of` rebuilds), or nullopt for another type.
inline dstd::Optional<Series> empty_nested_of(const DataType& dt) {
    const auto leaf = [](const DataType& t) {
        return t.fields.empty() &&
               (byte_width(t.id).has_value() || t.id == TypeId::String ||
                t.id == TypeId::Binary);
    };
    const auto empty_of = [&](const DataType& t) -> dstd::Optional<Series> {
        if (leaf(t)) {
            Series s = Series::nulls(t.id, 0);
            s.handle()->params = t.params;
            return s;
        }
        return empty_nested_of(t);
    };
    if (dt.id == TypeId::List && dt.fields.size() == 1) {
        dstd::Optional<Series> child = empty_of(dt.fields.front().type);
        if (!child) return dstd::nullopt;
        const std::int32_t zero = 0;
        return Series::list(dstd::Span<const std::int32_t>(&zero, 1),
                            std::move(*child));
    }
    if (dt.id == TypeId::Struct && !dt.fields.empty()) {
        dstd::Vector<dstd::String> names;
        dstd::Vector<Series> children;
        for (const Field& c : dt.fields) {
            dstd::Optional<Series> child = empty_of(c.type);
            if (!child) return dstd::nullopt;
            names.push_back(c.name);
            children.push_back(std::move(*child));
        }
        return Series::structs(dstd::Span<const dstd::String>(names),
                               std::move(children));
    }
    return dstd::nullopt;
}

inline dstd::Result<Series> null_column_of(const Field& f, std::int64_t rows,
                                           dstd::StringView who,
                                           dstd::StringView why) {
    const DataType& dt = f.type;
    // A nested type: its empty column, then `rows` null rows taken from it.
    if (dstd::Optional<Series> nested = empty_nested_of(dt)) {
        if (rows == 0) return std::move(*nested);
        const dstd::Vector<std::int64_t> none(static_cast<std::size_t>(rows),
                                              -1);
        return nested->take(none);
    }
    const bool list_like = dt.id == TypeId::List ||
                           dt.id == TypeId::LargeList || dt.id == TypeId::Map ||
                           dt.id == TypeId::FixedSizeList;
    if ((list_like && dt.fields.size() == 1) || dt.id == TypeId::Struct) {
        // Null rows hold no elements, but a fixed-size list row still spans
        // its width in the child.
        auto* col = new dftu_series();
        Series out{col};
        col->type = dt.id;
        col->encoding = Encoding::Flat;
        col->length = rows;
        col->params = dt.params;
        const std::size_t n = static_cast<std::size_t>(rows);
        if (rows > 0) {
            const dstd::Vector<std::uint8_t> none((n + 7) / 8, 0);
            col->validity = copy_bitmap(none.data(), rows);
            col->null_count = rows;
        }
        if (dt.id == TypeId::Struct) {
            for (const Field& field : dt.fields) {
                dstd::Result<Series> c = null_column_of(field, rows, who, why);
                if (!c) return c.error();
                col->nested.push_back({adopt_series(c->release()), field.name});
            }
            return out;
        }
        const std::int64_t elems =
            dt.id == TypeId::FixedSizeList ? rows * dt.fixed_size() : 0;
        dstd::Result<Series> c = null_column_of(dt.fields[0], elems, who, why);
        if (!c) return c.error();
        col->set_child(adopt_series(c->release()));
        if (dt.id != TypeId::FixedSizeList) {
            const std::size_t width = dt.id == TypeId::LargeList
                                          ? sizeof(std::int64_t)
                                          : sizeof(std::int32_t);
            col->offsets = new_buffer((n + 1) * width);
            std::memset(writable(col->offsets), 0, col->offsets.size());
        }
        return out;
    }
    const bool large =
        dt.id == TypeId::LargeString || dt.id == TypeId::LargeBinary;
    const bool fixed = dt.id == TypeId::FixedSizeBinary && dt.fixed_size() > 0;
    const bool rebuildable =
        dt.fields.empty() &&
        (byte_width(dt.id).has_value() || dt.id == TypeId::String ||
         dt.id == TypeId::Binary || large || fixed);
    if (!rebuildable)
        return common::make_error<
            "{}: cannot build a null column of type {} for column '{}' when "
            "{}">(common::ErrorCode::Internal, who, type_name(dt.id), f.name,
                  why);
    if (fixed) {
        // byte_width has no width for FixedSizeBinary; the type carries it.
        const std::size_t w = static_cast<std::size_t>(dt.fixed_size());
        const std::size_t n = static_cast<std::size_t>(rows);
        auto* col = new dftu_series();
        col->type = dt.id;
        col->encoding = Encoding::Flat;
        col->length = rows;
        col->set_fixed_size(dt.fixed_size());
        col->data = new_buffer(n * w == 0 ? 1 : n * w);
        std::memset(writable(col->data), 0, col->data.size());
        const dstd::Vector<std::uint8_t> none((n + 7) / 8, 0);
        if (rows > 0) col->validity = copy_bitmap(none.data(), rows);
        col->null_count = rows;
        return Series{col};
    }
    if (large)
        return Series::nulls(dt.id == TypeId::LargeString ? TypeId::String
                                                          : TypeId::Binary,
                             rows)
            .cast(dt.id);
    Series s = Series::nulls(dt.id, rows);
    s.handle()->params = dt.params;
    return s;
}

// A frame over the columns of a morsel, named `names` or, with none, unnamed.
inline DataFrame frame_of(dstd::Vector<Series>&& columns,
                          dstd::Vector<dstd::SharedString> names = {}) {
    DataFrame out;
    out.names = names.empty() ? dstd::Vector<dstd::SharedString>(columns.size())
                              : std::move(names);
    out.columns = std::move(columns);
    return out;
}

// Whether `c` is a text or binary dictionary or view, which a fold reads as it
// is. A column of another layout it reads FLAT.
inline bool is_text_by_ref(const Series& c) {
    return (c.type() == TypeId::String || c.type() == TypeId::LargeString ||
            c.type() == TypeId::Binary || c.type() == TypeId::LargeBinary) &&
           (c.encoding() == Encoding::Dictionary ||
            c.encoding() == Encoding::View);
}

// The rows [off, off + len) of a morsel, also for list and struct columns.
inline Morsel slice_morsel(const Morsel& m, std::int64_t off,
                           std::int64_t len) {
    DataFrame tmp;
    tmp.names.assign(m.columns.size(), dstd::SharedString());
    for (const Series& c : m.columns) tmp.columns.push_back(c.share());
    DataFrame s = tmp.slice(off, len);
    Morsel out;
    out.rows = len;
    if (m.numbered) out.set_row_id(m.row_id() + off);
    out.columns.reserve(s.columns.size());
    const bool capped = memory::explicit_hard_cap() != 0;
    for (const Series& c : s.columns) {
        // Under the hard cap a text or binary dictionary or view slice is made
        // FLAT only when the room is there; else it stays a slice of the same
        // buffers, and the op that reads it admits its own copy. Other types
        // are read as FLAT, so they are always made FLAT.
        if (capped && is_text_by_ref(c)) {
            const memory::Reservation room =
                memory::detail::current_pool().try_reserve(
                    spill::flat_bytes(c));
            out.columns.push_back(room ? c.materialize() : c.share());
            continue;
        }
        out.columns.push_back(c.materialize());
    }
    return out;
}

// The bytes slice_morsel copies for `len` rows of `m` from `off`: a validity
// bitmap, bool bits, and each column that is not FLAT made FLAT with an index
// a row, but for a text dictionary or view, which stays shared with no room.
// Only the rows asked for count, as a few can hold most of the text.
inline std::size_t slice_copy_bytes(const Morsel& m, std::int64_t len,
                                    std::int64_t off = 0) {
    if (m.rows <= 0 || len <= 0) return 0;
    const auto rows = static_cast<std::size_t>(m.rows);
    const auto n = static_cast<std::size_t>(len);
    const std::size_t bitmap = (n + 7) / 8;
    std::size_t need = 0;
    for (const Series& c : m.columns) {
        const TypeId t = c.type();
        const Encoding e = c.encoding();
        const bool text = t == TypeId::String || t == TypeId::LargeString ||
                          t == TypeId::Binary || t == TypeId::LargeBinary;
        if (c.handle()->validity.block())
            need = dstd::bits::add_sat(need, bitmap);
        if (text && (e == Encoding::Dictionary || e == Encoding::View))
            continue;
        if (e == Encoding::Flat && !is_nested(t)) {
            if (t == TypeId::Bool) need = dstd::bits::add_sat(need, bitmap);
            continue;
        }
        const Series part = is_nested(t) ? Series{} : c.slice(off, len);
        if (part.valid() && part.encoding() == Encoding::Flat) continue;
        need = dstd::bits::add_sat(
            need, dstd::bits::add_sat(
                      dstd::bits::add_sat(
                          part.valid() ? spill::flat_bytes(part)
                                       : spill::part_flat_bytes(c, n, rows),
                          spill::child_index_bytes(c)),
                      dstd::bits::mul_sat(n, sizeof(std::int64_t))));
    }
    return need;
}

// The most a count block of a shared handle to a new series takes. It holds a
// table pointer, two counts, the pointer, its deleter and its allocator.
inline constexpr std::size_t SHARE_BLOCK_BYTES = 6 * sizeof(void*);

// The bytes a copy of a child column list takes, names included.
inline std::size_t nested_list_bytes(dstd::Span<const dftu_nested> list) {
    std::size_t total = list.size() * sizeof(dftu_nested);
    for (const dftu_nested& n : list)
        total = dstd::bits::add_sat(total, n.name.size());
    return total;
}

// True when slice_unnamed shares the buffers of a flat (not chunked) column.
inline bool slices_in_place(const dftu_series& s) {
    const bool text = s.type == TypeId::String || s.type == TypeId::Binary ||
                      s.type == TypeId::LargeString ||
                      s.type == TypeId::LargeBinary;
    switch (s.encoding) {
        case Encoding::Selection:
        case Encoding::Dictionary:
        case Encoding::View:
            return static_cast<bool>(s.data.block());
        case Encoding::Flat:
            if (text) return static_cast<bool>(s.offsets.block());
            return byte_width(s.type, s.fixed_size()).value_or(0) != 0 &&
                   static_cast<bool>(s.data.block());
        default:
            return false;
    }
}

// The bytes slice_unnamed allocates for `len` rows of `s` from `off`, the new
// series and its repacked bitmaps and chunk table included. `ok` is false when
// the slice gives up, and the bytes are then those it held before that.
inline std::size_t slice_body_bytes(const dftu_series& s, std::int64_t off,
                                    std::int64_t len, bool& ok) {
    using dstd::bits::add_sat;
    ok = true;
    if (s.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(s.data.data());
        std::size_t total =
            s.nested.size() * sizeof(dstd::SharedPtr<dftu_series>);
        std::size_t parts = 0;
        const dftu_series* only = nullptr;
        for (std::size_t k = 0; k < s.nested.size(); ++k) {
            const std::int64_t lo = std::max(off, starts[k]);
            const std::int64_t hi = std::min(off + len, starts[k + 1]);
            if (hi <= lo) continue;
            const dftu_series& part = *s.nested[k].series;
            total = add_sat(
                total, slice_body_bytes(part, lo - starts[k], hi - lo, ok));
            if (!ok) return total;
            total = add_sat(total, SHARE_BLOCK_BYTES);
            ++parts;
            only = &part;
        }
        if (parts > 1)
            return add_sat(total, sizeof(dftu_series) +
                                      parts * sizeof(dftu_nested) +
                                      (parts + 1) * sizeof(std::int64_t));
        // One chunk is copied out once more, with its child list.
        if (parts == 1)
            return add_sat(
                total, sizeof(dftu_series) + nested_list_bytes(only->nested));
        if (s.nested.empty()) return total;
        return add_sat(total,
                       slice_body_bytes(*s.nested.front().series, 0, 0, ok));
    }
    if (!slices_in_place(s)) {
        ok = false;
        return 0;
    }
    const bool on_byte = (off & 7) == 0;
    const bool bool_map = s.type == TypeId::Bool &&
                          s.encoding == Encoding::Flat &&
                          !(on_byte && (len & 7) == 0);
    const bool null_map = s.validity.block() && !on_byte && len > 0;
    const std::size_t maps = (bool_map ? 1u : 0u) + (null_map ? 1u : 0u);
    // The slice also copies the list of child columns.
    return add_sat(sizeof(dftu_series) + nested_list_bytes(s.nested),
                   maps * static_cast<std::size_t>((len + 7) / 8));
}

// The bytes dftu_series_slice allocates. It slices the body, and each label
// level of the outer column into a new label list. A Series owns the result
// with no count block.
inline std::size_t slice_repack_bytes(const dftu_series& s, std::int64_t off,
                                      std::int64_t len) {
    using dstd::bits::add_sat;
    bool ok = true;
    std::size_t total = slice_body_bytes(s, off, len, ok);
    if (!ok || !s.labels) return total;
    total = add_sat(total, sizeof(dftu_labels) + SHARE_BLOCK_BYTES +
                               nested_list_bytes(s.labels->levels));
    for (const dftu_nested& level : s.labels->levels) {
        total = add_sat(total, slice_body_bytes(*level.series, off, len, ok));
        if (!ok) return total;
        total = add_sat(total, SHARE_BLOCK_BYTES);
    }
    return total;
}

// As slice_morsel, but under the hard cap its copies are asked first, and the
// OutOfMemory error comes back when the room is not there.
inline dstd::Result<Morsel> try_slice_morsel(const Morsel& m, std::int64_t off,
                                             std::int64_t len) {
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need = slice_copy_bytes(m, len, off);
        if (need != 0) {
            room = memory::detail::current_pool().try_reserve(need);
            if (!room)
                return dstd::Unexpected(
                    dstd::Error::from_format<"slice: no memory for {} bytes "
                                             "of copies">(
                        dstd::Condition::OutOfMemory, need));
        }
    }
    return slice_morsel(m, off, len);
}

// ---- output morsels within the budget ----

// Whether `budget` limits anything: it does not when it is 0 (unset) or
// memory::NO_SPILL_BUDGET.
inline bool has_cap(std::uint64_t budget) {
    return budget != memory::NO_SPILL_BUDGET && budget > 0;
}

// A budget no larger than the hard cap, so a batch is cut to fit under it.
inline std::uint64_t within_hard_cap(std::uint64_t budget) {
    const std::uint64_t cap = memory::explicit_hard_cap();
    if (cap == 0) return budget;
    return has_cap(budget) ? std::min(budget, cap) : cap;
}

// The budget of a group by that runs again and spills, after a run in memory
// was out of memory: a share of the room left under the hard cap, which the
// automatic budget ignores, and no more than half of what a reservation can
// take, as a state asks for twice its bytes when it is written. Live bytes
// count, not the pages the failed run left cached.
inline std::uint64_t spill_retry_budget(std::uint64_t memory_budget) {
    const std::size_t cap = memory::explicit_hard_cap();
    if (cap == 0) return memory_budget;
    const std::size_t used = memory::detail::Manager::get().stats().live;
    const auto left = [used](std::size_t most) {
        return used < most ? most - used : 0;
    };
    return std::max<std::uint64_t>(
        1, std::min(left(cap) / 4,
                    left(memory::detail::fallible_cap_for(cap)) / 2));
}

// The bytes one output morsel may take of `budget`.
inline std::uint64_t output_share(std::uint64_t budget) {
    return has_cap(budget) ? std::max<std::uint64_t>(budget / share::OUTPUT, 1)
                           : memory::NO_SPILL_BUDGET;
}

// How many rows of `bytes_per_row` bytes fit `byte_share`, between 1 and
// `max_rows`. A row wider than the share still gets one row.
inline std::int64_t rows_within(std::uint64_t byte_share,
                                std::uint64_t bytes_per_row,
                                std::int64_t max_rows) {
    if (byte_share == memory::NO_SPILL_BUDGET) return max_rows;
    const std::uint64_t fit =
        byte_share / std::max<std::uint64_t>(bytes_per_row, 1);
    return std::clamp<std::int64_t>(
        static_cast<std::int64_t>(std::min<std::uint64_t>(fit, max_rows)), 1,
        max_rows);
}

// Hands an input morsel to an op in slices, so the op decides how many rows
// to take at once. A slice shares the morsel's buffers.
class MorselFeed {
   public:
    // True when a row is left to take; reads the next morsel when the last
    // one is used up. The error is the one the input ended its read with.
    coro::CoroTask<dstd::Result<bool>> fill(Cursor& in, std::int64_t max_rows) {
        while (!cur_ || pos_ >= cur_->rows) {
            auto next = in.next(max_rows);
            cur_ = co_await std::move(next).or_fail();
            pos_ = 0;
            if (!cur_) co_return false;
        }
        co_return true;
    }
    const Morsel& current() const { return *cur_; }
    std::int64_t position() const { return pos_; }
    std::int64_t remaining() const { return cur_ ? cur_->rows - pos_ : 0; }

    // The next `n` rows, at most the rows left. Under the hard cap the
    // slice's copies are asked first.
    dstd::Result<Morsel> try_take(std::int64_t n) {
        auto out = try_peek(n);
        if (out) skip(out->rows);
        return out;
    }

    // The rows of try_take(), which stay to be taken.
    dstd::Result<Morsel> try_peek(std::int64_t n) const {
        n = std::min(n, remaining());
        auto out = try_slice_morsel(*cur_, pos_, n);
        if (!out) return out.error();
        // The dyn names and order claim go with the slice.
        if (cur_->dyn) out->dyn = dstd::make_unique<MorselDyn>(*cur_->dyn);
        out->ordering = cur_->ordering;
        out->ordered_column = cur_->ordered_column;
        out->ordered_descending = cur_->ordered_descending;
        return out;
    }
    void skip(std::int64_t n) { pos_ += n; }

   private:
    dstd::Optional<Morsel> cur_;
    std::int64_t pos_ = 0;
};

// Cuts one finished result into morsels of at most `max_rows` rows and
// `byte_share` bytes. The slices share the result's buffers. A result with no
// rows still leaves as one morsel, because its columns carry the names and
// types that a consumer builds the empty table from.
class ResultChunks {
   public:
    void set(Morsel result) {
        rest_ = std::move(result);
        pos_ = 0;
        pending_ = true;
        bytes_per_row_ = rest_.rows > 0
                             ? spill::columns_bytes(rest_.columns) /
                                   static_cast<std::uint64_t>(rest_.rows)
                             : 0;
    }
    bool empty() const { return !pending_; }
    MorselResult next(std::int64_t max_rows, std::uint64_t byte_share) {
        const std::int64_t n =
            std::min(rest_.rows - pos_,
                     rows_within(byte_share, bytes_per_row_, max_rows));
        if (pos_ == 0 && n == rest_.rows) {
            pos_ = n;
            pending_ = false;
            return dstd::Optional<Morsel>(std::move(rest_));
        }
        auto sliced = try_slice_morsel(rest_, pos_, n);
        if (!sliced) return sliced.error();
        Morsel out = std::move(*sliced);
        // The names of a dynamic schema and the order claim go with each slice.
        if (rest_.dyn) out.dyn = dstd::make_unique<MorselDyn>(*rest_.dyn);
        out.ordering = rest_.ordering;
        out.ordered_column = rest_.ordered_column;
        out.ordered_descending = rest_.ordered_descending;
        pos_ += n;
        pending_ = pos_ < rest_.rows;
        if (!pending_) rest_ = Morsel{};
        return dstd::Optional<Morsel>(std::move(out));
    }

   private:
    Morsel rest_;
    std::int64_t pos_ = 0;
    std::uint64_t bytes_per_row_ = 0;
    bool pending_ = false;
};

// How many input rows to hand an op whose output can be larger than its
// input, from what the last calls made: output rows per input row, and bytes
// per output row. It starts small, so the first call of an op that multiplies
// its input cannot be a large one.
class ExpansionGovernor {
   public:
    explicit ExpansionGovernor(std::uint64_t byte_share) : share_(byte_share) {}

    std::int64_t rows(std::int64_t max_rows) const {
        if (share_ == memory::NO_SPILL_BUDGET) return max_rows;
        const double out_rows =
            static_cast<double>(share_) / static_cast<double>(row_bytes_);
        const double in_rows = out_rows / std::max(expansion_, 1.0);
        const std::int64_t k = static_cast<std::int64_t>(
            std::min<double>(in_rows, static_cast<double>(max_rows)));
        return std::clamp<std::int64_t>(
            seen_ ? k : std::min<std::int64_t>(k, FIRST_ROWS), 1, max_rows);
    }

    // What an op is known to make before it has run: `expansion` output rows
    // of `row_bytes` bytes per input row.
    void seed(double expansion, std::uint64_t row_bytes) {
        expansion_ = expansion;
        row_bytes_ = std::max<std::uint64_t>(row_bytes, 1);
        seen_ = true;
    }

    void observe(std::int64_t in_rows, std::int64_t out_rows,
                 std::uint64_t out_bytes) {
        if (in_rows <= 0) return;
        const double e =
            static_cast<double>(out_rows) / static_cast<double>(in_rows);
        expansion_ = seen_ ? std::max(e, expansion_ * 0.5) : e;
        if (out_rows > 0)
            row_bytes_ = std::max<std::uint64_t>(
                out_bytes / static_cast<std::uint64_t>(out_rows), 1);
        seen_ = true;
    }

   private:
    static constexpr std::int64_t FIRST_ROWS = 8;
    std::uint64_t share_;
    double expansion_ = 1.0;
    std::uint64_t row_bytes_ = 64;
    bool seen_ = false;
};

// The columns `idx` of `cols`, flat, for row keys and comparisons.
inline dstd::Vector<Series> key_columns(dstd::Span<const Series> cols,
                                        dstd::Span<const std::size_t> idx) {
    dstd::Vector<Series> out;
    out.reserve(idx.size());
    for (std::size_t c : idx)
        out.push_back(cols[c].is_flat() ? cols[c].share()
                                        : cols[c].materialize());
    return out;
}

// Default scan chunk when the caller does not set one (batch_size <= 0).
inline constexpr std::int64_t DEFAULT_BATCH_SIZE =
    common::constants::dataframe::BATCH_SIZE;

template <class Name>
inline bool has_rest_in(dstd::Span<const Name> sch) {
    return !sch.empty() && dstd::StringView{sch.back()} == REST_COLUMN;
}

inline bool has_rest(dstd::Span<const dstd::String> sch) {
    return has_rest_in<dstd::String>(sch);
}

inline bool has_rest(dstd::Span<const dstd::SharedString> sch) {
    return has_rest_in<dstd::SharedString>(sch);
}

// The fields of a rest column as named columns, flat. With a `cache` the
// names come from it.
inline DataFrame rest_fields(const Series& rest, NameCache* cache = nullptr) {
    const Series flat = rest.materialize();
    DataFrame out;
    for (std::int64_t f = 0; f < flat.num_children(); ++f) {
        const dstd::String name = flat.field_name(f);
        out.names.push_back(cache ? cache->shared(name)
                                  : dstd::SharedString{name});
        out.columns.push_back(flat.child(f));
    }
    return out;
}

// Replaces the rest column of `f` with its fields, after the other columns.
// A field with the name of another column is an error: the plan cannot tell
// which one the caller means.
// Moves the rest column of `f`, if any, after the others.
inline DataFrame rest_to_back(DataFrame f) {
    const int at = column_index_of(f.names, REST_COLUMN);
    if (at < 0 || static_cast<std::size_t>(at) + 1 == f.names.size()) return f;
    std::rotate(f.names.begin() + at, f.names.begin() + at + 1, f.names.end());
    std::rotate(f.columns.begin() + at, f.columns.begin() + at + 1,
                f.columns.end());
    return f;
}

inline Morsel morsel_of(DataFrame&& f) {
    Morsel out;
    out.rows = f.num_rows();
    out.columns.reserve(f.columns.size());
    for (const Series& c : f.columns) out.columns.push_back(c.materialize());
    return out;
}

// The answer of a try_next that holds `in`, with `fn` run over its morsel. An
// end of stream or an error passes through unchanged; `fn` returns a Morsel or
// the MorselResult of a step that can fail.
template <class Fn>
inline MorselResult map_morsel(MorselResult&& in, Fn&& fn) {
    if (!in || !*in) return std::move(in);
    return MorselResult(fn(std::move(**in)));
}

// A cursor that passes each morsel of `in_` through `Derived::apply`, which
// returns a MorselResult. Derived befriends the base to keep apply private.
template <class Derived>
class MapCursor : public Cursor {
   public:
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) co_return dstd::nullopt;
        co_return static_cast<Derived*>(this)->apply(std::move(*m));
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        MorselResult m;
        if (!in_->try_next(max_rows, m)) return false;
        out = map_morsel(std::move(m), [&](Morsel&& x) {
            return static_cast<Derived*>(this)->apply(std::move(x));
        });
        return true;
    }

   protected:
    explicit MapCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}
    dstd::UniquePtr<Cursor> in_;
};

// As MapCursor for a step that drops rows: a morsel that `Derived::apply`
// reduces to no rows contributed nothing, so both next and try_next go on to
// the following morsel. try_next returns false the moment upstream cannot
// answer synchronously, leaving nothing consumed-but-unaccounted-for behind.
//
// A step with an `end_check()` runs it once the input has ended, and what it
// returns (an error, or no morsel) is the end of the stream.
template <class Derived>
class RowFilterCursor : public Cursor {
   public:
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            MorselResult filtered =
                static_cast<Derived*>(this)->apply(std::move(*m));
            if (!filtered || *filtered) co_return filtered;
        }
        co_return ended();
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        for (;;) {
            MorselResult m;
            if (!in_->try_next(max_rows, m)) return false;
            if (!m) {
                out = std::move(m);
                return true;
            }
            if (!*m) {
                out = ended();
                return true;
            }
            MorselResult filtered =
                static_cast<Derived*>(this)->apply(std::move(**m));
            if (!filtered || *filtered) {
                out = std::move(filtered);
                return true;
            }
        }
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return in_->out_names();
    }

   protected:
    explicit RowFilterCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}
    dstd::UniquePtr<Cursor> in_;

   private:
    MorselResult ended() const {
        if constexpr (requires(const Derived& d) { d.end_check(); })
            return static_cast<const Derived*>(this)->end_check();
        return dstd::nullopt;
    }
};

// A cursor that lets its state go at its end, as a caller can keep it long
// after its last row. `pull` gives the rows. Its end or its error runs `close`
// once, and each later call gives that end or error again.
class EndingCursor : public Cursor {
   public:
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) final {
        if (ended_) co_return last();
        MorselResult out;
        // Never asks try_pull(): it can have left a read of the input that only
        // the input's next() ends. The frames go before the state they read.
        if (!built_) {
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) out = built.error();
            built_ = built.has_value();
        }
        if (built_) {
            auto pulling = pull(max_rows);
            out = co_await std::move(pulling);
        }
        note(out);
        co_return out;
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) final {
        if (ended_) {
            out = last();
            return true;
        }
        if (!try_pull(max_rows, out)) return false;
        note(out);
        return true;
    }

   protected:
    // Runs once, before the first pull.
    virtual coro::CoroTask<dstd::Result<void>> build(std::int64_t) {
        co_return dstd::Result<void>{};
    }
    virtual coro::CoroTask<MorselResult> pull(std::int64_t max_rows) = 0;
    // The try_next() of a cursor that can answer from what it holds.
    virtual bool try_pull(std::int64_t, MorselResult&) { return false; }
    // Frees the state first, then clears its charge.
    virtual void close() = 0;

   private:
    MorselResult last() const {
        if (failed_) return *failed_;
        return dstd::Optional<Morsel>{};
    }

    void note(const MorselResult& out) {
        if (out && *out) return;
        if (!out) failed_ = out.error();
        ended_ = true;
        close();
    }

    dstd::Optional<dstd::Error> failed_;
    bool built_ = false;
    bool ended_ = false;
};

// ---- cursors ----------------------------------------------------------------

// agg_merge grows the merged state's tables with no way to fail, so under a
// hard cap their room is asked first: a table that doubles holds its old and
// new arrays at once, so four times the bytes of both states, and a growing
// sketch can widen to its full size (`sketch_growth`). False when the cap has
// no room.
inline std::size_t merge_room_bytes(std::size_t state_bytes,
                                    std::size_t sketch_growth = 0) {
    return dstd::bits::add_sat(dstd::bits::mul_sat(state_bytes, std::size_t{4}),
                               sketch_growth);
}

inline bool admit_merge(memory::Reservation& room, std::size_t state_bytes,
                        std::size_t sketch_growth = 0) {
    if (memory::explicit_hard_cap() == 0) return true;
    room = memory::detail::current_pool().try_reserve(
        merge_room_bytes(state_bytes, sketch_growth));
    return static_cast<bool>(room);
}

inline dstd::Unexpected<dstd::Error> merge_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory to merge partial "
                                 "states ({} bytes)">(
            dstd::Condition::OutOfMemory, bytes));
}

inline dstd::Unexpected<dstd::Error> fold_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory to fold a morsel ({} "
                                 "bytes)">(dstd::Condition::OutOfMemory,
                                           bytes));
}

inline constexpr std::size_t MAX_ACCUMULATE_BATCH = 32;

// How many morsels to accumulate at once into separate partial states: the
// partials together stay within a quarter of the budget. `partial_bytes` is the
// measured size of one (agg_approx_bytes leaves out the group index, so it is
// doubled); 0 means not measured yet.
inline std::size_t accumulate_batch(std::uint64_t budget,
                                    std::uint64_t partial_bytes) {
    if (partial_bytes == 0) return 2;
    if (budget == memory::NO_SPILL_BUDGET) return MAX_ACCUMULATE_BATCH;
    return std::clamp<std::size_t>(budget / share::CHUNK / (2 * partial_bytes),
                                   1, MAX_ACCUMULATE_BATCH);
}

// The serial merge folds each of n partials into the state, which holds their
// groups by then: n * m merges of a group it holds. A merge in pairs puts the
// partials of one level two by two, `workers` pairs at a time, and a pair
// makes the union of its sides, so it adds the groups its left side lacks,
// which cost PAIR_INSERT times a group the side holds; the last partial is
// then merged into the state. Pairs are a win when the partials share most of
// their groups, and a loss of up to twice the time when they share few, so the
// pairs are taken only for a cost below PAIR_MARGIN of the serial one.
inline constexpr double PAIR_INSERT = 4.0;
inline constexpr double PAIR_MARGIN = 0.9;

// The cost of merging in pairs, in the unit of the serial merge's: n partials
// of `m` groups each, drawn from `groups` groups.
inline double pairs_cost(std::size_t n, double m, double groups,
                         std::size_t workers) {
    double cost = 0.0;
    double side = m;
    for (std::size_t step = 1; step < n; step *= 2) {
        const std::size_t pairs = (n + step - 1) / (2 * step);
        const double rounds = std::ceil(static_cast<double>(pairs) /
                                        static_cast<double>(workers));
        const double held = side / groups;
        cost += rounds * side * (held + PAIR_INSERT * (1.0 - held));
        side = std::min(groups, 2.0 * side - side * side / groups);
    }
    return cost + side;
}

// True when merging the partials in pairs costs less than merging them one
// by one. The serial cost is the groups the partials hold in all; the pairs
// are priced for as many partials of the largest one's size as that makes, so
// a few large partials among many small ones are not priced as many large
// ones. The pairs the first level would make at the start, the middle and the
// end of the batch are sampled for the groups they share, and the groups the
// partials are drawn from follow from the least share: the rows of a stream
// need not look alike from one end to the other.
inline bool pairs_pay(dstd::Span<const AggStatePtr> parts) {
    dstd::Vector<const AggState*> live;
    for (const AggStatePtr& p : parts)
        if (p) live.push_back(p.get());
    if (live.size() < 3) return false;
    double held = 0.0, largest = 0.0;
    for (const AggState* p : live) {
        const auto groups = static_cast<double>(agg_group_count(*p));
        held += groups;
        largest = std::max(largest, groups);
    }
    if (largest < 1.0) return false;
    const std::size_t mid = (live.size() / 2) & ~std::size_t{1};
    const std::size_t at[3] = {0, mid, (live.size() - 2) & ~std::size_t{1}};
    double drawn_from = largest;
    for (const std::size_t i : at) {
        const double share =
            std::max(agg_overlap(*live[i], *live[i + 1]), 1e-3);
        drawn_from = std::max(
            drawn_from, static_cast<double>(agg_group_count(*live[i])) / share);
    }
    const double count = std::max(2.0, std::round(held / largest));
    // The merge order sets the bits of a float sum: they may change with the
    // pool's threads, never between runs on the same count.
    return pairs_cost(static_cast<std::size_t>(count), largest, drawn_from,
                      parallel_threads()) < PAIR_MARGIN * held;
}

// Merges neighbouring partials in pairs on the pool, each left one taking its
// right one, until one partial is left: the merges keep the partials' order,
// so the result is the serial merge's, with a critical path of log2 merges.
inline void merge_in_pairs(dstd::Vector<AggStatePtr>& parts) {
    std::size_t n = 0;
    for (AggStatePtr& p : parts)
        if (p) parts[n++] = std::move(p);
    parts.resize(n);
    for (std::size_t step = 1; step < n; step *= 2) {
        const std::size_t pairs = (n + 2 * step - 1) / (2 * step);
        parallel_for(static_cast<std::int64_t>(pairs), 1,
                     [&](std::int64_t bi, std::int64_t ei) {
                         for (std::int64_t j = bi; j < ei; ++j) {
                             const auto l =
                                 static_cast<std::size_t>(j) * 2 * step;
                             const std::size_t r = l + step;
                             if (r >= n) continue;
                             agg_merge(*parts[l], *parts[r]);
                             parts[r].reset();
                         }
                     });
    }
}

// Cuts batch[at] in two halves that share its buffers, so a morsel the
// room cannot fold at once folds in parts.
inline dstd::Result<void> split_morsel(dstd::Vector<Morsel>& batch,
                                       dstd::Vector<std::int64_t>& row_base,
                                       std::size_t at) {
    const std::int64_t rows = batch[at].rows;
    const std::int64_t half = rows / 2;
    auto head_slice = try_slice_morsel(batch[at], 0, half);
    if (!head_slice) return head_slice.error();
    auto tail_slice = try_slice_morsel(batch[at], half, rows - half);
    if (!tail_slice) return tail_slice.error();
    Morsel head = std::move(*head_slice);
    Morsel tail = std::move(*tail_slice);
    for (Morsel* part : {&head, &tail}) {
        if (batch[at].dyn)
            part->dyn = dstd::make_unique<MorselDyn>(*batch[at].dyn);
        if (!part->numbered) part->batch_index = batch[at].batch_index;
        part->ordering = batch[at].ordering;
        part->ordered_column = batch[at].ordered_column;
        part->ordered_descending = batch[at].ordered_descending;
    }
    batch[at] = std::move(head);
    batch.insert(batch.begin() + static_cast<std::ptrdiff_t>(at) + 1,
                 std::move(tail));
    row_base.insert(row_base.begin() + static_cast<std::ptrdiff_t>(at) + 1,
                    row_base[at] + half);
    return {};
}

// Pulls morsels in batches (a bounded parallel sink), folds each batch into
// `state`, and calls `after(batch, state)` once per batch. With no hard cap a
// batch of one folds straight into `state`, as do the morsels of a state that
// holds a UDAF which two threads must not feed at once. Otherwise each morsel
// folds into a partial state, in parallel where it may (the mergeable agg IR),
// and the partials are then merged, so the batch size follows the size of a
// partial and memory stays near the budget.
// `accumulate(state, morsel, row_base)` folds one morsel and returns a
// dstd::Result<void>, as does `after`; `make()` makes a
// fresh state, `active()` says whether folding is still wanted and
// `cut(batch)`, called per morsel taken, ends the batch early when true.
// `spill(state)` writes a state out of memory and returns false when the
// caller cannot spill; it runs when the hard cap has no room to merge the
// partials, first on `state` and then, with still no room, on each partial.
// A spill that also ends `active()` drops the rest of the batch's fold.
// Once a first batch has sized the partials, a batch of at most
// TINY_BATCH_ROWS rows folds straight into `state` too: a partial state and
// its merge cost more than the few rows they split.
// `fold_need(state, morsel)` is the most a fresh partial of the shape of
// `state` grows to when it folds `morsel`, asked first under the hard cap.
// `sum_growth(morsel)` is the most the morsel adds to the magnitude of a float
// sum cell (@ref agg_float_sum_growth); it runs on the worker that folds the
// morsel. A morsel folds straight into `state` only while the morsels folded
// so far add up to less than the largest double, so that no cell passes it on
// the way. Past that, a morsel folds into a partial of its own and the merge
// adds the cells so that a sum that passes the largest double on the way
// still ends where the rows' sum is (@ref FieldStat::merge_sum). A morsel
// that can pass it alone is folded by `fold_wide(state, morsel, row_base)`
// instead of `accumulate`: its float sums in two parts (@ref
// agg_wide_values).
inline constexpr std::int64_t TINY_BATCH_ROWS = 128;

template <class Make, class Accumulate, class After, class Active, class Cut,
          class Spill, class Need, class Growth, class Wide>
inline coro::CoroTask<dstd::Result<void>> accumulate_batches(
    Cursor& in, std::int64_t max_rows, std::uint64_t budget, AggStatePtr& state,
    Make make, Accumulate accumulate, After after, Active active, Cut cut,
    Spill spill, Need fold_need, Growth sum_growth, Wide fold_wide) {
    constexpr double SUM_LIMIT = std::numeric_limits<double>::max();
    std::size_t cap = accumulate_batch(budget, 0);
    bool sized = false;
    double sum_bound = 0.0;
    dstd::Vector<Morsel> batch;
    batch.reserve(MAX_ACCUMULATE_BATCH);
    dstd::Vector<std::int64_t> row_base;
    std::int64_t rows_seen = 0;
    bool eof = false;
    while (!eof) {
        batch.clear();
        for (std::size_t b = 0; b < cap; ++b) {
            // Under the hard cap the batch ends when the room cannot take
            // another morsel like the last one, so the input that makes it
            // is not refused while the batch holds the room.
            if (b > 0 && memory::explicit_hard_cap() != 0 &&
                !memory::detail::current_pool().try_reserve(dstd::bits::mul_sat(
                    spill::columns_bytes(batch.back().columns),
                    std::size_t{2})))
                break;
            auto next = in.next(max_rows);
            auto m = co_await std::move(next).or_fail();
            if (!m) {
                eof = true;
                break;
            }
            batch.push_back(std::move(*m));
            if (cut(batch)) break;
        }
        if (batch.empty()) break;
        row_base.clear();
        std::int64_t batch_rows = 0;
        for (const Morsel& m : batch) {
            row_base.push_back(m.numbered ? m.row_id() : rows_seen);
            rows_seen = std::max(rows_seen, row_base.back() + m.rows);
            batch_rows += m.rows;
        }
        // Under the hard cap even one morsel folds into a fresh partial, so
        // a full state is merged into, or spilled, only after the room is
        // asked; a UDAF that two threads must not feed folds its partials in
        // turn.
        if (active()) {
            const bool capped = memory::explicit_hard_cap() != 0;
            const bool serial = agg_serial_only(*state);
            const bool tiny = sized && batch_rows <= TINY_BATCH_ROWS;
            if (!capped && (batch.size() == 1 || serial || tiny)) {
                for (std::size_t z = 0; z < batch.size(); ++z) {
                    const double growth = sum_growth(batch[z]);
                    if (sum_bound + growth < SUM_LIMIT) {
                        auto folded = accumulate(*state, batch[z], row_base[z]);
                        if (!folded) co_return folded.error();
                        sum_bound += growth;
                        continue;
                    }
                    AggStatePtr part = make();
                    auto folded =
                        growth >= SUM_LIMIT
                            ? fold_wide(*part, batch[z], row_base[z])
                            : accumulate(*part, batch[z], row_base[z]);
                    if (!folded) co_return folded.error();
                    agg_merge(*state, *part);
                    sum_bound = SUM_LIMIT;
                }
            } else {
                // Under the hard cap the partials are admitted before they
                // fold, at a new group a row: a batch the room cannot take
                // folds in halves, and a lone morsel first spills the state,
                // then folds in halves too.
                std::size_t lo = 0;
                while (lo < batch.size() && active()) {
                    std::size_t hi = batch.size();
                    memory::Reservation fold_room;
                    while (capped) {
                        std::size_t need = 0;
                        for (std::size_t z = lo; z < hi; ++z)
                            need = dstd::bits::add_sat(
                                need, fold_need(*state, batch[z]));
                        fold_room =
                            memory::detail::current_pool().try_reserve(need);
                        if (fold_room) break;
                        if (hi - lo > 1) {
                            hi = lo + (hi - lo) / 2;
                            continue;
                        }
                        if (agg_group_count(*state) > 0) {
                            auto out = spill(*state);
                            if (!out.has_value()) co_return out.error();
                            if (*out) {
                                state = make();
                                if (!active()) break;
                                continue;
                            }
                        }
                        if (batch[lo].rows < 2)
                            co_return fold_out_of_memory(need);
                        auto split = split_morsel(batch, row_base, lo);
                        if (!split) co_return split.error();
                        hi = lo + 1;
                    }
                    if (!active()) break;
                    const auto count = static_cast<std::int64_t>(hi - lo);
                    dstd::Vector<AggStatePtr> partials(hi - lo);
                    dstd::Vector<dstd::Optional<dstd::Error>> failed(hi - lo);
                    dstd::Vector<double> morsel_growth(hi - lo, 0.0);
                    auto fold_range = [&](std::int64_t bi, std::int64_t ei) {
                        for (std::int64_t j = bi; j < ei; ++j) {
                            const auto z = static_cast<std::size_t>(j);
                            AggStatePtr st = make();
                            const double growth = sum_growth(batch[lo + z]);
                            morsel_growth[z] = growth;
                            auto folded = growth >= SUM_LIMIT
                                              ? fold_wide(*st, batch[lo + z],
                                                          row_base[lo + z])
                                              : accumulate(*st, batch[lo + z],
                                                           row_base[lo + z]);
                            if (!folded) failed[z] = folded.error();
                            partials[z] = std::move(st);
                        }
                    };
                    // Under the cap the partials fold in turn: each worker
                    // takes heap pages of its own, which fold_room does not
                    // count.
                    if (serial || capped || count == 1)
                        fold_range(0, count);
                    else
                        parallel_for(count, 1, fold_range);
                    // The partials are made: the heap counts them now.
                    fold_room.release();
                    for (auto& f : failed)
                        if (f) co_return *f;
                    for (const double g : morsel_growth) sum_bound += g;
                    std::uint64_t partial_bytes = 0;
                    std::size_t partial_growth = 0;
                    for (auto& p : partials) {
                        if (!p) continue;
                        partial_bytes += agg_approx_bytes(*p);
                        partial_growth = dstd::bits::add_sat(
                            partial_growth, agg_sketch_growth_bytes(*p));
                    }
                    cap = accumulate_batch(budget,
                                           partial_bytes / partials.size());
                    sized = true;
                    // A lone partial into an empty state is taken as it is.
                    if (partials.size() == 1 && partials[0] &&
                        agg_group_count(*state) == 0) {
                        state = std::move(partials[0]);
                        lo = hi;
                        continue;
                    }
                    const std::size_t merging =
                        agg_approx_bytes(*state) + partial_bytes;
                    const std::size_t growth = dstd::bits::add_sat(
                        agg_sketch_growth_bytes(*state), partial_growth);
                    memory::Reservation merge_room;
                    bool merge = admit_merge(merge_room, merging, growth);
                    if (!merge && agg_group_count(*state) > 0) {
                        auto out = spill(*state);
                        if (!out.has_value()) co_return out.error();
                        if (!*out)
                            co_return merge_out_of_memory(
                                merge_room_bytes(merging, growth));
                        state = make();
                        if (!active()) break;
                        merge = admit_merge(merge_room, partial_bytes,
                                            partial_growth);
                    }
                    if (!merge) {
                        for (auto& p : partials) {
                            if (!p || agg_group_count(*p) == 0) continue;
                            auto out = spill(*p);
                            if (!out.has_value()) co_return out.error();
                            if (!*out)
                                co_return merge_out_of_memory(
                                    merge_room_bytes(merging, growth));
                            p.reset();
                        }
                    }
                    if (!serial && !capped && partials.size() > 2 &&
                        pairs_pay(partials))
                        merge_in_pairs(partials);
                    for (auto& p : partials)
                        if (p) agg_merge(*state, *p);
                    lo = hi;
                }
            }
        }
        auto after_ok = after(batch, state);
        if (!after_ok) co_return after_ok;
    }
    co_return dstd::Result<void>{};
}

// A cursor that gives one error and then nothing, for a Source::scan that
// cannot fail any other way.
class ErrorCursor final : public Cursor {
   public:
    explicit ErrorCursor(dstd::Error error) : error_(std::move(error)) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (done_) co_return MorselResult(dstd::nullopt);
        done_ = true;
        co_return error_;
    }

   private:
    dstd::Error error_;
    bool done_ = false;
};

// The columns of `in` picked by index, in that order.
class ProjectCursor : public Cursor {
   public:
    ProjectCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<std::size_t> pick)
        : in_(std::move(in)), pick_(std::move(pick)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) co_return dstd::nullopt;
        Morsel out;
        out.rows = m->rows;
        for (std::size_t i : pick_)
            out.columns.push_back(m->columns[i].share());
        co_return out;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<std::size_t> pick_;
};

// Reads contiguous chunks off an in-memory frame as zero-copy offset views.
class InMemoryCursor : public Cursor {
   public:
    explicit InMemoryCursor(dstd::SharedPtr<const DataFrame> frame)
        : frame_(std::move(frame)), n_(frame_->num_rows()) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        // A chain over a resident frame has no wait where a stop could end it.
        const bool stopping = co_await coro::this_coro::stop_requested;
        if (stopping) co_await coro::stop_here();
        dstd::Optional<Morsel> out;
        auto filled = fill(max_rows, out);
        if (!filled) co_return filled.error();
        co_return out;
    }

    // The next pull starts at `row`.
    void seek(std::int64_t row) { off_ = row; }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        dstd::Optional<Morsel> m;
        auto filled = fill(max_rows, m);
        if (!filled)
            out = filled.error();
        else
            out = std::move(m);
        return true;
    }

   private:
    static dstd::Unexpected<dstd::Error> no_slice_room(std::size_t need) {
        return dstd::Unexpected(
            dstd::Error::from_format<"scan: no memory for {} bytes to slice "
                                     "a frame">(dstd::Condition::OutOfMemory,
                                                need));
    }

    // Under the hard cap each column slices once. The room for what a slice
    // allocates is asked first, then the room for the columns that cannot
    // slice in place, such as nested ones, which a take copies.
    dstd::Result<void> slice_capped(std::int64_t len,
                                    dstd::Vector<Series>& cols) const {
        using dstd::bits::add_sat;
        const dstd::Vector<Series>& columns = frame_->columns;
        std::size_t slices = columns.size() * sizeof(Series);
        for (const Series& c : columns)
            slices =
                add_sat(slices, slice_repack_bytes(*c.handle(), off_, len));
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(slices);
        if (!room) return no_slice_room(slices);
        cols.reserve(columns.size());
        std::size_t need = 0;
        for (const Series& c : columns) {
            dftu_series* view = dftu_series_slice(c.handle(), off_, len);
            if (!view)
                need = add_sat(need, spill::range_gather_bytes(c, off_, len));
            cols.push_back(view ? Series(view) : Series());
        }
        room.release();
        if (need == 0) return {};
        // The take's row index, built once for every copied column.
        need = add_sat(need, dstd::bits::mul_sat(static_cast<std::size_t>(len),
                                                 sizeof(std::int64_t)));
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) return no_slice_room(need);
        dstd::Vector<std::int64_t> indices;
        indices.reserve(static_cast<std::size_t>(len));
        for (std::int64_t i = 0; i < len; ++i) indices.push_back(off_ + i);
        for (std::size_t k = 0; k < columns.size(); ++k)
            if (!cols[k].handle()) cols[k] = columns[k].take(indices);
        return {};
    }

    // Never suspends: the whole frame is already resident, so next() and
    // try_next() share this synchronous slice logic.
    dstd::Result<void> fill(std::int64_t max_rows,
                            dstd::Optional<Morsel>& out) {
        if (off_ >= n_) {
            out.reset();
            return {};
        }
        const std::int64_t len =
            std::min(std::max<std::int64_t>(max_rows, 1), n_ - off_);
        Morsel m;
        m.rows = len;
        // The whole frame is shared, not sliced.
        if (memory::explicit_hard_cap() == 0 || (off_ == 0 && len == n_)) {
            DataFrame chunk = frame_->slice(off_, len);
            m.columns.reserve(chunk.columns.size());
            for (Series& c : chunk.columns) m.columns.push_back(std::move(c));
        } else {
            auto sliced = slice_capped(len, m.columns);
            if (!sliced) return sliced.error();
        }
        off_ += len;
        m.batch_index = next_index_++;
        m.ordering = Ordering::Sequence;
        out = std::move(m);
        return {};
    }

    dstd::SharedPtr<const DataFrame> frame_;
    std::int64_t n_;
    std::int64_t off_ = 0;
    std::int64_t next_index_ = 0;
};

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_COMMON_H
