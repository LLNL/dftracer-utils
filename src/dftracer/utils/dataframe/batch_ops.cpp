// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/containment.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>  // shared cell helpers
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series, BufferView
#include <dftracer/utils/dataframe/internal/column_read.h>  // read_u64
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>  // parallel dedup
#include <dftracer/utils/dataframe/internal/reshape.h>      // dictionary_of
#include <dftracer/utils/dataframe/internal/rest_column.h>  // struct_of_length
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/group_by.h>
#include <dftracer/utils/dataframe/kernels/nan_rows.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>  // row/cell hashing
#include <dftracer/utils/dstd/hash/xxh3.h>        // string cell hashing
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <type_traits>

dftu_series* dftu_chunk_results(
    dftracer::utils::dstd::Vector<dftu_series*>& parts) {
    dftracer::utils::dstd::Vector<dftracer::utils::dataframe::Series> owned;
    owned.reserve(parts.size());
    for (dftu_series* p : parts) owned.emplace_back(p);
    dftracer::utils::dstd::Result<dftracer::utils::dataframe::Series> column =
        dftracer::utils::dataframe::chunked_column(std::move(owned));
    return column ? column->release() : nullptr;
}

namespace dftracer::utils::dataframe {

namespace {

std::int64_t index_of(const DataFrame& b, dstd::StringView name) {
    for (std::size_t i = 0; i < b.names.size(); ++i)
        if (b.names[i] == name) return static_cast<std::int64_t>(i);
    return -1;
}

// The index of column `name`; a missing one is the NotFound error of op `who`.
dstd::Result<std::int64_t> require_index(const DataFrame& b,
                                         dstd::StringView name,
                                         dstd::StringView who) {
    const std::int64_t i = index_of(b, name);
    if (i < 0) return not_found<"{}: no column named {}">(who, name);
    return i;
}

dstd::Result<AggOp> agg_op_of(dstd::StringView op) {
#define DFTU_AGG_OP(id, code, str) \
    if (op == str) return AggOp::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    return not_found<"group_by: unknown aggregate op {}">(op);
}

}  // namespace

const char* to_string(Agg agg) noexcept {
    switch (agg) {
#define DFTU_AGG_OP(id, code, str) \
    case Agg::id:                  \
        return str;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    }
    return "count";
}

dstd::Result<Agg> agg_from_string(dstd::StringView name) {
#define DFTU_AGG_OP(id, code, str) \
    if (name == str) return Agg::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    return not_found<"agg_from_string: unknown aggregate op {}">(name);
}

namespace {

// Whether `col` is FLAT, or CHUNKED over FLAT chunks.
bool flat_or_flat_chunks(const dftu_series& col) {
    if (!col.is_chunked()) return col.encoding == Encoding::Flat;
    return std::all_of(col.nested.begin(), col.nested.end(),
                       [](const dftu_nested& n) {
                           return n.series->encoding == Encoding::Flat;
                       });
}

// An invalid Series stands for a part that could not be converted.
dstd::Result<void> all_converted(dstd::Span<const Series> parts) {
    for (const Series& p : parts)
        if (!p.valid())
            return invalid_argument<
                "concat: a dictionary part has a code out of range, or a part "
                "does not fit the type of the column">();
    return {};
}

}  // namespace

// The parts of one column as a CHUNKED column, or joined when they do not
// share one type and parameters. Nested parts stay chunks when their whole
// types (children and field names included) are equal, and every chunk of a
// nested column is FLAT; concat reconciles the rest.
dstd::Result<Series> chunked_column(dstd::Vector<Series> parts) {
    if (auto ok = all_converted(parts); !ok) return ok.error();
    if (parts.size() == 1) return std::move(parts.front());
    for (Series& p : parts) {
        if (!is_nested(p.type()) || flat_or_flat_chunks(*p.handle())) continue;
        // A SELECTION or DICTIONARY over a nested column is made FLAT first (a
        // copy of its rows), so its real nested type is compared and chunked.
        Series flat = p.materialize();
        if (!flat.valid())
            return invalid_argument<
                "chunked_column: a nested part cannot be made flat">();
        p = std::move(flat);
    }
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    chunks.reserve(parts.size());
    const dftu_series& first = *parts.front().handle();
    const bool nested = is_nested(first.type);
    const DataType whole = nested ? parts.front().data_type() : DataType{};
    for (Series& p : parts) {
        const dftu_series* h = p.handle();
        if (h->type != first.type || !h->params.same(h->type, first.params) ||
            (nested && p.data_type() != whole)) {
            dstd::Vector<const Series*> ptrs;
            for (const Series& q : parts) ptrs.push_back(&q);
            return concat_columns(ptrs);
        }
    }
    for (Series& p : parts) {
        if (p.length() == 0) continue;
        dftu_series* h = p.release();
        if (h->is_chunked()) {
            for (const dftu_nested& n : h->nested) chunks.push_back(n.series);
            dftu_series_free(h);
        } else {
            chunks.push_back(adopt_series(h));
        }
    }
    if (chunks.empty()) return std::move(parts.front());
    if (chunks.size() == 1) return Series{new dftu_series(*chunks.front())};
    return Series{make_chunked(std::move(chunks))};
}

Series null_column_like(const Series& like, std::int64_t n) {
    // The nested type is that of the FLAT column behind `like`: a SELECTION or
    // DICTIONARY holds that column, not the child of a list-like type, as its
    // one child.
    const dftu_series* base = like.handle()->is_chunked()
                                  ? like.handle()->nested.front().series.get()
                                  : like.handle();
    while ((base->encoding == Encoding::Selection ||
            base->encoding == Encoding::Dictionary) &&
           base->child())
        base = base->child().get();
    const dftu_series& h = *base;
    const TypeId t = h.type;
    auto with_null_rows = [n](dftu_series* out) {
        out->encoding = Encoding::Flat;
        out->length = n;
        if (n == 0) return out;
        out->validity = new_buffer(static_cast<std::size_t>((n + 7) / 8));
        std::memset(writable(out->validity), 0, out->validity.size());
        out->null_count = n;
        return out;
    };
    if (t == TypeId::FixedSizeBinary) {
        auto* out = new dftu_series();
        adopt_type_from(*out, h);
        const std::size_t bytes = static_cast<std::size_t>(n) *
                                  static_cast<std::size_t>(h.fixed_size());
        out->data = new_buffer(bytes);
        std::memset(writable(out->data), 0, bytes);
        return Series{with_null_rows(out)};
    }
    if (t == TypeId::List || t == TypeId::LargeList || t == TypeId::Map ||
        t == TypeId::FixedSizeList) {
        if (!h.child()) return Series{};
        const Series child_like{dftu_series_share(h.child().get())};
        const bool fixed = t == TypeId::FixedSizeList;
        Series child =
            null_column_like(child_like, fixed ? n * h.fixed_size() : 0);
        if (!child.valid()) return Series{};
        auto* out = new dftu_series();
        adopt_type_from(*out, h);
        if (!fixed) {
            const std::size_t bytes =
                static_cast<std::size_t>(n + 1) * (t == TypeId::LargeList
                                                       ? sizeof(std::int64_t)
                                                       : sizeof(std::int32_t));
            out->offsets = new_buffer(bytes);
            std::memset(writable(out->offsets), 0, bytes);
        }
        out->set_child(adopt_series(child.release()));
        return Series{with_null_rows(out)};
    }
    if (t == TypeId::Struct) {
        auto* out = new dftu_series();
        adopt_type_from(*out, h);
        for (const dftu_nested& f : h.nested) {
            Series field =
                null_column_like(Series{dftu_series_share(f.series.get())}, n);
            if (!field.valid()) {
                dftu_series_free(out);
                return Series{};
            }
            out->nested.push_back({adopt_series(field.release()), f.name});
        }
        return Series{with_null_rows(out)};
    }
    Series flat = Series::nulls(t, n);
    if (flat.valid()) adopt_type_from(*flat.handle(), h);
    return flat;
}

dstd::Result<Series> join_chunks(const Series& c) {
    if (c.encoding() != Encoding::Chunked) return c.share();
    dstd::Vector<Series> owned;
    owned.reserve(c.handle()->nested.size());
    dstd::Vector<const Series*> parts;
    parts.reserve(c.handle()->nested.size());
    for (const dftu_nested& n : c.handle()->nested) {
        // The text join reads no CONSTANT layer, so such a chunk is expanded.
        owned.emplace_back(has_constant_layer(*n.series)
                               ? dftu_series_materialize(n.series.get())
                               : dftu_series_share(n.series.get()));
        if (!owned.back().valid())
            return invalid_argument<"concat: a chunk cannot be expanded">();
        parts.push_back(&owned.back());
    }
    return concat_columns(parts);
}

// One gather per column, each fanning out over its rows. The result is
// FLAT, so a frame that is filtered once and read many times pays the gather
// once; a run of rising indices is a slice of each column instead.
static DataFrame take_raw(const DataFrame& b,
                          dstd::Span<const std::int64_t> indices) {
    DataFrame out;
    out.names = b.names;
    out.columns = take_all(b.columns, indices.data(),
                           static_cast<std::int64_t>(indices.size()));
    return out;
}

// The same by an Int64 index column (an argsort's output), read in place.
static DataFrame take_raw(const DataFrame& b, const Series& indices) {
    const Series flat =
        indices.is_flat() ? indices.share() : indices.materialize();
    DataFrame out;
    out.names = b.names;
    out.columns = take_all(b.columns, flat.data<std::int64_t>(), flat.length());
    return out;
}

// A filter keeping at least a quarter of a frame of this many rows or more
// hands out SELECTION views over the kept positions, so a column that is
// never read is never gathered. A smaller share would keep a parent many
// times the result's size alive.
constexpr std::int64_t DEFER_MIN_ROWS = std::int64_t{1} << 16;

static bool lent(const BufferView& b) {
    return b.block() && b.block().kind() == memory::Block::Kind::Lent;
}

// Whether any buffer under `c` is memory a caller may still write.
static bool has_lent(const dftu_series& c) {
    if (lent(c.data) || lent(c.offsets) || lent(c.validity)) return true;
    if (c.blobs)
        for (const BufferView& b : *c.blobs)
            if (lent(b)) return true;
    for (const dftu_nested& n : c.nested)
        if (n.series && has_lent(*n.series)) return true;
    return false;
}

// Whether a view of `count` of `rows` rows over `data` keeps alive at most
// `times` the bytes of those rows: `data` can be a slice of a larger block.
static bool keeps_little(const BufferView& data, std::int64_t count,
                         std::int64_t rows, double times = 4.0) {
    if (!data.block() || rows == 0) return true;
    const double kept = static_cast<double>(data.size()) *
                        static_cast<double>(count) / static_cast<double>(rows);
    return static_cast<double>(data.block().size()) <= times * kept;
}

// Whether `v` is in a block this library allocated. A borrowed block keeps
// its whole source alive, such as every column of an imported Arrow batch,
// which its own size does not show.
static bool owned(const BufferView& v) {
    return !v.block() || v.block().kind() == memory::Block::Kind::Owned;
}

// How many data and validity buffers of the columns under `h` sit in the
// block of `v` (offsets and blobs are not counted). A copy of a handle
// copies its own buffers but shares the columns under it, so each of these
// is one reference however many copies hold it: `seen` keeps each once.
static std::uint32_t nested_uses(const BufferView& v, const dftu_series& h,
                                 dstd::Vector<const dftu_series*>& seen) {
    std::uint32_t n = 0;
    auto add = [&](const dftu_series& c) {
        if (std::find(seen.begin(), seen.end(), &c) != seen.end()) return;
        seen.push_back(&c);
        n += (c.data.block() == v.block()) + (c.validity.block() == v.block()) +
             nested_uses(v, c, seen);
    };
    for (const dftu_nested& c : h.nested)
        if (c.series) add(*c.series);
    if (h.labels)
        for (const dftu_nested& c : h.labels->levels)
            if (c.series) add(*c.series);
    return n;
}

// Whether something outside the caller holds the block of `v`. The caller
// holds `held` copies of each column and of the mask, each with its own
// references to their buffers, and one reference per use below them. The
// count is a snapshot; the other holder can drop it later, so the views
// this allows still keep a bounded share alive (VIEW_HELD_SHARE).
static bool held_elsewhere(const BufferView& v, const DataFrame& b,
                           const dftu_series& m, std::uint32_t held) {
    if (!v.block()) return true;
    std::uint32_t own = 0;
    dstd::Vector<const dftu_series*> seen;
    auto add = [&](const dftu_series& h) {
        own += held * ((h.data.block() == v.block()) +
                       (h.validity.block() == v.block())) +
               nested_uses(v, h, seen);
    };
    add(m);
    for (const Series& c : b.columns) add(*c.handle());
    return v.block().use_count() > own;
}

// A filter keeping under a quarter but at least this share of the rows
// views a column held elsewhere: such a view keeps at most this many times
// its rows' bytes alive if the other holder lets go.
constexpr std::int64_t VIEW_HELD_SHARE = 16;
constexpr double HELD_TIMES = static_cast<double>(VIEW_HELD_SHARE);

// The rows of `columns` at the ascending positions `idx`, gathered.
static dstd::Vector<Series> gather_rows(dstd::Span<const Series> columns,
                                        const dftu_series& m, std::int64_t n,
                                        const std::int64_t* idx,
                                        std::int64_t count) {
    // A FLAT Bool mask of the frame's length with no nulls is its own bitmap.
    if (!m.is_chunked() && m.encoding == Encoding::Flat &&
        m.type == TypeId::Bool && m.length == n && !m.validity.block())
        return filter_all(columns, m.data.data(), m.length, idx, count);
    return take_all_ascending(columns, idx, count);
}

// Which columns of `b` a filter keeping `count` rows by `m` hands out as
// views; empty when it gathers them all.
static dstd::Vector<bool> view_columns(const DataFrame& b, const dftu_series& m,
                                       std::int64_t count, std::uint32_t held) {
    const std::int64_t rows = b.num_rows();
    const bool quarter = count * 4 >= rows;
    const bool sparse_views =
        held > 0 && count > 0 && !quarter && count * VIEW_HELD_SHARE >= rows;
    const bool defer =
        rows >= DEFER_MIN_ROWS && m.length == rows &&
        (quarter || sparse_views) &&
        std::none_of(b.columns.begin(), b.columns.end(),
                     [](const Series& c) { return has_lent(*c.handle()); });
    if (!defer) return {};
    // FLAT columns of fixed-width values and VIEW columns become views; the
    // rest are gathered. FLAT text is gathered: a view of it could keep the
    // long strings it dropped, which the share of rows does not bound. A
    // VIEW column's strings sit in blobs that its gather shares too, so a
    // view of it keeps no more text alive than the copy would.
    dstd::Vector<bool> is_flat(b.columns.size(), false);
    bool any_view = false;
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        const dftu_series& h = *b.columns[i].handle();
        if (!((h.encoding == Encoding::Flat &&
               byte_width(h.type).has_value()) ||
              h.encoding == Encoding::View))
            continue;
        is_flat[i] =
            quarter ? keeps_little(h.data, count, rows) &&
                          keeps_little(h.validity, count, rows)
                    : owned(h.data) && owned(h.validity) &&
                          keeps_little(h.data, count, rows, HELD_TIMES) &&
                          keeps_little(h.validity, count, rows, HELD_TIMES) &&
                          held_elsewhere(h.data, b, m, held) &&
                          held_elsewhere(h.validity, b, m, held);
        any_view = any_view || is_flat[i];
    }
    if (!any_view) return {};
    return is_flat;
}

DataFrame filter_raw(const DataFrame& b, const Series& mask, Series& positions,
                     std::uint32_t held) {
    positions = mask_index_column(mask);
    const auto* idx = positions.data<std::int64_t>();
    const std::int64_t count = positions.length();
    const dftu_series& m = *mask.handle();
    const std::int64_t rows = b.num_rows();
    DataFrame out;
    out.names = b.names;
    const dstd::Vector<bool> is_flat = view_columns(b, m, count, held);
    if (is_flat.empty()) {
        out.columns = gather_rows(b.columns, m, rows, idx, count);
        return out;
    }
    dstd::Vector<Series> flat;
    dstd::Vector<Series> rest;
    for (std::size_t i = 0; i < b.columns.size(); ++i)
        (is_flat[i] ? flat : rest).push_back(b.columns[i].share());
    dstd::Vector<Series> views = select_rows(flat, positions);
    dstd::Vector<Series> copies = gather_rows(rest, m, rows, idx, count);
    out.columns.reserve(b.columns.size());
    std::size_t v = 0;
    std::size_t c = 0;
    for (std::size_t i = 0; i < b.columns.size(); ++i)
        out.columns.push_back(std::move(is_flat[i] ? views[v++] : copies[c++]));
    return out;
}

// The bytes of every buffer under `h`, a gather's bound for any column.
static std::size_t column_bytes(const dftu_series& h) {
    std::size_t bytes = h.data.size() + h.validity.size() + h.offsets.size();
    if (h.blobs)
        for (const BufferView& b : *h.blobs) bytes += b.size();
    for (const dftu_nested& c : h.nested)
        if (c.series) bytes += column_bytes(*c.series);
    return bytes;
}

std::size_t held_bytes(const Series& s) {
    return s.valid() ? column_bytes(*s.handle()) : 0;
}

std::size_t filter_bytes(const DataFrame& b, const Series& mask,
                         std::uint32_t held) {
    const dftu_series& m = *mask.handle();
    const std::int64_t n = mask.length();
    if (n <= 0) return 0;
    std::int64_t count = n;
    if (!m.is_chunked() && m.encoding == Encoding::Flat &&
        m.type == TypeId::Bool && !m.validity.block() && m.data.block()) {
        const std::uint8_t* bits = m.data.data();
        count = 0;
        const std::int64_t whole = n / 8;
        for (std::int64_t i = 0; i < whole; ++i)
            count += std::popcount(bits[i]);
        for (std::int64_t r = whole * 8; r < n; ++r)
            count += (bits[r >> 3] >> (r & 7)) & 1;
    }
    const dstd::Vector<bool> is_flat = view_columns(b, m, count, held);
    // A fixed-width column gathers its share of rows. Text can keep most of
    // its bytes in a few rows, so it counts whole.
    double gathered = 0.0;
    std::size_t whole = 0;
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        if (!is_flat.empty() && is_flat[i]) continue;
        const dftu_series& h = *b.columns[i].handle();
        if (h.encoding == Encoding::Flat && byte_width(h.type).has_value()) {
            gathered += static_cast<double>(h.data.size() + h.validity.size());
            continue;
        }
        whole += column_bytes(h);
    }
    return static_cast<std::size_t>(count) * sizeof(std::int64_t) + whole +
           static_cast<std::size_t>(gathered * static_cast<double>(count) /
                                    static_cast<double>(n));
}

DataFrame filter(const DataFrame& b, const Series& mask, std::uint32_t held) {
    Series positions;
    DataFrame out = filter_raw(b, mask, positions, held);
    index_keep<"take">(b, out);
    return out;
}

static DataFrame slice_raw(const DataFrame& b, std::int64_t offset,
                           std::int64_t len) {
    const std::int64_t nrows = b.num_rows();
    offset = std::clamp<std::int64_t>(offset, 0, nrows);
    len = std::clamp<std::int64_t>(len, 0, nrows - offset);
    if (offset == 0 && len == nrows) {
        DataFrame out;
        out.names = b.names;
        out.columns.reserve(b.columns.size());
        for (const Series& c : b.columns) out.columns.push_back(c.share());
        return out;
    }
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    dstd::Vector<std::int64_t> indices;
    for (const Series& c : b.columns) {
        if (dftu_series* v = dftu_series_slice(c.handle(), offset, len)) {
            out.columns.emplace_back(v);
            continue;
        }
        if (indices.empty())
            for (std::int64_t i = 0; i < len; ++i)
                indices.push_back(offset + i);
        out.columns.push_back(c.take(indices));
    }
    return out;
}

DataFrame head(const DataFrame& b, std::int64_t n) { return slice(b, 0, n); }

static dstd::Result<DataFrame> select_raw(
    const DataFrame& b, dstd::Span<const dstd::String> names) {
    DataFrame out;
    out.names.reserve(names.size());
    out.columns.reserve(names.size());
    for (const dstd::String& name : names) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "select");
        if (!i) return i.error();
        out.names.push_back(b.names[static_cast<std::size_t>(*i)]);
        out.columns.push_back(b.columns[static_cast<std::size_t>(*i)].share());
    }
    return out;
}

static dstd::Result<DataFrame> rename_raw(
    const DataFrame& b, dstd::Span<const dstd::String> new_names) {
    if (new_names.size() != b.columns.size())
        return invalid_argument<"rename: name count must match columns">();
    DataFrame out;
    out.names.reserve(new_names.size());
    for (const dstd::String& n : new_names)
        out.names.push_back(dstd::SharedString{n});
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) out.columns.push_back(c.share());
    return out;
}

static dstd::Result<DataFrame> with_column_raw(const DataFrame& b,
                                               dstd::StringView name,
                                               const Series& col) {
    const std::int64_t i = index_of(b, name);
    const std::size_t others = b.columns.size() - (i >= 0 ? 1 : 0);
    if (others > 0 && col.length() != b.num_rows())
        return invalid_argument<
            "with_column: column {} has length {} but the frame has {} "
            "rows">(name, col.length(), b.num_rows());
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size() + 1);
    for (const Series& c : b.columns) out.columns.push_back(c.share());
    if (i >= 0) {
        out.columns[static_cast<std::size_t>(i)] = col.share();
    } else {
        out.names.push_back(dstd::SharedString{name});
        out.columns.push_back(col.share());
    }
    return out;
}

namespace {

// What a gather of every row of `c` allocates. The values of a dictionary and
// the text of views stay shared.
std::size_t gathered_bytes(const Series& c) {
    const dftu_series& h = *c.handle();
    const bool is_selection = h.encoding == Encoding::Selection && h.child();
    const Encoding from = is_selection ? h.child()->encoding : h.encoding;
    if (from == Encoding::Dictionary || from == Encoding::View) {
        constexpr std::size_t VIEW_BYTES = 16;
        return dstd::bits::mul_sat(
            static_cast<std::size_t>(h.length),
            1 + (from == Encoding::View ? VIEW_BYTES : sizeof(std::int32_t)));
    }
    if (is_selection) return spill::flat_bytes(c);
    // Chunks over different dictionaries join into a new one.
    if (!h.is_chunked() || is_nested(h.type) ||
        std::any_of(h.nested.begin(), h.nested.end(), [&](const auto& chunk) {
            const auto& first = h.nested.front().series->child();
            return chunk.series->encoding == Encoding::Dictionary &&
                   (!first ||
                    !keeps_dictionary(*first, *chunk.series->child()));
        }))
        return spill::columns_bytes({&c, 1});
    std::size_t bytes = 0;
    for (const dftu_nested& chunk : h.nested)
        bytes = dstd::bits::add_sat(
            bytes,
            gathered_bytes(Series{dftu_series_share(chunk.series.get())}));
    return bytes;
}

bool has_codes(const dftu_series& h) {
    return h.encoding == Encoding::Dictionary && h.data.block();
}

// Compares text by entry rank, a rank a row when that takes fewer ranks.
dstd::Result<Series> dictionary_key(const Series& column, const Series& codes) {
    const dftu_series& h = *column.handle();
    Series values{dftu_series_dictionary_values(&h)};
    if (!is_string_column(h)) return dictionary_of(codes, values);
    if (h.length >= values.length())
        return dictionary_of(codes, values.rank(RankMethod::Dense));
    dstd::Vector<std::int32_t> ranks;
    std::int32_t rank_count = 0;
    dictionary_ranks(&h, ranks, rank_count);
    dstd::Vector<std::uint8_t> valid(buffer_bytes(TypeId::Bool, h.length), 0);
    for (std::size_t i = 0; i < ranks.size(); ++i)
        if (ranks[i] >= 0)
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return Series::flat(TypeId::Int32, ranks.data(), h.length, valid.data());
}

std::uint64_t sort_spill_budget(const DataFrame& frame, std::size_t key_count) {
    if (frame.num_rows() < 2 || key_count == 0) return 0;
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const auto rows = static_cast<std::size_t>(frame.num_rows());
    const auto order = mul_sat(rows, sizeof(std::int64_t));
    // Two packed keys per row during a merge, plus the key passes. The
    // output gather keeps the permutation after the scratch is gone.
    constexpr std::size_t PACKED_WORDS = 4;
    const auto scratch = mul_sat(order, add_sat(PACKED_WORDS, key_count));
    std::size_t bytes = 0;
    for (const Series& column : frame.columns)
        bytes = add_sat(bytes, gathered_bytes(column));
    std::size_t gather = add_sat(bytes, order);
    for (const Series& column : frame.columns)
        if (is_nested(column.type()))
            gather = add_sat(gather, spill::child_index_bytes(column));
    const auto need = std::max(scratch, gather);
    // What the runs of a spill hold.
    std::size_t flat = 0;
    for (const Series& column : frame.columns)
        flat = add_sat(flat, column.encoding() == Encoding::Dictionary
                                 ? gathered_bytes(column)
                                 : spill::flat_bytes(column));
    auto budget = memory::detail::Manager::get().budget();
    const auto cap = memory::explicit_hard_cap();
    if (cap != 0) {
        const auto limit = memory::detail::limit_of(cap, true);
        if (memory::detail::past_limit(need, limit))
            memory::detail::Manager::get().trim();
        const auto backed = memory::detail::backed_total();
        budget =
            std::min(budget, limit.fallible - std::min(limit.fallible, backed));
    }
    if (need <= budget) return 0;
    // A write of a run asks for up to six copies of a whole row. Where the
    // gather shares text that makes them pass the budget, the sort in memory
    // takes less.
    constexpr std::size_t WRITE_COPIES = 6;
    if (flat > bytes && flat / rows > budget / WRITE_COPIES) return 0;
    // The merge and the collected result coexist.
    const auto room = std::max<std::uint64_t>(
        1, budget / (cap ? share::OUTPUT : share::SPILL_STATE));
    // The merge cuts runs by input bytes. Narrow rows can cost more than
    // that share in sort scratch alone.
    const auto run = mul_sat<std::uint64_t>(bytes, share::SORT_RUN);
    if (run >= need) return room;
    const auto scaled = static_cast<dstd::uint128_t>(room) * run / need;
    return std::max<std::uint64_t>(1, static_cast<std::uint64_t>(scaled));
}

// Whether two dictionary value columns are one column: the same object, or
// views over the same buffers (slices of one Arrow dictionary array import as
// separate objects over them).
bool same_values(const dftu_series& a, const dftu_series& b) {
    if (a.encoding != Encoding::Flat) return false;
    if (&a == &b) return true;
    return a.type == b.type && a.params.same(a.type, b.params) &&
           b.encoding == Encoding::Flat && a.length == b.length &&
           a.data.block() && a.data.data() == b.data.data() &&
           a.offsets.data() == b.offsets.data() &&
           a.validity.data() == b.validity.data();
}

// Whether `h` is chunks that all are dictionaries.
bool is_all_dictionaries(const dftu_series& h) {
    return h.is_chunked() &&
           std::all_of(h.nested.begin(), h.nested.end(), [](const auto& chunk) {
               return chunk.series->encoding == Encoding::Dictionary;
           });
}

dstd::Vector<Series> chunks_of(const Series& c) {
    dstd::Vector<Series> parts;
    if (!c.handle()->is_chunked() || c.handle()->nested.empty()) {
        parts.push_back(c.share());
        return parts;
    }
    for (const dftu_nested& chunk : c.handle()->nested)
        parts.emplace_back(dftu_series_share(chunk.series.get()));
    return parts;
}

template <class Off>
void trim_list_child(Series& column, Series& child,
                     dstd::Span<const Off> offsets);

// Whether the rows of `list` show every row of its child. True for a column
// that is no list.
bool has_whole_child(const Series& list) {
    const auto is_whole = [&](const auto& offsets) {
        const auto rows = list.handle()->child()->length;
        return offsets.empty() ? rows == 0
                               : offsets.back() - offsets.front() == rows;
    };
    if (list.type() == TypeId::LargeList)
        return is_whole(list.offsets64_span());
    if (list.type() == TypeId::List || list.type() == TypeId::Map)
        return is_whole(list.offsets_span());
    return true;
}

// Whether `h` is chunks, or holds a field that is, at any depth.
bool has_chunks(const dftu_series& h) {
    return h.is_chunked() || (h.encoding == Encoding::Flat &&
                              std::any_of(h.nested.begin(), h.nested.end(),
                                          [](const dftu_nested& n) {
                                              return has_chunks(*n.series);
                                          }));
}

// Whether all of `parts`, dictionary columns, are over one dictionary.
bool has_one_dictionary(dstd::Span<const Series> parts) {
    const auto& values = parts.front().handle()->child();
    return std::all_of(parts.begin(), parts.end(), [&](const Series& part) {
        const auto& other = part.handle()->child();
        return other == values || same_values(*other, *values);
    });
}

// The rows of `parts` over one dictionary; invalid when they do not join.
dstd::Result<Series> join_codes(dstd::Span<const Series> parts) {
    const bool is_one = has_one_dictionary(parts);
    dstd::Vector<Series> codes;
    if (is_one)
        for (const Series& part : parts)
            codes.emplace_back(dftu_series_dictionary_codes(part.handle()));
    dstd::Vector<const Series*> each;
    for (const Series& part : is_one ? dstd::Span<const Series>(codes) : parts)
        each.push_back(&part);
    if (!is_one) return concat_dictionaries(each);
    auto joined = concat_columns(each);
    if (joined && joined->valid())
        spill::restore_shared(*joined->handle(), *parts.front().handle());
    return joined;
}

// Gives the chunks `parts` of one column one dictionary at each place, at any
// depth, where they have dictionaries that join. Only codes are copied, and
// none below a list of nested values that has rows no list shows. The result
// is the first chunk with these dictionaries, and with an empty column at
// every other place.
dstd::Result<Series> share_dictionaries(dstd::Vector<Series>& parts) {
    for (Series& part : parts) {
        if (!is_all_dictionaries(*part.handle())) continue;
        auto joined = join_codes(chunks_of(part));
        if (!joined) return joined.error();
        if (joined->valid()) part = std::move(*joined);
    }
    const dftu_series& first = *parts.front().handle();
    const auto all = [&](auto is_fit) {
        return std::all_of(parts.begin(), parts.end(), [&](const Series& part) {
            return is_fit(*part.handle());
        });
    };
    if (all([](const dftu_series& h) { return has_codes(h); })) {
        if (!has_one_dictionary(parts)) {
            auto joined = join_codes(parts);
            if (!joined) return joined.error();
            if (!joined->valid()) return Series::flat_i64(nullptr, 0);
            std::int64_t at = 0;
            for (Series& part : parts) {
                const std::int64_t rows = part.length();
                part = joined->slice(at, rows);
                at += rows;
            }
        }
        return parts.front().share();
    }
    const std::size_t fields = first.nested.size();
    if (fields == 0 || !all([&](const dftu_series& h) {
            return h.encoding == Encoding::Flat && h.nested.size() == fields;
        }))
        return Series::flat_i64(nullptr, 0);
    dstd::Vector<Series> out;
    for (const Series& part : parts)
        out.emplace_back(new dftu_series(*part.handle()));
    Series shape{new dftu_series(first)};
    for (std::size_t i = 0; i < fields; ++i) {
        const auto can_slice = [i](const Series& part) {
            const dftu_series& child = *part.handle()->nested[i].series;
            return has_codes(child) || is_all_dictionaries(child);
        };
        const bool is_joined =
            out.size() > 1 || has_chunks(*first.nested[i].series);
        // Decided for all chunks before any of them changes.
        const bool can_share =
            !is_joined ||
            std::all_of(out.begin(), out.end(), [&](const Series& part) {
                return can_slice(part) || has_whole_child(part);
            });
        if (!can_share) {
            shape.handle()->nested[i].series =
                adopt_series(Series::flat_i64(nullptr, 0).release());
            continue;
        }
        dstd::Vector<Series> children;
        for (Series& part : out) {
            Series child{
                dftu_series_share(part.handle()->nested[i].series.get())};
            if (is_joined && can_slice(part)) {
                if (part.type() == TypeId::LargeList)
                    trim_list_child(part, child, part.offsets64_span());
                else if (part.type() == TypeId::List ||
                         part.type() == TypeId::Map)
                    trim_list_child(part, child, part.offsets_span());
            }
            children.push_back(std::move(child));
        }
        auto shared = share_dictionaries(children);
        if (!shared) return shared.error();
        shape.handle()->nested[i].series = adopt_series(shared->release());
        for (std::size_t k = 0; k < out.size(); ++k)
            out[k].handle()->nested[i].series =
                adopt_series(children[k].release());
    }
    parts = std::move(out);
    return shape;
}

// `c` with the codes of each dictionary that `shape` has in its place.
Series codes_of(const Series& c, const dftu_series& shape) {
    const dftu_series& h = *c.handle();
    if (has_codes(shape)) return Series{dftu_series_dictionary_codes(&h)};
    if (shape.encoding != Encoding::Flat || shape.nested.empty())
        return c.share();
    auto* out = new dftu_series(h);
    for (std::size_t i = 0; i < out->nested.size(); ++i) {
        dftu_nested& n = out->nested[i];
        n.series =
            adopt_series(codes_of(Series{dftu_series_share(n.series.get())},
                                  *shape.nested[i].series)
                             .release());
    }
    return Series{out};
}

// Gives the codes in `out`, sorted rows of codes_of() with the shape
// `original`, their dictionaries.
void restore_dictionaries(dftu_series& out, const dftu_series& original) {
    if (has_codes(original)) return spill::restore_shared(out, original);
    if (original.encoding != Encoding::Flat || original.nested.empty()) return;
    if (!out.is_chunked() && out.encoding != Encoding::Flat)
        dstd::fatal("sort: a nested column did not leave the spill flat");
    for (std::size_t i = 0; i < out.nested.size(); ++i)
        restore_dictionaries(
            *out.nested[i].series,
            out.is_chunked() ? original : *original.nested[i].series);
}

dstd::Result<DataFrame> spill_sort(const DataFrame& frame,
                                   dstd::Span<const Series* const> keys,
                                   dstd::Vector<bool> descending,
                                   dstd::Vector<bool> nulls_last,
                                   std::uint64_t budget) {
    DataFrame input;
    dstd::Vector<Series> columns;
    for (const Series& c : frame.columns) {
        const bool is_split = is_all_dictionaries(*c.handle());
        auto one = is_split ? join_chunks(c) : c.share();
        if (!one) return one.error();
        if (!is_nested(c.type())) {
            input.columns.push_back(codes_of(*one, *one->handle()));
            columns.push_back(std::move(*one));
            continue;
        }
        dstd::Vector<Series> parts = chunks_of(*one);
        auto shape = share_dictionaries(parts);
        if (!shape) return shape.error();
        for (Series& part : parts) part = codes_of(part, *shape->handle());
        columns.push_back(std::move(*shape));
        auto codes = chunked_column(std::move(parts));
        if (!codes) return codes.error();
        input.columns.push_back(std::move(*codes));
    }
    dstd::Vector<dstd::String> by;
    for (const Series* key : keys) {
        auto at = static_cast<std::size_t>(key - frame.columns.data());
        const Series& column = columns[at];
        if (column.encoding() == Encoding::Dictionary) {
            // The original codes stay for the output.
            auto ranked = dictionary_key(column, input.columns[at]);
            if (!ranked) return ranked.error();
            at = input.columns.size();
            input.columns.push_back(std::move(*ranked));
        }
        by.push_back(dstd::fmt<"{}">(at));
    }
    for (std::size_t i = 0; i < input.columns.size(); ++i)
        input.names.emplace_back(dstd::fmt<"{}">(i));
    const auto rows = static_cast<std::size_t>(frame.num_rows());
    // A run is written flat, one batch at a time.
    std::size_t flat = 0;
    for (const Series& c : input.columns)
        flat = dstd::bits::add_sat(flat, spill::flat_bytes(c));
    const auto batch = std::min(
        lazy_internal::rows_within(budget, flat / rows,
                                   lazy_internal::DEFAULT_BATCH_SIZE),
        lazy_internal::rows_within(budget / share::SMALL,
                                   spill::columns_bytes(input.columns) / rows,
                                   lazy_internal::DEFAULT_BATCH_SIZE));
    coro::RunLoop loop;
    coro::CurrentScope bound(loop);
    auto sorted = lazy(std::move(input))
                      .sort_by_multi(std::move(by), std::move(descending),
                                     std::move(nulls_last));
    auto out = sorted.memory_budget(budget).collect(batch).get();
    if (!out) return out.error();
    out->names = frame.names;
    out->columns.resize(columns.size());
    for (std::size_t i = 0; i < columns.size(); ++i)
        restore_dictionaries(*out->columns[i].handle(), *columns[i].handle());
    return out;
}

}  // namespace

static dstd::Result<DataFrame> sort_by_raw(const DataFrame& b,
                                           dstd::StringView name,
                                           bool descending, bool nulls_last) {
    const dstd::Result<std::int64_t> k = require_index(b, name, "sort_by");
    if (!k) return k.error();
    const auto at = static_cast<std::size_t>(*k);
    if (is_orderable_type(b.columns[at].type()))
        if (const auto budget = sort_spill_budget(b, 1)) {
            const Series* keys[] = {&b.columns[at]};
            return spill_sort(b, keys, {descending}, {nulls_last}, budget);
        }
    return sort_in_memory(b, at, descending, nulls_last);
}

dstd::Result<DataFrame> sort_in_memory(const DataFrame& b, std::size_t at,
                                       bool descending, bool nulls_last) {
    const Series& key = b.columns[at];
    Series order = argsort(key, descending, nulls_last);
    if (!order.valid())
        return invalid_argument<
            "sort_by: column {} has no order (nested type)">(
            b.names[at].view());
    return take(b, order);
}

static dstd::Result<DataFrame> topk_raw(const DataFrame& b,
                                        dstd::StringView name, std::int64_t k,
                                        bool largest) {
    const dstd::Result<std::int64_t> j = require_index(b, name, "topk");
    if (!j) return j.error();
    Series ind =
        topk_indices(b.columns[static_cast<std::size_t>(*j)], k, largest);
    if (!ind.valid())
        return invalid_argument<"topk: column {} has no order (nested type)">(
            name);
    return take(b, ind);
}

dstd::Result<Series> concat_struct_by_name(dstd::Span<const Series> mats);
dstd::Result<Series> concat_parts(dstd::Span<const Series* const> parts,
                                  bool child);

dstd::Optional<DataType> concat_type(DataType a, const DataType& b) {
    if (!is_nested(a.id) && a == b) return a;
    const auto unit = finer_unit(a.time_unit(), b.time_unit());
    const auto is_time = [](TypeId t) {
        return t == TypeId::Time32 || t == TypeId::Time64;
    };
    if (is_time(a.id) && is_time(b.id)) return time_of(unit);
    if (a.id != b.id || a.timezone_id() != b.timezone_id())
        return dstd::nullopt;
    if (a.id == TypeId::Timestamp || a.id == TypeId::Duration)
        return a.set_time_unit(unit);
    if (a.id == TypeId::Decimal128 || a.id == TypeId::Decimal256) {
        const auto scale = std::max(a.decimal_scale(), b.decimal_scale());
        const auto digits = [scale](const DataType& t) {
            return std::int64_t{scale} - t.decimal_scale() +
                   t.decimal_precision();
        };
        const auto limit = a.id == TypeId::Decimal128
                               ? DECIMAL128_MAX_PRECISION
                               : DECIMAL256_MAX_PRECISION;
        return a.set_decimal(static_cast<std::int32_t>(std::min<std::int64_t>(
                                 limit, std::max(digits(a), digits(b)))),
                             scale);
    }
    if (!is_nested(a.id) || a.fixed_size() != b.fixed_size() ||
        a.fields.size() != b.fields.size())
        return dstd::nullopt;
    for (std::size_t i = 0; i < a.fields.size(); ++i) {
        auto& f = a.fields[i];
        if (f.name != b.fields[i].name) return dstd::nullopt;
        auto child = concat_type(std::move(f.type), b.fields[i].type);
        if (!child) return dstd::nullopt;
        // Series::data_type() cannot preserve Arrow's required field flag.
        f.nullable = true;
        f.type = std::move(*child);
    }
    return a;
}

namespace {

Series child_rows(const Series& child, std::int64_t first, std::int64_t count);

bool concat_types_differ(const dftu_series& a, const dftu_series& b) {
    return a.type != b.type || a.time_unit() != b.time_unit() ||
           a.params.timezone_id(a.type) != b.params.timezone_id(b.type) ||
           a.decimal_scale() != b.decimal_scale() ||
           a.decimal_precision() != b.decimal_precision();
}

dstd::Result<void> mask_concat_nulls(Series& column) {
    if (!column.null_count()) return {};
    dstd::Vector<std::int64_t> rows;
    rows.reserve(static_cast<std::size_t>(column.length()));
    for (std::int64_t i = 0; i < column.length(); ++i)
        rows.push_back(column.is_null(i) ? -1 : i);
    column = column.take(rows);
    if (!column.valid())
        return invalid_argument<"concat: cannot gather nested rows">();
    return {};
}

// `part`, the values below a nested column, with a null in each row that
// `hidden` marks. Every other value keeps its type and place.
Series hide_rows(const Series& part, dstd::Span<const std::uint8_t> hidden) {
    if (!part.valid()) return Series{};
    Series out = part.is_flat() ? part.share() : part.materialize();
    if (!out.valid()) return out;
    const std::int64_t rows = out.length();
    const auto bytes = static_cast<std::size_t>((rows + 7) / 8);
    BufferView validity = new_buffer(bytes);
    std::uint8_t* bits = writable(validity);
    std::memset(bits, 0, bytes);
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < rows; ++i) {
        if (hidden[static_cast<std::size_t>(i)] || out.is_null(i))
            ++nulls;
        else
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    out.handle()->validity = std::move(validity);
    out.handle()->null_count = nulls;
    return out;
}

// Whether the values below a nested column join once those under its null
// rows, which no row shows, are left out.
bool can_hide_rows(const dstd::Result<Series>& joined,
                   dstd::Span<const Series> parents) {
    return !joined && !joined.error().is(dstd::Condition::OutOfMemory) &&
           std::any_of(parents.begin(), parents.end(),
                       [](const Series& m) { return m.null_count() > 0; });
}

template <class Off>
void trim_list_child(Series& column, Series& child,
                     dstd::Span<const Off> offsets) {
    const Off first = offsets.empty() ? 0 : offsets.front();
    const Off last = offsets.empty() ? 0 : offsets.back();
    if (first == 0 && last == child.length()) return;
    child = child_rows(child, first, last - first);
    if (first == 0) return;
    auto rebased = new_buffer(offsets.size_bytes());
    auto* out = reinterpret_cast<Off*>(writable(rebased));
    for (Off offset : offsets) *out++ = offset - first;
    column.handle()->offsets = std::move(rebased);
}

}  // namespace

dstd::Result<void> cast_concat(Series& column, const DataType& target) {
    const auto from = column.data_type();
    if (from == target) return {};
    if (concat_type(from, target) != target)
        return invalid_argument<"concat: incompatible batch type">();
    const auto overflow = [] {
        return invalid_argument<
            "concat: value does not fit the finer unit or scale">();
    };
    if (target.id == TypeId::Timestamp || target.id == TypeId::Duration) {
        column = column.dt_as_unit(target.time_unit());
        if (!column.valid()) return overflow();
        return {};
    }
    if (!column.is_flat()) column = column.materialize();
    if (!column.valid())
        return invalid_argument<"concat: cannot materialize column">();
    if (is_nested(target.id)) {
        DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(column));
        for (std::size_t i = 0; i < target.fields.size(); ++i) {
            auto& field = column.handle()->nested[i];
            Series child{dftu_series_share(field.series.get())};
            if (target.id == TypeId::LargeList)
                trim_list_child(column, child, column.offsets64_span());
            else if (target.id == TypeId::List || target.id == TypeId::Map)
                trim_list_child(column, child, column.offsets_span());
            if (!child.valid())
                return invalid_argument<"concat: cannot slice list child">();
            DFTRACER_UTILS_TRY_VOID(cast_concat(child, target.fields[i].type));
            field.series = adopt_series(child.release());
        }
        return {};
    }
    if (from.id == target.id &&
        from.decimal_scale() == target.decimal_scale() &&
        from.time_unit() == target.time_unit()) {
        column.handle()->params = target.params;
        return {};
    }
    Series out{new_flat_like(*column.handle(), target.id,
                             buffer_bytes(target.id, column.length()))};
    out.handle()->params = target.params;
    const auto width = byte_width(target.id).value();
    auto* data = writable(out.handle()->data);
    const auto scale = target.decimal_scale();
    const auto delta = std::int64_t{scale} - from.decimal_scale();
    const auto ratio =
        nanos_per_unit(from.time_unit()) / nanos_per_unit(target.time_unit());
    for (std::int64_t i = 0; i < column.length(); ++i) {
        const auto at = static_cast<std::size_t>(i) * width;
        auto* dst = data + at;
        if (column.is_null(i)) {
            std::memset(dst, 0, width);
            continue;
        }
        if (target.id == TypeId::Decimal128) {
            const auto value = load_i128(column.data<char>() + at);
            if (delta > DECIMAL128_MAX_PRECISION && value != 0)
                return overflow();
            auto v = rescale_up_i128(value, from.decimal_scale(), scale);
            if (!v || !i128_fits_precision(*v, target.decimal_precision()))
                return overflow();
            store_i128(dst, *v);
        } else if (target.id == TypeId::Decimal256) {
            const auto value = load_limbs256(column.data<char>() + at);
            if (delta > DECIMAL256_MAX_PRECISION) {
                if (value != Limbs256{}) return overflow();
                store_limbs256(dst, value);
                continue;
            }
            auto v = rescale_up_256(value, from.decimal_scale(), scale);
            if (!v || !limbs256_fits_precision(*v, target.decimal_precision()))
                return overflow();
            store_limbs256(dst, *v);
        } else {
            std::int64_t v;
            if (dstd::bits::mul_overflow(read_i64(column, i), ratio, &v))
                return overflow();
            if (target.id == TypeId::Time32) {
                if (v < INT32_MIN || v > INT32_MAX) return overflow();
                *reinterpret_cast<std::int32_t*>(dst) =
                    static_cast<std::int32_t>(v);
            } else
                std::memcpy(dst, &v, sizeof(v));
        }
    }
    column = std::move(out);
    return {};
}

namespace {

// A scalar type whose value has a JSON form, so a clash among such types can
// fall back to a JSON column. Fixed-size binary, temporal and decimal types do
// not.
bool has_json_form(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString ||
           t == TypeId::Bool || is_numeric(t);
}

// The type the same-named column takes across parts. Same type stays; a mix of
// numeric types widens to Float64, a mix of binary widths to LargeBinary; a
// scalar clash of text with a number or bool, or with a JSON part, is JSON, so
// each value keeps its JSON type (a row frame's column type is inferred per
// batch); a nested/scalar clash has no common type and is an error.
struct ColumnKind {
    TypeId type;
    bool json;
};

// The wide type of two that differ only in it: String and LargeString are one
// family, Binary and LargeBinary another.
dstd::Optional<ColumnKind> wide_type_of(ColumnKind a, ColumnKind b) {
    if (a.json || b.json) return dstd::nullopt;
    const auto differ_in = [&](TypeId narrow, TypeId wide) {
        return (a.type == narrow && b.type == wide) ||
               (a.type == wide && b.type == narrow);
    };
    if (differ_in(TypeId::String, TypeId::LargeString))
        return ColumnKind{TypeId::LargeString, false};
    if (differ_in(TypeId::Binary, TypeId::LargeBinary))
        return ColumnKind{TypeId::LargeBinary, false};
    if (differ_in(TypeId::Time32, TypeId::Time64))
        return ColumnKind{TypeId::Time64, false};
    return dstd::nullopt;
}

dstd::Result<ColumnKind> promote_type(ColumnKind a, ColumnKind b,
                                      dstd::StringView name) {
    if (a.type == b.type && a.json == b.json) return a;
    if (const auto wide = wide_type_of(a, b)) return *wide;
    if (!a.json && !b.json && is_numeric(a.type) && is_numeric(b.type))
        return ColumnKind{TypeId::Float64, false};
    const bool a_json = a.json || has_json_form(a.type);
    const bool b_json = b.json || has_json_form(b.type);
    if (a_json && b_json) return ColumnKind{TypeId::String, true};
    return invalid_argument<
        "concat(diagonal): column '{}' has incompatible types across parts">(
        name);
}

// The rows `[first, first + count)` of `child`: the child itself when they
// are all of it, a slice that shares its buffers where the type has one, else
// a gather. An invalid Series for a type that has neither.
Series child_rows(const Series& child, std::int64_t first, std::int64_t count) {
    if (first == 0 && count == child.length()) return child.share();
    if (dftu_series* v = dftu_series_slice(child.handle(), first, count))
        return Series{v};
    dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(count));
    std::iota(rows.begin(), rows.end(), first);
    return child.take(rows);
}

// A List, LargeList, Map or FixedSizeList concat: offsets rebased (none for
// FixedSizeList, whose parts must share one size) and children concatenated;
// `validity` (null: every row present) is the joined bitmap. The joined
// offsets must fit `Off`.
template <class Off>
dstd::Result<Series> concat_list_family(dstd::Span<const Series> mats,
                                        std::int64_t total,
                                        const std::uint8_t* validity,
                                        std::int64_t null_count) {
    const TypeId t = mats.front().type();
    const bool fixed = t == TypeId::FixedSizeList;
    const std::int32_t size = mats.front().handle()->fixed_size();
    if (!fixed) {
        std::uint64_t run = 0;
        for (const Series& m : mats) {
            if (m.length() == 0) continue;
            const auto* o =
                reinterpret_cast<const Off*>(m.handle()->offsets.data());
            run += static_cast<std::uint64_t>(o[m.length()] - o[0]);
            if (run >
                static_cast<std::uint64_t>(std::numeric_limits<Off>::max()))
                return invalid_argument<
                    "concat: the joined offsets of a nested column pass what "
                    "its type holds">();
        }
    }
    dstd::Vector<Off> offs{0};
    if (!fixed) offs.reserve(static_cast<std::size_t>(total) + 1);
    dstd::Vector<Series> kids;
    kids.reserve(mats.size());
    for (const Series& m : mats) {
        const dftu_series* h = m.handle();
        if (!h->child())
            return invalid_argument<"concat: a nested column has no child">();
        const Series child{dftu_series_share(h->child().get())};
        if (fixed) {
            if (h->fixed_size() != size)
                return invalid_argument<
                    "concat: fixed_size_list parts of sizes {} and {}">(
                    size, h->fixed_size());
            kids.push_back(child_rows(child, 0, m.length() * size));
            continue;
        }
        if (m.length() == 0) {
            kids.push_back(child_rows(child, 0, 0));
            continue;
        }
        const auto* o = reinterpret_cast<const Off*>(h->offsets.data());
        for (std::int64_t i = 0; i < m.length(); ++i)
            offs.push_back(offs.back() + (o[i + 1] - o[i]));
        kids.push_back(
            child_rows(child, static_cast<std::int64_t>(o[0]),
                       static_cast<std::int64_t>(o[m.length()] - o[0])));
    }
    dstd::Vector<const Series*> ptrs;
    for (const Series& k : kids) ptrs.push_back(&k);
    dstd::Result<Series> child = concat_parts(ptrs, true);
    const bool has_hidden = can_hide_rows(child, mats);
    if (has_hidden) {
        for (std::size_t p = 0; p < mats.size(); ++p) {
            const Series& m = mats[p];
            if (m.null_count() == 0 || !kids[p].valid()) continue;
            const auto* o =
                reinterpret_cast<const Off*>(m.handle()->offsets.data());
            dstd::Vector<std::uint8_t> hidden;
            hidden.reserve(static_cast<std::size_t>(kids[p].length()));
            for (std::int64_t i = 0; i < m.length(); ++i)
                hidden.insert(
                    hidden.end(),
                    static_cast<std::size_t>(fixed ? size : o[i + 1] - o[i]),
                    m.is_null(i) ? 1 : 0);
            kids[p] = hide_rows(kids[p], hidden);
        }
        child = concat_parts(ptrs, true);
    }
    if (!child) return child.error();
    auto* col = new dftu_series();
    col->type = t;
    col->encoding = Encoding::Flat;
    col->length = total;
    if (fixed) {
        col->set_fixed_size(size);
    } else {
        const std::size_t bytes = offs.size() * sizeof(Off);
        col->offsets = new_buffer(bytes);
        std::memcpy(writable(col->offsets), offs.data(), bytes);
    }
    if (validity != nullptr) {
        const std::size_t bytes = static_cast<std::size_t>((total + 7) / 8);
        col->validity = new_buffer(bytes);
        std::memcpy(writable(col->validity), validity, bytes);
        col->null_count = null_count;
    }
    col->set_child(adopt_series(child->release()));
    Series out{col};
    // The hidden items are nulls now, which an entry of a map cannot be.
    if (has_hidden) DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(out));
    return out;
}

// A Struct concat: the fields joined by name, then the null rows gathered as
// nulls.
dstd::Result<Series> concat_struct(dstd::Span<const Series> mats,
                                   std::int64_t total, bool any_null) {
    dstd::Result<Series> fields = concat_struct_by_name(mats);
    if (!fields) return fields.error();
    Series out = std::move(*fields);
    if (!any_null) return out;
    dstd::Vector<std::int64_t> idx;
    idx.reserve(static_cast<std::size_t>(total));
    for (const Series& m : mats)
        for (std::int64_t i = 0; i < m.length(); ++i)
            idx.push_back(m.is_null(i) ? -1
                                       : static_cast<std::int64_t>(idx.size()));
    return out.take(idx);
}

}  // namespace

// One part of a text concatenation: its rows copied into the shared result
// buffers. Offsets are rebased with one add per row; a part without nulls
// copies its bytes with a single memcpy, a part with nulls copies the bytes of
// its valid rows only (a null row holds no bytes in the result, whatever its
// own offset range spans).
template <class OffIn>
std::int64_t text_part_bytes(const OffIn* off, const std::uint8_t* valid,
                             bool has_null, std::int64_t rows) {
    if (rows == 0) return 0;
    if (!has_null) return static_cast<std::int64_t>(off[rows] - off[0]);
    std::int64_t bytes = 0;
    for (std::int64_t i = 0; i < rows; ++i)
        if ((valid[i >> 3] >> (i & 7)) & 1)
            bytes += static_cast<std::int64_t>(off[i + 1] - off[i]);
    return bytes;
}

template <class OffIn, class OffOut>
void text_part_fill(const OffIn* off, dstd::StringView data,
                    const std::uint8_t* valid, bool has_null, std::int64_t rows,
                    std::int64_t row0, std::int64_t byte0, OffOut* out_off,
                    char* out_data) {
    if (rows == 0) return;
    if (!has_null) {
        const OffIn base = off[0];
        for (std::int64_t i = 0; i < rows; ++i)
            out_off[row0 + i + 1] = static_cast<OffOut>(
                byte0 + static_cast<std::int64_t>(off[i + 1] - base));
        const std::size_t bytes = static_cast<std::size_t>(off[rows] - base);
        if (bytes != 0 && data.data() != nullptr)
            std::memcpy(out_data + byte0, data.data() + base, bytes);
        return;
    }
    std::int64_t at = byte0;
    for (std::int64_t i = 0; i < rows; ++i) {
        if ((valid[i >> 3] >> (i & 7)) & 1) {
            const std::size_t len =
                static_cast<std::size_t>(off[i + 1] - off[i]);
            if (len != 0 && data.data() != nullptr)
                std::memcpy(out_data + at, data.data() + off[i], len);
            at += static_cast<std::int64_t>(len);
        }
        out_off[row0 + i + 1] = static_cast<OffOut>(at);
    }
}

bool fits_view(const dftu_series& c) {
    switch (c.encoding) {
        case Encoding::Flat:
            return !c.data.block() ||
                   c.data.size() <=
                       static_cast<std::size_t>(
                           std::numeric_limits<std::int32_t>::max());
        case Encoding::Dictionary:
        case Encoding::Selection:
            return !c.child() || fits_view(*c.child());
        case Encoding::Chunked:
            return std::all_of(
                c.nested.begin(), c.nested.end(),
                [](const dftu_nested& n) { return fits_view(*n.series); });
        case Encoding::Constant:
        case Encoding::View:
        default:
            return true;
    }
}

namespace {

// Whether join_dictionaries takes the parts: dictionaries of text, or of any
// type when all of them are over one dictionary.
bool can_join_dictionaries(dstd::Span<const Series* const> parts) {
    const auto is_text = [](TypeId t) {
        return t == TypeId::String || t == TypeId::LargeString;
    };
    const auto all = [&](auto is_fit) {
        return std::all_of(parts.begin(), parts.end(), [&](const Series* p) {
            const auto& c = p->handle()->child();
            return !p->is_json() && p->encoding() == Encoding::Dictionary &&
                   c && is_fit(*p, *c);
        });
    };
    return all([&](const Series& p, const dftu_series& c) {
               return is_text(p.type()) && is_text(c.type);
           }) ||
           all([&](const Series&, const dftu_series& c) {
               return keeps_dictionary(*parts.front()->handle()->child(), c);
           });
}

// Dictionary parts over text join into one dictionary: the distinct values are
// merged, the codes remapped into a new codes buffer, and a row on a null
// entry becomes a null row. The values are LargeString when any part is. At
// the top level narrow values stay a view column over the buffers of the
// parts, so a long value is not copied; `child` joins the children of nested
// parts, whose values keep the value type of the parts. A column with no
// value at all joins into a dictionary of one null entry. An invalid Series
// means the parts need the flat path (too many values); a code out of range
// is an error. Parts over one dictionary keep it, and only their codes copy.
dstd::Result<Series> join_dictionaries(dstd::Span<const Series* const> parts,
                                       std::int64_t total, bool child) {
    constexpr std::int32_t NULL_ENTRY = -1;
    dstd::HashMap<dstd::StringView, std::int32_t> seen;
    dstd::Vector<dstd::StringView> merged;
    dstd::Vector<dstd::Vector<std::int32_t>> remaps(parts.size());
    const bool wide = std::any_of(
        parts.begin(), parts.end(),
        [](const Series* p) { return p->type() == TypeId::LargeString; });
    const bool as_view = !child && !wide;
    // One dictionary under every part (and no null entry to fold into the
    // rows) is kept as it is: only the codes are copied.
    const dftu_series* const one = parts[0]->handle()->child().get();
    const bool shared =
        std::all_of(parts.begin(), parts.end(), [one](const Series* p) {
            return keeps_dictionary(*one, *p->handle()->child());
        });
    std::size_t merged_bytes = 0;
    ViewBuilder builder;
    for (std::size_t i = 0; !shared && i < parts.size(); ++i) {
        const dftu_series* ch = parts[i]->handle()->child().get();
        for (std::size_t j = 0; j < i; ++j)
            if (parts[j]->handle()->child() == parts[i]->handle()->child())
                remaps[i] = remaps[j];
        if (!remaps[i].empty() || ch->length == 0) continue;
        remaps[i].resize(static_cast<std::size_t>(ch->length));
        for (std::int64_t k = 0; k < ch->length; ++k) {
            std::int32_t& to = remaps[i][static_cast<std::size_t>(k)];
            if (dftu_series_is_null(ch, k)) {
                to = NULL_ENTRY;
                continue;
            }
            std::int64_t n = 0;
            const char* d = dftu_series_string_at(ch, k, &n);
            const dstd::StringView v(d, static_cast<std::size_t>(n));
            auto [it, fresh] =
                seen.try_emplace(v, static_cast<std::int32_t>(merged.size()));
            if (fresh) {
                if (merged.size() >=
                    static_cast<std::size_t>(
                        std::numeric_limits<std::int32_t>::max()))
                    return Series{};
                merged_bytes += v.size();
                merged.push_back(v);
                if (as_view) builder.append_row(*ch, k);
            }
            to = it->second;
        }
    }
    if (!wide && merged_bytes > static_cast<std::size_t>(
                                    std::numeric_limits<std::int32_t>::max()))
        return Series{};
    // A code under a null row may hold any value, so only valid rows are
    // remapped.
    dstd::Vector<std::int32_t> codes(static_cast<std::size_t>(total), 0);
    dstd::Vector<std::uint8_t> validity(
        static_cast<std::size_t>((total + 7) / 8), 0xFF);
    bool any_null = false;
    std::int64_t row0 = 0;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const dftu_series* h = parts[i]->handle();
        const auto* src = reinterpret_cast<const std::int32_t*>(h->data.data());
        const auto size =
            shared ? one->length : static_cast<std::int64_t>(remaps[i].size());
        for (std::int64_t r = 0; r < h->length; ++r) {
            const std::int64_t at = row0 + r;
            const bool row_null =
                h->validity.block() &&
                !((h->validity.data()[r >> 3] >> (r & 7)) & 1);
            std::int32_t code = NULL_ENTRY;
            if (!row_null) {
                if (src[r] < 0 || src[r] >= size)
                    return invalid_argument<
                        "concat: a dictionary part has a code out of range">();
                code = shared ? src[r]
                              : remaps[i][static_cast<std::size_t>(src[r])];
            }
            if (code == NULL_ENTRY) {
                any_null = true;
                validity[static_cast<std::size_t>(at >> 3)] &=
                    static_cast<std::uint8_t>(~(1u << (at & 7)));
            } else {
                codes[static_cast<std::size_t>(at)] = code;
            }
        }
        row0 += h->length;
    }
    const std::uint8_t* row_validity = any_null ? validity.data() : nullptr;
    if (shared)
        return dictionary_of(
            Series::flat(TypeId::Int32, codes.data(), total, row_validity),
            Series{dftu_series_share(one)});
    if (as_view && !merged.empty())
        return dictionary_from_codes(
            codes, builder.finish(TypeId::String, false), row_validity);
    Series values = wide ? large_strings(merged) : Series::strings(merged);
    const Series code_column =
        Series::flat(TypeId::Int32, codes.data(), total, row_validity);
    return dictionary_of(code_column, values);
}

// Text parts (String/LargeString, or Binary/LargeBinary) concatenate into a
// view column over the parts' buffers, or into one dictionary when every part
// is a dictionary. The result has the Large type when any part has it. An
// invalid Series means the parts need the flat path.
dstd::Result<Series> concat_text_views(dstd::Span<const Series* const> parts) {
    auto family = [](TypeId x) {
        return x == TypeId::String || x == TypeId::LargeString ? TypeId::String
               : x == TypeId::Binary || x == TypeId::LargeBinary
                   ? TypeId::Binary
                   : TypeId::Int64;
    };
    const TypeId fam = family(parts.front()->type());
    if (fam == TypeId::Int64) return Series{};
    const bool json = std::any_of(parts.begin(), parts.end(),
                                  [](const Series* p) { return p->is_json(); });
    std::int64_t total = 0;
    TypeId type = fam;
    for (const Series* p : parts) {
        if (family(p->type()) != fam || (json && !p->is_json()) ||
            !fits_view(*p->handle()))
            return Series{};
        if (is_wide_offset_type(p->type())) type = p->type();
        total += p->length();
    }

    if (!json && fam == TypeId::String && can_join_dictionaries(parts)) {
        dstd::Result<Series> joined = join_dictionaries(parts, total, false);
        if (!joined || joined->valid()) return joined;
    }
    ViewBuilder builder;
    builder.reserve(total);
    for (const Series* p : parts) builder.append_column(*p->handle());
    Series out = builder.finish(type, json);
    // Imported text joined with imported or flat plain text exports as plain
    // text too.
    const bool plain =
        std::any_of(
            parts.begin(), parts.end(),
            [](const Series* p) { return p->handle()->view_of_plain(); }) &&
        std::all_of(parts.begin(), parts.end(), [](const Series* p) {
            const dftu_series& h = *p->handle();
            return h.view_of_plain() ||
                   (h.encoding == Encoding::Flat &&
                    (h.type == TypeId::String || h.type == TypeId::Binary));
        });
    if (plain && out.valid())
        out.handle()->params.set_view_of_plain(out.handle()->type, true);
    return out;
}

}  // namespace

dstd::Result<Series> concat_columns(dstd::Span<const Series* const> parts) {
    return concat_parts(parts, false);
}

dstd::Result<Series> concat_flat_columns(
    dstd::Span<const Series* const> parts) {
    return concat_parts(parts, true);
}

bool keeps_dictionary(const dftu_series& one, const dftu_series& other) {
    const bool has_nulls = one.null_count != 0 || one.validity.block();
    return !(has_nulls && is_string_column(one)) && same_values(one, other);
}

dstd::Result<Series> concat_dictionaries(
    dstd::Span<const Series* const> parts) {
    if (parts.empty()) return Series{};
    for (const Series* p : parts)
        if (!p->valid()) return Series{};
    if (std::any_of(parts.begin(), parts.end(),
                    [](const Series* p) { return p->is_json(); }) ||
        !can_join_dictionaries(parts))
        return Series{};
    std::int64_t rows = 0;
    for (const Series* p : parts) rows += p->length();
    return join_dictionaries(parts, rows, true);
}

namespace {

bool is_text(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString;
}

bool codes_in_range(const dftu_series& h) {
    if (h.is_chunked())
        return std::all_of(
            h.nested.begin(), h.nested.end(),
            [](const dftu_nested& n) { return codes_in_range(*n.series); });
    if (h.encoding == Encoding::Selection && h.child())
        return codes_in_range(*h.child());
    return h.encoding != Encoding::Dictionary ||
           dftu_dictionary_codes_in_range(h);
}

constexpr std::size_t JSON_QUOTES = 2;

std::size_t json_text_bytes(const Series& s) {
    std::size_t bytes = 0;
    for (std::int64_t i = 0; i < s.length(); ++i)
        if (!s.is_null(i))
            bytes += JSON_QUOTES + json::escaped_json_size(s.string_at(i));
    return bytes;
}

std::size_t offset_bytes(std::int64_t rows) {
    return (static_cast<std::size_t>(rows) + 1) * sizeof(std::int32_t);
}

// The text column `s` as JSON, written once into `data`, a new buffer of its
// json_text_bytes, and `offsets`, one of its offset_bytes.
Series json_text(const Series& s, BufferView data, BufferView offsets) {
    const std::int64_t n = s.length();
    auto* col = new dftu_series();
    col->type = TypeId::String;
    col->encoding = Encoding::Flat;
    col->length = n;
    col->data = std::move(data);
    col->offsets = std::move(offsets);
    char* const begin = reinterpret_cast<char*>(writable(col->data));
    auto* off = reinterpret_cast<std::int32_t*>(writable(col->offsets));
    char* at = begin;
    off[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        if (!s.is_null(i)) {
            *at++ = '"';
            at = json::escape_json_to(at, s.string_at(i));
            *at++ = '"';
        }
        off[i + 1] = static_cast<std::int32_t>(at - begin);
    }
    if (const std::int64_t nulls = s.null_count(); nulls > 0) {
        const std::size_t bytes = static_cast<std::size_t>((n + 7) / 8);
        col->validity = new_buffer(bytes);
        col->null_count = nulls;
        std::uint8_t* bits = writable(col->validity);
        std::memset(bits, 0, bytes);
        for (std::int64_t i = 0; i < n; ++i)
            if (!s.is_null(i))
                bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    return Series{col}.as_json();
}

dstd::Unexpected<dstd::Error> no_room_for_json(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"concat: no memory for {} bytes of JSON">(
            dstd::Condition::OutOfMemory, bytes));
}

// `s` as JSON. An error when its text does not fit a JSON column (a control
// byte takes six bytes there) or the memory.
dstd::Result<Series> json_part(const Series& s) {
    if (s.is_json() || !is_text(s.type())) return to_json_series(s);
    if (!codes_in_range(*s.handle()))
        return invalid_argument<
            "concat: a dictionary part has a code out of range">();
    const std::size_t bytes = json_text_bytes(s);
    if (bytes >
        static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
        return invalid_argument<
            "concat: {} bytes of JSON do not fit one column">(bytes);
    BufferView data = try_new_buffer(bytes);
    BufferView offsets = try_new_buffer(offset_bytes(s.length()));
    if (!data.block() || !offsets.block()) return no_room_for_json(bytes);
    return json_text(s, std::move(data), std::move(offsets));
}

}  // namespace

// `child`: the parts are the children of nested parts. Their text then stays
// flat (a copy of the bytes), since the parent's Arrow type names its
// children's. Children that are all views stay views, so their shared bytes
// are not copied for each view.
dstd::Result<Series> concat_parts(dstd::Span<const Series* const> parts,
                                  bool child) {
    if (parts.empty()) return Series{};
    for (const Series* p : parts)
        if (!p->valid())
            return invalid_argument<
                "concat: a part has rows that the type of the column cannot "
                "slice, gather or hold">();
    const bool child_views =
        child && std::all_of(parts.begin(), parts.end(), [](const Series* p) {
            return p->encoding() == Encoding::View;
        });
    if (!child || child_views) {
        dstd::Result<Series> views = concat_text_views(parts);
        if (!views) return views.error();
        if (views->valid()) return views;
    }
    // Materialize each part to FLAT so the value buffers are contiguous; concat
    // is a merge, so it copies (a single-buffer column can't alias many
    // inputs).
    // A JSON part makes the whole column JSON, its text parts quoted.
    const bool json = std::any_of(parts.begin(), parts.end(),
                                  [](const Series* p) { return p->is_json(); });
    if (child && !json && can_join_dictionaries(parts)) {
        std::int64_t rows = 0;
        for (const Series* p : parts) rows += p->length();
        dstd::Result<Series> joined = join_dictionaries(parts, rows, true);
        if (!joined || joined->valid()) return joined;
    }
    dstd::Vector<Series> mats;
    mats.reserve(parts.size());
    for (const Series* p : parts) {
        dstd::Result<Series> m = json ? json_part(*p) : p->share();
        if (!m) return m.error();
        if (m->encoding() == Encoding::Flat)
            mats.push_back(std::move(*m));
        else
            mats.emplace_back(dftu_series_materialize(m->handle()));
    }
    if (auto ok = all_converted(mats); !ok) return ok.error();

    // A part with no values takes the type of the parts that have some.
    auto all_null = [](const Series& m) {
        return m.length() > 0 && m.null_count() == m.length();
    };
    // Parts of different number types widen to Float64, as the diagonal
    // concat does; any other mix of types stays an error.
    {
        bool numbers = true;
        bool differ = false;
        const Series* first = nullptr;
        for (const Series& m : mats) {
            if (all_null(m)) continue;
            numbers = numbers && !m.is_json() && is_numeric(m.type());
            if (first && m.type() != first->type()) differ = true;
            if (!first) first = &m;
        }
        if (differ && numbers) {
            dstd::Vector<Series> widened;
            for (const Series& m : mats)
                widened.push_back(m.type() == TypeId::Float64
                                      ? m.share()
                                      : m.cast(TypeId::Float64));
            dstd::Vector<const Series*> ptrs;
            for (const Series& w : widened) ptrs.push_back(&w);
            return concat_columns(ptrs);
        }
    }
    const auto typed =
        std::find_if(mats.begin(), mats.end(),
                     [&](const Series& m) { return !all_null(m); });
    TypeId t = typed == mats.end() ? mats.front().type() : typed->type();
    const bool nested = is_nested(t);
    if (typed != mats.end() && !nested && !typed->is_json())
        for (Series& m : mats)
            if (m.type() != t && all_null(m) &&
                !wide_type_of({m.type(), m.is_json()}, {t, false})) {
                m = null_column_like(*typed, m.length());
                if (!m.valid())
                    return invalid_argument<
                        "concat: column type '{}' is unsupported">(
                        type_name(t));
            }
    const auto differs = [&](const Series& m) {
        return concat_types_differ(*mats.front().handle(), *m.handle());
    };
    if ((is_temporal_type(t) || t == TypeId::Decimal128 ||
         t == TypeId::Decimal256) &&
        std::any_of(mats.begin() + 1, mats.end(), differs)) {
        const auto no_values = [](const Series& m) {
            return m.null_count() == m.length();
        };
        if (t == TypeId::Timestamp) {
            auto zone = std::find_if_not(mats.begin(), mats.end(), no_values);
            if (zone == mats.end())
                zone = std::find_if(
                    mats.begin(), mats.end(), [t](const Series& m) {
                        return m.type() == TypeId::Timestamp &&
                               m.handle()->params.timezone_id(t) != 0;
                    });
            if (zone != mats.end() && zone->type() == TypeId::Timestamp)
                for (Series& m : mats)
                    if (m.type() == TypeId::Timestamp && no_values(m) &&
                        m.handle()->params.timezone_id(t) !=
                            zone->handle()->params.timezone_id(t))
                        m.handle()->set_timezone(zone->handle()->timezone());
        }
        auto target = mats.front().data_type();
        for (const Series& m : mats) {
            auto next = concat_type(target, m.data_type());
            if (!next)
                return invalid_argument<
                    "concat: incompatible types or time zones">();
            target = std::move(*next);
        }
        for (Series& m : mats) DFTRACER_UTILS_TRY_VOID(cast_concat(m, target));
        t = target.id;
    }
    // String and LargeString (64-bit offsets, as Dask writes its strings) are
    // one family: a column may hold either, alone or mixed. Binary and
    // LargeBinary are the other one.
    auto is_binary = [](TypeId x) {
        return x == TypeId::Binary || x == TypeId::LargeBinary;
    };
    const bool text = is_text(t);
    const bool varwidth = text || is_binary(t);
    const bool fixed_binary = t == TypeId::FixedSizeBinary;
    std::int64_t total = 0;
    bool any_null = false;
    for (const Series& m : mats) {
        if (m.type() != t && !(text && is_text(m.type())) &&
            !(is_binary(t) && is_binary(m.type())))
            return invalid_argument<"concat: columns must share a type">();
        if (fixed_binary &&
            m.handle()->fixed_size() != mats.front().handle()->fixed_size())
            return invalid_argument<
                "concat: fixed_size_binary parts of widths {} and {}">(
                mats.front().handle()->fixed_size(), m.handle()->fixed_size());
        // Every other branch below has an offset-aware path (text, binary) or
        // memcpy's byte width per row; refuse anything with neither.
        if (!varwidth && t != TypeId::Bool && !nested && !fixed_binary &&
            !byte_width(t))
            return invalid_argument<"concat: column type '{}' is unsupported">(
                type_name(t));
        total += m.length();
        any_null |= m.null_count() > 0;
    }

    // Row offsets of the parts. A part that starts on a byte boundary and
    // is the last one or a whole number of bytes long copies its bitmaps
    // (validity, Bool data) byte-wise; only an unaligned part sets bits.
    dstd::Vector<std::int64_t> starts(mats.size() + 1, 0);
    for (std::size_t i = 0; i < mats.size(); ++i)
        starts[i + 1] = starts[i] + mats[i].length();
    auto copy_bits = [&](std::uint8_t* dst, std::size_t part,
                         const std::uint8_t* src, bool src_set_means_one) {
        const std::int64_t off = starts[part];
        const std::int64_t len = mats[part].length();
        if (off % 8 == 0 && (len % 8 == 0 || part + 1 == mats.size())) {
            std::memcpy(dst + (off >> 3), src,
                        static_cast<std::size_t>((len + 7) / 8));
            return;
        }
        for (std::int64_t i = 0; i < len; ++i) {
            const bool on = (src[i >> 3] >> (i & 7)) & 1;
            const std::int64_t r = off + i;
            if (on == src_set_means_one)
                dst[r >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
            else
                dst[r >> 3] &= static_cast<std::uint8_t>(~(1u << (r & 7)));
        }
    };

    dstd::Vector<std::uint8_t> validity;
    if (any_null) {
        validity.assign(static_cast<std::size_t>((total + 7) / 8), 0xFF);
        // Serial: two unaligned neighbours share a byte at their seam, so
        // the parts cannot write concurrently; a bitmap is small anyway.
        for (std::size_t i = 0; i < mats.size(); ++i) {
            const dftu_series* h = mats[i].handle();
            // No bitmap: every row present; an unaligned part leaves the
            // 0xFF fill as is.
            if (!h->validity.block()) continue;
            copy_bits(validity.data(), i, h->validity.data(), true);
        }
    }
    if (nested) {
        std::int64_t nulls = 0;
        for (const Series& m : mats) nulls += m.null_count();
        const std::uint8_t* bits = any_null ? validity.data() : nullptr;
        if (t == TypeId::Struct) return concat_struct(mats, total, any_null);
        return t == TypeId::LargeList
                   ? concat_list_family<std::int64_t>(mats, total, bits, nulls)
                   : concat_list_family<std::int32_t>(mats, total, bits, nulls);
    }
    const std::uint8_t* vptr = any_null ? validity.data() : nullptr;

    if (varwidth) {
        // Each part's raw buffers; a text or binary part is Flat here
        // (materialized above).
        struct TextPart {
            const std::int32_t* off32 = nullptr;
            const std::int64_t* off64 = nullptr;
            dstd::StringView data;
            const std::uint8_t* valid = nullptr;  // null: every row present
            bool has_null = false;
        };
        dstd::Vector<TextPart> tp(mats.size());
        bool any_wide = false;
        dstd::Vector<std::int64_t> byte_starts(mats.size() + 1, 0);
        for (std::size_t i = 0; i < mats.size(); ++i) {
            const dftu_series* h = mats[i].handle();
            TextPart& q = tp[i];
            if (h->data.block())
                q.data = dstd::StringView(
                    reinterpret_cast<const char*>(h->data.data()),
                    h->data.size());
            q.valid = h->validity.block() ? h->validity.data() : nullptr;
            q.has_null = q.valid != nullptr && mats[i].null_count() > 0;
            const bool wide_part = is_wide_offset_type(mats[i].type());
            any_wide |= wide_part;
            if (mats[i].length() > 0) {
                if (wide_part)
                    q.off64 = dftu_series_offsets64(h);
                else
                    q.off32 = dftu_series_offsets(h);
            }
            std::int64_t part_bytes = 0;
            if (mats[i].length() > 0) {
                part_bytes =
                    wide_part
                        ? text_part_bytes<std::int64_t>(
                              q.off64, q.valid, q.has_null, mats[i].length())
                        : text_part_bytes<std::int32_t>(
                              q.off32, q.valid, q.has_null, mats[i].length());
            }
            byte_starts[i + 1] = byte_starts[i] + part_bytes;
        }
        const std::uint64_t bytes =
            static_cast<std::uint64_t>(byte_starts.back());
        // The result is LargeString when any part is, or when the bytes pass
        // what 32-bit offsets address; otherwise String.
        const bool wide =
            any_wide || bytes > std::numeric_limits<std::int32_t>::max();
        if (json && wide)
            return invalid_argument<
                "concat: {} bytes of JSON do not fit one column">(bytes);
        const std::size_t offset_size =
            (static_cast<std::size_t>(total) + 1) *
            (wide ? sizeof(std::int64_t) : sizeof(std::int32_t));
        // Text made JSON can be many times its size, so that asks first.
        BufferView offsets =
            json ? try_new_buffer(offset_size) : new_buffer(offset_size);
        BufferView values = json ? try_new_buffer(bytes) : new_buffer(bytes);
        if (!offsets.block() || !values.block()) return no_room_for_json(bytes);
        auto* w = new dftu_series();
        w->type = text ? (wide ? TypeId::LargeString : TypeId::String)
                       : (wide ? TypeId::LargeBinary : TypeId::Binary);
        w->encoding = Encoding::Flat;
        w->length = total;
        w->offsets = std::move(offsets);
        w->data = std::move(values);
        char* out_data = reinterpret_cast<char*>(writable(w->data));
        auto* out32 = reinterpret_cast<std::int32_t*>(writable(w->offsets));
        auto* out64 = reinterpret_cast<std::int64_t*>(writable(w->offsets));
        if (wide)
            out64[0] = 0;
        else
            out32[0] = 0;
        // One task per part: the row ranges and byte ranges are disjoint.
        parallel_for(
            static_cast<std::int64_t>(mats.size()), 1,
            [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t k = b; k < e; ++k) {
                    const std::size_t i = static_cast<std::size_t>(k);
                    const TextPart& q = tp[i];
                    const std::int64_t rows = mats[i].length();
                    const std::int64_t row0 = starts[i];
                    const std::int64_t byte0 = byte_starts[i];
                    if (q.off64 != nullptr) {
                        if (wide)
                            text_part_fill(q.off64, q.data, q.valid, q.has_null,
                                           rows, row0, byte0, out64, out_data);
                        else
                            text_part_fill(q.off64, q.data, q.valid, q.has_null,
                                           rows, row0, byte0, out32, out_data);
                    } else if (wide) {
                        text_part_fill(q.off32, q.data, q.valid, q.has_null,
                                       rows, row0, byte0, out64, out_data);
                    } else {
                        text_part_fill(q.off32, q.data, q.valid, q.has_null,
                                       rows, row0, byte0, out32, out_data);
                    }
                }
            });
        if (vptr) {
            w->validity = new_buffer(validity.size());
            std::memcpy(writable(w->validity), vptr, validity.size());
            std::int64_t nulls = 0;
            for (const Series& m : mats) nulls += m.null_count();
            w->null_count = nulls;
        }
        Series out{w};
        if (json) return out.as_json();
        return out;
    }

    // The value buffer is built in place, by ranges of output rows, and adopted
    // by the result rather than copied into it a second time.
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, *mats.front().handle());
    out->encoding = Encoding::Flat;
    out->length = total;
    if (vptr) {
        out->validity = new_buffer(validity.size());
        std::memcpy(writable(out->validity), vptr, validity.size());
        std::int64_t nulls = 0;
        for (const Series& m : mats) nulls += m.null_count();
        out->null_count = nulls;
    }

    if (t == TypeId::Bool) {
        out->data = new_buffer(buffer_bytes(TypeId::Bool, total));
        std::memset(writable(out->data), 0, out->data.size());
        std::uint8_t* bits = writable(out->data);
        for (std::size_t i = 0; i < mats.size(); ++i)
            copy_bits(bits, i, mats[i].data<std::uint8_t>(), true);
        return Series{out};
    }

    const std::size_t w =
        fixed_binary
            ? static_cast<std::size_t>(mats.front().handle()->fixed_size())
            : byte_width(t).value_or(0);
    out->data = new_buffer(static_cast<std::size_t>(total) * w);
    std::uint8_t* buf = writable(out->data);
    // Ranges of output rows, so one long part copies on many threads.
    parallel_for(
        total, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
            std::size_t i = static_cast<std::size_t>(
                std::upper_bound(starts.begin(), starts.end(), b) -
                starts.begin() - 1);
            for (std::int64_t r = b; r < e; ++i) {
                const std::int64_t part_end = std::min(e, starts[i + 1]);
                if (part_end > r)
                    std::memcpy(buf + static_cast<std::size_t>(r) * w,
                                mats[i].data<std::uint8_t>() +
                                    static_cast<std::size_t>(r - starts[i]) * w,
                                static_cast<std::size_t>(part_end - r) * w);
                r = part_end;
            }
        });
    return Series{out};
}

static dstd::Result<DataFrame> group_by_raw(const DataFrame& b,
                                            dstd::Span<const dstd::String> keys,
                                            dstd::Span<const GroupAgg> aggs,
                                            bool in_memory) {
    dstd::Vector<const Series*> key_cols;
    key_cols.reserve(keys.size());
    for (const dstd::String& key : keys) {
        const dstd::Result<std::int64_t> ki = require_index(b, key, "group_by");
        if (!ki) return ki.error();
        key_cols.push_back(&b.columns[static_cast<std::size_t>(*ki)]);
    }

    // Lower to the fused aggregation engine: value columns referenced by index
    // (deduped), all aggregates computed in one parallel pass over the batch.
    dstd::Vector<const Series*> values;
    auto specs = lower_group_aggs_with(
        aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
            const dstd::Result<std::int64_t> vi =
                require_index(b, name, "group_by");
            if (!vi) return vi.error();
            values.push_back(&b.columns[static_cast<std::size_t>(*vi)]);
            return static_cast<std::int32_t>(values.size() - 1);
        });
    if (!specs) return specs.error();
    // A row count alone has no column to read the rows from.
    if (key_cols.empty()) {
        AggComputed whole;
        whole.rows = b.num_rows();
        return group_agg_computed(key_cols, values, std::move(*specs), keys,
                                  whole);
    }
    return in_memory
               ? group_agg_in_memory(key_cols, values, std::move(*specs), keys)
               : group_agg(key_cols, values, std::move(*specs), keys);
}

dstd::Result<DataFrame> group_by(const DataFrame& b, dstd::StringView key,
                                 dstd::Span<const GroupAgg> aggs) {
    const dstd::String name(key);
    return group_by(b, dstd::Span<const dstd::String>(&name, 1), aggs);
}

namespace {

using dftracer::utils::dstd::hash::splitmix64;

std::uint64_t read_f64_bits(const Series& c, std::int64_t i) {
    if (c.type() == TypeId::Float32)
        return std::bit_cast<std::uint32_t>(c.data<float>()[i]);
    return std::bit_cast<std::uint64_t>(c.data<double>()[i]);
}

// A stable hash of one cell, so the same value hashes identically on every
// node.
// A null hashes the same whatever value sits under it, so nulls go together.
std::uint64_t hash_cell(const Series& c, std::int64_t i) {
    if (c.is_null(i)) return 0;
    switch (c.type()) {
        case TypeId::String:
        case TypeId::LargeString:
        case TypeId::Binary:
        case TypeId::LargeBinary:
            return dstd::hash::xxh3_64(c.string_at(i));
        case TypeId::Bool: {
            const std::uint8_t* b = c.data<std::uint8_t>();
            return splitmix64((b[i >> 3] >> (i & 7)) & 1);
        }
        case TypeId::Float32:
        case TypeId::Float64:
            return splitmix64(static_cast<std::uint64_t>(read_f64_bits(c, i)));
        default:
            return splitmix64(read_u64(c, i));
    }
}

}  // namespace

dstd::Result<Series> partition_id(const DataFrame& b,
                                  dstd::Span<const dstd::String> keys,
                                  std::int64_t n_parts) {
    if (keys.empty()) return invalid_argument<"partition_id: no keys">();
    if (n_parts < 1) return invalid_argument<"partition_id: n_parts < 1">();
    const std::int64_t n = b.num_rows();

    dstd::Vector<const Series*> key_cols;
    dstd::Vector<Series> joined;
    joined.reserve(keys.size());
    for (const dstd::String& k : keys) {
        const dstd::Result<std::int64_t> ki =
            require_index(b, k, "partition_id");
        if (!ki) return ki.error();
        const Series& c = b.columns[static_cast<std::size_t>(*ki)];
        // The hash reads a number key through its data pointer.
        if ((c.encoding() == Encoding::Chunked && c.type() != TypeId::String) ||
            c.encoding() == Encoding::Selection) {
            joined.push_back(c.materialize());
            key_cols.push_back(&joined.back());
        } else {
            key_cols.push_back(&c);
        }
    }

    // Bucket id per row is independent of every other row, so it fans out
    // through parallel_for; the scatter into per-bucket index lists then runs
    // as one pass per thread over private buckets, merged at the end (rows
    // within a bucket need not keep their original order - only co-location).
    dstd::Vector<std::int32_t> bucket_of(static_cast<std::size_t>(n));
    constexpr std::int64_t GRAIN = 1 << 15;
    auto compute_bucket = [&](std::int64_t b0, std::int64_t e0) {
        for (std::int64_t i = b0; i < e0; ++i) {
            std::uint64_t h =
                dftracer::utils::dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
            for (const Series* c : key_cols)
                h = splitmix64(h ^ hash_cell(*c, i));
            bucket_of[static_cast<std::size_t>(i)] = static_cast<std::int32_t>(
                h % static_cast<std::uint64_t>(n_parts));
        }
    };
    if (parallel_backend_installed() && n > GRAIN) {
        parallel_for(n, GRAIN, compute_bucket);
    } else {
        compute_bucket(0, n);
    }
    return Series::flat(TypeId::Int32, bucket_of.data(), n);
}

dstd::Result<dstd::Vector<DataFrame>> hash_partition(
    const DataFrame& b, dstd::Span<const dstd::String> keys,
    std::int64_t n_parts) {
    dstd::Result<Series> ids = partition_id(b, keys, n_parts);
    if (!ids) return ids.error();
    const std::int64_t n = b.num_rows();
    const std::int32_t* bucket_of = ids->data<std::int32_t>();

    dstd::Vector<dstd::Vector<std::int64_t>> buckets(
        static_cast<std::size_t>(n_parts));
    for (std::int64_t i = 0; i < n; ++i)
        buckets[static_cast<std::size_t>(bucket_of[i])].push_back(i);

    dstd::Vector<DataFrame> parts;
    parts.reserve(static_cast<std::size_t>(n_parts));
    for (auto& idx : buckets) parts.push_back(take(b, idx));
    return parts;
}

namespace {

// One row of a scalar (numeric/bool) column rendered as text, matching
// build_row_frame's own stringification of numbers.
dstd::String scalar_cell_to_string(const Series& s, std::int64_t i) {
    switch (s.type()) {
        case TypeId::Bool:
            return s.data<std::uint8_t>()
                       ? (((s.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1)
                              ? "true"
                              : "false")
                       : "false";
        case TypeId::Int8:
            return dstd::int_text(s.data<std::int8_t>()[i]);
        case TypeId::Int16:
            return dstd::int_text(s.data<std::int16_t>()[i]);
        case TypeId::Int32:
            return dstd::int_text(s.data<std::int32_t>()[i]);
        case TypeId::Int64:
            return dstd::int_text(s.data<std::int64_t>()[i]);
        case TypeId::Uint8:
            return dstd::int_text(s.data<std::uint8_t>()[i]);
        case TypeId::Uint16:
            return dstd::int_text(s.data<std::uint16_t>()[i]);
        case TypeId::Uint32:
            return dstd::int_text(s.data<std::uint32_t>()[i]);
        case TypeId::Uint64:
            return dstd::int_text(s.data<std::uint64_t>()[i]);
        case TypeId::Float32:
            return dftracer::utils::dstd::float_text(s.data<float>()[i]);
        case TypeId::Float64:
            return dftracer::utils::dstd::double_text(s.data<double>()[i]);
        case TypeId::String:
        case TypeId::Binary:
            return dstd::String(s.string_at(i));
        case TypeId::Float16:
            return dstd::fixed_text(
                static_cast<double>(half_to_float(s.data<std::uint16_t>()[i])));
        case TypeId::Date32:
        case TypeId::Time32:
            return dstd::int_text(s.data<std::int32_t>()[i]);
        case TypeId::Date64:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
            return dstd::int_text(s.data<std::int64_t>()[i]);
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Struct:
        case TypeId::Map:
        case TypeId::Decimal128:
        case TypeId::Decimal256:
        case TypeId::FixedSizeBinary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            return {};
        case TypeId::Unknown:
            break;  // schema-only marker, never a real Series' type
    }
    return {};
}

// A String column of `n` rows. `fill(i, cell)` writes row `i` into `cell` and
// returns false for a null row.
template <class Fill>
Series build_string_series(std::int64_t n, Fill&& fill) {
    dstd::Vector<dstd::String> owned(static_cast<std::size_t>(n));
    dstd::Vector<dstd::StringView> vals(static_cast<std::size_t>(n));
    dstd::Vector<std::uint8_t> vbits(static_cast<std::size_t>((n + 7) / 8), 0);
    bool any_null = false;
    for (std::int64_t i = 0; i < n; ++i) {
        dstd::String& cell = owned[static_cast<std::size_t>(i)];
        if (!fill(i, cell)) {
            any_null = true;
            continue;
        }
        vals[static_cast<std::size_t>(i)] = cell;
        vbits[static_cast<std::size_t>(i >> 3)] |=
            static_cast<std::uint8_t>(1u << (i & 7));
    }
    return Series::strings(dstd::Span<const dstd::StringView>(vals),
                           any_null ? vbits.data() : nullptr);
}

// Render a scalar/bool column as a String column, preserving per-row validity.
// Diagonal concat uses this where a column's type varies across parts and one
// part is String: dftu_series_cast has no numeric->String path, so the numeric
// parts are stringified here (numbers as text) to unify the column on String.
Series to_string_series(const Series& s) {
    // The cells are read through the data pointer of a FLAT column.
    const Series flat = s.encoding() == Encoding::Flat
                            ? s.share()
                            : Series{dftu_series_materialize(s.handle())};
    return build_string_series(flat.length(),
                               [&](std::int64_t i, dstd::String& cell) {
                                   if (flat.is_null(i)) return false;
                                   cell = scalar_cell_to_string(flat, i);
                                   return true;
                               });
}

}  // namespace

Series large_strings(dstd::Span<const dstd::StringView> values) {
    std::size_t bytes = 0;
    for (const dstd::StringView& v : values) bytes += v.size();
    auto* out = new dftu_series();
    out->type = TypeId::LargeString;
    out->encoding = Encoding::Flat;
    out->length = static_cast<std::int64_t>(values.size());
    out->offsets = new_buffer((values.size() + 1) * sizeof(std::int64_t));
    auto* off = reinterpret_cast<std::int64_t*>(writable(out->offsets));
    off[0] = 0;
    if (bytes != 0) out->data = new_buffer(bytes);
    char* at =
        bytes != 0 ? reinterpret_cast<char*>(writable(out->data)) : nullptr;
    std::int64_t end = 0;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (!values[i].empty())
            std::memcpy(at + end, values[i].data(), values[i].size());
        end += static_cast<std::int64_t>(values[i].size());
        off[i + 1] = end;
    }
    return Series{out};
}

Series to_json_series(const Series& s) {
    if (s.is_json()) return s.share();
    if (is_text(s.type())) {
        const std::size_t bytes = json_text_bytes(s);
        Series::check_string_bytes(bytes);
        return json_text(s, new_buffer(bytes),
                         new_buffer(offset_bytes(s.length())));
    }
    const Series flat = s.encoding() == Encoding::Flat
                            ? s.share()
                            : Series{dftu_series_materialize(s.handle())};
    const TypeId t = flat.type();
    const std::int64_t n = flat.length();
    const bool scalar = t == TypeId::Bool ||
                        (t >= TypeId::Int8 && t <= TypeId::Float64) ||
                        t == TypeId::Float16;
    if (!scalar) return Series::nulls(TypeId::String, n).as_json();
    return build_string_series(
               n,
               [&](std::int64_t i, dstd::String& cell) {
                   if (flat.is_null(i)) return false;
                   const bool real =
                       t == TypeId::Float64 || t == TypeId::Float32;
                   // NaN and infinities have no JSON form.
                   if (real && !std::isfinite(t == TypeId::Float64
                                                  ? flat.data<double>()[i]
                                                  : static_cast<double>(
                                                        flat.data<float>()[i])))
                       return false;
                   cell = scalar_cell_to_string(flat, i);
                   return true;
               })
        .as_json();
}

namespace {

struct DiagonalSchema {
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<TypeId> types;
    dstd::Vector<bool> json;
};

// A column with no values in a part does not decide its type, but a wide one
// keeps text or binary wide.
dstd::Result<DiagonalSchema> diagonal_schema(
    dstd::Span<const DataFrame* const> parts) {
    dstd::Vector<ColumnKind> kinds;
    dstd::Vector<char> valued;
    DiagonalSchema out;
    dstd::HashMap<dstd::SharedString, std::size_t> idx;
    for (const DataFrame* p : parts)
        for (std::size_t c = 0; c < p->names.size(); ++c) {
            const dstd::SharedString& nm = p->names[c];
            const Series& col = p->columns[c];
            const ColumnKind t{col.type(), col.is_json()};
            const bool has_values =
                col.length() == 0 || col.null_count() < col.length();
            auto it = idx.find(nm);
            if (it == idx.end()) {
                idx.emplace(nm, out.names.size());
                out.names.push_back(nm);
                kinds.push_back(t);
                valued.push_back(has_values);
            } else if (!valued[it->second]) {
                kinds[it->second] = t;
                valued[it->second] = has_values;
            } else if (has_values) {
                const dstd::Result<ColumnKind> promoted =
                    promote_type(kinds[it->second], t, dstd::String{nm.view()});
                if (!promoted) return promoted.error();
                kinds[it->second] = *promoted;
            }
        }
    for (const DataFrame* p : parts)
        for (std::size_t c = 0; c < p->names.size(); ++c) {
            const Series& col = p->columns[c];
            ColumnKind& k = kinds[idx.find(p->names[c])->second];
            k = wide_type_of(k, {col.type(), col.is_json()}).value_or(k);
        }
    for (const ColumnKind& k : kinds) {
        out.types.push_back(k.type);
        out.json.push_back(k.json);
    }
    return out;
}

dstd::Result<dstd::Vector<Series>> diagonal_parts(
    dstd::Span<const DataFrame* const> parts, dstd::StringView name,
    TypeId target, bool json,
    const dstd::Vector<std::int64_t>* rows = nullptr) {
    dstd::Vector<Series> owned;
    owned.reserve(parts.size());
    // A part that has the column with the target type gives the null rows of
    // the others their type parameters and child types.
    const Series* like = nullptr;
    for (const DataFrame* p : parts)
        for (std::size_t j = 0; j < p->names.size() && !like; ++j)
            if (p->names[j] == name && p->columns[j].type() == target)
                like = &p->columns[j];
    for (std::size_t pi = 0; pi < parts.size(); ++pi) {
        const DataFrame* p = parts[pi];
        std::int64_t at = -1;
        for (std::size_t j = 0; j < p->names.size(); ++j)
            if (p->names[j] == name) {
                at = static_cast<std::int64_t>(j);
                break;
            }
        if (at < 0) {
            const std::int64_t n = rows ? (*rows)[pi] : p->num_rows();
            Series nulls = like && !json ? null_column_like(*like, n)
                                         : Series::nulls(target, n);
            owned.push_back(json ? nulls.as_json() : std::move(nulls));
        } else {
            const Series& src = p->columns[static_cast<std::size_t>(at)];
            if (src.length() > 0 && src.null_count() == src.length() &&
                src.type() != target) {
                Series nulls = like && !json
                                   ? null_column_like(*like, src.length())
                                   : Series::nulls(target, src.length());
                owned.push_back(json ? nulls.as_json() : std::move(nulls));
            } else if (json) {
                dstd::Result<Series> part = json_part(src);
                if (!part) return part.error();
                owned.push_back(std::move(*part));
            } else if (src.type() == target ||
                       wide_type_of({src.type(), src.is_json()},
                                    {target, false}))
                owned.push_back(src.share());
            else if (target == TypeId::String)
                owned.push_back(to_string_series(src));
            else
                owned.push_back(src.cast(target));
        }
    }
    return owned;
}

dstd::Result<Series> concat_owned(dstd::Span<const Series> owned,
                                  bool child = false) {
    dstd::Vector<const Series*> cols;
    cols.reserve(owned.size());
    for (const Series& s : owned) cols.push_back(&s);
    return concat_parts(cols, child);
}

}  // namespace

// Struct parts join by field name, in first-seen order, or by position when
// they share one list of names that repeats a name. A field a part lacks is
// nulls, and a field with different types widens as the diagonal concat does.
dstd::Result<Series> concat_struct_by_name(dstd::Span<const Series> mats) {
    dstd::Vector<DataFrame> frames(mats.size());
    dstd::Vector<const DataFrame*> parts;
    dstd::Vector<std::int64_t> rows;
    std::int64_t total = 0;
    for (std::size_t i = 0; i < mats.size(); ++i) {
        for (std::int64_t f = 0; f < mats[i].num_children(); ++f) {
            frames[i].names.push_back(
                dstd::SharedString{mats[i].field_name(f)});
            frames[i].columns.push_back(mats[i].child(f));
        }
        parts.push_back(&frames[i]);
        rows.push_back(mats[i].length());
        total += mats[i].length();
    }
    const dstd::Vector<dstd::SharedString> names = frames.front().names;
    const dstd::HashSet<dstd::SharedString> distinct(names.begin(),
                                                     names.end());
    const bool is_by_position =
        distinct.size() < names.size() &&
        std::all_of(
            frames.begin(), frames.end(),
            [&](const DataFrame& f) { return f.names == names; });
    if (is_by_position)
        for (DataFrame& frame : frames)
            for (std::size_t f = 0; f < names.size(); ++f)
                frame.names[f] = dstd::SharedString{dstd::fmt<"{}">(f)};
    dstd::Result<DiagonalSchema> found = diagonal_schema(parts);
    if (!found) return found.error();
    DiagonalSchema schema = std::move(*found);
    dstd::Vector<Series> fields;
    for (std::size_t c = 0; c < schema.names.size(); ++c) {
        auto owned = diagonal_parts(parts, schema.names[c], schema.types[c],
                                    schema.json[c], &rows);
        if (!owned) return owned.error();
        dstd::Result<Series> field = concat_owned(*owned, true);
        if (can_hide_rows(field, mats)) {
            for (std::size_t i = 0; i < mats.size(); ++i) {
                if (mats[i].null_count() == 0) continue;
                dstd::Vector<std::uint8_t> hidden;
                hidden.reserve(static_cast<std::size_t>(rows[i]));
                for (std::int64_t r = 0; r < rows[i]; ++r)
                    hidden.push_back(mats[i].is_null(r) ? 1 : 0);
                (*owned)[i] = hide_rows((*owned)[i], hidden);
            }
            field = concat_owned(*owned, true);
        }
        if (!field) return field.error();
        fields.push_back(std::move(*field));
    }
    if (is_by_position) schema.names = names;
    return struct_of_length(std::move(schema.names), std::move(fields), total);
}

ConcatHow concat_how_for(dstd::Span<const DataFrame> parts) {
    for (std::size_t i = 1; i < parts.size(); ++i) {
        if (parts[i].names != parts[0].names ||
            parts[i].columns.size() != parts[0].columns.size())
            return ConcatHow::Diagonal;
        for (std::size_t c = 0; c < parts[0].columns.size(); ++c)
            if (parts[i].columns[c].type() != parts[0].columns[c].type())
                return ConcatHow::Diagonal;
    }
    return ConcatHow::Vertical;
}

dstd::Result<ConcatPlan> ConcatPlan::make(
    dstd::Span<const DataFrame* const> parts, ConcatHow how) {
    ConcatPlan plan(parts);
    if (parts.empty()) return plan;
    if (parts.size() == 1) {
        plan.names_ = parts.front()->names;
        return plan;
    }
    if (how == ConcatHow::Diagonal) {
        plan.diagonal_ = true;
        dstd::Result<DiagonalSchema> schema = diagonal_schema(parts);
        if (!schema) return schema.error();
        plan.names_ = std::move(schema->names);
        plan.types_ = std::move(schema->types);
        plan.json_ = std::move(schema->json);
        return plan;
    }
    plan.names_ = parts.front()->names;
    for (const DataFrame* p : parts)
        if (p->names != plan.names_)
            return invalid_argument<"concat: batches must share a schema">();
    return plan;
}

dstd::Result<Series> ConcatPlan::column(std::size_t c) const {
    if (parts_.size() == 1) return parts_.front()->columns[c].share();
    if (!diagonal_) {
        dstd::Vector<const Series*> cols;
        cols.reserve(parts_.size());
        for (const DataFrame* p : parts_) cols.push_back(&p->columns[c]);
        return concat_columns(cols);
    }
    const auto owned = chunks(c);
    if (!owned) return owned.error();
    return concat_owned(*owned);
}

dstd::Result<dstd::Vector<Series>> ConcatPlan::chunks(std::size_t c) const {
    if (diagonal_)
        return diagonal_parts(parts_, names_[c], types_[c], json_[c]);
    dstd::Vector<Series> out;
    out.reserve(parts_.size());
    for (const DataFrame* p : parts_) out.push_back(p->columns[c].share());
    return out;
}

static dstd::Result<DataFrame> concat_raw(
    dstd::Span<const DataFrame* const> parts, ConcatHow how) {
    DataFrame out;
    if (parts.empty()) return out;
    const dstd::Result<ConcatPlan> plan = ConcatPlan::make(parts, how);
    if (!plan) return plan.error();
    out.names = plan->names();
    out.columns.reserve(out.names.size());
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        dstd::Result<Series> column = plan->column(c);
        if (!column) return column.error();
        out.columns.push_back(std::move(*column));
    }
    return out;
}

namespace {

// A FLAT copy of every column (sharing already-FLAT ones), so cell accessors
// below can read the value buffers directly.
dstd::Vector<Series> materialized_columns(const DataFrame& b) {
    dstd::Vector<Series> cols;
    cols.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        if (c.encoding() == Encoding::Flat)
            cols.push_back(c.share());
        else
            cols.emplace_back(dftu_series_materialize(c.handle()));
    }
    return cols;
}

// Composite dedupe key per row over `cols` (already FLAT), built in parallel
// (each row's key is independent scalar string work). A column with no per-row
// key is an error, noted once by the first chunk that meets it.
dstd::Result<dstd::Vector<dstd::String>> row_keys(dstd::Span<const Series> cols,
                                                  std::int64_t n) {
    constexpr int NONE = -1;
    std::atomic<int> refused{NONE};
    dstd::Vector<dstd::String> keys(static_cast<std::size_t>(n));
    parallel_for(n, std::int64_t{1} << 13, [&](std::int64_t b, std::int64_t e) {
        TypeId bad = TypeId::Unknown;
        for (std::int64_t i = b; i < e; ++i)
            if (!try_row_key(cols, i, keys[static_cast<std::size_t>(i)], bad)) {
                int expected = NONE;
                refused.compare_exchange_strong(expected,
                                                static_cast<int>(bad));
                return;
            }
    });
    if (refused.load() != NONE)
        return cell_key_error(static_cast<TypeId>(refused.load()));
    return keys;
}

dstd::Result<Series> row_mask(const DataFrame& b, bool want_unique) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<Series> cols = materialized_columns(b);
    dstd::Result<dstd::Vector<dstd::String>> found = row_keys(cols, n);
    if (!found) return found.error();
    dstd::Vector<dstd::String> keys = std::move(*found);
    dstd::Vector<std::int64_t> counts = radix_key_counts(keys, n);
    const std::int64_t nbytes = (n + 7) / 8;
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>(nbytes), 0);
    parallel_for(
        nbytes, std::int64_t{1} << 10, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t byte = bb; byte < be; ++byte) {
                const std::int64_t base = byte * 8;
                const std::int64_t lim = std::min(base + 8, n);
                std::uint8_t v = 0;
                for (std::int64_t i = base; i < lim; ++i) {
                    bool unique = counts[static_cast<std::size_t>(i)] == 1;
                    if (want_unique == unique)
                        v |= static_cast<std::uint8_t>(1u << (i - base));
                }
                bits[static_cast<std::size_t>(byte)] = v;
            }
        });
    return Series{dftu_series_new_flat(static_cast<dftu_dtype>(TypeId::Bool),
                                       bits.data(), n, nullptr)};
}

}  // namespace

static DataFrame drop_nulls_raw(const DataFrame& b) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<std::int64_t> idx;
    for (std::int64_t i = 0; i < n; ++i) {
        bool keep = true;
        for (const Series& c : b.columns)
            if (c.is_null(i)) {
                keep = false;
                break;
            }
        if (keep) idx.push_back(i);
    }
    return take(b, idx);
}

// `b` with each column replaced by `fill(column)`, or shared when `fill`
// leaves it invalid.
template <class Fill>
static DataFrame fill_columns(const DataFrame& b, Fill fill) {
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        Series f = fill(c);
        out.columns.push_back(f.valid() ? std::move(f) : c.share());
    }
    return out;
}

static DataFrame fill_null_raw(const DataFrame& b, dftu_scalar value) {
    return fill_columns(b, [&](const Series& c) { return c.fillna(value); });
}

static bool is_float_column(const Series& c) {
    return c.type() == TypeId::Float32 || c.type() == TypeId::Float64;
}

static dstd::Result<DataFrame> drop_nans_raw(const DataFrame& b) {
    Series keep;
    for (const Series& c : b.columns) {
        if (!is_float_column(c)) continue;
        std::int64_t nans = 0;
        Series ok = keep_non_nan(c, &nans);
        if (nans < 0)
            return invalid_argument<
                "drop_nans: a float column cannot be read">();
        if (nans == 0) continue;
        keep = keep.valid() ? keep.logical_and(ok) : std::move(ok);
    }
    return keep.valid() ? b.filter(keep) : b.share();
}

static DataFrame fill_nan_raw(const DataFrame& b, dftu_scalar value) {
    return fill_columns(b, [&](const Series& c) { return c.fill_nan(value); });
}

// The first row of each distinct key on `subset` (every column when empty),
// ascending.
// The first row of each distinct key of a few flat null-free Int64 or Int32
// columns whose value ranges multiply to a small table, ascending: each of a
// fixed count of row chunks marks the first row of each key it meets, and the
// chunks merge in row order. Nullopt for any other shape.
static dstd::Optional<dstd::Vector<std::int64_t>> dense_first_rows(
    dstd::Span<const Series* const> cols, std::int64_t n) {
    constexpr std::size_t MAX_KEYS = 4;
    constexpr std::int64_t MAX_CELLS = std::int64_t{1} << 14;
    constexpr std::int64_t MAX_CHUNKS = 64;
    constexpr std::int64_t MIN_CHUNK_ROWS = std::int64_t{1} << 16;
    if (cols.empty() || cols.size() > MAX_KEYS || n < MIN_CHUNK_ROWS)
        return dstd::nullopt;
    struct Key {
        const std::int64_t* i64 = nullptr;
        const std::int32_t* i32 = nullptr;
        std::int64_t lo = 0, stride = 1;
    };
    struct Range {
        std::int64_t lo, hi;
    };
    dstd::Vector<Key> keys(cols.size());
    std::int64_t cells = 1;
    for (std::size_t k = 0; k < cols.size(); ++k) {
        const Series& c = *cols[k];
        if (c.encoding() != Encoding::Flat || c.null_count() != 0 ||
            !c.handle()->data.block())
            return dstd::nullopt;
        if (c.type() == TypeId::Int64)
            keys[k].i64 = c.data<std::int64_t>();
        else if (c.type() == TypeId::Int32)
            keys[k].i32 = c.data<std::int32_t>();
        else
            return dstd::nullopt;
        const Key& key = keys[k];
        const Range r = parallel_reduce<Range>(
            n, std::int64_t{1} << 16, Range{INT64_MAX, INT64_MIN},
            [&](std::int64_t b, std::int64_t e) {
                Range out{INT64_MAX, INT64_MIN};
                for (std::int64_t i = b; i < e; ++i) {
                    const std::int64_t x = key.i64 ? key.i64[i] : key.i32[i];
                    out.lo = x < out.lo ? x : out.lo;
                    out.hi = x > out.hi ? x : out.hi;
                }
                return out;
            },
            [](const Range& l, const Range& r2) {
                return Range{l.lo < r2.lo ? l.lo : r2.lo,
                             l.hi > r2.hi ? l.hi : r2.hi};
            });
        // hi >= lo, so the unsigned difference is the exact span.
        const std::uint64_t span =
            static_cast<std::uint64_t>(r.hi) - static_cast<std::uint64_t>(r.lo);
        if (span >= static_cast<std::uint64_t>(MAX_CELLS)) return dstd::nullopt;
        keys[k].lo = r.lo;
        keys[k].stride = cells;
        cells *= static_cast<std::int64_t>(span) + 1;
        if (cells > MAX_CELLS) return dstd::nullopt;
    }
    const std::int64_t chunks =
        std::min(MAX_CHUNKS, (n + MIN_CHUNK_ROWS - 1) / MIN_CHUNK_ROWS);
    const std::int64_t per = (n + chunks - 1) / chunks;
    dstd::Vector<std::int64_t> first(static_cast<std::size_t>(chunks * cells),
                                     INT64_MAX);
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            std::int64_t* row = first.data() + c * cells;
            const std::int64_t end = std::min(n, (c + 1) * per);
            for (std::int64_t i = c * per; i < end; ++i) {
                std::int64_t code = 0;
                for (const Key& key : keys)
                    code += ((key.i64 ? key.i64[i] : key.i32[i]) - key.lo) *
                            key.stride;
                if (row[code] == INT64_MAX) row[code] = i;
            }
        }
    });
    dstd::Vector<std::int64_t> out;
    for (std::int64_t code = 0; code < cells; ++code)
        for (std::int64_t c = 0; c < chunks; ++c)
            if (const std::int64_t at =
                    first[static_cast<std::size_t>(c * cells + code)];
                at != INT64_MAX) {
                out.push_back(at);
                break;
            }
    std::sort(out.begin(), out.end());
    return out;
}

static dstd::Result<dstd::Vector<std::int64_t>> unique_positions(
    const DataFrame& b, dstd::Span<const dstd::String> subset) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<const Series*> cols;
    if (subset.empty()) {
        for (const Series& c : b.columns) cols.push_back(&c);
    } else {
        for (const dstd::String& s : subset) {
            const dstd::Result<std::int64_t> k = require_index(b, s, "unique");
            if (!k) return k.error();
            cols.push_back(&b.columns[static_cast<std::size_t>(*k)]);
        }
    }
    dstd::Vector<std::int64_t> idx;
    if (n > 0 && cols.empty()) idx.push_back(0);
    for (const Series* col : cols)
        if (value_domain(col->type()) == ValueDomain::None)
            return cell_key_error(col->type());
    // Row numbers past int32 take the column-by-column ids.
    if (n > std::numeric_limits<std::int32_t>::max()) {
        IdVector comb;
        for (std::size_t c = 0; c < cols.size(); ++c)
            if (add_value_ids_column(*cols[c]->handle(), c, n, comb, idx))
                break;
        return idx;
    }
    if (dstd::Optional<dstd::Vector<std::int64_t>> few =
            dense_first_rows(cols, n))
        return std::move(*few);
    if (n > 0 && !cols.empty()) {
        dstd::Vector<const dftu_series*> handles;
        for (const Series* col : cols) handles.push_back(col->handle());
        IdVector gid;
        std::size_t groups = 0;
        key_group_ids(handles, n, gid, groups, &idx);
        if (idx.empty()) idx = first_rows_of_ids(gid, groups);
    }
    return idx;
}

static dstd::Result<DataFrame> unique_raw(
    const DataFrame& b, dstd::Span<const dstd::String> subset) {
    dstd::Result<dstd::Vector<std::int64_t>> idx = unique_positions(b, subset);
    if (!idx) return idx.error();
    return take(b, *idx);
}

dstd::Result<Series> unique_rows(const DataFrame& b,
                                 dstd::Span<const dstd::String> subset) {
    dstd::Result<dstd::Vector<std::int64_t>> idx = unique_positions(b, subset);
    if (!idx) return idx.error();
    return Series::flat_i64(idx->data(),
                            static_cast<std::int64_t>(idx->size()));
}

namespace {

// Parallel stable sort of `order` by `less`: chunks are stable_sort'd in
// parallel, then merged bottom-up (std::merge is itself stable), so the
// overall result matches a single std::stable_sort over the whole range.
// Falls back to one std::stable_sort when no backend is installed or `n` is
// small.
template <class Less>
void parallel_stable_sort_indices(dstd::Vector<std::int64_t>& order,
                                  Less less) {
    const std::int64_t n = static_cast<std::int64_t>(order.size());
    constexpr std::int64_t RUN = 1 << 16;
    if (!parallel_backend_installed() || n <= RUN) {
        dstd::stable_sort(order.begin(), order.end(), less);
        return;
    }
    const std::int64_t nruns = (n + RUN - 1) / RUN;
    parallel_for(nruns, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            const std::int64_t lo = c * RUN;
            const std::int64_t hi = std::min(n, lo + RUN);
            dstd::stable_sort(order.begin() + lo, order.begin() + hi, less);
        }
    });
    dstd::Vector<std::int64_t> scratch(static_cast<std::size_t>(n));
    std::int64_t* src = order.data();
    std::int64_t* dst = scratch.data();
    for (std::int64_t width = RUN; width < n; width *= 2) {
        const std::int64_t step = width * 2;
        const std::int64_t npairs = (n + step - 1) / step;
        parallel_for(npairs, 1, [&](std::int64_t p0, std::int64_t p1) {
            for (std::int64_t p = p0; p < p1; ++p) {
                const std::int64_t lo = p * step;
                const std::int64_t mid = std::min(n, lo + width);
                const std::int64_t hi = std::min(n, lo + step);
                std::merge(src + lo, src + mid, src + mid, src + hi, dst + lo,
                           less);
            }
        });
        std::swap(src, dst);
    }
    if (src != order.data()) std::copy(src, src + n, order.data());
}

bool permutation_order(const Series& c, bool descending, std::int64_t n,
                       dstd::Vector<std::int64_t>& order) {
    if (!c.is_flat() || c.null_count() != 0) return false;
    bool sign = false;
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            sign = true;
            break;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            break;
        default:
            return false;
    }
    dstd::Vector<bool> seen(static_cast<std::size_t>(n), false);
    for (std::int64_t i = 0; i < n; ++i) {
        std::uint64_t v;
        if (sign) {
            const std::int64_t x = read_i64(c, i);
            if (x < 0) return false;
            v = static_cast<std::uint64_t>(x);
        } else {
            v = read_u64(c, i);
        }
        if (v >= static_cast<std::uint64_t>(n) || seen[v]) return false;
        seen[v] = true;
    }
    for (std::int64_t i = 0; i < n; ++i) {
        const auto v =
            static_cast<std::int64_t>(sign ? read_i64(c, i) : read_u64(c, i));
        order[static_cast<std::size_t>(descending ? n - 1 - v : v)] = i;
    }
    return true;
}

template <class F>
bool with_int_data(const Series& c, F&& f) {
    if (!c.is_flat()) return false;
    switch (c.type()) {
        case TypeId::Int8:
            return f(c.data<std::int8_t>());
        case TypeId::Int16:
            return f(c.data<std::int16_t>());
        case TypeId::Int32:
            return f(c.data<std::int32_t>());
        case TypeId::Int64:
            return f(c.data<std::int64_t>());
        case TypeId::Uint8:
            return f(c.data<std::uint8_t>());
        case TypeId::Uint16:
            return f(c.data<std::uint16_t>());
        case TypeId::Uint32:
            return f(c.data<std::uint32_t>());
        case TypeId::Uint64:
            return f(c.data<std::uint64_t>());
        default:
            return false;
    }
}

// The ranks of a text sort key, computed once by the caller: `ranks` null
// when none were computed, and `tried` with null `ranks` when the key has too
// many distinct values to rank.
struct KeyRanks {
    const dstd::Vector<std::int32_t>* ranks = nullptr;
    bool tried = false;
};

// The row order of a multi-key sort of integer keys whose value ranges fit
// together in 64 bits: each key becomes its offset from the end it sorts from
// (a null one step past the end it goes to), the offsets pack first key
// highest, and one stable argsort of the packed codes is the order.
bool packed_order(dstd::Span<const Series* const> keys,
                  dstd::Span<const std::uint8_t> desc,
                  dstd::Span<const std::uint8_t> nulls_last, std::int64_t n,
                  dstd::Vector<std::int64_t>& order,
                  dstd::Span<const KeyRanks> text) {
    if (keys.size() < 2 || n == 0) return false;
    dstd::Vector<std::uint64_t> codes(static_cast<std::size_t>(n), 0);
    unsigned used = 0;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        const Series& c = *keys[k];
        const KeyRanks* ranked =
            k < text.size() && text[k].ranks ? &text[k] : nullptr;
        const bool has_nulls = c.null_count() > 0;
        const bool down = desc[k] != 0;
        const bool null_high = nulls_last[k] != 0;
        // A text key packs its ranks, a null rank being negative.
        auto is_null = [&](std::int64_t i) {
            return ranked ? (*ranked->ranks)[static_cast<std::size_t>(i)] < 0
                          : c.is_null(i);
        };
        auto pack = [&](const auto* p) {
            using T = std::remove_cv_t<std::remove_pointer_t<decltype(p)>>;
            bool any = false;
            T lo{};
            T hi{};
            for (std::int64_t i = 0; i < n; ++i) {
                if (has_nulls && is_null(i)) continue;
                if (!any || p[i] < lo) lo = p[i];
                if (!any || p[i] > hi) hi = p[i];
                any = true;
            }
            const std::uint64_t span =
                static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo);
            if (has_nulls && span == std::numeric_limits<std::uint64_t>::max())
                return false;
            const std::uint64_t top = span + (has_nulls ? 1 : 0);
            const unsigned width = static_cast<unsigned>(std::bit_width(top));
            if (used + width > 64) return false;
            used += width;
            const std::uint64_t shift_values = has_nulls && !null_high ? 1 : 0;
            const std::uint64_t null_code = null_high ? top : 0;
            for (std::int64_t i = 0; i < n; ++i) {
                std::uint64_t code;
                if (has_nulls && is_null(i)) {
                    code = null_code;
                } else {
                    const auto v = static_cast<std::uint64_t>(p[i]);
                    code = (down ? static_cast<std::uint64_t>(hi) - v
                                 : v - static_cast<std::uint64_t>(lo)) +
                           shift_values;
                }
                std::uint64_t& out = codes[static_cast<std::size_t>(i)];
                out = width == 64 ? code : (out << width) | code;
            }
            return true;
        };
        const bool ok =
            ranked ? pack(ranked->ranks->data()) : with_int_data(c, pack);
        if (!ok) return false;
    }
    const Series packed = Series::flat(TypeId::Uint64, codes.data(), n);
    const Series perm = packed.argsort(false, true);
    const std::int64_t* p = perm.data<std::int64_t>();
    std::copy(p, p + n, order.begin());
    return true;
}

// The row order of a multi-key sort as one stable argsort per key, last key
// first: each pass sorts the key as the previous passes left it, so ties keep
// the order the later keys gave. A pass uses the single-key argsort, which is
// the radix/SIMD kernel for numbers. Integer, Bool and dictionary-ranked text
// keys qualify, floats too (NaN is one value above infinity and -0.0 equals
// +0.0); false means a key does not, and `order` is then unusable.
bool radix_order(dstd::Span<const Series* const> keys,
                 dstd::Span<const std::uint8_t> desc,
                 dstd::Span<const std::uint8_t> nulls_last, std::int64_t n,
                 dstd::Vector<std::int64_t>& order,
                 dstd::Span<const KeyRanks> text) {
    for (std::size_t i = 0; i < keys.size(); ++i)
        if (i < text.size() && text[i].tried && !text[i].ranks) return false;
    if (packed_order(keys, desc, nulls_last, n, order, text)) return true;
    dstd::Vector<Series> passes(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        const Series& c = *keys[i];
        if (is_string_column(*c.handle())) {
            dstd::Vector<std::int32_t> ranks;
            std::int32_t nranks = 0;
            if (i < text.size() && text[i].ranks)
                ranks = *text[i].ranks;
            else if (!string_ranks(c.handle(), ranks, nranks))
                return false;
            // A descending pass negates the rank, so the extreme that ends
            // last ascending ends first descending.
            const bool high = (nulls_last[i] != 0) != (desc[i] != 0);
            const std::int32_t null_rank =
                high ? std::numeric_limits<std::int32_t>::max()
                     : std::numeric_limits<std::int32_t>::min();
            for (std::int32_t& r : ranks)
                if (r < 0) r = null_rank;
            passes[i] = Series::flat(TypeId::Int32, ranks.data(), n);
            continue;
        }
        switch (physical_type(c.type())) {
            case TypeId::Bool:
            case TypeId::Int8:
            case TypeId::Int16:
            case TypeId::Int32:
            case TypeId::Int64:
            case TypeId::Uint8:
            case TypeId::Uint16:
            case TypeId::Uint32:
            case TypeId::Uint64:
            case TypeId::Float32:
            case TypeId::Float64:
                break;
            default:
                return false;
        }
        passes[i] = c.share();
    }
    std::iota(order.begin(), order.end(), std::int64_t{0});
    dstd::Vector<std::int64_t> next(order.size());
    for (std::size_t i = keys.size(); i-- > 0;) {
        const Series gathered = passes[i].take(order);
        const Series perm = gathered.argsort(desc[i] != 0, nulls_last[i] != 0);
        const std::int64_t* p = perm.data<std::int64_t>();
        for (std::int64_t j = 0; j < n; ++j)
            next[static_cast<std::size_t>(j)] =
                order[static_cast<std::size_t>(p[j])];
        order.swap(next);
    }
    return true;
}

}  // namespace

static dstd::Result<DataFrame> sort_by_multi_raw(
    const DataFrame& b, dstd::Span<const dstd::String> names,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last) {
    if (descending.size() > 1 && descending.size() != names.size())
        return invalid_argument<
            "sort_by_multi: descending must be empty, have size 1 or match "
            "names.size()">();
    if (nulls_last.size() > 1 && nulls_last.size() != names.size())
        return invalid_argument<
            "sort_by_multi: nulls_last must be empty, have size 1 or match "
            "names.size()">();
    dstd::Vector<const Series*> keys;
    keys.reserve(names.size());
    for (const auto& name : names) {
        auto k = require_index(b, name, "sort_by_multi");
        if (!k) return k.error();
        keys.push_back(&b.columns[static_cast<std::size_t>(*k)]);
    }
    if (const auto budget = sort_spill_budget(b, names.size()))
        if (std::all_of(keys.begin(), keys.end(), [](const Series* k) {
                return is_orderable_type(k->type());
            }))
            return spill_sort(
                b, keys,
                dstd::Vector<bool>(descending.begin(), descending.end()),
                dstd::Vector<bool>(nulls_last.begin(), nulls_last.end()),
                budget);
    return sort_in_memory(b, std::move(keys), descending, nulls_last);
}

dstd::Result<DataFrame> sort_in_memory(
    const DataFrame& b, dstd::Vector<const Series*> keys,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last) {
    const auto name = [&](std::size_t i) {
        return b.names[static_cast<std::size_t>(keys[i] - b.columns.data())]
            .view();
    };
    for (std::size_t i = 0; i < keys.size(); ++i)
        if (!is_orderable_type(keys[i]->type()))
            return invalid_argument<
                "sort_by_multi: column '{}' has type '{}' with no per-row "
                "order">(name(i), type_name(keys[i]->type()));
    // An empty span is every key ascending, nulls last; one flag broadcasts.
    const auto desc_of = [&](std::size_t i) {
        return descending.empty()       ? false
               : descending.size() == 1 ? descending[0] != 0
                                        : descending[i] != 0;
    };
    const auto last_of = [&](std::size_t i) {
        return nulls_last.empty()       ? true
               : nulls_last.size() == 1 ? nulls_last[0] != 0
                                        : nulls_last[i] != 0;
    };
    dstd::Vector<Series> joined;
    joined.reserve(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        const Series& key = *keys[i];
        if (key.encoding() == Encoding::Chunked) {
            dstd::Result<Series> one = join_chunks(key);
            if (!one) return one.error();
            joined.push_back(std::move(*one));
            keys[i] = &joined.back();
        } else if (key.encoding() != Encoding::Flat &&
                   !is_string_column(*key.handle())) {
            // The row compare below reads a number key's data pointer.
            Series flat = key.materialize();
            if (!flat.valid())
                return invalid_argument<
                    "sort_by_multi: cannot read key column '{}'">(name(i));
            joined.push_back(std::move(flat));
            keys[i] = &joined.back();
        }
    }
    const std::int64_t n = b.num_rows();
    dstd::Vector<std::int64_t> order(static_cast<std::size_t>(n));
    if (keys.size() == 1 && permutation_order(*keys[0], desc_of(0), n, order))
        return take(b, order);
    struct KeyRead {
        const dftu_series* h;
        bool desc;
        bool nulls_last;
        bool text;
        dstd::Vector<std::int32_t> ranks;
        std::int32_t nranks = 0;
    };
    dstd::Vector<KeyRead> reads(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        KeyRead& kr = reads[i];
        kr.h = keys[i]->handle();
        kr.desc = desc_of(i);
        kr.nulls_last = last_of(i);
        kr.text = is_string_column(*kr.h);
        if (kr.text) string_ranks(kr.h, kr.ranks, kr.nranks);
    }
    if (reads.size() == 1 && !reads[0].ranks.empty()) {
        counting_order(reads[0].ranks, reads[0].nranks, reads[0].desc,
                       order.data(), reads[0].nulls_last);
        return take(b, order);
    }
    {
        dstd::Vector<std::uint8_t> desc(keys.size());
        dstd::Vector<std::uint8_t> last(keys.size());
        for (std::size_t i = 0; i < keys.size(); ++i) {
            desc[i] = reads[i].desc ? 1 : 0;
            last[i] = reads[i].nulls_last ? 1 : 0;
        }
        dstd::Vector<KeyRanks> text(keys.size());
        for (std::size_t i = 0; i < keys.size(); ++i) {
            text[i].tried = reads[i].text;
            if (!reads[i].ranks.empty()) text[i].ranks = &reads[i].ranks;
        }
        if (radix_order(keys, desc, last, n, order, text))
            return take(b, order);
    }
    for (std::int64_t i = 0; i < n; ++i) order[static_cast<std::size_t>(i)] = i;
    parallel_stable_sort_indices(order, [&](std::int64_t a, std::int64_t bb) {
        for (std::size_t i = 0; i < keys.size(); ++i) {
            const KeyRead& kr = reads[i];
            int r;
            if (!kr.ranks.empty()) {
                const std::int32_t ra = kr.ranks[static_cast<std::size_t>(a)];
                const std::int32_t rb = kr.ranks[static_cast<std::size_t>(bb)];
                if (ra < 0 || rb < 0) {
                    if (ra < 0 && rb < 0) continue;
                    return kr.nulls_last ? rb < 0 : ra < 0;
                }
                r = ra < rb ? -1 : (ra > rb ? 1 : 0);
            } else if (kr.text) {
                dstd::StringView x, y;
                const bool va = str_at(kr.h, a, x);
                const bool vb = str_at(kr.h, bb, y);
                if (!va || !vb) {
                    if (!va && !vb) continue;
                    return kr.nulls_last ? va : vb;
                }
                const int c = x.compare(y);
                r = c < 0 ? -1 : (c > 0 ? 1 : 0);
            } else {
                const Series* c = keys[i];
                const bool na = c->is_null(a);
                const bool nb = c->is_null(bb);
                if (na || nb) {
                    if (na && nb) continue;
                    return kr.nulls_last ? !na : na;
                }
                r = compare_rows(*c, a, bb);
            }
            if (kr.desc) r = -r;
            if (r != 0) return r < 0;
        }
        return false;
    });
    return take(b, order);
}

dstd::Result<DataFrame> sort_by_multi(const DataFrame& b,
                                      dstd::Span<const dstd::String> names,
                                      bool descending, bool nulls_last) {
    const std::uint8_t desc = descending ? 1 : 0;
    const std::uint8_t last = nulls_last ? 1 : 0;
    return sort_by_multi(b, names, dstd::Span<const std::uint8_t>(&desc, 1),
                         dstd::Span<const std::uint8_t>(&last, 1));
}

static DataFrame tail_raw(const DataFrame& b, std::int64_t n) {
    const std::int64_t len = b.num_rows();
    n = std::clamp<std::int64_t>(n, 0, len);
    return slice(b, len - n, n);
}

static DataFrame reverse_raw(const DataFrame& b) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        idx[static_cast<std::size_t>(i)] = n - 1 - i;
    return take(b, idx);
}

static DataFrame sample_raw(const DataFrame& b, std::int64_t n,
                            std::uint64_t seed) {
    const std::int64_t len = b.num_rows();
    n = std::clamp<std::int64_t>(n, 0, len);
    dstd::Vector<std::int64_t> order(static_cast<std::size_t>(len));
    for (std::int64_t i = 0; i < len; ++i)
        order[static_cast<std::size_t>(i)] = i;
    auto key = [seed](std::int64_t i) {
        return splitmix64(static_cast<std::uint64_t>(i) + seed);
    };
    if (n < len)
        std::nth_element(
            order.begin(), order.begin() + n, order.end(),
            [&](std::int64_t a, std::int64_t c) { return key(a) < key(c); });
    order.resize(static_cast<std::size_t>(n));
    std::sort(order.begin(), order.end());
    return take(b, order);
}

static DataFrame with_row_index_raw(const DataFrame& b, dstd::StringView name) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<std::int64_t> ids(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i) ids[static_cast<std::size_t>(i)] = i;
    DataFrame out;
    out.names.reserve(b.names.size() + 1);
    out.columns.reserve(b.columns.size() + 1);
    out.names.push_back(dstd::SharedString{name});
    out.columns.push_back(Series::flat_i64(ids.data(), n));
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        out.names.push_back(b.names[i]);
        out.columns.push_back(b.columns[i].share());
    }
    return out;
}

static DataFrame describe_raw(const DataFrame& b) {
    const dstd::Vector<dstd::String> stat_names = {
        "count", "null_count", "mean", "std", "min", "max"};
    DataFrame out;
    out.names.push_back(dstd::SharedString{"statistic"});
    out.columns.push_back(Series::strings(stat_names));
    const std::int64_t n = b.num_rows();
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        const Series& c = b.columns[i];
        if (!is_numeric(c.type())) continue;
        const FieldStat fs = field_stat_reduce(c);
        double vals[6];
        vals[0] = static_cast<double>(fs.n);
        vals[1] = static_cast<double>(n - static_cast<std::int64_t>(fs.n));
        vals[2] = fs.mean();
        vals[3] = fs.stddev();
        vals[4] = fs.n ? fs.min : 0.0;
        vals[5] = fs.n ? fs.max : 0.0;
        out.names.push_back(b.names[i]);
        out.columns.push_back(Series::flat_f64(vals, 6));
    }
    return out;
}

static DataFrame null_count_raw(const DataFrame& b) {
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        std::int64_t nc = c.null_count();
        out.columns.push_back(Series::flat_i64(&nc, 1));
    }
    return out;
}

// The per-column reductions a whole-frame broadcast makes sense for: one
// value column, no `by`, no `param`. Anything else (corr, pct, topk, ...) is
// a group_by with no key and an explicit spec: reduce(b, aggs).
bool reduce_broadcasts(Agg agg) noexcept {
    switch (agg) {
        case Agg::Sum:
        case Agg::Min:
        case Agg::Max:
        case Agg::CountValid:
        case Agg::Mean:
        case Agg::Var:
        case Agg::Std:
        case Agg::Skew:
        case Agg::Kurt:
        case Agg::SkewUnbiased:
        case Agg::KurtUnbiased:
        case Agg::SumSq:
        case Agg::First:
        case Agg::Last:
        case Agg::BitOr:
        case Agg::Prod:
        case Agg::ArgMaxPos:
        case Agg::ArgMinPos:
            return true;
        case Agg::Count:
        case Agg::Pct:
        case Agg::Quantile:
        case Agg::SketchQuantile:
        case Agg::Hist:
        case Agg::ArgMax:
        case Agg::SetUnion:
        case Agg::Busy:
        case Agg::Concurrency:
        case Agg::Utilization:
        case Agg::Active:
        case Agg::ArgMin:
        case Agg::Distinct:
        case Agg::ListSorted:
        case Agg::TopK:
        case Agg::BottomK:
        case Agg::ApproxTopK:
        case Agg::Sample:
        case Agg::Corr:
        case Agg::CovarPop:
        case Agg::CovarSamp:
        case Agg::RegrSlope:
        case Agg::RegrIntercept:
        case Agg::RegrR2:
        case Agg::BitwiseAnd:
        case Agg::BitwiseOr:
        case Agg::BitwiseXor:
        case Agg::Udaf:
            return false;
    }
    return false;
}

namespace {
// The temporal columns a reduction keeps in their own type (agg_output_type):
// min and max of any of them, the sum of a Duration, the mean of a Timestamp
// or a Duration.
bool reduces_temporal(Agg agg, TypeId t) noexcept {
    const bool instant = is_temporal_type(t);
    switch (agg) {
        case Agg::Min:
        case Agg::Max:
            return instant;
        case Agg::Sum:
            return t == TypeId::Duration;
        case Agg::Mean:
            return t == TypeId::Timestamp || t == TypeId::Duration;
        default:
            return false;
    }
}

template <class Name>
dstd::Result<dstd::Vector<GroupAgg>> reduce_specs_of(
    dstd::Span<const Name> names, dstd::Span<const TypeId> types, Agg agg,
    dstd::Span<const dstd::String> keys) {
    if (!reduce_broadcasts(agg))
        return invalid_argument<
            "reduce: '{}' takes a second column or a parameter; give it as a "
            "spec">(to_string(agg));
    const bool any_type =
        agg == Agg::CountValid || agg == Agg::First || agg == Agg::Last;
    dstd::Vector<GroupAgg> out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        const dstd::String name{dstd::StringView{names[i]}};
        if (std::find(keys.begin(), keys.end(), name) != keys.end()) continue;
        if (any_type || types[i] == TypeId::Unknown ||
            is_numeric_dispatchable(types[i]) ||
            reduces_temporal(agg, types[i]))
            out.push_back(GroupAgg{agg, name, name});
    }
    return out;
}
}  // namespace

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::String> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys) {
    return reduce_specs_of<dstd::String>(names, types, agg, keys);
}

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::SharedString> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys) {
    return reduce_specs_of<dstd::SharedString>(names, types, agg, keys);
}

static dstd::Result<DataFrame> reduce_raw(const DataFrame& b,
                                          dstd::Span<const GroupAgg> aggs) {
    return group_by(b, dstd::Vector<dstd::String>{}, aggs);
}

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    const DataFrame& b, Agg agg, dstd::Span<const dstd::String> keys) {
    dstd::Vector<TypeId> types;
    types.reserve(b.columns.size());
    for (const Series& c : b.columns) types.push_back(c.type());
    return reduce_specs(b.names, types, agg, keys);
}

dstd::Result<DataFrame> reduce(const DataFrame& b, Agg agg) {
    const dstd::Result<dstd::Vector<GroupAgg>> specs = reduce_specs(b, agg, {});
    if (!specs) return specs.error();
    return reduce(b, *specs);
}

dstd::Result<Series> is_duplicated(const DataFrame& b) {
    return row_mask(b, false);
}
dstd::Result<Series> is_unique(const DataFrame& b) { return row_mask(b, true); }

dstd::Result<DataFrame> value_counts(const Series& v) {
    if (!is_orderable_type(v.type()))
        return invalid_argument<
            "value_counts: type '{}' has no per-row value to count">(
            type_name(v.type()));
    ValueIds ids;
    value_ids(*v.handle(), ids);
    dstd::Vector<std::int64_t> counts(ids.first.size(), 0);
    for (std::int32_t id : ids.ids) ++counts[static_cast<std::size_t>(id)];
    dstd::Vector<std::int64_t> first_index;
    dstd::Vector<std::int64_t> kept;
    for (std::size_t id = 0; id < ids.first.size(); ++id)
        if (static_cast<std::int32_t>(id) != ids.null_id) {
            first_index.push_back(ids.first[id]);
            kept.push_back(counts[id]);
        }
    counts = std::move(kept);
    // Most frequent first, ties by first appearance: a stable counting sort
    // of the distinct values by count, descending. The counts from `top` up
    // share one bucket, so the buckets follow the distinct values, not the
    // rows.
    const std::size_t distinct = counts.size();
    std::int64_t most = 0;
    for (std::int64_t c : counts) most = c > most ? c : most;
    const std::int64_t top =
        std::min(most, 4 * static_cast<std::int64_t>(distinct));
    dstd::Vector<std::int64_t> start(static_cast<std::size_t>(top) + 2, 0);
    for (std::int64_t c : counts)
        ++start[static_cast<std::size_t>(top - std::min(c, top)) + 1];
    for (std::size_t c = 1; c < start.size(); ++c) start[c] += start[c - 1];
    dstd::Vector<std::int64_t> ordered_first(distinct);
    dstd::Vector<std::int64_t> ordered_counts(distinct);
    for (std::size_t j = 0; j < distinct; ++j) {
        const auto at = static_cast<std::size_t>(
            start[static_cast<std::size_t>(top - std::min(counts[j], top))]++);
        ordered_first[at] = first_index[j];
        ordered_counts[at] = counts[j];
    }
    if (most > top) {
        // start[0] is now the end of the shared bucket, which holds at most
        // rows / top values.
        dstd::Vector<dstd::Pair<std::int64_t, std::int64_t>> head(
            static_cast<std::size_t>(start[0]));
        for (std::size_t j = 0; j < head.size(); ++j)
            head[j] = {ordered_counts[j], ordered_first[j]};
        // The first row breaks a tie, so no sort that needs a buffer.
        dstd::sort(head.begin(), head.end(), [](const auto& a, const auto& b) {
            return a.first != b.first ? a.first > b.first : a.second < b.second;
        });
        for (std::size_t j = 0; j < head.size(); ++j) {
            ordered_counts[j] = head[j].first;
            ordered_first[j] = head[j].second;
        }
    }
    DataFrame df;
    df.names.push_back(dstd::SharedString{"value"});
    df.names.push_back(dstd::SharedString{"count"});
    Series values = v.take(ordered_first);
    df.columns.push_back(values.encoding() == Encoding::Flat
                             ? std::move(values)
                             : values.materialize());
    df.columns.push_back(Series::flat_i64(ordered_counts.data(),
                                          static_cast<std::int64_t>(distinct)));
    return df;
}

namespace {

// A FLAT copy of `c` (sharing an already-FLAT column), so offset/value buffers
// can be read directly.
Series flat_copy(const Series& c) {
    return c.encoding() == Encoding::Flat
               ? c.share()
               : Series{dftu_series_materialize(c.handle())};
}

// Human-readable rendering of cell (c, i) for a dummy column label. `c` is
// FLAT.
bool is_float_type(TypeId t) {
    return t == TypeId::Float32 || t == TypeId::Float64;
}

}  // namespace

static dstd::Result<DataFrame> unpivot_raw(
    const DataFrame& b, dstd::Span<const dstd::String> id_vars,
    dstd::Span<const dstd::String> value_vars) {
    if (value_vars.empty())
        return invalid_argument<"unpivot: value_vars must be non-empty">();

    for (const dstd::String& name : id_vars) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "unpivot");
        if (!i) return i.error();
    }
    dstd::Vector<std::int64_t> val_idx;
    val_idx.reserve(value_vars.size());
    for (const dstd::String& name : value_vars) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "unpivot");
        if (!i) return i.error();
        val_idx.push_back(*i);
    }

    const TypeId first = b.columns[static_cast<std::size_t>(val_idx[0])].type();
    bool all_same = true, any_float = false, all_numeric = true;
    for (std::int64_t vi : val_idx) {
        TypeId t = b.columns[static_cast<std::size_t>(vi)].type();
        if (t != first) all_same = false;
        if (is_float_type(t)) any_float = true;
        if (!is_numeric(t)) all_numeric = false;
    }
    TypeId common;
    if (all_same) {
        common = first;
    } else if (all_numeric) {
        common = any_float ? TypeId::Float64 : TypeId::Int64;
    } else {
        return invalid_argument<
            "unpivot: value_vars must share a type or all be numeric">();
    }

    const std::int64_t n = b.num_rows();
    dstd::Vector<std::int64_t> identity(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        identity[static_cast<std::size_t>(i)] = i;

    dstd::Result<DataFrame> selected = select(b, id_vars);
    if (!selected) return selected.error();
    DataFrame id_df = std::move(*selected);
    dstd::Vector<DataFrame> blocks;
    blocks.reserve(value_vars.size());
    for (std::size_t j = 0; j < value_vars.size(); ++j) {
        DataFrame block = take(id_df, identity);
        dstd::Vector<dstd::String> varnames(static_cast<std::size_t>(n),
                                            value_vars[j]);
        dstd::Result<DataFrame> with_variable =
            with_column(block, "variable", Series::strings(varnames));
        if (!with_variable) return with_variable.error();

        const Series& src = b.columns[static_cast<std::size_t>(val_idx[j])];
        Series matv = flat_copy(src);
        Series valcol =
            matv.type() == common ? std::move(matv) : matv.cast(common);
        dstd::Result<DataFrame> with_value =
            with_column(*with_variable, "value", valcol);
        if (!with_value) return with_value.error();
        blocks.push_back(std::move(*with_value));
    }

    dstd::Vector<const DataFrame*> parts;
    parts.reserve(blocks.size());
    for (const DataFrame& blk : blocks) parts.push_back(&blk);
    return concat(parts);
}

namespace {

dstd::Result<DataFrame> explode_impl(const DataFrame& b,
                                     dstd::StringView column, bool keep_empty,
                                     bool flatten_struct,
                                     dstd::StringView who) {
    std::int64_t ci = index_of(b, column);
    if (ci < 0) return not_found<"{}: no column named {}">(who, column);
    Series lst = flat_copy(b.columns[static_cast<std::size_t>(ci)]);
    if (lst.type() == TypeId::LargeList) {
        lst = Series{narrow_large_list(lst.handle())};
        if (!lst.valid())
            return invalid_argument<"{}: {} has more than 2^31 list items">(
                who, column);
    }
    if (lst.type() != TypeId::List)
        return invalid_argument<"{}: {} is not a List column">(who, column);

    const std::int64_t n = lst.length();
    const std::int32_t* offs = lst.offsets();
    Series child = lst.child(0);
    const bool has_nulls = lst.null_count() > 0;

    dstd::Vector<std::int64_t> rep_idx;
    dstd::Vector<std::int64_t> child_idx;
    for (std::int64_t i = 0; i < n; ++i) {
        std::int32_t s = offs[i];
        std::int32_t e = offs[i + 1];
        // A null list may still span child items, which are not its values.
        if (e == s || (has_nulls && lst.is_null(i))) {
            if (!keep_empty) continue;
            rep_idx.push_back(i);
            child_idx.push_back(-1);
        } else {
            for (std::int32_t j = s; j < e; ++j) {
                rep_idx.push_back(i);
                child_idx.push_back(j);
            }
        }
    }

    const bool flatten = flatten_struct && child.type() == TypeId::Struct;
    DataFrame out;
    out.names.reserve(b.names.size());
    out.columns.reserve(b.columns.size());
    for (std::size_t k = 0; k < b.columns.size(); ++k) {
        if (static_cast<std::int64_t>(k) != ci) {
            out.names.push_back(b.names[k]);
            out.columns.push_back(b.columns[k].take(rep_idx));
        } else if (flatten) {
            const std::int64_t nf = child.num_children();
            for (std::int64_t f = 0; f < nf; ++f) {
                dstd::String name = child.field_name(f);
                // A column name is read back as a C string, which ends at a
                // NUL.
                if (std::memchr(name.data(), 0, name.size()) != nullptr)
                    return invalid_argument<
                        "{}: a field of {} holds a NUL byte in its name, which "
                        "a column name cannot hold">(who, column);
                out.names.emplace_back(std::move(name));
                out.columns.push_back(child.child(f).take(child_idx));
            }
        } else {
            out.names.push_back(b.names[k]);
            out.columns.push_back(child.take(child_idx));
        }
    }
    return out;
}

}  // namespace

static dstd::Result<DataFrame> explode_raw(const DataFrame& b,
                                           dstd::StringView column) {
    return explode_impl(b, column, true, false, "explode");
}

static dstd::Result<DataFrame> unnest_raw(const DataFrame& b,
                                          dstd::StringView column,
                                          bool keep_empty) {
    return explode_impl(b, column, keep_empty, true, "unnest");
}

static dstd::Result<DataFrame> to_dummies_raw(const DataFrame& b,
                                              dstd::StringView column) {
    const dstd::Result<std::int64_t> col =
        require_index(b, column, "to_dummies");
    if (!col) return col.error();
    const std::int64_t ci = *col;
    Series mat = flat_copy(b.columns[static_cast<std::size_t>(ci)]);
    if (!is_orderable_type(mat.type()))
        return invalid_argument<
            "to_dummies: column '{}' has type '{}' with no per-row value to "
            "key on">(column, type_name(mat.type()));
    const std::int64_t n = mat.length();

    // Distinct non-null values, ascending, for a deterministic column order.
    Series uniq = flat_copy(mat.drop_nulls().unique());
    const std::int64_t d = uniq.length();

    TypeId refused = TypeId::Unknown;
    dstd::Vector<dstd::String> row_key(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        if (!try_append_cell(row_key[static_cast<std::size_t>(i)], mat, i,
                             refused))
            return cell_key_error(refused);

    // Bucket id of each row (its index into `uniq`), one hash lookup per row,
    // instead of comparing every row against every distinct value.
    dstd::HashMap<dstd::String, std::int64_t> bucket_of;
    bucket_of.reserve(static_cast<std::size_t>(d));
    for (std::int64_t u = 0; u < d; ++u) {
        dstd::String ukey;
        if (!try_append_cell(ukey, uniq, u, refused))
            return cell_key_error(refused);
        bucket_of.emplace(std::move(ukey), u);
    }
    dstd::Vector<std::int64_t> bucket(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        bucket[static_cast<std::size_t>(i)] =
            mat.is_null(i) ? -1
                           : bucket_of.at(row_key[static_cast<std::size_t>(i)]);

    // One flag byte per (row, dummy) is set once, in row-major order.
    dstd::Vector<dstd::Vector<std::int8_t>> bits(
        static_cast<std::size_t>(d),
        dstd::Vector<std::int8_t>(static_cast<std::size_t>(n), 0));
    for (std::int64_t i = 0; i < n; ++i)
        if (bucket[static_cast<std::size_t>(i)] >= 0)
            bits[static_cast<std::size_t>(bucket[static_cast<std::size_t>(i)])]
                [static_cast<std::size_t>(i)] = 1;

    DataFrame out;
    out.names.reserve(b.names.size() + static_cast<std::size_t>(d) - 1);
    out.columns.reserve(out.names.capacity());
    for (std::size_t k = 0; k < b.columns.size(); ++k) {
        if (static_cast<std::int64_t>(k) != ci) {
            out.names.push_back(b.names[k]);
            out.columns.push_back(b.columns[k].share());
            continue;
        }
        for (std::int64_t u = 0; u < d; ++u) {
            out.names.push_back(dstd::SharedString{
                dstd::fmt<"{}_{}">(column, cell_to_string(uniq, u))});
            out.columns.push_back(Series::flat(
                TypeId::Int8, bits[static_cast<std::size_t>(u)].data(), n));
        }
    }
    return out;
}

namespace {

enum class PivotMode { First, Last, Reduce };

dstd::Result<PivotMode> pivot_mode_of(dstd::StringView agg, AggOp& op) {
    if (agg == "first") return PivotMode::First;
    if (agg == "last") return PivotMode::Last;
    const dstd::Result<AggOp> found =
        agg_op_of(agg);  // sum|min|max|mean (and the other AggOps)
    if (!found) return found.error();
    op = *found;
    return PivotMode::Reduce;
}

}  // namespace

static dstd::Result<DataFrame> pivot_raw(const DataFrame& b,
                                         dstd::StringView index_name,
                                         dstd::StringView columns_name,
                                         dstd::StringView values_name,
                                         dstd::StringView agg) {
    const dstd::Result<std::int64_t> index_col =
        require_index(b, index_name, "pivot");
    if (!index_col) return index_col.error();
    const dstd::Result<std::int64_t> columns_col =
        require_index(b, columns_name, "pivot");
    if (!columns_col) return columns_col.error();
    const dstd::Result<std::int64_t> values_col =
        require_index(b, values_name, "pivot");
    if (!values_col) return values_col.error();
    const std::int64_t ii = *index_col;
    const std::int64_t ci = *columns_col;
    const std::int64_t vi = *values_col;

    AggOp reduce_op = AggOp::Sum;
    const dstd::Result<PivotMode> found_mode = pivot_mode_of(agg, reduce_op);
    if (!found_mode) return found_mode.error();
    const PivotMode mode = *found_mode;

    Series idx_col = flat_copy(b.columns[static_cast<std::size_t>(ii)]);
    Series col_col = flat_copy(b.columns[static_cast<std::size_t>(ci)]);
    Series val_col = flat_copy(b.columns[static_cast<std::size_t>(vi)]);
    if (!is_orderable_type(idx_col.type()))
        return invalid_argument<
            "pivot: index column '{}' has type '{}' with no per-row value to "
            "key on">(index_name, type_name(idx_col.type()));
    if (!is_orderable_type(col_col.type()))
        return invalid_argument<
            "pivot: columns column '{}' has type '{}' with no per-row value to "
            "key on">(columns_name, type_name(col_col.type()));
    const std::int64_t n = idx_col.length();

    // Output rows = distinct index values (sorted asc, non-null); output value
    // columns = distinct column values (sorted asc, non-null).
    Series uniq_idx = flat_copy(idx_col.drop_nulls().unique());
    Series uniq_col = flat_copy(col_col.drop_nulls().unique());
    const std::int64_t R = uniq_idx.length();
    const std::int64_t C = uniq_col.length();

    dstd::HashMap<dstd::String, std::int64_t> row_of, col_of;
    row_of.reserve(static_cast<std::size_t>(R));
    col_of.reserve(static_cast<std::size_t>(C));
    TypeId refused = TypeId::Unknown;
    for (std::int64_t r = 0; r < R; ++r) {
        dstd::String k;
        if (!try_append_cell(k, uniq_idx, r, refused))
            return cell_key_error(refused);
        row_of.emplace(std::move(k), r);
    }
    for (std::int64_t c = 0; c < C; ++c) {
        dstd::String k;
        if (!try_append_cell(k, uniq_col, c, refused))
            return cell_key_error(refused);
        col_of.emplace(std::move(k), c);
    }

    // For each output cell (r, c), the source row into `source` (or -1 = absent
    // -> null). first/last take a row of `val_col` directly; the numeric modes
    // aggregate via group_agg, then take a row of the aggregate result. Both
    // reduce to a type-generic gather.
    Series source;
    dstd::Vector<std::int64_t> cell_src(static_cast<std::size_t>(R * C), -1);

    if (mode == PivotMode::Reduce) {
        // Key each valid row by its flattened cell id; invalid (null-key) rows
        // go to a sentinel bucket that is dropped after aggregation.
        const std::int64_t sentinel = R * C;
        dstd::Vector<std::int64_t> keyv(static_cast<std::size_t>(n), sentinel);
        for (std::int64_t i = 0; i < n; ++i) {
            if (idx_col.is_null(i) || col_col.is_null(i)) continue;
            dstd::String rk, ck;
            if (!try_append_cell(rk, idx_col, i, refused) ||
                !try_append_cell(ck, col_col, i, refused))
                return cell_key_error(refused);
            keyv[static_cast<std::size_t>(i)] =
                row_of.at(rk) * C + col_of.at(ck);
        }
        Series keyc = Series::flat_i64(keyv.data(), n);
        dstd::Vector<const Series*> values{&val_col};
        dstd::Vector<AggSpec> specs;
        specs.push_back(AggSpec{reduce_op, 0, "v"});
        dstd::Result<DataFrame> aggregated =
            group_agg(keyc, values, std::move(specs), "cell");
        if (!aggregated) return aggregated.error();
        DataFrame agg_res = std::move(*aggregated);
        source = agg_res.column("v");
        Series cells_col = agg_res.column("cell");
        const std::int64_t m = cells_col.length();
        const std::int64_t* cells = cells_col.data<std::int64_t>();
        for (std::int64_t p = 0; p < m; ++p) {
            std::int64_t cell = cells[p];
            if (cell == sentinel) continue;
            cell_src[static_cast<std::size_t>(cell)] = p;
        }
    } else {
        source = val_col.share();
        for (std::int64_t i = 0; i < n; ++i) {
            if (idx_col.is_null(i) || col_col.is_null(i)) continue;
            dstd::String rk, ck;
            if (!try_append_cell(rk, idx_col, i, refused) ||
                !try_append_cell(ck, col_col, i, refused))
                return cell_key_error(refused);
            std::int64_t cell = row_of.at(rk) * C + col_of.at(ck);
            std::int64_t& slot = cell_src[static_cast<std::size_t>(cell)];
            if (mode == PivotMode::First) {
                if (slot < 0) slot = i;
            } else {
                slot = i;  // last wins
            }
        }
    }

    DataFrame out;
    out.names.reserve(static_cast<std::size_t>(C) + 1);
    out.columns.reserve(static_cast<std::size_t>(C) + 1);
    out.names.push_back(dstd::SharedString{index_name});
    out.columns.push_back(uniq_idx.share());
    dstd::HashSet<dstd::String> seen;
    for (std::int64_t c = 0; c < C; ++c) {
        dstd::Vector<std::int64_t> take_idx(static_cast<std::size_t>(R));
        for (std::int64_t r = 0; r < R; ++r)
            take_idx[static_cast<std::size_t>(r)] =
                cell_src[static_cast<std::size_t>(r * C + c)];
        dstd::String label = cell_to_string(uniq_col, c);
        if (dstd::StringView(label) == index_name)
            return invalid_argument<
                "pivot: the value '{}' of column '{}' clashes with the index "
                "column of that name">(index_name, columns_name);
        if (!seen.insert(label).second)
            return invalid_argument<
                "pivot: two values of column '{}' give the same column name "
                "'{}'">(columns_name, label);
        out.names.push_back(dstd::SharedString{std::move(label)});
        out.columns.push_back(source.take(take_idx));
    }
    return out;
}

static dstd::Unexpected<dstd::Error> windows_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group_by_dynamic: no memory for {} bytes "
                                 "of windows">(dstd::Condition::OutOfMemory,
                                               bytes));
}

static dstd::Result<DataFrame> group_by_dynamic_raw(
    const DataFrame& b, dstd::StringView time_col, std::int64_t every,
    std::int64_t period, dstd::Span<const GroupAgg> aggs, std::int64_t origin,
    bool origin_min) {
    if (every <= 0)
        return invalid_argument<"group_by_dynamic: every must be > 0">();
    for (const GroupAgg& a : aggs)
        if (a.out == time_col)
            return invalid_argument<
                "group_by_dynamic: the aggregate {} has the time column's "
                "name">(a.out);
    if (period <= 0) period = every;

    const dstd::Result<std::int64_t> time_index =
        require_index(b, time_col, "group_by_dynamic");
    if (!time_index) return time_index.error();
    Series tcol = flat_copy(b.columns[static_cast<std::size_t>(*time_index)]);
    if (tcol.type() != TypeId::Int64)
        return invalid_argument<"group_by_dynamic: {} must be an Int64 column">(
            time_col);
    const std::int64_t n = tcol.length();
    const std::int64_t* t = tcol.data<std::int64_t>();
    // The grid is anchored on the first time, so a time below the one before
    // would fall before the first window or into the wrong one.
    bool descends = true;
    if (tcol.null_count() == 0) {
        std::atomic<bool> bad{false};
        parallel_for(n, std::int64_t{1} << 16,
                     [&](std::int64_t lo, std::int64_t hi) {
                         bool down = false;
                         for (std::int64_t i = lo > 0 ? lo : 1; i < hi; ++i)
                             down |= t[i] < t[i - 1];
                         if (down) bad.store(true, std::memory_order_relaxed);
                     });
        descends = bad.load(std::memory_order_relaxed);
    }
    if (descends) {
        bool seen = false;
        std::int64_t last = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            if (tcol.is_null(i)) continue;
            if (seen && t[i] < last)
                return invalid_argument<
                    "group_by_dynamic: {} must ascend, {} follows {}">(
                    time_col, t[i], last);
            last = t[i];
            seen = true;
        }
    }

    // `origin_min` aligns the grid to the minimum time value (buckets begin
    // exactly at min ts), the frame-native analogue of time_bucket("min").
    if (origin_min) {
        bool seen = false;
        for (std::int64_t i = 0; i < n; ++i)
            if (!tcol.is_null(i)) {
                if (!seen || t[i] < origin) origin = t[i];
                seen = true;
            }
        if (!seen) origin = 0;
    }

    // The window grid is `origin + k*every`; the first non-null time picks the
    // first window (origin defaults to 0 = the classic ts-floored grid).
    WindowGrid grid;
    bool have_anchor = false;
    for (std::int64_t i = 0; i < n; ++i)
        if (!tcol.is_null(i)) {
            grid = WindowGrid(t[i], origin, every, period);
            have_anchor = true;
            break;
        }

    // Tumbling windows over a null-free time column: every row is in
    // exactly one window, so the window start is a key column computed in
    // parallel and the value columns are the frame's own, no pair list and
    // no gather. Two windows of a grid that wraps can have one start, which
    // makes them one group.
    if (have_anchor && !grid.wraps && period == every &&
        tcol.null_count() == 0) {
        // The window number, dense from 0, folds in fixed lanes by value;
        // the window starts are put back on the few output rows.
        Series keyc{dftu_int64_column(n, [&](std::int64_t i) {
            return static_cast<std::int64_t>(grid.number_of(t[i]));
        })};
        dstd::Vector<const Series*> values;
        auto specs = lower_group_aggs_with(
            aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
                const dstd::Result<std::int64_t> vidx =
                    require_index(b, name, "group_by_dynamic");
                if (!vidx) return vidx.error();
                values.push_back(&b.columns[static_cast<std::size_t>(*vidx)]);
                return static_cast<std::int32_t>(values.size() - 1);
            });
        if (!specs) return specs.error();
        dstd::Result<DataFrame> res =
            group_agg(keyc, values, std::move(*specs), time_col);
        if (!res) return res.error();
        const dstd::Result<std::int64_t> out_index =
            require_index(*res, time_col, "group_by_dynamic");
        if (!out_index) return out_index.error();
        Series& wcol = res->columns[static_cast<std::size_t>(*out_index)];
        const Series wflat = flat_copy(wcol);
        assert(wflat.type() == TypeId::Int64);
        const std::int64_t windows = wflat.length();
        const std::int64_t* w = wflat.data<std::int64_t>();
        dstd::Vector<std::int64_t> starts(static_cast<std::size_t>(windows));
        for (std::int64_t i = 0; i < windows; ++i)
            starts[static_cast<std::size_t>(i)] =
                grid.start_of(static_cast<std::uint64_t>(w[i]));
        wcol = Series::flat_i64(starts.data(), windows);
        return sort_by(*res, time_col, false);
    }

    // (window start, source row) pairs: a row belongs to every window whose
    // start S = grid.start + k*every satisfies S <= t < S + period. Under a
    // hard cap the pairs are counted, then admitted before they are listed, and
    // each value column before it is gathered; with no room the caller gets
    // OutOfMemory, and a lazy plan streams the windows instead.
    const bool capped = memory::explicit_hard_cap() != 0;
    const auto for_each_pair = [&](auto&& emit) {
        for (std::int64_t i = 0; i < n; ++i) {
            if (tcol.is_null(i)) continue;
            const TimeWindows w = grid.windows_at(t[i]);
            for (std::uint64_t k = w.count; k-- > 0;)
                emit(grid.start_of(w.first + k), i);
        }
    };
    std::size_t pair_count = 0;
    if (capped && have_anchor)
        for_each_pair([&](std::int64_t, std::int64_t) { ++pair_count; });
    // A row is in at most this many windows.
    const auto row_windows =
        static_cast<std::size_t>((period - 1) / every + 1) + 1;
    memory::Reservation list_room;
    if (capped) {
        const std::size_t need = dstd::bits::mul_sat<std::size_t>(
            pair_count, 3 * sizeof(std::int64_t));
        list_room = memory::detail::current_pool().try_reserve(need);
        if (!list_room) return windows_out_of_memory(need);
    }
    dstd::Vector<std::int64_t> keyv;
    dstd::Vector<std::int64_t> rowsv;
    keyv.reserve(pair_count);
    rowsv.reserve(pair_count);
    if (have_anchor)
        for_each_pair([&](std::int64_t s, std::int64_t i) {
            keyv.push_back(s);
            rowsv.push_back(i);
        });
    const std::int64_t pairs = static_cast<std::int64_t>(keyv.size());
    Series keyc = Series::flat_i64(keyv.data(), pairs);
    // The lists and the key column are made: the heap counts them now.
    list_room.release();

    // Lower aggs to specs + deduped value columns, gathered at the emitted rows
    // (mirrors dfops::group_by's lowering).
    dstd::Vector<Series> gathered;
    auto specs = lower_group_aggs_with(
        aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
            const dstd::Result<std::int64_t> vidx =
                require_index(b, name, "group_by_dynamic");
            if (!vidx) return vidx.error();
            const Series& src = b.columns[static_cast<std::size_t>(*vidx)];
            memory::Reservation take_room;
            if (capped) {
                const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                    spill::flat_bytes(src), row_windows);
                take_room = memory::detail::current_pool().try_reserve(need);
                if (!take_room) return windows_out_of_memory(need);
            }
            gathered.push_back(src.take(rowsv));
            return static_cast<std::int32_t>(gathered.size() - 1);
        });
    if (!specs) return specs.error();
    dstd::Vector<const Series*> values;
    values.reserve(gathered.size());
    for (const Series& g : gathered) values.push_back(&g);

    dstd::Result<DataFrame> res =
        group_agg(keyc, values, std::move(*specs), time_col);
    if (!res) return res.error();
    return sort_by(*res, time_col, false);
}

// The row-index rules (frame_op_index_rules.def) apply in these wrappers: each
// public frame op runs its `_raw` body, then sets the result's index.

DataFrame take(const DataFrame& b, dstd::Span<const std::int64_t> indices) {
    DataFrame out = take_raw(b, indices);
    index_keep<"take">(b, out);
    return out;
}

DataFrame take(const DataFrame& b, const Series& indices) {
    DataFrame out = take_raw(b, indices);
    index_keep<"take">(b, out);
    return out;
}

DataFrame slice(const DataFrame& b, std::int64_t offset, std::int64_t len) {
    DataFrame out = slice_raw(b, offset, len);
    index_keep<"slice">(b, out);
    return out;
}

dstd::Result<DataFrame> select(const DataFrame& b,
                               dstd::Span<const dstd::String> names) {
    dstd::Result<DataFrame> out = select_raw(b, names);
    if (out) index_keep<"select">(b, *out);
    return out;
}

dstd::Result<DataFrame> rename(const DataFrame& b,
                               dstd::Span<const dstd::String> new_names) {
    dstd::Result<DataFrame> out = rename_raw(b, new_names);
    if (out) index_renamed<"rename">(b, *out);
    return out;
}

dstd::Result<DataFrame> with_column(const DataFrame& b, dstd::StringView name,
                                    const Series& col) {
    dstd::Result<DataFrame> out = with_column_raw(b, name, col);
    if (out) index_keep<"with_column">(b, *out);
    return out;
}

dstd::Result<DataFrame> sort_by(const DataFrame& b, dstd::StringView name,
                                bool descending, bool nulls_last) {
    dstd::Result<DataFrame> out = sort_by_raw(b, name, descending, nulls_last);
    if (out) index_keep<"sort_by">(b, *out);
    return out;
}

dstd::Result<DataFrame> topk(const DataFrame& b, dstd::StringView name,
                             std::int64_t k, bool largest) {
    dstd::Result<DataFrame> out = topk_raw(b, name, k, largest);
    if (out) index_keep<"topk">(b, *out);
    return out;
}

dstd::Result<DataFrame> group_by(const DataFrame& b,
                                 dstd::Span<const dstd::String> keys,
                                 dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = group_by_raw(b, keys, aggs, false);
    if (out) index_keys<"group_by">(b, keys, *out);
    return out;
}

dstd::Result<DataFrame> group_by_in_memory(const DataFrame& b,
                                           dstd::Span<const dstd::String> keys,
                                           dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = group_by_raw(b, keys, aggs, true);
    if (out) index_keys<"group_by">(b, keys, *out);
    return out;
}

dstd::Result<DataFrame> concat(dstd::Span<const DataFrame* const> parts,
                               ConcatHow how) {
    dstd::Result<DataFrame> out = concat_raw(parts, how);
    if (out) index_concat<"concat">(parts, *out);
    return out;
}

DataFrame drop_nulls(const DataFrame& b) {
    DataFrame out = drop_nulls_raw(b);
    index_keep<"drop_nulls">(b, out);
    return out;
}

DataFrame fill_null(const DataFrame& b, dftu_scalar value) {
    DataFrame out = fill_null_raw(b, value);
    index_keep<"fill_null">(b, out);
    return out;
}

dstd::Result<DataFrame> drop_nans(const DataFrame& b) {
    dstd::Result<DataFrame> out = drop_nans_raw(b);
    if (out) index_keep<"drop_nans">(b, *out);
    return out;
}

dstd::Result<DataFrame> fill_nan(const DataFrame& b, dftu_scalar value) {
    if (value.kind == DFTU_SCALAR_TAG_STR || value.kind == DFTU_SCALAR_TAG_ERR)
        return invalid_argument<"fill_nan: a NaN takes a number or null">();
    DataFrame out = fill_nan_raw(b, value);
    index_keep<"fill_nan">(b, out);
    return out;
}

dstd::Result<DataFrame> unique(const DataFrame& b,
                               dstd::Span<const dstd::String> subset) {
    dstd::Result<DataFrame> out = unique_raw(b, subset);
    if (out) index_keep<"unique">(b, *out);
    return out;
}

dstd::Result<DataFrame> sort_by_multi(
    const DataFrame& b, dstd::Span<const dstd::String> names,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last) {
    dstd::Result<DataFrame> out =
        sort_by_multi_raw(b, names, descending, nulls_last);
    if (out) index_keep<"sort_by_multi">(b, *out);
    return out;
}

DataFrame tail(const DataFrame& b, std::int64_t n) {
    DataFrame out = tail_raw(b, n);
    index_keep<"tail">(b, out);
    return out;
}

DataFrame reverse(const DataFrame& b) {
    DataFrame out = reverse_raw(b);
    index_keep<"reverse">(b, out);
    return out;
}

DataFrame sample(const DataFrame& b, std::int64_t n, std::uint64_t seed) {
    DataFrame out = sample_raw(b, n, seed);
    index_keep<"sample">(b, out);
    return out;
}

DataFrame with_row_index(const DataFrame& b, dstd::StringView name) {
    DataFrame out = with_row_index_raw(b, name);
    index_drop<"with_row_index">(b, out);
    return out;
}

DataFrame describe(const DataFrame& b) {
    DataFrame out = describe_raw(b);
    index_drop<"describe">(out);
    return out;
}

DataFrame null_count(const DataFrame& b) {
    DataFrame out = null_count_raw(b);
    index_drop<"null_count">(b, out);
    return out;
}

dstd::Result<DataFrame> reduce(const DataFrame& b,
                               dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = reduce_raw(b, aggs);
    if (out) index_drop<"reduce">(*out);
    return out;
}

dstd::Result<DataFrame> unpivot(const DataFrame& b,
                                dstd::Span<const dstd::String> id_vars,
                                dstd::Span<const dstd::String> value_vars) {
    dstd::Result<DataFrame> out = unpivot_raw(b, id_vars, value_vars);
    if (out) index_drop<"unpivot">(*out);
    return out;
}

dstd::Result<DataFrame> explode(const DataFrame& b, dstd::StringView column) {
    dstd::Result<DataFrame> out = explode_raw(b, column);
    if (out) index_keep<"explode">(b, *out);
    return out;
}

dstd::Result<DataFrame> unnest(const DataFrame& b, dstd::StringView column,
                               bool keep_empty) {
    dstd::Result<DataFrame> out = unnest_raw(b, column, keep_empty);
    if (out) index_keep<"unnest">(b, *out);
    return out;
}

dstd::Result<DataFrame> to_dummies(const DataFrame& b,
                                   dstd::StringView column) {
    dstd::Result<DataFrame> out = to_dummies_raw(b, column);
    if (out) index_keep<"to_dummies">(b, *out);
    return out;
}

dstd::Result<DataFrame> pivot(const DataFrame& b, dstd::StringView index_name,
                              dstd::StringView columns_name,
                              dstd::StringView values_name,
                              dstd::StringView agg) {
    dstd::Result<DataFrame> out =
        pivot_raw(b, index_name, columns_name, values_name, agg);
    if (out) {
        const dstd::String key(index_name);
        index_keys<"pivot">(b, dstd::Span<const dstd::String>(&key, 1), *out);
    }
    return out;
}

dstd::Result<DataFrame> group_by_dynamic(const DataFrame& b,
                                         dstd::StringView time_col,
                                         std::int64_t every,
                                         std::int64_t period,
                                         dstd::Span<const GroupAgg> aggs,
                                         std::int64_t origin, bool origin_min) {
    dstd::Result<DataFrame> out = group_by_dynamic_raw(
        b, time_col, every, period, aggs, origin, origin_min);
    if (out) {
        const dstd::String key(time_col);
        index_keys<"group_by_dynamic">(
            b, dstd::Span<const dstd::String>(&key, 1), *out);
    }
    return out;
}

}  // namespace dftracer::utils::dataframe
