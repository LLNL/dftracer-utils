// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/filter_simd.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>

using dftracer::utils::dataframe::BufferView;
using dftracer::utils::dataframe::copy_buffer;
using dftracer::utils::dataframe::decode_view;
using dftracer::utils::dataframe::Encoding;
using dftracer::utils::dataframe::is_wide_offset_type;
using dftracer::utils::dataframe::narrow_varwidth_type;
using dftracer::utils::dataframe::new_buffer;
using dftracer::utils::dataframe::offsets_of;
using dftracer::utils::dataframe::scalar_as;
using dftracer::utils::dataframe::Series;
using dftracer::utils::dataframe::TypeId;
using dftracer::utils::dataframe::writable;

namespace {

using dftracer::utils::dataframe::own_valid;

// Compare in the column's own type domain; the scalar is converted to the
// column type T, so 64-bit integers are exact.
template <class T>
void select_gt(const dftu_series& v, dftu_scalar threshold,
               dftracer::utils::dstd::Vector<std::int64_t>& sel) {
    const T* p = reinterpret_cast<const T*>(v.data.data());
    const T t = scalar_as<T>(threshold);
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (own_valid(v, i) && p[i] > t) sel.push_back(i);
    }
}

// The indices `idx` into a SELECTION column `sel`, resolved to rows of its
// base. A row the selection holds as null (outer fill or its own bitmap)
// becomes -1.
template <class Idx>
BufferView resolve_through(const dftu_series& sel, const Idx* idx,
                           std::int64_t n) {
    const std::int64_t* inner =
        reinterpret_cast<const std::int64_t*>(sel.data.data());
    const std::uint8_t* own =
        sel.validity.block() ? sel.validity.data() : nullptr;
    auto out = new_buffer(static_cast<std::size_t>(n) * sizeof(std::int64_t));
    auto* c = reinterpret_cast<std::int64_t*>(writable(out));
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t k = idx[i];
        c[i] =
            k < 0 || (own && !((own[k >> 3] >> (k & 7)) & 1)) ? -1 : inner[k];
    }
    return out;
}

// Build a column over `base` from row indices. A SELECTION base composes its
// indices (still zero copy over the root); any other non-FLAT base is gathered
// by its own layout, except a VIEW base with `keep_view` (a frame filter's
// text), so a selection is always one level over a FLAT or VIEW column.
// `indices` is the index buffer the selection adopts, shared between every
// column of one frame filter; a composed base gets its own.
dftu_series* make_selection(const dftu_series& base, BufferView indices,
                            std::int64_t n, bool keep_view = false) {
    const std::int64_t* sel =
        reinterpret_cast<const std::int64_t*>(indices.data());
    if (base.encoding == Encoding::Selection && base.child()) {
        // Rows of an imported int64 dictionary stay that dictionary.
        dftu_series* out = make_selection(
            *base.child(), resolve_through(base, sel, n), n, keep_view);
        if (out->encoding == Encoding::Selection)
            out->arrow_dictionary = base.arrow_dictionary;
        return out;
    }
    if (base.encoding != Encoding::Flat &&
        !(keep_view && base.encoding == Encoding::View))
        return dftu_series_take(&base, sel, n);
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Selection;
    out->length = n;
    out->data = std::move(indices);
    out->set_child(dftracer::utils::dstd::make_shared<dftu_series>(base));
    return out;
}

BufferView index_buffer(dftracer::utils::dstd::Span<const std::int64_t> sel) {
    auto buf = new_buffer(sel.size() * sizeof(std::int64_t));
    if (!sel.empty())
        std::memcpy(writable(buf), sel.data(),
                    sel.size() * sizeof(std::int64_t));
    return buf;
}

dftu_series* make_selection(
    const dftu_series& base,
    dftracer::utils::dstd::Span<const std::int64_t> sel) {
    return make_selection(base, index_buffer(sel),
                          static_cast<std::int64_t>(sel.size()));
}

}  // namespace

dftu_series* dftu_series_filter_gt(const dftu_series* v,
                                   dftu_scalar threshold) {
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_filter_gt(flat_v, threshold));

    if (v->encoding != Encoding::Flat) return nullptr;
    if (v->type == TypeId::Bool || v->type == TypeId::String ||
        v->type == TypeId::Binary)
        return nullptr;

    dftracer::utils::dstd::Vector<std::int64_t> sel;
    if (!v->validity.block()) {
        sel.resize(static_cast<std::size_t>(v->length));
        std::int64_t k =
            dftracer::utils::dataframe::compact_gt(*v, threshold, sel.data());
        if (k >= 0) {
            sel.resize(static_cast<std::size_t>(k));
            return make_selection(*v, sel);
        }
        sel.clear();
    }
    DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, select_gt, *v, threshold, sel)
    return make_selection(*v, sel);
}

namespace dftracer::utils::dataframe {

// Two passes over 64-bit words: a popcount per chunk gives each chunk its
// output offset, then every chunk writes its indices in place, in parallel.
BufferView mask_to_indices(const std::uint8_t* bits, std::int64_t n,
                           std::int64_t& count) {
    // Whole words, 256Ki rows a chunk: enough chunks to use every thread.
    constexpr std::int64_t GRAIN = std::int64_t{1} << 12;
    const std::int64_t words = n / 64;
    const std::int64_t chunks = (words + GRAIN - 1) / GRAIN;
    dstd::Vector<std::int64_t> counts(static_cast<std::size_t>(chunks) + 1, 0);
    parallel_for(words, GRAIN, [&](std::int64_t b, std::int64_t e) {
        std::int64_t c = 0;
        for (std::int64_t w = b; w < e; ++w) {
            std::uint64_t x;
            std::memcpy(&x, bits + w * 8, sizeof(x));
            c += dstd::bits::popcount_u64(x);
        }
        counts[static_cast<std::size_t>(b / GRAIN) + 1] = c;
    });
    for (std::int64_t c = 0; c < chunks; ++c)
        counts[static_cast<std::size_t>(c) + 1] +=
            counts[static_cast<std::size_t>(c)];
    std::int64_t tail = 0;
    for (std::int64_t i = words * 64; i < n; ++i)
        tail += (bits[i >> 3] >> (i & 7)) & 1;
    count = counts.back() + tail;
    auto out =
        new_buffer(static_cast<std::size_t>(count) * sizeof(std::int64_t));
    auto* sel = reinterpret_cast<std::int64_t*>(writable(out));
    parallel_for(words, GRAIN, [&](std::int64_t b, std::int64_t e) {
        std::int64_t k = counts[static_cast<std::size_t>(b / GRAIN)];
        for (std::int64_t w = b; w < e; ++w) {
            std::uint64_t x;
            std::memcpy(&x, bits + w * 8, sizeof(x));
            while (x != 0) {
                sel[static_cast<std::size_t>(k++)] =
                    w * 64 + static_cast<unsigned>(dstd::bits::ctz_u64(x));
                x &= x - 1;
            }
        }
    });
    std::int64_t k = counts.back();
    for (std::int64_t i = words * 64; i < n; ++i)
        if ((bits[i >> 3] >> (i & 7)) & 1)
            sel[static_cast<std::size_t>(k++)] = i;
    return out;
}

Series mask_index_column(const std::uint8_t* bits, std::int64_t n) {
    std::int64_t count = 0;
    BufferView idx = mask_to_indices(bits, n, count);
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = count;
    out->data = std::move(idx);
    return Series{out};
}

namespace {

// The rows a flat Bool mask selects: a null entry selects no row, whatever bit
// its data holds.
BufferView flat_mask_to_indices(const dftu_series& mask, std::int64_t& count) {
    if (!mask.validity.block())
        return mask_to_indices(mask.data.data(), mask.length, count);
    const auto bytes = static_cast<std::size_t>((mask.length + 7) / 8);
    dstd::Vector<std::uint8_t> bits(bytes);
    for (std::size_t i = 0; i < bytes; ++i)
        bits[i] = mask.data.data()[i] & mask.validity.data()[i];
    return mask_to_indices(bits.data(), mask.length, count);
}

BufferView layered_mask_to_indices(const dftu_series& mask,
                                   std::int64_t& count) {
    const std::int64_t n = mask.length;
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((n + 7) / 8), 0);
    dftracer::utils::dataframe::mask_row_bits(mask, 0, n, bits.data());
    return mask_to_indices(bits.data(), n, count);
}

}  // namespace

BufferView mask_to_indices(const dftu_series& mask, std::int64_t& count) {
    using dftracer::utils::dataframe::MaskBits;
    if (!mask.is_chunked()) {
        if (mask.encoding == Encoding::Flat)
            return flat_mask_to_indices(mask, count);
        return layered_mask_to_indices(mask, count);
    }
    // The index list is built once from one bitmap: a list per chunk costs a
    // copy of every index. A task owns a range of rows that starts on a
    // multiple of 64, so its bitmap bytes are its own whatever the chunk
    // boundaries are.
    const auto* starts =
        reinterpret_cast<const std::int64_t*>(mask.data.data());
    const std::int64_t n = mask.length;
    const std::size_t k = mask.nested.size();
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((n + 7) / 8), 0);
    constexpr std::int64_t CAP = MaskBits::CAPACITY;
    parallel_for(n, 64 * CAP, [&](std::int64_t b, std::int64_t e) {
        alignas(64) std::uint8_t buf[(CAP + 7) / 8];
        std::uint8_t valid[(CAP + 7) / 8];
        auto i = static_cast<std::size_t>(
            std::upper_bound(starts, starts + k, b) - starts);
        for (i = i == 0 ? 0 : i - 1; i < k && starts[i] < e; ++i) {
            const dftu_series& chunk = *mask.nested[i].series;
            const std::int64_t lo = std::max(b, starts[i]) - starts[i];
            const std::int64_t hi =
                std::min(e, starts[i] + chunk.length) - starts[i];
            if (lo >= hi) continue;
            const MaskBits block(chunk);
            if (!block.usable()) {
                for (std::int64_t j = lo; j < hi; ++j) {
                    if (cell_u64(&chunk, j) == 0 || cell_is_null(&chunk, j))
                        continue;
                    const std::int64_t p = starts[i] + j;
                    bits[static_cast<std::size_t>(p >> 3)] |=
                        static_cast<std::uint8_t>(1u << (p & 7));
                }
                continue;
            }
            // A FLAT chunk with no nulls is its own bit source: no gather.
            const std::uint8_t* own =
                chunk.encoding == Encoding::Flat && !chunk.validity.block()
                    ? chunk.data.data()
                    : nullptr;
            // Pieces end on a multiple of CAP in the chunk, so every piece
            // after the first starts on a byte boundary.
            for (std::int64_t from = lo; from < hi;) {
                const std::int64_t piece =
                    std::min(hi, (from / CAP + 1) * CAP) - from;
                const std::uint8_t* in = buf;
                if (own != nullptr && (from & 7) == 0)
                    in = own + (from >> 3);
                else
                    block.gather(from, piece, buf, valid);
                const std::int64_t bytes = (piece + 7) / 8;
                const std::int64_t p = starts[i] + from;
                const unsigned shift = static_cast<unsigned>(p & 7);
                std::uint8_t* out = bits.data() + (p >> 3);
                std::int64_t t = 0;
                if (shift == 0) {
                    const std::int64_t whole = piece >> 3;
                    for (; t < whole; ++t) out[t] |= in[t];
                }
                for (; t < bytes; ++t) {
                    std::uint8_t v = in[t];
                    if (t == bytes - 1 && (piece & 7) != 0)
                        v &= static_cast<std::uint8_t>((1u << (piece & 7)) - 1);
                    out[t] |= static_cast<std::uint8_t>(v << shift);
                    // Only a set bit moves into the next byte, and it is a row
                    // of this task, so the byte is this task's too.
                    const auto carry =
                        static_cast<std::uint8_t>(v >> (8 - shift));
                    if (shift != 0 && carry != 0) out[t + 1] |= carry;
                }
                from += piece;
            }
        }
    });
    return mask_to_indices(bits.data(), n, count);
}

Series mask_index_column(const Series& mask) {
    std::int64_t count = 0;
    BufferView idx = mask_to_indices(*mask.handle(), count);
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = count;
    out->data = std::move(idx);
    return Series{out};
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_filter(const dftu_series* v, const dftu_series* mask) {
    if (mask->type != TypeId::Bool || mask->length != v->length) return nullptr;
    std::int64_t count = 0;
    BufferView sel = dftracer::utils::dataframe::mask_to_indices(*mask, count);
    return make_selection(*v, std::move(sel), count);
}

using dftracer::utils::dataframe::buffer_bytes;

// Gather `base`'s validity bitmap by `idx`; sets `null_count`. A negative index
// gathers a null (the join OUTER-fill sentinel), so validity is materialized
// when the base has nulls OR any index is negative. Null otherwise.
// What one pass over an index list establishes: its largest value, whether
// any is negative (the null sentinel) and whether the non-negative indices
// never decrease (a chunked column then gathers run by run). A frame gather
// computes it once and hands it to every column.
struct IdxInfo {
    std::int64_t top = -1;
    bool has_neg = false;
    bool sorted = false;
    // Rising by exactly one from the first index: the take is a slice.
    bool run = false;
};

template <class Idx>
static IdxInfo scan_indices(const Idx* idx, std::int64_t n) {
    struct Acc {
        std::int64_t top = -1;
        std::int64_t first = -1;
        std::int64_t last = -1;
        bool neg = false;
        bool sorted = true;
        bool run = true;
    };
    const Acc acc = dftracer::utils::dataframe::parallel_reduce<Acc>(
        n, std::int64_t{1} << 16, Acc{},
        [&](std::int64_t b, std::int64_t e) {
            Acc a;
            if (b >= e) return a;
            // With no negative index, one branch-free pass the compiler
            // vectorizes: the bounds, and the count of steps that fall or
            // skip.
            std::int64_t lo = static_cast<std::int64_t>(idx[b]);
            std::int64_t hi = lo;
            std::int64_t falls = 0;
            std::int64_t skips = 0;
            for (std::int64_t i = b + 1; i < e; ++i) {
                const auto v = static_cast<std::int64_t>(idx[i]);
                const auto p = static_cast<std::int64_t>(idx[i - 1]);
                lo = std::min(lo, v);
                hi = std::max(hi, v);
                falls += v < p;
                // Unsigned, so a negative index cannot overflow the step.
                skips += static_cast<std::uint64_t>(v) -
                             static_cast<std::uint64_t>(p) !=
                         1;
            }
            if (lo >= 0) {
                a.top = hi;
                a.first = static_cast<std::int64_t>(idx[b]);
                a.last = static_cast<std::int64_t>(idx[e - 1]);
                a.sorted = falls == 0;
                a.run = skips == 0;
                return a;
            }
            for (std::int64_t i = b; i < e; ++i) {
                const auto v = static_cast<std::int64_t>(idx[i]);
                a.top = std::max(a.top, v);
                if (v < 0) {
                    a.neg = true;
                    continue;
                }
                if (a.first < 0) a.first = v;
                a.sorted &= v >= a.last;
                a.run &= a.last < 0 || (v > a.last && v - a.last == 1);
                a.last = v;
            }
            return a;
        },
        [](Acc a, Acc b) {
            Acc m{std::max(a.top, b.top), a.first,       b.last, a.neg || b.neg,
                  a.sorted && b.sorted,   a.run && b.run};
            if (a.first < 0) {
                m.first = b.first;
                m.last = b.last;
            } else if (b.first < 0) {
                m.last = a.last;
            } else {
                m.sorted = m.sorted && a.last <= b.first;
                m.run = m.run && b.first > a.last && b.first - a.last == 1;
            }
            return m;
        });
    return IdxInfo{acc.top, acc.neg, acc.sorted,
                   n > 0 && !acc.neg && acc.sorted && acc.run};
}

template <class Idx>
static BufferView gather_validity(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, std::int64_t& null_count,
                                  bool has_null_idx) {
    null_count = 0;
    if (!base.validity.block() && !has_null_idx) return {};
    const std::uint8_t* bm =
        base.validity.block() ? base.validity.data() : nullptr;
    auto out = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out), 0, out.size());
    std::uint8_t* ob = writable(out);
    // Whole bytes per task (8 rows), so no two tasks write one byte.
    const std::int64_t bytes = (n + 7) / 8;
    null_count = dftracer::utils::dataframe::parallel_reduce<std::int64_t>(
        bytes, std::int64_t{1} << 13, std::int64_t{0},
        [&](std::int64_t b0, std::int64_t b1) {
            std::int64_t nulls = 0;
            for (std::int64_t i = b0 * 8; i < std::min(n, b1 * 8); ++i) {
                const std::int64_t k = idx[i];
                const bool valid =
                    k >= 0 && (!bm || ((bm[k >> 3] >> (k & 7)) & 1));
                if (valid)
                    ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
                else
                    ++nulls;
            }
            return nulls;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    return out;
}

template <class Idx>
static dftu_series* gather_column(const dftu_series& base, const Idx* idx,
                                  std::int64_t n,
                                  const IdxInfo* known = nullptr);

// String/Binary(/Large): concatenate the selected slices, rebuild offsets at
// the same width as `base` (int32 for String/Binary, int64 for LargeString/
// LargeBinary) - take/gather reproduces the source column reordered, so it
// must not narrow a Large column's offsets.
// Two passes straight into the result's buffers: the lengths become the
// offsets by a prefix sum, then every slice is copied into its exact place,
// so the copy fans out over disjoint ranges and nothing is appended and
// moved again.
// `Off` is the output offset width and `BOff` the base's. A narrow base whose
// gathered bytes pass INT32_MAX gathers again with `Off` int64 into a
// LargeString/LargeBinary column, so the offsets never wrap.
template <class Off, class BOff, class Idx>
static dftu_series* gather_varwidth_w(const dftu_series& base, const Idx* idx,
                                      std::int64_t n, const IdxInfo& info) {
    const BOff* boff =
        reinterpret_cast<const BOff*>(offsets_of<BOff>(base).data());
    const char* bdata = reinterpret_cast<const char*>(base.data.data());

    auto* result = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*result, base);
    if (sizeof(Off) > sizeof(BOff))
        result->type = base.type == TypeId::String ? TypeId::LargeString
                                                   : TypeId::LargeBinary;
    result->encoding = Encoding::Flat;
    result->length = n;
    offsets_of<Off>(*result) =
        new_buffer((static_cast<std::size_t>(n) + 1) * sizeof(Off));
    Off* off = reinterpret_cast<Off*>(writable(offsets_of<Off>(*result)));
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;

    // A run of consecutive rows (a slice, a filter that kept a block) is one
    // rebased offset copy and one data block copy.
    bool contiguous = n > 0 && idx[0] >= 0;
    for (std::int64_t i = 1; contiguous && i < n; ++i)
        contiguous = idx[i] == idx[i - 1] + 1;
    if (contiguous) {
        const BOff first = boff[idx[0]];
        const std::size_t total =
            static_cast<std::size_t>(boff[idx[0] + n] - first);
        dftracer::utils::dataframe::parallel_for(
            n + 1, GRAIN, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i)
                    off[i] = static_cast<Off>(boff[idx[0] + i] - first);
            });
        result->data = new_buffer(total);
        if (total) std::memcpy(writable(result->data), bdata + first, total);
        result->validity =
            gather_validity(base, idx, n, result->null_count, info.has_neg);
        return result;
    }
    // Two passes over task ranges: each task sums its bytes, a scan over the
    // tasks places them, then each task writes its offsets and copies its
    // slices. A short slice copies 16 bytes at once when the source holds
    // them and they stay in the task's own bytes, where its next slices go.
    // Rows read ahead, so the offset and byte misses of a random take
    // overlap instead of following one another.
    constexpr std::int64_t PREFETCH = 16;
    const std::int64_t tasks = (n + GRAIN - 1) / GRAIN;
    dftracer::utils::dstd::Vector<std::int64_t> starts(
        static_cast<std::size_t>(tasks) + 1, 0);
    dftracer::utils::dataframe::parallel_for(
        n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            std::int64_t bytes = 0;
            for (std::int64_t i = b; i < e; ++i) {
                if (i + PREFETCH < e && idx[i + PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        boff + idx[i + PREFETCH]);
                const std::int64_t k = idx[i];
                if (k >= 0)
                    bytes += static_cast<std::int64_t>(boff[k + 1] - boff[k]);
            }
            starts[static_cast<std::size_t>(b / GRAIN) + 1] = bytes;
        });
    for (std::size_t t = 1; t < starts.size(); ++t) starts[t] += starts[t - 1];
    const std::int64_t whole = starts.back();
    if (whole > static_cast<std::int64_t>(std::numeric_limits<Off>::max())) {
        delete result;
        return nullptr;
    }
    const auto total = static_cast<std::size_t>(whole);
    off[n] = static_cast<Off>(whole);
    result->data = new_buffer(total);
    char* dst = reinterpret_cast<char*>(writable(result->data));
    const std::size_t src_bytes = base.data.size();
    constexpr std::size_t WIDE = 16;
    dftracer::utils::dataframe::parallel_for(
        n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            const auto t = static_cast<std::size_t>(b / GRAIN);
            auto at = static_cast<std::size_t>(starts[t]);
            const auto task_end = static_cast<std::size_t>(starts[t + 1]);
            for (std::int64_t i = b; i < e; ++i) {
                if (i + 2 * PREFETCH < e && idx[i + 2 * PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        boff + idx[i + 2 * PREFETCH]);
                if (i + PREFETCH < e && idx[i + PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        bdata + boff[idx[i + PREFETCH]]);
                off[i] = static_cast<Off>(at);
                const std::int64_t k = idx[i];
                if (k < 0) continue;  // negative = null: an empty slice
                const auto from = static_cast<std::size_t>(boff[k]);
                const auto len =
                    static_cast<std::size_t>(boff[k + 1] - boff[k]);
                if (len <= WIDE && at + WIDE <= task_end &&
                    from + WIDE <= src_bytes) {
                    std::uint64_t w[2];
                    std::memcpy(&w[0], bdata + from, 8);
                    std::memcpy(&w[1], bdata + from + 8, 8);
                    std::memcpy(dst + at, &w[0], 8);
                    std::memcpy(dst + at + 8, &w[1], 8);
                } else if (len)
                    std::memcpy(dst + at, bdata + from, len);
                at += len;
            }
        });
    result->validity =
        gather_validity(base, idx, n, result->null_count, info.has_neg);
    return result;
}

template <class Idx>
static dftu_series* gather_varwidth(const dftu_series& base, const Idx* idx,
                                    std::int64_t n, const IdxInfo& info) {
    if (is_wide_offset_type(base.type))
        return gather_varwidth_w<std::int64_t, std::int64_t, Idx>(base, idx, n,
                                                                  info);
    dftu_series* out =
        gather_varwidth_w<std::int32_t, std::int32_t, Idx>(base, idx, n, info);
    return out ? out
               : gather_varwidth_w<std::int64_t, std::int32_t, Idx>(base, idx,
                                                                    n, info);
}

// VIEW: copy the selected 16-byte views and share the data buffers. A
// negative index gathers an all-zero view (null).
template <class Idx>
static dftu_series* gather_view(const dftu_series& base, const Idx* idx,
                                std::int64_t n, const IdxInfo& info) {
    constexpr std::size_t VIEW_BYTES = 16;
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::View;
    out->length = n;
    out->blobs = base.blobs;
    out->data = new_buffer(static_cast<std::size_t>(n) * VIEW_BYTES);
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);
    dftracer::utils::dataframe::parallel_for(
        n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) {
                std::uint8_t* d =
                    dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                if (idx[i] < 0)
                    std::memset(d, 0, VIEW_BYTES);
                else
                    std::memcpy(
                        d, src + static_cast<std::size_t>(idx[i]) * VIEW_BYTES,
                        VIEW_BYTES);
            }
        });
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

// Struct: gather every field column by the same row indices.
template <class Idx>
static dftu_series* gather_struct(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo& info) {
    auto* out = new dftu_series();
    out->type = TypeId::Struct;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->nested.reserve(base.num_fields());
    for (std::size_t i = 0; i < base.num_fields(); ++i)
        out->nested.push_back(
            {adopt_series(gather_column(*base.nested[i].series, idx, n, &info)),
             base.nested[i].name});
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

// List(/LargeList): expand the selected rows to child-row indices (each row's
// sublist), gather the child by them, and rebuild per-row offsets at the same
// width as `base`.
template <class Off, class Idx>
static dftu_series* gather_list_w(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo& info) {
    const Off* boff =
        reinterpret_cast<const Off*>(offsets_of<Off>(base).data());
    // The child index is sized first, so it never grows by doubling.
    std::size_t children = 0;
    for (std::int64_t i = 0; i < n; ++i)
        if (idx[i] >= 0 && boff[idx[i] + 1] > boff[idx[i]])
            children += static_cast<std::size_t>(boff[idx[i] + 1]) -
                        static_cast<std::size_t>(boff[idx[i]]);
    dftracer::utils::dstd::Vector<std::int64_t> child_idx;
    child_idx.reserve(children);
    dftracer::utils::dstd::Vector<Off> offsets{0};
    offsets.reserve(static_cast<std::size_t>(n) + 1);
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t r = idx[i];
        if (r >= 0)  // negative = null: an empty sublist
            for (Off j = boff[r]; j < boff[r + 1]; ++j) child_idx.push_back(j);
        offsets.push_back(static_cast<Off>(child_idx.size()));
    }
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    const std::size_t off_bytes = offsets.size() * sizeof(Off);
    offsets_of<Off>(*out) = new_buffer(off_bytes);
    std::memcpy(writable(offsets_of<Off>(*out)), offsets.data(), off_bytes);
    out->set_child(adopt_series(
        gather_column(*base.child(), child_idx.data(),
                      static_cast<std::int64_t>(child_idx.size()))));
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

template <class Idx>
static dftu_series* gather_list(const dftu_series& base, const Idx* idx,
                                std::int64_t n, const IdxInfo& info) {
    return is_wide_offset_type(base.type)
               ? gather_list_w<std::int64_t, Idx>(base, idx, n, info)
               : gather_list_w<std::int32_t, Idx>(base, idx, n, info);
}

// FixedSizeList: row r is child rows [r * size, (r + 1) * size); a null row
// (a negative index) gathers `size` null child rows, so the child keeps its
// length of n * size.
template <class Idx>
static dftu_series* gather_fixed_list(const dftu_series& base, const Idx* idx,
                                      std::int64_t n, const IdxInfo& info) {
    const std::int64_t size = base.fixed_size();
    if (!base.child() || size < 0) return nullptr;
    dftracer::utils::dstd::Vector<std::int64_t> child_idx(
        static_cast<std::size_t>(n * size));
    for (std::int64_t i = 0; i < n; ++i)
        for (std::int64_t j = 0; j < size; ++j)
            child_idx[static_cast<std::size_t>(i * size + j)] =
                idx[i] >= 0 ? static_cast<std::int64_t>(idx[i]) * size + j : -1;
    dftu_series* child =
        gather_column(*base.child(), child_idx.data(), n * size);
    if (!child) return nullptr;
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    out->set_child(adopt_series(child));
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

// Bool: bit-packed, so a row is a bit, not a byte. A negative index gathers a
// cleared (masked) bit.
template <class Idx>
static dftu_series* gather_bool(const dftu_series& base, const Idx* idx,
                                std::int64_t n, const IdxInfo& info) {
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out->data), 0, out->data.size());
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t k = idx[i];
        if (k >= 0 && ((src[k >> 3] >> (k & 7)) & 1))
            dst[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

// Gather `n` rows of a CONSTANT `v` into a FLAT column: its one value, or a
// null for a negative index or a null row of `v`.
template <class Idx>
static dftu_series* gather_constant(const dftu_series& v, const Idx* idx,
                                    std::int64_t n) {
    dftracer::utils::dstd::Vector<std::int64_t> at(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        at[static_cast<std::size_t>(i)] =
            idx[i] >= 0 && !dftracer::utils::dataframe::cell_is_null(&v, idx[i])
                ? 0
                : -1;
    const dftu_series one = dftracer::utils::dataframe::constant_row(v);
    return gather_column(one, at.data(), n);
}

// The chunks of a CHUNKED column joined into one column: FLAT, or for text the
// view or dictionary layout concat gives.
static dftu_series* rechunk(const dftu_series& v) {
    using dftracer::utils::dataframe::Series;
    dftracer::utils::dstd::Vector<Series> owned;
    owned.reserve(v.nested.size());
    dftracer::utils::dstd::Vector<const Series*> parts;
    parts.reserve(v.nested.size());
    for (const dftu_nested& c : v.nested) {
        // The text join reads no CONSTANT layer, so such a chunk is expanded.
        owned.emplace_back(
            dftracer::utils::dataframe::has_constant_layer(*c.series)
                ? dftu_series_materialize(c.series.get())
                : dftu_series_share(c.series.get()));
        if (!owned.back().valid()) return nullptr;
        parts.push_back(&owned.back());
    }
    dftracer::utils::dstd::Result<dftracer::utils::dataframe::Series> joined =
        dftracer::utils::dataframe::concat_columns(parts);
    return joined ? joined->release() : nullptr;
}

// Non-decreasing indices over a CHUNKED column: each chunk gathers its own run
// of them, and the pieces are the chunks of the result (the piece itself when
// there is one). A negative index (a null row) stays in the run it follows.
// Null when the pieces' types differ, so the caller joins and gathers.
template <class Idx>
static dftu_series* gather_chunked_runs(const dftu_series& base, const Idx* idx,
                                        std::int64_t n, const IdxInfo& info) {
    const auto* starts =
        reinterpret_cast<const std::int64_t*>(base.data.data());
    const std::size_t chunks = base.nested.size();
    struct Run {
        std::int64_t begin, end, top;
        std::size_t chunk;
    };
    dftracer::utils::dstd::Vector<Run> runs;
    if (!info.has_neg) {
        // Sorted with no null slot: a binary search per chunk start finds
        // the runs, not a pass over every index.
        std::int64_t begin = 0;
        for (std::size_t k = 0; k < chunks && begin < n; ++k) {
            const std::int64_t end = static_cast<std::int64_t>(
                std::lower_bound(idx + begin, idx + n, starts[k + 1],
                                 [](Idx a, std::int64_t b) {
                                     return static_cast<std::int64_t>(a) < b;
                                 }) -
                idx);
            if (end > begin)
                runs.push_back(
                    {begin, end, static_cast<std::int64_t>(idx[end - 1]), k});
            begin = end;
        }
    } else {
        std::size_t k = 0;
        std::int64_t begin = 0;
        std::int64_t top = -1;
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t v = idx[i];
            if (v < 0) continue;
            if (v >= starts[k + 1]) {
                if (i > begin) runs.push_back({begin, i, top, k});
                begin = i;
                top = -1;
                while (k + 1 < chunks && v >= starts[k + 1]) ++k;
            }
            top = v;
        }
        if (n > begin) runs.push_back({begin, n, top, k});
    }
    if (runs.empty()) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::SharedPtr<dftu_series>>
        pieces(runs.size());
    // One run at a time, so each gather and each index shift spreads over
    // every thread; a frame has few chunks.
    dftracer::utils::dstd::Vector<Idx> local;
    for (std::size_t r = 0; r < runs.size(); ++r) {
        const Run& run = runs[r];
        const std::int64_t shift = starts[run.chunk];
        const Idx* at = idx + run.begin;
        if (shift != 0) {
            local.resize(static_cast<std::size_t>(run.end - run.begin));
            dftracer::utils::dataframe::parallel_for(
                run.end - run.begin, std::int64_t{1} << 15,
                [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        const Idx v = idx[run.begin + i];
                        local[static_cast<std::size_t>(i)] =
                            v < 0 ? v : static_cast<Idx>(v - shift);
                    }
                });
            at = local.data();
        }
        const IdxInfo run_info{run.top < 0 ? -1 : run.top - shift, info.has_neg,
                               true};
        pieces[r] =
            adopt_series(gather_column(*base.nested[run.chunk].series, at,
                                       run.end - run.begin, &run_info));
    }
    for (const auto& p : pieces)
        if (!p || p->type != pieces.front()->type) return nullptr;
    if (pieces.size() == 1) return new dftu_series(*pieces.front());
    return dftracer::utils::dataframe::make_chunked(std::move(pieces));
}

// The chunk holding a row of a CHUNKED column: a table keyed by the high bits
// of the row names a chunk at or before it, and a short forward walk lands on
// it (no binary search per row).
class ChunkLocator {
   public:
    explicit ChunkLocator(const dftu_series& base)
        : starts_(reinterpret_cast<const std::int64_t*>(base.data.data())) {
        const std::size_t chunks = base.nested.size();
        while ((starts_[chunks] >> shift_) >
               static_cast<std::int64_t>(chunks) * 4)
            ++shift_;
        first_.resize(static_cast<std::size_t>(starts_[chunks] >> shift_) + 1);
        for (std::size_t b = 0, c = 0; b < first_.size(); ++b) {
            while (c + 1 < chunks &&
                   starts_[c + 1] <= static_cast<std::int64_t>(b << shift_))
                ++c;
            first_[b] = static_cast<std::uint32_t>(c);
        }
    }
    std::int64_t locate(std::int64_t v, std::size_t& c) const {
        c = first_[static_cast<std::size_t>(v >> shift_)];
        while (v >= starts_[c + 1]) ++c;
        return v - starts_[c];
    }

   private:
    const std::int64_t* starts_;
    int shift_ = 0;
    dftracer::utils::dstd::Vector<std::uint32_t> first_;
};

// Any indices over a CHUNKED String or Binary column whose chunks are FLAT
// (int32 offsets), VIEW, or DICTIONARY over either: a VIEW column whose views
// point into the chunks' own buffers, so no string bytes are copied. Null for
// any other layout.
// `at(i)` is the source row of output row i, or a negative value for null.
template <class At>
static dftu_series* gather_chunked_text(const dftu_series& base, At at,
                                        std::int64_t n) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t VIEW_INLINE = 12;
    if (base.type != TypeId::String && base.type != TypeId::Binary)
        return nullptr;
    struct Src {
        const dftu_series* chunk = nullptr;
        const dftu_series* text = nullptr;
        const std::int32_t* codes = nullptr;
        std::int32_t blob_base = 0;
    };
    const std::size_t chunks = base.nested.size();
    // All-dictionary chunks join into one dictionary whose gather moves only
    // the int32 codes, which is cheaper than writing 16-byte views.
    bool all_dictionary = true;
    for (const dftu_nested& c : base.nested)
        all_dictionary &= c.series->encoding == Encoding::Dictionary;
    if (all_dictionary) return nullptr;
    dftracer::utils::dstd::Vector<Src> srcs(chunks);
    auto blobs = dftracer::utils::dstd::make_shared<
        dftracer::utils::dstd::Vector<BufferView>>();
    for (std::size_t c = 0; c < chunks; ++c) {
        Src& src = srcs[c];
        src.chunk = base.nested[c].series.get();
        src.text = src.chunk;
        if (src.chunk->encoding == Encoding::Dictionary) {
            if (!src.chunk->child() || !src.chunk->data.block()) return nullptr;
            src.codes =
                reinterpret_cast<const std::int32_t*>(src.chunk->data.data());
            src.text = src.chunk->child().get();
        }
        const dftu_series& t = *src.text;
        src.blob_base = static_cast<std::int32_t>(blobs->size());
        if (t.encoding == Encoding::Flat) {
            if (!t.offsets.block() || t.wide_offsets()) return nullptr;
            if (t.data.block())
                blobs->push_back(t.data);
            else
                blobs->push_back(new_buffer(0));
        } else if (t.encoding == Encoding::View) {
            if (!t.data.block()) return nullptr;
            if (t.blobs)
                for (const auto& b : *t.blobs) blobs->push_back(b);
        } else {
            return nullptr;
        }
        if (blobs->size() >
            static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
            return nullptr;
    }
    const ChunkLocator locator(base);
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::View;
    out->length = n;
    out->blobs = std::move(blobs);
    out->data = new_buffer(static_cast<std::size_t>(n) * VIEW_BYTES);
    auto valid = new_buffer(static_cast<std::size_t>((n + 7) / 8));
    std::uint8_t* dst = writable(out->data);
    std::uint8_t* vbits = writable(valid);
    constexpr std::int64_t BLOCK = std::int64_t{1} << 13;
    const std::int64_t blocks = (n + BLOCK - 1) / BLOCK;
    dftracer::utils::dstd::Vector<std::int64_t> nulls(
        static_cast<std::size_t>(blocks), 0);
    auto is_null = [](const dftu_series& c, std::int64_t r) {
        return c.validity.block() &&
               !((c.validity.data()[r >> 3] >> (r & 7)) & 1);
    };
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                const std::int64_t lo = blk * BLOCK;
                const std::int64_t hi = std::min(n, lo + BLOCK);
                std::memset(vbits + (lo >> 3), 0,
                            static_cast<std::size_t>((hi - lo + 7) / 8));
                std::int64_t blk_nulls = 0;
                std::size_t c = 0;
                for (std::int64_t i = lo; i < hi; ++i) {
                    std::uint8_t* d =
                        dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                    std::memset(d, 0, VIEW_BYTES);
                    const std::int64_t v = static_cast<std::int64_t>(at(i));
                    bool present = v >= 0;
                    if (present) {
                        std::int64_t r = locator.locate(v, c);
                        const Src& src = srcs[c];
                        if (is_null(*src.chunk, r)) {
                            present = false;
                        } else {
                            if (src.codes) r = src.codes[r];
                            const dftu_series& t = *src.text;
                            if (r < 0 || is_null(t, r)) {
                                present = false;
                            } else if (t.encoding == Encoding::View) {
                                std::memcpy(d,
                                            t.data.data() +
                                                static_cast<std::size_t>(r) *
                                                    VIEW_BYTES,
                                            VIEW_BYTES);
                                const auto decoded = decode_view<false>(d);
                                if (decoded.size > VIEW_INLINE) {
                                    const std::int32_t index =
                                        decoded.buffer_index + src.blob_base;
                                    std::memcpy(d + 8, &index, sizeof(index));
                                }
                            } else {
                                const auto* off =
                                    reinterpret_cast<const std::int32_t*>(
                                        t.offsets.data());
                                const std::int32_t size = off[r + 1] - off[r];
                                const char* bytes =
                                    t.data.block()
                                        ? reinterpret_cast<const char*>(
                                              t.data.data()) +
                                              off[r]
                                        : nullptr;
                                std::memcpy(d, &size, sizeof(size));
                                if (size <= VIEW_INLINE) {
                                    if (size > 0)
                                        std::memcpy(
                                            d + 4, bytes,
                                            static_cast<std::size_t>(size));
                                } else {
                                    std::memcpy(d + 4, bytes, 4);
                                    std::memcpy(d + 8, &src.blob_base, 4);
                                    std::memcpy(d + 12, &off[r], 4);
                                }
                            }
                        }
                    }
                    if (present)
                        vbits[i >> 3] |=
                            static_cast<std::uint8_t>(1u << (i & 7));
                    else
                        ++blk_nulls;
                }
                nulls[static_cast<std::size_t>(blk)] = blk_nulls;
            }
        });
    for (std::int64_t k : nulls) out->null_count += k;
    if (out->null_count > 0) out->validity = std::move(valid);
    return out;
}

// Any indices over a CHUNKED column of FLAT fixed-width chunks: one FLAT
// column read through the chunk lookup, with no join of the chunks. Null for
// any other layout.
template <class Idx>
static dftu_series* gather_chunked_lookup(const dftu_series& base,
                                          const Idx* idx, std::int64_t n,
                                          const IdxInfo& info) {
    // Past a quarter of the rows, joining the chunks and gathering once is
    // faster than a chunk lookup per row.
    if (n >= base.length / 4) return nullptr;
    const TypeId kind = narrow_varwidth_type(base.type);
    if (kind == TypeId::String || kind == TypeId::Binary ||
        base.type == TypeId::Struct || kind == TypeId::List ||
        base.type == TypeId::Bool)
        return nullptr;
    const std::size_t width =
        byte_width(base.type, base.fixed_size()).value_or(0);
    if (width == 0) return nullptr;
    const std::size_t chunks = base.nested.size();
    dftracer::utils::dstd::Vector<const std::uint8_t*> data(chunks);
    dftracer::utils::dstd::Vector<const std::uint8_t*> bitmaps(chunks);
    bool any_validity = false;
    for (std::size_t c = 0; c < chunks; ++c) {
        const dftu_series& chunk = *base.nested[c].series;
        if (chunk.encoding != Encoding::Flat || !chunk.data.block())
            return nullptr;
        data[c] = chunk.data.data();
        bitmaps[c] = chunk.validity.block() ? chunk.validity.data() : nullptr;
        any_validity |= static_cast<bool>(chunk.validity.block());
    }
    const ChunkLocator locator(base);
    auto locate = [&](std::int64_t v, std::size_t& c) {
        return locator.locate(v, c);
    };

    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = new_buffer(static_cast<std::size_t>(n) * width);
    std::uint8_t* dst = writable(out->data);
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    auto read_as = [&](auto tag) {
        using T = decltype(tag);
        T* d = reinterpret_cast<T*>(dst);
        dftracer::utils::dataframe::parallel_for(
            n, GRAIN, [&](std::int64_t b, std::int64_t e) {
                std::size_t c = 0;
                for (std::int64_t i = b; i < e; ++i) {
                    const std::int64_t v = idx[i];
                    if (v < 0) {
                        d[i] = T{};
                        continue;
                    }
                    const std::int64_t row = locate(v, c);
                    T cell;
                    std::memcpy(&cell, data[c] + row * sizeof(T), sizeof(T));
                    d[i] = cell;
                }
            });
    };
    if (width == 8) {
        read_as(std::uint64_t{});
    } else if (width == 4) {
        read_as(std::uint32_t{});
    } else {
        dftracer::utils::dataframe::parallel_for(
            n, GRAIN, [&](std::int64_t b, std::int64_t e) {
                std::size_t c = 0;
                for (std::int64_t i = b; i < e; ++i) {
                    std::uint8_t* cell =
                        dst + static_cast<std::size_t>(i) * width;
                    const std::int64_t v = idx[i];
                    if (v < 0) {
                        std::memset(cell, 0, width);
                        continue;
                    }
                    const std::int64_t row = locate(v, c);
                    std::memcpy(cell,
                                data[c] + static_cast<std::size_t>(row) * width,
                                width);
                }
            });
    }
    if (!any_validity && !info.has_neg) return out;
    auto valid = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(valid), 0, valid.size());
    std::uint8_t* ob = writable(valid);
    const std::int64_t bytes = (n + 7) / 8;
    out->null_count = dftracer::utils::dataframe::parallel_reduce<std::int64_t>(
        bytes, std::int64_t{1} << 13, std::int64_t{0},
        [&](std::int64_t b0, std::int64_t b1) {
            std::int64_t nulls = 0;
            std::size_t c = 0;
            for (std::int64_t i = b0 * 8; i < std::min(n, b1 * 8); ++i) {
                bool is_valid = idx[i] >= 0;
                if (is_valid) {
                    const std::int64_t local = locate(idx[i], c);
                    is_valid = !bitmaps[c] ||
                               ((bitmaps[c][local >> 3] >> (local & 7)) & 1);
                }
                if (is_valid)
                    ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
                else
                    ++nulls;
            }
            return nulls;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    out->validity = std::move(valid);
    return out;
}

// Gather `n` rows of a FLAT `base` at row indices `idx`, recursively for nested
// types. Propagates validity. Returns null for a base with no gatherable
// buffer.
template <class Idx>
static dftu_series* gather_column(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo* known) {
    // A negative index is the null sentinel; past the end is a caller error,
    // not a read of whatever lies there.
    const IdxInfo info = known ? *known : scan_indices(idx, n);
    if (info.top >= base.length) return nullptr;
    // The identity gather (every row, in order: a join whose left side all
    // matched, a filter that kept everything) is the column itself.
    if (n == base.length && n > 0 && idx[0] == 0 && idx[n - 1] == n - 1) {
        bool identity = true;
        for (std::int64_t i = 1; identity && i < n; ++i) identity = idx[i] == i;
        if (identity) return dftu_series_share(&base);
    }
    if (base.is_chunked()) {
        if (n == 0)
            return gather_column(*base.nested.front().series, idx, 0, &info);
        dftu_series* out =
            info.sorted ? gather_chunked_runs(base, idx, n, info) : nullptr;
        if (!out && !info.sorted)
            out = gather_chunked_text(
                base, [idx](std::int64_t i) { return idx[i]; }, n);
        if (!out && !info.sorted)
            out = gather_chunked_lookup(base, idx, n, info);
        if (out) return out;
        const auto one = adopt_series(rechunk(base));
        if (!one) return nullptr;
        return gather_column(*one, idx, n, &info);
    }
    if (base.encoding == Encoding::Constant)
        return gather_constant(base, idx, n);
    if (base.encoding == Encoding::Selection && base.child()) {
        const auto resolved = resolve_through(base, idx, n);
        return gather_column(
            *base.child(),
            reinterpret_cast<const std::int64_t*>(resolved.data()), n);
    }
    if (base.encoding == Encoding::Dictionary && base.child()) {
        dftu_series codes;
        codes.type = TypeId::Int32;
        codes.encoding = Encoding::Flat;
        codes.length = base.length;
        codes.null_count = base.null_count;
        codes.data = base.data;
        codes.validity = base.validity;
        dftu_series* out = gather_column(codes, idx, n, &info);
        if (!out) return nullptr;
        dftracer::utils::dataframe::adopt_type_from(*out, base);
        out->encoding = Encoding::Dictionary;
        out->set_child(base.child());
        return out;
    }
    if (base.encoding == Encoding::View) return gather_view(base, idx, n, info);
    const TypeId base_kind = narrow_varwidth_type(base.type);
    if (base_kind == TypeId::String || base_kind == TypeId::Binary)
        return gather_varwidth(base, idx, n, info);
    if (base.type == TypeId::Struct) return gather_struct(base, idx, n, info);
    if (base_kind == TypeId::List || base.type == TypeId::Map)
        return gather_list(base, idx, n, info);
    if (base.type == TypeId::FixedSizeList)
        return gather_fixed_list(base, idx, n, info);
    if (base.type == TypeId::Bool) return gather_bool(base, idx, n, info);

    const std::size_t width =
        byte_width(base.type, base.fixed_size()).value_or(0);
    if (width == 0) return nullptr;

    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = new_buffer(static_cast<std::size_t>(n) * width);
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);

    // Contiguous ascending indices (head/tail/slice, and any filter that keeps
    // a run of rows) collapse to a single block copy. The check short-circuits
    // on the first gap, so random indices pay only O(1) before falling through.
    bool contiguous = n > 0 && idx[0] >= 0;
    for (std::int64_t i = 1; contiguous && i < n; ++i)
        contiguous = idx[i] == idx[i - 1] + 1;
    if (contiguous && idx[n - 1] < base.length) {
        std::memcpy(dst, src + static_cast<std::size_t>(idx[0]) * width,
                    static_cast<std::size_t>(n) * width);
    } else {
        // Random gather: disjoint output slices, read-only source. Latency-
        // bound (random reads), so fanning out hides the misses. Runs serial
        // below the grain (the seam's dispatch guards small n).
        // The 8- and 4-byte widths (every Int64 / Float64 / Int32 column)
        // gather as typed loads and stores; the rest copies `width` bytes.
        auto gather_as = [&](auto tag) {
            using T = decltype(tag);
            const T* s = reinterpret_cast<const T*>(src);
            T* d = reinterpret_cast<T*>(dst);
            dftracer::utils::dataframe::parallel_for(
                n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        if (i + 16 < e && idx[i + 16] >= 0)
                            dftracer::utils::dstd::bits::prefetch_read(
                                s + idx[i + 16]);
                        d[i] = idx[i] < 0 ? T{} : s[idx[i]];
                    }
                });
        };
        if (width == 8) {
            gather_as(std::uint64_t{});
        } else if (width == 4) {
            gather_as(std::uint32_t{});
        } else {
            dftracer::utils::dataframe::parallel_for(
                n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        if (idx[i] < 0)  // negative = null: zero the cell
                            std::memset(
                                dst + static_cast<std::size_t>(i) * width, 0,
                                width);
                        else
                            std::memcpy(
                                dst + static_cast<std::size_t>(i) * width,
                                src + static_cast<std::size_t>(idx[i]) * width,
                                width);
                    }
                });
        }
    }
    out->validity =
        gather_validity(base, idx, n, out->null_count, info.has_neg);
    return out;
}

namespace {

// `v` as a FLAT column of offsets, 64-bit when `wide_type` is a Large type or
// the bytes need them. With `rows`, only the `count` rows of `v` at `rows`
// (of a `v` with no validity), in their order; a `v` with validity gives null.
dftu_series* materialize_view(const dftu_series& v, TypeId wide_type,
                              const std::int64_t* rows = nullptr,
                              std::int64_t count = -1) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t INLINE_BYTES = 12;
    if (count >= 0 && v.validity.block()) return nullptr;
    const std::int64_t n = count >= 0 ? count : v.length;
    const std::uint8_t* views = v.data.data();
    auto row = [&](std::int64_t i) { return rows ? rows[i] : i; };
    auto size_of = [&](std::int64_t i) {
        std::int32_t size;
        std::memcpy(&size,
                    views + static_cast<std::size_t>(row(i)) * VIEW_BYTES,
                    sizeof(size));
        return size;
    };
    auto valid = [&](std::int64_t i) {
        return !v.validity.block() ||
               ((v.validity.data()[i >> 3] >> (i & 7)) & 1);
    };
    // Bytes per block in parallel, a prefix over the blocks, then each block
    // copies its rows from its own start.
    constexpr std::int64_t BLOCK = std::int64_t{1} << 15;
    const std::int64_t blocks = (n + BLOCK - 1) / BLOCK;
    dftracer::utils::dstd::Vector<std::uint64_t> start(
        static_cast<std::size_t>(blocks) + 1, 0);
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                std::uint64_t sum = 0;
                const std::int64_t hi = std::min(n, (blk + 1) * BLOCK);
                for (std::int64_t i = blk * BLOCK; i < hi; ++i)
                    if (valid(i)) sum += static_cast<std::uint32_t>(size_of(i));
                start[static_cast<std::size_t>(blk) + 1] = sum;
            }
        });
    for (std::size_t b = 1; b < start.size(); ++b) start[b] += start[b - 1];
    const std::uint64_t total = start.back();
    const bool wide = is_wide_offset_type(wide_type) ||
                      total > static_cast<std::uint64_t>(INT32_MAX);

    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, v);
    if (wide)
        out->type = v.type == TypeId::String || v.type == TypeId::LargeString
                        ? TypeId::LargeString
                        : TypeId::LargeBinary;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->validity = v.validity;
    out->null_count = v.null_count;
    out->data = new_buffer(static_cast<std::size_t>(total));
    out->offsets =
        new_buffer((static_cast<std::size_t>(n) + 1) *
                   (wide ? sizeof(std::int64_t) : sizeof(std::int32_t)));
    std::uint8_t* dst = writable(out->data);
    std::uint8_t* offs = writable(out->offsets);
    auto put_offset = [&](std::int64_t i, std::uint64_t pos) {
        if (wide)
            reinterpret_cast<std::int64_t*>(offs)[i] =
                static_cast<std::int64_t>(pos);
        else
            reinterpret_cast<std::int32_t*>(offs)[i] =
                static_cast<std::int32_t>(pos);
    };
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                std::uint64_t pos = start[static_cast<std::size_t>(blk)];
                const std::int64_t hi = std::min(n, (blk + 1) * BLOCK);
                for (std::int64_t i = blk * BLOCK; i < hi; ++i) {
                    put_offset(i, pos);
                    if (!valid(i)) continue;
                    const std::uint8_t* view =
                        views + static_cast<std::size_t>(row(i)) * VIEW_BYTES;
                    const auto decoded = decode_view(view);
                    const std::int32_t size = decoded.size;
                    const std::uint8_t* src = decoded.inline_data;
                    if (size > INLINE_BYTES)
                        src = (*v.blobs)[static_cast<std::size_t>(
                                             decoded.buffer_index)]
                                  .data() +
                              decoded.offset;
                    if (size > 0)
                        std::memcpy(dst + pos, src,
                                    static_cast<std::size_t>(size));
                    pos += static_cast<std::uint32_t>(size);
                }
            }
        });
    put_offset(n, total);
    return out;
}

}  // namespace

dftu_series* dftu_series_materialize(const dftu_series* v) {
    if (v->encoding == Encoding::Flat) return new dftu_series(*v);
    if (v->is_chunked()) {
        dftu_series* one = rechunk(*v);
        if (!one) return nullptr;
        if (one->encoding == Encoding::Flat) return one;
        // The joined text is a VIEW of the narrow type; it keeps the chunks'
        // Large type, which the column's schema already names.
        dftu_series* flat = one->encoding == Encoding::View
                                ? materialize_view(*one, v->type)
                                : dftu_series_materialize(one);
        dftu_series_free(one);
        return flat;
    }
    if (v->encoding == Encoding::View) return materialize_view(*v, v->type);
    if (v->encoding == Encoding::Constant) {
        dftracer::utils::dstd::Vector<std::int64_t> every(
            static_cast<std::size_t>(v->length));
        for (std::int64_t i = 0; i < v->length; ++i)
            every[static_cast<std::size_t>(i)] = i;
        return gather_constant(*v, every.data(), v->length);
    }
    if ((v->encoding != Encoding::Selection &&
         v->encoding != Encoding::Dictionary) ||
        !v->child())
        return nullptr;

    const dftu_series& base = *v->child();
    // The selected views first, then only those rows are flattened.
    if (base.encoding == Encoding::View && v->encoding == Encoding::Selection &&
        !v->validity.block() && (v->length == 0 || v->data.block())) {
        const dftracer::utils::dstd::SharedPtr<dftu_series> rows =
            adopt_series(gather_column(
                base, reinterpret_cast<const std::int64_t*>(v->data.data()),
                v->length));
        if (!rows) return nullptr;
        rows->params = v->params;  // a JSON mark set on the selection
        return dftu_series_materialize(rows.get());
    }
    if (base.encoding != Encoding::Flat) {
        dftracer::utils::dstd::SharedPtr<dftu_series> flat_base =
            adopt_series(dftu_series_materialize(&base));
        if (!flat_base) return nullptr;
        dftu_series with_flat_base(*v);
        with_flat_base.set_child(std::move(flat_base));
        return dftu_series_materialize(&with_flat_base);
    }

    // A null row of the view itself (a dictionary's code for a null value) is
    // null in the result, whatever the base entry the code points at holds.
    auto with_own_nulls = [&](dftu_series* out) {
        if (!out || !v->validity.block()) return out;
        const std::int64_t n = out->length;
        const std::size_t bytes = static_cast<std::size_t>((n + 7) / 8);
        auto bits = new_buffer(bytes);
        const std::uint8_t* own = v->validity.data();
        const std::uint8_t* gathered =
            out->validity.block() ? out->validity.data() : nullptr;
        for (std::size_t k = 0; k < bytes; ++k)
            writable(bits)[k] = static_cast<std::uint8_t>(
                (gathered ? gathered[k] : 0xFF) & own[k]);
        std::int64_t valid = 0;
        for (std::int64_t i = 0; i < n; ++i)
            valid += (bits.data()[i >> 3] >> (i & 7)) & 1;
        out->validity = std::move(bits);
        out->null_count = n - valid;
        return out;
    };

    // Arrow lets an index under a null row hold any value, so with own nulls
    // the indices are copied with -1 (a null row) there before the gather.
    if (v->validity.block() && v->null_count > 0) {
        const std::uint8_t* own = v->validity.data();
        const bool wide = v->encoding == Encoding::Selection;
        dftracer::utils::dstd::Vector<std::int64_t> idx(
            static_cast<std::size_t>(v->length));
        for (std::int64_t i = 0; i < v->length; ++i) {
            const std::int64_t at =
                wide ? reinterpret_cast<const std::int64_t*>(v->data.data())[i]
                     : reinterpret_cast<const std::int32_t*>(v->data.data())[i];
            const bool valid = (own[i >> 3] >> (i & 7)) & 1;
            // A SELECTION's -1 is a null row as well; a DICTIONARY has none.
            if (valid && (at >= base.length || (at < 0 && !wide)))
                return nullptr;
            idx[static_cast<std::size_t>(i)] = valid ? at : -1;
        }
        // Every own null row is -1 here, so the gather sets those nulls.
        return gather_column(base, idx.data(), v->length);
    }
    if (v->encoding == Encoding::Selection) {
        const std::int64_t* idx =
            reinterpret_cast<const std::int64_t*>(v->data.data());
        return with_own_nulls(gather_column(base, idx, v->length));
    }
    // Dictionary codes are int32 (they index a small distinct-value set);
    // the gather reads them as they are, after a check that none is negative,
    // which the gather would read as a null row.
    const std::int32_t* codes =
        reinterpret_cast<const std::int32_t*>(v->data.data());
    const IdxInfo info = scan_indices(codes, v->length);
    if (info.has_neg) return nullptr;
    return with_own_nulls(gather_column(base, codes, v->length, &info));
}

namespace dftracer::utils::dataframe {
Series select_rows(const Series& v, dstd::Span<const std::int64_t> indices) {
    return Series{make_selection(*v.handle(), indices)};
}
dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 dstd::Span<const std::int64_t> indices) {
    BufferView shared = index_buffer(indices);
    const auto n = static_cast<std::int64_t>(indices.size());
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns)
        out.emplace_back(make_selection(*c.handle(), shared, n));
    return out;
}
Series view_rows(const Series& c) {
    const dftu_series& h = *c.handle();
    if (h.encoding != Encoding::Selection || h.validity.block() || !h.child() ||
        h.child()->encoding != Encoding::View ||
        (h.length > 0 && !h.data.block()))
        return c.share();
    Series out{gather_column(
        *h.child(), reinterpret_cast<const std::int64_t*>(h.data.data()),
        h.length)};
    if (out.valid()) out.handle()->params = h.params;
    return out;
}

dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 const Series& positions) {
    const dftu_series& p = *positions.handle();
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns)
        out.emplace_back(make_selection(*c.handle(), p.data, p.length, true));
    return out;
}
}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_take(const dftu_series* v, const std::int64_t* idx,
                              std::int64_t n) {
    return gather_column(*v, idx, n);
}

namespace {

// A null condition is false (SQL CASE: a NULL test takes the ELSE arm).
bool mask_bit(const dftu_series& m, std::int64_t i) {
    if (!own_valid(m, i)) return false;
    const std::uint8_t* b = m.data.data();
    return (b[i >> 3] & (1u << (i & 7))) != 0;
}

// Per-row pick between two nested columns of one type: both columns are
// joined (a copy of every row of both), then the picked rows are taken (a
// second copy). Null when the two columns differ in their nested types, field
// names included: the join would otherwise merge two structs by field name.
dftu_series* where_nested(const dftu_series& mask, const dftu_series& a,
                          const dftu_series& b, std::int64_t n) {
    using dftracer::utils::dataframe::Series;
    const Series sa{new dftu_series(a)};
    const Series sb{new dftu_series(b)};
    if (sa.data_type() != sb.data_type()) return nullptr;
    const Series* parts[2] = {&sa, &sb};
    auto joined = dftracer::utils::dataframe::concat_columns(
        dftracer::utils::dstd::Span<const Series* const>(parts, 2));
    if (!joined) return nullptr;
    dftracer::utils::dstd::Vector<std::int64_t> pick(
        static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        pick[static_cast<std::size_t>(i)] = mask_bit(mask, i) ? i : n + i;
    return dftu_series_take(joined->handle(), pick.data(), n);
}

// Per-row pick between two FLAT columns of one type. The validity bit follows
// the picked side, so a null on the other side never leaks through.
BufferView where_validity(const dftu_series& m, const dftu_series& a,
                          const dftu_series& b, std::int64_t n,
                          std::int64_t& null_count) {
    null_count = 0;
    if (!a.validity.block() && !b.validity.block()) return {};
    auto out = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out), 0, out.size());
    std::uint8_t* ob = writable(out);
    for (std::int64_t i = 0; i < n; ++i) {
        const bool valid = mask_bit(m, i) ? own_valid(a, i) : own_valid(b, i);
        if (valid)
            ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            ++null_count;
    }
    return out;
}

template <class Off, class BOff>
dftu_series* where_varwidth(const dftu_series& m, const dftu_series& a,
                            const dftu_series& b, std::int64_t n) {
    const BOff* ao = reinterpret_cast<const BOff*>(offsets_of<BOff>(a).data());
    const BOff* bo = reinterpret_cast<const BOff*>(offsets_of<BOff>(b).data());
    const char* ad = reinterpret_cast<const char*>(a.data.data());
    const char* bd = reinterpret_cast<const char*>(b.data.data());
    dftracer::utils::dstd::Vector<Off> offsets{0};
    offsets.reserve(static_cast<std::size_t>(n) + 1);
    dftracer::utils::dstd::String out;
    for (std::int64_t i = 0; i < n; ++i) {
        if (mask_bit(m, i))
            out.append(ad + ao[i], static_cast<std::size_t>(ao[i + 1] - ao[i]));
        else
            out.append(bd + bo[i], static_cast<std::size_t>(bo[i + 1] - bo[i]));
        if (sizeof(Off) == sizeof(std::int32_t) &&
            !fits_int32_offsets(out.size()))
            return nullptr;
        offsets.push_back(static_cast<Off>(out.size()));
    }
    auto* r = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*r, a);
    if (sizeof(Off) > sizeof(BOff))
        r->type = a.type == TypeId::String ? TypeId::LargeString
                                           : TypeId::LargeBinary;
    r->encoding = Encoding::Flat;
    r->length = n;
    offsets_of<Off>(*r) =
        copy_buffer(offsets.data(), offsets.size() * sizeof(Off));
    r->data = copy_buffer(out.data(), out.size());
    r->validity = where_validity(m, a, b, n, r->null_count);
    return r;
}

}  // namespace

namespace {

// A flat column of `n` rows typed like `a`, its buffers still to fill.
dftu_series* new_where_flat(const dftu_series& a, std::int64_t n) {
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, a);
    out->encoding = Encoding::Flat;
    out->length = n;
    return out;
}

// Calls `copy(src, i)` for each row, with the buffer of `fa` where the mask is
// set and of `fb` where it is not.
template <class Copy>
void select_rows(const dftu_series& mask, const dftu_series& fa,
                 const dftu_series& fb, std::int64_t n, Copy&& copy) {
    const std::uint8_t* ad = fa.data.data();
    const std::uint8_t* bd = fb.data.data();
    for (std::int64_t i = 0; i < n; ++i) copy(mask_bit(mask, i) ? ad : bd, i);
}

}  // namespace

dftu_series* dftu_series_where(const dftu_series* mask, const dftu_series* a,
                               const dftu_series* b) {
    if (!mask || !a || !b) return nullptr;
    DFTU_FLAT_OPERAND(mask, flat_m, dftu_series_where(flat_m, a, b));
    if (mask->type != TypeId::Bool || mask->encoding != Encoding::Flat)
        return nullptr;
    const std::int64_t n = mask->length;
    if (a->length != n || b->length != n || a->type != b->type ||
        !a->params.same(a->type, b->params))
        return nullptr;
    dftu_series* fa = dftu_series_materialize(a);
    dftu_series* fb = dftu_series_materialize(b);
    if (!fa || !fb) {
        if (fa) dftu_series_free(fa);
        if (fb) dftu_series_free(fb);
        return nullptr;
    }
    dftu_series* out = nullptr;
    const TypeId kind = narrow_varwidth_type(fa->type);
    if (kind == TypeId::String || kind == TypeId::Binary) {
        if (is_wide_offset_type(fa->type)) {
            out =
                where_varwidth<std::int64_t, std::int64_t>(*mask, *fa, *fb, n);
        } else {
            out =
                where_varwidth<std::int32_t, std::int32_t>(*mask, *fa, *fb, n);
            if (!out)
                out = where_varwidth<std::int64_t, std::int32_t>(*mask, *fa,
                                                                 *fb, n);
        }
    } else if (fa->type == TypeId::Bool) {
        out = new_where_flat(*fa, n);
        out->data = new_buffer(buffer_bytes(TypeId::Bool, n));
        std::memset(writable(out->data), 0, out->data.size());
        std::uint8_t* dst = writable(out->data);
        select_rows(
            *mask, *fa, *fb, n, [&](const std::uint8_t* src, std::int64_t i) {
                if (src[i >> 3] & (1u << (i & 7)))
                    dst[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
            });
        out->validity = where_validity(*mask, *fa, *fb, n, out->null_count);
    } else if (const std::size_t width =
                   byte_width(fa->type, fa->fixed_size()).value_or(0);
               width != 0 && fa->type != TypeId::Struct &&
               kind != TypeId::List) {
        out = new_where_flat(*fa, n);
        out->data = new_buffer(static_cast<std::size_t>(n) * width);
        std::uint8_t* dst = writable(out->data);
        select_rows(
            *mask, *fa, *fb, n, [&](const std::uint8_t* src, std::int64_t i) {
                std::memcpy(dst + static_cast<std::size_t>(i) * width,
                            src + static_cast<std::size_t>(i) * width, width);
            });
        out->validity = where_validity(*mask, *fa, *fb, n, out->null_count);
    } else if (is_nested(fa->type)) {
        out = where_nested(*mask, *fa, *fb, n);
    }
    dftu_series_free(fa);
    dftu_series_free(fb);
    return out;
}

namespace dftracer::utils::dataframe {

Series filter(const Series& v, const Series& mask) {
    return Series{dftu_series_filter(v.handle(), mask.handle())};
}

Series materialize(const Series& v) {
    return Series{dftu_series_materialize(v.handle())};
}

namespace {

// A FLAT String or Binary column as 16-byte views into its own data buffer,
// which the result keeps alive: no text byte is copied past the 12 a short
// value holds inline. Null for 64-bit offsets.
dftu_series* flat_text_views(const dftu_series& t) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t VIEW_INLINE = 12;
    if (!t.offsets.block() || t.wide_offsets()) return nullptr;
    const auto* off = reinterpret_cast<const std::int32_t*>(t.offsets.data());
    const std::int64_t n = t.length;
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, t);
    out->encoding = Encoding::View;
    out->params.set_view_of_plain(out->type, true);
    out->length = n;
    out->validity = t.validity;
    out->null_count = t.null_count;
    auto blobs = dftracer::utils::dstd::make_shared<
        dftracer::utils::dstd::Vector<BufferView>>();
    blobs->push_back(t.data.block() ? t.data : new_buffer(0));
    out->blobs = std::move(blobs);
    out->data = new_buffer(static_cast<std::size_t>(n) * VIEW_BYTES);
    std::uint8_t* dst = writable(out->data);
    const auto* bytes =
        t.data.block() ? reinterpret_cast<const char*>(t.data.data()) : nullptr;
    dftracer::utils::dataframe::parallel_for(
        n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) {
                std::uint8_t* d =
                    dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                std::memset(d, 0, VIEW_BYTES);
                const std::int32_t at = off[i];
                const std::int32_t size = off[i + 1] - at;
                std::memcpy(d, &size, sizeof(size));
                if (size <= VIEW_INLINE) {
                    if (size > 0)
                        std::memcpy(d + 4, bytes + at,
                                    static_cast<std::size_t>(size));
                } else {
                    std::memcpy(d + 4, bytes + at, 4);
                    std::memcpy(d + 12, &at, 4);
                }
            }
        });
    return out;
}

}  // namespace

Series text_views(const Series& c) {
    if (!c.valid() || c.is_json()) return Series{};
    const dftu_series& h = *c.handle();
    if (h.type != TypeId::String && h.type != TypeId::Binary) return Series{};
    if (h.encoding == Encoding::View) return c.share();
    // The views are a choice, not a need: under a hard cap that has no room
    // for 16 bytes and a validity bit a row, the column stays as it is.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const auto rows = static_cast<std::size_t>(h.length);
        room = memory::detail::current_pool().try_reserve(rows * 16 +
                                                          (rows + 7) / 8);
        if (!room) return Series{};
    }
    switch (h.encoding) {
        case Encoding::Flat:
            return Series{flat_text_views(h)};
        case Encoding::Chunked: {
            dftu_series* out = gather_chunked_text(
                h, [](std::int64_t i) { return i; }, h.length);
            if (out != nullptr) out->params.set_view_of_plain(out->type, true);
            return Series{out};
        }
        default:
            return Series{};
    }
}

Series take(const Series& v, dstd::Span<const std::int64_t> indices) {
    return Series{dftu_series_take(v.handle(), indices.data(),
                                   static_cast<std::int64_t>(indices.size()))};
}

// One gather per column; a run of rising indices slices each column that
// can be sliced in place. A slice keeps the whole column's buffers alive, so
// only a run of at least 1 / SLICE_SHARE of the column is sliced: what it
// holds is at most SLICE_SHARE times the bytes it shows.
template <class Idx>
static dstd::Vector<Series> take_known(dstd::Span<const Series> columns,
                                       const Idx* idx, std::int64_t n,
                                       const IdxInfo& info) {
    constexpr std::int64_t SLICE_SHARE = 8;
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns) {
        if (info.run && info.top < c.length() &&
            n >= c.length() / SLICE_SHARE + (c.length() % SLICE_SHARE != 0))
            if (dftu_series* v = dftu_series_slice(c.handle(), idx[0], n)) {
                out.emplace_back(v);
                continue;
            }
        out.emplace_back(gather_column(*c.handle(), idx, n, &info));
    }
    return out;
}

Series take_view_text(const Series& v, dstd::Span<const std::int64_t> rows) {
    const dftu_series& h = *v.handle();
    if (h.encoding != Encoding::View || h.validity.block() || !h.data.block())
        return Series{};
    switch (h.type) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            break;
        default:
            return Series{};
    }
    return Series{materialize_view(h, h.type, rows.data(),
                                   static_cast<std::int64_t>(rows.size()))};
}

dstd::Vector<Series> take_all(dstd::Span<const Series> columns,
                              const std::int64_t* idx, std::int64_t n) {
    const IdxInfo info = scan_indices(idx, n);
    return take_known(columns, idx, n, info);
}

dstd::Vector<Series> take_all_ascending(dstd::Span<const Series> columns,
                                        const std::int64_t* idx,
                                        std::int64_t n) {
    assert(std::adjacent_find(idx, idx + n, std::greater_equal<>()) ==
               idx + n &&
           (n == 0 || idx[0] >= 0));
    const IdxInfo info{n > 0 ? idx[n - 1] : -1, false, true,
                       n > 0 && idx[n - 1] - idx[0] == n - 1};
    return take_known(columns, idx, n, info);
}

namespace {

// A FLAT column of 4- or 8-byte cells that a mask filters from its bits.
bool compacts_by_bits(const Series& c) {
    const dftu_series& h = *c.handle();
    if (h.is_chunked() || h.encoding != Encoding::Flat ||
        h.type == TypeId::Bool)
        return false;
    const std::size_t w = byte_width(h.type, h.fixed_size()).value_or(0);
    return w == 4 || w == 8;
}

// The cells of `base` whose bit is set, in row order. A task owns whole
// 64-row words, and its first output slot is the count of kept rows before
// it, which the rising `idx` gives by a binary search. A task that keeps most
// of its rows reads the indices: a bit loop mispredicts once a word.
template <class T, class Idx>
void compact_cells(const T* src, T* dst, const std::uint8_t* bits,
                   std::int64_t n, const Idx* idx, std::int64_t count) {
    constexpr std::int64_t WORD_GRAIN = std::int64_t{1} << 12;
    constexpr std::int64_t DENSE_PERCENT = 40;
    const std::int64_t words = (n + 63) / 64;
    parallel_for(words, WORD_GRAIN, [&](std::int64_t b, std::int64_t e) {
        const Idx* const lo =
            std::lower_bound(idx, idx + count, static_cast<Idx>(b * 64));
        const Idx* const hi =
            e * 64 >= n
                ? idx + count
                : std::lower_bound(lo, idx + count, static_cast<Idx>(e * 64));
        auto k = static_cast<std::size_t>(lo - idx);
        if ((hi - lo) * 100 >= (std::min(e * 64, n) - b * 64) * DENSE_PERCENT) {
            for (const Idx* p = lo; p != hi; ++p) dst[k++] = src[*p];
            return;
        }
        for (std::int64_t w = b; w < e; ++w) {
            const std::int64_t row = w * 64;
            std::uint64_t x = 0;
            const std::int64_t left = std::min<std::int64_t>(64, n - row);
            std::memcpy(&x, bits + w * 8,
                        static_cast<std::size_t>((left + 7) / 8));
            if (left < 64) x &= (std::uint64_t{1} << left) - 1;
            while (x != 0) {
                dst[k++] = src[row + static_cast<std::int64_t>(
                                         dstd::bits::ctz_u64(x))];
                x &= x - 1;
            }
        }
    });
}

template <class Idx>
dftu_series* compact_column(const dftu_series& base, const std::uint8_t* bits,
                            const Idx* idx, std::int64_t count,
                            const IdxInfo& info) {
    const std::size_t w = byte_width(base.type, base.fixed_size()).value_or(0);
    auto* out = new dftu_series();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = count;
    out->data = new_buffer(static_cast<std::size_t>(count) * w);
    if (w == 8)
        compact_cells(reinterpret_cast<const std::uint64_t*>(base.data.data()),
                      reinterpret_cast<std::uint64_t*>(writable(out->data)),
                      bits, base.length, idx, count);
    else
        compact_cells(reinterpret_cast<const std::uint32_t*>(base.data.data()),
                      reinterpret_cast<std::uint32_t*>(writable(out->data)),
                      bits, base.length, idx, count);
    out->validity =
        gather_validity(base, idx, count, out->null_count, info.has_neg);
    return out;
}

}  // namespace

namespace {

template <class Idx>
dstd::Vector<Series> filter_all_of(dstd::Span<const Series> columns,
                                   const std::uint8_t* bits, std::int64_t n,
                                   const Idx* idx, std::int64_t count) {
    assert(std::adjacent_find(idx, idx + count, std::greater_equal<>()) ==
               idx + count &&
           (count == 0 || idx[0] >= 0));
    const IdxInfo info{
        count > 0 ? static_cast<std::int64_t>(idx[count - 1]) : -1, false, true,
        count > 0 && static_cast<std::int64_t>(idx[count - 1]) -
                             static_cast<std::int64_t>(idx[0]) ==
                         count - 1};
    // A run of rows is a slice, which take_known shares.
    if (info.run) return take_known(columns, idx, count, info);
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns) {
        if (c.length() == n && compacts_by_bits(c)) {
            out.emplace_back(
                compact_column(*c.handle(), bits, idx, count, info));
            continue;
        }
        out.emplace_back(gather_column(*c.handle(), idx, count, &info));
    }
    return out;
}

}  // namespace

dstd::Vector<Series> filter_all(dstd::Span<const Series> columns,
                                const std::uint8_t* bits, std::int64_t n,
                                const std::int64_t* idx, std::int64_t count) {
    return filter_all_of(columns, bits, n, idx, count);
}

dstd::Vector<Series> filter_all(dstd::Span<const Series> columns,
                                const std::uint8_t* bits, std::int64_t n,
                                const std::int32_t* idx, std::int64_t count) {
    return filter_all_of(columns, bits, n, idx, count);
}

Series take32(const Series& v, dstd::Span<const std::int32_t> indices) {
    return Series{gather_column(*v.handle(), indices.data(),
                                static_cast<std::int64_t>(indices.size()))};
}

}  // namespace dftracer::utils::dataframe
