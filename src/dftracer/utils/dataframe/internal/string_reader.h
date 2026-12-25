// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_STRING_READER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_STRING_READER_H

#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe {

struct DecodedView {
    std::int32_t size;
    const std::uint8_t* inline_data;
    std::int32_t buffer_index;
    std::int32_t offset;
};

template <bool LoadOffset = true>
DFTRACER_UTILS_ALWAYS_INLINE inline DecodedView decode_view(
    const std::uint8_t* view) noexcept {
    DecodedView decoded{};
    std::memcpy(&decoded.size, view, sizeof(decoded.size));
    decoded.inline_data = view + 4;
    if (decoded.size > 12) {
        std::memcpy(&decoded.buffer_index, view + 8,
                    sizeof(decoded.buffer_index));
        if constexpr (LoadOffset)
            std::memcpy(&decoded.offset, view + 12, sizeof(decoded.offset));
    }
    return decoded;
}

inline bool is_string_column(const dftu_series& v) {
    const TypeId n = narrow_varwidth_type(v.type);
    return n == TypeId::String || n == TypeId::Binary;
}

/// Row `row` of a FLAT or CONSTANT String/Binary(/Large) column, with no
/// validity test. False when the column holds no offsets.
inline bool str_flat_at(const dftu_series* c, std::int64_t row,
                        dstd::StringView& out) {
    if (!c->offsets.block()) return false;
    const char* d = c->data.block()
                        ? reinterpret_cast<const char*>(c->data.data())
                        : nullptr;
    if (c->wide_offsets()) {
        const auto* off =
            reinterpret_cast<const std::int64_t*>(c->offsets.data());
        out = dstd::StringView(
            d + off[row], static_cast<std::size_t>(off[row + 1] - off[row]));
    } else {
        const auto* off =
            reinterpret_cast<const std::int32_t*>(c->offsets.data());
        out = dstd::StringView(
            d + off[row], static_cast<std::size_t>(off[row + 1] - off[row]));
    }
    return true;
}

/// The most bytes of a @ref ShortText, and of a text key in a packed group row.
inline constexpr std::uint32_t SHORT_TEXT_BYTES = 16;
/// The most bytes a 16-byte view holds inline, after its length.
inline constexpr std::uint32_t SHORT_VIEW_BYTES = 12;

/// A string cell of up to 16 bytes as its length and two words of its bytes.
struct ShortText {
    std::uint64_t len, a, b;
    bool operator==(const ShortText& o) const {
        return len == o.len && a == o.a && b == o.b;
    }
};

/// Row `r` of a String/Binary(/Large) column as a @ref ShortText, `views`
/// its 16-byte views or null for flat text; false for a longer value.
DFTRACER_UTILS_ALWAYS_INLINE inline bool short_text(const dftu_series& h,
                                                    const std::uint8_t* views,
                                                    std::int64_t r,
                                                    ShortText& k) {
    std::uint64_t a = 0, b = 0;
    if (views) {
        // Whole words of the inline bytes, the ones past the length masked
        // off: the same words a copy of `len` bytes gives, with no call.
        const std::uint8_t* v = views + static_cast<std::size_t>(r) * 16;
        std::uint32_t len = 0, tail = 0;
        std::memcpy(&len, v, 4);
        if (len > SHORT_VIEW_BYTES) return false;
        std::memcpy(&a, v + 4, 8);
        std::memcpy(&tail, v + 12, 4);
        if (len < 8)
            a = len == 0 ? 0 : a & (~std::uint64_t{0} >> (64 - 8 * len));
        if (len > 8) b = tail & (~std::uint32_t{0} >> (32 - 8 * (len - 8)));
        k = ShortText{len, a, b};
        return true;
    }
    dstd::StringView sv;
    if (!str_flat_at(&h, r, sv)) return false;
    const std::size_t len = sv.size();
    if (len > SHORT_TEXT_BYTES) return false;
    const auto* p = reinterpret_cast<const std::uint8_t*>(sv.data());
    if (p != nullptr && h.data.data() + h.data.size() - p >= 16) {
        // Two whole words inside the buffer, the bytes past the length
        // masked off: the same words the copies below give, with no call.
        std::memcpy(&a, p, 8);
        std::memcpy(&b, p + 8, 8);
        if (len < 8) {
            a = len == 0 ? 0 : a & (~std::uint64_t{0} >> (64 - 8 * len));
            b = 0;
        } else if (len < 16) {
            b = len == 8 ? 0 : b & (~std::uint64_t{0} >> (128 - 8 * len));
        }
    } else {
        if (len) std::memcpy(&a, p, std::min<std::size_t>(len, 8));
        if (len > 8) std::memcpy(&b, p + 8, len - 8);
    }
    k = ShortText{len, a, b};
    return true;
}

/// Row `i` of a String/Binary(/Large) column in any encoding, read in place.
/// Returns false for a null row (own bitmap, a Selection outer-fill index, or
/// a null entry below a Dictionary or Selection). `out` points into the
/// column's buffers.
inline bool str_at(const dftu_series* c, std::int64_t i,
                   dstd::StringView& out) {
    for (;;) {
        if (c->validity.block() &&
            !((c->validity.data()[i >> 3] >> (i & 7)) & 1))
            return false;
        switch (c->encoding) {
            case Encoding::Flat:
            case Encoding::Constant:
                return str_flat_at(c, c->encoding == Encoding::Constant ? 0 : i,
                                   out);
            case Encoding::View: {
                const std::uint8_t* view = c->data.data() + i * 16;
                const DecodedView decoded = decode_view(view);
                if (decoded.size <= 12) {
                    out = dstd::StringView(
                        reinterpret_cast<const char*>(decoded.inline_data),
                        static_cast<std::size_t>(decoded.size));
                    return true;
                }
                out =
                    dstd::StringView(reinterpret_cast<const char*>(
                                         (*c->blobs)[static_cast<std::size_t>(
                                                         decoded.buffer_index)]
                                             .data() +
                                         decoded.offset),
                                     static_cast<std::size_t>(decoded.size));
                return true;
            }
            case Encoding::Dictionary:
                i = reinterpret_cast<const std::int32_t*>(c->data.data())[i];
                c = c->child().get();
                break;
            case Encoding::Selection: {
                const std::int64_t idx =
                    reinterpret_cast<const std::int64_t*>(c->data.data())[i];
                if (idx < 0) return false;
                i = idx;
                c = c->child().get();
                break;
            }
            case Encoding::Chunked: {
                std::int64_t local = 0;
                c = &c->chunk_at(i, local);
                i = local;
                break;
            }
            default:
                return false;
        }
    }
}

/// Whether `rows` rows of a DICTIONARY of `entries` values, as a filter leaves
/// them, are so few that finding the entries they use costs less than reading
/// every entry.
inline bool few_dictionary_rows(std::int64_t rows, std::int64_t entries) {
    return rows < entries / 16;
}

/// The entries of a DICTIONARY that a kernel reads, each once.
struct DictionaryEntries {
    /// `codes[i]` is the place of row `i` in the list; a row whose code is not
    /// below `size` has no entry.
    const std::int32_t* codes = nullptr;
    std::int64_t size = 0;
    /// Whether a row that is not null has no entry. Known only for `used`.
    bool missing = false;
    /// The entries of the rows in first-seen order with each row's place, -1
    /// for a null row or one with no entry. Empty when the list is every entry.
    dstd::Vector<std::int32_t> used, places;

    /// Calls `fn(k, text)` for the places [begin, end) of the list whose entry
    /// in `dict`, the values of the column, is not null.
    template <class Fn>
    void for_each_text(const dftu_series& dict, std::int64_t begin,
                       std::int64_t end, Fn&& fn) const {
        auto read = [&](auto entry) {
            dstd::StringView s;
            for (std::int64_t k = begin; k < end; ++k)
                if (str_at(&dict, entry(k), s))
                    fn(static_cast<std::size_t>(k), s);
        };
        if (places.empty())
            read([](std::int64_t k) { return k; });
        else
            read([at = used.data()](std::int64_t k) { return at[k]; });
    }
};

/// Every entry of the DICTIONARY `v`.
inline DictionaryEntries every_entry(const dftu_series& v) {
    DictionaryEntries out;
    out.codes = reinterpret_cast<const std::int32_t*>(v.data.data());
    out.size = v.child()->length;
    return out;
}

/// The entries that the rows [begin, end) of the DICTIONARY `v` use, where
/// `codes[0]` is row `begin`. Time and memory follow the rows.
inline DictionaryEntries used_entries(const dftu_series& v, std::int64_t begin,
                                      std::int64_t end) {
    DictionaryEntries out;
    const auto rows = static_cast<std::size_t>(end - begin);
    const auto entries = static_cast<std::uint32_t>(v.child()->length);
    const auto* codes = reinterpret_cast<const std::int32_t*>(v.data.data());
    const std::uint8_t* validity =
        v.validity.block() ? v.validity.data() : nullptr;
    out.places.assign(rows, -1);
    out.used.reserve(rows);
    // Open addressing at most half full: a slot is a place, -1 when free.
    dstd::Vector<std::int32_t> slots(std::bit_ceil(rows * 2), -1);
    const std::size_t mask = slots.size() - 1;
    for (std::size_t j = 0; j < rows; ++j) {
        const std::int64_t i = begin + static_cast<std::int64_t>(j);
        if (validity && !((validity[i >> 3] >> (i & 7)) & 1)) continue;
        const std::int32_t code = codes[i];
        if (static_cast<std::uint32_t>(code) >= entries) {
            out.missing = true;
            continue;
        }
        std::size_t at = dstd::Hash<std::int32_t>{}(code)&mask;
        while (slots[at] >= 0 &&
               out.used[static_cast<std::size_t>(slots[at])] != code)
            at = (at + 1) & mask;
        if (slots[at] < 0) {
            slots[at] = static_cast<std::int32_t>(out.used.size());
            out.used.push_back(code);
        }
        out.places[j] = slots[at];
    }
    out.codes = out.places.data();
    out.size = static_cast<std::int64_t>(out.used.size());
    return out;
}

/// The entries of the DICTIONARY `v` for a kernel with one cheap value per
/// entry: the used ones when the rows are few, else all.
inline DictionaryEntries dictionary_entries(const dftu_series& v) {
    return few_dictionary_rows(v.length, v.child()->length)
               ? used_entries(v, 0, v.length)
               : every_entry(v);
}

/// Sorts `order`, positions in `text`, by the bytes of their text.
inline void sort_by_text(dstd::Span<std::int32_t> order,
                         dstd::Span<const dstd::StringView> text) {
    std::sort(order.begin(), order.end(), [&](std::int32_t a, std::int32_t b) {
        return text[static_cast<std::size_t>(a)] <
               text[static_cast<std::size_t>(b)];
    });
}

/// Rank of each row of a Dictionary string column in byte order: equal
/// values share a rank, a null row (own bitmap, null entry, bad code) is -1.
/// `nranks` is one past the highest rank. Time and memory follow the rows when
/// they are fewer than the entries. False when `v` is not a Dictionary with a
/// child.
inline bool dictionary_ranks(const dftu_series* v,
                             dstd::Vector<std::int32_t>& per_row,
                             std::int32_t& nranks) {
    if (v->encoding != Encoding::Dictionary || !v->child()) return false;
    const dftu_series* dict = v->child().get();
    // A sort of the entries costs far more than reading them, so half is few.
    const DictionaryEntries e = v->length < dict->length / 2
                                    ? used_entries(*v, 0, v->length)
                                    : every_entry(*v);
    const auto k = static_cast<std::size_t>(e.size);
    dstd::Vector<dstd::StringView> vals(k);
    dstd::Vector<std::int32_t> live;
    live.reserve(k);
    e.for_each_text(*dict, 0, e.size, [&](std::size_t j, dstd::StringView s) {
        vals[j] = s;
        live.push_back(static_cast<std::int32_t>(j));
    });
    sort_by_text(live, vals);
    dstd::Vector<std::int32_t> entry_rank(k, -1);
    nranks = 0;
    for (std::size_t j = 0; j < live.size(); ++j) {
        if (j > 0 && vals[static_cast<std::size_t>(live[j])] !=
                         vals[static_cast<std::size_t>(live[j - 1])])
            ++nranks;
        entry_rank[static_cast<std::size_t>(live[j])] = nranks;
    }
    if (!live.empty()) ++nranks;
    per_row.resize(static_cast<std::size_t>(v->length));
    for (std::int64_t i = 0; i < v->length; ++i) {
        const bool valid = !v->validity.block() ||
                           ((v->validity.data()[i >> 3] >> (i & 7)) & 1);
        per_row[static_cast<std::size_t>(i)] =
            valid && static_cast<std::uint32_t>(e.codes[i]) < k
                ? entry_rank[static_cast<std::size_t>(e.codes[i])]
                : -1;
    }
    return true;
}

/// Ranks of a string column in any encoding, as `dictionary_ranks` gives for
/// a Dictionary. Any other encoding is deduplicated in one pass, and false is
/// returned once the distinct values pass a quarter of the rows, where a
/// compare sort is the better path.
inline bool string_ranks(const dftu_series* v,
                         dstd::Vector<std::int32_t>& per_row,
                         std::int32_t& nranks) {
    if (v->encoding == Encoding::Dictionary && v->child())
        return dictionary_ranks(v, per_row, nranks);
    const std::int64_t n = v->length;
    const std::int64_t cap = n / 4;
    dstd::HashMap<dstd::StringView, std::int32_t> seen;
    dstd::Vector<dstd::StringView> vals;
    per_row.resize(static_cast<std::size_t>(n));
    dstd::StringView s;
    for (std::int64_t i = 0; i < n; ++i) {
        if (!str_at(v, i, s)) {
            per_row[static_cast<std::size_t>(i)] = -1;
            continue;
        }
        auto [it, fresh] =
            seen.try_emplace(s, static_cast<std::int32_t>(vals.size()));
        if (fresh) {
            if (static_cast<std::int64_t>(vals.size()) >= cap) {
                per_row.clear();
                return false;
            }
            vals.push_back(s);
        }
        per_row[static_cast<std::size_t>(i)] = it->second;
    }
    dstd::Vector<std::int32_t> by_bytes(vals.size());
    std::iota(by_bytes.begin(), by_bytes.end(), 0);
    sort_by_text(by_bytes, vals);
    dstd::Vector<std::int32_t> code_rank(vals.size());
    for (std::size_t j = 0; j < by_bytes.size(); ++j)
        code_rank[static_cast<std::size_t>(by_bytes[j])] =
            static_cast<std::int32_t>(j);
    nranks = static_cast<std::int32_t>(vals.size());
    for (std::int32_t& r : per_row)
        if (r >= 0) r = code_rank[static_cast<std::size_t>(r)];
    return true;
}

/// Stable row order by `ranks` (-1 is a null, which sorts last in both
/// directions, or first when `nulls_last` is false): one histogram pass and
/// one placement pass.
inline void counting_order(dstd::Span<const std::int32_t> ranks,
                           std::int32_t nranks, bool descending,
                           std::int64_t* order, bool nulls_last = true) {
    const auto k = static_cast<std::size_t>(nranks);
    dstd::Vector<std::int64_t> start(k + 2, 0);
    const std::size_t shift = nulls_last ? 0 : 1;
    auto bucket = [&](std::int32_t r) -> std::size_t {
        if (r < 0) return nulls_last ? k : 0;
        return shift +
               static_cast<std::size_t>(descending ? nranks - 1 - r : r);
    };
    for (std::int32_t r : ranks) ++start[bucket(r) + 1];
    for (std::size_t b = 1; b < start.size(); ++b) start[b] += start[b - 1];
    for (std::size_t i = 0; i < ranks.size(); ++i)
        order[start[bucket(ranks[i])]++] = static_cast<std::int64_t>(i);
}

/// Gives `out` the nulls of `v`: shared when the own bitmap is the whole
/// story, rebuilt row by row when a Selection or a null dictionary entry
/// decides them.
inline void adopt_string_nulls(dftu_series& out, const dftu_series& v) {
    if (!v.rowwise_nulls()) {
        out.validity = v.validity;
        out.null_count = v.null_count;
        return;
    }
    const std::size_t bytes = buffer_bytes(TypeId::Bool, v.length);
    auto valid = new_buffer(bytes);
    std::memset(writable(valid), 0, bytes);
    std::int64_t nulls = 0;
    dstd::StringView s;
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (str_at(&v, i, s))
            writable(valid)[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            ++nulls;
    }
    out.validity = nulls ? std::move(valid) : BufferView{};
    out.null_count = nulls;
}

/// Rows of `v` (a string column in any encoding) where `pred(string_view)`
/// holds, as a Bool column carrying `v`'s nulls. A Dictionary runs `pred` once
/// per entry, or per used entry when it has few rows. Null on a non-string
/// input.
template <class Pred>
dftu_series* string_mask(const dftu_series* v, Pred pred) {
    DFTU_PER_CHUNK(v, string_mask, pred);
    if (!is_string_column(*v)) return nullptr;
    auto* out = new_bool_series(v->length);
    const std::size_t bytes = buffer_bytes(TypeId::Bool, v->length);
    std::uint8_t* bits = writable(out->data);
    auto set = [&](std::int64_t i) {
        bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    };
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;
    if (v->encoding == Encoding::Dictionary && v->child()) {
        const dftu_series* dict = v->child().get();
        const DictionaryEntries e = dictionary_entries(*v);
        dstd::Vector<char> hit(static_cast<std::size_t>(e.size), 0);
        parallel_for(e.size, GRAIN, [&](std::int64_t b, std::int64_t end) {
            e.for_each_text(
                *dict, b, end,
                [&](std::size_t k, dstd::StringView s) { hit[k] = pred(s); });
        });
        // Locals, as a store of a bit may change what the lambda refers to.
        const std::int32_t* const codes = e.codes;
        const dstd::Span<const char> hits(hit);
        for (std::int64_t i = 0; i < v->length; ++i)
            if (static_cast<std::uint32_t>(codes[i]) < hits.size() &&
                hits[static_cast<std::size_t>(codes[i])])
                set(i);
    } else if (v->encoding == Encoding::Flat && v->offsets.block() &&
               !v->wide_offsets()) {
        const auto* off =
            reinterpret_cast<const std::int32_t*>(v->offsets.data());
        const char* d = v->data.block()
                            ? reinterpret_cast<const char*>(v->data.data())
                            : nullptr;
        parallel_for(v->length, GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i)
                if (pred(dstd::StringView(
                        d + off[i],
                        static_cast<std::size_t>(off[i + 1] - off[i]))))
                    set(i);
        });
    } else if (v->encoding == Encoding::View && v->data.block()) {
        dstd::Vector<const char*> blobs;
        if (v->blobs)
            for (const auto& blob : *v->blobs)
                blobs.push_back(reinterpret_cast<const char*>(blob.data()));
        const std::uint8_t* views = v->data.data();
        const std::uint8_t* validity =
            v->validity.block() ? v->validity.data() : nullptr;
        parallel_for(v->length, GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) {
                // A null row's view may point anywhere; it is never read.
                if (validity && !((validity[i >> 3] >> (i & 7)) & 1)) continue;
                const DecodedView d =
                    decode_view(views + static_cast<std::size_t>(i) * 16);
                const char* p = reinterpret_cast<const char*>(d.inline_data);
                if (d.size > 12) {
                    if (static_cast<std::size_t>(d.buffer_index) >=
                        blobs.size())
                        continue;
                    p = blobs[static_cast<std::size_t>(d.buffer_index)] +
                        d.offset;
                }
                if (pred(dstd::StringView(p, static_cast<std::size_t>(d.size))))
                    set(i);
            }
        });
    } else {
        parallel_for(v->length, GRAIN, [&](std::int64_t b, std::int64_t e) {
            dstd::StringView s;
            for (std::int64_t i = b; i < e; ++i)
                if (str_at(v, i, s) && pred(s)) set(i);
        });
    }
    adopt_string_nulls(*out, *v);
    if (out->validity.block())
        for (std::size_t k = 0; k < bytes; ++k)
            bits[k] &= out->validity.data()[k];
    return out;
}

namespace string_eq_detail {
// The rows of [b, e) whose text equals the N bytes at `r`, a 64-row word at a
// time. A row reads N bytes at its start, so rows that end within N bytes of
// the data end take the exact path; `b` is a multiple of 64.
template <std::size_t N>
void equal_rows(const std::int32_t* off, dstd::StringView data,
                dstd::StringView r, bool negate, std::int64_t b, std::int64_t e,
                std::uint8_t* bits) {
    const char* d = data.data();
    const auto dbytes = static_cast<std::int64_t>(data.size());
    char want[N > 0 ? N : 1];
    if constexpr (N > 0) std::memcpy(want, r.data(), N);
    std::int64_t safe = e;
    while (safe > b && off[safe - 1] + static_cast<std::int64_t>(N) > dbytes)
        --safe;
    auto row = [&](std::int64_t i) -> std::uint64_t {
        const bool same_len =
            off[i + 1] - off[i] == static_cast<std::int32_t>(N);
        bool eq = same_len;
        if constexpr (N > 0)
            eq = same_len && std::memcmp(d + off[i], want, N) == 0;
        return static_cast<std::uint64_t>(eq != negate);
    };
    std::int64_t i = b;
    for (; i + 64 <= safe; i += 64) {
        std::uint64_t w = 0;
        for (int j = 0; j < 64; ++j) {
            const std::int64_t k = i + j;
            const bool same_len =
                off[k + 1] - off[k] == static_cast<std::int32_t>(N);
            bool body = true;
            if constexpr (N > 0) body = std::memcmp(d + off[k], want, N) == 0;
            w |= static_cast<std::uint64_t>((same_len && body) != negate) << j;
        }
        std::memcpy(bits + (i >> 3), &w, 8);
    }
    for (; i < e; ++i)
        if (row(i)) bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
}

template <std::size_t... N>
bool equal_rows_fixed(std::index_sequence<N...>, const std::int32_t* off,
                      dstd::StringView data, dstd::StringView r, bool negate,
                      std::int64_t b, std::int64_t e, std::uint8_t* bits) {
    return ((r.size() == N
                 ? (equal_rows<N>(off, data, r, negate, b, e, bits), true)
                 : false) ||
            ...);
}

// The rows of [b, e) of a VIEW column equal to `r`. A row matches only when
// its first 8 view bytes (length and prefix) do, so a needle of up to 12
// bytes, all inline, compares two words a row under a mask that skips the
// padding; a longer one compares its data bytes only past that test.
inline void equal_views(const std::uint8_t* views, const std::uint8_t* validity,
                        dstd::Span<const char* const> blobs, dstd::StringView r,
                        bool negate, std::int64_t b, std::int64_t e,
                        std::uint8_t* bits) {
    std::uint8_t want[16] = {};
    const auto n = static_cast<std::uint32_t>(r.size());
    std::memcpy(want, &n, 4);
    std::memcpy(want + 4, r.data(), std::min<std::size_t>(r.size(), 12));
    std::uint8_t keep[16] = {};
    std::memset(keep, 0xff, 4 + std::min<std::size_t>(r.size(), 12));
    std::uint64_t w0, w1, m0, m1;
    std::memcpy(&w0, want, 8);
    std::memcpy(&w1, want + 8, 8);
    std::memcpy(&m0, keep, 8);
    std::memcpy(&m1, keep + 8, 8);
    const bool inline_only = r.size() <= 12;
    auto row = [&](std::int64_t i) -> bool {
        const std::uint8_t* v = views + static_cast<std::size_t>(i) * 16;
        std::uint64_t a, c;
        std::memcpy(&a, v, 8);
        std::memcpy(&c, v + 8, 8);
        if (inline_only) return (a & m0) == w0 && (c & m1) == w1;
        // A null row's view is not read past its first words: it may point
        // anywhere.
        if (a != w0 || (validity && !((validity[i >> 3] >> (i & 7)) & 1)))
            return false;
        const DecodedView d = decode_view(v);
        return static_cast<std::size_t>(d.buffer_index) < blobs.size() &&
               std::memcmp(
                   blobs[static_cast<std::size_t>(d.buffer_index)] + d.offset,
                   r.data(), r.size()) == 0;
    };
    std::int64_t i = b;
    for (; i + 64 <= e && (i & 63) == 0; i += 64) {
        std::uint64_t w = 0;
        for (int j = 0; j < 64; ++j)
            w |= static_cast<std::uint64_t>(row(i + j) != negate) << j;
        std::memcpy(bits + (i >> 3), &w, 8);
    }
    for (; i < e; ++i)
        if (row(i) != negate)
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
}
}  // namespace string_eq_detail

/// `v == r` (or `v != r` with `negate`) as a Bool column carrying `v`'s nulls.
/// A flat column with 32-bit offsets and `r` of at most 16 bytes compares a
/// fixed width per row without a branch; other columns take `string_mask`.
inline dftu_series* string_equals_mask(const dftu_series* v, dstd::StringView r,
                                       bool negate) {
    DFTU_PER_CHUNK(v, string_equals_mask, r, negate);
    constexpr std::size_t MAX_FIXED = 16;
    const bool fixed = is_string_column(*v) && v->encoding == Encoding::Flat &&
                       v->offsets.block() && !v->wide_offsets() &&
                       v->data.block() && r.size() <= MAX_FIXED;
    const bool views = is_string_column(*v) && v->encoding == Encoding::View &&
                       v->data.block();
    if (!fixed && !views) {
        if (negate)
            return string_mask(v, [r](dstd::StringView s) { return s != r; });
        return string_mask(v, [r](dstd::StringView s) { return s == r; });
    }
    auto* out = new_bool_series(v->length);
    const std::size_t bytes = buffer_bytes(TypeId::Bool, v->length);
    std::uint8_t* bits = writable(out->data);
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;
    if (views) {
        dstd::Vector<const char*> blobs;
        if (v->blobs)
            for (const auto& blob : *v->blobs)
                blobs.push_back(reinterpret_cast<const char*>(blob.data()));
        const std::uint8_t* validity =
            v->validity.block() ? v->validity.data() : nullptr;
        parallel_for(v->length, GRAIN, [&](std::int64_t b, std::int64_t e) {
            string_eq_detail::equal_views(v->data.data(), validity, blobs, r,
                                          negate, b, e, bits);
        });
    } else {
        const auto* off =
            reinterpret_cast<const std::int32_t*>(v->offsets.data());
        const dstd::StringView data(
            reinterpret_cast<const char*>(v->data.data()), v->data.size());
        parallel_for(v->length, GRAIN, [&](std::int64_t b, std::int64_t e) {
            string_eq_detail::equal_rows_fixed(
                std::make_index_sequence<MAX_FIXED + 1>{}, off, data, r, negate,
                b, e, bits);
        });
    }
    adopt_string_nulls(*out, *v);
    if (out->validity.block())
        for (std::size_t k = 0; k < bytes; ++k)
            bits[k] &= out->validity.data()[k];
    return out;
}

/// An Int64 column of `fn(string_view)` per row of `v`, null where `v` is
/// null; a Dictionary runs `fn` once per entry, or per used entry when it has
/// few rows.
template <class Fn>
dftu_series* string_int64(const dftu_series* v, Fn fn) {
    DFTU_PER_CHUNK(v, string_int64, fn);
    if (!is_string_column(*v)) return nullptr;
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->data = new_buffer(buffer_bytes(TypeId::Int64, v->length));
    auto* vals = reinterpret_cast<std::int64_t*>(writable(out->data));
    dstd::StringView s;
    if (v->encoding == Encoding::Dictionary && v->child()) {
        const dftu_series* dict = v->child().get();
        const DictionaryEntries e = dictionary_entries(*v);
        dstd::Vector<std::int64_t> per(static_cast<std::size_t>(e.size), 0);
        e.for_each_text(
            *dict, 0, e.size,
            [&](std::size_t k, dstd::StringView text) { per[k] = fn(text); });
        for (std::int64_t i = 0; i < v->length; ++i)
            vals[i] = static_cast<std::uint32_t>(e.codes[i]) < per.size()
                          ? per[static_cast<std::size_t>(e.codes[i])]
                          : 0;
    } else {
        for (std::int64_t i = 0; i < v->length; ++i)
            vals[i] = str_at(v, i, s) ? fn(s) : 0;
    }
    adopt_string_nulls(*out, *v);
    return out;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_STRING_READER_H
