// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/string_simd.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/limited_rows.h>
#include <dftracer/utils/dataframe/kernels/string_match.h>
#include <dftracer/utils/dataframe/kernels/string_ops.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/fnv1a.h>
#include <dftracer/utils/dstd/hash/hex64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/substr_simd.h>
#include <utf8proc.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>

using namespace dftracer::utils;

using duql::detail::substr_find;

namespace dftracer::utils::dataframe {

Series str_eq(const Series& v, dftracer::utils::dstd::StringView rhs) {
    return Series{dftu_series_str_eq(v.handle(), rhs.data(),
                                     static_cast<std::int32_t>(rhs.size()))};
}
Series str_contains(const Series& v, dftracer::utils::dstd::StringView needle) {
    return Series{dftu_series_str_contains(
        v.handle(), needle.data(), static_cast<std::int32_t>(needle.size()))};
}
Series str_starts_with(const Series& v,
                       dftracer::utils::dstd::StringView prefix) {
    return Series{dftu_series_str_starts_with(
        v.handle(), prefix.data(), static_cast<std::int32_t>(prefix.size()))};
}

}  // namespace dftracer::utils::dataframe

namespace {
using dftracer::utils::dataframe::buffer_bytes;
using dftracer::utils::dataframe::BufferView;
using dftracer::utils::dataframe::Encoding;
using dftracer::utils::dataframe::is_wide_offset_type;
using dftracer::utils::dataframe::narrow_varwidth_type;
using dftracer::utils::dataframe::new_buffer;
using dftracer::utils::dataframe::offsets_of;
using dftracer::utils::dataframe::parallel_backend_installed;
using dftracer::utils::dataframe::parallel_for;
using dftracer::utils::dataframe::string_int64;
using dftracer::utils::dataframe::string_mask;
using dftracer::utils::dataframe::TypeId;
using dftracer::utils::dataframe::writable;

// String or Binary, at either offset width (narrow_varwidth_type folds the
// Large variants into the same case).
bool is_string_kind(TypeId t) {
    const TypeId n = narrow_varwidth_type(t);
    return n == TypeId::String || n == TypeId::Binary;
}

// Per-row byte reader over a String/Binary(/Large) column: every layer
// resolves through str_at, which gives the row's bytes and the nulls of every
// layer.
class RowReader {
   public:
    explicit RowReader(const dftu_series* v) : v_(v) {
        ok_ = is_string_kind(v->type);
    }
    bool ok() const { return ok_; }
    /// The bytes of row `i`; false for a null row at any layer.
    bool at(std::int64_t i, dftracer::utils::dstd::StringView& out) const {
        return dftracer::utils::dataframe::str_at(v_, i, out);
    }

   private:
    const dftu_series* v_;
    bool ok_ = false;
};

// Int64 output column with the same length/validity as `v` (nulls preserved).
dftu_series* make_i64(const dftu_series* v,
                      dftracer::utils::dstd::Span<const std::int64_t> vals) {
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;
    std::size_t bytes = buffer_bytes(TypeId::Int64, v->length);
    out->data = new_buffer(bytes);
    if (bytes != 0) std::memcpy(writable(out->data), vals.data(), bytes);
    return out;
}

// UInt64 output column with the same length as `v`. `validity` is a fresh
// Arrow-layout bitmap the caller owns, or NULL to share `v`'s nulls.
dftu_series* make_u64(const dftu_series* v,
                      dftracer::utils::dstd::Span<const std::uint64_t> vals,
                      const std::uint8_t* validity) {
    auto* out = new dftu_series();
    out->type = TypeId::Uint64;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    std::size_t bytes = buffer_bytes(TypeId::Uint64, v->length);
    out->data = new_buffer(bytes);
    if (bytes != 0) std::memcpy(writable(out->data), vals.data(), bytes);
    if (validity) {
        std::size_t vb = static_cast<std::size_t>((v->length + 7) / 8);
        out->validity = new_buffer(vb);
        if (vb != 0) std::memcpy(writable(out->validity), validity, vb);
    } else {
        out->null_count = v->null_count;
        out->validity = v->validity;
    }
    return out;
}

// Flat String output column from one string per row (size == v->length); shares
// v's validity so null rows stay null (their bytes are ignored). Always
// narrow (int32 offsets): a derived per-row transform's total size is its own
// fresh sizing question, not a width the source column forces on it. nullptr
// when the bytes pass INT32_MAX.
dftu_series* make_string(
    const dftu_series* v,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> parts) {
    std::size_t total = 0;
    for (const dftracer::utils::dstd::String& p : parts) total += p.size();
    if (!fits_int32_offsets(total)) return nullptr;
    auto* out = new dftu_series();
    out->type = TypeId::String;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;
    std::size_t off_bytes =
        static_cast<std::size_t>(v->length + 1) * sizeof(std::int32_t);
    out->offsets = new_buffer(off_bytes);
    out->data = new_buffer(total);
    std::int32_t* od = reinterpret_cast<std::int32_t*>(writable(out->offsets));
    char* bd =
        total != 0 ? reinterpret_cast<char*>(writable(out->data)) : nullptr;
    std::int32_t pos = 0;
    od[0] = 0;
    for (std::int64_t i = 0; i < v->length; ++i) {
        const dftracer::utils::dstd::String& p =
            parts[static_cast<std::size_t>(i)];
        if (!p.empty()) std::memcpy(bd + pos, p.data(), p.size());
        pos += static_cast<std::int32_t>(p.size());
        od[i + 1] = pos;
    }
    return out;
}

// Gives `out` the offsets of the rows of `v` for a data buffer that holds
// only the bytes [lo, hi) of v's own: shared when lo is 0, rebased otherwise.
template <class Off>
void window_offsets(const dftu_series& v, dftu_series& out, std::int64_t lo) {
    if (lo == 0) {
        offsets_of<Off>(out) = offsets_of<Off>(v);
        return;
    }
    const Off* src = reinterpret_cast<const Off*>(offsets_of<Off>(v).data());
    auto buf = new_buffer(static_cast<std::size_t>(v.length + 1) * sizeof(Off));
    Off* dst = reinterpret_cast<Off*>(writable(buf));
    for (std::int64_t i = 0; i <= v.length; ++i)
        dst[i] = static_cast<Off>(src[i] - lo);
    offsets_of<Off>(out) = std::move(buf);
}

// Fold that keeps offsets/validity and rewrites only the (byte-length
// preserving) data buffer. Fast path SIMD for a FLAT input, preserving the
// source's own offset width and buffer (no copy of the offsets); a
// DICTIONARY input falls back through make_string (always narrow) per row.
template <class Off>
dftu_series* ascii_fold_w(const dftu_series* v, std::uint8_t lo,
                          std::uint8_t hi, int add) {
    RowReader r(v);
    if (!r.ok()) return nullptr;
    if (v->encoding == Encoding::Flat) {
        auto* out = new dftu_series();
        out->type = v->type;
        out->encoding = Encoding::Flat;
        out->length = v->length;
        out->null_count = v->null_count;
        out->validity = v->validity;
        const Off* offs =
            reinterpret_cast<const Off*>(offsets_of<Off>(*v).data());
        const std::int64_t base = v->length != 0 ? offs[0] : 0;
        const std::size_t data_size =
            v->data.block() && v->length != 0
                ? static_cast<std::size_t>(offs[v->length] - base)
                : 0;
        window_offsets<Off>(*v, *out, base);
        out->data = new_buffer(data_size);
        if (data_size != 0)
            dataframe::strsimd::ascii_fold(v->data.data() + base,
                                           writable(out->data), data_size, lo,
                                           hi, add);
        return out;
    }
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> parts(
        static_cast<std::size_t>(v->length));
    for (std::int64_t i = 0; i < v->length; ++i) {
        dftracer::utils::dstd::StringView sv;
        if (!r.at(i, sv)) continue;
        dftracer::utils::dstd::String s(sv);
        for (char& c : s)
            if (static_cast<std::uint8_t>(c) >= lo &&
                static_cast<std::uint8_t>(c) <= hi)
                c = static_cast<char>(c + add);
        parts[static_cast<std::size_t>(i)] = std::move(s);
    }
    return make_string(v, parts);
}

dftu_series* ascii_fold(const dftu_series* v, std::uint8_t lo, std::uint8_t hi,
                        int add) {
    return is_wide_offset_type(v->type)
               ? ascii_fold_w<std::int64_t>(v, lo, hi, add)
               : ascii_fold_w<std::int32_t>(v, lo, hi, add);
}

// Per-row string transform (scalar) at offset width `Off`; null rows pass
// through as null. Output is always narrow (see make_string).
template <class Off, class Fn>
dftu_series* string_transform_w(const dftu_series* v, Fn fn) {
    RowReader r(v);
    if (!r.ok()) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> parts(
        static_cast<std::size_t>(v->length));
    dftracer::utils::dstd::StringView sv;
    for (std::int64_t i = 0; i < v->length; ++i) {
        if (!r.at(i, sv)) continue;
        parts[static_cast<std::size_t>(i)] = fn(sv);
    }
    return make_string(v, parts);
}

template <class Fn>
dftu_series* string_transform(const dftu_series* v, Fn fn) {
    return is_wide_offset_type(v->type)
               ? string_transform_w<std::int64_t>(v, fn)
               : string_transform_w<std::int32_t>(v, fn);
}

bool is_ascii_ws(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' ||
           c == '\v';
}

dftracer::utils::dstd::StringView lstrip_ws(
    dftracer::utils::dstd::StringView s) {
    std::size_t b = 0;
    while (b < s.size() && is_ascii_ws(s[b])) ++b;
    return s.substr(b);
}
dftracer::utils::dstd::StringView rstrip_ws(
    dftracer::utils::dstd::StringView s) {
    std::size_t e = s.size();
    while (e > 0 && is_ascii_ws(s[e - 1])) --e;
    return s.substr(0, e);
}

dftracer::utils::dstd::String replace_literal(
    dftracer::utils::dstd::StringView s, dftracer::utils::dstd::StringView pat,
    dftracer::utils::dstd::StringView repl, bool all) {
    // An empty pattern has no well-defined occurrence; leave the row unchanged
    // (also avoids a zero-advance loop in the all-occurrences case).
    if (pat.empty()) return dftracer::utils::dstd::String(s);
    dftracer::utils::dstd::String out;
    std::size_t pos = 0;
    while (true) {
        std::size_t hit = s.find(pat, pos);
        if (hit == dftracer::utils::dstd::StringView::npos) break;
        out.append(s.substr(pos, hit - pos));
        out.append(repl);
        pos = hit + pat.size();
        if (!all) break;
    }
    out.append(s.substr(pos));
    return out;
}

}  // namespace

namespace dftracer::utils::dataframe {

Series str_pattern(const Series& v, const duql::CompiledPattern& p) {
    if (!v.valid()) return {};
    return Series{kernels::string_match().pattern(v.handle(), p)};
}

}  // namespace dftracer::utils::dataframe

namespace {

// A narrow String column of `v`'s rows: `fn(row, data)` appends the result of
// one non-null row to `data` and returns false to make the row null. A null
// input row stays null; nullptr when the bytes outgrow int32 offsets.
template <class Fn>
dftu_series* build_string_rows(const dftu_series* v, Fn&& fn) {
    RowReader r(v);
    if (!r.ok()) return nullptr;
    const std::size_t n = static_cast<std::size_t>(v->length);
    dftracer::utils::dstd::Vector<std::int32_t> offsets(n + 1, 0);
    dftracer::utils::dstd::String data;
    dftracer::utils::dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
    bool any_null = false;
    for (std::size_t i = 0; i < n; ++i) {
        bool hit = false;
        dftracer::utils::dstd::StringView s;
        if (r.at(static_cast<std::int64_t>(i), s) && fn(s, data)) {
            hit = true;
            if (!fits_int32_offsets(data.size())) return nullptr;
        }
        if (hit)
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            any_null = true;
        offsets[i + 1] = static_cast<std::int32_t>(data.size());
    }
    return dftu_series_new_string(DFTU_TYPE_STRING, offsets.data(), data.data(),
                                  static_cast<std::int64_t>(n),
                                  any_null ? valid.data() : nullptr);
}

dftu_series* regex_replace_flat(const dftu_series* v,
                                const duql::CompiledPattern& re,
                                const duql::Substitution& sub) {
    dftracer::utils::dstd::String buf;
    return build_string_rows(v, [&](dftracer::utils::dstd::StringView s,
                                    dftracer::utils::dstd::String& data) {
        if (duql::regex_replace(re, sub, s, buf) == duql::MatchResult::Limit)
            return false;
        data.append(buf);
        return true;
    });
}

}  // namespace

namespace dftracer::utils::dataframe {

Series str_regex_replace(const Series& v, const duql::CompiledPattern& p,
                         const duql::Substitution& sub) {
    if (!v.valid()) return {};
    const Series flat = v.materialize();
    return Series{regex_replace_flat(flat.handle(), p, sub)};
}

}  // namespace dftracer::utils::dataframe

namespace {

duql::PatternPtr compiled(duql::PatternResult r) {
    return r ? std::move(*r) : nullptr;
}

// The regex of str_extract: null where the pattern does not compile or has
// fewer capture groups than `group` asks for.
duql::PatternPtr compile_extract(dftracer::utils::dstd::StringView pattern,
                                 std::int64_t group) {
    if (group < 0) return nullptr;
    auto re = compiled(duql::compile_regex(pattern, false));
    if (!re || static_cast<std::size_t>(group) > duql::capture_count(*re))
        return nullptr;
    return re;
}

}  // namespace

namespace dftracer::utils::dataframe {

bool str_extract_accepts(dstd::StringView pattern, std::int64_t group) {
    return compile_extract(pattern, group) != nullptr;
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_str_eq(const dftu_series* v, const char* rhs,
                                std::int32_t rhs_size) {
    return dataframe::kernels::string_match().eq(
        v, dftracer::utils::dstd::StringView(
               rhs, static_cast<std::size_t>(rhs_size)));
}

dftu_series* dftu_series_str_contains(const dftu_series* v, const char* needle,
                                      std::int32_t needle_size) {
    return dataframe::kernels::string_match().contains(
        v, dftracer::utils::dstd::StringView(
               needle, static_cast<std::size_t>(needle_size)));
}

dftu_series* dftu_series_str_starts_with(const dftu_series* v,
                                         const char* prefix,
                                         std::int32_t prefix_size) {
    return dataframe::kernels::string_match().starts_with(
        v, dftracer::utils::dstd::StringView(
               prefix, static_cast<std::size_t>(prefix_size)));
}

dftu_series* dftu_series_str_ends_with(const dftu_series* v, const char* suffix,
                                       std::int32_t suffix_size) {
    return dataframe::kernels::string_match().ends_with(
        v, dftracer::utils::dstd::StringView(
               suffix, static_cast<std::size_t>(suffix_size)));
}

dftu_series* dftu_series_str_matches(const dftu_series* v, const char* pattern,
                                     std::int32_t pattern_size) {
    const auto p = compiled(duql::compile_regex(
        dftracer::utils::dstd::StringView(
            pattern, static_cast<std::size_t>(pattern_size)),
        false, /*whole=*/true));
    if (!p) return nullptr;
    return dataframe::kernels::string_match().pattern(v, *p);
}

namespace {

// The capture `group` of the first `re` match in each row, null where the row
// is null or does not match: a String column with its own validity.
dftu_series* str_extract_flat(const dftu_series* v,
                              const duql::CompiledPattern& re,
                              std::size_t group) {
    return build_string_rows(v, [&](dftracer::utils::dstd::StringView s,
                                    dftracer::utils::dstd::String& data) {
        dftracer::utils::dstd::StringView m;
        if (duql::extract(re, s, group, m) != duql::MatchResult::Yes)
            return false;
        data.append(m);
        return true;
    });
}

}  // namespace

dftu_series* dftu_series_str_extract(const dftu_series* v, const char* pattern,
                                     std::int32_t pattern_size,
                                     std::int64_t group) {
    if (!v || !pattern || group < 0) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_extract, pattern,
                                pattern_size, group);
    DFTU_FLAT_OPERAND(
        v, flat_v,
        dftu_series_str_extract(flat_v, pattern, pattern_size, group));
    const auto re =
        compile_extract(dftracer::utils::dstd::StringView(
                            pattern, static_cast<std::size_t>(pattern_size)),
                        group);
    if (!re) return nullptr;
    return str_extract_flat(v, *re, static_cast<std::size_t>(group));
}

dftu_series* dftu_series_str_regex_replace(const dftu_series* v,
                                           const char* pattern,
                                           std::int32_t pattern_size,
                                           const char* to,
                                           std::int32_t to_size) {
    if (!v || !pattern || !to) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_regex_replace, pattern,
                                pattern_size, to, to_size);
    DFTU_FLAT_OPERAND(v, flat_v,
                      dftu_series_str_regex_replace(flat_v, pattern,
                                                    pattern_size, to, to_size));
    const auto re = compiled(duql::compile_regex(
        dftracer::utils::dstd::StringView(
            pattern, static_cast<std::size_t>(pattern_size)),
        false));
    if (!re) return nullptr;
    auto sub = duql::compile_substitution(
        *re, dftracer::utils::dstd::StringView(
                 to, static_cast<std::size_t>(to_size)));
    if (!sub) return nullptr;
    return regex_replace_flat(v, *re, *sub);
}

dftu_series* dftu_series_str_search(const dftu_series* v, const char* pattern,
                                    std::int32_t pattern_size) {
    const auto p = compiled(duql::compile_regex(
        dftracer::utils::dstd::StringView(
            pattern, static_cast<std::size_t>(pattern_size)),
        false));
    if (!p) return nullptr;
    return dataframe::kernels::string_match().pattern(v, *p);
}

dftu_series* dftu_series_str_like(const dftu_series* v, const char* pattern,
                                  std::int32_t pattern_size) {
    const auto p = compiled(
        duql::compile_like(dftracer::utils::dstd::StringView(
                               pattern, static_cast<std::size_t>(pattern_size)),
                           false, '\\'));
    if (!p) return nullptr;
    return dataframe::kernels::string_match().pattern(v, *p);
}

dftu_series* dftu_series_str_len_bytes(const dftu_series* v) {
    // FLAT, narrow offsets: adjacent int32 offset difference, vectorized.
    // Every other case (DICTIONARY, or a wide-offset FLAT column) is scalar;
    // a Large* column's row count is bounded by int32 either way, only its
    // byte offsets are not, so the SIMD int32 path stays narrow-only.
    if (v->encoding == Encoding::Flat && v->offsets.block() &&
        !v->wide_offsets()) {
        dftracer::utils::dstd::Vector<std::int64_t> vals(
            static_cast<std::size_t>(v->length), 0);
        if (v->length > 0)
            dataframe::strsimd::len_bytes(
                reinterpret_cast<const std::int32_t*>(v->offsets.data()),
                vals.data(), static_cast<std::size_t>(v->length));
        // Null rows keep 0 length regardless; validity marks them null.
        return make_i64(v, vals);
    }
    return string_int64(v, [](dftracer::utils::dstd::StringView s) {
        return static_cast<std::int64_t>(s.size());
    });
}

dftu_series* dftu_series_str_len_chars(const dftu_series* v) {
    // FLAT, narrow offsets: count non-continuation bytes per row with the
    // vectorized scan. DICTIONARY and wide-offset columns take the scalar
    // per-row path.
    if (v->encoding == Encoding::Flat && v->offsets.block() &&
        !v->wide_offsets() && v->data.block()) {
        const std::int32_t* off =
            reinterpret_cast<const std::int32_t*>(v->offsets.data());
        const std::uint8_t* data = v->data.data();
        dftracer::utils::dstd::Vector<std::int64_t> vals(
            static_cast<std::size_t>(v->length), 0);
        dataframe::strsimd::char_counts(data, off, v->length, vals.data());
        return make_i64(v, vals);
    }
    return string_int64(v, [](dftracer::utils::dstd::StringView s) {
        std::int64_t count = 0;
        for (unsigned char c : s)
            if ((c & 0xC0) != 0x80) ++count;  // non-continuation byte
        return count;
    });
}

dftu_series* dftu_series_str_find(const dftu_series* v, const char* needle,
                                  std::int32_t needle_size) {
    dftracer::utils::dstd::StringView n(needle,
                                        static_cast<std::size_t>(needle_size));
    return string_int64(v, [n](dftracer::utils::dstd::StringView s) {
        return substr_find(s, n);
    });
}

namespace {
template <class Off>
dftu_series* fnv1a_w(const dftu_series* v) {
    RowReader r(v);
    if (!r.ok()) return nullptr;
    dftracer::utils::dstd::Vector<std::uint64_t> vals(
        static_cast<std::size_t>(v->length), 0);
    dftracer::utils::dstd::StringView sv;
    for (std::int64_t i = 0; i < v->length; ++i) {
        if (!r.at(i, sv)) continue;
        vals[static_cast<std::size_t>(i)] =
            dftracer::utils::dstd::hash::fnv1a_hash(sv);
    }
    return make_u64(v, vals, nullptr);
}
}  // namespace

dftu_series* dftu_series_fnv1a(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_fnv1a);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_fnv1a(flat_v));

    return is_wide_offset_type(v->type) ? fnv1a_w<std::int64_t>(v)
                                        : fnv1a_w<std::int32_t>(v);
}

namespace {
template <class Off>
dftu_series* hex64_parse_w(const dftu_series* v) {
    RowReader r(v);
    if (!r.ok()) return nullptr;
    dftracer::utils::dstd::Vector<std::uint64_t> vals(
        static_cast<std::size_t>(v->length), 0);
    std::size_t bitmap_bytes = static_cast<std::size_t>((v->length + 7) / 8);
    dftracer::utils::dstd::Vector<std::uint8_t> valid(bitmap_bytes, 0);
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < v->length; ++i) {
        dftracer::utils::dstd::Optional<std::uint64_t> parsed;
        dftracer::utils::dstd::StringView sv;
        if (r.at(i, sv)) parsed = dftracer::utils::dstd::hash::parse_hex64(sv);
        if (!parsed) {
            ++nulls;
            continue;
        }
        vals[static_cast<std::size_t>(i)] = *parsed;
        valid[static_cast<std::size_t>(i >> 3)] |=
            static_cast<std::uint8_t>(1u << (i & 7));
    }
    dftu_series* out = make_u64(v, vals, valid.data());
    out->null_count = nulls;
    return out;
}
}  // namespace

dftu_series* dftu_series_hex64_parse(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_hex64_parse);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_hex64_parse(flat_v));

    return is_wide_offset_type(v->type) ? hex64_parse_w<std::int64_t>(v)
                                        : hex64_parse_w<std::int32_t>(v);
}

dftu_series* dftu_series_hex64_format(const dftu_series* v) {
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_hex64_format(flat_v));

    using dftracer::utils::dstd::hash::format_hex64;
    using dftracer::utils::dstd::hash::HEX64_DIGITS;
    if (!v || (v->type != TypeId::Uint64 && v->type != TypeId::Int64)) {
        return nullptr;
    }
    if (v->encoding != Encoding::Flat || !v->data.block()) return nullptr;

    const std::size_t n = static_cast<std::size_t>(v->length);
    const std::size_t total = n * HEX64_DIGITS;
    // Every row is exactly HEX64_DIGITS bytes, so the byte total is known up
    // front; refuse rather than overflow the int32 offsets Arrow uses here.
    if (total > static_cast<std::size_t>(INT32_MAX)) return nullptr;

    const std::uint64_t* src =
        reinterpret_cast<const std::uint64_t*>(v->data.data());
    auto* out = new dftu_series();
    out->type = TypeId::String;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;
    out->offsets = new_buffer((n + 1) * sizeof(std::int32_t));
    out->data = new_buffer(total);
    std::int32_t* od = reinterpret_cast<std::int32_t*>(writable(out->offsets));
    char* bd =
        total != 0 ? reinterpret_cast<char*>(writable(out->data)) : nullptr;
    for (std::size_t i = 0; i < n; ++i) {
        od[i] = static_cast<std::int32_t>(i * HEX64_DIGITS);
        format_hex64(src[i], bd + i * HEX64_DIGITS);
    }
    od[n] = static_cast<std::int32_t>(total);
    return out;
}

dftu_series* dftu_series_to_lowercase(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_to_lowercase);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_to_lowercase(flat_v));

    return ascii_fold(v, 'A', 'Z', 32);
}

dftu_series* dftu_series_to_uppercase(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_to_uppercase);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_to_uppercase(flat_v));

    return ascii_fold(v, 'a', 'z', -32);
}

dftu_series* dftu_series_str_strip(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_strip);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_strip(flat_v));

    return string_transform(v, [](dftracer::utils::dstd::StringView s) {
        return dftracer::utils::dstd::String(rstrip_ws(lstrip_ws(s)));
    });
}
dftu_series* dftu_series_str_lstrip(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_lstrip);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_lstrip(flat_v));

    return string_transform(v, [](dftracer::utils::dstd::StringView s) {
        return dftracer::utils::dstd::String(lstrip_ws(s));
    });
}
dftu_series* dftu_series_str_rstrip(const dftu_series* v) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_rstrip);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_rstrip(flat_v));

    return string_transform(v, [](dftracer::utils::dstd::StringView s) {
        return dftracer::utils::dstd::String(rstrip_ws(s));
    });
}

namespace {

dftu_series* replace_literal_rows(const dftu_series* v,
                                  dftracer::utils::dstd::StringView pat,
                                  dftracer::utils::dstd::StringView repl,
                                  bool all) {
    return string_transform(
        v, [pat, repl, all](dftracer::utils::dstd::StringView s) {
            return replace_literal(s, pat, repl, all);
        });
}

}  // namespace

dftu_series* dftu_series_str_replace(const dftu_series* v, const char* pat,
                                     std::int32_t pat_size, const char* repl,
                                     std::int32_t repl_size) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_replace, pat, pat_size, repl,
                                repl_size);
    DFTU_FLAT_OPERAND(
        v, flat_v,
        dftu_series_str_replace(flat_v, pat, pat_size, repl, repl_size));

    return replace_literal_rows(v,
                                dftracer::utils::dstd::StringView(
                                    pat, static_cast<std::size_t>(pat_size)),
                                dftracer::utils::dstd::StringView(
                                    repl, static_cast<std::size_t>(repl_size)),
                                false);
}
dftu_series* dftu_series_str_replace_all(const dftu_series* v, const char* pat,
                                         std::int32_t pat_size,
                                         const char* repl,
                                         std::int32_t repl_size) {
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_replace_all, pat, pat_size,
                                repl, repl_size);
    DFTU_FLAT_OPERAND(
        v, flat_v,
        dftu_series_str_replace_all(flat_v, pat, pat_size, repl, repl_size));

    return replace_literal_rows(v,
                                dftracer::utils::dstd::StringView(
                                    pat, static_cast<std::size_t>(pat_size)),
                                dftracer::utils::dstd::StringView(
                                    repl, static_cast<std::size_t>(repl_size)),
                                true);
}

namespace {
// Splits every row of `v` on `s_sep`, producing a List<String> (always
// narrow, both levels: the per-row part count and total byte count are the
// source column's own data, already known to fit an int32 row count).
// A List<String> column over `v`'s rows (always narrow, both levels): row i
// holds the parts `fn(row)` yields, a null input row a null list.
template <class Off, class Fn>
dftu_series* list_transform_w(const dftu_series* v, Fn fn) {
    RowReader r(v);
    if (!r.ok()) return nullptr;

    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> all_parts;
    dftracer::utils::dstd::Vector<std::int32_t> list_off(
        static_cast<std::size_t>(v->length + 1), 0);
    dftracer::utils::dstd::StringView sv;
    for (std::int64_t i = 0; i < v->length; ++i) {
        if (r.at(i, sv)) fn(sv, all_parts);
        if (!fits_int32_offsets(all_parts.size())) return nullptr;
        list_off[static_cast<std::size_t>(i + 1)] =
            static_cast<std::int32_t>(all_parts.size());
    }
    std::size_t ctotal = 0;
    for (const dftracer::utils::dstd::String& p : all_parts) ctotal += p.size();
    if (!fits_int32_offsets(ctotal)) return nullptr;

    auto* child = new dftu_series();
    child->type = TypeId::String;
    child->encoding = Encoding::Flat;
    child->length = static_cast<std::int64_t>(all_parts.size());
    std::size_t coff_bytes =
        static_cast<std::size_t>(all_parts.size() + 1) * sizeof(std::int32_t);
    child->offsets = new_buffer(coff_bytes);
    child->data = new_buffer(ctotal);
    std::int32_t* cod =
        reinterpret_cast<std::int32_t*>(writable(child->offsets));
    char* cbd =
        ctotal != 0 ? reinterpret_cast<char*>(writable(child->data)) : nullptr;
    std::int32_t cpos = 0;
    cod[0] = 0;
    for (std::size_t k = 0; k < all_parts.size(); ++k) {
        const dftracer::utils::dstd::String& p = all_parts[k];
        if (!p.empty()) std::memcpy(cbd + cpos, p.data(), p.size());
        cpos += static_cast<std::int32_t>(p.size());
        cod[k + 1] = cpos;
    }

    auto* out = new dftu_series();
    out->type = TypeId::List;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;  // a null input row stays a null list
    std::size_t loff_bytes =
        static_cast<std::size_t>(v->length + 1) * sizeof(std::int32_t);
    out->offsets = new_buffer(loff_bytes);
    std::memcpy(writable(out->offsets), list_off.data(), loff_bytes);
    out->set_child(adopt_series(child));
    return out;
}

template <class Fn>
dftu_series* list_transform(const dftu_series* v, Fn fn) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    return is_wide_offset_type(v->type) ? list_transform_w<std::int64_t>(v, fn)
                                        : list_transform_w<std::int32_t>(v, fn);
}

}  // namespace

dftu_series* dftu_series_list_len(const dftu_series* v) {
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_list_len(flat_v));
    DFTU_LIST_OPERAND(v, narrow, dftu_series_list_len(narrow));

    if (!v || v->type != TypeId::List || v->encoding != Encoding::Flat)
        return nullptr;
    const std::int32_t* off = dftu_series_offsets(v);
    if (!off) return nullptr;
    const std::size_t n = static_cast<std::size_t>(v->length);
    dftracer::utils::dstd::Vector<std::int64_t> len(n);
    for (std::size_t i = 0; i < n; ++i) len[i] = off[i + 1] - off[i];
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;
    out->data = new_buffer(n * sizeof(std::int64_t));
    if (n != 0)
        std::memcpy(writable(out->data), len.data(), n * sizeof(std::int64_t));
    return out;
}

dftu_series* dftu_series_list_get(const dftu_series* v, std::int64_t index) {
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_list_get(flat_v, index));
    DFTU_LIST_OPERAND(v, narrow, dftu_series_list_get(narrow, index));

    if (!v || v->type != TypeId::List || v->encoding != Encoding::Flat)
        return nullptr;
    const std::int32_t* off = dftu_series_offsets(v);
    if (!off || dftu_series_num_children(v) != 1) return nullptr;
    const std::size_t n = static_cast<std::size_t>(v->length);
    // A gather of the element at `index` (from the end when negative) per
    // row; -1 marks a null row or one whose list is too short.
    dftracer::utils::dstd::Vector<std::int64_t> idx(n, -1);
    for (std::size_t i = 0; i < n; ++i) {
        if (v->validity.block() &&
            !((v->validity.data()[i >> 3] >> (i & 7)) & 1))
            continue;
        const std::int64_t len = off[i + 1] - off[i];
        const std::int64_t k = index < 0 ? len + index : index;
        if (k >= 0 && k < len) idx[i] = off[i] + k;
    }
    dftu_series* child = dftu_series_child(v, 0);
    if (!child) return nullptr;
    dftu_series* out =
        dftu_series_take(child, idx.data(), static_cast<std::int64_t>(n));
    dftu_series_free(child);
    return out;
}

// The pandas `.str` batch. Every op below works on the column's buffers
// directly (no per-row std::string): the SIMD primitives of strsimd scan the
// whole data buffer, the builders size the output in one pass and fill it in a
// second.
namespace {

// A FLAT String/Binary column read at offset width `Off`. Offsets are
// absolute positions in `data`; a column cut from a larger one starts past 0.
template <class Off>
struct FlatStr {
    const Off* off = nullptr;
    const std::uint8_t* data = nullptr;
    const std::uint8_t* validity = nullptr;
    std::int64_t n = 0;
    bool ok = false;

    explicit FlatStr(const dftu_series* v) {
        if (!v || v->encoding != Encoding::Flat || !is_string_kind(v->type) ||
            is_wide_offset_type(v->type) != std::is_same_v<Off, std::int64_t>)
            return;
        const auto& ob = offsets_of<Off>(*v);
        if (!ob.block()) return;
        off = reinterpret_cast<const Off*>(ob.data());
        data = v->data.block() ? v->data.data() : nullptr;
        validity = v->validity.block() ? v->validity.data() : nullptr;
        n = v->length;
        ok = true;
    }
    bool is_null(std::int64_t i) const {
        return validity != nullptr && ((validity[i >> 3] >> (i & 7)) & 1) == 0;
    }
    std::int64_t lo() const {
        return n != 0 ? static_cast<std::int64_t>(off[0]) : 0;
    }
    std::int64_t hi() const {
        return n != 0 ? static_cast<std::int64_t>(off[n]) : 0;
    }
    std::int64_t len(std::int64_t i) const {
        return static_cast<std::int64_t>(off[i + 1]) - off[i];
    }
    const std::uint8_t* row(std::int64_t i) const { return data + off[i]; }
};

template <class Fn>
dftu_series* with_flat(const dftu_series* v, Fn&& fn) {
    if (!v || !is_string_kind(v->type) || v->encoding != Encoding::Flat)
        return nullptr;
    if (is_wide_offset_type(v->type)) {
        FlatStr<std::int64_t> f(v);
        return f.ok ? fn(f) : nullptr;
    }
    FlatStr<std::int32_t> f(v);
    return f.ok ? fn(f) : nullptr;
}

void share_nulls(dftu_series* out, const dftu_series* v) {
    if (!out) return;
    out->validity = v->validity;
    out->null_count = v->null_count;
}

void copy_bytes(std::uint8_t* dst, const std::uint8_t* src, std::int64_t n) {
    if (n > 0) std::memcpy(dst, src, static_cast<std::size_t>(n));
}

constexpr std::int64_t BUILD_GRAIN = 1 << 14;

// A narrow String column of `n` rows: row i is `len_of(i)` bytes that
// `fill_of(i, dst)` writes (a null row is empty and never asked). Sizes the
// output in one pass and fills it in a second, across the pool for a large
// column. nullptr when the bytes pass what an int32 offset reaches.
template <class IsNull, class LenFn, class FillFn>
dftu_series* build_flat_string(std::int64_t n, IsNull is_null, LenFn len_of,
                               FillFn fill_of) {
    auto offb =
        new_buffer(static_cast<std::size_t>(n + 1) * sizeof(std::int32_t));
    auto* od = reinterpret_cast<std::int32_t*>(writable(offb));
    std::int64_t total = 0;
    od[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        if (!is_null(i)) {
            const std::int64_t l = len_of(i);
            if (l < 0 || dstd::bits::add_overflow(total, l, &total) ||
                total > std::numeric_limits<std::int32_t>::max())
                return nullptr;
        }
        od[i + 1] = static_cast<std::int32_t>(total);
    }
    auto datab = new_buffer(static_cast<std::size_t>(total));
    std::uint8_t* d = writable(datab);
    auto body = [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i)
            if (!is_null(i)) fill_of(i, d + od[i]);
    };
    if (n > BUILD_GRAIN && parallel_backend_installed())
        parallel_for(n, BUILD_GRAIN, body);
    else
        body(0, n);
    auto* out = new dftu_series();
    out->type = TypeId::String;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->offsets = std::move(offb);
    out->data = std::move(datab);
    return out;
}

// One string op over a single column: the output shares its nulls.
template <class LenFn, class FillFn>
dftu_series* map_strings(const dftu_series* v, LenFn len_of, FillFn fill_of) {
    dftu_series* out = with_flat(v, [&](const auto& f) {
        return build_flat_string(
            f.n, [&](std::int64_t i) { return f.is_null(i); },
            [&](std::int64_t i) { return len_of(f, i); },
            [&](std::int64_t i, std::uint8_t* dst) { fill_of(f, i, dst); });
    });
    share_nulls(out, v);
    return out;
}

// The bytes the rows of `f` span: from offset `lo`, `size` long, at `p`
// (null for an empty buffer).
struct RowBytes {
    std::int64_t lo;
    std::size_t size;
    const std::uint8_t* p;
};

template <class F>
RowBytes row_bytes(const F& f) {
    const std::int64_t lo = f.lo();
    return {lo, static_cast<std::size_t>(f.hi() - lo),
            f.data != nullptr ? f.data + lo : nullptr};
}

// The bit arrays of one kind over p[0, n), across the pool for a large buffer.
struct Bits {
    dftracer::utils::dstd::Vector<std::uint64_t> bad;
    dftracer::utils::dstd::Vector<std::uint64_t> aux;
};

Bits compute_bits(dataframe::strsimd::BitKind kind, const std::uint8_t* p,
                  std::size_t n, std::uint8_t eq, bool want_aux) {
    const std::size_t words = (n + 63) / 64;
    Bits b;
    b.bad.assign(words + 1, 0);
    if (want_aux) b.aux.assign(words + 1, 0);
    std::uint64_t* bp = b.bad.data();
    std::uint64_t* ap = want_aux ? b.aux.data() : nullptr;
    constexpr std::int64_t CHUNK = 1 << 14;  // words: 1 MiB of bytes
    if (static_cast<std::int64_t>(words) > CHUNK &&
        parallel_backend_installed()) {
        parallel_for(static_cast<std::int64_t>(words), CHUNK,
                     [&](std::int64_t b0, std::int64_t e0) {
                         dataframe::strsimd::class_bits(
                             kind, p, n, static_cast<std::size_t>(b0),
                             static_cast<std::size_t>(e0), eq, bp, ap);
                     });
    } else if (words != 0) {
        dataframe::strsimd::class_bits(kind, p, n, 0, words, eq, bp, ap);
    }
    return b;
}

// Narrow String out of a List<String> shape: row i of the list holds
// `list_off[i + 1] - list_off[i]` strings.
dftu_series* make_str_list(
    const dftu_series* v,
    dftracer::utils::dstd::Span<const std::int32_t> list_off,
    std::int64_t parts, BufferView coff, BufferView cdata) {
    auto* child = new dftu_series();
    child->type = TypeId::String;
    child->encoding = Encoding::Flat;
    child->length = parts;
    child->offsets = std::move(coff);
    child->data = std::move(cdata);
    auto* out = new dftu_series();
    out->type = TypeId::List;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;  // a null input row stays a null list
    const std::size_t loff_bytes = list_off.size() * sizeof(std::int32_t);
    out->offsets = new_buffer(loff_bytes);
    std::memcpy(writable(out->offsets), list_off.data(), loff_bytes);
    out->set_child(adopt_series(child));
    return out;
}

// The first (last, when `from_right`) place in row [s, e) of p where `sep`
// occurs, or NPOS: candidate bits of sep's first byte, each verified.
std::size_t find_sep(const std::uint64_t* cand, const std::uint8_t* p,
                     std::size_t s, std::size_t e,
                     dftracer::utils::dstd::StringView sep, bool from_right) {
    const std::size_t sl = sep.size();
    if (e - s < sl) return dataframe::strsimd::NPOS;
    const std::size_t limit = e - sl + 1;  // one past the last start
    auto verify = [&](std::size_t q) {
        return sl == 1 || std::memcmp(p + q + 1, sep.data() + 1, sl - 1) == 0;
    };
    if (!from_right) {
        std::size_t pos = s;
        while (pos < limit) {
            const std::size_t q =
                dataframe::strsimd::bits_next(cand, pos, limit);
            if (q >= limit) return dataframe::strsimd::NPOS;
            if (verify(q)) return q;
            pos = q + 1;
        }
        return dataframe::strsimd::NPOS;
    }
    std::size_t lim = limit;
    while (lim > s) {
        const std::size_t q = dataframe::strsimd::bits_prev(cand, s, lim);
        if (q == dataframe::strsimd::NPOS) return dataframe::strsimd::NPOS;
        if (verify(q)) return q;
        lim = q;
    }
    return dataframe::strsimd::NPOS;
}

dftu_series* case_impl(const dftu_series* v, dataframe::strsimd::CaseKind kind,
                       bool capitalize) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    const bool wide = is_wide_offset_type(v->type);
    auto run = [&](const auto& f) -> dftu_series* {
        auto* out = new dftu_series();
        out->type = wide ? TypeId::LargeString : TypeId::String;
        out->encoding = Encoding::Flat;
        out->length = v->length;
        out->null_count = v->null_count;
        out->validity = v->validity;
        using Off = std::remove_const_t<std::remove_pointer_t<decltype(f.off)>>;
        const std::int64_t base = f.lo();
        const std::size_t data_size =
            v->data.block() ? static_cast<std::size_t>(f.hi() - base) : 0;
        window_offsets<Off>(*v, *out, base);
        out->data = new_buffer(data_size);
        if (data_size == 0) return out;
        const std::uint8_t* in = v->data.data() + base;
        std::uint8_t* o = writable(out->data);
        dataframe::strsimd::case_map(
            capitalize ? dataframe::strsimd::CaseKind::Lower : kind, in, o,
            data_size);
        if (capitalize || kind == dataframe::strsimd::CaseKind::Title) {
            // A row's first byte has no previous byte: it is upper-cased when
            // lower, whatever sat before it in the buffer.
            for (std::int64_t i = 0; i < f.n; ++i) {
                if (f.len(i) <= 0) continue;
                const std::int64_t s = f.off[i] - base;
                o[s] = dstd::is_ascii_lower(static_cast<char>(in[s]))
                           ? static_cast<std::uint8_t>(in[s] - 32)
                           : in[s];
            }
        }
        return out;
    };
    if (wide) {
        FlatStr<std::int64_t> f(v);
        return f.ok ? run(f) : nullptr;
    }
    FlatStr<std::int32_t> f(v);
    return f.ok ? run(f) : nullptr;
}

dftu_series* is_impl(const dftu_series* v, int cls) {
    dataframe::strsimd::BitKind kind = dataframe::strsimd::BitKind::Alnum;
    bool want_aux = false;
    switch (cls) {
        case DFTU_STR_ALNUM:
            kind = dataframe::strsimd::BitKind::Alnum;
            break;
        case DFTU_STR_ALPHA:
            kind = dataframe::strsimd::BitKind::Alpha;
            break;
        case DFTU_STR_DIGIT:
        case DFTU_STR_DECIMAL:
        case DFTU_STR_NUMERIC:
            kind = dataframe::strsimd::BitKind::Digit;
            break;
        case DFTU_STR_SPACE:
            kind = dataframe::strsimd::BitKind::Space;
            break;
        case DFTU_STR_LOWER:
            kind = dataframe::strsimd::BitKind::Lower;
            want_aux = true;
            break;
        case DFTU_STR_UPPER:
            kind = dataframe::strsimd::BitKind::Upper;
            want_aux = true;
            break;
        case DFTU_STR_TITLE:
            kind = dataframe::strsimd::BitKind::Title;
            want_aux = true;
            break;
        default:
            return nullptr;
    }
    const bool title = kind == dataframe::strsimd::BitKind::Title;
    return with_flat(v, [&](const auto& f) -> dftu_series* {
        const auto [lo, nbytes, p] = row_bytes(f);
        // Short strings: one vector pass over the whole buffer, then a bit
        // range per row. Long strings: scan each row and stop at its first
        // bad vector (no bit arrays at all).
        const std::int64_t avg =
            f.n > 0 ? static_cast<std::int64_t>(nbytes) / f.n : 0;
        const dataframe::strsimd::PredStrategy strat =
            dataframe::strsimd::pred_strategy();
        const bool by_rows = strat == dataframe::strsimd::PredStrategy::Rows ||
                             (strat == dataframe::strsimd::PredStrategy::Auto &&
                              avg >= dataframe::strsimd::PRED_ROWS_MIN_AVG);
        Bits bits;
        if (!by_rows) bits = compute_bits(kind, p, nbytes, 0, want_aux);
        const std::uint64_t* bad = bits.bad.data();
        const std::uint64_t* aux =
            want_aux && !by_rows ? bits.aux.data() : nullptr;

        auto* out = new dftu_series();
        out->type = TypeId::Bool;
        out->encoding = Encoding::Flat;
        out->length = f.n;
        out->null_count = v->null_count;
        out->validity = v->validity;
        const std::size_t bytes = buffer_bytes(TypeId::Bool, f.n);
        out->data = new_buffer(bytes);
        std::memset(writable(out->data), 0, bytes);
        std::uint8_t* res = writable(out->data);
        auto rows = [&](std::int64_t b, std::int64_t e) {
            if (by_rows) {
                dataframe::strsimd::class_rows(kind, f.data, f.off, lo, b, e,
                                               res);
                return;
            }
            for (std::int64_t i = b; i < e; ++i) {
                const std::size_t s = static_cast<std::size_t>(f.off[i] - lo);
                const std::size_t t =
                    static_cast<std::size_t>(f.off[i + 1] - lo);
                if (s >= t) continue;  // an empty string is in no class
                bool yes;
                if (title) {
                    // The first byte has no previous byte, so it breaks the
                    // rule when lower; the rest read the bit array.
                    yes = !dstd::is_ascii_lower(static_cast<char>(p[s])) &&
                          !dataframe::strsimd::bits_any(bad, s + 1, t) &&
                          dataframe::strsimd::bits_any(aux, s, t);
                } else {
                    yes = !dataframe::strsimd::bits_any(bad, s, t) &&
                          (aux == nullptr ||
                           dataframe::strsimd::bits_any(aux, s, t));
                }
                if (yes)
                    res[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
            }
        };
        constexpr std::int64_t ROW_GRAIN = 1 << 15;  // a multiple of 8
        if (f.n > ROW_GRAIN && parallel_backend_installed())
            parallel_for(f.n, ROW_GRAIN, rows);
        else
            rows(0, f.n);
        return out;
    });
}

// Pad / center: `mode` 0 pads the start, 1 the end, 2 centers.
dftu_series* pad_impl(const dftu_series* v, std::int64_t width, char fill,
                      int mode) {
    return map_strings(
        v,
        [width](const auto& f, std::int64_t i) {
            return std::max<std::int64_t>(f.len(i), width);
        },
        [width, fill, mode](const auto& f, std::int64_t i, std::uint8_t* dst) {
            const std::int64_t len = f.len(i);
            if (len >= width) {
                copy_bytes(dst, f.row(i), len);
                return;
            }
            const std::int64_t gap = width - len;
            // CPython's center puts an odd gap's extra fill on the left when
            // the width is odd, else on the right.
            const std::int64_t left = mode == 0   ? gap
                                      : mode == 1 ? 0
                                                  : gap / 2 + (gap & width & 1);
            std::memset(dst, fill, static_cast<std::size_t>(left));
            copy_bytes(dst + left, f.row(i), len);
            std::memset(dst + left + len, fill,
                        static_cast<std::size_t>(gap - left));
        });
}

dftu_series* zfill_impl(const dftu_series* v, std::int64_t width) {
    return map_strings(
        v,
        [width](const auto& f, std::int64_t i) {
            return std::max<std::int64_t>(f.len(i), width);
        },
        [width](const auto& f, std::int64_t i, std::uint8_t* dst) {
            const std::int64_t len = f.len(i);
            const std::uint8_t* r = f.row(i);
            if (len >= width) {
                copy_bytes(dst, r, len);
                return;
            }
            const std::int64_t gap = width - len;
            // A leading sign stays first; the zeros go after it.
            const bool sign = len > 0 && (r[0] == '+' || r[0] == '-');
            std::int64_t at = 0;
            if (sign) dst[at++] = r[0];
            std::memset(dst + at, '0', static_cast<std::size_t>(gap));
            at += gap;
            copy_bytes(dst + at, r + (sign ? 1 : 0), len - (sign ? 1 : 0));
        });
}

dftu_series* remove_affix_impl(const dftu_series* v,
                               dftracer::utils::dstd::StringView a,
                               bool prefix) {
    const auto plen = static_cast<std::int64_t>(a.size());
    auto cut = [a, plen, prefix](const auto& f,
                                 std::int64_t i) -> std::int64_t {
        const std::int64_t len = f.len(i);
        if (plen == 0 || len < plen) return 0;
        const std::uint8_t* at = f.row(i) + (prefix ? 0 : len - plen);
        return std::memcmp(at, a.data(), static_cast<std::size_t>(plen)) == 0
                   ? plen
                   : 0;
    };
    return map_strings(
        v,
        [&cut](const auto& f, std::int64_t i) { return f.len(i) - cut(f, i); },
        [&cut, prefix](const auto& f, std::int64_t i, std::uint8_t* dst) {
            const std::int64_t c = cut(f, i);
            copy_bytes(dst, f.row(i) + (prefix ? c : 0), f.len(i) - c);
        });
}

dftu_series* repeat_impl(const dftu_series* v, std::int64_t n) {
    return map_strings(
        v,
        [n](const auto& f, std::int64_t i) {
            std::int64_t total;
            if (dstd::bits::mul_overflow(f.len(i), n, &total))
                return std::numeric_limits<std::int64_t>::max();
            return total;
        },
        [n](const auto& f, std::int64_t i, std::uint8_t* dst) {
            const std::int64_t len = f.len(i);
            const std::int64_t total = len * n;
            if (total == 0) return;
            copy_bytes(dst, f.row(i), len);
            // Double the filled prefix until the row is full.
            std::int64_t filled = len;
            while (filled < total) {
                const std::int64_t c = std::min(filled, total - filled);
                std::memcpy(dst + filled, dst, static_cast<std::size_t>(c));
                filled += c;
            }
        });
}

// The byte offset of character `k` of a row of `n` bytes, `n` past its last
// character. A byte that does not start a UTF-8 sequence starts no character.
std::int64_t char_offset(const std::uint8_t* row, std::int64_t n,
                         std::int64_t k) {
    std::int64_t i = 0;
    for (; i < n; ++i) {
        if ((row[i] & 0xC0) == 0x80) continue;
        if (k-- == 0) return i;
    }
    return n;
}

std::int64_t char_count(const std::uint8_t* row, std::int64_t n) {
    std::int64_t count = 0;
    for (std::int64_t i = 0; i < n; ++i) count += (row[i] & 0xC0) != 0x80;
    return count;
}

bool is_ascii(const std::uint8_t* row, std::int64_t n) {
    std::uint8_t any = 0;
    for (std::int64_t i = 0; i < n; ++i) any |= row[i];
    return any < 0x80;
}

// The characters [b, e) that `chars(count)` names in each row, cut at UTF-8
// character starts, so a part is valid text.
template <class Chars>
dftu_series* char_slice(const dftu_series* v, const Chars& chars) {
    using dftracer::utils::dstd::Pair;
    auto bytes = [&chars](const std::uint8_t* row, std::int64_t n) {
        if (is_ascii(row, n)) return chars(n);
        const auto [b, e] = chars(char_count(row, n));
        if (e <= b) return Pair<std::int64_t, std::int64_t>(0, 0);
        // Bytes before the first character go with it.
        const std::int64_t from = b == 0 ? 0 : char_offset(row, n, b);
        return Pair<std::int64_t, std::int64_t>(
            from, from + char_offset(row + from, n - from, e - b));
    };
    return map_strings(
        v,
        [&bytes](const auto& f, std::int64_t i) {
            const auto [b, e] = bytes(f.row(i), f.len(i));
            return e - b;
        },
        [&bytes](const auto& f, std::int64_t i, std::uint8_t* dst) {
            const auto [b, e] = bytes(f.row(i), f.len(i));
            copy_bytes(dst, f.row(i) + b, e - b);
        });
}

dftu_series* slice_impl(const dftu_series* v, std::int64_t start,
                        std::int64_t length) {
    // A negative start counts from the end, a negative length runs to the end
    // (polars slice with no length).
    return char_slice(v, [start, length](std::int64_t len) {
        std::int64_t b = start < 0 ? start + len : start;
        b = std::clamp<std::int64_t>(b, 0, len);
        const std::int64_t e =
            length < 0 || length >= len - b ? len : b + length;
        return dftracer::utils::dstd::Pair<std::int64_t, std::int64_t>(b, e);
    });
}

dftu_series* slice_stop_impl(const dftu_series* v, std::int64_t start,
                             std::int64_t stop) {
    // Python's s[start:stop]: either bound counts from the end when negative.
    return char_slice(v, [start, stop](std::int64_t len) {
        auto at = [len](std::int64_t k) {
            return std::clamp<std::int64_t>(k < 0 ? k + len : k, 0, len);
        };
        const std::int64_t b = at(start);
        return dftracer::utils::dstd::Pair<std::int64_t, std::int64_t>(
            b, std::max(b, at(stop)));
    });
}

template <class OffA, class OffB>
dftu_series* cat_impl(const dftu_series* a, const dftu_series* b) {
    FlatStr<OffA> fa(a);
    FlatStr<OffB> fb(b);
    if (!fa.ok || !fb.ok) return nullptr;
    dftu_series* out = build_flat_string(
        fa.n, [&](std::int64_t i) { return fa.is_null(i) || fb.is_null(i); },
        [&](std::int64_t i) { return fa.len(i) + fb.len(i); },
        [&](std::int64_t i, std::uint8_t* dst) {
            copy_bytes(dst, fa.row(i), fa.len(i));
            copy_bytes(dst + fa.len(i), fb.row(i), fb.len(i));
        });
    if (!out) return nullptr;
    if (fa.validity == nullptr && fb.validity == nullptr) return out;
    // A null on either side is null: the validity is the two ANDed.
    const std::size_t vbytes = buffer_bytes(TypeId::Bool, fa.n);
    auto valid = new_buffer(vbytes);
    std::int64_t valid_rows = 0;
    for (std::size_t k = 0; k < vbytes; ++k) {
        std::uint8_t w =
            static_cast<std::uint8_t>((fa.validity ? fa.validity[k] : 0xFF) &
                                      (fb.validity ? fb.validity[k] : 0xFF));
        const std::int64_t rows_here =
            std::min<std::int64_t>(8, fa.n - static_cast<std::int64_t>(k) * 8);
        if (rows_here < 8)
            w &= static_cast<std::uint8_t>((1u << rows_here) - 1);
        writable(valid)[k] = w;
        valid_rows += dstd::bits::popcount_u64(w);
    }
    out->null_count = fa.n - valid_rows;
    out->validity = out->null_count != 0 ? std::move(valid) : BufferView{};
    return out;
}

template <class ChildOff>
dftu_series* join_impl(const dftu_series* v, const dftu_series& child,
                       dftracer::utils::dstd::StringView sep) {
    FlatStr<ChildOff> c(&child);
    if (!c.ok) return nullptr;
    const std::int32_t* off = dftu_series_offsets(v);
    const auto sl = static_cast<std::int64_t>(sep.size());
    auto is_null = [&](std::int64_t i) {
        return v->validity.block() &&
               !((v->validity.data()[i >> 3] >> (i & 7)) & 1);
    };
    dftu_series* out = build_flat_string(
        v->length, is_null,
        [&](std::int64_t i) {
            const std::int64_t cnt = off[i + 1] - off[i];
            const std::int64_t bytes =
                static_cast<std::int64_t>(c.off[off[i + 1]]) - c.off[off[i]];
            return bytes + (cnt > 0 ? (cnt - 1) * sl : 0);
        },
        [&](std::int64_t i, std::uint8_t* dst) {
            const std::int64_t cnt = off[i + 1] - off[i];
            if (cnt == 0) return;
            if (sl == 0 || cnt == 1) {
                // The elements are back to back: one copy.
                copy_bytes(dst, c.data + c.off[off[i]],
                           static_cast<std::int64_t>(c.off[off[i + 1]]) -
                               c.off[off[i]]);
                return;
            }
            for (std::int32_t k = off[i]; k < off[i + 1]; ++k) {
                if (k != off[i]) {
                    std::memcpy(dst, sep.data(), static_cast<std::size_t>(sl));
                    dst += sl;
                }
                copy_bytes(dst, c.row(k), c.len(k));
                dst += c.len(k);
            }
        });
    share_nulls(out, v);
    return out;
}

// Pass 1 of a string-to-list split over the rows of `f`: `row(i, s, e, parts,
// bytes)` adds the parts and bytes of non-null row i, whose bytes are
// [s, e) of the column. `list_off` gets the part count up to each row. False
// when the parts or bytes outgrow int32 offsets.
template <class F, class Row>
bool list_pass1(const F& f, std::int64_t lo,
                dftracer::utils::dstd::Vector<std::int32_t>& list_off,
                std::int64_t& parts, std::int64_t& bytes, Row&& row) {
    for (std::int64_t i = 0; i < f.n; ++i) {
        if (!f.is_null(i)) {
            const std::size_t s = static_cast<std::size_t>(f.off[i] - lo);
            const std::size_t e = static_cast<std::size_t>(f.off[i + 1] - lo);
            row(i, s, e, parts, bytes);
            if (parts > std::numeric_limits<std::int32_t>::max()) return false;
        }
        list_off[static_cast<std::size_t>(i + 1)] =
            static_cast<std::int32_t>(parts);
    }
    return bytes <= std::numeric_limits<std::int32_t>::max();
}

// The part offsets (starting at 0) and the part bytes that pass 2 writes.
struct ListBuffers {
    BufferView coff;
    BufferView cdata;
    std::int32_t* co;
    std::uint8_t* cd;

    ListBuffers(std::int64_t parts, std::int64_t bytes)
        : coff(new_buffer(static_cast<std::size_t>(parts + 1) *
                          sizeof(std::int32_t))),
          cdata(new_buffer(static_cast<std::size_t>(bytes))),
          co(reinterpret_cast<std::int32_t*>(writable(coff))),
          cd(writable(cdata)) {
        co[0] = 0;
    }
};

template <class F>
dftu_series* split_impl(const dftu_series* v, const F& f,
                        dftracer::utils::dstd::StringView sep,
                        std::int64_t max_splits, bool from_right) {
    const std::int64_t n = f.n;
    const auto [lo, nbytes, p] = row_bytes(f);
    const std::size_t sl = sep.size();
    Bits cand;
    if (sl != 0)
        cand = compute_bits(dataframe::strsimd::BitKind::Eq, p, nbytes,
                            static_cast<std::uint8_t>(sep[0]), false);

    // Pass 1: where the separator occurs in each row, the part counts and
    // the bytes the parts hold.
    dftracer::utils::dstd::Vector<std::size_t> hits;
    dftracer::utils::dstd::Vector<std::int32_t> list_off(
        static_cast<std::size_t>(n + 1), 0);
    std::int64_t parts = 0, bytes = 0;
    if (!list_pass1(
            f, lo, list_off, parts, bytes,
            [&](std::int64_t, std::size_t s, std::size_t e,
                std::int64_t& n_parts, std::int64_t& n_bytes) {
                const std::size_t before = hits.size();
                const auto room = [&] {
                    return max_splits <= 0 ||
                           static_cast<std::int64_t>(hits.size() - before) <
                               max_splits;
                };
                if (!from_right) {
                    std::size_t pos = s;
                    while (sl != 0 && pos < e && room()) {
                        const std::size_t q =
                            find_sep(cand.bad.data(), p, pos, e, sep, false);
                        if (q == dataframe::strsimd::NPOS) break;
                        hits.push_back(q);
                        pos = q + sl;
                    }
                } else {
                    // As Python's rsplit: scan from the end, so an
                    // overlapping separator splits at its last place.
                    std::size_t end = e;
                    while (sl != 0 && end > s && room()) {
                        const std::size_t q =
                            find_sep(cand.bad.data(), p, s, end, sep, true);
                        if (q == dataframe::strsimd::NPOS) break;
                        hits.push_back(q);
                        end = q;
                    }
                    std::reverse(
                        hits.begin() + static_cast<std::ptrdiff_t>(before),
                        hits.end());
                }
                const std::int64_t h =
                    static_cast<std::int64_t>(hits.size() - before);
                n_parts += h + 1;
                n_bytes += static_cast<std::int64_t>(e - s) -
                           h * static_cast<std::int64_t>(sl);
            }))
        return nullptr;

    // Pass 2: copy the parts.
    ListBuffers out(parts, bytes);
    std::int32_t* const co = out.co;
    std::uint8_t* const cd = out.cd;
    std::int64_t at = 0, k = 0;
    std::size_t h = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        if (f.is_null(i)) continue;
        const std::size_t e = static_cast<std::size_t>(f.off[i + 1] - lo);
        std::size_t start = static_cast<std::size_t>(f.off[i] - lo);
        auto emit = [&](std::size_t from, std::size_t to) {
            copy_bytes(cd + at, p + from, static_cast<std::int64_t>(to - from));
            at += static_cast<std::int64_t>(to - from);
            co[++k] = static_cast<std::int32_t>(at);
        };
        while (h < hits.size() && hits[h] < e) {
            emit(start, hits[h]);
            start = hits[h] + sl;
            ++h;
        }
        emit(start, e);
    }
    return make_str_list(v, list_off, parts, std::move(out.coff),
                         std::move(out.cdata));
}

template <class F>
dftu_series* partition_impl(const dftu_series* v, const F& f,
                            dftracer::utils::dstd::StringView sep, bool right) {
    const std::int64_t n = f.n;
    const auto [lo, nbytes, p] = row_bytes(f);
    const std::size_t sl = sep.size();
    const Bits cand = compute_bits(dataframe::strsimd::BitKind::Eq, p, nbytes,
                                   static_cast<std::uint8_t>(sep[0]), false);
    dftracer::utils::dstd::Vector<std::size_t> at(static_cast<std::size_t>(n),
                                                  dataframe::strsimd::NPOS);
    dftracer::utils::dstd::Vector<std::int32_t> list_off(
        static_cast<std::size_t>(n + 1), 0);
    std::int64_t parts = 0, bytes = 0;
    if (!list_pass1(f, lo, list_off, parts, bytes,
                    [&](std::int64_t i, std::size_t s, std::size_t e,
                        std::int64_t& n_parts, std::int64_t& n_bytes) {
                        at[static_cast<std::size_t>(i)] =
                            find_sep(cand.bad.data(), p, s, e, sep, right);
                        n_parts += 3;
                        n_bytes += static_cast<std::int64_t>(e - s);
                    }))
        return nullptr;
    ListBuffers out(parts, bytes);
    std::int32_t* const co = out.co;
    std::uint8_t* const cd = out.cd;
    std::int64_t w = 0, k = 0;
    auto put = [&](const std::uint8_t* src, std::int64_t len) {
        copy_bytes(cd + w, src, len);
        w += len;
        co[++k] = static_cast<std::int32_t>(w);
    };
    for (std::int64_t i = 0; i < n; ++i) {
        if (f.is_null(i)) continue;
        const std::size_t s = static_cast<std::size_t>(f.off[i] - lo);
        const std::size_t e = static_cast<std::size_t>(f.off[i + 1] - lo);
        const std::size_t q = at[static_cast<std::size_t>(i)];
        if (q == dataframe::strsimd::NPOS) {
            // Python: (row, "", "") for partition, ("", "", row) for
            // rpartition.
            if (!right) {
                put(p + s, static_cast<std::int64_t>(e - s));
                put(p, 0);
                put(p, 0);
            } else {
                put(p, 0);
                put(p, 0);
                put(p + s, static_cast<std::int64_t>(e - s));
            }
            continue;
        }
        put(p + s, static_cast<std::int64_t>(q - s));
        put(p + q, static_cast<std::int64_t>(sl));
        put(p + q + sl, static_cast<std::int64_t>(e - q - sl));
    }
    return make_str_list(v, list_off, parts, std::move(out.coff),
                         std::move(out.cdata));
}

template <class F>
dftu_series* rfind_impl(const dftu_series* v, const F& f,
                        dftracer::utils::dstd::StringView needle) {
    const auto [lo, nbytes, p] = row_bytes(f);
    Bits cand;
    if (!needle.empty())
        cand = compute_bits(dataframe::strsimd::BitKind::Eq, p, nbytes,
                            static_cast<std::uint8_t>(needle[0]), false);
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = f.n;
    out->null_count = v->null_count;
    out->validity = v->validity;
    out->data = new_buffer(buffer_bytes(TypeId::Int64, f.n));
    auto* r = reinterpret_cast<std::int64_t*>(writable(out->data));
    for (std::int64_t i = 0; i < f.n; ++i) {
        if (f.is_null(i)) {
            r[i] = 0;
            continue;
        }
        const std::size_t s = static_cast<std::size_t>(f.off[i] - lo);
        const std::size_t e = static_cast<std::size_t>(f.off[i + 1] - lo);
        if (needle.empty()) {
            r[i] = static_cast<std::int64_t>(e - s);
            continue;
        }
        const std::size_t q = find_sep(cand.bad.data(), p, s, e, needle, true);
        r[i] = q == dataframe::strsimd::NPOS ? -1
                                             : static_cast<std::int64_t>(q - s);
    }
    return out;
}

std::int64_t count_literal(dftracer::utils::dstd::StringView s,
                           dftracer::utils::dstd::StringView pat) {
    if (pat.empty()) return static_cast<std::int64_t>(s.size()) + 1;
    std::int64_t n = 0;
    std::size_t pos = 0;
    while (true) {
        const std::size_t hit = s.find(pat, pos);
        if (hit == dftracer::utils::dstd::StringView::npos) break;
        ++n;
        pos = hit + pat.size();
    }
    return n;
}

}  // namespace

namespace {

using SliceFn = dftu_series* (*)(const dftu_series*, std::int64_t,
                                 std::int64_t);

// The C entry of a string slice: dictionary and view input run `Self` on
// the values, flat input runs `Impl`.
template <SliceFn Self, SliceFn Impl>
dftu_series* slice_entry(const dftu_series* v, std::int64_t a, std::int64_t b) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, Self, a, b);
    DFTU_FLAT_OPERAND(v, flat_v, Self(flat_v, a, b));
    return Impl(v, a, b);
}

// The entry of a pad op that pads `side` (0 start, 1 end, 2 both).
template <dftu_series* (*Self)(const dftu_series*, std::int64_t, char),
          int Side>
dftu_series* pad_entry(const dftu_series* v, std::int64_t width, char fill) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, Self, width, fill);
    DFTU_FLAT_OPERAND(v, flat_v, Self(flat_v, width, fill));
    return pad_impl(v, width, fill, Side);
}

}  // namespace

dftu_series* dftu_series_str_slice(const dftu_series* v, std::int64_t start,
                                   std::int64_t length) {
    return slice_entry<dftu_series_str_slice, slice_impl>(v, start, length);
}

dftu_series* dftu_series_str_slice_stop(const dftu_series* v,
                                        std::int64_t start, std::int64_t stop) {
    return slice_entry<dftu_series_str_slice_stop, slice_stop_impl>(v, start,
                                                                    stop);
}

dftu_series* dftu_series_str_pad_start(const dftu_series* v, std::int64_t width,
                                       char fill) {
    return pad_entry<dftu_series_str_pad_start, 0>(v, width, fill);
}
dftu_series* dftu_series_str_pad_end(const dftu_series* v, std::int64_t width,
                                     char fill) {
    return pad_entry<dftu_series_str_pad_end, 1>(v, width, fill);
}
dftu_series* dftu_series_str_center(const dftu_series* v, std::int64_t width,
                                    char fill) {
    return pad_entry<dftu_series_str_center, 2>(v, width, fill);
}
dftu_series* dftu_series_str_zfill(const dftu_series* v, std::int64_t width) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_zfill, width);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_zfill(flat_v, width));
    return zfill_impl(v, width);
}

dftu_series* dftu_series_str_split(const dftu_series* v, const char* sep,
                                   std::int32_t sep_size) {
    return dftu_series_str_split_n(v, sep, sep_size, 0, 0);
}

dftu_series* dftu_series_str_split_n(const dftu_series* v, const char* sep,
                                     std::int32_t sep_size,
                                     std::int64_t max_splits,
                                     std::int32_t from_right) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_FLAT_OPERAND(
        v, flat_v,
        dftu_series_str_split_n(flat_v, sep, sep_size, max_splits, from_right));
    // An empty separator is no split point: one part, the whole row.
    const dftracer::utils::dstd::StringView s_sep(
        sep, static_cast<std::size_t>(sep_size));
    return with_flat(v, [&](const auto& f) {
        return split_impl(v, f, s_sep, max_splits, from_right != 0);
    });
}

dftu_series* dftu_series_str_partition(const dftu_series* v, const char* sep,
                                       std::int32_t sep_size,
                                       std::int32_t from_right) {
    if (!v || !is_string_kind(v->type) || sep_size <= 0) return nullptr;
    DFTU_FLAT_OPERAND(
        v, flat_v,
        dftu_series_str_partition(flat_v, sep, sep_size, from_right));
    const dftracer::utils::dstd::StringView s_sep(
        sep, static_cast<std::size_t>(sep_size));
    return with_flat(v, [&](const auto& f) {
        return partition_impl(v, f, s_sep, from_right != 0);
    });
}

dftu_series* dftu_series_str_rfind(const dftu_series* v, const char* needle,
                                   std::int32_t needle_size) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_FLAT_OPERAND(v, flat_v,
                      dftu_series_str_rfind(flat_v, needle, needle_size));
    const dftracer::utils::dstd::StringView n(
        needle, static_cast<std::size_t>(needle_size));
    return with_flat(v, [&](const auto& f) { return rfind_impl(v, f, n); });
}

dftu_series* dftu_series_str_case(const dftu_series* v, std::int32_t op) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_case, op);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_case(flat_v, op));
    switch (static_cast<dftu_str_case>(op)) {
        case DFTU_STR_CAPITALIZE:
            return case_impl(v, dataframe::strsimd::CaseKind::Lower, true);
        case DFTU_STR_TITLE_CASE:
            return case_impl(v, dataframe::strsimd::CaseKind::Title, false);
        case DFTU_STR_SWAPCASE:
            return case_impl(v, dataframe::strsimd::CaseKind::Swapcase, false);
    }
    return nullptr;
}

dftu_series* dftu_series_str_is(const dftu_series* v, std::int32_t cls) {
    if (!v) return nullptr;
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_is(flat_v, cls));
    return is_impl(v, cls);
}

dftu_series* dftu_series_str_count(const dftu_series* v, const char* pat,
                                   std::int32_t pat_size) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    dftracer::utils::dstd::StringView p(pat,
                                        static_cast<std::size_t>(pat_size));
    return string_int64(v, [p](dftracer::utils::dstd::StringView s) {
        return count_literal(s, p);
    });
}

dftu_series* dftu_series_str_remove_prefix(const dftu_series* v,
                                           const char* prefix,
                                           std::int32_t len) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_remove_prefix, prefix, len);
    DFTU_FLAT_OPERAND(v, flat_v,
                      dftu_series_str_remove_prefix(flat_v, prefix, len));
    return remove_affix_impl(v,
                             dftracer::utils::dstd::StringView(
                                 prefix, static_cast<std::size_t>(len)),
                             true);
}

dftu_series* dftu_series_str_remove_suffix(const dftu_series* v,
                                           const char* suffix,
                                           std::int32_t len) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_remove_suffix, suffix, len);
    DFTU_FLAT_OPERAND(v, flat_v,
                      dftu_series_str_remove_suffix(flat_v, suffix, len));
    return remove_affix_impl(v,
                             dftracer::utils::dstd::StringView(
                                 suffix, static_cast<std::size_t>(len)),
                             false);
}

dftu_series* dftu_series_str_repeat(const dftu_series* v, std::int64_t n) {
    if (!v || !is_string_kind(v->type) || n < 0) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_repeat, n);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_repeat(flat_v, n));
    return repeat_impl(v, n);
}

dftu_series* dftu_series_str_cat(const dftu_series* a, const dftu_series* b) {
    if (!a || !b) return nullptr;
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_str_cat(flat_a, b));
    DFTU_FLAT_OPERAND(b, flat_b, dftu_series_str_cat(a, flat_b));
    if (!is_string_kind(a->type) || !is_string_kind(b->type) ||
        a->length != b->length)
        return nullptr;
    const bool wa = is_wide_offset_type(a->type);
    const bool wb = is_wide_offset_type(b->type);
    if (wa && wb) return cat_impl<std::int64_t, std::int64_t>(a, b);
    if (wa) return cat_impl<std::int64_t, std::int32_t>(a, b);
    if (wb) return cat_impl<std::int32_t, std::int64_t>(a, b);
    return cat_impl<std::int32_t, std::int32_t>(a, b);
}

namespace dftracer::utils::dataframe {

Series str_affix(const Series& v, dstd::StringView piece, bool before) {
    const Series flat = v.is_flat() ? v.share() : v.materialize();
    const auto size = static_cast<std::int64_t>(piece.size());
    const auto* bytes = reinterpret_cast<const std::uint8_t*>(piece.data());
    return Series{map_strings(
        flat.handle(),
        [size](const auto& f, std::int64_t i) { return f.len(i) + size; },
        [&](const auto& f, std::int64_t i, std::uint8_t* dst) {
            if (before) {
                copy_bytes(dst, bytes, size);
                copy_bytes(dst + size, f.row(i), f.len(i));
            } else {
                copy_bytes(dst, f.row(i), f.len(i));
                copy_bytes(dst + f.len(i), bytes, size);
            }
        })};
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_list_join(const dftu_series* v, const char* sep,
                                   std::int32_t sep_size) {
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_list_join(flat_v, sep, sep_size));
    DFTU_LIST_OPERAND(v, narrow, dftu_series_list_join(narrow, sep, sep_size));
    if (!v || v->type != TypeId::List || v->encoding != Encoding::Flat)
        return nullptr;
    if (!dftu_series_offsets(v) || !v->child() ||
        !is_string_kind(v->child()->type))
        return nullptr;
    // A string_view, dictionary or sliced child has no flat offsets to join
    // from, so it is materialized first.
    dftu_series* flat_child = v->child()->encoding == Encoding::Flat
                                  ? nullptr
                                  : dftu_series_materialize(v->child().get());
    if (v->child()->encoding != Encoding::Flat && !flat_child) return nullptr;
    const dftu_series& child = flat_child ? *flat_child : *v->child();
    const dftracer::utils::dstd::StringView s(
        sep, static_cast<std::size_t>(sep_size));
    dftu_series* out = is_wide_offset_type(child.type)
                           ? join_impl<std::int64_t>(v, child, s)
                           : join_impl<std::int32_t>(v, child, s);
    if (flat_child) dftu_series_free(flat_child);
    return out;
}

dftu_series* dftu_series_str_findall(const dftu_series* v, const char* pattern,
                                     std::int32_t pattern_size) {
    if (!v || !is_string_kind(v->type)) return nullptr;
    DFTU_FLAT_OPERAND(v, flat_v,
                      dftu_series_str_findall(flat_v, pattern, pattern_size));
    const auto re = compiled(duql::compile_regex(
        dftracer::utils::dstd::StringView(
            pattern, static_cast<std::size_t>(pattern_size)),
        false));
    if (!re) return nullptr;
    dataframe::kernels::LimitedRows limited;
    dftu_series* out = list_transform(
        v, [&](dftracer::utils::dstd::StringView row,
               dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>&
                   parts) {
            const auto r = duql::findall(
                *re, row, [&](dftracer::utils::dstd::StringView m) {
                    parts.emplace_back(m);
                });
            if (r == duql::MatchResult::Limit) limited.add(row);
        });
    return limited.apply(out, v);
}

// Unicode text ops over UTF-8 rows: normalize, translate and wrap. A row that
// is not valid UTF-8 is null in the output.
namespace {

// The bytes of the codepoint at p (0 when it is not valid UTF-8: a stray or
// truncated sequence, an overlong form, a surrogate or past U+10FFFF), and the
// codepoint in `cp`.
std::size_t utf8_next(const std::uint8_t* p, const std::uint8_t* end,
                      std::uint32_t& cp) {
    if (*p < 0x80) {
        cp = *p;
        return 1;
    }
    const std::size_t size = dftracer::utils::dstd::utf8_sequence_size(
        p, static_cast<std::size_t>(end - p));
    if (size != 0) cp = dftracer::utils::dstd::utf8_code_point(p, size);
    return size;
}

bool decode_utf8(dftracer::utils::dstd::StringView s,
                 dftracer::utils::dstd::Vector<std::uint32_t>& out) {
    out.clear();
    const auto* p = reinterpret_cast<const std::uint8_t*>(s.data());
    const auto* end = p + s.size();
    while (p < end) {
        std::uint32_t cp;
        const std::size_t n = utf8_next(p, end, cp);
        if (n == 0) return false;
        out.push_back(cp);
        p += n;
    }
    return true;
}

void encode_utf8(std::uint32_t c, dftracer::utils::dstd::String& out) {
    dftracer::utils::dstd::utf8_encode(c, [&](char b) { out.push_back(b); });
}

bool is_ascii_row(dftracer::utils::dstd::StringView s) {
    for (const char ch : s)
        if (static_cast<unsigned char>(ch) >= 0x80) return false;
    return true;
}

// A narrow String column whose row i is what `fn(row, buf)` leaves in `buf`;
// `fn` returns false to make the row null. A null input row stays null.
template <class Fn>
dftu_series* transform_rows(const dftu_series* v, Fn fn) {
    dftracer::utils::dstd::String buf;
    return build_string_rows(v, [&](dftracer::utils::dstd::StringView s,
                                    dftracer::utils::dstd::String& data) {
        if (!fn(s, buf)) return false;
        data.append(buf);
        return true;
    });
}

bool is_utf8_string(const dftu_series* v) {
    return v && narrow_varwidth_type(v->type) == TypeId::String;
}

// translate: the codepoint table.
struct TranslateTable {
    // The replacement of an ASCII byte, an index into `reps`, or -1.
    std::int32_t ascii[128];
    // Sorted by codepoint; the other keys.
    dftracer::utils::dstd::Vector<
        dftracer::utils::dstd::Pair<std::uint32_t, std::int32_t>>
        wide;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> reps;
    TranslateTable() { std::fill(std::begin(ascii), std::end(ascii), -1); }

    std::int32_t find(std::uint32_t cp) const {
        if (cp < 0x80) return ascii[cp];
        const auto it = std::lower_bound(
            wide.begin(), wide.end(), cp,
            [](const auto& e, std::uint32_t k) { return e.first < k; });
        return it != wide.end() && it->first == cp ? it->second : -1;
    }
};

struct StringRows {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> rows;
    dftracer::utils::dstd::Vector<bool> nulls;
};

template <class Off>
bool read_rows_w(const dftu_series* s, StringRows& out) {
    RowReader r(s);
    if (!r.ok()) return false;
    for (std::int64_t i = 0; i < s->length; ++i) {
        dftracer::utils::dstd::StringView sv;
        const bool is_null = !r.at(i, sv);
        out.nulls.push_back(is_null);
        out.rows.emplace_back(is_null ? dftracer::utils::dstd::StringView()
                                      : sv);
    }
    return true;
}

bool read_rows(const dftu_series* s, StringRows& out) {
    if (s->length == 0) return true;
    return is_wide_offset_type(s->type) ? read_rows_w<std::int64_t>(s, out)
                                        : read_rows_w<std::int32_t>(s, out);
}

bool build_translate_table(const dftu_series* from, const dftu_series* to,
                           TranslateTable& t) {
    if (!is_utf8_string(from) || !is_utf8_string(to) ||
        from->length != to->length)
        return false;
    StringRows keys, vals;
    if (!read_rows(from, keys) || !read_rows(to, vals)) return false;
    dftracer::utils::dstd::Vector<std::uint32_t> key, val;
    for (std::size_t i = 0; i < keys.rows.size(); ++i) {
        if (keys.nulls[i] || !decode_utf8(keys.rows[i], key) || key.size() != 1)
            return false;
        if (!vals.nulls[i] && !decode_utf8(vals.rows[i], val)) return false;
        const auto rep = static_cast<std::int32_t>(t.reps.size());
        t.reps.push_back(vals.nulls[i] ? dftracer::utils::dstd::String()
                                       : vals.rows[i]);
        if (key[0] < 0x80) {
            if (t.ascii[key[0]] >= 0) return false;
            t.ascii[key[0]] = rep;
        } else {
            t.wide.emplace_back(key[0], rep);
        }
    }
    std::sort(t.wide.begin(), t.wide.end());
    return std::adjacent_find(t.wide.begin(), t.wide.end(),
                              [](const auto& a, const auto& b) {
                                  return a.first == b.first;
                              }) == t.wide.end();
}

}  // namespace

// wrap: textwrap.TextWrapper of CPython 3.13.10 and 3.14.1 on codepoints. A
// non-ASCII codepoint counts as a letter and a word character in the splitting
// rules.
namespace {

struct WrapChunk {
    std::uint32_t s;
    std::uint32_t e;
    std::int64_t len() const { return static_cast<std::int64_t>(e - s); }
};

bool wrap_is_ws(std::uint32_t c) {
    return c < 0x80 && dstd::is_ascii_space(static_cast<char>(c));
}

bool wrap_is_letter(std::uint32_t c) {
    return c >= 0x80 || c == '_' || dstd::is_ascii_alpha(static_cast<char>(c));
}

bool wrap_is_word(std::uint32_t c) {
    return wrap_is_letter(c) ||
           (c < 0x80 && dstd::is_ascii_digit(static_cast<char>(c)));
}

bool wrap_is_punct_word(std::uint32_t c) {
    return wrap_is_word(c) || c == '!' || c == '"' || c == '\'' || c == '&' ||
           c == '.' || c == ',' || c == '?';
}

// Python's str.isspace for one codepoint.
bool py_is_space(std::uint32_t c) {
    return (c >= 9 && c <= 13) || (c >= 0x1C && c <= 0x20) || c == 0x85 ||
           c == 0xA0 || c == 0x1680 || (c >= 0x2000 && c <= 0x200A) ||
           c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F ||
           c == 0x3000;
}

class Wrapper {
   public:
    Wrapper(std::int64_t width, std::int32_t flags)
        : width_(width),
          expand_tabs_((flags & DFTU_WRAP_EXPAND_TABS) != 0),
          replace_ws_((flags & DFTU_WRAP_REPLACE_WHITESPACE) != 0),
          drop_ws_((flags & DFTU_WRAP_DROP_WHITESPACE) != 0),
          break_long_((flags & DFTU_WRAP_BREAK_LONG_WORDS) != 0),
          break_hyphens_((flags & DFTU_WRAP_BREAK_ON_HYPHENS) != 0) {}

    // The lines of `src` joined by "\n" in `out`.
    void run(dftracer::utils::dstd::Span<const std::uint32_t> src,
             dftracer::utils::dstd::String& out) {
        munge(src);
        if (break_hyphens_)
            split_hyphens();
        else
            split_spaces();
        wrap(out);
    }

   private:
    void munge(dftracer::utils::dstd::Span<const std::uint32_t> src) {
        t_.clear();
        t_.reserve(src.size());
        std::uint32_t col = 0;
        for (const std::uint32_t c : src) {
            if (c == '\t' && expand_tabs_) {
                const std::uint32_t k = 8 - col % 8;
                t_.resize(t_.size() + k, std::uint32_t{' '});
                col += k;
                continue;
            }
            col = (c == '\n' || c == '\r') ? 0 : col + 1;
            t_.push_back(replace_ws_ && wrap_is_ws(c) ? std::uint32_t{' '} : c);
        }
    }

    void emit(std::size_t s, std::size_t e) {
        chunks_.push_back(
            {static_cast<std::uint32_t>(s), static_cast<std::uint32_t>(e)});
    }

    void split_spaces() {
        chunks_.clear();
        const std::size_t n = t_.size();
        std::size_t i = 0;
        while (i < n) {
            const bool ws = wrap_is_ws(t_[i]);
            std::size_t j = i + 1;
            while (j < n && wrap_is_ws(t_[j]) == ws) ++j;
            emit(i, j);
            i = j;
        }
    }

    // Whether t_[j..] is two or more '-' followed by a word character.
    bool dashes_then_word(std::size_t j) const {
        const std::size_t n = t_.size();
        std::size_t k = j;
        while (k < n && t_[k] == '-') ++k;
        return k - j >= 2 && k < n && wrap_is_word(t_[k]);
    }

    // wordsep_re: whitespace runs, an em-dash between words, or a word that
    // ends at whitespace, the end, a hyphen inside a word or before an
    // em-dash.
    void split_hyphens() {
        chunks_.clear();
        const dftracer::utils::dstd::Vector<std::uint32_t>& t = t_;
        const std::size_t n = t.size();
        std::size_t i = 0;
        while (i < n) {
            if (wrap_is_ws(t[i])) {
                std::size_t j = i + 1;
                while (j < n && wrap_is_ws(t[j])) ++j;
                emit(i, j);
                i = j;
                continue;
            }
            if (t[i] == '-' && i > 0 && wrap_is_punct_word(t[i - 1]) &&
                dashes_then_word(i)) {
                std::size_t j = i;
                while (j < n && t[j] == '-') ++j;
                emit(i, j);
                i = j;
                continue;
            }
            std::size_t j = i + 1;
            while (true) {
                if (j < n && t[j] == '-' && hyphen_break(j)) {
                    emit(i, j + 1);
                    i = j + 1;
                    break;
                }
                if (j >= n || wrap_is_ws(t[j]) ||
                    (wrap_is_punct_word(t[j - 1]) && dashes_then_word(j))) {
                    emit(i, j);
                    i = j;
                    break;
                }
                ++j;
            }
        }
    }

    // The '-' at t_[j] ends a chunk: two letters, or a letter, '-' and a
    // letter, before it, and a letter, an optional '-' and a letter after it.
    bool hyphen_break(std::size_t j) const {
        const dftracer::utils::dstd::Vector<std::uint32_t>& t = t_;
        const std::size_t n = t.size();
        const bool before =
            (j >= 2 && wrap_is_letter(t[j - 2]) && wrap_is_letter(t[j - 1])) ||
            (j >= 3 && wrap_is_letter(t[j - 3]) && t[j - 2] == '-' &&
             wrap_is_letter(t[j - 1]));
        if (!before) return false;
        if (j + 2 >= n || !wrap_is_letter(t[j + 1])) return false;
        return wrap_is_letter(t[j + 2]) ||
               (t[j + 2] == '-' && j + 3 < n && wrap_is_letter(t[j + 3]));
    }

    bool space_chunk(const WrapChunk& c) const {
        for (std::uint32_t k = c.s; k < c.e; ++k)
            if (!py_is_space(t_[k])) return false;
        return true;
    }

    void handle_long_word(std::size_t pos, std::int64_t cur_size) {
        const std::int64_t space_left = width_ - cur_size;
        if (break_long_ && space_left > 0) {
            std::int64_t end = space_left;
            WrapChunk& chunk = chunks_[pos];
            if (break_hyphens_ && chunk.len() > space_left) {
                std::int64_t hyphen = -1;
                for (std::int64_t k = space_left - 1; k >= 0; --k)
                    if (t_[chunk.s + k] == '-') {
                        hyphen = k;
                        break;
                    }
                bool other = false;
                for (std::int64_t k = 0; k < hyphen && !other; ++k)
                    other = t_[chunk.s + k] != '-';
                if (hyphen > 0 && other) end = hyphen + 1;
            }
            const auto cut = chunk.s + static_cast<std::uint32_t>(end);
            line_.push_back({chunk.s, cut});
            chunk.s = cut;
        } else if (line_.empty()) {
            line_.push_back(chunks_[pos]);
            taken_ = true;
        }
    }

    void wrap(dftracer::utils::dstd::String& out) {
        out.clear();
        std::size_t pos = 0;
        const std::size_t total = chunks_.size();
        bool any_line = false;
        while (pos < total) {
            line_.clear();
            std::int64_t cur_size = 0;
            if (drop_ws_ && any_line && space_chunk(chunks_[pos])) ++pos;
            while (pos < total) {
                const std::int64_t l = chunks_[pos].len();
                if (cur_size + l > width_) break;
                line_.push_back(chunks_[pos++]);
                cur_size += l;
            }
            if (pos < total && chunks_[pos].len() > width_) {
                taken_ = false;
                handle_long_word(pos, cur_size);
                if (taken_) ++pos;
                cur_size = 0;
                for (const WrapChunk& c : line_) cur_size += c.len();
            }
            if (drop_ws_ && !line_.empty() && space_chunk(line_.back()))
                line_.pop_back();
            if (line_.empty()) continue;
            if (any_line) out.push_back('\n');
            any_line = true;
            for (const WrapChunk& c : line_) put(c, out);
        }
    }

    // Appends the text of `c`, a run of ASCII at a time.
    void put(const WrapChunk& c, dftracer::utils::dstd::String& out) const {
        std::uint32_t k = c.s;
        while (k < c.e) {
            std::uint32_t e = k;
            while (e < c.e && t_[e] < 0x80) ++e;
            if (e > k) {
                const std::size_t at = out.size();
                out.resize(at + (e - k));
                char* dst = out.data() + at;
                for (; k < e; ++k) *dst++ = static_cast<char>(t_[k]);
            }
            if (k < c.e) encode_utf8(t_[k++], out);
        }
    }

    std::int64_t width_;
    bool expand_tabs_;
    bool replace_ws_;
    bool drop_ws_;
    bool break_long_;
    bool break_hyphens_;
    bool taken_ = false;
    dftracer::utils::dstd::Vector<std::uint32_t> t_;
    dftracer::utils::dstd::Vector<WrapChunk> chunks_;
    dftracer::utils::dstd::Vector<WrapChunk> line_;
};

}  // namespace

dftu_series* dftu_series_str_normalize(const dftu_series* v,
                                       std::int32_t form) {
    if (!is_utf8_string(v)) return nullptr;
    int options = UTF8PROC_STABLE;
    switch (form) {
        case DFTU_NORM_NFC:
            options |= UTF8PROC_COMPOSE;
            break;
        case DFTU_NORM_NFKC:
            options |= UTF8PROC_COMPOSE | UTF8PROC_COMPAT;
            break;
        case DFTU_NORM_NFD:
            options |= UTF8PROC_DECOMPOSE;
            break;
        case DFTU_NORM_NFKD:
            options |= UTF8PROC_DECOMPOSE | UTF8PROC_COMPAT;
            break;
        default:
            return nullptr;
    }
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_normalize, form);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_normalize(flat_v, form));
    const auto opts = static_cast<utf8proc_option_t>(options);
    dftracer::utils::dstd::Vector<utf8proc_int32_t> cps;
    return transform_rows(v, [&](dftracer::utils::dstd::StringView row,
                                 dftracer::utils::dstd::String& out) {
        out.clear();
        if (is_ascii_row(row)) {
            out.assign(row);
            return true;
        }
        const auto* src = reinterpret_cast<const utf8proc_uint8_t*>(row.data());
        const auto len = static_cast<utf8proc_ssize_t>(row.size());
        if (cps.size() < row.size()) cps.resize(row.size());
        auto n =
            utf8proc_decompose(src, len, cps.data(),
                               static_cast<utf8proc_ssize_t>(cps.size()), opts);
        if (n > static_cast<utf8proc_ssize_t>(cps.size())) {
            cps.resize(static_cast<std::size_t>(n));
            n = utf8proc_decompose(src, len, cps.data(), n, opts);
        }
        if (n < 0) return false;
        n = utf8proc_normalize_utf32(cps.data(), n, opts);
        if (n < 0) return false;
        for (utf8proc_ssize_t i = 0; i < n; ++i)
            encode_utf8(static_cast<std::uint32_t>(cps[i]), out);
        return true;
    });
}

dftu_series* dftu_series_str_translate(const dftu_series* v,
                                       const dftu_series* from,
                                       const dftu_series* to) {
    if (!is_utf8_string(v) || !from || !to) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_translate, from, to);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_translate(flat_v, from, to));
    TranslateTable table;
    if (!build_translate_table(from, to, table)) return nullptr;
    return transform_rows(v, [&](dftracer::utils::dstd::StringView row,
                                 dftracer::utils::dstd::String& out) {
        out.clear();
        const auto* begin = reinterpret_cast<const std::uint8_t*>(row.data());
        const auto* end = begin + row.size();
        const auto* run = begin;
        for (const auto* p = begin; p < end;) {
            std::uint32_t cp;
            const std::size_t n = utf8_next(p, end, cp);
            if (n == 0) return false;
            const std::int32_t rep = table.find(cp);
            if (rep >= 0) {
                out.append(reinterpret_cast<const char*>(run),
                           static_cast<std::size_t>(p - run));
                out.append(table.reps[static_cast<std::size_t>(rep)]);
                run = p + n;
            }
            p += n;
        }
        out.append(reinterpret_cast<const char*>(run),
                   static_cast<std::size_t>(end - run));
        return true;
    });
}

dftu_series* dftu_series_str_wrap(const dftu_series* v, std::int64_t width,
                                  std::int32_t flags) {
    constexpr std::int32_t ALL_FLAGS =
        DFTU_WRAP_EXPAND_TABS | DFTU_WRAP_REPLACE_WHITESPACE |
        DFTU_WRAP_DROP_WHITESPACE | DFTU_WRAP_BREAK_LONG_WORDS |
        DFTU_WRAP_BREAK_ON_HYPHENS;
    if (!is_utf8_string(v) || width < 1 || (flags & ~ALL_FLAGS) != 0)
        return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_str_wrap, width, flags);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_str_wrap(flat_v, width, flags));
    Wrapper wrapper(width, flags);
    dftracer::utils::dstd::Vector<std::uint32_t> cps;
    return transform_rows(v, [&](dftracer::utils::dstd::StringView row,
                                 dftracer::utils::dstd::String& out) {
        if (!decode_utf8(row, cps)) return false;
        wrapper.run(cps, out);
        return true;
    });
}
