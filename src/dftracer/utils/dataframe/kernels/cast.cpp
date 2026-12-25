// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <simdjson.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <span>
#include <string>
#include <type_traits>

namespace dftracer::utils::dataframe {
namespace {

template <class S>
void cast_from(const void* sv, std::int32_t dtype, void* dv, std::size_t n) {
    const S* s = static_cast<const S*>(sv);
#define DFTRACER_UTILS_CAST_TO(D)                                        \
    do {                                                                 \
        D* d = static_cast<D*>(dv);                                      \
        for (std::size_t i = 0; i < n; ++i) d[i] = static_cast<D>(s[i]); \
    } while (0)
    switch (static_cast<TypeId>(dtype)) {
        case TypeId::Int8:
            DFTRACER_UTILS_CAST_TO(std::int8_t);
            break;
        case TypeId::Int16:
            DFTRACER_UTILS_CAST_TO(std::int16_t);
            break;
        case TypeId::Int32:
            DFTRACER_UTILS_CAST_TO(std::int32_t);
            break;
        case TypeId::Int64:
            DFTRACER_UTILS_CAST_TO(std::int64_t);
            break;
        case TypeId::Uint8:
            DFTRACER_UTILS_CAST_TO(std::uint8_t);
            break;
        case TypeId::Uint16:
            DFTRACER_UTILS_CAST_TO(std::uint16_t);
            break;
        case TypeId::Uint32:
            DFTRACER_UTILS_CAST_TO(std::uint32_t);
            break;
        case TypeId::Uint64:
            DFTRACER_UTILS_CAST_TO(std::uint64_t);
            break;
        case TypeId::Float32:
            DFTRACER_UTILS_CAST_TO(float);
            break;
        case TypeId::Float64:
            DFTRACER_UTILS_CAST_TO(double);
            break;
        default:
            break;
    }
#undef DFTRACER_UTILS_CAST_TO
}

// Float16 is physically uint16 bits, not an integer: it needs to be decoded
// (never reinterpreted) before any numeric op sees it. Decoding is exact, so
// this is a lossless stand-in source for the generic cast_from<float> path.
bool cast_from_float16(const void* sv, std::int32_t dtype, void* dv,
                       std::size_t n) {
    const auto* h = static_cast<const std::uint16_t*>(sv);
    dstd::Vector<float> decoded(n);
    for (std::size_t i = 0; i < n; ++i) decoded[i] = half_to_float(h[i]);
    if (static_cast<TypeId>(dtype) == TypeId::Float16) {
        auto* d = static_cast<std::uint16_t*>(dv);
        for (std::size_t i = 0; i < n; ++i) d[i] = h[i];
        return true;
    }
    cast_from<float>(decoded.data(), dtype, dv, n);
    return true;
}

// Decimal128/256 are opaque fixed-width bytes to every numeric kernel; the
// only cast this engine defines for them is decoding to Float64 (lossy - see
// is_arithmetic_type's documentation). Casting INTO a decimal type would need
// a rounding policy this engine does not define yet, so that direction is
// refused (dftu_series_cast returns null).
bool cast_from_decimal(TypeId src, const void* sv, std::int32_t width,
                       std::int32_t scale, std::int32_t dtype, void* dv,
                       std::size_t n) {
    if (static_cast<TypeId>(dtype) != TypeId::Float64) return false;
    const auto* bytes = static_cast<const std::uint8_t*>(sv);
    auto* d = static_cast<double*>(dv);
    for (std::size_t i = 0; i < n; ++i) {
        const void* row = bytes + i * static_cast<std::size_t>(width);
        d[i] = src == TypeId::Decimal128 ? decimal128_to_double(row, scale)
                                         : decimal256_to_double(row, scale);
    }
    return true;
}

// Encodes a Float64 buffer down to Float16 with one rounding, as numpy
// does; used when the cast TARGET is Float16. Every source value that does
// not overflow half is exact in Float64.
void encode_to_float16(const double* src, std::uint16_t* dst, std::size_t n) {
    for (std::size_t i = 0; i < n; ++i) dst[i] = double_to_half(src[i]);
}

bool is_numeric(TypeId t) { return is_arithmetic_type(t); }

bool is_integral(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

bool row_valid(const dftu_series& v, std::int64_t i) {
    if (!v.validity.block()) return true;
    return (v.validity.data()[i >> 3] >> (i & 7)) & 1;
}

// Each row of a FLAT String column parsed as `mid` (Int64 or Float64): the
// whole row must be the number, surrounding spaces allowed; anything else
// (and a null) is null.
// A number with surrounding ASCII space and one leading '+' allowed, as
// std::stoll and std::stod read it.
template <class T>
dstd::Optional<T> parse_trimmed(dstd::StringView s) {
    std::size_t b = 0;
    std::size_t e = s.size();
    while (b < e && ::dftracer::utils::dstd::is_ascii_space(s[b])) ++b;
    while (e > b && ::dftracer::utils::dstd::is_ascii_space(s[e - 1])) --e;
    if (b < e && s[b] == '+') {
        ++b;
        if (b < e && (s[b] == '-' || s[b] == '+')) return dstd::nullopt;
    }
    return dstd::from_chars<T>(s.substr(b, e - b));
}

template <class Off>
dftu_series* parse_numbers_w(const dftu_series& v, TypeId mid) {
    const std::int64_t n = v.length;
    auto* out = new dftu_series();
    out->type = mid;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->null_count = 0;
    out->data = new_buffer(buffer_bytes(mid, n));
    out->validity = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out->validity), 0, out->validity.size());
    const Off* off = reinterpret_cast<const Off*>(offsets_of<Off>(v).data());
    const char* data = reinterpret_cast<const char*>(v.data.data());
    auto* oi = reinterpret_cast<std::int64_t*>(writable(out->data));
    auto* od = reinterpret_cast<double*>(writable(out->data));
    for (std::int64_t i = 0; i < n; ++i) {
        if (mid == TypeId::Int64)
            oi[i] = 0;
        else
            od[i] = 0.0;
        if (!row_valid(v, i)) {
            ++out->null_count;
            continue;
        }
        const dstd::StringView text(
            data + off[i], static_cast<std::size_t>(off[i + 1] - off[i]));
        bool ok;
        if (mid == TypeId::Int64) {
            const dstd::Optional<std::int64_t> x =
                parse_trimmed<std::int64_t>(text);
            ok = x.has_value();
            if (ok) oi[i] = *x;
        } else {
            const dstd::Optional<double> x = parse_trimmed<double>(text);
            ok = x.has_value();
            if (ok) od[i] = *x;
        }
        if (ok)
            writable(out->validity)[i >> 3] |=
                static_cast<std::uint8_t>(1u << (i & 7));
        else
            ++out->null_count;
    }
    if (out->null_count == 0) out->validity = {};
    return out;
}

// A shortest round-trip float text with ".0" added when it is only digits, so
// 2.0 reads "2.0" as Python's repr and pandas give it; "1e+21", "nan" and
// "inf" already show a point, an exponent or letters.
dstd::String float_repr(dstd::String t) {
    bool plain = !t.empty();
    for (char c : t)
        if (c != '-' && (c < '0' || c > '9')) {
            plain = false;
            break;
        }
    if (plain) t += ".0";
    return t;
}

// Integers and the two float widths (not Float16 or decimals) read as text
// and as a truth value here.
bool is_plain_number(TypeId t) {
    return is_integral(t) || t == TypeId::Float32 || t == TypeId::Float64;
}

template <class T>
void number_texts(const void* sv, const dftu_series& v,
                  dstd::Vector<dstd::String>& owned) {
    const T* s = static_cast<const T*>(sv);
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (!row_valid(v, i)) continue;
        dstd::String& out = owned[static_cast<std::size_t>(i)];
        if constexpr (std::is_same_v<T, float>)
            out = float_repr(dftracer::utils::dstd::float_text(s[i]));
        else if constexpr (std::is_same_v<T, double>)
            out = float_repr(dftracer::utils::dstd::double_text(s[i]));
        else if constexpr (std::is_signed_v<T>)
            out = dstd::to_string(static_cast<std::int64_t>(s[i]));
        else
            out = dstd::to_string(static_cast<std::uint64_t>(s[i]));
    }
}

// A Bool or plain-number column as String: decimal digits, shortest float
// text, "true" / "false". A null stays null.
dftu_series* to_text(const dftu_series& v) {
    const std::size_t n = static_cast<std::size_t>(v.length);
    dstd::Vector<dstd::String> owned(n);
    if (v.type == TypeId::Bool) {
        const auto* bits = static_cast<const std::uint8_t*>(v.data.data());
        for (std::size_t i = 0; i < n; ++i)
            if (row_valid(v, static_cast<std::int64_t>(i)))
                owned[i] = ((bits[i >> 3] >> (i & 7)) & 1) ? "true" : "false";
    } else {
        DFTRACER_UTILS_NUMERIC_DISPATCH(v.type, number_texts, v.data.data(), v,
                                        owned)
    }
    dstd::Vector<dstd::StringView> views(owned.begin(), owned.end());
    return Series::strings(dstd::Span<const dstd::StringView>(views),
                           v.validity.block() ? v.validity.data() : nullptr)
        .release();
}

template <class T>
void nonzero_bits(const void* sv, const dftu_series& v, std::uint8_t* data,
                  std::uint8_t* valid, std::int64_t& nulls) {
    const T* s = static_cast<const T*>(sv);
    for (std::int64_t i = 0; i < v.length; ++i) {
        bool skip = !row_valid(v, i);
        if constexpr (std::is_floating_point_v<T>)
            skip = skip || s[i] != s[i];  // a NaN is not silently true
        if (skip) {
            ++nulls;
            continue;
        }
        valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        if (s[i] != T{})
            data[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
}

// A plain-number column as Bool: zero is false, anything else true; a null and
// a float NaN are null.
dftu_series* to_bool(const dftu_series& v) {
    const std::int64_t n = v.length;
    auto* out = new dftu_series();
    out->type = TypeId::Bool;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out->data), 0, out->data.size());
    out->validity = new_buffer(buffer_bytes(TypeId::Bool, n));
    std::memset(writable(out->validity), 0, out->validity.size());
    std::int64_t nulls = 0;
    // No input nulls: the SIMD path packs the bits (and a float's NaN mask).
    const std::int64_t simd_nulls =
        v.validity.block()
            ? -1
            : cast_bool_simd(
                  static_cast<std::int32_t>(v.type), v.data.data(),
                  static_cast<std::uint8_t*>(writable(out->data)),
                  static_cast<std::uint8_t*>(writable(out->validity)),
                  static_cast<std::size_t>(n));
    if (simd_nulls >= 0) {
        nulls = simd_nulls;
    } else {
        DFTRACER_UTILS_NUMERIC_DISPATCH(v.type, nonzero_bits, v.data.data(), v,
                                        writable(out->data),
                                        writable(out->validity), nulls)
    }
    out->null_count = nulls;
    if (nulls == 0) out->validity = {};
    return out;
}

dftu_series* parse_numbers(const dftu_series& v, TypeId mid) {
    if (v.encoding != Encoding::Flat) return nullptr;
    return is_wide_offset_type(v.type) ? parse_numbers_w<std::int64_t>(v, mid)
                                       : parse_numbers_w<std::int32_t>(v, mid);
}

// `v` (Binary or LargeBinary) as `text` (String or LargeString): the same
// buffers, with each row that is not valid UTF-8 made null.
template <typename Off>
dftu_series* bytes_to_text_w(const dftu_series& v, TypeId text) {
    const std::size_t n = static_cast<std::size_t>(v.length);
    const auto* bytes = reinterpret_cast<const char*>(v.data.data());
    const Off* off = reinterpret_cast<const Off*>(offsets_of<Off>(v).data());
    const std::uint8_t* valid =
        v.validity.block() ? v.validity.data() : nullptr;
    dstd::Vector<std::uint8_t> bits((n + 7) / 8, 0);
    std::int64_t nulls = 0;
    for (std::size_t i = 0; i < n; ++i) {
        const bool present = !valid || ((valid[i >> 3] >> (i & 7)) & 1);
        const auto len = static_cast<std::size_t>(off[i + 1] - off[i]);
        if (present && simdjson::validate_utf8(bytes + off[i], len))
            bits[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        else
            ++nulls;
    }
    dftu_series* out = dftu_series_share(&v);
    out->type = text;
    out->null_count = nulls;
    if (nulls == 0) {
        out->validity = {};
    } else {
        out->validity = new_buffer(bits.size());
        std::memcpy(writable(out->validity), bits.data(), bits.size());
    }
    return out;
}

dftu_series* bytes_to_text(const dftu_series& v, TypeId text) {
    return is_wide_offset_type(v.type) ? bytes_to_text_w<std::int64_t>(v, text)
                                       : bytes_to_text_w<std::int32_t>(v, text);
}

// One is text and the other bytes, and `dst` is not the wider of the two.
bool text_and_bytes(TypeId src, TypeId dst) {
    if (is_wide_offset_type(dst) && !is_wide_offset_type(src)) return false;
    src = narrow_varwidth_type(src);
    dst = narrow_varwidth_type(dst);
    return (src == TypeId::String && dst == TypeId::Binary) ||
           (src == TypeId::Binary && dst == TypeId::String);
}

// Whether `v` holds its text as views, or picks rows of such a column.
bool reads_views(const dftu_series& v) {
    const bool picks = v.encoding == Encoding::Selection && v.child();
    return (picks ? v.child()->encoding : v.encoding) == Encoding::View;
}

// Whether 32-bit offsets hold the text of `v`, which reads views.
bool views_fit_narrow(const dftu_series& v) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;
    constexpr auto MOST =
        static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max());
    const bool picks = v.encoding == Encoding::Selection;
    const std::uint8_t* views = (picks ? *v.child() : v).data.data();
    const auto* rows =
        picks ? reinterpret_cast<const std::int64_t*>(v.data.data()) : nullptr;
    const auto text_bytes = [&](bool skip_nulls) {
        return parallel_reduce<std::uint64_t>(
            v.length, GRAIN, 0,
            [&](std::int64_t b, std::int64_t e) {
                std::uint64_t sum = 0;
                for (std::int64_t i = b; i < e; ++i) {
                    if (skip_nulls && dftu_series_is_null(&v, i)) continue;
                    const std::int64_t row = rows ? rows[i] : i;
                    if (row < 0) continue;
                    std::uint32_t size = 0;
                    std::memcpy(
                        &size,
                        views + static_cast<std::size_t>(row) * VIEW_BYTES,
                        sizeof(size));
                    sum += size;
                }
                return sum;
            },
            [](std::uint64_t a, std::uint64_t b) { return a + b; });
    };
    // The index of a null row can be past the views. A view of a null row may
    // name bytes, so else only a sum past the limit reads the nulls.
    const bool own_nulls = picks && v.validity.block();
    return (!own_nulls && text_bytes(false) <= MOST) ||
           text_bytes(true) <= MOST;
}

// `v`, which reads views, as `dst` of its own offset family: views have no
// offsets, so only the type changes.
dftu_series* retype_views(const dftu_series& v, TypeId dst) {
    const bool picks = v.encoding == Encoding::Selection;
    dftu_series* out = dftu_series_share(&v);
    out->type = dst;
    if (picks) out->set_child(adopt_series(retype_views(*v.child(), dst)));
    return out;
}

// `v` with its offsets rewritten at the width of `dst`; the bytes (or the
// child) are shared. Null when they need offsets wider than 32 bits.
template <typename From, typename To>
dftu_series* rewidth_offsets(const dftu_series& v, TypeId dst) {
    const auto n = static_cast<std::size_t>(v.length);
    dftu_series* out = dftu_series_share(&v);
    out->type = dst;
    out->offsets = new_buffer((n + 1) * sizeof(To));
    To* to = reinterpret_cast<To*>(writable(out->offsets));
    if (!v.offsets.block()) {
        std::memset(to, 0, (n + 1) * sizeof(To));
        return out;
    }
    const auto* from = reinterpret_cast<const From*>(v.offsets.data());
    if constexpr (sizeof(To) < sizeof(From)) {
        if (from[n] > static_cast<From>(std::numeric_limits<To>::max())) {
            dftu_series_free(out);
            return nullptr;
        }
    }
    for (std::size_t i = 0; i <= n; ++i) to[i] = static_cast<To>(from[i]);
    return out;
}

}  // namespace

Series cast(const Series& v, TypeId target) {
    return Series{
        dftu_series_cast(v.handle(), static_cast<dftu_dtype>(target))};
}

bool cast_supported(TypeId src, TypeId dst) {
    // Bool casts as Int64 does; a text column parses as Int64 or Float64 and
    // casts from there. The kernel runs the second cast, so a pair it refuses
    // there is refused here.
    if (src == TypeId::Bool && is_numeric(dst))
        return cast_supported(TypeId::Int64, dst);
    if (src == dst && !is_numeric(src)) return true;
    if (same_offset_family(src, dst)) return true;
    if (text_and_bytes(src, dst)) return true;
    if (dst == TypeId::String && (src == TypeId::Bool || is_plain_number(src)))
        return true;
    if (dst == TypeId::Bool && is_plain_number(src)) return true;
    if ((src == TypeId::String || src == TypeId::LargeString) &&
        is_numeric(dst)) {
        const TypeId mid = is_integral(dst) ? TypeId::Int64 : TypeId::Float64;
        return dst == mid || cast_supported(mid, dst);
    }
    switch (src) {
        case TypeId::Timestamp:
        case TypeId::Duration:
        case TypeId::Date64:
        case TypeId::Time64:
            src = TypeId::Int64;
            break;
        case TypeId::Date32:
        case TypeId::Time32:
            src = TypeId::Int32;
            break;
        default:
            break;
    }
    if (!is_numeric(src) || !is_numeric(dst)) return false;
    if ((src == TypeId::Decimal128 || src == TypeId::Decimal256) &&
        dst != TypeId::Float64)
        return false;
    return dst != TypeId::Decimal128 && dst != TypeId::Decimal256;
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_cast(const dftu_series* v, dftu_dtype target) {
    // A chunked column changes its offsets chunk by chunk, so the bytes stay
    // where they are.
    if (v->is_chunked() &&
        dftracer::utils::dataframe::same_offset_family(
            v->type, static_cast<dftracer::utils::dataframe::TypeId>(target))) {
        dftracer::utils::dstd::Vector<
            dftracer::utils::dstd::SharedPtr<dftu_series>>
            chunks;
        chunks.reserve(v->nested.size());
        for (const dftu_nested& c : v->nested) {
            dftu_series* one = dftu_series_cast(c.series.get(), target);
            if (!one) return nullptr;
            chunks.push_back(adopt_series(one));
        }
        return dftracer::utils::dataframe::make_chunked(std::move(chunks));
    }
    if (const auto to = static_cast<dftracer::utils::dataframe::TypeId>(target);
        dftracer::utils::dataframe::same_offset_family(v->type, to) &&
        dftracer::utils::dataframe::reads_views(*v)) {
        if (!dftracer::utils::dataframe::is_wide_offset_type(to) &&
            !dftracer::utils::dataframe::views_fit_narrow(*v))
            return nullptr;
        return dftracer::utils::dataframe::retype_views(*v, to);
    }
    DFTU_DICTIONARY_ELEMENTWISE(v, dftu_series_cast, target);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_cast(flat_v, target));
    using dftracer::utils::dataframe::buffer_bytes;
    using dftracer::utils::dataframe::byte_width;
    using dftracer::utils::dataframe::Encoding;
    using dftracer::utils::dataframe::new_buffer;
    using dftracer::utils::dataframe::TypeId;
    using dftracer::utils::dataframe::writable;
    TypeId src = v->type;
    TypeId dst = static_cast<TypeId>(target);
    if (v->encoding != Encoding::Flat) return nullptr;
    if (src == TypeId::Bool && dftracer::utils::dataframe::is_numeric(dst)) {
        // Unpack the bits to 0 / 1 as Int64, then widen or narrow from there.
        const std::size_t n = static_cast<std::size_t>(v->length);
        dftracer::utils::dstd::Vector<std::int64_t> ones(n);
        const auto* bits = static_cast<const std::uint8_t*>(v->data.data());
        for (std::size_t i = 0; i < n; ++i)
            ones[i] = (bits[i >> 3] >> (i & 7)) & 1;
        auto* as_i64 = new dftu_series();
        as_i64->type = TypeId::Int64;
        as_i64->encoding = Encoding::Flat;
        as_i64->length = v->length;
        as_i64->null_count = v->null_count;
        as_i64->validity = v->validity;
        as_i64->data = new_buffer(buffer_bytes(TypeId::Int64, v->length));
        std::memcpy(writable(as_i64->data), ones.data(),
                    n * sizeof(std::int64_t));
        if (dst == TypeId::Int64) return as_i64;
        dftu_series* out = dftu_series_cast(as_i64, target);
        dftu_series_free(as_i64);
        return out;
    }
    // A column of the type asked for is itself; this is also the only way a
    // String, Bool or temporal column casts to its own type.
    if (src == dst && !dftracer::utils::dataframe::is_numeric(src))
        return dftu_series_share(v);
    if (dftracer::utils::dataframe::same_offset_family(src, dst))
        return dftracer::utils::dataframe::is_wide_offset_type(src)
                   ? dftracer::utils::dataframe::rewidth_offsets<std::int64_t,
                                                                 std::int32_t>(
                         *v, dst)
                   : dftracer::utils::dataframe::rewidth_offsets<std::int32_t,
                                                                 std::int64_t>(
                         *v, dst);
    if (dftracer::utils::dataframe::text_and_bytes(src, dst) &&
        dftracer::utils::dataframe::is_wide_offset_type(src) &&
        !dftracer::utils::dataframe::is_wide_offset_type(dst)) {
        // To the other kind at the width of `v`, then to the narrow offsets.
        const TypeId mid = src == TypeId::LargeString ? TypeId::LargeBinary
                                                      : TypeId::LargeString;
        const dftracer::utils::dataframe::Series one{
            dftu_series_cast(v, static_cast<dftu_dtype>(mid))};
        return one.valid() ? dftu_series_cast(one.handle(), target) : nullptr;
    }
    // String and Binary share one layout: text to bytes re-tags the buffers,
    // and bytes to text keeps the rows that are valid UTF-8, the rest null.
    if ((src == TypeId::String && dst == TypeId::Binary) ||
        (src == TypeId::LargeString && dst == TypeId::LargeBinary)) {
        dftu_series* out = dftu_series_share(v);
        out->type = dst;
        return out;
    }
    if ((src == TypeId::Binary && dst == TypeId::String) ||
        (src == TypeId::LargeBinary && dst == TypeId::LargeString))
        return dftracer::utils::dataframe::bytes_to_text(*v, dst);
    if (dst == TypeId::String &&
        (src == TypeId::Bool ||
         dftracer::utils::dataframe::is_plain_number(src)))
        return dftracer::utils::dataframe::to_text(*v);
    if (dst == TypeId::Bool && dftracer::utils::dataframe::is_plain_number(src))
        return dftracer::utils::dataframe::to_bool(*v);
    if ((src == TypeId::String || src == TypeId::LargeString) &&
        dftracer::utils::dataframe::is_numeric(dst)) {
        // Parse each row as a number (a whole-row integer or a float);
        // unparsable text is null. Through Float64 or Int64, then the
        // numeric cast narrows.
        const TypeId mid = dftracer::utils::dataframe::is_integral(dst)
                               ? TypeId::Int64
                               : TypeId::Float64;
        dftu_series* parsed =
            dftracer::utils::dataframe::parse_numbers(*v, mid);
        if (!parsed) return nullptr;
        if (dst == mid) return parsed;
        dftu_series* out = dftu_series_cast(parsed, target);
        dftu_series_free(parsed);
        return out;
    }
    // A temporal column casts to a number as its raw ticks (Int64 storage;
    // Date32 / Time32 are Int32), the unit dropped.
    switch (src) {
        case TypeId::Timestamp:
        case TypeId::Duration:
        case TypeId::Date64:
        case TypeId::Time64:
            src = TypeId::Int64;
            break;
        case TypeId::Date32:
        case TypeId::Time32:
            src = TypeId::Int32;
            break;
        default:
            break;
    }
    if (!dftracer::utils::dataframe::is_numeric(src) ||
        !dftracer::utils::dataframe::is_numeric(dst))
        return nullptr;
    if ((src == TypeId::Decimal128 || src == TypeId::Decimal256) &&
        dst != TypeId::Float64)
        return nullptr;
    if (dst == TypeId::Decimal128 || dst == TypeId::Decimal256) return nullptr;

    auto* out = new dftu_series();
    out->type = dst;
    out->encoding = Encoding::Flat;
    out->length = v->length;
    out->null_count = v->null_count;
    out->validity = v->validity;
    out->data = new_buffer(buffer_bytes(dst, v->length));

    const void* sv = v->data.data();
    void* dv = writable(out->data);
    std::size_t n = static_cast<std::size_t>(v->length);

    if (src == TypeId::Float16) {
        dftracer::utils::dataframe::cast_from_float16(
            sv, static_cast<std::int32_t>(dst), dv, n);
    } else if (src == TypeId::Decimal128 || src == TypeId::Decimal256) {
        dftracer::utils::dataframe::cast_from_decimal(
            src, sv, static_cast<std::int32_t>(byte_width(src).value_or(0)),
            v->decimal_scale(), static_cast<std::int32_t>(dst), dv, n);
    } else if (dst == TypeId::Float16) {
        auto tmp = dftracer::utils::dstd::Vector<double>(n);
        DFTRACER_UTILS_NUMERIC_DISPATCH(
            src, dftracer::utils::dataframe::cast_from, sv,
            static_cast<std::int32_t>(TypeId::Float64), tmp.data(), n)
        dftracer::utils::dataframe::encode_to_float16(
            tmp.data(), static_cast<std::uint16_t*>(dv), n);
    } else if (!dftracer::utils::dataframe::cast_simd(
                   static_cast<std::int32_t>(src),
                   static_cast<std::int32_t>(dst), sv, dv, n)) {
        DFTRACER_UTILS_NUMERIC_DISPATCH(
            src, dftracer::utils::dataframe::cast_from, sv, target, dv, n)
    }
    return out;
}
