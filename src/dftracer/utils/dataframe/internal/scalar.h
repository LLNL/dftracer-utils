// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>
#include <limits>

namespace dftracer::utils::dataframe {

/// Read a dftu_scalar as the column type T (converting from its tagged
/// domain). The inverse of to_scalar; used inside the kernels. A STR, ERR or
/// NULL scalar has no numeric reading (its union member is a pointer or
/// unset), so it reads as T{}; an unknown tag is read as F64 (its widest
/// domain).
template <class T>
inline T scalar_as(const dftu_scalar& s) {
    if (s.kind == static_cast<std::int32_t>(ScalarTag::Str) ||
        s.kind == static_cast<std::int32_t>(ScalarTag::Err) ||
        s.kind == static_cast<std::int32_t>(ScalarTag::Null))
        return T{};
    if (s.kind < static_cast<std::int32_t>(ScalarTag::I64) ||
        s.kind > static_cast<std::int32_t>(ScalarTag::F64))
        return static_cast<T>(s.value.d);
    switch (static_cast<ScalarTag>(s.kind)) {
        case ScalarTag::I64:
            return static_cast<T>(s.value.i);
        case ScalarTag::U64:
            return static_cast<T>(s.value.u);
        case ScalarTag::F64:
            return static_cast<T>(s.value.d);
        case ScalarTag::Str:
        case ScalarTag::Err:
        case ScalarTag::Null:
            return T{};
    }
    return static_cast<T>(s.value.d);
}

/// The integer that a signed 64-bit option token (I64) reads from `s`: an I64
/// scalar, or a U64 one that fits int64. None for text, a float, null or an
/// error value, which hold no integer, and for a U64 scalar above INT64_MAX, so
/// an option is never read through the bits of another kind or wrapped.
inline dstd::Optional<std::int64_t> option_i64(const dftu_scalar& s) noexcept {
    constexpr std::uint64_t HIGH = std::numeric_limits<std::int64_t>::max();
    if (s.kind == DFTU_SCALAR_TAG_I64) return s.value.i;
    if (s.kind == DFTU_SCALAR_TAG_U64 && s.value.u <= HIGH)
        return static_cast<std::int64_t>(s.value.u);
    return dstd::nullopt;
}

/// As @ref option_i64 for an unsigned 64-bit token (U64): a U64 scalar, or an
/// I64 one that is not negative.
inline dstd::Optional<std::uint64_t> option_u64(const dftu_scalar& s) noexcept {
    if (s.kind == DFTU_SCALAR_TAG_U64) return s.value.u;
    if (s.kind == DFTU_SCALAR_TAG_I64 && s.value.i >= 0)
        return static_cast<std::uint64_t>(s.value.i);
    return dstd::nullopt;
}

/// As @ref option_i64 for a 32-bit token (I32, an enum or an index): none too
/// where the integer does not fit 32 bits.
inline dstd::Optional<std::int32_t> option_i32(const dftu_scalar& s) noexcept {
    constexpr std::int64_t LOW = std::numeric_limits<std::int32_t>::min();
    constexpr std::int64_t HIGH = std::numeric_limits<std::int32_t>::max();
    if (s.kind == DFTU_SCALAR_TAG_I64 && s.value.i >= LOW && s.value.i <= HIGH)
        return static_cast<std::int32_t>(s.value.i);
    if (s.kind == DFTU_SCALAR_TAG_U64 &&
        s.value.u <= static_cast<std::uint64_t>(HIGH))
        return static_cast<std::int32_t>(s.value.u);
    return dstd::nullopt;
}

/// The double that a double option token (F64) reads from `s`: any number. None
/// for text, null or an error value.
inline dstd::Optional<double> option_f64(const dftu_scalar& s) noexcept {
    if (s.kind == DFTU_SCALAR_TAG_F64) return s.value.d;
    if (s.kind == DFTU_SCALAR_TAG_I64) return static_cast<double>(s.value.i);
    if (s.kind == DFTU_SCALAR_TAG_U64) return static_cast<double>(s.value.u);
    return dstd::nullopt;
}

/// What `s` holds, in words for an error text.
inline const char* scalar_kind_name(const dftu_scalar& s) noexcept {
    switch (s.kind) {
        case DFTU_SCALAR_TAG_I64:
            return "an integer";
        case DFTU_SCALAR_TAG_U64:
            return "an unsigned integer";
        case DFTU_SCALAR_TAG_F64:
            return "a float";
        case DFTU_SCALAR_TAG_STR:
            return "text";
        case DFTU_SCALAR_TAG_ERR:
            return "an error value";
        case DFTU_SCALAR_TAG_NULL:
            return "null";
        default:
            return "a value of an unknown kind";
    }
}

/// Reads the option scalar `s` into the operand `v` as the option token `tok`
/// reads it. False where the token refuses `s`: the eager op and the plan step
/// both place an option through this, so they accept the same values. A token
/// that is not I64, U64 or F64 reads a 32-bit integer.
inline bool read_option(dftu_op_tok tok, const dftu_scalar& s,
                        dftu_op_val& v) noexcept {
    switch (tok) {
        case DFTU_TOK_I64: {
            const auto n = option_i64(s);
            if (n) v.i64 = *n;
            return n.has_value();
        }
        case DFTU_TOK_U64: {
            const auto n = option_u64(s);
            if (n) v.u64 = *n;
            return n.has_value();
        }
        case DFTU_TOK_F64: {
            const auto d = option_f64(s);
            if (d) v.f64 = *d;
            return d.has_value();
        }
        default: {
            const auto n = option_i32(s);
            if (n) v.i32 = *n;
            return n.has_value();
        }
    }
}

/// Why `read_option` refused `s` as the option `slot` ('a' for 0, 'b' for 1)
/// of `op`, for the error of an eager op and of a plan step alike. A refused
/// integer is out of range, so the text gives its value.
inline dstd::String option_refusal(dstd::StringView op, int slot,
                                   dftu_op_tok tok, const dftu_scalar& s) {
    const bool is_integer =
        s.kind == DFTU_SCALAR_TAG_I64 || s.kind == DFTU_SCALAR_TAG_U64;
    dstd::StringView want = "an integer that fits 32 bits";
    if (tok == DFTU_TOK_F64)
        want = "a number";
    else if (tok == DFTU_TOK_I64)
        want =
            is_integer
                ? "an integer from -9223372036854775808 to 9223372036854775807"
                : "an integer";
    else if (tok == DFTU_TOK_U64)
        want = is_integer ? "an integer from 0 to 18446744073709551615"
                          : "an integer";
    const dstd::String held =
        s.kind == DFTU_SCALAR_TAG_I64   ? dstd::fmt<"{}">(s.value.i)
        : s.kind == DFTU_SCALAR_TAG_U64 ? dstd::fmt<"{}">(s.value.u)
                                        : dstd::String(scalar_kind_name(s));
    return dstd::fmt<"option '{}' of op '{}' must be {}, not {}">(
        dstd::StringView(slot == 0 ? "a" : "b"), op, want,
        dstd::StringView(held));
}

/// A number rounded to float32, as numpy meets a Python number with a float32
/// column; any other scalar as it is.
inline dftu_scalar scalar_as_float(dftu_scalar s) {
    if (s.kind != DFTU_SCALAR_TAG_I64 && s.kind != DFTU_SCALAR_TAG_U64 &&
        s.kind != DFTU_SCALAR_TAG_F64)
        return s;
    s.value.d = static_cast<double>(static_cast<float>(scalar_as<double>(s)));
    s.kind = DFTU_SCALAR_TAG_F64;
    return s;
}

/// The F64 scalar that a number `s` is beside a Float16 column: rounded to
/// half, as numpy casts a Python number to the array's float16 type. A scalar
/// that is not a number is returned as it is.
inline dftu_scalar scalar_as_half(dftu_scalar s) {
    if (s.kind != DFTU_SCALAR_TAG_I64 && s.kind != DFTU_SCALAR_TAG_U64 &&
        s.kind != DFTU_SCALAR_TAG_F64)
        return s;
    s.value.d = static_cast<double>(
        half_to_float(double_to_half(scalar_as<double>(s))));
    s.kind = DFTU_SCALAR_TAG_F64;
    return s;
}

/// A reducer that refuses its input returns an ERR scalar (see
/// dftu_series_reduce). This returns `s` when it is a value and an
/// InvalidArgument error with the refusal's message when it is an ERR scalar,
/// so a C++ caller never reads a refusal as a number. It lives here, not in the
/// public scalar.h, because error.h pulls in a dependency (tl/expected) the
/// plugin SDK include directory does not ship.
inline dstd::Result<dftu_scalar> reduction_result(dftu_scalar s) {
    if (s.kind == DFTU_SCALAR_TAG_ERR) {
        const char* msg = s.value.err != nullptr && s.value.err->message
                              ? s.value.err->message
                              : "reduction failed";
        return common::make_error(common::ErrorCode::InvalidArgument, msg);
    }
    return s;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H
