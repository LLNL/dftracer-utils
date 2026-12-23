// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/pairwise_sum.h>
#include <dftracer/utils/dataframe/internal/reduce_simd.h>

#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/reduce_simd.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// clang-format off
#include <dftracer/utils/dataframe/internal/simd_loops-inl.h>
// clang-format on

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

// Whether a row of `p` has the bits `bits`, scanned SIMD with an early exit.
template <class T, class U>
bool has_bits(const T* p, std::int64_t n, U bits) {
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const hwy::HWY_NAMESPACE::RebindToUnsigned<decltype(d)> du;
    const std::int64_t lanes =
        static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    const auto want = hwy::HWY_NAMESPACE::Set(du, bits);
    std::int64_t i = 0;
    for (; i + lanes <= n; i += lanes) {
        const auto v = hwy::HWY_NAMESPACE::BitCast(
            du, hwy::HWY_NAMESPACE::LoadU(d, p + i));
        if (!hwy::HWY_NAMESPACE::AllFalse(du, hwy::HWY_NAMESPACE::Eq(v, want)))
            return true;
    }
    for (; i < n; ++i)
        if (std::bit_cast<U>(p[i]) == bits) return true;
    return false;
}

// The float min or max as fold_min and fold_max give it, in any row order.
// Min and Max keep either zero of -0.0 and +0.0, so a zero result is set by a
// scan for a -0.0 (min) or a +0.0 (max); all NaN gives the NaN with the
// smallest bits. Both scans run only in those cases.
template <class T, bool IsMax>
T settle_float_extreme(const T* p, std::int64_t n, T best) {
    using U = std::conditional_t<sizeof(T) == 8, std::uint64_t, std::uint32_t>;
    constexpr U SIGN = U{1} << (sizeof(T) * 8 - 1);
    if (best == T{0}) {
        const bool negative =
            IsMax ? !has_bits<T, U>(p, n, U{0}) : has_bits<T, U>(p, n, SIGN);
        return negative ? -T{0} : T{0};
    }
    if (!std::isnan(best)) return best;
    U low = std::bit_cast<U>(p[0]);
    for (std::int64_t i = 1; i < n; ++i) {
        const U b = std::bit_cast<U>(p[i]);
        low = b < low ? b : low;
    }
    return std::bit_cast<T>(low);
}

// Folds the whole vectors of `p` from row `i` on with `step(acc, vector)` into
// four accumulators that start at `init`, so the chains overlap, and `merge`s
// them. `i` ends at the first row that is left.
template <class D, class T, class V, class Step, class Merge>
HWY_INLINE V fold_vectors(D d, const T* p, std::int64_t n, std::int64_t& i,
                          V init, Step step, Merge merge) {
    const std::int64_t lanes =
        static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    auto acc0 = init, acc1 = init, acc2 = init, acc3 = init;
    for (; i + 4 * lanes <= n; i += 4 * lanes) {
        acc0 = step(acc0, hwy::HWY_NAMESPACE::LoadU(d, p + i));
        acc1 = step(acc1, hwy::HWY_NAMESPACE::LoadU(d, p + i + lanes));
        acc2 = step(acc2, hwy::HWY_NAMESPACE::LoadU(d, p + i + 2 * lanes));
        acc3 = step(acc3, hwy::HWY_NAMESPACE::LoadU(d, p + i + 3 * lanes));
    }
    for (; i + lanes <= n; i += lanes)
        acc0 = step(acc0, hwy::HWY_NAMESPACE::LoadU(d, p + i));
    return merge(merge(acc0, acc1), merge(acc2, acc3));
}

// Caller guarantees n >= 1. Seeding the accumulator with a row is safe because
// min/max are idempotent, so folding that row again cannot change it.
// IsMax is a template parameter so the reduction op is fixed at compile time
// and no branch lands in the hot loop.
template <class T, bool IsMax>
T minmax(const T* p, std::int64_t n) {
    // Integers: the compiler vectorizes this select loop over several
    // accumulators, where one Highway accumulator is a serial chain (64-bit
    // lanes have no min instruction on NEON).
    if constexpr (std::is_integral_v<T>) {
        T best = p[0];
        for (std::int64_t i = 1; i < n; ++i) {
            if constexpr (IsMax)
                best = p[i] > best ? p[i] : best;
            else
                best = p[i] < best ? p[i] : best;
        }
        return best;
    } else {
        const hwy::HWY_NAMESPACE::ScalableTag<T> d;
        // NaN is skipped: Highway leaves Min and Max of a NaN unspecified, so a
        // NaN lane takes the accumulator's value, and the seed is not a NaN.
        std::int64_t i = 0;
        while (i < n && std::isnan(p[i])) ++i;
        if (i == n) return settle_float_extreme<T, IsMax>(p, n, p[0]);
        auto pick = [](auto a, auto b) HWY_ATTR {
            b = hwy::HWY_NAMESPACE::IfThenElse(hwy::HWY_NAMESPACE::IsNaN(b), a,
                                               b);
            return IsMax ? hwy::HWY_NAMESPACE::Max(a, b)
                         : hwy::HWY_NAMESPACE::Min(a, b);
        };
        const auto acc = fold_vectors(
            d, p, n, i, hwy::HWY_NAMESPACE::Set(d, p[i]), pick, pick);
        T best = IsMax ? hwy::HWY_NAMESPACE::ReduceMax(d, acc)
                       : hwy::HWY_NAMESPACE::ReduceMin(d, acc);
        for (; i < n; ++i) {
            if (IsMax) {
                if (p[i] > best) best = p[i];
            } else {
                if (p[i] < best) best = p[i];
            }
        }
        return settle_float_extreme<T, IsMax>(p, n, best);
    }
}

void SumF64(const void* p, std::int64_t n, dftu_scalar* out) {
    out->kind = DFTU_SCALAR_TAG_F64;
    const auto* x = static_cast<const double*>(p);
    out->value.d = pairwise_sum([x](std::int64_t i) { return x[i]; }, 0, n);
}

// First index whose value equals `target`, scanned SIMD (FindFirstTrue gives
// the earliest set lane in a block), so arg_min/arg_max resolve ties to the
// earliest index. Two-pass with `minmax`: find the extreme, then its first
// position.
template <class T>
std::int64_t find_first_eq(const T* p, std::int64_t n, T target) {
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const std::int64_t lanes =
        static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    const auto vt = hwy::HWY_NAMESPACE::Set(d, target);
    std::int64_t i = 0;
    for (; i + lanes <= n; i += lanes) {
        const std::intptr_t lane = hwy::HWY_NAMESPACE::FindFirstTrue(
            d, hwy::HWY_NAMESPACE::Eq(hwy::HWY_NAMESPACE::LoadU(d, p + i), vt));
        if (lane >= 0) return i + static_cast<std::int64_t>(lane);
    }
    for (; i < n; ++i)
        if (p[i] == target) return i;
    return -1;
}

template <class T>
std::int64_t arg_extreme(const T* p, std::int64_t n, bool is_min) {
    if (n <= 0) return -1;
    const T target = is_min ? minmax<T, false>(p, n) : minmax<T, true>(p, n);
    // minmax skips NaN, so a NaN target means every row is NaN.
    if constexpr (std::is_floating_point_v<T>)
        if (std::isnan(target)) return 0;
    return find_first_eq<T>(p, n, target);
}

void ArgExtI64(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<std::int64_t>(static_cast<const std::int64_t*>(p), n,
                                     is_min);
}
void ArgExtU64(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<std::uint64_t>(static_cast<const std::uint64_t*>(p), n,
                                      is_min);
}
void ArgExtF64(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<double>(static_cast<const double*>(p), n, is_min);
}
void ArgExtI32(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<std::int32_t>(static_cast<const std::int32_t*>(p), n,
                                     is_min);
}
void ArgExtU32(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<std::uint32_t>(static_cast<const std::uint32_t*>(p), n,
                                      is_min);
}
void ArgExtF32(const void* p, std::int64_t n, bool is_min, std::int64_t* out) {
    *out = arg_extreme<float>(static_cast<const float*>(p), n, is_min);
}

template <class T>
void store_minmax(const void* p, std::int64_t n, bool is_max,
                  dftu_scalar* out) {
    const T* tp = static_cast<const T*>(p);
    T r = is_max ? minmax<T, true>(tp, n) : minmax<T, false>(tp, n);
    if constexpr (std::is_floating_point_v<T>) {
        out->kind = DFTU_SCALAR_TAG_F64;
        out->value.d = static_cast<double>(r);
    } else if constexpr (std::is_unsigned_v<T>) {
        out->kind = DFTU_SCALAR_TAG_U64;
        out->value.u = static_cast<std::uint64_t>(r);
    } else {
        out->kind = DFTU_SCALAR_TAG_I64;
        out->value.i = static_cast<std::int64_t>(r);
    }
}

void MinMaxI64(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::int64_t>(p, n, m, o);
}
void MinMaxU64(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::uint64_t>(p, n, m, o);
}
void MinMaxF64(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<double>(p, n, m, o);
}
void MinMaxI32(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::int32_t>(p, n, m, o);
}
void MinMaxU32(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::uint32_t>(p, n, m, o);
}
void MinMaxF32(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<float>(p, n, m, o);
}
void MinMaxI16(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::int16_t>(p, n, m, o);
}
void MinMaxU16(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::uint16_t>(p, n, m, o);
}
void MinMaxI8(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::int8_t>(p, n, m, o);
}
void MinMaxU8(const void* p, std::int64_t n, bool m, dftu_scalar* o) {
    store_minmax<std::uint8_t>(p, n, m, o);
}

// OR-reduce `(complement ? ~data : data) & (valid ? valid : 0xFF)` over `nfull`
// packed-bitmap bytes; returns nonzero if any resulting bit is set. Only full
// bytes are passed (every bit in range); the caller handles the partial byte.
std::uint8_t OrMaskBytes(const std::uint8_t* data, const std::uint8_t* valid,
                         std::size_t nfull, bool complement) {
    const hwy::HWY_NAMESPACE::ScalableTag<std::uint8_t> d;
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    auto acc = hwy::HWY_NAMESPACE::Zero(d);
    std::size_t i = 0;
    for (; i + lanes <= nfull; i += lanes) {
        auto x = hwy::HWY_NAMESPACE::LoadU(d, data + i);
        if (complement) x = hwy::HWY_NAMESPACE::Not(x);
        if (valid)
            x = hwy::HWY_NAMESPACE::And(
                x, hwy::HWY_NAMESPACE::LoadU(d, valid + i));
        acc = hwy::HWY_NAMESPACE::Or(acc, x);
    }
    std::uint8_t sacc = 0;
    for (; i < nfull; ++i) {
        std::uint8_t x =
            complement ? static_cast<std::uint8_t>(~data[i]) : data[i];
        if (valid) x = static_cast<std::uint8_t>(x & valid[i]);
        sacc = static_cast<std::uint8_t>(sacc | x);
    }
    const bool vec_set = !hwy::HWY_NAMESPACE::AllTrue(
        d, hwy::HWY_NAMESPACE::Eq(acc, hwy::HWY_NAMESPACE::Zero(d)));
    return (vec_set || sacc != 0) ? 1 : 0;
}

template <class T, bool = std::is_integral_v<T>>
struct ProductType {
    using type = T;
};
template <class T>
struct ProductType<T, true> {
    using type = std::make_unsigned_t<T>;
};

// Lanewise running product then a horizontal fold. For i64/u64 the low-bits
// (wrapping) multiply is associative, so the result equals the sequential
// product exactly; for f64 the summation-style reassociation may differ in the
// last ULP from a strict left fold.
template <class T>
T prod_novalid(const T* p, std::int64_t n) {
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const std::int64_t lanes =
        static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    auto acc = hwy::HWY_NAMESPACE::Set(d, T{1});
    std::int64_t i = 0;
    for (; i + lanes <= n; i += lanes)
        acc = hwy::HWY_NAMESPACE::Mul(acc, hwy::HWY_NAMESPACE::LoadU(d, p + i));
    HWY_ALIGN T buf[64];
    hwy::HWY_NAMESPACE::StoreU(acc, d, buf);
    // Integers multiply unsigned: a signed product that overflows is UB.
    using M = typename ProductType<T>::type;
    M r = M{1};
    for (std::int64_t k = 0; k < lanes; ++k)
        r = static_cast<M>(r * static_cast<M>(buf[k]));
    for (; i < n; ++i) r = static_cast<M>(r * static_cast<M>(p[i]));
    return static_cast<T>(r);
}

void ProdI64(const void* p, std::int64_t n, dftu_scalar* o) {
    o->kind = DFTU_SCALAR_TAG_I64;
    o->value.i =
        prod_novalid<std::int64_t>(static_cast<const std::int64_t*>(p), n);
}
void ProdU64(const void* p, std::int64_t n, dftu_scalar* o) {
    o->kind = DFTU_SCALAR_TAG_U64;
    o->value.u =
        prod_novalid<std::uint64_t>(static_cast<const std::uint64_t*>(p), n);
}
void ProdF64(const void* p, std::int64_t n, dftu_scalar* o) {
    o->kind = DFTU_SCALAR_TAG_F64;
    o->value.d = prod_novalid<double>(static_cast<const double*>(p), n);
}

// The largest magnitude among the cells. An infinity gives infinity; a NaN is
// dropped or kept as the target's Max does.
void AbsMaxF64(const double* p, std::int64_t n, double* out) {
    const hwy::HWY_NAMESPACE::ScalableTag<double> d;
    const auto lanes = static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    // The running maximum is the second operand, so a NaN cell is dropped
    // where Max returns its second operand for a NaN.
    auto fold = [&](auto acc, std::int64_t at) HWY_ATTR {
        return hwy::HWY_NAMESPACE::Max(
            hwy::HWY_NAMESPACE::Abs(hwy::HWY_NAMESPACE::LoadU(d, p + at)), acc);
    };
    auto acc0 = hwy::HWY_NAMESPACE::Zero(d);
    auto acc1 = acc0, acc2 = acc0, acc3 = acc0;
    auto acc4 = acc0, acc5 = acc0, acc6 = acc0, acc7 = acc0;
    std::int64_t i = 0;
    for (; i + 8 * lanes <= n; i += 8 * lanes) {
        acc0 = fold(acc0, i);
        acc1 = fold(acc1, i + lanes);
        acc2 = fold(acc2, i + 2 * lanes);
        acc3 = fold(acc3, i + 3 * lanes);
        acc4 = fold(acc4, i + 4 * lanes);
        acc5 = fold(acc5, i + 5 * lanes);
        acc6 = fold(acc6, i + 6 * lanes);
        acc7 = fold(acc7, i + 7 * lanes);
    }
    for (; i + lanes <= n; i += lanes) acc0 = fold(acc0, i);
    auto top = [](auto a, auto b)
                   HWY_ATTR { return hwy::HWY_NAMESPACE::Max(a, b); };
    double best = hwy::HWY_NAMESPACE::ReduceMax(
        d, top(top(top(acc0, acc1), top(acc2, acc3)),
               top(top(acc4, acc5), top(acc6, acc7))));
    for (; i < n; ++i) {
        const double a = std::fabs(p[i]);
        if (a > best) best = a;
    }
    *out = best;
}

// The largest magnitude among the finite cells; an infinity or a NaN counts as
// zero.
void FiniteAbsMaxF64(const double* p, std::int64_t n, double* out) {
    const hwy::HWY_NAMESPACE::ScalableTag<double> d;
    auto peak = [](auto acc, auto v) HWY_ATTR {
        return hwy::HWY_NAMESPACE::Max(acc, hwy::HWY_NAMESPACE::IfThenElseZero(
                                                hwy::HWY_NAMESPACE::IsFinite(v),
                                                hwy::HWY_NAMESPACE::Abs(v)));
    };
    auto top = [](auto a, auto b)
                   HWY_ATTR { return hwy::HWY_NAMESPACE::Max(a, b); };
    std::int64_t i = 0;
    double best = hwy::HWY_NAMESPACE::ReduceMax(
        d, fold_vectors(d, p, n, i, hwy::HWY_NAMESPACE::Zero(d), peak, top));
    for (; i < n; ++i) {
        const double a = std::fabs(p[i]);
        if (a > best && a <= std::numeric_limits<double>::max()) best = a;
    }
    *out = best;
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(SumF64);
HWY_EXPORT(MinMaxI64);
HWY_EXPORT(MinMaxU64);
HWY_EXPORT(MinMaxF64);
HWY_EXPORT(MinMaxI32);
HWY_EXPORT(MinMaxU32);
HWY_EXPORT(MinMaxF32);
HWY_EXPORT(MinMaxI16);
HWY_EXPORT(MinMaxU16);
HWY_EXPORT(MinMaxI8);
HWY_EXPORT(MinMaxU8);
HWY_EXPORT(ArgExtI64);
HWY_EXPORT(ArgExtU64);
HWY_EXPORT(ArgExtF64);
HWY_EXPORT(ArgExtI32);
HWY_EXPORT(ArgExtU32);
HWY_EXPORT(ArgExtF32);
HWY_EXPORT(OrMaskBytes);
HWY_EXPORT(ProdI64);
HWY_EXPORT(ProdU64);
HWY_EXPORT(ProdF64);
HWY_EXPORT(AbsMaxF64);
HWY_EXPORT(FiniteAbsMaxF64);

bool reduce(const dftu_series& v, std::int32_t op, dftu_scalar& out) {
    if (v.validity.block())
        return false;  // null-skip breaks vectorization; use scalar
    if (v.length == 0) return false;
    const void* p = v.data.data();
    std::int64_t n = v.length;

    if (op == DFTU_REDUCE_SUM) {
        // Only Float64 needs help; integer sums already auto-vectorize and f32
        // sum accumulates in double (scalar) to hold precision.
        if (v.type == TypeId::Float64) {
            HWY_DYNAMIC_DISPATCH(SumF64)(p, n, &out);
            return true;
        }
        return false;
    }
    if (op != DFTU_REDUCE_MIN && op != DFTU_REDUCE_MAX) return false;
    bool is_max = (op == DFTU_REDUCE_MAX);
    switch (v.type) {
        case TypeId::Int64:
            HWY_DYNAMIC_DISPATCH(MinMaxI64)(p, n, is_max, &out);
            return true;
        case TypeId::Uint64:
            HWY_DYNAMIC_DISPATCH(MinMaxU64)(p, n, is_max, &out);
            return true;
        case TypeId::Float64:
            HWY_DYNAMIC_DISPATCH(MinMaxF64)(p, n, is_max, &out);
            return true;
        case TypeId::Int32:
            HWY_DYNAMIC_DISPATCH(MinMaxI32)(p, n, is_max, &out);
            return true;
        case TypeId::Uint32:
            HWY_DYNAMIC_DISPATCH(MinMaxU32)(p, n, is_max, &out);
            return true;
        case TypeId::Float32:
            HWY_DYNAMIC_DISPATCH(MinMaxF32)(p, n, is_max, &out);
            return true;
        case TypeId::Int16:
            HWY_DYNAMIC_DISPATCH(MinMaxI16)(p, n, is_max, &out);
            return true;
        case TypeId::Uint16:
            HWY_DYNAMIC_DISPATCH(MinMaxU16)(p, n, is_max, &out);
            return true;
        case TypeId::Int8:
            HWY_DYNAMIC_DISPATCH(MinMaxI8)(p, n, is_max, &out);
            return true;
        case TypeId::Uint8:
            HWY_DYNAMIC_DISPATCH(MinMaxU8)(p, n, is_max, &out);
            return true;
        default:
            return false;
    }
}

bool arg_extreme_simd(const dftu_series& v, bool is_min,
                      std::int64_t& out_idx) {
    if (v.encoding != Encoding::Flat || static_cast<bool>(v.validity.block()) ||
        v.length == 0)
        return false;
    const void* p = v.data.data();
    const std::int64_t n = v.length;
    switch (v.type) {
        case TypeId::Int64:
            HWY_DYNAMIC_DISPATCH(ArgExtI64)(p, n, is_min, &out_idx);
            return true;
        case TypeId::Uint64:
            HWY_DYNAMIC_DISPATCH(ArgExtU64)(p, n, is_min, &out_idx);
            return true;
        case TypeId::Float64:
            HWY_DYNAMIC_DISPATCH(ArgExtF64)(p, n, is_min, &out_idx);
            return true;
        case TypeId::Int32:
            HWY_DYNAMIC_DISPATCH(ArgExtI32)(p, n, is_min, &out_idx);
            return true;
        case TypeId::Uint32:
            HWY_DYNAMIC_DISPATCH(ArgExtU32)(p, n, is_min, &out_idx);
            return true;
        case TypeId::Float32:
            HWY_DYNAMIC_DISPATCH(ArgExtF32)(p, n, is_min, &out_idx);
            return true;
        default:
            return false;
    }
}

namespace {

// Split the bool bitmap into `nfull` full bytes (SIMD path) plus a partial
// trailing byte holding `rem` in-range bits.
struct BitmapSplit {
    const std::uint8_t* data;
    const std::uint8_t* valid;  // nullptr when the column has no validity
    std::size_t nfull;
    int rem;
    std::uint8_t partial_mask;  // low `rem` bits, 0 when rem == 0
};

BitmapSplit split_bitmap(const dftu_series& v) {
    BitmapSplit s;
    s.data = v.data.data();
    s.valid = v.validity.block() ? v.validity.data() : nullptr;
    const std::int64_t length = v.length;
    s.nfull = static_cast<std::size_t>(length / 8);
    s.rem = static_cast<int>(length & 7);
    s.partial_mask =
        s.rem ? static_cast<std::uint8_t>((1u << s.rem) - 1) : std::uint8_t{0};
    return s;
}

}  // namespace

bool any_bits(const dftu_series& v) {
    const BitmapSplit s = split_bitmap(v);
    if (HWY_DYNAMIC_DISPATCH(OrMaskBytes)(s.data, s.valid, s.nfull, false))
        return true;
    if (s.rem) {
        const std::uint8_t vb = s.valid ? s.valid[s.nfull] : std::uint8_t{0xFF};
        if ((s.data[s.nfull] & vb & s.partial_mask) != 0) return true;
    }
    return false;
}

bool all_bits(const dftu_series& v) {
    const BitmapSplit s = split_bitmap(v);
    if (HWY_DYNAMIC_DISPATCH(OrMaskBytes)(s.data, s.valid, s.nfull, true))
        return false;
    if (s.rem) {
        const std::uint8_t vb = s.valid ? s.valid[s.nfull] : std::uint8_t{0xFF};
        const std::uint8_t nd = static_cast<std::uint8_t>(~s.data[s.nfull]);
        if ((nd & vb & s.partial_mask) != 0) return false;
    }
    return true;
}

bool product_simd(const dftu_series& v, dftu_scalar& out) {
    if (v.validity.block()) return false;  // null-skip stays on the scalar path
    const void* p = v.data.data();
    const std::int64_t n = v.length;
    switch (v.type) {
        case TypeId::Int64:
            HWY_DYNAMIC_DISPATCH(ProdI64)(p, n, &out);
            return true;
        case TypeId::Uint64:
            HWY_DYNAMIC_DISPATCH(ProdU64)(p, n, &out);
            return true;
        case TypeId::Float64:
            HWY_DYNAMIC_DISPATCH(ProdF64)(p, n, &out);
            return true;
        default:
            return false;  // narrow types accumulate in a wider domain: scalar
    }
}

double finite_abs_max(const double* p, std::int64_t n) {
    double peak = 0.0;
    HWY_DYNAMIC_DISPATCH(AbsMaxF64)(p, n, &peak);
    // False for an infinity or a NaN: those take the slower kernel, which
    // leaves them out.
    if (peak <= std::numeric_limits<double>::max()) return peak;
    HWY_DYNAMIC_DISPATCH(FiniteAbsMaxF64)(p, n, &peak);
    return peak;
}

}  // namespace dftracer::utils::dataframe
#endif  // HWY_ONCE
