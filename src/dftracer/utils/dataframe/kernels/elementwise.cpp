// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/kernels/elementwise.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>

#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/elementwise.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// math-inl.h is an -inl.h: it participates in foreach_target and must follow
// highway.h. Provides the vectorized transcendentals hwy::HWY_NAMESPACE::Exp /
// hwy::HWY_NAMESPACE::Log.
#include <hwy/contrib/math/math-inl.h>

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

// A sign op over a column: Op::Vec on SIMD lanes (signed or float), Op::Scalar
// on the tail and on an unsigned type, wrapping as numpy does.
template <class T, class Op>
void SignOpImpl(const void* av, void* ov, std::size_t n) {
    const T* a = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    std::size_t i = 0;
    if constexpr (!std::is_unsigned_v<T>) {
        const hwy::HWY_NAMESPACE::ScalableTag<T> d;
        const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
        for (; i + lanes <= n; i += lanes)
            hwy::HWY_NAMESPACE::StoreU(
                Op::Vec(hwy::HWY_NAMESPACE::LoadU(d, a + i)), d, out + i);
    }
    for (; i < n; ++i) out[i] = Op::Scalar(a[i]);
}

struct AbsOp {
    template <class V>
    static HWY_INLINE V Vec(V v) {
        return hwy::HWY_NAMESPACE::Abs(v);
    }
    template <class T>
    static T Scalar(T x) {
        if constexpr (std::is_unsigned_v<T>)
            return x;
        else if constexpr (std::is_floating_point_v<T>)
            return std::signbit(x) ? -x : x;  // -0.0 and -NaN, as the lanes
        else
            return x < 0 ? wrap_neg(x) : x;
    }
};

struct NegOp {
    template <class V>
    static HWY_INLINE V Vec(V v) {
        return hwy::HWY_NAMESPACE::Neg(v);
    }
    template <class T>
    static T Scalar(T x) {
        if constexpr (std::is_unsigned_v<T>)
            return static_cast<T>(T{0} - x);
        else
            return wrap_neg(x);
    }
};

template <class T>
void AbsImpl(const void* av, void* ov, std::size_t n) {
    SignOpImpl<T, AbsOp>(av, ov, n);
}

// A clip bound read as `T`. On an integer column an infinite, NaN or
// out-of-range bound saturates (a NaN bound clips nothing) where a plain cast
// would be undefined.
template <class T>
T clip_bound(dftu_scalar s, bool upper) {
    if constexpr (std::is_integral_v<T>) {
        constexpr T LOW = std::numeric_limits<T>::lowest();
        constexpr T HIGH = std::numeric_limits<T>::max();
        switch (s.kind) {
            case DFTU_SCALAR_TAG_I64:
                if (s.value.i < 0 && std::is_unsigned_v<T>) return LOW;
                if (s.value.i >= 0 && static_cast<std::uint64_t>(s.value.i) >
                                          static_cast<std::uint64_t>(HIGH))
                    return HIGH;
                if (s.value.i < 0 && std::is_signed_v<T> &&
                    s.value.i < static_cast<std::int64_t>(LOW))
                    return LOW;
                return static_cast<T>(s.value.i);
            case DFTU_SCALAR_TAG_U64:
                return s.value.u > static_cast<std::uint64_t>(HIGH)
                           ? HIGH
                           : static_cast<T>(s.value.u);
            case DFTU_SCALAR_TAG_STR:
            case DFTU_SCALAR_TAG_ERR:
                return upper ? HIGH : LOW;
            default: {
                const double d = s.value.d;
                if (d != d) return upper ? HIGH : LOW;
                if (d >= static_cast<double>(HIGH)) return HIGH;
                if (d <= static_cast<double>(LOW)) return LOW;
                return static_cast<T>(d);
            }
        }
    } else {
        return scalar_value<T>(s);
    }
}

template <class T>
void ClipImpl(const void* av, dftu_scalar lo, dftu_scalar hi, void* ov,
              std::size_t n) {
    const T* a = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    T l = clip_bound<T>(lo, false);
    T h = clip_bound<T>(hi, true);
    // A NaN bound clips nothing and a NaN value stays NaN (Polars, pandas).
    if constexpr (std::is_floating_point_v<T>) {
        if (l != l) l = -std::numeric_limits<T>::infinity();
        if (h != h) h = std::numeric_limits<T>::infinity();
    }
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const auto vl = hwy::HWY_NAMESPACE::Set(d, l);
    const auto vh = hwy::HWY_NAMESPACE::Set(d, h);
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    std::size_t i = 0;
    // As polars: a value below the lower bound takes it, else one above the
    // upper bound takes that; a value equal to a bound (-0.0 against 0.0)
    // stays and a NaN stays.
    for (; i + lanes <= n; i += lanes) {
        const auto v = hwy::HWY_NAMESPACE::LoadU(d, a + i);
        const auto r = hwy::HWY_NAMESPACE::IfThenElse(
            hwy::HWY_NAMESPACE::Gt(v, vh), vh, v);
        hwy::HWY_NAMESPACE::StoreU(hwy::HWY_NAMESPACE::IfThenElse(
                                       hwy::HWY_NAMESPACE::Lt(v, vl), vl, r),
                                   d, out + i);
    }
    for (; i < n; ++i) out[i] = a[i] < l ? l : (a[i] > h ? h : a[i]);
}

// round/ceil/floor/trunc: SIMD on floats, integers copied. MODE 0 ceil, 1
// floor, 2 trunc, 3 round (to nearest, ties to even).
template <class T, int MODE>
void RoundModeImpl(const void* av, void* ov, std::size_t n) {
    const T* a = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    if constexpr (std::is_floating_point_v<T>) {
        const hwy::HWY_NAMESPACE::ScalableTag<T> d;
        const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
        std::size_t i = 0;
        for (; i + lanes <= n; i += lanes) {
            const auto v = hwy::HWY_NAMESPACE::LoadU(d, a + i);
            const auto r = MODE == 0   ? hwy::HWY_NAMESPACE::Ceil(v)
                           : MODE == 1 ? hwy::HWY_NAMESPACE::Floor(v)
                           : MODE == 2 ? hwy::HWY_NAMESPACE::Trunc(v)
                                       : hwy::HWY_NAMESPACE::Round(v);
            hwy::HWY_NAMESPACE::StoreU(r, d, out + i);
        }
        for (; i < n; ++i)
            out[i] = static_cast<T>(MODE == 0   ? std::ceil(a[i])
                                    : MODE == 1 ? std::floor(a[i])
                                    : MODE == 2 ? std::trunc(a[i])
                                                : std::nearbyint(a[i]));
    } else {
        for (std::size_t i = 0; i < n; ++i) out[i] = a[i];
    }
}
template <class T>
void RoundImpl(const void* a, void* o, std::size_t n) {
    RoundModeImpl<T, 3>(a, o, n);
}
template <class T>
void CeilImpl(const void* a, void* o, std::size_t n) {
    RoundModeImpl<T, 0>(a, o, n);
}
template <class T>
void FloorImpl(const void* a, void* o, std::size_t n) {
    RoundModeImpl<T, 1>(a, o, n);
}
template <class T>
void TruncImpl(const void* a, void* o, std::size_t n) {
    RoundModeImpl<T, 2>(a, o, n);
}

template <class T>
void SignImpl(const void* av, void* ov, std::size_t n) {
    const T* a = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    const auto zero = hwy::HWY_NAMESPACE::Zero(d);
    const auto one = hwy::HWY_NAMESPACE::Set(d, T{1});
    std::size_t i = 0;
    for (; i + lanes <= n; i += lanes) {
        const auto v = hwy::HWY_NAMESPACE::LoadU(d, a + i);
        auto r = hwy::HWY_NAMESPACE::IfThenElseZero(
            hwy::HWY_NAMESPACE::Gt(v, zero), one);
        if constexpr (!std::is_unsigned_v<T>)
            r = hwy::HWY_NAMESPACE::Sub(
                r, hwy::HWY_NAMESPACE::IfThenElseZero(
                       hwy::HWY_NAMESPACE::Lt(v, zero), one));
        if constexpr (std::is_floating_point_v<T>)
            r = hwy::HWY_NAMESPACE::IfThenElse(hwy::HWY_NAMESPACE::IsNaN(v), v,
                                               r);
        hwy::HWY_NAMESPACE::StoreU(r, d, out + i);
    }
    for (; i < n; ++i) {
        if constexpr (std::is_unsigned_v<T>)
            out[i] = a[i] > 0 ? T{1} : T{0};
        else if constexpr (std::is_floating_point_v<T>)
            out[i] = a[i] != a[i]
                         ? a[i]
                         : (a[i] > 0 ? T{1} : (a[i] < 0 ? T{-1} : T{0}));
        else
            out[i] = a[i] > 0 ? T{1} : (a[i] < 0 ? static_cast<T>(-1) : T{0});
    }
}

template <class T>
void NegateImpl(const void* av, void* ov, std::size_t n) {
    SignOpImpl<T, NegOp>(av, ov, n);
}

// In-place SIMD sqrt over a Float64 buffer (input already widened to double).
void SqrtF64Impl(double* p, std::size_t n) {
    const hwy::HWY_NAMESPACE::ScalableTag<double> d;
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    std::size_t i = 0;
    for (; i + lanes <= n; i += lanes)
        hwy::HWY_NAMESPACE::StoreU(
            hwy::HWY_NAMESPACE::Sqrt(hwy::HWY_NAMESPACE::LoadU(d, p + i)), d,
            p + i);
    for (; i < n; ++i) p[i] = std::sqrt(p[i]);
}

// In-place SIMD exp/log over a Float64 buffer (input already widened to
// double). Highway's Exp/Log are accurate to <= 4 ULP versus libm, but only
// on their valid range (exp: [-DBL_MAX, 706], log: (0, DBL_MAX]); outside it,
// and on NaN, they return garbage. A vector with any lane outside a range that
// is safe for both is computed with libm, so 0, negatives, infinities, NaN and
// overflow follow IEEE.
struct ExpOp {
    template <class D>
    static HWY_INLINE auto InRange(D d, hwy::HWY_NAMESPACE::VFromD<D> x) {
        return hwy::HWY_NAMESPACE::And(
            hwy::HWY_NAMESPACE::Ge(x, hwy::HWY_NAMESPACE::Set(d, -700.0)),
            hwy::HWY_NAMESPACE::Le(x, hwy::HWY_NAMESPACE::Set(d, 700.0)));
    }
    template <class D>
    static HWY_INLINE auto Apply(D d, hwy::HWY_NAMESPACE::VFromD<D> x) {
        return hwy::HWY_NAMESPACE::Exp(d, x);
    }
    static double Scalar(double x) { return std::exp(x); }
};

struct LogOp {
    template <class D>
    static HWY_INLINE auto InRange(D d, hwy::HWY_NAMESPACE::VFromD<D> x) {
        return hwy::HWY_NAMESPACE::And(
            hwy::HWY_NAMESPACE::Gt(x, hwy::HWY_NAMESPACE::Zero(d)),
            hwy::HWY_NAMESPACE::Le(x,
                                   hwy::HWY_NAMESPACE::Set(
                                       d, std::numeric_limits<double>::max())));
    }
    template <class D>
    static HWY_INLINE auto Apply(D d, hwy::HWY_NAMESPACE::VFromD<D> x) {
        return hwy::HWY_NAMESPACE::Log(d, x);
    }
    static double Scalar(double x) { return std::log(x); }
};

template <class Op>
void GuardedF64Impl(double* p, std::size_t n) {
    const hwy::HWY_NAMESPACE::ScalableTag<double> d;
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    // Four vectors share one all-lanes test, so the horizontal reduction runs
    // a quarter as often.
    std::size_t i = 0;
    for (; i + 4 * lanes <= n; i += 4 * lanes) {
        const auto x0 = hwy::HWY_NAMESPACE::LoadU(d, p + i);
        const auto x1 = hwy::HWY_NAMESPACE::LoadU(d, p + i + lanes);
        const auto x2 = hwy::HWY_NAMESPACE::LoadU(d, p + i + 2 * lanes);
        const auto x3 = hwy::HWY_NAMESPACE::LoadU(d, p + i + 3 * lanes);
        const auto ok = hwy::HWY_NAMESPACE::And(
            hwy::HWY_NAMESPACE::And(Op::InRange(d, x0), Op::InRange(d, x1)),
            hwy::HWY_NAMESPACE::And(Op::InRange(d, x2), Op::InRange(d, x3)));
        if (hwy::HWY_NAMESPACE::AllTrue(d, ok)) {
            hwy::HWY_NAMESPACE::StoreU(Op::Apply(d, x0), d, p + i);
            hwy::HWY_NAMESPACE::StoreU(Op::Apply(d, x1), d, p + i + lanes);
            hwy::HWY_NAMESPACE::StoreU(Op::Apply(d, x2), d, p + i + 2 * lanes);
            hwy::HWY_NAMESPACE::StoreU(Op::Apply(d, x3), d, p + i + 3 * lanes);
        } else {
            // A bad value spoils only its own vector.
            for (std::size_t v = 0; v < 4; ++v) {
                const std::size_t at = i + v * lanes;
                const auto x = hwy::HWY_NAMESPACE::LoadU(d, p + at);
                if (hwy::HWY_NAMESPACE::AllTrue(d, Op::InRange(d, x))) {
                    hwy::HWY_NAMESPACE::StoreU(Op::Apply(d, x), d, p + at);
                } else {
                    for (std::size_t j = at; j < at + lanes; ++j)
                        p[j] = Op::Scalar(p[j]);
                }
            }
        }
    }
    for (; i < n; ++i) p[i] = Op::Scalar(p[i]);
}

void ExpF64Impl(double* p, std::size_t n) { GuardedF64Impl<ExpOp>(p, n); }
void LogF64Impl(double* p, std::size_t n) { GuardedF64Impl<LogOp>(p, n); }

// One dispatch per kernel: the run-time type picks the T at compile time.
#define DFTRACER_UTILS_NUMERIC_KERNEL(name, impl)                           \
    void name(std::int32_t type, const void* a, void* out, std::size_t n) { \
        DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), impl, a, \
                                        out, n)                             \
    }

DFTRACER_UTILS_NUMERIC_KERNEL(AbsKernel, AbsImpl)
DFTRACER_UTILS_NUMERIC_KERNEL(CeilKernel, CeilImpl)
DFTRACER_UTILS_NUMERIC_KERNEL(FloorKernel, FloorImpl)
DFTRACER_UTILS_NUMERIC_KERNEL(TruncKernel, TruncImpl)
DFTRACER_UTILS_NUMERIC_KERNEL(SignKernel, SignImpl)
DFTRACER_UTILS_NUMERIC_KERNEL(NegateKernel, NegateImpl)
void SqrtKernel(double* p, std::size_t n) { SqrtF64Impl(p, n); }
void ExpKernel(double* p, std::size_t n) { ExpF64Impl(p, n); }
void LogKernel(double* p, std::size_t n) { LogF64Impl(p, n); }
void ClipKernel(std::int32_t type, const void* a, dftu_scalar lo,
                dftu_scalar hi, void* out, std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), ClipImpl, a, lo,
                                    hi, out, n)
}
void RoundKernel(std::int32_t type, const void* a, void* out, std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), RoundImpl, a,
                                    out, n)
}

// fillna: out[i] = valid(i) ? in[i] : fill. No validity means all-valid, a
// plain copy. Otherwise the packed validity bits drive a blend: 64 rows a word
// at a time, each lanes-wide chunk shifted to bit 0 so LoadMaskBits reads it
// aligned.
template <class T>
void FillImpl(const void* av, const std::uint8_t* valid, dftu_scalar s,
              void* ov, std::size_t n) {
    const T* in = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    const T fv = scalar_value<T>(s);
    if (!valid) {
        if (n) std::memcpy(out, in, n * sizeof(T));
        return;
    }
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    const auto vfill = hwy::HWY_NAMESPACE::Set(d, fv);
    std::size_t i = 0;
    for (; i + 64 <= n; i += 64) {
        std::uint64_t w;
        std::memcpy(&w, valid + (i >> 3), 8);
        for (std::size_t c = 0; c < 64; c += lanes) {
            std::uint64_t sub = w >> c;
            const auto m = hwy::HWY_NAMESPACE::LoadMaskBits(
                d, reinterpret_cast<std::uint8_t*>(&sub));
            hwy::HWY_NAMESPACE::StoreU(
                hwy::HWY_NAMESPACE::IfThenElse(
                    m, hwy::HWY_NAMESPACE::LoadU(d, in + i + c), vfill),
                d, out + i + c);
        }
    }
    for (; i < n; ++i) out[i] = ((valid[i >> 3] >> (i & 7)) & 1) ? in[i] : fv;
}

// One log-step of an inclusive in-vector scan: fold in the vector shifted up by
// S lanes, with the vacated low S lanes filled with the op identity. S must be
// a compile-time distance, so the caller recurses over 1,2,4,...; the guard
// stops once S covers the widest possible vector for this target.
template <int S, class D, class V, class OpF>
HWY_INLINE void scan_step(D d, V& v, OpF op, V id) {
    if constexpr (S < HWY_MAX_LANES_D(D)) {
        const V sh = hwy::HWY_NAMESPACE::IfThenElse(
            hwy::HWY_NAMESPACE::FirstN(d, S), id,
            hwy::HWY_NAMESPACE::ShiftLeftLanes<S>(d, v));
        v = op(v, sh);
    }
}

template <class D, class V, class OpF>
HWY_INLINE V inclusive_scan(D d, V v, OpF op, V id) {
    scan_step<1>(d, v, op, id);
    scan_step<2>(d, v, op, id);
    scan_step<4>(d, v, op, id);
    scan_step<8>(d, v, op, id);
    scan_step<16>(d, v, op, id);
    scan_step<32>(d, v, op, id);
    return v;
}

// Prefix scan over a null-free column: scan each block in-vector, then fold the
// running carry (the previous block's last lane) into every lane. The op is
// associative, so integer sum/product and every min/max match the scalar result
// exactly; only float sum/product reassociate (ULP-level difference).
// The log-step in-vector scan only pays off on wide vectors (its per-block
// horizontal shifts + ExtractLane are fixed overhead); on narrow targets a
// plain scalar carry wins. On a fixed-width target Lanes(d) is a compile-time
// constant so this gate folds away and the dead branch is eliminated per
// target.
constexpr std::size_t SCAN_SIMD_MIN_LANES = 8;

// The typed buffers and the scan vector that both in-vector scans below share.
// The force is capped to 128 bits: ShiftLeftLanes is a per-128-bit-block shift
// on x86, so a wider in-vector scan is silently wrong on AVX2 and fails to
// compile on AVX-512 (ShiftLeftBytes asserts kBytes <= 16). The per-chunk carry
// loops stitch the 128-bit chunks together.
template <class T>
struct ScanView {
    const T* in;
    T* out;
    hwy::HWY_NAMESPACE::CappedTag<T, 16 / sizeof(T)> d;
    std::size_t lanes;
    ScanView(const void* av, void* ov)
        : in(static_cast<const T*>(av)),
          out(static_cast<T*>(ov)),
          lanes(hwy::HWY_NAMESPACE::Lanes(d)) {}
};

// The typed buffers and the scan vector, which both in-vector scans below take
// from ScanView the same way.
#define DFTRACER_UTILS_SCAN_PROLOGUE() \
    const ScanView<T> s(av, ov);       \
    const auto& d = s.d;               \
    const std::size_t lanes = s.lanes; \
    const T* in = s.in;                \
    T* out = s.out

// The in-vector scan of a running sum (`IsProduct` false) or product, which
// differ only in the operator and its identity: Add/Zero against Mul/Set(1).
template <class T, bool IsProduct>
void CumScanImpl(const void* av, void* ov, std::size_t n) {
    DFTRACER_UTILS_SCAN_PROLOGUE();
    const T one = IsProduct ? T{1} : T{0};
    const auto op = [](auto a, auto b) {
        return IsProduct ? hwy::HWY_NAMESPACE::Mul(a, b)
                         : hwy::HWY_NAMESPACE::Add(a, b);
    };
    if (lanes < SCAN_SIMD_MIN_LANES) {
        T carry = one;
        for (std::size_t i = 0; i < n; ++i)
            out[i] = carry =
                IsProduct ? wrap_mul(carry, in[i]) : wrap_add(carry, in[i]);
        return;
    }
    const auto vid = IsProduct ? hwy::HWY_NAMESPACE::Set(d, T{1})
                               : hwy::HWY_NAMESPACE::Zero(d);
    T carry = one;
    std::size_t i = 0;
    for (; i + lanes <= n; i += lanes) {
        auto v =
            inclusive_scan(d, hwy::HWY_NAMESPACE::LoadU(d, in + i), op, vid);
        v = op(v, hwy::HWY_NAMESPACE::Set(d, carry));
        hwy::HWY_NAMESPACE::StoreU(v, d, out + i);
        carry = hwy::HWY_NAMESPACE::ExtractLane(v, lanes - 1);
    }
    for (; i < n; ++i)
        out[i] = carry =
            IsProduct ? wrap_mul(carry, in[i]) : wrap_add(carry, in[i]);
}

// The value that no cell can beat: an infinity for a float, whose cells may
// lie past the largest finite value.
template <class T, bool IsMax>
constexpr T extreme_identity() {
    using Limits = std::numeric_limits<T>;
    if constexpr (Limits::has_infinity)
        return IsMax ? -Limits::infinity() : Limits::infinity();
    else
        return IsMax ? Limits::lowest() : Limits::max();
}

// The running extreme before the first number: NaN for a float.
template <class T, bool IsMax>
constexpr T no_extreme() {
    if constexpr (std::is_floating_point_v<T>)
        return std::numeric_limits<T>::quiet_NaN();
    else
        return extreme_identity<T, IsMax>();
}

// A NaN before the first number stays NaN; a later one repeats the extreme.
template <class T, bool IsMax>
void CumExtremeImpl(const void* av, void* ov, std::size_t n) {
    DFTRACER_UTILS_SCAN_PROLOGUE();
    const T ident = extreme_identity<T, IsMax>();
    // No float has this many lanes, so the vector scan below meets no NaN.
    if (std::is_floating_point_v<T> || lanes < SCAN_SIMD_MIN_LANES) {
        T carry = ident;
        std::size_t i = 0;
        if constexpr (std::is_floating_point_v<T>)
            for (; i < n && std::isnan(in[i]); ++i) out[i] = in[i];
        for (; i < n; ++i) {
            carry = IsMax ? (in[i] > carry ? in[i] : carry)
                          : (in[i] < carry ? in[i] : carry);
            out[i] = carry;
        }
        return;
    }
    const auto op = [](auto a, auto b) {
        return IsMax ? hwy::HWY_NAMESPACE::Max(a, b)
                     : hwy::HWY_NAMESPACE::Min(a, b);
    };
    const auto vid = hwy::HWY_NAMESPACE::Set(d, ident);
    T carry = ident;
    std::size_t i = 0;
    for (; i + lanes <= n; i += lanes) {
        auto v =
            inclusive_scan(d, hwy::HWY_NAMESPACE::LoadU(d, in + i), op, vid);
        v = IsMax
                ? hwy::HWY_NAMESPACE::Max(v, hwy::HWY_NAMESPACE::Set(d, carry))
                : hwy::HWY_NAMESPACE::Min(v, hwy::HWY_NAMESPACE::Set(d, carry));
        hwy::HWY_NAMESPACE::StoreU(v, d, out + i);
        carry = hwy::HWY_NAMESPACE::ExtractLane(v, lanes - 1);
    }
    for (; i < n; ++i) {
        carry = IsMax ? (in[i] > carry ? in[i] : carry)
                      : (in[i] < carry ? in[i] : carry);
        out[i] = carry;
    }
}

// Chunk size for the two-pass parallel prefix scan below; small enough to
// give several chunks per core on a 20M-row column, large enough that the
// per-chunk fan-out cost stays negligible.
constexpr std::int64_t CUM_SCAN_GRAIN = 1 << 20;

// Two-pass parallel scan: `chunk(in, out, len)` scans one chunk on its own and
// `combine(a, b)` carries the running total of the chunks before it in.
template <class T, class Chunk, class Combine>
void CumParallel(const void* av, void* ov, std::size_t n, T ident, Chunk chunk,
                 Combine combine) {
    const T* in = static_cast<const T*>(av);
    T* out = static_cast<T*>(ov);
    parallel_prefix_scan<T>(
        static_cast<std::int64_t>(n), CUM_SCAN_GRAIN, ident,
        [&](std::int64_t b, std::int64_t e) -> T {
            chunk(in + b, out + b, static_cast<std::size_t>(e - b));
            return out[e - 1];
        },
        [&](std::int64_t b, std::int64_t e, T off) {
            for (std::int64_t i = b; i < e; ++i) out[i] = combine(off, out[i]);
        },
        combine);
}

// Two-pass parallel sum or product: each chunk is scanned on its own by
// CumScanImpl and its running total is carried into the next, so a long
// column still uses every core.
template <class T, bool IsProduct>
void CumScanParallel(const void* av, void* ov, std::size_t n) {
    CumParallel<T>(
        av, ov, n, IsProduct ? T{1} : T{0},
        [](const T* in, T* out, std::size_t len) {
            CumScanImpl<T, IsProduct>(in, out, len);
        },
        [](T a, T b) { return IsProduct ? wrap_mul(a, b) : wrap_add(a, b); });
}

template <class T>
void CumSumParallel(const void* av, void* ov, std::size_t n) {
    CumScanParallel<T, false>(av, ov, n);
}

template <class T>
void CumProdParallel(const void* av, void* ov, std::size_t n) {
    CumScanParallel<T, true>(av, ov, n);
}

template <class T, bool IsMax>
void CumExtremeParallel(const void* av, void* ov, std::size_t n) {
    CumParallel<T>(
        av, ov, n, no_extreme<T, IsMax>(),
        [](const T* in, T* out, std::size_t len) {
            CumExtremeImpl<T, IsMax>(in, out, len);
        },
        [](T a, T b) {
            if constexpr (std::is_floating_point_v<T>)
                if (std::isnan(b)) return a;
            return IsMax ? (a > b ? a : b) : (a < b ? a : b);
        });
}
template <class T>
void CumMaxParallel(const void* av, void* ov, std::size_t n) {
    CumExtremeParallel<T, true>(av, ov, n);
}
template <class T>
void CumMinParallel(const void* av, void* ov, std::size_t n) {
    CumExtremeParallel<T, false>(av, ov, n);
}

DFTRACER_UTILS_NUMERIC_KERNEL(CumSumKernel, CumSumParallel)
DFTRACER_UTILS_NUMERIC_KERNEL(CumProdKernel, CumProdParallel)
DFTRACER_UTILS_NUMERIC_KERNEL(CumMaxKernel, CumMaxParallel)
DFTRACER_UTILS_NUMERIC_KERNEL(CumMinKernel, CumMinParallel)
#undef DFTRACER_UTILS_NUMERIC_KERNEL
#undef DFTRACER_UTILS_SCAN_PROLOGUE

void FillKernel(std::int32_t type, const void* a, const std::uint8_t* valid,
                dftu_scalar s, void* out, std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), FillImpl, a,
                                    valid, s, out, n)
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(AbsKernel);
HWY_EXPORT(ClipKernel);
HWY_EXPORT(RoundKernel);
HWY_EXPORT(CeilKernel);
HWY_EXPORT(FloorKernel);
HWY_EXPORT(TruncKernel);
HWY_EXPORT(SignKernel);
HWY_EXPORT(NegateKernel);
HWY_EXPORT(SqrtKernel);
HWY_EXPORT(ExpKernel);
HWY_EXPORT(LogKernel);
HWY_EXPORT(FillKernel);
HWY_EXPORT(CumSumKernel);
HWY_EXPORT(CumProdKernel);
HWY_EXPORT(CumMaxKernel);
HWY_EXPORT(CumMinKernel);

namespace {

// Exactly the set the kernels below have a lane type for. Float16, the
// decimals and every byte or nested type reach no case in the dispatch, so
// letting them through would leave the output buffer untouched.
bool is_numeric(TypeId t) { return is_numeric_dispatchable(t); }

bool is_valid(const dftu_series& v, std::int64_t i) {
    if (!v.validity.block()) return true;
    return (v.validity.data()[i >> 3] & (1u << (i & 7))) != 0;
}

dftu_series* alloc_like(const dftu_series* a, bool keep_validity) {
    auto* out = new dftu_series();
    out->type = a->type;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->null_count = keep_validity ? a->null_count : 0;
    out->validity = keep_validity ? a->validity : BufferView{};
    out->data = new_buffer(buffer_bytes(a->type, a->length));
    return out;
}

// fillna over a Bool column: the packed bits are copied and each null row takes
// the fill's truth value (an integer or float fill is true unless zero).
dftu_series* fillna_bool(const dftu_series* a, dftu_scalar fill) {
    bool fv = false;
    switch (fill.kind) {
        case DFTU_SCALAR_TAG_I64:
            fv = fill.value.i != 0;
            break;
        case DFTU_SCALAR_TAG_U64:
            fv = fill.value.u != 0;
            break;
        case DFTU_SCALAR_TAG_F64:
            fv = fill.value.d != 0.0;
            break;
        default:
            return nullptr;
    }
    dftu_series* out = alloc_like(a, false);
    auto* bits = static_cast<std::uint8_t*>(writable(out->data));
    std::memcpy(bits, a->data.data(), out->data.size());
    if (a->validity.block()) {
        const auto* valid = a->validity.data();
        for (std::int64_t i = 0; i < a->length; ++i) {
            if ((valid[i >> 3] >> (i & 7)) & 1) continue;
            if (fv)
                bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
            else
                bits[i >> 3] &= static_cast<std::uint8_t>(~(1u << (i & 7)));
        }
    }
    return out;
}

// fillna over a String or LargeString column with offsets of type `Off`: each
// null row becomes the fill text.
template <class Off>
dftu_series* fillna_string(const dftu_series* a, dftu_scalar fill) {
    if (fill.kind != DFTU_SCALAR_TAG_STR) return nullptr;
    const dstd::StringView fv(fill.value.s, fill.len);
    const auto* off = reinterpret_cast<const Off*>(offsets_of<Off>(*a).data());
    const char* text = reinterpret_cast<const char*>(a->data.data());
    const std::uint8_t* valid =
        a->validity.block() ? a->validity.data() : nullptr;
    dstd::Vector<dstd::StringView> views(static_cast<std::size_t>(a->length));
    for (std::int64_t i = 0; i < a->length; ++i)
        views[static_cast<std::size_t>(i)] =
            (!valid || ((valid[i >> 3] >> (i & 7)) & 1))
                ? dstd::StringView(text + off[i], static_cast<std::size_t>(
                                                      off[i + 1] - off[i]))
                : fv;
    return (sizeof(Off) == sizeof(std::int64_t) ? large_strings(views)
                                                : Series::strings(views))
        .release();
}

// cumsum and the running extrema are scalar (sequential prefix scans); one
// template each, dispatched by type. Nulls make the per-row "seen" state
// path-dependent in a way that is not worth the risk to parallelize (this is
// only the has-nulls fallback; the hot dense path is parallelized above).
// A running fold from `acc`; a null row keeps the acc (its slot reads null).
template <class T, class Step>
void cumfold_one(const dftu_series& a, void* ov, T acc, Step step) {
    T* out = static_cast<T*>(ov);
    const T* in = reinterpret_cast<const T*>(a.data.data());
    for (std::int64_t i = 0; i < a.length; ++i) {
        if (is_valid(a, i)) acc = step(acc, in[i]);
        out[i] = acc;
    }
}

template <class T>
void cumsum_one(const dftu_series& a, void* ov) {
    cumfold_one<T>(a, ov, T{0}, [](T x, T y) { return wrap_add(x, y); });
}

// Running max/min: seed from the first valid value; a null row's slot holds
// the carried acc (the output keeps the input's validity, so it reads null).
// A NaN seeds only until the first number.
template <class T, bool IsMax>
void cumextreme_one(const dftu_series& a, void* ov) {
    T* out = static_cast<T*>(ov);
    const T* in = reinterpret_cast<const T*>(a.data.data());
    T acc = T{0};
    bool seen = false;
    for (std::int64_t i = 0; i < a.length; ++i) {
        if (is_valid(a, i)) {
            if (!seen) {
                acc = in[i];
                seen = true;
                if constexpr (std::is_floating_point_v<T>)
                    seen = !std::isnan(acc);
            } else if (IsMax) {
                if (in[i] > acc) acc = in[i];
            } else if (in[i] < acc) {
                acc = in[i];
            }
        }
        out[i] = acc;
    }
}
template <class T>
void cummax_one(const dftu_series& a, void* ov) {
    cumextreme_one<T, true>(a, ov);
}
template <class T>
void cummin_one(const dftu_series& a, void* ov) {
    cumextreme_one<T, false>(a, ov);
}

// Running product; nulls act as the identity (1), matching cumsum's null skip.
template <class T>
void cumprod_one(const dftu_series& a, void* ov) {
    cumfold_one<T>(a, ov, T{1}, [](T x, T y) { return wrap_mul(x, y); });
}

// diff / pct_change emit their own validity bitmap: row 0 is null, and any row
// whose value or predecessor is null is null too.
void set_valid(std::uint8_t* v, std::int64_t i) {
    v[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
}

// `step(in[i], in[i - 1])` as R where the row and its predecessor are present,
// with a validity bit set; the other rows stay zero and null.
template <class T, class R, class Step>
void lag_step_one(const dftu_series& a, void* ov, std::uint8_t* valid,
                  Step step) {
    R* out = static_cast<R*>(ov);
    const T* in = reinterpret_cast<const T*>(a.data.data());
    for (std::int64_t i = 0; i < a.length; ++i) {
        out[i] = R{0};
        if (i == 0 || !is_valid(a, i) || !is_valid(a, i - 1)) continue;
        out[i] = step(in[i], in[i - 1]);
        set_valid(valid, i);
    }
}

template <class T>
void diff_one(const dftu_series& a, void* ov, std::uint8_t* valid) {
    lag_step_one<T, T>(a, ov, valid, [](T c, T o) { return wrap_sub(c, o); });
}

// The float a difference of `T` gives: Float32 for int8 and int16, Float64 for
// every other integer, as pandas gives it (see diff_type).
template <class T>
using DiffOut =
    std::conditional_t<std::is_signed_v<T> && sizeof(T) < 4, float, double>;

// The exact difference of two cells, rounded once into the float it gives: two
// 64-bit cells differ by more than int64 holds. The dispatch also builds the
// float types, which never run here.
template <class T>
DiffOut<T> exact_diff(T c, T o) {
    using R = DiffOut<T>;
    if constexpr (!std::is_integral_v<T>)
        return static_cast<R>(c) - static_cast<R>(o);
    else if constexpr (sizeof(T) < 8)
        return static_cast<R>(std::int64_t{c} - std::int64_t{o});
    else
        return static_cast<R>(dstd::int128_t(c) - dstd::int128_t(o));
}

template <class T>
void diff_wide_one(const dftu_series& a, void* ov, std::uint8_t* valid) {
    lag_step_one<T, DiffOut<T>>(a, ov, valid, exact_diff<T>);
}

// A date or time difference as the Duration ticks it carries: `scale` turns
// the column's own tick into the output's (a Date32's day is 86400 seconds,
// every other temporal column already counts its own unit).
template <class T>
void diff_ticks_one(const dftu_series& a, void* ov, std::uint8_t* valid,
                    std::int64_t scale) {
    lag_step_one<T, std::int64_t>(a, ov, valid, [scale](T c, T o) {
        return wrap_sub(static_cast<std::int64_t>(c),
                        static_cast<std::int64_t>(o)) *
               scale;
    });
}

// c / o - 1, rounded as pandas rounds it ((c - o) / o differs by an ulp), in
// float for a Float32 column as pandas keeps it.
template <class T>
using PctOut = std::conditional_t<std::is_same_v<T, float>, float, double>;

template <class T>
void pctchange_one(const dftu_series& a, void* ov, std::uint8_t* valid) {
    using R = PctOut<T>;
    lag_step_one<T, R>(a, ov, valid, [](T c, T o) {
        return static_cast<R>(c) / static_cast<R>(o) - R{1};
    });
}

// The null-free form of lag_step_one: no per-row validity branch, so the
// compiler auto-vectorizes the step. The caller fills validity in bulk (every
// row valid but row 0). This is what makes diff/pct fast on a dense column.
template <class T, class R, class Step>
void lag_data_one(const dftu_series& a, void* ov, Step step) {
    R* out = static_cast<R*>(ov);
    const T* in = reinterpret_cast<const T*>(a.data.data());
    if (a.length > 0) out[0] = R{0};
    for (std::int64_t i = 1; i < a.length; ++i) out[i] = step(in[i], in[i - 1]);
}

template <class T>
void diff_data_one(const dftu_series& a, void* ov) {
    lag_data_one<T, T>(a, ov, [](T c, T o) { return wrap_sub(c, o); });
}

template <class T>
void diff_wide_data_one(const dftu_series& a, void* ov) {
    lag_data_one<T, DiffOut<T>>(a, ov, exact_diff<T>);
}

template <class T>
void diff_ticks_data_one(const dftu_series& a, void* ov, std::int64_t scale) {
    lag_data_one<T, std::int64_t>(a, ov, [scale](T c, T o) {
        return wrap_sub(static_cast<std::int64_t>(c),
                        static_cast<std::int64_t>(o)) *
               scale;
    });
}

template <class T>
void pctchange_data_one(const dftu_series& a, void* ov) {
    using R = PctOut<T>;
    lag_data_one<T, R>(a, ov, [](T c, T o) {
        return static_cast<R>(c) / static_cast<R>(o) - R{1};
    });
}

// A Float16 column has no lane type: its scans run in float and round each
// step back to binary16, which is what numpy's float16 accumulate gives (the
// sum of 2048 and three ones stays 2048).
template <class Step>
void cumhalf_one(const dftu_series& a, void* ov, float acc, Step step) {
    auto* out = static_cast<std::uint16_t*>(ov);
    const auto* in = reinterpret_cast<const std::uint16_t*>(a.data.data());
    for (std::int64_t i = 0; i < a.length; ++i) {
        if (is_valid(a, i))
            acc = half_to_float(float_to_half(step(acc, half_to_float(in[i]))));
        out[i] = float_to_half(acc);
    }
}

void cumsum_half_one(const dftu_series& a, void* ov) {
    cumhalf_one(a, ov, 0.0f, [](float x, float y) { return x + y; });
}

void cumprod_half_one(const dftu_series& a, void* ov) {
    cumhalf_one(a, ov, 1.0f, [](float x, float y) { return x * y; });
}

// Running max/min of a half column compare as floats: -2 has the larger bit
// pattern but the smaller value.
template <bool IsMax>
void cumextreme_half_one(const dftu_series& a, void* ov) {
    auto* out = static_cast<std::uint16_t*>(ov);
    const auto* in = reinterpret_cast<const std::uint16_t*>(a.data.data());
    std::uint16_t acc = 0;
    bool seen = false;
    for (std::int64_t i = 0; i < a.length; ++i) {
        if (is_valid(a, i)) {
            const std::uint16_t v = in[i];
            if (!seen) {
                acc = v;
                seen = !std::isnan(half_to_float(v));
            } else if (IsMax ? half_to_float(v) > half_to_float(acc)
                             : half_to_float(v) < half_to_float(acc)) {
                acc = v;
            }
        }
        out[i] = acc;
    }
}

void cummax_half_one(const dftu_series& a, void* ov) {
    cumextreme_half_one<true>(a, ov);
}

void cummin_half_one(const dftu_series& a, void* ov) {
    cumextreme_half_one<false>(a, ov);
}

void diff_half_one(const dftu_series& a, void* ov, std::uint8_t* valid) {
    lag_step_one<std::uint16_t, std::uint16_t>(
        a, ov, valid, [](std::uint16_t c, std::uint16_t o) {
            return float_to_half(half_to_float(c) - half_to_float(o));
        });
}

// The ratio rounds to binary16 before the minus one, as pandas gives it: 1/3
// is 0.33325, and 0.33325 - 1 is -0.666992.
void pctchange_half_one(const dftu_series& a, void* ov, std::uint8_t* valid) {
    lag_step_one<std::uint16_t, std::uint16_t>(
        a, ov, valid, [](std::uint16_t c, std::uint16_t o) {
            const float ratio = half_to_float(
                float_to_half(half_to_float(c) / half_to_float(o)));
            return float_to_half(ratio - 1.0f);
        });
}

// Mark every row valid except row 0 (diff/pct's only structural null on a
// dense column), a byte fill instead of a per-row bit set. Trailing bits past
// length are cleared so the buffer stays canonical.
void fill_valid_except_first(std::uint8_t* v, std::int64_t n) {
    if (n <= 0) return;
    const std::size_t nbytes = static_cast<std::size_t>((n + 7) / 8);
    std::memset(v, 0xFF, nbytes);
    v[0] &= static_cast<std::uint8_t>(~1u);  // row 0 is null
    const std::size_t tail = static_cast<std::size_t>(n & 7);
    if (tail) v[nbytes - 1] &= static_cast<std::uint8_t>((1u << tail) - 1);
}

// Widen any numeric column to a double buffer (scalar cast; nulls read as-is).
template <class T>
void widen_f64(const dftu_series& a, double* out) {
    const T* in = reinterpret_cast<const T*>(a.data.data());
    for (std::int64_t i = 0; i < a.length; ++i)
        out[i] = static_cast<double>(in[i]);
}

// A fresh zeroed validity bitmap; the caller marks valid rows, then
// attach_bitmap wires it in and computes null_count.
BufferView new_bitmap(std::int64_t n) {
    auto bytes = static_cast<std::size_t>((n + 7) / 8);
    auto buf = new_buffer(bytes == 0 ? 1 : bytes);
    std::memset(writable(buf), 0, bytes);
    return buf;
}
void attach_bitmap(dftu_series* out, BufferView vbuf) {
    // Trailing bits past `length` are always 0 (new_bitmap zeroes the buffer
    // and only rows < length are set), so a whole-byte count is exact.
    const std::size_t nbytes = static_cast<std::size_t>((out->length + 7) / 8);
    const auto valid = static_cast<std::int64_t>(
        dstd::bits::popcount_bytes(vbuf.data(), nbytes));
    out->validity = std::move(vbuf);
    out->null_count = out->length - valid;
}

// A lag kernel takes a flat column of numbers other than Bool, or of ticks.
bool lag_operand(const dftu_series& a, bool ticks) {
    return a.encoding == Encoding::Flat &&
           (ticks || (is_numeric(a.type) && a.type != TypeId::Bool));
}

// A Float16 lag column of `a` filled by `fill`, with the first row and each
// row next to a null left null.
dftu_series* half_lag(const dftu_series& a,
                      void (*fill)(const dftu_series&, void*, std::uint8_t*)) {
    dftu_series* out = alloc_like(&a, false);
    auto vbuf = new_bitmap(a.length);
    fill(a, writable(out->data), writable(vbuf));
    attach_bitmap(out, std::move(vbuf));
    return out;
}

// Allocate a Float64 output of length a.length (no validity) and widen a's
// values into it.
dftu_series* widen_to_f64(const dftu_series* a) {
    auto* out = new dftu_series();
    out->type = TypeId::Float64;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->null_count = a->null_count;
    out->validity = a->validity;
    out->data = new_buffer(buffer_bytes(TypeId::Float64, a->length));
    auto* o = reinterpret_cast<double*>(writable(out->data));
    DFTRACER_UTILS_NUMERIC_DISPATCH(a->type, widen_f64, *a, o)
    return out;
}

}  // namespace

Series abs(const Series& v) { return Series{dftu_series_abs(v.handle())}; }
Series clip(const Series& v, dftu_scalar lo, dftu_scalar hi) {
    return Series{dftu_series_clip(v.handle(), lo, hi)};
}
Series round(const Series& v) { return Series{dftu_series_round(v.handle())}; }
Series fillna(const Series& v, dftu_scalar fill) {
    return Series{dftu_series_fillna(v.handle(), fill)};
}
Series cumsum(const Series& v) {
    return Series{dftu_series_cumsum(v.handle())};
}
Series cummax(const Series& v) {
    return Series{dftu_series_cummax(v.handle())};
}
Series cummin(const Series& v) {
    return Series{dftu_series_cummin(v.handle())};
}
Series cum_prod(const Series& v) {
    return Series{dftu_series_cum_prod(v.handle())};
}
Series cum_count(const Series& v) {
    return Series{dftu_series_cum_count(v.handle())};
}
Series ceil(const Series& v) { return Series{dftu_series_ceil(v.handle())}; }
Series floor(const Series& v) { return Series{dftu_series_floor(v.handle())}; }
Series trunc(const Series& v) { return Series{dftu_series_trunc(v.handle())}; }
Series sign(const Series& v) { return Series{dftu_series_sign(v.handle())}; }
Series negate(const Series& v) {
    return Series{dftu_series_negate(v.handle())};
}
Series diff(const Series& v) { return Series{dftu_series_diff(v.handle())}; }
Series pct_change(const Series& v) {
    return Series{dftu_series_pct_change(v.handle())};
}
Series sqrt(const Series& v) { return Series{dftu_series_sqrt(v.handle())}; }
Series exp(const Series& v) { return Series{dftu_series_exp(v.handle())}; }
Series log(const Series& v) { return Series{dftu_series_log(v.handle())}; }
Series log1p(const Series& v) { return Series{dftu_series_log1p(v.handle())}; }
Series expm1(const Series& v) { return Series{dftu_series_expm1(v.handle())}; }

}  // namespace dftracer::utils::dataframe

using dftracer::utils::dataframe::TypeId;

dftu_series* dftu_series_abs(const dftu_series* a) {
    // A bool is its own absolute value, as pandas gives, in any encoding.
    if (a && a->type == TypeId::Bool) return dftu_series_share(a);
    DFTU_PER_CHUNK(a, dftu_series_abs);
    DFTU_DICTIONARY_ELEMENTWISE(a, dftu_series_abs);
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_abs(flat_a));

    using namespace dftracer::utils::dataframe;
    if (a->encoding != Encoding::Flat || !is_numeric(a->type)) return nullptr;
    dftu_series* out = alloc_like(a, true);
    HWY_DYNAMIC_DISPATCH(AbsKernel)
    (static_cast<std::int32_t>(a->type), a->data.data(), writable(out->data),
     static_cast<std::size_t>(a->length));
    return out;
}

dftu_series* dftu_series_clip(const dftu_series* a, dftu_scalar lo,
                              dftu_scalar hi) {
    using namespace dftracer::utils::dataframe;
    if (!a) return nullptr;
    DFTU_PER_CHUNK(a, dftu_series_clip, lo, hi);
    DFTU_DICTIONARY_ELEMENTWISE(a, dftu_series_clip, lo, hi);
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_clip(flat_a, lo, hi));
    DFTU_HALF_OPERAND(a, wide,
                      as_half(dftu_series_clip(wide, scalar_as_half(lo),
                                               scalar_as_half(hi))));
    if (a->encoding != Encoding::Flat || !is_numeric(a->type) ||
        a->type == TypeId::Bool)
        return nullptr;
    dftu_series* out = alloc_like(a, true);
    HWY_DYNAMIC_DISPATCH(ClipKernel)
    (static_cast<std::int32_t>(a->type), a->data.data(), lo, hi,
     writable(out->data), static_cast<std::size_t>(a->length));
    return out;
}

// round, ceil, floor, trunc, sign and negate keep the type and differ only in
// the kernel and whether Bool is a valid input.
#define DFTRACER_UTILS_FLAT_UNARY_ENTRY(entry, kernel, NOT_BOOL)     \
    dftu_series* entry(const dftu_series* a) {                       \
        DFTU_PER_CHUNK(a, entry);                                    \
        DFTU_DICTIONARY_ELEMENTWISE(a, entry);                       \
        DFTU_FLAT_OPERAND(a, flat_a, entry(flat_a));                 \
                                                                     \
        using namespace dftracer::utils::dataframe;                  \
        if (a->encoding != Encoding::Flat || !is_numeric(a->type) || \
            (NOT_BOOL && a->type == TypeId::Bool))                   \
            return nullptr;                                          \
        dftu_series* out = alloc_like(a, true);                      \
        HWY_DYNAMIC_DISPATCH(kernel)                                 \
        (static_cast<std::int32_t>(a->type), a->data.data(),         \
         writable(out->data), static_cast<std::size_t>(a->length));  \
        return out;                                                  \
    }

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_round, RoundKernel, false)

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_ceil, CeilKernel, false)

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_floor, FloorKernel, false)

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_trunc, TruncKernel, false)

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_sign, SignKernel, true)

DFTRACER_UTILS_FLAT_UNARY_ENTRY(dftu_series_negate, NegateKernel, true)
#undef DFTRACER_UTILS_FLAT_UNARY_ENTRY

dftu_series* dftu_series_fillna(const dftu_series* a, dftu_scalar fill) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_fillna(flat_a, fill));

    using namespace dftracer::utils::dataframe;
    if (fill.kind != DFTU_SCALAR_TAG_NULL)
        DFTU_HALF_OPERAND(
            a, wide, as_half(dftu_series_fillna(wide, scalar_as_half(fill))));
    if (fill.kind == DFTU_SCALAR_TAG_NULL && a->encoding == Encoding::Flat &&
        (a->type == TypeId::Bool || a->type == TypeId::String ||
         a->type == TypeId::LargeString || a->type == TypeId::Float16 ||
         is_numeric(a->type)))
        return dftu_series_share(a);
    if (a->encoding == Encoding::Flat && a->type == TypeId::Bool)
        return fillna_bool(a, fill);
    if (a->encoding == Encoding::Flat && a->type == TypeId::String)
        return fillna_string<std::int32_t>(a, fill);
    if (a->encoding == Encoding::Flat && a->type == TypeId::LargeString)
        return fillna_string<std::int64_t>(a, fill);
    if (a->encoding != Encoding::Flat || !is_numeric(a->type) ||
        a->type == TypeId::Bool)
        return nullptr;
    if (fill.kind == DFTU_SCALAR_TAG_STR || fill.kind == DFTU_SCALAR_TAG_ERR)
        return nullptr;
    dftu_series* out = alloc_like(a, false);
    HWY_DYNAMIC_DISPATCH(FillKernel)
    (static_cast<std::int32_t>(a->type), a->data.data(),
     a->validity.block() ? a->validity.data() : nullptr, fill,
     writable(out->data), static_cast<std::size_t>(a->length));
    return out;
}

namespace {

// Copies the unit and the zone of a temporal input onto its scan's output,
// which alloc_like types by id alone.
void keep_time_params(dftu_series* out, const dftu_series* a) {
    out->set_time_unit(a->time_unit());
    out->set_timezone(a->timezone());
}

using dftracer::utils::dataframe::TypeId;

bool cumsum_temporal(TypeId t) { return t == TypeId::Duration; }
bool extreme_temporal(TypeId t) {
    return dftracer::utils::dataframe::is_temporal_type(t);
}
bool no_temporal(TypeId) { return false; }
// A running sum or product of a narrow integer takes the 64-bit type of its
// sign; a running extreme keeps the column's own type.
TypeId widen_running(TypeId t) { return running_type(t); }
TypeId keep_type(TypeId t) { return t; }

// A narrow integer column copied into the 64-bit type of its sign, so a scan
// of it runs on the whole width pandas sums it in and cannot overflow.
template <class T>
void widen_cells(const dftu_series& a, void* ov) {
    using W =
        std::conditional_t<std::is_signed_v<T>, std::int64_t, std::uint64_t>;
    W* out = static_cast<W*>(ov);
    const T* in = reinterpret_cast<const T*>(a.data.data());
    for (std::int64_t i = 0; i < a.length; ++i) out[i] = static_cast<W>(in[i]);
}

// `a` seen through its widened output buffer, so a scalar scan reads the rows
// it writes in place and allocates nothing.
dftu_series widened_view(const dftu_series& a, const dftu_series* out) {
    dftu_series view = a;
    view.type = out->type;
    view.data = out->data;
    return view;
}

// A Bool column scans as Int64, as the group transforms count its trues: a
// running sum or product stays Int64, a running max or min is a Bool again.
dftu_series* bool_scan(const dftu_series* a,
                       dftu_series* (*scan)(const dftu_series*),
                       bool back_to_bool) {
    dftu_series* ints = dftu_series_cast(a, DFTU_TYPE_INT64);
    if (!ints) return nullptr;
    dftu_series* out = scan(ints);
    dftu_series_free(ints);
    if (!out || !back_to_bool) return out;
    dftu_series* back = dftu_series_cast(out, DFTU_TYPE_BOOL);
    dftu_series_free(out);
    return back;
}

}  // namespace

// The running scans skip a null and keep the row null (pandas / polars). A
// dense column takes the SIMD scan and a column with nulls the scalar one. A
// temporal type that `temporal` takes scans as its physical integer and keeps
// its type, a Bool scans as Int64 (see bool_scan), a Float16 column has no lane
// type, so it scans through `half`, and a narrow integer scans into the 64-bit
// type `widen` names.
#define DFTRACER_UTILS_CUM_SCAN_ENTRY(entry, kernel, one, half, temporal,  \
                                      bool_out, widen)                     \
    dftu_series* entry(const dftu_series* a) {                             \
        DFTU_FLAT_OPERAND(a, flat_a, entry(flat_a));                       \
                                                                           \
        using namespace dftracer::utils::dataframe;                        \
        if (a->type == TypeId::Float16 && a->encoding == Encoding::Flat) { \
            dftu_series* out = alloc_like(a, true);                        \
            half(*a, writable(out->data));                                 \
            return out;                                                    \
        }                                                                  \
        const bool ticks = temporal(a->type);                              \
        if (a->type == TypeId::Bool && a->encoding == Encoding::Flat)      \
            return bool_scan(a, entry, bool_out);                          \
        if (a->encoding != Encoding::Flat ||                               \
            (!ticks && (!is_numeric(a->type) || a->type == TypeId::Bool))) \
            return nullptr;                                                \
        const TypeId phys = physical_type(a->type);                        \
        const TypeId to = widen(a->type);                                  \
        const TypeId lane = to == a->type ? phys : to;                     \
        dftu_series* out =                                                 \
            to == a->type                                                  \
                ? alloc_like(a, true)                                      \
                : new_flat_like(*a, to, buffer_bytes(to, a->length));      \
        if (ticks) keep_time_params(out, a);                               \
        if (to != a->type)                                                 \
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, widen_cells, *a,         \
                                            writable(out->data))           \
        if (!a->validity.block()) {                                        \
            HWY_DYNAMIC_DISPATCH(kernel)                                   \
            (static_cast<std::int32_t>(lane),                              \
             to == a->type ? a->data.data() : out->data.data(),            \
             writable(out->data), static_cast<std::size_t>(a->length));    \
        } else {                                                           \
            std::uint8_t* const dst = writable(out->data);                 \
            const dftu_series wide =                                       \
                to == a->type ? *a : widened_view(*a, out);                \
            DFTRACER_UTILS_NUMERIC_DISPATCH(lane, one, wide, dst)          \
        }                                                                  \
        return out;                                                        \
    }

DFTRACER_UTILS_CUM_SCAN_ENTRY(dftu_series_cumsum, CumSumKernel, cumsum_one,
                              cumsum_half_one, cumsum_temporal, false,
                              widen_running)

DFTRACER_UTILS_CUM_SCAN_ENTRY(dftu_series_cummax, CumMaxKernel, cummax_one,
                              cummax_half_one, extreme_temporal, true,
                              keep_type)

DFTRACER_UTILS_CUM_SCAN_ENTRY(dftu_series_cummin, CumMinKernel, cummin_one,
                              cummin_half_one, extreme_temporal, true,
                              keep_type)

DFTRACER_UTILS_CUM_SCAN_ENTRY(dftu_series_cum_prod, CumProdKernel, cumprod_one,
                              cumprod_half_one, no_temporal, false,
                              widen_running)
#undef DFTRACER_UTILS_CUM_SCAN_ENTRY

constexpr std::int64_t CUM_ONE_SCAN_GRAIN = 1 << 20;

dftu_series* dftu_series_cum_count(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_cum_count(flat_a));

    using namespace dftracer::utils::dataframe;
    if (a->encoding != Encoding::Flat) return nullptr;
    auto* out = new dftu_series();
    out->type = TypeId::Int64;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->null_count = 0;
    out->data = new_buffer(buffer_bytes(TypeId::Int64, a->length));
    auto* o = reinterpret_cast<std::int64_t*>(writable(out->data));
    parallel_prefix_scan<std::int64_t>(
        a->length, CUM_ONE_SCAN_GRAIN, 0,
        [&](std::int64_t b, std::int64_t e) -> std::int64_t {
            std::int64_t acc = 0;
            for (std::int64_t i = b; i < e; ++i) {
                if (is_valid(*a, i)) ++acc;
                o[i] = acc;
            }
            return acc;
        },
        [&](std::int64_t b, std::int64_t e, std::int64_t off) {
            for (std::int64_t i = b; i < e; ++i) o[i] += off;
        },
        [](std::int64_t x, std::int64_t y) { return x + y; });
    return out;
}

dftu_series* dftu_series_diff(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_diff(flat_a));

    using namespace dftracer::utils::dataframe;
    // A temporal column differs by a Duration: a Timestamp, Duration, Time32
    // or Time64 of its own unit, a Date32 in seconds (a day is 86400 of them)
    // and a Date64 in milliseconds, as pandas gives.
    const bool ticks = is_temporal_type(a->type);
    if (a->type == TypeId::Float16 && a->encoding == Encoding::Flat)
        return half_lag(*a, diff_half_one);
    if (!lag_operand(*a, ticks)) return nullptr;
    const TypeId phys = physical_type(a->type);
    // A difference is the column's difference type (diff_type): Float32 for
    // int8 and int16, Float64 for every other integer and a float its own
    // width. It never wraps: it is exact in 128 bits and rounded once.
    const bool wide = !ticks && !is_float_id(a->type);
    dftu_series* out;
    std::int64_t scale = 1;
    if (ticks) {
        // A date or a time stores 4 bytes and its Duration takes 8.
        out = new_flat_like(*a, TypeId::Duration,
                            buffer_bytes(TypeId::Int64, a->length));
        const TimeUnit unit = date_diff_unit(a->type, a->time_unit());
        out->set_time_unit(unit);
        scale = tick_nanos(a->type, a->time_unit()) / nanos_per_unit(unit);
    } else if (wide) {
        const TypeId to = diff_type(a->type);
        out = new_flat_like(*a, to, buffer_bytes(to, a->length));
    } else {
        out = alloc_like(a, false);
    }
    auto vbuf = new_bitmap(a->length);
    if (!a->validity.block()) {
        // Dense column: fill validity in bulk and let the branch-free data-only
        // diff auto-vectorize. null_count is exactly 1 (row 0).
        fill_valid_except_first(writable(vbuf), a->length);
        if (ticks) {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_ticks_data_one, *a,
                                            writable(out->data), scale)
        } else if (wide) {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_wide_data_one, *a,
                                            writable(out->data))
        } else {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_data_one, *a,
                                            writable(out->data))
        }
        out->validity = std::move(vbuf);
        out->null_count = a->length > 0 ? 1 : 0;
    } else {
        if (ticks) {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_ticks_one, *a,
                                            writable(out->data), writable(vbuf),
                                            scale)
        } else if (wide) {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_wide_one, *a,
                                            writable(out->data), writable(vbuf))
        } else {
            DFTRACER_UTILS_NUMERIC_DISPATCH(phys, diff_one, *a,
                                            writable(out->data), writable(vbuf))
        }
        attach_bitmap(out, std::move(vbuf));
    }
    return out;
}

dftu_series* dftu_series_pct_change(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_pct_change(flat_a));

    using namespace dftracer::utils::dataframe;
    // A Duration changes by the ratio of its ticks, as pandas gives; its
    // physical Int64 is a numeric dispatch type.
    const bool ticks = a->type == TypeId::Duration;
    if (a->type == TypeId::Float16 && a->encoding == Encoding::Flat)
        return half_lag(*a, pctchange_half_one);
    if (!lag_operand(*a, ticks)) return nullptr;
    const TypeId phys = physical_type(a->type);
    const TypeId to =
        a->type == TypeId::Float32 ? TypeId::Float32 : TypeId::Float64;
    auto* out = new dftu_series();
    out->type = to;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->null_count = 0;
    out->data = new_buffer(buffer_bytes(to, a->length));
    auto vbuf = new_bitmap(a->length);
    void* o = writable(out->data);
    if (!a->validity.block()) {
        // Dense column: bulk validity + branch-free data-only pct_change.
        // null_count is exactly 1 (row 0).
        fill_valid_except_first(writable(vbuf), a->length);
        DFTRACER_UTILS_NUMERIC_DISPATCH(phys, pctchange_data_one, *a, o)
        out->validity = std::move(vbuf);
        out->null_count = a->length > 0 ? 1 : 0;
    } else {
        DFTRACER_UTILS_NUMERIC_DISPATCH(phys, pctchange_one, *a, o,
                                        writable(vbuf))
        attach_bitmap(out, std::move(vbuf));
    }
    return out;
}

// A Float64 copy of a flat numeric column, null for any other column.
static dftu_series* widen_numeric_f64(const dftu_series* a) {
    using namespace dftracer::utils::dataframe;
    if (a->encoding != Encoding::Flat || !is_numeric(a->type) ||
        a->type == TypeId::Bool)
        return nullptr;
    return widen_to_f64(a);
}

// sqrt, exp and log widen to a Float64 buffer and run their kernel on it in
// place, so one body spells all three.
#define DFTRACER_UTILS_F64_KERNEL_ENTRY(entry, kernel)   \
    dftu_series* entry(const dftu_series* a) {           \
        DFTU_PER_CHUNK(a, entry);                        \
        DFTU_DICTIONARY_ELEMENTWISE(a, entry);           \
        DFTU_FLAT_OPERAND(a, flat_a, entry(flat_a));     \
                                                         \
        using namespace dftracer::utils::dataframe;      \
        dftu_series* out = widen_numeric_f64(a);         \
        if (!out) return nullptr;                        \
        HWY_DYNAMIC_DISPATCH(kernel)                     \
        (reinterpret_cast<double*>(writable(out->data)), \
         static_cast<std::size_t>(a->length));           \
        return out;                                      \
    }

DFTRACER_UTILS_F64_KERNEL_ENTRY(dftu_series_sqrt, SqrtKernel)

DFTRACER_UTILS_F64_KERNEL_ENTRY(dftu_series_exp, ExpKernel)

DFTRACER_UTILS_F64_KERNEL_ENTRY(dftu_series_log, LogKernel)
#undef DFTRACER_UTILS_F64_KERNEL_ENTRY

// log1p and expm1 stay precise for a tiny x, where log(1 + x) and exp(x) - 1
// lose every digit; libm gives them, one value at a time.
#define DFTRACER_UTILS_F64_SCALAR_ENTRY(entry, fn)                    \
    dftu_series* entry(const dftu_series* a) {                        \
        DFTU_PER_CHUNK(a, entry);                                     \
        DFTU_DICTIONARY_ELEMENTWISE(a, entry);                        \
        DFTU_FLAT_OPERAND(a, flat_a, entry(flat_a));                  \
                                                                      \
        using namespace dftracer::utils::dataframe;                   \
        dftu_series* out = widen_numeric_f64(a);                      \
        if (!out) return nullptr;                                     \
        double* p = reinterpret_cast<double*>(writable(out->data));   \
        for (std::int64_t i = 0; i < a->length; ++i) p[i] = fn(p[i]); \
        return out;                                                   \
    }

DFTRACER_UTILS_F64_SCALAR_ENTRY(dftu_series_log1p, std::log1p)

DFTRACER_UTILS_F64_SCALAR_ENTRY(dftu_series_expm1, std::expm1)
#undef DFTRACER_UTILS_F64_SCALAR_ENTRY

namespace {

// A float column of the same length and validity as `a`: Float32 for a Float32
// input, else Float64 (the values widened).
template <class F>
dftu_series* math_unary(const dftu_series* a, F f) {
    using namespace dftracer::utils::dataframe;
    if (a->encoding != Encoding::Flat || !is_numeric_dispatchable(a->type))
        return nullptr;
    if (a->type == TypeId::Float32) {
        auto* out = new dftu_series();
        out->type = TypeId::Float32;
        out->encoding = Encoding::Flat;
        out->length = a->length;
        out->null_count = a->null_count;
        out->validity = a->validity;
        out->data = new_buffer(buffer_bytes(TypeId::Float32, a->length));
        const auto* in = reinterpret_cast<const float*>(a->data.data());
        auto* o = reinterpret_cast<float*>(writable(out->data));
        for (std::int64_t i = 0; i < a->length; ++i) o[i] = f(in[i]);
        return out;
    }
    dftu_series* out = widen_to_f64(a);
    auto* p = reinterpret_cast<double*>(writable(out->data));
    for (std::int64_t i = 0; i < a->length; ++i) p[i] = f(p[i]);
    return out;
}

}  // namespace

// The libm unary ops differ only in the call they make on each value.
#define DFTRACER_UTILS_MATH_UNARY(entry, expr)             \
    dftu_series* entry(const dftu_series* a) {             \
        DFTU_PER_CHUNK(a, entry);                          \
        DFTU_DICTIONARY_ELEMENTWISE(a, entry);             \
        DFTU_FLAT_OPERAND(a, flat_a, entry(flat_a));       \
        return math_unary(a, [](auto x) { return expr; }); \
    }

// The ones whose body is `std::<fn>(x)`, the C name spelled as in the API.
#define DFTRACER_UTILS_MATH_STD(c_name, fn) \
    DFTRACER_UTILS_MATH_UNARY(dftu_series_##c_name, std::fn(x))

DFTRACER_UTILS_MATH_STD(sin, sin)
DFTRACER_UTILS_MATH_STD(cos, cos)
DFTRACER_UTILS_MATH_STD(tan, tan)
DFTRACER_UTILS_MATH_STD(arcsin, asin)
DFTRACER_UTILS_MATH_STD(arccos, acos)
DFTRACER_UTILS_MATH_STD(arctan, atan)
DFTRACER_UTILS_MATH_STD(sinh, sinh)
DFTRACER_UTILS_MATH_STD(cosh, cosh)
DFTRACER_UTILS_MATH_STD(tanh, tanh)
DFTRACER_UTILS_MATH_STD(arcsinh, asinh)
DFTRACER_UTILS_MATH_STD(arccosh, acosh)
DFTRACER_UTILS_MATH_STD(arctanh, atanh)
DFTRACER_UTILS_MATH_STD(cbrt, cbrt)
DFTRACER_UTILS_MATH_STD(log10, log10)
DFTRACER_UTILS_MATH_STD(erf, erf)
DFTRACER_UTILS_MATH_STD(erfc, erfc)
DFTRACER_UTILS_MATH_UNARY(dftu_series_cot,
                          static_cast<decltype(x)>(1) / std::tan(x))
#undef DFTRACER_UTILS_MATH_STD
#undef DFTRACER_UTILS_MATH_UNARY

namespace {

enum class BitCount {
    Ones,
    Zeros,
    LeadingOnes,
    LeadingZeros,
    TrailingOnes,
    TrailingZeros
};

// One run over an integer column of type T; the unsigned twin of T gives the
// width and the two's complement bits of a signed value.
template <class T>
void bit_count_run(BitCount k, const T* in, std::uint32_t* out,
                   std::int64_t n) {
    using U = std::make_unsigned_t<T>;
    constexpr auto WIDTH = static_cast<std::uint32_t>(sizeof(U) * 8);
    auto run = [&](auto f) {
        for (std::int64_t i = 0; i < n; ++i)
            out[i] = static_cast<std::uint32_t>(f(static_cast<U>(in[i])));
    };
    switch (k) {
        case BitCount::Ones:
            run([](U u) { return std::popcount(u); });
            break;
        case BitCount::Zeros:
            run([](U u) { return WIDTH - std::popcount(u); });
            break;
        case BitCount::LeadingOnes:
            run([](U u) { return std::countl_one(u); });
            break;
        case BitCount::LeadingZeros:
            run([](U u) { return std::countl_zero(u); });
            break;
        case BitCount::TrailingOnes:
            run([](U u) { return std::countr_one(u); });
            break;
        case BitCount::TrailingZeros:
            run([](U u) { return std::countr_zero(u); });
            break;
    }
}

// A Bool is one bit: a count is the bit or its complement, and a run of one
// bit is the same count.
void bit_count_bool(BitCount k, const std::uint8_t* bits, std::uint32_t* out,
                    std::int64_t n) {
    const bool want_set = k == BitCount::Ones || k == BitCount::LeadingOnes ||
                          k == BitCount::TrailingOnes;
    for (std::int64_t i = 0; i < n; ++i) {
        const bool bit = ((bits[i >> 3] >> (i & 7)) & 1) != 0;
        out[i] = bit == want_set ? 1 : 0;
    }
}

bool is_bit_count_type(dftracer::utils::dataframe::TypeId t) {
    using dftracer::utils::dataframe::TypeId;
    return t == TypeId::Bool ||
           (dftracer::utils::dataframe::is_numeric_dispatchable(t) &&
            t != TypeId::Float32 && t != TypeId::Float64);
}

dftu_series* bit_count_series(const dftu_series* a, BitCount k) {
    using namespace dftracer::utils::dataframe;
    if (a->encoding != Encoding::Flat || !is_bit_count_type(a->type))
        return nullptr;
    auto* out = new dftu_series();
    out->type = TypeId::Uint32;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->null_count = a->null_count;
    out->validity = a->validity;
    out->data = new_buffer(buffer_bytes(TypeId::Uint32, a->length));
    auto* o = reinterpret_cast<std::uint32_t*>(writable(out->data));
    const void* in = a->data.data();
    switch (a->type) {
        case TypeId::Bool:
            bit_count_bool(k, static_cast<const std::uint8_t*>(in), o,
                           a->length);
            break;
        case TypeId::Int8:
            bit_count_run(k, static_cast<const std::int8_t*>(in), o, a->length);
            break;
        case TypeId::Int16:
            bit_count_run(k, static_cast<const std::int16_t*>(in), o,
                          a->length);
            break;
        case TypeId::Int32:
            bit_count_run(k, static_cast<const std::int32_t*>(in), o,
                          a->length);
            break;
        case TypeId::Int64:
            bit_count_run(k, static_cast<const std::int64_t*>(in), o,
                          a->length);
            break;
        case TypeId::Uint8:
            bit_count_run(k, static_cast<const std::uint8_t*>(in), o,
                          a->length);
            break;
        case TypeId::Uint16:
            bit_count_run(k, static_cast<const std::uint16_t*>(in), o,
                          a->length);
            break;
        case TypeId::Uint32:
            bit_count_run(k, static_cast<const std::uint32_t*>(in), o,
                          a->length);
            break;
        case TypeId::Uint64:
            bit_count_run(k, static_cast<const std::uint64_t*>(in), o,
                          a->length);
            break;
        default:
            break;
    }
    return out;
}

}  // namespace

dftu_series* dftu_series_bitwise_count_ones(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_count_ones(flat_a));
    return bit_count_series(a, BitCount::Ones);
}

dftu_series* dftu_series_bitwise_count_zeros(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_count_zeros(flat_a));
    return bit_count_series(a, BitCount::Zeros);
}

dftu_series* dftu_series_bitwise_leading_ones(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_leading_ones(flat_a));
    return bit_count_series(a, BitCount::LeadingOnes);
}

dftu_series* dftu_series_bitwise_leading_zeros(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_leading_zeros(flat_a));
    return bit_count_series(a, BitCount::LeadingZeros);
}

dftu_series* dftu_series_bitwise_trailing_ones(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_trailing_ones(flat_a));
    return bit_count_series(a, BitCount::TrailingOnes);
}

dftu_series* dftu_series_bitwise_trailing_zeros(const dftu_series* a) {
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_bitwise_trailing_zeros(flat_a));
    return bit_count_series(a, BitCount::TrailingZeros);
}

#endif  // HWY_ONCE
