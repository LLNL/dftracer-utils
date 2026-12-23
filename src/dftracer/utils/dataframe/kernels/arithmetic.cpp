// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/kernels/arithmetic.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>

// Highway runtime dispatch: foreach_target.h recompiles this TU once per ISA,
// then HWY_DYNAMIC_DISPATCH selects the best at load time.
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/arithmetic.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// clang-format off
#include <dftracer/utils/dataframe/internal/simd_loops-inl.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
// clang-format on

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

struct AddOp {
    template <class V>
    static HWY_INLINE V Vec(V a, V b) {
        return hwy::HWY_NAMESPACE::Add(a, b);
    }
    template <class T>
    static T Scalar(T a, T b) {
        return wrap_add(a, b);
    }
};
struct SubOp {
    template <class V>
    static HWY_INLINE V Vec(V a, V b) {
        return hwy::HWY_NAMESPACE::Sub(a, b);
    }
    template <class T>
    static T Scalar(T a, T b) {
        return wrap_sub(a, b);
    }
};
struct MulOp {
    template <class V>
    static HWY_INLINE V Vec(V a, V b) {
        return hwy::HWY_NAMESPACE::Mul(a, b);
    }
    template <class T>
    static T Scalar(T a, T b) {
        return wrap_mul(a, b);
    }
};
struct DivOp {
    template <class V>
    static HWY_INLINE V Vec(V a, V b) {
        return hwy::HWY_NAMESPACE::Div(a, b);
    }
    template <class T>
    static T Scalar(T a, T b) {
        return a / b;
    }
};

template <class Op>
struct Kernel {
    template <class T>
    static void Columns(const void* av, const void* bv, void* ov,
                        std::size_t n) {
        const T* a = static_cast<const T*>(av);
        const T* b = static_cast<const T*>(bv);
        T* out = static_cast<T*>(ov);
        const hwy::HWY_NAMESPACE::ScalableTag<T> d;
        std::size_t i = for_each_vector(d, n, [&](std::size_t k) HWY_ATTR {
            hwy::HWY_NAMESPACE::StoreU(
                Op::Vec(hwy::HWY_NAMESPACE::LoadU(d, a + k),
                        hwy::HWY_NAMESPACE::LoadU(d, b + k)),
                d, out + k);
        });
        for (; i < n; ++i) out[i] = Op::Scalar(a[i], b[i]);
    }

    // Broadcast a scalar across the column. The scalar is converted to the
    // column type T, so every numeric type is represented exactly (no double
    // round-trip).
    template <class T>
    static void Scalar(const void* av, dftu_scalar sc, void* ov,
                       std::size_t n) {
        const T* a = static_cast<const T*>(av);
        T* out = static_cast<T*>(ov);
        const T s = scalar_as<T>(sc);
        const hwy::HWY_NAMESPACE::ScalableTag<T> d;
        std::size_t i = for_each_vector(d, n, [&](std::size_t k) HWY_ATTR {
            hwy::HWY_NAMESPACE::StoreU(
                Op::Vec(hwy::HWY_NAMESPACE::LoadU(d, a + k),
                        hwy::HWY_NAMESPACE::Set(d, s)),
                d, out + k);
        });
        for (; i < n; ++i) out[i] = Op::Scalar(a[i], s);
    }
};

// `a / b` for a non-zero `b`; the type's minimum over -1 wraps to itself as
// numpy's does, where C++ leaves it undefined.
template <class T>
T int_div(T a, T b) {
    if constexpr (std::is_signed_v<T>) {
        if (b == T{-1}) return wrap_neg(a);
    }
    return static_cast<T>(a / b);
}

// Division: floats use the SIMD hwy::HWY_NAMESPACE::Div; integers have no SIMD
// divide, so a scalar loop with a divide-by-zero guard (result 0). The DSL
// promotes to double before dividing, so the integer path is a defensive
// fallback.
template <class T>
void DivImpl(const void* av, const void* bv, void* ov, std::size_t n) {
    if constexpr (std::is_floating_point_v<T>) {
        Kernel<DivOp>::template Columns<T>(av, bv, ov, n);
    } else {
        const T* a = static_cast<const T*>(av);
        const T* b = static_cast<const T*>(bv);
        T* out = static_cast<T*>(ov);
        for (std::size_t i = 0; i < n; ++i)
            out[i] = b[i] == 0 ? T{0} : int_div(a[i], b[i]);
    }
}

// Broadcast division: floats SIMD, integers scalar with a zero guard.
template <class T>
void DivSImpl(const void* av, dftu_scalar sc, void* ov, std::size_t n) {
    if constexpr (std::is_floating_point_v<T>) {
        Kernel<DivOp>::template Scalar<T>(av, sc, ov, n);
    } else {
        const T* a = static_cast<const T*>(av);
        T* out = static_cast<T*>(ov);
        const T s = scalar_as<T>(sc);
        for (std::size_t i = 0; i < n; ++i)
            out[i] = s == 0 ? T{0} : int_div(a[i], s);
    }
}

template <class Op>
void DispatchColumns(std::int32_t type, const void* a, const void* b, void* out,
                     std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type),
                                    Kernel<Op>::template Columns, a, b, out, n)
}
// clang-format off
template <class Op>
void DispatchScalar(std::int32_t type, const void* a, dftu_scalar s, void* out,
                    std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type),
                                    Kernel<Op>::template Scalar, a, s, out, n)
}

#define DFTRACER_UTILS_ARITH_KERNELS(Name, Op)                               \
    void Name##Kernel(std::int32_t type, const void* a, const void* b,       \
                      void* out, std::size_t n) {                            \
        DispatchColumns<Op>(type, a, b, out, n);                             \
    }                                                                        \
    void Name##ScalarKernel(std::int32_t type, const void* a, dftu_scalar s, \
                            void* out, std::size_t n) {                      \
        DispatchScalar<Op>(type, a, s, out, n);                              \
    }

DFTRACER_UTILS_ARITH_KERNELS(Add, AddOp)
DFTRACER_UTILS_ARITH_KERNELS(Sub, SubOp)
DFTRACER_UTILS_ARITH_KERNELS(Mul, MulOp)

#undef DFTRACER_UTILS_ARITH_KERNELS

void DivKernel(std::int32_t type, const void* a, const void* b, void* out,
               std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), DivImpl, a, b,
                                    out, n)
}
// clang-format on

void DivScalarKernel(std::int32_t type, const void* a, dftu_scalar s, void* out,
                     std::size_t n) {
    DFTRACER_UTILS_NUMERIC_DISPATCH(static_cast<TypeId>(type), DivSImpl, a, s,
                                    out, n)
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(AddKernel);
HWY_EXPORT(SubKernel);
HWY_EXPORT(MulKernel);
HWY_EXPORT(AddScalarKernel);
HWY_EXPORT(SubScalarKernel);
HWY_EXPORT(MulScalarKernel);
HWY_EXPORT(DivKernel);
HWY_EXPORT(DivScalarKernel);

namespace {

using BinOp = TemporalOp;

bool is_numeric(TypeId t) { return is_arithmetic_type(t); }
bool is_decimal_type(TypeId t) {
    return t == TypeId::Decimal128 || t == TypeId::Decimal256;
}

// `col` as a new column of `to`, or null when it is already that type.
dftu_series* cast_or_null(const dftu_series* col, TypeId to, bool& failed) {
    failed = false;
    if (col->type == to) return nullptr;
    dftu_series* out = dftu_series_cast(col, static_cast<dftu_dtype>(to));
    failed = out == nullptr;
    return out;
}

// `out` as `result` when the kernel computed it in another type (Float32 for
// Float16, Uint8 for Bool); frees `out` and returns the cast.
dftu_series* narrow_to(dftu_series* out, TypeId result) {
    if (!out || out->type == result) return out;
    dftu_series* narrowed =
        dftu_series_cast(out, static_cast<dftu_dtype>(result));
    dftu_series_free(out);
    return narrowed;
}

// The rows one pool task takes. An elementwise op is bound by memory, so
// smaller tasks only add scheduling cost.
constexpr std::int64_t ROW_GRAIN = std::int64_t{1} << 20;
// An integer operand is converted to Float64 this many rows at a time inside
// the output, so the op reads it back from L1 instead of a second column.
constexpr std::size_t CONVERT_BLOCK = 4096;

const char* row_at(const void* p, std::size_t width, std::size_t row) {
    return static_cast<const char*>(p) + width * row;
}
char* row_at(void* p, std::size_t width, std::size_t row) {
    return static_cast<char*>(p) + width * row;
}

// Calls the dispatched kernel of `op`: Kernel for two columns, ScalarKernel
// for a column and a scalar.
#define DFTRACER_UTILS_ARITH_DISPATCH(op, Suffix, ...)      \
    switch (op) {                                           \
        case BinOp::Add:                                    \
            HWY_DYNAMIC_DISPATCH(Add##Suffix)(__VA_ARGS__); \
            break;                                          \
        case BinOp::Sub:                                    \
            HWY_DYNAMIC_DISPATCH(Sub##Suffix)(__VA_ARGS__); \
            break;                                          \
        case BinOp::Mul:                                    \
            HWY_DYNAMIC_DISPATCH(Mul##Suffix)(__VA_ARGS__); \
            break;                                          \
        case BinOp::Div:                                    \
            HWY_DYNAMIC_DISPATCH(Div##Suffix)(__VA_ARGS__); \
            break;                                          \
    }

void column_kernel(BinOp op, std::int32_t t, const void* a, const void* b,
                   void* out, std::size_t n) {
    DFTRACER_UTILS_ARITH_DISPATCH(op, Kernel, t, a, b, out, n)
}

void scalar_kernel(BinOp op, std::int32_t t, const void* a, dftu_scalar s,
                   void* out, std::size_t n) {
    DFTRACER_UTILS_ARITH_DISPATCH(op, ScalarKernel, t, a, s, out, n)
}

#undef DFTRACER_UTILS_ARITH_DISPATCH

// The rows of an elementwise op of type t, on the pool when they are many.
// `kernel(tid, w, lo, count)` runs the op on rows [lo, lo + count).
template <class Kernel>
void run_rows(TypeId t, std::size_t n, Kernel kernel) {
    const std::size_t w = byte_width(t).value_or(0);
    const auto tid = static_cast<std::int32_t>(t);
    parallel_for(static_cast<std::int64_t>(n), ROW_GRAIN,
                 [&](std::int64_t beg, std::int64_t end) {
                     kernel(tid, w, static_cast<std::size_t>(beg),
                            static_cast<std::size_t>(end - beg));
                 });
}

void run_columns(BinOp op, TypeId t, const void* a, const void* b, void* out,
                 std::size_t n) {
    run_rows(t, n,
             [&](std::int32_t tid, std::size_t w, std::size_t lo,
                 std::size_t count) {
                 column_kernel(op, tid, row_at(a, w, lo), row_at(b, w, lo),
                               row_at(out, w, lo), count);
             });
}

void run_scalar(BinOp op, TypeId t, const void* a, dftu_scalar s, void* out,
                std::size_t n) {
    run_rows(t, n,
             [&](std::int32_t tid, std::size_t w, std::size_t lo,
                 std::size_t count) {
                 scalar_kernel(op, tid, row_at(a, w, lo), s, row_at(out, w, lo),
                               count);
             });
}

// An Int64 or Int32 operand that the op must see as Float64.
bool converts_in_place(TypeId from, TypeId to) {
    return to == TypeId::Float64 &&
           (from == TypeId::Int64 || from == TypeId::Int32);
}

// Float64 rows of op(convert(ints), s), or with a Float64 column `other` on
// the side `ints_left` says. Each block of ints is converted into the output
// and the op runs on it in place, the same values as a cast column gives.
void run_converted(BinOp op, TypeId from, const void* ints, const void* other,
                   bool ints_left, const dftu_scalar* s, void* out,
                   std::size_t n) {
    const std::size_t wi = byte_width(from).value_or(0);
    const auto f64 = static_cast<std::int32_t>(TypeId::Float64);
    parallel_for(
        static_cast<std::int64_t>(n), ROW_GRAIN,
        [&](std::int64_t beg, std::int64_t end) {
            for (auto k = static_cast<std::size_t>(beg);
                 k < static_cast<std::size_t>(end); k += CONVERT_BLOCK) {
                const std::size_t m =
                    std::min(CONVERT_BLOCK, static_cast<std::size_t>(end) - k);
                char* o = row_at(out, sizeof(double), k);
                cast_simd(static_cast<std::int32_t>(from), f64,
                          row_at(ints, wi, k), o, m);
                if (s != nullptr) {
                    scalar_kernel(op, f64, o, *s, o, m);
                } else {
                    const char* b = row_at(other, sizeof(double), k);
                    column_kernel(op, f64, ints_left ? o : b, ints_left ? b : o,
                                  o, m);
                }
            }
        });
}

// See temporal_scalarop_result (temporal_arith.h) for the rule.
dftu_series* temporal_scalar_op(const dftu_series* a, dftu_scalar s, BinOp op) {
    // The int64 tick kernels would truncate a float factor.
    auto res = s.kind == DFTU_SCALAR_TAG_F64
                   ? dstd::nullopt
                   : temporal_scalarop_result(a->type, a->time_unit(), op);
    if (!res) {
        DFTRACER_UTILS_LOG_ERROR(
            "arithmetic: scalar op not defined for temporal type '{}'",
            type_name(a->type));
        return nullptr;
    }
    auto* out = new_flat_like(*a, res->id,
                              static_cast<std::size_t>(a->length) *
                                  byte_width(TypeId::Int64).value_or(0));
    out->set_time_unit(res->unit);
    run_scalar(op, TypeId::Int64, a->data.data(), s, writable(out->data),
               static_cast<std::size_t>(a->length));
    return out;
}

// numpy's weak-scalar rule: an int keeps the column's type (Int64 for Bool),
// a float keeps a float column, else Float64. Float16 rounds the scalar to
// half, computes in Float32 and rounds back, as numpy's half loops do. A
// Decimal goes through Float64: a bare scalar has no scale of its own.
dftu_series* scalar_op(const dftu_series* a, dftu_scalar s, BinOp op) {
    if (a->encoding != Encoding::Flat) return nullptr;
    if (is_temporal_type(a->type)) return temporal_scalar_op(a, s, op);
    if (!is_numeric(a->type) && a->type != TypeId::Bool) return nullptr;

    // A Decimal column counts as Float64.
    const TypeId col = numpy_result_type(a->type, a->type);
    const TypeId result = s.kind == DFTU_SCALAR_TAG_F64
                              ? (is_float_id(col) ? col : TypeId::Float64)
                          : col == TypeId::Bool ? TypeId::Int64
                                                : col;
    const TypeId work = compute_type(result);
    if (result == TypeId::Float16) s = scalar_as_half(s);
    if (work == TypeId::Float64 && converts_in_place(a->type, work)) {
        const auto n = static_cast<std::size_t>(a->length);
        auto* out = new_flat_like(*a, work, n * sizeof(double));
        run_converted(op, a->type, a->data.data(), nullptr, true, &s,
                      writable(out->data), n);
        return out;
    }
    bool failed = false;
    dftu_series* casted = cast_or_null(a, work, failed);
    if (failed) return nullptr;
    const dftu_series* src = casted ? casted : a;

    auto* out = new_flat_like(*src, src->type,
                              static_cast<std::size_t>(src->length) *
                                  byte_width(src->type).value_or(0));
    run_scalar(op, src->type, src->data.data(), s, writable(out->data),
               static_cast<std::size_t>(src->length));
    if (casted) dftu_series_free(casted);
    return narrow_to(out, result);
}

// A Date32/Time32 column's Int32 ticks as Int64 in `unit`, checked for int64
// overflow. A date counts its own day (86400 s) or millisecond.
dstd::Optional<dstd::Vector<std::int64_t>> wide_ticks(const dftu_series& s,
                                                      TimeUnit unit) {
    const std::size_t n = static_cast<std::size_t>(s.length);
    const std::int64_t ratio =
        tick_nanos(s.type, s.time_unit()) / nanos_per_unit(unit);
    const auto* p = static_cast<const std::int32_t*>(
        static_cast<const void*>(s.data.data()));
    dstd::Vector<std::int64_t> out(n);
    for (std::size_t i = 0; i < n; ++i) {
        std::int64_t r = 0;
        if (dstd::bits::mul_overflow(static_cast<std::int64_t>(p[i]), ratio,
                                     &r))
            return dstd::nullopt;
        out[i] = r;
    }
    return out;
}

// The int64 ticks of a temporal column in `unit`, kept in `tmp` when they need
// a copy: a Date32/Time32 widens from Int32, the rest read their ticks and
// rescale up to `unit`.
const std::int64_t* ticks_in(const dftu_series& s, TimeUnit unit,
                             dstd::Vector<std::int64_t>& tmp) {
    const TimeUnit from = date_diff_unit(s.type, s.time_unit());
    if (s.type == TypeId::Date32 || s.type == TypeId::Time32) {
        auto wide = wide_ticks(s, unit);
        if (!wide) return nullptr;
        tmp = std::move(*wide);
        return tmp.data();
    }
    const auto* p = static_cast<const std::int64_t*>(
        static_cast<const void*>(s.data.data()));
    if (from == unit) return p;
    auto rescaled =
        rescale_ticks_up(p, static_cast<std::size_t>(s.length), from, unit);
    if (!rescaled) return nullptr;
    tmp = std::move(*rescaled);
    return tmp.data();
}

// See temporal_binop_result (temporal_arith.h) for the rule table.
dftu_series* temporal_binop(const dftu_series* a, const dftu_series* b,
                            BinOp op) {
    auto res =
        temporal_binop_result(a->type, a->time_unit(), a->timezone(), b->type,
                              b->time_unit(), b->timezone(), op);
    if (!res) {
        DFTRACER_UTILS_LOG_ERROR(
            "arithmetic: op not defined for temporal types '{}' and '{}'",
            type_name(a->type), type_name(b->type));
        return nullptr;
    }

    dstd::Vector<std::int64_t> tmp_a, tmp_b;
    const std::int64_t* pa = ticks_in(*a, res->unit, tmp_a);
    const std::int64_t* pb = ticks_in(*b, res->unit, tmp_b);
    if (!pa || !pb) {
        DFTRACER_UTILS_LOG_ERROR(
            "arithmetic: temporal rescale overflowed int64");
        return nullptr;
    }
    const std::size_t n = static_cast<std::size_t>(a->length);

    auto* out = new dftu_series();
    out->type = res->id;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->set_time_unit(res->unit);
    out->set_timezone(res->timezone);
    out->data = new_buffer(n * byte_width(TypeId::Int64).value_or(0));
    run_columns(op, TypeId::Int64, pa, pb, writable(out->data), n);
    and_validity(a, b, out);
    return out;
}

// See decimal_arith.h for the scale/precision rules.
dftu_series* decimal_binop_exact(const dftu_series* a, const dftu_series* b,
                                 BinOp op) {
    const bool is256 = a->type == TypeId::Decimal256;
    const std::int32_t max_prec =
        is256 ? DECIMAL256_MAX_PRECISION : DECIMAL128_MAX_PRECISION;

    std::int32_t result_scale = 0;
    std::int32_t result_precision = 0;
    switch (op) {
        case BinOp::Add:
        case BinOp::Sub:
            result_scale = std::max(a->decimal_scale(), b->decimal_scale());
            result_precision =
                std::min(max_prec,
                         std::max(a->decimal_precision() - a->decimal_scale(),
                                  b->decimal_precision() - b->decimal_scale()) +
                             result_scale + 1);
            break;
        case BinOp::Mul:
            result_scale = a->decimal_scale() + b->decimal_scale();
            result_precision = std::min(
                max_prec, a->decimal_precision() + b->decimal_precision() + 1);
            break;
        case BinOp::Div:
            result_scale = a->decimal_scale() + DECIMAL_DIVIDE_SCALE_INCREMENT;
            result_precision =
                std::min(max_prec, a->decimal_precision() + b->decimal_scale() +
                                       DECIMAL_DIVIDE_SCALE_INCREMENT);
            break;
    }
    if (result_scale > max_prec || result_precision <= 0) {
        DFTRACER_UTILS_LOG_ERROR(
            "arithmetic: decimal result scale exceeds declared precision");
        return nullptr;
    }

    auto* out = new dftu_series();
    out->type = a->type;
    out->encoding = Encoding::Flat;
    out->length = a->length;
    out->set_decimal(result_precision, result_scale);
    const std::size_t width = is256 ? 32 : 16;
    const std::int64_t n = a->length;
    out->data = new_buffer(static_cast<std::size_t>(n) * width);
    const auto* pa = static_cast<const std::uint8_t*>(a->data.data());
    const auto* pb = static_cast<const std::uint8_t*>(b->data.data());
    auto* po = static_cast<std::uint8_t*>(writable(out->data));

    bool ok = true;
    if (!is256) {
        for (std::int64_t i = 0; i < n && ok; ++i) {
            const I128 va = load_i128(pa + static_cast<std::size_t>(i) * 16);
            const I128 vb = load_i128(pb + static_cast<std::size_t>(i) * 16);
            dstd::Optional<I128> r;
            if (op == BinOp::Add || op == BinOp::Sub) {
                auto ra = rescale_up_i128(va, a->decimal_scale(), result_scale);
                auto rb = rescale_up_i128(vb, b->decimal_scale(), result_scale);
                if (ra && rb) {
                    const I128 rhs = op == BinOp::Add ? *rb : -*rb;
                    I128 sum = 0;
                    const bool overflow =
                        dstd::bits::add_overflow(*ra, rhs, &sum);
                    if (!overflow && i128_fits_precision(sum, result_precision))
                        r = sum;
                }
            } else if (op == BinOp::Mul) {
                r = mul_checked_i128(va, vb, result_precision);
            } else {
                r = muldiv_checked_i128(
                    va, b->decimal_scale() + DECIMAL_DIVIDE_SCALE_INCREMENT, vb,
                    result_precision);
            }
            if (!r) {
                ok = false;
                break;
            }
            store_i128(po + static_cast<std::size_t>(i) * 16, *r);
        }
    } else {
        // Decimal256 exact multiply/divide need a 512-bit intermediate this
        // pass does not build; decimal_binop_exact is only called for those
        // ops when is256 is false (see binop below), so only Add/Sub reach
        // here.
        for (std::int64_t i = 0; i < n && ok; ++i) {
            const Limbs256 va =
                load_limbs256(pa + static_cast<std::size_t>(i) * 32);
            const Limbs256 vb =
                load_limbs256(pb + static_cast<std::size_t>(i) * 32);
            auto ra = rescale_up_256(va, a->decimal_scale(), result_scale);
            auto rb = rescale_up_256(vb, b->decimal_scale(), result_scale);
            dstd::Optional<Limbs256> r;
            if (ra && rb)
                r = addsub_checked_256(*ra, *rb, op == BinOp::Sub,
                                       result_precision);
            if (!r) {
                ok = false;
                break;
            }
            store_limbs256(po + static_cast<std::size_t>(i) * 32, *r);
        }
    }

    if (!ok) {
        DFTRACER_UTILS_LOG_ERROR(
            "arithmetic: decimal op overflowed its declared precision");
        delete out;
        return nullptr;
    }
    and_validity(a, b, out);
    return out;
}

dftu_series* binop(const dftu_series* a, const dftu_series* b, BinOp op) {
    if (a->encoding != Encoding::Flat || b->encoding != Encoding::Flat)
        return nullptr;
    if (a->length != b->length) return nullptr;
    if (is_temporal_type(a->type) || is_temporal_type(b->type))
        return temporal_binop(a, b, op);

    if (is_decimal_type(a->type) && a->type == b->type) {
        // Decimal256 has no exact multiply/divide here (see
        // decimal_binop_exact); those combos fall through to the documented
        // lossy Float64 path below instead of refusing outright.
        const bool exact_supported = a->type == TypeId::Decimal128 ||
                                     op == BinOp::Add || op == BinOp::Sub;
        if (exact_supported) return decimal_binop_exact(a, b, op);
    }

    if ((!is_numeric(a->type) && a->type != TypeId::Bool) ||
        (!is_numeric(b->type) && b->type != TypeId::Bool))
        return nullptr;

    // numpy's result type; Bool + Bool and Bool * Bool are a logical or and
    // and (a sum or product of 0 and 1 cast back to Bool), Bool - Bool is
    // refused as numpy refuses it.
    TypeId result = numpy_result_type(a->type, b->type);
    TypeId work = compute_type(result);
    if (result == TypeId::Bool) {
        if (op == BinOp::Sub) {
            DFTRACER_UTILS_LOG_ERROR(
                "arithmetic: boolean subtract is not supported, use ^ or ~");
            return nullptr;
        }
        work = op == BinOp::Div ? TypeId::Float64 : TypeId::Uint8;
        if (op == BinOp::Div) result = TypeId::Float64;
    }

    const bool ints_left = b->type == work && converts_in_place(a->type, work);
    const bool ints_right = a->type == work && converts_in_place(b->type, work);
    if (result == work && (ints_left || ints_right)) {
        const auto n = static_cast<std::size_t>(a->length);
        auto* out = new dftu_series();
        out->type = work;
        out->encoding = Encoding::Flat;
        out->length = a->length;
        out->data = new_buffer(n * sizeof(double));
        const dftu_series* ints = ints_left ? a : b;
        const dftu_series* other = ints_left ? b : a;
        run_converted(op, ints->type, ints->data.data(), other->data.data(),
                      ints_left, nullptr, writable(out->data), n);
        and_validity(a, b, out);
        return out;
    }

    bool failed = false;
    dftu_series* casted_a = cast_or_null(a, work, failed);
    if (failed) return nullptr;
    dftu_series* casted_b = cast_or_null(b, work, failed);
    if (failed) {
        if (casted_a) dftu_series_free(casted_a);
        return nullptr;
    }
    const dftu_series* pa_src = casted_a ? casted_a : a;
    const dftu_series* pb_src = casted_b ? casted_b : b;

    auto* out = new dftu_series();
    out->type = work;
    out->encoding = Encoding::Flat;
    out->length = pa_src->length;
    out->data = new_buffer(static_cast<std::size_t>(pa_src->length) *
                           byte_width(work).value_or(0));
    run_columns(op, work, pa_src->data.data(), pb_src->data.data(),
                writable(out->data), static_cast<std::size_t>(pa_src->length));
    and_validity(a, b, out);
    if (casted_a) dftu_series_free(casted_a);
    if (casted_b) dftu_series_free(casted_b);
    return narrow_to(out, result);
}

}  // namespace

dftu_series* add_columns(const dftu_series* a, const dftu_series* b) {
    return binop(a, b, BinOp::Add);
}
dftu_series* sub_columns(const dftu_series* a, const dftu_series* b) {
    return binop(a, b, BinOp::Sub);
}
dftu_series* mul_columns(const dftu_series* a, const dftu_series* b) {
    return binop(a, b, BinOp::Mul);
}
dftu_series* div_columns(const dftu_series* a, const dftu_series* b) {
    return binop(a, b, BinOp::Div);
}
dftu_series* add_scalar_col(const dftu_series* a, dftu_scalar s) {
    return scalar_op(a, s, BinOp::Add);
}
dftu_series* sub_scalar_col(const dftu_series* a, dftu_scalar s) {
    return scalar_op(a, s, BinOp::Sub);
}
dftu_series* mul_scalar_col(const dftu_series* a, dftu_scalar s) {
    return scalar_op(a, s, BinOp::Mul);
}
dftu_series* div_scalar_col(const dftu_series* a, dftu_scalar s) {
    return scalar_op(a, s, BinOp::Div);
}

namespace {

// out[r] = x[idx[r]] op y[idx[r]] for the add, subtract and multiply of two
// columns of one type and `len` rows. Integers wrap, as the flat kernels do.
// False at an index outside the columns (a null row is negative), with `out`
// partly written.
template <class T>
bool gather_binop(const T* x, const T* y, std::int64_t len,
                  const std::int64_t* idx, std::int64_t n, TemporalOp op,
                  T* out) {
    std::atomic<bool> outside{false};
    auto run = [&](auto f) {
        parallel_for(n, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t r = b; r < e; ++r) {
                             const std::int64_t j = idx[r];
                             if (static_cast<std::uint64_t>(j) >=
                                 static_cast<std::uint64_t>(len)) {
                                 outside.store(true, std::memory_order_relaxed);
                                 return;
                             }
                             out[r] = f(x[j], y[j]);
                         }
                     });
    };
    switch (op) {
        case TemporalOp::Add:
            run([](T u, T v) { return wrap_add(u, v); });
            break;
        case TemporalOp::Sub:
            run([](T u, T v) { return wrap_sub(u, v); });
            break;
        case TemporalOp::Mul:
            run([](T u, T v) { return wrap_mul(u, v); });
            break;
        default:
            return false;
    }
    return !outside.load(std::memory_order_relaxed);
}

std::atomic<bool> COUNT_ROW_LIST{false};
std::atomic<std::uint64_t> ROW_LIST_RUNS{0};

// Two SELECTION columns over one row list of FLAT columns of one type with
// no nulls: the rows are read through the list once, with no copy of either
// column first. Null when the shape does not fit.
dftu_series* selection_binop(const dftu_series* a, const dftu_series* b,
                             TemporalOp op) {
    if (op != BinOp::Add && op != BinOp::Sub && op != BinOp::Mul)
        return nullptr;
    auto plain = [](const dftu_series* s) {
        return s->encoding == Encoding::Selection && !s->arrow_dictionary &&
               !s->validity.block() && s->child() &&
               s->child()->encoding == Encoding::Flat &&
               !s->child()->validity.block() && s->child()->data.block() &&
               (s->length == 0 || s->data.block()) &&
               s->data.size() >= static_cast<std::size_t>(s->length) * 8 &&
               s->child()->data.size() >=
                   static_cast<std::size_t>(s->child()->length) * 8 &&
               reinterpret_cast<std::uintptr_t>(s->data.data()) % 8 == 0 &&
               reinterpret_cast<std::uintptr_t>(s->child()->data.data()) % 8 ==
                   0;
    };
    if (!plain(a) || !plain(b) || a->length != b->length ||
        a->data.data() != b->data.data() || a->type != b->type ||
        a->child()->length != b->child()->length ||
        (a->type != TypeId::Int64 && a->type != TypeId::Float64))
        return nullptr;
    const std::int64_t n = a->length;
    const auto* idx = reinterpret_cast<const std::int64_t*>(a->data.data());
    auto* out = new dftu_series();
    out->type = a->type;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = new_buffer(static_cast<std::size_t>(n) * 8);
    const bool ok =
        a->type == TypeId::Int64
            ? gather_binop(reinterpret_cast<const std::int64_t*>(
                               a->child()->data.data()),
                           reinterpret_cast<const std::int64_t*>(
                               b->child()->data.data()),
                           a->child()->length, idx, n, op,
                           reinterpret_cast<std::int64_t*>(writable(out->data)))
            : gather_binop(
                  reinterpret_cast<const double*>(a->child()->data.data()),
                  reinterpret_cast<const double*>(b->child()->data.data()),
                  a->child()->length, idx, n, op,
                  reinterpret_cast<double*>(writable(out->data)));
    if (!ok) {
        dftu_series_free(out);
        return nullptr;
    }
    if (COUNT_ROW_LIST.load(std::memory_order_relaxed))
        ROW_LIST_RUNS.fetch_add(1, std::memory_order_relaxed);
    return out;
}

}  // namespace

std::uint64_t row_list_runs() noexcept {
    return ROW_LIST_RUNS.load(std::memory_order_relaxed);
}

void count_row_list_runs() noexcept {
    COUNT_ROW_LIST.store(true, std::memory_order_relaxed);
}

}  // namespace dftracer::utils::dataframe

#define DFTRACER_UTILS_ARITH_COLUMN_ENTRY(name, impl, op)                    \
    dftu_series* dftu_series_##name(const dftu_series* a,                    \
                                    const dftu_series* b) {                  \
        DFTU_PER_CHUNK_PAIR(a, b, dftu_series_##name(x_, y_));               \
        if (dftu_series* r_ = ::dftracer::utils::dataframe::selection_binop( \
                a, b, ::dftracer::utils::dataframe::TemporalOp::op))         \
            return r_;                                                       \
        DFTU_FLAT_OPERAND(a, flat_a, dftu_series_##name(flat_a, b));         \
        DFTU_FLAT_OPERAND(b, flat_b, dftu_series_##name(a, flat_b));         \
        return dftracer::utils::dataframe::impl(a, b);                       \
    }
#define DFTRACER_UTILS_ARITH_SCALAR_ENTRY(name, impl)                         \
    dftu_series* dftu_series_##name##_scalar(const dftu_series* a,            \
                                             dftu_scalar s) {                 \
        DFTU_PER_CHUNK(a, dftu_series_##name##_scalar, s);                    \
        DFTU_DICTIONARY_ELEMENTWISE(a, dftu_series_##name##_scalar, s);       \
        DFTU_FLAT_OPERAND(a, flat_a, dftu_series_##name##_scalar(flat_a, s)); \
        return dftracer::utils::dataframe::impl(a, s);                        \
    }

DFTRACER_UTILS_ARITH_COLUMN_ENTRY(add, add_columns, Add)
DFTRACER_UTILS_ARITH_COLUMN_ENTRY(sub, sub_columns, Sub)
DFTRACER_UTILS_ARITH_COLUMN_ENTRY(mul, mul_columns, Mul)
DFTRACER_UTILS_ARITH_COLUMN_ENTRY(div, div_columns, Div)
DFTRACER_UTILS_ARITH_SCALAR_ENTRY(add, add_scalar_col)
DFTRACER_UTILS_ARITH_SCALAR_ENTRY(sub, sub_scalar_col)
DFTRACER_UTILS_ARITH_SCALAR_ENTRY(mul, mul_scalar_col)
DFTRACER_UTILS_ARITH_SCALAR_ENTRY(div, div_scalar_col)

#undef DFTRACER_UTILS_ARITH_COLUMN_ENTRY
#undef DFTRACER_UTILS_ARITH_SCALAR_ENTRY

#endif  // HWY_ONCE
