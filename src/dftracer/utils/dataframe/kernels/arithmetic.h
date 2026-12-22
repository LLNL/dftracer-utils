// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_ARITHMETIC_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_ARITHMETIC_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/scalar.h>

#include <cstdint>

namespace dftracer::utils::dataframe {

/// Elementwise a + b / a - b / a * b over two columns of one length: numeric,
/// Bool, Decimal or temporal. The result is a FLAT column of numpy's result
/// type of the two (Bool + Bool is an or, Bool * Bool an and, Bool - Bool is
/// refused); an integer overflow wraps. Invalid (empty) when the types or the
/// lengths do not fit.
inline Series add(const Series& a, const Series& b) {
    return Series{dftu_series_add(a.handle(), b.handle())};
}
inline Series sub(const Series& a, const Series& b) {
    return Series{dftu_series_sub(a.handle(), b.handle())};
}
inline Series mul(const Series& a, const Series& b) {
    return Series{dftu_series_mul(a.handle(), b.handle())};
}

/// How many add, sub or mul calls have read two SELECTION columns through
/// their shared row list, with no copy of either first, since a test called
/// @ref count_row_list_runs. For tests; nothing is counted before that.
std::uint64_t row_list_runs() noexcept;
void count_row_list_runs() noexcept;

/// Elementwise a / b in the result type of @ref add. Floats divide with SIMD;
/// integers use a scalar loop where a zero divisor gives 0 and the minimum over
/// -1 wraps. Python's true division widens integers to Float64 first.
inline Series div(const Series& a, const Series& b) {
    return Series{dftu_series_div(a.handle(), b.handle())};
}

/// Elementwise arithmetic against a broadcast scalar: a + value / a - value /
/// a * value, with numpy's weak-scalar rule: an int keeps the column's type
/// (Int64 for Bool), a float keeps a float column and makes any other Float64.
/// Carries validity; the caller checks that an int fits the column.
template <class T>
inline Series add_scalar(const Series& a, T value) {
    return Series{dftu_series_add_scalar(a.handle(), to_scalar(value))};
}
template <class T>
inline Series sub_scalar(const Series& a, T value) {
    return Series{dftu_series_sub_scalar(a.handle(), to_scalar(value))};
}
template <class T>
inline Series mul_scalar(const Series& a, T value) {
    return Series{dftu_series_mul_scalar(a.handle(), to_scalar(value))};
}
template <class T>
inline Series div_scalar(const Series& a, T value) {
    return Series{dftu_series_div_scalar(a.handle(), to_scalar(value))};
}

/// Python-semantics floor division, remainder and power (kernels/
/// arithmetic_extra.cpp) in numpy's result type, Int8 for two Bool columns and
/// the weak-scalar rule of @ref add_scalar for a scalar; an integer result
/// wraps. A zero integer divisor and a negative integer exponent are null.
inline Series pow(const Series& a, const Series& b) {
    return Series{dftu_series_pow(a.handle(), b.handle())};
}
template <class T>
inline Series floordiv_scalar(const Series& a, T value, bool reverse = false) {
    return Series{
        dftu_series_floordiv_scalar(a.handle(), to_scalar(value), reverse)};
}
template <class T>
inline Series mod_scalar(const Series& a, T value, bool reverse = false) {
    return Series{
        dftu_series_mod_scalar(a.handle(), to_scalar(value), reverse)};
}
template <class T>
inline Series pow_scalar(const Series& a, T value, bool reverse = false) {
    return Series{
        dftu_series_pow_scalar(a.handle(), to_scalar(value), reverse)};
}

/// @ref Series::floordiv and @ref Series::mod, except that an integer result
/// by a zero divisor is 0, as numpy and pandas' nullable integer arrays give.
inline Series floordiv_or_zero(const Series& a, const Series& b) {
    return Series{dftu_series_floordiv_or_zero(a.handle(), b.handle())};
}
inline Series mod_or_zero(const Series& a, const Series& b) {
    return Series{dftu_series_mod_or_zero(a.handle(), b.handle())};
}
template <class T>
inline Series floordiv_or_zero_scalar(const Series& a, T value,
                                      bool reverse = false) {
    return Series{dftu_series_floordiv_or_zero_scalar(
        a.handle(), to_scalar(value), reverse)};
}
template <class T>
inline Series mod_or_zero_scalar(const Series& a, T value,
                                 bool reverse = false) {
    return Series{
        dftu_series_mod_or_zero_scalar(a.handle(), to_scalar(value), reverse)};
}

/// Nulls filled from the nearest present value before (ffill) or after
/// (bfill) them; a leading (trailing) run with none stays null.
Series ffill(const Series& v);
Series bfill(const Series& v);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_ARITHMETIC_H
