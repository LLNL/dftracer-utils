// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_QUANTILE_LERP_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_QUANTILE_LERP_H

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/optional.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

// The sort kernels' order-preserving key of a double. A NaN of either sign has
// the largest one.
// FloatFlip by Michael Herf, Radix Tricks (2001), MIT-style license,
// https://stereopsis.com/radix.html
inline std::uint64_t sortable_key(double f) {
    if (std::isnan(f)) return ~0ULL;
    std::uint64_t u = std::bit_cast<std::uint64_t>(f);
    return u ^ ((u >> 63) ? ~0ULL : 0x8000000000000000ULL);
}

// The double of a sortable_key().
inline double key_value(std::uint64_t key) {
    return std::bit_cast<double>(key ^
                                 ((key >> 63) ? 0x8000000000000000ULL : ~0ULL));
}

/// The linear quantile between the ranks `a` and `b` at `t` in [0, 1],
/// computed from the nearer end as numpy's `_lerp` is, so `[1, inf]` at 0.95
/// is `inf - inf`, NaN, and at 0 is `1 + inf * 0`, NaN, as numpy and pandas
/// give. A NaN `b` at a whole rank is the NaN cells ranked above every
/// number, and leaves `a`.
inline double quantile_lerp(double a, double b, double t) {
    if (t == 0.0 && b != b) return a;
    const double diff = b - a;
    return t >= 0.5 ? b - diff * (1.0 - t) : a + diff * t;
}

/// pandas' group quantile between the ranks `a` and `b` at `t` in [0, 1]:
/// `a` at a whole rank, `(a + b) / 2` for midpoint, else `a + (b - a) * t`.
inline double group_quantile_lerp(double a, double b, double t, bool midpoint) {
    if (t == 0.0) return a;
    return midpoint ? (a + b) / 2.0 : a + (b - a) * t;
}

/// -0.0 and 0.0 rank equal, so which one a rank gives depends on the order the
/// values arrived in; every quantile reports the zero as 0.0.
inline double positive_zero(double d) { return d == 0.0 ? 0.0 : d; }

inline double between_ranks(double a, double b, double frac,
                            Interpolation interp, QuantileForm form) {
    const bool midpoint = interp == Interpolation::Midpoint;
    if (form == QuantileForm::PandasGroup)
        return group_quantile_lerp(a, b, frac, midpoint);
    // Even at a whole rank, as numpy: [1, inf] at 0 is 1 + inf * 0.
    return quantile_lerp(a, b, midpoint ? (frac == 0.0 ? 0.0 : 0.5) : frac);
}

/// The nearest rank: pandas' group formula, as numpy, sends a half to the even
/// rank; the polars form rounds it up.
inline double nearest_rank(double pos, QuantileForm form) {
    return form == QuantileForm::PandasGroup ? std::nearbyint(pos)
                                             : std::round(pos);
}

/// The one rank a quantile reads under `interp`, by the rules the sorted path
/// applies (Nearest rounds the position); null for the two-rank forms.
inline dstd::Optional<std::size_t> single_rank(Interpolation interp, double pos,
                                               std::size_t lo, double frac,
                                               std::size_t n,
                                               QuantileForm form) {
    switch (interp) {
        case Interpolation::Nearest:
            return std::min(static_cast<std::size_t>(nearest_rank(pos, form)),
                            n - 1);
        case Interpolation::Lower:
            return lo;
        case Interpolation::Higher:
            return frac == 0.0 ? lo : std::min(lo + 1, n - 1);
        case Interpolation::Linear:
        case Interpolation::Midpoint:
            break;
    }
    return dstd::nullopt;
}

/// Where a quantile of `n` values sits: the rank below it, the weight toward
/// the next rank, and the one rank it reads (if any).
struct QuantileSlot {
    std::size_t lo;
    double frac;
    dstd::Optional<std::size_t> one;
};

inline QuantileSlot quantile_slot(std::size_t n, double q, Interpolation interp,
                                  QuantileForm form) {
    const double pos = std::clamp(q, 0.0, 1.0) * static_cast<double>(n - 1);
    const auto lo = static_cast<std::size_t>(pos);
    double frac = pos - static_cast<double>(lo);
    if (lo + 1 >= n) frac = 0.0;
    return {lo, frac, single_rank(interp, pos, lo, frac, n, form)};
}

/// The quantile at `slot` from the value `a` at the one rank it reads, or `a`
/// and `b` at `lo` and the rank above it (`lo` again when that is the last).
inline double slot_value(const QuantileSlot& slot, double a, double b,
                         Interpolation interp, QuantileForm form) {
    return slot.one ? a : between_ranks(a, b, slot.frac, interp, form);
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_QUANTILE_LERP_H
