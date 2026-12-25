// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_COMPUTED_H
#define DFTRACER_UTILS_DATAFRAME_AGG_COMPUTED_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/expr_windows.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// Value columns of a group-by that are expressions: `values[i]` is null
/// exactly where `roots[i]` is valid, and the roots read `inputs`, which have
/// the keys' rows. The drivers that fold rows in windows evaluate the roots a
/// window at a time; the others evaluate them over all rows first.
struct AggComputed {
    dstd::Span<const Expr> roots;
    dstd::Span<const Series* const> inputs;
    /// The frame's rows, for a group-by with no key and no value column; -1
    /// takes them from the first input.
    std::int64_t rows = -1;
};

/// The roots of an @ref AggComputed, compiled once: `windows` gives them for a
/// row window and `slots[j]` is the value index its column j fills.
struct Computed {
    dstd::Optional<ExprWindows> windows;
    dstd::Vector<std::size_t> slots;
    std::int64_t rows = 0;
    bool any() const { return windows.has_value(); }
};

/// The roots of `c`, none for a null `c`.
dstd::Result<Computed> compile_computed(const AggComputed* c);

/// @ref group_agg over `values` some of which @p computed supplies. With no key
/// it stays in memory.
dstd::Result<DataFrame> group_agg_computed(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed& computed);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_COMPUTED_H
