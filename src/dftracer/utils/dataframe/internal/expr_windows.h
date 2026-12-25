// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_EXPR_WINDOWS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_EXPR_WINDOWS_H

#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// Expressions compiled once, as @ref eval_many compiles them, and evaluated a
/// row window at a time, so a caller that consumes the rows in windows never
/// holds a full-length result. The inputs are shared, not copied, and must
/// keep their rows while this lives. @ref eval may run on many threads at
/// once. A UDF in the program sees the cancel of the thread that compiled it.
class ExprWindows {
   public:
    static dstd::Result<ExprWindows> compile(
        dstd::Span<const Expr> roots, dstd::Span<const Series* const> inputs);
    ExprWindows(ExprWindows&&) noexcept;
    ExprWindows& operator=(ExprWindows&&) noexcept;
    ~ExprWindows();

    /// The compiled type of each root, aligned to the roots. A kernel can
    /// promote it at run time (Float16 to Float32, a decimal to Float64), so it
    /// is not always the type of the column @ref eval returns.
    dstd::Span<const TypeId> types() const;

    /// One column per root, aligned to the roots, holding rows
    /// [offset, offset + len) of the inputs as rows [0, len).
    dstd::Result<dstd::Vector<Series>> eval(std::int64_t offset,
                                            std::int64_t len) const;

    /// @ref eval under the hard cap: before each op of the program runs, it
    /// admits a bound made from that op's operands and parameters, and a
    /// result that is not flat is admitted and made flat. An OutOfMemory
    /// error when it finds no room, also after a second try with no other
    /// window in flight; with `retry` false it comes back at once, for a caller
    /// that asks for fewer rows then. A UDF's output has no bound. With no hard
    /// cap, @ref eval.
    dstd::Result<dstd::Vector<Series>> eval_admitted(std::int64_t offset,
                                                     std::int64_t len,
                                                     bool retry = true) const;

   private:
    // One admitted try of eval_admitted.
    dstd::Result<dstd::Vector<Series>> eval_room(std::int64_t offset,
                                                 std::int64_t len) const;

    struct Impl;
    explicit ExprWindows(dstd::UniquePtr<Impl> impl) noexcept;
    dstd::UniquePtr<Impl> impl_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_EXPR_WINDOWS_H
