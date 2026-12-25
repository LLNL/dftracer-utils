// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_UDF_H
#define DFTRACER_UTILS_DATAFRAME_UDF_H

#include <dftracer/utils/dataframe/c_api_udf.h>
#include <dftracer/utils/dataframe/detail/function_handle.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/udf_adapter.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <concepts>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {

class Udf;

namespace detail {
template <>
void FunctionHandle<Udf>::unregister(dstd::StringView name);
}  // namespace detail

/// A registered scalar UDF, callable over expressions: `udf(col(0), col(1))`
/// is the @ref Expr that calls it. Move-only.
///
/// A handle from @ref make_udf owns the registration: destroying it removes
/// the name, so no new lookup finds it. A handle from @ref udf only looks the
/// name up and never removes it. Either way an expression, a plan or a copy
/// of the UDF that was taken before keeps the UDF callable, and so keeps the
/// plugin library that holds it loaded.
///
/// `name()` is the name the UDF is registered under, and `is_owning()` tells
/// whether destroying this handle removes that name.
class Udf : public detail::FunctionHandle<Udf> {
   public:
    using FunctionHandle::FunctionHandle;

    /// The call over `args`. Argument counts and types are checked when the
    /// expression compiles, with the UDF's own message.
    Expr operator()(dstd::Span<const Expr> args) const;

    template <class... A>
        requires(std::same_as<A, Expr> && ...)
    Expr operator()(const A&... args) const {
        dstd::Vector<Expr> list;
        (list.push_back(args), ...);
        return (*this)(list);
    }
};

/// Registers the UDF record `desc` like dftu_svc_ops::register_udf, for code in
/// this process, and also lists it in the op registry so dftu_op_find sees the
/// name. The result owns the registration. Fails, naming the problem, for a bad
/// descriptor or a name that a built-in function, another UDF or an op already
/// holds.
dstd::Result<Udf> make_udf(const dftu_udf_desc& desc, void* self = nullptr);

/// Registers `T` as a scalar UDF named `T::NAME` for this process, with the
/// same bind, exec, null and cancel rules as a plugin UDF: both build the
/// descriptor through one adapter. No library is loaded. The result owns the
/// registration, so the name leaves the registry when it is destroyed.
template <NamedUdfType T>
dstd::Result<Udf> make_udf() {
    const dftu_udf_desc desc =
        detail::udf_desc_of<T>(T::NAME, detail::options_of<UdfOptions, T>());
    return make_udf(desc, nullptr);
}

/// The UDF registered under `name`, from a plugin or @ref make_udf. Fails with
/// NotFound for an unknown name. The handle does not own the registration.
dstd::Result<Udf> udf(dstd::StringView name);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_UDF_H
