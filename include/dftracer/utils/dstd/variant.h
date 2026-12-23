// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_VARIANT_H
#define DFTRACER_UTILS_DSTD_VARIANT_H

#include <variant>

namespace dftracer::utils::dstd {

/// One of several types, stored inline. It allocates nothing.
template <class... Ts>
using Variant = std::variant<Ts...>;

/// The empty alternative, for a Variant that may hold nothing.
using Monostate = std::monostate;

/// The T that `value` holds, or null.
template <class T, class... Ts>
constexpr T* get_if(Variant<Ts...>* value) noexcept {
    return std::get_if<T>(value);
}

template <class T, class... Ts>
constexpr const T* get_if(const Variant<Ts...>* value) noexcept {
    return std::get_if<T>(value);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_VARIANT_H
