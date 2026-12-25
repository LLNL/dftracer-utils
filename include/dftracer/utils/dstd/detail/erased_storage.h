// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DETAIL_ERASED_STORAGE_H
#define DFTRACER_UTILS_DSTD_DETAIL_ERASED_STORAGE_H

#include <dftracer/utils/memory/detail/heap.h>

#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd::detail {

inline constexpr std::size_t ERASED_SIZE = 3 * sizeof(void*);

/// Whether a T lives in the buffer. Any other sits in a heap block whose
/// address the buffer holds.
template <class T>
constexpr bool erased_inline() noexcept {
    return sizeof(T) <= ERASED_SIZE && alignof(T) <= alignof(void*) &&
           std::is_nothrow_move_constructible_v<T>;
}

inline void* erased_block(void* storage) noexcept {
    return *std::launder(static_cast<void**>(storage));
}

template <class T>
T& erased_target(void* storage) noexcept {
    if constexpr (erased_inline<T>()) {
        return *std::launder(static_cast<T*>(storage));
    } else {
        return *static_cast<T*>(erased_block(storage));
    }
}

template <class T, class... Args>
T& erased_emplace(void* storage, Args&&... args) {
    if constexpr (erased_inline<T>()) {
        return *::new (storage) T(std::forward<Args>(args)...);
    } else {
        void* raw = memory::detail::allocate(sizeof(T), alignof(T));
        T* value = ::new (raw) T(std::forward<Args>(args)...);
        ::new (storage) void*(raw);
        return *value;
    }
}

/// Moves the value from @p src to @p dst and ends it in @p src.
template <class T>
void erased_relocate(void* dst, void* src) noexcept {
    if constexpr (erased_inline<T>()) {
        T& from = erased_target<T>(src);
        ::new (dst) T(std::move(from));
        from.~T();
    } else {
        ::new (dst) void*(erased_block(src));
    }
}

template <class T>
void erased_destroy(void* storage) noexcept {
    T* value = std::addressof(erased_target<T>(storage));
    value->~T();
    if constexpr (!erased_inline<T>()) {
        memory::detail::deallocate(value, sizeof(T));
    }
}

}  // namespace dftracer::utils::dstd::detail

#endif  // DFTRACER_UTILS_DSTD_DETAIL_ERASED_STORAGE_H
