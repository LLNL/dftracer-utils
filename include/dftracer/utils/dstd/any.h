// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_ANY_H
#define DFTRACER_UTILS_DSTD_ANY_H

#include <dftracer/utils/dstd/detail/erased_storage.h>
#include <dftracer/utils/dstd/fatal.h>

#include <any>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <typeinfo>
#include <utility>

namespace dftracer::utils::dstd {

/**
 * @brief A std::any of 32 bytes with a 24-byte inline buffer.
 *
 * A nothrow move constructible value that fits the buffer stays inline. Any
 * other is placed by memory::detail::allocate. The value must be copy
 * constructible. A moved-from Any is empty. A failed any_cast of a
 * reference or value ends the process, and the pointer form returns null.
 */
class Any {
   public:
    static constexpr std::size_t BUFFER_SIZE = detail::ERASED_SIZE;

    Any() noexcept = default;

    template <class T, class = std::enable_if_t<
                           !std::is_same_v<std::decay_t<T>, Any> &&
                           std::is_copy_constructible_v<std::decay_t<T>>>>
    Any(T&& value) {
        emplace<std::decay_t<T>>(std::forward<T>(value));
    }

    Any(const Any& other) : ops_(other.ops_) {
        if (ops_ != nullptr) ops_->copy(buffer_, other.buffer_);
    }

    Any(Any&& other) noexcept { take(other); }

    Any& operator=(const Any& other) {
        if (this != &other) *this = Any(other);
        return *this;
    }

    Any& operator=(Any&& other) noexcept {
        if (this != &other) {
            reset();
            take(other);
        }
        return *this;
    }

    template <class T, class = std::enable_if_t<
                           !std::is_same_v<std::decay_t<T>, Any> &&
                           std::is_copy_constructible_v<std::decay_t<T>>>>
    Any& operator=(T&& value) {
        return *this = Any(std::forward<T>(value));
    }

    ~Any() { reset(); }

    /// Destroy the held value, then construct a T from @p args. When the
    /// constructor throws, the Any is empty.
    template <class T, class... Args>
    std::decay_t<T>& emplace(Args&&... args) {
        using U = std::decay_t<T>;
        static_assert(std::is_copy_constructible_v<U>,
                      "Any holds only copy constructible values");
        reset();
        U& value =
            detail::erased_emplace<U>(buffer_, std::forward<Args>(args)...);
        ops_ = &OPS<U>;
        return value;
    }

    void reset() noexcept {
        if (ops_ != nullptr) {
            ops_->destroy(buffer_);
            ops_ = nullptr;
        }
    }

    bool has_value() const noexcept { return ops_ != nullptr; }

    /// typeid of the held value, typeid(void) when empty.
    const std::type_info& type() const noexcept {
        return ops_ != nullptr ? ops_->type() : typeid(void);
    }

    void swap(Any& other) noexcept {
        Any tmp(std::move(other));
        other = std::move(*this);
        *this = std::move(tmp);
    }

    template <class T>
    friend const T* any_cast(const Any* any) noexcept;
    template <class T>
    friend T* any_cast(Any* any) noexcept;

   private:
    struct Ops {
        void (*copy)(void* dst, const void* src);
        /// Move the value from @p src to @p dst and end it in @p src.
        void (*relocate)(void* dst, void* src) noexcept;
        void (*destroy)(void* storage) noexcept;
        const std::type_info& (*type)() noexcept;
    };

    template <class T>
    static const std::type_info& type_of() noexcept {
        return typeid(T);
    }

    template <class T>
    static constexpr Ops OPS{
        [](void* dst, const void* src) {
            const T& from = detail::erased_target<T>(const_cast<void*>(src));
            detail::erased_emplace<T>(dst, from);
        },
        &detail::erased_relocate<T>, &detail::erased_destroy<T>, &type_of<T>};

    // A table copied into another shared library has another address, so
    // type() decides.
    template <class T>
    bool holds() const noexcept {
        if constexpr (!std::is_copy_constructible_v<T>) {
            return false;
        } else {
            if (ops_ == nullptr) return false;
            return ops_ == &OPS<T> || ops_->type() == typeid(T);
        }
    }

    template <class T>
    T* target() noexcept {
        return std::addressof(detail::erased_target<T>(buffer_));
    }

    void take(Any& other) noexcept {
        ops_ = other.ops_;
        if (ops_ != nullptr) ops_->relocate(buffer_, other.buffer_);
        other.ops_ = nullptr;
    }

    alignas(void*) unsigned char buffer_[BUFFER_SIZE];
    const Ops* ops_ = nullptr;
};

static_assert(sizeof(Any) == 32);

template <class T>
const T* any_cast(const Any* any) noexcept {
    static_assert(!std::is_reference_v<T>);
    using U = std::remove_cv_t<T>;
    if (any == nullptr || !any->holds<U>()) return nullptr;
    return const_cast<Any*>(any)->target<U>();
}

template <class T>
T* any_cast(Any* any) noexcept {
    static_assert(!std::is_reference_v<T>);
    using U = std::remove_cv_t<T>;
    if (any == nullptr || !any->holds<U>()) return nullptr;
    return any->target<U>();
}

template <class T>
T any_cast(const Any& any) {
    using U = std::remove_cvref_t<T>;
    static_assert(std::is_constructible_v<T, const U&>);
    const U* p = any_cast<U>(&any);
    if (p == nullptr) {
        fatal("any_cast: the Any is empty or holds another type");
    }
    return static_cast<T>(*p);
}

template <class T>
T any_cast(Any& any) {
    using U = std::remove_cvref_t<T>;
    static_assert(std::is_constructible_v<T, U&>);
    U* p = any_cast<U>(&any);
    if (p == nullptr) {
        fatal("any_cast: the Any is empty or holds another type");
    }
    return static_cast<T>(*p);
}

template <class T>
T any_cast(Any&& any) {
    using U = std::remove_cvref_t<T>;
    static_assert(std::is_constructible_v<T, U>);
    U* p = any_cast<U>(&any);
    if (p == nullptr) {
        fatal("any_cast: the Any is empty or holds another type");
    }
    return static_cast<T>(std::move(*p));
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_ANY_H
