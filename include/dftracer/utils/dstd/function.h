// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FUNCTION_H
#define DFTRACER_UTILS_DSTD_FUNCTION_H

#include <dftracer/utils/dstd/detail/erased_storage.h>
#include <dftracer/utils/dstd/fatal.h>

#include <cstddef>
#include <functional>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd {

template <class Signature>
class Function;

/**
 * @brief A move-only std::function of 32 bytes with a 24-byte inline buffer.
 *
 * A nothrow move constructible callable that fits stays inline, else it is
 * placed by memory::detail::allocate. A moved-from Function is empty and
 * calling it ends the process. operator() calls the target as
 * non-const.
 */
template <class R, class... Args>
class Function<R(Args...)> {
   public:
    static constexpr std::size_t BUFFER_SIZE = detail::ERASED_SIZE;

    Function() noexcept = default;
    Function(std::nullptr_t) noexcept {}

    template <class F, class = std::enable_if_t<
                           !std::is_same_v<std::decay_t<F>, Function> &&
                           std::is_invocable_r_v<R, std::decay_t<F>&, Args...>>>
    Function(F&& f) {
        using T = std::decay_t<F>;
        using Given = std::remove_reference_t<F>;
        if constexpr (std::is_pointer_v<Given> ||
                      std::is_member_pointer_v<Given>) {
            if (f == nullptr) return;
        }
        detail::erased_emplace<T>(buffer_, std::forward<F>(f));
        ops_ = &OPS<T>;
    }

    Function(Function&& other) noexcept { take(other); }

    Function& operator=(Function&& other) noexcept {
        if (this != &other) {
            reset();
            take(other);
        }
        return *this;
    }

    Function& operator=(std::nullptr_t) noexcept {
        reset();
        return *this;
    }

    template <class F, class = std::enable_if_t<
                           !std::is_same_v<std::decay_t<F>, Function> &&
                           std::is_invocable_r_v<R, std::decay_t<F>&, Args...>>>
    Function& operator=(F&& f) {
        return *this = Function(std::forward<F>(f));
    }

    Function(const Function&) = delete;
    Function& operator=(const Function&) = delete;

    ~Function() { reset(); }

    R operator()(Args... args) const {
        return ops_->invoke(const_cast<unsigned char*>(buffer_),
                            std::forward<Args>(args)...);
    }

    explicit operator bool() const noexcept { return !ops_->empty; }

    void swap(Function& other) noexcept {
        Function tmp(std::move(other));
        other = std::move(*this);
        *this = std::move(tmp);
    }

    friend bool operator==(const Function& f, std::nullptr_t) noexcept {
        return !f;
    }

   private:
    struct Ops {
        R (*invoke)(void* storage, Args&&... args);
        /// Move the target from @p src to @p dst and end it in @p src.
        void (*relocate)(void* dst, void* src) noexcept;
        void (*destroy)(void* storage) noexcept;
        // A flag, not the address of the empty table: a table built in
        // another shared library has another address.
        bool empty;
    };

    template <class T>
    static R call(T& target, Args&&... args) {
        if constexpr (std::is_void_v<R>) {
            std::invoke(target, std::forward<Args>(args)...);
        } else {
            return std::invoke(target, std::forward<Args>(args)...);
        }
    }

    [[noreturn]] static R invoke_empty(void*, Args&&...) {
        fatal("Function: called while empty");
    }

    static constexpr Ops EMPTY_OPS{&invoke_empty, [](void*, void*) noexcept {},
                                   [](void*) noexcept {}, true};

    template <class T>
    static constexpr Ops OPS{[](void* s, Args&&... args) -> R {
                                 return call(detail::erased_target<T>(s),
                                             std::forward<Args>(args)...);
                             },
                             &detail::erased_relocate<T>,
                             &detail::erased_destroy<T>, false};

    void take(Function& other) noexcept {
        ops_ = other.ops_;
        ops_->relocate(buffer_, other.buffer_);
        other.ops_ = &EMPTY_OPS;
    }

    void reset() noexcept {
        ops_->destroy(buffer_);
        ops_ = &EMPTY_OPS;
    }

    alignas(void*) unsigned char buffer_[BUFFER_SIZE];
    const Ops* ops_ = &EMPTY_OPS;
};

static_assert(sizeof(Function<void()>) == 32);

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_FUNCTION_H
