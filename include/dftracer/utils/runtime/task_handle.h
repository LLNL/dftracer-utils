// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_TASK_HANDLE_H
#define DFTRACER_UTILS_RUNTIME_TASK_HANDLE_H

#include <dftracer/utils/common/typedefs.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/future.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <chrono>
#include <future>
#include <type_traits>
#include <utility>

namespace dftracer::utils {

namespace detail {
/// Fulfills `promise` with `result` and marks the stored copy read, so a
/// handle nobody reads does not abort on its unread error. `future` is the
/// shared future of `promise`.
inline void fulfill(dstd::Promise<dstd::Result<void>>& promise,
                    const dstd::SharedFuture<dstd::Result<void>>& future,
                    dstd::Result<void> result) {
    promise.set_value(std::move(result));
    future.get().discard();
}

inline dstd::Error refused_error() {
    return {dstd::Condition::Cancelled, "Runtime is shut down"};
}

/// The promise of a submitted task, in the frame of that task. A shutdown can
/// destroy the frame before it runs, and then the waiters get `Cancelled`.
template <typename Outcome>
struct TaskPromise {
    dstd::SharedPtr<dstd::Promise<Outcome>> promise;
    dstd::SharedFuture<Outcome> future;

    TaskPromise(dstd::SharedPtr<dstd::Promise<Outcome>> p,
                dstd::SharedFuture<Outcome> f)
        : promise(std::move(p)), future(std::move(f)) {}
    TaskPromise(TaskPromise&&) noexcept = default;
    TaskPromise& operator=(TaskPromise&&) = delete;
    ~TaskPromise() {
        if (!promise || future.wait_for(std::chrono::seconds(0)) ==
                            std::future_status::ready)
            return;
        if constexpr (std::is_same_v<Outcome, dstd::Result<void>>) {
            fulfill(*promise, future,
                    dstd::Unexpected<dstd::Error>(refused_error()));
        } else {
            auto refused = dstd::make_shared<typename Outcome::element_type>(
                dstd::Unexpected<dstd::Error>(refused_error()));
            refused->discard();
            promise->set_value(std::move(refused));
        }
    }
};

/// The value of `future`. A worker that waits here hands off its run slot, as
/// the task it waits for can need that slot.
template <typename T>
const T& await_future(const dstd::SharedFuture<T>& future) {
    if (future.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
        coro::BlockingRegion block;
        future.wait();
    }
    return future.get();
}
}  // namespace detail

/// Handle to a submitted void task. Non-blocking by default.
/// Call .wait() or .get() to block, or .done() to check. They give the error
/// of a task that was stopped (dstd::Condition::Cancelled) or that a shut down
/// runtime refused, or the error the task ended with.
struct TaskHandle {
    dstd::SharedFuture<dstd::Result<void>> future;
    common::TaskIndex id{-1};
    dstd::String name;

    dstd::Result<void> get() { return detail::await_future(future); }
    dstd::Result<void> wait() { return detail::await_future(future); }
    bool done() const {
        return future.wait_for(std::chrono::seconds(0)) ==
               std::future_status::ready;
    }
};

/// Typed handle that can return a value via .get(), as a
/// @ref coro::TaskResult.
/// .wait() does the same and discards the value.
///
/// The result is held via shared_ptr so get() can move it out even for a
/// move-only T (a shared_future's get() only yields a const ref). get() is
/// therefore single-use for a move-only T: a second get() sees a moved-from
/// value.
template <typename T>
struct TypedTaskHandle {
    dstd::SharedFuture<dstd::SharedPtr<coro::TaskResult<T>>> future;
    common::TaskIndex id{-1};
    dstd::String name;

    coro::TaskResult<T> get() {
        return std::move(*detail::await_future(future));
    }
    dstd::Result<void> wait() {
        const auto& result = *detail::await_future(future);
        if (!result) return dstd::Unexpected<dstd::Error>(result.error());
        return {};
    }
    bool done() const {
        return future.wait_for(std::chrono::seconds(0)) ==
               std::future_status::ready;
    }
};

}  // namespace dftracer::utils

#endif  // DFTRACER_UTILS_RUNTIME_TASK_HANDLE_H
