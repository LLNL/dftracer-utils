// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CORO_OWNER_WATCH_H
#define DFTRACER_UTILS_TESTS_CORO_OWNER_WATCH_H

#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/function.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <type_traits>
#include <utility>

namespace coro_test {

/// Finds an owner that goes while a task that borrows from it still runs. The
/// first borrower that calls hold() asks for a stop, then keeps its worker for
/// a while. When the owner goes in that time, the process ends with a message,
/// before the borrower reads freed memory.
class OwnerWatch {
   public:
    /// Lives in the frame that owns what the borrower reads, or in the one
    /// that awaits that frame.
    class Owner {
       public:
        explicit Owner(OwnerWatch& watch) : watch_(&watch) {}
        Owner(const Owner&) = delete;
        Owner& operator=(const Owner&) = delete;
        ~Owner() { watch_->owner_gone(); }

       private:
        OwnerWatch* watch_;
    };

    OwnerWatch() : stop_([this] { source_.request_stop(); }) {}

    /// Stops in another way than the token of run().
    void stop_with(dftracer::utils::dstd::Function<void()> stop) {
        stop_ = std::move(stop);
    }

    void hold() {
        constexpr auto LIMIT = std::chrono::milliseconds(500);
        // Each borrower asks, so none that starts later runs before the stop.
        stop_();
        if (held_.exchange(true)) return;
        const auto end = dftracer::utils::dstd::steady_now() + LIMIT;
        while (dftracer::utils::dstd::steady_now() < end) {
            if (gone_.load())
                dftracer::utils::dstd::fatal(
                    "owner_watch: the owner is gone while a task borrows from "
                    "it");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    void owner_gone() { gone_.store(true); }

    /// Runs `task` under the token that hold() stops. True when it ended as
    /// stopped.
    template <typename T>
    dftracer::utils::coro::CoroTask<bool> run(
        dftracer::utils::coro::CoroTask<T> task) {
        auto linked = dftracer::utils::coro::with_stop_token(std::move(task),
                                                             source_.token());
        auto settled =
            co_await dftracer::utils::coro::settle(std::move(linked));
        if constexpr (!std::is_void_v<T>)
            dftracer::utils::dstd::discard_unread(settled.value);
        co_return settled.stopped;
    }

    bool held() const { return held_.load(); }
    bool gone() const { return gone_.load(); }

   private:
    dftracer::utils::coro::StopSource source_;
    dftracer::utils::dstd::Function<void()> stop_;
    std::atomic<bool> held_{false};
    std::atomic<bool> gone_{false};
};

}  // namespace coro_test

#endif  // DFTRACER_UTILS_TESTS_CORO_OWNER_WATCH_H
