// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <pthread.h>

#include <atomic>

namespace dftracer::utils::coro {
namespace {

void retire_process_timers() noexcept {
    dstd::Singleton<TimerService>::get().retire();
}

// Set once they are made, so a child of a fork before that makes its own.
std::atomic<TimerService*> g_made{nullptr};

// Allocates nothing: the heap's own child handlers can still have to run.
void renew_in_child() noexcept {
    if (TimerService* timers = g_made.load(std::memory_order_relaxed))
        timers->renew_after_fork();
}

// At load, so no fork meets a half-made registration.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED = [] {
    memory::detail::install_fork_hooks();
    if (::pthread_atfork(nullptr, nullptr, renew_in_child) != 0)
        dstd::fatal("coro: cannot register the fork handler");
    return true;
}();

// The hook goes in once, after the runtime stops and before the exit checks,
// so the timer thread is joined while its owners are gone. Once shutdown
// began the timers stay retired.
TimerService& hooked_process_timers() noexcept {
    static TimerService& timers = []() -> TimerService& {
        TimerService& made = dstd::Singleton<TimerService>::get();
        if (dstd::shutdown_started()) {
            made.retire();
        } else {
            dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                                    &retire_process_timers);
        }
        g_made.store(&made, std::memory_order_release);
        return made;
    }();
    return timers;
}

}  // namespace

dstd::Result<TimerService*> try_process_timers() noexcept {
    TimerService& timers = hooked_process_timers();
    if (auto started = timers.start(); !started)
        return dstd::Unexpected(started.error());
    return &timers;
}

TimerService& process_timers() {
    auto timers = try_process_timers();
    if (!timers)
        dstd::fatal("coro: cannot start the process timers",
                    timers.error().c_str());
    return **timers;
}

}  // namespace dftracer::utils::coro
