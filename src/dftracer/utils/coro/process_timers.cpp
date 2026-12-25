// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/timer_service.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <pthread.h>

#include <atomic>
#include <mutex>

namespace dftracer::utils::coro {
namespace {

void retire_process_timers() noexcept {
    dstd::Singleton<TimerService>::get().retire();
}

// Set once they are made, so a child of a fork before that makes its own.
std::atomic<TimerService*> g_made{nullptr};

// Held by the first use while it makes them and by a fork, so no child meets
// them half made. Never held with a heap lock taken.
std::mutex g_first_use;

DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void lock_for_fork() noexcept {
    if (g_first_use.try_lock()) return;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    TimerService::at_probe(TimerService::Probe::ForkWaits);
#endif
    g_first_use.lock();
}
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void unlock_after_fork() noexcept {
    g_first_use.unlock();
}

// Allocates nothing: the heap's own child handlers can still have to run. A
// shutdown the fork met runs no hook in the child, so the timers retire here.
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void renew_in_child() noexcept {
    if (TimerService* timers = g_made.load(std::memory_order_relaxed)) {
        timers->renew_after_fork();
        if (dstd::shutdown_started()) timers->retire();
    }
    g_first_use.unlock();
}

// At load, so no fork meets a half-made registration.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED = [] {
    dstd::install_shutdown_fork_hooks();
    if (::pthread_atfork(lock_for_fork, unlock_after_fork, renew_in_child) != 0)
        dstd::fatal("coro: cannot register the fork handler");
    return true;
}();

// The hook goes in once, after the runtime stops and before the exit checks,
// so the timer thread is joined while its owners are gone. Once shutdown
// began the timers stay retired.
TimerService& hooked_process_timers() noexcept {
    if (TimerService* made = g_made.load(std::memory_order_acquire))
        return *made;
    std::lock_guard<std::mutex> lock(g_first_use);
    if (TimerService* made = g_made.load(std::memory_order_relaxed))
        return *made;
    TimerService& made = dstd::Singleton<TimerService>::get();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    TimerService::at_probe(TimerService::Probe::FirstUse);
#endif
    if (!dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                                 &retire_process_timers))
        made.retire();
    g_made.store(&made, std::memory_order_release);
    return made;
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
