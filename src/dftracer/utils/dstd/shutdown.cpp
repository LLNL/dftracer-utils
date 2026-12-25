// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <pthread.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <mutex>

namespace dftracer::utils::dstd {

namespace {

constexpr std::size_t STAGE_COUNT = 3;
constexpr std::size_t HOOK_SLOTS = 24;

struct Table {
    std::mutex mutex;
    std::size_t count[STAGE_COUNT]{};
    void (*hooks[STAGE_COUNT][HOOK_SLOTS])() noexcept {};
    bool armed = false;
};

// Read with no lock, as a child handler of a fork reads it.
std::atomic<bool> g_ran{false};

Table& table() {
    static NoDestructor<Table> value;
    return *value;
}

void shutdown_noexcept() noexcept { shutdown(); }

// Only here is the lock taken in one function and let go in another.
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wthread-safety-analysis"
#endif
void lock_for_fork() noexcept { table().mutex.lock(); }
void unlock_after_fork() noexcept { table().mutex.unlock(); }
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

}  // namespace

void install_shutdown_fork_hooks() noexcept {
    [[maybe_unused]] static const bool installed = [] {
        memory::detail::install_fork_hooks();
        if (::pthread_atfork(lock_for_fork, unlock_after_fork,
                             unlock_after_fork) != 0) {
            fatal("shutdown: cannot register at fork");
        }
        return true;
    }();
}

namespace {

[[maybe_unused]] const bool FORK_HANDLER_REGISTERED =
    (install_shutdown_fork_hooks(), true);

}  // namespace

bool add_shutdown_hook(ShutdownStage stage, void (*hook)() noexcept) {
    Table& t = table();
    std::lock_guard<std::mutex> lock(t.mutex);
    if (shutdown_started()) return false;
    if (!t.armed) {
        // The memory exit check runs its hooks before it reads the counters and
        // only registers its own atexit handler at the first pool allocation,
        // which can come after this one. Registering here too runs the hooks
        // first whichever `atexit` order the process ends with.
        memory::detail::add_exit_hook(&shutdown_noexcept);
        if (std::atexit(&shutdown_noexcept) != 0) {
            fatal("shutdown: cannot register at exit");
        }
        t.armed = true;
    }
    const std::size_t index = static_cast<std::size_t>(stage);
    const auto* known = t.hooks[index];
    if (std::find(known, known + t.count[index], hook) !=
        known + t.count[index])
        return true;
    const std::size_t slot = t.count[index]++;
    if (slot >= HOOK_SLOTS) {
        fatal("shutdown: too many shutdown hooks");
    }
    t.hooks[index][slot] = hook;
    return true;
}

void shutdown() {
    Table& t = table();
    void (*hooks[STAGE_COUNT][HOOK_SLOTS])() noexcept {};
    std::size_t count[STAGE_COUNT]{};
    {
        std::lock_guard<std::mutex> lock(t.mutex);
        if (g_ran.exchange(true, std::memory_order_acq_rel)) return;
        for (std::size_t index = 0; index < STAGE_COUNT; ++index) {
            count[index] = std::min(t.count[index], HOOK_SLOTS);
            std::copy_n(t.hooks[index], count[index], hooks[index]);
        }
    }
    // Hooks run unlocked, so a hook that waits on a thread which registers
    // a hook cannot deadlock.
    for (std::size_t index = 0; index < STAGE_COUNT; ++index) {
        for (std::size_t slot = count[index]; slot > 0; --slot) {
            if (void (*hook)() noexcept = hooks[index][slot - 1]) hook();
        }
    }
}

bool shutdown_started() noexcept {
    return g_ran.load(std::memory_order_acquire);
}

}  // namespace dftracer::utils::dstd
