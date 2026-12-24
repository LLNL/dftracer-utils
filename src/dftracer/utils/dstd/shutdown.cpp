// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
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
    bool ran = false;
};

Table& table() {
    static NoDestructor<Table> value;
    return *value;
}

void shutdown_noexcept() noexcept { shutdown(); }

}  // namespace

void add_shutdown_hook(ShutdownStage stage, void (*hook)() noexcept) {
    Table& t = table();
    std::lock_guard<std::mutex> lock(t.mutex);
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
    const std::size_t slot = t.count[index]++;
    if (slot >= HOOK_SLOTS) {
        fatal("shutdown: too many shutdown hooks");
    }
    t.hooks[index][slot] = hook;
}

void shutdown() {
    Table& t = table();
    void (*hooks[STAGE_COUNT][HOOK_SLOTS])() noexcept {};
    std::size_t count[STAGE_COUNT]{};
    {
        std::lock_guard<std::mutex> lock(t.mutex);
        if (t.ran) return;
        t.ran = true;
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
    Table& t = table();
    std::lock_guard<std::mutex> lock(t.mutex);
    return t.ran;
}

}  // namespace dftracer::utils::dstd
