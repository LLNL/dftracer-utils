// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SHUTDOWN_H
#define DFTRACER_UTILS_DSTD_SHUTDOWN_H

#include <atomic>
#include <cstdint>

namespace dftracer::utils::dstd {

/// The order the stages run in: CloseStores, StopRuntime, FreeCaches.
enum class ShutdownStage : std::uint8_t {
    CloseStores,
    StopRuntime,
    FreeCaches,
};

/// Runs `hook` in `stage` at shutdown. False once shutdown() has begun, and
/// then the hook never runs.
///
/// A hook is `noexcept`, so an exception in it ends the process.
///
/// Hooks of one stage run in reverse order of registration, so the hook added
/// last runs first. A hook that is in its stage already is not added again. A
/// hook must not make a runtime and must not keep memory
/// the memory exit check counts. Safe from any thread. A hook beyond the fixed
/// table of 24 per stage aborts the process.
bool add_shutdown_hook(ShutdownStage stage, void (*hook)() noexcept);

/// @ref add_shutdown_hook for a hook that each call of a function asks for:
/// only the first calls take the lock of the hook table. It has no static that
/// a fork can copy while it is half made.
template <ShutdownStage Stage, void (*Hook)() noexcept>
void add_shutdown_hook_once() {
    static std::atomic<bool> is_added{false};
    if (is_added.load(std::memory_order_acquire)) return;
    add_shutdown_hook(Stage, Hook);
    is_added.store(true, std::memory_order_release);
}

/// Makes a fork wait for the hook table, so no child gets it locked. Prepare
/// handlers run last registered first, so whoever adds a hook under a lock that
/// its own fork handler takes calls this before it registers that handler. The
/// heap's fork hooks go in first. A second call does nothing.
void install_shutdown_fork_hooks() noexcept;

/// Runs every hook once, and a second call does nothing.
///
/// The first add_shutdown_hook call registers this function at exit, so a
/// process that never calls it still runs it. The same call also registers it
/// as a memory exit hook, which the exit check runs before it reads the
/// counters, so the hooks run before the exit check whichever `atexit` order
/// the process ends with. A hook may block and may call this function again.
void shutdown();

/// Whether shutdown() has begun, here or before a fork. Takes no lock.
bool shutdown_started() noexcept;

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SHUTDOWN_H
