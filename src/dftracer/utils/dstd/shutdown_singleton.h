// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H
#define DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H

#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/memory/detail/manager.h>

namespace dftracer::utils::dstd {

template <class T, void (*Clear)(T&)>
void clear_singleton() noexcept {
    Clear(Singleton<T>::get());
}

/// The one T of the process. The first call registers `Clear(T&)` to run at
/// the cache-freeing stage of shutdown, where it takes any lock T needs.
template <class T, void (*Clear)(T&)>
T& singleton_cleared_at_shutdown() {
    T& held = Singleton<T>::get();
    add_shutdown_hook_once<ShutdownStage::FreeCaches,
                           &clear_singleton<T, Clear>>();
    return held;
}

template <class T>
void close_singleton() noexcept {
    Singleton<T>::get().clear();
}

/// The one T of the process, which holds open stores. The first call registers
/// its clear() to run at the store-closing stage of shutdown.
template <class T>
T& singleton_closed_at_shutdown() {
    add_shutdown_hook_once<ShutdownStage::CloseStores, &close_singleton<T>>();
    return Singleton<T>::get();
}

/// Makes the one T now and gives it renew_in_child() in each forked child. For
/// a constant of a source file, so that it runs at load and no fork meets a T
/// that is half made.
template <class T>
bool renew_singleton_in_child() {
    Singleton<T>::get();
    memory::detail::add_fork_hook(
        []() noexcept { Singleton<T>::get().renew_in_child(); });
    return true;
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H
