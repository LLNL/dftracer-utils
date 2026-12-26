// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/store/directory_key.h>
#include <dftracer/utils/trace/index/build/index_write_lock.h>
#include <dftracer/utils/trace/index/store/root_layout.h>

#include <mutex>
#include <new>

namespace dftracer::utils::trace::index::build {

namespace {

struct IndexLocks {
    std::mutex mutex;
    dstd::Optional<dstd::StringViewMap<dstd::UniquePtr<coro::AsyncMutex>>>
        by_path;

    /// The threads of the parent that hold or wait for a lock are not in the
    /// child, so each lock starts again as a free one in its place.
    void renew_in_child() noexcept {
        if (!mutex.try_lock()) {
            new (this) IndexLocks();
            return;
        }
        if (by_path)
            for (auto& [path, lock] : *by_path)
                if (lock) new (lock.get()) coro::AsyncMutex();
        mutex.unlock();
    }
};

void drop_index_locks(IndexLocks& dropped) {
    const std::lock_guard<std::mutex> lock(dropped.mutex);
    dropped.by_path.reset();
}

IndexLocks& locks() {
    return dstd::singleton_cleared_at_shutdown<IndexLocks, drop_index_locks>();
}

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_singleton_in_child<IndexLocks>();

}  // namespace

dstd::String index_write_key(dstd::PathView index_path) {
    return dstd::String(
        store::directory_key(trace::index::store_dir(index_path)).str());
}

coro::AsyncMutex& index_write_mutex(dstd::StringView key) {
    IndexLocks& held = locks();
    std::lock_guard<std::mutex> lk(held.mutex);
    if (!held.by_path) held.by_path.emplace();
    auto& slot = (*held.by_path)[key];
    if (!slot) slot = dstd::make_unique<coro::AsyncMutex>();
    return *slot;
}

}  // namespace dftracer::utils::trace::index::build
