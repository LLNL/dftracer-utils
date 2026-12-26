// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/cache/eviction_policies/eviction_policy_factory.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>

#include <atomic>
#include <mutex>
#include <new>

// Compile the eviction policies once for the member cache's key type. This is
// the only place the concrete LRU/CLOCK policies are instantiated, so they
// stay out of every header that uses the cache.
namespace dftracer::utils::dstd::cache {
template UniquePtr<EvictionPolicy<trace::reader::internal::MemberKey>>
    make_eviction_policy<trace::reader::internal::MemberKey>(EvictionKind);
}  // namespace dftracer::utils::dstd::cache

namespace dftracer::utils::trace::reader::internal {

namespace {

struct GlobalCache {
    std::mutex mutex;
    dstd::Optional<MemberDecodeCache> cache;
    std::atomic<MemberDecodeCache*> published{nullptr};
    void renew_in_child() noexcept {
        if (!dstd::is_idle_in_child(mutex) ||
            (cache && !cache->is_idle_in_child()))
            new (this) GlobalCache();
        else
            published.store(nullptr, std::memory_order_release);
    }
};

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_singleton_in_child<GlobalCache>();

void clear_global(GlobalCache& held) {
    std::lock_guard lock(held.mutex);
    held.published.store(nullptr, std::memory_order_release);
    held.cache.reset();
}

GlobalCache& global_cache() { return dstd::Singleton<GlobalCache>::get(); }

}  // namespace

MemberDecodeCache* global_member_decode_cache() noexcept {
    return global_cache().published.load(std::memory_order_acquire);
}

void configure_global_member_decode_cache(std::size_t capacity_bytes,
                                          dstd::cache::EvictionKind kind) {
    auto& global =
        dstd::singleton_cleared_at_shutdown<GlobalCache, clear_global>();
    std::lock_guard<std::mutex> lock(global.mutex);
    DFTRACER_UTILS_TABLE_PROBE("members");
    if (!global.published.load(std::memory_order_relaxed))
        global.cache.emplace(capacity_bytes, kind);
    global.published.store(&*global.cache, std::memory_order_release);
}

}  // namespace dftracer::utils::trace::reader::internal
