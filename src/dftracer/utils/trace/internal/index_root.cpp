// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/internal/index_root.h>

#include <mutex>
#include <new>

namespace dftracer::utils::trace::internal {

namespace {

using RootMap = dstd::StringViewMap<dstd::SharedPtr<IndexRoot>>;

struct IndexRoots {
    std::mutex guard;
    dstd::Optional<RootMap> roots;
    dstd::Optional<RootMap> by_spelling;
    void renew_in_child() noexcept {
        if (!dstd::is_idle_in_child(guard)) {
            new (this) IndexRoots();
            return;
        }
        // Every user of the gate or current_mutex owns a reference.
        if (by_spelling)
            for (auto& entry : *by_spelling) entry.second.reset();
        if (roots)
            for (auto& entry : *roots)
                if (entry.second.use_count() > 1) entry.second.reset();
    }
};

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_singleton_in_child<IndexRoots>();

RootMap& held(dstd::Optional<RootMap>& slot) {
    if (!slot) slot.emplace();
    return *slot;
}

void clear_index_roots(IndexRoots& roots) {
    const std::lock_guard<std::mutex> lock(roots.guard);
    roots.roots.reset();
    roots.by_spelling.reset();
}

}  // namespace

dstd::SharedPtr<IndexRoot> index_root(dstd::PathView index_path) {
    IndexRoots& known =
        dstd::singleton_cleared_at_shutdown<IndexRoots, clear_index_roots>();
    {
        const std::lock_guard<std::mutex> lock(known.guard);
        DFTRACER_UTILS_TABLE_PROBE("roots");
        RootMap& spellings = held(known.by_spelling);
        const auto it = spellings.find(index_path.str());
        if (it != spellings.end() && it->second) return it->second;
    }
    const auto canonical = dstd::fs::weakly_canonical(index_path);
    const std::lock_guard<std::mutex> lock(known.guard);
    auto& r = held(known.roots)[dstd::String(canonical ? canonical->str()
                                                       : index_path.str())];
    if (!r) r = dstd::make_shared<IndexRoot>();
    held(known.by_spelling)[dstd::String(index_path.str())] = r;
    return r;
}

}  // namespace dftracer::utils::trace::internal
