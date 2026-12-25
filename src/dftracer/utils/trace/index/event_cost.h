// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_EVENT_COST_H
#define DFTRACER_UTILS_TRACE_INDEX_EVENT_COST_H

#include <dftracer/utils/common/test_probes.h>

#include <atomic>
#include <cstdint>

namespace dftracer::utils::trace::index::event_cost {

/// Bloom tier state made so far in the process: bloom filter levels opened
/// and value count maps started. Tests read them to see which state an
/// extension mask built.
inline std::atomic<std::uint64_t> g_bloom_levels{0};
inline std::atomic<std::uint64_t> g_counts_maps{0};
/// The most bytes an exact read of a build found, over the builds
/// of the process that had a memory budget.
inline std::atomic<std::uint64_t> g_charge_peak{0};
/// The most bytes one file's string table and the aggregation table with its
/// id caches grew by in one file's build, over the metered builds of the
/// process.
inline std::atomic<std::uint64_t> g_build_intern_bytes{0};
inline std::atomic<std::uint64_t> g_agg_table_bytes{0};

/// Raises `peak` to `value`.
inline void note_max(std::atomic<std::uint64_t>& peak,
                     std::uint64_t value) noexcept {
    std::uint64_t seen = peak.load(std::memory_order_relaxed);
    while (value > seen && !peak.compare_exchange_weak(
                               seen, value, std::memory_order_relaxed)) {
    }
}

}  // namespace dftracer::utils::trace::index::event_cost

#if DFTRACER_UTILS_TEST_PROBES
namespace dftracer::utils::trace::index::event_cost {

/// Schema leaf paths interned by index builds so far. For tests.
inline std::atomic<std::uint64_t> g_leaf_path_interns{0};

/// Chunk statistics lookups by key string instead of interned id. For tests.
inline std::atomic<std::uint64_t> g_stats_string_lookups{0};

/// The most bytes a build put after its batches were due to stage and before
/// the stage, over the builds of the process. For tests.
inline std::atomic<std::uint64_t> g_due_put_peak{0};

}  // namespace dftracer::utils::trace::index::event_cost
#endif

#endif  // DFTRACER_UTILS_TRACE_INDEX_EVENT_COST_H
