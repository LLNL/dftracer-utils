// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_PARSE_WALKS_H
#define DFTRACER_UTILS_TRACE_INTERNAL_PARSE_WALKS_H

#include <dftracer/utils/common/test_probes.h>

#include <atomic>
#include <cstdint>

namespace dftracer::utils::trace::internal::parse_walks {

#if DFTRACER_UTILS_TEST_PROBES
/// While set, the index parse counts the key walks it makes. For tests.
inline std::atomic<bool> g_count{false};

/// Walks over a record's top-level object, and over its args object. A
/// record is walked once and its args are walked once.
inline std::atomic<std::uint64_t> g_record_walks{0};
inline std::atomic<std::uint64_t> g_args_walks{0};

inline void record_walk() {
    if (g_count.load(std::memory_order_relaxed))
        g_record_walks.fetch_add(1, std::memory_order_relaxed);
}

inline void args_walk() {
    if (g_count.load(std::memory_order_relaxed))
        g_args_walks.fetch_add(1, std::memory_order_relaxed);
}

/// Bytes of member names the index parse tests for a dot. It reads no value.
inline std::atomic<std::uint64_t> g_name_reads{0};

inline void name_read(std::uint64_t bytes) {
    if (g_count.load(std::memory_order_relaxed))
        g_name_reads.fetch_add(bytes, std::memory_order_relaxed);
}

/// Walks that read a record, or its args, again with the guard.
inline std::atomic<std::uint64_t> g_guard_walks{0};

inline void guard_walk() {
    if (g_count.load(std::memory_order_relaxed))
        g_guard_walks.fetch_add(1, std::memory_order_relaxed);
}
#else
inline void record_walk() {}
inline void args_walk() {}
inline void name_read(std::uint64_t) {}
inline void guard_walk() {}
#endif

}  // namespace dftracer::utils::trace::internal::parse_walks

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_PARSE_WALKS_H
