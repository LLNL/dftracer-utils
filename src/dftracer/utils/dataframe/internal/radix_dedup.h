// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H

#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

// Shared radix-partitioned dedup helpers for the EAGER batch ops, mirroring
// the pattern already proven in the lazy cursors (lazyframe.cpp
// UniqueCursor/IsDupCursor): partition rows by key hash into disjoint
// buckets, each probed by exactly one worker with its own hash set/map (no
// locks), then combine. Header-only so eager ops in batch_ops.cpp/select.cpp
// can call it without a new translation unit.
namespace dftracer::utils::dataframe {

/// Fan-out width for the partitioned dedup below.
constexpr std::size_t RADIX_DEDUP_PARTITIONS = 32;

/// Below this row count, the partition/fan-out bookkeeping costs more than the
/// serial hash-set/map it would replace.
constexpr std::int64_t RADIX_DEDUP_MIN_ROWS = 1 << 14;

/// Turns `counts`, how many rows each of `chunks` chunks has for each of
/// `buckets` buckets (chunk by chunk), into the place of each chunk's first row
/// in each bucket: bucket by bucket, and in chunk order within one. Gives the
/// start of each bucket, and the end of the last.
inline dstd::Vector<std::size_t> bucket_starts(dstd::Span<std::size_t> counts,
                                               std::size_t chunks,
                                               std::size_t buckets) {
    dstd::Vector<std::size_t> start(buckets + 1, 0);
    std::size_t total = 0;
    for (std::size_t k = 0; k < buckets; ++k) {
        for (std::size_t c = 0; c < chunks; ++c)
            total += std::exchange(counts[c * buckets + k], total);
        start[k + 1] = total;
    }
    return start;
}

/// Partitions positions [0, m) by hash(key_of(j)) into
/// `RADIX_DEDUP_PARTITIONS` disjoint buckets and calls `per_bucket(positions)`
/// for each, one worker per bucket.
template <class Key, class KeyOf, class PerBucket>
void radix_for_each_bucket(std::int64_t m, KeyOf&& key_of,
                           PerBucket&& per_bucket) {
    const std::size_t p = RADIX_DEDUP_PARTITIONS;
    dstd::Vector<dstd::Vector<std::int64_t>> buckets(p);
    dstd::Hash<Key> hasher;
    for (std::int64_t j = 0; j < m; ++j)
        buckets[hasher(key_of(j)) % p].push_back(j);
    parallel_for(static_cast<std::int64_t>(p), 1,
                 [&](std::int64_t pb, std::int64_t pe) {
                     for (std::int64_t g = pb; g < pe; ++g)
                         per_bucket(buckets[static_cast<std::size_t>(g)]);
                 });
}

/// Radix-partition positions [0, m) by hash(key_of(j)) into
/// `RADIX_DEDUP_PARTITIONS` buckets, each with its own hash set, and mark
/// keep[j] the first time each key is seen (order-preserving): buckets never
/// overlap, so each is probed by exactly one worker with no lock. Falls back
/// to one serial set when no parallel backend is installed or `m` is below
/// the fan-out threshold.
template <class Key, class KeyOf>
dstd::Vector<std::uint8_t> radix_first_seen_by(std::int64_t m, KeyOf&& key_of) {
    dstd::Vector<std::uint8_t> keep(static_cast<std::size_t>(m), 0);
    if (!parallel_backend_installed() || m < RADIX_DEDUP_MIN_ROWS) {
        dstd::HashSet<Key> seen;
        seen.reserve(static_cast<std::size_t>(m));
        for (std::int64_t j = 0; j < m; ++j)
            if (seen.insert(key_of(j)).second)
                keep[static_cast<std::size_t>(j)] = 1;
        return keep;
    }
    radix_for_each_bucket<Key>(
        m, key_of, [&](dstd::Span<const std::int64_t> bucket) {
            dstd::HashSet<Key> seen;
            for (std::int64_t j : bucket)
                if (seen.insert(key_of(j)).second)
                    keep[static_cast<std::size_t>(j)] = 1;
        });
    return keep;
}

/// Radix-partition positions [0, m) by hash(key_of(j)) into
/// `RADIX_DEDUP_PARTITIONS` buckets, each with its own count map, and return
/// the occurrence count of each position's key. Falls back to one serial map
/// below the fan-out threshold.
template <class Key, class KeyOf>
dstd::Vector<std::int64_t> radix_counts_by(std::int64_t m, KeyOf&& key_of) {
    dstd::Vector<std::int64_t> counts(static_cast<std::size_t>(m), 0);
    if (!parallel_backend_installed() || m < RADIX_DEDUP_MIN_ROWS) {
        dstd::HashMap<Key, std::int64_t> cnt;
        cnt.reserve(static_cast<std::size_t>(m));
        for (std::int64_t j = 0; j < m; ++j) ++cnt[key_of(j)];
        for (std::int64_t j = 0; j < m; ++j)
            counts[static_cast<std::size_t>(j)] = cnt[key_of(j)];
        return counts;
    }
    radix_for_each_bucket<Key>(
        m, key_of, [&](dstd::Span<const std::int64_t> bucket) {
            dstd::HashMap<Key, std::int64_t> cnt;
            for (std::int64_t j : bucket) ++cnt[key_of(j)];
            for (std::int64_t j : bucket)
                counts[static_cast<std::size_t>(j)] = cnt[key_of(j)];
        });
    return counts;
}

/// Composite row-key convenience: `keys[j]` is already materialized.
inline dstd::Vector<std::uint8_t> radix_first_seen_mask(
    dstd::Span<const dstd::String> keys, std::int64_t n) {
    return radix_first_seen_by<dstd::String>(
        n, [&](std::int64_t j) { return keys[static_cast<std::size_t>(j)]; });
}

/// Composite row-key convenience: `keys[j]` is already materialized.
inline dstd::Vector<std::int64_t> radix_key_counts(
    dstd::Span<const dstd::String> keys, std::int64_t n) {
    return radix_counts_by<dstd::String>(
        n, [&](std::int64_t j) { return keys[static_cast<std::size_t>(j)]; });
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H
