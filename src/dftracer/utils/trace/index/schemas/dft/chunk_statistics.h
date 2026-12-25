// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_CHUNK_STATISTICS_H
#define DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_CHUNK_STATISTICS_H

#include <dftracer/utils/dataframe/log2_histogram.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dataframe/timestamp_histogram.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::trace::index::schemas::dft {

#if DFTRACER_UTILS_TEST_PROBES
/// Map keys ChunkStatistics::heap_bytes() visited to sum their text bytes. For
/// tests.
inline std::atomic<std::uint64_t> g_statistics_key_walks{0};
#endif

/**
 * @brief Per-chunk statistics for DFTracer events.
 *
 * Tracks event counts by category/name/pid:tid, timestamp ranges,
 * and duration statistics using Welford's online algorithm for variance.
 * Map fields serialize to JSON text for storage in the
 * shared `.dftindex` database.
 */
/// `sum` + `add`, held to INT64_MAX. `sum` is not negative.
std::int64_t saturating_duration_sum(std::int64_t sum, std::uint64_t add);

/// A statistics map that counts the changes ChunkStatistics::heap_bytes()
/// cannot see from its entries alone: an assignment, a clear and an erase. An
/// emplace only adds, so it keeps the count.
template <class V>
class StatMap : public dstd::StringViewMap<V> {
   public:
    using Base = dstd::StringViewMap<V>;
    using Base::Base;
    StatMap() = default;
    StatMap(const StatMap&) = default;
    StatMap(StatMap&&) noexcept = default;
    StatMap(Base&& other) noexcept : Base(std::move(other)) {}
    StatMap(const Base& other) : Base(other) {}
    /// One assignment for a copy, a move, a plain map and `{}`.
    StatMap& operator=(StatMap other) noexcept {
        Base::operator=(std::move(static_cast<Base&>(other)));
        ++changes_;
        return *this;
    }
    void clear() {
        Base::clear();
        ++changes_;
    }
    template <class... Args>
    auto erase(Args&&... args) {
        ++changes_;
        return Base::erase(std::forward<Args>(args)...);
    }
    /// Changes of the kinds above so far.
    std::uint64_t changes() const noexcept { return changes_; }

   private:
    std::uint64_t changes_ = 0;
};

struct ChunkStatistics {
    std::uint64_t total_events = 0;
    StatMap<std::uint64_t> category_counts;
    StatMap<std::uint64_t> name_counts;
    StatMap<std::uint64_t> pid_tid_counts;

    std::uint64_t min_timestamp_us = std::numeric_limits<std::uint64_t>::max();
    /// The first start above 0: traces record events without a clock (CUDA
    /// activity) at ts 0, which would otherwise start every time axis at 0.
    std::uint64_t min_nonzero_timestamp_us =
        std::numeric_limits<std::uint64_t>::max();
    std::uint64_t max_timestamp_us = 0;
    std::uint64_t duration_count = 0;
    /// Sum of durations, held to INT64_MAX. Stored as is; the layout on disk
    /// does not change.
    std::int64_t duration_sum_us = 0;
    std::uint64_t duration_min_us = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t duration_max_us = 0;
    double duration_m2 = 0.0;
    /// The running mean, kept only in memory (not stored): @ref duration_mean
    /// reads it once the sum has saturated and the sum no longer gives the
    /// mean. Statistics reloaded from disk have none, so the mean of a
    /// saturated sum is then sum / count, a lower bound.
    double duration_mean_us = 0.0;

    dataframe::DDSketch duration_sketch{0.01};
    dataframe::Log2Histogram duration_histogram;
    dataframe::TimestampHistogram timestamp_histogram;
    StatMap<dataframe::DDSketch> name_duration_sketches;
    StatMap<dataframe::Log2Histogram> name_duration_histograms;
    StatMap<double> name_duration_sums;
    StatMap<double> name_duration_sum_sqs;
    StatMap<dstd::String> name_category;

    /// Per-category and per-pid duration DDSketches + sums, so the viz stats
    /// fast path can answer group-by-cat and group-by-pid from stored
    /// aggregates. Pid keys are the decimal pid (matching the viz grouping).
    StatMap<dataframe::DDSketch> cat_duration_sketches;
    StatMap<double> cat_duration_sums;
    StatMap<dataframe::DDSketch> pid_duration_sketches;
    StatMap<double> pid_duration_sums;

    static constexpr std::uint32_t NO_SLOT =
        std::numeric_limits<std::uint32_t>::max();

    /// Positions of the entries of one (name, category) pair in the maps below,
    /// found by string once. A slot holds while the maps only gain entries.
    /// Keep the slots of one chunk's statistics only while the caller alone
    /// updates them. Never apply them to another ChunkStatistics.
    struct NameSlots {
        std::uint32_t category_count = NO_SLOT;
        std::uint32_t name_count = NO_SLOT;
        std::uint32_t name_sketch = NO_SLOT;
        std::uint32_t name_histogram = NO_SLOT;
        std::uint32_t name_sum = NO_SLOT;
        std::uint32_t name_sum_sq = NO_SLOT;
        std::uint32_t cat_sketch = NO_SLOT;
        std::uint32_t cat_sum = NO_SLOT;
    };

    struct PidSlots {
        std::uint32_t pid_tid_count = NO_SLOT;
        std::uint32_t pid_sketch = NO_SLOT;
        std::uint32_t pid_sum = NO_SLOT;
    };

    /// As update_from_event, but a key in `names` or `pids` is found by its
    /// slot without hashing. An empty slot is filled from the strings.
    void update_from_event(NameSlots& names, PidSlots& pids,
                           dstd::StringView name, dstd::StringView cat,
                           std::uint64_t pid, std::uint64_t tid,
                           std::uint64_t ts, std::uint64_t dur, bool has_dur);

    /// has_dur reports whether the event carried a "dur" field. Event counts
    /// and timestamps cover every non-metadata event; duration aggregates
    /// (global and per-name) count only events with a duration, matching the
    /// viz stats aggregation.
    void update_from_event(dstd::StringView name, dstd::StringView cat,
                           std::uint64_t pid, std::uint64_t tid,
                           std::uint64_t ts, std::uint64_t dur,
                           bool has_dur = true);

    void merge_from(const ChunkStatistics& other);
    /// merge_from of the fields a file's statistics record holds: the event
    /// count, the time and duration scalars, the duration sketch and
    /// histogram, and the pid:tid counts.
    void merge_file_fields_from(const ChunkStatistics& other);

    double duration_mean() const;
    double duration_variance() const;
    /// Heap bytes the statistics hold: each map's entries and buckets by
    /// capacity, the keys and texts past the inline size, and the timestamp
    /// bins. Sums the texts of only the keys added since the last call, so
    /// do not call it on one object from two threads at once.
    std::uint64_t heap_bytes() const noexcept;

    /// Text bytes of the keys heap_bytes() summed, per map. An emplace only
    /// adds entries, which the next call sums; a map that changed otherwise
    /// (StatMap::changes()), was emptied or has new storage is summed again
    /// from its start. A value that is a text can grow in place through any
    /// reference, so values are summed on each call. A copy or a move starts
    /// empty.
    struct HeapMemo {
        struct Map {
            const void* entries = nullptr;
            std::size_t size = 0;
            std::uint64_t changes = 0;
            std::uint64_t text = 0;
        };
        static constexpr std::size_t MAPS = 12;
        Map maps[MAPS]{};

        HeapMemo() = default;
        HeapMemo(const HeapMemo&) noexcept {}
        HeapMemo& operator=(const HeapMemo&) noexcept;
    };
    mutable HeapMemo heap_memo;

    dstd::String name_category_json() const;
    dstd::String name_duration_histograms_json() const;
    dstd::String name_duration_sums_json() const;
    dstd::String name_duration_sum_sqs_json() const;
    dstd::String cat_duration_sums_json() const;
    dstd::String pid_duration_sums_json() const;

    /// Serialize per-name DDSketches to a single binary blob.
    dstd::Vector<std::uint8_t> serialize_name_duration_sketches() const;

    /// Serialize an arbitrary key -> DDSketch map to one binary blob (same
    /// format as serialize_name_duration_sketches; used for cat/pid sketches).
    static dstd::Vector<std::uint8_t> serialize_sketch_map(
        const dstd::StringViewMap<dataframe::DDSketch>& sketches);

    static dstd::StringViewMap<dstd::String> parse_string_map_json(
        dstd::StringView json);
    static dstd::StringViewMap<double> parse_double_map_json(
        dstd::StringView json);
    static dstd::StringViewMap<dataframe::Log2Histogram>
    parse_histogram_map_json(dstd::StringView json);
    static dstd::StringViewMap<dataframe::DDSketch>
    deserialize_name_duration_sketches(const std::uint8_t* data,
                                       std::size_t len);
};

}  // namespace dftracer::utils::trace::index::schemas::dft

#endif  // DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_CHUNK_STATISTICS_H
