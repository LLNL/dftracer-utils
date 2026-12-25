// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_AGGREGATION_ORACLE_H
#define DFTRACER_UTILS_TESTS_AGGREGATION_ORACLE_H

// A per-event oracle for the chunk partials: one AggregationMetrics accumulates
// the events of a group one by one by the metric rules the partials share. The
// partials must merge to what it gives.

#include <dftracer/utils/dataframe/distinct_sketch.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_core.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_metrics.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>

namespace dftracer::utils::trace::index::schemas::dft::agg {

struct AggregationMetrics {
    std::uint64_t count = 0;
    MetricStats duration;
    MetricStats size;
    MetricStats offset;
    std::uint64_t ts = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t te = 0;
    dataframe::DistinctSketch distinct_files;
    double sketch_accuracy = 0.01;

    explicit AggregationMetrics(double relative_accuracy = 0.01)
        : duration(relative_accuracy),
          size(relative_accuracy),
          offset(relative_accuracy),
          sketch_accuracy(relative_accuracy) {}

    void update_timestamp(std::uint64_t event_ts, std::uint64_t dur) {
        ts = std::min(ts, event_ts);
        te = std::max(te, event_ts + dur);
    }

    void merge_from(const AggregationMetrics& other) {
        count += other.count;
        duration.merge_from(other.duration);
        size.merge_from(other.size);
        offset.merge_from(other.offset);
        ts = std::min(ts, other.ts);
        te = std::max(te, other.te);
        distinct_files.merge_from(other.distinct_files);
    }
};

/// The sink that accumulates one event into an AggregationMetrics.
class OracleSink {
   public:
    OracleSink(AggregationMetrics& entry, const AggregationConfig& cfg)
        : entry_(entry), percentiles_(cfg.compute_percentiles) {}

    void add_count(std::uint64_t n) { entry_.count += n; }
    void span(std::uint64_t ts, std::uint64_t len) {
        entry_.update_timestamp(ts, len);
    }
    void duration(std::uint64_t dur) {
        ++entry_.count;
        entry_.duration.update(dur, percentiles_);
    }
    void size(std::uint64_t v) { entry_.size.update(v, percentiles_); }
    template <class T>
    void offset(T v) {
        entry_.offset.update(v, percentiles_);
    }
    void merge_duration(const dataframe::FieldStat& s) {
        entry_.duration.stat.merge(s);
    }
    void merge_size(const dataframe::FieldStat& s) {
        entry_.size.stat.merge(s);
    }
    void merge_offset(const dataframe::FieldStat& s) {
        entry_.offset.stat.merge(s);
    }

   private:
    AggregationMetrics& entry_;
    bool percentiles_;
};

/// The caller picks `entry`. Events the partials do not hold are skipped.
template <class Acc>
void oracle_event(const Acc& acc, AggregationMetrics& entry,
                  const AggregationConfig& cfg) {
    if (acc.is_metadata()) return;
    if (acc.is_system()) {
        const bool preaggregated = acc.arg_is_number("count") ||
                                   acc.arg_is_number("dftu_cnt") ||
                                   acc.arg_is_number("dft_cnt");
        if (!preaggregated) return;
    }
    const auto fhash = acc.arg_string("fhash");
    if (!cfg.group_by_file && !fhash.empty())
        entry.distinct_files.add_hash(agg_hash_of_hex(fhash));
    OracleSink sink(entry, cfg);
    MetricArgs args;
    acc.metric_args(args);
    accumulate_event_metrics(acc, args, cfg, sink);
}

}  // namespace dftracer::utils::trace::index::schemas::dft::agg

#endif  // DFTRACER_UTILS_TESTS_AGGREGATION_ORACLE_H
