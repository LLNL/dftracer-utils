// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/domains/analysis/comparator/comparison_result.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <cmath>
#include <cstdint>
#include <utility>

namespace dftracer::utils::domains::analysis::comparator {

dstd::Vector<MetricComparison> build_metadata_metrics(
    const TraceMetadata& baseline, const TraceMetadata& variant) {
    dstd::Vector<MetricComparison> out;

    auto make = [](dstd::StringView name, double bval,
                   double vval) -> MetricComparison {
        MetricComparison mc;
        mc.metric_name = dstd::String(name);
        mc.baseline_value = bval;
        mc.variant_value = vval;
        mc.delta = vval - bval;
        mc.pct_change = bval == 0.0 ? (vval != 0.0 ? 100.0 : 0.0)
                                    : (vval - bval) / bval * 100.0;
        mc.significance = Significance::Negligible;
        mc.is_regression = false;
        return mc;
    };

    struct Row {
        dstd::StringView name;
        double baseline_value;
        double variant_value;
    };
    const Row rows[] = {
        {"unique_files", static_cast<double>(baseline.file_count),
         static_cast<double>(variant.file_count)},
        {"proc_files", static_cast<double>(baseline.proc_file_count),
         static_cast<double>(variant.proc_file_count)},
        {"processes", static_cast<double>(baseline.process_count),
         static_cast<double>(variant.process_count)},
        {"threads", static_cast<double>(baseline.thread_count),
         static_cast<double>(variant.thread_count)},
        {"time_pipeline", baseline.makespan_us, variant.makespan_us},
        {"time_io", baseline.total_io_time_us, variant.total_io_time_us},
        {"total_bytes", baseline.total_bytes, variant.total_bytes},
    };
    for (const auto& row : rows)
        out.push_back(make(row.name, row.baseline_value, row.variant_value));

    return out;
}

double compute_cohens_d(const dataframe::FieldStat& base, std::uint64_t n_base,
                        const dataframe::FieldStat& var, std::uint64_t n_var) {
    if (n_base < 2 || n_var < 2) return 0.0;
    // Pre-aggregated calls have no variance to measure an effect by.
    if (base.spread_lost() || var.spread_lost()) return 0.0;
    // `m2` is the central second moment, sum (x - mean)^2.
    // Population variance: Var = m2 / n.
    auto pop_var = [](const dataframe::FieldStat& ms, std::uint64_t n) {
        const double nd = static_cast<double>(n);
        const double central = ms.cm2;
        return (central > 0.0 ? central : 0.0) / nd;
    };
    double var_base = pop_var(base, n_base);
    double var_var = pop_var(var, n_var);
    double pooled = std::sqrt((var_base + var_var) / 2.0);
    if (pooled < 1e-15) return 0.0;
    return (var.mean() - base.mean()) / pooled;
}

Significance classify_significance(double d) {
    double abs_d = std::abs(d);
    if (abs_d > 0.8) return Significance::Large;
    if (abs_d > 0.5) return Significance::Medium;
    if (abs_d > 0.2) return Significance::Small;
    return Significance::Negligible;
}

namespace {

double safe_pct_change(double baseline, double variant) {
    if (std::isnan(baseline) || std::isnan(variant)) return 0.0;
    if (baseline == 0.0) return variant != 0.0 ? 100.0 : 0.0;
    return (variant - baseline) / baseline * 100.0;
}

double safe_quantile(const QuantileStore& store, double p) {
    if (store.count() == 0) return 0.0;
    double v = store.quantile(p);
    return std::isnan(v) ? 0.0 : v;
}

dstd::String percentile_label(dstd::StringView prefix, double p) {
    return dstd::fmt<"{}_p{}">(prefix, static_cast<int>(p * 100.0));
}

MetricComparison make_comparison(dstd::String name, double baseline_value,
                                 double variant_value) {
    MetricComparison cmp;
    cmp.metric_name = std::move(name);
    cmp.baseline_value = baseline_value;
    cmp.variant_value = variant_value;
    cmp.delta = variant_value - baseline_value;
    cmp.pct_change = safe_pct_change(baseline_value, variant_value);
    cmp.is_regression = cmp.delta > 0.0;
    return cmp;
}

struct Distribution {
    dstd::StringView prefix;
    double baseline_mean;
    double variant_mean;
    double baseline_stdev;
    double variant_stdev;
    const dataframe::FieldStat& baseline_stat;
    const dataframe::FieldStat& variant_stat;
    const QuantileStore& baseline_q;
    const QuantileStore& variant_q;
};

// The mean comparison of one measured field, then one row per percentile.
void push_distribution(dstd::Vector<MetricComparison>& result,
                       const Distribution& d, std::uint64_t baseline_count,
                       std::uint64_t variant_count,
                       dstd::Span<const double> percentiles) {
    auto mean_cmp = make_comparison(dstd::fmt<"{}_mean">(d.prefix),
                                    d.baseline_mean, d.variant_mean);
    mean_cmp.baseline_stdev = d.baseline_stdev;
    mean_cmp.variant_stdev = d.variant_stdev;
    mean_cmp.cohens_d = compute_cohens_d(d.baseline_stat, baseline_count,
                                         d.variant_stat, variant_count);
    mean_cmp.significance = classify_significance(mean_cmp.cohens_d);
    result.push_back(std::move(mean_cmp));

    for (double p : percentiles) {
        result.push_back(make_comparison(percentile_label(d.prefix, p),
                                         safe_quantile(d.baseline_q, p),
                                         safe_quantile(d.variant_q, p)));
    }
}

// A rate that is reported only when either side has one.
void push_rate(dstd::Vector<MetricComparison>& result, dstd::String name,
               double baseline_value, double variant_value,
               double baseline_stdev, double variant_stdev,
               bool lower_is_worse) {
    if (!(baseline_value > 0.0 || variant_value > 0.0)) return;
    auto cmp = make_comparison(std::move(name), baseline_value, variant_value);
    cmp.baseline_stdev = baseline_stdev;
    cmp.variant_stdev = variant_stdev;
    if (lower_is_worse) cmp.is_regression = cmp.delta < 0.0;
    result.push_back(std::move(cmp));
}

}  // anonymous namespace

dstd::Vector<MetricComparison> compare_metrics(
    const CollapsedMetrics& baseline, const CollapsedMetrics& variant,
    dstd::Span<const dstd::String> metrics,
    dstd::Span<const double> percentiles) {
    dstd::Vector<MetricComparison> result;
    const auto& bm = baseline.merged;
    const auto& vm = variant.merged;

    for (const auto& metric : metrics) {
        if (metric == "count") {
            result.push_back(make_comparison("count",
                                             static_cast<double>(bm.count),
                                             static_cast<double>(vm.count)));
        } else if (metric == "duration") {
            push_distribution(
                result,
                {"dur", baseline.dur_mean_of_means, variant.dur_mean_of_means,
                 baseline.dur_stdev_of_means, variant.dur_stdev_of_means,
                 bm.duration, vm.duration, bm.duration_q, vm.duration_q},
                bm.count, vm.count, percentiles);
        } else if (metric == "size") {
            push_distribution(
                result,
                {"size", baseline.size_mean_of_means,
                 variant.size_mean_of_means, baseline.size_stdev_of_means,
                 variant.size_stdev_of_means, bm.size, vm.size, bm.size_q,
                 vm.size_q},
                bm.count, vm.count, percentiles);
        } else if (metric == "transfer_size") {
            push_rate(result, "transfer_size", baseline.xfer_mean,
                      variant.xfer_mean, baseline.xfer_stdev,
                      variant.xfer_stdev, false);
        } else if (metric == "bandwidth") {
            push_rate(result, "bandwidth", baseline.bw_mean, variant.bw_mean,
                      baseline.bw_stdev, variant.bw_stdev, true);
        }
    }

    return result;
}

bool is_atomic_metric(dstd::StringView name) {
    return name == "count" || name == "transfer_size" || name == "bandwidth" ||
           name == "unique_files" || name == "proc_files" ||
           name == "processes" || name == "threads" || name == "total_bytes";
}

dstd::String metric_group(dstd::StringView name) {
    if (is_atomic_metric(name)) return "";
    auto pos = name.find('_');
    if (pos == dstd::StringView::npos) return "";
    return dstd::String(name.substr(0, pos));
}

dstd::String metric_leaf(dstd::StringView name) {
    if (is_atomic_metric(name)) return dstd::String(name);
    auto pos = name.find('_');
    if (pos == dstd::StringView::npos) return dstd::String(name);
    return dstd::String(name.substr(pos + 1));
}

const char* significance_to_string(Significance s) {
    switch (s) {
        case Significance::Negligible:
            return "NEGLIGIBLE";
        case Significance::Small:
            return "SMALL";
        case Significance::Medium:
            return "MEDIUM";
        case Significance::Large:
            return "LARGE";
    }
    return "NEGLIGIBLE";
}

}  // namespace dftracer::utils::domains::analysis::comparator
