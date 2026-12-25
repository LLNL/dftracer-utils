// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <optional>
#include <utility>

using namespace dftracer::utils;

dftu_dataframe* dftu_dataframe_window(
    const dftu_dataframe* frame, const char* const* partition_by,
    std::int32_t n_part, const char* const* order_by, std::int32_t n_order,
    const dftu_window_spec* specs, std::int32_t n_specs) {
    if (!frame || n_part < 0 || (n_part > 0 && !partition_by) || n_order < 0 ||
        (n_order > 0 && !order_by) || n_specs < 0 || (n_specs > 0 && !specs))
        return nullptr;
    return dataframe::dataframe_handle_wrap(dataframe::window_checked(
        dataframe::dataframe_handle_view(frame),
        dftracer::utils::dstd::Span<const char* const>(
            partition_by, static_cast<std::size_t>(n_part)),
        dftracer::utils::dstd::Span<const char* const>(
            order_by, static_cast<std::size_t>(n_order)),
        dftracer::utils::dstd::Span<const dftu_window_spec>(
            specs, static_cast<std::size_t>(n_specs))));
}

dftu_dataframe* dftu_dataframe_gap_fill(
    const dftu_dataframe* frame, const char* const* partition_by,
    std::int32_t n_part, const char* time, std::int64_t bucket,
    const char* const* values, std::int32_t n_values, dftu_gap_fill_mode mode,
    const std::int64_t* range, std::int32_t n_range) {
    if (!frame || !time || n_part < 0 || (n_part > 0 && !partition_by) ||
        n_values < 0 || (n_values > 0 && !values) ||
        (n_range != 0 && n_range != 2) || (n_range == 2 && !range))
        return nullptr;
    if (mode != DFTU_GAP_FILL_NONE && mode != DFTU_GAP_FILL_LOCF &&
        mode != DFTU_GAP_FILL_LINEAR)
        return nullptr;
    dftracer::utils::dstd::Optional<
        dftracer::utils::dstd::Pair<std::int64_t, std::int64_t>>
        r;
    if (n_range == 2)
        r = dftracer::utils::dstd::Pair<std::int64_t, std::int64_t>{range[0],
                                                                    range[1]};
    return dataframe::dataframe_handle_wrap(dataframe::gap_fill(
        dataframe::dataframe_handle_view(frame),
        dataframe::key_names({partition_by, static_cast<std::size_t>(n_part)}),
        time, bucket,
        dataframe::key_names({values, static_cast<std::size_t>(n_values)}),
        static_cast<dataframe::GapFillMode>(mode), r));
}

dftu_dataframe* dftu_dataframe_asof(const dftu_dataframe* left,
                                    const dftu_dataframe* right, const char* on,
                                    const char* const* by, std::int32_t n_by,
                                    dftu_asof_direction direction,
                                    double tolerance) {
    if (!left || !right || !on || n_by < 0 || (n_by > 0 && !by)) return nullptr;
    if (direction != DFTU_ASOF_BACKWARD && direction != DFTU_ASOF_FORWARD &&
        direction != DFTU_ASOF_NEAREST)
        return nullptr;
    dftracer::utils::dstd::Optional<double> tol;
    if (tolerance >= 0) tol = tolerance;
    return dataframe::dataframe_handle_wrap(dataframe::asof(
        dataframe::dataframe_handle_view(left),
        dataframe::dataframe_handle_view(right), on,
        dataframe::key_names({by, static_cast<std::size_t>(n_by)}),
        static_cast<dataframe::AsofDirection>(direction), tol));
}

dftu_dataframe* dftu_dataframe_interval(const dftu_dataframe* left,
                                        const dftu_dataframe* right,
                                        const char* point, const char* lo,
                                        const char* hi, const char* const* by,
                                        std::int32_t n_by, std::int32_t outer) {
    if (!left || !right || !point || !lo || !hi || n_by < 0 ||
        (n_by > 0 && !by))
        return nullptr;
    return dataframe::dataframe_handle_wrap(dataframe::interval(
        dataframe::dataframe_handle_view(left),
        dataframe::dataframe_handle_view(right), point, lo, hi,
        dataframe::key_names({by, static_cast<std::size_t>(n_by)}),
        outer != 0));
}
