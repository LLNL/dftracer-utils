// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_ROW_ID_PACK_H
#define DFTRACER_UTILS_TRACE_VIEWS_ROW_ID_PACK_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::trace::views::detail {

/// Bits of a row id that number the rows of one scan unit.
inline constexpr int UNIT_ROW_BITS = 40;
/// The units a scan may number. Ids stay below 2^62, so a concat can move the
/// ids of its right side past those of its left side and not overflow.
inline constexpr std::uint64_t MAX_NUMBERED_UNITS = std::uint64_t{1}
                                                    << (62 - UNIT_ROW_BITS);
/// The rows of one unit that a scan may number.
inline constexpr std::uint64_t MAX_NUMBERED_UNIT_ROWS = std::uint64_t{1}
                                                        << UNIT_ROW_BITS;

/// The row id of the first of `rows` rows that start at row `first` of scan
/// unit `seq`: the ids of one unit all lie below those of the next. A scan
/// with more units, or a unit with more rows, than the id holds is an error,
/// as a wrong order would be.
inline dstd::Result<std::int64_t> pack_row_id(std::size_t seq,
                                              std::size_t first,
                                              std::size_t rows) {
    if (seq >= MAX_NUMBERED_UNITS || first >= MAX_NUMBERED_UNIT_ROWS ||
        rows > MAX_NUMBERED_UNIT_ROWS - first)
        return dstd::Error::from_format<
            "row order: unit {} row {} is past the {} units of {} rows that a "
            "row id numbers">(common::ErrorCode::Pipeline, seq, first + rows,
                              MAX_NUMBERED_UNITS, MAX_NUMBERED_UNIT_ROWS);
    return static_cast<std::int64_t>((std::uint64_t{seq} << UNIT_ROW_BITS) +
                                     first);
}

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_ROW_ID_PACK_H
