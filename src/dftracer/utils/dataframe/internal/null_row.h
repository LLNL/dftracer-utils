// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// The bytes a null row of `dt` takes once gathered: its value, or each child
/// a struct or fixed-size list fills for it, and a validity bit. A gather of a
/// fixed-size list lists its child rows too.
inline std::size_t null_row_bytes(const DataType& dt) {
    constexpr std::size_t OFFSET_ROW_BYTES = 16;
    if (const auto w = byte_width(dt)) return *w + 1;
    if (dt.id == TypeId::Struct) {
        std::size_t row = 1;
        for (const Field& f : dt.fields)
            row = dstd::bits::add_sat(row, null_row_bytes(f.type));
        return row;
    }
    if (dt.id == TypeId::FixedSizeList && !dt.fields.empty())
        return dstd::bits::add_sat(
            dstd::bits::mul_sat(
                static_cast<std::size_t>(std::max(dt.fixed_size(), 0)),
                dstd::bits::add_sat(null_row_bytes(dt.fields.front().type),
                                    sizeof(std::int64_t))),
            std::size_t{1});
    return OFFSET_ROW_BYTES + 1;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H
