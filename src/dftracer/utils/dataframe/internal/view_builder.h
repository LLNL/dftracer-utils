// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VIEW_BUILDER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VIEW_BUILDER_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <memory>

struct dftu_series;

namespace dftracer::utils::dataframe {

/// Builds a VIEW text or binary column row by row. A long value (more than
/// 12 bytes) is a view into a buffer the column keeps alive; only inline
/// values are copied. Buffers are deduplicated by data pointer.
///
/// Not thread safe. A value longer than INT32_MAX bytes cannot be a view and
/// ends the process. A value of a flat column that starts past
/// INT32_MAX bytes of its buffer cannot have a view offset, so it is copied
/// into a buffer owned by the builder.
class ViewBuilder {
   public:
    void reserve(std::int64_t rows);

    /// The buffer's index; a buffer already added (same data pointer) returns
    /// its index and keeps the larger size of the two.
    std::int32_t add_buffer(BufferView buffer);

    /// A row viewing `bytes`, which must lie inside buffer `buffer_index`.
    void append(dstd::StringView bytes, std::int32_t buffer_index);

    /// A row of at most 12 bytes, copied into the view.
    void append_inline(dstd::StringView bytes);

    void append_null();

    /// Row `row` of a String, Binary, LargeString or LargeBinary column in any
    /// encoding (flat, view, dictionary, selection), resolved to its value.
    void append_row(const dftu_series& col, std::int64_t row);

    /// Every row of `col`; a view column is copied as 16-byte views with its
    /// buffer indexes remapped.
    void append_column(const dftu_series& col);

    std::int64_t length() const noexcept {
        return static_cast<std::int64_t>(views_.size() / 16);
    }

    /// The column; the builder is empty afterwards. `type` is String, Binary
    /// or the Large type of either.
    Series finish(TypeId type, bool json);

   private:
    std::uint8_t* new_view();
    std::int32_t cached_buffer(const BufferView& buffer);
    void append_flat(const dftu_series& col, std::int64_t row);
    void append_view_row(const dftu_series& col, std::int64_t row);

    dstd::Vector<std::uint8_t> views_;
    dstd::Vector<BufferView> buffers_;
    dstd::HashMap<const std::uint8_t*, std::int32_t> index_of_;
    dstd::Vector<std::int64_t> null_rows_;
    const std::uint8_t* last_data_ = nullptr;
    std::size_t last_size_ = 0;
    std::int32_t last_index_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VIEW_BUILDER_H
