// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/index/extensions/chunk_dimension_stats.h>

namespace dftracer::utils::trace::index::extensions {

void ChunkDimensionStats::add_bound(dstd::StringView value) {
    if (numeric_text) {
        std::uint64_t number = 0;
        const auto parsed = dstd::from_chars(value, number);
        if (parsed.ec == std::errc{} &&
            parsed.ptr == value.data() + value.size()) {
            zone.bounds().add(number);
            return;
        }
    }
    zone.bounds().add(value);
}

void ChunkDimensionStats::observe(dstd::StringView value) {
    ++present;
    const bool fresh = !counted || counts.add_text(value);
    if (fresh && zoned) add_bound(value);
}

void ChunkDimensionStats::observe(dstd::StringView value, std::uint32_t& slot) {
    ++present;
    if (counted) {
        if (counts.add_text(value, slot) && zoned) add_bound(value);
        return;
    }
    // Without counts a set slot only marks a value the bounds hold.
    if (slot != NO_SLOT) return;
    if (zoned) add_bound(value);
    slot = 0;
}

void ChunkDimensionStats::observe_range_only(std::uint64_t value) {
    ++present;
    if (zoned) zone.bounds().add(value);
}

}  // namespace dftracer::utils::trace::index::extensions
