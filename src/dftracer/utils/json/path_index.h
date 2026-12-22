// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_PATH_INDEX_H
#define DFTRACER_UTILS_JSON_PATH_INDEX_H

#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <limits>

namespace dftracer::utils::json::detail {

/// Reads a path key as a list index, as decoders write one: digits with no
/// leading zero that fit in std::size_t. Any other key, such as "00" or a
/// number past the limit, names a member and never a list item.
inline bool read_digit_key(dstd::StringView key, std::size_t& index) {
    if (key.empty() || (key.size() > 1 && key.front() == '0')) return false;
    constexpr std::size_t MAX = std::numeric_limits<std::size_t>::max();
    index = 0;
    for (const char c : key) {
        if (c < '0' || c > '9') return false;
        const auto digit = static_cast<std::size_t>(c - '0');
        if (index > (MAX - digit) / 10) return false;
        index = index * 10 + digit;
    }
    return true;
}

}  // namespace dftracer::utils::json::detail

#endif  // DFTRACER_UTILS_JSON_PATH_INDEX_H
