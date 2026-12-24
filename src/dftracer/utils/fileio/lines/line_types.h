// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_LINES_LINE_TYPES_H
#define DFTRACER_UTILS_FILEIO_LINES_LINE_TYPES_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

namespace dftracer::utils::fileio::lines {

/**
 * @brief Represents a single line of text with metadata.
 *
 * This structure holds a line's content along with its line number,
 * enabling easy tracking and processing of lines from various sources.
 *
 * NOTE: Uses string_view for zero-copy performance. The view is only valid
 * until the next call to next() on the iterator.
 */
struct Line {
    dstd::StringView content;
    std::size_t line_number;  ///< 1-based line number

    Line() : line_number(0) {}
    Line(dstd::StringView text, std::size_t number)
        : content(text), line_number(number) {}

    bool empty() const { return content.empty(); }
    std::size_t size() const { return content.size(); }
};

/// True when the 1-based line `number` is in `first..last`; 0 leaves that
/// bound open.
inline bool is_line_in_range(std::size_t number, std::size_t first,
                             std::size_t last) {
    return (first == 0 || number >= first) && (last == 0 || number <= last);
}

/// Takes the next line off `rest`, a chunk of the text, into `line` and counts
/// it. `carry` holds the text before the chunk; the caller clears it once done
/// with the line, a view into the chunk or into `carry`. False when no newline
/// is left: `carry` then holds the start of the next line.
inline bool take_line(dstd::StringView& rest, dstd::String& carry, Line& line) {
    const std::size_t end = rest.find('\n');
    if (end == dstd::StringView::npos) {
        carry.append(rest);
        return false;
    }
    line.content = rest.substr(0, end);
    if (!carry.empty()) line.content = carry.append(line.content);
    ++line.line_number;
    rest.remove_prefix(end + 1);
    return true;
}

}  // namespace dftracer::utils::fileio::lines

#endif  // DFTRACER_UTILS_FILEIO_LINES_LINE_TYPES_H
