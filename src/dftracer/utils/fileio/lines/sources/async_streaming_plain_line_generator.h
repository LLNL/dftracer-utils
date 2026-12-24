// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_LINES_SOURCES_ASYNC_STREAMING_PLAIN_LINE_GENERATOR_H
#define DFTRACER_UTILS_FILEIO_LINES_SOURCES_ASYNC_STREAMING_PLAIN_LINE_GENERATOR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/binary_file_reader_utility.h>
#include <dftracer/utils/fileio/lines/line_types.h>

#include <cstddef>

namespace dftracer::utils::fileio::lines::sources {

/**
 * @brief Async generator that yields lines from a plain (uncompressed) file.
 *
 * Reads the file in chunks of `chunk_size` bytes. A line inside one chunk is
 * yielded in place, as a view into the chunk; only a line cut by a chunk
 * boundary is put together in a buffer. Each view is valid until the next
 * call to next(). Line numbers are 1-based. `end_line` 0 means to the end of
 * the file; the last line is yielded without a trailing newline.
 *
 * A failure (a missing file, an open or a read error) is yielded as an error
 * item, after which the generator ends. The lines before it were yielded
 * first.
 */
inline coro::AsyncGenerator<dstd::Result<Line>> async_streaming_plain_lines(
    dstd::Path file_path, std::size_t start_line = 0, std::size_t end_line = 0,
    std::size_t chunk_size = std::size_t{1} << 20) {
    auto chunks = read_binary_file(file_path, chunk_size);
    dstd::String carry;
    Line line;

    for (;;) {
        auto chunk = co_await chunks.next();
        if (!chunk) break;
        if (!*chunk) {
            co_yield dstd::Result<Line>(chunk->error());
            co_return;
        }
        dstd::StringView rest((*chunk)->as<char>(), (*chunk)->size());
        while (take_line(rest, carry, line)) {
            if (is_line_in_range(line.line_number, start_line, end_line)) {
                co_yield dstd::Result<Line>(line);
            }
            if (end_line > 0 && line.line_number >= end_line) co_return;
            carry.clear();
        }
    }
    if (!carry.empty() &&
        is_line_in_range(line.line_number + 1, start_line, end_line)) {
        co_yield dstd::Result<Line>(Line(carry, line.line_number + 1));
    }
}

}  // namespace dftracer::utils::fileio::lines::sources

#endif
