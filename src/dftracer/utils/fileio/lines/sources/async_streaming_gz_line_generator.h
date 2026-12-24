// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_LINES_SOURCES_ASYNC_STREAMING_GZ_LINE_GENERATOR_H
#define DFTRACER_UTILS_FILEIO_LINES_SOURCES_ASYNC_STREAMING_GZ_LINE_GENERATOR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/lines/line_types.h>
#include <dftracer/utils/runtime/io/io.h>

namespace dftracer::utils::fileio::lines::sources {
/**
 * @brief Async generator that yields lines from .gz files without an index.
 *
 * Decodes the file a gzip member at a time (peak memory one member). A member
 * too large to hold whole is streamed by lines. A last member cut short yields
 * its complete lines, or is an error when `recover_truncated` is false.
 * `open_file`, when given, replaces `file_path` and closes with its last owner.
 *
 * A failure (open, stat, read or a corrupt or cut member) is yielded as an
 * error item, after which the generator ends. The lines before it were
 * yielded first.
 */
inline coro::AsyncGenerator<dstd::Result<Line>> async_streaming_gz_lines(
    dstd::Path file_path, std::size_t start_line = 0, std::size_t end_line = 0,
    bool recover_truncated = true,
    dftracer::utils::dstd::SharedPtr<dftracer::utils::dstd::File> open_file =
        nullptr) {
    dftracer::utils::dstd::File owned;
    if (!open_file) {
        ssize_t fd_result = co_await ::dftracer::utils::runtime::io::open(
            file_path.c_str(), O_RDONLY);
        if (fd_result < 0) {
            co_yield dstd::Result<Line>(
                common::make_error<
                    "Cannot open compressed file: {} (errno={})">(
                    common::ErrorCode::Io, file_path.str(),
                    static_cast<int>(-fd_result)));
            co_return;
        }
        owned = dftracer::utils::dstd::File::from_native_handle(
            static_cast<int>(fd_result));
    }
    dftracer::utils::dstd::File& fd = open_file ? *open_file : owned;

    const auto st = fd.stat();
    if (!st) {
        co_yield dstd::Result<Line>(
            common::make_error<"Cannot stat compressed file: {}">(
                common::ErrorCode::Io, file_path.str()));
        co_return;
    }
    const std::uint64_t file_size = st->size;

    dstd::String carry;
    Line line;

    {
        auto bytes = compress::decode_gzip_members(
            fd.native_handle(), file_size, std::size_t{32} << 20,
            recover_truncated);
        for (;;) {
            auto chunk = co_await bytes.next();
            if (!chunk) break;
            if (!*chunk) {
                co_yield dstd::Result<Line>(chunk->error());
                co_return;
            }
            dstd::StringView rest((*chunk)->data(), (*chunk)->size());
            while (take_line(rest, carry, line)) {
                if (is_line_in_range(line.line_number, start_line, end_line)) {
                    co_yield dstd::Result<Line>(line);
                }
                if (end_line > 0 && line.line_number >= end_line) {
                    owned.close().discard();
                    co_return;
                }
                carry.clear();
            }
        }
        if (!carry.empty() &&
            is_line_in_range(line.line_number + 1, start_line, end_line)) {
            co_yield dstd::Result<Line>(Line(carry, line.line_number + 1));
        }
    }
}

}  // namespace dftracer::utils::fileio::lines::sources

#endif
