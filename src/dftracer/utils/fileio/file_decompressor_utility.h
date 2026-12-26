// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_FILE_DECOMPRESSOR_UTILITY_H
#define DFTRACER_UTILS_FILEIO_FILE_DECOMPRESSOR_UTILITY_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/file_utility_error.h>
#include <dftracer/utils/fileio/streaming_file_writer_utility.h>
#include <dftracer/utils/runtime/io/io.h>

namespace dftracer::utils::fileio {

/**
 * @brief Input for file decompression workflow.
 */
struct FileDecompressionUtilityInput {
    dstd::Path input_path;  ///< Input .gz file path
    dstd::Path
        output_path;  ///< Output decompressed file path (empty = auto-generate)

    /**
     * @brief Create input with auto-generated output path.
     *
     * Strips .gz extension from input path to generate output path.
     */
    static FileDecompressionUtilityInput from_file(dstd::Path input_path) {
        dstd::String output(input_path.str());

        // Strip .gz extension if present
        if (output.size() > 3 && output.ends_with(".gz")) {
            output = output.substr(0, output.size() - 3);
        } else {
            // If no .gz extension, append .decompressed
            output += ".decompressed";
        }

        return FileDecompressionUtilityInput{std::move(input_path),
                                             dstd::Path(output)};
    }

    /**
     * @brief Fluent builder: Set output path.
     */
    FileDecompressionUtilityInput& with_output(dstd::Path path) {
        output_path = std::move(path);
        return *this;
    }
};

/**
 * @brief Success payload from file decompression workflow.
 *
 * Failures are reported via dstd::Result<FileDecompressionUtilityOutput>, so
 * this struct carries only the successful-result data.
 */
struct FileDecompressionUtilityOutput {
    dstd::Path input_path;          ///< Original .gz input file path
    dstd::Path output_path;         ///< Decompressed output file path
    std::size_t compressed_size;    ///< Compressed file size (bytes)
    std::size_t decompressed_size;  ///< Decompressed file size (bytes)

    FileDecompressionUtilityOutput()
        : compressed_size(0), decompressed_size(0) {}

    FileDecompressionUtilityOutput& with_paths(dstd::Path in_path,
                                               dstd::Path out_path) {
        input_path = std::move(in_path);
        output_path = std::move(out_path);
        return *this;
    }

    FileDecompressionUtilityOutput& with_sizes(std::size_t comp_size,
                                               std::size_t decomp_size) {
        compressed_size = comp_size;
        decompressed_size = decomp_size;
        return *this;
    }
};

/**
 * @brief Workflow for decompressing a multi-member gzip file.
 *
 * Decodes the input a gzip member at a time with libdeflate and writes the
 * decompressed bytes to the output file. Peak memory is one member.
 *
 * Usage:
 * @code
 * // Single file decompression
 * auto decompressor = dstd::make_shared<FileDecompressor>();
 * auto input = FileDecompressionInput::from_file("archive.gz");
 * auto result = decompressor->process(input);
 *
 * // Parallel batch decompression
 * auto batch_decompressor = dstd::make_shared<
 *     BatchProcessor<FileDecompressionUtilityInput,
 * FileDecompressionUtilityOutput>>( [decompressor](const
 * FileDecompressionUtilityInput& input, coro::Scope& ctx) { return
 * decompressor->process(input);
 *         }
 * );
 *
 * dstd::Vector<FileDecompressionUtilityInput> files = { ... };
 * auto results = batch_decompressor->process(files);
 * @endcode
 */
class FileDecompressorUtility {
   public:
    /**
     * @brief Decompress a gzip file using streaming decompression.
     *
     * @param input Decompression configuration
     * @return Decompression payload, or an error on failure.
     */
    coro::CoroTask<dstd::Result<FileDecompressionUtilityOutput>> operator()(
        const FileDecompressionUtilityInput& input) const {
        if (auto missing =
                detail::missing_input_error<"Decompression failed: {}">(
                    input.input_path, input.output_path))
            co_return dstd::Unexpected(std::move(*missing));

        const auto compressed = dstd::fs::file_size(input.input_path);
        if (!compressed) co_return failed(input, compressed.error());

        auto opened = co_await runtime::io::open_file(input.input_path, {});
        if (!opened) {
            co_return common::make_error<"Cannot open file: {}">(
                common::ErrorCode::Io, input.input_path.str());
        }
        const dstd::File fd_file = std::move(*opened);

        const auto st = fd_file.stat();
        if (!st) {
            co_return common::make_error<"Cannot stat file: {}">(
                common::ErrorCode::Io, input.input_path.str());
        }

        auto written =
            co_await write_plain(input, fd_file.native_handle(), st->size);
        if (!written) co_return failed(input, written.error());

        const auto decompressed = dstd::fs::file_size(input.output_path);
        if (!decompressed) co_return failed(input, decompressed.error());

        FileDecompressionUtilityOutput payload;
        payload.with_paths(input.input_path, input.output_path)
            .with_sizes(static_cast<std::size_t>(*compressed),
                        static_cast<std::size_t>(*decompressed));
        co_return payload;
    }

   private:
    static dstd::Unexpected<dstd::Error> failed(
        const FileDecompressionUtilityInput& input, const dstd::Error& cause) {
        return detail::fail_and_remove<"Decompression failed: {}">(
            input.output_path, cause);
    }

    static coro::CoroTask<dstd::Result<void>> write_plain(
        const FileDecompressionUtilityInput& input, int fd,
        std::uint64_t size) {
        auto opened =
            fileio::StreamingFileWriterUtility::open(input.output_path);
        if (!opened) co_return opened.error();
        auto writer = std::move(*opened);

        auto gen = fileio::compress::decode_gzip_members(fd, size);
        for (;;) {
            auto chunk = co_await gen.next();
            if (!chunk) break;
            if (!*chunk) co_return chunk->error();
            auto wrote = co_await writer.process(
                dstd::ByteView((*chunk)->data(), (*chunk)->size()));
            if (!wrote) co_return wrote.error();
        }
        co_return writer.close();
    }
};

}  // namespace dftracer::utils::fileio

#endif  // DFTRACER_UTILS_FILEIO_FILE_DECOMPRESSOR_UTILITY_H
