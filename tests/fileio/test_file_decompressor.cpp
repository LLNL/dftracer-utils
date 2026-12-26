// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_compressor_utility.h>
#include <dftracer/utils/fileio/file_decompressor_utility.h>
#include <doctest/doctest.h>
#include <fileio/file_utility.h>
#include <small_files.h>
#include <testing_utilities.h>

#include <cstddef>

using namespace dftracer::utils;
using namespace dftracer::utils::fileio;
using fileio_test::check_missing_input;
using fileio_test::check_written_to;
using fileio_test::compress_file;
using fileio_test::write;

static dftracer::utils::coro::CoroTask<
    dftracer::utils::dstd::Result<std::size_t>>
decompressed_size(FileDecompressorUtility& decompressor,
                  const FileDecompressionUtilityInput& input) {
    auto out = co_await decompressor(input);
    if (!out) co_return dftracer::utils::dstd::Unexpected(out.error());
    co_return out->decompressed_size;
}

/// Compresses @p input, then removes its source file.
static auto compress_and_remove(const FileCompressionUtilityInput& input) {
    auto compressed = compress_file(input);
    REQUIRE(compressed.has_value());
    dstd::fs::remove(input.input_path).discard();
    return compressed;
}

/// What a new decompressor gives for @p input.
static auto decompress(const FileDecompressionUtilityInput& input) {
    FileDecompressorUtility decompressor;
    return decompressor(input).get();
}

TEST_SUITE("FileDecompressor") {
    TEST_CASE("FileDecompressor - Basic Decompression") {
        const fileio_test::ScratchDir dir("dftracer_test_decompressor");

        SUBCASE("Decompress gzipped text file") {
            dstd::Path original_file = dir.file("test_original.txt");
            dstd::Path compressed_file =
                dftu_utils_test::with_suffix(original_file, ".gz");
            dstd::Path decompressed_file = original_file;

            dstd::String original_content =
                "This is test content.\n"
                "It has multiple lines.\n"
                "We will compress and decompress it.\n";

            write(original_file, original_content);

            const auto compress_result =
                compress_and_remove(FileCompressionUtilityInput::from_file(
                    dstd::Path(original_file)));

            auto decompress_result =
                decompress(FileDecompressionUtilityInput::from_file(
                    dstd::Path(compressed_file)));

            REQUIRE(decompress_result.has_value());
            CHECK(decompress_result->input_path == compressed_file);
            CHECK(decompress_result->output_path == decompressed_file);
            CHECK(decompress_result->compressed_size ==
                  compress_result->compressed_size);
            CHECK(decompress_result->decompressed_size ==
                  original_content.size());
            CHECK(dstd::fs::exists(decompressed_file).value());

            dstd::String decompressed_content =
                dftu_utils_test::read_text(decompressed_file);
            CHECK(decompressed_content == original_content);
        }

        SUBCASE("Decompress with custom output path") {
            dstd::Path original_file = dir.file("source.txt");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(original_file);
            dstd::Path custom_output = dir.file("custom_decompressed.txt");

            write(original_file, "Custom output path test");

            compress_and_remove(FileCompressionUtilityInput::from_file(
                                    dstd::Path(original_file)))
                .discard();

            auto result = decompress(FileDecompressionUtilityInput::from_file(
                                         dstd::Path(compressed_file))
                                         .with_output(custom_output));

            check_written_to(result, custom_output);
        }
    }

    TEST_CASE("FileDecompressor - Round-trip Testing") {
        const fileio_test::ScratchDir dir("dftracer_test_decompressor");

        SUBCASE("Compress and decompress preserves content") {
            dstd::Path original_file = dir.file("roundtrip.txt");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(original_file);

            dstd::String original_content;
            original_content += "Line with spaces    and    tabs\t\there\n";
            original_content += "Numbers: 123456789 0.123456789\n";
            original_content += "Special chars: !@#$%^&*()_+-=[]{}|;:',.<>?/\n";
            original_content += "Unicode: Hello 世界 🌍\n";
            original_content += "\n\n";
            original_content += "Final line without newline";

            write(original_file, original_content);

            compress_and_remove(FileCompressionUtilityInput::from_file(
                                    dstd::Path(original_file)))
                .discard();

            auto decompress_result =
                decompress(FileDecompressionUtilityInput::from_file(
                    dstd::Path(compressed_file)));
            REQUIRE(decompress_result.has_value());

            dstd::String decompressed_content =
                dftu_utils_test::read_text(original_file);
            CHECK(decompressed_content == original_content);
            CHECK(decompressed_content.size() == original_content.size());
        }

        SUBCASE("Large file round-trip") {
            dstd::Path original_file = dir.file("large_roundtrip.txt");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(original_file);

            dstd::String ofs;
            dstd::String line =
                "This is a line that will be repeated many times to create a "
                "large file.\n";
            for (int i = 0; i < 10000; ++i) {
                ofs += dstd::fmt<"{}: {}">(i, line);
            }
            write(original_file, ofs);

            auto original_size = dstd::fs::file_size(original_file).value();

            const auto compress_result =
                compress_and_remove(FileCompressionUtilityInput::from_file(
                                        dstd::Path(original_file))
                                        .with_member_size(1024));

            auto decompress_result =
                decompress(FileDecompressionUtilityInput::from_file(
                    dstd::Path(compressed_file)));
            REQUIRE(decompress_result.has_value());

            CHECK(dstd::fs::file_size(original_file).value() == original_size);
            CHECK(decompress_result->decompressed_size == original_size);
        }
    }

    TEST_CASE("FileDecompressor - Error Handling") {
        const fileio_test::ScratchDir dir("dftracer_test_decompressor");

        SUBCASE("Non-existent input file") {
            dstd::Path non_existent = dir.file("non_existent.gz");
            auto result = decompress(FileDecompressionUtilityInput::from_file(
                dstd::Path(non_existent)));

            check_missing_input(result);
        }

        SUBCASE("Corrupt compressed file") {
            dstd::Path corrupt_file = dir.file("corrupt.gz");

            write(corrupt_file, "This is not valid gzip data!");

            auto result = decompress(FileDecompressionUtilityInput::from_file(
                dstd::Path(corrupt_file)));

            REQUIRE(!result);
            CHECK(result.error().is_code(
                dftracer::utils::common::ErrorCode::Compression));
            bool has_decompression_error =
                result.error().message().find("Decompression failed") !=
                dstd::String::npos;
            bool has_header_error =
                result.error().message().find("incorrect header") !=
                dstd::String::npos;
            CHECK((has_decompression_error || has_header_error));
        }

        SUBCASE("Empty compressed file") {
            dstd::Path empty_file = dir.file("empty.txt");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(empty_file);

            write(empty_file, "");

            const auto compress_result = compress_and_remove(
                FileCompressionUtilityInput::from_file(dstd::Path(empty_file)));

            auto decompress_result =
                decompress(FileDecompressionUtilityInput::from_file(
                    dstd::Path(compressed_file)));

            REQUIRE(decompress_result.has_value());
            CHECK(decompress_result->decompressed_size == 0);
            CHECK(dstd::fs::exists(empty_file).value());
            CHECK(dstd::fs::file_size(empty_file).value() == 0);
        }
    }

    TEST_CASE("FileDecompressor - Binary Files") {
        const fileio_test::ScratchDir dir("dftracer_test_decompressor");

        SUBCASE("Decompress binary data") {
            dstd::Path binary_file = dir.file("binary.dat");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(binary_file);

            dstd::String ofs;
            dstd::Vector<unsigned char> original_data;
            for (int i = 0; i < 256; ++i) {
                for (int j = 0; j < 10; ++j) {
                    original_data.push_back(static_cast<unsigned char>(i));
                }
            }
            ofs.append(reinterpret_cast<const char*>(original_data.data()),
                       original_data.size());
            write(binary_file, ofs);

            compress_and_remove(
                FileCompressionUtilityInput::from_file(dstd::Path(binary_file)))
                .discard();

            auto decompress_result =
                decompress(FileDecompressionUtilityInput::from_file(
                    dstd::Path(compressed_file)));
            REQUIRE(decompress_result.has_value());

            const dstd::String decompressed_data_raw =
                dstd::fs::read_file(dstd::PathView(binary_file))
                    .value_or(dstd::String());
            dstd::Vector<unsigned char> decompressed_data(
                decompressed_data_raw.begin(), decompressed_data_raw.end());

            CHECK(decompressed_data.size() == original_data.size());
            CHECK(decompressed_data == original_data);
        }
    }

    TEST_CASE(
        "FileDecompressor - a calling coroutine gets the value or the error") {
        const fileio_test::ScratchDir dir("dftracer_test_decompressor");

        SUBCASE("the value comes through on success") {
            dstd::Path original_file = dir.file("value.txt");
            dstd::String compressed_file = dstd::fmt<"{}.gz">(original_file);
            dstd::String original_content = "happy path content\n";

            write(original_file, original_content);

            compress_and_remove(FileCompressionUtilityInput::from_file(
                                    dstd::Path(original_file)))
                .discard();

            FileDecompressorUtility decompressor;
            auto input = FileDecompressionUtilityInput::from_file(
                dstd::Path(compressed_file));
            auto r = decompressed_size(decompressor, input).get();

            REQUIRE(r.has_value());
            CHECK(*r == original_content.size());
        }

        SUBCASE("the error comes through on bad input") {
            dstd::Path non_existent = dir.file("missing.gz");
            FileDecompressorUtility decompressor;
            auto input = FileDecompressionUtilityInput::from_file(
                dstd::Path(non_existent));
            auto r = decompressed_size(decompressor, input).get();

            REQUIRE(!r);
            CHECK(r.error().is_code(
                dftracer::utils::common::ErrorCode::NotFound));
        }
    }
}

TEST_CASE("decompression reports the cause of a buffered write failure") {
    const fileio_test::ScratchDir dir("dftu_flush");
    const auto path = dir.file("small.txt");
    write(path, "short text");
    const auto compressed =
        compress_and_remove(FileCompressionUtilityInput::from_file(path));
    const dftu_utils_test::SmallFiles guard(1);
    const auto result = decompress(
        FileDecompressionUtilityInput::from_file(compressed->output_path));
    REQUIRE_FALSE(result);
    CHECK(result.error().message().find("File too large") !=
          dstd::StringView::npos);
    CHECK_FALSE(dstd::fs::exists(path).value());
}
