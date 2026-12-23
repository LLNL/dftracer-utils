// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/archive_format.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/index_root.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <chrono>
#include <cstdint>
#include <fstream>
#include <future>
#include <mutex>
#include <sstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;

// Helper to create a test trace file
static dstd::Path create_test_trace_file(dstd::PathView dir, int event_count) {
    dstd::Path file_path = dir / "test.trace.gz";
    dftu_utils_test::TextOut ofs;

    const char* io_names[] = {"pread", "pwrite", "read",
                              "write", "fread",  "fwrite"};
    const int name_count = sizeof(io_names) / sizeof(io_names[0]);

    for (int i = 1; i <= event_count; ++i) {
        // Create valid JSON events similar to DFTracer format
        std::uint64_t timestamp_us =
            1000000000ULL + static_cast<std::uint64_t>(i * 100000);
        const char* op_name = io_names[i % name_count];
        int size = 1024 * i;

        ofs << R"({"id":)" << i << R"(,"pid":)" << (1000 + i) << R"(,"tid":)"
            << (2000 + i) << R"(,"name":")" << op_name << R"(")"
            << R"(,"cat":"IO")"
            << R"(,"ph":2)"
            << R"(,"ts":)" << timestamp_us << R"(,"dur":)" << (100 + i * 10)
            << R"(,"args":{"ret":)" << size << R"(})"
            << R"(})" << "\n";
    }
    return dftu_utils_test::write_gz_trace(file_path, ofs.str());
}

static auto collect_metadata(MetadataCollectorUtilityInput input) {
    MetadataCollectorUtility collector;
    return dftu_utils_test::ok(collector(input).get());
}

static MetadataCollectorUtilityInput hashed_input(dstd::PathView trace_file) {
    return MetadataCollectorUtilityInput::from_file(dstd::Path(trace_file))
        .with_compute_hash(true);
}

TEST_SUITE("MetadataCollector") {
    TEST_CASE("MetadataCollector - Collect from a gzip trace file") {
        // Create temp directory
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_metadata_collector");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        SUBCASE("Small trace file") {
            // Create a test trace file with 10 events
            dstd::Path trace_file = create_test_trace_file(test_dir, 10);

            auto output = collect_metadata(hashed_input(trace_file));

            // Verify output
            CHECK(output.success == true);
            CHECK(output.file_path == trace_file);
            CHECK(output.valid_events == 10);
            CHECK(output.end_line >= 9);  // Should have at least 10 lines (0-9)
            CHECK(output.size_mb > 0);
            CHECK(output.size_per_line > 0);
        }

        SUBCASE("Large trace file with checkpoint") {
            // Create larger trace file
            dstd::Path trace_file = create_test_trace_file(test_dir, 1000);

            // Small checkpoint size
            auto output = collect_metadata(hashed_input(trace_file)
                                               .with_checkpoint_size(100)
                                               .with_force_rebuild(true));

            // Verify
            CHECK(output.success == true);
            CHECK(output.valid_events == 1000);
            CHECK(output.size_mb > 0);
        }

        SUBCASE("Extended metadata fields") {
            const dstd::Path own_dir =
                dftu_utils_test::make_unique_test_path("metadata_no_index");
            REQUIRE(dstd::fs::create_directories(own_dir).has_value());
            dstd::Path trace_file = create_test_trace_file(own_dir, 100);

            auto output = collect_metadata(hashed_input(trace_file));

            // Verify extended metadata fields
            CHECK(output.success == true);
            CHECK(output.file_path == trace_file);
            CHECK(output.valid_events == 100);

            // Collecting metadata for a gzip trace builds its index.
            CHECK(output.format == common::ArchiveFormat::Gzip);
            CHECK(output.has_index == true);
            CHECK(output.compressed_size > 0);
            CHECK(output.uncompressed_size > 0);
            CHECK(output.compressed_size < output.uncompressed_size);
            CHECK(output.line_count == 100);
            CHECK(output.error_message.empty());
        }

        // Clean up
        dstd::fs::remove_all(test_dir).has_value();
    }

    TEST_CASE("MetadataCollector - each comma layout gives one event hash") {
        const dstd::Path dir =
            dftu_utils_test::make_unique_test_path("metadata_comma");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::String a =
            R"({"id":1,"pid":1,"tid":1,"name":"read","cat":"IO","ph":2,"ts":1,"dur":1})";
        const dstd::String b =
            R"({"id":2,"pid":1,"tid":1,"name":"write","cat":"IO","ph":2,"ts":2,"dur":1})";
        const dstd::String layouts[] = {
            "[\n" + a + "\n" + b + "\n]\n",
            "[\n" + a + ",\n" + b + "\n]\n",
            "[\n" + a + "\n," + b + "\n]\n",
        };
        dstd::Vector<std::size_t> hashes;
        for (std::size_t i = 0; i < 3; ++i) {
            CAPTURE(i);
            const dstd::Path file = dftu_utils_test::write_gz_trace(
                dstd::PathView(dir) /
                    (dstd::String("t") + dstd::to_string(i) + ".pfw.gz"),
                layouts[i]);
            auto output = collect_metadata(hashed_input(file));
            CHECK(output.success);
            CHECK(output.valid_events == 2);
            hashes.push_back(output.event_hash);
        }
        CHECK(hashes[1] == hashes[0]);
        CHECK(hashes[2] == hashes[0]);
        dstd::fs::remove_all(dir).has_value();
    }

    TEST_CASE("MetadataCollector - Extended fields for compressed files") {
        // Create temp directory
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_metadata_compressed");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        SUBCASE("Compressed file with index - extended metadata") {
            dstd::Path gz_file = create_test_trace_file(test_dir, 50);
            REQUIRE(dstd::fs::exists(gz_file).value());

            // Create input with index
            dstd::Path index_path = internal::determine_index_path(gz_file);
            auto input =
                MetadataCollectorUtilityInput::from_file(dstd::Path(gz_file))
                    .with_index(index_path)
                    .with_checkpoint_size(1024 * 1024)  // 1MB
                    .with_force_rebuild(true)
                    .with_compute_hash(true);

            // Process
            MetadataCollectorUtility collector;
            auto output = dftu_utils_test::ok(collector(input).get());

            // Verify basic fields
            CHECK(output.success == true);
            CHECK(output.file_path == gz_file);
            CHECK(output.valid_events > 0);

            // Verify extended fields for compressed files
            CHECK(output.format == common::ArchiveFormat::Gzip);
            CHECK(output.has_index == true);
            CHECK(output.index_valid == true);
            CHECK(output.index_path == index_path);
            CHECK(output.compressed_size > 0);
            CHECK(output.uncompressed_size > 0);
            CHECK(output.compressed_size <
                  output.uncompressed_size);  // Should be compressed
            CHECK(output.line_count == 50);
            CHECK(output.checkpoint_size > 0);
            CHECK(output.error_message.empty());

            // Verify index file was created
            CHECK(dstd::fs::exists(index_path).value());
        }

        SUBCASE("Reuse existing index") {
            dstd::Path gz_file = create_test_trace_file(test_dir, 25);

            dstd::Path index_path = internal::determine_index_path(gz_file);

            // First run - build index
            {
                auto input = MetadataCollectorUtilityInput::from_file(
                                 dstd::Path(gz_file))
                                 .with_index(index_path)
                                 .with_force_rebuild(true)
                                 .with_compute_hash(true);

                MetadataCollectorUtility collector;
                auto output = dftu_utils_test::ok(collector(input).get());

                CHECK(output.success == true);
                CHECK(output.has_index == true);
                CHECK(output.index_valid == true);
                CHECK(dstd::fs::exists(index_path).value());
            }

            // Second run - reuse index (no force rebuild)
            {
                auto input = MetadataCollectorUtilityInput::from_file(
                                 dstd::Path(gz_file))
                                 .with_index(index_path)
                                 .with_force_rebuild(false)
                                 .with_compute_hash(true);

                MetadataCollectorUtility collector;
                auto output = dftu_utils_test::ok(collector(input).get());

                CHECK(output.success == true);
                CHECK(output.has_index == true);
                CHECK(output.index_valid == true);
                CHECK(output.format == common::ArchiveFormat::Gzip);
                CHECK(output.line_count == 25);
            }
        }

        // Clean up
        dstd::fs::remove_all(test_dir).has_value();
    }

    TEST_CASE(
        "MetadataCollector - force rebuild keeps the other index entries") {
        const dstd::Path dir =
            dftu_utils_test::make_unique_test_path("metadata_keep_entries");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::Path gz_file = create_test_trace_file(dir, 25);
        const dstd::Path root = internal::determine_index_path(gz_file);

        auto first =
            MetadataCollectorUtilityInput::from_file(dstd::Path(gz_file))
                .with_index(root)
                .with_force_rebuild(true);
        MetadataCollectorUtility collector;
        REQUIRE(dftu_utils_test::ok(collector(first).get()).success);

        REQUIRE(dstd::fs::create_directories(dstd::Path(root) / "rollups")
                    .has_value());
        REQUIRE(dstd::fs::create_directories(dstd::Path(root) / "views" / "x")
                    .has_value());
        dftu_utils_test::FileOut(dstd::Path(root) / "rollups" / "marker")
            << "r";
        dftu_utils_test::FileOut(dstd::Path(root) / "views" / "x" / "marker")
            << "v";
        dftu_utils_test::FileOut(dstd::Path(root) / "store" / "stale_marker")
            << "s";

        auto second =
            MetadataCollectorUtilityInput::from_file(dstd::Path(gz_file))
                .with_index(root)
                .with_force_rebuild(true);
        const auto output = dftu_utils_test::ok(collector(second).get());
        CHECK(output.success);
        CHECK(output.line_count == 25);
        CHECK(
            dstd::fs::exists(dstd::Path(root) / "rollups" / "marker").value());
        CHECK(dstd::fs::exists(dstd::Path(root) / "views" / "x" / "marker")
                  .value());
        CHECK_FALSE(
            dstd::fs::exists(dstd::Path(root) / "store" / "stale_marker")
                .value());
        dstd::fs::remove_all(dir).discard();
    }

    TEST_CASE("MetadataCollector - Invalid inputs") {
        SUBCASE("Non-existent file") {
            auto input = MetadataCollectorUtilityInput::from_file(
                dstd::Path("/non/existent/file.trace"));

            MetadataCollectorUtility collector;
            MetadataCollectorUtilityOutput output;
            auto result = collector(input).get();
            if (result.has_value()) output = std::move(*result);

            CHECK(output.success == false);
            CHECK(output.valid_events == 0);
        }

        SUBCASE("Empty trace file") {
            dstd::Path test_dir =
                dftu_utils_test::make_unique_test_path("test_metadata_empty");
            REQUIRE(dstd::fs::create_directories(test_dir).has_value());

            dstd::Path empty_file = dstd::PathView(test_dir) / "empty.trace";
            dftu_utils_test::FileOut ofs(empty_file);
            ofs.close();

            auto input = MetadataCollectorUtilityInput::from_file(empty_file);

            MetadataCollectorUtility collector;
            auto output = dftu_utils_test::ok(collector(input).get());

            // Empty file should still succeed but with 0 events
            CHECK(output.file_path == empty_file.str());
            CHECK(output.valid_events == 0);
            CHECK(output.size_mb == 0);

            dstd::fs::remove_all(test_dir).discard();
        }
    }
}

TEST_SUITE("MetadataCollectorRoot") {
    TEST_CASE(
        "fresh files of one root are checked alongside a reader, and a "
        "build waits for readers") {
        const dstd::Path dir =
            dftu_utils_test::make_unique_test_path("test_metadata_root");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::Path index_path = dstd::PathView(dir) / "root.dftindex";
        constexpr int FILES = 8;

        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < FILES; ++i) {
            const dstd::Path sub =
                dstd::PathView(dir) / (dstd::String("f") + dstd::to_string(i));
            REQUIRE(dstd::fs::create_directories(sub).has_value());
            files.push_back(create_test_trace_file(sub, 20 + i));
        }
        auto collect = [&](dstd::PathView file) {
            MetadataCollectorUtility collector;
            return collector(MetadataCollectorUtilityInput::from_file(
                                 dstd::Path(file))
                                 .with_index(index_path))
                .get();
        };
        for (const auto& file : files)
            REQUIRE(dftu_utils_test::ok(collect(file)).success);

        // The collector keys the root by its normalized path.
        auto root = internal::index_root(
            trace::index::normalize_index_root(index_path.str()));
        // Forget what this process saw, so each check reads the index.
        {
            std::lock_guard<std::mutex> lock(root->current_mutex);
            root->current.clear();
        }
        // Another reader of the root, such as a freshness check in flight.
        REQUIRE(root->gate.try_acquire(1));

        for (int i = 0; i < FILES; ++i) {
            auto future = std::async(std::launch::async, collect, files[i]);
            REQUIRE(future.wait_for(std::chrono::seconds(10)) ==
                    std::future_status::ready);
            const auto out = dftu_utils_test::ok(future.get());
            CHECK(out.success);
            CHECK(out.line_count == static_cast<std::size_t>(20 + i));
        }

        const dstd::Path sub = dstd::PathView(dir) / "new";
        REQUIRE(dstd::fs::create_directories(sub).has_value());
        const dstd::Path fresh = create_test_trace_file(sub, 7);
        auto build = std::async(std::launch::async, collect, fresh);
        CHECK(build.wait_for(std::chrono::milliseconds(300)) ==
              std::future_status::timeout);
        root->gate.release(1);
        REQUIRE(build.wait_for(std::chrono::seconds(10)) ==
                std::future_status::ready);
        const auto built = dftu_utils_test::ok(build.get());
        CHECK(built.success);
        CHECK(built.line_count == 7);

        dstd::fs::remove_all(dir).discard();
    }
}
