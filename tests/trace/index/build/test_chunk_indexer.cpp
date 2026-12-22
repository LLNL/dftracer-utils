// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/build/corrupt_index.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::build;

static dstd::Pair<dstd::String, std::size_t> gzip_plain_trace(
    dstd::String plain_path) {
    std::size_t uncompressed_size = dstd::fs::file_size(plain_path).value();
    dstd::String gz_path = plain_path + ".gz";
    dftu_utils_test::compress_file_to_gzip(dstd::String(plain_path), gz_path);
    dstd::fs::remove(plain_path).discard();
    return {gz_path, uncompressed_size};
}

static ChunkIndexerInput make_input(dstd::PathView path,
                                    std::size_t uncompressed_size,
                                    const ChunkIndexerConfig& config) {
    ChunkIndexerInput input;
    input.with_file_path(dstd::Path(path))
        .with_index_path(dstd::Path(""))
        .with_checkpoint_size(uncompressed_size)
        .with_checkpoint_idx(0)
        .with_byte_range(0, uncompressed_size)
        .with_config(config)
        .with_batch_size(4 * 1024 * 1024);
    return input;
}

static void check_bloom_has(const ChunkIndexerOutput& output,
                            dstd::StringView dim,
                            dstd::Span<const dstd::StringView> values) {
    const auto& bloom = output.bloom_filters.at(dstd::String(dim));
    for (const auto value : values) {
        CAPTURE(dim);
        CAPTURE(value);
        CHECK(bloom.possibly_contains(value));
    }
}

static void check_bloom_has_ints(const ChunkIndexerOutput& output,
                                 dstd::StringView dim,
                                 dstd::Span<const std::int64_t> values) {
    const auto& bloom = output.bloom_filters.at(dstd::String(dim));
    for (const auto value : values) {
        CAPTURE(dim);
        CAPTURE(value);
        CHECK(bloom.possibly_contains_hashed(
            dftracer::utils::dstd::hash::value_hash_int64(value)));
    }
}

static void check_bloom_present(const ChunkIndexerOutput& output,
                                dstd::Span<const dstd::StringView> dims) {
    for (const auto dim : dims) {
        CAPTURE(dim);
        CHECK(output.bloom_filters.count(dstd::String(dim)) == 1);
    }
}

// Helper to create a test trace file (plain text), then compress to gzip.
// Returns the .gz path and the uncompressed size.
static dstd::Pair<dstd::String, std::size_t> create_test_trace_gz(
    dstd::PathView dir, int event_count) {
    dstd::Path plain_path = dir / "test_index.trace";
    {
        dftu_utils_test::FileOut ofs(plain_path);

        // Metadata events
        ofs << R"({"name":"HH","ph":4,"args":{"hhash":"abc123","name":"testhost","value":"abc123"}})"
            << "\n";
        ofs << R"({"name":"FH","ph":4,"args":{"hhash":"abc123","name":"./data/file.h5","value":"def456"}})"
            << "\n";
        ofs << R"({"name":"SH","ph":4,"args":{"hhash":"abc123","name":"my_app","value":"ghi789"}})"
            << "\n";

        // Regular events
        for (int i = 0; i < event_count; ++i) {
            std::uint64_t ts = 1000000 + static_cast<std::uint64_t>(i * 1000);
            int dur = 100 + i * 10;
            const char* names[] = {"read", "write", "open", "close"};
            const char* cats[] = {"POSIX", "storage"};

            ofs << R"({"name":")" << names[i % 4] << R"(","cat":")"
                << cats[i % 2] << R"(","pid":)" << (1000 + i % 3)
                << R"(,"tid":)" << (2000 + i % 2) << R"(,"ts":)" << ts
                << R"(,"dur":)" << dur << R"(,"ph":1)"
                << R"(,"args":{"hhash":"abc123","fhash":"def456")"
                << R"(,"level":)" << (i % 5) << R"(,"io":{"size":)"
                << (1024 * (i + 1)) << R"(}})"
                << R"(})" << "\n";
        }

        ofs.close();
    }

    return gzip_plain_trace(dstd::String(plain_path.str()));
}

TEST_SUITE("ChunkIndexer") {
    TEST_CASE("ChunkIndexer - Process trace with metadata and events") {
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_chunk_indexer");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        auto [trace_file, uncompressed_size] =
            create_test_trace_gz(test_dir, 50);

        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = 100;
        config.false_positive_rate = 0.01;

        const auto input = make_input(trace_file, uncompressed_size, config);

        ChunkIndexer indexer;
        auto output = dftu_utils_test::ok(indexer(input).get());

        CHECK(output.events_processed == 50);
        CHECK(output.checkpoint_idx == 0);

        // Verify bloom filters exist for default dimensions
        const dstd::StringView dims[] = {"name", "cat",   "pid",
                                         "tid",  "hhash", "fhash"};
        check_bloom_present(output, dims);

        // Verify bloom filter contents
        const dstd::StringView names[] = {"read", "write", "open", "close"};
        check_bloom_has(output, "name", names);
        const dstd::StringView cats[] = {"POSIX", "storage"};
        check_bloom_has(output, "cat", cats);

        // Verify hash bloom contains hash values
        const dstd::StringView hhash[] = {"abc123"};
        check_bloom_has(output, "hhash", hhash);
        const dstd::StringView fhash[] = {"def456"};
        check_bloom_has(output, "fhash", fhash);

        // Verify statistics
        CHECK(output.statistics.total_events == 50);
        CHECK(output.statistics.category_counts.count("POSIX") == 1);
        CHECK(output.statistics.category_counts.count("storage") == 1);
        CHECK(output.statistics.name_counts.count("read") == 1);
        CHECK(output.statistics.duration_count == 50);

        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE("ChunkIndexer - Extra dimensions with nested keys") {
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_chunk_indexer_extra");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        auto [trace_file, uncompressed_size] =
            create_test_trace_gz(test_dir, 20);

        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = 100;
        config.false_positive_rate = 0.01;
        // Test arbitrary nested key access
        config.extra_dimensions = {"level", "io.size"};

        const auto input = make_input(trace_file, uncompressed_size, config);

        ChunkIndexer indexer;
        auto output = dftu_utils_test::ok(indexer(input).get());

        CHECK(output.events_processed == 20);

        // Extra dimensions should have bloom filters
        const dstd::StringView extra[] = {"level", "io.size"};
        check_bloom_present(output, extra);

        // Level values are 0-4
        const std::int64_t levels[] = {0, 1, 4};
        check_bloom_has_ints(output, "level", levels);

        // io.size values: 1024, 2048, ...
        const std::int64_t sizes[] = {1024, 2048};
        check_bloom_has_ints(output, "io.size", sizes);

        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE("ChunkIndexer - Events missing some fields") {
        dstd::Path test_dir = dftu_utils_test::make_unique_test_path(
            "test_chunk_indexer_missing");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        dstd::Path plain_path = dstd::PathView(test_dir) / "test_sparse.trace";
        {
            dftu_utils_test::FileOut ofs(plain_path);
            // Event without fhash (not all events are I/O)
            ofs << R"({"name":"compute","cat":"APP","pid":1,"tid":1,"ts":1000,"dur":500,"ph":1,"args":{"hhash":"abc123"}})"
                << "\n";
            // Event with fhash
            ofs << R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":2000,"dur":100,"ph":1,"args":{"hhash":"abc123","fhash":"def456"}})"
                << "\n";
            ofs.close();
        }

        auto [gz_path, uncompressed_size] =
            gzip_plain_trace(dstd::String(plain_path.str()));

        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = 100;

        const auto input = make_input(gz_path, uncompressed_size, config);

        ChunkIndexer indexer;
        auto output = dftu_utils_test::ok(indexer(input).get());

        CHECK(output.events_processed == 2);
        CHECK(output.bloom_filters.at("fhash").possibly_contains("def456"));
        CHECK(output.statistics.total_events == 2);

        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE("ChunkIndexer - A loose pid or tid stores no bloom") {
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_chunk_indexer_loose");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        dstd::Path plain_path = dstd::PathView(test_dir) / "loose.trace";
        {
            dftu_utils_test::FileOut ofs(plain_path);
            // A scan matches pid 77.5 by pid > 77 and tid -8 by tid < 0; the
            // reads below give 0 for them.
            ofs << R"({"name":"read","cat":"POSIX","pid":77.5,"tid":5,"ts":1000,"dur":5,"ph":1,"args":{}})"
                << "\n";
            ofs << R"({"name":"read","cat":"POSIX","pid":3,"tid":-8,"ts":2000,"dur":5,"ph":1,"args":{}})"
                << "\n";
            ofs.close();
        }
        auto [gz_path, uncompressed_size] =
            gzip_plain_trace(dstd::String(plain_path.str()));

        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = 100;
        ChunkIndexer indexer;
        auto output = dftu_utils_test::ok(
            indexer(make_input(gz_path, uncompressed_size, config)).get());

        CHECK(output.events_processed == 2);
        CHECK(output.bloom_filters.count("pid") == 0);
        CHECK(output.bloom_filters.count("tid") == 0);
        REQUIRE(output.skipped_blooms.size() == 2);
        CHECK(output.skipped_blooms[0] == "pid");
        CHECK(output.skipped_blooms[1] == "tid");
        const dstd::StringView names[] = {"read"};
        check_bloom_has(output, "name", names);

        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE(
        "ChunkIndexer - A whole number spelled with a fraction or an "
        "exponent keeps the bloom") {
        dstd::Path test_dir =
            dftu_utils_test::make_unique_test_path("test_chunk_indexer_whole");
        REQUIRE(dstd::fs::create_directories(test_dir).has_value());

        dstd::Path plain_path = dstd::PathView(test_dir) / "whole.trace";
        {
            dftu_utils_test::FileOut ofs(plain_path);
            ofs << R"({"name":"read","cat":"POSIX","pid":7.7e1,"tid":5,"ts":1e3,"dur":5.0,"ph":1,"args":{}})"
                << "\n";
            ofs << R"({"name":"read","cat":"POSIX","pid":3,"tid":8.0,"ts":2000,"dur":5,"ph":1,"args":{}})"
                << "\n";
            ofs.close();
        }
        auto [gz_path, uncompressed_size] =
            gzip_plain_trace(dstd::String(plain_path.str()));

        ChunkIndexerConfig config;
        config.expected_entries_per_chunk = 100;
        ChunkIndexer indexer;
        auto output = dftu_utils_test::ok(
            indexer(make_input(gz_path, uncompressed_size, config)).get());

        CHECK(output.events_processed == 2);
        CHECK(output.skipped_blooms.empty());
        const std::int64_t pids[] = {77, 3};
        const std::int64_t tids[] = {5, 8};
        check_bloom_has_ints(output, "pid", pids);
        check_bloom_has_ints(output, "tid", tids);
        CHECK(output.statistics.min_timestamp_us == 1000);
        CHECK(output.statistics.duration_count == 2);

        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE("ChunkIndexer - A value with no hash stores no bloom") {
        // A scan with no index matches these rows (`level == ""`, `level >
        // 1e300`, `level is null`, `level.a == 5`), and a bloom of the hashed
        // values would prune them.
        const dstd::StringView values[] = {"[5]", R"({"a":5})", "null", R"("")",
                                           "1e400"};
        for (const dstd::StringView value : values) {
            CAPTURE(value);
            dstd::Path test_dir = dftu_utils_test::make_unique_test_path(
                "test_chunk_indexer_nohash");
            REQUIRE(dstd::fs::create_directories(test_dir).has_value());
            dstd::Path plain_path = dstd::PathView(test_dir) / "nohash.trace";
            {
                dftu_utils_test::FileOut ofs(plain_path);
                ofs << R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":5,"ph":1,"args":{"level":3,"io":{"size":4}}})"
                    << "\n";
                ofs << R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":2,"dur":5,"ph":1,"args":{"level":)"
                    << value << R"(,"io":{"size":)" << value << "}}}\n";
                ofs.close();
            }
            auto [gz_path, uncompressed_size] =
                gzip_plain_trace(dstd::String(plain_path.str()));

            ChunkIndexerConfig config;
            config.expected_entries_per_chunk = 100;
            config.extra_dimensions = {"level", "io.size"};
            ChunkIndexer indexer;
            auto output = dftu_utils_test::ok(
                indexer(make_input(gz_path, uncompressed_size, config)).get());

            CHECK(output.events_processed == 2);
            for (const dstd::StringView dim : {"level", "io.size"}) {
                CAPTURE(dim);
                CHECK(output.bloom_filters.count(dstd::String(dim)) == 0);
                CHECK(std::count(output.skipped_blooms.begin(),
                                 output.skipped_blooms.end(), dim) == 1);
            }
            dstd::fs::remove_all(test_dir).discard();
        }
    }

    TEST_CASE("ChunkIndexer - A missing file is an error") {
        dstd::String test_dir = "test_chunk_indexer_missing";
        dstd::fs::create_directories(test_dir).discard();
        ChunkIndexerConfig config;
        ChunkIndexerInput input;
        input.with_file_path((dstd::PathView(test_dir) / "absent.pfw.gz").str())
            .with_index_path(dstd::Path(""))
            .with_checkpoint_size(1024)
            .with_checkpoint_idx(0)
            .with_byte_range(0, 1024)
            .with_config(config)
            .with_batch_size(4 * 1024);

        ChunkIndexer indexer;
        const auto result = indexer(input).get();
        CHECK_FALSE(result.has_value());
        dstd::fs::remove_all(test_dir).discard();
    }

    TEST_CASE("ChunkIndexerConfig - stats_share outside (0, 1] is an error") {
        ChunkIndexerConfig config;
        CHECK(config.validate().has_value());
        for (double bad : {0.0, -0.1, 1.5}) {
            CAPTURE(bad);
            config.stats_share = bad;
            const auto rejected = config.validate();
            dftu_utils_test::expect_error(rejected,
                                          common::ErrorCode::InvalidArgument);
            CHECK(
                dstd::String(rejected.error().message()).find("stats_share") !=
                dstd::String::npos);
        }
        config.stats_share = 1.0;
        CHECK(config.validate().has_value());
    }
}

TEST_CASE("corrupt_index_message names every index directory") {
    dstd::Set<dstd::Path> roots;
    roots.insert(dstd::Path("/idx/a"));
    roots.insert(dstd::Path("/idx/b"));
    CHECK(corrupt_index_message(roots, "bad page", false) ==
          "the index at /idx/a, /idx/b is corrupt (bad page); delete that "
          "directory and build the index again");
    CHECK(corrupt_index_message(roots, "bad page", true) ==
          "the index at /idx/a, /idx/b is corrupt and clearing its "
          "aggregation tier did not repair it (bad page); delete that "
          "directory and build the index again");
}
