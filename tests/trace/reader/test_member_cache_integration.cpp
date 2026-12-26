// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <sys/wait.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>
#include <trace/reader/member_cache_helpers.h>
#include <trace/views/indexed_files_helpers.h>
#include <unistd.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::build;
using gzip_member_helpers::make_rechunk_case;
using member_cache_helpers::make_trace;
using member_cache_helpers::read_line_count;

namespace {}  // namespace

TEST_SUITE("member_cache_integration") {
    TEST_CASE("cached reads match uncached, and coalesce decodes") {
        const int n = 4000;
        const auto at =
            make_rechunk_case("mcache", "src.pfw.gz", make_trace(n));
        const dstd::Path& src = at.src;
        const dstd::Path& gz = at.gz;
        const dstd::Path& index_dir = at.index_dir;
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            auto rechunking = fileio::compress::gzip_rechunk_to_members(
                src, gz, /*member_size=*/4096, /*level=*/6);
            dftu_utils_test::ok(co_await rechunking);
            co_return;
        });
        {
            dftu_utils_test::run_coro(
                [&](coro::Scope&) -> coro::CoroTask<void> {
                    auto config = dstd::make_shared<IndexBuildBatchConfig>();
                    config->file_paths = {gz};
                    config->index_dir = index_dir;
                    auto r = co_await BatchBuilder::process(std::move(config));
                    REQUIRE(r.indexed + r.skipped == 1);
                    co_return;
                });
        }

        // Baseline before the cache is configured (plain per-reader decode).
        REQUIRE(trace::reader::internal::global_member_decode_cache() ==
                nullptr);
        const std::int64_t baseline = read_line_count(gz, index_dir);
        CHECK(baseline >= n);  // n events plus the leading "[" line

        // Enable the process cache and read the same file concurrently.
        trace::reader::internal::configure_global_member_decode_cache(
            256ull * 1024 * 1024);
        auto* cache = trace::reader::internal::global_member_decode_cache();
        REQUIRE(cache != nullptr);
        const auto before = cache->stats();

        const int readers = 16;
        dstd::Vector<std::int64_t> counts(readers, 0);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            dstd::Vector<coro::CoroTask<std::int64_t>> tasks;
            tasks.reserve(readers);
            for (int r = 0; r < readers; ++r) {
                tasks.push_back(
                    [](dstd::Path gzp,
                       dstd::Path idxp) -> coro::CoroTask<std::int64_t> {
                        trace::reader::TraceReader reader(
                            trace::reader::TraceReaderConfig{std::move(gzp),
                                                             std::move(idxp)});
                        auto gen = dftu_utils_test::ok_items(
                            reader.read_lines(trace::reader::ReadConfig{}));
                        std::int64_t c = 0;
                        while (true) {
                            auto has_next = co_await gen.next();
                            if (!has_next) break;
                            ++c;
                        }
                        co_return c;
                    }(gz, index_dir));
            }
            auto out = co_await coro::when_all(std::move(tasks));
            for (int r = 0; r < readers; ++r) counts[r] = out[r];
            co_return;
        });

        // Equivalence: every cached reader sees exactly the baseline lines.
        for (int r = 0; r < readers; ++r) CHECK(counts[r] == baseline);

        const auto after = cache->stats();
        const std::uint64_t reqs = after.requests - before.requests;
        const std::uint64_t decs = after.decodes - before.decodes;
        MESSAGE("member requests=" << reqs << " decodes=" << decs
                                   << " (readers=" << readers << ")");
        // Coalescing: far fewer decodes than requests. Without the cache this
        // would be `readers` full decodes of every member.
        CHECK(reqs > 0);
        CHECK(decs < reqs);
        CHECK(decs * 2 < reqs);

        auto stream_reader =
            dftu_utils_test::ok(trace::reader::internal::ReaderFactory::create(
                gz, trace::internal::determine_index_path(gz, index_dir)));
        const auto expected = make_trace(n);
        dstd::String data(expected.size(), ' ');
        const auto end = data.size();
        REQUIRE(dftu_utils_test::ok(
                    stream_reader->read(0, end, data.data(), 4096)) == 4096);
        const pid_t child = ::fork();
        if (child == 0) {
            ::alarm(dftu_utils_test::SLOW_BUILD ? 120 : 30);
            if (trace::reader::internal::global_member_decode_cache())
                dftu_utils_test::exit_forked_child(2);
            const auto next =
                stream_reader->read(4096, end, data.data() + 4096, end - 4096);
            dftu_utils_test::exit_forked_child(
                next && *next == end - 4096 && data == expected ? 0 : 1);
        }
        REQUIRE(child > 0);
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        CHECK_MESSAGE(status == 0, "child wait status ", status);

        const auto large = at.dir / "large.pfw.gz";
        gzip_member_helpers::write_single_member(large, make_trace(40000));
        const dstd::Vector<dstd::Path> files{src, large};
        trace::index::IndexerOptions opts;
        opts.index_dir = at.dir / "other-index";
        opts.checkpoint_size = 8u << 20;
        const auto index = indexed_files_helpers::index_files(files, opts);
        trace::AggQuery query;
        query.config = opts.aggregation;
        query.by_file = true;
        query.sources.push_back({index, files, {}, {}});
        const auto initial = cache->stats();
        const auto result = dftu_utils_test::ok(
            default_runtime().submit(trace::run_agg_query(query)).get());
        REQUIRE(result.stats.chunks_reread == 2);
        CHECK(cache->stats().requests == initial.requests);
        for (int i = 0; i < 2; ++i) {
            auto reader = dftu_utils_test::ok(
                trace::reader::internal::ReaderFactory::create(large, index));
            char byte = 0;
            REQUIRE(dftu_utils_test::ok(reader->read(0, 1, &byte, 1)) == 1);
            CHECK(byte == '[');
        }
        CHECK(cache->stats().hits == initial.hits + 1);

        dstd::fs::remove_all(at.dir).discard();
    }
}
