// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/fileio/parallel/merge.h>
#include <doctest/doctest.h>
#include <fileio/parallel/writer_support.h>
#include <small_files.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace dftracer::utils::fileio::parallel;

using writer_test::chunk;
using writer_test::footer;
using writer_test::header;
using writer_test::run_writes;
using writer_test::sv;
using writer_test::tmp_path;
using writer_test::Write;

namespace {

void cleanup(dstd::Span<const dstd::Path> paths) {
    for (const auto& p : paths) std::remove(p.c_str());
}

}  // namespace

TEST_CASE("ShardedWriter - one shard per worker with header/footer placement") {
    dstd::Path base = tmp_path("test_sharded_basic");
    dstd::Vector<dstd::Path> expected = {
        dftu_utils_test::with_suffix(base, ".shard_0"),
        dftu_utils_test::with_suffix(base, ".shard_1"),
        dftu_utils_test::with_suffix(base, ".shard_2")};
    cleanup(expected);

    dstd::Vector<dstd::Path> paths;
    const Write writes[] = {header(sv("HDR\n")), chunk(0, sv("A\n")),
                            chunk(1, sv("B\n")), chunk(2, sv("C\n")),
                            footer(sv("END\n"))};
    CHECK(run_writes(make_sharded_writer, base, {.workers = 3, .paths = &paths},
                     writes, "sharded_basic") == 0);

    REQUIRE(paths.size() == 3);
    CHECK(paths == expected);

    CHECK(dftu_utils_test::read_text(paths[0]) ==
          "HDR\nA\n");  // header + worker 0
    CHECK(dftu_utils_test::read_text(paths[1]) == "B\n");
    CHECK(dftu_utils_test::read_text(paths[2]) ==
          "C\nEND\n");  // worker 2 + footer

    cleanup(expected);
}

TEST_CASE("ShardedWriter - gzip_extension appends .gz to shard names") {
    dstd::Path base = tmp_path("test_sharded_gz");
    dstd::Vector<dstd::Path> expected = {
        dftu_utils_test::with_suffix(base, ".shard_0.gz"),
        dftu_utils_test::with_suffix(base, ".shard_1.gz")};
    cleanup(expected);

    dstd::Vector<dstd::Path> paths;
    const Write writes[] = {chunk(0, sv("X")), chunk(1, sv("Y"))};
    CHECK(run_writes(make_sharded_writer, base,
                     {.workers = 2, .gzip = true, .paths = &paths}, writes,
                     "sharded_gz") == 0);
    CHECK(paths == expected);
    for (const auto& p : expected) CHECK(dstd::fs::exists(p).value());
    cleanup(expected);
}

TEST_CASE("ShardedWriter - out-of-range worker_idx fails") {
    dstd::Path base = tmp_path("test_sharded_oor");
    const dstd::Path shard_files[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    cleanup(shard_files);

    Runtime runtime(2);
    auto task = [&]() -> CoroTask<int> {
        auto w = make_sharded_writer();
        auto opening = w->open(dstd::Path(base), 1, false, nullptr);
        auto open_result = co_await opening;
        if (open_result != 0) co_return 1;
        auto rc = co_await w->write_chunk(5, sv("oops"));
        co_await w->close();
        co_return rc == 0 ? 99 : 0;
    };
    CHECK(dftu_utils_test::ok(runtime.submit(task(), "sharded_oor").get()) ==
          0);
    const dstd::Path leftover[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    cleanup(leftover);
}

TEST_CASE("ShardedWriter - a chunk that fits in part is an error") {
    dstd::Path base = tmp_path("test_sharded_short");
    const Write writes[] = {chunk(0, sv("0123456789"))};
    {
        const dftu_utils_test::SmallFiles guard(4);
        CHECK(run_writes(make_sharded_writer, base, {}, writes,
                         "sharded_short") == 2);
    }
    const dstd::Path shards[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    CHECK(dftu_utils_test::read_text(shards[0]) == "0123");
    cleanup(shards);
}

TEST_CASE("merge_shards - joins the shards in order") {
    dstd::Path base = tmp_path("test_merge");
    const Write writes[] = {chunk(0, sv("one")), chunk(1, sv("two")),
                            chunk(2, sv("three"))};
    dstd::Vector<dstd::Path> paths;
    REQUIRE(run_writes(make_sharded_writer, base,
                       {.workers = 3, .paths = &paths}, writes, "merge") == 0);
    const auto merge = [&] {
        Runtime rt(2);
        return dftu_utils_test::ok(
            rt.submit(merge_shards(base.c_str(), paths)).get());
    };
    SUBCASE("all bytes fit") {
        CHECK(merge() == 0);
        CHECK(dftu_utils_test::read_text(base) == "onetwothree");
    }
    SUBCASE("a target that takes a part is an error") {
        const dftu_utils_test::SmallFiles guard(8);
        CHECK(merge() != 0);
    }
    cleanup(paths);
    std::remove(base.c_str());
}
