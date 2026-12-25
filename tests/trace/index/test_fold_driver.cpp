// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/build/parser_cache.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>

using namespace dftracer::utils;

namespace {

dstd::Path write_trace(dstd::PathView dir, int n, int events) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < events; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":{},\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "f{}_{}\",\"size\":{}}}\n">(out, i, 1 + n % 7, 1000 + i * 10, n,
                                        i % 17, i % 4096);
    out += "]\n";
    const dstd::Path gz = dir / (dstd::String("t") +
                                 dstd::String(dstd::to_string(n)) + ".pfw.gz");
    return dftu_utils_test::write_gz_trace(gz, out);
}

}  // namespace

TEST_SUITE("IndexFoldDriver") {
    // A buffer a fold still held when its driver closed would be freed under
    // another driver's pool, leaving live bytes in one pool and a negative
    // count in another. The drivers of a build share one pool.
    TEST_CASE("fold buffer pools close with no live bytes over many files") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < 256; ++i)
            files.emplace_back(write_trace(env.dir(), i, 300));

        const auto result = build_batch_helpers::run_batch_build(
            8, "fold-buffer-pools", files, env.dir() / "idx",
            [](trace::index::build::IndexBuildBatchConfig& config) {
                config.parallelism = 8;
            });

        REQUIRE(result.indexed == files.size());
        CHECK_FALSE(memory::detail::Manager::get().leaked());
    }

    // The carried line and another long line share a piece, but the parser
    // reads one line at a time: it grows to the longer of them, not to both.
    TEST_CASE("a carried line and a long line need the room of the longer") {
        using trace::index::build::dom_parser_bytes;
        using trace::index::build::ParseGate;
        constexpr std::size_t CARRIED = std::size_t{2} << 20;
        constexpr std::size_t OTHER = std::size_t{896} << 10;
        auto line = [](std::size_t bytes) {
            dstd::String out =
                "{\"ph\":1,\"name\":\"big\",\"cat\":\"C\",\"pid\":1,"
                "\"tid\":1,\"ts\":1,\"dur\":1,\"args\":{\"blob\":\"";
            out.append(bytes - out.size() - 4, 'x');
            out += "\"}}\n";
            return out;
        };
        const dstd::String text = line(CARRIED) + line(OTHER);
        const std::uint64_t piece = ParseGate::piece_bytes(text.size());
        const std::uint64_t cap =
            piece + dom_parser_bytes(CARRIED) + dom_parser_bytes(OTHER) / 2;
        REQUIRE(cap < piece + dom_parser_bytes(CARRIED + OTHER) - CARRIED);
        const auto charge = dstd::make_shared<trace::index::FileCharge>(cap);
        dstd::StringIntern intern;
        trace::index::build::IndexFoldDriver driver(
            intern, {}, dstd::Path("f.pfw.gz"), dstd::Path("idx"));
        driver.charge_to(charge);
        const std::size_t cut = CARRIED - 64;
        dftu_utils_test::ok(dftu_utils_test::run_here(
            [&]() -> coro::CoroTask<dstd::Result<void>> {
                const dstd::StringView all(text);
                auto fed = co_await driver.on_chunk(all.substr(0, cut), 0);
                if (!fed) co_return fed;
                fed = co_await driver.on_chunk(all.substr(cut), 0);
                if (!fed) co_return fed;
                co_return co_await driver.flush();
            }()));
        driver.seal();
    }
}
