// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

// Move a freshly generated valid pfw.gz into `dir`.
dstd::String make_valid_pfw(dftu_utils_test::TestEnvironment& env,
                            const dstd::Path& dir, int event_count, int id) {
    auto gz = env.create_dft_test_gzip_file(event_count);
    if (gz.empty()) return "";
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Path dest = dir / ("trace_" + dstd::to_string(id) + ".pfw.gz");
    if (!dstd::fs::rename(gz, dest).has_value()) return "";
    return dstd::String(dest.str());
}

// Write a gzip .pfw.gz whose second event line is not valid JSON.
dstd::Path make_bad_pfw(const dstd::Path& dir, int id) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Path p = dir / ("bad_" + dstd::to_string(id) + ".pfw.gz");
    dstd::String content = "[\n";
    content +=
        "{\"name\":\"ok\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":1,\"ts\":1,"
        "\"dur\":1,\"ph\":1}\n";
    content += "{\"name\": this is not valid json\n";
    return dftu_utils_test::write_gz_trace(dstd::String(p.str()), content);
}

dstd::String find_validate_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_VALIDATE_PATH",
                                                "dftracer_validate");
}

// Run the binary, capture stdout, and report the exit code via *rc.
dstd::String run_validate_capture(dstd::String binary,
                                  dstd::Vector<dstd::String> args, int* rc) {
    return dftu_utils_test::run_process_capture(binary, args, false, rc);
}

bool contains(dstd::StringView hay, dstd::StringView needle) {
    return hay.find(needle) != dstd::String::npos;
}

// Runs the tool over `args`, which must exit with `code` and print `text`.
// Returns what it printed.
dstd::String expect_validate(dstd::StringView binary,
                             dstd::Vector<dstd::String> args, int code,
                             dstd::StringView text) {
    int rc = -1;
    dstd::String out = run_validate_capture(dstd::String(binary), args, &rc);
    CHECK(rc == code);
    CHECK(contains(out, text));
    return out;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("dftracer_validate") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(find_validate_binary(),
                                             "dftracer_validate",
                                             "DFTRACER_UTILS_VALIDATE_PATH");
    }

    TEST_CASE("valid files pass") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        dstd::Path work = dstd::Path(env.dir()) / "valid";
        REQUIRE(!make_valid_pfw(env, work, 30, 0).empty());
        REQUIRE(!make_valid_pfw(env, work, 20, 1).empty());

        const dstd::String out =
            expect_validate(binary, {dstd::String(work.str())}, 0, "2 passed");
        CHECK(contains(out, "0 failed"));
    }

    TEST_CASE("recursive parallel scan finds nested files") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        dstd::Path root = dstd::Path(env.dir()) / "nested";
        REQUIRE(!make_valid_pfw(env, root / "a", 10, 0).empty());
        REQUIRE(!make_valid_pfw(env, root / "b" / "c", 10, 1).empty());

        expect_validate(binary, {dftu_utils_test::cli_arg(root)}, 0,
                        "2 passed");
    }

    TEST_CASE("malformed file fails") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(1);
        REQUIRE(env.is_valid());
        auto bad = make_bad_pfw(dstd::Path(env.dir()) / "bad", 0);
        REQUIRE(!bad.empty());

        expect_validate(binary, {dftu_utils_test::cli_arg(bad)}, 1, "1 failed");
    }

    TEST_CASE("a trace with a comma before or after each record passes") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(1);
        REQUIRE(env.is_valid());
        const dstd::Path dir = dstd::Path(env.dir()) / "comma";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::String event =
            "{\"name\":\"ok\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":1,"
            "\"ts\":1,\"dur\":1,\"ph\":1}";
        const dstd::String after = "[\n" + event + ",\n" + event + "\n]\n";
        const dstd::String before = "[\n" + event + "\n," + event + "\n]\n";
        REQUIRE(!dftu_utils_test::write_gz_trace(
                     dstd::String((dir / "after.pfw.gz").str()), after)
                     .empty());
        REQUIRE(!dftu_utils_test::write_gz_trace(
                     dstd::String((dir / "before.pfw.gz").str()), before)
                     .empty());
        const dstd::String out = expect_validate(
            binary, {dftu_utils_test::cli_arg(dir)}, 0, "2 passed");
        CHECK(contains(out, "0 failed"));
    }

    TEST_CASE("a plain file named on the command line is reported") {
        auto binary = find_validate_binary();
        if (binary.empty()) return;
        dftu_utils_test::ScopedTestDir dir("dftu_test_validate_plain");
        const dstd::Path plain = dir.path() / "plain.pfw";
        {
            dftu_utils_test::FileOut ofs(plain);
            REQUIRE(static_cast<bool>(ofs));
            ofs << "[\n";
        }
        expect_validate(binary, {dstd::String(plain.str())}, 1, "1 failed");
    }

    TEST_CASE("no files is an error") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(1);
        REQUIRE(env.is_valid());
        dstd::Path empty = dstd::Path(env.dir()) / "empty";
        REQUIRE(dstd::fs::create_directories(empty).has_value());

        int rc = -1;
        run_validate_capture(binary, {dstd::String(empty.str())}, &rc);
        CHECK(rc == 1);
    }

    TEST_CASE("a file path validates a single file") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        auto f = make_valid_pfw(env, dstd::Path(env.dir()) / "single", 25, 0);
        REQUIRE(!f.empty());

        expect_validate(binary, {f}, 0, "1 passed");
    }

    TEST_CASE("--log-level flag accepted") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        auto f = make_valid_pfw(env, dstd::Path(env.dir()) / "loglvl", 10, 0);
        REQUIRE(!f.empty());

        int rc = -1;
        run_validate_capture(binary, {f, "--log-level", "debug"}, &rc);
        CHECK(rc == 0);
    }

    TEST_CASE("a path that holds a space reaches the tool whole") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        auto f =
            make_valid_pfw(env, dstd::Path(env.dir()) / "with space", 10, 0);
        REQUIRE(!f.empty());

        expect_validate(binary, {f}, 0, "1 passed");
    }

    TEST_CASE("an unknown flag exits with 1") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        int rc = -1;
        run_validate_capture(binary, {"--no-such-flag"}, &rc);
        CHECK(rc == 1);
    }

    TEST_CASE("a bad number exits with 1") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        int rc = -1;
        run_validate_capture(binary, {"--executor-threads", "many", "."}, &rc);
        CHECK(rc == 1);
    }

    TEST_CASE("--help and -v print and exit with 0") {
        auto binary = find_validate_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_validate");
        int rc = -1;
        auto help = run_validate_capture(binary, {"--help"}, &rc);
        CHECK(rc == 0);
        CHECK(contains(help, "Usage: dftracer_validate"));
        auto version = run_validate_capture(binary, {"-v"}, &rc);
        CHECK(rc == 0);
        CHECK(!version.empty());
    }
}
