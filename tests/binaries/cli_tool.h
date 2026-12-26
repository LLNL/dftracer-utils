// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_CLI_TOOL_H
#define DFTRACER_UTILS_TESTS_BINARIES_CLI_TOOL_H

#include <binaries/process_result.h>
#include <binaries/temp_dir.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

#include <cstdlib>

/// Ends a test case with a note when the tool under test is not built.
#define DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, tool_name) \
    if ((binary).empty()) {                                   \
        MESSAGE(tool_name " binary not found, skipping.");    \
        return;                                               \
    }                                                         \
    static_assert(true)

namespace dftu_utils_test {

/// The body of a "binary exists" case: notes when the tool is not built.
inline void check_binary_exists(dftracer::utils::dstd::StringView binary,
                                dftracer::utils::dstd::StringView tool,
                                dftracer::utils::dstd::StringView path_env) {
    if (binary.empty()) {
        MESSAGE(tool, " binary not found, skipping. Set ", path_env,
                " env to specify location.");
        return;
    }
    CHECK(!binary.empty());
}

/// `text` holds `needle`.
inline bool has(dftracer::utils::dstd::StringView text,
                dftracer::utils::dstd::StringView needle) {
    return text.find(needle) != dftracer::utils::dstd::String::npos;
}

/// Each of `needles` appears in `text`; the one that does not names itself.
inline void check_all(
    dftracer::utils::dstd::StringView text,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> needles) {
    for (const dftracer::utils::dstd::String& needle : needles) {
        CAPTURE(needle);
        CHECK(has(text, needle));
    }
}

/// Moves `produced`, a trace the env just made, to `<dir>/trace_<id><ext>`,
/// `dir` being the env folder when empty. Returns the new path, or an empty
/// path when the env made no trace.
inline dftracer::utils::dstd::Path place_trace(
    TestEnvironment& env, dftracer::utils::dstd::PathView produced, int id,
    dftracer::utils::dstd::StringView ext,
    dftracer::utils::dstd::PathView dir = {}) {
    if (produced.empty()) return {};

    const dftracer::utils::dstd::Path path =
        (dir.empty() ? env.dir().view() : dir) /
        dftracer::utils::dstd::fmt<"trace_{}{}">(id, ext);
    REQUIRE(dftracer::utils::dstd::fs::rename(produced, path).has_value());
    return path;
}

/// A fresh dftracer trace of `event_count` events as `<dir>/trace_<id>.pfw.gz`.
inline dftracer::utils::dstd::Path create_pfw_gz(
    TestEnvironment& env, int event_count, int id,
    dftracer::utils::dstd::PathView dir = {}) {
    return place_trace(env, env.create_dft_test_gzip_file(event_count), id,
                       ".pfw.gz", dir);
}

/// A fresh uncompressed dftracer trace as `<env dir>/trace_<id>.pfw`.
inline dftracer::utils::dstd::Path create_plain_pfw(TestEnvironment& env,
                                                    int event_count, int id) {
    return place_trace(env, env.create_dft_test_file(event_count), id, ".pfw");
}

/// `count` fresh compressed traces of `events` events each in `env`.
inline void fill_traces(TestEnvironment& env, int count, int events) {
    for (int i = 0; i < count; ++i)
        REQUIRE(!create_pfw_gz(env, events, i).empty());
}

/// The path of a built file: the one `var` names when it can be reached with
/// `mode` (an access() mode), else `name` in the working folder or one or two
/// folders up. "" when there is none.
inline dftracer::utils::dstd::String env_or_probe(
    dftracer::utils::dstd::CStringView var, dftracer::utils::dstd::String name,
    int mode) {
    if (const auto p = dftracer::utils::common::Env::get(var)) {
        const dftracer::utils::dstd::String path(*p);
        if (::access(path.c_str(), mode) == 0) return path;
    }
    for (const dftracer::utils::dstd::String& c :
         {"./" + name, "../" + name, "../../" + name}) {
        if (::access(c.c_str(), mode) == 0) return c;
    }
    return "";
}

/// A fresh environment holding one trace of `events` events, as `trace`. A
/// `plain` trace is not compressed.
struct OneTrace {
    TestEnvironment env{100};
    dftracer::utils::dstd::String trace;

    explicit OneTrace(int events, bool plain = false) {
        REQUIRE(env.is_valid());
        trace = (plain ? create_plain_pfw(env, events, 0)
                       : create_pfw_gz(env, events, 0))
                    .str();
        REQUIRE(!trace.empty());
    }
};

/// Runs a CLI tool and returns its exit code, with the library path set.
inline int run_tool(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args) {
    set_test_library_path(binary.c_str());
    return run_process(binary, args);
}

/// Runs a CLI tool and returns its exit code, signal and captured output.
inline ProcessResult run_tool_result(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args,
    Capture capture = Capture::StdoutAndStderr) {
    set_test_library_path(binary.c_str());
    return run_process_result(binary, args, capture);
}

/// Runs a CLI tool and returns what it wrote to stdout and stderr. The exit
/// code goes to `exit_code` when it is not null.
inline dftracer::utils::dstd::String run_tool_capture(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args,
    int* exit_code = nullptr) {
    set_test_library_path(binary.c_str());
    return run_process_capture(binary, args, true, exit_code);
}

/// The tool `tool`, found through `var`, run over a fresh folder holding
/// `count` traces of `events` events each: the run must succeed. A case whose
/// tool is not built notes it and skips.
inline void run_over_traces(dftracer::utils::dstd::CStringView var,
                            dftracer::utils::dstd::StringView tool, int count,
                            int events) {
    const dftracer::utils::dstd::String binary = find_binary_by_name(var, tool);
    if (binary.empty()) {
        MESSAGE(tool << " binary not found, skipping.");
        return;
    }

    TestEnvironment env(100);
    REQUIRE(env.is_valid());
    fill_traces(env, count, events);
    CHECK(run_tool(binary, {dftracer::utils::dstd::String(env.dir().str())}) ==
          0);
}

inline void check_report_roots(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> totals) {
    TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const auto left = env.dir() / "left";
    const auto right = env.dir() / "right";
    REQUIRE(dftracer::utils::dstd::fs::create_directories(left).has_value());
    REQUIRE(dftracer::utils::dstd::fs::create_directories(right).has_value());
    const auto a = create_pfw_gz(env, 10, 0, left);
    REQUIRE(!a.empty());
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args;
    SUBCASE("folder and subfolder") {
        REQUIRE(!create_pfw_gz(env, 20, 1).empty());
        args = {cli_arg(env.dir())};
    }
    SUBCASE("files in sibling folders") {
        const auto b = create_pfw_gz(env, 20, 1, right);
        REQUIRE(!b.empty());
        args = {cli_arg(a), cli_arg(b)};
    }
    SUBCASE("one index for both folders") {
        REQUIRE(!create_pfw_gz(env, 20, 1, right).empty());
        args = {cli_arg(env.dir()), "--index-dir", cli_arg(env.dir() / "idx")};
    }
    for (int run = 0; run < 2; ++run) {
        CAPTURE(run);
        const auto result = run_tool_result(binary, args);
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
        check_all(result.text, totals);
    }
}

/// The tool reports an indexed trace beside one whose index cannot be written:
/// `totals` are in its output, the other file is named and the exit code is 1.
inline void check_unwritable_root(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> totals) {
    OneTrace one(30);
    const auto closed = one.env.dir() / "closed";
    REQUIRE(dftracer::utils::dstd::fs::create_directories(closed).has_value());
    const auto other = cli_arg(create_pfw_gz(one.env, 20, 1, closed));
    REQUIRE(run_tool(binary, {one.trace}) == 0);
    // A plain file where the index folder belongs stops root too.
    REQUIRE(dftracer::utils::dstd::fs::write_file(closed / ".dftindex", "x")
                .has_value());
    for (const char* stage : {"never", "always"}) {
        CAPTURE(stage);
        ::setenv("DFTRACER_UTILS_INDEX_STAGE", stage, 1);
        const auto result = run_tool_result(binary, {one.trace, other});
        ::unsetenv("DFTRACER_UTILS_INDEX_STAGE");
        CAPTURE(result.text);
        CHECK(result.exit_code == 1);
        CHECK(has(result.text, other));
        check_all(result.text, totals);
    }
}

/// The tool must read a fresh index once its trace is rewritten with more
/// events: the number after `key` in its output over the env folder grows.
/// `extra` goes after the folder.
inline void check_stale_index_rebuild(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::StringView key,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> extra = {}) {
    auto number_after = [&](dftracer::utils::dstd::StringView out) -> long {
        auto p = out.find(key);
        if (p == dftracer::utils::dstd::String::npos) return -1;
        p = out.find_first_of("0123456789", p);
        return p == dftracer::utils::dstd::String::npos
                   ? -1
                   : std::atol(out.data() + p);
    };

    OneTrace one(100);
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args = {
        dftracer::utils::dstd::String(one.env.dir().str())};
    args.insert(args.end(), extra.begin(), extra.end());

    int rc = 0;
    long n1 = number_after(run_tool_capture(binary, args, &rc));
    CHECK(rc == 0);
    CHECK(n1 > 0);

    // Rewrite the same file with more events; the index is now stale.
    auto raw = one.env.create_dft_test_gzip_file(300);
    REQUIRE(!raw.empty());
    dftracer::utils::dstd::fs::remove(one.trace).discard();
    REQUIRE(dftracer::utils::dstd::fs::rename(raw, one.trace).has_value());

    long n2 = number_after(run_tool_capture(binary, args, &rc));
    CHECK(rc == 0);
    CHECK(n2 > n1);
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_CLI_TOOL_H
