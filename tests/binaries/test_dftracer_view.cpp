// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dataframe/builders_types.h>
#include <dftracer/utils/cli/json_cell_printer.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/sharded_view.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <refused_lines.h>
#include <span_list.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <string>

// ============================================================================
// Helpers
// ============================================================================

using namespace dftracer::utils;
namespace {

// Rechunk a single-member fixture into a multi-member trace whose members are
// about `member_bytes` uncompressed, for exercising ingest member handling.
dstd::Path make_multimember_pfw_gz(dftu_utils_test::TestEnvironment& env,
                                   int event_count, std::size_t member_bytes,
                                   int id) {
    dstd::Path single = dftu_utils_test::create_pfw_gz(env, event_count, id);
    if (single.empty()) return {};
    dstd::Path mm =
        env.dir() / (dstd::String("mm_") + dstd::to_string(id) + ".pfw.gz");
    dftu_utils_test::ok(
        fileio::compress::gzip_rechunk_to_members(single, mm, member_bytes, 6)
            .get());
    dstd::fs::remove(single).discard();
    return mm;
}

dstd::String find_view_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_VIEW_PATH",
                                                "dftracer_view");
}

struct Exit {
    int code = -1;
    int signal = 0;
};

// Run `binary` and wait. With `redirect_fd` >= 0 the child's `target_fd` is
// that descriptor; the child only calls async-signal-safe dup2/close/execv.
Exit spawn_wait(dstd::CStringView binary, dstd::Span<const dstd::String> args,
                int target_fd = -1, int redirect_fd = -1) {
    dstd::Vector<const char*> argv;
    argv.push_back(binary.c_str());
    for (const auto& arg : args) argv.push_back(arg.c_str());
    argv.push_back(nullptr);
    Exit result;
    pid_t pid = ::fork();
    if (pid < 0) return result;
    if (pid == 0) {
        if (redirect_fd >= 0) {
            ::dup2(redirect_fd, target_fd);
            ::close(redirect_fd);
        }
        ::execv(binary.c_str(), const_cast<char* const*>(argv.data()));
        ::_exit(127);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    if (WIFEXITED(status)) result.code = WEXITSTATUS(status);
    if (WIFSIGNALED(status)) result.signal = WTERMSIG(status);
    return result;
}

int run_view(dstd::CStringView binary, dstd::Vector<dstd::String> args) {
    const Exit result = spawn_wait(binary, args);
    if (result.signal != 0) {
        MESSAGE("Binary killed by signal ", result.signal);
        return -result.signal;
    }
    return result.code;
}

// Run `binary`, capturing its descriptor `target_fd` (stdout or stderr) into
// `out`. The capture file is opened in the parent.
int run_view_redirect(int target_fd, dstd::CStringView binary,
                      dstd::Vector<dstd::String> args,
                      dstd::PathView capture_path, dstd::String& out) {
    auto capture = dstd::File::open(
        capture_path,
        {.access = dstd::Access::Write, .creation = dstd::Creation::AlwaysNew});
    if (!capture) return -1;
    const Exit result =
        spawn_wait(binary, args, target_fd, capture->native_handle());
    capture->close().discard();
    out = dftu_utils_test::read_text(capture_path);
    return result.code;
}

int run_view_capture(dstd::CStringView binary, dstd::Vector<dstd::String> args,
                     dstd::PathView capture_path, dstd::String& out) {
    return run_view_redirect(STDOUT_FILENO, binary, std::move(args),
                             capture_path, out);
}

int run_view_stderr(dstd::CStringView binary, dstd::Vector<dstd::String> args,
                    dstd::PathView capture_path, dstd::String& err) {
    return run_view_redirect(STDERR_FILENO, binary, std::move(args),
                             capture_path, err);
}

std::size_t count_lines(dstd::StringView s) {
    return static_cast<std::size_t>(std::count(s.begin(), s.end(), '\n'));
}

std::size_t count_of(dstd::StringView text, dstd::StringView needle) {
    std::size_t n = 0;
    for (auto at = text.find(needle); at != dstd::StringView::npos;
         at = text.find(needle, at + 1))
        ++n;
    return n;
}

// The number that follows each `key` in `text`.
dstd::Vector<long long> numbers_after(dstd::StringView text,
                                      dstd::StringView key) {
    dstd::Vector<long long> numbers;
    for (auto at = text.find(key); at != dstd::StringView::npos;
         at = text.find(key, at + 1))
        numbers.push_back(dftu_utils_test::to_number<long long>(
            text.substr(at + key.size())));
    return numbers;
}

dstd::Vector<dstd::String> with_args(dstd::Vector<dstd::String> base,
                                     dstd::Vector<dstd::String> more) {
    base.insert(base.end(), more.begin(), more.end());
    return base;
}

// A fresh test folder and the dftracer_view binary to run over it.
struct ViewCase {
    dstd::String binary = find_view_binary();
    dftu_utils_test::TestEnvironment env{100};
    dstd::String cap;

    bool ready() {
        if (binary.empty()) {
            MESSAGE("dftracer_view binary not found, skipping.");
            return false;
        }
        REQUIRE(env.is_valid());
        cap = (env.dir() / "cap.txt").str();
        return true;
    }

    dstd::Path trace(int events = 50) {
        dstd::Path gz = dftu_utils_test::create_pfw_gz(env, events, 0);
        REQUIRE(!gz.empty());
        return gz;
    }

    int run(dstd::Vector<dstd::String> args) {
        return run_view(binary, std::move(args));
    }

    int capture(dstd::Vector<dstd::String> args, dstd::String& out) {
        return run_view_capture(binary, std::move(args), cap, out);
    }

    // Write what `fill` puts into a FileOut as <dir>/t.pfw, gzip it and return
    // the .gz path. `sub` is a folder of the test folder, or empty.
    template <class Fill>
    dstd::String gz_trace(Fill fill, dstd::StringView sub = "") {
        dstd::Path dir = env.dir();
        if (!sub.empty()) dir /= sub;
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        dstd::Path pfw = dir / "t.pfw";
        {
            dftu_utils_test::FileOut out(pfw);
            fill(out);
        }
        dstd::String gz = dstd::String(pfw.str()) + ".gz";
        REQUIRE(dftu_utils_test::compress_file_to_gzip(pfw, gz));
        dstd::fs::remove(pfw).discard();
        return gz;
    }

    // Run `gz` through `-q name == "read" --select <fields>`.
    dstd::String select_read(dstd::StringView gz, dstd::StringView fields) {
        dstd::String out;
        CAPTURE(fields);
        CHECK(capture({dstd::String(gz), "-q", "name == \"read\"", "--select",
                       dstd::String(fields)},
                      out) == 0);
        return out;
    }

    // Run `gz` through `-q q` plus `more`; returns what it printed.
    dstd::String query(dstd::StringView gz, dstd::StringView q,
                       dstd::Vector<dstd::String> more = {}) {
        dstd::String out;
        CAPTURE(q);
        CHECK(capture(with_args({dstd::String(gz), "-q", dstd::String(q)},
                                std::move(more)),
                      out) == 0);
        return out;
    }

    void check_no_split_copy() {
        CHECK_FALSE(dstd::fs::exists(env.dir() / "split").value());
        CHECK_FALSE(dstd::fs::exists(env.dir() / ".dftindex.split").value());
    }
};

// A run of the tool over one trace with `-q query` exits 0.
void check_query_runs(dstd::StringView query) {
    ViewCase v;
    if (!v.ready()) return;
    v.trace();

    CHECK(v.run({"-q", dstd::String(query), dstd::String(v.env.dir().str())}) ==
          0);
}

// ----------------------------------------------------------------------------
// append_cell_json builders: cover every dataframe::TypeId directly, since
// no trace field the CLI's own query/aggregation paths produce carries the
// narrow-int, Float16, temporal, decimal, or Large*/FixedSizeBinary types.
// ----------------------------------------------------------------------------

dataframe::Series make_bool_series(dstd::Vector<bool> bits) {
    const auto packed = dataframe::bitmap_of(bits);
    return dataframe::Series::flat(dataframe::TypeId::Bool, packed.data(),
                                   static_cast<std::int64_t>(bits.size()));
}

dataframe::Series make_float16_series(dstd::Vector<float> values) {
    dstd::Vector<std::uint16_t> halves(values.size());
    for (std::size_t i = 0; i < values.size(); ++i)
        halves[i] = dataframe::float_to_half(values[i]);
    return dataframe::Series::flat(dataframe::TypeId::Float16, halves.data(),
                                   static_cast<std::int64_t>(values.size()));
}

// Decimal128: exact little-endian two's-complement payload, decimal_scale 0
// (the only scale a FLAT-constructed decimal column carries; nonzero scale
// only reaches the engine via Arrow import, unreachable from this CLI).
dataframe::Series make_decimal128_series(dstd::Vector<dstd::int128_t> values) {
    dstd::Vector<std::uint8_t> bytes(values.size() * 16);
    for (std::size_t i = 0; i < values.size(); ++i)
        std::memcpy(bytes.data() + i * 16, &values[i], 16);
    return dataframe::Series::flat(dataframe::TypeId::Decimal128, bytes.data(),
                                   static_cast<std::int64_t>(values.size()));
}

// Decimal256: `values` sign-extended from 128 to 256 bits.
dataframe::Series make_decimal256_series(dstd::Vector<dstd::int128_t> values) {
    dstd::Vector<std::uint8_t> bytes(values.size() * 32, 0);
    for (std::size_t i = 0; i < values.size(); ++i) {
        std::memcpy(bytes.data() + i * 32, &values[i], 16);
        if (values[i] < 0) std::memset(bytes.data() + i * 32 + 16, 0xFF, 16);
    }
    return dataframe::Series::flat(dataframe::TypeId::Decimal256, bytes.data(),
                                   static_cast<std::int64_t>(values.size()));
}

template <class T>
dataframe::Series flat_series(dataframe::TypeId type, dstd::Vector<T> values) {
    return dataframe::Series::flat(type, values.data(),
                                   static_cast<std::int64_t>(values.size()));
}

dataframe::Series make_unknown_series(std::int64_t n) {
    auto* raw = new dftu_series();
    raw->type = dataframe::TypeId::Unknown;
    raw->length = n;
    return dataframe::Series(raw);
}

dstd::String cell(const dataframe::Series& c, std::int64_t i) {
    dstd::String s;
    dftracer::utils::cli::append_cell_json(s, c, i);
    return s;
}

// Create a trace in its own subdir and build its index, with the aggregation
// tier every build makes, over it; returns the shard's .dftindex path.
dstd::Path build_aggregated_shard(dftu_utils_test::TestEnvironment& env,
                                  dstd::CStringView tag, int event_count,
                                  dstd::PathView index_dir = {}) {
    dstd::Path dir = env.dir() / tag.c_str();
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Path src = env.create_dft_test_gzip_file(event_count);
    dstd::Path gz = dir / "t.pfw.gz";
    REQUIRE(dstd::fs::rename(src, gz).has_value());

    dftracer::utils::trace::index::IndexerOptions options;
    options.index_dir = dstd::Path(index_dir);
    dftu_utils_test::ok(
        dftu_utils_test::ok(
            dftracer::utils::trace::index::Indexer::open(
                {dstd::String(dstd::StringView(gz.str()))}, options))
            .build());
    if (index_dir.empty()) return trace::internal::determine_index_path(gz);
    return trace::internal::determine_index_path("x", index_dir);
}

// Split into non-empty lines and sort, so two aggregations can be compared
// regardless of row emission order.
dstd::Vector<dstd::String> sorted_lines(dstd::StringView s) {
    dstd::Vector<dstd::String> lines;
    dstd::String cur;
    for (char c : s) {
        if (c == '\n') {
            if (!cur.empty()) lines.push_back(cur);
            cur.clear();
        } else {
            cur += c;
        }
    }
    if (!cur.empty()) lines.push_back(cur);
    std::sort(lines.begin(), lines.end());
    return lines;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerView") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_view_binary(), "dftracer_view", "DFTRACER_UTILS_VIEW_PATH");
    }

    TEST_CASE("binary runs (--help)") {
        auto binary = find_view_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_view");
        int rc = run_view(binary, {"--help"});
        MESSAGE("--help returned: ", rc);
        CHECK(rc == 0);
    }

    TEST_CASE("stream all events") { check_query_runs(R"(cat == "POSIX")"); }

    TEST_CASE("duql filter") { check_query_runs(R"(cat == "POSIX")"); }

    TEST_CASE("percentile and shape aggregations") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        CHECK(v.run({"--group-by", "cat", "--agg",
                     "p99:dur,pct:dur:0.95,skew:dur,kurt:dur",
                     dstd::String(v.env.dir().str())}) == 0);

        // pct without a quantile and pNN without a field are rejected.
        CHECK(v.run({"--group-by", "cat", "--agg", "pct:dur",
                     dstd::String(v.env.dir().str())}) != 0);
        CHECK(v.run({"--group-by", "cat", "--agg", "p99",
                     dstd::String(v.env.dir().str())}) != 0);
    }

    TEST_CASE("output to file") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        // File output is always a compressed (.gz) trace.
        dstd::Path output = v.env.dir() / "view_output.pfw";
        CHECK(v.run({"-q", R"(cat == "POSIX")", "--no-index",
                     dstd::String(v.env.dir().str()), "-o",
                     dstd::String(output.str())}) == 0);
        REQUIRE(dstd::fs::exists(dstd::String(output.str()) + ".gz").value());
        CHECK(dstd::fs::file_size(dstd::String(output.str()) + ".gz").value() >
              0);
    }

    TEST_CASE("fused index round-trips (--merge --verify)") {
        ViewCase v;
        if (!v.ready()) return;

        // Inputs in their own dir so the .pfw.gz output is not rescanned as
        // input on a subsequent run.
        dstd::Path in = v.env.dir() / "in";
        REQUIRE(dstd::fs::create_directories(in).has_value());
        REQUIRE(!dftu_utils_test::create_pfw_gz(v.env, 50, 0, in).empty());

        // Default write path builds the index during the write (fused).
        // --verify re-scans the written+indexed trace via that index and checks
        // the event count round-trips, so rc==0 proves the fused member index
        // is correct.
        dstd::Path output = v.env.dir() / "merged.pfw";
        CHECK(v.run({dstd::String(in.str()), "--merge", "--verify", "-o",
                     dstd::String(output.str())}) == 0);
        REQUIRE(dstd::fs::exists(dstd::String(output.str()) + ".gz").value());
        // The index was built by the write, not a separate pass: its .dftindex
        // directory must exist next to the output.
        CHECK(dstd::fs::exists(v.env.dir() / ".dftindex").value());
    }

    TEST_CASE("duql with name filter") {
        check_query_runs(R"(cat == "POSIX" and name in ["pread", "pwrite"])");
    }

    // Fixture ts = 1000000000 + i*100000 for i=1..N, so a window that ends at
    // 1000200000 keeps only i=1,2. --time-range must filter per-event, not just
    // prune whole chunks.
    TEST_CASE("time-range filters events exactly") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        dstd::String full, narrow;
        CHECK(v.capture({"-q", "ts >= 0", dstd::String(v.env.dir().str())},
                        full) == 0);
        CHECK(v.capture({"--time-range", "0,1000200000",
                         dstd::String(v.env.dir().str())},
                        narrow) == 0);
        // [0, ts of i=2) keeps only i=1: the window excludes its end.
        CHECK(count_lines(narrow) == 1);
        CHECK(count_lines(full) > count_lines(narrow));
    }

    TEST_CASE("list and struct cells of several files print") {
        ViewCase v;
        if (!v.ready()) return;
        // One trace per file: the collected list column then has a chunk per
        // file, which the printer reads in place.
        for (int f = 0; f < 3; ++f) {
            dstd::String body = "[\n";
            for (int i = 0; i < 4; ++i)
                dstd::fmt_append<
                    "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\","
                    "\"pid\":1,\"tid\":0,\"ts\":{},\"dur\":5,\"ph\":\"X\","
                    "\"args\":{\"sizes\":[{},{}],\"level\":{}}}\n">(
                    body, f * 10 + i, 1000 + 10 * (f * 10 + i), f, i, i);
            REQUIRE(!dftu_utils_test::write_gz_trace(
                         v.env.dir() / (dstd::String("t") + dstd::to_string(f) +
                                        ".pfw.gz"),
                         body)
                         .empty());
        }
        dstd::String out;
        REQUIRE(v.capture({"-q", R"(cat == "POSIX" | select args.sizes)",
                           dstd::String(v.env.dir().str())},
                          out) == 0);
        const auto lines = sorted_lines(out);
        CHECK(lines.size() == 12);
        CHECK(std::find(lines.begin(), lines.end(),
                        dstd::String(R"({"args.sizes":[2,3]})")) !=
              lines.end());
        dstd::String structs;
        REQUIRE(v.capture({"-q", R"(cat == "POSIX" | select args)",
                           dstd::String(v.env.dir().str())},
                          structs) == 0);
        CHECK(sorted_lines(structs).size() == 12);
        CHECK(structs.find(R"("sizes":[2,3])") != dstd::String::npos);
    }

    TEST_CASE("agg-numeric-args aggregates numeric args") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        dstd::String plain, numeric;
        CHECK(v.capture({"--group-by", "cat", "--agg", "count",
                         dstd::String(v.env.dir().str())},
                        plain) == 0);
        CHECK(v.capture({"--group-by", "cat", "--agg-numeric-args",
                         dstd::String(v.env.dir().str())},
                        numeric) == 0);
        CHECK(!numeric.empty());
        // The fixture carries a numeric arg, so --agg-numeric-args adds a value
        // column that a bare count does not.
        CHECK(numeric.size() > plain.size());
    }

    // Pointing -d at a directory whose index root holds shards.json
    // autodetects the set and answers the aggregate over the immutable shards,
    // matching a direct query over the same traces.
    TEST_CASE("shard-set query matches a direct query") {
        ViewCase v;
        if (!v.ready()) return;
        auto& env = v.env;

        const dstd::Path set = env.dir() / "set";
        const dstd::Path root =
            set / dftracer::utils::trace::index::INDEX_ROOT_NAME;
        dstd::Path sa = build_aggregated_shard(
            env, "sa", 50, dftracer::utils::trace::index::shard_root(root, 0));
        dstd::Path sb = build_aggregated_shard(
            env, "sb", 40, dftracer::utils::trace::index::shard_root(root, 1));
        const dstd::Path shard_dirs[] = {sa, sb};
        dftu_utils_test::ok(
            dftracer::utils::trace::views::write_shard_set(root, shard_dirs));

        // A flat directory with the same two traces for the baseline query.
        dstd::Path both = env.dir() / "both";
        REQUIRE(dstd::fs::create_directories(both).has_value());
        REQUIRE(dstd::fs::copy_file(env.dir() / "sa" / "t.pfw.gz",
                                    both / "a.pfw.gz",
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());
        REQUIRE(dstd::fs::copy_file(env.dir() / "sb" / "t.pfw.gz",
                                    both / "b.pfw.gz",
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());

        dstd::String shard_out, direct_out;
        CHECK(v.capture({"--group-by", "cat", "--agg", "count",
                         dstd::String(set.str())},
                        shard_out) == 0);
        CHECK(v.capture({"--group-by", "cat", "--agg", "count",
                         dstd::String(both.str())},
                        direct_out) == 0);

        CHECK(!shard_out.empty());
        CHECK(sorted_lines(shard_out) == sorted_lines(direct_out));

        // The projection and row window apply to the merged table too.
        dstd::String shaped;
        CHECK(v.capture(
                  {"--group-by", "cat", "--agg", "count,sum:dur", "--select",
                   "cat,count", "--limit", "1", dstd::String(set.str())},
                  shaped) == 0);
        CHECK(sorted_lines(shaped).size() == 1);
        CHECK(shaped.find("\"count\"") != dstd::String::npos);
        CHECK(shaped.find("sum_dur") == dstd::String::npos);
    }

    // --select projects raw (non-aggregate) events to the chosen fields,
    // SQL-style, flattening args - even on a fresh trace (lazy indexing).
    TEST_CASE("select projects raw event fields") {
        ViewCase v;
        if (!v.ready()) return;
        const auto gz = v.gz_trace(
            [](dftu_utils_test::FileOut& out) {
                out << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":10,"args":{"fhash":"abc","bytes":4096}})"
                    << "\n";
            },
            "sel");

        const auto out = v.select_read(gz, "name,fhash,bytes");
        // Projected to exactly the selected fields (name top-level; fhash/bytes
        // lifted out of args); the unselected cat/pid/ts/dur are gone.
        CHECK(out.find("\"name\":\"read\"") != dstd::String::npos);
        CHECK(out.find("\"fhash\":\"abc\"") != dstd::String::npos);
        CHECK(out.find("\"bytes\":4096") != dstd::String::npos);
        CHECK(out.find("\"cat\"") == dstd::String::npos);
        CHECK(out.find("\"dur\"") == dstd::String::npos);
    }

    TEST_CASE("select projects the lines the DOM parser refuses") {
        ViewCase v;
        if (!v.ready()) return;
        const auto gz = v.gz_trace(
            [](dftu_utils_test::FileOut& out) {
                for (int k = 0; k < dftu_utils_test::REFUSED_KINDS; ++k)
                    out << dftu_utils_test::refused_line(
                               k,
                               R"("ph":1,"name":"read","cat":"POSIX","pid":1,)"
                               R"("tid":1,"ts":1000,"dur":10)")
                        << "\n";
            },
            "sel_refused");

        const auto out = v.select_read(gz, "name,ret");
        CHECK(count_of(out, "{\"name\":\"read\",\"ret\":4096}") ==
              dftu_utils_test::REFUSED_KINDS);
        CHECK(out.find("\"cat\"") == dstd::String::npos);
    }

    TEST_CASE("select keeps a value nested 100000 deep as its raw text") {
        ViewCase v;
        if (!v.ready()) return;
        const auto gz = v.gz_trace(
            [](dftu_utils_test::FileOut& out) {
                dstd::String line =
                    R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,)"
                    R"("ts":1000,"dur":10,"args":{"ret":4096,"deep":)";
                line.append(100000, '[');
                line.append(100000, ']');
                out << line << "}}\n";
            },
            "sel_deep");

        const auto out = v.select_read(gz, "name,ret,deep");
        CHECK(out.find("\"name\":\"read\"") != dstd::String::npos);
        CHECK(out.find("\"ret\":4096") != dstd::String::npos);
        dstd::String text;
        text.append(100000 - 127, '[');
        text.append(100000 - 127, ']');
        CHECK(out.find(text) != dstd::String::npos);
    }

    TEST_CASE("--query runs a pipeline with --param and --explain") {
        ViewCase v;
        if (!v.ready()) return;
        const dstd::Path gz = v.trace();
        const dstd::String q = "sort -ts | take $n | select ts";

        const auto out = v.query(gz.str(), q, {"--param", "n=3"});
        const auto ts = numbers_after(out, "\"ts\":");
        REQUIRE(ts.size() == 3);
        CHECK(ts[0] >= ts[1]);
        CHECK(ts[1] >= ts[2]);

        const auto plan = v.query(gz.str(), q, {"--param", "n=3", "--explain"});
        CHECK(plan ==
              "scan select: ts\nscan order: file, then line\nsort_by_multi "
              "ts\nhead 3\nselect ts\n");

        CHECK(v.run({dstd::String(gz.str()), "-q", q}) != 0);
        CHECK(v.run({dstd::String(gz.str()), "-q", q, "--param", "n"}) != 0);
    }

    TEST_CASE("--query runs a semi-join, an arrow and a lookup") {
        ViewCase v;
        if (!v.ready()) return;
        const dstd::Path gz = v.trace();
        auto rows = [&](dstd::StringView q) {
            return count_of(v.query(gz.str(), q), "\"cat\":");
        };
        const std::size_t posix = rows(R"(where cat == "POSIX" | select cat)");
        CHECK(posix == 38);
        CHECK(
            rows(
                R"(where cat in (from data | where cat == "POSIX" | select cat) | select cat)") ==
            posix);
        const dstd::String let =
            R"(let one = where cat == "POSIX" | take 1 | select cat, k = 1; )";
        CHECK(rows(let + "where cat -> one.k == 1 | select cat") == posix);
        CHECK(rows(let + "lookup one on cat | where k == 1 | select cat") ==
              posix);
        const auto plan =
            v.query(gz.str(), let + "where cat -> one.k == 1", {"--explain"});
        CHECK(plan.find("side one: from data") != dstd::String::npos);
    }

    TEST_CASE("--query writes the events an arrow filter keeps") {
        ViewCase v;
        if (!v.ready()) return;
        const auto gz = v.gz_trace([](dftu_utils_test::FileOut& o) {
            o << R"({"ph":4,"name":"FH","pid":1,"tid":1,"args":{"name":"/scratch/a","value":"f1"}})"
              << "\n"
              << R"({"ph":4,"name":"FH","pid":1,"tid":1,"args":{"name":"/data/b","value":"f2"}})"
              << "\n";
            for (int i = 0; i < 4; ++i)
                o << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                  << 10 * (i + 1) << R"(,"dur":1,"args":{"fhash":"f)"
                  << 1 + i % 2 << "\"}}\n";
        });
        const auto out =
            v.query(gz, R"(fhash -> files.path like "/scratch/%")");
        CHECK(count_of(out, R"("ph":1)") == 2);
        CHECK(out.find(R"("fhash":"f2")") == dstd::String::npos);
        CHECK(out.find(R"("ph":4)") == dstd::String::npos);
    }

    TEST_CASE("--no-auto-index reads traces next to a table") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();
        dstd::Vector<dstd::String> args = {
            dftu_utils_test::cli_arg(v.env.dir()), "--group-by", "name",
            "--agg", "count"};
        REQUIRE(v.run(args) == 0);
        auto folder = v.env.dir();
        SUBCASE("in the same folder") {}
        SUBCASE("in a folder with no index") {
            folder /= "sub";
            REQUIRE(dstd::fs::create_directories(folder).has_value());
        }
        REQUIRE(!dftu_utils_test::write_gz_trace(
                     folder / "table.gz",
                     R"({"name":"dftu.table","ph":4,"args":{"format":)"
                     R"("dftu.table","format_version":1,"table":"t","nrows":0,)"
                     R"("index":[],"index_names":[],"fields":[],"meta":{}}})"
                     "\n")
                     .empty());
        for (const char* arg :
             {"--no-auto-index", "--checkpoint-size", "65536"})
            args.emplace_back(arg);
        const auto before = dftu_utils_test::file_texts(v.env.dir());
        CHECK(v.run(args) == 0);
        CHECK(dftu_utils_test::file_texts(v.env.dir()) == before);
    }

    TEST_CASE("--query prints the table of a group with --param") {
        ViewCase v;
        if (!v.ready()) return;
        const dstd::Path gz = v.trace();
        const dstd::String q = "where dur >= $min | group cat { n = count() }";

        const auto out = v.query(gz.str(), q, {"--param", "min=0"});
        const auto counts = numbers_after(out, "\"n\":");
        long long total = 0;
        for (long long n : counts) total += n;
        CHECK(counts.size() >= 1);
        CHECK(total == 50);
        CHECK(out.find("\"cat\":") != dstd::String::npos);

        const auto plan =
            v.query(gz.str(), q, {"--param", "min=0", "--explain"});
        CHECK(plan.find("group (trace plan): keys cat; aggs n = count()") !=
              dstd::String::npos);
    }

    TEST_CASE("--query runs window and expand") {
        ViewCase v;
        if (!v.ready()) return;
        const auto gz = v.gz_trace([](dftu_utils_test::FileOut& o) {
            for (int i = 0; i < 3; ++i)
                o << R"({"ph":1,"name":"op","cat":"io","pid":1,"tid":1,)"
                  << R"("ts":)" << 10 * (i + 1) << R"(,"dur":1,"args":)"
                  << (i == 1 ? R"({"hosts":[]})" : R"({"hosts":["a","b"]})")
                  << "}\n";
        });
        const dstd::String q =
            "window cat sort ts { g = ts - lag(ts) } | expand hosts"
            " | select ts, g, hosts";
        const auto out = v.query(gz, q);
        CHECK(out.find(R"({"ts":10,"g":null,"hosts":"a"})") !=
              dstd::String::npos);
        CHECK(out.find(R"({"ts":30,"g":10,"hosts":"b"})") !=
              dstd::String::npos);
        CHECK(out.find(R"("ts":20)") == dstd::String::npos);

        const auto plan = v.query(gz, q, {"--explain"});
        CHECK(plan.find("window keys cat; sort ts; g = ts - lag(ts)\n") !=
              dstd::String::npos);
        CHECK(plan.find("expand hosts as hosts\n") != dstd::String::npos);
    }

    // A 1-byte budget forces a spill; the result must match the in-memory run.
    TEST_CASE("memory-budget spill matches --no-spill") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        dstd::String spilled, in_mem;
        const dstd::Vector<dstd::String> agg = {"--group-by", "name", "--agg",
                                                "count,sum:dur"};
        CHECK(v.capture(with_args(agg, {"--memory-budget", "1",
                                        dstd::String(v.env.dir().str())}),
                        spilled) == 0);
        CHECK(v.capture(with_args(agg, {"--no-spill",
                                        dstd::String(v.env.dir().str())}),
                        in_mem) == 0);
        CHECK(!spilled.empty());
        CHECK(sorted_lines(spilled) == sorted_lines(in_mem));
    }

    TEST_CASE("time-scale runs") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        CHECK(v.run({"--group-by", "cat", "--agg", "sum:dur", "--time-scale",
                     "1000", dstd::String(v.env.dir().str())}) == 0);
    }

    TEST_CASE("select projects out unselected columns") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        dstd::String full, projected;
        const dstd::Vector<dstd::String> agg = {"--group-by", "cat", "--agg",
                                                "count,sum:dur"};
        CHECK(v.capture(with_args(agg, {dstd::String(v.env.dir().str())}),
                        full) == 0);
        CHECK(v.capture(with_args(agg, {"--select", "cat,count",
                                        dstd::String(v.env.dir().str())}),
                        projected) == 0);
        CHECK(full.find("sum_dur") != dstd::String::npos);
        CHECK(projected.find("sum_dur") == dstd::String::npos);  // dropped
        CHECK(projected.find("count") != dstd::String::npos);    // kept
    }

    // --materialize persists a rollup; the identical query must then return the
    // same rows (served from the rollup instead of a scan).
    TEST_CASE("materialize persists a reusable rollup") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        const dstd::Vector<dstd::String> q = {"--group-by", "cat", "--agg",
                                              "count,sum:dur",
                                              dstd::String(v.env.dir().str())};
        dstd::String baseline, requery;
        CHECK(v.capture(q, baseline) == 0);

        CHECK(v.run(with_args(q, {"--materialize"})) == 0);

        CHECK(v.capture(q, requery) == 0);
        CHECK(!baseline.empty());
        CHECK(sorted_lines(baseline) == sorted_lines(requery));
    }

    // The build made the aggregation tier too, so the index record families
    // exist; the --index-records terminal must still run cleanly.
    TEST_CASE("index-records runs") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        CHECK(v.run({"--group-by", "cat", "--agg", "count", "--index-records",
                     dstd::String(v.env.dir().str())}) == 0);
    }

    // --materialize is meaningless without an aggregation and must be rejected.
    TEST_CASE("materialize without aggregation is rejected") {
        ViewCase v;
        if (!v.ready()) return;
        v.trace();

        CHECK(v.run({"-q", R"(cat == "POSIX")", "--materialize",
                     dstd::String(v.env.dir().str())}) != 0);
    }

    // A single-member input larger than the checkpoint size is read through
    // the restart points of its index: nothing is rewritten and the original
    // file is never touched. A tiny --checkpoint-size makes the small fixture
    // a big member.
    TEST_CASE("single-member input over the checkpoint size is read in place") {
        ViewCase v;
        if (!v.ready()) return;
        dstd::Path orig = v.trace();
        const auto orig_size = dstd::fs::file_size(orig).value();

        CHECK(v.run({"--group-by", "cat", "--agg", "count", "--checkpoint-size",
                     "2048", dstd::String(v.env.dir().str())}) == 0);
        CHECK(dstd::fs::file_size(orig).value() == orig_size);
        v.check_no_split_copy();
    }

    // A multi-member input whose members already fit under the checkpoint size
    // is left alone (no split copy).
    TEST_CASE("multi-member input under the cap is read in place") {
        ViewCase v;
        if (!v.ready()) return;
        REQUIRE(!make_multimember_pfw_gz(v.env, 200, 4096, 0).empty());

        CHECK(v.run({"--group-by", "cat", "--agg", "count", "--checkpoint-size",
                     "1048576", dstd::String(v.env.dir().str())}) == 0);
        v.check_no_split_copy();
    }
}

// ============================================================================
// append_cell_json: one explicit case per dataframe::TypeId
// ============================================================================

TEST_SUITE("DFTracerView JSON cell printer") {
    TEST_CASE("bit-packed Bool reads the right bit at every index") {
        // 9 rows so row 8 crosses into the packed array's second byte; a
        // per-row 8-byte reinterpret (the old default: case) would run off
        // the 2-byte packed buffer entirely.
        auto c = make_bool_series(
            {true, false, true, true, false, false, true, false, true});
        CHECK(cell(c, 0) == "true");
        CHECK(cell(c, 1) == "false");
        CHECK(cell(c, 7) == "false");
        CHECK(cell(c, 8) == "true");
    }

    TEST_CASE("narrow signed ints read at their own width") {
        auto i8 =
            flat_series<std::int8_t>(dataframe::TypeId::Int8, {-128, 127, 5});
        CHECK(cell(i8, 0) == "-128");
        CHECK(cell(i8, 1) == "127");
        CHECK(cell(i8, 2) == "5");

        auto i16 = flat_series<std::int16_t>(dataframe::TypeId::Int16,
                                             {-32768, 32767, 100});
        CHECK(cell(i16, 0) == "-32768");
        CHECK(cell(i16, 1) == "32767");

        auto i32 = flat_series<std::int32_t>(dataframe::TypeId::Int32,
                                             {-2147483647 - 1, 2147483647, 42});
        CHECK(cell(i32, 0) == "-2147483648");
        CHECK(cell(i32, 1) == "2147483647");
    }

    TEST_CASE("narrow unsigned ints read at their own width") {
        auto u8 =
            flat_series<std::uint8_t>(dataframe::TypeId::Uint8, {0, 255, 10});
        CHECK(cell(u8, 0) == "0");
        CHECK(cell(u8, 1) == "255");

        auto u16 = flat_series<std::uint16_t>(dataframe::TypeId::Uint16,
                                              {0, 65535, 10});
        CHECK(cell(u16, 1) == "65535");

        auto u32 = flat_series<std::uint32_t>(dataframe::TypeId::Uint32,
                                              {0, 4294967295u, 10});
        CHECK(cell(u32, 1) == "4294967295");

        auto u64 = flat_series<std::uint64_t>(dataframe::TypeId::Uint64,
                                              {0, 18446744073709551615ull, 10});
        CHECK(cell(u64, 1) == "18446744073709551615");
    }

    TEST_CASE("Float32 reads 4 bytes per row, not 8") {
        auto f32 = flat_series<float>(dataframe::TypeId::Float32,
                                      {1.5f, -2.25f, 3.0f});
        CHECK(cell(f32, 0) == "1.500000");
        CHECK(cell(f32, 1) == "-2.250000");
        // Integral value prints bare, matching the pre-existing convention.
        CHECK(cell(f32, 2) == "3");
    }

    TEST_CASE("Float64 reads correctly") {
        auto f64 =
            flat_series<double>(dataframe::TypeId::Float64, {1.5, -2.25, 3.0});
        CHECK(cell(f64, 0) == "1.500000");
        CHECK(cell(f64, 2) == "3");
    }

    TEST_CASE("Float16 promotes to float32 before printing") {
        auto f16 = make_float16_series({1.5f, -2.0f});
        CHECK(cell(f16, 0) == "1.500000");
        CHECK(cell(f16, 1) == "-2");
    }

    TEST_CASE("String escapes quotes, backslashes, and control chars") {
        auto s = dataframe::test_types::make_string(
            {dstd::String("a\"b\\c") + '\x01' + "d"});
        CHECK(cell(s, 0) == "\"a\\\"b\\\\c\\u0001d\"");
    }

    TEST_CASE("Binary is escaped the same way String is") {
        auto b = dataframe::test_types::make_binary({"a\tb"});
        CHECK(cell(b, 0) == "\"a\\tb\"");
    }

    TEST_CASE("FixedSizeBinary reads its declared width") {
        auto fsb = dataframe::test_types::make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"ab\"c"}), 4);
        CHECK(cell(fsb, 0) == "\"ab\\\"c\"");
    }

    TEST_CASE("LargeString/LargeBinary read via the 64-bit offsets buffer") {
        auto ls = dataframe::test_types::make_large_utf8({"hello\\world"});
        CHECK(cell(ls, 0) == "\"hello\\\\world\"");
        auto lb = dataframe::test_types::make_large_binary({"a\nb"});
        CHECK(cell(lb, 0) == "\"a\\nb\"");
    }

    TEST_CASE("temporal types emit the exact physical integer") {
        auto date32 =
            flat_series<std::int32_t>(dataframe::TypeId::Date32, {19700, -5});
        CHECK(cell(date32, 0) == "19700");
        CHECK(cell(date32, 1) == "-5");

        auto date64 = flat_series<std::int64_t>(dataframe::TypeId::Date64,
                                                {1700000000000LL});
        CHECK(cell(date64, 0) == "1700000000000");

        auto time32 =
            flat_series<std::int32_t>(dataframe::TypeId::Time32, {3600});
        CHECK(cell(time32, 0) == "3600");

        auto time64 =
            flat_series<std::int64_t>(dataframe::TypeId::Time64, {123456789LL});
        CHECK(cell(time64, 0) == "123456789");

        auto ts = flat_series<std::int64_t>(dataframe::TypeId::Timestamp,
                                            {1700000000000000LL});
        CHECK(cell(ts, 0) == "1700000000000000");

        auto dur =
            flat_series<std::int64_t>(dataframe::TypeId::Duration, {-42LL});
        CHECK(cell(dur, 0) == "-42");
    }

    TEST_CASE("Decimal128/256 render the exact value, not a lossy double") {
        // INT64_MAX * 1000 + 807: 22 digits, well past a double's ~17
        // significant digits, so a lossy path would visibly round this.
        const dstd::int128_t big =
            static_cast<dstd::int128_t>(9223372036854775807LL) * 1000 + 807;
        // Rendered as a quoted JSON string: a JSON number cannot hold a
        // precision-38 decimal exactly once a double consumer parses it.
        auto d128 = make_decimal128_series({big, -big, 0});
        CHECK(cell(d128, 0) == "\"9223372036854775807807\"");
        CHECK(cell(d128, 1) == "\"-9223372036854775807807\"");
        CHECK(cell(d128, 2) == "\"0\"");

        auto d256 = make_decimal256_series({big, -big});
        CHECK(cell(d256, 0) == "\"9223372036854775807807\"");
        CHECK(cell(d256, 1) == "\"-9223372036854775807807\"");
    }

    TEST_CASE("nested and Unknown types render null, not garbage") {
        auto unk = make_unknown_series(1);
        CHECK(cell(unk, 0) == "null");
    }

    TEST_CASE("null cells, lists and structs render as JSON") {
        auto nulls = dataframe::Series::nulls(dataframe::TypeId::Int64, 2);
        CHECK(cell(nulls, 1) == "null");
        auto text = dataframe::Series::nulls(dataframe::TypeId::String, 1);
        CHECK(cell(text, 0) == "null");

        dstd::Vector<dataframe::Series> fields;
        fields.push_back(dataframe::Series::flat_i64(
            dstd::Vector<std::int64_t>{1, 2, 3}.data(), 3));
        fields.push_back(dataframe::Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a", "b", "c"})));
        auto rec = dataframe::Series::structs({"n", "s"}, std::move(fields));
        auto list = dataframe::Series::list(
            dftu_utils_test::span_of<std::int32_t>({0, 2, 2, 3}),
            std::move(rec));
        CHECK(cell(list, 0) == R"([{"n":1,"s":"a"},{"n":2,"s":"b"}])");
        CHECK(cell(list, 1) == "[]");
        CHECK(cell(list, 2) == R"([{"n":3,"s":"c"}])");
    }

    TEST_CASE("cli_emittable leaves out the types it cannot render") {
        const dataframe::TypeId rendered[] = {
            dataframe::TypeId::List,      dataframe::TypeId::Struct,
            dataframe::TypeId::LargeList, dataframe::TypeId::Int64,
            dataframe::TypeId::Bool,      dataframe::TypeId::Decimal128};
        for (auto type : rendered) {
            CAPTURE(static_cast<int>(type));
            CHECK(dftracer::utils::cli::cli_emittable(type));
        }
        const dataframe::TypeId left_out[] = {dataframe::TypeId::FixedSizeList,
                                              dataframe::TypeId::Map};
        for (auto type : left_out) {
            CAPTURE(static_cast<int>(type));
            CHECK_FALSE(dftracer::utils::cli::cli_emittable(type));
        }
    }
}

namespace {

// The example sink plugin the build produced, or empty when it is missing.
dstd::String csv_sink_plugin() {
    if (const auto path = common::Env::get("DFTRACER_UTILS_CSV_SINK_PLUGIN"))
        return dstd::String(*path);
    return "";
}

// A view case with one trace and the csv sink plugin.
struct SinkCase {
    ViewCase v;
    dstd::String plugin = csv_sink_plugin();

    bool ready() {
        if (!v.ready()) return false;
        if (plugin.empty()) {
            MESSAGE("the csv sink plugin not found, skipping.");
            return false;
        }
        v.trace();
        return true;
    }

    // Run the plugin with `sink_args` over the POSIX query; the stderr goes to
    // `err`, captured in `<dir>/<err_name>`.
    int run_sink(dstd::StringView err_name,
                 dstd::Vector<dstd::String> sink_args, dstd::String& err) {
        return run_view_stderr(
            v.binary,
            with_args(
                with_args({"--plugin", plugin}, std::move(sink_args)),
                {"-q", R"(cat == "POSIX")", dstd::String(v.env.dir().str())}),
            (v.env.dir() / err_name).str(), err);
    }
};

}  // namespace

TEST_CASE("--sink writes the query's rows and reports the totals") {
    SinkCase s;
    if (!s.ready()) return;

    const dstd::Path out = s.v.env.dir() / "sink_out.csv";
    dstd::String err;
    CHECK(s.run_sink("sink_err.txt",
                     {"--sink", "csv.write", "--sink-option",
                      "path=" + dstd::String(out.str())},
                     err) == 0);
    // The totals line names the sink, its rows and its batches.
    CHECK(err.find("sink csv.write: ") != dstd::String::npos);
    CHECK(err.find(" rows in ") != dstd::String::npos);
    const dstd::String csv = dftu_utils_test::read_text(out);
    REQUIRE(csv.find("name,") == 0);
    CHECK(count_lines(csv) > 1);
}

TEST_CASE("--sink with an unknown name fails and names the registered sinks") {
    SinkCase s;
    if (!s.ready()) return;

    dstd::String err;
    CHECK(s.run_sink("sink_bad_err.txt", {"--sink", "nope"}, err) != 0);
    CHECK(err.find("no sink named 'nope'") != dstd::String::npos);
    CHECK(err.find("csv.write") != dstd::String::npos);
}

TEST_CASE("--sink with a terminal mode is refused") {
    SinkCase s;
    if (!s.ready()) return;

    dstd::String err;
    CHECK(s.run_sink(
              "sink_mode_err.txt",
              {"--sink", "csv.write", "--sink-option",
               dstd::fmt<"path={}">(s.v.env.dir() / "mode.csv"), "--counters"},
              err) != 0);
    CHECK(err.find("cannot be combined with --counters") != dstd::String::npos);
}

TEST_CASE("--sink-option without --sink is refused") {
    ViewCase v;
    if (!v.ready()) return;

    CHECK(v.run({"--sink-option", "path=x.csv", "-q", R"(cat == "POSIX")",
                 dstd::String(v.env.dir().str())}) != 0);
}
