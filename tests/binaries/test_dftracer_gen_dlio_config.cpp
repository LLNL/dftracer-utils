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
#include <zlib.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>

using namespace dftracer::utils;

namespace {

// (cat, name) labels for the three emitted components. Defaults are the DLIO
// benchmark event names; override to exercise the loader's event selectors.
struct EventLabels {
    dstd::String fetch_block_cat = "dataloader";
    dstd::String fetch_block_name = "fetch.block";
    dstd::String fetch_iter_cat = "dataloader";
    dstd::String fetch_iter_name = "fetch.iter";
    dstd::String preprocess_cat = "data";
    dstd::String preprocess_name = "preprocess";
};

// Produce a .pfw.gz file containing realistic DLIO trace events: a mix of
// fetch.block / fetch.iter and preprocess duration events spread across
// `rank_count` pids. Each rank gets `events_per_rank` of each kind. Event
// categories and names come from `labels`.
dstd::String create_dlio_pfw_gz(dftu_utils_test::TestEnvironment& env, int id,
                                int rank_count, int events_per_rank,
                                const EventLabels& labels = {}) {
    const dstd::Path plain_path = env.dir() / (dstd::String("dlio_trace_") +
                                               dstd::to_string(id) + ".pfw");
    {
        dftu_utils_test::FileOut ofs(plain_path);
        if (!ofs.is_open()) return "";
        ofs << "[\n";
        std::uint64_t event_id = 1;
        const std::uint64_t base_ts = 1000000000ULL;
        for (int rank = 0; rank < rank_count; ++rank) {
            const std::uint64_t pid = 1000 + static_cast<std::uint64_t>(rank);
            const std::uint64_t tid = 2000 + static_cast<std::uint64_t>(rank);
            std::uint64_t ts = base_ts + rank * 100000ULL;
            for (int i = 0; i < events_per_rank; ++i) {
                // fetch.block: lognormal-ish via varying durations.
                const std::uint64_t fb_dur = 100 + (i * 7) % 500;
                ofs << R"({"id":)" << event_id++ << R"(,"pid":)" << pid
                    << R"(,"tid":)" << tid << R"(,"name":")"
                    << labels.fetch_block_name << R"(","cat":")"
                    << labels.fetch_block_cat << R"(")"
                    << R"(,"ph":1,"ts":)" << ts << R"(,"dur":)" << fb_dur
                    << R"(,"args":{"hhash":"h1"}})"
                    << "\n";
                ts += fb_dur;

                // fetch.iter: shorter durations.
                const std::uint64_t fi_dur = 50 + (i * 3) % 100;
                ofs << R"({"id":)" << event_id++ << R"(,"pid":)" << pid
                    << R"(,"tid":)" << tid << R"(,"name":")"
                    << labels.fetch_iter_name << R"(","cat":")"
                    << labels.fetch_iter_cat << R"(")"
                    << R"(,"ph":1,"ts":)" << ts << R"(,"dur":)" << fi_dur
                    << R"(,"args":{"hhash":"h1"}})"
                    << "\n";
                ts += fi_dur;

                // preprocess: emitted by a worker pid (different from main).
                const std::uint64_t worker_pid = pid + 100000ULL;
                const std::uint64_t pre_dur = 80 + (i * 5) % 200;
                ofs << R"({"id":)" << event_id++ << R"(,"pid":)" << worker_pid
                    << R"(,"tid":)" << tid << R"(,"name":")"
                    << labels.preprocess_name << R"(","cat":")"
                    << labels.preprocess_cat << R"(")"
                    << R"(,"ph":1,"ts":)" << ts << R"(,"dur":)" << pre_dur
                    << R"(,"args":{"hhash":"h1"}})"
                    << "\n";
                ts += pre_dur;
            }
        }
        ofs << "]\n";
    }

    // Compress to .pfw.gz.
    dstd::String gz_path = dstd::String(plain_path.str()) + ".gz";
    {
        gzFile gz = gzopen(gz_path.c_str(), "wb");
        if (!gz) return "";
        const dstd::String body = dftu_utils_test::read_text(plain_path);
        gzwrite(gz, body.data(), static_cast<unsigned>(body.size()));
        gzclose(gz);
    }
    dstd::fs::remove(plain_path).discard();
    return gz_path;
}

dstd::String find_binary() {
    return dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_GEN_DLIO_CONFIG_PATH", "dftracer_gen_dlio_config");
}

EventLabels custom_labels() {
    EventLabels labels;
    labels.fetch_block_cat = "io";
    labels.fetch_block_name = "read";
    labels.fetch_iter_cat = "io";
    labels.fetch_iter_name = "iter";
    labels.preprocess_cat = "cpu";
    labels.preprocess_name = "transform";
    return labels;
}

// Runs the tool over `dir` with the event map at `map_path`, writing `out`.
int run_event_map(dstd::StringView binary, dstd::StringView dir,
                  dstd::StringView map_path, dstd::StringView out) {
    return dftu_utils_test::run_tool(
        dstd::String(binary),
        {dstd::String(dir), "-o", dstd::String(out), "--simulation-iterations",
         "2", "--event-map", dstd::String(map_path)});
}

dstd::String read_file(dstd::StringView path) {
    return dftu_utils_test::read_text(path);
}

// Each of `keys` is a line of the YAML `path` holds.
void check_yaml_has(const dstd::Path& path, dstd::Vector<dstd::String> keys) {
    const dstd::String contents = read_file(path.str());
    for (const dstd::String& key : keys) {
        CAPTURE(key);
        CHECK(contents.find(key) != dstd::String::npos);
    }
}

// The tool under test and one environment holding its DLIO trace, so every
// case starts from the same state.
struct DlioCase {
    dstd::String binary = find_binary();
    dftu_utils_test::TestEnvironment env{200};
    dstd::Path out = env.dir() / "dlio_config.yaml";

    DlioCase() { REQUIRE(env.is_valid()); }

    // A trace of `ranks` ranks carrying `per_rank` events of each kind.
    void make_trace(int ranks, int per_rank, const EventLabels& labels = {},
                    int id = 0) {
        REQUIRE(!create_dlio_pfw_gz(env, id, ranks, per_rank, labels).empty());
    }
};

}  // namespace

TEST_SUITE("DFTracerGenDlioConfig") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_binary(), "dftracer_gen_dlio_config",
            "DFTRACER_UTILS_GEN_DLIO_CONFIG_PATH");
    }

    TEST_CASE("--help exits 0") {
        const auto binary = find_binary();
        if (binary.empty()) return;
        CHECK(dftu_utils_test::run_tool(binary, {"--help"}) == 0);
    }

    TEST_CASE("missing --output rejected") {
        const auto binary = find_binary();
        if (binary.empty()) return;
        // Pointing at a valid empty dir but no -o; the parser should fail.
        dftu_utils_test::TestEnvironment env(10);
        REQUIRE(env.is_valid());
        CHECK(dftu_utils_test::run_tool(binary,
                                        {dstd::String(env.dir().str())}) != 0);
    }

    TEST_CASE("directory without DLIO events fails gracefully") {
        const auto binary = find_binary();
        if (binary.empty()) return;
        dftu_utils_test::TestEnvironment env(50);
        REQUIRE(env.is_valid());

        // Generic POSIX trace (no fetch.block/preprocess events).
        auto trace_gz = env.create_dft_test_gzip_file(50);
        REQUIRE(!trace_gz.empty());

        const dstd::Path out = env.dir() / "dlio_config.yaml";
        const int rc = dftu_utils_test::run_tool(
            binary,
            {dstd::String(env.dir().str()), "-o", dstd::String(out.str())});
        // Non-zero exit and no YAML produced.
        CHECK(rc != 0);
        CHECK_FALSE(dstd::fs::exists(out).value());
    }

    TEST_CASE(
        "happy path: DLIO traces produce a valid YAML with train + reader") {
        DlioCase c;
        if (c.binary.empty()) return;
        c.make_trace(2, 200, {}, 0);
        c.make_trace(2, 200, {}, 1);

        const int rc = dftu_utils_test::run_tool(
            c.binary,
            {dstd::String(c.env.dir().str()), "-o", dstd::String(c.out.str()),
             "--simulation-iterations", "2"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(c.out).value());

        // Spot-check the YAML schema. Don't pin specific distribution choice
        // (fitter may pick any of single/GMM-2/GMM-3 depending on data).
        check_yaml_has(c.out, {"train:", "computation_time:", "reader:",
                               "preprocess_time:", "type:", "max_bound:"});
    }

    TEST_CASE("DLIO reads the ranks in a subfolder too") {
        DlioCase c;
        c.make_trace(1, 200);
        const auto sub = c.env.dir() / "sub";
        REQUIRE(dstd::fs::create_directories(sub).has_value());
        REQUIRE(dstd::fs::rename(create_dlio_pfw_gz(c.env, 1, 3, 200),
                                 sub / "more.pfw.gz")
                    .has_value());
        const auto result = dftu_utils_test::run_tool_result(
            c.binary,
            {dftu_utils_test::cli_arg(c.env.dir()), "-o",
             dftu_utils_test::cli_arg(c.out), "--simulation-iterations", "2"});
        CHECK(result.exit_code == 0);
        CHECK(dftu_utils_test::has(result.text, "Loaded 3 rank(s)"));
        check_yaml_has(c.out, {"train:", "reader:"});
    }

    TEST_CASE("custom event cat/name overrides map onto DLIO components") {
        DlioCase c;
        if (c.binary.empty()) return;
        const EventLabels labels = custom_labels();
        c.make_trace(2, 200, labels);

        // Without overrides the loader looks for DLIO defaults and finds
        // nothing.
        const dstd::Path out_default = c.env.dir() / "dlio_default.yaml";
        const int rc_default = dftu_utils_test::run_tool(
            c.binary,
            {dstd::String(c.env.dir().str()), "-o",
             dstd::String(out_default.str()), "--simulation-iterations", "2"});
        CHECK(rc_default != 0);
        CHECK_FALSE(dstd::fs::exists(out_default).value());

        // A YAML event map remaps the components onto the custom events.
        const dstd::Path map_path = c.env.dir() / "event_map.yaml";
        {
            dftu_utils_test::FileOut ofs(map_path);
            REQUIRE(ofs.is_open());
            ofs << "fetch_block:\n"
                << "  cat: " << labels.fetch_block_cat << "\n"
                << "  name: " << labels.fetch_block_name << "\n"
                << "fetch_iter:\n"
                << "  cat: " << labels.fetch_iter_cat << "\n"
                << "  name: " << labels.fetch_iter_name << "\n"
                << "preprocess:\n"
                << "  cat: " << labels.preprocess_cat << "\n"
                << "  name: " << labels.preprocess_name << "\n";
        }

        const int rc = run_event_map(c.binary, c.env.dir().str(),
                                     map_path.str(), c.out.str());
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(c.out).value());

        check_yaml_has(c.out, {"computation_time:", "preprocess_time:"});
    }

    TEST_CASE("JSON event map is accepted") {
        DlioCase c;
        if (c.binary.empty()) return;
        const EventLabels labels = custom_labels();
        c.make_trace(2, 200, labels);

        // JSON is a YAML subset, so the same loader accepts a .json map.
        const dstd::Path map_path = c.env.dir() / "event_map.json";
        {
            dftu_utils_test::FileOut ofs(map_path);
            REQUIRE(ofs.is_open());
            ofs << R"({"fetch_block":{"cat":")" << labels.fetch_block_cat
                << R"(","name":")" << labels.fetch_block_name << R"("},)"
                << R"("preprocess":{"cat":")" << labels.preprocess_cat
                << R"(","name":")" << labels.preprocess_name << R"("}})";
        }

        const int rc = run_event_map(c.binary, c.env.dir().str(),
                                     map_path.str(), c.out.str());
        CHECK(rc == 0);
        CHECK(dstd::fs::exists(c.out).value());
    }

    TEST_CASE("malformed event map is rejected") {
        DlioCase c;
        if (c.binary.empty()) return;
        c.make_trace(1, 150);

        const dstd::Path map_path = c.env.dir() / "bad_map.yaml";
        {
            dftu_utils_test::FileOut ofs(map_path);
            REQUIRE(ofs.is_open());
            ofs << "fetch_block: {cat: dataloader, name: fetch.block\n";
        }

        const int rc = run_event_map(c.binary, c.env.dir().str(),
                                     map_path.str(), c.out.str());
        CHECK(rc != 0);
        CHECK_FALSE(dstd::fs::exists(c.out).value());
    }

    TEST_CASE("respects --num-workers and --prefetch-factor") {
        DlioCase c;
        if (c.binary.empty()) return;
        c.make_trace(1, 150);

        const int rc = dftu_utils_test::run_tool(
            c.binary,
            {dstd::String(c.env.dir().str()), "-o", dstd::String(c.out.str()),
             "--num-workers", "4", "--prefetch-factor", "1",
             "--simulation-iterations", "2"});
        CHECK(rc == 0);
        CHECK(dstd::fs::exists(c.out).value());
    }
}
