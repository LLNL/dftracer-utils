// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/domains/workload/genesis/genesis.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <refused_lines.h>
#include <simdjson.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <random>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::workload::genesis;

namespace {

dstd::String call(std::int64_t pid, std::int64_t tid, dstd::StringView name,
                  std::int64_t ts, std::int64_t dur,
                  dstd::StringView cat = "CPP_APP",
                  dstd::StringView extra = "") {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},\"ts\":{},"
        "\"dur\":{},\"ph\":1,\"args\":{\"hhash\":\"h1\"{}}}\n">(
        name, cat, pid, tid, ts, dur, extra);
}

dstd::String marker(std::int64_t pid, dstd::StringView name, std::int64_t ts) {
    return call(pid, pid, name, ts, 0, "dftracer");
}

dstd::String papi(std::int64_t pid, std::int64_t ts, dstd::StringView counter,
                  double delta) {
    return dstd::fmt<
        "{\"name\":\"PAPI\",\"cat\":\"papi\",\"pid\":{},\"tid\":{},\"ts\":{},"
        "\"ph\":2,\"args\":{\"hhash\":\"h1\",\"multiplex\":0,\"{}\":1,\"{}_"
        "delta\":{}}}\n">(pid, pid, ts, counter, counter, delta);
}

dstd::String host(dstd::StringView cat, dstd::StringView name, std::int64_t ts,
                  dstd::StringView fields) {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"{}\",\"pid\":0,\"tid\":0,\"ts\":{},\"ph\":"
        "2,\"args\":{\"hhash\":\"h1\",{}}}\n">(name, cat, ts, fields);
}

dstd::String rank(std::int64_t pid, std::int64_t start, std::int64_t end) {
    return marker(pid, "start", start) + marker(pid, "end", end);
}

void write_gz(const dstd::Path& p, dstd::String content) {
    REQUIRE(dstd::fs::create_directories(p.view().parent()).has_value());
    dftu_utils_test::write_gz_trace(dstd::String(p.str()), content);
}

void write_text(const dstd::Path& p, dstd::String content) {
    REQUIRE(dstd::fs::create_directories(p.view().parent()).has_value());
    REQUIRE(dstd::fs::write_file(p.view(), content).has_value());
}

dstd::Path matrix_run(const dftu_utils_test::ScopedTestDir& d, std::int64_t ppn,
                      dstd::String trace, dstd::String input = "in1") {
    const dstd::Path dir = d.path() / "app1" / "sys1" / input / "nodes_1" /
                           ("ppn_" + dstd::to_string(ppn));
    write_text(dir / "summary.json",
               R"({"ok":true,"app":"app1","system":"sys1","input":")" + input +
                   R"(","nodes":1,"ppn":)" + dstd::to_string(ppn) +
                   R"(,"sets":["set1"]})");
    write_gz(dir / "compacted" / "set1.pfw.gz", "[\n" + trace);
    return dir;
}

constexpr std::uint64_t TEST_SHARE = 256ULL * 1024 * 1024;

coro::CoroTask<void> process_into(coro::Scope& ctx, RunGroup g,
                                  std::uint64_t share, GroupResult* out,
                                  const BorrowFn* borrow) {
    *out = co_await process_group(ctx, std::move(g), share, nullptr, borrow);
}

coro::CoroTask<void> discover_into(coro::Scope& ctx, dstd::Path root,
                                   Discovery* out) {
    dstd::Vector<dstd::Path> roots;
    roots.push_back(std::move(root));
    auto found = co_await discover(ctx, std::move(roots));
    CHECK(found.has_value());
    if (found) *out = std::move(*found);
}

GroupResult process(RunGroup g, std::uint64_t share = TEST_SHARE,
                    const BorrowFn* borrow = nullptr) {
    GroupResult out;
    dftu_utils_test::run_coro([&](coro::Scope& ctx) {
        return process_into(ctx, std::move(g), share, &out, borrow);
    });
    return out;
}

Discovery discover_dir(const dftu_utils_test::ScopedTestDir& d) {
    Discovery out;
    dftu_utils_test::run_coro(
        [&](coro::Scope& ctx) { return discover_into(ctx, d.path(), &out); });
    return out;
}

GroupResult process_only(const dftu_utils_test::ScopedTestDir& d) {
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 1);
    return process(disc.groups[0]);
}

dstd::Vector<dstd::String> lines_of(dstd::StringView text) {
    dstd::Vector<dstd::String> out;
    dstd::StringView rest(text);
    while (!rest.empty()) {
        const auto nl = rest.find('\n');
        const dstd::StringView l = rest.substr(0, nl);
        if (!l.empty()) out.push_back(dstd::String(l));
        rest.remove_prefix(nl == dstd::StringView::npos ? rest.size() : nl + 1);
    }
    return out;
}

// The first line of `text` with `gtype` holding every needle, or "".
dstd::String line_in(dstd::StringView text, dstd::StringView type,
                     dstd::Vector<dstd::String> needles) {
    const dstd::String prefix = dstd::fmt<"{\"gtype\":\"{}\",">(type);
    for (const auto& l : lines_of(text)) {
        if (l.rfind(prefix, 0) != 0) continue;
        if (std::all_of(needles.begin(), needles.end(), [&](const auto& n) {
                return l.find(n) != dstd::String::npos;
            }))
            return l;
    }
    return "";
}

// The counter line of `path` and `metric` in `text`, or "".
dstd::String counter_in(dstd::StringView text, dstd::StringView path,
                        dstd::StringView metric) {
    return line_in(text, "counter",
                   {dstd::fmt<"\"path\":\"{}\",">(path),
                    dstd::fmt<"\"metric\":\"{}\",">(metric)});
}

// The first line of `gtype` holding every needle, or "" when absent.
dstd::String find_line(const GroupResult& r, dstd::String type,
                       dstd::Vector<dstd::String> needles) {
    REQUIRE(r.runs.size() == 1);
    return line_in(r.runs[0].lines(), type, std::move(needles));
}

// The func record of `path`, or "" when absent.
dstd::String record(const GroupResult& r, dstd::String path) {
    return find_line(r, "func", {R"("path":")" + path + R"(",)"});
}

// The counter record of `path` and `metric`, or "" when absent.
dstd::String counter(const GroupResult& r, dstd::String path,
                     dstd::String metric) {
    REQUIRE(r.runs.size() == 1);
    return counter_in(r.runs[0].lines(), path, metric);
}

simdjson::dom::element at(simdjson::dom::parser& p, dstd::StringView line,
                          dstd::StringView pointer) {
    simdjson::dom::element e;
    REQUIRE(p.parse(line.data(), line.size()).at_pointer(pointer).get(e) ==
            simdjson::SUCCESS);
    return e;
}

double num(dstd::StringView line, dstd::StringView pointer) {
    simdjson::dom::parser p;
    double d = 0;
    REQUIRE(at(p, line, pointer).get(d) == simdjson::SUCCESS);
    return d;
}

bool has(dstd::StringView line, dstd::StringView pointer) {
    simdjson::dom::parser p;
    return p.parse(line.data(), line.size()).at_pointer(pointer).error() ==
           simdjson::SUCCESS;
}

dstd::String str(dstd::StringView line, dstd::StringView pointer) {
    simdjson::dom::parser p;
    dstd::StringView v;
    REQUIRE(at(p, line, pointer).get(v) == simdjson::SUCCESS);
    return dstd::String(v);
}

using Sketch = dataframe::BasicDDSketch<2048>;

Sketch sketch_at(dstd::StringView line, dstd::StringView pointer) {
    const auto raw = dstd::base64_decode(str(line, pointer));
    REQUIRE(raw.has_value());
    return Sketch::deserialize(
        reinterpret_cast<const std::uint8_t*>(raw->data()), raw->size());
}

bool skipped_with(const GroupResult& r, dstd::StringView text) {
    for (const auto& s : r.skips)
        if (s.reason.find(text) != dstd::String::npos ||
            s.file.find(text) != dstd::String::npos)
            return true;
    return false;
}

}  // namespace

TEST_CASE("run_id is XXH3-64 of the joined run keys") {
    RunKeys k{"laghos", "matrix", "p1_dim2_rs2_tf3.1_pa",
              1,        2,        "papi_set1_branch_cycle"};
    CHECK(run_id(k) == "99986e8a91daf46f");
}

TEST_CASE("discover reads the matrix layout, one group per set") {
    dftu_utils_test::ScopedTestDir d("genesis_v1");
    const dstd::Path dir =
        d.path() / "laghos" / "matrix" / "p1" / "nodes_2" / "ppn_4";
    write_text(dir / "summary.json",
               R"({"ok":true,"app":"laghos","system":"matrix","input":"p1",)"
               R"("nodes":2,"ppn":4,"sets":["s1","s2"]})");
    write_gz(dir / "compacted" / "s1.pfw.gz", "[\n");
    write_gz(dir / "compacted" / "s2.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 2);
    const RunKeys& k = disc.groups[1].sets.at(0).keys;
    CHECK(k.app == "laghos");
    CHECK(k.system == "matrix");
    CHECK(k.unique_input == "p1");
    CHECK(k.nodes == 2);
    CHECK(k.ppn == 4);
    CHECK(k.papi_set == "s2");
    CHECK(disc.groups[1].files ==
          dstd::Vector<dstd::Path>{dir / "compacted" / "s2.pfw.gz"});
}

TEST_CASE("discover reads the tioga v2 layout as one group of several sets") {
    dftu_utils_test::ScopedTestDir d("genesis_v2");
    const dstd::Path dir =
        d.path() / "laghos" / "tioga" / "tioga" / "caseA" / "nodes_1" / "ppn_1";
    write_text(dir / "summary.json",
               R"({"application":"laghos","case":"caseA","nodes":1,"ppn":1,)"
               R"("runs":{"setB":{"papi_counters":["PAPI_B"]},)"
               R"("setA":{"papi_counters":["PAPI_A2","PAPI_A1"]}}})");
    write_gz(dir / "compacted" / "caseA_N1_ppn1-1_chunk0.pfw.gz", "[\n");
    write_gz(dir / "compacted" / "caseA_N1_ppn1-2_chunk0.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 1);
    const auto& g = disc.groups[0];
    CHECK(g.files.size() == 2);
    REQUIRE(g.sets.size() == 2);
    CHECK(g.sets[0].keys.papi_set == "setA");
    CHECK(g.sets[0].keys.app == "laghos");
    CHECK(g.sets[0].keys.system == "tioga");
    CHECK(g.sets[0].keys.unique_input == "caseA");
    CHECK(g.sets[0].papi_counters ==
          dstd::Vector<dstd::String>{"PAPI_A1", "PAPI_A2"});
}

TEST_CASE("discover skips a tioga v2 directory with missing slices") {
    dftu_utils_test::ScopedTestDir d("genesis_gap");
    const dstd::Path dir =
        d.path() / "laghos" / "tioga" / "tioga" / "c" / "nodes_1" / "ppn_1";
    write_text(dir / "summary.json",
               R"({"application":"laghos","case":"c","nodes":1,"ppn":1,)"
               R"("runs":{"s":{"papi_counters":["PAPI_A"]}}})");
    for (int i : {1, 3, 4, 7})
        write_gz(dir / "compacted" /
                     ("c_N1_ppn1-" + dstd::to_string(i) + "_chunk0.pfw.gz"),
                 "[\n");
    auto disc = discover_dir(d);
    CHECK(disc.groups.empty());
    REQUIRE(disc.skips.size() == 1);
    CHECK(disc.skips[0].reason == "missing slices 2,5-6");
}

TEST_CASE("discover reads the path-only layout as one sliced group") {
    dftu_utils_test::ScopedTestDir d("genesis_path");
    const dstd::Path c = d.path() / "minife" / "tioga" / "tioga" / "input_50" /
                         "nodes_2" / "ppn_2" / "compacted";
    write_gz(c / "nx50_N2_ppn2-1_chunk0.pfw.gz", "[\n");
    write_gz(c / "nx50_N2_ppn2-2_chunk0.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 1);
    CHECK(disc.groups[0].sets_from_counters);
    CHECK(disc.groups[0].files.size() == 2);
    const RunKeys& k = disc.groups[0].sets.at(0).keys;
    CHECK(k.app == "minife");
    CHECK(k.system == "tioga");
    CHECK(k.unique_input == "input_50");
    CHECK(k.nodes == 2);
    CHECK(k.ppn == 2);
}

TEST_CASE("discover reads path-only slices kept in the run directory") {
    dftu_utils_test::ScopedTestDir d("genesis_run_dir");
    const dstd::Path run =
        d.path() / "amg" / "tuolumne" / "p2_n8x8x4" / "nodes_1" / "ppn_2";
    write_gz(run / "app-1_chunk0.pfw.gz", "[\n");
    write_gz(run / "app-2_chunk0.pfw.gz", "[\n");
    write_text(run / "compacted_check.json", "{}");
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 1);
    CHECK(disc.groups[0].sets_from_counters);
    CHECK(disc.groups[0].files ==
          dstd::Vector<dstd::Path>{run / "app-1_chunk0.pfw.gz",
                                   run / "app-2_chunk0.pfw.gz"});
}

TEST_CASE("compacted slices win over traces beside them in the run directory") {
    dftu_utils_test::ScopedTestDir d("genesis_run_dir_both");
    const dstd::Path run =
        d.path() / "minife" / "tioga" / "input_50" / "nodes_1" / "ppn_1";
    write_gz(run / "compacted" / "nx-1_chunk0.pfw.gz", "[\n");
    write_gz(run / "stray-1_chunk0.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.skips.empty());
    REQUIRE(disc.groups.size() == 1);
    CHECK(disc.groups[0].files ==
          dstd::Vector<dstd::Path>{run / "compacted" / "nx-1_chunk0.pfw.gz"});
}

TEST_CASE("a matrix set without its compacted file reads its raw traces") {
    dftu_utils_test::ScopedTestDir d("genesis_raw");
    const dstd::Path dir =
        d.path() / "laghos" / "matrix" / "p1" / "nodes_1" / "ppn_2";
    write_text(dir / "summary.json",
               R"({"ok":true,"app":"laghos","system":"matrix","input":"p1",)"
               R"("nodes":1,"ppn":2,"sets":["s1","s2","s3"]})");
    write_gz(dir / "compacted" / "s1.pfw.gz", "[\n");
    write_gz(dir / "raw" / "s1" / "a-app.pfw.gz", "[\n");
    write_gz(dir / "raw" / "s2" / "b-app.pfw.gz", "[\n");
    write_gz(dir / "raw" / "s2" / "service_h1.pfw.gz", "[\n");
    write_gz(dir / "raw" / "s2" / "dftracer_service" / "other.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 2);
    CHECK(disc.groups[0].files ==
          dstd::Vector<dstd::Path>{dir / "compacted" / "s1.pfw.gz"});
    CHECK(disc.groups[1].sets.at(0).keys.papi_set == "s2");
    CHECK(disc.groups[1].files ==
          dstd::Vector<dstd::Path>{dir / "raw" / "s2" / "b-app.pfw.gz",
                                   dir / "raw" / "s2" / "service_h1.pfw.gz"});
    REQUIRE(disc.skips.size() == 1);
    CHECK(disc.skips[0].reason == "set listed but file missing");
    CHECK(disc.skips[0].file == (dir / "compacted" / "s3.pfw.gz").str());
}

TEST_CASE("path-only sets come from each process's PAPI counters") {
    dftu_utils_test::ScopedTestDir d("genesis_derive");
    const dstd::Path c = d.path() / "minife" / "tioga" / "tioga" / "in" /
                         "nodes_1" / "ppn_1" / "compacted";
    write_gz(c / "nx_N1_ppn1-1_chunk0.pfw.gz",
             rank(1, 0, 100) + papi(1, 0, "PAPI_B", 0) +
                 call(1, 1, "a", 0, 10) + rank(2, 200, 300) +
                 papi(2, 200, "PAPI_A", 0) + call(2, 2, "b", 200, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    CHECK(r.runs[0].lines().find(R"("papi_set":"PAPI_A")") !=
          dstd::String::npos);
    CHECK(r.runs[0].lines().find(R"("path":"b")") != dstd::String::npos);
    CHECK(r.runs[1].lines().find(R"("papi_set":"PAPI_B")") !=
          dstd::String::npos);
}

TEST_CASE("path-only sets that differ only in GPU counters stay apart") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_gpu");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
                 papi(1, 0, "rocp_sdk:::X:device=0", 0) +
                 call(1, 1, "a", 0, 10) + rank(2, 200, 300) +
                 papi(2, 200, "PAPI_A", 0) +
                 papi(2, 200, "rocp_sdk:::Y:device=0", 0) +
                 call(2, 2, "b", 200, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    CHECK(r.runs[0].lines().find(R"("papi_set":"PAPI_A+rocp_sdk:::X")") !=
          dstd::String::npos);
    CHECK(r.runs[1].lines().find(R"("papi_set":"PAPI_A+rocp_sdk:::Y")") !=
          dstd::String::npos);
}

TEST_CASE("GPU counter names from two trace files join per execution") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_gpu_files");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
                 papi(1, 0, "rocp_sdk:::X:device=0", 0) +
                 call(1, 1, "a", 0, 10));
    write_gz(c / "app-1_chunk1.pfw.gz",
             papi(1, 0, "rocp_sdk:::Z:device=0", 0) + rank(2, 200, 300) +
                 papi(2, 200, "PAPI_A", 0) +
                 papi(2, 200, "rocp_sdk:::Y:device=0", 0) +
                 call(2, 2, "b", 200, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    const dstd::String all = r.runs[0].lines() + r.runs[1].lines();
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::X+rocp_sdk:::Z")") !=
          dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::Y")") !=
          dstd::String::npos);
}

TEST_CASE("only tied PAPI lists split by other counters, subsets apart") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_mixed");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    auto proc = [](std::int64_t pid, dstd::StringView papi_name,
                   std::initializer_list<dstd::StringView> others) {
        const std::int64_t t = pid * 100;
        dstd::String out = rank(pid, t, t + 50) + papi(pid, t, papi_name, 0);
        for (auto o : others) out += papi(pid, t, o, 0);
        return out + call(pid, pid, "f", t, 10);
    };
    write_gz(c / "app-1_chunk0.pfw.gz",
             proc(1, "PAPI_A", {"rocp_sdk:::X:device=0"}) +
                 proc(2, "PAPI_A", {"rocp_sdk:::Y:device=0"}) +
                 proc(3, "PAPI_B", {"rocp_sdk:::Z:device=0"}) +
                 proc(4, "PAPI_C", {"rocp_sdk:::X:device=0"}) +
                 proc(5, "PAPI_C",
                      {"rocp_sdk:::X:device=0", "rocp_sdk:::Y:device=0"}));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 5);
    dstd::String all;
    for (const auto& run : r.runs) all += run.lines();
    for (dstd::StringView set :
         {"PAPI_A+rocp_sdk:::X", "PAPI_A+rocp_sdk:::Y", "PAPI_B",
          "PAPI_C+rocp_sdk:::X", "PAPI_C+rocp_sdk:::X+rocp_sdk:::Y"})
        CHECK(all.find(dstd::fmt<"\"papi_set\":\"{}\"">(set)) !=
              dstd::String::npos);
}

TEST_CASE("ranks on different GPUs share one path-only set") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_gpu_ranks");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    write_gz(
        c / "app-1_chunk0.pfw.gz",
        rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
            papi(1, 0, "rocp_sdk:::X:device=0", 0) + call(1, 1, "a", 0, 10) +
            rank(2, 0, 100) + papi(2, 0, "PAPI_A", 0) +
            papi(2, 0, "rocp_sdk:::X:device=1", 0) + call(2, 2, "a", 0, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    CHECK(r.runs[0].lines().find(R"("papi_set":"PAPI_A")") !=
          dstd::String::npos);
}

TEST_CASE("a rank without GPU counters stays in its run's set") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_gpu_missing");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
                 papi(1, 0, "rocp_sdk:::X:device=0", 0) +
                 call(1, 1, "a", 0, 10) + rank(2, 0, 100) +
                 papi(2, 0, "PAPI_A", 0) + call(2, 2, "a", 0, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    CHECK(r.runs[0].lines().find(R"("papi_set":"PAPI_A")") !=
          dstd::String::npos);
}

namespace {

// One rank of an execution with PAPI_A, its GPU counters and one call inside
// [t, t + 50].
dstd::String gpu_rank(std::int64_t pid, std::int64_t t,
                      std::initializer_list<dstd::StringView> others) {
    dstd::String out = rank(pid, t, t + 50) + papi(pid, t, "PAPI_A", 0);
    for (auto o : others) out += papi(pid, t, o, 0);
    return out + call(pid, pid, "f", t, 10);
}

dstd::String all_lines(const GroupResult& r) {
    dstd::String all;
    for (const auto& run : r.runs) all += run.lines();
    return all;
}

}  // namespace

TEST_CASE("multi-rank executions split by GPU counters, by time") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_ppn2");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_2" /
                         "ppn_2" / "compacted";
    dstd::String in;
    // Execution A on 4 ranks, one of which recorded no GPU counter.
    for (std::int64_t pid = 1; pid <= 4; ++pid)
        in += gpu_rank(pid, 0,
                       pid == 4 ? std::initializer_list<dstd::StringView>{}
                                : std::initializer_list<dstd::StringView>{
                                      "rocp_sdk:::X:device=0"});
    // Execution B on 4 ranks, later.
    for (std::int64_t pid = 5; pid <= 8; ++pid)
        in += gpu_rank(pid, 1000, {"rocp_sdk:::Y:device=1"});
    write_gz(c / "app-1_chunk0.pfw.gz", in);
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    const dstd::String all = all_lines(r);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::X")") !=
          dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::Y")") !=
          dstd::String::npos);
}

TEST_CASE("a '+' in a counter name does not join two sets to one name") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_plus");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz", gpu_rank(1, 0, {"x+y"}) +
                                            gpu_rank(2, 1000, {"x", "y"}) +
                                            gpu_rank(3, 2000, {R"(x\\y)"}));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 3);
    const dstd::String all = all_lines(r);
    CHECK(all.find(R"("papi_set":"PAPI_A+x\\+y")") != dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+x+y")") != dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+x\\\\y")") != dstd::String::npos);
}

TEST_CASE("a counter named none keeps its set apart from no counters") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_none");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    auto bare = [](std::int64_t pid, std::int64_t t,
                   std::initializer_list<dstd::StringView> others) {
        dstd::String out = rank(pid, t, t + 50);
        for (auto o : others) out += papi(pid, t, o, 0);
        return out + call(pid, pid, "f", t, 10);
    };
    write_gz(c / "app-1_chunk0.pfw.gz",
             bare(1, 0, {"none"}) + bare(2, 1000, {}) + bare(3, 2000, {"x"}) +
                 bare(4, 3000, {":device=0"}));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 4);
    const dstd::String all = all_lines(r);
    CHECK(all.find(R"("papi_set":"\\none")") != dstd::String::npos);
    CHECK(all.find(R"("papi_set":":device=0")") != dstd::String::npos);
    CHECK(all.find(R"("papi_set":"none")") != dstd::String::npos);
    CHECK(all.find(R"("papi_set":"x")") != dstd::String::npos);
}

TEST_CASE("partial executions apart in time are not merged") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_partial");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             gpu_rank(1, 0, {"rocp_sdk:::X:device=0"}) +
                 gpu_rank(2, 1000, {"rocp_sdk:::Y:device=0"}));
    auto r = process_only(d);
    CHECK(r.runs.empty());
    CHECK(r.skips.size() == 2);
}

TEST_CASE("ranks without GPU counters stay with their own executions") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_strays");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             gpu_rank(1, 0, {"rocp_sdk:::X:device=0"}) + gpu_rank(2, 0, {}) +
                 gpu_rank(3, 1000, {"rocp_sdk:::Y:device=0"}) +
                 gpu_rank(4, 1000, {}));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    const dstd::String all = all_lines(r);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::X")") !=
          dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::Y")") !=
          dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A")") == dstd::String::npos);
}

TEST_CASE("partial executions with the same counters are not merged") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_partial_same");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             gpu_rank(1, 0, {"rocp_sdk:::X:device=0"}) +
                 gpu_rank(2, 1000, {"rocp_sdk:::X:device=0"}));
    auto r = process_only(d);
    CHECK(r.runs.empty());
    REQUIRE(r.skips.size() == 1);
}

TEST_CASE("staggered ranks chain into one execution") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_chain");
    const dstd::Path c = d.path() / "xsbench" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_3" / "compacted";
    auto span = [](std::int64_t pid, std::int64_t start, std::int64_t end,
                   dstd::StringView other) {
        dstd::String out =
            rank(pid, start, end) + papi(pid, start, "PAPI_A", 0);
        if (!other.empty()) out += papi(pid, start, other, 0);
        return out + call(pid, pid, "f", start, 1);
    };
    // Rank 3 overlaps rank 2 only, and only rank 2 reaches it.
    write_gz(c / "app-1_chunk0.pfw.gz",
             span(1, 0, 10, "rocp_sdk:::X:device=0") +
                 span(2, 5, 100, "rocp_sdk:::X:device=1") +
                 span(3, 50, 60, "") +
                 span(4, 1000, 1010, "rocp_sdk:::Y:device=0") +
                 span(5, 1000, 1010, "rocp_sdk:::Y:device=1") +
                 span(6, 1005, 1010, "rocp_sdk:::Y:device=2"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    const dstd::String all = all_lines(r);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::X")") !=
          dstd::String::npos);
    CHECK(all.find(R"("papi_set":"PAPI_A+rocp_sdk:::Y")") !=
          dstd::String::npos);
}

TEST_CASE("a native counter does not rename a path-only PAPI set") {
    dftu_utils_test::ScopedTestDir d("genesis_derive_native");
    const dstd::Path c = d.path() / "minife" / "tioga" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "nx-1_chunk0.pfw.gz",
             rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
                 papi(1, 0, "perf::TASK-CLOCK", 0) + call(1, 1, "a", 0, 10) +
                 rank(2, 200, 300) + papi(2, 200, "PAPI_B", 0) +
                 call(2, 2, "b", 200, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    CHECK(r.runs[0].lines().find(R"("papi_set":"PAPI_A")") !=
          dstd::String::npos);
    CHECK(r.runs[1].lines().find(R"("papi_set":"PAPI_B")") !=
          dstd::String::npos);
}

namespace {

// One GPU_COUNTER launch of `kernel` on rocprofiler's thread 9, with the
// launch fields dftracer writes and `counters` (such as "\"SQ_WAVES\":4").
dstd::String launch(std::int64_t pid, std::int64_t dispatch,
                    dstd::StringView kernel, std::int64_t ts,
                    dstd::StringView counters) {
    return call(pid, 9, kernel, ts, 1, "GPU_COUNTER",
                dstd::fmt<",\"dispatch_id\":{},\"node_id\":4,\"kernel_id\":7,"
                          "\"queue_id\":2,\"correlation_id\":{},\"grid_x\":256,"
                          "\"grid_y\":1,\"grid_z\":1,\"workgroup_x\":256,"
                          "\"workgroup_y\":1,\"workgroup_z\":1,{}">(
                    dispatch, dispatch, counters));
}

// The lines of the run whose papi_set is `set`, or "" when there is none.
dstd::String run_lines(const GroupResult& r, dstd::StringView set) {
    const dstd::String key = dstd::fmt<"\"papi_set\":\"{}\",">(set);
    for (const auto& run : r.runs) {
        dstd::String all = run.lines();
        if (lines_of(all).at(0).find(key) != dstd::String::npos) return all;
    }
    return "";
}

// A toy app run 4 times: a timing run with no counters, a PAPI run and two
// GPU counter passes. Every run has main and the kernels kern (twice) and
// kern2, and the host reads GPU power.
dstd::String toy_app_runs() {
    auto timing = [](std::int64_t pid, std::int64_t t) {
        return call(pid, pid, "main", t, 100) +
               call(pid, 50, "kern", t + 10, 5, "KERNEL_DISPATCH",
                    dstd::fmt<",\"tid\":{}">(pid)) +
               call(pid, 50, "kern", t + 20, 5, "KERNEL_DISPATCH",
                    dstd::fmt<",\"tid\":{}">(pid)) +
               call(pid, 50, "kern2", t + 30, 5, "KERNEL_DISPATCH",
                    dstd::fmt<",\"tid\":{}">(pid));
    };
    dstd::String out;
    for (std::int64_t t = 0; t <= 800; t += 100)
        out += host("gpu", "power.socket_0", t, R"("GPU_0":100)");
    out += rank(1, 0, 100) + timing(1, 0);
    out += rank(2, 200, 300) + papi(2, 200, "PAPI_A", 0) +
           papi(2, 300, "PAPI_A", 50) + timing(2, 200);
    out += rank(3, 400, 500) + call(3, 3, "main", 400, 100) +
           launch(3, 1, "kern", 410, R"("SQ_WAVES":4,"SQ_INSTS_VALU":100)") +
           launch(3, 2, "kern", 420, R"("SQ_WAVES":6,"SQ_INSTS_VALU":50)") +
           launch(3, 3, "kern2", 430, R"("SQ_WAVES":1,"SQ_INSTS_VALU":7)");
    out +=
        rank(4, 600, 700) + call(4, 4, "main", 600, 100) +
        launch(4, 1, "kern", 610,
               R"("GRBM_GUI_ACTIVE":10,"SQ_LEVEL_WAVES":2)") +
        launch(4, 2, "kern", 620,
               R"("GRBM_GUI_ACTIVE":30,"SQ_LEVEL_WAVES":4)") +
        launch(4, 3, "kern2", 630, R"("GRBM_GUI_ACTIVE":5,"SQ_LEVEL_WAVES":0)");
    return out;
}

}  // namespace

TEST_CASE("timing, PAPI and GPU counter runs of one app are all written") {
    dftu_utils_test::ScopedTestDir d("genesis_gpu_counter_runs");
    const dstd::Path c = d.path() / "laghos" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz", toy_app_runs());
    auto r = process_only(d);
    for (const auto& s : r.skips) MESSAGE(s.reason);
    CHECK(r.skips.empty());
    REQUIRE(r.runs.size() == 4);
    const dstd::String timing = run_lines(r, "none");
    const dstd::String cpu = run_lines(r, "PAPI_A");
    const dstd::String gpu1 = run_lines(r, "SQ_INSTS_VALU+SQ_WAVES");
    const dstd::String gpu2 = run_lines(r, "GRBM_GUI_ACTIVE+SQ_LEVEL_WAVES");
    REQUIRE_FALSE(timing.empty());
    REQUIRE_FALSE(cpu.empty());
    REQUIRE_FALSE(gpu1.empty());
    REQUIRE_FALSE(gpu2.empty());

    // The timing runs keep their kernel times and their power.
    const auto kern = line_in(timing, "func", {R"("path":"main;kern",)"});
    CHECK(str(kern, "/cat") == "KERNEL_DISPATCH");
    CHECK(num(kern, "/count") == 2);
    CHECK_FALSE(
        counter_in(timing, "main;kern", "gpu.power.socket_0.GPU_0").empty());
    CHECK_FALSE(counter_in(cpu, "main;kern", "PAPI_A").empty());

    // Exact sums per kernel and stats per launch.
    const auto waves = counter_in(gpu1, "main;kern", "SQ_WAVES");
    REQUIRE_FALSE(waves.empty());
    CHECK(str(waves, "/scope") == "pid");
    CHECK(str(waves, "/kind") == "delta");
    CHECK(str(waves, "/name") == "kern");
    CHECK(num(waves, "/v/n") == 2);
    CHECK(num(waves, "/v/sum") == 10);
    CHECK(num(waves, "/v/min") == 4);
    CHECK(num(waves, "/v/max") == 6);
    CHECK(num(waves, "/v/avg") == 5);
    CHECK(num(counter_in(gpu1, "main;kern", "SQ_INSTS_VALU"), "/v/sum") == 150);
    CHECK(num(counter_in(gpu1, "main;kern2", "SQ_WAVES"), "/v/sum") == 1);
    CHECK(num(counter_in(gpu2, "main;kern", "GRBM_GUI_ACTIVE"), "/v/sum") ==
          40);

    // A level counter is kept per launch but has no sum.
    const auto level = counter_in(gpu2, "main;kern", "SQ_LEVEL_WAVES");
    REQUIRE_FALSE(level.empty());
    CHECK(str(level, "/kind") == "gauge");
    CHECK_FALSE(has(level, "/v/sum"));
    CHECK(num(level, "/v/avg") == 3);

    // The launches are func records of their own cat, with no counters but
    // their own: their times are not the kernel's real time.
    const auto launches = line_in(gpu1, "func", {R"("path":"main;kern",)"});
    CHECK(str(launches, "/cat") == "GPU_COUNTER");
    CHECK(num(launches, "/count") == 2);
    CHECK(counter_in(gpu1, "main;kern", "gpu.power.socket_0.GPU_0").empty());
    CHECK_FALSE(counter_in(gpu1, "main", "gpu.power.socket_0.GPU_0").empty());
    for (const auto* meta : {"dispatch_id", "node_id", "kernel_id", "queue_id",
                             "correlation_id", "grid_x", "workgroup_z"})
        CHECK(counter_in(gpu1, "main;kern", meta).empty());
}

TEST_CASE("a run with no counters is not skipped beside GPU counter runs") {
    // GPU counter runs have no PAPI counters, so their processes were counted
    // with the timing run's: "expected 1 processes, found 3".
    dftu_utils_test::ScopedTestDir d("genesis_gpu_counter_none");
    const dstd::Path c = d.path() / "laghos" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             rank(1, 0, 100) + call(1, 1, "main", 0, 100) + rank(2, 200, 300) +
                 launch(2, 1, "kern", 210, R"("SQ_WAVES":4)") +
                 rank(3, 400, 500) +
                 launch(3, 1, "kern", 410, R"("GRBM_GUI_ACTIVE":4)"));
    auto r = process_only(d);
    CHECK_FALSE(skipped_with(r, "processes"));
    CHECK(r.skips.empty());
    REQUIRE(r.runs.size() == 3);
    CHECK_FALSE(run_lines(r, "none").empty());
    CHECK(num(counter_in(run_lines(r, "SQ_WAVES"), "kern", "SQ_WAVES"),
              "/v/sum") == 4);
}

TEST_CASE("a GPU counter launch outside its process keeps its counters") {
    dftu_utils_test::ScopedTestDir d("genesis_gpu_counter_outside");
    matrix_run(d, 1,
               rank(1, 100, 200) + call(1, 1, "main", 100, 100) +
                   launch(1, 1, "kern", 10, R"("SQ_WAVES":3)") +
                   launch(1, 2, "kern", 150, R"("SQ_WAVES":5)"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(counter(r, "kern", "SQ_WAVES"), "/v/sum") == 3);
    CHECK(num(counter(r, "main;kern", "SQ_WAVES"), "/v/sum") == 5);
}

TEST_CASE("a lone GPU counter pass is named by its counters, not none") {
    // Named none, it would get the run id of a timing run of the same app.
    dftu_utils_test::ScopedTestDir d("genesis_gpu_counter_alone");
    const dstd::Path c = d.path() / "laghos" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_1" / "compacted";
    write_gz(c / "app-1_chunk0.pfw.gz",
             rank(1, 0, 100) + launch(1, 1, "kern", 10, R"("SQ_WAVES":4)"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    CHECK_FALSE(run_lines(r, "SQ_WAVES").empty());
}

TEST_CASE("GPU counters of ranks in two files add up per kernel") {
    // Two ranks per run and two files, so launches are remapped from each
    // file and merged from the parts the ranks are walked in.
    dftu_utils_test::ScopedTestDir d("genesis_gpu_counter_files");
    const dstd::Path c = d.path() / "laghos" / "tuolumne" / "in" / "nodes_1" /
                         "ppn_2" / "compacted";
    auto timing = [](std::int64_t pid, std::int64_t t) {
        return rank(pid, t, t + 100) + call(pid, pid, "main", t, 100) +
               call(pid, pid, dstd::fmt<"io{}">(pid), t + 1, 1, "POSIX");
    };
    auto pass = [](std::int64_t pid, std::int64_t t, std::int64_t waves) {
        return rank(pid, t, t + 100) + call(pid, pid, "main", t, 100) +
               launch(pid, 1, "kern", t + 10,
                      dstd::fmt<R"("SQ_WAVES":{},"SQ_LEVEL_WAVES":{})">(
                          waves, 2 * waves)) +
               launch(pid, 2, "kern", t + 20,
                      dstd::fmt<R"("SQ_LEVEL_WAVES":{},"SQ_WAVES":{})">(
                          2 * (waves + 1), waves + 1));
    };
    write_gz(c / "app-1_chunk0.pfw.gz",
             timing(1, 0) + timing(2, 0) + pass(3, 1000, 10));
    write_gz(c / "app-2_chunk0.pfw.gz", pass(4, 1000, 100));
    auto r = process_only(d);
    for (const auto& s : r.skips) MESSAGE(s.reason);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    CHECK_FALSE(run_lines(r, "none").empty());
    const dstd::String gpu = run_lines(r, "SQ_LEVEL_WAVES+SQ_WAVES");
    const auto waves = counter_in(gpu, "main;kern", "SQ_WAVES");
    CHECK(num(waves, "/v/n") == 4);
    CHECK(num(waves, "/v/sum") == 10 + 11 + 100 + 101);
    CHECK(num(waves, "/v/max") == 101);
    const auto level = counter_in(gpu, "main;kern", "SQ_LEVEL_WAVES");
    CHECK(str(level, "/kind") == "gauge");
    CHECK(num(level, "/v/n") == 4);
    CHECK(num(level, "/v/max") == 202);
    CHECK(num(level, "/v/avg") == doctest::Approx(2 * 222 / 4.0));
    CHECK_FALSE(has(level, "/v/sum"));
}

TEST_CASE("a matrix summary without app and system takes them from the path") {
    dftu_utils_test::ScopedTestDir d("genesis_v1path");
    const dstd::Path dir =
        d.path() / "minife" / "matrix" / "input_9" / "nodes_1" / "ppn_1";
    write_text(dir / "summary.json",
               R"({"ok":true,"input":"9","nodes":1,"ppn":1,"sets":["s1"]})");
    write_gz(dir / "compacted" / "s1.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 1);
    const RunKeys& k = disc.groups[0].sets.at(0).keys;
    CHECK(k.app == "minife");
    CHECK(k.system == "matrix");
    CHECK(k.unique_input == "input_9");
}

TEST_CASE("discover reports directory-level problems as skips") {
    dftu_utils_test::ScopedTestDir d("genesis_dirskip");
    const dstd::Path base = d.path() / "a" / "s";
    write_text(base / "i1" / "nodes_1" / "ppn_1" / "summary.json", "{not json");
    write_text(base / "i2" / "nodes_1" / "ppn_1" / "summary.json",
               R"({"ok":false,"sets":[]})");
    write_text(base / "i3" / "nodes_1" / "ppn_1" / "summary.json",
               R"({"ok":true,"app":"a","system":"s","input":"i3","nodes":1,)"
               R"("ppn":1,"sets":["missing"]})");
    auto disc = discover_dir(d);
    CHECK(disc.groups.empty());
    REQUIRE(disc.skips.size() == 3);
    CHECK(disc.skips[0].reason == "unparsable JSON");
    CHECK(disc.skips[1].reason == "\"ok\" is false");
    CHECK(disc.skips[2].reason == "set listed but file missing");
}

TEST_CASE("the same function under two parents gives two records") {
    dftu_utils_test::ScopedTestDir d("genesis_paths");
    matrix_run(
        d, 2,
        rank(1, 0, 1000) + rank(2, 0, 1000) + call(1, 1, "main", 0, 1000) +
            call(1, 1, "SolveVelocity", 10, 190) +
            call(1, 1, "ForceMult", 20, 80) + call(1, 1, "cudaMemcpy", 30, 10) +
            call(1, 1, "SolveEnergy", 300, 100) +
            call(1, 1, "cudaMemcpy", 310, 10) + call(2, 2, "main", 0, 1000));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    const auto a = record(r, "main;SolveVelocity;ForceMult;cudaMemcpy");
    const auto b = record(r, "main;SolveEnergy;cudaMemcpy");
    REQUIRE(!a.empty());
    REQUIRE(!b.empty());
    CHECK(num(a, "/depth") == 3);
    CHECK(str(a, "/name") == "cudaMemcpy");
    CHECK(str(b, "/name") == "cudaMemcpy");
    CHECK(a.find(R"("parent":"main;SolveVelocity;ForceMult")") !=
          dstd::String::npos);
    CHECK_FALSE(has(record(r, "main"), "/parent"));
    CHECK(num(record(r, "main"), "/count") == 2);
}

TEST_CASE("duration aggregates are exact across ranks") {
    dftu_utils_test::ScopedTestDir d("genesis_exact");
    matrix_run(d, 2,
               rank(1, 0, 1000) + rank(2, 0, 1000) +
                   call(1, 1, "main", 0, 1000) + call(1, 1, "X", 10, 5) +
                   call(2, 2, "main", 0, 1000) + call(2, 2, "X", 10, 7) +
                   call(2, 2, "X", 100, 9));
    auto r = process_only(d);
    const auto x = record(r, "main;X");
    CHECK(num(x, "/count") == 3);
    CHECK(num(x, "/dur/min") == 5);
    CHECK(num(x, "/dur/max") == 9);
    CHECK(num(x, "/dur/sum") == 21);
    CHECK(num(x, "/dur/avg") == 7);
}

TEST_CASE("a line the DOM parser refuses is processed") {
    dftu_utils_test::ScopedTestDir d("genesis_refused");
    dstd::String t = rank(1, 0, 1000) + call(1, 1, "main", 0, 1000);
    for (int k = 0; k < dftu_utils_test::REFUSED_KINDS; ++k)
        t += call(1, 1, "X", 10 + k * 20, 5, "CPP_APP",
                  "," + dftu_utils_test::refused_member(k));
    matrix_run(d, 1, t);
    auto r = process_only(d);
    CHECK(r.skips.empty());
    const auto x = record(r, "main;X");
    CHECK(num(x, "/count") == dftu_utils_test::REFUSED_KINDS);
    CHECK(num(x, "/dur/sum") == 5 * dftu_utils_test::REFUSED_KINDS);
}

TEST_CASE("per-process counters are pro-rated by overlap") {
    dftu_utils_test::ScopedTestDir d("genesis_prorate");
    matrix_run(d, 1,
               rank(1, 0, 1000) + papi(1, 0, "PAPI_TOT_CYC", 0) +
                   papi(1, 100, "PAPI_TOT_CYC", 1000) +
                   papi(1, 200, "PAPI_TOT_CYC", 2000) +
                   call(1, 1, "main", 0, 1000) + call(1, 1, "work", 50, 100));
    auto r = process_only(d);
    const auto w = counter(r, "main;work", "PAPI_TOT_CYC");
    REQUIRE(!w.empty());
    CHECK(num(w, "/v/sum") == doctest::Approx(1500));
    CHECK(num(w, "/v/n") == 1);
    CHECK(num(counter(r, "main", "PAPI_TOT_CYC"), "/v/sum") ==
          doctest::Approx(3000));
    CHECK(str(w, "/name") == "work");
    CHECK(str(w, "/scope") == "pid");
    CHECK(str(w, "/kind") == "delta");
}

TEST_CASE("host count-like counters are split across the ranks of a host") {
    dftu_utils_test::ScopedTestDir d("genesis_net");
    dstd::String t =
        host("net", "net-  hsi0", 0, R"("bytes_sent":0)") +
        host("net", "net-  hsi0", 1000, R"("bytes_sent":100000000)");
    for (int pid = 1; pid <= 4; ++pid)
        t += rank(pid, 0, 1000) + call(pid, pid, "ForceMult", 0, 1000);
    matrix_run(d, 4, t);
    auto r = process_only(d);
    const auto f = counter(r, "ForceMult", "net-hsi0.bytes_sent");
    CHECK(num(f, "/v/sum") == doctest::Approx(100000000));
    CHECK(num(f, "/v/n") == 4);
    CHECK(str(f, "/scope") == "host");
}

TEST_CASE("host levels are time-weighted and per-core cpu is dropped") {
    dftu_utils_test::ScopedTestDir d("genesis_cpu");
    matrix_run(d, 1,
               rank(1, 0, 1000) + host("sys", "cpu", 0, R"("user_pct":99)") +
                   host("sys", "cpu", 30, R"("user_pct":10)") +
                   host("sys", "cpu", 70, R"("user_pct":40)") +
                   host("sys", "cpu-0", 30, R"("user_pct":5)") +
                   host("sys", "cpu-0", 70, R"("user_pct":5)") +
                   call(1, 1, "work", 0, 40));
    auto r = process_only(d);
    const auto w = counter(r, "work", "cpu.user_pct");
    REQUIRE(!w.empty());
    CHECK(num(w, "/v/min") == doctest::Approx(17.5));
    CHECK(str(w, "/kind") == "gauge");
    CHECK(str(w, "/scope") == "host");
    CHECK_FALSE(has(w, "/v/sum"));
    CHECK(has(w, "/v/avg"));
    CHECK(counter(r, "work", "cpu-0.user_pct").empty());
}

TEST_CASE("matrix GPU CSV values become per-GPU gauges") {
    dftu_utils_test::ScopedTestDir d("genesis_csv");
    const dstd::Path dir = matrix_run(
        d, 1,
        R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"hhash":"h1","name":"node1","value":"h1"}})"
        "\n" +
            rank(1, 0, 1000) + call(1, 1, "work", 0, 200));
    write_text(
        dir / "raw" / "set1" / "dftracer_service" / "gpu_power_node1.csv",
        "0.000000000,node1,0, 50.00, 0, 0\n"
        "0.000100000,node1,0, 60.00, 10, 512\n"
        "0.000200000,node1,0, 80.00, 30, 1024\n");
    auto r = process_only(d);
    CHECK(num(counter(r, "work", "gpu.power.GPU_0"), "/v/avg") ==
          doctest::Approx(70));
    CHECK(num(counter(r, "work", "gpu.utilization.GPU_0"), "/v/avg") ==
          doctest::Approx(20));
    CHECK(num(counter(r, "work", "gpu.memory_used.GPU_0"), "/v/avg") ==
          doctest::Approx(768));
    CHECK(str(counter(r, "work", "gpu.power.GPU_0"), "/kind") == "gauge");
}

TEST_CASE("GPU events nest under the host thread named by args.tid") {
    dftu_utils_test::ScopedTestDir d("genesis_gpu");
    matrix_run(
        d, 1,
        rank(1, 0, 1000) + call(1, 11, "operator()", 100, 200) +
            call(1, 99, "kern", 150, 10, "KERNEL_DISPATCH", R"(,"tid":11)"));
    auto r = process_only(d);
    CHECK_FALSE(record(r, "operator();kern").empty());
}

TEST_CASE("async GPU events attach under the host call at their start") {
    dftu_utils_test::ScopedTestDir d("genesis_async");
    matrix_run(
        d, 1,
        rank(1, 0, 1000) + call(1, 11, "main", 0, 1000) +
            call(1, 99, "MemcpyDtoH", 100, 100, "CUDA_MEMCPY", R"(,"tid":11)") +
            call(1, 98, "StreamSynchronize", 150, 100, "CUDA_SYNC",
                 R"(,"tid":11)"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(record(r, "main;MemcpyDtoH"), "/depth") == 1);
    CHECK(num(record(r, "main;StreamSynchronize"), "/depth") == 1);
}

TEST_CASE("a GPU tracer thread attaches to the rank's main thread") {
    dftu_utils_test::ScopedTestDir d("genesis_cupti");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 1, "main", 0, 1000) +
                   call(1, 7, "MemcpyDtoH", 100, 100, "CUDA_MEMCPY",
                        R"(,"correlation_id":5)") +
                   call(1, 7, "ContextSynchronize", 150, 100, "CUDA_SYNC",
                        R"(,"correlation_id":6)") +
                   call(1, 7, "OverheadUnknown", 120, 200, "CUDA_OVERHEAD"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK_FALSE(record(r, "main;MemcpyDtoH").empty());
    CHECK_FALSE(record(r, "main;ContextSynchronize").empty());
    CHECK_FALSE(record(r, "main;OverheadUnknown").empty());
}

TEST_CASE("a kernel on the launching thread keeps that thread's calls nested") {
    // dftracer writes a HIP kernel on the tid of the thread that launched it,
    // here the main thread, so the thread must not turn into a GPU lane.
    dftu_utils_test::ScopedTestDir d("genesis_kernel_on_main");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 1, "main", 0, 1000) +
                   call(1, 1, "step", 100, 300) +
                   call(1, 1, "read", 110, 20, "POSIX") +
                   call(1, 1, "kern", 150, 30, "KERNEL_DISPATCH",
                        R"(,"correlation_id":7)") +
                   call(1, 1, "allreduce", 200, 50, "RCCL_API",
                        R"(,"correlation_id":8)") +
                   call(1, 1, "copy", 210, 10, "POSIX"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(record(r, "main;step"), "/depth") == 1);
    CHECK(num(record(r, "main;step;read"), "/depth") == 2);
    CHECK(str(record(r, "main;step;kern"), "/cat") == "KERNEL_DISPATCH");
    // An RCCL API call has a correlation_id but is a host call.
    CHECK(num(record(r, "main;step;allreduce;copy"), "/depth") == 3);
}

TEST_CASE("with thread ids off, host calls nest and GPU calls attach") {
    // dftracer writes tid 0 for every call and the launching thread in
    // args.tid of a GPU call. A CUDA overhead has neither.
    dftu_utils_test::ScopedTestDir d("genesis_tids_off");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 0, "main", 0, 1000) +
                   call(1, 0, "step", 100, 300) +
                   call(1, 0, "kern", 150, 30, "KERNEL_DISPATCH",
                        R"(,"tid":4242,"correlation_id":5)") +
                   call(1, 0, "Overhead", 120, 400, "CUDA_OVERHEAD") +
                   call(1, 0, "read", 200, 10, "POSIX"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(record(r, "main;step"), "/depth") == 1);
    CHECK(num(record(r, "main;step;kern"), "/depth") == 2);
    CHECK(num(record(r, "main;step;read"), "/depth") == 2);
    CHECK(num(record(r, "main;step;Overhead"), "/depth") == 2);
}

TEST_CASE("a host call and a kernel of one name get a record each") {
    dftu_utils_test::ScopedTestDir d("genesis_same_name");
    matrix_run(d, 1,
               rank(1, 0, 1000) + papi(1, 0, "PAPI_TOT_CYC", 0) +
                   papi(1, 1000, "PAPI_TOT_CYC", 1000) +
                   call(1, 1, "main", 0, 1000) + call(1, 1, "foo", 100, 200) +
                   call(1, 1, "foo", 400, 200) +
                   call(1, 1, "foo", 330, 30, "KERNEL_DISPATCH",
                        R"(,"correlation_id":1)"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    const auto host =
        find_line(r, "func", {R"("path":"main;foo",)", R"("cat":"CPP_APP",)"});
    const auto kern = find_line(
        r, "func", {R"("path":"main;foo",)", R"("cat":"KERNEL_DISPATCH",)"});
    CHECK(num(host, "/count") == 2);
    CHECK(num(kern, "/count") == 1);
    CHECK(num(host, "/dur/max") == 200);
    CHECK(num(kern, "/dur/max") == 30);
    const auto hc = find_line(r, "counter",
                              {R"("path":"main;foo",)", R"("cat":"CPP_APP",)",
                               R"("metric":"PAPI_TOT_CYC",)"});
    const auto kc =
        find_line(r, "counter",
                  {R"("path":"main;foo",)", R"("cat":"KERNEL_DISPATCH",)",
                   R"("metric":"PAPI_TOT_CYC",)"});
    CHECK(num(hc, "/v/sum") == doctest::Approx(400));
    CHECK(num(kc, "/v/sum") == doctest::Approx(30));
}

TEST_CASE("records of one path and two cats merge per cat across ranks") {
    // Two ranks in two files, walked in parts and merged by path and cat.
    dftu_utils_test::ScopedTestDir d("genesis_same_name_files");
    const dstd::Path c =
        d.path() / "app" / "sys" / "in" / "nodes_1" / "ppn_2" / "compacted";
    auto rank_calls = [](std::int64_t pid) {
        return rank(pid, 0, 1000) + call(pid, pid, "main", 0, 1000) +
               call(pid, pid, "foo", 100, 200) +
               call(pid, pid, "foo", 330, 30, "KERNEL_DISPATCH",
                    R"(,"correlation_id":1)") +
               call(pid, pid, "bar", 120, 10, "POSIX");
    };
    write_gz(c / "app-1_chunk0.pfw.gz", rank_calls(1));
    write_gz(c / "app-2_chunk0.pfw.gz", rank_calls(2));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    const dstd::String lines = r.runs[0].lines();
    CHECK(num(line_in(lines, "func",
                      {R"("path":"main;foo",)", R"("cat":"CPP_APP",)"}),
              "/count") == 2);
    CHECK(num(line_in(lines, "func",
                      {R"("path":"main;foo",)", R"("cat":"KERNEL_DISPATCH",)"}),
              "/count") == 2);
    CHECK(num(line_in(lines, "func", {R"("path":"main;foo;bar",)"}),
              "/count") == 2);
    CHECK(lines_of(lines).size() == 1 + 4);
}

TEST_CASE("a CUDA peer copy on a host thread does not open a scope") {
    dftu_utils_test::ScopedTestDir d("genesis_p2p");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 1, "main", 0, 1000) +
                   call(1, 1, "MemcpyPtoP", 100, 200, "CUDA_MEMCPY_P2P",
                        R"(,"correlation_id":3)") +
                   call(1, 1, "read", 150, 10, "POSIX"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(record(r, "main;MemcpyPtoP"), "/depth") == 1);
    CHECK(num(record(r, "main;read"), "/depth") == 1);
}

TEST_CASE("a GPU tracer thread attaches to the main thread, not to tid 0") {
    // One host call with no tid (read as 0) must not move GPU calls of a
    // callback thread off the main thread when thread ids are on.
    dftu_utils_test::ScopedTestDir d("genesis_stray_tid0");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 1, "main", 0, 1000) +
                   call(1, 1, "step", 100, 300) + call(1, 0, "stray", 600, 10) +
                   launch(1, 1, "kern", 150, R"("SQ_WAVES":4)"));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    CHECK(num(record(r, "main;step;kern"), "/depth") == 2);
    CHECK(num(counter(r, "main;step;kern", "SQ_WAVES"), "/v/sum") == 4);
}

TEST_CASE("two host cats of one path share their child in one rank") {
    // One rank is walked in one part, so no merge can join the children.
    dftu_utils_test::ScopedTestDir d("genesis_shared_child");
    matrix_run(d, 1,
               rank(1, 0, 1000) + call(1, 1, "main", 0, 1000) +
                   call(1, 1, "foo", 100, 100) + call(1, 1, "x", 110, 10) +
                   call(1, 1, "foo", 400, 100, "POSIX") +
                   call(1, 1, "x", 410, 10) +
                   call(1, 1, "kfd", 600, 100, "KFD_PAGE_FAULT") +
                   call(1, 1, "y", 650, 10));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    const dstd::String lines = r.runs[0].lines();
    CHECK(num(record(r, "main;foo;x"), "/count") == 2);
    dstd::StringView rest(lines);
    std::size_t children = 0;
    for (auto at = rest.find(R"("path":"main;foo;x",)"); at != rest.npos;
         at = rest.find(R"("path":"main;foo;x",)", at + 1))
        ++children;
    CHECK(children == 1);
    // A KFD_ event is GPU activity, so it opens no scope.
    CHECK(str(record(r, "main;kfd"), "/cat") == "KFD_PAGE_FAULT");
    CHECK(num(record(r, "main;y"), "/depth") == 1);
}

TEST_CASE("records gain a cat from later ranks and share children by path") {
    // Rank 1 has one cat at main;foo. Rank 2 adds two more cats there and a
    // new path with two cats. Rank 3 has all of them, so the merge appends to
    // a chain and matches records along it. Two host cats of one path share
    // their child.
    dftu_utils_test::ScopedTestDir d("genesis_merge_chain");
    const dstd::Path c =
        d.path() / "app" / "sys" / "in" / "nodes_1" / "ppn_3" / "compacted";
    auto host_foo = [](std::int64_t pid) {
        return rank(pid, 0, 1000) + call(pid, pid, "main", 0, 1000) +
               call(pid, pid, "foo", 100, 100) + call(pid, pid, "x", 110, 10);
    };
    auto more = [](std::int64_t pid) {
        return call(pid, pid, "foo", 330, 30, "KERNEL_DISPATCH",
                    R"(,"correlation_id":1)") +
               call(pid, pid, "foo", 400, 100, "POSIX") +
               call(pid, pid, "x", 410, 10) + call(pid, pid, "bar", 600, 50) +
               call(pid, pid, "bar", 700, 10, "KERNEL_DISPATCH",
                    R"(,"correlation_id":2)");
    };
    write_gz(c / "app-1_chunk0.pfw.gz", host_foo(1));
    write_gz(c / "app-2_chunk0.pfw.gz", host_foo(2) + more(2));
    write_gz(c / "app-3_chunk0.pfw.gz", host_foo(3) + more(3));
    auto r = process_only(d);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 1);
    const dstd::String lines = r.runs[0].lines();
    auto count = [&](dstd::StringView path, dstd::StringView cat) {
        return num(line_in(lines, "func",
                           {dstd::fmt<"\"path\":\"{}\",">(path),
                            dstd::fmt<"\"cat\":\"{}\",">(cat)}),
                   "/count");
    };
    CHECK(count("main;foo", "CPP_APP") == 3);
    CHECK(count("main;foo", "KERNEL_DISPATCH") == 2);
    CHECK(count("main;foo", "POSIX") == 2);
    CHECK(count("main;foo;x", "CPP_APP") == 5);
    CHECK(count("main;bar", "CPP_APP") == 2);
    CHECK(count("main;bar", "KERNEL_DISPATCH") == 2);
    // run, main and the six records above
    CHECK(lines_of(lines).size() == 1 + 7);
}

TEST_CASE("events outside the process window are depth-0 duration records") {
    dftu_utils_test::ScopedTestDir d("genesis_window");
    matrix_run(d, 1,
               rank(1, 1000, 2000) + papi(1, 1000, "PAPI_TOT_CYC", 0) +
                   papi(1, 2000, "PAPI_TOT_CYC", 5) +
                   call(1, 1, "main", 1000, 1000) +
                   call(1, 2, "cudaMalloc", 5, 3, "CUDA_RUNTIME_API"));
    auto r = process_only(d);
    const auto c = record(r, "cudaMalloc");
    REQUIRE(!c.empty());
    CHECK(num(c, "/depth") == 0);
    CHECK(find_line(r, "counter", {R"("path":"cudaMalloc",)"}).empty());
    CHECK_FALSE(counter(r, "main", "PAPI_TOT_CYC").empty());
}

TEST_CASE("a truncated trace file skips the run and names the file") {
    dftu_utils_test::ScopedTestDir d("genesis_trunc");
    dstd::String t = rank(1, 0, 1000);
    for (int i = 0; i < 2000; ++i) t += call(1, 1, "w", i * 10, 5);
    const dstd::Path dir = matrix_run(d, 1, t);
    const dstd::Path f = dir / "compacted" / "set1.pfw.gz";
    REQUIRE(dstd::fs::resize_file(f, dstd::fs::file_size(f).value() / 2)
                .has_value());
    auto r = process_only(d);
    CHECK(r.runs.empty());
    CHECK(skipped_with(r, dstd::String(f.str())));
    CHECK_FALSE(r.over_budget);
}

TEST_CASE("missing process markers or processes skip the run") {
    dftu_utils_test::ScopedTestDir a("genesis_noend");
    matrix_run(a, 2,
               rank(1, 0, 1000) + marker(2, "start", 0) +
                   call(1, 1, "m", 0, 10) + call(2, 2, "m", 0, 10));
    CHECK(skipped_with(process_only(a), "lacks dftracer start or end"));

    dftu_utils_test::ScopedTestDir b("genesis_noproc");
    matrix_run(b, 2, rank(1, 0, 1000) + call(1, 1, "m", 0, 10));
    CHECK(skipped_with(process_only(b), "expected 2 processes, found 1"));
}

TEST_CASE("a child that ends after its parent skips the run") {
    dftu_utils_test::ScopedTestDir d("genesis_overlap");
    matrix_run(
        d, 1,
        rank(1, 0, 1000) + call(1, 1, "p", 0, 100) + call(1, 1, "c", 50, 100));
    CHECK(skipped_with(process_only(d), "ends after its parent"));
}

TEST_CASE("an overlap in any process skips the run, naming the first") {
    // The two processes are walked in parts of their own and merged.
    dftu_utils_test::ScopedTestDir one("genesis_overlap_second");
    matrix_run(one, 2,
               rank(1, 0, 1000) + rank(2, 0, 1000) + call(1, 1, "p1", 0, 100) +
                   call(1, 1, "k1", 10, 20) + call(2, 2, "p2", 0, 100) +
                   call(2, 2, "c2", 50, 100));
    const auto second = process_only(one);
    CHECK(second.runs.empty());
    CHECK(skipped_with(second, "call c2 at ts 50 ends after its parent p2"));

    dftu_utils_test::ScopedTestDir both("genesis_overlap_both");
    matrix_run(both, 2,
               rank(1, 0, 1000) + rank(2, 0, 1000) + call(1, 1, "p1", 0, 100) +
                   call(1, 1, "c1", 60, 100) + call(2, 2, "p2", 0, 100) +
                   call(2, 2, "c2", 50, 100));
    const auto first = process_only(both);
    CHECK(first.runs.empty());
    CHECK(skipped_with(first, "call c1 at ts 60 ends after its parent p1"));
}

TEST_CASE("tioga v2 processes are assigned to sets by PAPI counters") {
    auto make = [](const dftu_utils_test::ScopedTestDir& d,
                   dstd::StringView extra) {
        const dstd::Path dir =
            d.path() / "l" / "tioga" / "tioga" / "c" / "nodes_1" / "ppn_1";
        write_text(dir / "summary.json",
                   R"({"application":"l","case":"c","nodes":1,"ppn":1,)"
                   R"("runs":{"sA":{"papi_counters":["PAPI_A"]},)"
                   R"("sB":{"papi_counters":["PAPI_B"]}}})");
        write_gz(dir / "compacted" / "c_N1_ppn1-1_chunk0.pfw.gz",
                 rank(1, 0, 100) + papi(1, 0, "PAPI_A", 0) +
                     call(1, 1, "a", 0, 10) + rank(2, 200, 300) +
                     papi(2, 200, "PAPI_B", 0) + call(2, 2, "b", 200, 10) +
                     dstd::String(extra));
    };
    dftu_utils_test::ScopedTestDir ok("genesis_sets");
    make(ok, "");
    auto disc = discover_dir(ok);
    REQUIRE(disc.groups.size() == 1);
    auto r = process(disc.groups[0]);
    REQUIRE(r.skips.empty());
    REQUIRE(r.runs.size() == 2);
    CHECK(r.runs[0].lines().find(R"("papi_set":"sA")") != dstd::String::npos);
    CHECK(r.runs[0].lines().find(R"("path":"a")") != dstd::String::npos);
    CHECK(r.runs[1].lines().find(R"("path":"b")") != dstd::String::npos);

    dftu_utils_test::ScopedTestDir gpu("genesis_sets_gpu");
    make(gpu, papi(1, 50, "rocp_sdk:::X:device=0", 0) +
                  papi(2, 250, "rocp_sdk:::Y:device=0", 0));
    auto disc_gpu = discover_dir(gpu);
    auto r_gpu = process(disc_gpu.groups.at(0));
    CHECK(r_gpu.skips.empty());
    CHECK(r_gpu.runs.size() == 2);

    dftu_utils_test::ScopedTestDir bad("genesis_sets_bad");
    make(bad, rank(3, 0, 10) + papi(3, 0, "PAPI_C", 0));
    auto disc2 = discover_dir(bad);
    auto r2 = process(disc2.groups.at(0));
    CHECK(r2.runs.empty());
    CHECK(skipped_with(r2, "match no set"));
}

TEST_CASE("percentiles are within the sketch accuracy") {
    dftu_utils_test::ScopedTestDir d("genesis_sketch");
    std::mt19937 rng(7);
    std::uniform_int_distribution<int> dist(1, 10000);
    dstd::Vector<int> durs;
    dstd::String t = rank(1, 0, 400000000);
    for (int i = 0; i < 10000; ++i) {
        durs.push_back(dist(rng));
        t += call(1, 1, "w", static_cast<std::int64_t>(i) * 20000, durs.back());
    }
    matrix_run(d, 1, t);
    auto r = process_only(d);
    std::sort(durs.begin(), durs.end());
    const double exact = durs[durs.size() / 2];
    CHECK(std::abs(num(record(r, "w"), "/dur/p50") - exact) / exact <=
          SKETCH_ACCURACY + 1e-9);
}

TEST_CASE("the run record carries keys, settings and the summary") {
    dftu_utils_test::ScopedTestDir d("genesis_runline");
    matrix_run(d, 1, rank(1, 0, 10) + call(1, 1, "m", 0, 5));
    auto r = process_only(d);
    REQUIRE(r.runs.size() == 1);
    const auto first = lines_of(r.runs[0].lines()).at(0);
    CHECK(str(first, "/gtype") == "run");
    CHECK(num(first, "/version") == 0);
    CHECK(first.rfind(R"({"gtype":"run","version":0,)", 0) == 0);
    CHECK(num(first, "/sketch_accuracy") == doctest::Approx(0.01));
    CHECK(str(first, "/method") == "prorate");
    CHECK(str(first, "/papi_set") == "set1");
    CHECK(has(first, "/summary/sets"));
    CHECK(first.find(R"("run":")" +
                     run_id({"app1", "sys1", "in1", 1, 1, "set1"}) + "\"") !=
          dstd::String::npos);
}

TEST_CASE("records have a gtype and no dftracer envelope or metric keys") {
    dftu_utils_test::ScopedTestDir d("genesis_long");
    matrix_run(d, 1,
               rank(1, 0, 1000) + papi(1, 0, "PAPI_TOT_CYC", 0) +
                   papi(1, 500, "PAPI_TOT_CYC", 7) +
                   host("sys", "cpu", 0, R"("user_pct":1)") +
                   host("sys", "cpu", 500, R"("user_pct":3)") +
                   call(1, 1, "main", 0, 900) + call(1, 1, "x", 10, 20));
    auto r = process_only(d);
    REQUIRE(r.runs.size() == 1);
    const auto lines = lines_of(r.runs[0].lines());
    dstd::Vector<dstd::String> types;
    for (const auto& l : lines) {
        types.push_back(str(l, "/gtype"));
        for (const char* k : {"/ph", "/pid", "/tid", "/args", "/counters",
                              "/PAPI_TOT_CYC", "/cpu.user_pct"})
            CHECK_FALSE(has(l, k));
    }
    CHECK(types == dstd::Vector<dstd::String>{"run", "func", "counter",
                                              "counter", "func", "counter",
                                              "counter"});
    CHECK(str(lines[2], "/metric") == "PAPI_TOT_CYC");
    CHECK(str(lines[3], "/metric") == "cpu.user_pct");
    CHECK(has(lines[2], "/v/sum"));
    CHECK_FALSE(has(lines[3], "/v/sum"));
}

TEST_CASE("stored sketches decode and merge exactly") {
    dftu_utils_test::ScopedTestDir d("genesis_merge");
    dstd::String t = rank(1, 0, 100000) + call(1, 1, "main", 0, 100000) +
                     call(1, 1, "solve", 50000, 40000);
    for (int i = 0; i < 30; ++i) t += call(1, 1, "fgets", 100 + i * 100, 1 + i);
    for (int i = 0; i < 20; ++i)
        t += call(1, 1, "fgets", 50100 + i * 100, 5 + 3 * i);
    matrix_run(d, 1, t);
    auto r = process_only(d);
    const auto a = record(r, "main;fgets");
    const auto b = record(r, "main;solve;fgets");
    REQUIRE(!a.empty());
    REQUIRE(!b.empty());
    Sketch sa = sketch_at(a, "/dur/sketch");
    const Sketch sb = sketch_at(b, "/dur/sketch");
    CHECK(sa.count() == 30);
    CHECK(sb.count() == 20);
    CHECK(sa.min() == num(a, "/dur/min"));
    CHECK(sa.max() == num(a, "/dur/max"));

    Sketch all{SKETCH_ACCURACY};
    for (int i = 0; i < 30; ++i) all.add(1 + i);
    for (int i = 0; i < 20; ++i) all.add(5 + 3 * i);
    sa.merge(sb);
    CHECK(sa.count() == 50);
    for (double q : {0.25, 0.5, 0.75, 0.9, 0.99})
        CHECK(sa.quantile(q) == all.quantile(q));
}

TEST_CASE("processing the same group twice gives identical output") {
    dftu_utils_test::ScopedTestDir d("genesis_det");
    matrix_run(d, 2,
               rank(1, 0, 1000) + rank(2, 0, 1000) +
                   papi(1, 0, "PAPI_TOT_CYC", 0) +
                   papi(1, 500, "PAPI_TOT_CYC", 7) +
                   host("io", "nvme0n1", 0, R"("bytes_read":0)") +
                   host("io", "nvme0n1", 500, R"("bytes_read":64)") +
                   call(1, 1, "main", 0, 900) + call(2, 2, "main", 0, 900) +
                   call(1, 1, "x", 10, 20));
    auto a = process_only(d);
    auto b = process_only(d);
    REQUIRE(a.runs.size() == 1);
    CHECK(a.runs[0].lines() == b.runs[0].lines());
}

TEST_CASE("variorum power records become per-device gauges") {
    dftu_utils_test::ScopedTestDir d("genesis_power");
    dstd::String trace = rank(1, 0, 1000);
    const int ts[] = {0, 100, 200};
    const int node[] = {400, 500, 200};
    const int cpu[] = {100, 120, 140};
    const int gpu[] = {80, 90, 100};
    const int mem[] = {10, 20, 30};
    const int user[] = {1, 50, 70};
    for (int i = 0; i < 3; ++i) {
        trace +=
            host("node", "power", ts[i], dstd::fmt<"\"total\":{}">(node[i]));
        trace +=
            host("cpu", "power", ts[i], dstd::fmt<"\"socket_0\":{}">(cpu[i]));
        trace +=
            host("gpu", "power", ts[i],
                 dstd::fmt<"\"socket_0.GPU_0\":{},\"num_gpus_per_socket\":1">(
                     gpu[i]));
        trace += host("memory", "power", ts[i],
                      dstd::fmt<"\"socket_0\":{}">(mem[i]));
        trace += host("network", "power", ts[i],
                      dstd::fmt<"\"socket_0\":{}">(mem[i] * 2));
        trace += host("other", "power", ts[i],
                      dstd::fmt<"\"socket_0\":{}">(mem[i] * 3));
        trace +=
            host("sys", "cpu", ts[i], dstd::fmt<"\"user_pct\":{}">(user[i]));
    }
    matrix_run(d, 1, trace + call(1, 1, "work", 0, 200));
    auto r = process_only(d);
    REQUIRE(r.runs.size() == 1);
    CHECK(num(counter(r, "work", "node.power.total"), "/v/avg") ==
          doctest::Approx(350));
    CHECK(num(counter(r, "work", "cpu.power.socket_0"), "/v/avg") ==
          doctest::Approx(130));
    CHECK(num(counter(r, "work", "gpu.power.socket_0.GPU_0"), "/v/avg") ==
          doctest::Approx(95));
    CHECK(num(counter(r, "work", "memory.power.socket_0"), "/v/avg") ==
          doctest::Approx(25));
    CHECK(num(counter(r, "work", "network.power.socket_0"), "/v/avg") ==
          doctest::Approx(50));
    CHECK(num(counter(r, "work", "other.power.socket_0"), "/v/avg") ==
          doctest::Approx(75));
    CHECK(num(counter(r, "work", "cpu.user_pct"), "/v/avg") ==
          doctest::Approx(60));
    CHECK(str(counter(r, "work", "node.power.total"), "/kind") == "gauge");
    CHECK(str(counter(r, "work", "node.power.total"), "/scope") == "host");
    CHECK(counter(r, "work", "gpu.power.num_gpus_per_socket").empty());
}

TEST_CASE("an unknown host counter category skips the run") {
    dftu_utils_test::ScopedTestDir d("genesis_hostcat");
    matrix_run(d, 1,
               rank(1, 0, 1000) + host("fan", "fan0", 0, R"("rpm":1)") +
                   call(1, 1, "m", 0, 10));
    CHECK(skipped_with(process_only(d), "unknown host counter category fan"));
}

TEST_CASE("a trace file name that matches no layout is reported") {
    dftu_utils_test::ScopedTestDir d("genesis_badname");
    const dstd::Path c = d.path() / "minife" / "tioga" / "tioga" / "input_50" /
                         "nodes_1" / "ppn_1" / "compacted";
    write_gz(c / "trace.pfw.gz", "[\n");
    auto disc = discover_dir(d);
    CHECK(disc.groups.empty());
    REQUIRE(disc.skips.size() == 1);
    CHECK(disc.skips[0].reason == "unrecognized trace file name");
}

namespace {

constexpr std::uint64_t TINY_SHARE = 4ULL * 1024 * 1024;

// Two ranks, nested calls and per-rank counters: enough calls that a tiny
// share keeps no chunk in memory and the sort writes several runs.
dstd::String busy_trace() {
    dstd::String t =
        rank(1, 0, 4000000) + rank(2, 0, 4000000) +
        papi(1, 0, "PAPI_TOT_CYC", 0) + papi(1, 2000000, "PAPI_TOT_CYC", 7) +
        host("io", "nvme0n1", 0, R"("bytes_read":0)") +
        host("io", "nvme0n1", 2000000, R"("bytes_read":64)") +
        call(1, 1, "main", 0, 3900000) + call(2, 2, "main", 0, 3900000);
    for (int i = 0; i < 30000; ++i)
        for (int pid = 1; pid <= 2; ++pid)
            t += call(pid, pid, "w" + dstd::to_string(i % 7), 100 + i * 100,
                      50 + i % 13);
    return t;
}

struct SpillDirGuard {
    explicit SpillDirGuard(const dstd::Path& dir) {
        ::setenv("DFTRACER_UTILS_SPILL_DIR", dir.c_str(), 1);
    }
    ~SpillDirGuard() { ::unsetenv("DFTRACER_UTILS_SPILL_DIR"); }
};

}  // namespace

TEST_CASE("a share that keeps nothing in memory gives the same output") {
    dftu_utils_test::ScopedTestDir d("genesis_share");
    dftu_utils_test::ScopedTestDir spill("genesis_share_spill");
    SpillDirGuard guard(spill.path());
    matrix_run(d, 2, busy_trace());
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 1);
    auto big = process(disc.groups[0], TEST_SHARE);
    auto tiny = process(disc.groups[0], TINY_SHARE);
    REQUIRE(big.runs.size() == 1);
    REQUIRE(tiny.runs.size() == 1);
    CHECK(big.skips.empty());
    CHECK(tiny.skips.empty());
    CHECK(big.runs[0].lines() == tiny.runs[0].lines());
    // The tiny share really went to disk, the big one did not.
    CHECK(tiny.spilled_bytes > 0);
    CHECK(tiny.sort_runs > 1);
    CHECK(big.spilled_bytes == 0);
    CHECK(big.sort_runs == 0);
}

namespace {

// The open pools of genesis groups and their parts.
dstd::Vector<memory::detail::PoolStats> genesis_pools() {
    dstd::Vector<memory::detail::PoolStats> out;
    for (memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.path.find("/genesis/") != dstd::String::npos)
            out.push_back(std::move(p));
    return out;
}

}  // namespace

TEST_CASE("a tiny share spills on its group pools and closes them clean") {
    dftu_utils_test::ScopedTestDir d("genesis_pools");
    dftu_utils_test::ScopedTestDir spill("genesis_pools_spill");
    SpillDirGuard guard(spill.path());
    matrix_run(d, 2, busy_trace());
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 1);
    REQUIRE(genesis_pools().empty());
    dstd::String big_lines;
    {
        auto big = process(disc.groups[0], TEST_SHARE);
        REQUIRE(big.runs.size() == 1);
        big_lines = big.runs[0].lines();
    }
    {
        auto tiny = process(disc.groups[0], TINY_SHARE);
        REQUIRE(tiny.runs.size() == 1);
        CHECK(tiny.spilled_bytes > 0);
        // The runs hold the group until they are written: its pool, the
        // calls and the state stay open, with nothing allocated in them.
        const dstd::Vector<memory::detail::PoolStats> open = genesis_pools();
        CHECK(open.size() == 3);
        for (const memory::detail::PoolStats& p : open) {
            CAPTURE(p.path);
            CHECK(p.live == 0);
        }
        CHECK(tiny.runs[0].lines() == big_lines);
    }
    CHECK(genesis_pools().empty());
    CHECK_FALSE(memory::detail::Manager::get().leaked());
}

TEST_CASE("a group that must spill names the spill directory when it fails") {
    dftu_utils_test::ScopedTestDir d("genesis_nospill");
    matrix_run(d, 2, busy_trace());
    const dstd::Path blocked = d.path() / "blocked";
    REQUIRE(
        dstd::fs::write_file(blocked.view(), "not a directory").has_value());
    SpillDirGuard guard(blocked);
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 1);
    auto r = process(disc.groups[0], TINY_SHARE);
    CHECK(r.runs.empty());
    REQUIRE(r.skips.size() == 1);
    CHECK(r.skips[0].reason.find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
}

TEST_CASE(
    "path records beyond the state share skip the run and name the share") {
    dftu_utils_test::ScopedTestDir d("genesis_state");
    // About 200 bytes per path record, so 20000 paths pass the state quarter
    // of the tiny share and fit that of the test share.
    constexpr int PATHS = 20000;
    dstd::String t = rank(1, 0, PATHS * 100);
    for (int i = 0; i < PATHS; ++i)
        t += call(1, 1, "f" + dstd::to_string(i), i * 100, 50);
    matrix_run(d, 1, t);
    auto disc = discover_dir(d);
    REQUIRE(disc.groups.size() == 1);
    auto tiny = process(disc.groups[0], TINY_SHARE);
    CHECK(tiny.runs.empty());
    REQUIRE(tiny.skips.size() == 1);
    CHECK(tiny.skips[0].reason.find("memory budget exceeded") !=
          dstd::String::npos);
    CHECK(tiny.skips[0].reason.find(dstd::to_string(TINY_SHARE)) !=
          dstd::String::npos);
    CHECK(tiny.over_budget);
    auto big = process(disc.groups[0], TEST_SHARE);
    CHECK(big.skips.empty());
    CHECK(big.runs.size() == 1);
    CHECK_FALSE(big.over_budget);

    // A lender with memory to spare saves the tiny share; one without leaves
    // it over budget, for the caller to run the group again.
    std::atomic<std::uint64_t> lent{0};
    const BorrowFn spare = [&](std::uint64_t n) -> std::uint64_t {
        lent += n;
        return n;
    };
    auto borrowed = process(disc.groups[0], TINY_SHARE, &spare);
    CHECK(borrowed.skips.empty());
    CHECK_FALSE(borrowed.over_budget);
    REQUIRE(borrowed.runs.size() == 1);
    CHECK(borrowed.runs[0].lines() == big.runs[0].lines());
    CHECK(lent > 0);
    const BorrowFn none = [](std::uint64_t) -> std::uint64_t { return 0; };
    auto refused = process(disc.groups[0], TINY_SHARE, &none);
    CHECK(refused.runs.empty());
    CHECK(refused.over_budget);
}
