// SPDX-License-Identifier: MIT
// The index answers an unfiltered query the way a full scan of the traces
// does. Every supported shape is first answered by the scan with the partials
// bypassed, then the traces are deleted and the same shape is asked again.
// Every cell that differs is reported.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/indexed_files_helpers.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace;

namespace {

constexpr int FILES = 3;
constexpr int READS = 8;
constexpr int WRITES = 6;
constexpr int INSTANTS = 4;
constexpr int CPU_COUNTERS = 5;
constexpr int PREAGG_COUNTERS = 3;
constexpr int AGGREGATED = 2;
constexpr int SAMPLES = 3;
constexpr int SECONDS = 3;
constexpr std::size_t MEMBER_BYTES = 1024;
constexpr std::size_t MAX_REPORTED_CELLS = 8;
constexpr std::uint64_t BASE_TS = 1'000'000'000;
constexpr std::uint64_t MICROS_PER_S = 1'000'000;
constexpr std::uint64_t WINDOW_US = 1'000'000;
constexpr double NUMERIC_TOLERANCE = 1e-9;
constexpr double QUANTILE_TOLERANCE = 0.03;
const char* const DATA_HASH = "2222222222222202";
// Files 0 and 1 ran on one host and file 2 on another. Each file is one
// process.
const char* const HOSTS[FILES] = {"0a0a0a0a0a0a0a01", "0a0a0a0a0a0a0a01",
                                  "0b0b0b0b0b0b0b02"};
const char* const HOST_NAMES[FILES] = {"node-a", "node-a", "node-b"};
const char* const OWN_HASHES[FILES] = {"1111111111111101", "1111111111111102",
                                       "1111111111111103"};

std::uint64_t read_dur(int file, int j) { return 10 + (j * 7 + file * 3) % 40; }
std::uint64_t write_dur(int j) { return 20 + j % 9; }

dstd::String with_dur(std::uint64_t dur) {
    return dstd::String(R"(,"dur":)") + dstd::to_string(dur);
}

void write_trace(dftu_utils_test::FileOut& o, int i) {
    const dstd::String pid = dstd::to_string(100 + i);
    const dstd::String host = dstd::String(R"("hhash":")") + HOSTS[i] + R"(")";
    const dstd::String own =
        dstd::String(R"("fhash":")") + OWN_HASHES[i] + R"(")";
    const dstd::String data = dstd::String(R"("fhash":")") + DATA_HASH + R"(")";
    auto rec = [&](dstd::StringView ph, dstd::StringView name,
                   dstd::StringView cat, dstd::StringView tid, std::uint64_t ts,
                   dstd::StringView dur, dstd::StringView args) {
        o << R"({"ph":")" << ph << R"(","name":")" << name << R"(","cat":")"
          << cat << R"(","pid":)" << pid << R"(,"tid":)" << tid << R"(,"ts":)"
          << ts << dur << R"(,"args":{)" << args << "}}\n";
    };

    rec("M", "FH", "dftracer", "0", BASE_TS, dstd::String(),
        dstd::String(R"("value":")") + OWN_HASHES[i] + R"(","name":"/data/t)" +
            dstd::to_string(i) + R"(.pfw")");
    rec("M", "HH", "dftracer", "0", BASE_TS, dstd::String(),
        dstd::String(R"("value":")") + HOSTS[i] + R"(","name":")" +
            HOST_NAMES[i] + R"(")");
    rec("M", "SH", "dftracer", "0", BASE_TS, dstd::String(),
        R"("value":"ab12cd34ef56ab78","name":"read")");
    rec("M", "PR", "dftracer", "0", BASE_TS, dstd::String(),
        dstd::String(R"("name":"rank","value":)") + dstd::to_string(i));
    rec("M", "thread_name", "dftracer", "0", BASE_TS, dstd::String(),
        R"("name":"1","value":"main")");

    for (int s = 0; s < SECONDS; ++s) {
        const std::uint64_t base =
            BASE_TS + static_cast<std::uint64_t>(s) * MICROS_PER_S;
        for (int j = 0; j < READS; ++j) {
            const dstd::String dur =
                j % 4 == 3 ? dstd::String() : with_dur(read_dur(i, j));
            rec("X", "read", "POSIX", "1",
                base + static_cast<std::uint64_t>(j) * 100, dur,
                host + "," + own + R"(,"ret":)" +
                    dstd::to_string(512 * (1 + j % 4)) + R"(,"offset":)" +
                    dstd::to_string(j * 512));
        }
        if (s != 0) continue;
        for (int j = 0; j < WRITES; ++j)
            rec("X", "fwrite", "STDIO", "2",
                base + 40000 + static_cast<std::uint64_t>(j) * 100,
                with_dur(write_dur(j)),
                host + "," + data + R"(,"ret":)" +
                    dstd::to_string(128 * (1 + j % 3)));
        for (int e = 0; e < INSTANTS; ++e)
            rec("i", "task_begin", "app", "1",
                base + 5000 + static_cast<std::uint64_t>(e) * 700,
                dstd::String(), host);
        for (int e = 0; e < CPU_COUNTERS; ++e)
            rec("C", "cpu", "sys", "0",
                base + 20000 + static_cast<std::uint64_t>(e) * 100,
                dstd::String(),
                host + R"(,"user_pct":)" + dstd::to_string(30 + e * 5) +
                    R"(,"idle_pct":)" + dstd::to_string(70 - e * 5));
        // A counter of counts and sums, as a folded run writes it.
        for (int e = 0; e < PREAGG_COUNTERS; ++e)
            rec("C", "pwrite", "STDIO", "2",
                base + 60000 + static_cast<std::uint64_t>(e) * 100,
                dstd::String(),
                host + "," + data +
                    R"(,"count":4,"dur_sum":40,"dur_min":5,"dur_max":20)" +
                    R"(,"ret_sum":4096,"offset_sum":8192)");
        // A folded event: the parser reads ph "A" as an aggregated record.
        for (int e = 0; e < AGGREGATED; ++e)
            rec("A", "read", "POSIX", "1",
                base + 70000 + static_cast<std::uint64_t>(e) * 100,
                dstd::String(),
                host + "," + own +
                    R"(,"count":3,"dur_sum":30,"dur_min":8,"dur_max":12)");
        // A sampling profiler's counter: a profile record, not a system one.
        for (int e = 0; e < SAMPLES; ++e)
            rec("C", "sample", "app", "0",
                base + 80000 + static_cast<std::uint64_t>(e) * 100,
                dstd::String(), host + R"(,"dur":7,"count":1)");
    }
}

struct Fixture : indexed_files_helpers::IndexedFiles {
    TestEnvironment env{200};

    Fixture() {
        REQUIRE(env.is_valid());
        for (int i = 0; i < FILES; ++i)
            gz.push_back(indexed_files_helpers::write_gz_file(
                env, i, MEMBER_BYTES,
                [&](dftu_utils_test::FileOut& o) { write_trace(o, i); }));
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        o.checkpoint_size = MEMBER_BYTES;
        index_path = indexed_files_helpers::index_files(gz, o);
    }
};

dstd::Result<dataframe::DataFrame> scan_only(
    const views::detail::scan::ScanPlan& p) {
    static Runtime rt;
    dataframe::DataFrame out;
    auto ran = rt.block_on(coro::named(
        "scan-only",
        coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
            auto built = co_await views::detail::build_engine_agg_state(*p);
            auto st = co_await std::move(built);
            auto finalized = views::detail::finalize_engine_result(*st, *p);
            out = co_await std::move(finalized);
        })));
    if (!ran) return dstd::Unexpected<dstd::Error>(ran.error());
    return views::detail::apply_agg_post_ops(std::move(out), *p);
}

struct Shape {
    dstd::String label;
    dstd::Vector<GroupKey> keys;
    dstd::Vector<dstd::String> columns;
    std::uint64_t window_us = 0;
};

dstd::Vector<Shape> shapes() {
    using K = GroupKey;
    return {
        {"no group", {}, {}},
        {"cat", {K::cat()}, {"cat"}},
        {"name", {K::name()}, {"name"}},
        {"cat+name", {K::cat(), K::name()}, {"cat", "name"}},
        {"pid", {K::pid()}, {"pid"}},
        {"tid", {K::tid()}, {"tid"}},
        {"hhash", {K::hhash()}, {"hhash"}},
        {"fhash", {K::fhash()}, {"fhash"}},
        {"pid+tid", {K::pid(), K::tid()}, {"pid", "tid"}},
        {"cat+pid+tid", {K::cat(), K::pid(), K::tid()}, {"cat", "pid", "tid"}},
        {"name+1s", {K::name()}, {"time_bucket", "name"}, WINDOW_US}};
}

template <class Branch>
void run_branch(Runtime& rt, dstd::Span<const ViewFile> files,
                dstd::StringView name, Branch branch) {
    dftu_utils_test::ok(rt.block_on(coro::named(
        name, coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
            dataframe::LazyFrame plan =
                View::from_files(
                    dstd::Vector<ViewFile>(files.begin(), files.end()))
                    .branch(std::move(branch));
            dftu_utils_test::ok(co_await plan.collect());
        }))));
}

struct AggCase {
    dstd::String label;
    AggSpec spec;
};

dstd::Vector<AggCase> agg_cases() {
    return {{"count", {AggOp::Count, "", "n"}},
            {"sum_dur", {AggOp::Sum, "dur", "sum_dur"}},
            {"min_dur", {AggOp::Min, "dur", "min_dur"}},
            {"max_dur", {AggOp::Max, "dur", "max_dur"}},
            {"mean_dur", {AggOp::Mean, "dur", "mean_dur"}},
            {"var_dur", {AggOp::Var, "dur", "var_dur"}},
            {"sum_size", {AggOp::Sum, "size", "sum_size"}},
            {"min_ts", {AggOp::Min, "ts", "min_ts"}},
            {"max_ts", {AggOp::Max, "ts", "max_ts"}},
            {"p50_dur", {AggOp::Pct, "dur", "p50_dur", "", 0.5}},
            {"p90_dur", {AggOp::Pct, "dur", "p90_dur", "", 0.9}},
            {"distinct_pid", {AggOp::SetUnion, "pid", "pids"}},
            {"distinct_tid", {AggOp::SetUnion, "tid", "tids"}}};
}

dstd::String format_double(double v) {
    char buf[64];
    const char* const end =
        dstd::to_chars_general(buf, buf + sizeof(buf), v, 12);
    return dstd::String(
        buf, end != nullptr ? static_cast<std::size_t>(end - buf) : 0);
}

const dataframe::Series* column_of(const dataframe::DataFrame& f,
                                   dstd::StringView name) {
    const std::int64_t c = bcol(f, name);
    return c < 0 ? nullptr : &f.columns[static_cast<std::size_t>(c)];
}

dstd::String printable(dstd::String s) {
    for (char& c : s)
        if (static_cast<unsigned char>(c) < 0x20) c = ',';
    return s;
}

dstd::String cell_text(const dataframe::Series& column, std::int64_t row) {
    if (column.is_null(row)) return "null";
    const dataframe::Series c = column.materialize();
    using T = dataframe::TypeId;
    if (c.type() == T::String || c.type() == T::LargeString)
        return printable(dstd::String(c.string_at(row)));
    if (c.type() == T::Int64)
        return format_double(static_cast<double>(c.data<std::int64_t>()[row]));
    if (c.type() == T::Uint64)
        return format_double(static_cast<double>(c.data<std::uint64_t>()[row]));
    if (c.type() == T::Int32)
        return format_double(static_cast<double>(c.data<std::int32_t>()[row]));
    if (c.type() == T::Uint32)
        return format_double(static_cast<double>(c.data<std::uint32_t>()[row]));
    if (c.type() == T::Bool)
        return c.data<std::uint8_t>()[row] == 0 ? "false" : "true";
    return format_double(c.data<double>()[row]);
}

using Cells = dstd::Map<dstd::String, dstd::String>;

dstd::String key_of(const dataframe::DataFrame& f, std::int64_t row,
                    dstd::Span<const dstd::String> keys) {
    dstd::String k;
    for (const auto& name : keys) {
        const dataframe::Series* c = column_of(f, name);
        k += c == nullptr ? dstd::String("missing") : cell_text(*c, row);
        k += '|';
    }
    return k;
}

Cells cells_of(const dataframe::DataFrame& f,
               dstd::Span<const dstd::String> keys, dstd::StringView column) {
    Cells out;
    const dataframe::Series* c = column_of(f, column);
    if (c == nullptr) return out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        out[key_of(f, r, keys)] = cell_text(*c, r);
    return out;
}

bool parse_number(dstd::CStringView s, double& out) {
    char* end = nullptr;
    const double v = std::strtod(s.c_str(), &end);
    if (end == s.c_str() || *end != '\0') return false;
    out = v;
    return true;
}

bool same_cell(dstd::CStringView index_text, dstd::CStringView scan_text,
               double tolerance) {
    if (index_text == "null" || scan_text == "null")
        return index_text == scan_text;
    double a = 0.0;
    double b = 0.0;
    if (!parse_number(index_text, a) || !parse_number(scan_text, b))
        return index_text == scan_text;
    if (!std::isfinite(a) || !std::isfinite(b)) return index_text == scan_text;
    if (a == b) return true;
    const double scale = std::max(std::abs(a), std::abs(b));
    return std::abs(a - b) <= tolerance * scale;
}

struct Line {
    dstd::String shape;
    dstd::String agg;
    dstd::String status;
    dstd::String note;
    dstd::Vector<dstd::String> cells;
};

// The cells the View declines and must keep declining: a SetUnion key on every
// shape, and every aggregate of the name + 1 s window shape, whose time bucket
// an untyped plan cannot answer from the partials.
bool expected_declined(dstd::StringView shape, dstd::StringView agg) {
    return agg == "distinct_pid" || agg == "distinct_tid" || shape == "name+1s";
}

dstd::String first_line(dstd::String s) {
    if (const auto nl = s.find('\n'); nl != dstd::String::npos) s.resize(nl);
    if (s.size() > 96) s.resize(96);
    return s;
}

dstd::String join(dstd::Span<const dstd::String> parts) {
    dstd::String out;
    for (const auto& p : parts) {
        if (!out.empty()) out += "; ";
        out += p;
    }
    return out;
}

Cells view_cells(dstd::Vector<ViewFile> files, dstd::Vector<GroupKey> keys,
                 dstd::Vector<dstd::String> columns, const AggSpec& spec) {
    View v = View::from_files(files);
    if (!keys.empty()) v = v.group_by(keys);
    return cells_of(dftu_utils_test::ok(v.agg({spec}).collect().get()), columns,
                    dstd::String(spec.out_name));
}

void check_same_cells(const Cells& want, const Cells& got) {
    REQUIRE(!want.empty());
    if (want.size() != got.size())
        for (const auto& [k, v] : want)
            std::printf("  want %s = %s\n", k.c_str(), v.c_str());
    if (want.size() != got.size())
        for (const auto& [k, v] : got)
            std::printf("  got  %s = %s\n", k.c_str(), v.c_str());
    CHECK(got.size() == want.size());
    for (const auto& [key, value] : want) {
        const auto it = got.find(key);
        REQUIRE_MESSAGE(it != got.end(), key);
        CHECK_MESSAGE(same_cell(it->second, value, NUMERIC_TOLERANCE), key);
    }
}

// A record of `args` with phase `ph`. `rest` is its other fields.
dstd::String record(int ph, dstd::StringView args,
                    dstd::StringView rest =
                        R"("name":"read","cat":"POSIX","ts":1000,"dur":5)") {
    dstd::String out =
        dstd::fmt<"{\"ph\":{},\"pid\":1,\"tid\":1,{},\"args\":">(ph, rest);
    out += '{';
    out += args;
    out += "}}\n";
    return out;
}

constexpr dstd::StringView READ_TOTALS =
    R"("name":"read","cat":"POSIX","ts":1000)";
constexpr dstd::StringView DECODE = R"("name":"decode","cat":"PIL","ts":1000)";
constexpr dstd::StringView OPEN = R"("name":"open","cat":"POSIX","ts":1000)";

// Column `column` as its type and the value of each name, integers in full.
dstd::String typed_cells(const dataframe::DataFrame& f,
                         dstd::StringView column) {
    using T = dataframe::TypeId;
    const dataframe::Series* found = column_of(f, column);
    REQUIRE(found != nullptr);
    const dataframe::Series c = found->materialize();
    dstd::Map<dstd::String, dstd::String> by_name;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        dstd::String& cell = by_name[bstr(f, r, "name")];
        if (c.is_null(r))
            cell = "null";
        else if (c.type() == T::Int64)
            cell = dstd::to_string(c.data<std::int64_t>()[r]);
        else if (c.type() == T::Uint64)
            cell = dstd::to_string(c.data<std::uint64_t>()[r]);
        else
            cell = cell_text(c, r);
    }
    dstd::String out = c.type() == T::Int64     ? "int64"
                       : c.type() == T::Uint64  ? "uint64"
                       : c.type() == T::Float64 ? "double"
                                                : "other";
    for (const auto& [name, cell] : by_name)
        dstd::fmt_append<" {}={}">(out, name, cell);
    return out;
}

struct Want {
    dstd::String column;
    dstd::String cells;
};

struct FieldCase {
    dstd::String label;
    dstd::String field;
    dstd::Vector<dstd::String> lines;
    dstd::Vector<Want> want;
};

// One query of every statistic of `field`. A percentile of another field than
// size would put the query on frames.
dstd::Vector<AggSpec> field_specs(dstd::StringView field) {
    const dstd::String f(field);
    dstd::Vector<AggSpec> out{
        {AggOp::Count, "", "count"}, {AggOp::Sum, f, "sum"},
        {AggOp::Mean, f, "mean"},    {AggOp::Min, f, "min"},
        {AggOp::Max, f, "max"},      {AggOp::Std, f, "std"}};
    if (field == "size") out.push_back({AggOp::Pct, f, "p50", "", 0.5});
    return out;
}

dstd::Path write_lines(TestEnvironment& env, int i, std::size_t member_bytes,
                       dstd::Span<const dstd::String> lines) {
    return indexed_files_helpers::write_gz_file(
        env, i, member_bytes, [&](dftu_utils_test::FileOut& o) {
            for (const auto& line : lines) o << line;
        });
}

// A scan and then, with the trace gone, the index give the cells of `c`, from
// one chunk and from a chunk per record.
void check_field_case(const FieldCase& c) {
    INFO(c.label);
    for (const std::size_t member_bytes : {std::size_t{0}, std::size_t{1}}) {
        CAPTURE(member_bytes);
        TestEnvironment env{10};
        REQUIRE(env.is_valid());
        const dstd::Path gz = write_lines(env, 0, member_bytes, c.lines);
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        o.checkpoint_size = member_bytes == 0 ? MEMBER_BYTES : 1;
        const dstd::Path root = indexed_files_helpers::index_files({&gz, 1}, o);
        {
            const auto snapshot = dftu_utils_test::ok(
                dftu_utils_test::ok(trace::index::Index::open(root))
                    .snapshot());
            const auto file = snapshot.file(fileio::get_logical_path(gz));
            REQUIRE(file);
            CHECK(dftu_utils_test::ok(trace::index::members(snapshot, *file))
                      .size() == (member_bytes == 0 ? 1 : c.lines.size()));
        }
        const auto ask = [&](const View& v) {
            return dftu_utils_test::ok(v.group_by({GroupKey::name()})
                                           .agg(field_specs(c.field))
                                           .collect()
                                           .get());
        };
        const View view = View::from_file(gz, root);
        const auto scans = dstd::make_shared<ScanCounter>();
        const dataframe::DataFrame scan =
            ask(view.query("ts >= 0").count_scans(scans));
        CHECK(scans->events_scanned.load() >= c.lines.size());
        dstd::fs::remove(gz).discard();
        const dataframe::DataFrame index = ask(view);
        for (const auto& [column, cells] : c.want) {
            INFO(column);
            CHECK(typed_cells(scan, column) == cells);
            CHECK(typed_cells(index, column) == cells);
        }
        if (c.field == "size")
            CHECK(typed_cells(index, "p50") == typed_cells(scan, "p50"));
    }
}

dstd::Vector<Want> no_size(dstd::StringView call_count, dstd::StringView name) {
    const auto null = [&](dstd::StringView type) {
        return dstd::fmt<"{} {}=null">(type, name);
    };
    return {{"count", dstd::fmt<"int64 {}={}">(name, call_count)},
            {"sum", dstd::fmt<"uint64 {}=0">(name)},
            {"mean", null("double")},
            {"min", null("uint64")},
            {"max", null("uint64")},
            {"std", null("double")}};
}

dstd::Vector<Want> one_size(dstd::StringView call_count, dstd::StringView name,
                            dstd::StringView size) {
    const auto cell = [&](dstd::StringView type) {
        return dstd::fmt<"{} {}={}">(type, name, size);
    };
    return {{"count", dstd::fmt<"int64 {}={}">(name, call_count)},
            {"sum", cell("uint64")},
            {"mean", cell("double")},
            {"min", cell("uint64")},
            {"max", cell("uint64")},
            {"std", dstd::fmt<"double {}=null">(name)}};
}

dstd::Vector<FieldCase> size_cases() {
    dstd::Vector<FieldCase> out{
        {"failed calls beside a transfer",
         "size",
         {record(1, R"("ret":0)"), record(1, R"("ret":-1)"),
          record(1, R"("ret":8)")},
         one_size("3", "read", "8")},
        {"failed calls beside two transfers",
         "size",
         {record(1, R"("ret":-1)"), record(1, R"("ret":8)"),
          record(1, R"("ret":0)"), record(1, R"("ret":16)")},
         {{"count", "int64 read=4"},
          {"sum", "uint64 read=24"},
          {"mean", "double read=12"},
          {"std", "double read=5.65685424949"}}},
        {"a failed call alone",
         "size",
         {record(1, R"("ret":-1)")},
         no_size("1", "read")},
        {"an image size as a float",
         "size",
         {record(1, R"("image_size":10.0)", DECODE)},
         one_size("1", "decode", "10")},
        {"an image size as text",
         "size",
         {record(1, R"("image_size":"10")", DECODE)},
         no_size("1", "decode")},
        {"an image size of several calls",
         "size",
         {record(3, R"("dft_cnt":3,"image_size":10)", DECODE)},
         one_size("3", "decode", "10")},
        {"a failed call in a producer aggregate",
         "size",
         {record(3, R"("dft_cnt":4,"dur_sum":9,"ret":-1)", READ_TOTALS)},
         no_size("4", "read")},
        {"a ret that is text",
         "size",
         {record(1, R"("ret":"8")")},
         no_size("1", "read")},
        {"a size_sum that is text",
         "size",
         {record(1, R"("ret":8,"size_sum":"99")")},
         one_size("1", "read", "8")},
        {"a size_sum",
         "size",
         {record(1, R"("ret":8,"size_sum":99)")},
         one_size("1", "read", "99")},
        {"the descriptors of an open",
         "size",
         {record(3, R"("dft_cnt":2,"dur_sum":3,"ret_sum":14)", OPEN)},
         no_size("2", "open")},
        // A scan reads it through a double, so only the mean is one text.
        {"a ret past the largest int64",
         "size",
         {record(1, R"("ret":9223372036854775809)")},
         {{"count", "int64 read=1"},
          {"mean", "double read=9.22337203685e+18"}}}};
    out[2].want.push_back({"p50", "double read=nan"});
    return out;
}

dstd::Vector<Want> offsets(dstd::StringView type, dstd::StringView sum,
                           dstd::StringView mean, dstd::StringView min,
                           dstd::StringView max) {
    return {{"sum", dstd::fmt<"{} read={}">(type, sum)},
            {"mean", dstd::fmt<"double read={}">(mean)},
            {"min", dstd::fmt<"{} read={}">(type, min)},
            {"max", dstd::fmt<"{} read={}">(type, max)}};
}

dstd::Vector<FieldCase> offset_cases() {
    const auto totals = [](dstd::StringView args) {
        return record(3, dstd::fmt<"\"dft_cnt\":2,\"dur_sum\":30,{}">(args),
                      READ_TOTALS);
    };
    const dstd::String below =
        totals(R"("offset_sum":14,"offset_min":-4,"offset_max":18)");
    return {
        {"a negative offset",
         "offset",
         {record(1, R"("offset":-4)"), record(1, R"("offset":16)")},
         offsets("int64", "12", "6", "-4", "16")},
        {"totals with a negative minimum",
         "offset",
         {below},
         offsets("int64", "14", "7", "-4", "18")},
        {"totals with a negative sum",
         "offset",
         {totals(R"("offset_sum":-8,"offset_min":-5,"offset_max":-3)")},
         offsets("int64", "-8", "-4", "-5", "-3")},
        {"totals beside a call",
         "offset",
         {below, record(1, R"("offset":-8)")},
         offsets("int64", "6", "2", "-8", "18")},
        {"a repeated offset, the second negative",
         "offset",
         {record(1, R"("offset":3,"offset":-9)")},
         offsets("int64", "3", "3", "3", "3")},
        {"a repeated offset, the first negative",
         "offset",
         {record(1, R"("offset":-9,"offset":3)")},
         offsets("int64", "-9", "-9", "-9", "-9")},
        {"an offset with no double",
         "offset",
         {record(1, R"("offset":9007199254740993)")},
         offsets("int64", "9007199254740993", "9.00719925474e+15",
                 "9007199254740993", "9007199254740993")},
        {"an offset past int64 in a group of its own",
         "offset",
         {record(1, R"("offset":9223372036854775809)"),
          record(1, R"("offset":5)", OPEN)},
         {{"sum", "uint64 open=5 read=9223372036854775809"},
          {"min", "uint64 open=5 read=9223372036854775809"},
          {"max", "uint64 open=5 read=9223372036854775809"}}},
        {"an offset past int64 beside a negative group",
         "offset",
         {record(1, R"("offset":9223372036854775809)"),
          record(1, R"("offset":-5)", OPEN)},
         {{"sum", "double open=-5 read=9.22337203685e+18"},
          {"min", "double open=-5 read=9.22337203685e+18"}}},
        {"offsets with a sum past int64",
         "offset",
         {record(1, R"("offset":5000000000000000000)"),
          record(1, R"("offset":5000000000000000000)")},
         offsets("int64", "null", "5e+18", "5000000000000000000",
                 "5000000000000000000")},
        {"a counter with negative totals",
         "offset",
         {record(2,
                 R"("count":2,"offset_sum":-8,"offset_min":-5,"offset_max":-3)",
                 READ_TOTALS)},
         offsets("double", "-8", "-4", "-5", "-3")}};
}

// A group with no value beside one with a value that no double holds, and
// groups that all have none.
dstd::Vector<FieldCase> type_cases() {
    const dstd::String read = record(
        1, R"("ret":8,"offset":9007199254740993)",
        R"("name":"read","cat":"POSIX","ts":1000,"dur":9007199254740993)");
    const dstd::String open = record(1, "", OPEN);
    dstd::Vector<FieldCase> out;
    struct Field {
        dstd::StringView name;
        dstd::StringView type;
        dstd::StringView value;
    };
    for (const Field& f : {Field{"size", "uint64", "8"},
                           Field{"offset", "int64", "9007199254740993"},
                           Field{"dur", "uint64", "9007199254740993"}}) {
        FieldCase beside{dstd::fmt<"{} beside an empty group">(f.name),
                         dstd::String(f.name),
                         {read, open},
                         {}};
        FieldCase empty{dstd::fmt<"{} of empty groups">(f.name),
                        dstd::String(f.name),
                        {open},
                        {}};
        for (const dstd::StringView column : {"sum", "min", "max"}) {
            const dstd::StringView none = column == "sum" ? "0" : "null";
            beside.want.push_back(
                {dstd::String(column),
                 dstd::fmt<"{} open={} read={}">(f.type, none, f.value)});
            empty.want.push_back(
                {dstd::String(column), dstd::fmt<"{} open={}">(f.type, none)});
        }
        out.push_back(std::move(beside));
        out.push_back(std::move(empty));
    }
    return out;
}

// The cells of `field` merged from a partial of each shard, in both orders.
void check_shards(dstd::Span<const dstd::Vector<dstd::String>> shards,
                  dstd::StringView field, dstd::Span<const Want> want) {
    INFO(field);
    TestEnvironment env{10};
    REQUIRE(env.is_valid());
    trace::index::IndexerOptions o;
    o.index_dir = env.dir() / "idx";
    dstd::Vector<dstd::String> partials;
    dstd::Optional<View> query;
    for (std::size_t i = 0; i < shards.size(); ++i) {
        const dstd::Path gz =
            write_lines(env, static_cast<int>(i), 0, shards[i]);
        const dstd::Path root = indexed_files_helpers::index_files({&gz, 1}, o);
        dstd::fs::remove(gz).discard();
        query = View::from_file(gz, root)
                    .group_by({GroupKey::name()})
                    .agg(field_specs(field));
        partials.push_back(
            dftu_utils_test::ok(query->aggregate_partial().collect().get()));
    }
    for (const bool is_reversed : {false, true}) {
        CAPTURE(is_reversed);
        if (is_reversed) std::reverse(partials.begin(), partials.end());
        const dataframe::DataFrame merged =
            dftu_utils_test::ok(query->merge_partials(
                test_view_common::partial_views(partials[0], partials[1])));
        for (const auto& [column, cells] : want) {
            INFO(column);
            CHECK(typed_cells(merged, column) == cells);
        }
    }
}

}  // namespace

TEST_SUITE("ViewIndexParity") {
    TEST_CASE("the index and a scan give one size") {
        for (const FieldCase& c : size_cases()) check_field_case(c);
    }

    TEST_CASE("the index and a scan give one offset, with its sign") {
        for (const FieldCase& c : offset_cases()) check_field_case(c);
    }

    TEST_CASE("the index and a scan give a column one type") {
        for (const FieldCase& c : type_cases()) check_field_case(c);
    }

    TEST_CASE("shards of a call and of totals meet in one type") {
        const dstd::Vector<dstd::String> shards[] = {
            {record(1, R"("ret":-1,"offset":-4)"),
             record(1, R"("ret":8,"offset":9007199254740993)")},
            {record(3,
                    R"("dft_cnt":2,"dur_sum":30,"ret_sum":14,"offset_sum":14)",
                    READ_TOTALS)}};
        const Want size[] = {{"sum", "uint64 read=22"},
                             {"min", "uint64 read=8"},
                             {"mean", "double read=7.33333333333"}};
        check_shards(shards, "size", size);
        const Want offset[] = {{"sum", "int64 read=9007199254741003"},
                               {"min", "int64 read=-4"},
                               {"max", "int64 read=9007199254740993"}};
        check_shards(shards, "offset", offset);
    }

    TEST_CASE("merged partials keep a sum past int64 in either order") {
        const auto half = record(
            3, R"("dft_cnt":2,"offset_sum":4611686018427387904)", READ_TOTALS);
        const dstd::Vector<dstd::String> shards[] = {
            {half, half},
            {record(3, R"("dft_cnt":2,"offset_sum":9223372036854775809)",
                    OPEN)}};
        const Want want[] = {
            {"sum",
             "uint64 open=9223372036854775809 read=9223372036854775808"}};
        check_shards(shards, "offset", want);
    }

    TEST_CASE("a shard with no value keeps the type of the other") {
        const dstd::String open = record(1, "", OPEN);
        const dstd::Vector<dstd::String> shards[] = {
            {record(1, R"("ret":8,"offset":9007199254740993)",
                    R"("name":"read","cat":"POSIX","ts":1000,)"
                    R"("dur":9007199254740993)"),
             open},
            {open}};
        const Want size[] = {{"sum", "uint64 open=0 read=8"},
                             {"min", "uint64 open=null read=8"}};
        check_shards(shards, "size", size);
        const Want offset[] = {
            {"sum", "int64 open=0 read=9007199254740993"},
            {"min", "int64 open=null read=9007199254740993"}};
        check_shards(shards, "offset", offset);
        const Want dur[] = {{"sum", "uint64 open=0 read=9007199254740993"},
                            {"min", "uint64 open=null read=9007199254740993"}};
        check_shards(shards, "dur", dur);
    }

    TEST_CASE("the index answers every unfiltered shape like a scan") {
        Fixture fx;
        const dstd::Vector<Shape> shape_list = shapes();
        const dstd::Vector<AggCase> cases = agg_cases();

        dstd::Map<dstd::String, dstd::Map<dstd::String, Cells>> expected;
        dstd::Map<dstd::String, dstd::String> scan_error;
        for (const auto& sh : shape_list) {
            for (const auto& ac : cases) {
                auto p = views::detail::scan::from_files(fx.files());
                if (!sh.keys.empty())
                    p = views::detail::scan::group_by(p, sh.keys);
                if (sh.window_us != 0)
                    p = views::detail::scan::time_bucket(p, sh.window_us);
                p = views::detail::scan::agg(p, {ac.spec});
                auto scanned = scan_only(p);
                if (scanned) {
                    expected[sh.label][ac.label] = cells_of(
                        *scanned, sh.columns, dstd::String(ac.spec.out_name));
                } else {
                    scan_error[sh.label + "/" + ac.label] =
                        scanned.error().c_str();
                }
            }
        }

        fx.delete_traces();

        dstd::Vector<Line> lines;
        std::size_t equal = 0;
        std::size_t differs = 0;
        std::size_t declined = 0;
        std::size_t no_scan = 0;
        std::size_t listed = 0;
        for (const auto& sh : shape_list)
            for (const auto& ac : cases)
                if (expected_declined(sh.label, ac.label)) ++listed;
        for (const auto& sh : shape_list) {
            for (const auto& ac : cases) {
                INFO(sh.label, " / ", ac.label);
                Line line{sh.label, ac.label, "", "", {}};
                const bool listed_decline =
                    expected_declined(sh.label, ac.label);
                const auto known = scan_error.find(sh.label + "/" + ac.label);
                if (known != scan_error.end()) {
                    line.status = "no-scan";
                    line.note = known->second;
                    ++no_scan;
                    CHECK_MESSAGE(false,
                                  "the scan of this cell failed: ", line.note);
                    lines.push_back(std::move(line));
                    continue;
                }
                const Cells& want = expected[sh.label][ac.label];
                Cells got;
                View v = fx.view();
                if (!sh.keys.empty()) v = v.group_by(sh.keys);
                if (sh.window_us != 0) v = v.time_bucket(sh.window_us);
                auto collected = v.agg({ac.spec}).collect().get();
                if (collected) {
                    got = cells_of(*collected, sh.columns,
                                   dstd::String(ac.spec.out_name));
                } else {
                    line.status = "declined";
                    line.note = first_line(collected.error().c_str());
                    ++declined;
                    CHECK_MESSAGE(
                        listed_decline,
                        "a cell declined that is not on the list: ", line.note);
                    lines.push_back(std::move(line));
                    continue;
                }
                CHECK_MESSAGE(!listed_decline,
                              "a cell on the declined list answered");

                const double tolerance = (ac.spec.op == AggOp::Pct)
                                             ? QUANTILE_TOLERANCE
                                             : NUMERIC_TOLERANCE;
                dstd::Vector<dstd::String> diffs;
                for (const auto& [key, value] : want) {
                    const auto it = got.find(key);
                    if (it == got.end()) {
                        diffs.push_back(key + ": index=absent scan=" + value);
                    } else if (!same_cell(it->second, value, tolerance)) {
                        diffs.push_back(key + ": index=" + it->second +
                                        " scan=" + value);
                    }
                }
                for (const auto& [key, value] : got)
                    if (want.find(key) == want.end())
                        diffs.push_back(key + ": index=" + value +
                                        " scan=absent");
                if (diffs.empty()) {
                    line.status = "equal";
                    ++equal;
                } else {
                    line.status = "differs";
                    line.note = dstd::to_string(diffs.size()) + " of " +
                                dstd::to_string(want.size()) + " groups";
                    for (std::size_t i = 0;
                         i < diffs.size() && i < MAX_REPORTED_CELLS; ++i)
                        line.cells.push_back(diffs[i]);
                    if (diffs.size() > MAX_REPORTED_CELLS)
                        line.cells.push_back(
                            "+" +
                            dstd::to_string(diffs.size() - MAX_REPORTED_CELLS) +
                            " more");
                    ++differs;
                }
                CHECK_MESSAGE(diffs.empty(), join(diffs));
                lines.push_back(std::move(line));
            }
        }

        std::printf(
            "\n=== index versus scan, unfiltered traces: %zu shapes x %zu "
            "aggregates\n\n",
            shape_list.size(), cases.size());
        dstd::String shape;
        for (const auto& l : lines) {
            if (l.shape != shape) {
                std::printf("%s\n", l.shape.c_str());
                shape = l.shape;
            }
            std::printf("  %-12s %-9s %s\n", l.agg.c_str(), l.status.c_str(),
                        l.note.c_str());
            for (const auto& c : l.cells) std::printf("      %s\n", c.c_str());
        }
        std::printf("\nequal %zu, differs %zu, declined %zu, no-scan %zu\n",
                    equal, differs, declined, no_scan);
        CHECK(equal == 110);
        CHECK(differs == 0);
        CHECK(declined == listed);
        CHECK(no_scan == 0);
    }

    // A pre-aggregated counter stands for the events it counts in a trace
    // aggregation, and for one row in a frame.
    TEST_CASE(
        "a trace counts the events of a counter, a frame counts its rows") {
        TestEnvironment env{201};
        REQUIRE(env.is_valid());
        const dstd::Path plain = env.dir() / "preagg.pfw";
        {
            dftu_utils_test::FileOut o(plain);
            o << R"({"ph":2,"name":"pwrite","cat":"STDIO","pid":7,"tid":2,)"
                 R"("ts":1000,"args":{"count":4,"dur_sum":40,"dur_min":5,)"
                 R"("dur_max":20,"ret_sum":4096,"offset_sum":8192}})"
              << "\n";
        }
        const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
        REQUIRE(compress_file_to_gzip(plain.str(), gz));
        dstd::fs::remove(plain).discard();
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        dftu_utils_test::ok(
            dftu_utils_test::ok(
                trace::index::Indexer::open({dstd::String(gz.str())}, o))
                .build());
        const dstd::Path index = determine_index_path(gz, o.index_dir);

        const dstd::Vector<AggSpec> count{{AggOp::Count, "", "n"}};
        const dataframe::DataFrame trace =
            dftu_utils_test::ok(scan_only(views::detail::scan::agg(
                views::detail::scan::from_file(dstd::Path(gz), index), count)));
        REQUIRE(trace.num_rows() == 1);
        CHECK(bnum(trace, 0, "n") == doctest::Approx(4));

        const View v = View::from_file(dstd::Path(gz), index);
        const dataframe::DataFrame frame = dftu_utils_test::ok(
            v.with_column("z", dataframe::expr_lit(std::int64_t{1}))
                .group_by(dstd::Vector<dstd::String>{"z"},
                          {{dataframe::Agg::Count, "", "n"}})
                .collect()
                .get());
        REQUIRE(frame.num_rows() == 1);
        CHECK(bnum(frame, 0, "n") == doctest::Approx(1));
    }

    // A from-trace read takes the build's rules from the first index root that
    // has a config, whatever the order of the files: an unindexed file first
    // does not cost the arg group key the build kept, nor the window that
    // spans a pre-aggregated counter.
    TEST_CASE("an unindexed file first keeps the build's rules") {
        constexpr std::uint64_t INTERVAL_US = 250'000;
        constexpr std::uint64_t FILE_GAP = 1'000'000;
        TestEnvironment env{202};
        REQUIRE(env.is_valid());
        dstd::Vector<dstd::Path> gz;
        for (int i = 0; i < 2; ++i)
            gz.push_back(indexed_files_helpers::write_gz_file(
                env, i, 0, [&](dftu_utils_test::FileOut& o) {
                    for (int k = 0; k < 4; ++k)
                        o << R"({"ph":2,"name":"ctr","cat":"sys","pid":7,)"
                          << R"("tid":1,"ts":)"
                          << (FILE_GAP * static_cast<std::uint64_t>(i + 1) +
                              static_cast<std::uint64_t>(k) * 100)
                          << R"(,"args":{"epoch":")" << (k % 2 == 0 ? "a" : "b")
                          << R"(","count":4,"dur_sum":40,"dur_min":5,)"
                          << R"("dur_max":20}})" << "\n";
                }));
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        opts.aggregation.time_interval_us = INTERVAL_US;
        opts.aggregation.extra_group_keys = {"epoch"};
        const dstd::Path index = indexed_files_helpers::index_files(gz, opts);

        const dstd::Vector<ViewFile> mixed{{gz[0], dstd::Path()},
                                           {gz[1], index}};
        const dstd::Vector<ViewFile> indexed{{gz[0], index}, {gz[1], index}};
        const dstd::Vector<GroupKey> keys{GroupKey::of_arg("epoch")};
        const dstd::Vector<dstd::String> columns{"epoch"};
        const AggSpec count{AggOp::Count, "", "n"};
        const AggSpec max_te{AggOp::Max, "te", "max_te"};

        const Cells counts = view_cells(mixed, keys, columns, count);
        const Cells ends = view_cells(mixed, keys, columns, max_te);
        REQUIRE(counts.size() == 2);
        CHECK(dftu_utils_test::to_number<double>(counts.at("a|")) ==
              doctest::Approx(16));
        CHECK(dftu_utils_test::to_number<double>(counts.at("b|")) ==
              doctest::Approx(16));
        CHECK(dftu_utils_test::to_number<double>(ends.at("a|")) ==
              doctest::Approx(2 * FILE_GAP + 200 + INTERVAL_US));
        CHECK(dftu_utils_test::to_number<double>(ends.at("b|")) ==
              doctest::Approx(2 * FILE_GAP + 300 + INTERVAL_US));
        for (const auto& g : gz) dstd::fs::remove(g).has_value();
        check_same_cells(view_cells(indexed, keys, columns, count), counts);
        check_same_cells(view_cells(indexed, keys, columns, max_te), ends);
    }

    // The first aggregate over a trace with no index builds the index as it
    // reads, and folds a pre-aggregated counter as the index will afterwards.
    TEST_CASE("the first aggregate of an unindexed trace equals the next") {
        TestEnvironment env{206};
        REQUIRE(env.is_valid());
        const dstd::Path plain = env.dir() / "t.pfw";
        {
            dftu_utils_test::FileOut o(plain);
            for (int k = 0; k < 2; ++k)
                o << R"({"ph":2,"name":"pwrite","cat":"STDIO","pid":7,)"
                  << R"("tid":2,"ts":)" << (1000 + k * 100)
                  << R"(,"args":{"count":4,"dur_sum":40,"dur_min":5,)"
                  << R"("dur_max":20}})" << "\n";
            for (int k = 0; k < 2; ++k)
                o << R"({"ph":1,"name":"read","cat":"POSIX","pid":7,)"
                  << R"("tid":1,"ts":)" << (1200 + k * 100) << R"(,"dur":)"
                  << (10 + k * 20) << R"(,"args":{}})" << "\n";
        }
        const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
        REQUIRE(compress_file_to_gzip(plain.str(), gz));
        dstd::fs::remove(plain).discard();
        const dstd::Path index_dir = env.dir() / "idx";
        const dstd::Path index = determine_index_path(gz, index_dir.str());
        REQUIRE_FALSE(dstd::fs::exists(index).value());

        const dstd::Vector<ViewFile> files{{gz, index}};
        const dstd::Vector<GroupKey> keys{GroupKey::name()};
        const dstd::Vector<dstd::String> columns{"name"};
        const dstd::Vector<AggSpec> specs{{AggOp::Count, "", "n"},
                                          {AggOp::Sum, "dur", "sum_dur"},
                                          {AggOp::Min, "dur", "min_dur"},
                                          {AggOp::Max, "dur", "max_dur"}};
        const auto ask = [&] {
            return View::from_files(files)
                .group_by(keys)
                .agg(specs)
                .collect()
                .get();
        };
        const dstd::Map<dstd::String, dstd::Map<dstd::String, double>> want{
            {"n", {{"pwrite|", 8}, {"read|", 2}}},
            {"sum_dur", {{"pwrite|", 80}, {"read|", 40}}},
            {"min_dur", {{"pwrite|", 5}, {"read|", 10}}},
            {"max_dur", {{"pwrite|", 20}, {"read|", 30}}}};

        const dataframe::DataFrame first = dftu_utils_test::ok(ask());
        CHECK(dstd::fs::exists(index).value());
        const dataframe::DataFrame next = dftu_utils_test::ok(ask());
        for (const auto& [column, cells] : want) {
            INFO(column);
            const Cells got = cells_of(first, columns, column);
            REQUIRE(got.size() == cells.size());
            for (const auto& [key, value] : cells)
                CHECK(dftu_utils_test::to_number<double>(got.at(key)) ==
                      doctest::Approx(value));
            check_same_cells(cells_of(next, columns, column), got);
        }
    }

    // An index root that is missing or cannot be read leaves the whole file to
    // be read, and the answer is the index's.
    TEST_CASE("a missing or unreadable index root reads the trace") {
        TestEnvironment env{204};
        REQUIRE(env.is_valid());
        const dstd::Path plain = env.dir() / "t.pfw";
        {
            dftu_utils_test::FileOut o(plain);
            for (int i = 0; i < 12; ++i)
                o << R"({"ph":1,"name":")" << (i % 3 == 0 ? "read" : "write")
                  << R"(","cat":"POSIX",)"
                  << R"("pid":7,"tid":1,"ts":)" << (1000 + i * 10)
                  << R"(,"dur":)" << (10 + i) << R"(,"args":{"ret":)"
                  << (i * 512) << "}}\n";
        }
        const dstd::Path junk = env.dir() / "junk.idx";
        {
            dftu_utils_test::FileOut o(junk);
            o << "not a database\n";
        }
        const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            plain, gz, MEMBER_BYTES));
        dstd::fs::remove(plain).discard();
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        opts.checkpoint_size = MEMBER_BYTES;
        dftu_utils_test::ok(
            dftu_utils_test::ok(
                trace::index::Indexer::open({dstd::String(gz.str())}, opts))
                .build());
        const dstd::Path index = determine_index_path(gz, opts.index_dir);

        const dstd::Vector<GroupKey> keys{GroupKey::cat(), GroupKey::name()};
        const dstd::Vector<dstd::String> columns{"cat", "name"};
        const AggSpec sum_dur{AggOp::Sum, "dur", "sum_dur"};

        const dstd::Vector<ViewFile> missing{{gz, env.dir() / "no-such"}};
        const dstd::Vector<ViewFile> unreadable{{gz, junk}};
        const Cells want = view_cells({{gz, index}}, keys, columns, sum_dur);
        const Cells from_missing = view_cells(missing, keys, columns, sum_dur);
        const Cells from_unreadable =
            view_cells(unreadable, keys, columns, sum_dur);
        CHECK(from_missing.size() > 1);
        check_same_cells(want, from_missing);
        check_same_cells(want, from_unreadable);
    }

    // A fused scan answers each aggregation branch the way the branch answers
    // alone, so a pre-aggregated counter stands for its events in both.
    TEST_CASE("a fused scan folds a branch like the branch alone") {
        TestEnvironment env{205};
        REQUIRE(env.is_valid());
        dstd::Vector<dstd::Path> gz;
        for (int i = 0; i < 2; ++i)
            gz.push_back(indexed_files_helpers::write_gz_file(
                env, i, MEMBER_BYTES,
                [&](dftu_utils_test::FileOut& o) { write_trace(o, i); }));
        trace::index::IndexerOptions opts;
        opts.index_dir = env.dir() / "idx";
        opts.checkpoint_size = MEMBER_BYTES;
        const dstd::Path index = indexed_files_helpers::index_files(gz, opts);
        const dstd::Vector<ViewFile> files{{gz[0], index}, {gz[1], index}};
        const Query stdio = Query::from_string(R"(cat == "STDIO")").value();
        const Query posix = Query::from_string(R"(cat == "POSIX")").value();
        const dstd::Vector<GroupKey> by_name{GroupKey::name()};
        const dstd::Vector<dstd::String> columns{"name"};
        const auto aggs = [] {
            return dstd::Vector<AggSpec>{{AggOp::Count, "", "n"},
                                         {AggOp::Sum, "dur", "sum_dur"}};
        };

        static Runtime rt;
        ExportStats stats;
        auto alone = [&](const Query& q) {
            dataframe::DataFrame out;
            run_branch(rt, files, "alone", [&](ViewSession& s) {
                auto c = s.collect(q, by_name, aggs());
                return dstd::Function<void(const ExportStats&)>(
                    [&, c](const ExportStats&) { out = std::move(c.get()); });
            });
            return out;
        };

        dataframe::DataFrame fused_stdio;
        dataframe::DataFrame fused_posix;
        run_branch(rt, files, "fused", [&](ViewSession& s) {
            auto a = s.collect(stdio, by_name, aggs());
            auto b = s.collect(posix, by_name, aggs());
            return dstd::Function<void(const ExportStats&)>(
                [&, a, b](const ExportStats& st) {
                    stats = st;
                    fused_stdio = std::move(a.get());
                    fused_posix = std::move(b.get());
                });
        });

        // Both branches scanned the traces: no rollup or tier answered them.
        CHECK(stats.events_scanned > 0);
        for (const char* column : {"n", "sum_dur"}) {
            check_same_cells(cells_of(alone(stdio), columns, column),
                             cells_of(fused_stdio, columns, column));
            check_same_cells(cells_of(alone(posix), columns, column),
                             cells_of(fused_posix, columns, column));
        }
    }
}
