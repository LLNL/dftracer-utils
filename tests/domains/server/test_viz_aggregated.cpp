// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/density.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

constexpr long INTERVAL = 5000;  // native units == us (US trace)

// A SELECTIVE-aggregation record (ph=3): individual events collapsed into
// count/duration stats plus extra per-arg reductions (tag_min, comm_min) that
// must survive to the client verbatim.
dstd::String agg_event(long ts, int dftu_cnt, long tid = 1,
                       dstd::StringView name = "MPI_Irecv") {
    return "{\"name\":\"" + dstd::String(name) +
           "\",\"cat\":\"p2p\",\"type\":10,\"ts\":" + dstd::to_string(ts) +
           ",\"ph\":3,\"pid\":1,\"tid\":" + dstd::to_string(tid) +
           ",\"args\":{" + "\"dftu_cnt\":" + dstd::to_string(dftu_cnt) +
           ",\"dur_sum\":38,\"dur_min\":0,\"dur_max\":3,\"tag_min\":-1,"
           "\"comm_min\":-2080374783}}\n";
}

// end record declaring the aggregation window (trace_interval_ms is in ms).
dstd::String end_event(long ts, long pid = 1, int interval_ms = 5) {
    return "{\"name\":\"end\",\"cat\":\"dftracer\",\"type\":1,\"ts\":" +
           dstd::to_string(ts) +
           ",\"dur\":0,\"ph\":1,\"pid\":" + dstd::to_string(pid) +
           ",\"tid\":1,\"args\":{\"cfg\":{\"trace_interval_ms\":" +
           dstd::to_string(interval_ms) + "}}}\n";
}

// A ph=3 record of process `pid`.
dstd::String agg_event_of(long pid, long ts, int dftu_cnt) {
    return "{\"name\":\"MPI_Irecv\",\"cat\":\"p2p\",\"type\":10,\"ts\":" +
           dstd::to_string(ts) + ",\"ph\":3,\"pid\":" + dstd::to_string(pid) +
           ",\"tid\":1,\"args\":{\"dftu_cnt\":" + dstd::to_string(dftu_cnt) +
           ",\"dur_sum\":38}}\n";
}

dstd::String regular_event(long ts) {
    return "{\"name\":\"read\",\"cat\":\"POSIX\",\"type\":9,\"ts\":" +
           dstd::to_string(ts) + ",\"dur\":40,\"ph\":1,\"pid\":1,\"tid\":1}\n";
}

// Collect the est=true (extrapolated aggregate) events from a response body.
dstd::Vector<simdjson::dom::element> est_events(simdjson::dom::element root) {
    dstd::Vector<simdjson::dom::element> out;
    for (auto e : root["events"].get_array()) {
        auto a = e["est"];
        if (!a.error() && a.get_bool().value_unsafe()) out.push_back(e);
    }
    return out;
}

// The density response over `trace`, written in a fresh folder named `tag`.
dstd::String density_of(dstd::StringView trace, dstd::StringView tag,
                        dstd::StringView end) {
    auto dir = dftu_utils_test::make_unique_test_path(tag);
    auto index = build_index(trace, dir);
    Router router;
    register_viz_api(router, *index);
    return get_body(router,
                    "/api/viz/density?begin=0&end=" + dstd::String(end) +
                        "&width=100&ts_normalize=0");
}

// The sorted names of the events of a response that are not extrapolated.
dstd::Vector<dstd::String> plain_event_names(dstd::StringView body) {
    dftracer::utils::json::Document document;
    auto parsed = document.parse(body);
    REQUIRE(parsed.has_value());
    dstd::Vector<dstd::String> names;
    auto events = parsed->find("events");
    REQUIRE(events.has_value());
    events->for_each_element([&](dftracer::utils::json::Value e) {
        if (e.find("est")) return;
        names.emplace_back(*e.find("name")->as_string());
    });
    std::sort(names.begin(), names.end());
    return names;
}

// A record with its own fields `root` and its args, below the pixel width.
dstd::String group_record(int i, dstd::StringView root, dstd::StringView args) {
    return dstd::fmt<
        R"({"name":"r","cat":"POSIX","ph":1,"pid":1,"tid":1,"ts":{},"dur":5{},"args":{}}
)">(1000 + i * 10, root, args);
}

}  // namespace

TEST_SUITE("viz_aggregated") {
    TEST_CASE("density groups by the field its column names") {
        struct Column {
            dstd::StringView name;
            dstd::StringView group;
        };
        struct Record {
            const char* root;
            const char* args;
            dstd::Vector<Column> columns;
        };
        const Record records[] = {
            {R"(,"b":5)", R"({"b":1})", {{"b", "5"}, {"args.b", "1"}}},
            {R"(,"b":5)", R"({"z":1})", {{"b", "5"}, {"args.b", ""}}},
            {"", R"({"b":1})", {{"b", "1"}, {"args.b", "1"}}},
            {R"(,"b":5)", "[3]", {{"b", "5"}, {"args.b", ""}}},
            {"",
             R"({"a":{"b":2}})",
             {{"a.b", "2"}, {"args.a.b", "2"}, {"args.b", ""}}},
            {"",
             R"({"a.b":3})",
             {{"a.b", "3"}, {"args.a.b", "3"}, {"args.b", ""}}},
            {"", R"({"a.b":3,"a":{"b":2}})", {{"a.b", "2"}, {"args.a.b", "2"}}},
            {"", R"({"a.b":3,"a":{"c":2}})", {{"a.b", "3"}, {"args.a.b", "3"}}},
            {R"(,"a.b":7)",
             R"({"a":{"b":2}})",
             {{"a.b", "7"}, {"args.a.b", "2"}}},
            {R"(,"a":{"b":6})",
             R"({"a.b":3})",
             {{"a.b", "6"}, {"args.a.b", "3"}}},
            {"",
             R"({"args":{"b":9}})",
             {{"args.args.b", "9"}, {"args.b", ""}, {"b", ""}}},
            {R"(,"b":2.0)", R"({"b":1.25})", {{"b", "2"}, {"args.b", "1.25"}}},
        };
        dftracer::utils::json::RecordParser parser;
        dftracer::utils::json::Document document;
        int k = 0;
        for (const Record& rec : records) {
            dstd::String trace = "[\n" + regular_event(500);
            for (int i = 0; i < 200; ++i)
                trace += group_record(i, rec.root, rec.args);
            const dstd::String line = group_record(0, rec.root, rec.args);
            const auto dir = dftu_utils_test::make_unique_test_path(
                dstd::fmt<"viz_group_{}">(k++));
            REQUIRE(dstd::fs::create_directories(dir).has_value());
            gzip_member_helpers::write_single_member(dir / "trace.pfw.gz",
                                                     trace + "]\n");
            for (const bool indexed : {false, true}) {
                const auto had = dstd::fs::exists(dir / "idx");
                REQUIRE(had.has_value());
                CHECK(*had == indexed);
                auto index = index_over(dir);
                CHECK(index->record_schema().id == "dftracer");
                Router router;
                register_viz_api(router, *index);
                for (const Column& col : rec.columns) {
                    INFO(line << " group_by=" << col.name << " indexed "
                              << indexed);
                    const std::size_t scans = index->viz_result_compute_count();
                    const dstd::String body = get_body(
                        router,
                        dstd::fmt<"/api/viz/density?begin=900&end=9000"
                                  "&width={}&ts_normalize=0&group_by={}">(
                            indexed ? 120 : 100, col.name));
                    CHECK(index->viz_result_compute_count() == scans + 1);
                    CHECK(block_groups(body) ==
                          dstd::Set<dstd::String>{dstd::String(col.group)});

                    dstd::String padded = line;
                    auto dom = parse_string(parser, padded);
                    REQUIRE_FALSE(dom.error());
                    CHECK(extract_one_group_value(dom.value_unsafe(),
                                                  col.name) == col.group);
                    auto parsed = document.parse(line);
                    REQUIRE(parsed.has_value());
                    CHECK(extract_one_group_value(*parsed, col.name) ==
                          col.group);
                }
            }
        }
    }

    // The viewer groups the events of a reply by String(v), so a block needs
    // the same text.
    TEST_CASE("a float group has the text of a JavaScript number") {
        struct Number {
            double value;
            dstd::StringView text;
        };
        const Number numbers[] = {
            {1.25, "1.25"},
            {-2.5, "-2.5"},
            {2.0, "2"},
            {0.1, "0.1"},
            {-0.0, "0"},
            {100000.0, "100000"},
            {1234567.5, "1234567.5"},
            {0.0001, "0.0001"},
            {0.05, "0.05"},
            {0.000001, "0.000001"},
            {1.5e-7, "1.5e-7"},
            {1e-7, "1e-7"},
            {123456789012345680000.0, "123456789012345680000"},
            {9007199254740993.0, "9007199254740992"},
            {1e21, "1e+21"},
            {1.5e21, "1.5e+21"},
            {-1.5e300, "-1.5e+300"},
            {6.189700196426902e26, "6.189700196426902e+26"},
            {5e-324, "5e-324"},
            {std::numeric_limits<double>::infinity(), "Infinity"}};
        for (const Number& n : numbers)
            CHECK(js_number_text(n.value) == n.text);
    }

    // The window is narrow, so each event stays whole and its group is read
    // from its line to resolve the hash.
    TEST_CASE("density resolves the hash of the field its column names") {
        dstd::String trace = "[\n" + regular_event(500);
        for (const char* file : {"R", "A"})
            trace += dstd::fmt<
                R"({"name":"FH","cat":"dftracer","ph":"M","pid":1,"tid":1,"args":{"name":"/f/{}","value":"{}"}}
)">(file, file);
        for (int i = 0; i < 6; ++i)
            trace += group_record(i, R"(,"fhash":"R")", R"({"fhash":"A"})");
        const auto s = serve("viz_group_hash", trace + "]\n");
        const dstd::StringView target =
            "/api/viz/density?begin=900&end=1100&width=2000&ts_normalize=0"
            "&summary=1&group_by=";
        const auto names = [&](dstd::StringView column) {
            const dstd::String body =
                get(*s, dstd::fmt<"{}{}">(target, column));
            simdjson::dom::parser p;
            auto root = p.parse(simdjson::padded_string(body)).value();
            CHECK(root["events"].get_array().size() == 6);
            return dstd::String(
                simdjson::minify(root["metadata"]["group_names"].value()));
        };
        CHECK(names("fhash") == R"({"R":"/f/R"})");
        CHECK(names("args.fhash") == R"({"A":"/f/A"})");
    }

    // ph=3 records surface on the unfiltered density path (the summary's
    // has_aggregated flag routes past the duration-built pyramid) and, since
    // the viewport is wider than the window here, extrapolate into one
    // positioned synthetic event per collapsed event, each keeping every arg.
    TEST_CASE("aggregates extrapolate into positioned events with full args") {
        dstd::String trace = "[\n";
        trace += regular_event(100000);
        for (int k = 0; k < 4; ++k)
            trace += agg_event(100000 + k * INTERVAL, 20 + k);
        trace += end_event(100000 + 4 * INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg");
        auto index = build_index(trace, dir);
        REQUIRE(index->file_count() == 1);

        Router router;
        register_viz_api(router, *index);

        dstd::String body = get_body(
            router,
            "/api/viz/density?begin=0&end=1000000&width=100&ts_normalize=0");

        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        auto est = est_events(root.value());
        // dftu_cnt of 20, 21, 22, 23 -> one synthetic event each.
        REQUIRE(est.size() == 20 + 21 + 22 + 23);

        for (auto e : est) {
            double ts = e["ts"].get_double().value_unsafe();
            CHECK(ts >= 100000);
            CHECK(ts < static_cast<double>(100000 + 5 * INTERVAL));
            CHECK(e["dur"].get_double().value_unsafe() > 0);
            auto args = e["args"];
            REQUIRE(!args.error());
            CHECK(!args["dftu_cnt"].error());
            CHECK(!args["dur_sum"].error());
            CHECK(!args["tag_min"].error());
            CHECK(!args["comm_min"].error());
        }
    }

    // A single occupied window gives no gap to infer from, so the interval
    // falls back to the trace's declared cfg.trace_interval_ms; the events
    // still extrapolate across that window.
    TEST_CASE("interval falls back to cfg when only one window is present") {
        dstd::String trace = "[\n";
        for (int k = 0; k < 3; ++k) trace += agg_event(100000, 10 + k);
        trace += end_event(105000);
        trace += "]\n";

        dstd::String body = density_of(trace, "viz_agg_cfg", "1000000");

        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        auto est = est_events(root.value());
        REQUIRE(est.size() == 10 + 11 + 12);
        for (auto e : est) {
            double ts = e["ts"].get_double().value_unsafe();
            CHECK(ts >= 100000);
            CHECK(ts <= 105000);
        }
    }

    // A line with a huge number, a bad escape or a bad byte in a part the
    // density reads no value from is still an event of the window.
    TEST_CASE("density keeps events whose line is refused by a DOM parse") {
        dstd::String trace = "[\n";
        auto event = [](dstd::CStringView name, long ts, long dur,
                        dstd::StringView extra) {
            return dstd::String("{\"name\":\"") + name.c_str() +
                   "\",\"cat\":\"POSIX\",\"ph\":1,\"pid\":1,\"tid\":1,"
                   "\"ts\":" +
                   dstd::to_string(ts) + ",\"dur\":" + dstd::to_string(dur) +
                   dstd::String(extra) + "}\n";
        };
        trace += event("a", 1000, 500, R"(,"args":{"x":1e400})");
        trace += event("b", 2000, 500, R"(,"args":{"s":"p\qq"})");
        trace += event("c", 3000, 500, R"(,"args":{"s":"p\ud800q"})");
        trace += event("d", 4000, 500,
                       R"(,"args":{"n":123456789012345678901234567890})");
        trace += event("e", 5000, 500, "");
        trace += event("sa", 6500, 1, R"(,"args":{"x":1e400})");
        trace += event("sb", 6600, 1, R"(,"args":{"s":"p\qq"})");
        trace += event("sc", 6700, 1,
                       ",\"args\":{\"s\":\"p\xff"
                       "q\"}");
        trace += R"({"name":"mem","cat":"C","ph":2,"pid":1,"tid":1,"ts":7000,)"
                 R"("args":{"free":5,"s":"x\q"}})"
                 "\n";
        trace += agg_event(7500, 5);
        trace += end_event(9000);
        trace += "]\n";

        const dstd::String body = density_of(trace, "viz_refused", "10000");
        CHECK(plain_event_names(body) ==
              dstd::Vector<dstd::String>{"a", "b", "c", "d", "e"});

        dftracer::utils::json::Document document;
        auto parsed = document.parse(body);
        REQUIRE(parsed.has_value());
        dstd::Vector<dstd::String> blocks;
        auto density = parsed->find("density");
        REQUIRE(density.has_value());
        density->for_each_element([&](dftracer::utils::json::Value blk) {
            const dstd::String name(*blk.find("name")->as_string());
            blocks.push_back(blk.find("counter") ? name + " (counter)" : name);
        });
        std::sort(blocks.begin(), blocks.end());
        CHECK(blocks == dstd::Vector<dstd::String>{"end", "mem.free (counter)",
                                                   "sa", "sb", "sc"});
    }

    TEST_CASE("density keeps an event nested far past the depth limit") {
        dstd::String deep;
        for (int i = 0; i < 1000000; ++i) deep += "[";
        deep += "1";
        for (int i = 0; i < 1000000; ++i) deep += "]";
        dstd::String trace = "[\n";
        trace += regular_event(1000);
        trace +=
            "{\"name\":\"nest\",\"cat\":\"POSIX\",\"ph\":1,\"pid\":1,"
            "\"tid\":1,\"ts\":2000,\"dur\":500,\"args\":{\"k\":" +
            deep + "}}\n";
        trace += agg_event(6000, 5);
        trace += end_event(9000);
        trace += "]\n";
        CHECK(plain_event_names(density_of(trace, "viz_deep", "10000")) ==
              dstd::Vector<dstd::String>{"nest", "read"});
    }

    TEST_CASE("a repeated key in a density event keeps its first value") {
        dftracer::utils::json::Document document;
        auto parsed = document.parse(
            R"({"ph":1,"ts":1,"ts":2,"dur":5,"dur":6,"pid":4,"pid":5,"tid":7,"tid":8,"name":"a","name":"b"})");
        REQUIRE(parsed.has_value());
        DensityMap dens;
        double dur = 0;
        CHECK(fold_density(*parsed, 100, 0, dens, &dur) == DensityFold::Folded);
        CHECK(dur == 5);
        REQUIRE(dens.size() == 1);
        const auto& [key, agg] = *dens.begin();
        CHECK(key.pid == 4);
        CHECK(key.tid == 7);
        CHECK(key.col == 0);
        CHECK(agg.name == "a");

        DensityMap shifted;
        auto late = document.parse(R"({"ph":1,"ts":250,"ts":2,"dur":5})");
        REQUIRE(late.has_value());
        CHECK(fold_density(*late, 100, 0, shifted) == DensityFold::Folded);
        CHECK(shifted.begin()->first.col == 2);

        auto agg_line = document.parse(
            R"({"ts":3,"args":{"dftu_cnt":7,"dftu_cnt":9,"dur_sum":10,"dur_sum":20}})");
        REQUIRE(agg_line.has_value());
        AggSampler sample;
        AggPart part;
        REQUIRE(collect_aggregated(*agg_line, "raw", sample, part));
        sample.add_all(part.pending);
        dstd::Vector<AggRec> out = sample.take();
        REQUIRE(out.size() == 1);
        CHECK(out[0].count == 7);
        CHECK(out[0].total == 10);
    }

    // A whole-run density view of an aggregated trace reads millions of ph=3
    // records; the scan must keep a bounded sample, and the same one in any
    // record order, since workers see the records in no set order.
    TEST_CASE(
        "aggregates keep a bounded sample that ignores the record order") {
        const std::size_t total = AGG_SAMPLE_SIZE * 3;
        dstd::Vector<dstd::String> lines;
        lines.reserve(total);
        for (std::size_t i = 0; i < total; ++i)
            lines.push_back(agg_event(static_cast<long>(i) * INTERVAL, 1));
        // Doctest checks are not thread safe, so the workers only count.
        auto offer = [&](AggSampler& sample, AggPart& part, std::size_t from,
                         std::size_t to, bool reversed) {
            dftracer::utils::json::Document document;
            std::size_t bad = 0;
            for (std::size_t n = from; n < to; ++n) {
                const dstd::String& line = lines[reversed ? total - 1 - n : n];
                auto parsed = document.parse(line);
                if (!parsed) {
                    ++bad;
                    continue;
                }
                collect_aggregated(*parsed, line, sample, part);
            }
            return bad;
        };
        auto sorted_ts = [](AggSampler& sample) {
            dstd::Vector<double> ts;
            for (const AggRec& r : sample.take()) ts.push_back(r.ts);
            std::sort(ts.begin(), ts.end());
            return ts;
        };
        AggSampler serial;
        AggPart serial_part;
        CHECK(offer(serial, serial_part, 0, total, false) == 0);
        serial.add_all(serial_part.pending);
        const dstd::Vector<double> forward = sorted_ts(serial);
        CHECK(forward.size() == AGG_SAMPLE_SIZE);
        AggSampler backward;
        AggPart backward_part;
        CHECK(offer(backward, backward_part, 0, total, true) == 0);
        backward.add_all(backward_part.pending);
        CHECK(sorted_ts(backward) == forward);

        // As in the scan, each worker's unflushed tail reaches the sample
        // only through the merge of the parts.
        AggSampler shared;
        constexpr std::size_t WORKERS = 8;
        dstd::Vector<std::size_t> bad(WORKERS, 0);
        dstd::Vector<AggPart> parts(WORKERS);
        dstd::Vector<dstd::Thread> workers;
        for (std::size_t w = 0; w < WORKERS; ++w)
            workers.emplace_back([&, w] {
                bad[w] = offer(shared, parts[w], w * total / WORKERS,
                               (w + 1) * total / WORKERS, false);
            });
        for (auto& t : workers) t.join();
        for (std::size_t b : bad) CHECK(b == 0);
        for (std::size_t w = 1; w < WORKERS; ++w) parts[0].merge_from(parts[w]);
        CHECK(!parts[0].pending.empty());
        shared.add_all(parts[0].pending);
        CHECK(sorted_ts(shared) == forward);
    }

    // More records than the sample holds share one window start. The window
    // still follows from the one record of the next window, which the sample
    // does not keep, so the aggregates are drawn.
    TEST_CASE("a crowded window keeps the aggregation window") {
        // The index hands each record over without its line break.
        const dstd::String crowd = agg_event(100000, 3);
        const std::uint64_t crowd_key =
            dstd::hash::xxh3_64(crowd.data(), crowd.size() - 1);
        dstd::String lone;
        for (int cnt = 4;; ++cnt) {
            lone = agg_event(100000 + INTERVAL, cnt);
            if (dstd::hash::xxh3_64(lone.data(), lone.size() - 1) > crowd_key)
                break;
        }
        dstd::String trace = "[\n";
        for (std::size_t i = 0; i <= AGG_SAMPLE_SIZE; ++i) trace += crowd;
        trace += lone;
        trace += "]\n";

        dstd::String body = density_of(trace, "viz_agg_crowd", "1000000");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        CHECK(!est_events(root.value()).empty());
    }

    // Two workers each see one window start; their merge still holds both,
    // so the window follows whatever the split.
    TEST_CASE("window starts merge across workers") {
        AggTimes first, second;
        first.note(100000);
        second.note(100000 + INTERVAL);
        first.merge_from(second);
        CHECK(infer_agg_interval(first.values()) == INTERVAL);

        AggTimes many;
        for (std::size_t i = 0; i < AGG_SAMPLE_SIZE * 2; ++i)
            many.note(static_cast<double>(i) * INTERVAL);
        CHECK(many.values().size() == AGG_SAMPLE_SIZE);
        CHECK(infer_agg_interval(many.values()) == INTERVAL);
    }

    // A ?file= view reads the whole file. Each aggregate is drawn once, and a
    // window that ends at `begin` draws nothing.
    TEST_CASE("a file view draws each aggregate once") {
        dstd::String trace = "[\n";
        for (int k = 0; k < 3; ++k)
            trace += agg_event(100000 + k * INTERVAL, 10);
        trace += end_event(100000 + 3 * INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_file");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String file(index->files().front().path.str());
        const dstd::String body = get_body(
            router,
            "/api/viz/density?begin=" + dstd::to_string(100000 + INTERVAL) +
                "&end=1000000&width=1000&ts_normalize=0&file=" + file);
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        CHECK(est_events(root.value()).size() == 10 + 10);
    }

    // An aggregate whose window opened before `begin` still covers the view;
    // ph=3 records carry no top-level dur, and the look-back keeps them.
    TEST_CASE("an aggregate open at the view start is drawn in the view") {
        dstd::String trace = "[\n";
        for (int k = 0; k < 3; ++k)
            trace += agg_event(100000 + k * INTERVAL, 10);
        trace += end_event(100000 + 3 * INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_back");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=102500&end=1000000&width=100"
                     "&ts_normalize=0");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        std::size_t before_next = 0;
        for (auto e : est_events(root.value()))
            if (e["ts"].get_double().value_unsafe() < 100000 + INTERVAL)
                ++before_next;
        CHECK(before_next > 0);
    }

    // A sample of window starts can skip the one pair that is a window apart,
    // so the smallest gap it holds is a multiple of the window. The declared
    // window wins then.
    TEST_CASE("sampled window starts take the declared window") {
        AggTimes even;
        for (std::size_t i = 0; i < AGG_SAMPLE_SIZE * 2; ++i)
            even.note(100000.0 + static_cast<double>(i) * 2 * INTERVAL);
        CHECK(even.partial);
        const std::uint64_t cutoff = std::prev(even.by_hash.end())->first;
        double odd = 0;
        for (std::size_t i = 0;; ++i) {
            odd = 100000.0 + static_cast<double>(2 * i + 1) * INTERVAL;
            if (dstd::hash::xxh3_64(&odd, sizeof odd) > cutoff) break;
        }
        even.note(odd);
        CHECK(infer_agg_interval(even.values()) == 2 * INTERVAL);
        CHECK(choose_agg_interval(even, INTERVAL) == INTERVAL);
        // A sampled gap below the declared window is a real window start.
        CHECK(choose_agg_interval(even, 4 * INTERVAL) == 2 * INTERVAL);

        AggTimes full;
        for (std::size_t i = 0; i < AGG_SAMPLE_SIZE; ++i)
            full.note(static_cast<double>(i) * INTERVAL);
        for (std::size_t i = 0; i < AGG_SAMPLE_SIZE; ++i)
            full.note(static_cast<double>(i) * INTERVAL);
        CHECK(!full.partial);

        AggTimes whole;
        whole.note(100000);
        whole.note(100000 + 2 * INTERVAL);
        CHECK(!whole.partial);
        CHECK(choose_agg_interval(whole, INTERVAL) == 2 * INTERVAL);
        // A declared window too large for a double is no window.
        AggTimes lone;
        lone.note(100000);
        CHECK(choose_agg_interval(
                  lone, std::numeric_limits<double>::infinity()) == 0);
    }

    // Look-back aggregates whose events all fall before `begin` draw nothing,
    // so they must not push an aggregate that draws out of the sample.
    TEST_CASE("look-back aggregates that draw nothing keep no sample slot") {
        dstd::String trace = "[\n";
        trace += agg_event(100000 + INTERVAL, 10);
        trace += agg_event(100000 + 2 * INTERVAL, 10);
        std::uint64_t top = 0;
        for (std::size_t i = 0; i <= AGG_SAMPLE_SIZE; ++i) {
            const dstd::String line =
                agg_event(100000, 1, static_cast<long>(i) + 2);
            top = std::max(top,
                           dstd::hash::xxh3_64(line.data(), line.size() - 1));
            trace += line;
        }
        for (const long ts : {100000 + INTERVAL, 100000 + 2 * INTERVAL}) {
            const dstd::String line = agg_event(ts, 10);
            top = std::max(top,
                           dstd::hash::xxh3_64(line.data(), line.size() - 1));
        }
        dstd::String probe;
        for (long tid = 1;; ++tid) {
            probe = agg_event(100000, 10, tid, "probe");
            if (dstd::hash::xxh3_64(probe.data(), probe.size() - 1) > top)
                break;
        }
        trace += probe;
        trace += end_event(100000 + 3 * INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_reach");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=102500&end=1000000&width=100"
                     "&ts_normalize=0");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        std::size_t drawn = 0;
        for (auto e : est_events(root.value()))
            if (e["name"].get_string().value_unsafe() == "probe") ++drawn;
        CHECK(drawn == 5);
    }

    // A look-back aggregate takes a sample slot only when one of its events
    // lands in the view, not when its events only straddle it.
    TEST_CASE("an aggregate with no event in the view is not offered") {
        const dstd::String line = agg_event(100000, 2);
        dftracer::utils::json::Document document;
        auto offer = [&](double draw_begin, double draw_end) {
            auto parsed = document.parse(line);
            REQUIRE(parsed.has_value());
            AggSampler sample;
            AggPart part;
            AggWindows windows;
            windows.fallback = INTERVAL;
            return collect_aggregated(*parsed, line, sample, part,
                                      -std::numeric_limits<double>::infinity(),
                                      std::numeric_limits<double>::infinity(),
                                      &windows, draw_begin, draw_end);
        };
        CHECK(!offer(102000, 102100));
        CHECK(!offer(102600, 110000));
        CHECK(offer(102000, 102600));
        CHECK(offer(100000, 100000));
        // Request bounds far past the int64 range still clamp to the window.
        CHECK(offer(-1e300, 1e300));
        CHECK(offer(102000, std::numeric_limits<double>::infinity()));
        std::int64_t lo = 0, hi = 0;
        CHECK(agg_visible(100000, 2, INTERVAL, -1e300, 1e300, lo, hi));
        CHECK(lo == 0);
        CHECK(hi == 1);
        CHECK(!agg_visible(100000, 2, std::nan(""), 0, 1e300, lo, hi));
        const double nan = std::nan("");
        const double inf = std::numeric_limits<double>::infinity();
        CHECK(!agg_visible(nan, 2, INTERVAL, -1e300, 1e300, lo, hi));
        CHECK(!agg_visible(inf, 2, INTERVAL, inf, inf, lo, hi));
        CHECK(!agg_visible(100000, 2, inf, -1e300, 1e300, lo, hi));
        CHECK(!agg_visible(100000, 2, INTERVAL, nan, 1e300, lo, hi));
        CHECK(!agg_visible(100000, 2, INTERVAL, -1e300, nan, lo, hi));
    }

    // The look-back scan has its own record cap. When it hits the cap on
    // aggregates alone, the response still says it is cut short.
    TEST_CASE("a look-back cut short by the limit marks the response") {
        dstd::String trace = "[\n";
        for (long tid = 1; tid <= 20; ++tid)
            trace += agg_event(100000, 10, tid);
        trace += agg_event(100000 + INTERVAL, 10);
        trace += end_event(100000 + 3 * INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_cut");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=102500&end=1000000&width=100"
                     "&ts_normalize=0&limit=5");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        CHECK(root.value()["metadata"]["truncated"].get_bool().value_unsafe());
    }

    // Each process draws over the window it declares, also when the
    // processes of one trace declare different windows.
    TEST_CASE("each process draws over its own declared window") {
        dstd::String trace = "[\n";
        trace += agg_event_of(1, 100000, 10);
        trace += agg_event_of(1, 100000 + INTERVAL, 10);
        trace += agg_event_of(2, 100000, 10);
        trace += agg_event_of(2, 100000 + 2 * INTERVAL, 10);
        trace += end_event(100000 + 4 * INTERVAL, 1, 5);
        trace += end_event(100000 + 4 * INTERVAL, 2, 10);
        trace += "]\n";

        const dstd::String body = density_of(trace, "viz_agg_mixed", "1000000");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        std::size_t late1 = 0, late2 = 0;
        for (auto e : est_events(root.value())) {
            const double ts = e["ts"].get_double().value_unsafe();
            const auto pid = e["pid"].get_int64().value_unsafe();
            // Past the first 5 ms window and before the next record.
            if (ts > 100000 + INTERVAL / 2 && ts < 100000 + INTERVAL)
                ++(pid == 1 ? late1 : late2);
            if (ts > 100000 + INTERVAL && ts < 100000 + 2 * INTERVAL &&
                pid == 2)
                ++late2;
        }
        // 5 ms over 10 events: 103000..104500. 10 ms: 103000, 104000 and
        // 106000..109000.
        CHECK(late1 == 4);
        CHECK(late2 == 2 + 4);
    }

    // A ?file= view reads the declared window too, so a file with one
    // aggregation window still draws.
    TEST_CASE("a file view takes the declared window") {
        dstd::String trace = "[\n";
        trace += agg_event(100000, 10);
        trace += end_event(100000 + INTERVAL);
        trace += "]\n";

        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_file_cfg");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String file(index->files().front().path.str());
        const dstd::String body = get_body(
            router,
            "/api/viz/density?begin=0&end=1000000&width=1000&ts_normalize=0"
            "&file=" +
                file);
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        CHECK(est_events(root.value()).size() == 10);
    }

    // Whole events stay bounded during the scan: the longest stay, whatever
    // the order they arrive in, and the rest come back to fold into blocks.
    TEST_CASE("the longest events stay whole and the rest are handed back") {
        constexpr std::size_t CAP = 100;
        constexpr std::size_t TOTAL = CAP * 7;
        auto run = [&](bool reversed) {
            BigSampler sample(CAP);
            dstd::Vector<BigRec> batch, dropped;
            for (std::size_t n = 0; n < TOTAL; ++n) {
                const std::size_t i = reversed ? TOTAL - 1 - n : n;
                const dstd::String raw = dstd::to_string(i);
                batch.push_back(
                    BigRec{raw, static_cast<double>(i),
                           dstd::hash::xxh3_64(raw.data(), raw.size())});
                if (batch.size() == 16) sample.add_all(batch, &dropped);
            }
            sample.add_all(batch, &dropped);
            CHECK(dropped.size() == TOTAL - CAP);
            dstd::Vector<double> durs;
            for (const BigRec& r : sample.take()) durs.push_back(r.dur);
            std::sort(durs.begin(), durs.end());
            return durs;
        };
        const dstd::Vector<double> forward = run(false);
        REQUIRE(forward.size() == CAP);
        CHECK(forward.front() == static_cast<double>(TOTAL - CAP));
        CHECK(run(true) == forward);
    }

    // A response that keeps only the longest events folds the rest into
    // blocks and says it was cut.
    TEST_CASE("density past the event cap keeps the longest events") {
        dstd::String trace = "[\n";
        for (int i = 0; i < 20; ++i)
            trace += "{\"name\":\"e" + dstd::to_string(i) +
                     "\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(100000 + i * 1000) +
                     ",\"dur\":" + dstd::to_string(100 + i) +
                     ",\"ph\":1,\"pid\":1,\"tid\":" + dstd::to_string(i) +
                     "}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_big_cap");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=100000&end=121000&width=1000"
                     "&ts_normalize=0&summary=1&limit=5");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        dstd::Vector<dstd::String> names;
        for (auto e : root.value()["events"].get_array())
            names.emplace_back(e["name"].get_string().value_unsafe());
        std::sort(names.begin(), names.end());
        CHECK(names ==
              dstd::Vector<dstd::String>{"e15", "e16", "e17", "e18", "e19"});
        CHECK(root.value()["metadata"]["truncated"].get_bool().value_unsafe());
        CHECK(root.value()["density"].get_array().size() > 0);
    }

    // Stats prorate an aggregate over the window its process declares.
    TEST_CASE("stats prorate each process over its own window") {
        dstd::String trace = "[\n";
        trace += agg_event_of(1, 100000, 10);
        trace += agg_event_of(2, 100000, 10);
        trace += end_event(100000 + 4 * INTERVAL, 1, 5);
        trace += end_event(100000 + 4 * INTERVAL, 2, 10);
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_stats");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/stats?begin=100000&end=102500&ts_normalize=0"
                     "&summary=1&group=pid");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        double total1 = -1, total2 = -1;
        for (auto row : root.value()["names"].get_array()) {
            const auto name = row["name"].get_string().value_unsafe();
            const double total = row["total"].get_double().value_unsafe();
            if (name == "1") total1 = total;
            if (name == "2") total2 = total;
        }
        // dur_sum 38 over half of a 5 ms window and a quarter of a 10 ms one.
        CHECK(total1 == doctest::Approx(38 * 0.5));
        CHECK(total2 == doctest::Approx(38 * 0.25));
    }

    // Past one batch per worker, events go through the shared set and the
    // fast fold. Every event is either whole or counted in a block.
    TEST_CASE("every event past the cap is counted in a block") {
        constexpr int TOTAL = 2000;
        constexpr int KEEP = 10;
        dstd::String trace = "[\n";
        for (int i = 0; i < TOTAL; ++i)
            trace += "{\"name\":\"e" + dstd::to_string(i) +
                     "\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(100000 + (i * 37) % 10000) +
                     ",\"dur\":" + dstd::to_string(1000 + i) +
                     ",\"ph\":1,\"pid\":1,\"tid\":" + dstd::to_string(i % 50) +
                     "}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_big_flush");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=100000&end=114000&width=1000"
                     "&ts_normalize=0&summary=1&limit=" +
                         dstd::to_string(KEEP));
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        dstd::Vector<dstd::String> names;
        for (auto e : root.value()["events"].get_array())
            names.emplace_back(e["name"].get_string().value_unsafe());
        std::sort(names.begin(), names.end());
        dstd::Vector<dstd::String> longest;
        for (int i = TOTAL - KEEP; i < TOTAL; ++i)
            longest.push_back("e" + dstd::to_string(i));
        std::sort(longest.begin(), longest.end());
        CHECK(names == longest);
        double folded = 0;
        for (auto b : root.value()["density"].get_array())
            folded += b["count"].get_double().value_unsafe();
        CHECK(folded == doctest::Approx(TOTAL - KEEP));
    }

    // A view with no width folds nothing and does not fail.
    TEST_CASE("an empty view past the cap answers") {
        dstd::String trace = "[\n";
        for (int i = 0; i < 4; ++i)
            trace +=
                "{\"name\":\"e\",\"cat\":\"POSIX\",\"ts\":100000,"
                "\"dur\":" +
                dstd::to_string(100 + i) +
                ",\"ph\":1,\"pid\":1,"
                "\"tid\":" +
                dstd::to_string(i) + "}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_big_empty");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router,
                 "/api/viz/density?begin=100000&end=100000&width=1000"
                 "&ts_normalize=0&summary=1&limit=1");
    }

    // A count past the uint32 range keeps the largest count.
    TEST_CASE("a huge aggregate count saturates") {
        const dstd::String line =
            "{\"name\":\"x\",\"cat\":\"p\",\"ts\":100000,\"ph\":3,"
            "\"pid\":1,\"tid\":1,\"args\":{\"dftu_cnt\":1e300}}";
        dftracer::utils::json::Document document;
        auto parsed = document.parse(line);
        REQUIRE(parsed.has_value());
        AggSampler sample;
        AggPart part;
        REQUIRE(collect_aggregated(*parsed, line, sample, part));
        REQUIRE(part.pending.size() == 1);
        CHECK(part.pending.front().count ==
              std::numeric_limits<std::uint32_t>::max());
    }

    // An aggregate whose window opened well before the view still counts in
    // the stats of the view.
    TEST_CASE("stats reach back one aggregation window") {
        dstd::String trace = "[\n";
        trace += agg_event_of(1, 100000, 10);
        trace += agg_event_of(2, 100000, 10);
        trace += end_event(100000 + 4 * INTERVAL, 1, 5);
        trace += end_event(100000 + 4 * INTERVAL, 2, 10);
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_stats_back");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/stats?begin=106000&end=107000&ts_normalize=0"
                     "&summary=1&group=pid");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        double total2 = -1;
        for (auto row : root.value()["names"].get_array())
            if (row["name"].get_string().value_unsafe() == "2")
                total2 = row["total"].get_double().value_unsafe();
        // A tenth of the 10 ms window of process 2; process 1 ended at 105000.
        CHECK(total2 == doctest::Approx(38 * 0.1));
    }

    // A plain event that opened between the aggregate reach and the encloser
    // reach still counts once.
    TEST_CASE("stats keep an encloser that opened inside the aggregate reach") {
        dstd::String trace = "[\n";
        trace += agg_event_of(2, 100000, 10);
        trace +=
            "{\"name\":\"long\",\"cat\":\"POSIX\",\"ts\":99000,"
            "\"dur\":8000,\"ph\":1,\"pid\":3,\"tid\":1}\n";
        for (int i = 0; i < 200; ++i)
            trace += "{\"name\":\"tick\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(100000 + i * 100) +
                     ",\"dur\":1,\"ph\":1,\"pid\":4,\"tid\":1}\n";
        trace += end_event(130000, 2, 10);
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_stats_encloser");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/stats?begin=106000&end=107000&ts_normalize=0"
                     "&summary=1&group=pid");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        double total3 = -1;
        for (auto row : root.value()["names"].get_array())
            if (row["name"].get_string().value_unsafe() == "3")
                total3 = row["total"].get_double().value_unsafe();
        CHECK(total3 == doctest::Approx(1000));
    }

    // Processes on two hosts can share a pid. A pid declared with two windows
    // takes the trace's window, not one of the two.
    TEST_CASE("a pid declared with two windows keeps none") {
        dstd::String trace = "[\n";
        trace += agg_event_of(1, 100000, 10);
        trace += agg_event_of(2, 100000, 10);
        trace += end_event(100000 + 4 * INTERVAL, 1, 5);
        trace += end_event(100000 + 4 * INTERVAL, 1, 10);
        trace += end_event(100000 + 4 * INTERVAL, 2, 10);
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_pid_clash");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router,
                 "/api/viz/density?begin=0&end=1000000&width=100"
                 "&ts_normalize=0");
        const VizSummary* summary = index->viz_summary();
        REQUIRE(summary != nullptr);
        CHECK(summary->agg_interval_by_pid.count(1) == 0);
        CHECK(summary->agg_interval_by_pid.count(2) == 1);
    }

    // More lanes than the block cap, all in one column: coarsening cannot
    // merge them, so the response stops coarsening and answers.
    TEST_CASE("density answers when lanes alone pass the block cap") {
        dstd::String trace = "[\n";
        for (int i = 0; i <= 120000; ++i)
            trace +=
                "{\"name\":\"e\",\"cat\":\"POSIX\",\"ts\":100000,"
                "\"dur\":1,\"ph\":1,\"pid\":1,\"tid\":" +
                dstd::to_string(i) + "}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_block_cap");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=100000&end=200000"
                     "&width=100&ts_normalize=0&summary=1");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        CHECK(root.value()["metadata"]["truncated"].get_bool().value_unsafe());
    }

    // Blocks before the view sit in negative columns. Columns -3 and -1 stay
    // apart after one merge round, so the loop must go on past it.
    TEST_CASE("density merges blocks that start before the view") {
        constexpr int LANES = 61000;
        dstd::String trace = "[\n";
        for (int i = 0; i < LANES; ++i)
            for (const char* ts : {"96500", "98500"})
                trace += "{\"name\":\"e\",\"cat\":\"POSIX\",\"ts\":" +
                         dstd::String(ts) +
                         ",\"dur\":5000,\"ph\":1,\"pid\":1,\"tid\":" +
                         dstd::to_string(i) + "}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_block_neg");
        auto index = build_index(trace, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body = get_body(
            router,
            "/api/viz/density?begin=100000&end=200000"
            "&width=100&ts_normalize=0&summary=1&limit=1&lookback=10000");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        std::size_t blocks = 0;
        double folded = 0;
        for (auto b : root.value()["density"].get_array()) {
            ++blocks;
            folded += b["count"].get_double().value_unsafe();
        }
        CHECK(blocks <= 120000);
        CHECK(folded == doctest::Approx(2 * LANES - 1));
    }

    // A file that ends before the view can hold an aggregate whose window
    // reaches into it.
    TEST_CASE("stats read a file that ends inside the aggregate reach") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_stats_files");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "a.pfw.gz", "[\n" + agg_event_of(2, 100000, 10) +
                                  end_event(101000, 2, 10) + "]\n");
        dstd::String later = "[\n";
        for (int i = 0; i < 200; ++i)
            later += "{\"name\":\"tick\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(106000 + i * 100) +
                     ",\"dur\":1,\"ph\":1,\"pid\":4,\"tid\":1}\n";
        later += "]\n";
        gzip_member_helpers::write_single_member(dir / "b.pfw.gz", later);
        auto index = index_over(dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/stats?begin=106000&end=107000&ts_normalize=0"
                     "&summary=1&group=pid");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        double total2 = -1;
        for (auto row : root.value()["names"].get_array())
            if (row["name"].get_string().value_unsafe() == "2")
                total2 = row["total"].get_double().value_unsafe();
        CHECK(total2 == doctest::Approx(38 * 0.1));
    }

    // Two files declare two windows for one pid, so the trace map keeps none.
    // A ?file= view of each file takes that file's own window.
    TEST_CASE("a file view takes the window its file declares") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_agg_file_win");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "a.pfw.gz", "[\n" + agg_event_of(1, 100000, 10) +
                                  end_event(120000, 1, 5) + "]\n");
        gzip_member_helpers::write_single_member(
            dir / "b.pfw.gz", "[\n" + agg_event_of(1, 100000, 10) +
                                  end_event(120000, 1, 10) + "]\n");
        auto index = index_over(dir);
        Router router;
        register_viz_api(router, *index);
        auto total1 = [&](dstd::StringView name) {
            dstd::String file;
            for (const auto& f : index->files())
                if (dstd::StringView(f.path.str()).ends_with(name))
                    file = f.path.str();
            REQUIRE(!file.empty());
            const dstd::String body =
                get_body(router,
                         "/api/viz/stats?begin=106000&end=107000&ts_normalize=0"
                         "&summary=1&group=pid&file=" +
                             file);
            simdjson::dom::parser parser;
            auto root = parser.parse(
                simdjson::padded_string(simdjson::padded_string(body)));
            double total = 0;
            for (auto row : root.value()["names"].get_array())
                if (row["name"].get_string().value_unsafe() == "1")
                    total = row["total"].get_double().value_unsafe();
            return total;
        };
        // The 5 ms window closes at 105000, before the view.
        CHECK(total1("/a.pfw.gz") == 0);
        CHECK(total1("/b.pfw.gz") == doctest::Approx(38 * 0.1));
    }

    // Two files declare two windows for one pid. The trace window is the
    // widest, whichever file a worker reads last.
    TEST_CASE("the trace window does not depend on the file order") {
        auto dir =
            dftu_utils_test::make_unique_test_path("viz_agg_clash_files");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        for (int f = 0; f < 8; ++f) {
            const int ms = f % 2 == 0 ? 10 : 5;
            gzip_member_helpers::write_single_member(
                dir / ("t" + dstd::to_string(f) + ".pfw.gz"),
                "[\n" + agg_event_of(1, 100000, 10) + end_event(120000, 1, ms) +
                    "]\n");
        }
        auto index = index_over(dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router,
                 "/api/viz/density?begin=0&end=1000000&width=100"
                 "&ts_normalize=0");
        const VizSummary* summary = index->viz_summary();
        REQUIRE(summary != nullptr);
        CHECK(summary->agg_interval_by_pid.count(1) == 0);
        CHECK(summary->agg_interval_us == 10000);
    }

    // The summary keeps the encloser threshold in the trace unit. On a
    // millisecond trace the scan must reach back that many milliseconds.
    TEST_CASE("stats on a millisecond trace keep an event open at the start") {
        dstd::String trace =
            "[\n"
            R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,"ph":4,"args":{"name":"time_metric","value":"MS"}})"
            "\n"
            R"({"name":"long","cat":"POSIX","ts":1000,"dur":600,"ph":1,"pid":3,"tid":1})"
            "\n";
        for (int i = 0; i <= 320; ++i)
            trace += "{\"name\":\"tick\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(i * 100) +
                     ",\"dur\":1,\"ph\":1,\"pid\":4,\"tid\":1}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_stats_ms");
        auto index = build_index(trace, dir);
        REQUIRE(index->time_metric() == TraceIndex::TimeMetric::Ms);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/stats?begin=1500000&end=1550000&ts_normalize=0"
                     "&summary=1&group=pid");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        double total3 = -1;
        for (auto row : root.value()["names"].get_array())
            if (row["name"].get_string().value_unsafe() == "3")
                total3 = row["total"].get_double().value_unsafe();
        // 50 ms of the event lie in the view, reported in us.
        CHECK(total3 == doctest::Approx(50000));
    }

    TEST_CASE(
        "density on a millisecond trace keeps an event open at the start") {
        dstd::String trace =
            "[\n"
            R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,"ph":4,"args":{"name":"time_metric","value":"MS"}})"
            "\n"
            R"({"name":"long","cat":"POSIX","ts":1000,"dur":600,"ph":1,"pid":3,"tid":1})"
            "\n";
        for (int i = 0; i <= 320; ++i)
            trace += "{\"name\":\"tick\",\"cat\":\"POSIX\",\"ts\":" +
                     dstd::to_string(i * 100) +
                     ",\"dur\":1,\"ph\":1,\"pid\":4,\"tid\":1}\n";
        trace += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_density_ms");
        auto index = build_index(trace, dir);
        REQUIRE(index->time_metric() == TraceIndex::TimeMetric::Ms);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router,
                     "/api/viz/density?begin=1500000&end=1550000&width=100"
                     "&ts_normalize=0&summary=1&lookback=600000");
        const auto names = plain_event_names(body);
        CHECK(std::count(names.begin(), names.end(), "long") == 1);
    }

    // Doubling the width of a huge finite span would pass the double range
    // and give the blocks a NaN start.
    TEST_CASE("density block starts stay finite on a huge span") {
        for (const char* unit : {"US", "MS"}) {
            CAPTURE(unit);
            dstd::String trace =
                "[\n"
                R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,"ph":4,"args":{"name":"time_metric","value":")" +
                dstd::String(unit) + "\"}}\n";
            for (int i = 0; i <= 120000; ++i)
                trace +=
                    "{\"name\":\"e\",\"cat\":\"POSIX\",\"ts\":100000,"
                    "\"dur\":1,\"ph\":1,\"pid\":1,\"tid\":" +
                    dstd::to_string(i) + "}\n";
            trace += "]\n";
            auto dir = dftu_utils_test::make_unique_test_path(
                "viz_block_huge_" + dstd::String(unit));
            auto index = build_index(trace, dir);
            Router router;
            register_viz_api(router, *index);
            const dstd::String body =
                get_body(router,
                         "/api/viz/density?begin=-1.5e308&end=200000000"
                         "&width=320&ts_normalize=0&summary=1");
            simdjson::dom::parser parser;
            auto root = parser.parse(
                simdjson::padded_string(simdjson::padded_string(body)));
            REQUIRE(!root.error());
            std::size_t blocks = 0;
            bool finite = true;
            for (auto b : root.value()["density"].get_array()) {
                ++blocks;
                auto ts = b["ts"].get_double();
                if (ts.error() || !std::isfinite(ts.value_unsafe()))
                    finite = false;
            }
            // One block per lane, so the block cap was passed.
            CHECK(blocks == 120001);
            CHECK(finite);
        }
    }
}
