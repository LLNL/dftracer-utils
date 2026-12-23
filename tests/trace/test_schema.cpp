// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/schema.h>
#include <doctest/doctest.h>
#include <simdjson.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;

using namespace dftracer::utils::trace;

namespace {

// Parse one NDJSON line into a DFTracerEvent via the DOM path.
DFTracerEvent parse_line(simdjson::dom::parser& p, dstd::StringView line) {
    dstd::String pad(line);
    pad.resize(line.size() + simdjson::SIMDJSON_PADDING);
    auto doc = p.parse(pad.data(), line.size(), false);
    DFTracerEvent ev;
    json::JsonValue jv(doc.value());
    DFTracerEvent::parse(jv, ev);
    return ev;
}

// Random args objects whose names repeat and hold dots, so that two paths
// reach one key.
struct ArgsGen {
    std::uint64_t state;
    std::uint64_t next(std::uint64_t n) {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        return (state >> 33) % n;
    }
    void value(dstd::String& out, int depth) {
        const std::uint64_t c = next(20);
        if (depth >= 3 || c < 5) {
            out += c == 0 ? dstd::String("null") : dstd::to_string(next(9) + 1);
        } else if (c < 17) {
            object(out, depth + 1);
        } else {
            out += '[';
            const std::uint64_t n = next(3);
            for (std::uint64_t i = 0; i < n; ++i) {
                if (i) out += ',';
                value(out, depth + 1);
            }
            out += ']';
        }
    }
    void object(dstd::String& out, int depth) {
        static const char* const KEYS[] = {"a",   "a", "a.b", "b",
                                           "b.c", "c", "q",   "0"};
        out += '{';
        const std::uint64_t n = 1 + next(4);
        for (std::uint64_t i = 0; i < n; ++i) {
            if (i) out += ',';
            out += '"';
            out += KEYS[next(8)];
            out += "\":";
            value(out, depth);
        }
        out += '}';
    }
};

// The value a column walk finds at `segs[i..]` below `node`: a shorter member
// name first, the first member of a name, an index into a list.
bool walk(simdjson::dom::element node, dstd::Span<const dstd::String> segs,
          std::size_t i, simdjson::dom::element& found) {
    if (i == segs.size()) {
        found = node;
        return true;
    }
    if (node.is_array()) {
        const dstd::String& s = segs[i];
        if (s.empty() || (s.size() > 1 && s[0] == '0')) return false;
        std::size_t index = 0;
        for (char ch : s) {
            if (ch < '0' || ch > '9') return false;
            index = index * 10 + static_cast<std::size_t>(ch - '0');
        }
        simdjson::dom::element el;
        if (node.at(index).get(el)) return false;
        return walk(el, segs, i + 1, found);
    }
    if (!node.is_object()) return false;
    dstd::String name;
    for (std::size_t j = i; j < segs.size(); ++j) {
        if (j > i) name += '.';
        name += segs[j];
        for (auto field : simdjson::dom::object(node)) {
            if (dstd::StringView(field.key) != dstd::StringView(name)) continue;
            if (walk(field.value, segs, j + 1, found)) return true;
            break;
        }
    }
    return false;
}

// Every dotted key a scalar or null of `node` has, repeats too.
void leaf_keys(simdjson::dom::element node, dstd::StringView key,
               dstd::Vector<dstd::String>& out) {
    if (node.is_object()) {
        for (auto field : simdjson::dom::object(node))
            leaf_keys(field.value,
                      key.empty()
                          ? dstd::String(field.key)
                          : dstd::String(key) + "." + dstd::String(field.key),
                      out);
    } else if (node.is_array()) {
        std::size_t i = 0;
        for (auto el : simdjson::dom::array(node))
            leaf_keys(el, dstd::String(key) + "." + dstd::to_string(i++), out);
    } else {
        out.emplace_back(key);
    }
}

dstd::Vector<dstd::String> split_key(dstd::StringView key) {
    dstd::Vector<dstd::String> segs;
    std::size_t start = 0;
    for (;;) {
        const std::size_t dot = key.find('.', start);
        segs.emplace_back(key.substr(start, dot == dstd::StringView::npos
                                                ? dstd::StringView::npos
                                                : dot - start));
        if (dot == dstd::StringView::npos) return segs;
        start = dot + 1;
    }
}

template <class Fn, class Row, std::size_t N>
void check_each(Fn fn, const Row (&rows)[N]) {
    for (const auto& [key, expected] : rows) {
        CAPTURE(key);
        CHECK(fn(key) == expected);
    }
}

// Check that each flat key of the args object `args`, read by both parsers,
// holds the value a column walk reaches.
void check_column_walks(dstd::StringView args) {
    dstd::String line = R"({"ph":"X","args":)";
    line += args;
    line += '}';
    CAPTURE(line);
    simdjson::dom::parser ref_parser;
    simdjson::dom::element ref_root;
    REQUIRE_FALSE(ref_parser.parse(args.data(), args.size()).get(ref_root));
    dstd::Vector<dstd::String> keys;
    leaf_keys(ref_root, "", keys);
    simdjson::dom::parser p;
    const DFTracerEvent dom = parse_line(p, line);
    json::JsonParser parser;
    REQUIRE(parser.parse(line));
    DFTracerEvent od;
    DFTracerEvent::parse_ondemand(parser, od);
    const DFTracerEvent* const events[] = {&dom, &od};
    for (const DFTracerEvent* ev : events) {
        ev->args.for_each_member(
            [&](dstd::StringView k, ArgsValueProxy) { keys.emplace_back(k); });
        for (const dstd::String& key : keys) {
            CAPTURE(key);
            simdjson::dom::element want;
            const bool scalar = walk(ref_root, split_key(key), 0, want) &&
                                !want.is_object() && !want.is_array();
            const ArgsValueProxy got = ev->args[key];
            const bool held = ev->args.raw().find(key) != ev->args.raw().end();
            CHECK(held == scalar);
            if (!scalar || !held) continue;
            if (want.is_null())
                CHECK(got.is_null());
            else
                CHECK(got.get<std::uint64_t>() == want.get_uint64().value());
        }
    }
}

}  // namespace

TEST_SUITE("schema") {
    TEST_CASE("phase codec maps integers and legacy letters both ways") {
        const dstd::Pair<int, RecordPhase> from_int[] = {
            {1, RecordPhase::Complete},   {2, RecordPhase::Counter},
            {3, RecordPhase::Aggregated}, {4, RecordPhase::Metadata},
            {0, RecordPhase::Unknown},    {99, RecordPhase::Unknown}};
        check_each(phase_from_int, from_int);

        const dstd::Pair<const char*, RecordPhase> from_letter[] = {
            {"X", RecordPhase::Complete},   {"C", RecordPhase::Counter},
            {"A", RecordPhase::Aggregated}, {"M", RecordPhase::Metadata},
            {"Z", RecordPhase::Unknown},    {"", RecordPhase::Unknown}};
        check_each(phase_from_letter, from_letter);

        CHECK(phase_to_int(RecordPhase::Aggregated) == 3);
        CHECK(phase_to_letter(RecordPhase::Complete) == 'X');
        CHECK(phase_to_letter(RecordPhase::Unknown) == '\0');
    }

    TEST_CASE("event type codec: integers, cat inference, unknown fallback") {
        const dstd::Pair<int, EventType> from_int[] = {
            {1, EventType::Dftracer},
            {3, EventType::LibcIo},
            {10, EventType::Mpi},
            {0, EventType::Unknown},
            {42, EventType::Unknown}};
        check_each(event_type_from_int, from_int);

        const dstd::Pair<const char*, EventType> from_cat[] = {
            {"POSIX", EventType::LibcIo},
            {"STDIO", EventType::LibcIo},
            {"sys", EventType::Psutil},
            {"MPI", EventType::Mpi},
            {"whatever", EventType::Unknown}};
        check_each(event_type_from_cat, from_cat);

        CHECK(event_type_to_int(EventType::Psutil) == 7);
    }
}

TEST_SUITE("event-format") {
    TEST_CASE("new-format complete event: integer ph + type") {
        simdjson::dom::parser p;
        auto ev = parse_line(
            p,
            R"({"name":"read","cat":"POSIX","type":3,"pid":1,"tid":2,"ts":10,"dur":5,"ph":1,"args":{"hhash":"h"}})");
        CHECK(ev.is_complete());
        CHECK_FALSE(ev.is_metadata());
        CHECK_FALSE(ev.is_counter());
        CHECK(ev.phase == RecordPhase::Complete);
        CHECK(ev.type == EventType::LibcIo);
        CHECK(ev.dur == 5);
        CHECK(ev.has_dur);
    }

    TEST_CASE("counter (ph:2) and aggregated (ph:3) are distinct") {
        simdjson::dom::parser p;
        auto c = parse_line(
            p,
            R"({"name":"cpu","cat":"sys","type":7,"ph":2,"ts":1,"args":{"user_pct":40}})");
        CHECK(c.is_counter());
        CHECK_FALSE(c.is_aggregated());
        CHECK(c.is_system());

        auto a = parse_line(
            p,
            R"({"name":"openat","cat":"POSIX","type":3,"ph":3,"ts":1,"args":{"dftu_cnt":2,"dur_min":379,"dur_max":444,"dur_sum":1232}})");
        CHECK(a.is_aggregated());
        CHECK_FALSE(a.is_counter());
        CHECK(a.args["dftu_cnt"].get<std::uint64_t>() == 2);
        CHECK(a.args["dur_sum"].get<std::uint64_t>() == 1232);
    }

    TEST_CASE("legacy string-ph traces still parse (backward compatible)") {
        simdjson::dom::parser p;
        auto x = parse_line(
            p,
            R"({"name":"read","cat":"POSIX","ph":"X","pid":1,"tid":1,"ts":1,"dur":2,"args":{}})");
        CHECK(x.is_complete());
        CHECK(x.type == EventType::Unknown);  // legacy: no type column

        auto c = parse_line(
            p, R"({"name":"cpu","cat":"sys","ph":"C","ts":1,"args":{}})");
        CHECK(c.is_counter());

        auto m = parse_line(
            p, R"({"name":"FH","ph":"M","args":{"hhash":"h","value":"v"}})");
        CHECK(m.is_metadata());
    }

    TEST_CASE("nested args flatten to dotted keys at arbitrary depth") {
        simdjson::dom::parser p;
        auto ev = parse_line(
            p,
            R"({"name":"end","cat":"dftracer","type":1,"ph":1,"ts":1,"args":{"num_events":9,"used":{"MPI":1,"LIBC_IO":1},"app":{"model":"resnet50","batch":32},"tags":[{"model":{"size":42}}]}})");
        CHECK(ev.args["num_events"].get<std::uint64_t>() == 9);
        CHECK(ev.args["used.MPI"].get<std::uint64_t>() == 1);
        CHECK(ev.args["used.LIBC_IO"].get<std::uint64_t>() == 1);
        CHECK(ev.args["app.model"].get<dstd::StringView>() == "resnet50");
        CHECK(ev.args["app.batch"].get<std::uint64_t>() == 32);
        // Array index then object descent: unbounded depth.
        CHECK(ev.args["tags.0.model.size"].get<std::uint64_t>() == 42);
    }

    TEST_CASE("the first member of a repeated name is its value") {
        // Twenty objects, so the repeats of c1 and c17 come after the names
        // a reader keeps at hand.
        dstd::String args = R"({"o":{"x":1},"o":{"y":2},"o":3)";
        for (int i = 0; i < 20; ++i) {
            const dstd::String n = dstd::to_string(i);
            args +=
                ",\"k" + n + "\":" + n + ",\"c" + n + "\":{\"v\":" + n + "}";
        }
        args +=
            R"(,"k1":{"z":1},"k17":{"z":1},"c1":{"z":1},"c17":[1],"c19":4})";
        const dstd::String line =
            R"({"name":"first","name":"last","pid":1,"pid":2,"ph":"X","ts":1,"dur":5,"dur":9,"args":)" +
            args + R"(,"args":{"k1":"other"}})";
        const auto check = [](const DFTracerEvent& ev) {
            CHECK(ev.name == "first");
            CHECK(ev.pid == 1);
            CHECK(ev.dur == 5);
            CHECK(ev.args["o.x"].get<std::uint64_t>() == 1);
            CHECK_FALSE(ev.args["o.y"].exists());
            CHECK(ev.args["k1"].get<std::uint64_t>() == 1);
            CHECK(ev.args["k17"].get<std::uint64_t>() == 17);
            CHECK_FALSE(ev.args["k1.z"].exists());
            CHECK_FALSE(ev.args["k17.z"].exists());
            CHECK(ev.args["k19"].get<std::uint64_t>() == 19);
            CHECK_FALSE(ev.args["o"].exists());
            CHECK(ev.args["c17.v"].get<std::uint64_t>() == 17);
            CHECK_FALSE(ev.args["c1.z"].exists());
            CHECK_FALSE(ev.args["c17.0"].exists());
            CHECK_FALSE(ev.args["c19"].exists());
        };
        SUBCASE("dom") {
            simdjson::dom::parser p;
            check(parse_line(p, line));
        }
        SUBCASE("on demand") {
            json::JsonParser parser;
            REQUIRE(parser.parse(line));
            DFTracerEvent ev;
            DFTracerEvent::parse_ondemand(parser, ev);
            check(ev);
        }
    }

    TEST_CASE("the first member wins at every depth, a null too") {
        // Ten objects at each level, so the names of both levels spill past
        // the ones a reader keeps at hand.
        dstd::String outer;
        dstd::String inner;
        for (int i = 0; i < 10; ++i) {
            const dstd::String n = dstd::to_string(i);
            outer += ",\"c" + n + "\":{\"v\":" + n + "}";
            inner += ",\"d" + n + "\":{\"v\":" + n + "}";
        }
        const dstd::String line =
            R"({"ph":"X","args":{"a":null,"a":5,"n":null,"n":{"b":1},)"
            R"("x":{"a":{"b":1},"a":5},"y":{"a":5,"a":{"b":1}},)"
            R"("z":{"a":null,"a":5},"w":{"a":[1],"a":{"b":2}},)"
            R"("v":{"y":{"a":1},"y":{"b":2}},"l":[{"a":1,"a":2}])" +
            outer + R"(,"deep":{"e":0)" + inner +
            R"(,"d9":5,"d1":{"q":1}},"c9":{"q":1},"c1":[1]}})";
        const auto check = [](const DFTracerEvent& ev) {
            CHECK_FALSE(ev.args["a"].exists());
            CHECK_FALSE(ev.args["n.b"].exists());
            CHECK(ev.args["x.a.b"].get<std::uint64_t>() == 1);
            CHECK_FALSE(ev.args["x.a"].exists());
            CHECK(ev.args["y.a"].get<std::uint64_t>() == 5);
            CHECK_FALSE(ev.args["y.a.b"].exists());
            CHECK_FALSE(ev.args["z.a"].exists());
            CHECK(ev.args["w.a.0"].get<std::uint64_t>() == 1);
            CHECK_FALSE(ev.args["w.a.b"].exists());
            CHECK(ev.args["v.y.a"].get<std::uint64_t>() == 1);
            CHECK_FALSE(ev.args["v.y.b"].exists());
            CHECK(ev.args["l.0.a"].get<std::uint64_t>() == 1);
            CHECK(ev.args["deep.d9.v"].get<std::uint64_t>() == 9);
            CHECK_FALSE(ev.args["deep.d9"].exists());
            CHECK_FALSE(ev.args["deep.d1.q"].exists());
            CHECK(ev.args["c9.v"].get<std::uint64_t>() == 9);
            CHECK_FALSE(ev.args["c9.q"].exists());
            CHECK_FALSE(ev.args["c1.0"].exists());
        };
        SUBCASE("dom") {
            simdjson::dom::parser p;
            check(parse_line(p, line));
        }
        SUBCASE("on demand") {
            json::JsonParser parser;
            REQUIRE(parser.parse(line));
            DFTracerEvent ev;
            DFTracerEvent::parse_ondemand(parser, ev);
            check(ev);
        }
    }

    TEST_CASE(
        "a flat key two paths reach holds the value of the shorter names") {
        // The args the scan gives for each: a path walk tries the shorter
        // member name first, so of two values at one key the one whose first
        // differing member has the shorter name wins, a container too.
        const dstd::Pair<const char*, const char*> cases[] = {
            {R"({"q":0,"a":{"b":1},"a.b":{"c":2}})", "a.b.c=2 a.b=1 q=0"},
            {R"({"a.b":5,"a":{"b":1}})", "a.b=1"},
            {R"({"a":{"b":{"c":1}},"a.b":5})", "a.b.c=1"},
            {R"({"a.b":5,"a":{"b":{"c":1}}})", "a.b.c=1"},
            {R"({"a":{"b":{}},"a.b":5})", ""},
            {R"({"a":{"b.c":5},"a.b":{"c":{"d":1}}})", "a.b.c.d=1 a.b.c=5"},
            {R"({"a.b":{"c":2},"a":{"b":{"c":3}}})", "a.b.c=3"},
            {R"({"a":[5],"a.0":7})", "a.0=5"},
            {R"({"a.0":7,"a":[5]})", "a.0=5"},
            {R"({"a.b":null,"a":{"b":1}})", "a.b=1"},
            {R"({"a.b":{},"a":{"b":1}})", "a.b=1"},
            {R"({"a":{"b":1},"b":0,"a.b":{"c":2},"a.b":3})",
             "a.b.c=2 a.b=1 b=0"},
        };
        const auto render = [](const DFTracerEvent& ev) {
            dstd::Vector<dstd::String> kv;
            ev.args.for_each_member([&](dstd::StringView k, ArgsValueProxy v) {
                dstd::String s(k);
                s += '=';
                if (v.is_null())
                    s += "null";
                else if (v.is_uint())
                    s += dstd::to_string(v.get<std::uint64_t>());
                else
                    s += "?";
                kv.push_back(s);
            });
            std::sort(kv.begin(), kv.end());
            dstd::String out;
            for (const auto& s : kv) out += (out.empty() ? "" : " ") + s;
            return out;
        };
        for (const auto& [args, want] : cases) {
            const dstd::String line =
                dstd::String(R"({"ph":"X","args":)") + args + "}";
            CAPTURE(line);
            simdjson::dom::parser p;
            CHECK(render(parse_line(p, line)) == want);
            json::JsonParser parser;
            REQUIRE(parser.parse(line));
            DFTracerEvent ev;
            DFTracerEvent::parse_ondemand(parser, ev);
            CHECK(render(ev) == want);
        }
    }

    TEST_CASE("each flat key holds the value a column walk reaches") {
        ArgsGen gen{7};
        for (int round = 0; round < 3000; ++round) {
            dstd::String args;
            gen.object(args, 0);
            check_column_walks(args);
        }
    }

    TEST_CASE("a clash after many or long dotted names splits their keys") {
        // More dotted names than the local notes hold, then keys longer
        // than their text, each before the clash of "a" and "a.b".
        dstd::String many = "{";
        for (int i = 0; i < 12; ++i) {
            const dstd::String n = dstd::to_string(i);
            many += "\"d" + n + ".x\":{\"y.z\":" + n + "},";
        }
        many += R"("a.b":{"c":1},"a":{"b":{"c":2}}})";
        check_column_walks(many);
        const dstd::String part(120, 'k');
        const dstd::String key = part + "." + part + "." + part;
        check_column_walks(dstd::String("{\"") + key + R"(":{"q.r":3},")" +
                           key + R"(.q":{"r":4},"a.b":5,"a":{"b":6}})");
    }

    TEST_CASE("the members after a deep clash keep the column walk") {
        check_column_walks(
            R"({"x":{"a":{"b":1},"a.b":{"c":2},"z":[1,{"a.b":3,"a":{"b":4}}],)"
            R"("a.b.c":8},"y":[5,{"q":6}],"x.a":{"b":9},"w":7})");
        check_column_walks(
            R"({"l":[{"m":1,"m.n":2},{"m":{"n":3},"m.n":4}],"l.1.m":{"n":5}})");
        check_column_walks(
            R"({"x":{"q.r":1,"a":{"b":1},"a.b":{"c":2},"q":{"r":9}}})");
        check_column_walks(
            R"({"q.r":1,"xxxx":[{"a":{"b":1},"a.b":{"c":2}}],"q":{"r":9}})");
        check_column_walks(
            R"({"q.r":1,"xxxx":{"a":{"b":1},"a.b":{"c":2}},"q":{"r":9}})");
    }

    TEST_CASE("a first args member that is no object leaves no args") {
        // The first member wins, so the object after it gives no args, the
        // same as a record whose only args is that value.
        for (const char* first : {"5", "[5]", "\"s\"", "null"}) {
            const dstd::String line = dstd::String(R"({"ph":"X","args":)") +
                                      first + R"(,"args":{"x":2}})";
            CAPTURE(line);
            simdjson::dom::parser p;
            const DFTracerEvent dom = parse_line(p, line);
            CHECK_FALSE(dom.args.exists());
            CHECK_FALSE(dom.args["x"].exists());
            json::JsonParser parser;
            REQUIRE(parser.parse(line));
            DFTracerEvent ev;
            DFTracerEvent::parse_ondemand(parser, ev);
            CHECK_FALSE(ev.args.exists());
            CHECK_FALSE(ev.args["x"].exists());
        }
    }
}

TEST_SUITE("json-path") {
    TEST_CASE("JsonValue::at resolves deep object and array-index paths") {
        simdjson::dom::parser p;
        dstd::String s =
            R"({"args":{"used":{"MPI":1},"tags":[{"model":{"size":42}},{"model":{"size":7}}]}})";
        dstd::String pad = s;
        pad.resize(s.size() + simdjson::SIMDJSON_PADDING);
        auto doc = p.parse(pad.data(), s.size(), false);
        json::JsonValue jv(doc.value());

        CHECK(jv.at("args.used.MPI").get<std::uint64_t>() == 1);
        CHECK(jv.at("args.tags.0.model.size").get<std::uint64_t>() == 42);
        CHECK(jv.at("args.tags.1.model.size").get<std::uint64_t>() == 7);
        CHECK_FALSE(jv.at("args.tags.9.model").exists());  // out of range
        CHECK_FALSE(jv.at("args.nope").exists());
    }
}
