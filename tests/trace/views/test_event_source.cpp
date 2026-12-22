// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <trace/views/fold_event_helpers.h>

#include <optional>

using namespace dftracer::utils;

// DomSource must reproduce a raw top-then-args simdjson extraction
// byte-for-byte (the same contract the old view_aggregate helpers gave), so the
// hot-path rewire is identical by construction.
using namespace dftracer::utils::trace::views::detail;
using namespace fold_event_helpers;

namespace {

simdjson::dom::element parse(simdjson::dom::parser& p, dstd::String& buf,
                             dstd::StringView json) {
    buf = padded(dstd::String(json));
    return p.parse(buf.data(), buf.size() - simdjson::SIMDJSON_PADDING, false)
        .value_unsafe();
}

// Independent references: a top-then-args string / number extraction straight
// over the simdjson element, mirroring the contract EventSource must satisfy.
dstd::String to_str_ref(simdjson::dom::element e) {
    dstd::StringView s;
    if (e.get_string().get(s) == simdjson::SUCCESS) return dstd::String(s);
    std::int64_t i;
    if (e.get_int64().get(i) == simdjson::SUCCESS) return dstd::to_string(i);
    std::uint64_t u;
    if (e.get_uint64().get(u) == simdjson::SUCCESS) return dstd::to_string(u);
    double d;
    if (e.get_double().get(d) == simdjson::SUCCESS) return dstd::to_string(d);
    bool b;
    if (e.get_bool().get(b) == simdjson::SUCCESS) return b ? "true" : "false";
    return {};
}

dstd::Optional<double> to_number_ref(simdjson::dom::element e) {
    switch (e.type()) {
        case simdjson::dom::element_type::DOUBLE:
            return e.get_double().value_unsafe();
        case simdjson::dom::element_type::INT64:
            return static_cast<double>(e.get_int64().value_unsafe());
        case simdjson::dom::element_type::UINT64:
            return static_cast<double>(e.get_uint64().value_unsafe());
        default:
            return dstd::nullopt;
    }
}

// `convert` of the member `key` of `root`, or of the one in its args, or
// `missing`.
template <class Convert, class T>
T top_or_args(simdjson::dom::element root, dstd::StringView key,
              Convert convert, T missing) {
    auto r = root[key];
    if (!r.error()) return convert(r.value_unsafe());
    auto args = root["args"];
    if (!args.error() && args.is_object()) {
        auto rr = args[key];
        if (!rr.error()) return convert(rr.value_unsafe());
    }
    return missing;
}

dstd::String top_or_args_str(simdjson::dom::element root,
                             dstd::StringView key) {
    return top_or_args(root, key, to_str_ref, dstd::String());
}

dstd::Optional<double> agg_field(simdjson::dom::element root,
                                 dstd::StringView field) {
    return top_or_args(root, field, to_number_ref,
                       dstd::Optional<double>(dstd::nullopt));
}

}  // namespace

template <class A, class B>
void check_same_field(const A& a, const B& b, dstd::StringView field) {
    CAPTURE(field);
    CHECK(a.value(field) == b.value(field));
    auto an = a.number(field);
    auto bn = b.number(field);
    CHECK(an.has_value() == bn.has_value());
    if (an) CHECK(*an == doctest::Approx(*bn));
}

TEST_SUITE("EventSource") {
    TEST_CASE("DomSource.value matches top_or_args_str across field shapes") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","cat":"POSIX","pid":42,"tid":7,"ts":100,"dur":9,"args":{"fhash":"fh1","ret":4096,"level":"warn"}})");
        DomSource src(root);

        // top-level string, top-level int, args string, args int, missing.
        for (const char* field : {"name", "cat", "pid", "tid", "ts", "dur",
                                  "fhash", "ret", "level", "absent"}) {
            CAPTURE(field);
            CHECK(dstd::String(src.value(field)) ==
                  top_or_args_str(root, field));
        }
    }

    TEST_CASE("DomSource.number matches a raw top-then-args agg_field") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","pid":1,"ts":10,"dur":3,"args":{"ret":8192,"offset":512}})");
        DomSource src(root);

        // Non-derived fields: agg_field is a plain top-then-args number.
        for (const char* field : {"pid", "ts", "dur", "ret", "offset"}) {
            CAPTURE(field);
            auto got = src.number(field);
            auto want = agg_field(root, field);
            REQUIRE(got.has_value() == want.has_value());
            if (got) CHECK(*got == doctest::Approx(*want));
        }
        CHECK_FALSE(src.number("absent").has_value());
    }

    TEST_CASE("append_value writes the same bytes value returns") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf, R"({"ph":1,"name":"n","pid":123,"args":{"k":"v","m":9}})");
        DomSource src(root);
        for (const char* field : {"name", "pid", "k", "m", "absent"}) {
            dstd::String out = "pre|";
            src.append_value(out, field);
            CHECK(out == "pre|" + src.value(field));
        }
    }

    // The payoff: an event read through PodSource (owned, interned) must yield
    // the same bytes as through DomSource (live element), so AggFold over the
    // POD equals scan_fold over the element.
    TEST_CASE("PodSource reproduces DomSource on the same event") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","cat":"POSIX","pid":42,"tid":7,"ts":100,"dur":9,"args":{"fhash":"fh1","hhash":"hh2","ret":4096,"rate":1.5,"path":"/x"}})");

        dstd::StringIntern intern;
        FoldEvent ev = extract_fold_event(root, intern, /*needs_args=*/true);
        DomSource dom(root);
        PodSource pod(ev, intern);

        for (const char* field :
             {"name", "cat", "pid", "tid", "ts", "dur", "fhash", "hhash", "ret",
              "rate", "path", "absent"}) {
            check_same_field(pod, dom, field);
        }

        // Group dims read args-only (fhash/hhash/arg), which must also match.
        for (const char* key : {"fhash", "hhash", "ret", "path", "absent"}) {
            CAPTURE(key);
            dstd::String pd, dd;
            pod.append_arg(pd, key);
            dom.append_arg(dd, key);
            CHECK(pd == dd);
        }

        dstd::Map<dstd::String, double> dom_args, pod_args;
        dom.for_each_numeric_arg([&](dstd::StringView k, double v) {
            dom_args[dstd::String(k)] = v;
        });
        pod.for_each_numeric_arg([&](dstd::StringView k, double v) {
            pod_args[dstd::String(k)] = v;
        });
        CHECK(dom_args == pod_args);
        CHECK(pod.phase() == dom.phase());
    }

    // An arg key that itself contains dots ("cqe.raw_ns") is one flat member,
    // not a nested object. It must resolve by its stored name, written bare or
    // with the explicit "args." prefix, identically through both sources.
    TEST_CASE("flat dotted arg key resolves bare and args.-prefixed") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"rdma_send","pid":9,"args":{"cqe.raw_ns":2850744041253792,"ibv.qp":4712,"mlx5.op":"SEND"}})");

        dstd::StringIntern intern;
        FoldEvent ev = extract_fold_event(root, intern, /*needs_args=*/true);
        DomSource dom(root);
        PodSource pod(ev, intern);

        for (const char* field : {"cqe.raw_ns", "args.cqe.raw_ns", "ibv.qp",
                                  "args.ibv.qp", "mlx5.op", "args.mlx5.op"}) {
            check_same_field(dom, pod, field);
        }

        CHECK(dom.number("cqe.raw_ns").has_value());
        CHECK(dom.value("args.cqe.raw_ns") == "2850744041253792");
        CHECK(dom.value("mlx5.op") == "SEND");
    }

    TEST_CASE("for_each_numeric_arg visits every numeric arg once") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"n","args":{"ret":4096,"offset":512,"path":"/x","dur_d":1.5}})");
        DomSource src(root);

        dstd::Map<dstd::String, double> seen;
        src.for_each_numeric_arg(
            [&](dstd::StringView k, double v) { seen[dstd::String(k)] = v; });

        CHECK(seen.size() == 3);  // ret, offset, dur_d -- not the string path
        CHECK(seen["ret"] == doctest::Approx(4096));
        CHECK(seen["offset"] == doctest::Approx(512));
        CHECK(seen["dur_d"] == doctest::Approx(1.5));
    }

    TEST_CASE("DomSource reads a bracket name as a path or an escaped key") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"r","a[0]":5,"a":[7],"k\u0000":2,"k\\u0000":1})");
        DomSource dom(root);
        // a[0] is the list item, `a[0]` the key.
        CHECK(dom.value("a[0]") == "7");
        CHECK(dom.value("a\\[0\\]") == "5");
        // The escape names the NUL key; a doubled backslash the text.
        CHECK(dom.value("k\\u0000") == "2");
        CHECK(dom.value("k\\\\u0000") == "1");
    }
}
