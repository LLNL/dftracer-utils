// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/parser.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/batch_build_helpers.h>

using namespace dftracer::utils;

namespace {

constexpr int FILES = 8;
constexpr int EVENTS = 4000;
constexpr double MAX_PER_EVENT = 8.0;
constexpr double MAX_PER_FILE = 2051.0;

dstd::Path write_trace(dstd::PathView dir, int n, int events = EVENTS) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < events; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":{},\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "file_number_{}_{}\",\"size\":{},\"hhash\":\"a1b2c3d4e5f60718\","
            "\"level\":{}}}\n">(out, i, 1 + i % 4, 1000 + i * 10, n, i % 37,
                                i % 4096, i % 3);
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dir /
            (dstd::String("t") + dstd::String(dstd::to_string(n)) + ".pfw.gz"),
        out);
}

struct PoolCount {
    trace::index::build::IndexBuildBatchResult result;
    decltype(memory::detail::debug_allocation_count()) pool;
};

// Builds `files` on four workers and counts the pool allocations of the build.
PoolCount build_counting_pool(dstd::Span<const dstd::Path> files,
                              dstd::PathView index_dir, dstd::StringView name) {
    Runtime rt(4);
    PoolCount out;
    const auto pool_before = memory::detail::debug_allocation_count();
    out.result =
        batch_build_helpers::build_batch_in(rt, files, index_dir, 4, name);
    out.pool = memory::detail::debug_allocation_count() - pool_before;
    REQUIRE(out.pool > 0);
    // An open store commits on a timer, and each tick allocates on another
    // thread, which the counts of the later cases would see.
    REQUIRE(store::Store::close_all().has_value());
    rt.shutdown();
    return out;
}

constexpr int CAPTURE_READS = 1000;

// Reads a record with the nested arg `<key>.x` CAPTURE_READS times, with that
// path as a capture when `has_capture`, on demand or from a DOM tree; returns
// the allocations. The args are not decoded, so only the capture reads the arg.
std::uint64_t read_capturing(bool is_ondemand, dstd::StringView key,
                             bool has_capture) {
    const dstd::String line = dstd::fmt<
        "{\"id\":1,\"name\":\"r\",\"cat\":\"c\",\"pid\":1,\"tid\":1,"
        "\"ph\":\"X\",\"ts\":1,\"dur\":1,\"args\":{\"{}\":{\"x\":7}}}">(key);
    dstd::Vector<dstd::String> captures;
    if (has_capture) {
        captures.push_back("args.");
        common::append_column_key(captures[0], dstd::String(key) + ".x");
    }
    dstd::StringIntern intern;
    dstd::InternCache cache(intern);
    trace::views::detail::FoldEvent ev;
    json::RecordParser parser;
    const simdjson::padded_string padded(line.data(), line.size());
    simdjson::dom::element root;
    REQUIRE_FALSE(parser.parse(padded).get(root));
    json::Document doc;
    const auto read = [&] {
        if (is_ondemand) {
            auto value = doc.parse(line);
            REQUIRE(value);
            trace::views::detail::extract_fold_event_into(
                ev, *value, intern, false, &cache, &captures);
        } else {
            trace::views::detail::extract_fold_event_into(ev, root, intern,
                                                          false, &captures);
        }
        REQUIRE(ev.arg_captures.size() == captures.size());
    };
    read();
    const auto before = memory::detail::debug_allocation_count();
    for (int i = 0; i < CAPTURE_READS; ++i) read();
    return memory::detail::debug_allocation_count() - before;
}

// The least of three runs of `count`: other threads may allocate while one
// runs, which only adds to it.
template <class Fn>
std::uint64_t least_of_three(Fn count) {
    std::uint64_t least = count();
    for (int i = 0; i < 2; ++i) {
        const std::uint64_t n = count();
        if (n < least) least = n;
    }
    return least;
}

// A record with about 40 KiB of escaped member names, filtered on demand
// CAPTURE_READS times on `path`, which it lacks; returns the allocations.
std::uint64_t filter_escaped(dstd::StringView path) {
    dstd::String line = "{";
    for (int i = 0; i < 1000; ++i)
        dstd::fmt_append<"\"k\\t{}_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\":{},">(
            line, i, i);
    line += "\"z\":1}";
    const auto query = duql::Query::from_string(dstd::fmt<"`{}` == 1">(path));
    REQUIRE(query.has_value());
    json::Document doc;
    const auto read = [&] {
        auto value = doc.parse(line);
        REQUIRE(value);
        CHECK_FALSE(query->matches(*value));
    };
    read();
    const auto before = memory::detail::debug_allocation_count();
    for (int i = 0; i < CAPTURE_READS; ++i) read();
    return memory::detail::debug_allocation_count() - before;
}

// A dftracer record with `args`, decoded CAPTURE_READS times by both trace
// readers with its args and schema leaves; returns the allocations.
std::uint64_t decode_args(dstd::StringView args) {
    const dstd::String line = dstd::fmt<
        "{\"id\":1,\"name\":\"r\",\"cat\":\"c\",\"pid\":1,\"tid\":1,"
        "\"ph\":\"X\",\"ts\":1,\"dur\":1,\"args\":{}}">(args);
    dstd::StringIntern intern;
    dstd::InternCache cache(intern);
    trace::views::detail::DecodeHints hints;
    trace::views::detail::FoldEvent ev;
    json::RecordParser parser;
    const simdjson::padded_string padded(line.data(), line.size());
    simdjson::dom::element root;
    REQUIRE_FALSE(parser.parse(padded).get(root));
    json::Document doc;
    const auto read = [&] {
        auto value = doc.parse(line);
        REQUIRE(value);
        trace::views::detail::extract_fold_event_into(
            ev, *value, intern, true, &cache, nullptr, true, &hints);
        trace::views::detail::extract_fold_event_into(ev, root, intern, true,
                                                      nullptr, true, &hints);
    };
    read();
    const auto before = memory::detail::debug_allocation_count();
    for (int i = 0; i < CAPTURE_READS; ++i) read();
    return memory::detail::debug_allocation_count() - before;
}

// A dftracer record with `args`, parsed CAPTURE_READS times into one event
// by the DOM and the on-demand event readers; returns the allocations.
std::uint64_t parse_event_args(dstd::StringView args) {
    const dstd::String line = dstd::fmt<
        "{\"id\":1,\"name\":\"r\",\"cat\":\"c\",\"pid\":1,\"tid\":1,"
        "\"ph\":\"X\",\"ts\":1,\"dur\":1,\"args\":{}}">(args);
    simdjson::dom::parser dom;
    const simdjson::padded_string padded(line.data(), line.size());
    simdjson::dom::element root;
    REQUIRE_FALSE(dom.parse(padded).get(root));
    const json::JsonValue value(root);
    json::JsonParser ondemand;
    trace::DFTracerEvent ev;
    const auto read = [&] {
        ev.args.clear();
        REQUIRE(trace::DFTracerEvent::parse(value, ev));
        ev.args.clear();
        REQUIRE(ondemand.parse(line));
        REQUIRE(trace::DFTracerEvent::parse_ondemand(ondemand, ev));
    };
    read();
    const auto before = memory::detail::debug_allocation_count();
    for (int i = 0; i < CAPTURE_READS; ++i) read();
    return memory::detail::debug_allocation_count() - before;
}

// An escaped record with a member for each start of the path `a.a...a` of
// `keys` keys longer than one key, filtered CAPTURE_READS times on that path;
// returns the allocations. Each member waits its turn behind the shorter.
std::uint64_t filter_waiting(int keys) {
    dstd::String path = "a";
    dstd::String line = "{\"k\\t\":0";
    for (int i = 1; i < keys; ++i) {
        path += ".a";
        if (i + 1 < keys) dstd::fmt_append<",\"{}\":1">(line, path);
    }
    line += "}";
    const auto query = duql::Query::from_string(dstd::fmt<"{} == 1">(path));
    REQUIRE(query.has_value());
    json::Document doc;
    const auto read = [&] {
        auto value = doc.parse(line);
        REQUIRE(value);
        CHECK_FALSE(query->matches(*value));
    };
    read();
    const auto before = memory::detail::debug_allocation_count();
    for (int i = 0; i < CAPTURE_READS; ++i) read();
    return memory::detail::debug_allocation_count() - before;
}

}  // namespace

TEST_SUITE("IndexParseAllocations") {
    TEST_CASE("the index parse makes few global allocations per event") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i));

        const auto [result, pool] =
            build_counting_pool(files, env.dir() / "idx", "parse-allocations");

        REQUIRE(result.indexed == FILES);
        const double per_event = static_cast<double>(pool) / (FILES * EVENTS);
        MESSAGE("global allocations per event: " << per_event);
        CHECK(per_event < MAX_PER_EVENT);
    }

    TEST_CASE(
        "a fresh build of many small files makes few allocations "
        "per file") {
        // Small files make the per-file work count. A fresh file id has
        // nothing to clear, so it must allocate nothing for clears.
        constexpr int SMALL_FILES = 64;
        constexpr int SMALL_EVENTS = 500;
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < SMALL_FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i, SMALL_EVENTS));

        const auto [result, pool] = build_counting_pool(
            files, env.dir() / "idx", "parse-allocations-small");

        REQUIRE(result.indexed == SMALL_FILES);
        const double per_file = static_cast<double>(pool) / SMALL_FILES;
        MESSAGE("global allocations per file: " << per_file);
        CHECK(per_file < MAX_PER_FILE);
    }

    TEST_CASE("a long escaped capture name allocates nothing per record") {
        // The allocator counts in its debug mode alone.
        REQUIRE(memory::detail::debug_allocation_count() > 0);
        // Both keys are longer than a small string; only the bracket one
        // needs a decoded capture name.
        for (const bool is_ondemand : {false, true}) {
            CAPTURE(is_ondemand);
            for (const dstd::StringView key : {"a_key_name_longer_than_sso_",
                                               "a_key_name_longer_than_sso]"}) {
                CAPTURE(key);
                const auto none = least_of_three(
                    [&] { return read_capturing(is_ondemand, key, false); });
                const auto captured = least_of_three(
                    [&] { return read_capturing(is_ondemand, key, true); });
                MESSAGE("allocations: no capture " << none << ", capture "
                                                   << captured);
                CHECK(captured <= none + 4);
            }
        }
    }

    TEST_CASE("a dotted filter path decodes each escaped name once a record") {
        const auto one = least_of_three([] { return filter_escaped("q"); });
        const auto three =
            least_of_three([] { return filter_escaped("q.r.s"); });
        MESSAGE("allocations: one key " << one << ", three keys " << three);
        CHECK(three <= one + 4);
    }

    TEST_CASE("a record with dotted arg names allocates nothing per record") {
        // The second record repeats its keys, so the guard skips the
        // tracking; the third clashes on io.size, so it tracks each record.
        const auto plain = least_of_three([] {
            return decode_args(
                R"({"io_size":1,"io_off":2,"o":{"a_b":1,"c":2}})");
        });
        const auto dotted = least_of_three([] {
            return decode_args(
                R"({"io.size":1,"io.off":2,"o":{"a.b":1,"c":2}})");
        });
        const auto clash = least_of_three([] {
            return decode_args(
                R"({"io.size":1,"io.off":2,"o":{"a.b":1},"io":{"size":3}})");
        });
        MESSAGE("allocations: plain " << plain << ", dotted " << dotted
                                      << ", clash " << clash);
        CHECK(dotted <= plain + 4);
        CHECK(clash <= plain + 4);
    }

    TEST_CASE("a clash of dotted arg names copies no decoded value") {
        // The values read before the clash wait; a long string among them
        // moves there and back, so the clash costs no allocation.
        const dstd::String label =
            R"({"label":")" + dstd::String(200, 'x') + "\",";
        const auto plain = least_of_three([&] {
            return parse_event_args(label + R"("a_b":1,"a":{"b":2}})");
        });
        const auto clash = least_of_three([&] {
            return parse_event_args(label + R"("a.b":1,"a":{"b":2}})");
        });
        MESSAGE("allocations: plain " << plain << ", clash " << clash);
        CHECK(clash <= plain + 4);
    }

    TEST_CASE("more than 32 waiting members allocate nothing per record") {
        const auto few = least_of_three([] { return filter_waiting(2); });
        const auto many = least_of_three([] { return filter_waiting(40); });
        MESSAGE("allocations: few " << few << ", many " << many);
        CHECK(many <= few + 4);
    }
}
