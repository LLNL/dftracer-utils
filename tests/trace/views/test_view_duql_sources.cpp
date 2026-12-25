// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/macros.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

dstd::Path write_records(TestEnvironment& env, dstd::StringView name,
                         dstd::Vector<dstd::String> lines) {
    const dstd::Path plain = env.dir() / (dstd::String(name) + ".ndjson");
    {
        dftu_utils_test::FileOut o(plain);
        for (const auto& l : lines) o << l << "\n";
    }
    const dstd::Path gz = test_view_common::gzip_pfw(plain.str());
    dftu_utils_test::ok(dftu_utils_test::ok(trace::index::Indexer::open(
                                                {dstd::String(gz.str())}))
                            .build());
    return gz;
}

using test_view_common::flat_frame;

using test_view_common::column_texts;

dstd::String meta(dstd::StringView name, dstd::StringView value,
                  dstd::StringView key) {
    return R"({"ph":4,"name":")" + dstd::String(name) +
           R"(","pid":1,"tid":1,"args":{"name":")" + dstd::String(key) +
           R"(","value":")" + dstd::String(value) + R"("}})";
}

dstd::String event(int ts, dstd::StringView args, int dur = 10) {
    return R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)" +
           dstd::to_string(ts) + R"(,"dur":)" + dstd::to_string(dur) +
           R"(,"args":{)" + dstd::String(args) + "}}";
}

dstd::Vector<dstd::String> dftracer_lines() {
    return {meta("FH", "h1", "/data/a"),
            meta("HH", "n1", "node1"),
            meta("SH", "s1", "laghos"),
            meta("PR", "3", "rank"),
            event(10, R"("fhash":"h1","hhash":"n1","exec_hash":"s1")", 1),
            event(20, R"("fhash":"h2","hhash":"n1")", 2),
            meta("FH", "h2", "/data/b"),
            event(30, R"("fhash":"h1","hhash":"n1")", 3)};
}

// The message of the error the View, plan or result `fn` returns kept.
template <typename Fn>
dstd::String error_of(Fn&& fn) {
    const auto status = test_view_common::status_of(fn());
    if (status.has_value()) return {};
    return dstd::String(status.error().message());
}

void check_source(const View& v, dstd::StringView source,
                  dstd::Vector<dstd::String> names,
                  dstd::StringView column_name,
                  dstd::Vector<dstd::String> values) {
    const dataframe::DataFrame f =
        flat_frame(v.duql(dstd::String("from ") + dstd::String(source)));
    CHECK(dstd::to_strings(f.names) == names);
    if (!column_name.empty()) CHECK(column_texts(f, column_name) == values);
}

}  // namespace

TEST_SUITE("View duql sources") {
    TEST_CASE("dftracer row sets") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dataframe::DataFrame files =
            flat_frame(v.duql("from files | sort fhash"));
        CHECK(dstd::to_strings(files.names) ==
              dstd::Vector<dstd::String>{"fhash", "path"});
        CHECK(column_texts(files, "path") ==
              dstd::Vector<dstd::String>{"/data/a", "/data/b"});
        check_source(v, "hosts", {"hhash", "name"}, "name", {"node1"});
        check_source(v, "strings", {"shash", "value"}, "", {});
        check_source(v, "ranks", {"pid", "rank"}, "rank", {"3"});
        // Metadata rows keep their args, which the index does not list.
        const dataframe::DataFrame pr =
            flat_frame(v.duql("from all | where name == \"PR\" | take 1"));
        CHECK(column_texts(pr, "args.value") ==
              dstd::Vector<dstd::String>{"3"});
    }

    TEST_CASE("files that share a missing index read a schema tree") {
        TestEnvironment env(10);
        dstd::Vector<dstd::Path> gzs;
        for (const char* n : {"a", "b"}) {
            const dstd::Path plain = env.dir() / (dstd::String(n) + ".pfw");
            dftu_utils_test::FileOut(plain) << event(10, R"("x":1)") << "\n";
            gzs.push_back(dftu_utils_test::with_suffix(plain, ".gz"));
            dftu_utils_test::compress_file_to_gzip(plain, gzs.back());
        }
        const dstd::Path idx = env.dir() / "none" / ".dftindex";
        const View v = View::from_files({{gzs[0], idx}, {gzs[1], idx}});
        CHECK_NOTHROW((void)v.schema_tree());
    }

    TEST_CASE("an indexed row set reads no chunk") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dstd::String plan =
            dftu_utils_test::ok(v.explain_duql("from files"));
        CHECK(plan.find("from files (rows stored in the index)") !=
              dstd::String::npos);
        CHECK(plan.find("scan") == dstd::String::npos);
        CHECK(flat_frame(v.duql("from files")).num_rows() == 2);
    }

    TEST_CASE("arrows into source row sets") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dataframe::DataFrame f = flat_frame(
            v.duql(R"(where fhash -> files.path == "/data/a" | select ts)"));
        CHECK(column_texts(f, "ts") == dstd::Vector<dstd::String>{"10", "30"});
        CHECK(dftu_utils_test::ok(
                  v.explain_duql(R"(where fhash -> files.path == "/data/a")"))
                  .find("fhash in (keys of files) (pushed)") !=
              dstd::String::npos);
        const dataframe::DataFrame d =
            flat_frame(v.duql("where ph != 4 | derive p = fhash -> files.path,"
                              " h = hhash -> hosts.name,"
                              " c = exec_hash -> strings(shash).value"
                              " | select ts, p, h, c"));
        CHECK(column_texts(d, "p") ==
              dstd::Vector<dstd::String>{"/data/a", "/data/b", "/data/a"});
        CHECK(column_texts(d, "h") ==
              dstd::Vector<dstd::String>{"node1", "node1", "node1"});
        CHECK(column_texts(d, "c") ==
              dstd::Vector<dstd::String>{"laghos", "null", "null"});
        // A row set column typed only by its data (an args value) keeps it.
        CHECK(
            column_texts(flat_frame(v.duql("where ph != 4 | derive r = pid -> "
                                           "ranks.rank | select r")),
                         "r") == dstd::Vector<dstd::String>{"3", "3", "3"});
        CHECK(column_texts(
                  flat_frame(v.duql("from ranks | derive x = rank | select x")),
                  "x") == dstd::Vector<dstd::String>{"3"});
    }

    TEST_CASE("pushdown on and off give the same rows") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        for (const char* q :
             {R"(fhash -> files.path == "/data/a")",
              R"(fhash -> files.path like "/data/%" and dur > 1)",
              R"(hhash -> hosts.name == "node1")",
              R"(exec_hash -> strings(shash).value == "laghos")",
              R"(fhash -> files.path != name)"}) {
            CAPTURE(q);
            const dstd::String on = dstd::String("where ") + q + " | select ts";
            const dstd::String off =
                dstd::String("where (") + q + ") or ts < 0 | select ts";
            CHECK(dftu_utils_test::ok(v.explain_duql(off)).find("keys of") ==
                  dstd::String::npos);
            CHECK(column_texts(flat_frame(v.duql(on)), "ts") ==
                  column_texts(flat_frame(v.duql(off)), "ts"));
        }
        CHECK(column_texts(
                  flat_frame(v.duql(
                      R"(where fhash -> files.path == "/data/a" | select ts)")),
                  "ts") == dstd::Vector<dstd::String>{"10", "30"});
    }

    TEST_CASE("a macro in a filter pushes down") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dstd::String q =
            "def slow(t) = dur > t; where slow(1) | select ts";
        CHECK(column_texts(flat_frame(v.duql(q)), "ts") ==
              dstd::Vector<dstd::String>{"20", "30"});
        CHECK(dftu_utils_test::ok(v.explain_duql(q))
                  .find("scan filter: dur > 1 (pushed)") != dstd::String::npos);
    }

    TEST_CASE("macros from a file") {
        TestEnvironment env(10);
        const dstd::Path path = env.dir() / "ms.duql";
        {
            dftu_utils_test::FileOut o(path);
            o << "def ms(x) = x / 1000;\ndef long_io(t) = ms(dur) > t;\n";
        }
        REQUIRE(dftracer::utils::duql::load_macros(path).has_value());
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        CHECK(column_texts(
                  flat_frame(v.duql("where long_io(0.0015) | select ts")),
                  "ts") == dstd::Vector<dstd::String>{"20", "30"});
        CHECK(column_texts(flat_frame(v.duql("def ms(x) = x; where ms(dur) > 2"
                                             " | select ts")),
                           "ts") == dstd::Vector<dstd::String>{"30"});
    }

    TEST_CASE("a macro file that is missing gives an error") {
        TestEnvironment env(10);
        const auto loaded = dftracer::utils::duql::load_macros(
            (env.dir() / "missing.duql").str());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().is_code(dftracer::utils::common::ErrorCode::Io));
    }

    TEST_CASE("pipeline macros run as stages") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dstd::String rate =
            "def io_rate(d) = where cat == \"POSIX\" | bucket d | agg { b = "
            "sum(dur) }; ";
        const dstd::String hand =
            "where cat == \"POSIX\" | bucket 10us | agg { b = sum(dur) } | "
            "sort b";
        const dataframe::DataFrame want = flat_frame(v.duql(hand));
        REQUIRE(want.num_rows() == 3);
        const dataframe::DataFrame stage =
            flat_frame(v.duql(rate + "where ts > 0 | io_rate(10us) | sort b"));
        CHECK(stage.names == want.names);
        CHECK(column_texts(stage, "b") == column_texts(want, "b"));
        CHECK(column_texts(stage, "bucket") == column_texts(want, "bucket"));

        const dstd::String leading = rate + "io_rate(10us) | sort b";
        CHECK(column_texts(flat_frame(v.duql(leading)), "b") ==
              column_texts(want, "b"));
        const dstd::String pushed = "scan filter: cat == \"POSIX\" (pushed)";
        REQUIRE(dftu_utils_test::ok(v.explain_duql(hand)).find(pushed) !=
                dstd::String::npos);
        CHECK(dftu_utils_test::ok(v.explain_duql(leading)).find(pushed) !=
              dstd::String::npos);

        CHECK(column_texts(
                  flat_frame(v.duql("def slow(t) = dur > t; slow(1) | select "
                                    "ts")),
                  "ts") ==
              column_texts(flat_frame(v.duql("where dur > 1 | select ts")),
                           "ts"));
        CHECK(error_of([&] {
                  return v.duql(rate + "where io_rate(1ms)");
              }).find("is a pipeline; call it as a stage") !=
              dstd::String::npos);
        CHECK(error_of([&] {
                  return v.duql(
                      "def slow(t) = dur > t; where ts > 0 | "
                      "slow(1)");
              }).find("write 'where slow(...)'") != dstd::String::npos);
    }

    TEST_CASE("pipeline macros from a source and a file") {
        dftu_utils_test::ok_ref(trace::index::register_schema(R"(
id: weblog2
fields:
  status: {type: int}
  request_time: {type: float, role: duration, unit: s}
source: |
  def worst(n) = sort -status | where status > n
)",
                                                              "test"));
        TestEnvironment env(10);
        const View w =
            view_of(write_records(env, "w2",
                                  {R"({"status":200,"request_time":0.5})",
                                   R"({"status":503,"request_time":2.5})",
                                   R"({"status":404,"request_time":1.5})"}))
                .record_schema("weblog2");
        CHECK(column_texts(
                  flat_frame(w.duql("where status > 0 | worst(300) | select "
                                    "status")),
                  "status") == dstd::Vector<dstd::String>{"503", "404"});

        const dstd::Path path = env.dir() / "pm.duql";
        {
            dftu_utils_test::FileOut o(path);
            o << "def posix_rate(d) = where cat == \"POSIX\" | bucket d | agg "
                 "{ b = sum(dur) };\n";
        }
        REQUIRE(dftracer::utils::duql::load_macros(path.str()).has_value());
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        const dataframe::DataFrame want = flat_frame(v.duql(
            "where cat == \"POSIX\" | bucket 10us | agg { b = sum(dur) } | "
            "sort b"));
        CHECK(column_texts(flat_frame(v.duql(
                               "where ts > 0 | posix_rate(10us) | sort b")),
                           "b") == column_texts(want, "b"));
        CHECK(column_texts(
                  flat_frame(v.duql("def posix_rate(d) = where dur > 1 | "
                                    "take 1; where ts > 0 | posix_rate(10us)"
                                    " | select ts")),
                  "ts") == dstd::Vector<dstd::String>{"20"});
    }

    TEST_CASE("a user schema's source") {
        dftu_utils_test::ok_ref(trace::index::register_schema(R"(
id: weblog
fields:
  status: {type: int}
  request_time: {type: float, role: duration, unit: s}
source: |
  slow = where request_time > 1;
  def failed = status >= 500
)",
                                                              "test"));
        TestEnvironment env(10);
        const View v =
            view_of(write_records(env, "w",
                                  {R"({"status":200,"request_time":0.5})",
                                   R"({"status":503,"request_time":2.5})",
                                   R"({"status":200,"request_time":1.5})"}));
        CHECK(column_texts(flat_frame(v.duql("from slow | select status")),
                           "status") ==
              dstd::Vector<dstd::String>{"503", "200"});
        CHECK(column_texts(flat_frame(v.duql("where failed() | select status")),
                           "status") == dstd::Vector<dstd::String>{"503"});
    }

    TEST_CASE("sources that do not compile reject registration") {
        CHECK(error_of([] {
                  return trace::index::register_schema(
                      "id: bad1\nsource: \"slow = where x >\"", "test");
              }).find("bad1") != dstd::String::npos);
        CHECK(error_of([] {
                  return trace::index::register_schema(
                      "id: bad2\nsource: \"data = where x > 1 | take 1\"",
                      "test");
              }).find("'data' must be one 'where'") != dstd::String::npos);
        CHECK(error_of([] {
                  return trace::index::register_schema(
                      "id: bad3\nsource: \"all = where x\"", "test");
              }).find("'all' is every record") != dstd::String::npos);
    }

    TEST_CASE("only a source with args_fallback reads bare names under args") {
        CHECK(dftu_utils_test::ok_ref(trace::index::get_schema("dftracer"))
                  .args_fallback);
        CHECK_FALSE(dftu_utils_test::ok_ref(trace::index::get_schema("generic"))
                        .args_fallback);
        TestEnvironment env(10);
        const View d = view_of(write_records(env, "t", dftracer_lines()));
        CHECK(column_texts(
                  flat_frame(d.duql(R"(where fhash == "h2" | select ts)")),
                  "ts") == dstd::Vector<dstd::String>{"20"});
        const View g = view_of(write_records(env, "g",
                                             {R"({"k":1,"args":{"y":2}})",
                                              R"({"k":2,"args":{"y":3}})"}))
                           .record_schema("generic");
        CHECK(flat_frame(g.duql("where y == 2 | select k")).num_rows() == 0);
        CHECK(column_texts(flat_frame(g.duql("where args.y == 2 | select k")),
                           "k") == dstd::Vector<dstd::String>{"1"});
        CHECK(flat_frame(g.duql("where k > 0 | derive z = y | where z == 2"))
                  .num_rows() == 0);
        // A scan that two exports share reads the names as each one alone.
        const auto lines_of = [](const View& bare, const View& path) {
            test_view_common::StringSink a;
            test_view_common::StringSink b;
            (void)test_view_common::run(dataframe::collect_all(
                bare.sink_json(a, LAZY), path.sink_json(b, LAZY)));
            return dstd::Pair{a.lines().size(), b.lines().size()};
        };
        CHECK(lines_of(g.duql("where y == 2"), g.duql("where args.y == 2")) ==
              dstd::Pair<std::size_t, std::size_t>{0, 1});
        const View chosen = g.record_schema("dftracer");
        CHECK(lines_of(chosen.duql("where y == 2"),
                       chosen.duql("where args.y == 2")) ==
              dstd::Pair<std::size_t, std::size_t>{1, 1});
        CHECK(lines_of(g.duql("where y == 2"), chosen.duql("where y == 2")) ==
              dstd::Pair<std::size_t, std::size_t>{0, 1});
        // A predicate that the caller gives to the session itself reads both.
        const duql::Query own =
            dftu_utils_test::ok(duql::Query::from_string("y == 2"));
        test_view_common::StringSink exported;
        Deferred<std::size_t> folded;
        (void)test_view_common::run(
            g.branch([&](ViewSession& session) {
                 (void)session.export_json(own, exported);
                 folded = session.fold<std::size_t>(
                     own,
                     [](std::size_t& n, json::Value&, dstd::StringView) {
                         ++n;
                     },
                     [](std::size_t&& x, std::size_t&& y) { return x + y; });
                 return dstd::Function<void(const ExportStats&)>(
                     [](const ExportStats&) {});
             }).collect());
        CHECK(exported.lines().size() == 1);
        CHECK(folded.get() == 1);
        const View a = view_of(write_records(
            env, "a", {event(10, R"("y":2)"), event(20, R"("y":3)")}));
        CHECK(lines_of(a.duql("where y == 2"), a.duql("where args.y == 3")) ==
              dstd::Pair<std::size_t, std::size_t>{1, 1});
        CHECK(column_texts(flat_frame(a.duql("where y == 2 | select ts")),
                           "ts") == dstd::Vector<dstd::String>{"10"});
        CHECK(column_texts(
                  flat_frame(a.duql("where ts > 0 | derive z = y | where z == 3"
                                    " | select ts")),
                  "ts") == dstd::Vector<dstd::String>{"20"});
    }

    TEST_CASE("a let cannot take a row set's name") {
        TestEnvironment env(10);
        const View v = view_of(write_records(env, "t", dftracer_lines()));
        CHECK(error_of([&] {
                  return v.duql("let files = where x > 1; from files");
              }).find("names a row set of the source") != dstd::String::npos);
        CHECK(error_of([&] {
                  return v.duql("from nothing");
              }).find("not a let or a row set of the source") !=
              dstd::String::npos);
    }
}
