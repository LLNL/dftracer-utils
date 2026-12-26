// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <generator_ok.h>
#include <memory/fresh_process.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <thread>

using namespace dftracer::utils;
using trace_index_helpers::count_rows;

namespace {

// The message of the error `fn` returns.
template <typename Fn>
dstd::String error_of(Fn&& fn) {
    const auto result = fn();
    if (result.has_value()) return "no error";
    return dstd::String(result.error().message());
}

bool mentions(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::String::npos;
}

// nginx-style JSON logs over small gzip members: `upstream` is constant for
// runs of 300 records, so chunks hold disjoint upstreams.
dstd::Path write_nginx(dstd::PathView dir, int records) {
    dstd::String out;
    for (int i = 0; i < records; ++i)
        dstd::fmt_append<
            "{\"remote_addr\":\"10.0.0.{}\",\"status\":{},\"request_time\":{}."
            "25,\"upstream\":\"u{}\",\"path\":\"/p{}\"}\n">(
            out, i % 7, (i % 11 == 0 ? 404 : 200), i % 13, i / 300, i % 5);
    return trace_index_helpers::write_multimember_gz(dir, "access.ndjson", out,
                                                     8 * 1024);
}

}  // namespace

TEST_SUITE("SchemaRegistry") {
    TEST_CASE("a YAML spec declares typed fields and derives the rest") {
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            "id: yaml_a\n"
            "# Fields.\n"
            "fields:\n"
            "  status: {type: int}\n"
            "  request_time: {type: float, role: duration, unit: s}\n"
            "  ts_ms: {type: int, role: time, unit: ms, optional: true}\n"
            "  host: {type: string, path: meta.host, optional: true}\n"
            "  upstream: {type: string, always_index: true}\n"
            "index: {path_budget: 8}\n",
            "yaml_a.yaml"));
        CHECK(s.id == "yaml_a");
        CHECK(s.decoder == trace::index::Decoder::Path);
        CHECK(s.require ==
              dstd::Vector<dstd::String>{"status", "request_time", "upstream"});
        CHECK(s.roles.time == "ts_ms");
        CHECK(s.roles.time_unit == trace::index::TimeUnit::Ms);
        CHECK(s.roles.duration == "request_time");
        CHECK(s.roles.duration_unit == trace::index::TimeUnit::S);
        CHECK(s.always_index ==
              dstd::Vector<dstd::String>{"request_time", "ts_ms", "upstream"});
        REQUIRE(s.field_at("meta.host") != nullptr);
        CHECK(s.field_at("meta.host")->name == "host");
        CHECK(s.path_budget == 8);
        CHECK(&dftu_utils_test::ok_ref(trace::index::get_schema("yaml_a")) ==
              &s);
        CHECK(s.params_hash() !=
              dftu_utils_test::ok_ref(trace::index::get_schema("generic"))
                  .params_hash());
    }

    TEST_CASE(
        "index.never_index is derived, hashed and refused where it "
        "conflicts") {
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            "id: yaml_never\n"
            "fields:\n"
            "  zz_nv_status: {type: int}\n"
            "index: {never_index: [zz_nv_z, zz_nv_blob, zz_nv_z]}\n",
            "yaml_never.yaml"));
        CHECK(s.never_index ==
              dstd::Vector<dstd::String>{"zz_nv_blob", "zz_nv_z"});
        CHECK(dftu_utils_test::ok(trace::index::schemas_json())
                  .find("\"never_index\":[\"zz_nv_blob\"") !=
              dstd::String::npos);
        auto cfg = trace::index::build::ChunkIndexerConfig{};
        cfg.extra_dimensions = {"zz_nv_blob", "zz_nv_status"};
        CHECK(trace::index::build::for_schema(cfg, s).extra_dimensions ==
              dstd::Vector<dstd::String>{"zz_nv_status"});

        trace::index::RecordSchema fewer = s;
        fewer.never_index.pop_back();
        CHECK(fewer.params_hash() != s.params_hash());

        const auto& child = *dftu_utils_test::ok(trace::index::register_schema(
            "id: yaml_never_child\nextends: yaml_never\n"
            "index: {never_index: [zz_nv_a]}\n",
            "yaml_never_child.yaml"));
        CHECK(child.never_index ==
              dstd::Vector<dstd::String>{"zz_nv_a", "zz_nv_blob", "zz_nv_z"});

        CHECK(mentions(error_of([] {
                           return trace::index::register_schema(
                               "id: never_role\nfields: {x: {type: int, role: "
                               "entity}}\nindex: {never_index: [x]}\n",
                               "never_role.yaml");
                       }),
                       "entity role"));
        CHECK(mentions(
            error_of([] {
                return trace::index::register_schema(
                    "id: never_always\nfields: {x: {type: string, "
                    "always_index: true}}\nindex: {never_index: [x]}\n",
                    "never_always.yaml");
            }),
            "always_index"));
        CHECK(mentions(error_of([] {
                           return trace::index::register_schema(
                               "id: never_dft\nextends: dftracer\n"
                               "index: {never_index: [args.x]}\n",
                               "never_dft.yaml");
                       }),
                       "decodes records by path"));
        CHECK(mentions(error_of([] {
                           return trace::index::register_schema(
                               "id: never_text\nindex: {never_index: abc}\n",
                               "never_text.yaml");
                       }),
                       "list of paths"));
        CHECK(
            mentions(error_of([] {
                         return trace::index::register_schema(
                             "id: never_empty\nindex: {never_index: [\"\"]}\n",
                             "never_empty.yaml");
                     }),
                     "list of paths"));
        CHECK(mentions(error_of([] {
                           return trace::index::register_schema(
                               "id: never_rowset\nfields: {y: {type: int}}\n"
                               "index: {never_index: [x]}\n"
                               "source: |\n  xs = where y > 0 | select x\n",
                               "never_rowset.yaml");
                       }),
                       "never_index"));
    }

    TEST_CASE("the genesis built-in never indexes its sketches") {
        const auto& g =
            *dftu_utils_test::ok(trace::index::get_schema("genesis"));
        CHECK(g.never_index ==
              dstd::Vector<dstd::String>{"dur.sketch", "v.sketch"});
    }

    TEST_CASE("index.stats_share and index.path_budget override the build") {
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            "id: yaml_share\nfields: {zz_probe_a: {type: int}}\n"
            "index: {stats_share: 0.2, path_budget: 50}\n",
            "yaml_share.yaml"));
        REQUIRE(s.stats_share);
        CHECK(*s.stats_share == doctest::Approx(0.2));
        CHECK(s.path_budget == 50);
        const auto cfg = trace::index::build::for_schema(
            trace::index::build::ChunkIndexerConfig{}, s);
        CHECK(cfg.stats_share == doctest::Approx(0.2));
        CHECK(cfg.path_budget == 50);
        CHECK(dftu_utils_test::ok(trace::index::schemas_json())
                  .find("\"stats_share\":0.2") != dstd::String::npos);

        const auto& unset = *dftu_utils_test::ok(trace::index::register_schema(
            "id: yaml_share_unset\nfields: {zz_probe_b: {type: int}}\n",
            "yaml_share_unset.yaml"));
        CHECK_FALSE(unset.stats_share);
        CHECK(trace::index::build::for_schema(
                  trace::index::build::ChunkIndexerConfig{}, unset)
                  .stats_share ==
              doctest::Approx(
                  trace::index::build::ChunkIndexerConfig{}.stats_share));
        CHECK(s.params_hash() != unset.params_hash());

        trace::index::RecordSchema other = s;
        other.stats_share = 0.3;
        CHECK(other.params_hash() != s.params_hash());
    }

    TEST_CASE("a built-in's hash changes only when it sets an override") {
        const auto& dft =
            *dftu_utils_test::ok(trace::index::get_schema("dftracer"));
        REQUIRE(dft.builtin);
        CHECK_FALSE(dft.stats_share);
        CHECK_FALSE(dft.path_budget);
        trace::index::RecordSchema with_share = dft;
        with_share.stats_share = 0.1;
        trace::index::RecordSchema with_budget = dft;
        with_budget.path_budget = 10;
        CHECK(with_share.params_hash() != dft.params_hash());
        CHECK(with_budget.params_hash() != dft.params_hash());
        CHECK(with_share.params_hash() != with_budget.params_hash());
        with_share.stats_share.reset();
        CHECK(with_share.params_hash() == dft.params_hash());
    }

    TEST_CASE("a JSON spec and a SchemaSpec reach the same schema") {
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            R"({"id":"json_a","fields":{"status":{"type":"int"},)"
            R"("upstream":{"type":"string","always_index":true}}})",
            "json_a.json"));
        trace::index::SchemaSpec spec;
        spec.id = "json_a";
        trace::index::FieldSpec upstream;
        upstream.name = "upstream";
        upstream.always_index = true;
        trace::index::FieldSpec status;
        status.name = "status";
        status.type = trace::index::FieldType::Int;
        // Field order does not change the definition.
        spec.fields = {upstream, status};
        CHECK(&dftu_utils_test::ok_ref(
                  trace::index::register_schema(spec, "code")) == &s);
        CHECK_FALSE(s.path_budget);
    }

    TEST_CASE("extending dftracer keeps its decoder, roles and source") {
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            "id: ext_dft\nextends: dftracer\n"
            "fields: {step: {type: int, path: args.step}}\n"
            "source: |\n"
            "  hosts = where name == \"HH\" | select hhash = args.value, "
            "fqdn = args.fqdn;\n"
            "  steps = where step > 0\n",
            "ext_dft.yaml"));
        const auto& dft =
            *dftu_utils_test::ok(trace::index::get_schema("dftracer"));
        CHECK(s.decoder == trace::index::Decoder::Dftracer);
        CHECK(s.require ==
              dstd::Vector<dstd::String>{"ph", "name", "ts", "args.step"});
        CHECK(s.roles.time == dft.roles.time);
        CHECK(s.roles.phase == "ph");
        CHECK(s.always_index.empty());
        // The child's hosts replaces the parent's in place; files stays.
        CHECK(mentions(s.source, "hosts = where name == \"HH\""));
        CHECK(mentions(s.source, "fqdn = args.fqdn"));
        CHECK(mentions(s.source, "files = "));
        CHECK(s.source.find("files = ") < s.source.find("hosts = "));
        CHECK(mentions(s.source, "steps = where step > 0"));
        CHECK(s.params_hash() != dft.params_hash());
    }

    TEST_CASE("a child field of the same name replaces the parent's") {
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: base_a\nfields: {lat_a: {type: float}, op_a: {type: "
            "string}}\n",
            "base.yaml"));
        const auto& s = *dftu_utils_test::ok(trace::index::register_schema(
            "id: child_a\nextends: base_a\n"
            "fields: {lat_a: {type: float, optional: true}}\n",
            "child.yaml"));
        CHECK(s.require == dstd::Vector<dstd::String>{"op_a"});
        CHECK(s.fields.size() == 2);
    }

    TEST_CASE("malformed specs name the source and the key") {
        auto reject = [](dstd::StringView text, dstd::StringView part) {
            const auto what = error_of([&] {
                return trace::index::register_schema(text, "bad.yaml");
            });
            CAPTURE(text);
            CAPTURE(what);
            CHECK(mentions(what, "bad.yaml"));
            CHECK(mentions(what, part));
        };
        reject("id: bad_a\nfileds: {x: {type: int}}\n", "fileds");
        reject("id: bad_a\ndetect: {require: [x]}\n", "detect");
        reject("id: bad_a\nroles: {time: t}\n", "roles");
        reject("id: bad_a\nindex: {pin: [x]}\n", "index.pin");
        reject("fields: {x: {type: int}}\n", "missing id");
        reject("id: bad_b\nfields: {x: {path: y}}\n", "fields.x.type");
        reject("id: bad_b\nfields: {x: {type: long}}\n", "fields.x.type");
        reject("id: bad_b\nfields: {x: {type: int, colour: red}}\n",
               "fields.x.colour");
        reject("id: bad_b\nfields: {x: {type: int, unit: ms}}\n",
               "fields.x.unit");
        reject("id: bad_b\nfields: {x: {type: string, role: duration}}\n",
               "fields.x");
        reject("id: bad_b\nfields: {x: {type: string, role: time, unit: ms}}\n",
               "ISO-8601");
        reject("id: bad_b\nfields: {x: {type: int, role: clock}}\n",
               "fields.x.role");
        reject("id: bad_b\nfields: {x: {type: int, optional: maybe}}\n",
               "fields.x.optional");
        reject(
            "id: bad_b\nfields: {a: {type: int, role: time},\n"
            "  b: {type: int, role: time}}\n",
            "time role");
        reject("id: bad_b\nfields: {a: {type: int}, b: {type: int, path: a}}\n",
               "share the path a");
        reject("id: bad_c\nextends: nope\n", "unknown extends nope");
        reject("id: bad_d\nextends: bad_d\n", "extends itself");
        reject("id: bad_e\nindex: {path_budget: many}\n", "index.path_budget");
        reject("id: bad_e\nindex: {stats_share: 0}\n", "index.stats_share");
        reject("id: bad_e\nindex: {stats_share: 1.5}\n", "index.stats_share");
        reject("id: bad_e\nindex: {stats_share: lots}\n", "index.stats_share");
        reject("id: bad_g\ndictionaries:\n  - {name: d, rows: R, key: k}\n",
               "unknown key dictionaries");
        reject("id: bad_h\nsource: \"a = where x >\"\n", "bad_h");
        reject("id: [unclosed\n", "bad.yaml");
        reject("id: generic\n", "cannot be redefined");
        CHECK(dftu_utils_test::ok(trace::index::find_schema("bad_a")) ==
              nullptr);
        CHECK(dftu_utils_test::ok(trace::index::find_schema("bad_b")) ==
              nullptr);
    }

    TEST_CASE("one id has one definition") {
        const auto& first = *dftu_utils_test::ok(trace::index::register_schema(
            "id: twice\nfields: {a: {type: int}}\n", "one.yaml"));
        CHECK(&dftu_utils_test::ok_ref(trace::index::register_schema(
                  "id: twice\nfields: {a: {type: int}}\n", "again.yaml")) ==
              &first);
        const auto what = error_of([] {
            return trace::index::register_schema(
                "id: twice\nfields: {a: {type: float}}\n", "two.yaml");
        });
        CHECK(mentions(what, "one.yaml"));
        CHECK(mentions(what, "two.yaml"));
    }

    TEST_CASE("an unknown id lists the registered ones and where they load") {
        const auto what =
            error_of([] { return trace::index::get_schema("no_such"); });
        CHECK(mentions(what, "no_such"));
        CHECK(mentions(what, "dftracer"));
        CHECK(mentions(what, "DFTRACER_UTILS_SCHEMA_PATH"));
        CHECK(mentions(what, "<index_dir>/schemas/"));
    }

    TEST_CASE("the built-ins are declared with fields") {
        const auto& dft =
            *dftu_utils_test::ok(trace::index::get_schema("dftracer"));
        CHECK(dft.builtin);
        CHECK(dft.require == dstd::Vector<dstd::String>{"ph", "name", "ts"});
        CHECK(dft.roles.time == "ts");
        CHECK(dft.roles.duration == "dur");
        CHECK(dft.roles.entity == "pid");
        CHECK(dft.roles.phase == "ph");
        CHECK(dft.always_index.empty());
        const auto& generic =
            *dftu_utils_test::ok(trace::index::get_schema("generic"));
        CHECK(generic.fields.empty());
        CHECK(generic.require.empty());
    }

    TEST_CASE(
        "the genesis built-in is path-decoded with a stored runs row set") {
        const auto& g =
            *dftu_utils_test::ok(trace::index::get_schema("genesis"));
        CHECK(g.builtin);
        CHECK(g.decoder == trace::index::Decoder::Path);
        CHECK(g.require == dstd::Vector<dstd::String>{"gtype", "run"});
        CHECK(g.roles.time == "ts");
        CHECK(mentions(g.source, "data = where gtype != \"run\""));
        CHECK(mentions(g.source, "runs = where gtype == \"run\""));
        CHECK_FALSE(mentions(g.source, "files = "));

        dstd::Vector<dstd::StringView> lines = {
            R"({"gtype":"run","run":"ab","app":"laghos","nodes":1})"};
        for (int i = 0; i < 12; ++i)
            lines.push_back(
                R"({"gtype":"func","run":"ab","path":"main;f","ts":1,"count":2})");
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(lines)).id ==
              "genesis");
        const dstd::Vector<dstd::StringView> counters = {
            R"({"gtype":"counter","run":"ab","path":"main","metric":"m"})"};
        CHECK(
            dftu_utils_test::ok_ref(trace::index::detect_schema(counters)).id ==
            "genesis");
        const dstd::Vector<dstd::StringView> dft = {
            R"({"id":1,"name":"read","cat":"POSIX","ph":1,"ts":1})"};
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(dft)).id ==
              "dftracer");
        const dstd::Vector<dstd::StringView> other = {
            R"({"kind":"x","id":"a"})"};
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(other)).id ==
              "generic");
        const dstd::Vector<dstd::StringView> user = {
            R"({"type":"run","run":1})", R"({"type":"run","run":2})"};
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(user)).id ==
              "generic");
    }

    TEST_CASE("a directory of specs loads once") {
        dftu_utils_test::TestEnvironment env(1);
        const auto dir = env.dir() / "specs";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        dstd::fs::write_file(dstd::PathView(dir / "a.yaml"), "id: dir_a\n")
            .discard();
        dstd::fs::write_file(dstd::PathView(dir / "b.json"),
                             R"({"id":"dir_b","extends":"dir_a"})")
            .discard();
        dstd::fs::write_file(dstd::PathView(dir / "notes.txt"), "not a spec")
            .discard();
        dftu_utils_test::ok(trace::index::load_schemas(dir.str()));
        REQUIRE(dftu_utils_test::ok(trace::index::find_schema("dir_b")) !=
                nullptr);
        dftu_utils_test::ok(trace::index::load_schemas(dir.str()));

        const auto bad = env.dir() / "broken";
        REQUIRE(dstd::fs::create_directories(bad).has_value());
        dstd::fs::write_file(dstd::PathView(bad / "c.yaml"),
                             "id: dir_c\nbogus: 1\n")
            .discard();
        const auto what =
            error_of([&] { return trace::index::load_schemas(bad.str()); });
        CHECK(mentions(what, "c.yaml"));
        CHECK(mentions(what, "bogus"));
    }

    TEST_CASE("a schema file that is slow to read holds up no other load") {
        dftu_utils_test::TestEnvironment env(1);
        const auto slow = env.dir() / "slow.yaml";
        const auto fast = env.dir() / "fast.yaml";
        REQUIRE(::mkfifo(slow.c_str(), 0600) == 0);
        dstd::fs::write_file(dstd::PathView(fast), "id: load_fast\n").discard();
        // A reader that no writer meets would wait for ever.
        ::alarm(dftu_utils_test::SLOW_BUILD ? 240 : 90);
        std::atomic<bool> is_slow_loaded{false}, is_fast_loaded{false};
        dstd::Thread slow_reader([&] {
            is_slow_loaded = trace::index::load_schemas(slow.str()).has_value();
        });
        const auto wait = [](auto&& is_done) {
            for (int i = 0; i < 3000 && !is_done(); ++i)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            return is_done();
        };
        int fd = -1;
        // Opens only when the other thread has the pipe open for its read.
        REQUIRE(wait([&] {
            if (fd < 0) fd = ::open(slow.c_str(), O_WRONLY | O_NONBLOCK);
            return fd >= 0;
        }));
        dstd::Thread fast_reader([&] {
            is_fast_loaded = trace::index::load_schemas(fast.str()).has_value();
        });
        CHECK(wait([&] { return is_fast_loaded.load(); }));
        const dstd::StringView text = "id: load_slow\n";
        CHECK(::write(fd, text.data(), text.size()) ==
              static_cast<ssize_t>(text.size()));
        ::close(fd);
        slow_reader.join();
        fast_reader.join();
        ::alarm(0);
        CHECK(is_slow_loaded);
        CHECK(dftu_utils_test::ok(trace::index::find_schema("load_slow")) !=
              nullptr);
    }

    TEST_CASE("detection picks a user schema and never one requiring nothing") {
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: det_nginx\n"
            "fields: {status: {type: int}, request_time: {type: float}}\n",
            "det.yaml"));
        dftu_utils_test::ok_ref(
            trace::index::register_schema("id: aaa_empty\n", "empty.yaml"));
        const dstd::Vector<dstd::StringView> nginx = {
            R"({"status":200,"request_time":0.5})",
            R"({"status":404,"request_time":1.5,"x":1})"};
        const dstd::Vector<dstd::StringView> plain = {R"({"op":"read"})"};
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(nginx)).id ==
              "det_nginx");
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_schema(plain)).id ==
              "generic");
    }

    TEST_CASE("explain reports each schema's share and the choice") {
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: exp_nginx\n"
            "fields: {status: {type: int}, request_time: {type: float}}\n",
            "exp.yaml"));
        dstd::Vector<dstd::StringView> lines;
        for (int i = 0; i < 8; ++i)
            lines.push_back(R"({"status":200,"request_time":0.5})");
        lines.push_back(R"({"status":200})");
        lines.push_back(R"({"op":"read"})");
        const auto d = dftu_utils_test::ok(trace::index::explain_schema(lines));
        CHECK(d.objects == 10);
        CHECK(d.chosen->id == "generic");
        const auto it = std::find_if(d.scores.begin(), d.scores.end(),
                                     [](const trace::index::SchemaScore& s) {
                                         return s.schema->id == "exp_nginx";
                                     });
        REQUIRE(it != d.scores.end());
        CHECK(it->share == doctest::Approx(0.8));
    }

    TEST_CASE("a user schema from the index directory is detected and used") {
        dftu_utils_test::TestEnvironment env(1);
        const auto gz = write_nginx(env.dir(), 3000);
        const auto index_dir = env.dir() / "idx";
        REQUIRE(
            dstd::fs::create_directories(index_dir / "schemas").has_value());
        // path_budget 1: the always-indexed field and the first other path.
        dstd::fs::write_file(
            dstd::PathView(index_dir / "schemas" / "nginx.yaml"),
            dstd::String(
                "id: idx_nginx\nfields:\n  remote_addr: {type: string}\n  "
                "status: {type: int}\n  request_time: {type: float}\n  "
                "upstream: {type: string, optional: true, always_index: "
                "true}\nindex: {path_budget: 1}\n"))
            .discard();
        trace::index::IndexerOptions o;
        o.index_dir = index_dir;
        auto indexer = dftu_utils_test::ok(
            trace::index::Indexer::open({dstd::String(gz.str())}, o));
        dftu_utils_test::ok(indexer.build());
        const auto files = dftu_utils_test::ok(indexer.files());
        REQUIRE(files.size() == 1);
        CHECK(files[0].schema == "idx_nginx");

        const auto e =
            dftu_utils_test::ok(indexer.explain(R"(upstream == "u3")"));
        REQUIRE(e.size() == 1);
        CHECK(e[0].read.size() < e[0].chunks);
        const dstd::String q = R"(upstream == "u3")";
        CHECK(count_rows(gz, index_dir, q, false) == 300);
        CHECK(count_rows(gz, index_dir, q, true) == 300);
        // Not always indexed and past the budget: correct but not pruned.
        const auto s = dftu_utils_test::ok(indexer.explain("status == 404"));
        CHECK(s[0].read.size() == s[0].chunks);
        CHECK(count_rows(gz, index_dir, "status == 404", false) ==
              count_rows(gz, index_dir, "status == 404", true));
        // A second build finds the file current.
        CHECK(dftu_utils_test::ok(indexer.build()).indexed == 0);
    }
}

TEST_CASE("an unknown schema id lists the registered ids with commas") {
    const dstd::String message =
        error_of([] { return trace::index::get_schema("no_such_schema"); });
    CHECK(mentions(message,
                   "unknown record schema no_such_schema (registered: "));
    CHECK(mentions(message, "generic"));
    const std::size_t at = message.find("(registered: ");
    const std::size_t end = message.find(')', at);
    REQUIRE(at != dstd::String::npos);
    REQUIRE(end != dstd::String::npos);
    const dstd::StringView ids =
        dstd::StringView(message).substr(at + 13, end - at - 13);
    CHECK(mentions(ids, ", "));
    CHECK(ids.front() != ',');
    CHECK(ids.back() != ' ');
}

TEST_SUITE("SchemaDetection") {
    static dstd::String dft_event(int i) {
        return R"({"id":)" + dstd::to_string(i) +
               R"(,"name":"read","cat":"POSIX","pid":1,"tid":2,"ts":)" +
               dstd::to_string(100 + i) +
               R"(,"dur":5,"ph":1,"args":{"fhash":"f1","ret":4096}})";
    }

    static dstd::String hash_line(dstd::StringView kind, int i) {
        return R"({"id":)" + dstd::to_string(i) + R"(,"name":")" +
               dstd::String(kind) +
               R"(","cat":"dftracer","pid":1,"tid":2,"ph":4,"args":)"
               R"({"name":"/p/)" +
               dstd::to_string(i) + R"(","value":"h)" + dstd::to_string(i) +
               "\"}}";
    }

    static dstd::String genesis_record(int i) {
        return R"({"gtype":"func","run":"r1","path":"main;f)" +
               dstd::to_string(i) + R"(","name":"f","depth":1,"ts":)" +
               dstd::to_string(i) + R"(,"count":2,"dur":{"n":2}})";
    }

    const dstd::String RUN_LINE =
        R"({"gtype":"run","run":"r1","app":"laghos","nodes":1})";

    // `text` as `name` under a fresh directory, gzip when `gz`.
    static dstd::String write_file(dftu_utils_test::TestEnvironment & env,
                                   dstd::StringView name, dstd::StringView text,
                                   bool gz) {
        const dstd::Path plain = env.dir() / name;
        dstd::fs::write_file(plain, text).discard();
        if (!gz) return dstd::String(plain.str());
        const dstd::Path out(dstd::fmt<"{}.gz">(plain));
        REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, out));
        dstd::fs::remove(plain).discard();
        return dstd::String(out.str());
    }

    static dstd::String chosen(dstd::Span<const dstd::String> lines) {
        dstd::Vector<dstd::StringView> views(lines.begin(), lines.end());
        return dftu_utils_test::ok_ref(trace::index::detect_schema(views)).id;
    }

    TEST_CASE("a corpus of JSON shapes is classified") {
        dstd::Vector<dstd::String> dft = {"["};
        for (int i = 0; i < 20; ++i) dft.push_back(dft_event(i));
        CHECK(chosen(dft) == "dftracer");

        dstd::Vector<dstd::String> meta_head;
        for (int i = 0; i < 300; ++i)
            meta_head.push_back(hash_line(i % 2 ? "FH" : "SH", i));
        for (int i = 0; i < 10; ++i) meta_head.push_back(dft_event(i));
        CHECK(chosen(meta_head) == "dftracer");

        dstd::Vector<dstd::String> run_first = {RUN_LINE};
        for (int i = 0; i < 5; ++i) run_first.push_back(genesis_record(i));
        CHECK(chosen(run_first) == "genesis");

        // Chrome trace events in the JSON array format: the dftracer decoder
        // reads them.
        dstd::Vector<dstd::String> chrome = {"["};
        for (int i = 0; i < 10; ++i)
            chrome.push_back(R"({"name":"MessageLoop","cat":"toplevel","ph":)"
                             R"("X","ts":)" +
                             dstd::to_string(i * 10) +
                             R"(,"dur":4,"pid":7,"tid":9,"args":{}},)");
        chrome.push_back("]");
        CHECK(chosen(chrome) == "dftracer");

        // `ph` and `name` without a timestamp are not a trace.
        dstd::Vector<dstd::String> ph_log;
        for (int i = 0; i < 10; ++i)
            ph_log.push_back(R"({"ph":"7.)" + dstd::to_string(i) +
                             R"(","name":"tank)" + dstd::to_string(i) +
                             R"(","site":"b"})");
        CHECK(chosen(ph_log) == "generic");

        dstd::Vector<dstd::String> web;
        for (int i = 0; i < 10; ++i)
            web.push_back(R"({"remote_addr":"10.0.0.1","time_local":"t)" +
                          dstd::to_string(i) +
                          R"(","request":"GET /a HTTP/1.1","status":200,)"
                          R"("body_bytes_sent":)" +
                          dstd::to_string(i * 100) + "}");
        CHECK(chosen(web) == "generic");

        dstd::Vector<dstd::String> otel;
        for (int i = 0; i < 10; ++i)
            otel.push_back(
                R"({"traceId":"a1","spanId":"s)" + dstd::to_string(i) +
                R"(","name":"GET /users","kind":2,"startTimeUnixNano":)" +
                dstd::to_string(1000 + i) + R"(,"endTimeUnixNano":)" +
                dstd::to_string(2000 + i) +
                R"(,"attributes":[{"key":"http.method","value":)"
                R"({"stringValue":"GET"}}],"status":{"code":0}})");
        CHECK(chosen(otel) == "generic");

        dstd::Vector<dstd::String> gh;
        for (int i = 0; i < 10; ++i)
            gh.push_back(R"({"id":")" + dstd::to_string(i) +
                         R"(","type":"PushEvent","actor":{"login":"u"},)"
                         R"("repo":{"name":"o/r"},"payload":{"size":1},)"
                         R"("public":true,"created_at":"2024-01-01T00:00:0)" +
                         dstd::to_string(i) + "Z\"}");
        CHECK(chosen(gh) == "generic");

        const auto none = dftu_utils_test::ok(trace::index::explain_schema({}));
        CHECK(none.chosen->id == "generic");
        CHECK(none.objects == 0);
        CHECK(none.records == 0);
    }

    TEST_CASE("user schemas: paths, ties and optional fields") {
        // Paths resolve as JsonValue::at: an array index and a flat dotted
        // key.
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: det_otel\n"
            "fields:\n"
            "  trace_id: {type: string, path: traceId}\n"
            "  start: {type: int, path: startTimeUnixNano, role: time, "
            "unit: ns}\n"
            "  attr: {type: string, path: attributes.0.key}\n"
            "  method: {type: string, path: http.method}\n",
            "det_otel.yaml"));
        dstd::Vector<dstd::String> otel;
        for (int i = 0; i < 10; ++i)
            otel.push_back(
                R"({"traceId":"a","startTimeUnixNano":)" + dstd::to_string(i) +
                R"(,"attributes":[{"key":"k"}],"http.method":"GET"})");
        CHECK(chosen(otel) == "det_otel");
        otel.push_back(R"({"traceId":"a","startTimeUnixNano":1})");
        otel.push_back(R"({"traceId":"a","startTimeUnixNano":1})");
        CHECK(chosen(otel) == "generic");

        // As specific as dftracer: the user schema wins.
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: det_tie\n"
            "fields: {ph: {type: string}, name: {type: string},\n"
            "  zz_tie: {type: int}}\n",
            "det_tie.yaml"));
        dstd::Vector<dstd::String> tie;
        for (int i = 0; i < 5; ++i)
            tie.push_back(R"({"ph":1,"name":"n","ts":1,"zz_tie":)" +
                          dstd::to_string(i) + "}");
        CHECK(chosen(tie) == "det_tie");

        // Only optional fields: chosen by any declared path, never over a
        // schema with required paths.
        dftu_utils_test::ok_ref(trace::index::register_schema(
            "id: det_gh\n"
            "fields:\n"
            "  kind: {type: string, path: gh_type, optional: true}\n"
            "  login: {type: string, path: gh_actor.login, optional: true}\n",
            "det_gh.yaml"));
        dstd::Vector<dstd::String> gh;
        for (int i = 0; i < 10; ++i)
            gh.push_back(i % 2 ? R"({"gh_type":"PushEvent","id":1})"
                               : R"({"gh_actor":{"login":"u"},"id":2})");
        CHECK(chosen(gh) == "det_gh");
        dstd::Vector<dstd::String> dft;
        for (int i = 0; i < 10; ++i)
            dft.push_back(dft_event(i).insert(1, R"("gh_type":"x",)"));
        CHECK(chosen(dft) == "dftracer");
    }

    TEST_CASE("a trace that cannot be read is an Io error") {
        dftu_utils_test::TestEnvironment env(1);
        const dstd::Path missing = env.dir() / "missing.pfw";
        dftu_utils_test::expect_error(
            trace::index::explain_file_schema(missing), common::ErrorCode::Io);
        dftu_utils_test::expect_error(trace::index::detect_file_schema(missing),
                                      common::ErrorCode::Io);
    }

    TEST_CASE("a schema spec file that does not exist is an Io error") {
        dftu_utils_test::TestEnvironment env(1);
        const dstd::Path missing = env.dir() / "missing.yaml";
        const auto loaded = trace::index::load_schemas(missing.str());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().is_code(common::ErrorCode::Io));
    }

    TEST_CASE("a data condition detection cannot evaluate is rejected") {
        for (const char* text :
             {"id: bad_data_def\nfields: {a: {type: int}}\n"
              "source: \"def f(x) = x + 1; data = where f(a) > 2\"\n",
              "id: bad_data_sub\nfields: {a: {type: int}}\n"
              "source: \"data = where a in (from all | where a > 1)\"\n"}) {
            const auto what = error_of(
                [&] { return trace::index::register_schema(text, "bad"); });
            CHECK(mentions(what, "data row set"));
        }
        CHECK(dftu_utils_test::ok(trace::index::find_schema("bad_data_def")) ==
              nullptr);
        CHECK(dftu_utils_test::ok(trace::index::find_schema("bad_data_sub")) ==
              nullptr);
    }

    TEST_CASE("a failed environment load is reported by every reader") {
        dftu_utils_test::TestEnvironment env(1);
        const dstd::Path dir = env.dir() / "env_specs";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        dstd::fs::write_file(dstd::PathView(dir / "a.yaml"),
                             "id: env_broken\nbogus: 1\n")
            .discard();
        ::setenv("DFTRACER_UTILS_SCHEMA_PATH", dir.c_str(), 1);
        ::setenv("DFTU_TEST_SCHEMA_DIR", dir.c_str(), 1);
        auto result = fresh_process::run("environment schema load retries");
        ::unsetenv("DFTRACER_UTILS_SCHEMA_PATH");
        ::unsetenv("DFTU_TEST_SCHEMA_DIR");
        CHECK(result.ok());
    }

    TEST_CASE("environment schema load retries" * doctest::skip()) {
        fresh_process::announce();
        const auto env_dir = common::Env::get("DFTU_TEST_SCHEMA_DIR");
        REQUIRE(env_dir.has_value());
        const dstd::String dir(*env_dir);
        const auto invalid = common::ErrorCode::InvalidArgument;
        dftu_utils_test::expect_error(trace::index::registered_schemas(),
                                      invalid);
        dftu_utils_test::expect_error(trace::index::find_schema("generic"),
                                      invalid);
        dftu_utils_test::expect_error(trace::index::schemas_json(), invalid);
        dftu_utils_test::expect_error(trace::index::get_schema("generic"),
                                      invalid);
        dftu_utils_test::expect_error(trace::index::explain_schema({}),
                                      invalid);
        dftu_utils_test::expect_error(
            trace::index::explain_file_schema(dstd::PathView(dir) / "a.yaml"),
            invalid);
        dftu_utils_test::expect_error(
            trace::index::detect_file_schema(dstd::PathView(dir) / "a.yaml"),
            invalid);
        dstd::fs::write_file(dstd::PathView(dir) / "a.yaml",
                             "id: env_fixed\nfields: {a: {type: int}}\n")
            .discard();
        CHECK(dftu_utils_test::ok(trace::index::schemas_json())
                  .find("env_fixed") != dstd::String::npos);
        CHECK(dftu_utils_test::ok(trace::index::find_schema("env_fixed")) !=
              nullptr);
    }

    TEST_CASE("files: edges of the sample") {
        dftu_utils_test::TestEnvironment env(1);

        const auto empty = write_file(env, "empty.pfw", "", false);
        auto d = dftu_utils_test::ok(trace::index::explain_file_schema(empty));
        CHECK(d.chosen->id == "generic");
        CHECK(d.objects == 0);
        CHECK(d.records == 0);
        CHECK(
            dftu_utils_test::ok_ref(trace::index::detect_file_schema(write_file(
                                        env, "bracket.pfw", "[\n", true)))
                .id == "generic");

        // One line, no trailing newline, plain and gzip.
        CHECK(
            dftu_utils_test::ok_ref(trace::index::detect_file_schema(write_file(
                                        env, "one.pfw", dft_event(1), false)))
                .id == "dftracer");
        CHECK(
            dftu_utils_test::ok_ref(trace::index::detect_file_schema(write_file(
                                        env, "one_gz.pfw", dft_event(1), true)))
                .id == "dftracer");

        // A first record past the 16 MiB text cap is read whole.
        dstd::String big = R"({"id":0,"name":"read","cat":"POSIX","pid":1,)"
                           R"("tid":2,"ts":1,"dur":5,"ph":1,"args":{"blob":")";
        big.append(17u * 1024 * 1024, 'x');
        big += "\"}}\n" + dft_event(2) + "\n";
        CHECK(
            dftu_utils_test::ok_ref(trace::index::detect_file_schema(
                                        write_file(env, "big.pfw", big, true)))
                .id == "dftracer");

        // Genesis behind 1500 run lines, past the sample count.
        dstd::String gen;
        for (int i = 0; i < 1500; ++i)
            gen += R"({"gtype":"run","run":"r)" + dstd::to_string(i) + "\"}\n";
        for (int i = 0; i < 20; ++i) gen += genesis_record(i) + "\n";
        d = dftu_utils_test::ok(trace::index::explain_file_schema(
            write_file(env, "gen.pfw", gen, true)));
        CHECK(d.chosen->id == "genesis");
        CHECK(d.records == 20);

        // Only metadata: dftracer, with no records to vote with.
        dstd::String meta;
        for (int i = 0; i < 10; ++i) meta += hash_line("HH", i) + "\n";
        d = dftu_utils_test::ok(trace::index::explain_file_schema(
            write_file(env, "meta.pfw", meta, true)));
        CHECK(d.chosen->id == "dftracer");
        CHECK(d.records == 0);
    }

    TEST_CASE("file detection is cached until the file changes") {
        dftu_utils_test::TestEnvironment env(1);
        const auto path = env.dir() / "c.ndjson";
        dstd::fs::write_file(dstd::PathView(path), dstd::String("{\"k\":1}\n"))
            .discard();
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_file_schema(path))
                  .id == "generic");
        dstd::fs::write_file(dstd::PathView(path),
                             dstd::fmt<"{}\n{}\n">(dft_event(1), dft_event(2)))
            .discard();
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_file_schema(path))
                  .id == "dftracer");
    }

    TEST_CASE("built-in sources equal their previous literals") {
        const dstd::String dft_old =
            R"(data = where ph not in ["M", 4];
files = where ph in ["M", 4] and name == "FH" | select fhash = args.value, path = args.name | distinct;
hosts = where ph in ["M", 4] and name == "HH" | select hhash = args.value, name = args.name | distinct;
strings = where ph in ["M", 4] and name == "SH" | select shash = args.value, value = args.name | distinct;
ranks = where ph in ["M", 4] and name == "PR" and args.name == "rank" | select pid, rank = args.value | distinct;
def args_fallback = true)";
        const dstd::String genesis_old =
            R"re(data = where gtype != "run";
runs = where gtype == "run" | select run, app, system, unique_input, nodes, ppn, papi_set, method, sketch_accuracy, leaf | distinct)re";
        for (const auto& [id, old] :
             {dstd::Pair<dstd::String, dstd::String>{"dftracer", dft_old},
              dstd::Pair<dstd::String, dstd::String>{"genesis", genesis_old}}) {
            const auto& s = *dftu_utils_test::ok(trace::index::get_schema(id));
            CHECK(s.source ==
                  dftu_utils_test::ok(trace::index::merge_source({}, old, id)));
            trace::index::RecordSchema before = s;
            before.source =
                dftu_utils_test::ok(trace::index::merge_source({}, old, id));
            CHECK(s.params_hash() == before.params_hash());
        }
    }

    TEST_CASE("a source that does not parse is an InvalidArgument error") {
        const auto merged =
            trace::index::merge_source({}, "data = where (", "test");
        REQUIRE_FALSE(merged.has_value());
        CHECK(merged.error().is_code(common::ErrorCode::InvalidArgument));
    }

    TEST_CASE("a data condition of a source that does not parse is fatal") {
        auto result = fresh_process::run(
            "a data condition of an unparsable source ends the process");
        CHECK(result.aborted_with("the source no longer parses"));
    }

    TEST_CASE("a data condition of an unparsable source ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        trace::index::RecordSchema schema;
        schema.id = "bad";
        schema.source = "data = where (";
        (void)trace::index::data_condition(schema);
    }
}
