// SPDX-License-Identifier: MIT
// A chunk is dropped only when the stored evidence covers what the query
// reads. Each row runs with no index, at first touch and with a full index.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/prune_candidates.h>
#include <trace/index/trace_index_helpers.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftu_utils_test::TestEnvironment;

namespace {

constexpr int FILLERS = 600;
constexpr int SPECIAL_AT = 300;
constexpr std::size_t MEMBER_BYTES = 4096;

enum class Chunks { Some, All };

struct Row {
    const char* label;
    const char* special;
    // Of every other record.
    const char* args;
    const char* query;
    // How many records match.
    std::int64_t rows;
    // Whether the full index still drops chunks.
    Chunks read;
    Phase phase = Phase::Events;
    // Fields of every other record beside the args.
    const char* fields = R"("name":"read","cat":"POSIX","pid":1,"tid":1,)"
                         R"("dur":5)";
};

dstd::String body_of(const Row& row) {
    dstd::String out = "[\n";
    for (int i = 0; i < FILLERS; ++i) {
        if (i == SPECIAL_AT) dstd::fmt_append<"{}\n">(out, row.special);
        dstd::fmt_append<
            "{\"ph\":1,\"ts\":{},{},\"args\":{\"x\":0,{}\"z\":{}}}\n">(
            out, 1000 + i * 10, row.fields, row.args, i % 7);
    }
    return out;
}

struct Counted {
    std::int64_t rows = 0;
    std::uint64_t scanned = 0;
    std::uint64_t skipped = 0;
};

// With no `index` the plan has no index path, only the size of the text.
Counted count(dstd::PathView gz, dstd::PathView index, const Row& row,
              std::size_t body_size = 0) {
    const auto plan = views::detail::scan::filter(
        views::detail::scan::phase(
            views::detail::scan::from_file(dstd::Path(gz), dstd::Path(index)),
            row.phase),
        dftu_utils_test::ok(duql::Query::from_string(row.query)));
    auto own = dstd::make_shared<views::detail::ViewPlan>(*plan);
    if (index.empty())
        for (auto& file : own->files) {
            file.index_path = dstd::Path();
            file.uncompressed_size = body_size;
            file.checkpoint_count = 1;
        }
    own->scan_counter = dstd::make_shared<ScanCounter>();
    Counted out;
    out.rows = test_view_common::run(views::detail::scan::collect_frame(own))
                   .num_rows();
    out.scanned = own->scan_counter->chunks_scanned.load();
    out.skipped = own->scan_counter->chunks_skipped.load();
    return out;
}

void build_full(dstd::PathView gz, dstd::PathView index_dir,
                bool evidence = true) {
    trace::index::IndexerOptions o;
    if (!evidence) o.bloom.reset();
    o.checkpoint_size = MEMBER_BYTES;
    o.index_dir = dstd::Path(index_dir);
    // Positions of a list have evidence only as named dimensions. A field that
    // is named twice is one dimension.
    if (o.bloom)
        for (const char* dim : {"a.0", "id.0", "s", "args.s"})
            o.bloom->fields.push_back(dim);
    dftu_utils_test::ok(dftu_utils_test::ok(trace::index::Indexer::open(
                                                {dstd::String(gz.str())}, o))
                            .build());
}

bool has_store(dstd::PathView index) {
    return dstd::fs::exists(trace::index::store_of(index)).value_or(false);
}

void check(const Row& row) {
    const dstd::StringView label = row.label;
    const dstd::StringView query = row.query;
    CAPTURE(label);
    CAPTURE(query);
    TestEnvironment env(10);
    const dstd::String body = body_of(row);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body, MEMBER_BYTES);

    const Counted bare = count(gz, {}, row, body.size());
    CHECK(bare.rows == row.rows);
    CHECK(bare.skipped == 0);
    // The gzip reader keeps the members it read, and no pruning evidence.
    {
        const auto made = dftu_utils_test::index_snapshot(
            trace::internal::determine_index_path(gz));
        CHECK_FALSE(dftu_utils_test::pruning_tier_current(
            made, dftu_utils_test::require_indexed_file(made, gz)));
    }

    const dstd::Path touched =
        trace::internal::determine_index_path(gz, env.dir() / "touch");
    REQUIRE_FALSE(has_store(touched));
    CHECK(count(gz, touched, row).rows == row.rows);
    CHECK(has_store(touched));

    build_full(gz, env.dir() / "full");
    const dstd::Path full =
        trace::internal::determine_index_path(gz, env.dir() / "full");
    const Counted indexed = count(gz, full, row);
    CHECK(indexed.rows == row.rows);
    CHECK((indexed.skipped > 0) == (row.read == Chunks::Some));
    CHECK(indexed.scanned + indexed.skipped > 5);
}

#define FIELDS(name, cat, rest) \
    R"({"ph":1,"name":)" name R"(,"cat":)" cat R"(,"pid":1,"tid":1,"ts":3)" rest
#define EVENT(rest) FIELDS(R"("read")", R"("POSIX")", R"(,"dur":5)" rest "}")
#define NO_DUR(rest) FIELDS(R"("read")", R"("POSIX")", rest "}")

const Row FIXED_FIELDS[] = {
    {"a negative args.dur", NO_DUR(R"(,"args":{"dur":-5})"), "", "dur < 0", 1,
     Chunks::Some},
    {"an args.dur above int64",
     NO_DUR(R"(,"args":{"dur":9223372036854775808})"), "", "dur > 100", 1,
     Chunks::Some},
    {"a huge args.dur", NO_DUR(R"(,"args":{"dur":1e300})"), "", "dur > 100", 1,
     Chunks::Some},
    {"an args.dur with a fraction", NO_DUR(R"(,"args":{"dur":5.5})"), "",
     "dur > 5", 1, Chunks::Some},
    {"a text args.dur", NO_DUR(R"(,"args":{"dur":"fast"})"), "",
     R"(dur == "fast")", 1, Chunks::All},
    {"a dur beside text ones under args", EVENT(""), R"("dur":"fast",)",
     "dur > 4", 1, Chunks::Some, Phase::Events,
     R"("name":"read","cat":"POSIX","pid":1,"tid":1)"},
    {"a text args.dur over a text", NO_DUR(R"(,"args":{"dur":"fast"})"), "",
     R"(dur > "a")", 1, Chunks::All},
    {"a text args.dur under not", NO_DUR(R"(,"args":{"dur":"fast"})"), "",
     "not (dur < 500)", 0, Chunks::Some},
    {"a pid in args",
     R"({"ph":1,"name":"read","cat":"POSIX","tid":1,"ts":3,"dur":5,)"
     R"("args":{"pid":77}})",
     "", "pid == 77", 1, Chunks::All},
    {"a name of its own beside one in args",
     R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":3,)"
     R"("dur":5,"args":{"name":"AN"}})",
     "", R"(name == "write")", 1, Chunks::Some},
    {"an empty name beside one in args",
     R"({"ph":1,"name":"","cat":"POSIX","pid":1,"tid":1,"ts":3,)"
     R"("dur":5,"args":{"name":"AN"}})",
     "", R"(name == "AN")", 0, Chunks::All},
    {"a name in args",
     R"({"ph":1,"cat":"POSIX","pid":1,"tid":1,"ts":3,"dur":5,)"
     R"("args":{"name":"AN"}})",
     "", R"(name == "AN")", 1, Chunks::All},
    {"a number as the name", FIELDS("7", R"("POSIX")", "}"), "", "name == 7", 1,
     Chunks::All},
    {"a number as the cat", FIELDS(R"("read")", "7", "}"), "", "cat == 7", 1,
     Chunks::All},
    {"a root fhash", EVENT(R"(,"fhash":"R","args":{"fhash":"A"})"),
     R"("fhash":"A",)", R"(fhash == "R")", 1, Chunks::All},
    {"a root hhash", EVENT(R"(,"hhash":"R","args":{"hhash":"A"})"),
     R"("hhash":"A",)", R"(hhash == "R")", 1, Chunks::All},
    {"a number as args.fhash", EVENT(R"(,"args":{"fhash":5})"),
     R"("fhash":"A",)", "fhash == 5", 1, Chunks::All},
    {"a root shash", EVENT(R"(,"shash":"Q")"), "", R"(shash == "Q")", 1,
     Chunks::All},
    {"an arg shash", EVENT(R"(,"args":{"shash":"Q"})"), "", R"(shash == "Q")",
     1, Chunks::All},
    {"an arg pid_tid", EVENT(R"(,"args":{"pid_tid":"ZZ"})"), "",
     R"(pid_tid == "ZZ")", 1, Chunks::All},
    {"a root te", EVENT(R"(,"te":999999)"), "", "te == 999999", 1, Chunks::All},
    {"a small root te", EVENT(R"(,"te":2)"), "", "te < 3", 1, Chunks::All},
};

const Row SAME_TEXT[] = {
    {"a number not in a list with its text", EVENT(R"(,"args":{"s":1})"),
     R"("s":2,)", R"(args.s not in ["1", 2])", 1, Chunks::All},
    {"a text not in a list with its number", EVENT(R"(,"args":{"s":"1"})"),
     R"("s":"2",)", R"(args.s not in [1, "2"])", 1, Chunks::All},
    {"a text beside its number", EVENT(R"(,"args":{"s":"1"})"), R"("s":1,)",
     R"(args.s == "1")", 1, Chunks::Some},
    {"a number beside its text", EVENT(R"(,"args":{"s":1})"), R"("s":"1",)",
     "args.s == 1", 1, Chunks::All},
};

const Row EMPTY_TEXT[] = {
    {"name ==", FIELDS(R"("")", R"("POSIX")", "}"), "", R"(name == "")", 1,
     Chunks::Some},
    {"name !=", FIELDS(R"("")", R"("POSIX")", "}"), "", R"(name != "read")", 1,
     Chunks::Some},
    {"name <", FIELDS(R"("")", R"("POSIX")", "}"), "", R"(name < "a")", 1,
     Chunks::Some},
    {"name in", FIELDS(R"("")", R"("POSIX")", "}"), "", R"(name in ["", "x"])",
     1, Chunks::Some},
    {"name not in", FIELDS(R"("")", R"("POSIX")", "}"), "",
     R"(name not in ["read", "x"])", 1, Chunks::Some},
    {"cat ==", FIELDS(R"("read")", R"("")", "}"), "", R"(cat == "")", 1,
     Chunks::Some},
    {"fhash ==", EVENT(R"(,"args":{"fhash":""})"), R"("fhash":"A",)",
     R"(fhash == "")", 1, Chunks::Some},
    {"hhash ==", EVENT(R"(,"args":{"hhash":""})"), R"("hhash":"A",)",
     R"(hhash == "")", 1, Chunks::Some},
};

#define META(root, args)                                                      \
    R"({"ph":"M","name":"m","pid":1,"tid":1,"ts":3)" root R"(,"args":{)" args \
    "}}"

const Row METADATA[] = {
    {"an arg fhash", META("", R"("fhash":"FA")"), "",
     R"(name == "m" and args.fhash == "FA")", 1, Chunks::Some, Phase::Metadata},
    {"a number as args.fhash", META("", R"("fhash":5)"), "", "args.fhash == 5",
     1, Chunks::Some, Phase::Metadata},
    {"a root fhash", META(R"(,"fhash":"FR")", ""), "", R"(fhash == "FR")", 1,
     Chunks::Some, Phase::Metadata},
    {"a root field", META(R"(,"b":5)", ""), "", "b == 5", 1, Chunks::Some,
     Phase::Metadata},
    {"a root te", META(R"(,"te":7)", ""), "", "te == 7", 1, Chunks::Some,
     Phase::Metadata},
    {"a text dur", META(R"(,"dur":"x")", ""), "", R"(dur == "x")", 1,
     Chunks::Some, Phase::Metadata},
    {"a number as the cat", META(R"(,"cat":7)", ""), "", "cat == 7", 1,
     Chunks::Some, Phase::Metadata},
    {"an absent arg", META("", R"("b":5)"), "", "args.c == 5", 0, Chunks::Some,
     Phase::Metadata},
};

const Row ANY[] = {
    {"a root list", EVENT(R"(,"id":[9],"args":{"id":[5]})"), R"("id":[5],)",
     "any(id) == 9", 1, Chunks::All},
    {"a root list under not", EVENT(R"(,"a":[],"args":{"a":[1]})"),
     R"("a":[1],)", "not (any(a) >= 1)", 1, Chunks::All},
    {"a text list", EVENT(R"(,"args":{"a":["q"]})"), R"("a":["p"],)",
     R"(any(a) == "q")", 1, Chunks::Some},
    {"a list as the name", FIELDS(R"(["q"])", R"("POSIX")", "}"), "",
     R"(any(name) == "q")", 1, Chunks::All},
    {"an arg list", EVENT(R"(,"args":{"a":[9]})"), R"("a":[1],)",
     "any(args.a) == 9", 1, Chunks::Some},
    {"an empty arg list beside one",
     EVENT(R"(,"args":{"a":[]})") "\n" EVENT(R"(,"args":{"a":[9]})"),
     R"("a":[1],)", "any(args.a) == 9", 1, Chunks::Some},
    {"a field of an arg object that is empty once",
     EVENT(R"(,"args":{"m":{}})") "\n" EVENT(R"(,"args":{"m":{"b":9}})"),
     R"("m":{"b":1},)", "args.m.b == 9", 1, Chunks::Some},
};

const Row STILL_PRUNED[] = {
    {"an arg", EVENT(R"(,"args":{"b":2})"), R"("b":1,)", "args.b == 2", 1,
     Chunks::Some},
    {"an arg by its bare name", EVENT(R"(,"args":{"b":2})"), R"("b":1,)",
     "b == 2", 1, Chunks::Some},
    {"a name", FIELDS(R"("write")", R"("POSIX")", "}"), "",
     R"(name == "write")", 1, Chunks::Some},
    {"not a name", FIELDS(R"("write")", R"("POSIX")", "}"), "",
     R"(name != "read")", 1, Chunks::Some},
    {"a cat", FIELDS(R"("read")", R"("STDIO")", "}"), "", R"(cat == "STDIO")",
     1, Chunks::Some},
    {"a dur", NO_DUR(R"(,"dur":900)"), "", "dur > 100", 1, Chunks::Some},
    {"an args.dur", NO_DUR(R"(,"args":{"dur":900})"), "", "dur > 100", 1,
     Chunks::Some},
    {"an args.dur beside no dur",
     NO_DUR(R"(,"args":{"dur":900})") "\n" NO_DUR(""), "", "dur > 100", 1,
     Chunks::Some},
    {"a pid", R"({"ph":1,"name":"read","pid":7,"tid":1,"ts":3,"dur":5})", "",
     "pid == 7", 1, Chunks::Some},
    {"an fhash", EVENT(R"(,"args":{"fhash":"B"})"), R"("fhash":"A",)",
     R"(fhash == "B")", 1, Chunks::Some},
};

}  // namespace

TEST_CASE("a fixed field keeps a value its evidence did not record") {
    for (const Row& row : FIXED_FIELDS) check(row);
}

TEST_CASE("empty text keeps its chunk and no other") {
    for (const Row& row : EMPTY_TEXT) check(row);
}

TEST_CASE("a number and its text are two values") {
    for (const Row& row : SAME_TEXT) check(row);
}

TEST_CASE("a metadata record keeps a field its paths do not list") {
    for (const Row& row : METADATA) check(row);
}

TEST_CASE("any() reads the positions of the args only when no root one is") {
    for (const Row& row : ANY) check(row);
}

TEST_CASE("evidence that covers the read still prunes") {
    for (const Row& row : STILL_PRUNED) check(row);
}

// A path schema's evidence of `b` holds the record's own `b` only.
TEST_CASE("a source that falls back to args keeps a value it reads there") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_fallback
fields:
  prune_job: {type: string}
  begin: {type: int, role: time, unit: us}
  a: {type: int}
  b: {type: int}
  c: {type: int, optional: true}
source: |
  def args_fallback = true
)",
                                                      "test"));
    const char* fields = R"("prune_job":"j","begin":1,"a":0,"b":0,"l":[1])";
#define JOB(rest) R"({"prune_job":"j","begin":3)" rest "}"
    const Row rows[] = {
        {"an arg", JOB(R"(,"b":3)") "\n" JOB(R"(,"args":{"b":9})"), "", "b > 5",
         1, Chunks::All, Phase::Events, fields},
        {"an arg list", JOB(R"(,"a":3)") "\n" JOB(R"(,"args":{"a":[9]})"), "",
         "any(a) > 5", 1, Chunks::All, Phase::Events, fields},
        {"a list only under args", JOB(R"(,"args":{"tag":[9]})"),
         R"("tag":[1],)", "any(tag) == 9", 1, Chunks::Some, Phase::Events,
         fields},
        {"a field only under args", JOB(R"(,"args":{"tag":9})"), R"("tag":1,)",
         "tag == 9", 1, Chunks::Some, Phase::Events, fields},
        {"a declared field only under args", JOB(R"(,"args":{"c":9})"),
         R"("c":1,)", "c == 9", 1, Chunks::Some, Phase::Events, fields},
        {"a declared list only under args", JOB(R"(,"args":{"c":[9]})"),
         R"("c":[1],)", "any(c) == 9", 1, Chunks::Some, Phase::Events, fields},
        {"a whole decimal as an int", JOB(R"(,"b":9.0)"), "", "b > 5", 1,
         Chunks::Some, Phase::Events, fields},
        {"a fraction as an int", JOB(R"(,"b":9.5)"), "", "b > 5", 1,
         Chunks::All, Phase::Events, fields},
        {"a huge whole decimal as an int", JOB(R"(,"b":9007199254740992.0)"),
         "", "b > 5", 1, Chunks::Some, Phase::Events, fields},
        {"its own field", JOB(R"(,"b":9)"), "", "b > 5", 1, Chunks::Some,
         Phase::Events, fields},
        {"its own field beside empty args", JOB(R"(,"b":9,"args":{})"), "",
         "b > 5", 1, Chunks::Some, Phase::Events, fields},
        {"a field of an object that is empty once",
         JOB(R"(,"m":{})") "\n" JOB(R"(,"m":{"b":9})"), "", "m.b > 5", 1,
         Chunks::Some, Phase::Events,
         R"("prune_job":"j","begin":1,"m":{"b":1})"},
    };
#undef JOB
    for (const Row& row : rows) check(row);
}

// The build of a path schema keeps a list of more than 256 values as one text.
TEST_CASE("any() keeps a list that is stored whole") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_whole_list
fields:
  prune_batch: {type: string}
  begin: {type: int, role: time, unit: us}
)",
                                                      "test"));
    dstd::String list = "0";
    for (int i = 1; i < 300; ++i) list += ",0";
    const dstd::String whole = dstd::fmt<
        R"({"prune_batch":"j","begin":3,"l":[3]}
{"prune_batch":"j","begin":3,"l":[{},9]})">(list);
    const dstd::String with_empty = dstd::fmt<
        R"({"prune_batch":"j","begin":3,"l":[]}
{})">(whole);
    const char* one = R"("prune_batch":"j","begin":1,"l":[1])";
    const Row rows[] = {
        {"a long list", whole.c_str(), "", "any(l) > 5", 1, Chunks::All,
         Phase::Events, one},
        {"a short list", R"({"prune_batch":"j","begin":3,"l":[0,9]})", "",
         "any(l) > 5", 1, Chunks::Some, Phase::Events, one},
        {"an empty list beside a short one",
         R"({"prune_batch":"j","begin":3,"l":[]}
{"prune_batch":"j","begin":3,"l":[9]})",
         "", "any(l) > 5", 1, Chunks::Some, Phase::Events, one},
        {"an empty list beside a long one", with_empty.c_str(), "",
         "any(l) > 5", 1, Chunks::All, Phase::Events, one},
    };
    for (const Row& row : rows) check(row);

    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_json_list
fields:
  prune_doc: {type: string}
  begin: {type: int, role: time, unit: us}
  l: {type: json}
)",
                                                      "test"));
    // The short list gives l.0 two values, so it has bounds.
    const dstd::String doc = dstd::fmt<
        R"({"prune_doc":"j","begin":3,"l":[3]}
{"prune_doc":"j","begin":3,"l":[{},9]})">(list);
    const char* other = R"("prune_doc":"j","begin":1,"l":[1])";
    check({"a long json list", doc.c_str(), "", "any(l) > 5", 1, Chunks::All,
           Phase::Events, other});
    check({"a short json list", R"({"prune_doc":"j","begin":3,"l":[0,9]})", "",
           "any(l) > 5", 1, Chunks::Some, Phase::Events, other});
    check({"an empty json list beside a short one",
           R"({"prune_doc":"j","begin":3,"l":[]}
{"prune_doc":"j","begin":3,"l":[9]})",
           "", "any(l) > 5", 1, Chunks::Some, Phase::Events, other});
    check({"a text beside short json lists",
           R"({"prune_doc":"j","begin":3,"l":"unknown"}
{"prune_doc":"j","begin":3,"l":[9]})",
           "", "any(l) > 5", 1, Chunks::Some, Phase::Events, other});
    check({"a number beside short json lists",
           R"({"prune_doc":"j","begin":3,"l":9}
{"prune_doc":"j","begin":3,"l":[0,1]})",
           "", "any(l) > 5", 0, Chunks::Some, Phase::Events, other});
    const dstd::String fillers =
        dstd::fmt<R"("prune_doc":"j","begin":1,"l":[{}])">(list);
    check({"long json lists only", doc.c_str(), "", "any(l) > 5", 1,
           Chunks::All, Phase::Events, fillers.c_str()});
}

// The index is made with the schema the records are detected as.
TEST_CASE("a read with another record schema drops no chunk") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_detected
fields:
  prune_run: {type: string}
  begin: {type: int, role: time, unit: us}
)",
                                                      "test"));
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_read_as
fields:
  prune_other: {type: string}
  begin: {type: int, role: time, unit: us}
source: |
  def args_fallback = true
)",
                                                      "test"));
    const Row row{"",
                  R"({"prune_run":"j","begin":3,"a":3})"
                  "\n"
                  R"({"prune_run":"j","begin":3,"args":{"a":[9],"b":9}})",
                  "",
                  "",
                  0,
                  Chunks::Some,
                  Phase::Events,
                  R"("prune_run":"j","begin":1,"a":0,"b":0)"};
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    const dstd::Path full = env.dir() / "full";
    build_full(gz, full);
    const dstd::Path index = trace::internal::determine_index_path(gz, full);
    // An empty schema is the one the files are detected as.
    const auto view = [&](dstd::PathView root, dstd::StringView schema) {
        const View own = View::from_file(gz, dstd::Path(root));
        return schema.empty() ? own : own.record_schema(dstd::String(schema));
    };
    const auto rows = [&](dstd::PathView root, dstd::StringView schema) {
        return test_view_common::run(
                   view(root, schema).duql("any(a) > 5").collect())
            .num_rows();
    };
    CHECK(rows(index, "prune_detected") == 0);
    CHECK(rows(index, "prune_read_as") == 1);

    // Whether the index holds evidence after a scan of the whole file.
    const auto evidence = [&](dstd::PathView root, dstd::StringView schema) {
        test_view_common::StringSink lines;
        dftu_utils_test::ok(
            view(root, schema).phase(Phase::Any).sink_json(lines).get());
        const auto snapshot = dftu_utils_test::index_snapshot(root);
        return dftu_utils_test::pruning_tier_current(
            snapshot, dftu_utils_test::require_indexed_file(snapshot, gz));
    };
    const auto lists_arg = [&](dstd::PathView root, dstd::StringView schema) {
        const auto columns = dftu_utils_test::ok(view(root, schema).columns());
        return std::find(columns.begin(), columns.end(), "args.a.0") !=
               columns.end();
    };
    // Whether the evidence of the file is known to be made with `schema`.
    const auto made_with = [&](dstd::PathView root, dstd::StringView schema) {
        const auto snapshot = dftu_utils_test::index_snapshot(root);
        return dftu_utils_test::ok(trace::index::made_with(
            snapshot, dftu_utils_test::require_indexed_file(snapshot, gz),
            *dftu_utils_test::ok(trace::index::get_schema(schema))));
    };
    // The gzip reader keeps the members alone. A schema that the caller names
    // stays with the view: the evidence takes the one of the files.
    const dstd::Path members = trace::internal::determine_index_path(gz);
    Row filtered = row;
    filtered.query = "any(a) > 5";
    count(gz, {}, filtered, body_of(row).size());
    CHECK_FALSE(evidence(members, "prune_read_as"));
    CHECK(lists_arg(members, "prune_read_as"));
    const auto named = [&] {
        const auto snapshot = dftu_utils_test::index_snapshot(members);
        return dftu_utils_test::ok(trace::index::schema(
            snapshot, dftu_utils_test::require_indexed_file(snapshot, gz)));
    };
    CHECK_FALSE(named().has_value());
    CHECK(evidence(members, ""));
    // A scan never names the schema of the file: the next build detects it.
    CHECK_FALSE(named().has_value());
    CHECK(made_with(members, "prune_detected"));
    CHECK_FALSE(made_with(members, "prune_read_as"));
    CHECK(count(gz, members, filtered).skipped > 0);
    CHECK(rows(members, "") == 0);
    // A caller that names no schema reads the evidence by the one it has.
    CHECK(prune_candidates::of(members, gz, "a == 3").size() == 1);
    CHECK(prune_candidates::of(members, gz, "args.b == 9").size() == 1);
    CHECK(rows(members, "prune_read_as") == 1);

    // An index that names another schema takes no evidence.
    build_full(gz, env.dir() / "bare", false);
    const dstd::Path bare =
        trace::internal::determine_index_path(gz, env.dir() / "bare");
    CHECK_FALSE(evidence(bare, "prune_read_as"));
    CHECK(evidence(bare, "prune_detected"));

    // Evidence of an unknown schema is not used, and the next scan writes it
    // again.
    auto old = dftu_utils_test::ok(
        trace::index::rebuild(dftu_utils_test::open_test_index(full),
                              dftu_utils_test::index_key(gz)));
    old.clear(trace::index::store::IndexExtension::Profile);
    dftu_utils_test::commit_test_build(old);
    CHECK(count(gz, index, filtered).skipped == 0);
    CHECK(evidence(index, "prune_read_as"));
    CHECK_FALSE(made_with(index, "prune_read_as"));
    CHECK(evidence(index, ""));
    CHECK(made_with(index, "prune_detected"));
    CHECK(count(gz, index, filtered).skipped > 0);

    // The evidence of a file that was replaced says nothing of the new one,
    // which is of another schema here.
    Row other = row;
    other.special = R"({"prune_other":"j","begin":3,"a":3})";
    other.query = "a > 1";
    other.fields = R"("prune_other":"j","begin":1,"a":0)";
    trace_index_helpers::write_multimember_gz(env.dir(), "t.pfw",
                                              body_of(other), MEMBER_BYTES);
    // dftracer_info renews the members alone.
    trace::MetadataCollectorUtility info;
    const auto renewed = dftu_utils_test::ok(
        info(trace::MetadataCollectorUtilityInput::from_file(gz).with_index(
                 members))
            .get());
    CHECK(renewed.success);
    CHECK_FALSE(named().has_value());
    CHECK_FALSE(evidence(members, "prune_detected"));
    CHECK(evidence(members, ""));
    CHECK(made_with(members, "prune_read_as"));
}

// A line reader looks for a bare name under args too, whatever the schema says.
TEST_CASE("a line reader keeps a value it finds under args") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_lines
fields:
  prune_line: {type: string}
  begin: {type: int, role: time, unit: us}
)",
                                                      "test"));
    const Row row{"",
                  R"({"prune_line":"j","begin":3,"a":3,"b":3})"
                  "\n"
                  R"({"prune_line":"j","begin":3,"args":{"a":[9],"b":9}})"
                  "\n"
                  R"({"prune_line":"j","begin":3,"c":9})",
                  "",
                  "",
                  0,
                  Chunks::Some,
                  Phase::Events,
                  R"("prune_line":"j","begin":1,"a":0,"b":0,"c":0)"};
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    build_full(gz, env.dir());
    for (const bool skip_pruning : {true, false}) {
        INFO("skip pruning " << skip_pruning);
        for (const char* query : {"any(a) > 5", "b > 5", "c > 5"}) {
            INFO(query);
            CHECK(trace_index_helpers::count_rows(gz, env.dir(), query,
                                                  skip_pruning) == 1);
        }
    }
}

// The evidence holds a declared field as its type, and a line reader compares
// what the record says.
TEST_CASE("a line reader keeps a value its schema converts") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_converts
fields:
  prune_convert: {type: string}
  begin: {type: int, role: time, unit: us}
  status: {type: int, always_index: true}
  code: {type: int, always_index: true}
  ratio: {type: float, always_index: true}
  doc: {type: json, always_index: true}
)",
                                                      "test"));
    const Row row{"",
                  R"({"prune_convert":"j","begin":3,"status":"unknown"})"
                  "\n"
                  R"({"prune_convert":"j","begin":3,"status":"7"})"
                  "\n"
                  R"({"prune_convert":"j","begin":3,"code":9,"ratio":1.5,)"
                  R"("doc":"far"})",
                  "",
                  "",
                  0,
                  Chunks::Some,
                  Phase::Events,
                  R"("prune_convert":"j","begin":1,"status":1,"code":1,)"
                  R"("ratio":1,"doc":1)"};
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    const dstd::Path built = env.dir() / "built";
    const dstd::Path scanned = env.dir() / "scanned";
    build_full(gz, built);
    test_view_common::StringSink lines;
    dftu_utils_test::ok(
        View::from_file(gz, trace::internal::determine_index_path(gz, scanned))
            .phase(Phase::Any)
            .sink_json(lines)
            .get());
    for (const dstd::Path& index : {built, scanned}) {
        CAPTURE(index);
        for (const char* query : {R"(status == "unknown")", R"(status == "7")",
                                  R"(doc == "far")", "code > 5"}) {
            CAPTURE(query);
            CHECK(trace_index_helpers::count_rows(gz, index, query, false) ==
                  1);
        }
        const dstd::Path root =
            trace::internal::determine_index_path(gz, index);
        const Row kept_rows[] = {
            {R"(status == "unknown")", "", "", "", 1, Chunks::All},
            {R"(status == "7")", "", "", "", 1, Chunks::All},
            {R"(doc == "far")", "", "", "", 1, Chunks::All},
            {"code > 5", "", "", "", 1, Chunks::Some},
            {"ratio > 1", "", "", "", 1, Chunks::Some},
        };
        for (const Row& want : kept_rows) {
            const char* query = want.label;
            CAPTURE(query);
            const Row asked{"", "", "", query, 1, Chunks::Some, Phase::Any};
            const Counted rows = count(gz, root, asked);
            CHECK(rows.rows == 1);
            // Only a field that no record writes as another type can skip.
            CHECK((rows.skipped > 0) == (want.read == Chunks::Some));
            test_view_common::StringSink kept;
            dftu_utils_test::ok(
                View::from_file(gz, root)
                    .filter(dftu_utils_test::ok(Query::from_string(query)))
                    .sink_json(kept)
                    .get());
            CHECK(kept.lines().size() == 1);
        }
        // The evidence is there: a field that every record holds as an int
        // still leaves chunks out.
        CHECK(prune_candidates::of(root, gz, "code > 5").size() == 1);
    }
}

// An export of a time window reads a part of the records, so a read of all of
// them must still write the evidence.
TEST_CASE("a windowed export leaves the evidence to a whole read") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_iso
fields:
  prune_iso: {type: string}
  at: {type: string, role: time}
  status: {type: int}
)",
                                                      "test"));
    const dstd::StringView paths =
        R"({"prune_iso":"j","at":"1970-01-01T00:00:01Z","status":1})"
        "\n"
        R"({"prune_iso":"j","at":"1970-01-01T00:00:09Z","status":9})"
        "\n";
    const dstd::StringView events =
        R"({"ph":1,"name":"a","cat":"c","pid":1,"tid":1,"ts":1000000,)"
        R"("dur":1,"args":{"status":1}})"
        "\n"
        R"({"ph":1,"name":"b","cat":"c","pid":1,"tid":1,"ts":9000000,)"
        R"("dur":1,"args":{"status":9}})"
        "\n";
    TestEnvironment env(10);
    for (const dstd::StringView body : {paths, events}) {
        CAPTURE(body);
        const dstd::Path dir = env.dir() / (body == paths ? "paths" : "events");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::Path gz = trace_index_helpers::write_multimember_gz(
            dir, "t.pfw", body, MEMBER_BYTES);
        const Row all{"", "", "", "status > 0", 2, Chunks::All};
        // Leaves an index of the members alone.
        CHECK(count(gz, {}, all, body.size()).rows == 2);
        const dstd::Path index = trace::internal::determine_index_path(gz);
        const auto has_evidence = [&] {
            const auto made = dftu_utils_test::index_snapshot(index);
            return dftu_utils_test::pruning_tier_current(
                made, dftu_utils_test::require_indexed_file(made, gz));
        };
        test_view_common::StringSink lines;
        dftu_utils_test::ok(View::from_file(gz, index)
                                .phase(Phase::Any)
                                .time_range(0, 5'000'000)
                                .sink_json(lines)
                                .get());
        CHECK(lines.lines().size() == 1);
        CHECK_FALSE(has_evidence());
        test_view_common::StringSink every;
        dftu_utils_test::ok(View::from_file(gz, index)
                                .phase(Phase::Any)
                                .sink_json(every)
                                .get());
        CHECK(every.lines().size() == 2);
        CHECK(has_evidence());
        const Row late{"", "", "", "status > 5", 1, Chunks::All};
        CHECK(count(gz, index, late).rows == 1);
    }
}

TEST_CASE("a wider path schema keeps the evidence that it shares") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_times
fields:
  prune_times: {type: string}
  begin: {type: int, role: time, unit: us}
  status: {type: int}
)",
                                                      "test"));
    const auto wider = dftu_utils_test::ok(
        trace::index::register_schema(R"(id: prune_times_wider
extends: prune_times
fields:
  prune_times_note: {type: string}
)",
                                      "test"));
    const auto other = dftu_utils_test::ok(
        trace::index::register_schema(R"(id: prune_times_other
extends: prune_times
fields:
  prune_times_note: {type: string}
  status: {type: float}
)",
                                      "test"));
    dstd::String body;
    for (int i = 0; i < FILLERS; ++i)
        dstd::fmt_append<
            "{\"prune_times\":\"j\",\"begin\":{},\"status\":{}}\n">(
            body, i, i == SPECIAL_AT ? 9 : i % 7);
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body, MEMBER_BYTES);
    build_full(gz, env.dir());
    const dstd::Path index =
        trace::internal::determine_index_path(gz, env.dir());
    const auto read = [&](dstd::StringView schema, bool window = true) {
        const auto counter = dstd::make_shared<ScanCounter>();
        View v = View::from_file(gz, index).count_scans(counter);
        v = window ? v.time_range(100, 110) : v.duql("status > 6");
        if (!schema.empty()) v = v.record_schema(dstd::String(schema));
        test_view_common::StringSink lines;
        dftu_utils_test::ok(v.sink_json(lines).get());
        CHECK(lines.lines().size() == (window ? 10 : 1));
        return counter->chunks_skipped.load();
    };
    const auto skipped = read("");
    CHECK(skipped > 0);
    CHECK(read(wider->id) == skipped);
    const auto skipped_by_query = read("", false);
    CHECK(skipped_by_query > 0);
    CHECK(read(wider->id, false) == skipped_by_query);
    CHECK(read(other->id, false) == 0);
}

TEST_CASE("a wider dftracer schema keeps the evidence that it shares") {
    const auto wider = dftu_utils_test::ok(
        trace::index::register_schema(R"(id: prune_dftracer_wider
extends: dftracer
fields:
  prune_note: {type: int, path: args.prune_note}
)",
                                      "test"));
    TestEnvironment env(10);
    const Row row{"",          EVENT(R"(,"args":{"prune_note":9})"), "", "", 1,
                  Chunks::Some};
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    build_full(gz, env.dir());
    const auto read = [&](dstd::StringView schema, dstd::StringView query) {
        CAPTURE(query);
        const auto counter = dstd::make_shared<ScanCounter>();
        View v = View::from_file(
                     gz, trace::internal::determine_index_path(gz, env.dir()))
                     .duql(dstd::String(query))
                     .count_scans(counter);
        if (!schema.empty()) v = v.record_schema(dstd::String(schema));
        CHECK(dftu_utils_test::ok(v.collect().get()).num_rows() == 1);
        return counter->chunks_skipped.load();
    };
    for (const char* query : {"ts < 9", R"(name == "read" and ts < 9)"}) {
        const auto skipped = read("", query);
        CHECK(skipped > 0);
        CHECK(read(wider->id, query) == skipped);
    }
    CHECK(read("", "args.prune_note == 9") > 0);
    CHECK(read(wider->id, "args.prune_note == 9") == 0);
}

// The catalog of such a file is current and has no path.
TEST_CASE("a file with no field beside the axes is pruned") {
    dstd::String body = "[\n";
    for (int i = 0; i < FILLERS; ++i)
        dstd::fmt_append<
            "{\"ph\":1,\"pid\":1,\"tid\":1,\"ts\":{},\"dur\":{}}\n">(body, i,
                                                                     i);
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body, MEMBER_BYTES);
    trace::index::IndexerOptions o;
    o.checkpoint_size = MEMBER_BYTES;
    o.index_dir = env.dir();
    o.schema = "dftracer";
    dftu_utils_test::ok(dftu_utils_test::ok(trace::index::Indexer::open(
                                                {dstd::String(gz.str())}, o))
                            .build());
    for (const char* query : {"ts > 598", "dur > 598"}) {
        CAPTURE(query);
        const auto counter = dstd::make_shared<ScanCounter>();
        const View v =
            View::from_file(
                gz, trace::internal::determine_index_path(gz, env.dir()))
                .record_schema("dftracer")
                .duql(query)
                .count_scans(counter);
        CHECK(dftu_utils_test::ok(v.collect().get()).num_rows() == 1);
        CHECK(counter->chunks_skipped.load() > 0);
    }
}

// A key with a bracket is not a position: `a[0]` in backquotes is one key, and
// a[0] is the first item of `a`.
TEST_CASE("exists() of a bracket key asks that key") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_bracket
fields:
  prune_bracket: {type: string}
  begin: {type: int, role: time, unit: us}
  first: {type: json, path: "a[0]", optional: true, always_index: true}
)",
                                                      "test"));
    dstd::String body = "[\n";
    for (int i = 0; i < FILLERS; ++i)
        dstd::fmt_append<"{\"prune_bracket\":\"j\",\"begin\":{},{}}\n">(
            body, i, i < SPECIAL_AT ? R"("a":[1])" : R"("a[0]":"keep")");
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body, MEMBER_BYTES);
    build_full(gz, env.dir());
    for (const bool skip_pruning : {true, false}) {
        CAPTURE(skip_pruning);
        CHECK(trace_index_helpers::count_rows(gz, env.dir(), "exists(`a[0]`)",
                                              skip_pruning) ==
              FILLERS - SPECIAL_AT);
        CHECK(trace_index_helpers::count_rows(gz, env.dir(), "exists(a[0])",
                                              skip_pruning) == SPECIAL_AT);
    }
}

// The index keeps an object of many keys as one value, so it does not list the
// keys in it.
TEST_CASE("a value inside a large object keeps its chunk") {
    dftu_utils_test::ok(trace::index::register_schema(R"(id: prune_large
fields:
  prune_large: {type: string}
  begin: {type: int, role: time, unit: us}
  status: {type: int, always_index: true}
)",
                                                      "test"));
    dstd::String many;
    for (int i = 0; i < 300; ++i) many += dstd::fmt<"\"k{}\":{},">(i, i);
    const dstd::String special =
        R"({"prune_large":"j","begin":3,"status":1,"m":{"b":1}})"
        "\n"
        R"({"prune_large":"j","begin":3,"args":{)" +
        many +
        R"("status":9}})"
        "\n"
        R"({"prune_large":"j","begin":3,"m":{)" +
        many + R"("b":9}})";
    const Row row{"",
                  special.c_str(),
                  "",
                  "",
                  0,
                  Chunks::Some,
                  Phase::Events,
                  R"("prune_large":"j","begin":1,"status":2,"m":{"b":2})"};
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    const dstd::Path built = env.dir() / "built";
    const dstd::Path scanned = env.dir() / "scanned";
    build_full(gz, built);
    test_view_common::StringSink lines;
    dftu_utils_test::ok(
        View::from_file(gz, trace::internal::determine_index_path(gz, scanned))
            .phase(Phase::Any)
            .sink_json(lines)
            .get());
    for (const dstd::Path& index : {built, scanned}) {
        CAPTURE(index);
        CHECK(trace_index_helpers::count_rows(gz, index, "status > 5", false) ==
              1);
        CHECK(trace_index_helpers::count_rows(gz, index, "m.b > 5", false) ==
              1);
        CHECK(dftu_utils_test::ok(
                  View::from_file(
                      gz, trace::internal::determine_index_path(gz, index))
                      .filter(Query::from_string("m.b > 5").value())
                      .select({"begin"})
                      .collect()
                      .get())
                  .num_rows() == 1);
    }
}

// The evidence of a file without a catalog proves nothing about where a field
// is.
TEST_CASE("an index with no catalog keeps every chunk") {
    const Row row = STILL_PRUNED[2];
    TestEnvironment env(10);
    const dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(row), MEMBER_BYTES);
    build_full(gz, env.dir());
    const dstd::Path index =
        trace::internal::determine_index_path(gz, env.dir());
    CHECK(prune_candidates::of(index, gz, row.query).size() == 1);
    {
        const auto opened = dftu_utils_test::open_test_index(index);
        auto build = dftu_utils_test::rebuild_test_file(opened, gz);
        build.keep_older_copies();
        build.clear(trace::index::store::IndexExtension::Catalog);
        dftu_utils_test::commit_test_build(build);
    }
    CHECK(prune_candidates::of(index, gz, row.query).size() > 5);
}
