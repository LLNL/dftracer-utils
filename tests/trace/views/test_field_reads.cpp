// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/plain_cell_text.h>
#include <dftracer/utils/trace/views/view_source.h>
#include <trace/index/prune_candidates.h>
#include <trace/views/test_view_common.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

// A first record without the fields under test, so the file is a dftracer one.
constexpr const char* PLAIN =
    R"({"ph":1,"name":"r","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":5,"args":{"z":1}})";

enum class Mode : std::uint8_t { FirstTouch, FullIndex };
constexpr Mode MODES[] = {Mode::FirstTouch, Mode::FullIndex};

// One query over a file and its cells, rows by ';' and columns by ','.
struct Ask {
    dstd::StringView duql;
    dstd::StringView want;
};

struct Case {
    dstd::StringView name;
    // What the records at ts 10 and 20 hold past the fixed fields.
    dstd::StringView twin;
    dstd::StringView arg_only;
    dstd::Vector<Ask> asks;
};

// PLAIN, then a record for each item of `fields` past the fixed fields, at ts
// 10, 20 and on.
dstd::Path write_records(TestEnvironment& env,
                         dstd::Span<const dstd::StringView> fields) {
    const dstd::Path pfw = env.dir() / "t.pfw";
    FileOut out(pfw);
    out << PLAIN << "\n";
    int ts = 10;
    for (const dstd::StringView more : fields) {
        out << R"({"ph":1,"name":"r","cat":"POSIX","pid":1,"tid":1,"dur":5,"ts":)"
            << ts << "," << more << "}\n";
        ts += 10;
    }
    out.close();
    return gzip_pfw(pfw);
}

// Four members, so four chunks, each with one record: `b` is 5 at the root and
// the ts, 0 to 3, in the args.
dstd::Path write_chunks(TestEnvironment& env) {
    const dstd::Path gz = env.dir() / "t.pfw.gz";
    for (int i = 0; i < 4; ++i) {
        const dstd::Path pfw = env.dir() / "part.pfw";
        REQUIRE(dstd::fs::write_file(
                    pfw, dstd::fmt<R"({"ph":1,"name":"r","ts":{},"b":5,)"
                                   R"("args":{"b":{},"o":{"p":{}}}})"
                                   "\n">(i, i, i + 4))
                    .has_value());
        const dstd::Path part = gzip_pfw(pfw);
        REQUIRE(dstd::fs::append_file(gz, dstd::fs::read_file(part).value())
                    .has_value());
    }
    return gz;
}

dstd::String cells(const dataframe::DataFrame& f) {
    dstd::String out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        if (r > 0) out += ';';
        for (std::size_t c = 0; c < f.columns.size(); ++c) {
            if (c > 0) out += ',';
            const dataframe::Series s = f.columns[c].materialize();
            if (const auto text = trace::views::detail::plain_cell_text(s, r)) {
                out += *text;
                continue;
            }
            out += dstd::double_text(
                s.cast(dataframe::TypeId::Float64).data<double>()[r]);
        }
    }
    return out;
}

// Runs `run` over a fresh copy of the records, and checks that the index was
// there before (FullIndex) or that the run made it (FirstTouch). A first touch
// runs again on the same view, over the index that it left.
template <class Run>
void in_mode(Mode mode, dstd::Span<const dstd::StringView> fields, Run&& run) {
    CAPTURE(static_cast<int>(mode));
    TestEnvironment env;
    const dstd::Path gz = write_records(env, fields);
    const dstd::Path index = trace::internal::determine_index_path(gz);
    if (mode == Mode::FullIndex)
        ok(ok(trace::index::Indexer::open({dstd::String(gz.str())})).build());
    REQUIRE(ok(dstd::fs::exists(index)) == (mode == Mode::FullIndex));
    const View view = View::from_file(gz, index);
    run(view);
    CHECK(ok(dstd::fs::exists(index)));
    if (mode == Mode::FirstTouch) run(view);
}

template <class Run>
void in_mode(Mode mode, dstd::StringView twin, dstd::StringView arg_only,
             Run&& run) {
    const dstd::StringView fields[] = {twin, arg_only};
    in_mode(mode, fields, std::forward<Run>(run));
}

// The names of the columns a query leaves past those that all records share and
// the ones its first stage derives.
dstd::String shown_names(const dataframe::DataFrame& f) {
    const dstd::StringView shared[] = {"name", "cat", "pid", "tid",
                                       "dur",  "ph",  "x",   "y"};
    dstd::String out;
    for (const dstd::StringView name : f.names) {
        if (std::find(std::begin(shared), std::end(shared), name) !=
                std::end(shared) ||
            name.starts_with("args.l.") || name.starts_with("l.") ||
            name == "args.z" || name == "z")
            continue;
        if (!out.empty()) out += ',';
        out += name;
    }
    return out;
}

// The columns of `f` that are no field of the records, no arg and not in
// `added`, the names a query gives.
dstd::String other_names(const dataframe::DataFrame& f,
                         dstd::Span<const dstd::StringView> added) {
    const dstd::StringView fields[] = {"name", "cat", "pid", "tid",
                                       "ts",   "dur", "ph"};
    dstd::String out;
    for (const auto& n : f.names) {
        const dstd::StringView name = n.view();
        if (name.starts_with("args.") ||
            std::find(std::begin(fields), std::end(fields), name) !=
                std::end(fields) ||
            std::find(added.begin(), added.end(), name) != added.end())
            continue;
        if (!out.empty()) out += ',';
        out += name;
    }
    return out;
}

// Checks the columns of `f` that `names` lists against `want`. An index gives
// the scan all of its columns, so there `names` lists all that `f` shows.
void check_shown(const dataframe::DataFrame& f, Mode mode,
                 dstd::StringView names, dstd::StringView want) {
    if (mode == Mode::FullIndex) CHECK(shown_names(f) == dstd::String(names));
    dstd::Vector<dstd::String> columns;
    dstd::Vector<dstd::StringView> added{"x", "y", "z", "l.0", "l.1"};
    for (std::size_t from = 0; from < names.size();) {
        const std::size_t to = std::min(names.find(',', from), names.size());
        columns.emplace_back(names.substr(from, to - from));
        added.push_back(names.substr(from, to - from));
        from = to + 1;
    }
    CHECK(other_names(f, added) == "");
    CHECK(cells(ok(f.select(columns))) == dstd::String(want));
}

void check_case(const Case& c) {
    INFO("records: ", dstd::String(c.name));
    for (const Mode mode : MODES) {
        for (const Ask& ask : c.asks) {
            INFO("query: ", dstd::String(ask.duql));
            in_mode(mode, c.twin, c.arg_only, [&](const View& v) {
                CHECK(cells(flat_frame(v.duql(ask.duql))) ==
                      dstd::String(ask.want));
            });
        }
        // All of them in one pass, in both orders.
        for (const bool is_reversed : {false, true}) {
            dstd::Vector<Ask> asks = c.asks;
            if (is_reversed) std::reverse(asks.begin(), asks.end());
            in_mode(mode, c.twin, c.arg_only, [&](const View& v) {
                dstd::Vector<dataframe::LazyFrame> plans;
                for (const Ask& ask : asks)
                    plans.push_back(v.duql(ask.duql).lazy());
                const auto got = run(dataframe::collect_all(std::move(plans)));
                REQUIRE(got.size() == asks.size());
                for (std::size_t i = 0; i < asks.size(); ++i) {
                    INFO("query: ", dstd::String(asks[i].duql));
                    CAPTURE(is_reversed);
                    CHECK(cells(got[i]) == dstd::String(asks[i].want));
                }
            });
        }
    }
}

// Each query alone over records with `fields`, with and without the index.
void check_asks(dstd::Span<const dstd::StringView> fields,
                dstd::Span<const Ask> asks) {
    for (const Ask& ask : asks) {
        INFO("query: ", dstd::String(ask.duql));
        for (const Mode mode : MODES)
            in_mode(mode, fields, [&](const View& v) {
                CHECK(cells(flat_frame(v.duql(ask.duql))) ==
                      dstd::String(ask.want));
            });
    }
}

}  // namespace

TEST_SUITE("trace fields held at the root and in the args") {
    TEST_CASE("a scan can only filter on the value of its column") {
        using namespace trace::views::detail;
        for (const bool has_index : {false, true}) {
            CAPTURE(has_index);
            TestEnvironment env;
            const dstd::Path pfw = env.dir() / "columns.pfw";
            REQUIRE(
                dstd::fs::write_file(
                    pfw,
                    R"({"ph":"X","name":"read","cat":"POSIX","pid":2,"tid":1,"ts":10,"dur":5})"
                    "\n")
                    .has_value());
            const dstd::Path gz =
                has_index ? gzip_pfw_and_index(pfw) : gzip_pfw(pfw);
            auto plan = dstd::make_shared<ViewPlan>(*scan::from_file(gz));
            if (!has_index) {
                plan->files[0].index_path = dstd::Path();
                plan->files[0].uncompressed_size = 1024 * 1024;
                plan->files[0].checkpoint_count = 1;
            }
            const auto check = [&](dstd::String name, dataframe::Expr pred) {
                CAPTURE(name);
                const auto selected = scan::select(plan, {name});
                const auto filtered = scan::collect(selected).filter(pred);
                CHECK(run(filtered.collect()).num_rows() == 1);
                dstd::Vector<dataframe::LazyFrame> plans{
                    scan::collect(selected), filtered};
                CHECK(run(dataframe::collect_all(std::move(plans)))[1]
                          .num_rows() == 1);
                ViewSource src(selected);
                dataframe::ScanRequest req;
                req.filters.push_back(pred);
                auto result = ok(src.scan(req));
                CHECK(result.filters[0] == dataframe::Pushed::No);
                CHECK_FALSE(run(result.cursor->narrow(pred)));
                const auto batch = run(result.cursor->next(8));
                REQUIRE(batch.has_value());
                CHECK(batch->rows == 1);
            };
            check("ph", dataframe::col(0) > std::int64_t{0});
            check("io_cat", dataframe::col(0) >= std::int64_t{0});
            check("acc_pat",
                  dataframe::expr_str_pred(dataframe::StrPredOp::Like,
                                           dataframe::col(0), "0"));
            const View v = View::from_file(gz);
            CHECK(cells(flat_frame(v.duql(R"(where ph == "X" | select ts)"))) ==
                  "10");
            CHECK(cells(flat_frame(v.duql(
                      "derive y = 1 | where ph == 1 | select ts"))) == "10");
        }
    }

    TEST_CASE("a trace select can follow a filter on a fixed column") {
        for (const bool has_index : {false, true}) {
            CAPTURE(has_index);
            TestEnvironment env;
            for (const auto name : {"a.pfw", "b.pfw"}) {
                const dstd::Path pfw = env.dir() / name;
                FileOut out(pfw);
                out << PLAIN << "\n"
                    << R"({"ph":1,"name":"write","cat":"POSIX","pid":2,"tid":1,"ts":6,"dur":5,"b":5,"args":{"b":1}})"
                    << "\n";
                out.close();
                const auto gz =
                    has_index ? gzip_pfw_and_index(pfw) : gzip_pfw(pfw);
                REQUIRE(ok(dstd::fs::exists(
                            trace::internal::determine_index_path(gz))) ==
                        has_index);
            }
            const auto v = run(View::from_directory(env.dir()))
                               .select({"name", "cat", "pid", "ts"});
            const auto pred = dataframe::expr_cmp(
                dataframe::CmpOp::Eq, dataframe::col(2), dataframe::i64(2));
            CHECK(cells(flat_frame(v.filter(pred).select({"ts"}))) == "6;6");
            const auto phase = dataframe::expr_cmp(
                dataframe::CmpOp::Eq, dataframe::col(0), dataframe::i64(1));
            CHECK(cells(flat_frame(run(View::from_directory(env.dir()))
                                       .select({"ph", "ts"})
                                       .filter(phase)
                                       .select({"ts"}))) == "1;6;1;6");
            const auto both = run(View::from_directory(env.dir()))
                                  .select({"ph", "b"})
                                  .filter(phase);
            CHECK(cells(flat_frame(both.select({"b"}))) == "null;5;null;5");
            CHECK_FALSE(both.select({"args.b"}).status());
            CHECK_FALSE(both.select({"ph", "args.b"}).status());
        }
    }

    TEST_CASE("each name reads its own value") {
        const Case cases[] = {
            {"number",
             R"("b":5,"args":{"b":1})",
             R"("args":{"b":2})",
             {{"select b", "null;5;2"},
              {"select args.b", "null;1;2"},
              {"select b | distinct", "null;5;2"},
              {"select args.b | distinct", "null;1;2"},
              {"where b == 5 | select ts", "10"},
              {"where b == 1 | select ts", ""},
              {"where args.b == 1 | select ts", "10"},
              {"where args.b == 5 | select ts", ""},
              {"where b == 5 | select args.b", "1"},
              {"where args.b == 1 | select b", "5"},
              {"derive x = b | select x", "null;5;2"},
              {"derive x = args.b | select x", "null;1;2"},
              {"derive y = 1 | where b == 5 | select ts", "10"},
              {"derive y = 1 | where args.b == 1 | select ts", "10"},
              {"group name { m = max(b), s = sum(b) } | select m, s", "5,7"},
              {"group name { m = max(args.b), s = sum(args.b) } | select m, s",
               "2,3"},
              {"group b { m = sum(ts) } | sort m | select b, m",
               "null,1;5,10;2,20"},
              {"group args.b { m = sum(ts) } | sort m | select args.b, m",
               "null,1;1,10;2,20"}}},
            {"text",
             R"("b":"root","args":{"b":"arg"})",
             R"("args":{"b":"only"})",
             {{"select b", "null;root;only"},
              {"select args.b", "null;arg;only"},
              {R"(where b == "root" | select args.b)", "arg"},
              {R"(where args.b == "arg" | select b)", "root"},
              {R"(where b == "arg" | select ts)", ""},
              {"derive x = args.b | select x", "null;arg;only"},
              {R"(derive y = 1 | where args.b == "arg" | select ts)", "10"},
              {"group b { m = sum(ts) } | sort m | select b, m",
               "null,1;root,10;only,20"}}},
            {"bool",
             R"("b":true,"args":{"b":false})",
             R"("args":{"b":false})",
             {{"where b == true | select ts", "10"},
              {"where b == false | select ts", "20"},
              {"where args.b == false | select ts", "10;20"}}},
            {"list",
             R"("l":[1,2,3],"args":{"l":[9]})",
             R"("args":{"l":[7,8]})",
             {{"derive n = len(l) | select n", "null;3;2"},
              {"derive n = len(args.l) | select n", "null;1;2"},
              {"select l[0]", "null;1;7"},
              {"select args.l[0]", "null;9;7"},
              {"derive x = l[1] | select x", "null;2;8"},
              {"where any(l) == 1 | select ts", "10"},
              {"where any(l) == 9 | select ts", ""},
              {"where any(args.l) == 9 | select ts", "10"},
              {"where any(args.l) == 1 | select ts", ""},
              {"where any(l) == 1 and any(args.l) == 9 | select ts", "10"}}},
            {"list of lists",
             R"("l":[[4,8],[16]],"args":{"l":[[1]]})",
             R"("args":{"l":[[2,3]]})",
             {{"expand l as r | expand l[0] as c | select r, c",
               "null,null;[4,8],4;[4,8],8;[16],4;[16],8;[2,3],2;[2,3],3"},
              {"where any(l[0]) == 8 | select ts", "10"}}},
            {"number over a list",
             R"("b":5,"args":{"b":[1,2]})",
             R"("args":{"b":2})",
             {{"select b", "null;5;2"},
              {"select args.b[1]", "null;2;null"},
              {"where b == 5 | select ts", "10"},
              {"where any(b) == 1 | select ts", ""},
              {"where any(args.b) == 1 | select ts", "10"}}},
            {"list over a number",
             R"("b":[1,2],"args":{"b":5})",
             R"("args":{"b":2})",
             {{"select args.b", "null;5;2"},
              {"where b == 5 | select ts", ""},
              {"where any(b) == 1 | select ts", "10"},
              {"group name { s = sum(args.b) } | select s", "7"}}},
            {"object",
             R"("o":{"p":1},"args":{"o":{"p":4,"q":3}})",
             R"("args":{"o":{"p":7}})",
             {{"select o.p", "null;1;7"},
              {"select args.o.p", "null;4;7"},
              {"select o.q", "null;3;null"},
              {"derive x = args.o.p | select x", "null;4;7"},
              {"group name { s = sum(o.p) } | select s", "8"},
              {"group name { s = sum(args.o.p) } | select s", "11"}}},
            {"dotted key",
             R"("a.b":5,"args":{"a":{"b":1}})",
             R"("args":{"a.b":2})",
             {{"select a.b", "null;5;2"},
              {"select args.a.b", "null;1;2"},
              {"where a.b == 5 | select args.a.b", "1"},
              {"where args.a.b == 1 | select a.b", "5"}}},
            {"repeated key",
             R"("b":5,"b":6,"args":{"b":1,"b":3})",
             R"("args":{"b":2})",
             {{"select b", "null;5;2"},
              {"select args.b", "null;1;2"},
              {"where args.b == 1 | select b", "5"}}},
            {"id",
             R"("id":9,"args":{"id":5})",
             R"("args":{"z":6})",
             {{"select id", "null;9;null"},
              {"select args.id", "null;5;null"},
              {"where id == 9 | select args.id", "5"},
              {"where args.id == 5 | select id", "9"},
              {"where id == 5 | select ts", ""},
              {"derive x = id | select x", "null;9;null"},
              {"derive x = args.id | select x", "null;5;null"},
              {"derive y = 1 | where id == 9 | select ts", "10"},
              {"derive y = 1 | where id == 5 | select ts", ""},
              {"derive y = 1 | where args.id == 5 | select ts", "10"}}},
            {"id over a larger arg",
             R"("id":1,"args":{"id":9})",
             R"("id":2,"args":{"id":8})",
             {{"where ts > 1 | sort id | select ts", "10;20"},
              {"where ts > 1 | sort args.id | select ts", "20;10"},
              {"where ts > 1 | sort -id | select ts, id", "20,2;10,1"}}},
            {"a list in the place of the args",
             R"("args":[7])",
             R"("args":[9,{"x":3}])",
             {{"select args[0]", "null;7;9"},
              {"select args.0", "null;7;9"},
              {"select args[1].x", "null;null;3"},
              {"where args[0] == 7 | select ts", "10"},
              {"where args.0 == 7 | select ts", "10"},
              {"where args[0] == 7 | group name { n = count() } | select n",
               "1"},
              {"derive y = 1 | where args[0] == 7 | select ts", "10"},
              {"derive x = args[1].x | select x", "null;null;3"},
              {"group args[0] { m = sum(ts) } | sort m | select args[0], m",
               "null,1;7,10;9,20"}}},
            {"a list of lists in the place of the args",
             R"("args":[[1,2]])",
             R"("args":[[3]])",
             {{"where any(args[0]) == 1 | select ts", "10"},
              {"where any(args[0]) == 3 | select ts", "20"},
              {"select args[0][1]", "null;2;null"}}},
            {"a root number beside list args",
             R"("0":5,"args":[7])",
             R"("args":[9])",
             {{"select args[0]", "null;7;9"},
              {"where args[0] == 5 | select ts", ""},
              {"where args[0] == 7 | select ts", "10"}}},
            {"an object with number keys at the root",
             R"("tags":{"0":"slow"},"args":{"z":1})",
             R"("tags":["slow"])",
             {{R"(where any(tags) == "slow" | select ts)", "20"},
              {R"(derive y = 1 | where any(tags) == "slow" | select ts)", "20"},
              {"derive n = len(tags) | select n", "null;null;1"}}},
            {"an object with number keys over a list arg",
             R"("t":{"0":"slow"},"args":{"t":["slow"]})",
             R"("args":{"t":["slow"]})",
             {{R"(where any(t) == "slow" | select ts)", "20"},
              {R"(where any(args.t) == "slow" | select ts)", "10;20"}}},
            {"a key named args in the args",
             R"("args":{"args":[1]})",
             R"("args":{"args":[2]})",
             {{"where args.args[0] == 1 | select ts", "10"},
              {"select args.args[0]", "null;1;2"}}},
        };
        for (const Case& c : cases) check_case(c);
    }

    TEST_CASE("a pass of one kind of query reads each name") {
        // No plain select is in the pass, whose names would capture for the
        // others.
        const Case cases[] = {
            {"sums",
             R"("b":5,"args":{"b":1})",
             R"("args":{"b":2})",
             {{"group name { s = sum(b) } | select s", "7"},
              {"group name { s = sum(args.b) } | select s", "3"}}},
            {"other aggregates",
             R"("b":5,"args":{"b":1})",
             R"("args":{"b":2})",
             {{"group name { m = max(b) } | select m", "5"},
              {"group name { m = min(b) } | select m", "2"},
              {"group name { m = mean(b) } | select m", "3.5"},
              {"group name { u = count_distinct(b) } | select u", "2"},
              {"group name { q = quantile(b, 0.99) } | derive r = round(q) | "
               "select r",
               "5"},
              {"group name { m = max(args.b) } | select m", "2"}}},
            {"group keys",
             R"("b":5,"args":{"b":1})",
             R"("args":{"b":2})",
             {{"group b { m = sum(ts) } | sort m | select b, m",
               "null,1;5,10;2,20"},
              {"group args.b { m = sum(ts) } | sort m | select args.b, m",
               "null,1;1,10;2,20"}}},
            {"counts of a filter",
             R"("b":5,"args":{"b":1})",
             R"("args":{"b":5})",
             {{"where b == 5 | group name { n = count() } | select n", "2"},
              {"where args.b == 5 | group name { n = count() } | select n",
               "1"},
              {"where args.b == 1 | group name { n = count() } | select n",
               "1"}}},
            {"id",
             R"("id":9,"args":{"id":5})",
             R"("args":{"id":7})",
             {{"derive x = id | select x", "null;9;7"},
              {"derive y = 1 | where id == 9 | select ts", "10"},
              {"derive y = 1 | where args.id == 5 | select ts", "10"},
              {"where ts > 1 | sort id | select ts", "20;10"},
              {"where ts > 1 | sort args.id | select ts", "10;20"},
              {"group name { s = sum(id) } | select s", "16"},
              {"group name { s = sum(args.id) } | select s", "12"}}},
            {"args that are a list",
             R"("args":[5,{"p":4}])",
             R"("args":[7])",
             {{"group args[0] { m = sum(ts) } | sort m | select m", "1;10;20"},
              {"group name { s = sum(args[0]) } | select s", "12"},
              {"group name { s = sum(args[1].p) } | select s", "4"},
              {"derive x = args[0] | select x", "null;5;7"},
              {"derive y = 1 | where args[0] == 7 | select ts", "20"}}},
        };
        for (const Case& c : cases) check_case(c);
    }

    TEST_CASE("a root value that is null or empty hides the arg") {
        for (const char* held : {"null", "{}", "[]"}) {
            const dstd::String twin =
                dstd::fmt<R"("b":{},"args":{})">(held, R"({"b":1})");
            check_case({held,
                        twin.c_str(),
                        R"("args":{"b":2})",
                        {{"select b", "null;null;2"},
                         {"select args.b", "null;1;2"},
                         {"where b == 1 | select ts", ""},
                         {"where args.b == 1 | select ts", "10"},
                         {"derive y = 1 | where b == 1 | select ts", ""},
                         {"derive x = b | select x", "null;null;2"},
                         {"derive x = args.b | select x", "null;1;2"},
                         {"group name { s = sum(b) } | select s", "2"},
                         {"group b { n = count() } | sort n | select b, n",
                          "2,1;null,2"}}});
        }
    }

    TEST_CASE("a scan with no index reads each name") {
        using namespace trace::views::detail;
        TestEnvironment env;
        const dstd::StringView fields[] = {
            R"("b":5,"l":[1,2],"id":9,"args":{"b":1,"l":[8],"id":3})",
            R"("args":{"b":2})"};
        const dstd::Path gz = write_records(env, fields);
        const dstd::Path index = trace::internal::determine_index_path(gz);
        const auto read = [&](dstd::Vector<dstd::String> select,
                              dstd::StringView filter) {
            auto bare =
                dstd::make_shared<ViewPlan>(*scan::from_file(gz, index));
            // With no index path the plan prunes by nothing.
            for (ViewFile& file : bare->files) {
                file.index_path = dstd::Path();
                file.uncompressed_size = 1024 * 1024;
                file.checkpoint_count = 1;
            }
            scan::ScanPlan plan = scan::select(bare, std::move(select));
            if (!filter.empty())
                plan = scan::filter(plan, ok(duql::Query::from_string(filter)));
            auto scans = dstd::make_shared<ScanCounter>();
            const auto got =
                run(scan::collect_frame(scan::count_scans(plan, scans)));
            CHECK(scans->chunks_scanned.load() == 1);
            CHECK(scans->chunks_skipped.load() == 0);
            return cells(got);
        };
        CHECK(read({"b"}, "") == "null;5;2");
        CHECK(read({"args.b"}, "") == "null;1;2");
        CHECK(read({"b", "ts"}, "args.b == 1") == "5,10");
        CHECK(read({"args.b", "ts"}, "b == 5") == "1,10");
        CHECK(read({"id"}, "args.id == 3") == "9");
        CHECK(read({"args.id"}, "id == 9") == "3");
        CHECK(read({"l[0]"}, "any(args.l) == 8") == "1");
        CHECK(read({"args.l[0]"}, "any(l) == 1") == "8");
        CHECK(read({"ts"}, "any(l) == 8") == "");
    }

    TEST_CASE("view terminals read each name") {
        const char* twin = R"("b":5,"args":{"b":1})";
        const char* arg_only = R"("args":{"b":2})";
        const dstd::Vector<AggSpec> last{{AggOp::Max, "ts", "m"}};
        for (const Mode mode : MODES) {
            const auto groups = [&](const GroupKey& key) {
                dstd::String got;
                in_mode(mode, twin, arg_only, [&](const View& v) {
                    got = cells(run(v.group_by({key})
                                        .agg(last)
                                        .lazy()
                                        .sort_by("m")
                                        .collect()));
                });
                return got;
            };
            CHECK(groups(GroupKey::field("b")) == "null,1;5,10;2,20");
            CHECK(groups(GroupKey::field("args.b")) == "null,1;1,10;2,20");
            CHECK(groups(GroupKey::of_arg("b")) == "null,1;1,10;2,20");
        }
    }

    TEST_CASE("an aggregate alone reads its own value") {
        const struct {
            AggSpec spec;
            dstd::StringView want;
        } cases[] = {
            {{AggOp::Sum, "b", "v"}, "7"},
            {{AggOp::Sum, "args.b", "v"}, "3"},
            {{AggOp::Min, "b", "v"}, "2"},
            {{AggOp::Max, "b", "v"}, "5"},
            {{AggOp::Max, "args.b", "v"}, "2"},
            {{AggOp::Mean, "b", "v"}, "3.5"},
            {{AggOp::ArgMax, "ts", "v", "b"}, "10"},
            {{AggOp::ArgMax, "ts", "v", "args.b"}, "20"},
            {{AggOp::SetUnion, "t", "v"}, "only\x1eroot"},
            {{AggOp::SetUnion, "args.t", "v"}, "arg\x1eonly"},
            {{AggOp::Sum, "id", "v"}, "9"},
            {{AggOp::Sum, "args.id", "v"}, "7"},
            {{AggOp::Max, "args.offset", "v"}, "20"},
            {{AggOp::Sum, "args.offset", "v"}, "30"},
        };
        for (const auto& c : cases) {
            INFO("op ", static_cast<int>(c.spec.op), " of ", c.spec.field,
                 " by ", c.spec.by);
            for (const Mode mode : MODES)
                in_mode(mode,
                        R"("b":5,"t":"root","id":9,"offset":50,)"
                        R"("args":{"b":1,"t":"arg","id":7,"offset":20})",
                        R"("args":{"b":2,"t":"only","offset":10})",
                        [&](const View& v) {
                            const auto sums =
                                v.group_by({GroupKey::name()}).agg({c.spec});
                            const auto got = [&] {
                                const auto f = ok(sums.collect().get());
                                const dstd::String names[] = {"v"};
                                return cells(ok(f.select(names)));
                            };
                            CHECK(got() == dstd::String(c.want));
                            // Again, from what the first run stored.
                            CHECK(got() == dstd::String(c.want));
                        });
        }
    }

    TEST_CASE("a pipeline that keeps every column reads each name") {
        const struct {
            dstd::StringView duql;
            dstd::StringView column;
            dstd::StringView want;
        } cases[] = {
            {"derive x = id", "x", "null;1;2"},
            {"derive x = args.id", "x", "null;9;8"},
            {"derive x = b", "x", "null;1;2"},
            {"derive y = 1 | where id == 1", "ts", "10"},
            {"derive y = 1 | where id == 9", "ts", ""},
            {"derive y = 1 | where args.id == 9", "ts", "10"},
            {"where ts > 1 | sort id", "ts", "10;20"},
            {"where ts > 1 | sort args.id", "ts", "20;10"},
            {"where ts > 1 | sort b", "ts", "10;20"},
        };
        for (const auto& c : cases) {
            INFO("query: ", dstd::String(c.duql));
            for (const Mode mode : MODES)
                in_mode(
                    mode, R"("id":1,"b":1,"args":{"id":9,"b":9})",
                    R"("id":2,"b":2,"args":{"id":8,"b":8})",
                    [&](const View& v) {
                        const dstd::String names[] = {dstd::String(c.column)};
                        const auto f = flat_frame(v.duql(c.duql));
                        // A frame of no rows may hold no columns.
                        CHECK((f.num_rows() == 0
                                   ? dstd::String()
                                   : cells(ok(f.select(names)))) ==
                              dstd::String(c.want));
                    });
        }
    }

    TEST_CASE("a pipeline that keeps every column keeps the arg") {
        const dstd::String columns[] = {"ts", "args.id", "args.b"};
        const struct {
            dstd::StringView duql;
            dstd::StringView want;
        } cases[] = {
            {"derive x = id", "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b", "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b, y = id", "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b, y = args.b",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive y = 1 | where b == 2", "10,9,7"},
            {"derive y = 1 | where b == 7", ""},
            {"derive x = b | where args.b == 7", "10,9,7"},
            {"derive x = id | where args.id == 5 and id == 5", "20,5,6"},
            {"where ts > 1 and ts < 30 | sort b", "10,9,7;20,5,6"},
            {"where ts > 1 and ts < 30 | sort -id", "20,5,6;10,9,7"},
            {"where ts > 1 and ts < 30 | sort args.b, b", "20,5,6;10,9,7"},
            {"window name sort ts { p = lag(b) }",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b | drop b", "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b | derive b = 3",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b | rename c = b",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"derive x = b | rename b = x",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
            {"sort b | distinct | sort ts",
             "1,null,null;10,9,7;20,5,6;30,null,null"},
        };
        for (const auto& c : cases) {
            INFO("query: ", dstd::String(c.duql));
            for (const Mode mode : MODES)
                in_mode(mode, R"("id":1,"b":2,"args":{"id":9,"b":7})",
                        R"("args":{"id":5,"b":6}})"
                        "\n"
                        R"({"ph":1,"name":"r","ts":30,"dur":5,"id":4,"b":8)",
                        [&](const View& v) {
                            const auto f = flat_frame(v.duql(c.duql));
                            const dstd::StringView added[] = {"b", "c", "p",
                                                              "x", "y"};
                            CHECK(other_names(f, added) == "");
                            CHECK((f.num_rows() == 0
                                       ? dstd::String()
                                       : cells(ok(f.select(columns)))) ==
                                  dstd::String(c.want));
                        });
        }
    }

    TEST_CASE("each name reads its own value in later stages") {
        for (const Mode mode : MODES)
            in_mode(mode, R"("b":5,"args":{"b":1})", R"("args":{"b":2})",
                    [&](const View& v) {
                        const dstd::String names[] = {"x", "y", "z"};
                        const auto f =
                            flat_frame(v.duql("derive x = b, y = args.b | "
                                              "derive z = b - args.b"));
                        CHECK(cells(ok(f.select(names))) ==
                              "null,null,null;5,1,4;2,2,0");
                    });
    }

    TEST_CASE("a stage after an open pipeline reads each name apart") {
        const struct {
            dstd::StringView duql;
            dstd::StringView column;
            dstd::StringView want;
        } cases[] = {
            {"derive y = args.b | sort -b | take 1", "ts", "10"},
            {"derive y = args.b | sort -args.b | take 1", "ts", "20"},
            {"derive y = args.b | where b == 5", "ts", "10"},
            {"derive y = args.b, x = b | where b == 1", "ts", ""},
            {"derive y = args.b | window name sort ts { p = lag(b) }", "p",
             "null;null;5"},
            {"derive y = b | window name sort ts { p = max(args.b) }", "p",
             "2;2;2"},
            {"derive y = 1 | group name { s = sum(b) }", "s", "7"},
            {"derive y = 1 | group name { s = sum(args.b) }", "s", "3"},
            {"let r = where ts == 10 | derive q = args.b; "
             "derive y = b | union r | where ts == 10",
             "args.b", "1;1"},
            {"let r = where ts == 10; derive y = b | union r | "
             "derive z = b | where ts == 20",
             "z", "2"},
            {"derive y = args.b | derive b = 3", "b", "3;3;3"},
            {"derive y = args.b, x = b | derive b = 3", "args.b", "null;1;2"},
            {"derive y = args.b, x = b | derive b = 3", "b", "3;3;3"},
            {"derive y = args.b, x = b | rename b = y", "b", "null;1;2"},
        };
        for (const auto& c : cases) {
            INFO("query: ", dstd::String(c.duql));
            for (const Mode mode : MODES)
                in_mode(
                    mode, R"("b":5,"args":{"b":1})", R"("args":{"b":2})",
                    [&](const View& v) {
                        const auto f = flat_frame(v.duql(c.duql));
                        const dstd::String names[] = {dstd::String(c.column)};
                        CHECK((f.num_rows() == 0
                                   ? dstd::String()
                                   : cells(ok(f.select(names)))) ==
                              dstd::String(c.want));
                    });
        }
    }

    TEST_CASE("each stage keeps the root value and the arg of a name apart") {
        const dstd::StringView fields[] = {
            R"("b":5,"l":[7],"args":{"b":1,"l":[8,9]})", R"("args":{"b":2})",
            R"("b":7)"};
        const dstd::StringView before[] = {"derive x = b | ",
                                           "derive y = args.b | ",
                                           "derive x = b, y = args.b | "};
        const struct {
            dstd::StringView side;
            dstd::StringView stages;
            // The columns left.
            dstd::StringView names;
            dstd::StringView want;
        } rows[] = {
            {"", "derive b = 9 | derive zb = b, za = args.b",
             "ts,args.b,b,zb,za",
             "1,null,9,9,null;10,1,9,9,1;20,2,9,9,2;30,null,9,9,nu"
             "ll"},
            {"", "derive c = b - args.b | derive zb = b, za = args.b",
             "ts,args.b,c,zb,za",
             "1,null,null,null,null;10,1,4,5,1;20,2,0,2,2;30,null,"
             "null,7,null"},
            {"", "derive b = 9 | drop b | derive zb = b, za = args.b",
             "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"", "drop b | derive zb = b, za = args.b", "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"", "drop args.b | derive zb = b", "ts,zb",
             "1,null;10,5;20,2;30,7"},
            {"", "drop ts | derive zb = b, za = args.b", "args.b,zb,za",
             "null,null,null;1,5,1;2,2,2;null,7,null"},
            {"", "rename c = args.b | derive zb = b", "ts,c,zb",
             "1,null,null;10,1,5;20,2,2;30,null,7"},
            {"", "rename c = b | derive zb = b, za = args.b", "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"",
             "derive b = 9 | rename c = b | derive zb = b, za = ar"
             "gs.b",
             "ts,args.b,c,zb,za",
             "1,null,9,null,null;10,1,9,5,1;20,2,9,2,2;30,null,9,7"
             ",null"},
            {"", "rename b = ts | derive zb = b, za = args.b", "b,args.b,zb,za",
             "1,null,1,null;10,1,10,1;20,2,20,2;30,null,30,null"},
            {"", "sort -b | derive zb = b, za = args.b", "ts,args.b,zb,za",
             "30,null,7,null;10,1,5,1;20,2,2,2;1,null,null,null"},
            {"", "sort -args.b, ts | derive zb = b, za = args.b",
             "ts,args.b,zb,za",
             "20,2,2,2;10,1,5,1;1,null,null,null;30,null,7,null"},
            {"", "where b > 2 | derive zb = b, za = args.b", "ts,args.b,zb,za",
             "10,1,5,1;30,null,7,null"},
            {"", "where args.b > 1 | derive zb = b, za = args.b",
             "ts,args.b,zb,za", "20,2,2,2"},
            {"",
             "where b == 5 or args.b == 2 | derive zb = b, za = ar"
             "gs.b",
             "ts,args.b,zb,za", "10,1,5,1;20,2,2,2"},
            {"", "distinct | sort ts | derive zb = b, za = args.b",
             "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"", "take 3 | derive zb = b, za = args.b", "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2"},
            {"", "sample 4 | sort ts | derive zb = b, za = args.b",
             "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"", "take 1 by b | sort ts | derive zb = b, za = args.b",
             "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"", "distinct | select ts, b | derive zb = b | sort ts", "ts,b,zb",
             "1,null,null;10,5,5;20,2,2;30,7,7"},
            {"",
             "distinct | select ts, args.b | derive za = args.b | "
             "sort ts",
             "ts,args.b,za", "1,null,null;10,1,1;20,2,2;30,null,null"},
            {"",
             "distinct | select ts, b, args.b | derive zb = b, za "
             "= args.b | sort ts",
             "ts,b,args.b,zb,za",
             "1,null,null,null,null;10,5,1,5,1;20,2,2,2,2;30,7,nul"
             "l,7,null"},
            {"", "distinct | group name { s = sum(b) }", "s", "14"},
            {"", "distinct | group name { s = sum(args.b) }", "s", "3"},
            {"", "distinct | agg { s = sum(b) }", "s", "14"},
            {"", "distinct | agg { s = sum(args.b) }", "s", "3"},
            {"",
             "distinct | where b > 2 | group b { n = count() } | s"
             "ort b",
             "b,n", "5,1;7,1"},
            {"",
             "distinct | where args.b > 0 | group args.b { n = cou"
             "nt() } | sort args.b",
             "args.b,n", "1,1;2,1"},
            {"", "group name { s = sum(b), a = sum(args.b) }", "s,a", "14,3"},
            {"", "distinct | bucket 100 | agg { s = sum(b) }", "bucket,s",
             "0,14"},
            {"", "distinct | bucket 100 | agg { s = sum(args.b) }", "bucket,s",
             "0,3"},
            {"",
             "window name sort ts { p = lag(b), a = lag(args.b) } "
             "| derive zb = b, za = args.b",
             "ts,args.b,p,a,zb,za",
             "1,null,null,null,null,null;10,1,null,null,5,1;20,2,5"
             ",1,2,2;30,null,2,2,7,null"},
            {"",
             "session name gap 100 as g | derive zb = b, za = args"
             ".b",
             "ts,args.b,g,zb,za",
             "1,null,1,null,null;10,1,1,5,1;20,2,1,2,2;30,null,1,7"
             ",null"},
            {"",
             "distinct | pivot name in [\"r\"] { n = sum(b) } | so"
             "rt ts",
             "ts,n.r", "1,null;10,5;20,2;30,7"},
            {"",
             "distinct | pivot name in [\"r\"] { n = sum(args.b) }"
             " | sort ts",
             "ts,n.r", "1,null;10,1;20,2;30,null"},
            {"",
             "drop ts | distinct | pivot name in [\"r\"] { n = cou"
             "nt() } | where b > 0 | sort b",
             "b,n.r", "2,1;5,1;7,1"},
            {"", "unpivot b as k, v", "ts,k,v",
             "1,b,null;10,b,5;20,b,2;30,b,7"},
            {"", "unpivot args.b as k, v | derive zb = b", "ts,k,v,zb",
             "1,args.b,null,null;10,args.b,1,5;20,args.b,2,2;30,ar"
             "gs.b,null,7"},
            {"", "unpivot dur as k, v | derive zb = b, za = args.b",
             "ts,args.b,k,v,zb,za",
             "1,null,dur,5,null,null;10,1,dur,5,5,1;20,2,dur,5,2,2"
             ";30,null,dur,5,7,null"},
            {"", "expand b as e", "ts,e", "1,null;10,null;20,null;30,null"},
            {"", "expand args.b as e | derive zb = b", "ts,e,zb",
             "1,null,null;10,null,5;20,null,2;30,null,7"},
            {"",
             "expand l as e | derive zb = b, za = args.b "
             "| drop args.b",
             "ts,e,zb,za",
             "1,null,null,null;10,7,5,1;20,null,2,2;30,null,7,null"},
            {"",
             "expand args.l as e | derive zb = b, za = args.b "
             "| drop args.b",
             "ts,e,zb,za",
             "1,null,null,null;10,8,5,1;10,9,5,1;20,null,2,2;"
             "30,null,7,null"},
            {"let t = select ts, w = pid; ",
             "lookup t on ts | derive zb = b, za = args.b", "ts,args.b,w,zb,za",
             "1,null,1,null,null;10,1,1,5,1;20,2,1,2,2;30,null,1,7"
             ",null"},
            {"let t = select ts, b = dur; ",
             "lookup t on ts | derive zb = b, za = args.b", "ts,args.b,b,zb,za",
             "1,null,5,5,null;10,1,5,5,1;20,2,5,5,2;30,null,5,5,nu"
             "ll"},
            {"let t = select k = b, w = ts; ",
             "lookup t on b == k | derive zb = b, za = args.b",
             "ts,args.b,w,zb,za",
             "1,null,null,null,null;10,1,10,5,1;20,2,20,2,2;30,nul"
             "l,30,7,null"},
            {"let t = select k = args.b, w = ts; ",
             "lookup t on args.b == k | derive zb = b, za = args.b",
             "ts,args.b,w,zb,za",
             "1,null,null,null,null;10,1,10,5,1;20,2,20,2,2;30,nul"
             "l,null,7,null"},
            {"let t = where ts < 15 | select u = ts, w = pid; ",
             "lookup t on ts == u inner | derive zb = b, za = args"
             ".b",
             "ts,args.b,w,zb,za", "1,null,1,null,null;10,1,1,5,1"},
            {"let t = where ts < 15 | select u = ts, w = pid; ",
             "lookup t on ts == u anti | derive zb = b, za = args."
             "b",
             "ts,args.b,zb,za", "20,2,2,2;30,null,7,null"},
            {"let t = where ts < 15 | select u = ts, w = pid; ",
             "lookup t on ts == u into m | drop m | derive zb = b,"
             " za = args.b",
             "ts,args.b,zb,za",
             "1,null,null,null;10,1,5,1;20,2,2,2;30,null,7,null"},
            {"let t = where ts < 15 | select u = ts, p = name, w ="
             " pid; ",
             "lookup t on name == p asof ts == u | derive zb = b, "
             "za = args.b",
             "ts,args.b,w,zb,za",
             "1,null,1,null,null;10,1,1,5,1;20,2,1,2,2;30,null,1,7"
             ",null"},
            {"let t = where ts < 15 | select u = ts, p = name, b ="
             " dur; ",
             "lookup t on name == p asof ts == u | derive zb = b, "
             "za = args.b",
             "ts,args.b,b,zb,za",
             "1,null,5,5,null;10,1,5,5,1;20,2,5,5,2;30,null,5,5,nu"
             "ll"},
            {"let t = where ts > 5 | select b, w = ts; ",
             "derive w = b -> t.w | derive zb = b, za = args.b",
             "ts,args.b,w,zb,za",
             "1,null,null,null,null;10,1,10,5,1;20,2,20,2,2;30,nul"
             "l,30,7,null"},
            {"let t = where ts == 10 | derive q = args.b; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,q,zb,za",
             "1,null,null,null,null;10,1,null,5,1;20,2,null,2,2;30"
             ",null,null,7,null;10,1,1,1,1"},
            {"let t = where ts == 10 | derive q = args.b; ",
             "union t | union t | derive zb = b, za = args.b",
             "ts,args.b,q,zb,za",
             "1,null,null,null,null;10,1,null,5,1;20,2,null,2,2;30"
             ",null,null,7,null;10,1,1,1,1;10,1,1,1,1"},
            {"let t = where ts == 20 | derive q = args.b; ",
             "where ts == 10 | union t | derive zb = b, za = args."
             "b",
             "ts,args.b,q,zb,za", "10,1,null,5,1;20,2,2,2,2"},
            {"let t = where ts == 10 | derive q = b; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,q,zb,za",
             "1,null,null,null,null;10,1,null,5,1;20,2,null,2,2;30"
             ",null,null,7,null;10,1,5,1,1"},
            {"let t = where ts == 10 | derive q = args.b, b = 9 | "
             "drop q; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,b,zb,za",
             "1,null,null,null,null;10,1,null,null,1;20,2,null,nul"
             "l,2;30,null,null,null,null;10,1,9,9,1"},
            {"let t = where ts == 10 | select ts, b = 9; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,b,zb,za",
             "1,null,null,null,null;10,1,null,null,1;20,2,null,nul"
             "l,2;30,null,null,null,null;10,null,9,9,null"},
            {"let t = where ts == 10 | select ts, b = \"tag\"; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,b,zb,za",
             "1,null,null,null,null;10,1,null,null,1;20,2,null,nul"
             "l,2;30,null,null,null,null;10,null,tag,tag,null"},
            {"let t = where ts == 10 | distinct | select ts, b; ",
             "union t | derive zb = b, za = args.b", "ts,args.b,b,zb,za",
             "1,null,null,null,null;10,1,null,null,1;20,2,null,nul"
             "l,2;30,null,null,null,null;10,null,5,5,null"},
        };
        for (const auto& row : rows) {
            for (const Mode mode : MODES) {
                dstd::Vector<dstd::String> queries;
                for (const dstd::StringView first : before)
                    queries.push_back(
                        dstd::fmt<"{}{}{}">(row.side, first, row.stages));
                for (const dstd::String& query : queries) {
                    INFO("query: ", query);
                    in_mode(mode, fields, [&](const View& v) {
                        check_shown(flat_frame(v.duql(query)), mode, row.names,
                                    row.want);
                    });
                }
                in_mode(mode, fields, [&](const View& v) {
                    dstd::Vector<dataframe::LazyFrame> plans;
                    for (const dstd::String& query : queries)
                        plans.push_back(v.duql(query).lazy());
                    const auto got =
                        run(dataframe::collect_all(std::move(plans)));
                    REQUIRE(got.size() == queries.size());
                    for (std::size_t i = 0; i < got.size(); ++i) {
                        INFO("in one pass: ", queries[i]);
                        check_shown(got[i], mode, row.names, row.want);
                    }
                });
            }
        }
    }

    TEST_CASE("a name reads the keys and values of the object it holds") {
        const dstd::StringView fields[] = {
            R"("o":{"c":2,"d":3},"p":{"c":5},"args":{"o":{"e":4}})",
            R"("args":{"o":{"c":6,"e":7},"q":{"c":8}})"};
        const struct {
            dstd::StringView call;
            dstd::StringView want;
        } cases[] = {
            {"keys(o)", "null,null,null;c,d,null;c,e,null"},
            {"values(o)", "null,null,null;2,3,null;6,7,null"},
            {"keys(args.o)", "null,null,null;e,null,null;c,e,null"},
            {"values(args.o)", "null,null,null;4,null,null;6,7,null"},
            {"keys(p)", "null,null,null;c,null,null;null,null,null"},
            {"values(p)", "null,null,null;5,null,null;null,null,null"},
            {"keys(args.p)", "null,null,null;null,null,null;null,null,null"},
            {"keys(q)", "null,null,null;null,null,null;c,null,null"},
            {"values(args.q)", "null,null,null;null,null,null;8,null,null"},
            {"keys(args)", "z,null,null;o,null,null;o,q,null"},
        };
        // The first three items of each row's list.
        const auto items = [](const dataframe::DataFrame& f) {
            const dstd::StringView added[] = {"k", "x"};
            CHECK(other_names(f, added) == "");
            const auto at = f.column_index("k");
            REQUIRE(at >= 0);
            const dataframe::Series k =
                f.columns[static_cast<std::size_t>(at)].materialize();
            dataframe::DataFrame out;
            for (std::int64_t item = 0; item < 3; ++item) {
                out.names.emplace_back(dstd::to_string(item));
                out.columns.push_back(k.type() == dataframe::TypeId::List
                                          ? k.list_get(item)
                                          : k.share());
            }
            return cells(out);
        };
        for (const auto& c : cases)
            for (const dstd::StringView before : {"", "derive x = b | "})
                for (const dstd::StringView after :
                     {"", " | select ts, k", " | sort ts | drop dur"})
                    for (const Mode mode : MODES) {
                        const dstd::String query =
                            dstd::fmt<"{}derive k = {}{}">(before, c.call,
                                                           after);
                        INFO("query: ", query);
                        in_mode(mode, fields, [&](const View& v) {
                            CHECK(items(flat_frame(v.duql(query))) ==
                                  dstd::String(c.want));
                        });
                    }
    }

    TEST_CASE("a closed pipeline reads each name apart") {
        check_case(
            {"numbers",
             R"("id":9,"b":5,"args":{"id":3,"b":1})",
             R"("args":{"id":4,"b":2})",
             {{"select ts, x = id + 0, a = args.id, w = foo",
               "1,null,null,null;10,9,3,null;20,4,4,null"},
              {"derive y = 1 | select ts, x = b, a = args.b, w = id",
               "1,null,null,null;10,5,1,9;20,2,2,4"},
              {"derive y = 1 | select ts, x = b, a = args.b",
               "1,null,null;10,5,1;20,2,2"},
              {"derive y = 1 | select ts, x = b, w = foo",
               "1,null,null;10,5,null;20,2,null"},
              {"derive x = b | drop args.b | select ts, x, z = b",
               "1,null,null;10,5,5;20,2,2"},
              {"derive x = b | rename c = args.b | select ts, c, z = b",
               "1,null,null;10,1,5;20,2,2"},
              {"derive y = 1 | group name { s = sum(b), a = sum(args.b) } | "
               "select s, a",
               "7,3"},
              {"derive y = 1 | sort -args.b, ts | select ts, b",
               "20,2;10,5;1,null"},
              {R"(derive x = b | pivot name in ["r"] { n = count() } | )"
               "sort ts | select ts, b, x",
               "1,null,null;10,5,5;20,2,2"},
              {R"(derive x = b, y = args.b | pivot name in ["r"] )"
               "{ n = count() } | sort ts | select ts, b, y",
               "1,null,null;10,5,1;20,2,2"}}});
        const dstd::StringView fields[] = {
            R"("id":9,"b":5,"args":{"id":3,"b":1})",
            R"("args":{"id":4,"b":2})"};
        // An expand takes both columns of the name it reads.
        for (const dstd::StringView field : {"b", "args.b"})
            for (const Mode mode : MODES)
                in_mode(mode, fields, [&](const View& v) {
                    const View left = v.duql(
                        dstd::fmt<"derive x = b, y = args.b | expand b as e | "
                                  "derive z = {}">(field));
                    const auto done = left.status();
                    REQUIRE_FALSE(done.has_value());
                    CHECK(done.error().message().find(
                              dstd::fmt<"has no column '{}'">(field)) !=
                          dstd::String::npos);
                    CHECK(cells(flat_frame(v.duql("select ts"))) == "1;10;20");
                });
        // The values of all args, one of which has the name of a root value.
        const Ask values[] = {
            {"derive x = b, v = values(args) | select ts, x, n = len(v), "
             "p = v[0], q = v[1]",
             "1,null,1,1,null;10,5,2,1,3;20,2,2,2,4"}};
        in_mode(Mode::FullIndex, fields, [&](const View& v) {
            CHECK(cells(flat_frame(v.duql(values[0].duql))) ==
                  dstd::String(values[0].want));
        });
    }

    TEST_CASE("an object at the root hides the arg of its name") {
        const dstd::StringView held[] = {
            R"("o":{"c":2,"d":3},"args":{"o":{"e":4}})",
            R"("o":{},"args":{"o":{"e":5}})",
            R"("o":null,"args":{"o":{"e":6}})",
            R"("args":{"o":{"e":7}})",
            R"("o":[8,9],"args":{"o":{"e":1}})",
            R"("o":3,"args":{"o":{"e":2}})"};
        // An event with an empty object has 0 keys in a scan filter and an
        // unknown list after the scan.
        const Ask asks[] = {
            {"where len(keys(o)) == 2 | select ts", "10"},
            {"derive k = keys(o) | where len(k) == 2 | select ts", "10"},
            {"where len(keys(o)) == 1 | select ts", "40"},
            {"derive k = keys(o) | where len(k) == 1 | select ts", "40"},
            {"derive k = values(o) | expand k as e | select ts, e",
             "1,null;10,2;10,3;20,null;30,null;40,7;50,null;60,null"},
            {"derive k = keys(o), x = o.e | expand k as e | select ts, x, e",
             "1,null,null;10,4,c;10,4,d;20,5,null;30,6,null;40,7,e;50,1,null;"
             "60,2,null"},
            {"derive k = keys(o), j = keys(args.o) | expand j as e | "
             "where ts > 1 | select ts, n = len(k), e",
             "10,2,e;20,null,e;30,null,e;40,1,e;50,null,e;60,null,e"},
            {"derive y = 1 | derive k = keys(o) | drop ts | where len(k) > 0 "
             "| expand k as e | select e",
             "c;d;e"},
        };
        check_asks(held, asks);
        for (const dstd::StringView none : {held[1], held[2]}) {
            const dstd::StringView fields[] = {none, held[3]};
            const Ask only[] = {
                {"where len(keys(o)) == 1 | select ts", "20"},
                {"derive k = keys(o) | where len(k) == 1 | select ts", "20"}};
            check_asks(fields, only);
        }
        for (const dstd::StringView none :
             {R"("b":{},"args":{"b":1})", R"("b":[],"args":{"b":1})",
              R"("b":null,"args":{"b":1})"}) {
            const dstd::StringView fields[] = {none, R"("args":{"b":2})"};
            const Ask only[] = {
                {"where b == 1 | select ts", ""},
                {"derive x = b | select ts, x, a = args.b",
                 "1,null,null;10,null,1;20,2,2"},
                {"select ts, b", "1,null;10,null;20,2"},
                {"derive y = 1 | where b > 0 | select ts", "20"}};
            check_asks(fields, only);
        }
        const dstd::StringView dotted[] = {R"("o.c":5,"args":{"o":{"e":4}})",
                                           R"("args":{"o":{"e":7,"c":8}})"};
        const Ask flat[] = {
            {"where len(keys(o)) == 1 | select ts", "10"},
            {"derive k = keys(o) | expand k as e | select ts, e",
             "1,null;10,e;20,c;20,e"},
            {"derive v = values(o) | expand v as e | select ts, e",
             "1,null;10,4;20,8;20,7"}};
        check_asks(dotted, flat);
    }

    TEST_CASE("a stage that maps rows keeps the columns it does not plan") {
        const dstd::StringView fields[] = {
            R"("meta":{"c":2,"d":3},"args":{"b":1})",
            R"("args":{"b":2,"meta":{"e":4}})"};
        const Ask asks[] = {
            {"derive samples = [1, 2] | expand samples as sample | "
             "derive k = keys(meta) | select ts, sample, n = len(k)",
             "1,1,null;1,2,null;10,1,2;10,2,2;20,1,1;20,2,1"},
            {"derive samples = [1, 2] | expand samples as sample | "
             "derive k = keys(meta) | where sample == 1 | sort ts | "
             "derive a = len(k) | select ts, args.b, a",
             "1,null,null;10,1,2;20,2,1"},
            {"derive k = keys(meta) | expand k as e | select ts, e",
             "1,null;10,c;10,d;20,e"},
            {"unpivot dur as p, v | derive k = keys(meta) | "
             "select ts, v, n = len(k)",
             "1,5,null;10,5,2;20,5,1"},
        };
        check_asks(fields, asks);
        // The open forms, which leave the columns of the batch to the caller.
        const struct {
            dstd::StringView duql;
            // The columns `e` and `args.b`.
            dstd::StringView want;
        } open[] = {
            {"derive samples = [1, 2] | expand samples as e | "
             "derive labels = keys(meta)",
             "1,null;2,null;1,1;2,1;1,2;2,2"},
            {"derive k = keys(meta) | expand k as e", "null,null;c,1;d,1;e,2"},
            {"unpivot dur as e, v | derive k = keys(meta)",
             "dur,null;dur,1;dur,2"},
        };
        for (const auto& c : open) {
            INFO("query: ", dstd::String(c.duql));
            for (const Mode mode : MODES)
                in_mode(mode, fields, [&](const View& v) {
                    const auto f = flat_frame(v.duql(c.duql));
                    const dstd::StringView added[] = {"e", "k", "labels", "v"};
                    CHECK(other_names(f, added) == "");
                    for (const auto& column : f.columns)
                        CHECK(column.length() == f.num_rows());
                    const dstd::String shown[] = {"e", "args.b"};
                    CHECK(cells(ok(f.select(shown))) == dstd::String(c.want));
                });
        }
    }

    TEST_CASE("a lookup keeps the root value of a name its side fills") {
        // `j` pairs the rows and `t` orders them; the side has the arg only.
        const dstd::StringView fields[] = {
            R"("b":5,"args":{"j":1,"t":10})",
            R"("b":null,"args":{"j":2,"t":20})", R"("args":{"j":3,"t":30})",
            R"("args":{"j":1,"t":10,"s":1,"b":"one"})",
            R"("args":{"j":3,"t":30,"s":1,"b":"three"})"};
        const dstd::StringView numbers[] = {
            fields[0], fields[1], fields[2],
            R"("args":{"j":1,"t":10,"s":1,"b":7})",
            R"("args":{"j":3,"t":30,"s":1,"b":8.5})"};
        const struct {
            dstd::StringView side;
            dstd::StringView how;
        } kinds[] = {
            {"let t = where args.s == 1 | select j = args.j, args.b; ",
             "lookup t on args.j == j"},
            {"let t = where args.s == 1 | select j = args.j, u = args.t, "
             "args.b; ",
             "lookup t on args.j == j asof args.t == u"},
            {"let t = where args.s == 1 | select j = args.j, ts = args.t, "
             "dur, args.b; ",
             "lookup t on args.j == j overlap"},
        };
        for (const auto& kind : kinds) {
            const dstd::String head =
                dstd::fmt<"{}where ts > 1 and ts < 40 | derive x = b | {}">(
                    kind.side, kind.how);
            const dstd::String unread = head + " | select ts, x, a = args.b";
            const dstd::String read =
                head + " | derive z = b | select ts, x, z, a = args.b";
            const dstd::String open = head + " | derive z = b";
            // A column of numbers and text holds JSON, as one of the scan does.
            const Ask text[] = {{unread, "10,5,one;20,null,null;30,null,three"},
                                {read,
                                 "10,5,5,one;20,null,null,null;30,null,"
                                 "\"three\",three"}};
            check_asks(fields, text);
            const Ask mixed[] = {
                {unread, "10,5,7;20,null,null;30,null,8.5"},
                {read, "10,5,5,7;20,null,null,null;30,null,8.5,8.5"}};
            check_asks(numbers, mixed);
            INFO("query: ", open);
            for (const Mode mode : MODES)
                in_mode(mode, fields, [&](const View& v) {
                    const dstd::String z[] = {"x", "z", "args.b"};
                    CHECK(cells(ok(flat_frame(v.duql(open)).select(z))) ==
                          "5,5,one;null,null,null;null,\"three\",three");
                });
        }
    }

    TEST_CASE("a lookup gives a row no arg of its own under a bare name") {
        const dstd::StringView fields[] = {R"("b":null,"args":{"j":1,"b":1})",
                                           R"("args":{"j":2,"b":2})"};
        const Ask asks[] = {
            {"let t = where ts == 20 | select j = args.j, w = args.b; "
             "derive x = b | lookup t on args.j == j | derive z = b | "
             "select ts, z, a = args.b, w",
             "1,null,null,null;10,null,1,null;20,2,2,2"},
            {"let t = where ts == 20 | select j = args.j, args.b; "
             "derive x = b | drop args.b | lookup t on args.j == j | "
             "derive z = b | select ts, x, z, a = args.b",
             "1,null,null,null;10,null,null,null;20,2,2,2"},
        };
        check_asks(fields, asks);
    }

    TEST_CASE("the rows of a union side that names no arg have their own") {
        const struct {
            dstd::StringView duql;
            dstd::StringView want;
        } cases[] = {
            {"let t = where ts == 20; where ts == 10 | "
             "derive y = args.b, x = b | union t | derive z = b",
             "5;2"},
            {"let t = where ts == 10; derive x = b | union t | derive z = b",
             "null;5;2;1"},
            {"let t = where ts == 10; derive x = b | union t | union t | "
             "derive z = b",
             "null;5;2;1;1"},
        };
        for (const auto& c : cases) {
            INFO("query: ", dstd::String(c.duql));
            in_mode(Mode::FullIndex, R"("b":5,"args":{"b":1})",
                    R"("args":{"b":2})", [&](const View& v) {
                        const dstd::String z[] = {"z"};
                        CHECK(cells(ok(flat_frame(v.duql(c.duql)).select(z))) ==
                              dstd::String(c.want));
                    });
        }
    }

    TEST_CASE("a pivot or lookup sees no column the pipeline hides") {
        const dstd::String open =
            "derive y = args.b, x = b | drop ts | distinct | "
            "pivot name in [\"r\"] ";
        const dstd::String side =
            "let t = select ts, u = pid, b = dur; derive x = b";
        const struct {
            dstd::String duql;
            dstd::Vector<dstd::String> shown;
            bool has_b;
            dstd::StringView want;
        } asks[] = {
            {open + "{ n = sum(b) } | where y > 0 | sort y",
             {"y", "x", "n.r"},
             false,
             "1,5,5;2,2,2"},
            // The key `b` holds what the name `b` reads.
            {open + "{ n = count() } | where y > 0 | sort y",
             {"b", "x", "n.r"},
             true,
             "5,5,1;2,2,1"},
            {side + " | lookup t on ts", {"x", "b"}, true, "null,5;5,5;2,5"},
            {side + ", y = args.b | lookup t on ts",
             {"x", "y", "b"},
             true,
             "null,null,5;5,1,5;2,2,5"},
            {side + ", y = args.b | lookup t on pid == u asof ts",
             {"x", "y", "b"},
             true,
             "null,null,5;5,1,5;2,2,5"},
        };
        for (const auto& c : asks) {
            INFO("query: ", c.duql);
            for (const Mode mode : MODES)
                in_mode(mode, R"("b":5,"args":{"b":1})", R"("args":{"b":2})",
                        [&](const View& v) {
                            const auto f = flat_frame(v.duql(c.duql));
                            CHECK((f.column_index("b") >= 0) == c.has_b);
                            CHECK(cells(ok(f.select(c.shown))) ==
                                  dstd::String(c.want));
                        });
        }
    }

    TEST_CASE("a pivot has no key for a list that a dropped column read") {
        const dstd::StringView fields[] = {R"("args":{"l":[1]})",
                                           R"("args":{"l":[2]})"};
        const dstd::String pivot =
            " | drop x, ts | pivot name in [\"r\"] { n = count() }";
        const dstd::String counts[] = {"n.r"};
        const auto check = [&](Mode mode, dstd::StringView first) {
            INFO("first stage: ", dstd::String(first));
            in_mode(mode, fields, [&](const View& v) {
                const auto f = flat_frame(v.duql(dstd::String(first) + pivot));
                CHECK(cells(ok(f.select(counts))) == "3");
            });
        };
        for (const Mode mode : MODES) {
            check(mode, "derive x = args.l[0]");
            check(mode, "derive x = l[0]");
        }
        check(Mode::FullIndex, "derive x = len(l)");
    }

    TEST_CASE("a pivot has no key for a field that the query drops") {
        const dstd::StringView fields[] = {R"("b":5,"args":{"c":1,"b":1})",
                                           R"("b":6,"args":{"c":1,"b":1})",
                                           R"("args":{"c":1,"b":1})"};
        const dstd::String pivot =
            "drop x, args.b, ts | pivot name in [\"r\"] { n = count() } | "
            "where n.r > 0";
        for (const char* open : {"", "distinct | "})
            for (const Mode mode : MODES)
                in_mode(mode, fields, [&](const View& v) {
                    const auto f = flat_frame(
                        v.duql(dstd::fmt<"where ts > 1 | derive x = b | {}{}">(
                            open, pivot)));
                    const dstd::String counts[] = {"n.r"};
                    CHECK(cells(ok(f.select(counts))) == "3");
                    CHECK(f.column_index("b") < 0);
                });
    }

    TEST_CASE("a distinct keeps no rows apart by a column it does not show") {
        const dstd::StringView fields[] = {
            R"("b":5,"o":{"c":1},"args":{"b":1})",
            R"("b":6,"o":{"c":2},"args":{"b":1})", R"("args":{"b":1})"};
        const Ask asks[] = {
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "group name { n = count() }",
             "r,1"},
            {"where ts > 1 | derive x = b | drop x, args.b, ts | distinct | "
             "group name { n = count() }",
             "r,1"},
            {"where ts > 1 | derive x = len(keys(o)) | drop x, ts, args.o.c | "
             "distinct | group name { n = count() }",
             "r,1"},
            {"where ts > 1 | derive x = b | drop x, args.b, ts | distinct | "
             "pivot name in [\"r\"] { n = count() } | select n.r",
             "1"},
            // A later stage that reads the name needs each of its values.
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "group name { s = sum(b) }",
             "r,12"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "pivot name in [\"r\"] { n = count() } | select b, n.r",
             "5,1"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "pivot name in [\"r\"] { n = sum(args.b) } | select n.r",
             "1"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "pivot name in [\"r\"] { n = sum(b) } | select n.r",
             "12"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "pivot args.b in [1] { n = count() } | select n.1",
             "1"},
            {"where ts == 10 | derive x = b | derive b = 0 | distinct | "
             "drop b | group b { n = count() }",
             "5,1"},
            // A stage between takes the read away.
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "drop args.b | pivot name in [\"r\"] { n = count() } | select n.r",
             "1"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "select name | pivot name in [\"r\"] { n = count() } | select n.r",
             "1"},
            {"let t = where ts == 10 | select name, b = 99; "
             "where ts > 1 | derive x = b | drop x, ts | distinct | "
             "lookup t on name | group name { n = count(), s = sum(b) }",
             "r,1,99"},
            {"let t = where ts == 10 | select name, b = 99; "
             "where ts > 1 | derive x = b | drop x, args.b, ts | distinct | "
             "union t | group name { n = count(), s = sum(b) }",
             "r,2,99"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "select name, args.b | group name { n = count(), s = sum(b) }",
             "r,1,1"},
            {"where ts > 1 | derive x = b | drop x, ts | distinct | "
             "select name, b | group name { n = count(), s = sum(b) }",
             "r,3,12"},
            {"where ts == 10 | derive x = b | derive b = 0 | distinct | "
             "unpivot b, dur as k, v | group name { s = sum(b) }",
             "r,10"},
        };
        check_asks(fields, asks);

        // The key or time of the lookup side is no column of the result.
        const dstd::StringView ranks[] = {R"("rank":5,"args":{"rank":1})"};
        const Ask joined[] = {
            {"let t = where ts == 1 | select rank = pid, label = name; "
             "where ts > 1 | derive raw = rank | distinct | "
             "lookup t on pid == rank | group rank { n = count() }",
             "5,1"},
            {"let t = where ts == 10 | select rank = ts, name, x = 1; "
             "where ts == 10 | derive y = rank | drop y | distinct | "
             "lookup t on name asof ts == rank | group name { s = sum(rank) }",
             "r,5"},
        };
        check_asks(ranks, joined);
    }

    TEST_CASE("a pivot beside a list item keys on the columns it shows") {
        const dstd::StringView fields[] = {R"("b":5,"args":{"b":1,"l":[10]})",
                                           R"("b":6,"args":{"b":1,"l":[20]})",
                                           R"("b":6,"args":{"b":2,"l":[20]})"};
        const Ask asks[] = {
            {"where ts > 1 | derive x = args.b, y = args.l[0] | "
             "drop x, y, args.b, ts | pivot name in [\"r\"] { n = count() } | "
             "select n.r",
             "3"},
            {"where ts > 1 | derive x = b, y = args.l[0] | drop x, y, ts | "
             "rename c = args.b | pivot name in [\"r\"] { n = count() } | "
             "select c, n.r",
             "1,2;2,1"},
            {"where ts > 1 | derive x = b, y = args.l[0] | drop x, y, ts | "
             "pivot name in [\"r\"] { n = count() } | select b, n.r",
             "5,1;6,2"},
            {"where ts > 1 | derive x = b, y = args.l[0] | drop x, y, ts | "
             "pivot name in [\"r\"] { s = sum(args.b) } | select s.r",
             "4"},
            {"where ts > 1 | derive x = b, y = args.l[0] | drop x, y, ts | "
             "unpivot args.b as k, v | pivot name in [\"r\"] { n = count() } | "
             "select v, n.r",
             "1,2;2,1"},
        };
        check_asks(fields, asks);
    }

    TEST_CASE("an empty object or list leaves the type of its neighbors") {
        const dstd::StringView fields[] = {
            R"("args":{"m":[{"size":7},{},[]],"o":{"c":2,"d":{},"e":[]}})",
            R"("args":{"p":{"d":{}}})"};
        const Ask asks[] = {
            {"where ts == 10 | expand args.m as e | select ts, e.size",
             "10,7;10,null;10,null"},
            {"derive v = values(o) | expand v as e | select ts, e",
             "1,null;10,2;20,null"},
            {"derive v = values(args.o) | expand v as e | select ts, e",
             "1,null;10,2;20,null"},
            {"derive v = values(p) | select ts, n = len(v)",
             "1,null;10,null;20,null"}};
        for (const Ask& ask : asks) {
            INFO("query: ", ask.duql);
            in_mode(Mode::FullIndex, fields, [&](const View& v) {
                CHECK(cells(flat_frame(v.duql(ask.duql))) ==
                      dstd::String(ask.want));
            });
        }
    }

    TEST_CASE("the items of an arg are no members beside a list at the root") {
        const dstd::StringView fields[] = {R"("o":[8,9],"args":{"b":1})",
                                           R"("args":{"o":[10,20]})"};
        const Ask asks[] = {{"derive k = keys(o) | select ts, n = len(k)",
                             "1,null;10,null;20,null"},
                            {"derive v = values(o) | select ts, n = len(v)",
                             "1,null;10,null;20,null"}};
        check_asks(fields, asks);

        const dstd::Span<const Ask> keys = dstd::Span<const Ask>(asks).first(1);
        const dstd::StringView objects[] = {
            R"("o":[{"x":1}],"args":{"b":1})",
            R"("args":{"o":[{"y":2}]})",
        };
        check_asks(objects, keys);

        const dstd::StringView lists[] = {
            R"("o":[8,9],"args":{"b":1})",
            R"("args":{"o":[[3,4]]})",
        };
        check_asks(lists, keys);
    }

    TEST_CASE("an empty member of a root object is no value of it") {
        const dstd::StringView fields[] = {
            R"("o":{"c":"s","d":{}},"args":{"o":{"c":"a"}})",
            R"("o":{"c":"t","e":{"f":{}}})",
            R"("o":{"c":"u","g":[]})",
        };
        const Ask asks[] = {
            {"derive v = values(o) | expand v as e | select ts, e",
             "1,null;10,s;20,t;30,u"}};
        check_asks(fields, asks);
    }

    TEST_CASE("an object read beside its field leaves the value of the field") {
        const dstd::StringView fields[] = {
            R"("m":{"io.n":1,"io":{"n":2}},"args":{"z":1})",
            R"("m":{"io":{"n":2},"io.n":1},"args":{"z":1})",
            R"("args":{"m":{"io.n":1,"io":{"n":2}}})",
        };
        const dstd::Vector<dstd::String> reads[] = {
            {"m", "m.io.n"}, {"m.io.n", "m"}, {"m.io.n"}};
        const dstd::String shown[] = {"args.m.io.n"};
        for (const Mode mode : MODES)
            for (const auto& names : reads)
                in_mode(mode, fields, [&](const View& v) {
                    const auto f = flat_frame(v.select(names));
                    CHECK(cells(ok(f.select(shown))) == "null;2;2;2");
                });

        const dstd::StringView nulls[] = {
            R"("m":{"io.n":1,"io":{"n":null}},"args":{"z":1})",
            R"("m":{"io":{"n":null},"io.n":1},"args":{"z":1})",
        };
        for (const Mode mode : MODES)
            for (const auto& names : reads)
                in_mode(mode, nulls, [&](const View& v) {
                    const auto f = flat_frame(v.select(names));
                    CHECK(cells(ok(f.select(shown))) == "null;null;null");
                });
    }

    TEST_CASE("a named arg below the depth of a decode has its value") {
        constexpr int DEPTH = 140;
        dstd::String path = "args.t";
        dstd::String text = R"("args":{"t":)";
        for (int i = 0; i < DEPTH; ++i) {
            path += ".a";
            text += R"({"a":)";
        }
        text += '7';
        text.append(DEPTH + 1, '}');
        const dstd::StringView fields[] = {text};
        for (const Mode mode : MODES) {
            in_mode(mode, fields, [&](const View& v) {
                CHECK(cells(flat_frame(v.select({path}))) == "null;7");
            });
            in_mode(mode, fields, [&](const View& v) {
                CHECK(cells(flat_frame(v.duql("select x = " + path))) ==
                      "null;7");
            });
        }
    }

    TEST_CASE("a field only the root holds is no arg") {
        for (const char* field : {"id", "r"}) {
            CAPTURE(field);
            for (const Mode mode : MODES)
                in_mode(mode, R"("id":4,"r":4,"args":{"z":1})",
                        R"("args":{"z":2})", [&](const View& v) {
                            const dstd::String name(field);
                            const dstd::String names[] = {"x", "args." + name};
                            const auto f =
                                flat_frame(v.duql("derive x = " + name));
                            CHECK(cells(ok(f.select(names))) ==
                                  "null,null;4,null;null,null");
                        });
        }
    }

    TEST_CASE("the reads of one query add no column to another") {
        const char* const others[] = {
            "where args.b == 1 | group name { n = count() }",
            "group name { s = sum(args.b) }",
            "group name { s = sum(args.o.p) }",
            "group args.o.p { n = count() }",
            "where any(args.l) == 8 | group name { n = count() }",
            "select args.o.p, args.b",
            "group name { s = sum(b) }",
            "group name { s = sum(o.p) }",
        };
        for (const char* other : others) {
            INFO("beside: ", dstd::String(other));
            for (const Mode mode : MODES) {
                dstd::String want;
                const char* twin =
                    R"("b":5,"o":{"p":3},"args":{"b":1,"o":{"p":4},"l":[8]})";
                const char* arg_only = R"("args":{"b":2})";
                const auto names = [](const dataframe::DataFrame& f) {
                    dstd::String out;
                    for (const auto& n : f.names) {
                        out += n.view();
                        out += ' ';
                    }
                    return out;
                };
                in_mode(mode, twin, arg_only, [&](const View& v) {
                    want = names(run(v.lazy().collect()));
                });
                CHECK(want.find("args.b ") != dstd::String::npos);
                in_mode(mode, twin, arg_only, [&](const View& v) {
                    dstd::Vector<dataframe::LazyFrame> plans;
                    plans.push_back(v.lazy());
                    plans.push_back(v.duql(other).lazy());
                    const auto got =
                        run(dataframe::collect_all(std::move(plans)));
                    CHECK(names(got[0]) == want);
                    // The index the pass left lists the fields of the file.
                    CHECK(names(run(v.lazy().collect())) == want);
                });
            }
        }
    }

    TEST_CASE("the index a first read leaves names each arg once") {
        const auto paths_after = [](const auto& first) {
            dstd::Set<dstd::String> out;
            TestEnvironment env;
            const dstd::Path gz = write_chunks(env);
            const dstd::Path index = trace::internal::determine_index_path(gz);
            first(gz, index);
            const auto snapshot = ok(trace::index::plan::open_snapshot(index));
            const auto file = snapshot.file(fileio::get_logical_path(gz));
            REQUIRE(file.has_value());
            using trace::index::store::IndexExtension;
            for (const auto ext :
                 {IndexExtension::Zonemap, IndexExtension::Bloom})
                for (const auto& path :
                     ok(trace::index::paths(snapshot, *file, ext)))
                    out.insert(path);
            return out;
        };
        const auto want = paths_after([](const auto& gz, const auto&) {
            ok(ok(trace::index::Indexer::open({dstd::String(gz.str())}))
                   .build());
        });
        CHECK(want.count("b") == 1);
        for (const char* field : {"args.b", "args.o.p", "b", "o.p"}) {
            CAPTURE(field);
            const auto got = paths_after([&](const auto& gz, const auto& idx) {
                (void)ok(View::from_file(gz, idx)
                             .group_by({GroupKey::name()})
                             .agg({{AggOp::Sum, field, "v"}})
                             .collect()
                             .get());
            });
            CHECK(got == want);
        }
    }

    TEST_CASE("the two sides of a self join keep each name") {
        // Both sides read one buffered pass, which decodes whole events.
        for (const Mode mode : MODES)
            in_mode(mode, R"("b":5,"args":{"b":1})", R"("args":{"b":2})",
                    [&](const View& v) {
                        const auto got = run(
                            v.select({"ts", "b"})
                                .lazy()
                                .join(v.select({"ts", "args.b"}).lazy(), {"ts"})
                                .sort_by("ts")
                                .collect());
                        CHECK(cells(got) == "1,null,null;10,5,1;20,2,2");
                    });
    }

    TEST_CASE("the lanes of a call tree read each name") {
        // The event at 20 lies inside the one at 10, a child in one lane.
        const dstd::Pair<const char*, const char*> lanes[] = {
            {"b", "1,0;10,0;20,1"}, {"args.b", "1,0;10,0;20,0"}};
        for (const auto& [lane, want] : lanes) {
            CAPTURE(lane);
            for (const Mode mode : MODES)
                in_mode(mode, R"("b":5,"args":{"b":1,"d":100})",
                        R"("args":{"b":5,"d":5})", [&](const View& v) {
                            CHECK(cells(run(v.call_tree({lane}, "ts", "args.d")
                                                .sort_by("ts")
                                                .select({"ts", "level"})
                                                .collect())) == want);
                        });
        }
    }

    TEST_CASE("the lanes of a call tree read a hash of the args") {
        for (const char* lane :
             {"fhash", "args.fhash", "hhash", "args.hhash"}) {
            CAPTURE(lane);
            const auto check = [&](const auto& plan, dstd::StringView want) {
                for (const Mode mode : MODES)
                    in_mode(
                        mode,
                        R"("b":1,"args":{"b":2,"fhash":"f","hhash":"h","d":100})",
                        R"("b":1,"args":{"b":2,"fhash":"g","hhash":"i","d":5})",
                        [&](const View& v) {
                            CHECK(cells(run(plan(v).collect())) ==
                                  dstd::String(want));
                        });
            };
            check(
                [&](const View& v) {
                    return v.call_tree({"b", lane}, "ts", "args.d")
                        .sort_by("ts")
                        .select({"ts", "level"});
                },
                "1,0;10,0;20,0");
            check(
                [&](const View& v) {
                    return v.flamegraph({"b", lane}, "ts", "args.d");
                },
                "0,-1,all,0,105,0,3;1,0,r,1,105,105,3");
            const dstd::StringView hash =
                dstd::StringView(lane).ends_with("fhash") ? "f" : "h";
            check(
                [&](const View& v) {
                    return v.flamegraph({"b"}, "ts", "args.d", "name", {lane});
                },
                dstd::fmt<"0,-1,all,0,100,0,2;1,0,0,1,0,0,1;"
                          "2,1,r,2,0,0,1;3,0,{},1,100,0,1;"
                          "4,3,r,2,100,95,1;5,4,r,3,5,5,1">(hash));
        }
    }

    TEST_CASE("a flat name reads the items of list args") {
        for (const Mode mode : MODES) {
            // The event at 20 lies inside the one at 10, a child in one lane.
            const dstd::StringView outer = R"("d":100,"args":[7])";
            const dstd::StringView inner = R"("d":5,"args":[9,{"x":3}])";
            const auto read = [&](const auto& plan) {
                dstd::String got[2];
                in_mode(mode, outer, inner, [&](const View& v) {
                    got[0] = cells(run(plan(v).collect()));
                });
                in_mode(mode, outer, inner, [&](const View& v) {
                    dstd::Vector<dataframe::LazyFrame> plans;
                    plans.push_back(v.lazy());
                    plans.push_back(plan(v));
                    got[1] =
                        cells(run(dataframe::collect_all(std::move(plans)))[1]);
                });
                CHECK(got[0] == got[1]);
                return got[0];
            };
            const dstd::Vector<AggSpec> last{{AggOp::Max, "ts", "m"}};
            for (const char* name : {"0", "args.0", "args[0]"}) {
                CAPTURE(name);
                CHECK(read([&](const View& v) {
                          return v.select({name}).lazy();
                      }) == "null;7;9");
                CHECK(read([&](const View& v) {
                          return v.group_by({GroupKey::field(name)})
                              .agg(last)
                              .lazy()
                              .sort_by("m");
                      }) == "null,1;7,10;9,20");
                CHECK(read([&](const View& v) {
                          return v.call_tree({name}, "ts", "d")
                              .sort_by("ts")
                              .select({"level"});
                      }) == "0;0;0");
            }
            CHECK(read([](const View& v) {
                      return v.call_tree({"tid"}, "ts", "d")
                          .sort_by("ts")
                          .select({"level"});
                  }) == "0;0;1");
            CHECK(read([](const View& v) {
                      return v.duql("`0` == 7").select({"ts"}).lazy();
                  }) == "10");
        }
    }

    TEST_CASE("an index built beside a root read holds the arg alone") {
        TestEnvironment env;
        const dstd::Path gz = write_chunks(env);
        const dstd::Path index = trace::internal::determine_index_path(gz);
        REQUIRE_FALSE(ok(dstd::fs::exists(index)));
        const auto by_b = View::from_file(gz, index)
                              .group_by({GroupKey::field("b")})
                              .agg({{AggOp::Count, "", "n"}});
        REQUIRE(ok(by_b.collect().get()).num_rows() == 1);
        REQUIRE(ok(dstd::fs::exists(index)));
        using Chunks = dstd::Vector<std::uint64_t>;
        CHECK(prune_candidates::of(index, gz, "args.b == 1") == Chunks{1});
        CHECK(prune_candidates::of(index, gz, "args.b >= 2") == Chunks{2, 3});
        const View warm = View::from_file(gz, index);
        CHECK(cells(flat_frame(warm.duql("where args.b == 1 | select ts"))) ==
              "1");
        CHECK(cells(flat_frame(warm.duql("where args.b == 5 | select ts"))) ==
              "");
        CHECK(cells(flat_frame(warm.duql(
                  "where b == 5 | sort ts | select ts"))) == "0;1;2;3");
    }
}
