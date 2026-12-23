// SPDX-License-Identifier: MIT
// Prune oracle: file verdicts and chunk sets of every pruning consumer over a
// fixed, generated corpus and query list, compared with a recording. The View
// consumer is `gather_units`, the path every View scan plans through. Dynamic
// narrowing is not recorded: it races the running scan, and it prunes through
// ChunkPruner, which is. Set
// DFTRACER_UTILS_PRUNE_ORACLE_RECORD=<path> to write a new recording instead.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/chunk_pruner.h>
#include <dftracer/utils/trace/index/plan/rowsets.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <index_test_helpers.h>
#include <mmix_lcg.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

constexpr const char* NAMES[] = {"read",  "write",   "open", "close",
                                 "train", "forward", "mmap", "fsync"};
constexpr const char* CATS[] = {"POSIX", "STDIO", "COMPUTE", "AI"};
constexpr const char* FILES[] = {"/data/a.dat", "/data/b.dat", "/data/c.dat"};
constexpr const char* HOSTS[] = {"node-1", "node-2"};
constexpr const char* FHASH[] = {"1a2b3c4d5e6f7081", "92a3b4c5d6e7f809",
                                 "a0b1c2d3e4f50617"};
constexpr const char* HHASH[] = {"c0ffee00c0ffee00", "deadbeefdeadbeef"};
constexpr const char* EXECS[] = {"/usr/bin/python", "/usr/bin/ior"};
constexpr const char* SHASH[] = {"5a5a5a5a00000001", "5a5a5a5a00000002"};

constexpr std::size_t MEMBER_BYTES = 32 * 1024;
constexpr std::size_t LARGE_MEMBER_BYTES = 256 * 1024;
// The 4 MB default buffer would zero-fill per scan unit for no gain.
constexpr std::size_t SCAN_BUFFER_BYTES = MEMBER_BYTES;

// Deterministic linear congruential generator; the corpus must not change
// between the recording and the check.
struct Lcg {
    std::uint64_t s;
    std::uint64_t next() {
        s = mmix_lcg_step(s);
        return s >> 33;
    }
};

// Events come in runs of one name/category/pid so chunks differ; hash args and
// FH/HH metadata make fhash/hhash resolvable through the dictionaries. Seed 2
// holds a block of metadata records longer than a member, so one member has no
// data event and no statistics rows. Seed 3 uses thousands of distinct names in
// large members, so its name dictionaries overflow and postings and blooms have
// to answer; every trace jumps in time mid-run so the ts histogram prunes where
// min/max cannot.
dstd::Path write_trace(dstd::PathView dir, int seed, int events) {
    Lcg rng{static_cast<std::uint64_t>(seed) * 7919};
    dstd::String out;
    out += "[\n";
    // The two spaces after each ph value keep every line the byte length of the
    // old "ph":"X" form, so the recorded digests and chunk counts stay valid.
    for (int f = 0; f < 3; ++f)
        dstd::fmt_append<
            "{\"name\":\"FH\",\"ph\":4  ,\"pid\":1,\"tid\":1,\"args\":{"
            "\"name\":\"{}\",\"value\":\"{}\"}}\n">(out, FILES[f], FHASH[f]);
    for (int h = 0; h < 2; ++h)
        dstd::fmt_append<
            "{\"name\":\"HH\",\"ph\":4  ,\"pid\":1,\"tid\":1,\"args\":{"
            "\"name\":\"{}\",\"value\":\"{}\"}}\n">(out, HOSTS[h], HHASH[h]);
    for (int x = 0; x < 2; ++x)
        dstd::fmt_append<
            "{\"name\":\"SH\",\"ph\":4  ,\"pid\":1,\"tid\":1,\"args\":{"
            "\"name\":\"{}\",\"value\":\"{}\"}}\n">(out, EXECS[x], SHASH[x]);
    std::uint64_t ts = 1000000 + static_cast<std::uint64_t>(seed) * 50000;
    int run_left = 0, name = 0, cat = 0, pid = 1, file = 0, host = 0;
    for (int i = 0; i < events; ++i) {
        if (run_left == 0) {
            run_left = 200 + static_cast<int>(rng.next() % 400);
            name = static_cast<int>(rng.next() % 8);
            cat = static_cast<int>(rng.next() % 4);
            pid = 1 + static_cast<int>(rng.next() % 4);
            file = static_cast<int>(rng.next() % 3);
            host = static_cast<int>(rng.next() % 2);
        }
        --run_left;
        if (seed == 2 && i == events / 3)
            for (int t = 0; t < 2000; ++t)
                dstd::fmt_append<
                    "{\"name\":\"thread_name\",\"ph\":4  ,\"pid\":1,\"tid\":{"
                    "},\"args\":{\"name\":\"worker-{}\"}}\n">(out, 1000 + t, t);
        ts += 5 + rng.next() % 50;
        if (i == events / 2) ts += 400000;
        const auto dur = 10 + (rng.next() % 1000);
        const auto size = (rng.next() % 64) * 128;
        dstd::String op = NAMES[name];
        if (seed == 3) {
            // Three draws in a fixed order; argument evaluation order is
            // unspecified and differs between compilers.
            const auto a = static_cast<unsigned long long>(rng.next());
            const auto b = static_cast<unsigned long long>(rng.next());
            const auto c = static_cast<unsigned long long>(rng.next());
            const dstd::String buf = dstd::fmt<"n{:08x}{:08x}{:08x}">(a, b, c);
            op = (i < 200 && i % 5 == 0) ? "target_op" : buf;
        }
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},"
            "\"ph\":1  ,\"ts\":{},\"dur\":{},\"args\":{\"size\":{},\"fhash\":"
            "\"{}\",\"hhash\":\"{}\",\"shash\":\"{}\"}}\n">(
            out, i, op, CATS[cat], pid, pid * 10, ts, dur, size, FHASH[file],
            HHASH[host], SHASH[pid % 2]);
    }
    out += "]\n";
    const std::size_t member = seed == 3 ? LARGE_MEMBER_BYTES : MEMBER_BYTES;
    return trace_index_helpers::write_multimember_gz(
        dir, "trace" + dstd::to_string(seed) + ".pfw", out, member);
}

const dstd::Vector<dstd::String> QUERIES = {
    R"(name == "read")",
    R"(name == "absent")",
    R"(name != "read")",
    R"(name in ["read", "write"])",
    R"(name not in ["read", "write", "open"])",
    R"(cat == "COMPUTE")",
    R"(cat != "POSIX")",
    R"(cat in ["AI", "STDIO"])",
    R"(pid == 2)",
    R"(pid > 3)",
    R"(dur >= 900)",
    R"(dur < 20)",
    R"(args.size == 256)",
    R"(args.size > 8000)",
    R"(ts >= 1200000)",
    R"(ts > 1100000 and ts < 1150000)",
    R"(name == "read" and pid == 1)",
    R"(name == "read" or cat == "COMPUTE")",
    R"(not (dur > 25))",
    R"(not (name == "read"))",
    R"(not (cat in ["POSIX", "STDIO"]))",
    R"(name like "re%")",
    R"(fhash == "/data/b.dat")",
    R"(fhash == "92a3b4c5d6e7f809")",
    R"(hhash == "node-2")",
    R"(hhash == "deadbeefdeadbeef" and name == "write")",
    R"((name == "train" or name == "forward") and not (pid == 1))",
    R"(name == "target_op")",
    R"(name == "absent_op")",
    R"(name in ["target_op", "absent_op"])",
    R"(not (name == "target_op"))",
    R"(ts > 1150000 and ts < 1400000)",
    R"(ts >= 1400000 and ts <= 1450000)",
    R"(not (cat == "COMPUTE"))",
    R"(name == "thread_name")",
    // The key sets an arrow into the files and hosts row sets pushes into
    // the scan, as `fhash -> files.path == "/data/b.dat"` does.
    R"(fhash in ["92a3b4c5d6e7f809"])",
    R"(fhash in ["92a3b4c5d6e7f809", "a0b1c2d3e4f50617"])",
    R"(hhash in ["deadbeefdeadbeef"])",
    R"(fhash in ["1a2b3c4d5e6f7081"] and name == "read")",
};

using TimeRange = dstd::Optional<dstd::Pair<double, double>>;
const dstd::Vector<TimeRange> TIME_RANGES = {
    dstd::nullopt,
    dstd::Pair<double, double>{1050000.0, 1150000.0},
    dstd::Pair<double, double>{0.0, 1020000.0},
    dstd::Pair<double, double>{1300000.0, 0.0},
};

template <class Values>
dstd::String join(const Values& v) {
    dstd::String s;
    for (auto x : v) {
        if (!s.empty()) s += ',';
        s += dstd::to_string(x);
    }
    return s;
}

dstd::String range_str(const TimeRange& r) {
    if (!r) return "-";
    return dstd::to_string(static_cast<long long>(r->first)) + ".." +
           dstd::to_string(static_cast<long long>(r->second));
}

struct Corpus {
    dftu_utils_test::TestEnvironment env{10};
    dstd::Path index_dir;
    dstd::Vector<dstd::Path> traces;

    Corpus() {
        index_dir = env.dir() / "idx";
        for (int seed : {1, 2, 3})
            traces.push_back(write_trace(env.dir(), seed, 6000));
        trace::index::IndexerOptions opts;
        opts.index_dir = index_dir;
        dftu_utils_test::ok(
            dftu_utils_test::ok(trace::index::Indexer::open(
                                    dftu_utils_test::dstd_paths(traces), opts))
                .build());
    }
    dstd::Path index_of(dstd::PathView trace) const {
        return trace::internal::determine_index_path(trace, index_dir);
    }
};

dstd::Vector<dstd::String> run_oracle(const Corpus& c) {
    dstd::Vector<dstd::String> lines;
    for (const auto& trace : c.traces) {
        const dstd::String base(dstd::PathView(trace).filename());
        const auto index_path = c.index_of(trace);
        const auto snapshot = dftu_utils_test::index_snapshot(index_path);
        const auto file =
            dftu_utils_test::require_indexed_file(snapshot, trace);
        const auto members =
            dftu_utils_test::index_take(trace::index::members(snapshot, file))
                .size();
        const auto uc = dftu_utils_test::index_take(
                            trace::index::file_metadata(snapshot, file))
                            ->max_bytes;

        for (const auto& text : QUERIES) {
            const auto q = dftu_utils_test::ok(duql::Query::from_string(text));
            const dstd::String key = base + "|" + text + "|";

            plan::ChunkPruner pruner;
            auto one = dftu_utils_test::ok(
                pruner(plan::ChunkPrunerInput{index_path, trace, q}).get());
            lines.push_back(
                key + "-|pruner|" +
                dstd::to_string(static_cast<int>(one.success)) + "/" +
                dstd::to_string(static_cast<int>(one.file_may_match)) + "/" +
                dstd::to_string(one.total_checkpoints) + "|" +
                join(one.candidate_checkpoints));

            plan::ChunkPrunerBatchInput batch;
            batch.index_path = index_path;
            batch.items.push_back({trace, q});
            auto many = pruner.process_batch(batch);
            REQUIRE(many);
            const auto& b = many->outputs.at(0);
            lines.push_back(
                key + "-|batch|" +
                dstd::to_string(static_cast<int>(b.success)) + "/" +
                dstd::to_string(static_cast<int>(b.file_may_match)) + "/" +
                dstd::to_string(b.total_checkpoints) + "|" +
                join(b.candidate_checkpoints));

            for (const auto& tr : TIME_RANGES) {
                trace::views::detail::ViewPlan vp;
                vp.files.push_back({trace, index_path, uc, members, 0});
                vp.query = q;
                vp.time_range = tr;
                const auto vdef = dftu_utils_test::ok(
                    trace::views::detail::make_vdef(vp, false));
                std::uint64_t skipped = 0;
                auto units = dftu_utils_test::ok(

                    trace::views::detail::gather_units(vp, vdef, skipped)
                        .get());
                dstd::Vector<std::uint64_t> ckpts;
                for (const auto& u : units) ckpts.push_back(u.checkpoint_idx);
                lines.push_back(
                    key + range_str(tr) + "|view|" +
                    dstd::to_string(static_cast<int>(!units.empty())) + "/" +
                    dstd::to_string(skipped) + "|" + join(ckpts));
            }
        }
    }
    return lines;
}

dstd::String recording_path() {
    return dstd::String((dstd::Path(DFTRACER_UTILS_TEST_SOURCE_DIR) / "trace" /
                         "index" / "data" / "prune_oracle.txt")
                            .str());
}

std::size_t count_json(dstd::PathView trace, dstd::PathView index_dir,
                       dstd::StringView text, bool skip_pruning) {
    return trace_index_helpers::count_rows(trace, index_dir, text, skip_pruning,
                                           SCAN_BUFFER_BYTES);
}
coro::CoroTask<std::uint64_t> scan_unit(
    const trace::views::detail::ScanUnit& u,
    const trace::views::ViewDefinition& vdef) {
    auto sin = trace::views::detail::make_scanner_input(u, vdef, vdef.query);
    sin.with_batch_size(SCAN_BUFFER_BYTES);
    trace::views::ViewScannerUtility scanner;
    auto gen = dftu_utils_test::ok_items(scanner(sin));
    std::uint64_t n = 0;
    while (true) {
        auto b = co_await gen.next();
        if (!b) break;
        n += b->events_matched;
    }
    co_return n;
}

std::uint64_t count_view(dstd::PathView trace, dstd::PathView index_path,
                         dstd::StringView text) {
    trace::views::detail::ViewPlan vp;
    vp.files.push_back({dstd::Path(trace), dstd::Path(index_path), 0, 0, 0});
    vp.query = dftu_utils_test::ok(duql::Query::from_string(text));
    const auto vdef =
        dftu_utils_test::ok(trace::views::detail::make_vdef(vp, false));
    auto run = [&]() -> coro::CoroTask<std::uint64_t> {
        std::uint64_t skipped = 0;
        const auto units = dftu_utils_test::ok(
            co_await trace::views::detail::gather_units(vp, vdef, skipped));
        std::uint64_t n = 0;
        for (const auto& u : units) n += co_await scan_unit(u, vdef);
        co_return n;
    };
    return dftu_utils_test::ok(run().get());
}

// The View scan without pruning: the whole file as one unit.
std::uint64_t count_view_unpruned(dstd::PathView trace,
                                  dstd::PathView index_path,
                                  dstd::StringView text) {
    trace::views::detail::ViewPlan vp;
    vp.query = dftu_utils_test::ok(duql::Query::from_string(text));
    const auto vdef =
        dftu_utils_test::ok(trace::views::detail::make_vdef(vp, false));
    const auto snapshot = dftu_utils_test::index_snapshot(index_path);
    const auto spans = dftu_utils_test::index_take(trace::index::spans(
        snapshot, dftu_utils_test::require_indexed_file(snapshot, trace)));
    REQUIRE_FALSE(spans.empty());
    dstd::SharedPtr<const duql::Query> q;
    const trace::views::detail::ScanUnit u{
        dstd::Path(trace),
        dstd::Path(index_path),
        trace::views::detail::checkpoint_size_or_default(0),
        0,
        0,
        spans.back().uc_offset + spans.back().uc_size,
        0,
        q,
        nullptr,
        {}};
    return dftu_utils_test::ok(scan_unit(u, vdef).get());
}

}  // namespace

TEST_CASE("prune decisions match the recording") {
    Corpus corpus;
    const auto lines = run_oracle(corpus);

    if (const auto out =
            common::Env::get("DFTRACER_UTILS_PRUNE_ORACLE_RECORD")) {
        dstd::String f;
        for (const auto& l : lines) dstd::fmt_append<"{}\n">(f, l);
        MESSAGE("recorded " << lines.size() << " lines to "
                            << dstd::String(*out));
        dstd::fs::write_file(dstd::PathView(*out), f).discard();
        return;
    }

    const auto recorded = dstd::fs::read_file(dstd::PathView(recording_path()));
    REQUIRE_MESSAGE(recorded.has_value(), "missing " << recording_path());
    dstd::Vector<dstd::String> expected;
    dstd::StringView rest = *recorded;
    while (!rest.empty()) {
        const std::size_t eol = rest.find('\n');
        expected.push_back(dstd::String(rest.substr(0, eol)));
        rest = eol == dstd::StringView::npos ? dstd::StringView{}
                                             : rest.substr(eol + 1);
    }
    REQUIRE(expected.size() == lines.size());
    for (std::size_t i = 0; i < lines.size(); ++i) {
        CAPTURE(i);
        CHECK(lines[i] == expected[i]);
    }
}

TEST_CASE("pruning never drops a matching event") {
    Corpus corpus;
    for (const auto& trace : corpus.traces) {
        for (const auto& text : QUERIES) {
            CAPTURE(trace);
            CAPTURE(text);
            const auto full = count_json(trace, corpus.index_dir, text, true);
            CHECK(count_json(trace, corpus.index_dir, text, false) == full);
            CHECK(count_view(trace, corpus.index_of(trace), text) ==
                  count_view_unpruned(trace, corpus.index_of(trace), text));
        }
    }
}

namespace {

dstd::Vector<std::uint64_t> view_chunks(dstd::PathView trace,
                                        dstd::PathView index_path,
                                        dstd::StringView text) {
    const auto snapshot = dftu_utils_test::index_snapshot(index_path);
    const auto file = dftu_utils_test::require_indexed_file(snapshot, trace);
    trace::views::detail::ViewPlan vp;
    vp.files.push_back(
        {dstd::Path(trace), dstd::Path(index_path),
         dftu_utils_test::index_take(
             trace::index::file_metadata(snapshot, file))
             ->max_bytes,
         dftu_utils_test::index_take(trace::index::members(snapshot, file))
             .size(),
         0});
    vp.query = dftu_utils_test::ok(duql::Query::from_string(text));
    const auto vdef =
        dftu_utils_test::ok(trace::views::detail::make_vdef(vp, false));
    std::uint64_t skipped = 0;
    dstd::Vector<std::uint64_t> out;
    const auto units = dftu_utils_test::ok(
        trace::views::detail::gather_units(vp, vdef, skipped).get());
    for (const auto& u : units) out.push_back(u.checkpoint_idx);
    return out;
}

using Manifest = dstd::Map<dstd::String, trace::index::ExtensionEntry>;

Manifest manifest_of(const trace::index::Indexer& ix, dstd::PathView trace) {
    Manifest out;
    for (const auto& f : dftu_utils_test::ok(ix.manifest()))
        if (f.path == dstd::StringView(trace))
            for (const auto& e : f.extensions) out[e.name] = e;
    return out;
}

// One query per pruning kind: postings, counts, zonemap, bloom, time.
const dstd::Vector<dstd::String> ROW_QUERIES = {
    R"(name == "read")", R"(cat == "COMPUTE")", R"(args.size > 8000)",
    R"(name == "target_op")", R"(ts >= 1200000)"};

dstd::Vector<std::uint64_t> rows(const Corpus& c) {
    dstd::Vector<std::uint64_t> out;
    for (const auto& trace : c.traces)
        for (const auto& text : ROW_QUERIES)
            out.push_back(count_view(trace, c.index_of(trace), text));
    return out;
}

trace::index::IndexerOptions corpus_options(const Corpus& c) {
    trace::index::IndexerOptions o;
    o.index_dir = c.index_dir;
    return o;
}

}  // namespace

TEST_CASE("explain reads the chunks a View scan reads") {
    Corpus corpus;
    auto ix = dftu_utils_test::ok(trace::index::Indexer::open(
        dftu_utils_test::dstd_paths(corpus.traces), corpus_options(corpus)));
    bool postings_removed = false;
    for (const auto& text : QUERIES) {
        const auto explained = dftu_utils_test::ok(ix.explain(text));
        REQUIRE(explained.size() == corpus.traces.size());
        for (const auto& f : explained) {
            CAPTURE(f.path);
            CAPTURE(text);
            CHECK(f.indexed);
            const auto view =
                view_chunks(f.path, corpus.index_of(f.path), text);
            CHECK(f.may_match == !view.empty());
            if (f.may_match) CHECK(f.read == view);
            for (const auto& e : f.extensions)
                if (e.name == "postings" && text == R"(name == "read")" &&
                    !e.removed.empty())
                    postings_removed = true;
        }
    }
    CHECK(postings_removed);
    dftu_utils_test::expect_error(ix.explain("name =="),
                                  common::ErrorCode::InvalidArgument);
}

TEST_CASE("one extension is rebuilt or dropped without the others") {
    Corpus corpus;
    const auto trace = corpus.traces.front();
    const auto expected_rows = rows(corpus);
    auto ix = dftu_utils_test::ok(trace::index::Indexer::open(
        dftu_utils_test::dstd_paths(corpus.traces), corpus_options(corpus)));
    const auto before = manifest_of(ix, trace);
    for (const char* name : {"core.members", "core.rowset", "zonemap", "bloom",
                             "counts", "postings", "dft.stats"}) {
        CAPTURE(name);
        REQUIRE(before.count(name));
        CHECK(before.at(name).current);
    }

    dftu_utils_test::ok(ix.drop_extension("counts"));
    auto dropped = manifest_of(ix, trace);
    CHECK_FALSE(dropped.count("counts"));
    CHECK(dropped.size() == before.size() - 1);
    CHECK(rows(corpus) == expected_rows);
    CHECK(dftu_utils_test::ok(ix.status()).needs_work.size() ==
          corpus.traces.size());
    CHECK(dftu_utils_test::ok(ix.build()).indexed == corpus.traces.size());
    CHECK(manifest_of(ix, trace).count("counts"));
    CHECK(rows(corpus) == expected_rows);

    auto without = corpus_options(corpus);
    without.extensions = {"zonemap", "bloom", "postings"};
    auto subset = dftu_utils_test::ok(trace::index::Indexer::open(
        dftu_utils_test::dstd_paths(corpus.traces), without));
    dftu_utils_test::ok(subset.drop_extension("counts"));
    CHECK(dftu_utils_test::ok(subset.status()).needs_work.empty());
    CHECK(dftu_utils_test::ok(subset.build()).indexed == 0);
    dftu_utils_test::ok(subset.rebuild_extension("bloom"));
    CHECK_FALSE(manifest_of(subset, trace).count("counts"));
    CHECK(rows(corpus) == expected_rows);

    auto other_rate = without;
    other_rate.bloom->false_positive_rate = 0.05;
    auto rate = dftu_utils_test::ok(trace::index::Indexer::open(
        dftu_utils_test::dstd_paths(corpus.traces), other_rate));
    CHECK(dftu_utils_test::ok(rate.status()).needs_work.size() ==
          corpus.traces.size());
    dftu_utils_test::ok(rate.build());
    const auto after = manifest_of(rate, trace);
    CHECK(after.at("bloom").params_hash != before.at("bloom").params_hash);
    CHECK(after.at("bloom").current);
    for (const char* name : {"zonemap", "postings", "dft.stats"})
        CHECK(after.at(name).params_hash == before.at(name).params_hash);
    CHECK_FALSE(after.count("counts"));
    CHECK(rows(corpus) == expected_rows);

    for (const char* bad : {"core.members", "core.rowset", "nope"}) {
        CAPTURE(bad);
        dftu_utils_test::expect_error(ix.drop_extension(bad),
                                      common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(ix.rebuild_extension(bad),
                                      common::ErrorCode::InvalidArgument);
    }
    auto bad_options = corpus_options(corpus);
    bad_options.extensions = {"dft.stats"};
    dftu_utils_test::expect_error(
        trace::index::Indexer::open(dftu_utils_test::dstd_paths(corpus.traces),
                                    bad_options),
        common::ErrorCode::InvalidArgument);
}

TEST_CASE("a spilled build indexes the corpus as an unbounded one") {
    Corpus corpus;
    auto spill = corpus_options(corpus);
    spill.index_dir = corpus.env.dir() / "idx_spill";
    spill.memory_budget = 64 * 1024;
    dftu_utils_test::ok(
        dftu_utils_test::ok(
            trace::index::Indexer::open(
                dftu_utils_test::dstd_paths(corpus.traces), spill))
            .build());
    // The aggregation tier keys its rows by interned string ids that follow the
    // build's file order, and a memory budget changes that order. Its bytes may
    // differ, its answers may not.
    auto contents = [](dstd::PathView index_path) {
        dstd::Vector<dftu_utils_test::IndexRecord> out;
        for (auto& record : dftu_utils_test::dump_index(index_path))
            if (record.name != "dftu.idx.dftracer.agg")
                out.push_back(std::move(record));
        return out;
    };
    const auto& trace = corpus.traces.front();
    const auto spilled =
        trace::internal::determine_index_path(trace, spill.index_dir);
    const auto a = contents(corpus.index_of(trace));
    const auto b = contents(spilled);
    CHECK(a.size() == b.size());
    CHECK(a == b);

    const auto summary = [&](dstd::PathView index_path) {
        const auto df = dftu_utils_test::ok(
            trace::views::View::from_files({{trace, dstd::Path(index_path)}})
                .group_by({trace::views::GroupKey::cat(),
                           trace::views::GroupKey::name(),
                           trace::views::GroupKey::pid(),
                           trace::views::GroupKey::tid()})
                .agg({{trace::views::AggOp::Count, "", "n"},
                      {trace::views::AggOp::Sum, "dur", "dsum"},
                      {trace::views::AggOp::Min, "dur", "dmin"},
                      {trace::views::AggOp::Max, "dur", "dmax"},
                      {trace::views::AggOp::Min, "ts", "tmin"},
                      {trace::views::AggOp::Max, "ts", "tmax"}})
                .collect()
                .get());
        dstd::Map<dstd::String, dstd::Vector<double>> rows;
        for (std::int64_t r = 0; r < df.num_rows(); ++r) {
            dstd::String key;
            dstd::Vector<double> values;
            for (std::size_t i = 0; i < df.columns.size(); ++i) {
                const auto c = df.columns[i].materialize();
                double v = 0;
                switch (c.type()) {
                    case dataframe::TypeId::String:
                        key.append(c.string_at(r)).push_back('|');
                        continue;
                    case dataframe::TypeId::Int64:
                        v = static_cast<double>(c.data<std::int64_t>()[r]);
                        break;
                    case dataframe::TypeId::Uint64:
                        v = static_cast<double>(c.data<std::uint64_t>()[r]);
                        break;
                    default:
                        REQUIRE(c.type() == dataframe::TypeId::Float64);
                        v = c.data<double>()[r];
                }
                if (df.names[i] == "pid" || df.names[i] == "tid")
                    key.append(dstd::to_string(v)).push_back('|');
                else
                    values.push_back(v);
            }
            REQUIRE(rows.emplace(std::move(key), std::move(values)).second);
        }
        return rows;
    };
    for (const auto& t : corpus.traces) dstd::fs::remove(t).has_value();
    const auto from_full = summary(corpus.index_of(trace));
    CHECK_FALSE(from_full.empty());
    CHECK(from_full == summary(spilled));
}

TEST_CASE("a name two traces hash differently is an arrow to both hashes") {
    dftu_utils_test::TestEnvironment env{10};
    const auto index_dir = env.dir() / "idx";
    dstd::Vector<dstd::Path> traces;
    for (const char* hash : {"aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb"}) {
        dstd::String out;
        dstd::fmt_append<
            "{\"name\":\"FH\",\"ph\":4  ,\"pid\":1,\"tid\":1,\"args\":{"
            "\"name\":\"/x\",\"value\":\"{}\"}}\n">(out, hash);
        for (int i = 0; i < 20; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ph\":1  ,\"ts\":{},\"dur\":5,\"args\":{"
                "\"fhash\":\"{}\"}}\n">(out, i, 1000 + i, hash);
        const auto plain =
            env.dir() /
            (dstd::String("t") + dstd::to_string(traces.size()) + ".pfw");
        dstd::fs::write_file(dstd::PathView(plain), out).discard();
        const auto gz = dftu_utils_test::with_suffix(plain, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(plain, gz,
                                                                   1024));
        dstd::fs::remove(plain).discard();
        traces.push_back(gz);
    }
    trace::index::IndexerOptions opts;
    opts.index_dir = index_dir;
    dftu_utils_test::ok(
        dftu_utils_test::ok(trace::index::Indexer::open(
                                dftu_utils_test::dstd_paths(traces), opts))
            .build());
    const auto index_path =
        trace::internal::determine_index_path(traces[0], index_dir);
    const trace::index::plan::RowSetFile rowset_files[] = {
        {traces[0], index_path}, {traces[1], index_path}};
    const auto rows = trace::index::plan::stored_rowset(rowset_files, "files");
    REQUIRE(rows);
    CHECK(rows->num_rows() == 2);
    for (const auto& trace : traces) {
        CAPTURE(trace);
        const auto v = trace::views::View::from_file(trace, index_path);
        const auto f = dftu_utils_test::ok(
            dftracer::utils::default_runtime()
                .submit(
                    v.duql(R"(where fhash -> files.path == "/x")").collect())
                .get());
        CHECK(f.num_rows() == 20);
    }
}
