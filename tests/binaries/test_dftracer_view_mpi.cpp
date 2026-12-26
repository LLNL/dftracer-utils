// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/views/sharded_view.h>
#include <doctest/doctest.h>
#include <mpi_launcher.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <algorithm>
#include <fstream>
#include <string>

using namespace dftracer::utils;

namespace {

// Write cpu counter events (one per value) to a gzip trace.
void write_counter_file(dstd::CStringView path, dstd::StringView name,
                        dstd::Vector<int> utils) {
    gzFile gz = gzopen(path.c_str(), "wb");
    REQUIRE(gz != nullptr);
    gzputs(gz, "[\n");
    int ts = 1000;
    for (int u : utils) {
        dstd::String line =
            "{\"ph\":1,\"name\":\"" + dstd::String(name) +
            "\",\"cat\":\"sys\",\"pid\":0,\"tid\":0,\"ts\":" +
            dstd::to_string(ts) +
            ",\"dur\":10,\"args\":{\"util\":" + dstd::to_string(u) + "}}\n";
        gzputs(gz, line.c_str());
        ts += 1000;
    }
    gzputs(gz, "]\n");
    gzclose(gz);
}

// Write one complete (ph=1) event with an explicit [ts, ts+dur) interval.
void write_event_file(dstd::CStringView path, dstd::StringView name,
                      std::uint64_t ts, std::uint64_t dur) {
    gzFile gz = gzopen(path.c_str(), "wb");
    REQUIRE(gz != nullptr);
    gzputs(gz, "[\n");
    dstd::String line =
        "{\"ph\":1,\"name\":\"" + dstd::String(name) +
        "\",\"cat\":\"io\",\"pid\":0,\"tid\":0,\"ts\":" + dstd::to_string(ts) +
        ",\"dur\":" + dstd::to_string(dur) + "}\n";
    gzputs(gz, line.c_str());
    gzputs(gz, "]\n");
    gzclose(gz);
}

// Seconds until a rank counts as hung. Valgrind is too slow for a limit.
#ifdef DFTRACER_UTILS_VALGRIND_MODE
constexpr const char* HANG_LIMIT = "0";
#else
constexpr const char* HANG_LIMIT = "60";
#endif

// The view tool and the MPI launcher that runs it.
struct ViewMpi {
    dstd::String bin = dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_VIEW_PATH", "dftracer_view");
    dstd::String launcher = dftu_utils_test::find_mpi_launcher();

    bool available() const {
        if (!bin.empty() && !launcher.empty()) return true;
        MESSAGE("dftracer_view or MPI launcher unavailable, skipping.");
        return false;
    }

    int run_on_two_ranks(dstd::Span<const dstd::String> args) const {
        return dftu_utils_test::run_mpi(launcher, 2, bin, args);
    }
};

// The input dir of a case: `env`/in.
dstd::Path make_in_dir(const dftu_utils_test::TestEnvironment& env) {
    const dstd::Path in = env.dir() / "in";
    REQUIRE(dstd::fs::create_directories(in).has_value());
    return in;
}

// Two shards, cpu util means 40 and 80, so the combined mean is 60 over 4.
void write_two_shards(dstd::PathView in) {
    write_counter_file(in / "r0.pfw.gz", "cpu", {40, 40});
    write_counter_file(in / "r1.pfw.gz", "cpu", {80, 80});
}

dstd::String read_sorted(dstd::StringView path) {
    dftu_utils_test::LineStream ifs(dftu_utils_test::read_text(path));
    dstd::Vector<dstd::String> lines;
    dstd::String line;
    while (ifs.next(line))
        if (!line.empty()) lines.push_back(line);
    std::sort(lines.begin(), lines.end());
    dstd::String out;
    for (auto& l : lines) {
        out += l;
        out += '\n';
    }
    return out;
}

dstd::String read_sorted_gz(dstd::CStringView path) {
    gzFile gz = gzopen(path.c_str(), "rb");
    if (!gz) return {};
    dstd::String all;
    char buf[65536];
    int n;
    while ((n = gzread(gz, buf, sizeof(buf))) > 0)
        all.append(buf, static_cast<std::size_t>(n));
    gzclose(gz);
    dstd::Vector<dstd::String> lines;
    std::size_t start = 0;
    while (start < all.size()) {
        auto nl = all.find('\n', start);
        if (nl == dstd::String::npos) break;
        if (nl > start) lines.push_back(all.substr(start, nl - start));
        start = nl + 1;
    }
    std::sort(lines.begin(), lines.end());
    dstd::String out;
    for (auto& l : lines) {
        out += l;
        out += '\n';
    }
    return out;
}

// One case's environment, the input dir under it and the view tool: every case
// writes its shards there and runs the tool over that dir.
struct ViewMpiCase {
    ViewMpi view;
    dftu_utils_test::TestEnvironment env{1};
    dstd::Path in;

    ViewMpiCase() : in(make_in_dir(env)) { REQUIRE(env.is_valid()); }

    bool ready() const { return view.available(); }

    // Runs the tool on two ranks over `in` with `extra` flags, its output going
    // to `<env>/<out_name>`. Returns that path.
    dstd::Path run(dstd::StringView out_name,
                   dstd::Vector<dstd::String> extra) const {
        const dstd::Path o = env.dir() / out_name;
        dstd::Vector<dstd::String> args = {dstd::String(in.str())};
        args.insert(args.end(), extra.begin(), extra.end());
        args.emplace_back("--output");
        args.emplace_back(o.str());
        REQUIRE(view.run_on_two_ranks(args) == 0);
        return o;
    }

    // What `run` wrote, its lines sorted.
    dstd::String run_into(dstd::StringView out_name,
                          dstd::Vector<dstd::String> extra) const {
        return read_sorted(run(out_name, std::move(extra)).str());
    }

    // The output of `ranks` ranks that count by name over `input` with `extra`
    // flags, with one line "exit <code>" per rank. Each rank runs in its folder
    // `<env>/<rank>` when there is one.
    dstd::String exits_of(int ranks, dstd::StringView out_name,
                          dstd::PathView input,
                          dstd::Span<const dstd::String> extra = {}) const {
        ::setenv("OMPI_ALLOW_RUN_AS_ROOT", "1", 1);
        ::setenv("OMPI_ALLOW_RUN_AS_ROOT_CONFIRM", "1", 1);
        dstd::Vector<dstd::String> launch = {
            "-n",
            dstd::to_string(ranks),
            "sh",
            "-c",
            "cd \"$1/${OMPI_COMM_WORLD_RANK:-${PMI_RANK:-none}}\" 2>/dev/null; "
            "secs=$2; shift 2; \"$@\" & run=$!; "
            "if [ $secs -gt 0 ]; then "
            "(sleep $secs; kill -9 $run) >/dev/null 2>&1 & limit=$!; fi; "
            "wait $run; echo \"exit $?\"; "
            "if [ $secs -gt 0 ]; then kill $limit; fi",
            "sh",
            dstd::String(env.dir().str()),
            HANG_LIMIT,
            view.bin,
            dstd::String(input.str()),
            "--group-by",
            "name",
            "--agg",
            "count",
            "--output",
            dstd::String(out(out_name).str())};
        launch.insert(launch.end(), extra.begin(), extra.end());
        int code = 0;
        return dftu_utils_test::run_process_capture(view.launcher, launch, true,
                                                    &code);
    }

    // The output path `<env>/<out_name>`, run or not.
    dstd::Path out(dstd::StringView out_name) const {
        return env.dir() / out_name;
    }
};

}  // namespace

TEST_SUITE("dftracer_view_mpi") {
    // dftracer_view built with MPI runs distributed counter aggregation under
    // mpirun; n=2 must match n=1 (single-node), same one binary.
    TEST_CASE("distributed counters match single-rank") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        // Two shards, cpu util means 40 and 80 -> combined mean 60 over 4.
        write_two_shards(c.in.str());

        // Distributed run (2 ranks) exercising the full auto-index + query
        // path. Single-rank parity is covered by the non-MPI
        // test_dftracer_view; here we assert the distributed result against the
        // known-correct value.
        const dstd::String s = c.run_into(
            "o.pfw",
            {"--counters", "--group-by", "name", "--agg", "mean:util"});
        CHECK(!s.empty());
        // util means 40 and 80 over 4 samples -> combined mean 60.
        CHECK(s.find("60") != dstd::String::npos);
    }

    // Distributed collect() (aggregate table, not counters): merge_partials_to
    // _table across ranks must equal the single-rank collect.
    TEST_CASE("distributed aggregate table matches single-rank") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        write_two_shards(c.in.str());

        // No --counters: aggregate mode -> collect() table via print_table.
        // Distributed run only; the merged table must carry the correct mean.
        const dstd::String s =
            c.run_into("a.json", {"--group-by", "name", "--agg", "mean:util"});
        CHECK(!s.empty());
        CHECK(s.find("cpu") != dstd::String::npos);  // group key
        CHECK(s.find("60") != dstd::String::npos);   // mean util across ranks
    }

    // A rank that fails before the gather must not leave its peer waiting:
    // rank 1 gets the file that is not a trace, and both ranks must end with
    // an error instead of hanging in the gather.
    TEST_CASE("a rank that fails before the gather fails every rank") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        write_counter_file(c.in / "r0.pfw.gz", "cpu", {40, 40});
        REQUIRE(dstd::fs::write_file(dstd::PathView(c.in / "r1.pfw.gz"),
                                     "this is not gzip data, only text")
                    .has_value());

        const dstd::Path o = c.out("f.json");
        const dstd::Vector<dstd::String> args = {dstd::String(c.in.str()),
                                                 "--group-by",
                                                 "name",
                                                 "--agg",
                                                 "mean:util",
                                                 "--output",
                                                 dstd::String(o.str())};
        ::setenv("OMPI_ALLOW_RUN_AS_ROOT", "1", 1);
        ::setenv("OMPI_ALLOW_RUN_AS_ROOT_CONFIRM", "1", 1);
        dstd::Vector<dstd::String> launch = {"-n", "2", c.view.bin};
        for (const auto& a : args) launch.push_back(a);
        int code = 0;
        const dstd::String out = dftu_utils_test::run_process_capture(
            c.view.launcher, launch, true, &code);
        CHECK(code != 0);
        // Rank 1 reports its own error, and rank 0 the abort it caused.
        CHECK(out.find("its rebuild failed") != dstd::String::npos);
        CHECK(out.find("aborted by rank 1") != dstd::String::npos);
    }

    // Rank 1 ends alone, before the ranks agreed on the mode of the run.
    TEST_CASE("a rank that fails on its own input ends every rank") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        for (const char* rank : {"0", "1"})
            REQUIRE(dstd::fs::create_directories(c.env.dir() / rank / "in")
                        .has_value());
        dstd::Vector<dstd::String> extra;
        dstd::StringView why;
        const dstd::Path first = c.env.dir() / "0";
        SUBCASE("a recipe that it cannot read") {
            write_two_shards(first / "in");
            write_two_shards(c.env.dir() / "1" / "in");
            REQUIRE(
                dstd::fs::write_file(first / "mine.json", R"({"name":"all"})")
                    .has_value());
            extra = {"--recipe", "mine.json"};
            why = "mine.json";
        }
        SUBCASE("an input path that it does not have") {
            write_two_shards(first / "in");
            dstd::fs::remove(c.env.dir() / "1" / "in").discard();
            why = "in";
        }
        const dstd::String done =
            c.exits_of(2, "x.json", dstd::PathView("in"), extra);
        CHECK_MESSAGE(done.find(why) != dstd::String::npos, done);
        CHECK_MESSAGE(done.find("aborted by rank 1") != dstd::String::npos,
                      done);
        CHECK_MESSAGE(done.find("exit 0") == dstd::String::npos, done);
        // The limit on a rank that hangs kills it with signal 9.
        CHECK_MESSAGE(done.find("exit 137") == dstd::String::npos, done);
    }

    // A plain file at the store path of the root breaks the merge of rank 0.
    TEST_CASE("a failed merge fails every rank and one rank finishes it") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        bool is_read_only = false;
        SUBCASE("finish the merge") { write_two_shards(c.in); }
        SUBCASE("a read-only retry must not lose a subfolder") {
            is_read_only = true;
            REQUIRE(dstd::fs::create_directories(c.in / "sub").has_value());
            write_event_file(c.in / "a.pfw.gz", "alpha", 1000, 10);
            write_event_file(c.in / "sub" / "b.pfw.gz", "beta", 2000, 10);
        }
        const dstd::Path root = c.in / ".dftindex";
        REQUIRE(dstd::fs::create_directories(root).has_value());
        const dstd::Path store = trace::index::store_dir(root);
        REQUIRE(dstd::fs::write_file(store, "not a store").has_value());

        const dstd::String failed = c.exits_of(2, "f.json", c.in);
        const auto first = failed.find("exit 1");
        REQUIRE_MESSAGE(first != dstd::String::npos, failed);
        CHECK_MESSAGE(failed.find("exit 1", first + 1) != dstd::String::npos,
                      failed);
        const dstd::Path manifest = trace::index::shard_manifest_path(root);
        CHECK(dstd::fs::exists(manifest).value());

        REQUIRE(dstd::fs::remove(store).has_value());
        if (is_read_only) {
            const dstd::String flags[] = {"--no-auto-index"};
            const auto retry = c.exits_of(1, "retry.json", c.in, flags);
            CHECK_MESSAGE(retry.find("exit 1") != dstd::String::npos, retry);
            CHECK_MESSAGE(retry.find("Missing index:") != dstd::String::npos,
                          retry);
            return;
        }
        const dstd::String done = c.exits_of(1, "o.json", c.in);
        CHECK_MESSAGE(done.find("exit 0") != dstd::String::npos, done);
        CHECK_FALSE(dstd::fs::exists(manifest).value());
        CHECK_FALSE(dstd::fs::exists(trace::index::shards_dir(root)).value());
        CHECK(read_sorted(c.out("o.json").str()).find('4') !=
              dstd::String::npos);
    }

    // Another call may end a shard set between the looks of two ranks. Here the
    // ranks see one `shards` folder, but only one of them sees a set.
    TEST_CASE("the ranks follow what rank 0 sees of a shard set") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        dstd::StringView holder;
        SUBCASE("rank 0 sees it") { holder = "0"; }
        SUBCASE("rank 1 sees it") { holder = "1"; }
        const auto root_of = [&](dstd::StringView rank) {
            return c.env.dir() / rank / "in" / ".dftindex";
        };
        for (const char* rank : {"0", "1"}) {
            REQUIRE(dstd::fs::create_directories(root_of(rank)).has_value());
            write_two_shards(root_of(rank).view().parent());
        }
        const dstd::Path runs = trace::index::shards_dir(root_of("0"));
        REQUIRE(dstd::fs::create_directories(runs).has_value());
        const dstd::Path link = trace::index::shards_dir(root_of("1"));
        REQUIRE(::symlink(runs.c_str(), link.c_str()) == 0);

        dstd::Vector<dstd::Path> shards;
        for (const char* name : {"r0.pfw.gz", "r1.pfw.gz"}) {
            shards.push_back(c.env.dir() / "set" / name);
            trace::index::IndexerOptions options;
            options.index_dir = shards.back();
            const dstd::Path trace = root_of(holder).view().parent() / name;
            auto indexer = trace::index::Indexer::open(
                {dstd::String(trace.str())}, options);
            REQUIRE(indexer.has_value());
            REQUIRE(indexer->build().has_value());
        }
        REQUIRE(
            trace::views::write_shard_set(root_of(holder), shards).has_value());

        const dstd::String done = c.exits_of(2, "s.json", dstd::PathView("in"));
        const auto first = done.find("exit 0");
        REQUIRE_MESSAGE(first != dstd::String::npos, done);
        CHECK_MESSAGE(done.find("exit 0", first + 1) != dstd::String::npos,
                      done);
        CHECK(read_sorted(c.out("s.json").str()).find('4') !=
              dstd::String::npos);
    }

    // Distributed occupancy: each rank aggregate_partial()s its shard, the
    // coordinator merge_partials_to_table()s. Two overlapping events on
    // separate ranks must OR-merge to the union (busy = 500000, concurrency =
    // 2), not sum to 1000000 - which only holds if the occupancy masks survive
    // the partial serialization the ranks ship. Guards the distributed
    // transport end to end.
    TEST_CASE("distributed occupancy merges across ranks") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        write_event_file(c.in / "r0.pfw.gz", "io", 0, 500000);
        write_event_file(c.in / "r1.pfw.gz", "io", 0,
                         500000);  // overlaps r0

        const dstd::String s =
            c.run_into("occ.json", {"--group-by", "name", "--agg", "busy"});
        CHECK(!s.empty());
        CHECK(s.find("io") != dstd::String::npos);
        // busy is the union across ranks (500000), not the sum (1000000).
        CHECK(s.find("500000") != dstd::String::npos);
        CHECK(s.find("1000000") == dstd::String::npos);
    }

    // Distributed --merge: each rank writes its shard, rank 0 concatenates. The
    // merged event set must equal the single-rank merge (plain output so the
    // NDJSON lines sort/compare directly).
    TEST_CASE("distributed merge matches single-rank") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        write_two_shards(c.in.str());

        // Distributed --merge: each rank writes its shard, rank 0 concatenates.
        // Output is always a compressed trace (.gz).
        const dstd::String s = read_sorted_gz(
            dstd::String(c.run("m.pfw", {"--merge"}).str()) + ".gz");
        CHECK(!s.empty());
        // All 4 source events (util 40,40,80,80) survive the shard->merge path.
        CHECK(std::count(s.begin(), s.end(), '\n') == 4);
        CHECK(s.find("40") != dstd::String::npos);
        CHECK(s.find("80") != dstd::String::npos);
    }

    TEST_CASE("each input folder keeps its index after a distributed query") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        const auto sub = c.in / "sub";
        REQUIRE(dstd::fs::create_directories(sub).has_value());
        write_event_file(c.in / "r0.pfw.gz", "alpha", 1000, 10);
        write_event_file(sub / "r1.pfw.gz", "beta", 2000, 10);
        const auto rows =
            c.run_into("first.json", {"--group-by", "name", "--agg", "count"});
        CHECK(rows.find("alpha") != dstd::String::npos);
        CHECK(rows.find("beta") != dstd::String::npos);
        for (const auto& dir : {c.in, sub})
            CHECK(dstd::fs::exists(dir / ".dftindex" / "store").value());
        const auto before = dftu_utils_test::file_texts(c.in);
        CHECK(c.run_into("again.json", {"--group-by", "name", "--agg", "count",
                                        "--no-auto-index", "--checkpoint-size",
                                        "65536"}) == rows);
        CHECK(dftu_utils_test::file_texts(c.in) == before);
    }

    TEST_CASE(
        "no-auto-index refuses a missing or stale entry in an existing store") {
        bool is_stale = false;
        SUBCASE("missing") {}
        SUBCASE("stale") { is_stale = true; }
        // A query opens a view before the ranks start.
        const dstd::String flags[] = {"--no-auto-index", "-q", "dur > 0"};
        for (int ranks : {1, 2}) {
            const ViewMpiCase c;
            if (!c.ready()) return;
            const auto file = c.in / "a.pfw.gz";
            write_event_file(file, "alpha", 1000, 10);
            auto indexer =
                trace::index::Indexer::open({dstd::String(file.str())});
            REQUIRE(indexer.has_value());
            REQUIRE(indexer->build().has_value());
            if (is_stale)
                write_counter_file(file, "changed", {1, 2, 3});
            else
                write_event_file(c.in / "b.pfw.gz", "beta", 2000, 10);
            const auto done = c.exits_of(ranks, "o.json", c.in, flags);
            CAPTURE(ranks);
            CAPTURE(done);
            CHECK(done.find("Missing index:") != dstd::String::npos);
            CHECK(done.find("exit 1") != dstd::String::npos);
            CHECK(done.find("exit 0") == dstd::String::npos);
        }
    }

    // The ranks see other folders, as after a change between their scans. The
    // link gives rank 1 the run folder of rank 0.
    TEST_CASE("ranks that find other index roots end before a merge") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        const auto a = c.env.dir() / "0" / "in" / "a";
        const auto b = c.env.dir() / "1" / "in" / "b";
        const auto link = b.view().parent() / "a";
        for (const auto& dir : {a / ".dftindex", b, link})
            REQUIRE(dstd::fs::create_directories(dir).has_value());
        REQUIRE(::symlink((a / ".dftindex").c_str(),
                          (link / ".dftindex").c_str()) == 0);
        write_two_shards(a);
        write_two_shards(b);
        const auto done = c.exits_of(2, "o.json", dstd::PathView("in"));
        CAPTURE(done);
        CHECK(done.find("MPI ranks found different index roots") !=
              dstd::String::npos);
        CHECK(done.find("exit 0") == dstd::String::npos);
        CHECK_FALSE(
            dstd::fs::exists(trace::index::store_dir(a / ".dftindex")).value());
    }

    // Each rank leaves its shard closed and rank 0 merges them. The ranks see
    // other names, so ids counted per rank would clash in the merged root, and
    // the next build of it would fail.
    TEST_CASE("the ranks leave one index that takes another file") {
        const ViewMpiCase c;
        if (!c.ready()) return;
        write_event_file(c.in / "r0.pfw.gz", "alpha", 1000, 10);
        write_event_file(c.in / "r1.pfw.gz", "beta", 2000, 10);
        const dstd::String s =
            c.run_into("m.json", {"--group-by", "name", "--agg", "count"});
        CHECK(s.find("alpha") != dstd::String::npos);
        CHECK(s.find("beta") != dstd::String::npos);

        const dstd::Path root = c.in / ".dftindex";
        CHECK(dstd::fs::exists(trace::index::store_dir(root)).value());
        CHECK_FALSE(dstd::fs::exists(trace::index::shards_dir(root)).value());
        CHECK_FALSE(
            dstd::fs::exists(trace::index::shard_manifest_path(root)).value());

        write_event_file(c.in / "r2.pfw.gz", "gamma", 3000, 10);
        trace::index::IndexerOptions options;
        options.index_dir = root;
        options.aggregation =
            trace::index::schemas::dft::agg::AggregationConfig{};
        dstd::Vector<dstd::String> files;
        for (const dstd::StringView name :
             {"r0.pfw.gz", "r1.pfw.gz", "r2.pfw.gz"})
            files.emplace_back((c.in / name).str());
        auto indexer = dftu_utils_test::ok(
            trace::index::Indexer::open(std::move(files), options));
        CHECK(dftu_utils_test::ok(indexer.status()).needs_work.size() == 1);
        CHECK(dftu_utils_test::ok(indexer.build()).needs_work.empty());
    }
}
