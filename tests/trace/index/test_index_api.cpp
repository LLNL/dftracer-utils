// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/open_count.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/store/writer.h>
#include <dftracer/utils/trace/index/build/file_group.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/store_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

constexpr std::size_t CHECKPOINT = 4096;
constexpr dstd::StringView PLUGIN = "test_ext";

constexpr trace::index::store::IndexExtension PATH_KEYED[] = {
    trace::index::store::IndexExtension::Zonemap,
    trace::index::store::IndexExtension::Bloom,
    trace::index::store::IndexExtension::Counts,
    trace::index::store::IndexExtension::Postings};

constexpr trace::index::store::IndexExtension BUILT_IN[] = {
    trace::index::store::IndexExtension::Members,
    trace::index::store::IndexExtension::Zonemap,
    trace::index::store::IndexExtension::Bloom,
    trace::index::store::IndexExtension::Counts,
    trace::index::store::IndexExtension::Postings,
    trace::index::store::IndexExtension::Stats,
    trace::index::store::IndexExtension::Catalog,
    trace::index::store::IndexExtension::Profile,
    trace::index::store::IndexExtension::Metadata,
    trace::index::store::IndexExtension::Agg,
    trace::index::store::IndexExtension::Rowset};

dstd::String str(dstd::StringView view) {
    return dstd::String(view.data(), view.size());
}

dstd::Expected<void, dstd::Error> run(
    coro::CoroTask<dstd::Expected<void, dstd::Error>> task) {
    return dftracer::utils::default_runtime().submit(std::move(task)).get();
}

// Stages a build the way a spill task does: it claims the build, stages the
// puts it made, and gives the build up.
void stage(trace::index::FileBuild& build) {
    auto claim = dftu_utils_test::ok(dftracer::utils::default_runtime()
                                         .submit(trace::index::claim(build))
                                         .get());
    REQUIRE(claim);
    REQUIRE(run(claim->stage()).has_value());
}

template <class T>
T take(dstd::Expected<T, dstd::Error> result) {
    REQUIRE(result.has_value());
    return std::move(*result);
}

void ok(dstd::Expected<void, dstd::Error> result) {
    REQUIRE(result.has_value());
}

dstd::Path build_into(dstd::PathView dir,
                      dstd::Span<const dstd::String> traces) {
    const auto index_path = dir / ".dftindex";
    for (const auto& trace : traces)
        REQUIRE(dftu_utils_test::build_index(trace, index_path, CHECKPOINT));
    return index_path;
}

void put_plugin_extension(dstd::PathView index_path,
                          dstd::Span<const dstd::String> traces) {
    auto opened = Index::open(index_path);
    REQUIRE(opened.has_value());
    for (const auto& trace : traces) {
        const dstd::String key = fileio::get_logical_path(trace);
        auto build = take(trace::index::rebuild(*opened, key));
        trace::index::put_plugin(
            build, PLUGIN, 3, 7,
            {{0, dstd::String("first")}, {1, dstd::String("second")}},
            dstd::nullopt);
        ok(run(build.commit()));
    }
}

dstd::Vector<dstd::String> create_traces(dftu_utils_test::TestEnvironment& env,
                                         const dstd::Path& dir) {
    dstd::Vector<dstd::String> traces;
    for (const char* name : {"c.pfw.gz", "a.pfw.gz", "b.pfw.gz"}) {
        const dstd::Path created = env.create_dft_test_gzip_file(120);
        REQUIRE_FALSE(created.empty());
        const dstd::String renamed((dir / name).str());
        REQUIRE(dstd::fs::rename(created, renamed).has_value());
        traces.push_back(renamed);
    }
    return traces;
}

struct PartialRow {
    std::uint64_t chunk = 0;
    std::uint32_t cat = 0;
    std::uint32_t name = 0;
    std::uint32_t host = 0;
    std::uint32_t extra = 0;
    schemas::dft::agg::PartialKind kind = schemas::dft::agg::PartialKind::Event;
    dstd::String bytes;
};

dstd::Vector<PartialRow> partials(const trace::index::Snapshot& snapshot,
                                  const FileRef& file) {
    dstd::Vector<PartialRow> rows;
    ok(trace::index::for_each_agg_partial(
        snapshot, file,
        [&](std::uint64_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t host, std::uint32_t extra,
            schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            rows.push_back(
                {chunk, cat, name, host, extra, kind,
                 dstd::String(reinterpret_cast<const char*>(bytes.data()),
                              bytes.size())});
            return true;
        }));
    return rows;
}

using Blocks =
    dstd::Vector<dstd::Pair<std::uint64_t, schemas::dft::agg::ChunkColumns>>;

Blocks blocks(const trace::index::Snapshot& snapshot, const FileRef& file) {
    dstd::Vector<dstd::Pair<std::uint64_t, schemas::dft::agg::ChunkColumns>>
        out;
    ok(trace::index::for_each_agg_chunk_columns(
        snapshot, file,
        [&](std::uint64_t chunk, const schemas::dft::agg::ChunkColumns& block) {
            out.emplace_back(chunk, block);
            return true;
        }));
    return out;
}

void check_block(const schemas::dft::agg::ChunkColumns& got,
                 const schemas::dft::agg::ChunkColumns& expected) {
    CHECK(got.chunk == expected.chunk);
    CHECK(got.rows == expected.rows);
    REQUIRE(got.ids.size() == expected.ids.size());
    REQUIRE(got.texts.size() == expected.texts.size());
    for (std::size_t i = 0; i < got.ids.size(); ++i)
        CHECK(got.ids[i] == expected.ids[i]);
    for (std::size_t i = 0; i < got.texts.size(); ++i)
        CHECK(str(got.texts[i]) == str(expected.texts[i]));
    CHECK(got.cat == expected.cat);
    CHECK(got.name == expected.name);
    CHECK(got.host == expected.host);
    CHECK(got.file == expected.file);
    CHECK(got.ts == expected.ts);
    CHECK(got.dur == expected.dur);
    CHECK(got.has_dur == expected.has_dur);
    CHECK(got.pid == expected.pid);
    CHECK(got.tid == expected.tid);
    CHECK(got.phase == expected.phase);
    trace_index_helpers::check_columns_match(got.columns, expected.columns);
}

void check_file(const trace::index::Snapshot& snapshot, const FileRef& file,
                bool has_plugin) {
    const auto hash = trace::index::file_hash(snapshot, file);
    REQUIRE(hash.has_value());
    CHECK(file.stat().hash == *hash);

    const auto types = take(trace::index::file_column_types(snapshot, file));
    CHECK_FALSE(types.empty());

    const auto members = take(trace::index::members(snapshot, file));
    CHECK(members.size() > 0);
    for (std::size_t i = 0; i < members.size(); ++i)
        CHECK(members[i].member_idx == i);

    const auto spans = take(trace::index::spans(snapshot, file));
    trace_index_helpers::check_spans_match_members(spans, members);

    const auto meta = take(trace::index::file_metadata(snapshot, file));
    REQUIRE(meta.has_value());
    CHECK(meta->line_count > 0);

    const auto chunks = take(trace::index::chunk_stats(snapshot, file));
    CHECK(chunks.size() > 0);
    for (std::size_t i = 0; i < chunks.size(); ++i)
        CHECK(chunks[i].checkpoint_idx == i);

    const auto scalar = take(trace::index::scalar_stats(snapshot, file));
    if (scalar) CHECK(scalar->stats.total_events > 0);

    const auto catalog = take(trace::index::catalog(snapshot, file));
    CHECK(catalog.size() > 0);

    CHECK_FALSE(
        take(trace::index::rowset(snapshot, file, "missing")).has_value());

    dstd::HashMap<std::uint32_t, dstd::String> texts;
    ok(trace::index::agg_file_texts(snapshot, file, texts));

    const auto stored_blocks = blocks(snapshot, file);
    for (const auto& [chunk, block] : stored_blocks) {
        const auto one =
            take(trace::index::agg_chunk_columns(snapshot, file, chunk));
        REQUIRE(one.has_value());
        check_block(*one, block);
        REQUIRE(block.texts.size() == block.ids.size());
        for (std::size_t i = 0; i < block.ids.size(); ++i) {
            const auto at = texts.find(block.ids[i]);
            CHECK(str(block.texts[i]) ==
                  (at == texts.end() ? dstd::String() : str(at->second)));
        }
    }
    const std::uint64_t absent_chunk =
        stored_blocks.empty() ? 0 : stored_blocks.back().first + 1000;
    CHECK_FALSE(
        take(trace::index::agg_chunk_columns(snapshot, file, absent_chunk))
            .has_value());

    for (trace::index::store::IndexExtension ext : PATH_KEYED) {
        const auto paths = take(trace::index::paths(snapshot, file, ext));
        CHECK(std::is_sorted(paths.begin(), paths.end()));
        for (const auto& path : paths) {
            const auto granules =
                take(trace::index::granules(snapshot, file, ext, path));
            CHECK(std::is_sorted(granules.begin(), granules.end(),
                                 [](const auto& a, const auto& b) {
                                     return a.first < b.first;
                                 }));
            if (ext == trace::index::store::IndexExtension::Postings) {
                const auto posting_granules = take(
                    trace::index::posting_granules(snapshot, file, path, 1));
                CHECK(
                    take(trace::index::has_posting(snapshot, file, path, 1)) ==
                    !posting_granules.empty());
            }
        }
    }

    for (trace::index::store::IndexExtension ext : BUILT_IN) {
        const auto typed = trace::index::extension_state(snapshot, file, ext);
        const bool current =
            trace::index::extension_current(snapshot, file, ext);
        if (current) {
            REQUIRE(typed.has_value());
            CHECK(typed->ready);
        }
        const Freshness got =
            snapshot.extension(file, ext, typed ? typed->params_hash : 0);
        if (current) {
            CHECK(got == Freshness::Current);
        } else {
            CHECK(got != Freshness::Current);
        }
    }

    CHECK_FALSE(trace::index::extension_state(
        snapshot, file, trace::index::store::IndexExtension::Plugin));

    if (!has_plugin) return;
    const auto plugins = take(trace::index::plugins(snapshot, file));
    REQUIRE(plugins.size() == 1);
    CHECK(str(plugins[0].name) == PLUGIN);
    CHECK(plugins[0].version == 3);
    CHECK(plugins[0].params_hash == 7);
    CHECK(plugins[0].ready);
    const auto data = take(trace::index::plugin(snapshot, file, PLUGIN));
    REQUIRE(data.has_value());
    REQUIRE(data->granules.size() == 2);
    CHECK(str(data->granules[0].second) == "first");
    CHECK(str(data->granules[1].second) == "second");
    CHECK_FALSE(data->file.has_value());
    CHECK_FALSE(
        take(trace::index::plugin(snapshot, file, "absent")).has_value());
}

SourceStat stat_of(std::uint64_t mtime, std::uint64_t size,
                   std::uint64_t hash = 0) {
    SourceStat stat;
    stat.mtime = mtime;
    stat.size = size;
    stat.hash = hash;
    return stat;
}

trace::index::store::IndexExtension MEMBERS =
    trace::index::store::IndexExtension::Members;

void put_members(trace::index::FileBuild& build, std::uint64_t count) {
    trace::index::put_file_metadata(build, 4096, 10 * count, 100 * count,
                                    false);
    for (std::uint64_t i = 0; i < count; ++i) {
        dftracer::utils::trace::index::gzip::GzipMemberRecord member;
        member.member_idx = i;
        member.c_offset = i * 50;
        member.c_size = 50;
        member.uc_offset = i * 100;
        member.uc_size = 100;
        member.first_line_num = i * 10 + 1;
        member.last_line_num = i * 10 + 10;
        trace::index::put_gzip_member(build, member);
    }
    build.finish(MEMBERS, 11);
}

void put_stats(trace::index::FileBuild& build, std::uint64_t chunks) {
    for (std::uint64_t i = 0; i < chunks; ++i) {
        dftracer::utils::trace::index::schemas::dft::ChunkStatistics stats;
        stats.total_events = 5 + i;
        stats.min_timestamp_us = 100 * i;
        stats.max_timestamp_us = 100 * i + 50;
        trace::index::put_chunk_statistics(build, i, stats);
    }
    build.finish(trace::index::store::IndexExtension::Stats, 12);
}

void put_catalog(trace::index::FileBuild& build) {
    trace::index::store::PathStat stat;
    stat.type = trace::index::store::PathType::Int;
    stat.seen = 1U << static_cast<unsigned>(trace::index::store::PathType::Int);
    stat.count = 7;
    trace::index::put_catalog_path(build, "args.size", stat);
    build.finish(trace::index::store::IndexExtension::Catalog, 13);
}

void commit_members(const Index& index, dstd::PathView path,
                    const SourceStat& stat, std::uint64_t members,
                    std::uint64_t chunks = 0) {
    auto build = take(index.build(path, stat));
    put_members(build, members);
    if (chunks != 0) put_stats(build, chunks);
    REQUIRE(run(build.commit()).has_value());
}

struct IndexRoot {
    dftu_utils_test::TestEnvironment env;
    dstd::Path root;

    IndexRoot() {
        REQUIRE(env.is_valid());
        root = (env.dir() / ".dftindex").str();
    }
};

struct OpenIndex : IndexRoot {
    dstd::Expected<Index, dstd::Error> opened = Index::open(root);

    OpenIndex() { REQUIRE(opened.has_value()); }
};

}  // namespace

TEST_CASE("the index api reads a built index and a plugin extension") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::Path root(env.dir());
    REQUIRE(dstd::fs::create_directories(root).has_value());
    const auto traces = create_traces(env, root);
    const auto index_path = build_into(root, traces);
    put_plugin_extension(index_path, traces);

    auto opened = Index::open(index_path.str());
    REQUIRE(opened.has_value());
    const auto snapshot = take(opened->snapshot());

    const auto files = take(snapshot.files());
    REQUIRE(files.size() == 3);
    dstd::Vector<dstd::String> paths;
    for (const FileRef& file : files) paths.push_back(str(file.path()));
    CHECK(std::is_sorted(paths.begin(), paths.end()));
    dstd::Vector<dstd::String> expected;
    for (const auto& trace : traces)
        expected.push_back(fileio::get_logical_path(trace));
    std::sort(expected.begin(), expected.end());
    CHECK(paths == expected);

    for (const FileRef& file : files) {
        CHECK(snapshot.file(file.path()).has_value());
        check_file(snapshot, file, true);
    }
    CHECK_FALSE(snapshot.file("/no/such/file").has_value());

    for (const auto& trace : traces) {
        dftracer::utils::common::InputFileStat st;
        REQUIRE(dftracer::utils::common::stat_input(trace, st));
        const dstd::String logical = fileio::get_logical_path(trace);
        const Freshness got = snapshot.freshness(
            logical, stat_of(static_cast<std::uint64_t>(st.mtime), st.size));
        CHECK(got == Freshness::Current);
        CHECK(snapshot.freshness(logical, stat_of(st.mtime + 1, st.size)) ==
              Freshness::Stale);
    }
}

TEST_CASE("each root keeps its own aggregation config and time bounds") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto sub = env.dir() / "sub";
    REQUIRE(dstd::fs::create_directories(sub).has_value());
    const auto a = env.dir() / "a.pfw.gz";
    const auto b = sub / "b.pfw.gz";
    ok(dstd::fs::rename(env.create_dft_test_gzip_file(10), a));
    ok(dstd::fs::rename(env.create_dft_test_gzip_file(20), b));
    IndexerOptions options;
    options.aggregation.time_interval_us = 100000;
    const dstd::Vector<dstd::String> files{str(a.str()), str(b.str())};
    for (int pass = 0; pass < 2; ++pass) {
        auto indexer = take(Indexer::open(files, options));
        CHECK(take(indexer.build()).needs_work.empty());
        for (const auto& dir : {env.dir(), sub}) {
            const auto snapshot =
                take(take(Index::open(dir / ".dftindex")).snapshot());
            const auto cfg =
                take(schemas::dft::agg::tier::read_config(snapshot));
            REQUIRE(cfg);
            CHECK(cfg->time_interval_us ==
                  options.aggregation.time_interval_us);
            const auto bounds =
                take(schemas::dft::agg::tier::read_time_bounds(snapshot));
            REQUIRE(bounds);
            CHECK(bounds->max_bucket == (dir == sub ? 1002000000 : 1001000000));
        }
        options.aggregation.time_interval_us = 50000;
    }
}

TEST_CASE("a build fails when the index of one of its folders cannot be") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto closed = env.dir() / "closed";
    REQUIRE(dstd::fs::create_directories(closed).has_value());
    const auto a = env.dir() / "a.pfw.gz";
    const auto b = closed / "b.pfw.gz";
    ok(dstd::fs::rename(env.create_dft_test_gzip_file(10), a));
    ok(dstd::fs::rename(env.create_dft_test_gzip_file(20), b));
    ok(dstd::fs::write_file(closed / ".dftindex", "x"));
    auto indexer = take(Indexer::open({str(a.str()), str(b.str())}, {}));
    CHECK_FALSE(indexer.build().has_value());
    CHECK_FALSE(default_runtime()
                    .block_on(build::ensure_indexes_fresh({}, {a, b}, {}))
                    .has_value());
}

TEST_CASE("a build names each failed file of a closed folder once") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto good = env.dir() / "good.pfw.gz";
    const auto bad = env.dir() / "bad.pfw.gz";
    ok(dstd::fs::rename(env.create_dft_test_gzip_file(10), good));
    ok(dstd::fs::write_file(bad, "not a gzip file"));
    ok(dstd::fs::write_file(env.dir() / ".dftindex", "x"));
    for (const char* stage : {"never", "always"}) {
        CAPTURE(stage);
        ::setenv("DFTRACER_UTILS_INDEX_STAGE", stage, 1);
        build::ResolveAndBuildInput input;
        input.files = {good, bad};
        input.require_checkpoints = true;
        input.report_failed_roots = true;
        const auto built = default_runtime().block_on(
            build::resolve_and_build_index(std::move(input)));
        ::unsetenv("DFTRACER_UTILS_INDEX_STAGE");
        REQUIRE(built.has_value());
        dstd::Vector<dstd::Path> failed;
        for (const auto& failure : built->failures)
            failed.push_back(failure.file_path);
        std::sort(failed.begin(), failed.end());
        CHECK(failed == dstd::Vector<dstd::Path>{bad, good});
    }
}

TEST_CASE("the typed agg readers read what the aggregation store reads") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::Path root(env.dir());
    REQUIRE(dstd::fs::create_directories(root).has_value());
    const auto traces = create_traces(env, root);

    trace::index::IndexerOptions options;
    options.index_dir = root.str();
    options.checkpoint_size = CHECKPOINT;
    options.parallelism = 4;
    schemas::dft::agg::AggregationConfig config;
    config.time_interval_us = 100000;
    options.aggregation = config;
    auto indexer =
        dftu_utils_test::ok(trace::index::Indexer::open(traces, options));
    dftu_utils_test::ok(indexer.build());

    const dstd::Path index_path = root / ".dftindex";
    auto opened = Index::open(index_path);
    REQUIRE(opened.has_value());
    const auto snapshot = take(opened->snapshot());

    const auto config_read =
        take(schemas::dft::agg::tier::read_config(snapshot));
    REQUIRE(config_read.has_value());
    CHECK(config_read->params_hash == config.params_hash());
    CHECK(config_read->time_interval_us == config.time_interval_us);
    CHECK(config_read->group_by_file);

    const auto bounds =
        take(schemas::dft::agg::tier::read_time_bounds(snapshot));
    REQUIRE(bounds.has_value());
    CHECK(bounds->min_bucket <= bounds->max_bucket);

    const auto raw_config = take(trace::index::agg_meta(snapshot, "config"));
    REQUIRE(raw_config.has_value());
    CHECK_FALSE(raw_config->empty());
    CHECK_FALSE(take(trace::index::agg_meta(snapshot, "absent")).has_value());

    const auto files = take(snapshot.files());
    REQUIRE(files.size() == traces.size());
    std::size_t block_count = 0;
    std::size_t partial_count = 0;
    for (const FileRef& file : files) {
        check_file(snapshot, file, false);
        const auto rows = partials(snapshot, file);
        partial_count += rows.size();

        dstd::HashMap<std::uint32_t, dstd::String> texts;
        ok(trace::index::agg_file_texts(snapshot, file, texts));
        REQUIRE(texts.size() > 0);
        for (const auto& row : rows)
            for (const std::uint32_t id :
                 {row.cat, row.name, row.host, row.extra})
                CHECK(texts.contains(id));
        ok(trace::index::for_each_agg_chunk_columns(
            snapshot, file,
            [&](std::uint64_t, const schemas::dft::agg::ChunkColumns&) {
                ++block_count;
                return true;
            }));
    }
    // These traces hold no system counter rows, the only rows a block keeps.
    CHECK(block_count == 0);
    CHECK(partial_count >= files.size());
    CHECK_FALSE(snapshot.file("/no/such/file").has_value());
}

TEST_CASE("one dictionary id has the text of its own file") {
    OpenIndex fixture;
    auto& opened = fixture.opened;

    const auto commit_entry = [&](dstd::PathView path, std::uint32_t id,
                                  dstd::StringView text) {
        auto build = take(opened->build(path, stat_of(1000, 4000, 9)));
        put_members(build, 1);
        trace::index::put_agg_dictionary_entry(build, id, text);
        build.finish(trace::index::store::IndexExtension::Agg, 21);
        REQUIRE(run(build.commit()).has_value());
    };
    const auto texts_of = [&](dstd::StringView path) {
        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        dstd::HashMap<std::uint32_t, dstd::String> texts;
        ok(trace::index::agg_file_texts(snapshot, *file, texts));
        return texts;
    };

    commit_entry("/traces/two.pfw.gz", 9, "later");
    CHECK(texts_of("/traces/two.pfw.gz").at(9) == "later");

    commit_entry("/traces/one.pfw.gz", 9, "earlier");
    commit_entry("/traces/three.pfw.gz", 5, "third");
    CHECK(texts_of("/traces/one.pfw.gz").at(9) == "earlier");
    CHECK(texts_of("/traces/two.pfw.gz").at(9) == "later");
    CHECK(texts_of("/traces/three.pfw.gz").at(5) == "third");
    CHECK(texts_of("/traces/three.pfw.gz").size() == 1);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a root whose close failed closes on the next call") {
    IndexRoot fixture;
    const dstd::Path from = fixture.env.dir() / "from" / ".dftindex";
    {
        auto index = take(Index::open(from));
        commit_members(index, "/traces/closed.pfw.gz", stat_of(1000, 4000, 9),
                       1);
    }
    dftracer::utils::store::internal::set_lock_errno(ENOLCK);
    const auto failed = run(trace::index::close_root(from));
    dftracer::utils::store::internal::set_lock_errno(0);
    REQUIRE_FALSE(failed.has_value());

    const auto closed = run(trace::index::close_root(from));
    if (!closed.has_value()) FAIL(closed.error().format().c_str());
    // Only the files of a closed store move.
    CHECK(take(trace::index::adopt_root(from, fixture.root)) == 1);
    const auto snapshot = take(take(Index::open(fixture.root)).snapshot());
    CHECK(snapshot.file("/traces/closed.pfw.gz").has_value());
}
#endif

TEST_CASE("a close under another name of the root lets its store go") {
    IndexRoot fixture;
    const dstd::String plain(fixture.root.str());
    const dstd::String slash = plain + "/";
    const dstd::String dotted(
        (fixture.env.dir() / "." / ".." / fixture.env.dir().view().filename() /
         ".dftindex")
            .str());
    const dstd::Pair<dstd::String, dstd::String> names[] = {
        {slash, plain}, {plain, slash}, {dotted, plain}, {plain, dotted}};
    for (const auto& [opened, closed] : names) {
        CAPTURE(opened);
        CAPTURE(closed);
        dstd::fs::remove_all(fixture.root).discard();
        trace::index::release_root(fixture.root);
        commit_members(take(Index::open(opened)), "/traces/a.pfw.gz",
                       stat_of(1, 10, 1), 2, 2);
        const std::uint64_t opens = dftracer::utils::store::internal::opens();
        REQUIRE(run(trace::index::close_root(dstd::Path(closed))).has_value());
        const auto snapshot = take(take(Index::open(opened)).snapshot());
        CHECK(snapshot.file("/traces/a.pfw.gz").has_value());
        CHECK(dftracer::utils::store::internal::opens() == opens + 1);
    }
}

TEST_CASE("a copy at another format version is not current") {
    OpenIndex fixture;
    const dstd::Path& root = fixture.root;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/versioned.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);

    commit_members(*opened, path, stat, 1);

    auto store = dftracer::utils::store::Store::open(
        (dstd::PathView(root) / "store").str());
    REQUIRE(store.has_value());
    dftracer::utils::store::NamespaceSpec spec;
    const dstd::String name = trace::index::store::store_layout::namespace_name(
        trace::index::store::IndexExtension::Profile);
    spec.name.assign(name.data(), name.size());
    spec.format_version = trace::index::store::layout::ext_version(
                              trace::index::store::IndexExtension::Profile) +
                          1;
    auto ns = store->ns(spec);
    REQUIRE(ns.has_value());
    const dftracer::utils::store::ScopeKey scope =
        dftracer::utils::store::ScopeKey::file(path);
    dftracer::utils::store::Batch batch = store->batch(*ns, scope);
    batch.put(dstd::ByteView("\x02\x00", 2), dstd::ByteView());
    REQUIRE(run(store->commit(std::move(batch))).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    CHECK_FALSE(trace::index::extension_current(
        snapshot, *file, trace::index::store::IndexExtension::Profile));
    CHECK(trace::index::extension_current(
        snapshot, *file, trace::index::store::IndexExtension::Members));
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Profile,
                             0) != Freshness::Current);
    CHECK_FALSE(trace::index::extension_state(
        snapshot, *file, trace::index::store::IndexExtension::Profile));
    CHECK(trace::index::extension_state(
        snapshot, *file, trace::index::store::IndexExtension::Members));
    CHECK_FALSE(take(trace::index::schema(snapshot, *file)).has_value());
}

TEST_CASE("a committed FileBuild is visible whole and only after the commit") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/one.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);

    const auto before = take(opened->snapshot());
    CHECK_FALSE(before.file(path).has_value());

    auto build = take(opened->build(path, stat));
    put_members(build, 2);
    put_stats(build, 3);
    put_catalog(build);

    const auto during = take(opened->snapshot());
    CHECK_FALSE(during.file(path).has_value());
    CHECK(during.freshness(path, stat) == Freshness::Missing);

    REQUIRE(run(build.commit()).has_value());

    const auto after = take(opened->snapshot());
    const auto file = after.file(path);
    REQUIRE(file.has_value());
    CHECK(file->stat().mtime == stat.mtime);
    CHECK(file->stat().size == stat.size);
    CHECK(file->stat().hash == stat.hash);
    CHECK(take(trace::index::members(after, *file)).size() == 2);
    CHECK(take(trace::index::spans(after, *file)).size() == 2);
    CHECK(take(trace::index::chunk_stats(after, *file)).size() == 3);
    CHECK(take(trace::index::catalog(after, *file)).size() == 1);
    CHECK(after.extension(*file, trace::index::store::IndexExtension::Members,
                          11) == Freshness::Current);
    CHECK(after.extension(*file, trace::index::store::IndexExtension::Stats,
                          12) == Freshness::Current);
    CHECK(after.extension(*file, trace::index::store::IndexExtension::Catalog,
                          13) == Freshness::Current);
    CHECK(after.extension(*file, trace::index::store::IndexExtension::Stats,
                          99) == Freshness::Stale);
    CHECK(after.extension(*file, trace::index::store::IndexExtension::Zonemap,
                          0) == Freshness::Missing);

    CHECK_FALSE(before.file(path).has_value());
    CHECK_FALSE(during.file(path).has_value());
    CHECK(take(opened->snapshot()).files()->size() == 1);

    SUBCASE("a snapshot taken before a rebuild keeps the old data") {
        const SourceStat changed = stat_of(2000, 5000, 10);
        commit_members(*opened, path, changed, 1, 1);

        const auto latest = take(opened->snapshot());
        const auto fresh = latest.file(path);
        REQUIRE(fresh.has_value());
        CHECK(fresh->stat().mtime == changed.mtime);
        CHECK(take(trace::index::members(latest, *fresh)).size() == 1);
        CHECK(take(trace::index::chunk_stats(latest, *fresh)).size() == 1);
        CHECK(latest.freshness(path, changed) == Freshness::Current);
        CHECK(latest.freshness(path, stat) == Freshness::Stale);
        CHECK(latest.extension(*fresh,
                               trace::index::store::IndexExtension::Catalog,
                               13) == Freshness::Stale);

        CHECK(take(trace::index::members(after, *file)).size() == 2);
        CHECK(take(trace::index::chunk_stats(after, *file)).size() == 3);
        CHECK(after.freshness(path, stat) == Freshness::Current);
    }

    SUBCASE("remove drops every extension") {
        REQUIRE(run(opened->remove(path)).has_value());
        const auto gone = take(opened->snapshot());
        CHECK_FALSE(gone.file(path).has_value());
        CHECK(gone.freshness(path, stat) == Freshness::Missing);
        CHECK(take(gone.files()).empty());
        CHECK(after.file(path).has_value());
        REQUIRE(run(opened->remove(path)).has_value());
        REQUIRE(run(opened->remove("/traces/unknown.pfw.gz")).has_value());
    }
}

TEST_CASE("a FileBuild that is never committed leaves no trace") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/dropped.pfw.gz";
    {
        auto build = take(opened->build(path, stat_of(1, 2)));
        put_members(build, 2);
        put_stats(build, 2);
    }
    const auto snapshot = take(opened->snapshot());
    CHECK_FALSE(snapshot.file(path).has_value());
    CHECK(take(snapshot.files()).empty());
    CHECK(snapshot.freshness(path, stat_of(1, 2)) == Freshness::Missing);
}

TEST_CASE("freshness reports current, stale, missing and failed") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String good = "/traces/good.pfw.gz";
    const dstd::String bad = "/traces/bad.pfw.gz";
    const SourceStat stat = stat_of(500, 800);

    auto build = take(opened->build(good, stat));
    put_members(build, 1);
    trace::index::fail_extension(
        build, trace::index::store::IndexExtension::Stats, 12);
    REQUIRE(run(build.commit()).has_value());

    auto failing = take(opened->build(bad, stat));
    trace::index::fail_extension(
        failing, trace::index::store::IndexExtension::Members, 11);
    REQUIRE(run(failing.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    CHECK(snapshot.freshness(good, stat) == Freshness::Current);
    CHECK(snapshot.freshness(good, stat_of(501, 800)) == Freshness::Stale);
    CHECK(snapshot.freshness(good, stat_of(500, 801)) == Freshness::Stale);
    CHECK(snapshot.freshness("/traces/none.pfw.gz", stat) ==
          Freshness::Missing);
    CHECK(snapshot.freshness(bad, stat) == Freshness::Failed);

    const auto file = snapshot.file(good);
    REQUIRE(file.has_value());
    CHECK(snapshot.extension(*file, trace::index::store::IndexExtension::Stats,
                             12) == Freshness::Failed);
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Members,
                             11) == Freshness::Current);
    CHECK(snapshot.extension(*file, trace::index::store::IndexExtension::Plugin,
                             0) == Freshness::Missing);
}

TEST_CASE("a FileBuild with an unfinished extension does not commit") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/unfinished.pfw.gz";
    auto build = take(opened->build(path, stat_of(1, 2)));
    put_members(build, 1);
    trace::index::put_chunk_statistics(build, 0, {});
    CHECK_FALSE(run(build.commit()).has_value());
    CHECK_FALSE(take(opened->snapshot()).file(path).has_value());
}

TEST_CASE("a group of FileBuilds becomes visible together") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String a = "/traces/group_a.pfw.gz";
    const dstd::String b = "/traces/group_b.pfw.gz";
    const dstd::String bad = "/traces/group_bad.pfw.gz";
    auto build_a = take(opened->build(a, stat_of(1, 2)));
    auto build_b = take(opened->build(b, stat_of(3, 4)));
    auto build_bad = take(opened->build(bad, stat_of(5, 6)));
    put_members(build_a, 1);
    put_stats(build_a, 2);
    put_members(build_b, 3);
    put_members(build_bad, 1);
    trace::index::put_chunk_statistics(build_bad, 0, {});

    CHECK_FALSE(take(opened->snapshot()).file(a).has_value());
    trace::index::FileBuild* group[] = {&build_a, &build_bad, &build_b};
    auto errors = dftu_utils_test::ok(
        dftracer::utils::default_runtime()
            .submit(trace::index::commit_group(
                dstd::Span<trace::index::FileBuild* const>(group, 3)))
            .get());
    REQUIRE(errors.size() == 3);
    CHECK_FALSE(errors[0].has_value());
    CHECK(errors[1].has_value());
    CHECK_FALSE(errors[2].has_value());

    const auto after = take(opened->snapshot());
    const auto file_a = after.file(a);
    const auto file_b = after.file(b);
    REQUIRE(file_a.has_value());
    REQUIRE(file_b.has_value());
    CHECK(take(trace::index::members(after, *file_a)).size() == 1);
    CHECK(take(trace::index::members(after, *file_b)).size() == 3);
    CHECK(take(trace::index::chunk_stats(after, *file_a)).size() == 2);
    CHECK_FALSE(after.file(bad).has_value());
}

TEST_CASE("a FileGroup publishes a repeated path in order and counts files") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String plain = "/traces/rep.pfw.gz";
    const dstd::String dotted = "/traces/./rep.pfw.gz";
    const dstd::String other = "/traces/other.pfw.gz";
    const dstd::String bad = "/traces/bad.pfw.gz";
    const auto key = [](dstd::PathView path) {
        return fileio::get_logical_path(path);
    };
    const auto run_task = [](auto task) {
        return dftracer::utils::default_runtime().submit(std::move(task)).get();
    };

    trace::index::build::FileGroup group;
    auto first = take(opened->build(key(plain), stat_of(1, 2)));
    put_members(first, 1);
    auto second = take(opened->build(key(dotted), stat_of(1, 2)));
    put_members(second, 4);
    auto third = take(opened->build(other, stat_of(3, 4)));
    put_members(third, 2);
    auto broken = take(opened->build(bad, stat_of(5, 6)));
    put_members(broken, 1);
    trace::index::put_chunk_statistics(broken, 0, {});

    CHECK(dftu_utils_test::ok(
              run_task(group.add(std::move(first), 0, key(plain))))
              .empty());
    CHECK(dftu_utils_test::ok(
              run_task(group.add(std::move(second), 1, key(dotted))))
              .empty());
    CHECK(dftu_utils_test::ok(
              run_task(group.add(std::move(third), 2, key(other))))
              .empty());
    CHECK(dftu_utils_test::ok(run_task(group.add(std::move(broken), 3, bad)))
              .empty());
    auto result = dftu_utils_test::ok(run_task(group.commit()));

    REQUIRE(result.failures.size() == 1);
    CHECK(result.failures[0].tag == 3);
    CHECK(result.published == 3);
    CHECK(result.publishes == 2);
    CHECK(group.size() == 0);

    const auto after = take(opened->snapshot());
    const auto file = after.file(key(plain));
    REQUIRE(file.has_value());
    CHECK(take(trace::index::members(after, *file)).size() == 4);
    CHECK(after.file(other).has_value());
    CHECK_FALSE(after.file(bad).has_value());
}

TEST_CASE("a FileBuild writes the data the typed readers read") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/written.pfw.gz";
    const SourceStat stat = stat_of(70, 90, 5);

    auto build = take(opened->build(path, stat));
    put_members(build, 3);
    trace::index::put_restart_window(build, 1, "window");
    put_stats(build, 2);
    put_catalog(build);
    trace::index::put_profile(build, "schema-x");
    build.finish(trace::index::store::IndexExtension::Profile, 14);
    trace::index::put_path(build, trace::index::store::IndexExtension::Zonemap,
                           "ts");
    trace::index::put_path_granule(
        build, trace::index::store::IndexExtension::Zonemap, "ts", 0, "zone0");
    trace::index::put_path_granule(
        build, trace::index::store::IndexExtension::Zonemap, "ts", 1, "zone1");
    build.finish(trace::index::store::IndexExtension::Zonemap, 15);
    trace::index::put_path(build, trace::index::store::IndexExtension::Postings,
                           "name");
    trace::index::put_posting(build, "name", 42);
    trace::index::put_posting_granule(build, "name", 42, 3);
    build.finish(trace::index::store::IndexExtension::Postings, 16);
    trace::index::put_plugin(build, PLUGIN, 3, 7,
                             {{0, dstd::String("a")}, {1, dstd::String("b")}},
                             dstd::String("whole"));
    REQUIRE(run(build.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    CHECK(trace::index::file_hash(snapshot, *file).value_or(0) == 5);
    CHECK(take(trace::index::members(snapshot, *file)).size() == 3);
    CHECK(str(*take(trace::index::restart_window(snapshot, *file, 1))) ==
          "window");
    CHECK_FALSE(
        take(trace::index::restart_window(snapshot, *file, 0)).has_value());
    CHECK(take(trace::index::chunk_stats(snapshot, *file)).size() == 2);
    CHECK(take(trace::index::catalog(snapshot, *file)).size() == 1);
    CHECK(take(trace::index::schema(snapshot, *file)).value_or("") ==
          "schema-x");
    CHECK(
        take(trace::index::paths(snapshot, *file,
                                 trace::index::store::IndexExtension::Zonemap))
            .size() == 1);
    CHECK(take(trace::index::granules(
                   snapshot, *file,
                   trace::index::store::IndexExtension::Zonemap, "ts"))
              .size() == 2);
    CHECK(take(trace::index::has_posting(snapshot, *file, "name", 42)));
    CHECK_FALSE(take(trace::index::has_posting(snapshot, *file, "name", 43)));
    CHECK(take(trace::index::posting_granules(snapshot, *file, "name", 42))
              .size() == 1);
    const auto plugins = take(trace::index::plugins(snapshot, *file));
    REQUIRE(plugins.size() == 1);
    CHECK(plugins[0].version == 3);
    CHECK(plugins[0].params_hash == 7);
    CHECK(plugins[0].ready);
    const auto data = take(trace::index::plugin(snapshot, *file, PLUGIN));
    REQUIRE(data.has_value());
    CHECK(data->granules.size() == 2);
    CHECK(data->file.value_or("") == "whole");
    CHECK(
        take(trace::index::plugin_file(snapshot, *file, PLUGIN)).value_or("") ==
        "whole");
}

namespace {

void put_zonemap(trace::index::FileBuild& build, dstd::PathView path,
                 std::uint64_t granules, std::uint64_t params_hash) {
    trace::index::put_path(build, trace::index::store::IndexExtension::Zonemap,
                           path);
    for (std::uint64_t g = 0; g < granules; ++g) {
        trace::index::put_path_granule(
            build, trace::index::store::IndexExtension::Zonemap, path, g,
            "zone");
    }
    build.finish(trace::index::store::IndexExtension::Zonemap, params_hash);
}

dstd::Vector<dstd::String> zonemap_paths(const trace::index::Snapshot& snapshot,
                                         const FileRef& file) {
    dstd::Vector<dstd::String> out;
    for (const auto& path : take(trace::index::paths(
             snapshot, file, trace::index::store::IndexExtension::Zonemap)))
        out.push_back(str(path));
    return out;
}

}  // namespace

TEST_CASE("a rebuild keeps the extensions it neither writes nor clears") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/tier.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);

    auto first = take(opened->build(path, stat));
    put_members(first, 2);
    put_stats(first, 3);
    put_catalog(first);
    REQUIRE(run(first.commit()).has_value());

    SUBCASE("a build of one extension leaves the others") {
        auto tier = take(opened->build(path, stat));
        put_zonemap(tier, "ts", 2, 15);
        REQUIRE(run(tier.commit()).has_value());

        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Members,
                                 11) == Freshness::Current);
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Stats,
                                 12) == Freshness::Current);
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Catalog,
                                 13) == Freshness::Current);
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Zonemap,
                                 15) == Freshness::Current);
        CHECK(take(trace::index::members(snapshot, *file)).size() == 2);
        CHECK(take(trace::index::chunk_stats(snapshot, *file)).size() == 3);
        CHECK(take(trace::index::catalog(snapshot, *file)).size() == 1);
    }

    SUBCASE("a full rebuild with clears replaces the extensions") {
        const SourceStat changed = stat_of(2000, 5000, 10);
        auto full = take(opened->build(path, changed));
        put_members(full, 1);
        full.clear(trace::index::store::IndexExtension::Catalog);
        full.clear(trace::index::store::IndexExtension::Zonemap);
        REQUIRE(run(full.commit()).has_value());

        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        CHECK(file->stat().mtime == changed.mtime);
        CHECK(take(trace::index::members(snapshot, *file)).size() == 1);
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Catalog,
                                 13) == Freshness::Missing);
        CHECK(take(trace::index::catalog(snapshot, *file)).empty());
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Zonemap,
                                 15) == Freshness::Missing);
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Stats,
                                 12) == Freshness::Stale);
    }

    SUBCASE("the clear lands in the record of the commit") {
        const auto before = take(opened->snapshot());
        auto rebuild = take(opened->build(path, stat));
        put_stats(rebuild, 1);
        rebuild.clear(trace::index::store::IndexExtension::Catalog);
        REQUIRE(run(rebuild.commit()).has_value());

        const auto before_file = before.file(path);
        REQUIRE(before_file.has_value());
        CHECK(take(trace::index::catalog(before, *before_file)).size() == 1);
        CHECK(take(trace::index::chunk_stats(before, *before_file)).size() ==
              3);
        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::catalog(after, *file)).empty());
        CHECK(take(trace::index::chunk_stats(after, *file)).size() == 1);
        CHECK(after.extension(*file,
                              trace::index::store::IndexExtension::Catalog,
                              13) == Freshness::Missing);
    }

    SUBCASE("clearing an extension that is written is an error") {
        auto written_first = take(opened->build(path, stat));
        put_stats(written_first, 1);
        written_first.clear(trace::index::store::IndexExtension::Stats);
        CHECK_FALSE(run(written_first.commit()).has_value());

        auto cleared_first = take(opened->build(path, stat));
        cleared_first.clear(trace::index::store::IndexExtension::Stats);
        put_stats(cleared_first, 1);
        CHECK_FALSE(run(cleared_first.commit()).has_value());

        auto plugin = take(opened->build(path, stat));
        plugin.clear(trace::index::store::IndexExtension::Plugin);
        CHECK_FALSE(run(plugin.commit()).has_value());

        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::chunk_stats(snapshot, *file)).size() == 3);
    }
}

TEST_CASE("staging commits the batches so far and publishes nothing") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/staged.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);
    constexpr std::uint64_t ROUNDS = 4;
    constexpr std::uint64_t PER_ROUND = 60;

    commit_members(*opened, path, stat, 1, 3);

    SUBCASE("a staged rebuild is invisible until commit and then whole") {
        auto build = take(opened->build(path, stat));
        for (std::uint64_t round = 0; round < ROUNDS; ++round) {
            for (std::uint64_t i = 0; i < PER_ROUND; ++i) {
                dftracer::utils::trace::index::schemas::dft::ChunkStatistics
                    stats;
                stats.total_events = 1 + i;
                trace::index::put_chunk_statistics(build, round * PER_ROUND + i,
                                                   stats);
            }
            stage(build);
            const auto during = take(opened->snapshot());
            const auto file = during.file(path);
            REQUIRE(file.has_value());
            CHECK(take(trace::index::chunk_stats(during, *file)).size() == 3);
        }
        stage(build);
        build.finish(trace::index::store::IndexExtension::Stats, 12);
        REQUIRE(run(build.commit()).has_value());

        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        const auto rows = take(trace::index::chunk_stats(after, *file));
        CHECK(rows.size() == ROUNDS * PER_ROUND);
        CHECK(take(trace::index::members(after, *file)).size() == 1);
    }

    SUBCASE("puts after a stage join the same copy") {
        auto build = take(opened->build(path, stat));
        put_zonemap(build, "ts", 3, 15);
        stage(build);
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Zonemap, "dur");
        trace::index::put_path_granule(
            build, trace::index::store::IndexExtension::Zonemap, "dur", 0, "z");
        REQUIRE(run(build.commit()).has_value());

        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(zonemap_paths(after, *file) ==
              dstd::Vector<dstd::String>{"dur", "ts"});
        CHECK(take(trace::index::granules(
                       after, *file,
                       trace::index::store::IndexExtension::Zonemap, "ts"))
                  .size() == 3);
        CHECK(take(trace::index::granules(
                       after, *file,
                       trace::index::store::IndexExtension::Zonemap, "dur"))
                  .size() == 1);
    }

    SUBCASE("a staged build that fails an extension leaves no half copy") {
        auto build = take(opened->build(path, stat));
        put_zonemap(build, "ts", 3, 15);
        stage(build);
        trace::index::fail_extension(
            build, trace::index::store::IndexExtension::Zonemap, 15);
        REQUIRE(run(build.commit()).has_value());

        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(after.extension(*file,
                              trace::index::store::IndexExtension::Zonemap,
                              15) == Freshness::Failed);
        CHECK(zonemap_paths(after, *file).empty());
    }

    SUBCASE("puts past the file's mark are staged at the next claim") {
        constexpr std::uint64_t CAP = std::uint64_t{2} << 20;
        constexpr std::uint64_t GRANULES = 512;
        const dstd::String payload(std::size_t{64} << 10, 'z');
        auto pool = memory::detail::current_pool().child(
            "test store", memory::PoolKind::Results);
        auto build = take(opened->build(path, stat));
        auto charge = dstd::make_shared<trace::index::FileCharge>(CAP);
        charge->measure(pool.get());
        trace::index::charge_to(build, charge);
        trace::index::stage_in(build, pool.get());
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Zonemap, "ts");
        auto store = take(dftracer::utils::store::Store::open(
            trace::index::store_dir(fixture.root)));
        std::uint64_t most = 0;
        for (std::uint64_t g = 0; g < GRANULES; ++g) {
            const bool staged = trace::index::stage_due(build);
            auto held =
                dftu_utils_test::ok(dftracer::utils::default_runtime()
                                        .submit(trace::index::claim(build))
                                        .get());
            REQUIRE(held);
            // The store writes what a stage gave it in the background, up to
            // its own quota; wait, so only the puts count.
            if (staged) REQUIRE(run(store.flush()).has_value());
            trace::index::put_path_granule(
                build, trace::index::store::IndexExtension::Zonemap, "ts", g,
                payload);
            most = std::max(most, charge->exact());
        }
        // The puts stage once they hold a run with the file past its mark,
        // read each 4 MiB: far below the 32 MiB they put.
        const std::uint64_t bound =
            common::constants::file_admission::MIN_SPILL_RUN_BYTES +
            (std::uint64_t{4} << 20) + 2 * payload.size() + charge->slack() +
            (std::uint64_t{4} << 20);
        INFO("most ", most, " bound ", bound);
        CHECK(most <= bound);
        CHECK(most < GRANULES * payload.size() / 2);
        build.finish(trace::index::store::IndexExtension::Zonemap, 15);
        REQUIRE(run(build.commit()).has_value());
        charge->measure(nullptr);

        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::granules(
                       after, *file,
                       trace::index::store::IndexExtension::Zonemap, "ts"))
                  .size() == GRANULES);
    }

    // The store queues each erase on its own, with no bytes that would make
    // it commit, so only the stage lets the erases go.
    SUBCASE("a stage writes the erases queued before it") {
        using dftracer::utils::store::engine::CommitterTestHook;
        constexpr int ERASES = 20000;
        const dstd::String path_text(256, 'p');
        auto pool = memory::detail::current_pool().child(
            "test store", memory::PoolKind::Results);
        auto build = take(opened->build(path, stat));
        auto charge =
            dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1} << 40);
        charge->measure(pool.get());
        trace::index::stage_in(build, pool.get());
        put_zonemap(build, "ts", 3, 15);
        stage(build);
        const std::uint64_t before = charge->exact();
        const std::uint64_t batches = CommitterTestHook::live_batches();
        for (int i = 0; i < ERASES; ++i)
            trace::index::erase_path(
                build, trace::index::store::IndexExtension::Zonemap,
                path_text + dstd::to_string(i));
        const std::uint64_t queued = charge->exact();
        stage(build);
        const std::uint64_t staged = charge->exact();
        INFO("before ", before, " queued ", queued, " staged ", staged);
        REQUIRE(queued > before + (std::uint64_t{4} << 20));
        CHECK(staged < queued);
        CHECK(CommitterTestHook::live_batches() <= batches);
        // An erase the store cannot write fails the stage.
        trace::index::erase_path(
            build, trace::index::store::IndexExtension::Zonemap, "ts");
        CommitterTestHook::fail_next_record(true);
        auto held = dftu_utils_test::ok(dftracer::utils::default_runtime()
                                            .submit(trace::index::claim(build))
                                            .get());
        REQUIRE(held);
        CHECK_FALSE(run(held->stage()).has_value());
        held.reset();
        CommitterTestHook::fail_next_record(false);
        CHECK_FALSE(run(build.commit()).has_value());
        charge->measure(nullptr);
    }

    SUBCASE("a log replay frees each block once its records are put") {
        constexpr std::uint64_t RECORDS = 16;
        const dstd::String payload(std::size_t{256} << 10, 'r');
        auto pool = memory::detail::current_pool().child(
            "test store", memory::PoolKind::Results);
        auto build = take(opened->build(path, stat));
        auto charge =
            dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1} << 40);
        charge->measure(pool.get());
        trace::index::stage_in(build, pool.get());
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Zonemap, "ts");
        dstd::Optional<trace::index::PutLog> log;
        {
            memory::detail::Scope in_pool(*pool);
            log.emplace();
            for (std::uint64_t g = 0; g < RECORDS; ++g)
                trace::index::put_path_granule(
                    *log, trace::index::store::IndexExtension::Zonemap, "ts", g,
                    payload);
        }
        const std::uint64_t before = charge->exact();
        REQUIRE(before >= log->held());
        log->replay(build);
        // The puts take the room the log gives back: what the pool holds
        // passes the log by the store's own layout of the puts, not by the
        // log again.
        const std::uint64_t replayed = charge->exact();
        INFO("replayed ", replayed, " before ", before);
        CHECK(replayed < before + before / 2);
        // Only the entry list stays.
        CHECK(log->held() < payload.size());
        log.reset();
        build.finish(trace::index::store::IndexExtension::Zonemap, 15);
        REQUIRE(run(build.commit()).has_value());
        charge->measure(nullptr);
        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::granules(
                       after, *file,
                       trace::index::store::IndexExtension::Zonemap, "ts"))
                  .size() == RECORDS);
    }

#if DFTRACER_UTILS_TEST_PROBES
    SUBCASE("a failed automatic stage fails the build's commit") {
        // A big put asks the meter first, and a no stages at the next claim.
        const dstd::String payload(std::size_t{2} << 20, 'z');
        auto pool = memory::detail::current_pool().child(
            "test store", memory::PoolKind::Results);
        auto build = take(opened->build(path, stat));
        auto charge =
            dstd::make_shared<trace::index::FileCharge>(std::uint64_t{1} << 20);
        charge->measure(pool.get());
        trace::index::charge_to(build, charge);
        trace::index::stage_in(build, pool.get());
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Zonemap, "ts");
        trace::index::put_path_granule(
            build, trace::index::store::IndexExtension::Zonemap, "ts", 0,
            payload);
        REQUIRE(trace::index::stage_due(build));
        trace::index::g_fail_stage = true;
        auto held = dftu_utils_test::ok(dftracer::utils::default_runtime()
                                            .submit(trace::index::claim(build))
                                            .get());
        trace::index::g_fail_stage = false;
        REQUIRE(held);
        held.reset();
        build.finish(trace::index::store::IndexExtension::Zonemap, 15);
        CHECK_FALSE(run(build.commit()).has_value());
        charge->measure(nullptr);
    }
#endif

    SUBCASE("an abandoned staged build leaves the old copy") {
        {
            auto build = take(opened->build(path, stat));
            for (std::uint64_t i = 0; i < PER_ROUND; ++i)
                trace::index::put_chunk_statistics(build, i, {});
            stage(build);
        }
        const auto after = take(opened->snapshot());
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::chunk_stats(after, *file)).size() == 3);
    }
}

TEST_CASE("agg meta is replaced and deleted in one record at a time") {
    OpenIndex fixture;
    auto& opened = fixture.opened;

    schemas::dft::agg::tier::Config config;
    config.time_interval_us = 60;
    config.params_hash = 7;
    config.group_by_file = false;
    config.compute_percentiles = true;
    config.sketch_accuracy = 0.05;
    config.percentiles = {0.5, 0.99};

    REQUIRE(run(trace::index::delete_agg_meta(*opened, "config")).has_value());
    REQUIRE(schemas::dft::agg::tier::write_config(*opened, config).has_value());

    auto read =
        take(schemas::dft::agg::tier::read_config(take(opened->snapshot())));
    REQUIRE(read.has_value());
    CHECK(read->time_interval_us == 60);
    CHECK(read->params_hash == 7);
    CHECK_FALSE(read->group_by_file);
    CHECK(read->compute_percentiles);
    CHECK_FALSE(read->use_relative_time);
    CHECK(read->sketch_accuracy == 0.05);
    CHECK(read->percentiles == dstd::Vector<double>{0.5, 0.99});

    config.params_hash = 9;
    config.group_by_file = true;
    REQUIRE(schemas::dft::agg::tier::write_config(*opened, config).has_value());
    read = take(schemas::dft::agg::tier::read_config(take(opened->snapshot())));
    REQUIRE(read.has_value());
    CHECK(read->params_hash == 9);
    CHECK(read->group_by_file);

    REQUIRE(run(trace::index::delete_agg_meta(*opened, "config")).has_value());
    CHECK_FALSE(
        take(schemas::dft::agg::tier::read_config(take(opened->snapshot())))
            .has_value());
    REQUIRE(run(trace::index::delete_agg_meta(*opened, "config")).has_value());
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a build's staged copies go when its commit settles") {
    using dftracer::utils::store::engine::CommitterTestHook;
    using dftracer::utils::store::engine::g_owned_copies;
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/settled.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);
    commit_members(*opened, path, stat, 1);
    const auto held = [] { return g_owned_copies.load(); };
    const auto before = held();

    SUBCASE("a published commit") {
        auto build = take(opened->build(path, stat));
        put_zonemap(build, "ts", 2, 15);
        stage(build);
        CHECK(held() == before + 1);
        REQUIRE(run(build.commit()).has_value());
        CHECK(held() == before);
    }

    SUBCASE("a commit whose extension failed after a stage") {
        auto build = take(opened->build(path, stat));
        put_zonemap(build, "ts", 2, 15);
        stage(build);
        CHECK(held() == before + 1);
        trace::index::fail_extension(
            build, trace::index::store::IndexExtension::Zonemap, 15);
        REQUIRE(run(build.commit()).has_value());
        CHECK(held() == before);
    }

    SUBCASE("a commit whose first flush fails") {
        auto build = take(opened->build(path, stat));
        put_zonemap(build, "ts", 2, 15);
        CommitterTestHook::fail_next_record(true);
        CHECK_FALSE(run(build.commit()).has_value());
        CommitterTestHook::fail_next_record(false);
        CHECK(held() == before);
    }

    SUBCASE("a group commit whose first flush fails") {
        auto first = take(opened->build(path, stat));
        auto second = take(opened->build("/traces/settled_b.pfw.gz", stat));
        put_zonemap(first, "ts", 2, 15);
        put_zonemap(second, "ts", 2, 15);
        stage(first);
        CHECK(held() == before + 1);
        CommitterTestHook::fail_next_record(true);
        trace::index::FileBuild* group[] = {&first, &second};
        auto errors = dftu_utils_test::ok(
            dftracer::utils::default_runtime()
                .submit(trace::index::commit_group(
                    dstd::Span<trace::index::FileBuild* const>(group, 2)))
                .get());
        CommitterTestHook::fail_next_record(false);
        REQUIRE(errors.size() == 2);
        CHECK(errors[0].has_value());
        CHECK(errors[1].has_value());
        CHECK(held() == before);
    }

    SUBCASE("a build given up without a commit") {
        {
            auto build = take(opened->build(path, stat));
            put_zonemap(build, "ts", 2, 15);
            stage(build);
            CHECK(held() == before + 1);
        }
        CHECK(held() == before);
    }

    SUBCASE("an agg record whose publish fails") {
        CommitterTestHook::fail_next_record(true);
        const auto put =
            run(trace::index::put_agg_meta(*opened, "config", "x"));
        CommitterTestHook::fail_next_record(false);
        CHECK_FALSE(put.has_value());
        CHECK(held() == before);
    }
}
#endif

TEST_CASE("readers of scan-built data give nothing for other members") {
    using trace::index::store::IndexExtension;
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/stale.pfw.gz";
    {
        auto build = take(opened->build(path, stat_of(1000, 4000, 9)));
        put_members(build, 1);
        schemas::dft::ChunkStatistics total;
        total.total_events = 11;
        trace::index::put_file_scalar_stats(build, total, 2);
        dstd::StringViewMap<std::uint64_t> pid_tids;
        pid_tids["1:1"] = 11;
        trace::index::put_file_pid_tid_counts(build, pid_tids);
        put_stats(build, 2);
        trace::index::store::ChunkMetadata metadata;
        metadata.records = 2;
        trace::index::put_chunk_metadata(build, 0, metadata);
        build.finish(IndexExtension::Metadata, 14);
        trace::index::put_rowset(build, "data", "frame");
        build.finish(IndexExtension::Rowset, 15);
        trace::index::store::FormatRecord record;
        record.format = "fmt";
        trace::index::put_format_record(build, record);
        build.finish(IndexExtension::Format, 16);
        REQUIRE(run(build.commit()).has_value());
    }
    // Each reader gives the data while its copy is current, and nothing once
    // the file has other members, so its caller scans.
    const auto check = [&](bool current) {
        CAPTURE(current);
        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        CHECK(take(trace::index::chunk_stats(snapshot, *file)).empty() ==
              !current);
        CHECK(take(trace::index::scalar_stats(snapshot, *file)).has_value() ==
              current);
        CHECK(take(trace::index::pid_tid_counts(snapshot, *file)).has_value() ==
              current);
        CHECK(take(schemas::dft::merged_statistics(snapshot, *file))
                  .has_value() == current);
        CHECK(take(trace::index::chunk_meta(snapshot, *file)).has_value() ==
              current);
        CHECK(take(trace::index::rowset(snapshot, *file, "data")).has_value() ==
              current);
        CHECK(take(trace::index::format_record(snapshot, *file)).has_value() ==
              current);
    };
    check(true);
    commit_members(*opened, path, stat_of(2000, 5000, 10), 2);
    check(false);
}

TEST_CASE("remove_extension drops one extension of many files in one record") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const SourceStat stat = stat_of(1000, 4000, 9);
    const dstd::Vector<dstd::String> paths{
        "/traces/a.pfw.gz", "/traces/b.pfw.gz", "/traces/c.pfw.gz"};
    for (const dstd::String& path : paths) {
        auto build = take(opened->build(path, stat));
        put_members(build, 1);
        put_zonemap(build, "ts", 2, 15);
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Bloom, "name");
        build.finish(trace::index::store::IndexExtension::Bloom, 16);
        REQUIRE(run(build.commit()).has_value());
    }
    const auto before = take(opened->snapshot());

    const dstd::Vector<dstd::StringView> targets{
        dstd::StringView(paths[0].data(), paths[0].size()),
        dstd::StringView(paths[2].data(), paths[2].size()),
        dstd::StringView("/traces/unknown.pfw.gz")};
    REQUIRE(
        run(trace::index::remove_extension(
                *opened, trace::index::store::IndexExtension::Zonemap, targets))
            .has_value());
    CHECK_FALSE(
        run(trace::index::remove_extension(
                *opened, trace::index::store::IndexExtension::Plugin, targets))
            .has_value());
    REQUIRE(run(trace::index::remove_extension(
                    *opened, trace::index::store::IndexExtension::Zonemap, {}))
                .has_value());

    const auto after = take(opened->snapshot());
    for (const dstd::String& path : paths) {
        const auto old_file = before.file(path);
        REQUIRE(old_file.has_value());
        CHECK(zonemap_paths(before, *old_file).size() == 1);
        const auto file = after.file(path);
        REQUIRE(file.has_value());
        const bool removed = path != paths[1];
        CHECK(after.extension(
                  *file, trace::index::store::IndexExtension::Zonemap, 15) ==
              (removed ? Freshness::Missing : Freshness::Current));
        CHECK(zonemap_paths(after, *file).size() == (removed ? 0U : 1U));
        CHECK(after.extension(*file, trace::index::store::IndexExtension::Bloom,
                              16) == Freshness::Current);
        CHECK(after.extension(*file,
                              trace::index::store::IndexExtension::Members,
                              11) == Freshness::Current);
    }
}

TEST_CASE("a second build of an extension replaces the first copy") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/co.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);

    auto first = take(opened->build(path, stat));
    put_members(first, 1);
    put_zonemap(first, "a", 1, 5);
    REQUIRE(run(first.commit()).has_value());

    auto second = take(opened->build(path, stat));
    put_zonemap(second, "b", 2, 6);
    REQUIRE(run(second.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    CHECK(zonemap_paths(snapshot, *file) == dstd::Vector<dstd::String>{"b"});
    CHECK(take(trace::index::granules(
                   snapshot, *file,
                   trace::index::store::IndexExtension::Zonemap, "a"))
              .empty());
    CHECK(take(trace::index::granules(
                   snapshot, *file,
                   trace::index::store::IndexExtension::Zonemap, "b"))
              .size() == 2);
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Zonemap,
                             6) == Freshness::Current);
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Zonemap,
                             5) == Freshness::Stale);
}

TEST_CASE("commits land across many openings of one root") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    constexpr int ROUNDS = 12;
    for (int round = 0; round < ROUNDS; ++round) {
        auto opened = Index::open(root);
        REQUIRE(opened.has_value());
        const dstd::String path = dstd::fmt<"/traces/many_{}.pfw.gz">(round);
        const SourceStat stat =
            stat_of(1000 + static_cast<std::uint64_t>(round), 4000, 9);
        commit_members(*opened, path, stat, 2, 2);
        CHECK(take(opened->snapshot()).file(path).has_value());
    }
    auto reopened = Index::open(root);
    REQUIRE(reopened.has_value());
    const auto snapshot = take(reopened->snapshot());
    CHECK(take(snapshot.files()).size() == ROUNDS);
}

TEST_CASE("FileBuild commits from concurrent tasks and an open reader") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const auto reader = take(opened->snapshot());
    CHECK_FALSE(reader.file("/traces/none.pfw.gz").has_value());
    constexpr int FILES = 24;
    const auto one = [](Index index, int i) -> coro::CoroTask<bool> {
        const dstd::String path = dstd::fmt<"/traces/conc_{}.pfw.gz">(i);
        auto build = index.build(path, stat_of(1000, 4000, 9));
        if (!build) co_return false;
        put_members(*build, 2);
        auto committed = co_await build->commit();
        co_return committed.has_value();
    };
    const auto all = [&]() -> coro::CoroTask<int> {
        dstd::Vector<coro::CoroTask<bool>> tasks;
        for (int i = 0; i < FILES; ++i) tasks.push_back(one(*opened, i));
        auto results = co_await coro::when_all(std::move(tasks));
        int ok = 0;
        for (bool r : results) ok += r ? 1 : 0;
        co_return ok;
    };
    for (int round = 0; round < 4; ++round) {
        CHECK(dftu_utils_test::ok(
                  dftracer::utils::default_runtime().submit(all()).get()) ==
              FILES);
    }
    const auto after = take(opened->snapshot());
    for (int i = 0; i < FILES; ++i) {
        CHECK(after.file(dstd::fmt<"/traces/conc_{}.pfw.gz">(i)).has_value());
    }
    CHECK(take(after.files()).size() == FILES);
    CHECK(take(reader.files()).empty());
}

TEST_CASE("a rebuilt extension replaces only its own copy") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    const dstd::String path = "/traces/reopen.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);
    {
        auto opened = Index::open(root);
        REQUIRE(opened.has_value());
        auto build = take(opened->build(path, stat));
        put_members(build, 2);
        trace::index::put_path(
            build, trace::index::store::IndexExtension::Bloom, "args.name");
        trace::index::put_path_granule(
            build, trace::index::store::IndexExtension::Bloom, "args.name", 0,
            "old");
        build.finish(trace::index::store::IndexExtension::Bloom, 1);
        REQUIRE(run(build.commit()).has_value());
    }
    auto reopened = Index::open(root);
    REQUIRE(reopened.has_value());
    auto build = take(reopened->build(path, stat));
    trace::index::put_path(build, trace::index::store::IndexExtension::Bloom,
                           "args.name");
    trace::index::put_path_granule(build,
                                   trace::index::store::IndexExtension::Bloom,
                                   "args.name", 1, "new");
    build.finish(trace::index::store::IndexExtension::Bloom, 2);
    REQUIRE(run(build.commit()).has_value());

    const auto snapshot = take(reopened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    const auto granules = take(trace::index::granules(
        snapshot, *file, trace::index::store::IndexExtension::Bloom,
        "args.name"));
    REQUIRE(granules.size() == 1);
    CHECK(granules[0].first == 1);
    CHECK(str(granules[0].second) == "new");
    CHECK(snapshot.extension(*file, trace::index::store::IndexExtension::Bloom,
                             2) == Freshness::Current);
    CHECK(snapshot.extension(*file, trace::index::store::IndexExtension::Bloom,
                             1) == Freshness::Stale);
    CHECK(take(trace::index::members(snapshot, *file)).size() == 2);
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Members,
                             11) == Freshness::Current);
}

TEST_CASE("rebuilding one plugin leaves the other plugin of the file whole") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/plugins.pfw.gz";
    const SourceStat stat = stat_of(1000, 4000, 9);

    auto first = take(opened->build(path, stat));
    put_members(first, 1);
    trace::index::put_plugin(first, "alpha", 3, 10, {{0, dstd::String("old")}},
                             dstd::nullopt);
    trace::index::put_plugin(
        first, "beta", 7, 20,
        {{0, dstd::String("beta0")}, {1, dstd::String("beta1")}},
        dstd::String("beta-file"));
    REQUIRE(run(first.commit()).has_value());

    SUBCASE("a rewrite of alpha leaves beta") {
        auto again = take(opened->build(path, stat));
        trace::index::put_plugin(again, "alpha", 3, 30,
                                 {{1, dstd::String("new")}}, dstd::nullopt);
        REQUIRE(run(again.commit()).has_value());

        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        const auto alpha = take(trace::index::plugin(snapshot, *file, "alpha"));
        REQUIRE(alpha.has_value());
        REQUIRE(alpha->granules.size() == 1);
        CHECK(alpha->granules[0].first == 1);
        CHECK(str(alpha->granules[0].second) == "new");

        const auto beta = take(trace::index::plugin(snapshot, *file, "beta"));
        REQUIRE(beta.has_value());
        CHECK(beta->granules.size() == 2);
        CHECK(beta->file.value_or("") == "beta-file");

        const auto plugins = take(trace::index::plugins(snapshot, *file));
        REQUIRE(plugins.size() == 2);
        for (const auto& entry : plugins) {
            CHECK(entry.ready);
            if (str(entry.name) == "alpha") CHECK(entry.params_hash == 30);
            if (str(entry.name) == "beta") CHECK(entry.params_hash == 20);
        }
    }

    SUBCASE("a failed plugin reads as not ready with its params hash") {
        auto again = take(opened->build(path, stat));
        trace::index::fail_plugin(again, "alpha", 3, 0x77);
        REQUIRE(run(again.commit()).has_value());

        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(path);
        REQUIRE(file.has_value());
        const auto plugins = take(trace::index::plugins(snapshot, *file));
        REQUIRE(plugins.size() == 2);
        for (const auto& entry : plugins) {
            if (str(entry.name) == "alpha") {
                CHECK_FALSE(entry.ready);
                CHECK(entry.params_hash == 0x77);
            } else {
                CHECK(entry.ready);
                CHECK(entry.params_hash == 20);
            }
        }
    }
}

TEST_CASE("a finished extension without data is a current empty copy") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/empty.pfw.gz";
    auto build = take(opened->build(path, stat_of(1, 2)));
    put_members(build, 1);
    build.finish(trace::index::store::IndexExtension::Catalog, 5);
    REQUIRE(run(build.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    CHECK(snapshot.extension(*file,
                             trace::index::store::IndexExtension::Catalog,
                             5) == Freshness::Current);
    CHECK(trace::index::extension_current(
        snapshot, *file, trace::index::store::IndexExtension::Catalog));
    CHECK(take(trace::index::catalog(snapshot, *file)).empty());
}

TEST_CASE("erasing a path of a staged copy hides only its records") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/erase.pfw.gz";
    auto build = take(opened->build(path, stat_of(1, 2)));
    put_members(build, 1);
    trace::index::put_path(build, trace::index::store::IndexExtension::Zonemap,
                           "args.name");
    trace::index::put_path_granule(build,
                                   trace::index::store::IndexExtension::Zonemap,
                                   "args.name", 0, "name-old");
    trace::index::put_path(build, trace::index::store::IndexExtension::Zonemap,
                           "args.dur");
    trace::index::put_path_granule(build,
                                   trace::index::store::IndexExtension::Zonemap,
                                   "args.dur", 0, "dur-old");
    stage(build);

    trace::index::erase_path(
        build, trace::index::store::IndexExtension::Zonemap, "args.name");
    trace::index::put_path(build, trace::index::store::IndexExtension::Zonemap,
                           "args.name");
    trace::index::put_path_granule(build,
                                   trace::index::store::IndexExtension::Zonemap,
                                   "args.name", 1, "name-new");
    build.finish(trace::index::store::IndexExtension::Zonemap, 1);
    REQUIRE(run(build.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    CHECK(zonemap_paths(snapshot, *file) ==
          dstd::Vector<dstd::String>{"args.dur", "args.name"});
    const auto name = take(trace::index::granules(
        snapshot, *file, trace::index::store::IndexExtension::Zonemap,
        "args.name"));
    REQUIRE(name.size() == 1);
    CHECK(name[0].first == 1);
    CHECK(str(name[0].second) == "name-new");
    const auto dur = take(trace::index::granules(
        snapshot, *file, trace::index::store::IndexExtension::Zonemap,
        "args.dur"));
    REQUIRE(dur.size() == 1);
    CHECK(str(dur[0].second) == "dur-old");
}

TEST_CASE("commits from many threads all land") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    constexpr int THREADS = 4;
    constexpr int ROUNDS = 10;
    dstd::Vector<dstd::Thread> threads;
    std::atomic<int> failed{0};
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&opened, &failed, t] {
            const dstd::String path = dstd::fmt<"/traces/t{}">(t);
            for (int round = 0; round < ROUNDS; ++round) {
                auto build = opened->build(path, stat_of(1, 2));
                if (!build) {
                    ++failed;
                    continue;
                }
                put_members(*build, 1);
                trace::index::put_catalog_path(*build,
                                               "r" + dstd::to_string(round),
                                               trace::index::store::PathStat{});
                build->finish(trace::index::store::IndexExtension::Catalog,
                              static_cast<std::uint64_t>(round));
                if (!run(build->commit())) ++failed;
            }
        });
    }
    for (dstd::Thread& thread : threads) thread.join();
    CHECK(failed.load() == 0);

    const auto snapshot = take(opened->snapshot());
    for (int t = 0; t < THREADS; ++t) {
        const auto file = snapshot.file(dstd::fmt<"/traces/t{}">(t));
        REQUIRE(file.has_value());
        CHECK(snapshot.extension(*file,
                                 trace::index::store::IndexExtension::Catalog,
                                 ROUNDS - 1) == Freshness::Current);
        const auto catalog = take(trace::index::catalog(snapshot, *file));
        REQUIRE(catalog.size() == 1);
        CHECK(str(catalog[0].first) == "r" + dstd::to_string(ROUNDS - 1));
    }
}

TEST_CASE("a commit lands from a worker, a process worker and a plain thread") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const std::size_t previous = dftracer::utils::default_runtime().threads();

    SUBCASE("the only worker of the runtime") {
        dftracer::utils::configure_default_runtime({.threads = 1});
        bool committed = false;
        dftu_utils_test::ok(dftracer::utils::default_runtime().block_on(
            dftracer::utils::coro::named(
                "index-worker-commit", [&]() -> coro::CoroTask<void> {
                    auto build = opened->build("/traces/worker", stat_of(1, 2));
                    if (!build) co_return;
                    put_members(*build, 1);
                    auto done = co_await build->commit();
                    committed = done.has_value();
                }())));
        dftracer::utils::configure_default_runtime({.threads = previous});
        CHECK(committed);
        CHECK(take(opened->snapshot()).file("/traces/worker").has_value());
    }

    SUBCASE("a worker of the process runtime") {
        bool committed = false;
        dftu_utils_test::ok(dftracer::utils::default_runtime().block_on(
            dftracer::utils::coro::named(
                "index-async-commit", [&]() -> coro::CoroTask<void> {
                    auto build = opened->build("/traces/async", stat_of(1, 2));
                    if (!build) co_return;
                    put_members(*build, 1);
                    auto done = co_await build->commit();
                    committed = done.has_value();
                }())));
        CHECK(committed);
        CHECK(take(opened->snapshot()).file("/traces/async").has_value());
    }

    SUBCASE("a plain thread drives the task") {
        auto build = take(opened->build("/traces/plain", stat_of(1, 2)));
        put_members(build, 1);
        CHECK(build.commit().get().has_value());
        CHECK(take(opened->snapshot()).file("/traces/plain").has_value());
    }
}

namespace {

dstd::String write_bytes(const dstd::Path& path, dstd::StringView contents) {
    dstd::fs::write_file(path, contents).discard();
    return dstd::String(path.str());
}

SourceStat stat_of_file(dstd::PathView path) {
    dftracer::utils::common::InputFileStat st;
    REQUIRE(dftracer::utils::common::stat_input(path, st));
    return stat_of(static_cast<std::uint64_t>(st.mtime), st.size);
}

void register_traces(const Index& index, dstd::Vector<dstd::String> paths) {
    for (const auto& path : paths) {
        commit_members(index, path, stat_of_file(path), 1);
    }
}

}  // namespace

TEST_CASE("freshness follows the size and the mtime of the trace file") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::Path dir(env.dir());
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    auto opened = Index::open((dir / ".dftindex").str());
    REQUIRE(opened.has_value());

    SUBCASE("the stored stat is the file's size and mtime") {
        const auto a = write_bytes(dir / "a.pfw", "hello world");
        register_traces(*opened, {a});
        const auto snapshot = take(opened->snapshot());
        const auto file = snapshot.file(a);
        REQUIRE(file.has_value());
        CHECK(file->stat().size == dstd::fs::file_size(a).value());
        CHECK(file->stat().mtime != 0);
    }

    SUBCASE("an unchanged index reports nothing stale") {
        const auto a = write_bytes(dir / "a.pfw", "aaa");
        const auto b = write_bytes(dir / "b.pfw", "bbbbb");
        register_traces(*opened, {a, b});
        const auto snapshot = take(opened->snapshot());
        CHECK(snapshot.freshness(a, stat_of_file(a)) == Freshness::Current);
        CHECK(snapshot.freshness(b, stat_of_file(b)) == Freshness::Current);
    }

    SUBCASE("a size change is stale") {
        const auto a = write_bytes(dir / "a.pfw", "original");
        register_traces(*opened, {a});
        write_bytes(dir / "a.pfw", "original plus more bytes");
        const auto snapshot = take(opened->snapshot());
        CHECK(snapshot.freshness(a, stat_of_file(a)) == Freshness::Stale);
    }

    SUBCASE("an mtime change with the same size is stale") {
        const auto a = write_bytes(dir / "a.pfw", "same-size-content");
        register_traces(*opened, {a});
        REQUIRE(dstd::fs::set_mtime_ns(a, dstd::fs::mtime_ns(a).value() +
                                              48ULL * 3600 * 1'000'000'000ULL)
                    .has_value());
        const auto snapshot = take(opened->snapshot());
        CHECK(snapshot.freshness(a, stat_of_file(a)) == Freshness::Stale);
    }

    SUBCASE("added and removed files differ from the indexed set") {
        const auto a = write_bytes(dir / "a.pfw", "aaa");
        const auto b = write_bytes(dir / "b.pfw", "bbb");
        register_traces(*opened, {a, b});
        const auto added = write_bytes(dir / "c.pfw", "ccc");
        const auto snapshot = take(opened->snapshot());

        CHECK(snapshot.freshness(added, stat_of_file(added)) ==
              Freshness::Missing);
        CHECK_FALSE(snapshot.file(added).has_value());

        const dstd::Set<dstd::String> wanted{a, added};
        dstd::Set<dstd::String> indexed;
        for (const FileRef& file : take(snapshot.files()))
            indexed.insert(str(file.path()));
        dstd::Vector<dstd::String> removed;
        for (const auto& path : indexed)
            if (wanted.count(path) == 0) removed.push_back(path);
        dstd::Vector<dstd::String> unindexed;
        for (const auto& path : wanted)
            if (indexed.count(path) == 0) unindexed.push_back(path);
        CHECK(removed == dstd::Vector<dstd::String>{b});
        CHECK(unindexed == dstd::Vector<dstd::String>{added});
    }
}

TEST_CASE("a snapshot sees a commit made after the first one") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::Path trace = env.create_dft_test_gzip_file(50);
    REQUIRE_FALSE(trace.empty());
    const dstd::Path index_path = env.dir() / ".dftindex";
    const dstd::String key = fileio::get_logical_path(trace.str());

    auto opened = Index::open(index_path.str());
    REQUIRE(opened.has_value());
    const auto before = take(opened->snapshot());
    CHECK_FALSE(before.file(key).has_value());

    REQUIRE(dftu_utils_test::build_index(
        dstd::String(trace.str()), dstd::String(index_path.str()), CHECKPOINT));

    const auto after = take(opened->snapshot());
    const auto file = after.file(key);
    REQUIRE(file.has_value());
    const auto meta = take(trace::index::file_metadata(after, *file));
    REQUIRE(meta.has_value());
    CHECK(meta->line_count > 0);
    CHECK_FALSE(before.file(key).has_value());
}

TEST_CASE("an index root without a store reads nothing and stays absent") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto root = dstd::Path(env.dir()) / "empty";
    REQUIRE(dstd::fs::create_directories(root).has_value());
    const dstd::Path trace = root / "a.pfw.gz";

    auto opened = Index::open((root / ".dftindex").str());
    REQUIRE(opened.has_value());
    const auto snapshot = take(opened->snapshot());
    CHECK(take(snapshot.files()).empty());
    CHECK_FALSE(snapshot.file(trace.str()).has_value());
    CHECK(snapshot.freshness(trace.str(), stat_of(1, 2)) == Freshness::Missing);
    CHECK_FALSE(dstd::fs::exists(root / ".dftindex").value());
}

TEST_CASE("pid and tid counts round trip with large pids") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const dstd::String path = "/traces/pids.pfw.gz";
    auto build = take(opened->build(path, stat_of(1, 2)));
    put_members(build, 1);
    dstd::StringViewMap<std::uint64_t> counts;
    counts.emplace("1234:1", 3);
    counts.emplace("1234:2", 1);
    counts.emplace("4294967296:1", 1);
    counts.emplace("18446744073709551615:1", 2);
    trace::index::put_file_pid_tid_counts(build, counts);
    build.finish(trace::index::store::IndexExtension::Stats, 1);
    REQUIRE(run(build.commit()).has_value());

    commit_members(*opened, "/traces/nopids.pfw.gz", stat_of(1, 2), 1);

    const auto snapshot = take(opened->snapshot());
    const auto file = snapshot.file(path);
    REQUIRE(file.has_value());
    const auto read = take(trace::index::pid_tid_counts(snapshot, *file));
    REQUIRE(read.has_value());
    REQUIRE(read->size() == counts.size());
    for (const auto& [key, count] : counts) {
        const auto at = read->find(key);
        REQUIRE(at != read->end());
        CHECK(at->second == count);
    }
    const auto none = snapshot.file("/traces/nopids.pfw.gz");
    REQUIRE(none.has_value());
    CHECK_FALSE(
        take(trace::index::pid_tid_counts(snapshot, *none)).has_value());
}

TEST_CASE("column types come from the path catalog of a file") {
    OpenIndex fixture;
    auto& opened = fixture.opened;
    const auto stat =
        [](std::initializer_list<trace::index::store::PathType> types,
           std::uint64_t count) {
            trace::index::store::PathStat out;
            for (auto type : types) {
                out.type = trace::index::store::join(out.type, type);
                out.seen |= static_cast<std::uint8_t>(
                    1U << static_cast<unsigned>(type));
            }
            out.count = count;
            return out;
        };

    auto first = take(opened->build("/traces/a.pfw.gz", stat_of(1, 2)));
    put_members(first, 1);
    trace::index::put_catalog_path(
        first, "cat", stat({trace::index::store::PathType::String}, 5));
    trace::index::put_catalog_path(first, "args.mhost",
                                   stat({trace::index::store::PathType::Int,
                                         trace::index::store::PathType::Bool},
                                        5));
    first.finish(trace::index::store::IndexExtension::Catalog, 1);
    REQUIRE(run(first.commit()).has_value());

    auto second = take(opened->build("/traces/b.pfw.gz", stat_of(1, 2)));
    put_members(second, 1);
    trace::index::put_catalog_path(
        second, "args.mhost", stat({trace::index::store::PathType::Double}, 2));
    trace::index::put_catalog_path(
        second, "args.fhash", stat({trace::index::store::PathType::String}, 2));
    trace::index::put_catalog_path(
        second, "args.gone",
        stat({trace::index::store::PathType::NullValue}, 0));
    second.finish(trace::index::store::IndexExtension::Catalog, 1);
    REQUIRE(run(second.commit()).has_value());

    const auto snapshot = take(opened->snapshot());
    const auto one = snapshot.file("/traces/a.pfw.gz");
    REQUIRE(one.has_value());
    const auto catalog = take(trace::index::catalog(snapshot, *one));
    REQUIRE(catalog.size() == 2);
    CHECK(str(catalog[0].first) == "args.mhost");
    CHECK(catalog[0].second.type == trace::index::store::PathType::Mixed);
    CHECK(catalog[0].second.count == 5);
    CHECK(str(catalog[1].first) == "cat");

    const auto two = snapshot.file("/traces/b.pfw.gz");
    REQUIRE(two.has_value());
    const auto types = take(trace::index::file_column_types(snapshot, *two));
    REQUIRE(types.size() == 2);
    CHECK(str(types[0].first) == "args.fhash");
    CHECK(types[0].second == trace::index::store::ColumnType::String);
    CHECK(str(types[1].first) == "args.mhost");
    CHECK(types[1].second == trace::index::store::ColumnType::Float64);
}

TEST_CASE("a dotted trace directory keeps its index separate from its parent") {
    for (const auto name : {"cd.xyz", "day.gz"}) {
        CAPTURE(name);
        dftu_utils_test::TestEnvironment env;
        REQUIRE(env.is_valid());
        const auto dir = env.dir() / name;
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const auto parent = env.dir() / ".dftindex";
        auto old = take(Index::open(parent));
        commit_members(old, "/traces/a.pfw.gz", stat_of(1, 10, 1), 2, 2);

        const auto root =
            trace::internal::determine_index_path(dir / "b.pfw.gz");
        REQUIRE(root == dir / ".dftindex");
        CHECK(trace::index::normalize_index_root(dir) == root);
        CHECK(trace::index::index_root_in(dir) == root);
        CHECK(trace::internal::determine_index_path("a.pfw.gz", dir / "v.1") ==
              dir / "v.1" / ".dftindex");
        auto local = take(Index::open(root));
        CHECK(take(take(local.snapshot()).files()).empty());
        commit_members(local, "/traces/b.pfw.gz", stat_of(2, 20, 1), 2, 2);
        const auto snapshot = take(old.snapshot());
        CHECK(snapshot.file("/traces/a.pfw.gz").has_value());
        CHECK_FALSE(snapshot.file("/traces/b.pfw.gz").has_value());
    }
}

TEST_CASE("a legacy index path normalizes to the root-local .dftindex") {
    CHECK(trace::index::normalize_index_root("/data/run/trace.pfw.gz.idx") ==
          "/data/run/.dftindex");
    CHECK(trace::index::normalize_index_root("/data/run/.dftindex") ==
          "/data/run/.dftindex");
    CHECK(trace::index::normalize_index_root("/data/run") ==
          "/data/run/.dftindex");
}

TEST_CASE("a view or shard root normalizes to itself") {
    CHECK(trace::index::normalize_index_root("/d/.dftindex") == "/d/.dftindex");
    CHECK(trace::index::normalize_index_root("/d/.dftindex/store") ==
          "/d/.dftindex");
    CHECK(trace::index::normalize_index_root("/d/.dftindex/views/q-1a2b") ==
          "/d/.dftindex/views/q-1a2b");
    CHECK(trace::index::normalize_index_root(
              "/d/.dftindex/views/q.x-1a2b/parts/p.pfw.gz") ==
          "/d/.dftindex/views/q.x-1a2b");
    CHECK(trace::index::normalize_index_root(
              "/d/.dftindex/views/q.x-1a2b/store") ==
          "/d/.dftindex/views/q.x-1a2b");
    CHECK(trace::index::normalize_index_root("/d/.dftindex/shards/3/store") ==
          "/d/.dftindex/shards/3");
    CHECK(trace::index::normalize_index_root(
              "/d/.dftindex/shards/run-1a/2/store") ==
          "/d/.dftindex/shards/run-1a/2");
    CHECK(trace::index::normalize_index_root("/d/.dftindex/shards/run-1a/2") ==
          "/d/.dftindex/shards/run-1a/2");
    CHECK(trace::index::normalize_index_root("/d/views/q/t.pfw.gz") ==
          "/d/views/q/.dftindex");
}

TEST_CASE("opening a view root keeps its store inside the view root") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    const dstd::Path view = trace::index::view_root(root, "v1");
    auto opened = Index::open(view);
    REQUIRE(opened.has_value());
    const dstd::String path = "/traces/one.pfw.gz";
    commit_members(*opened, path, stat_of(1000, 4000, 9), 1);

    CHECK(dstd::fs::exists(dstd::PathView(root) / "views" / "v1" / "store")
              .value());
    CHECK_FALSE(dstd::fs::exists(dstd::PathView(root) / "store").value());
    trace::index::release_root(view);
}

TEST_CASE("an index deleted and built again at one path reads the new index") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::Path root(env.dir());
    REQUIRE(dstd::fs::create_directories(root).has_value());
    const auto traces = create_traces(env, root);
    const auto index_path = root / ".dftindex";

    auto build_and_count = [&](dstd::Span<const dstd::String> some) {
        for (const auto& trace : some)
            REQUIRE(
                dftu_utils_test::build_index(trace, index_path, CHECKPOINT));
        auto opened = take(Index::open(index_path.str()));
        return take(take(opened.snapshot()).files()).size();
    };

    CHECK(build_and_count(dstd::Span<const dstd::String>(traces)) == 3);
    // Held over each delete, so its store stays open.
    const auto before = take(Index::open(index_path.str()));

    for (int round = 0; round < 3; ++round) {
        REQUIRE(dstd::fs::remove_all(index_path).has_value());
        const std::size_t kept = 1 + static_cast<std::size_t>(round % 2);
        CHECK(build_and_count(
                  dstd::Span<const dstd::String>(traces.data(), kept)) == kept);
    }
}

TEST_CASE("an index handle kept across a delete is not served again") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    {
        auto opened = take(Index::open(root));
        commit_members(opened, "/traces/a.pfw.gz", stat_of(1, 10, 1), 2, 2);
    }
    REQUIRE(dstd::fs::remove_all(root).has_value());
    auto reopened = take(Index::open(root));
    CHECK(take(take(reopened.snapshot()).files()).empty());
    commit_members(reopened, "/traces/b.pfw.gz", stat_of(2, 20, 1), 2, 2);
    const auto snapshot = take(reopened.snapshot());
    CHECK(take(snapshot.files()).size() == 1);
    CHECK(snapshot.file("/traces/b.pfw.gz").has_value());
    CHECK_FALSE(snapshot.file("/traces/a.pfw.gz").has_value());
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {
/// Moves the root away when the fence opens its second view.
struct LostRoot {
    static inline dstd::Path root;
    static inline dstd::Path aside;
    static inline std::atomic<int> views{0};

    static void probe(dftracer::utils::store::internal::FencePoint point) {
        using dftracer::utils::store::internal::FencePoint;
        if (point != FencePoint::FencedViewRead || views.fetch_add(1) != 1)
            return;
        REQUIRE(dstd::fs::rename(root, aside).has_value());
    }
};
}  // namespace

TEST_CASE("a commit whose second look at the store fails reports it") {
    IndexRoot fixture;
    constexpr dstd::StringView TRACE = "/traces/a.pfw.gz";
    {
        const Index first = take(Index::open(fixture.root));
        commit_members(first, TRACE, stat_of(1, 10, 1), 2, 2);
        REQUIRE(run(trace::index::close_root(fixture.root)).has_value());
    }
    const Index index = take(Index::open(fixture.root));
    auto build = take(index.build(TRACE, stat_of(2, 20, 2)));
    put_members(build, 3);
    trace::index::clear_unwritten(build);
    LostRoot::root = trace::index::store_dir(fixture.root);
    LostRoot::aside = fixture.env.dir() / "aside";
    LostRoot::views = 0;
    dftracer::utils::store::internal::set_fence_probe(&LostRoot::probe);
    const auto committed = run(build.commit());
    dftracer::utils::store::internal::set_fence_probe(nullptr);
    REQUIRE(LostRoot::views == 2);
    CHECK_FALSE(committed.has_value());
}
#endif

TEST_CASE("reopening an unchanged index keeps its store") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    dstd::Optional<Index> first(take(Index::open(root)));
    commit_members(*first, "/traces/a.pfw.gz", stat_of(1, 10, 1), 2, 2);
    const std::uint64_t opens = dftracer::utils::store::internal::opens();
    const auto held_files = [&] {
        return take(take(take(Index::open(root)).snapshot()).files()).size();
    };

    CHECK(held_files() == 1);
    first.reset();
    CHECK(held_files() == 1);
    CHECK(dftracer::utils::store::internal::opens() == opens);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a child can reopen an index while its store is opening") {
    OpenIndex fixture;
    static dstd::PathView root;
    static pid_t child;
    root = fixture.root;
    child = -1;
    dftracer::utils::store::internal::set_open_probe([] {
        dftracer::utils::store::internal::set_open_probe(nullptr);
        dstd::Thread other([] {
            child = ::fork();
            if (child != 0) return;
            ::alarm(30);
            auto opened = Index::open(root);
            dftu_utils_test::exit_forked_child(
                opened && opened->snapshot() ? 0 : 1);
        });
        other.join();
    });
    auto writing = fixture.opened->build("/traces/a.pfw.gz", stat_of(1, 10, 1));
    dftracer::utils::store::internal::set_open_probe(nullptr);
    root = {};
    REQUIRE(child > 0);
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    REQUIRE_MESSAGE(WIFEXITED(status), "child wait status ", status);
    CHECK(WEXITSTATUS(status) == 0);
    CHECK(writing.has_value());
}
#endif

TEST_CASE("a child of a fork opens a retained root without waiting") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    {
        auto opened = take(Index::open(root));
        commit_members(opened, "/traces/a.pfw.gz", stat_of(1, 10, 1), 2, 2);
    }
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(60);
        const int inherited = dftu_utils_test::open_descriptor_count();
        {
            auto again = Index::open(root);
            if (!again) dftu_utils_test::exit_forked_child(1);
            if (!again->snapshot()) dftu_utils_test::exit_forked_child(2);
        }
        // The new handle takes the place of the one from the parent.
        dftu_utils_test::exit_forked_child(
            dftu_utils_test::open_descriptor_count() <= inherited ? 0 : 3);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    REQUIRE_MESSAGE(WIFEXITED(status), "the child died or hung: ", status);
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE(
    "an install makes the folders of a root but not those of an ended run") {
    IndexRoot fixture;
    const dstd::Path& root = fixture.root;
    dftu_utils_test::ok(dstd::fs::create_directories(root));
    const dstd::Path built = root / "built";
    const dstd::Path run = shards_dir(root / "new") / "run-gone";
    dftu_utils_test::ok(dstd::fs::create_directories(built));
    CHECK_FALSE(
        install_store_dir(built, store_dir(run / "0"), true).has_value());
    CHECK_FALSE(dstd::fs::exists(root / "new").value());
    CHECK(dstd::fs::exists(built).value());

    dftu_utils_test::ok(dstd::fs::create_directories(run));
    CHECK(take(install_store_dir(built, store_dir(run / "0"), true)));
    dftu_utils_test::ok(dstd::fs::create_directories(built));
    CHECK(take(install_store_dir(
        built, store_dir(root / "run-december" / ".dftindex"))));
}
