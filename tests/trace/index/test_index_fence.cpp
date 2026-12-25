// SPDX-License-Identifier: MIT
// Index changes that race the change of another builder or process: the
// index decides what it removes, and where its store goes, inside the publish
// fence of the store.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/store_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <store/fence_process.h>
#include <testing_utilities.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <utility>

using namespace dftracer::utils;
using dftu_fence_test::Helper;
using dftu_fence_test::parse_info;

namespace {

// Before anything reads the scratch root, which is read once.
const int g_scratch = [] {
    ::setenv("DFTRACER_UTILS_INDEX_SCRATCH", "/tmp", 1);
    return 0;
}();

constexpr int ABSENT =
    static_cast<int>(dftracer::utils::store::ScopeState::Absent);
constexpr int READY =
    static_cast<int>(dftracer::utils::store::ScopeState::Ready);

template <typename T>
coro::TaskResult<T> run(coro::CoroTask<T> task) {
    return default_runtime().submit(std::move(task)).get();
}

/// Three traces in `dir`.
dstd::Vector<dstd::String> create_traces(dftu_utils_test::TestEnvironment& env,
                                         const dstd::Path& dir) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Vector<dstd::String> traces;
    for (const char* name : {"a.pfw.gz", "b.pfw.gz", "c.pfw.gz"}) {
        const dstd::Path created = env.create_dft_test_gzip_file(120);
        REQUIRE_FALSE(created.empty());
        const dstd::String renamed((dir / name).str());
        REQUIRE(dstd::fs::rename(created, renamed).has_value());
        traces.push_back(renamed);
    }
    return traces;
}

trace::index::IndexStatus build(dstd::Vector<dstd::String> files,
                                const trace::index::IndexerOptions& options) {
    auto opened = trace::index::Indexer::open(std::move(files), options);
    REQUIRE(opened.has_value());
    auto built = opened->build();
    REQUIRE(built.has_value());
    CHECK(built->needs_work.empty());
    return std::move(*built);
}

#if DFTRACER_UTILS_TEST_PROBES
dstd::Path g_winner_store;
dstd::Path g_target_store;
std::atomic<bool> g_raced{false};
std::atomic<bool> g_winner_installed{false};

// Another builder installs its store first, while this one has staged its
// own next to the destination.
void install_winner(dftracer::utils::store::internal::FencePoint point) {
    if (point != dftracer::utils::store::internal::FencePoint::InstallStaged)
        return;
    // The install below reaches this point too.
    if (g_raced.exchange(true)) return;
    auto installed = dftracer::utils::store::internal::install_dir(
        g_winner_store, g_target_store);
    g_winner_installed = installed.has_value() && *installed;
}
#endif

}  // namespace

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("the loser of a cold install builds its files into the winner") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto traces = create_traces(env, env.dir() / "traces");
    trace::index::IndexerOptions winner;
    winner.index_dir = env.dir() / "winner";
    const auto won = build({traces[2]}, winner);
    g_winner_store = trace::index::store_dir(won.index_path);

    trace::index::IndexerOptions loser;
    loser.index_dir = env.dir() / "target";
    const dstd::Path target_root =
        trace::internal::determine_index_path(traces[0], loser.index_dir);
    g_target_store = trace::index::store_dir(target_root);
    REQUIRE_FALSE(dstd::fs::exists(g_target_store).value());

    ::setenv("DFTRACER_UTILS_INDEX_STAGE", "always", 1);
    dftracer::utils::store::internal::set_fence_probe(&install_winner);
    build({traces[0], traces[1]}, loser);
    dftracer::utils::store::internal::set_fence_probe(nullptr);
    ::unsetenv("DFTRACER_UTILS_INDEX_STAGE");
    REQUIRE(g_raced.load());
    REQUIRE(g_winner_installed.load());

    auto opened = trace::index::Index::open(target_root);
    REQUIRE(opened.has_value());
    auto snapshot = opened->snapshot();
    REQUIRE(snapshot.has_value());
    for (const dstd::String& trace : traces) {
        INFO(trace);
        CHECK(snapshot->file(fileio::get_logical_path(trace)).has_value());
    }
}
#endif

TEST_CASE("a staged build of a shard does not make its ended run again") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto traces = create_traces(env, env.dir() / "traces");
    const dstd::Path run_dir =
        trace::index::shards_dir(env.dir() / ".dftindex") / "run-gone";
    trace::index::build::ResolveAndBuildInput input;
    input.files.emplace_back(traces[0]);
    input.index_dir = run_dir / "0";
    bool is_open = false;
    SUBCASE("an ended run") {}
    SUBCASE("an open run") {
        is_open = true;
        REQUIRE(dstd::fs::create_directories(run_dir).has_value());
    }
    input.in_shard_run = true;
    ::setenv("DFTRACER_UTILS_INDEX_STAGE", "always", 1);
    const auto built =
        run(trace::index::build::resolve_and_build_index(std::move(input)));
    ::unsetenv("DFTRACER_UTILS_INDEX_STAGE");
    CHECK(built.has_value() == is_open);
    CHECK(dstd::fs::exists(run_dir).value() == is_open);
    const auto opened = trace::index::Index::open(
        trace::internal::determine_index_path(traces[0], run_dir / "0"));
    REQUIRE(opened.has_value());
    const auto snapshot = opened->snapshot();
    REQUIRE(snapshot.has_value());
    CHECK(snapshot->file(fileio::get_logical_path(traces[0])).has_value() ==
          is_open);
}

TEST_CASE(
    "a remove drops a copy another process published after the last "
    "read") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const auto traces = create_traces(env, env.dir() / "traces");
    trace::index::IndexerOptions options;
    options.index_dir = env.dir() / "index";
    // Bloom is left out, so only the other process adds a Bloom copy.
    options.extensions = {"zonemap"};
    const auto built = build({traces[0]}, options);
    const dstd::String key(fileio::get_logical_path(traces[0]));
    auto opened = trace::index::Index::open(built.index_path);
    REQUIRE(opened.has_value());
    Helper other(trace::index::store_dir(built.index_path));

    const auto bloom = trace::index::store::IndexExtension::Bloom;
    const dstd::String bloom_ns = dstd::fmt<"{} {} 1">(
        trace::index::store::store_layout::namespace_name(bloom),
        trace::index::store::layout::ext_version(bloom));
    const dstd::String plugin_ns = dstd::fmt<"{} 3 0">(
        trace::index::store::store_layout::plugin_namespace_name("late"));
    const dstd::String meta_ns = dstd::fmt<"{} 0 0">(
        trace::index::store::store_layout::agg_meta_namespace_name("late"));
    const auto postings = trace::index::store::IndexExtension::Postings;
    const dstd::String late_ns = dstd::fmt<"{} {} 1">(
        trace::index::store::store_layout::namespace_name(postings),
        trace::index::store::layout::ext_version(postings));

    // This process reads the store, then the other one publishes a copy that
    // the read does not hold, then this process removes it.
    const auto publish_after_read = [&](dstd::StringView ns,
                                        dstd::StringView scope) {
        REQUIRE(opened->snapshot().has_value());
        other.ok(dstd::fmt<"pubns {} {} k v">(ns, scope));
        CHECK(parse_info(other.call(dstd::fmt<"infons {} {}">(ns, scope)))
                  .state == READY);
    };
    const auto state_of = [&](dstd::StringView ns, dstd::StringView scope) {
        return parse_info(other.call(dstd::fmt<"infons {} {}">(ns, scope)))
            .state;
    };
    const dstd::StringView paths[] = {key};

    publish_after_read(bloom_ns, key);
    REQUIRE(
        run(trace::index::remove_extension(*opened, bloom, paths)).has_value());
    CHECK(state_of(bloom_ns, key) == ABSENT);

    publish_after_read(plugin_ns, key);
    REQUIRE(
        run(trace::index::remove_plugin(*opened, "late", paths)).has_value());
    CHECK(state_of(plugin_ns, key) == ABSENT);

    publish_after_read(meta_ns, "@root");
    REQUIRE(run(trace::index::delete_agg_meta(*opened, "late")).has_value());
    CHECK(state_of(meta_ns, "@root") == ABSENT);

    publish_after_read(late_ns, key);
    REQUIRE(run(opened->remove(key)).has_value());
    CHECK(state_of(late_ns, key) == ABSENT);
    auto after = opened->snapshot();
    REQUIRE(after.has_value());
    CHECK_FALSE(after->file(key).has_value());
}
