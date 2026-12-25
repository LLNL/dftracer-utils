// SPDX-License-Identifier: MIT
// The bloom tier of one trace is the same records whatever the worker count
// and whether the build spills.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/agg_rows_helpers.h>
#include <trace/index/build_batch_helpers.h>

#include <cstdint>
#include <iterator>
#include <utility>

using namespace dftracer::utils;

namespace {

constexpr int RECORDS = 24000;
constexpr int NAMES = 300;
constexpr int PIDS = 96;
constexpr std::size_t CHECKPOINT = 64 * 1024;

// Many names, pids and args paths over many chunks, with metadata records
// and strings whose distinct count passes the auto key cap in some chunks.
dstd::Path write_trace(dstd::PathView dir) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < RECORDS; ++i) {
        const int pid = 1 + (i * 7) % PIDS;
        if (i % 997 == 0) {
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"PR\",\"ph\":\"M\",\"pid\":{},\"tid\":1,"
                "\"args\":{\"name\":\"rank{}\",\"value\":{}}}\n">(out, i, pid,
                                                                  pid, i);
            continue;
        }
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op{}\",\"cat\":\"c{}\",\"pid\":{},"
            "\"tid\":{},\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{\"fhash\":"
            "\"f{}\",\"hhash\":\"h{}\",\"size\":{},\"ret\":-{},\"mode\":\"m{}"
            "\",\"fname\":\"/d/{}/{}\",\"ratio\":{}.5,\"lvl{}\":{}}}\n">(
            out, i, (i * 13) % NAMES, i % 6, pid, pid * 10 + i % 3,
            1000 + i * 37, 1 + (i * 31) % 5000, i % 41, pid % 4,
            (i * 17) % 4096, i % 9, i % 5, i % 13, (i * 29) % 600, i % 7,
            i % 11, i);
    }
    out += "]\n";
    return build_batch_helpers::write_fixed_mtime_gz(dir, out);
}

// One digest per namespace: its records with the test directory cut out.
dstd::Map<dstd::String, std::uint64_t> namespace_digests(
    dstd::PathView index_path, dstd::StringView dir) {
    dstd::Map<dstd::String, std::uint64_t> out;
    const auto without_dir = [&dir](dstd::StringView bytes) {
        dstd::String text(bytes);
        for (auto at = text.find(dir); at != dstd::String::npos;
             at = text.find(dir, at))
            text.erase(at, dir.size());
        return text;
    };
    for (const auto& r : dftu_utils_test::dump_index(index_path)) {
        auto [it, fresh] =
            out.emplace(r.name, dstd::hash::FNV1A_OFFSET_BASIS_LEGACY);
        std::uint64_t& h = it->second;
        for (const dstd::String& part :
             {without_dir(r.scope), without_dir(r.key), without_dir(r.value)}) {
            for (unsigned char c : part) h = (h ^ c) * dstd::hash::FNV1A_PRIME;
            h = (h ^ 0xFF) * dstd::hash::FNV1A_PRIME;
        }
    }
    return out;
}

struct NamespaceDigest {
    dstd::StringView name;
    std::uint64_t digest;
};

// The namespaces the build wrote before the per-chunk work moved to the
// workers, spilled or not.
constexpr NamespaceDigest RECORDED[] = {
    {"dftu.idx.bloom", 2406604629403807320ULL},
    {"dftu.idx.core.catalog", 8059830897800173334ULL},
    {"dftu.idx.core.members", 6091757589239269248ULL},
    {"dftu.idx.core.profile", 12883975498841085017ULL},
    {"dftu.idx.core.rowset", 6585397510590508660ULL},
    {"dftu.idx.counts", 2734916555875407879ULL},
    {"dftu.idx.dft.metadata", 15766857473205461316ULL},
    {"dftu.idx.dft.stats", 12061437783408348937ULL},
    {"dftu.idx.postings", 5796048014993083346ULL},
    {"dftu.idx.zonemap", 10708920814243727558ULL},
};

// Builds `file` on `workers` threads into a fresh index under `dir` and
// gives the digests. A nonzero `budget` bounds the build so it spills.
dstd::Map<dstd::String, std::uint64_t> build_digests(
    dftu_utils_test::TestEnvironment& env, dstd::PathView file,
    std::size_t workers, std::uint64_t budget, std::size_t* spilled,
    trace::index::store::ExtensionMask mask =
        trace::index::store::PRUNING_EXTENSIONS) {
    static int builds = 0;
    const dstd::Path index_dir = env.dir() / dstd::fmt<"idx_{}">(++builds);
    const dstd::Path files[] = {dstd::Path(file)};
    const auto result = build_batch_helpers::run_batch_build(
        workers, "bloom-tier-bits", files, index_dir,
        [&](trace::index::build::IndexBuildBatchConfig& config) {
            config.checkpoint_size = CHECKPOINT;
            config.memory_budget = budget;
            config.bloom_config.extensions = mask;
        });
    REQUIRE(result.indexed == 1);
    *spilled = result.metrics.files_spilled;
    const dstd::Path path =
        trace::internal::determine_index_path(file, index_dir.str());
    return namespace_digests(trace::index::normalize_index_root(path),
                             env.dir().str());
}

void check_recorded(const dstd::Map<dstd::String, std::uint64_t>& digests,
                    dstd::Span<const NamespaceDigest> recorded) {
    for (const auto& [name, digest] : digests)
        MESSAGE("namespace " << name << " " << digest);
    CHECK(digests.size() == recorded.size());
    for (const auto& want : recorded) {
        const auto it = digests.find(dstd::String(want.name));
        REQUIRE(it != digests.end());
        CHECK(it->second == want.digest);
    }
}

// Names that repeat over every chunk and a new fhash on every event, so a
// fold that kept a slot per key for the whole file would hold one per event.
dstd::Path write_agg_trace(dstd::PathView dir) {
    constexpr int AGG_NAMES = 150;
    constexpr int AGG_RECORDS = 30000;
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < AGG_RECORDS; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":{},"
            "\"tid\":{},\"ph\":\"X\",\"ts\":{},\"dur\":{},\"args\":{"
            "\"fhash\":\"{:08x}\",\"hhash\":\"h{}\",\"size\":{}}}\n">(
            out, i, (i * 7) % AGG_NAMES, 1 + i % 40, 100 + i % 160,
            1000 + i * 23, 1 + (i * 31) % 9000,
            static_cast<unsigned>(i) * 2654435761u, i % 3, (i * 13) % 65536);
    out += "]\n";
    return build_batch_helpers::write_fixed_mtime_gz(dir, out);
}

// Builds `file` with the aggregation tier into a fresh index under
// `index_dir` and gives the digests of the aggregation namespaces.
dstd::Map<dstd::String, std::uint64_t> agg_digests(
    dftu_utils_test::TestEnvironment& env, dstd::PathView file,
    std::size_t workers, std::uint64_t budget, dstd::Path& index_dir) {
    static int builds = 0;
    index_dir = env.dir() / dstd::fmt<"agg_{}">(++builds);
    const dstd::Path path =
        trace::internal::determine_index_path(file, index_dir.str());
    trace::index::schemas::dft::agg::AggregationConfig agg;
    agg.time_interval_us = 100'000;
    auto run =
        dftu_utils_test::ok(trace::index::build::start_aggregation(path, agg));
    const dstd::Path files[] = {dstd::Path(file)};
    auto result = build_batch_helpers::run_batch_build(
        workers, "agg-slot-bits", files, index_dir,
        [&](trace::index::build::IndexBuildBatchConfig& config) {
            config.checkpoint_size = CHECKPOINT;
            config.memory_budget = budget;
            config.agg_fold_factory = std::move(run.factory);
        });
    REQUIRE(result.indexed == 1);
    dftu_utils_test::ok(trace::index::build::finish_aggregation(run, result));
    auto digests = namespace_digests(trace::index::normalize_index_root(path),
                                     env.dir().str());
    dstd::Map<dstd::String, std::uint64_t> out;
    for (const auto& [name, digest] : digests)
        if (name.find("agg") != dstd::String::npos) out.emplace(name, digest);
    return out;
}

}  // namespace

// The aggregation namespaces of write_agg_trace as the build wrote them while
// its fold kept every slot for the whole file.
constexpr NamespaceDigest RECORDED_AGG[] = {
    {"dftu.idx.agg.config", 12465796069882946797ULL},
    {"dftu.idx.agg.time_bounds", 13655437671180143488ULL},
    {"dftu.idx.dftracer.agg", 12086002679408780766ULL},
};

TEST_SUITE("AggSlotBits") {
    // A build that holds its slots writes the recorded bits. One whose slots
    // went to disk as runs differs only in the last bits of the moments of
    // keys from more than one run.
    TEST_CASE(
        "chunk slots give the same rows at every worker count and budget") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path file = write_agg_trace(env.dir());
        dstd::Path held_dir;
        check_recorded(agg_digests(env, file, 1, 0, held_dir), RECORDED_AGG);
        const agg_rows_helpers::Rows held =
            agg_rows_helpers::agg_rows(file, held_dir);
        for (std::size_t workers : {std::size_t{1}, std::size_t{8}})
            for (std::uint64_t budget :
                 {std::uint64_t{0}, std::uint64_t{64} << 10}) {
                CAPTURE(workers);
                CAPTURE(budget);
#if DFTRACER_UTILS_TEST_PROBES
                const auto runs =
                    trace::index::schemas::dft::agg::g_agg_slot_runs.load();
#endif
                dstd::Path dir;
                const auto digests =
                    agg_digests(env, file, workers, budget, dir);
#if DFTRACER_UTILS_TEST_PROBES
                const bool spilled =
                    trace::index::schemas::dft::agg::g_agg_slot_runs.load() >
                    runs;
#else
                const bool spilled = digests.at("dftu.idx.dftracer.agg") !=
                                     RECORDED_AGG[2].digest;
#endif
                if (!spilled) {
                    check_recorded(digests, RECORDED_AGG);
                    continue;
                }
                CHECK(budget > 0);
                CHECK(digests.size() == std::size(RECORDED_AGG));
                CHECK(digests.at("dftu.idx.agg.config") ==
                      RECORDED_AGG[0].digest);
                CHECK(digests.at("dftu.idx.agg.time_bounds") ==
                      RECORDED_AGG[1].digest);
                agg_rows_helpers::check_spilled_rows(
                    agg_rows_helpers::agg_rows(file, dir), held);
            }
    }
}

// The namespaces of a tier of zonemaps only, and of zonemaps and counts, as
// the build wrote them before each extension kept only the state it reads.
constexpr NamespaceDigest RECORDED_ZONEMAP[] = {
    {"dftu.idx.core.catalog", 8059830897800173334ULL},
    {"dftu.idx.core.members", 6091757589239269248ULL},
    {"dftu.idx.core.profile", 12883975498841085017ULL},
    {"dftu.idx.core.rowset", 6585397510590508660ULL},
    {"dftu.idx.dft.metadata", 15766857473205461316ULL},
    {"dftu.idx.dft.stats", 12061437783408348937ULL},
    {"dftu.idx.zonemap", 10708920814243727558ULL},
};
constexpr NamespaceDigest RECORDED_ZONEMAP_COUNTS[] = {
    {"dftu.idx.core.catalog", 8059830897800173334ULL},
    {"dftu.idx.core.members", 6091757589239269248ULL},
    {"dftu.idx.core.profile", 12883975498841085017ULL},
    {"dftu.idx.core.rowset", 6585397510590508660ULL},
    {"dftu.idx.counts", 2734916555875407879ULL},
    {"dftu.idx.dft.metadata", 15766857473205461316ULL},
    {"dftu.idx.dft.stats", 12061437783408348937ULL},
    {"dftu.idx.zonemap", 10708920814243727558ULL},
};

TEST_SUITE("BloomTierBits") {
    TEST_CASE("the tier is the same records at every worker count") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path file = write_trace(env.dir());
        const std::size_t all = dstd::Thread::hardware_concurrency();
        for (std::size_t workers :
             {std::size_t{1}, std::size_t{2}, std::size_t{8}, all}) {
            CAPTURE(workers);
            std::size_t spilled = 0;
            const auto digests = build_digests(env, file, workers, 0, &spilled);
            CHECK(spilled == 0);
            check_recorded(digests, RECORDED);
        }
    }

    TEST_CASE("a tier of fewer extensions is the same records as before") {
        using trace::index::store::IndexExtension;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path file = write_trace(env.dir());
        struct Case {
            const char* name;
            trace::index::store::ExtensionMask mask;
            dstd::Span<const NamespaceDigest> recorded;
        };
        const Case cases[] = {
            {"zonemap", {IndexExtension::Zonemap}, RECORDED_ZONEMAP},
            {"zonemap+counts",
             {IndexExtension::Zonemap, IndexExtension::Counts},
             RECORDED_ZONEMAP_COUNTS},
        };
        for (const Case& c : cases)
            for (std::size_t workers : {std::size_t{1}, std::size_t{8}})
                for (std::uint64_t budget :
                     {std::uint64_t{0}, std::uint64_t{64} << 10}) {
                    CAPTURE(c.name);
                    CAPTURE(workers);
                    CAPTURE(budget);
                    std::size_t spilled = 0;
                    const auto digests = build_digests(
                        env, file, workers, budget, &spilled, c.mask);
                    CHECK(spilled == (budget != 0 ? 1u : 0u));
                    check_recorded(digests, c.recorded);
                }
    }

    TEST_CASE("a spilled tier is the same records at every worker count") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path file = write_trace(env.dir());
        const std::size_t all = dstd::Thread::hardware_concurrency();
        for (std::size_t workers :
             {std::size_t{1}, std::size_t{2}, std::size_t{8}, all}) {
            CAPTURE(workers);
            std::size_t spilled = 0;
            const auto digests =
                build_digests(env, file, workers, 64u << 10, &spilled);
            CHECK(spilled == 1);
            check_recorded(digests, RECORDED);
        }
    }
}
