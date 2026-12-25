// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>
#include <trace/index/trace_index_helpers.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

constexpr int FILES = 48;
constexpr int EVENTS = 400;
constexpr std::size_t CHECKPOINT_SIZE = 8192;
constexpr std::uint64_t INTERVAL_US = 100'000;

using Key = dstd::Pair<dstd::String, dstd::String>;

const char* const NAMES[] = {"read", "write", "open", "close"};

dstd::Path write_trace(dstd::PathView dir, int n,
                       dstd::Map<Key, dstd::Vector<double>>& durations,
                       int salt = 0) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < EVENTS + salt; ++i) {
        const bool own = i % 5 == 0;
        const dstd::String cat = own ? "file" + dstd::to_string(n)
                                     : (i % 3 == 0 ? "STDIO" : "POSIX");
        const dstd::String name = own ? "step" : NAMES[i % 4];
        const int dur = 1 + (i * 7 + n + salt) % 500;
        const dstd::String fhash = dstd::fmt<"{:016x}">(0x1000 + i % 7);
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},"
            "\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{\"ret\":{},\"offset\":"
            "{},\"level\":{},\"hhash\":\"a1b2c3d4e5f60718\",\"fhash\":\"{}\"}}"
            "\n">(out, i, name, cat, 1 + i % 3, 1 + i % 2, 1000 + i * 997, dur,
                  (i * 13) % 4096, i * 512, i % 3, fhash);
        dstd::String lower = cat;
        std::transform(lower.begin(), lower.end(), lower.begin(),
                       dstd::to_ascii_lower);
        durations[{lower, name}].push_back(dur);
    }
    out += "]\n";
    return trace_index_helpers::write_multimember_gz(
        dir, "t" + dstd::String(dstd::to_string(n)) + ".pfw", out,
        CHECKPOINT_SIZE);
}

IndexerOptions options(dstd::PathView index_dir) {
    IndexerOptions o;
    o.index_dir = dstd::Path(index_dir);
    o.checkpoint_size = CHECKPOINT_SIZE;
    o.parallelism = 4;
    schemas::dft::agg::AggregationConfig c;
    c.time_interval_us = INTERVAL_US;
    c.compute_percentiles = true;
    o.aggregation = c;
    return o;
}

double build_seconds(dstd::Vector<dstd::Path> files, dstd::PathView index_dir) {
    auto ix = dftu_utils_test::ok(
        Indexer::open(dftu_utils_test::dstd_paths(files), options(index_dir)));
    const auto t0 = dstd::steady_now();
    dftu_utils_test::ok(ix.build());
    return std::chrono::duration<double>(dstd::steady_now() - t0).count();
}

struct Stored {
    dstd::Map<Key, schemas::dft::agg::AggPartial> merged;
    std::size_t count = 0;
    dstd::Set<std::uint32_t> chunks;
};

trace::index::Snapshot open_index(dstd::PathView index_path) {
    return dftu_utils_test::ok(trace::index::plan::open_snapshot(index_path));
}

trace::index::FileRef file_of(const trace::index::Snapshot& snapshot,
                              dstd::PathView path) {
    auto file = snapshot.file(fileio::get_logical_path(path));
    REQUIRE(file.has_value());
    return std::move(*file);
}

// The text of each dictionary id of one file. An id it lacks gives no text.
class FileTexts {
   public:
    FileTexts(const trace::index::Snapshot& snapshot,
              const trace::index::FileRef& file) {
        dftu_utils_test::ok(trace::index::agg_file_texts(snapshot, file, ids_));
    }

    dstd::String operator()(std::uint32_t id) const {
        const auto at = ids_.find(id);
        return at == ids_.end() ? dstd::String() : at->second;
    }

   private:
    dstd::HashMap<std::uint32_t, dstd::String> ids_;
};

dstd::Result<Stored> try_read_partials(const trace::index::Snapshot& snapshot,
                                       const trace::index::FileRef& file) {
    const FileTexts text(snapshot, file);
    Stored out;
    auto walked = trace::index::for_each_agg_partial(
        snapshot, file,
        [&](std::uint32_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t, std::uint32_t, schemas::dft::agg::PartialKind,
            dstd::Span<const std::uint8_t> bytes) {
            ++out.count;
            out.chunks.insert(chunk);
            auto p = schemas::dft::agg::AggPartial::deserialize(
                dstd::Span<const std::uint8_t>(bytes.data(), bytes.size()));
            REQUIRE(p.has_value());
            const Key key{text(cat), text(name)};
            out.merged.try_emplace(key).first->second.merge(*p);
            return true;
        });
    if (!walked.has_value()) return walked.error();
    return out;
}

Stored read_partials(const trace::index::Snapshot& snapshot,
                     const trace::index::FileRef& file) {
    return dftu_utils_test::ok(try_read_partials(snapshot, file));
}

// A sketch answers near the rank, within its relative accuracy.
void check_quantiles(const schemas::dft::agg::AggPartial& p,
                     const schemas::dft::agg::QuantileStore& q,
                     dstd::Vector<double> truth) {
    REQUIRE(q.count() == truth.size());
    std::sort(truth.begin(), truth.end());
    const std::size_t last = truth.size() - 1;
    for (double rank : {0.1, 0.5, 0.9}) {
        const double pos = rank * static_cast<double>(last);
        const auto lo = static_cast<std::size_t>(pos);
        const double got = q.quantile(rank);
        if (q.is_exact()) {
            const double frac = pos - static_cast<double>(lo);
            const double want =
                lo + 1 > last ? truth[lo]
                              : truth[lo] * (1.0 - frac) + truth[lo + 1] * frac;
            CHECK(got == doctest::Approx(want).epsilon(1e-12));
        } else {
            const double accuracy = 2 * p.accuracy;
            CHECK(got >= truth[lo == 0 ? 0 : lo - 1] * (1.0 - accuracy));
            CHECK(got <= truth[std::min(lo + 2, last)] * (1.0 + accuracy));
        }
    }
}

dstd::Path index_dir_of(const dftu_utils_test::TestEnvironment& env) {
    return env.dir() / "idx";
}

// Every aggregation row of `file`, keyed by text in place of dictionary ids,
// so two indexes compare whatever ids they gave.
dstd::Map<dstd::String, dstd::String> agg_rows(dstd::PathView file,
                                               dstd::PathView index_dir) {
    const auto index_path =
        trace::internal::determine_index_path(file, index_dir);
    const auto snapshot = open_index(index_path);
    const auto stored_file = file_of(snapshot, file);
    const FileTexts text(snapshot, stored_file);
    dstd::Map<dstd::String, dstd::String> rows;
    dftu_utils_test::ok(trace::index::for_each_agg_partial(
        snapshot, stored_file,
        [&](std::uint64_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t host, std::uint32_t extra,
            schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            rows.emplace("p " + dstd::to_string(chunk) + " " + text(cat) + " " +
                             text(name) + " " + text(host) + " " + text(extra) +
                             " " + dstd::to_string(static_cast<int>(kind)),
                         dstd::String(bytes.begin(), bytes.end()));
            return true;
        }));
    dftu_utils_test::ok(trace::index::for_each_agg_file_partial(
        snapshot, stored_file,
        [&](std::uint64_t chunk, std::uint32_t file_id,
            schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            rows.emplace(
                "f " + dstd::to_string(chunk) + " " +
                    (file_id == trace::index::store::layout::agg_kind::NO_FILE
                         ? dstd::String("-")
                         : text(file_id)) +
                    " " + dstd::to_string(static_cast<int>(kind)),
                dstd::String(bytes.begin(), bytes.end()));
            return true;
        }));
    dftu_utils_test::ok(trace::index::for_each_agg_chunk_columns(
        snapshot, stored_file,
        [&](std::uint64_t chunk, const schemas::dft::agg::ChunkColumns& block) {
            dstd::String value;
            dstd::fmt_append<"{}">(value, block.rows);
            for (const auto* locals :
                 {&block.cat, &block.name, &block.host, &block.file})
                for (const std::uint32_t local : *locals)
                    dstd::fmt_append<"{}{}">(
                        value, ' ',
                        dstd::StringView(block.texts[local].data(),
                                         block.texts[local].size()));
            for (const auto* numbers :
                 {&block.ts, &block.dur, &block.pid, &block.tid})
                for (const std::uint64_t v : *numbers)
                    dstd::fmt_append<"{}{}">(value, ' ', v);
            rows.emplace("c " + dstd::to_string(chunk), value);
            return true;
        }));
    return rows;
}

using Rows = dstd::Map<dstd::String, dstd::String>;

// The first key whose row is missing from one side or differs, for a failed
// comparison.
dstd::String first_difference(const Rows& a, const Rows& b) {
    for (const auto& [key, value] : a) {
        const auto at = b.find(key);
        if (at == b.end()) return "only left: " + key;
        if (at->second != value)
            return "differs: " + key + " (" + dstd::to_string(value.size()) +
                   " vs " + dstd::to_string(at->second.size()) + " bytes)";
    }
    for (const auto& [key, value] : b)
        if (a.find(key) == a.end()) return "only right: " + key;
    return "same";
}

void check_rows(const Rows& a, const Rows& b) {
    CHECK_MESSAGE(a == b, first_difference(a, b), " of ", a.size(), " and ",
                  b.size(), " rows");
}

constexpr const char* CRASH_DIR_ENV = "DFTRACER_UTILS_TEST_AGG_CRASH_DIR";
constexpr int CRASH_FILES = 3;
constexpr std::uint64_t CRASH_RUNS = 2;

dstd::Vector<dstd::Path> crash_files(dstd::PathView dir) {
    dstd::Vector<dstd::Path> files;
    for (int i = 0; i < CRASH_FILES; ++i)
        files.push_back(dir / dstd::fmt<"t{}.pfw.gz">(i));
    return files;
}

// The partial count of each file in the index at `index_path`.
dstd::Vector<std::size_t> partial_counts(dstd::PathView index_path,
                                         dstd::Span<const dstd::Path> files,
                                         bool require_positive) {
    dstd::Vector<std::size_t> counts;
    const auto snapshot = open_index(index_path);
    for (const auto& f : files) {
        counts.push_back(read_partials(snapshot, file_of(snapshot, f)).count);
        if (require_positive) REQUIRE(counts.back() > 0);
    }
    return counts;
}

// Three files indexed once, with the partial count of each.
struct BuiltFiles {
    dstd::Vector<dstd::Path> files;
    dstd::Map<Key, dstd::Vector<double>> durations;
    dstd::Path index_dir;
    dstd::Path index_path;
    dstd::Vector<std::size_t> before;

    BuiltFiles(const dftu_utils_test::TestEnvironment& env,
               bool require_positive) {
        for (int i = 0; i < 3; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        index_dir = index_dir_of(env).str();
        build_seconds(files, index_dir);
        index_path = trace::internal::determine_index_path(files[0], index_dir);
        before = partial_counts(index_path, files, require_positive);
    }
};

void expect_partial_counts(const trace::index::Snapshot& snapshot,
                           dstd::Span<const dstd::Path> files,
                           dstd::Span<const std::size_t> want) {
    for (std::size_t i = 0; i < files.size(); ++i)
        CHECK(read_partials(snapshot, file_of(snapshot, files[i])).count ==
              want[i]);
}

// Stores `value` under the raw `key` in the `ext` namespace of `file`, as the
// current writer of that file would.
void put_raw_record(dstd::PathView index_path, dstd::PathView file_path,
                    trace::index::store::IndexExtension ext,
                    dstd::StringView key, dstd::StringView value) {
    auto store =
        dftracer::utils::store::Store::open((index_path / "store").str());
    REQUIRE(store.has_value());
    auto ns = store->ns(trace::index::ext_spec(ext));
    REQUIRE(ns.has_value());
    const auto snapshot = open_index(index_path);
    const auto file = file_of(snapshot, file_path);
    const auto state = trace::index::extension_state(snapshot, file, ext);
    REQUIRE(state.has_value());
    const dstd::Vector<trace::index::SourceStat> sources{file.stat()};
    dftracer::utils::store::Batch batch =
        store->batch(*ns,
                     dftracer::utils::store::ScopeKey::file(
                         fileio::get_logical_path(file_path)),
                     state->params_hash, &sources);
    batch.put(dstd::ByteView(key), dstd::ByteView(value));
    REQUIRE(default_runtime()
                .submit(store->commit(std::move(batch)))
                .get()
                .has_value());
    REQUIRE(default_runtime().submit(store->flush()).get().has_value());
}

schemas::dft::agg::AggregationConfig interval_config(std::uint64_t us) {
    schemas::dft::agg::AggregationConfig config;
    config.time_interval_us = us;
    config.compute_percentiles = true;
    return config;
}

void build_with(dstd::PathView file, dstd::PathView index_dir,
                const schemas::dft::agg::AggregationConfig& config) {
    auto with = options(index_dir);
    with.aggregation = config;
    dftu_utils_test::ok(
        dftu_utils_test::ok(
            Indexer::open({dstd::String(file.str())}, std::move(with)))
            .build());
}

struct Tiers {
    bool bloom = true;
    bool aggregation = true;
    bool force = false;
    /// Only the tiers above, for a file whose members are there.
    bool alone = false;
};

/// One batch build of `file`, which takes no lock on the index.
trace::index::build::IndexBuildBatchResult run_batch_of(
    dstd::PathView file, dstd::PathView index_dir, Tiers tiers) {
    const dstd::Path files[] = {dstd::Path(file)};
    return build_batch_helpers::run_batch_build(
        2, "agg-batch", files, index_dir,
        [&](trace::index::build::IndexBuildBatchConfig& config) {
            config.checkpoint_size = CHECKPOINT_SIZE;
            config.build_bloom = tiers.bloom;
            config.force_rebuild = tiers.force;
            config.tier_only = tiers.alone;
            if (tiers.aggregation)
                config.agg_fold_factory =
                    dftu_utils_test::ok(
                        trace::index::build::start_aggregation(
                            trace::internal::determine_index_path(file,
                                                                  index_dir),
                            interval_config(INTERVAL_US)))
                        .factory;
        });
}

/// run_batch_of() of a build that must not fail.
trace::index::build::IndexBuildResult build_batch_of(dstd::PathView file,
                                                     dstd::PathView index_dir,
                                                     Tiers tiers = {}) {
    const auto result = run_batch_of(file, index_dir, tiers);
    REQUIRE(result.results.size() == 1);
    CHECK_MESSAGE(result.failed == 0, result.results[0].error_message);
    return result.results[0];
}

void append_bytes_of(dstd::PathView file, dstd::PathView tail) {
    const auto added = dftu_utils_test::ok(dstd::fs::read_file(tail));
    REQUIRE(dstd::fs::append_file(file, added));
}

std::size_t span_count_of(dstd::PathView file, dstd::PathView index_dir) {
    const auto snapshot =
        open_index(trace::internal::determine_index_path(file, index_dir));
    return dftu_utils_test::ok(
               trace::index::spans(snapshot, file_of(snapshot, file)))
        .size();
}

#if DFTRACER_UTILS_TEST_PROBES
/// Puts `next` in the place of `file` and indexes it once, while a build of the
/// old `file` is parsed and not yet written.
struct SecondBuild {
    static inline dstd::Path file;
    static inline dstd::Path next;
    static inline dstd::Path index_dir;
    static inline std::atomic<int> fired{0};

    static void probe() {
        if (fired.fetch_add(1) != 0) return;
        // The build blocks on its runtime, so it runs off the workers.
        dstd::Thread([] {
            REQUIRE(dstd::fs::rename(next, file).has_value());
            build_batch_of(file, index_dir);
        }).join();
    }

    static trace::index::build::IndexBuildResult run(dstd::PathView at,
                                                     dstd::PathView other,
                                                     dstd::PathView dir,
                                                     Tiers first) {
        file = dstd::Path(at);
        next = dstd::Path(other);
        index_dir = dstd::Path(dir);
        fired = 0;
        trace::index::build::g_before_write_probe.store(&probe);
        const auto result = build_batch_of(file, index_dir, first);
        trace::index::build::g_before_write_probe.store(nullptr);
        CHECK(fired >= 2);
        return result;
    }
};

/// Appends `tail` to `file` and indexes the file with the tiers `other`, each
/// time a build of the file is parsed and not yet written.
struct GrowingFile {
    static inline dstd::Path file;
    static inline dstd::Path tail;
    static inline dstd::Path index_dir;
    static inline Tiers other;
    static inline std::atomic<bool> busy{false};
    static inline std::atomic<int> grown{0};

    static void probe() {
        if (busy.exchange(true)) return;
        dstd::Thread([] {
            append_bytes_of(file, tail);
            build_batch_of(file, index_dir, other);
        }).join();
        ++grown;
        busy = false;
    }

    static trace::index::build::IndexBuildBatchResult run(Tiers first) {
        grown = 0;
        trace::index::build::g_before_write_probe.store(&probe);
        auto result = run_batch_of(file, index_dir, first);
        trace::index::build::g_before_write_probe.store(nullptr);
        // The first look, two more and the last one.
        CHECK(grown == 4);
        return result;
    }
};
#endif

}  // namespace

TEST_SUITE("AggPartialsStore") {
    TEST_CASE("48 small files store at most chunks x names partials") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        dstd::Map<Key, dstd::Vector<double>> durations;
        for (int i = 0; i < FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        const auto index_dir = index_dir_of(env);

        const double seconds = build_seconds(files, index_dir.str());
        MESSAGE("index build of " << FILES << " files: " << seconds << " s");

        const auto index_path =
            trace::internal::determine_index_path(files[0], index_dir.str());
        const auto snapshot = open_index(index_path);

        dstd::Map<Key, schemas::dft::agg::AggPartial> all;
        std::size_t stored = 0;
        std::size_t bound = 0;
        for (int n = 0; n < FILES; ++n) {
            const auto stored_file = file_of(snapshot, files[n]);
            const auto members = dftu_utils_test::ok(trace::index::members(
                                                         snapshot, stored_file))
                                     .size();
            REQUIRE(members > 1);

            const auto file = read_partials(snapshot, stored_file);
            CHECK(file.count > 0);
            CHECK(file.chunks.size() <= members);
            CHECK(file.count <= members * file.merged.size());
            CHECK(file.count < static_cast<std::size_t>(EVENTS));
            stored += file.count;
            bound += members * file.merged.size();

            const Key own{"file" + dstd::to_string(n), "step"};
            const auto mine = file.merged.find(own);
            REQUIRE(mine != file.merged.end());
            CHECK(mine->second.count == durations.at(own).size());

            for (const auto& [key, p] : file.merged)
                all.try_emplace(key).first->second.merge(p);
        }
        MESSAGE("partials stored: " << stored << ", bound: " << bound
                                    << ", events: " << FILES * EVENTS);
        CHECK(stored <= bound);

        REQUIRE(all.size() == durations.size());
        for (const auto& [key, p] : all) {
            INFO("group: ", key.first, " ", key.second);
            REQUIRE(durations.count(key) == 1);
            CHECK(p.count == durations.at(key).size());
            check_quantiles(p, p.duration_q, durations.at(key));
        }
    }

    TEST_CASE("per-file partials hold the events of each file hash") {
        dftu_utils_test::TestEnvironment env(10);
        // Sixteen hex digits, a text that is not a hash, and no hash at all.
        const char* const HASHES[] = {"00000000000010a1", "not-a-hash", ""};
        dstd::Map<dstd::String, std::uint64_t> want;
        dstd::Map<dstd::String, std::uint64_t> want_dur;
        dstd::String text = "[\n";
        for (int i = 0; i < EVENTS; ++i) {
            const dstd::String fhash = HASHES[i % 3];
            const int dur = 1 + i % 50;
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ph\":1,\"ts\":{},\"dur\":{},\"args\":{"
                "\"hhash\":\"a1b2c3d4e5f60718\"{}}}\n">(
                text, i, 1000 + i * 997, dur,
                fhash.empty() ? dstd::String()
                              : dstd::fmt<",\"fhash\":\"{}\"">(fhash));
            ++want[fhash];
            want_dur[fhash] += static_cast<std::uint64_t>(dur);
        }
        text += "]\n";
        const dstd::Path pfw = env.dir() / "f.pfw";
        dstd::fs::write_file(pfw, text).discard();
        const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            pfw, gz, CHECKPOINT_SIZE));
        dstd::fs::remove(pfw).discard();
        const auto index_dir = index_dir_of(env);
        build_seconds({gz}, index_dir.str());

        const auto index_path =
            trace::internal::determine_index_path(gz, index_dir.str());
        const auto snapshot = open_index(index_path);
        const auto file = file_of(snapshot, gz);
        const FileTexts hash_of(snapshot, file);
        dstd::Map<dstd::String, std::uint64_t> got;
        dstd::Map<dstd::String, std::uint64_t> got_dur;
        dstd::Set<std::uint32_t> chunks;
        dftu_utils_test::ok(trace::index::for_each_agg_file_partial(
            snapshot, file,
            [&](std::uint64_t chunk, std::uint32_t file_id,
                schemas::dft::agg::PartialKind kind,
                dstd::Span<const std::uint8_t> bytes) {
                CHECK(kind == schemas::dft::agg::PartialKind::Event);
                chunks.insert(static_cast<std::uint32_t>(chunk));
                const dstd::String name =
                    file_id == trace::index::store::layout::agg_kind::NO_FILE
                        ? dstd::String()
                        : hash_of(file_id);
                auto p = schemas::dft::agg::AggPartial::deserialize(
                    dstd::Span<const std::uint8_t>(bytes.data(), bytes.size()));
                REQUIRE(p.has_value());
                got[name] += p->count;
                got_dur[name] += static_cast<std::uint64_t>(p->duration.sum);
                return true;
            }));
        CHECK(chunks.size() > 1);
        CHECK(got == want);
        CHECK(got_dur == want_dur);
    }

    // Past a few threads a slot finds a thread by a map. Threads that take
    // turns, in two processes that share thread ids and over many chunks,
    // must still count each event in its own thread and window.
    TEST_CASE("chunks with many threads count each thread's windows") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr int THREADS = 40;
        constexpr int ROUNDS = 30;
        using Bin =
            dstd::Pair<dstd::Pair<std::uint64_t, std::uint64_t>, std::uint64_t>;
        dstd::Map<Bin, std::uint64_t> want;
        dstd::String text = "[\n";
        int id = 0;
        for (int r = 0; r < ROUNDS; ++r)
            for (int t = 0; t < THREADS; ++t) {
                const std::uint64_t pid = 1 + t % 2;
                const std::uint64_t tid = 1 + t / 2;
                const std::uint64_t ts = 1000 + r * (INTERVAL_US / 2) + t;
                dstd::fmt_append<
                    "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\","
                    "\"pid\":{},\"tid\":{},\"ph\":1,\"ts\":{},\"dur\":1,"
                    "\"args\":{\"hhash\":\"a1b2c3d4e5f60718\"}}\n">(
                    text, id++, pid, tid, ts);
                ++want[{{pid, tid}, ts / INTERVAL_US}];
            }
        text += "]\n";
        const dstd::Path pfw = env.dir() / "f.pfw";
        dstd::fs::write_file(pfw, text).discard();
        const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            pfw, gz, CHECKPOINT_SIZE));
        dstd::fs::remove(pfw).discard();
        const auto index_dir = index_dir_of(env);
        build_seconds({gz}, index_dir.str());

        const auto snapshot = open_index(
            trace::internal::determine_index_path(gz, index_dir.str()));
        dstd::Map<Bin, std::uint64_t> got;
        dstd::Set<std::uint32_t> chunks;
        dftu_utils_test::ok(trace::index::for_each_agg_partial(
            snapshot, file_of(snapshot, gz),
            [&](std::uint32_t chunk, std::uint32_t, std::uint32_t,
                std::uint32_t, std::uint32_t, schemas::dft::agg::PartialKind,
                dstd::Span<const std::uint8_t> bytes) {
                chunks.insert(chunk);
                auto p = schemas::dft::agg::AggPartial::deserialize(bytes);
                REQUIRE(p.has_value());
                for (const auto& b : p->bins)
                    got[{{b.pid, b.tid}, b.bin}] += b.count;
                return true;
            }));
        CHECK(chunks.size() > 1);
        CHECK(got == want);
    }

    TEST_CASE("an index without partials is built again") {
        dftu_utils_test::TestEnvironment env(10);
        BuiltFiles built(env, true);
        const auto& files = built.files;
        const auto& index_dir = built.index_dir;
        const auto& index_path = built.index_path;
        const auto& before = built.before;

        // An index of an earlier build: another params hash and no partials.
        // The empty copy of each file replaces its whole tier.
        {
            auto target =
                dftu_utils_test::ok(trace::index::Index::open(index_path));
            const auto config =
                dftu_utils_test::ok(schemas::dft::agg::tier::read_config(
                    dftu_utils_test::ok(target.snapshot())));
            REQUIRE(config);
            auto old = *config;
            old.params_hash ^= 1;
            dftu_utils_test::ok(
                schemas::dft::agg::tier::write_config(target, old));

            const auto snapshot = open_index(index_path);
            dstd::Vector<dstd::String> logical;
            dstd::Vector<trace::index::SourceStat> stats;
            for (const auto& f : files) {
                logical.push_back(fileio::get_logical_path(f));
                stats.push_back(file_of(snapshot, f).stat());
            }

            bool marked = true;
            dftu_utils_test::run_coro(
                [&](coro::Scope&) -> coro::CoroTask<void> {
                    for (std::size_t i = 0; i < logical.size(); ++i) {
                        auto build = target.build(logical[i], stats[i]);
                        if (!build) {
                            marked = false;
                            co_return;
                        }
                        build->finish(trace::index::store::IndexExtension::Agg,
                                      old.params_hash);
                        auto commit_result = co_await build->commit();
                        if (!commit_result) marked = false;
                    }
                },
                "stale aggregation index");
            CHECK(marked);
        }
        {
            const auto snapshot = open_index(index_path);
            for (const auto& f : files)
                CHECK(read_partials(snapshot, file_of(snapshot, f)).count == 0);
        }

        build_seconds(files, index_dir);

        const auto rebuilt = open_index(index_path);
        expect_partial_counts(rebuilt, files, before);
    }

    TEST_CASE("partials of an older key layout are built again, not read") {
        dftu_utils_test::TestEnvironment env(10);
        BuiltFiles built(env, false);
        const auto& files = built.files;
        const auto& index_dir = built.index_dir;
        const auto& index_path = built.index_path;
        const auto& before = built.before;

        // An index of an earlier build: no config record where it is kept now
        // and a partial whose key tail is the older 12 bytes.
        {
            auto target =
                dftu_utils_test::ok(trace::index::Index::open(index_path));
            REQUIRE(default_runtime()
                        .submit(trace::index::delete_agg_meta(target, "config"))
                        .get()
                        .has_value());

            dstd::String old_key(
                1, static_cast<char>(
                       trace::index::store::layout::agg_kind::PARTIAL));
            old_key.append(12, '\0');
            put_raw_record(index_path, files[0],
                           trace::index::store::IndexExtension::Agg, old_key,
                           "old");
        }
        {
            const auto snapshot = open_index(index_path);
            CHECK_FALSE(dftu_utils_test::ok(
                schemas::dft::agg::tier::read_config(snapshot)));
            CHECK_FALSE(try_read_partials(snapshot, file_of(snapshot, files[0]))
                            .has_value());
        }

        build_seconds(files, index_dir);

        const auto rebuilt = open_index(index_path);
        CHECK(
            dftu_utils_test::ok(schemas::dft::agg::tier::read_config(rebuilt)));
        expect_partial_counts(rebuilt, files, before);
    }

    TEST_CASE("a chunk record with a malformed key is a Parse error") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        dstd::Map<Key, dstd::Vector<double>> durations;
        files.emplace_back(write_trace(env.dir(), 0, durations));
        const auto index_dir = index_dir_of(env);
        build_seconds(files, index_dir.str());
        const auto index_path =
            trace::internal::determine_index_path(files[0], index_dir.str());

        const auto put_bad_key = [&](trace::index::store::IndexExtension ext,
                                     std::uint8_t kind) {
            dstd::String bad_key(1, static_cast<char>(kind));
            bad_key.append(5, '\0');
            put_raw_record(index_path, files[0], ext, bad_key, "x");
        };
        put_bad_key(trace::index::store::IndexExtension::Members,
                    trace::index::store::layout::members::MEMBER);
        put_bad_key(trace::index::store::IndexExtension::Stats,
                    trace::index::store::layout::stats_kind::CHUNK_STATS);
        put_bad_key(trace::index::store::IndexExtension::Metadata,
                    trace::index::store::layout::metadata_kind::CHUNK);

        const auto snapshot = open_index(index_path);
        const auto file = file_of(snapshot, files[0]);
        const auto expect_parse_error = [](const auto& result) {
            REQUIRE_FALSE(result.has_value());
            CHECK(result.error().is(dstd::Condition::Parse));
        };
        expect_parse_error(trace::index::members(snapshot, file));
        expect_parse_error(trace::index::chunk_stats(snapshot, file));
        expect_parse_error(trace::index::chunk_meta(snapshot, file));
    }

    TEST_CASE("rows written through equal the rows held in memory") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        dstd::Map<Key, dstd::Vector<double>> durations;
        for (int i = 0; i < 3; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        const dstd::Path held = env.dir() / "held";
        const dstd::Path through = env.dir() / "through";

        const auto run_bytes =
            schemas::dft::agg::g_agg_run_bytes.exchange(UINT64_MAX);
        build_seconds(files, held.str());
        const auto runs = schemas::dft::agg::g_agg_runs_staged.load();
        // Each closed chunk fills a run.
        schemas::dft::agg::g_agg_run_bytes.store(1);
        build_seconds(files, through.str());
        CHECK(schemas::dft::agg::g_agg_runs_staged.load() > runs);
        for (const auto& f : files) {
            const auto rows = agg_rows(f, held.str());
            CHECK_FALSE(rows.empty());
            check_rows(agg_rows(f, through.str()), rows);
        }

        // A changed file rebuilt through its staged write keeps none of the
        // rows it had.
        write_trace(env.dir(), 0, durations, /*salt=*/37);
        const auto rebuilt = schemas::dft::agg::g_agg_runs_staged.load();
        build_seconds(files, through.str());
        CHECK(schemas::dft::agg::g_agg_runs_staged.load() > rebuilt);
        schemas::dft::agg::g_agg_run_bytes.store(UINT64_MAX);
        const dstd::Path fresh = env.dir() / "fresh";
        build_seconds(files, fresh.str());
        schemas::dft::agg::g_agg_run_bytes.store(run_bytes);
        CHECK(agg_rows(files[0], through.str()) !=
              agg_rows(files[0], held.str()));
        for (const auto& f : files)
            check_rows(agg_rows(f, through.str()), agg_rows(f, fresh.str()));
    }

    TEST_CASE("a file that grew by members has the rows of a fresh build") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        build_seconds({file}, index_dir.str());

        const auto added =
            dftu_utils_test::ok(dstd::fs::read_file(dstd::PathView(tail)));
        REQUIRE(dstd::fs::append_file(dstd::PathView(file), added));
        build_seconds({file}, index_dir.str());
        const dstd::Path fresh = env.dir() / "fresh";
        build_seconds({file}, fresh.str());

        const auto index_path =
            trace::internal::determine_index_path(file, index_dir.str());
        const auto snapshot = open_index(index_path);
        const auto stored = file_of(snapshot, file);
        const auto span_count =
            dftu_utils_test::ok(trace::index::spans(snapshot, stored)).size();
        const auto partials = read_partials(snapshot, stored);
        REQUIRE(!partials.chunks.empty());
        CHECK(*partials.chunks.rbegin() < span_count);
        check_rows(agg_rows(file, index_dir.str()),
                   agg_rows(file, fresh.str()));
    }

    TEST_CASE("a grown file with no current rows is built whole") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        const auto config = interval_config(INTERVAL_US);
        SUBCASE("another interval") {
            build_with(file, index_dir, interval_config(5 * INTERVAL_US));
        }
        SUBCASE("no aggregation") {
            build_batch_of(file, index_dir, {true, false});
        }
        SUBCASE("cleared aggregation") {
            build_with(file, index_dir, config);
            auto index = dftu_utils_test::ok(trace::index::Index::open(
                trace::internal::determine_index_path(file, index_dir)));
            const dstd::String logical = fileio::get_logical_path(file);
            const dstd::StringView names[] = {logical};
            dftu_utils_test::ok(
                schemas::dft::agg::tier::clear_files(index, names));
        }
        append_bytes_of(file, tail);
        build_with(file, index_dir, config);
        const dstd::Path fresh = env.dir() / "fresh";
        build_with(file, fresh, config);
        check_rows(agg_rows(file, index_dir), agg_rows(file, fresh));
    }

    TEST_CASE("a grown file with no pruning tier gets one of every chunk") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        build_batch_of(file, index_dir, {false, true});
        append_bytes_of(file, tail);
        build_batch_of(file, index_dir);
        const auto snapshot =
            open_index(trace::internal::determine_index_path(file, index_dir));
        const auto stats = dftu_utils_test::ok(
            trace::index::chunk_stats(snapshot, file_of(snapshot, file)));
        CHECK(stats.size() == span_count_of(file, index_dir));
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("two builds of one new file leave the rows of the last one") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path next = write_trace(env.dir(), 1, durations, 300);
        const auto index_dir = index_dir_of(env);
        const dstd::Path alone = env.dir() / "alone";
        build_batch_of(file, alone, {false, true});
        const auto want = agg_rows(file, alone);
        const std::size_t spans = span_count_of(file, alone);

        SecondBuild::run(file, next, index_dir, {false, true});
        check_rows(agg_rows(file, index_dir), want);
        CHECK(span_count_of(file, index_dir) == spans);
        const auto snapshot =
            open_index(trace::internal::determine_index_path(file, index_dir));
        // The chunks it describes are gone.
        CHECK_FALSE(trace::index::extension_state(
                        snapshot, file_of(snapshot, file),
                        trace::index::store::IndexExtension::Stats)
                        .has_value());
    }

    TEST_CASE("two builds of one grown file leave the rows of a fresh build") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path one = write_trace(env.dir(), 1, durations);
        const dstd::Path two = write_trace(env.dir(), 2, durations, 300);
        const auto index_dir = index_dir_of(env);
        build_batch_of(file, index_dir);
        const dstd::Path next = env.dir() / "next.pfw.gz";
        REQUIRE(dstd::fs::copy_file(file, next, dstd::fs::CopyMode::Overwrite)
                    .has_value());
        SUBCASE("the second build sees more members") {
            append_bytes_of(next, one);
        }
        SUBCASE("the second build sees other members") {}
        append_bytes_of(next, two);
        append_bytes_of(file, one);

        SecondBuild::run(file, next, index_dir, {});
        const dstd::Path fresh = env.dir() / "fresh";
        build_batch_of(file, fresh);
        check_rows(agg_rows(file, index_dir), agg_rows(file, fresh));
        CHECK(span_count_of(file, index_dir) == span_count_of(file, fresh));
    }

    TEST_CASE("a second look skips a file that is current") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        build_batch_of(file, index_dir);
        append_bytes_of(file, tail);
        const dstd::Path next = env.dir() / "next.pfw.gz";
        REQUIRE(dstd::fs::copy_file(file, next, dstd::fs::CopyMode::Overwrite)
                    .has_value());

        CHECK(SecondBuild::run(file, next, index_dir, {}).was_skipped);
        const dstd::Path fresh = env.dir() / "fresh";
        build_batch_of(file, fresh);
        check_rows(agg_rows(file, index_dir), agg_rows(file, fresh));
    }

    TEST_CASE("a forced build does not replace a longer index") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        build_batch_of(file, index_dir);
        const dstd::Path cut = env.dir() / "cut.pfw.gz";
        const dstd::Path next = env.dir() / "next.pfw.gz";
        for (const dstd::Path& copy : {cut, next})
            REQUIRE(
                dstd::fs::copy_file(file, copy, dstd::fs::CopyMode::Overwrite)
                    .has_value());
        append_bytes_of(next, tail);

        SecondBuild::run(file, next, index_dir, {true, true, true});
        const dstd::Path fresh = env.dir() / "fresh";
        build_batch_of(file, fresh);
        check_rows(agg_rows(file, index_dir), agg_rows(file, fresh));
        CHECK(span_count_of(file, index_dir) == span_count_of(file, fresh));

        // A file that was cut has no longer part to keep.
        REQUIRE(dstd::fs::rename(cut, file).has_value());
        CHECK_FALSE(
            build_batch_of(file, index_dir, {true, true, true}).was_skipped);
        const dstd::Path short_index = env.dir() / "short";
        build_batch_of(file, short_index);
        check_rows(agg_rows(file, index_dir), agg_rows(file, short_index));
    }

    TEST_CASE("a build of one tier does not replace a longer one") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Path file = write_trace(env.dir(), 0, durations);
        const dstd::Path tail = write_trace(env.dir(), 1, durations);
        const auto index_dir = index_dir_of(env);
        build_batch_of(file, index_dir, {false, false});
        const dstd::Path next = env.dir() / "next.pfw.gz";
        REQUIRE(dstd::fs::copy_file(file, next, dstd::fs::CopyMode::Overwrite)
                    .has_value());
        append_bytes_of(next, tail);

        SUBCASE("the pruning tier") {
            SecondBuild::run(file, next, index_dir, {true, false, false, true});
        }
        SUBCASE("the aggregation") {
            SecondBuild::run(file, next, index_dir, {false, true, false, true});
        }
        const auto snapshot =
            open_index(trace::internal::determine_index_path(file, index_dir));
        const auto held = file_of(snapshot, file);
        CHECK(held.stat().size == dstd::fs::file_size(file).value());
        for (const auto ext : {trace::index::store::IndexExtension::Bloom,
                               trace::index::store::IndexExtension::Agg})
            CHECK(trace::index::extension_current(snapshot, held, ext));
    }

    TEST_CASE("a build that loses every look tells what the index lacks") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        GrowingFile::file = write_trace(env.dir(), 0, durations);
        GrowingFile::tail = write_trace(env.dir(), 1, durations);
        GrowingFile::index_dir = index_dir_of(env);
        build_batch_of(GrowingFile::file, GrowingFile::index_dir,
                       {false, false});

        SUBCASE("the live index has all of it") {
            GrowingFile::other = {};
            const auto result = GrowingFile::run({true, true, true});
            CHECK(result.skipped == 1);
            CHECK(result.failed == 0);
            CHECK(result.agg_outputs.empty());
        }
        SUBCASE("the live index has no aggregation") {
            GrowingFile::other = {true, false};
            const auto result = GrowingFile::run({});
            CHECK(result.skipped == 0);
            REQUIRE(result.failed == 1);
            CHECK_FALSE(result.results[0].error_message.empty());
            CHECK(result.agg_outputs.empty());
        }
        SUBCASE("the live index has no pruning tier") {
            GrowingFile::other = {false, true};
            CHECK(GrowingFile::run({}).failed == 1);
        }
    }
#endif

    // A build killed after it staged rows of a changed file leaves each file
    // with its old rows or its new rows whole, and the next build ends well.
    TEST_CASE("a build killed while it writes through leaves whole rows") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < CRASH_FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        const auto index_dir = index_dir_of(env);
        build_seconds(files, index_dir.str());
        dstd::Vector<dstd::Map<dstd::String, dstd::String>> before;
        for (const auto& f : files)
            before.push_back(agg_rows(f, index_dir.str()));

        for (int i = 0; i < CRASH_FILES; ++i)
            write_trace(env.dir(), i, durations, /*salt=*/37);
        ::setenv(CRASH_DIR_ENV, env.dir().c_str(), 1);
        const auto child = fresh_process::run("a build killed after runs");
        ::unsetenv(CRASH_DIR_ENV);
        REQUIRE(child.ok());

        const dstd::Path fresh = env.dir() / "fresh";
        build_seconds(files, fresh.str());
        std::size_t kept = 0;
        for (int i = 0; i < CRASH_FILES; ++i) {
            const auto rows = agg_rows(files[i], index_dir.str());
            const auto after = agg_rows(files[i], fresh.str());
            CHECK((rows == before[i] || rows == after));
            if (rows == before[i]) ++kept;
        }
        MESSAGE("files with their old rows after the kill: " << kept);
        CHECK(kept > 0);

        build_seconds(files, index_dir.str());
        for (const auto& f : files)
            check_rows(agg_rows(f, index_dir.str()), agg_rows(f, fresh.str()));
    }

    // Run by the case above in a new process. The fold ends the process with
    // exit code 0 once it has staged CRASH_RUNS runs, so no write commits after
    // that; a build that ends first exits with 1.
    TEST_CASE("a build killed after runs" * doctest::skip()) {
        fresh_process::announce();
        const auto env_dir = common::Env::get<dstd::StringView>(CRASH_DIR_ENV);
        REQUIRE(env_dir.has_value());
        const dstd::String dir(*env_dir);
        const auto files = crash_files(dir);
        schemas::dft::agg::g_agg_run_bytes.store(1);
        schemas::dft::agg::g_agg_exit_after_runs.store(CRASH_RUNS);
        build_seconds(files, (dstd::PathView(dir) / "idx").str());
        std::_Exit(1);
    }

    TEST_CASE("an aggregation fold with no file aborts when written") {
        auto result = fresh_process::run(
            "an aggregation fold with no file ends the process");
        CHECK(result.aborted_with("writes the data of one file"));
    }

    TEST_CASE("an aggregation fold with no file ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("unused.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write(build);
    }
}
