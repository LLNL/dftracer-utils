// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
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
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/build/parse_gate.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/agg_rows_helpers.h>
#include <trace/index/build_batch_helpers.h>
#include <trace/index/trace_index_helpers.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

using agg_rows_helpers::agg_rows;
using agg_rows_helpers::agg_rows_at;
using agg_rows_helpers::check_spilled_rows;
using agg_rows_helpers::file_of;
using agg_rows_helpers::FileTexts;
using agg_rows_helpers::open_index;
using agg_rows_helpers::Rows;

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
            const Key key{dstd::String(text(cat)), dstd::String(text(name))};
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

constexpr std::uint64_t SPILL_BUDGET = std::uint64_t{256} << 20;

IndexerOptions budget_options(dstd::PathView index_dir) {
    IndexerOptions o = options(index_dir);
    o.memory_budget = SPILL_BUDGET;
    return o;
}

void build_with_budget(dstd::Vector<dstd::Path> files,
                       dstd::PathView index_dir) {
    auto ix = dftu_utils_test::ok(Indexer::open(
        dftu_utils_test::dstd_paths(files), budget_options(index_dir)));
    dftu_utils_test::ok(ix.build());
}

// Sets the slot limit of every aggregation fold for one scope.
struct SlotLimit {
    explicit SlotLimit(std::uint64_t slots)
        : old(schemas::dft::agg::g_agg_slot_limit.exchange(slots)) {}
    ~SlotLimit() { schemas::dft::agg::g_agg_slot_limit.store(old); }
    std::uint64_t old;
};

// A pool the state made in its scope lives in, measured by a file's charge
// of `cap`, as a file's build has. Make the fold after it.
struct Metered {
    explicit Metered(std::uint64_t cap, dstd::SharedPtr<FileCharge> parent = {})
        : pool(memory::detail::current_pool().child("test agg",
                                                    memory::PoolKind::Results)),
          charge(dstd::make_shared<FileCharge>(cap, std::move(parent))),
          scope(*pool) {
        charge->measure(pool.get());
    }
    ~Metered() { charge->measure(nullptr); }
    Metered(const Metered&) = delete;
    Metered& operator=(const Metered&) = delete;
    memory::PoolHandle pool;
    dstd::SharedPtr<FileCharge> charge;
    memory::detail::Scope scope;
};

// Opens room for another unit of the file, so the file is past its mark and
// `left` bytes stay for its own units.
FileCharge::Allowance press_file(FileCharge& charge, std::uint64_t left) {
    charge.set_headroom(left + left / 2);
    auto other = charge.open(charge.cap() - left);
    REQUIRE(other);
    REQUIRE(charge.due());
    return std::move(*other);
}

constexpr std::uint64_t FOLD_CHUNKS = 6;
constexpr std::uint64_t FOLD_KEYS = 24;
constexpr std::uint64_t FOLD_REPEAT = 5;

// Folds FOLD_CHUNKS chunks of `keys` keys, each FOLD_REPEAT times, into one
// fold, or with `split` the second half into a second fold merged into the
// first. With `press`, another unit holds the file's room, so the file is
// past its mark. Writes, commits and returns the rows.
Rows fold_rows(dstd::PathView dir, dstd::StringView tag, std::uint64_t limit,
               bool split, std::uint64_t keys = FOLD_KEYS, bool press = false) {
    // The root a read opens, so the read finds what the build wrote.
    const dstd::Path index_path =
        trace::index::normalize_index_root(dstd::Path(dir) / tag);
    const dstd::String key = fileio::get_logical_path(dir / "fold.pfw.gz");
    auto target =
        dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
    auto build = dftu_utils_test::ok(
        target.build(key, trace::index::SourceStat{1, 1, 1}));
    dstd::StringIntern intern;
    auto table = schemas::dft::agg::AggregationFold::make_texts();
    auto config = schemas::dft::agg::standard_aggregation_config();
    config.time_interval_us = 50;
    config.compute_percentiles = true;
    auto charge = dstd::make_shared<FileCharge>(std::uint64_t{1} << 30);
    FileCharge::Allowance other;
    if (press) other = press_file(*charge, std::uint64_t{64} << 20);
    schemas::dft::agg::AggregationFold first(intern, config, table);
    schemas::dft::agg::AggregationFold second(intern, config, table);
    for (auto* fold : {&first, &second}) {
        fold->write_through(build);
        fold->charge_to(charge);
    }
    const SlotLimit slot_limit(limit);
    const std::uint32_t cat = intern.get_or_insert("POSIX");
    trace::views::detail::ScanUnit unit;
    dstd::Vector<trace::views::detail::FoldEvent> events;
    for (std::uint64_t c = 0; c < FOLD_CHUNKS; ++c) {
        events.clear();
        for (std::uint64_t r = 0; r < FOLD_REPEAT; ++r)
            for (std::uint64_t k = 0; k < keys; ++k) {
                auto& ev = events.emplace_back();
                ev.phase = trace::RecordPhase::Complete;
                ev.cat_id = cat;
                ev.name_id = intern.get_or_insert(dstd::fmt<"op{}">(k % 7));
                ev.fhash_id =
                    intern.get_or_insert(dstd::fmt<"{:016x}">(c * keys + k));
                ev.hhash_id = intern.get_or_insert(dstd::fmt<"h{}">(k % 3));
                ev.pid = 1 + k % 2;
                ev.tid = r % 3;
                ev.ts = c * 100'000 + r * 37 + k * 11;
                ev.dur = 3 + (k * 7 + r * 13) % 97;
                ev.has_dur = true;
            }
        unit.checkpoint_idx = c;
        auto& fold = split && c >= FOLD_CHUNKS / 2 ? second : first;
        // One event a batch, so the slot path checks each event edge.
        for (const auto& ev : events)
            dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(&ev, 1),
                unit}));
    }
    if (split) dftu_utils_test::ok(first.merge(second));
    dftu_utils_test::ok(first.write(build));
    // A file is listed by its members copy.
    build.finish(trace::index::store::IndexExtension::Members, 0);
    bool committed = false;
    dftu_utils_test::run_coro(
        [&](coro::Scope&) -> coro::CoroTask<void> {
            committed = (co_await build.commit()).has_value();
        },
        "fold rows");
    REQUIRE(committed);
    return agg_rows_at(index_path, dstd::Path(dir) / "fold.pfw.gz");
}

// Time bins that make a row far larger than a run buffer, and the least a bin
// takes in it.
constexpr std::uint64_t BINS = 100'000;
constexpr std::uint64_t MIN_BIN_BYTES = 5;

// A fold that writes through to a build of its own and holds rows of many
// time bins, with its state measured against `cap`.
struct BinFold {
    BinFold(dstd::PathView root, std::uint64_t cap)
        : path(trace::index::normalize_index_root(root)),
          target(dftu_utils_test::ok(trace::index::Index::open(path.str()))),
          build(dftu_utils_test::ok(
              target.build(fileio::get_logical_path("bins.pfw.gz"),
                           trace::index::SourceStat{1, 1, 1}))),
          metered(cap),
          fold(intern, config()) {
        fold.write_through(build);
        fold.charge_to(metered.charge);
    }

    static schemas::dft::agg::AggregationConfig config() {
        auto c = schemas::dft::agg::standard_aggregation_config();
        c.time_interval_us = 50;
        return c;
    }

    // `bins` events, each in a time bin of its own, from bin `first` on. `key`
    // names the event and its file.
    dstd::Vector<trace::views::detail::FoldEvent> events_of(
        std::uint64_t key, std::uint64_t first, std::uint64_t bins) {
        dstd::Vector<trace::views::detail::FoldEvent> events(bins);
        for (std::uint64_t i = 0; i < bins; ++i) {
            auto& ev = events[i];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = intern.get_or_insert("POSIX");
            ev.name_id = intern.get_or_insert(dstd::fmt<"op{}">(key));
            ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(key + 1));
            ev.pid = 1;
            ev.tid = 1;
            ev.ts = (first + i) * 50;
            ev.dur = 5;
            ev.has_dur = true;
        }
        return events;
    }

    // `events` as a batch of chunk `chunk`, valid until the next call.
    trace::views::detail::FoldBatch batch_of(
        std::uint64_t chunk,
        dstd::Span<const trace::views::detail::FoldEvent> events) {
        unit.checkpoint_idx = chunk;
        return {events, unit};
    }

    // Steps the events of events_of() as a batch of chunk `chunk`.
    dstd::Result<void> feed(std::uint64_t chunk, std::uint64_t key,
                            std::uint64_t first, std::uint64_t bins) {
        const auto events = events_of(key, first, bins);
        return fold.step(batch_of(chunk, events));
    }

    bool spill_open() { return dftu_utils_test::run_here(fold.spill_open()); }

    // Ends the build and reads the rows the index then holds.
    Rows rows() {
        dftu_utils_test::ok(fold.write(build));
        build.finish(trace::index::store::IndexExtension::Members, 0);
        dftu_utils_test::ok(dftu_utils_test::run_here(build.commit()));
        return agg_rows_at(path, "bins.pfw.gz");
    }

    dstd::Path path;
    trace::index::Index target;
    trace::index::FileBuild build;
    dstd::StringIntern intern;
    trace::views::detail::ScanUnit unit;
    Metered metered;
    schemas::dft::agg::AggregationFold fold;
};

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
                        : dstd::String(hash_of(file_id));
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
        dftu_utils_test::ok(fold.write(build));
    }

    TEST_CASE("an aggregation fold holds the slots of one chunk") {
        constexpr std::uint64_t CHUNKS = 40;
        constexpr std::uint64_t KEYS = 64;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("slots.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        const Metered metered(std::uint64_t{1} << 30);
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        fold.charge_to(metered.charge);

        const std::uint32_t cat = intern.get_or_insert("POSIX");
        trace::views::detail::ScanUnit unit;
        dstd::Vector<trace::views::detail::FoldEvent> events(KEYS);
        std::size_t most = 0;
        for (std::uint64_t c = 0; c < CHUNKS; ++c) {
            // Each chunk has its own names and file hashes, so a slot that
            // outlives its chunk adds to the count.
            for (std::uint64_t k = 0; k < KEYS; ++k) {
                auto& ev = events[k];
                ev.phase = trace::RecordPhase::Complete;
                ev.cat_id = cat;
                ev.name_id =
                    intern.get_or_insert(dstd::fmt<"op{}_{}">(c, k % 8));
                ev.fhash_id =
                    intern.get_or_insert(dstd::fmt<"{:016x}">(c * KEYS + k));
                ev.pid = 1;
                ev.tid = k;
                ev.ts = (c * KEYS + k) * 10;
                ev.dur = 5;
                ev.has_dur = true;
            }
            unit.checkpoint_idx = c;
            dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(
                    events.data(), events.size()),
                unit}));
            most = std::max(most, fold.open_slots());
        }
        INFO("most open slots: ", most);
        CHECK(most > 0);
        CHECK(most <= 8 + KEYS);
        // The slots live in the file's pool, so the meter reads them.
        CHECK(metered.charge->exact() > 0);
        // The closed chunks' slots fit the reuse bound, so the open chunk
        // reuses them.
        CHECK(fold.kept_slots() > 0);
        CHECK(fold.kept_slots() <= 8 + KEYS);
        dftu_utils_test::ok(fold.write(build));
        // The write frees every slot, so the tier write after it has the
        // bytes.
        CHECK(fold.open_slots() == 0);
        CHECK(fold.kept_slots() == 0);
    }

    TEST_CASE(
        "an aggregation fold frees its kept slots when the file is past "
        "its mark") {
        constexpr std::uint64_t KEYS = 64;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("pressed.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        const Metered metered(std::uint64_t{64} << 20);
        const auto other = press_file(*metered.charge, std::uint64_t{4} << 20);
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        fold.charge_to(metered.charge);

        const std::uint32_t cat = intern.get_or_insert("POSIX");
        dstd::Vector<trace::views::detail::FoldEvent> events(KEYS);
        for (std::uint64_t k = 0; k < KEYS; ++k) {
            auto& ev = events[k];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = cat;
            ev.name_id = intern.get_or_insert(dstd::fmt<"op{}">(k));
            ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k));
            ev.pid = 1;
            ev.ts = k * 10;
            ev.dur = 5;
            ev.has_dur = true;
        }
        trace::views::detail::ScanUnit unit;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(),
                                                              events.size()),
            unit}));
        CHECK(metered.charge->due());
        unit.checkpoint_idx = 1;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(), 1),
            unit}));
        CHECK(fold.kept_slots() == fold.open_slots());
        dftu_utils_test::ok(fold.write(build));
        CHECK(fold.open_slots() == 0);
        CHECK(fold.kept_slots() == 0);
    }

    TEST_CASE("an aggregation fold frees the slots past its reuse bound") {
        // Even emptied, one slot per file is past the bound.
        const std::uint64_t FILES =
            common::constants::file_admission::AGG_SLOT_REUSE_BYTES /
                schemas::dft::agg::AggregationFold::slot_bytes() +
            1000;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("freed.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        // Far past what the slots charge, so only the bound frees them.
        auto charge = dstd::make_shared<FileCharge>(std::uint64_t{1} << 36);
        fold.charge_to(charge);

        const std::uint32_t cat = intern.get_or_insert("POSIX");
        const std::uint32_t name = intern.get_or_insert("open");
        dstd::Vector<trace::views::detail::FoldEvent> events(FILES);
        for (std::uint64_t k = 0; k < FILES; ++k) {
            auto& ev = events[k];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = cat;
            ev.name_id = name;
            ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k));
            ev.pid = 1;
            ev.ts = k * 10;
            ev.dur = 5;
            ev.has_dur = true;
        }
        trace::views::detail::ScanUnit unit;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(),
                                                              events.size()),
            unit}));
        CHECK(fold.open_slots() > FILES);
        // The next chunk closes this one, whose slots go past the bound.
        unit.checkpoint_idx = 1;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(), 1),
            unit}));
        CHECK(fold.kept_slots() == fold.open_slots());
        CHECK(fold.open_slots() < FILES);
        dftu_utils_test::ok(fold.write(build));
        CHECK(fold.open_slots() == 0);
        CHECK(fold.kept_slots() == 0);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // Past its mark a fold spills its open slots inside the chunk, at a
    // check each few new slots, so a chunk of many slots holds a bounded
    // part of them.
    TEST_CASE("an aggregation fold past its mark spills inside a chunk") {
        const std::uint64_t FILES =
            4 * common::constants::file_admission::MIN_AGG_SPILL_BYTES /
            schemas::dft::agg::AggregationFold::slot_bytes();
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("inside.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        const Metered metered(std::uint64_t{64} << 20);
        const auto other = press_file(*metered.charge, std::uint64_t{8} << 20);
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        fold.charge_to(metered.charge);
        const std::uint32_t cat = intern.get_or_insert("POSIX");
        const std::uint32_t name = intern.get_or_insert("open");
        dstd::Vector<trace::views::detail::FoldEvent> events(FILES);
        for (std::uint64_t k = 0; k < FILES; ++k) {
            auto& ev = events[k];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = cat;
            ev.name_id = name;
            ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k));
            ev.pid = 1;
            ev.ts = k * 10;
            ev.dur = 5;
            ev.has_dur = true;
        }
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        trace::views::detail::ScanUnit unit;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(),
                                                              events.size()),
            unit}));
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() > runs);
        CHECK(fold.open_slots() < FILES);
        dftu_utils_test::ok(fold.write(build));
    }
#endif

    // The meter reads a slot's growth from the file's pool: no holder counts
    // it per event, and the fast read is off by at most its slack.
    TEST_CASE("the meter reads an aggregation fold's growth from its pool") {
        constexpr std::uint64_t EVENTS = 20000;
        constexpr std::uint64_t PIDS = 400;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("grows.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        const Metered metered(std::uint64_t{1} << 30);
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        fold.charge_to(metered.charge);
        const std::uint32_t cat = intern.get_or_insert("POSIX");
        const std::uint32_t name = intern.get_or_insert("read");
        const std::uint32_t file = intern.get_or_insert("00000000000000aa");
        // Many pids, threads, sizes and durations, over many time bins: every
        // container of the slot grows, the id sets and the stores turn into
        // sketches.
        dstd::Vector<trace::views::detail::FoldEvent> events(EVENTS);
        for (std::uint64_t k = 0; k < EVENTS; ++k) {
            auto& ev = events[k];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = cat;
            ev.name_id = name;
            ev.fhash_id = file;
            ev.pid = k % PIDS;
            ev.tid = k % (2 * PIDS);
            ev.ts = k * 50000;
            ev.dur = 1 + (k * 7919) % 100000;
            ev.has_dur = true;
        }
        const std::uint64_t before = metered.charge->exact();
        trace::views::detail::ScanUnit unit;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(events.data(),
                                                              events.size()),
            unit}));
        const std::uint64_t fast = metered.charge->fast();
        const std::uint64_t exact = metered.charge->exact();
        INFO("before ", before, " fast ", fast, " exact ", exact);
        CHECK(exact > before);
        CHECK(exact <= fast + metered.charge->slack());
        dftu_utils_test::ok(fold.write(build));
    }

    // The meter reads the bytes the slots hold, so slots a merge moves from
    // one fold into another count once.
    TEST_CASE("a merge of two folds counts the slots it moves once") {
        constexpr std::uint64_t EVENTS = 20000;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("merged.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        const Metered metered(std::uint64_t{1} << 30);
        auto table = schemas::dft::agg::AggregationFold::make_texts();
        const auto config = schemas::dft::agg::standard_aggregation_config();
        schemas::dft::agg::AggregationFold first(intern, config, table);
        const std::uint32_t cat = intern.get_or_insert("POSIX");
        const std::uint32_t name = intern.get_or_insert("read");
        dstd::Vector<trace::views::detail::FoldEvent> events(EVENTS);
        for (std::uint64_t k = 0; k < EVENTS; ++k) {
            auto& ev = events[k];
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = cat;
            ev.name_id = name;
            ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k % 500));
            ev.pid = k % 50;
            ev.ts = k * 50;
            ev.dur = 1 + (k * 7919) % 1000;
            ev.has_dur = true;
        }
        const dstd::Span<const trace::views::detail::FoldEvent> all(
            events.data(), events.size());
        trace::views::detail::ScanUnit unit;
        // The driver merges slices of the fold that writes the file.
        first.write_through(build);
        // The texts stay in the table the slices share, so they are no part
        // of the rows measured below.
        dftu_utils_test::ok(
            first.slice()->step(trace::views::detail::FoldBatch{all, unit}));
        const std::uint64_t base = metered.charge->exact();
        dftu_utils_test::ok(first.step(
            trace::views::detail::FoldBatch{all.subspan(0, EVENTS / 2), unit}));
        std::uint64_t both = 0;
        {
            auto second = first.slice();
            dftu_utils_test::ok(second->step(trace::views::detail::FoldBatch{
                all.subspan(EVENTS / 2), unit}));
            both = metered.charge->exact();
            dftu_utils_test::ok(first.merge(*second));
        }
        const std::uint64_t merged = metered.charge->exact();
        INFO("both ", both, " merged ", merged);
        // An exact read needs no slack: a slot held twice doubles the bytes.
        CHECK(merged <= both + both / 32);
        // The merged rows weigh what each half's rows weigh alone.
        first.close();
        const std::uint64_t rows = metered.charge->exact() - base;
        std::uint64_t alone = 0;
        for (const std::uint64_t at : {std::uint64_t{0}, EVENTS / 2}) {
            const std::uint64_t before = metered.charge->exact();
            auto half = first.slice();
            dftu_utils_test::ok(half->step(trace::views::detail::FoldBatch{
                all.subspan(at, EVENTS / 2), unit}));
            static_cast<schemas::dft::agg::AggregationFold&>(*half).close();
            alone += metered.charge->exact() - before;
        }
        INFO("rows ", rows, " alone ", alone);
        REQUIRE(alone > 0);
        CHECK(rows <= alone + alone / 32);
        first.charge_to(metered.charge);
        dftu_utils_test::ok(first.write(build));
    }

    // Emptied slots are kept for the next chunk only while the file is
    // under its mark: past it they go, so the meter sees the bytes freed.
    TEST_CASE("an aggregation fold keeps emptied slots only under its mark") {
        constexpr std::uint64_t FILES = 2000;
        auto kept_after_close = [&](bool pressed) {
            dftu_utils_test::TestEnvironment env(10);
            const dstd::Path index_path = env.dir() / "idx";
            auto target = dftu_utils_test::ok(
                trace::index::Index::open(index_path.str()));
            auto build = dftu_utils_test::ok(
                target.build("kept.pfw.gz", trace::index::SourceStat{1, 1, 1}));
            dstd::StringIntern intern;
            const Metered metered(std::uint64_t{64} << 20);
            FileCharge::Allowance other;
            if (pressed)
                other = press_file(*metered.charge, std::uint64_t{8} << 20);
            schemas::dft::agg::AggregationFold fold(
                intern, schemas::dft::agg::standard_aggregation_config());
            fold.write_through(build);
            fold.charge_to(metered.charge);
            const std::uint32_t cat = intern.get_or_insert("POSIX");
            const std::uint32_t name = intern.get_or_insert("open");
            dstd::Vector<trace::views::detail::FoldEvent> events(FILES);
            for (std::uint64_t k = 0; k < FILES; ++k) {
                auto& ev = events[k];
                ev.phase = trace::RecordPhase::Complete;
                ev.cat_id = cat;
                ev.name_id = name;
                ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k));
                ev.pid = 1;
                ev.ts = k * 10;
                ev.dur = 5;
                ev.has_dur = true;
            }
            trace::views::detail::ScanUnit unit;
            dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(
                    events.data(), events.size()),
                unit}));
            unit.checkpoint_idx = 1;
            dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(events.data(),
                                                                  1),
                unit}));
            const std::size_t kept = fold.kept_slots() - fold.open_slots();
            dftu_utils_test::ok(fold.write(build));
            return kept;
        };
        const std::uint64_t slots =
            FILES * schemas::dft::agg::AggregationFold::slot_bytes();
        REQUIRE(slots <
                common::constants::file_admission::AGG_SLOT_REUSE_BYTES);
        CHECK(kept_after_close(false) > 0);
        CHECK(kept_after_close(true) == 0);
    }

    TEST_CASE("an aggregation fold charges its id caches") {
        constexpr std::uint32_t FIRST_ID = 100000;
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("caches.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        // Build ids past FIRST_ID make the caches large and the table small.
        for (std::uint32_t i = 0; i < FIRST_ID; ++i)
            intern.get_or_insert(dstd::fmt<"pad{}">(i));
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config());
        fold.write_through(build);
        auto charge = dstd::make_shared<FileCharge>(std::uint64_t{1} << 30);
        fold.charge_to(charge);

        trace::views::detail::FoldEvent ev;
        ev.phase = trace::RecordPhase::Complete;
        ev.cat_id = intern.get_or_insert("POSIX");
        ev.name_id = intern.get_or_insert("open");
        ev.fhash_id = intern.get_or_insert("00000000deadbeef");
        ev.pid = 1;
        ev.ts = 10;
        ev.dur = 5;
        ev.has_dur = true;
        trace::views::detail::ScanUnit unit;
        dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
            dstd::Span<const trace::views::detail::FoldEvent>(&ev, 1), unit}));
        dftu_utils_test::ok(fold.write(build));
        INFO("table charged: ", fold.table_charged());
        CHECK(fold.table_charged() >= 3 * FIRST_ID * sizeof(std::uint32_t));
    }

    // The table of a file's ids lives in the file's pool, so it counts in the
    // file, once however many folds share it.
    TEST_CASE("a file measures the table its folds share once") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path index_path = env.dir() / "idx";
        auto target =
            dftu_utils_test::ok(trace::index::Index::open(index_path.str()));
        auto build = dftu_utils_test::ok(
            target.build("table.pfw.gz", trace::index::SourceStat{1, 1, 1}));
        dstd::StringIntern intern;
        auto whole = dstd::make_shared<FileCharge>(
            std::uint64_t{1} << 30, nullptr, FileCharge::Level::Build);
        const Metered metered(std::uint64_t{1} << 30, whole);
        auto shared = schemas::dft::agg::AggregationFold::make_texts();
        const std::uint64_t before = metered.charge->exact();
        schemas::dft::agg::AggregationFold fold(
            intern, schemas::dft::agg::standard_aggregation_config(), shared);
        schemas::dft::agg::AggregationFold other(
            intern, schemas::dft::agg::standard_aggregation_config(), shared);
        fold.write_through(build);
        fold.charge_to(metered.charge);

        trace::views::detail::FoldEvent ev;
        ev.phase = trace::RecordPhase::Complete;
        ev.cat_id = intern.get_or_insert("POSIX");
        ev.fhash_id = intern.get_or_insert("00000000deadbeef");
        ev.pid = 1;
        ev.ts = 10;
        ev.dur = 5;
        ev.has_dur = true;
        trace::views::detail::ScanUnit unit;
        for (int i = 0; i < 2000; ++i) {
            ev.name_id = intern.get_or_insert(dstd::fmt<"op{}">(i));
            dftu_utils_test::ok(fold.step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(&ev, 1),
                unit}));
        }
        const std::uint64_t file = metered.charge->exact();
        INFO("file ", file, " before ", before, " interned ",
             shared->allocated_bytes());
        CHECK(before > 0);
        CHECK(file >= shared->allocated_bytes());
        CHECK(whole->exact() == file);
        other.charge_to(metered.charge);
        CHECK(metered.charge->exact() == file);
        CHECK(whole->exact() == file);
        dftu_utils_test::ok(fold.write(build));
    }

    TEST_CASE("idle parsers past the mark spill no slot") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), 0, durations)};
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        {
            dstd::Vector<dstd::UniquePtr<trace::index::build::ParserLease>>
                leases;
            for (int i = 0; i < 160; ++i) {
                leases.push_back(
                    dstd::make_unique<trace::index::build::ParserLease>());
                (**leases.back()).reserve(trace::PARSE_BATCH_BYTES);
            }
        }
        REQUIRE(trace::index::build::idle_parser_bytes() != 0);
        build_with_budget(files, (env.dir() / "idx").str());
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() == runs);
    }

    TEST_CASE(
        "a build whose slots go to disk writes the rows of one that "
        "holds them") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        dstd::Map<Key, dstd::Vector<double>> durations;
        for (int i = 0; i < 3; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        const dstd::Path held = env.dir() / "held";
        const dstd::Path spilled = env.dir() / "spilled";
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        build_with_budget(files, held.str());
        REQUIRE(schemas::dft::agg::g_agg_slot_runs.load() == runs);
        const auto merged = schemas::dft::agg::g_agg_merged_keys.load();
        {
            const SlotLimit every_slot(1);
            build_with_budget(files, spilled.str());
        }
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() > runs);
        CHECK(schemas::dft::agg::g_agg_merged_keys.load() > merged);
        for (const auto& f : files) {
            const auto rows = agg_rows(f, held.str());
            CHECK_FALSE(rows.empty());
            check_spilled_rows(agg_rows(f, spilled.str()), rows);
        }
    }

    TEST_CASE("a fold written at once puts the chunks it holds as runs") {
        dftu_utils_test::TestEnvironment env(10);
        const Rows held = fold_rows(env.dir(), "held", 0, false);
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        const auto merged = schemas::dft::agg::g_agg_merged_keys.load();
        const Rows spilled = fold_rows(env.dir(), "spilled", 1, false);
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() > runs);
        CHECK(schemas::dft::agg::g_agg_merged_keys.load() > merged);
        CHECK_FALSE(held.empty());
        check_spilled_rows(spilled, held);
    }

    // Fills chunk 0 with `keys` rows of one bin.
    static void feed_keys(BinFold & f, std::uint64_t keys) {
        for (std::uint64_t key = 0; key < keys; ++key)
            dftu_utils_test::ok(f.feed(0, key, key, 1));
    }

    // The rows of an ended chunk fit one by one next to what the file holds,
    // and the run of all of them that is due does not.
    TEST_CASE("a chunk too large for a run closes its rows at the next one") {
        constexpr std::uint64_t KEYS = 4000;
        constexpr std::uint64_t LEFT = std::uint64_t{128} << 10;
        // A batch that adds no row ends the chunk before it too.
        bool counts = true;
        bool empty = false;
        SUBCASE("a counted event") {}
        SUBCASE("metadata only") { counts = false; }
        SUBCASE("no event") {
            counts = false;
            empty = true;
        }
        dftu_utils_test::TestEnvironment env(10);
        BinFold roomy(env.dir() / "roomy", std::uint64_t{1} << 30);
        feed_keys(roomy, KEYS);
        if (counts) dftu_utils_test::ok(roomy.feed(1, 0, 0, 1));

        BinFold f(env.dir() / "tight", std::uint64_t{1} << 30);
        // As in a build, the store's buffers are not the file's.
        trace::index::stage_in(f.build,
                               &memory::detail::Manager::get().general());
        feed_keys(f, KEYS);
        FileCharge& charge = *f.metered.charge;
        const auto other = charge.open(charge.cap() - charge.exact() - LEFT);
        REQUIRE(other);
        charge.set_headroom(2 * LEFT);
        // The run is due inside the chunk, and finds no room.
        REQUIRE(charge.due());
        {
            const auto same = f.events_of(0, 0, 1);
            const auto batch = f.batch_of(0, same);
            std::size_t at = 0;
            REQUIRE_FALSE(f.fold.step_from(batch, at));
            REQUIRE(at == 0);
            REQUIRE(f.fold.stopped_bytes() >
                    common::constants::file_admission::AGG_RUN_IO_BYTES);
        }
        auto next = f.events_of(0, 0, 1);
        if (!counts) next[0].phase = trace::RecordPhase::Metadata;
        if (empty) next.clear();
        const auto batch = f.batch_of(1, next);
        std::size_t at = 0;
        std::size_t stops = 0;
        while (!f.fold.step_from(batch, at)) {
            REQUIRE(at == 0);
            ++stops;
            dftu_utils_test::ok(
                dftu_utils_test::run_here(f.fold.run_stopped()));
        }
        CHECK(at == next.size());
        // No unit of many rows found room, so each row was a unit.
        CHECK(stops >= KEYS);
        CHECK(f.fold.open_slots() == (counts ? 2 : 0));
        const auto expect = roomy.rows();
        CHECK_FALSE(expect.empty());
        check_rows(f.rows(), expect);
    }

    // A smaller unit answers a lack of room. A release that met another error
    // ends the step with it, even where one row has room.
    TEST_CASE("a unit whose release fails is not asked again for less") {
        struct Broken final : Relief {
            coro::CoroTask<dstd::Result<void>> release_for(std::uint64_t,
                                                           Claim*) override {
                ++calls;
                co_return common::make_error<"a release met a bad disk">(
                    common::ErrorCode::Io);
            }
            int calls = 0;
        } broken;
        constexpr std::uint64_t LEFT = std::uint64_t{128} << 10;
        dftu_utils_test::TestEnvironment env(10);
        BinFold f(env.dir() / "broken", std::uint64_t{1} << 30);
        feed_keys(f, 400);
        FileCharge& charge = *f.metered.charge;
        const auto other = charge.open(charge.cap() - charge.exact() - LEFT);
        REQUIRE(other);
        charge.relieve_with(&broken);
        const auto next = f.events_of(0, 0, 1);
        const auto batch = f.batch_of(1, next);
        std::size_t at = 0;
        REQUIRE_FALSE(f.fold.step_from(batch, at));
        dftu_utils_test::expect_error(
            dftu_utils_test::run_here(f.fold.run_stopped()),
            common::ErrorCode::Io);
        CHECK(broken.calls == 1);

        std::uint64_t most = 4 * LEFT;
        const auto room = dftu_utils_test::run_here(trace::index::step_room(
            &charge, most, [](std::uint64_t bytes) { return bytes; }, "a step",
            nullptr));
        dftu_utils_test::expect_error(room, common::ErrorCode::Io);
        CHECK(broken.calls == 2);
        CHECK(most == 4 * LEFT);
        charge.relieve_with(nullptr);
        dftu_utils_test::expect_error(f.fold.write(f.build),
                                      common::ErrorCode::Io);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a run read that fails after a row is put fails the write") {
        dftu_utils_test::TestEnvironment env(10);
        // Writes a fold of FOLD_CHUNKS run sets whose nth run read fails, or
        // reads one bit wrong.
        auto write = [&](dstd::StringView name, std::uint64_t fail_at,
                         std::uint64_t flip_at = 0) -> dstd::Result<void> {
            const dstd::Path index_path =
                trace::index::normalize_index_root(env.dir() / name);
            const dstd::String key =
                fileio::get_logical_path(env.dir() / "fold.pfw.gz");
            auto target = dftu_utils_test::ok(
                trace::index::Index::open(index_path.str()));
            auto build = dftu_utils_test::ok(
                target.build(key, trace::index::SourceStat{1, 1, 1}));
            dstd::StringIntern intern;
            auto table = schemas::dft::agg::AggregationFold::make_texts();
            auto config = schemas::dft::agg::standard_aggregation_config();
            config.time_interval_us = 50;
            auto charge = dstd::make_shared<FileCharge>(std::uint64_t{1} << 30);
            schemas::dft::agg::AggregationFold fold(intern, config, table);
            fold.write_through(build);
            fold.charge_to(charge);
            const SlotLimit slot_limit(1);
            trace::views::detail::FoldEvent ev;
            ev.phase = trace::RecordPhase::Complete;
            ev.cat_id = intern.get_or_insert("POSIX");
            ev.name_id = intern.get_or_insert("read");
            ev.pid = 1;
            ev.dur = 5;
            ev.has_dur = true;
            trace::views::detail::ScanUnit unit;
            for (std::uint64_t c = 0; c < FOLD_CHUNKS; ++c) {
                unit.checkpoint_idx = c;
                for (std::uint64_t k = 0; k < FOLD_KEYS; ++k) {
                    ev.fhash_id = intern.get_or_insert(dstd::fmt<"{:016x}">(k));
                    ev.ts = c * 100'000 + k * 11;
                    dftu_utils_test::ok(
                        fold.step(trace::views::detail::FoldBatch{
                            dstd::Span<const trace::views::detail::FoldEvent>(
                                &ev, 1),
                            unit}));
                }
            }
            REQUIRE(schemas::dft::agg::g_agg_slot_runs.load() > 0);
            schemas::dft::agg::g_agg_fail_run_read.store(fail_at);
            schemas::dft::agg::g_agg_flip_run_read.store(flip_at);
            auto written = fold.write(build);
            schemas::dft::agg::g_agg_fail_run_read.store(0);
            schemas::dft::agg::g_agg_flip_run_read.store(0);
            return written;
        };
        const std::uint64_t before = schemas::dft::agg::g_agg_run_reads.load();
        dftu_utils_test::ok(write("whole", 0));
        const std::uint64_t reads =
            schemas::dft::agg::g_agg_run_reads.load() - before;
        // The last read is of the last run set: the sets before it put
        // their rows.
        REQUIRE(reads > 2);
        const auto written = write("failed", reads);
        REQUIRE_FALSE(written);
        CHECK(dstd::StringView(written.error().message())
                  .find("agg run: a read failed") != dstd::StringView::npos);
        // Most rows are the only one of their key, so no merge decodes them:
        // each read checks what it read.
        for (std::uint64_t at = 1; at <= reads; ++at) {
            CAPTURE(at);
            dftu_utils_test::expect_error(
                write(dstd::fmt<"flipped{}">(at), 0, at),
                common::ErrorCode::Parse);
        }
    }

    // Every unit of the build is refused and waits for the build's one token,
    // so a frame that awaits a unit with its own room open never ends.
    TEST_CASE("a build whose units all wait for the token ends") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        dstd::Map<Key, dstd::Vector<double>> durations;
        for (int i = 0; i < 3; ++i)
            files.emplace_back(write_trace(env.dir(), i, durations));
        const dstd::Path held = env.dir() / "held";
        build_with_budget(files, held.str());
        for (const std::size_t parallelism : {1, 4}) {
            CAPTURE(parallelism);
            const dstd::Path alone =
                env.dir() / dstd::fmt<"alone{}">(parallelism);
            const auto passed = passed_items();
            {
                const SlotLimit few_slots(4);
                const auto stops = schemas::dft::agg::g_agg_stops.load();
                auto o = budget_options(alone);
                o.parallelism = parallelism;
                auto ix = dftu_utils_test::ok(
                    Indexer::open(dftu_utils_test::dstd_paths(files), o));
                audit::g_refuse_open.store(true);
                const auto built = ix.build();
                audit::g_refuse_open.store(false);
                dftu_utils_test::ok(built);
                CHECK(schemas::dft::agg::g_agg_stops.load() > stops);
            }
            CHECK(passed_items() > passed);
            for (const auto& f : files) {
                const auto rows = agg_rows(f, held.str());
                CHECK_FALSE(rows.empty());
                check_spilled_rows(agg_rows(f, alone.str()), rows);
            }
        }
    }

    // One merge holds a window per run, and a window holds the largest record
    // of its run. A key in every run also holds the partial they merge into.
    TEST_CASE("a run merge opens the windows and the rows it holds") {
        constexpr std::uint64_t RUNS = 4;
        dftu_utils_test::TestEnvironment env(10);
        for (const bool shared : {false, true}) {
            CAPTURE(shared);
            BinFold f(env.dir() / (shared ? "shared" : "own"),
                      std::uint64_t{1} << 30);
            for (std::uint64_t r = 0; r < RUNS; ++r) {
                dftu_utils_test::ok(f.feed(0, shared ? 0 : r, r * BINS, BINS));
                REQUIRE(f.spill_open());
            }
            audit::g_largest_unit.store(0);
            dftu_utils_test::ok(f.fold.write(f.build));
            const std::uint64_t held =
                shared ? RUNS * BINS * sizeof(schemas::dft::agg::TimeBin)
                       : RUNS * BINS * MIN_BIN_BYTES;
            CHECK(audit::g_largest_unit.load() >= held);
        }
    }

    // A spill and a close encode one row at a time, in a buffer that holds
    // the largest.
    TEST_CASE("a spill and a close open the largest row they encode") {
        dftu_utils_test::TestEnvironment env(10);
        for (const bool spill : {false, true}) {
            CAPTURE(spill);
            BinFold f(env.dir() / (spill ? "spill" : "close"),
                      std::uint64_t{1} << 30);
            dftu_utils_test::ok(f.feed(0, 0, 0, BINS));
            audit::g_largest_unit.store(0);
            if (spill)
                REQUIRE(f.spill_open());
            else
                dftu_utils_test::ok(f.feed(1, 0, 0, 1));
            // A closed row is a copy of the buffer.
            CHECK(audit::g_largest_unit.load() >=
                  (spill ? 1 : 2) * BINS * MIN_BIN_BYTES);
            dftu_utils_test::ok(f.fold.write(f.build));
        }
    }

    TEST_CASE("a row with no room for its encode is refused, not encoded") {
        dftu_utils_test::TestEnvironment env(10);
        BinFold f(env.dir() / "refused", std::uint64_t{128} << 20);
        dftu_utils_test::ok(f.feed(0, 0, 0, BINS));
        FileCharge& charge = *f.metered.charge;
        const auto other = charge.open(
            charge.cap() - charge.exact() -
            2 * common::constants::file_admission::AGG_RUN_IO_BYTES);
        REQUIRE(other);
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        CHECK_FALSE(f.spill_open());
        // The step that closes the chunk stops before its event.
        const auto next = f.events_of(0, 0, 1);
        const auto batch = f.batch_of(1, next);
        std::size_t at = 0;
        CHECK_FALSE(f.fold.step_from(batch, at));
        CHECK(at == 0);
        CHECK(f.fold.stopped_bytes() > BINS * MIN_BIN_BYTES);
        dftu_utils_test::expect_error(
            dftu_utils_test::run_here(f.fold.run_stopped()),
            common::ErrorCode::MemoryBudgetExceeded);
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() == runs);
        dftu_utils_test::expect_error(f.fold.write(f.build),
                                      common::ErrorCode::MemoryBudgetExceeded);
    }

    // The bins of one slot outgrow the room inside a batch. The step stops
    // before an event, which counts once when the step goes on from it.
    TEST_CASE("a step with no room stops before an event and goes on from it") {
        dftu_utils_test::TestEnvironment env(10);
        BinFold roomy(env.dir() / "roomy", std::uint64_t{1} << 30);
        dftu_utils_test::ok(roomy.feed(0, 0, 0, BINS));
        dftu_utils_test::ok(roomy.feed(1, 1, 0, BINS));

        BinFold tight(env.dir() / "tight", std::uint64_t{1} << 30);
        FileCharge& charge = *tight.metered.charge;
        std::uint64_t stops = 0;
        for (const std::uint64_t chunk : {0, 1}) {
            const auto events = tight.events_of(chunk, 0, BINS);
            const auto batch = tight.batch_of(chunk, events);
            auto other = charge.open(
                charge.cap() - charge.exact() -
                common::constants::file_admission::AGG_RUN_IO_BYTES);
            REQUIRE(other);
            for (std::size_t at = 0; !tight.fold.step_from(batch, at);) {
                ++stops;
                CHECK(at < BINS);
                CHECK(tight.fold.events_processed() == chunk * BINS + at);
                CHECK(tight.fold.stopped_bytes() > 0);
                // The caller released the other unit.
                other->end();
                dftu_utils_test::ok(
                    dftu_utils_test::run_here(tight.fold.run_stopped()));
            }
            CHECK(tight.fold.events_processed() == (chunk + 1) * BINS);
        }
        CHECK(stops >= 2);
        const auto expect = roomy.rows();
        CHECK_FALSE(expect.empty());
        check_spilled_rows(tight.rows(), expect);
    }

    // The file is under its mark, so relief that stops there refuses a line
    // that fits once the open slots are on disk.
    TEST_CASE("a long line that fits only after a spill is parsed") {
        using trace::index::build::IndexFoldDriver;
        using trace::index::build::ParseGate;
        constexpr std::uint64_t LINE = std::uint64_t{8} << 20;
        const std::uint64_t room = ParseGate::piece_bytes(LINE) +
                                   trace::index::build::dom_parser_bytes(LINE);
        dftu_utils_test::TestEnvironment env(10);
        // Made before the fold, whose pool the thread allocates in from then.
        dstd::String text =
            "{\"ph\":1,\"name\":\"big\",\"cat\":\"POSIX\",\"pid\":1,"
            "\"tid\":1,\"ts\":1,\"dur\":1,\"args\":{\"blob\":\"";
        text.append(LINE, 'x');
        text += "\"}}\n";
        BinFold f(env.dir() / "relief", std::uint64_t{1} << 30);
        dftu_utils_test::ok(f.feed(0, 0, 0, BINS));
        FileCharge& charge = *f.metered.charge;
        const std::uint64_t slots = charge.exact();
        const auto other = charge.open(charge.cap() - room - slots / 2);
        REQUIRE(other);
        std::array<trace::views::detail::Fold*, 1> folds{&f.fold};
        IndexFoldDriver driver(f.intern, folds, dstd::Path("bins.pfw.gz"),
                               f.path);
        driver.charge_to(f.metered.charge);
        REQUIRE(charge.under_mark());
        REQUIRE_FALSE(charge.fits(room));
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        const auto parsed = dftu_utils_test::run_here(
            [&]() -> coro::CoroTask<dstd::Result<void>> {
                auto fed = co_await driver.on_chunk(text, 0);
                if (!fed) co_return fed;
                co_return co_await driver.flush();
            }());
        dftu_utils_test::ok(parsed);
        driver.seal();
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() == runs + 1);
        dftu_utils_test::ok(f.fold.write(f.build));
    }

    // A run writes every slot. One started between the two halves of a chunk
    // close would write the rows of the first half twice.
    TEST_CASE("a chunk close that stopped half way starts no spill") {
        constexpr std::uint64_t KEYS = 3000;
        dftu_utils_test::TestEnvironment env(10);
        BinFold roomy(env.dir() / "roomy", std::uint64_t{1} << 30);
        feed_keys(roomy, KEYS);
        dftu_utils_test::ok(roomy.feed(1, 0, 0, 1));

        BinFold f(env.dir() / "half", std::uint64_t{1} << 30);
        feed_keys(f, KEYS);
        const std::size_t slots = f.fold.open_slots();
        const auto next = f.events_of(0, 0, 1);
        const auto batch = f.batch_of(1, next);
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        // The first unit of the close runs and the second one stops.
        schemas::dft::agg::g_agg_step_units.store(1);
        schemas::dft::agg::g_agg_stop_every.store(2);
        std::size_t at = 0;
        const bool stepped = f.fold.step_from(batch, at);
        schemas::dft::agg::g_agg_stop_every.store(0);
        REQUIRE_FALSE(stepped);
        REQUIRE(at == 0);
        REQUIRE(f.fold.holds_rows());
        REQUIRE(f.fold.open_slots() == slots);
        {
            // From here on the open slots are past the limit for a run.
            const SlotLimit few(4);
            dftu_utils_test::ok(
                dftu_utils_test::run_here(f.fold.run_stopped()));
            REQUIRE(f.fold.open_slots() == slots);
            CHECK_FALSE(f.spill_open());
            CHECK(f.fold.step_from(batch, at));
        }
        CHECK(at == 1);
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() == runs);
        const auto expect = roomy.rows();
        CHECK_FALSE(expect.empty());
        check_rows(f.rows(), expect);
    }

    // The counter columns close before the slots, which fit on disk and give
    // back what the encode of the columns lacks.
    TEST_CASE("a column block that fits only after a spill is encoded") {
        constexpr std::uint64_t COUNTERS = 60'000;
        // What the encode of a row and its copy open.
        constexpr std::uint64_t COLUMN_BYTES = 200 * COUNTERS;
        // Room for a run of the slots, and less than the columns need.
        constexpr std::uint64_t LEFT = std::uint64_t{9} << 20;
        dftu_utils_test::TestEnvironment env(10);
        auto fill = [&](BinFold& f) {
            dftu_utils_test::ok(f.feed(0, 0, 0, BINS));
            auto counters = f.events_of(0, 0, COUNTERS);
            for (auto& ev : counters) {
                ev.phase = trace::RecordPhase::Counter;
                ev.cat_id = f.intern.get_or_insert("sys");
                ev.ts = 0;
            }
            dftu_utils_test::ok(f.fold.step(f.batch_of(0, counters)));
        };
        BinFold roomy(env.dir() / "roomy", std::uint64_t{1} << 30);
        fill(roomy);
        dftu_utils_test::ok(roomy.feed(1, 0, 0, 1));

        BinFold f(env.dir() / "columns", std::uint64_t{1} << 30);
        fill(f);
        FileCharge& charge = *f.metered.charge;
        const auto next = f.events_of(0, 0, 1);
        const auto batch = f.batch_of(1, next);
        auto other = charge.open(charge.cap() - charge.exact() - LEFT);
        REQUIRE(other);
        trace::index::build::FoldRelief relief;
        relief.charge = &charge;
        relief.build = &f.build;
        relief.agg = &f.fold;
        charge.relieve_with(&relief);
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        std::size_t at = 0;
        REQUIRE_FALSE(f.fold.step_from(batch, at));
        static_assert(COLUMN_BYTES > LEFT);
        CHECK(f.fold.stopped_bytes() >= COLUMN_BYTES);
        CHECK(f.fold.stopped_bytes() < COLUMN_BYTES + 4096);
        dftu_utils_test::ok(dftu_utils_test::run_here(f.fold.run_stopped()));
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() == runs + 1);
        other->end();
        CHECK(f.fold.step_from(batch, at));
        charge.relieve_with(nullptr);
        const auto expect = roomy.rows();
        CHECK_FALSE(expect.empty());
        check_spilled_rows(f.rows(), expect);
    }

    // The closed rows of a chunk go one at a time once a unit of many finds
    // no room.
    TEST_CASE("the rows of a chunk that fit one by one are closed") {
        constexpr std::uint64_t KEYS = 400;
        constexpr std::uint64_t LEFT = std::uint64_t{128} << 10;
        dftu_utils_test::TestEnvironment env(10);
        BinFold roomy(env.dir() / "roomy", std::uint64_t{1} << 30);
        feed_keys(roomy, KEYS);
        dftu_utils_test::ok(roomy.feed(1, 0, 0, 1));

        BinFold f(env.dir() / "rows", std::uint64_t{1} << 30);
        feed_keys(f, KEYS);
        FileCharge& charge = *f.metered.charge;
        const auto next = f.events_of(0, 0, 1);
        const auto batch = f.batch_of(1, next);
        auto other = charge.open(charge.cap() - charge.exact() - LEFT);
        REQUIRE(other);
        std::size_t at = 0;
        REQUIRE_FALSE(f.fold.step_from(batch, at));
        CHECK(f.fold.stopped_bytes() > LEFT);
        dftu_utils_test::ok(dftu_utils_test::run_here(f.fold.run_stopped()));
        CHECK(f.fold.holds_rows());
        other->end();
        CHECK(f.fold.step_from(batch, at));
        const auto expect = roomy.rows();
        CHECK_FALSE(expect.empty());
        check_rows(f.rows(), expect);
    }

    // The parse of a later piece holds the room that the stopped unit of an
    // earlier one needs, and gives it back when it ends. Its events still
    // step after the earlier ones.
    TEST_CASE("a stopped step waits for the room of a parse in flight") {
        using trace::index::build::g_agg_parked;
        using trace::index::build::g_parses_awaited;
        using trace::index::build::IndexFoldDriver;
        using trace::index::build::ParseGate;
        constexpr std::uint64_t LINE = std::uint64_t{3} << 20;
        constexpr std::uint64_t LEFT = std::uint64_t{64} << 10;
        // More pieces than the chains hold, so the driver waits for piece 1
        // before it gets to the last one.
        constexpr std::size_t PIECES = 70;
        dftu_utils_test::TestEnvironment env(10);
        auto text_of = [](std::size_t n, std::size_t blob) {
            dstd::String text = dstd::fmt<
                "{\"ph\":1,\"name\":\"op{}\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ts\":{},\"dur\":1,\"args\":{\"blob\":\"">(n, n);
            text.append(blob, 'x');
            text += "\"}}\n";
            return text;
        };
        BinFold f(env.dir() / "parse", std::uint64_t{1} << 30);
        dftu_utils_test::ok(f.feed(0, 0, 0, BINS));
        FileCharge& charge = *f.metered.charge;
        std::array<trace::views::detail::Fold*, 1> folds{&f.fold};
        IndexFoldDriver driver(f.intern, folds, dstd::Path("bins.pfw.gz"),
                               f.path);
        driver.charge_to(f.metered.charge);
        ParseGate gate(nullptr, 2 * PIECES);
        driver.set_parse_gate(gate);
        const auto parked = g_agg_parked.load();
        static std::uint64_t awaited = 0;
        static std::atomic<bool> late{false};
        awaited = g_parses_awaited.load();
        late.store(false);
        // Only ends a hang: the driver writes runs before it waits, and a busy
        // disk can take many seconds for that.
        static constexpr auto LIMIT =
            std::chrono::seconds(dftu_utils_test::SLOW_BUILD ? 600 : 60);
        // The last piece parses until the driver waits for it.
        trace::index::build::g_parse_probe.store([](std::size_t cp) {
            if (cp != PIECES) return;
            const auto end = dstd::steady_now() + LIMIT;
            while (g_parses_awaited.load() == awaited) {
                if (dstd::steady_now() > end) {
                    late.store(true);
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
        dstd::Result<void> stepped;
        Runtime runtime(4);
        auto drive = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            driver.bind_scope(&scope);
            for (std::size_t n = 1; n < PIECES && stepped; ++n) {
                const dstd::String text = text_of(n, 8);
                stepped = co_await driver.on_chunk(text, n);
            }
            // A parse that still runs changes the use while it is read below.
            const auto end = dstd::steady_now() + LIMIT;
            while (charge.open_bytes() != 0 && dstd::steady_now() < end)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            CHECK(charge.open_bytes() == 0);
            const dstd::String text = text_of(PIECES, LINE);
            if (stepped) stepped = co_await driver.on_chunk(text, PIECES);
            auto other = charge.open(charge.cap() - charge.exact() -
                                     charge.open_bytes() - LEFT);
            const bool pressed = other.has_value();
            CHECK(pressed);
            if (stepped) stepped = co_await driver.flush();
        };
        dftu_utils_test::ok(runtime.block_on(coro::with_scope(drive)));
        trace::index::build::g_parse_probe.store(nullptr);
        runtime.shutdown();
        dftu_utils_test::ok(stepped);
        CHECK_FALSE(late.load());
        CHECK(g_agg_parked.load() > parked);
        CHECK(g_parses_awaited.load() > awaited);
        driver.seal();
        CHECK(f.fold.events_processed() == BINS + PIECES);
        CHECK_FALSE(f.rows().empty());
    }

    // The last write of a build reads its runs back: a failed read fails the
    // file, so the index does not hold it.
    TEST_CASE("a build whose run read fails keeps no rows of the file") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Map<Key, dstd::Vector<double>> durations;
        const dstd::Vector<dstd::Path> files = {
            write_trace(env.dir(), 0, durations)};
        const dstd::Path dir = env.dir() / "failed";
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        {
            const SlotLimit every_slot(1);
            schemas::dft::agg::g_agg_fail_run_read.store(1);
            auto ix = dftu_utils_test::ok(Indexer::open(
                dftu_utils_test::dstd_paths(files), budget_options(dir)));
            const auto built = ix.build();
            schemas::dft::agg::g_agg_fail_run_read.store(0);
            if (built) {
                CHECK(built->indexed == 0);
                CHECK(built->ready.empty());
            }
            CHECK(dftu_utils_test::ok(ix.status()).ready.empty());
        }
        REQUIRE(schemas::dft::agg::g_agg_slot_runs.load() > runs);
    }
#endif

    TEST_CASE("a fold whose file stays past its mark writes few large runs") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr std::uint64_t KEYS = 4000;
        using common::constants::file_admission::MIN_AGG_SPILL_BYTES;
        using common::constants::file_admission::SPILL_RUNS_PER_DOUBLING;
        const Rows held = fold_rows(env.dir(), "held", 0, false, KEYS);
        // A run each MiB of slots, as the pressed fold wrote before its runs
        // grew.
        auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        (void)fold_rows(env.dir(), "mib",
                        MIN_AGG_SPILL_BYTES /
                            schemas::dft::agg::AggregationFold::slot_bytes(),
                        false, KEYS);
        const auto per_mib = schemas::dft::agg::g_agg_slot_runs.load() - runs;
        REQUIRE(per_mib >= 4 * SPILL_RUNS_PER_DOUBLING);
        runs = schemas::dft::agg::g_agg_slot_runs.load();
        const Rows pressed =
            fold_rows(env.dir(), "pressed", 0, false, KEYS, true);
        const auto grown = schemas::dft::agg::g_agg_slot_runs.load() - runs;
        CHECK(grown > 0);
        CHECK(2 * grown < per_mib);
        check_spilled_rows(pressed, held);
    }

    TEST_CASE(
        "a fold merged with one whose chunks went to disk keeps their "
        "rows") {
        dftu_utils_test::TestEnvironment env(10);
        const Rows held = fold_rows(env.dir(), "held", 0, true);
        const auto runs = schemas::dft::agg::g_agg_slot_runs.load();
        const Rows spilled = fold_rows(env.dir(), "spilled", 1, true);
        CHECK(schemas::dft::agg::g_agg_slot_runs.load() > runs);
        CHECK_FALSE(held.empty());
        check_spilled_rows(spilled, held);
        // The second half's chunks reach the index through the merge.
        std::size_t late = 0;
        for (const auto& [key, value] : spilled)
            if (key.rfind(dstd::fmt<"p {} ">(FOLD_CHUNKS - 1), 0) == 0) ++late;
        CHECK(late > 0);
    }

    TEST_CASE("a sketch past its bin limit merges two halves as one store") {
        // Values over a range wide enough that the sketch collapses its
        // lowest bins.
        constexpr int VALUES = 6000;
        schemas::dft::agg::QuantileStore whole;
        schemas::dft::agg::QuantileStore low;
        schemas::dft::agg::QuantileStore high;
        double v = 1.0;
        for (int i = 0; i < VALUES; ++i, v *= 1.025) {
            whole.add(v);
            (i % 2 == 0 ? low : high).add(v);
        }
        REQUIRE_FALSE(whole.is_exact());
        low.merge(high);
        dstd::Vector<std::uint8_t> a;
        dstd::Vector<std::uint8_t> b;
        whole.serialize_into(a);
        low.serialize_into(b);
        CHECK(a == b);
        for (const double q : {0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0})
            CHECK(whole.quantile(q) == low.quantile(q));
    }

    TEST_CASE("a sketch of zeros read back takes values as the one it left") {
        schemas::dft::agg::QuantileStore kept;
        for (std::size_t i = 0;
             i <= schemas::dft::agg::QuantileStore::EXACT_CAPACITY; ++i)
            kept.add(0.0);
        REQUIRE_FALSE(kept.is_exact());
        dstd::Vector<std::uint8_t> bytes;
        kept.serialize_into(bytes);
        auto back =
            dftu_utils_test::ok(schemas::dft::agg::QuantileStore::deserialize(
                bytes.data(), bytes.size()));
        auto again =
            dftu_utils_test::ok(schemas::dft::agg::QuantileStore::deserialize(
                bytes.data(), bytes.size()));
        // Keys far from 0 and too few to collapse a bin, so a wrong key
        // range shows in the bytes.
        schemas::dft::agg::QuantileStore positive;
        double v = 100.0;
        for (int i = 0; i < 60; ++i, v *= 1.025) {
            kept.add(v);
            back.add(v);
            positive.add(v);
        }
        dstd::Vector<std::uint8_t> a;
        dstd::Vector<std::uint8_t> b;
        kept.serialize_into(a);
        back.serialize_into(b);
        CHECK(a == b);
        for (const double q : {0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0})
            CHECK(kept.quantile(q) == back.quantile(q));
        // A merge into the decoded store gives the bytes of a merge into
        // the one it left.
        schemas::dft::agg::QuantileStore zeros;
        for (std::size_t i = 0;
             i <= schemas::dft::agg::QuantileStore::EXACT_CAPACITY; ++i)
            zeros.add(0.0);
        zeros.merge(positive);
        again.merge(positive);
        dstd::Vector<std::uint8_t> left;
        dstd::Vector<std::uint8_t> merged;
        zeros.serialize_into(left);
        again.serialize_into(merged);
        CHECK(merged == left);
    }
}
