// SPDX-License-Identifier: MIT
// The aggregation query over real indexes: every group-by, window and filter
// gives the rows a per-event aggregator gives for the same events, and
// the chunks that cannot be answered from the stored partials are re-read.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dataframe/quantile_reference.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/domains/analysis/comparator/comparison_aggregation.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_core.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/schemas/dft/agg/agg_events.h>
#include <trace/index/schemas/dft/agg/aggregation_oracle.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <memory>
#include <sstream>
#include <string_view>
#include <tuple>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;

namespace {

constexpr int FILES = 4;
constexpr int EVENTS = 600;
constexpr std::size_t CHECKPOINT_SIZE = 6000;
constexpr std::uint64_t ONE_SECOND_US = 1'000'000;
constexpr std::uint64_t FIVE_SECONDS_US = 5'000'000;
constexpr std::uint64_t BASE_TS = 1'000'000'000;
constexpr double MOMENT_TOL = 1e-9;
// A sketch answers with a value near the rank, so it lies between the values
// next to the rank, widened by twice its relative accuracy.
constexpr double SKETCH_ACCURACY = 0.01;

using agg_events::Acc;
using agg_events::add_event_args;
using agg_events::add_extent_and_values;
using agg_events::check_pid_spans;
using agg_events::Ev;
using agg_events::file_hash_for;
using agg_events::has_transfer_name;
using agg_events::is_transfer;
using agg_events::lower;
using agg_events::near;
using agg_events::next;
using agg_events::set_kind;

trace::index::schemas::dft::agg::AggregationConfig make_config(
    std::uint64_t interval_us) {
    trace::index::schemas::dft::agg::AggregationConfig cfg;
    cfg.time_interval_us = interval_us;
    cfg.group_by_file = false;
    cfg.compute_percentiles = true;
    return cfg;
}

// POSIX read/write and STDIO fread/fwrite carry ret and offset. Open carries a
// ret that is a descriptor and must not count as a size. Compute carries
// numeric args only. "rare" has fewer than 64 events, so its quantiles stay
// exact. Every 17th POSIX transfer is a pre-aggregated counter.
dstd::Vector<Ev> make_events(std::uint64_t seed) {
    dstd::Vector<Ev> out;
    std::uint64_t s = seed;
    for (int i = 0; i < EVENTS; ++i) {
        Ev e;
        e.pid = 100 + next(s) % 4;
        e.tid = e.pid * 10 + next(s) % 3;
        e.ts =
            BASE_TS + static_cast<std::uint64_t>(i) * 23'000 + next(s) % 3000;
        e.dur = 1 + next(s) % 10000;
        const std::uint64_t pick = next(s) % 10;
        set_kind(e, static_cast<std::size_t>(i), pick);
        const bool transfer = has_transfer_name(e);
        if (e.cat != "app") e.fhash = file_hash_for(next(s));
        add_event_args(e, s, static_cast<std::size_t>(i), transfer, true);
        out.push_back(std::move(e));
    }
    return out;
}

// With `cut_mid_line` the gzip members are cut every CHECKPOINT_SIZE bytes of
// text wherever that falls, so most members end inside a line.
dstd::Path write_trace(dstd::PathView dir, int n, dstd::Vector<Ev> events,
                       bool cut_mid_line) {
    dftu_utils_test::TextOut out;
    out << "[\n";
    int id = 0;
    for (const Ev& e : events) {
        out << R"({"id":)" << id++ << R"(,"name":")" << e.name << R"(","cat":")"
            << e.cat << R"(","pid":)" << e.pid << R"(,"tid":)" << e.tid
            << R"(,"ph":")" << (e.counter ? "C" : "X") << R"(","ts":)" << e.ts;
        if (!e.counter) out << R"(,"dur":)" << e.dur;
        out << R"(,"args":{)";
        bool first = true;
        for (const auto& [k, v] : e.args) {
            out << (first ? "" : ",") << '"' << k << "\":" << v;
            first = false;
        }
        if (!e.fhash.empty())
            out << (first ? "" : ",") << R"("fhash":")" << e.fhash << '"';
        out << "}}\n";
    }
    out << "]\n";
    const dstd::Path pfw =
        dir / (dstd::String("t") + dstd::to_string(n) + ".pfw");
    {
        dftu_utils_test::FileOut file(pfw);
        file << out.str();
    }
    const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    if (!cut_mid_line) {
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            pfw, gz, CHECKPOINT_SIZE));
    } else {
        const dstd::String text = out.str();
        fileio::compress::GzipMemberCompressor comp;
        REQUIRE(comp.valid());
        dftu_utils_test::FileOut file(gz);
        for (std::size_t at = 0; at < text.size(); at += CHECKPOINT_SIZE) {
            const std::size_t len = std::min(CHECKPOINT_SIZE, text.size() - at);
            auto member = comp.compress_member(text.data() + at, len);
            REQUIRE(member.has_value());
            file.write(reinterpret_cast<const char*>(member->data()),
                       static_cast<std::streamsize>(member->size()));
        }
    }
    dstd::fs::remove(pfw).discard();
    return gz;
}

struct Ask {
    bool by_pid = false;
    bool by_tid = false;
    bool by_file = false;
    std::uint64_t window = 0;
    bool quantiles = false;
    dstd::Set<dstd::String> categories;
    dstd::Set<dstd::String> names;
    dstd::Set<std::uint64_t> pids;
    std::uint64_t ts_begin = 0;
    std::uint64_t ts_end = UINT64_MAX;
};

using Key = dstd::Tuple<dstd::String, dstd::String, std::uint64_t,
                        std::uint64_t, std::uint64_t, std::uint64_t>;

bool kept(const Ev& e, const Ask& a) {
    if (!a.categories.empty() && !a.categories.count(lower(e.cat)))
        return false;
    if (!a.names.empty() && !a.names.count(e.name)) return false;
    if (!a.pids.empty() && !a.pids.count(e.pid)) return false;
    return e.ts >= a.ts_begin && e.ts < a.ts_end;
}

std::uint64_t file_of(const Ev& e) {
    return e.fhash.empty()
               ? 0
               : trace::index::schemas::dft::agg::agg_hash_of_hex(e.fhash);
}

Key key_of(const Ev& e, const Ask& a) {
    return {lower(e.cat),
            e.name,
            a.by_pid ? e.pid : 0,
            a.by_tid ? e.tid : 0,
            a.by_file ? file_of(e) : 0,
            a.window ? e.ts / a.window * a.window : 0};
}

struct Truth {
    dstd::Set<std::uint64_t> pids, tids, files, pid_tids, pid_files;
    dstd::Map<std::uint64_t, dstd::Pair<std::uint64_t, std::uint64_t>> spans;
    dstd::Vector<double> dur, size, off;
    trace::index::schemas::dft::agg::AggregationMetrics metrics{0.01};
};

// A per-event aggregator, one state per group key of the query.
dstd::Map<Key, Truth> reference(
    dstd::Span<const Ev> events, const Ask& ask,
    const trace::index::schemas::dft::agg::AggregationConfig& cfg) {
    dstd::Map<Key, Truth> out;
    for (const Ev& e : events) {
        if (!kept(e, ask)) continue;
        Truth& t = out[key_of(e, ask)];
        trace::index::schemas::dft::agg::oracle_event(Acc(e), t.metrics, cfg);
        t.pids.insert(e.pid);
        t.tids.insert(e.tid);
        t.pid_tids.insert(
            trace::index::schemas::dft::agg::pid_tid_id(e.pid, e.tid));
        if (!e.fhash.empty())
            t.pid_files.insert(trace::index::schemas::dft::agg::pid_file_id(
                e.pid, file_of(e)));
        if (!e.fhash.empty()) t.files.insert(file_of(e));
        add_extent_and_values(t, e, cfg.time_interval_us);
    }
    return out;
}

void check_stat(const dataframe::FieldStat& a, const dataframe::FieldStat& b,
                dstd::StringView what) {
    INFO("field: ", what);
    REQUIRE(a.n == b.n);
    if (a.n == 0) return;
    CHECK(a.sum == b.sum);
    CHECK(a.min == b.min);
    CHECK(a.max == b.max);
    agg_events::check_central_moments(a, b, MOMENT_TOL);
    CHECK(near(a.moment_mean(), b.moment_mean(),
               std::max(std::abs(a.moment_mean()), 1.0), MOMENT_TOL));
}

using quantile_reference::exact_rule;

void check_quantiles(const trace::index::schemas::dft::agg::QuantileStore& q,
                     dstd::Span<const double> truth, dstd::StringView what) {
    INFO("quantiles of ", what);
    REQUIRE(q.count() == truth.size());
    if (truth.empty()) return;
    CHECK(q.is_exact() ==
          (truth.size() <=
           trace::index::schemas::dft::agg::QuantileStore::EXACT_CAPACITY));
    dstd::Vector<double> sorted(truth.begin(), truth.end());
    std::sort(sorted.begin(), sorted.end());
    const std::size_t last = sorted.size() - 1;
    for (double p : {0.1, 0.5, 0.9, 0.99}) {
        const double got = q.quantile(p);
        if (q.is_exact()) {
            CHECK(got == doctest::Approx(exact_rule(truth, p)).epsilon(1e-12));
        } else {
            const auto lo =
                static_cast<std::size_t>(p * static_cast<double>(last));
            const double slack = 2 * SKETCH_ACCURACY;
            CHECK(got >= sorted[lo == 0 ? 0 : lo - 1] * (1.0 - slack));
            CHECK(got <= sorted[std::min(lo + 2, last)] * (1.0 + slack));
        }
    }
}

Key row_key(const AggQueryResult& r, const trace::AggKey& k) {
    return {dstd::String(r.text(k.cat)),
            dstd::String(r.text(k.name)),
            k.pid,
            k.tid,
            k.file,
            k.window};
}

void check_group(const trace::index::schemas::dft::agg::AggPartial& p,
                 const Truth& t, bool quantiles) {
    const trace::index::schemas::dft::agg::AggregationMetrics& ref = t.metrics;

    CHECK(p.count == ref.count);
    CHECK(p.ts == ref.ts);
    CHECK(p.te == ref.te);
    check_stat(p.duration, ref.duration.stat, "duration");
    check_stat(p.size, ref.size.stat, "size");
    check_stat(p.offset, ref.offset.stat, "offset");

    CHECK(p.pids.is_exact());
    CHECK(p.pids.count() == t.pids.size());
    CHECK(p.tids.count() == t.tids.size());
    CHECK(p.pid_tids.count() == t.pid_tids.size());
    CHECK(p.pid_files.count() == t.pid_files.size());
    CHECK(p.files.count() == t.files.size());
    check_pid_spans(p.pid_spans, t.spans);

    if (quantiles) {
        check_quantiles(p.duration_q, t.dur, "duration");
        check_quantiles(p.size_q, t.size, "size");
        check_quantiles(p.offset_q, t.off, "offset");
    } else {
        CHECK(p.duration_q.count() == 0);
    }
}

struct Fixture {
    dftu_utils_test::TestEnvironment env{10};
    dstd::Vector<Ev> events;  // all files
    dstd::Vector<dstd::Path> files;
    dstd::Path index_dir;
    dstd::Path index_path;
};

void build_fixture_index(Fixture& fx, std::size_t checkpoint_size) {
    trace::index::IndexerOptions o;
    o.index_dir = fx.index_dir;
    o.checkpoint_size = checkpoint_size;
    o.aggregation = make_config(FIVE_SECONDS_US);
    dftu_utils_test::ok(
        dftu_utils_test::ok(trace::index::Indexer::open(
                                dftu_utils_test::dstd_paths(fx.files), o))
            .build());
    fx.index_path =
        trace::internal::determine_index_path(fx.files[0], fx.index_dir);
}

dstd::UniquePtr<Fixture> build(std::uint64_t interval_us, dstd::StringView tag,
                               bool cut_mid_line = false,
                               bool reversed = false) {
    auto fx = dstd::make_unique<Fixture>();
    for (int i = 0; i < FILES; ++i) {
        auto events = make_events(1000 + static_cast<std::uint64_t>(i));
        if (reversed) std::reverse(events.begin(), events.end());
        fx->files.push_back(
            write_trace(fx->env.dir(), i, events, cut_mid_line));
        fx->events.insert(fx->events.end(), events.begin(), events.end());
    }
    fx->index_dir =
        (fx->env.dir() / (dstd::String("idx_") + dstd::String(tag))).str();
    trace::index::IndexerOptions o;
    o.index_dir = fx->index_dir;
    o.checkpoint_size = CHECKPOINT_SIZE;
    o.parallelism = 4;
    o.aggregation = make_config(interval_us);
    auto ix = dftu_utils_test::ok(
        trace::index::Indexer::open(dftu_utils_test::dstd_paths(fx->files), o));
    dftu_utils_test::ok(ix.build());
    fx->index_path =
        trace::internal::determine_index_path(fx->files[0], fx->index_dir);
    return fx;
}

AggQuery make_query(const Fixture& fx, const Ask& ask,
                    std::uint64_t interval_us) {
    AggQuery q;
    AggQuerySource source;
    source.index_path = fx.index_path;
    for (const auto& f : fx.files) source.files.emplace_back(f);
    q.sources.push_back(std::move(source));
    q.config = make_config(interval_us);
    q.by_pid = ask.by_pid;
    q.by_tid = ask.by_tid;
    q.by_file = ask.by_file;
    q.window_us = ask.window;
    q.quantiles = ask.quantiles;
    for (const auto& c : ask.categories) q.categories.emplace_back(c);
    for (const auto& n : ask.names) q.names.emplace_back(n);
    for (auto p : ask.pids) q.pids.push_back(p);
    q.ts_begin = ask.ts_begin;
    q.ts_end = ask.ts_end;
    return q;
}

Runtime& shared_runtime() {
    static Runtime rt;
    return rt;
}

AggQueryResult run(const AggQuery& q) {
    Runtime& rt = shared_runtime();
    AggQueryResult out;
    dstd::String error;
    dftu_utils_test::ok(rt.block_on(
        coro::named("agg-query",
                    coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
                        auto r = co_await trace::run_agg_query(q);
                        if (r)
                            out = std::move(*r);
                        else
                            error = r.error().format();
                        co_return;
                    }))));
    REQUIRE_MESSAGE(error.empty(), error);
    return out;
}

// Compares every row with the per-event aggregator. Returns the result so a
// case can assert how it was answered.
AggQueryResult check(const Fixture& fx, const Ask& ask,
                     std::uint64_t interval_us, dstd::StringView what,
                     std::size_t workers = 0) {
    INFO("case: ", what);
    AggQuery q = make_query(fx, ask, interval_us);
    q.workers = workers;
    AggQueryResult r = run(q);
    const auto truth = reference(fx.events, ask, make_config(interval_us));
    REQUIRE(r.rows.size() == truth.size());
    for (const auto& [k, p] : r.rows) {
        const Key key = row_key(r, k);
        const auto t = truth.find(key);
        REQUIRE_MESSAGE(t != truth.end(), std::get<0>(key), " ",
                        std::get<1>(key));
        check_group(p, t->second, ask.quantiles);
    }
    const auto& s = r.stats;
    MESSAGE(dstd::String(what), ": files ", s.files, ", without partials ",
            s.files_without_partials, ", partials read ", s.partials_read,
            ", merged ", s.partials_merged, ", pruned ", s.partials_pruned,
            ", re-read ", s.partials_reread, " in ", s.chunks_reread,
            " chunk reads, events read ", s.events_read, ", result map ",
            s.groups, " rows");
    return r;
}

dstd::Map<std::uint64_t, trace::index::schemas::dft::agg::AggPartial>
merge_by_file(const AggQueryResult& r) {
    dstd::Map<std::uint64_t, trace::index::schemas::dft::agg::AggPartial> out;
    for (const auto& [k, p] : r.rows)
        out.try_emplace(k.file, SKETCH_ACCURACY).first->second.merge(p);
    return out;
}

void check_file_rows(
    const dstd::Map<std::uint64_t, trace::index::schemas::dft::agg::AggPartial>&
        want,
    const AggQueryResult& got) {
    REQUIRE(got.rows.size() == want.size());
    for (const auto& [k, p] : got.rows) {
        const auto it = want.find(k.file);
        REQUIRE(it != want.end());
        const auto& w = it->second;
        CHECK(p.count == w.count);
        CHECK(p.ts == w.ts);
        CHECK(p.te == w.te);
        check_stat(p.duration, w.duration, "duration");
        check_stat(p.size, w.size, "size");
        check_stat(p.offset, w.offset, "offset");
        CHECK(p.pids.count() == w.pids.count());
        CHECK(p.tids.count() == w.tids.count());
        CHECK(p.files.count() == w.files.count());
    }
}

std::size_t partial_count(const Fixture& fx) {
    auto snapshot =
        dftu_utils_test::ok(trace::index::plan::open_snapshot(fx.index_path));
    std::size_t n = 0;
    for (const auto& f : fx.files) {
        const auto file = snapshot.file(fileio::get_logical_path(f));
        REQUIRE(file);
        dftu_utils_test::ok(trace::index::for_each_agg_partial(
            snapshot, *file,
            [&](std::uint32_t, std::uint32_t, std::uint32_t, std::uint32_t,
                std::uint32_t, trace::index::schemas::dft::agg::PartialKind,
                dstd::Span<const std::uint8_t>) {
                ++n;
                return true;
            }));
    }
    return n;
}

// A trace of counters, pre-aggregated records and events over three processes,
// two threads and five 5 s windows, some naming a file in fhash and some naming
// none, with an int64, a uint64 and a double arg on nearly every record.
dstd::String mixed_trace() {
    dftu_utils_test::TextOut out;
    out << "[\n";
    for (int i = 0; i < 600; ++i) {
        const std::uint64_t pid = 700 + static_cast<std::uint64_t>(i % 3);
        const std::uint64_t tid = pid * 10 + static_cast<std::uint64_t>(i % 2);
        const std::uint64_t ts =
            BASE_TS + static_cast<std::uint64_t>(i) * 41'000;
        out << R"({"id":)" << i << R"(,"pid":)" << pid << R"(,"tid":)" << tid
            << R"(,"ts":)" << ts;
        switch (i % 6) {
            case 0:
                out << R"(,"ph":2,"cat":"POSIX","name":"read","args":{)"
                    << R"("dftu_cnt":3,"dur_sum":840,"dur_min":100,)"
                    << R"("dur_max":900,"ret_sum":12288,"ret_min":4096,)"
                    << R"("ret_max":8192,"offset_sum":6144,)"
                    << R"("offset_min":2048,"offset_max":4096})";
                break;
            case 1:
                out << R"(,"ph":2,"cat":"sys","name":"cpu","args":{)"
                    << R"("dftu_cnt":2,"user_pct":)" << 10 + i
                    << R"(,"sys_pct":5,"delta":-)" << i % 5 << "}";
                break;
            case 2:
                out << R"(,"ph":3,"cat":"app","name":"step","dur":)" << 40 + i
                    << R"(,"args":{"dftu_cnt":2,"delta":-)" << i % 7
                    << R"(,"scale":0.5,"offset":)"
                    << (std::uint64_t{1} << 40) + static_cast<std::uint64_t>(i);
                if (i % 4 == 2) out << R"(,"fhash":"0123456789abcdef")";
                out << "}";
                break;
            case 3:
                out << R"(,"ph":1,"cat":"STDIO","name":"fread","dur":)"
                    << 20 + i << R"(,"args":{"ret":8192,"offset":)" << i
                    << R"(,"level":2,"fhash":"fedcba9876543210"})";
                break;
            case 4:
                out << R"(,"ph":1,"cat":"app","name":"compute","dur":)" << 5 + i
                    << R"(,"args":{"iter":)" << i << R"(,"delta":-)" << i % 3
                    << R"(,"scale":2.25,)"
                    << R"("offset":)" << (std::uint64_t{1} << 50) + i << "}";
                break;
            default:
                out << R"(,"ph":1,"cat":"POSIX","name":"write","dur":)"
                    << 30 + i << R"(,"args":{"ret":4096,"offset":)" << 2 * i
                    << R"(,"fhash":"0123456789abcdef"})";
                break;
        }
        out << "}\n";
    }
    out << "]\n";
    return out.str();
}

// The same stat of two answers of one query. Both fold the same values of the
// same events, but the chunk tasks merge in their own order, and a sum of
// doubles that outgrows its mantissa may differ in its last bits.
void check_same_stat(const dataframe::FieldStat& a,
                     const dataframe::FieldStat& b, dstd::StringView what) {
    INFO("field: ", what);
    REQUIRE(a.n == b.n);
    if (a.n == 0) return;
    CHECK(near(a.sum, b.sum, std::max(std::abs(a.sum), std::abs(b.sum)),
               MOMENT_TOL));
    CHECK(a.min == b.min);
    CHECK(a.max == b.max);
    agg_events::check_central_moments(a, b, MOMENT_TOL);
}

void check_same_quantiles(
    const trace::index::schemas::dft::agg::QuantileStore& a,
    const trace::index::schemas::dft::agg::QuantileStore& b) {
    REQUIRE(a.count() == b.count());
    if (a.count() == 0) return;
    for (double p : {0.0, 0.1, 0.5, 0.9, 0.99, 1.0})
        CHECK(a.quantile(p) == b.quantile(p));
}

void check_same_partial(const trace::index::schemas::dft::agg::AggPartial& a,
                        const trace::index::schemas::dft::agg::AggPartial& b) {
    CHECK(a.count == b.count);
    CHECK(a.ts == b.ts);
    CHECK(a.te == b.te);
    CHECK(a.ts_last_start == b.ts_last_start);
    check_same_stat(a.duration, b.duration, "duration");
    check_same_stat(a.size, b.size, "size");
    check_same_stat(a.offset, b.offset, "offset");
    CHECK(a.duration_values == b.duration_values);
    CHECK(a.size_values == b.size_values);
    CHECK(a.offset_values == b.offset_values);
    CHECK(a.pids.count() == b.pids.count());
    CHECK(a.tids.count() == b.tids.count());
    CHECK(a.files.count() == b.files.count());
    CHECK(a.pid_tids.count() == b.pid_tids.count());
    CHECK(a.pid_files.count() == b.pid_files.count());
    REQUIRE(a.pid_spans.size() == b.pid_spans.size());
    for (std::size_t i = 0; i < a.pid_spans.size(); ++i) {
        CHECK(a.pid_spans[i].pid == b.pid_spans[i].pid);
        CHECK(a.pid_spans[i].first == b.pid_spans[i].first);
        CHECK(a.pid_spans[i].last == b.pid_spans[i].last);
    }
    check_same_quantiles(a.duration_q, b.duration_q);
    check_same_quantiles(a.size_q, b.size_q);
    check_same_quantiles(a.offset_q, b.offset_q);
}

}  // namespace

TEST_SUITE("AggQuery") {
    TEST_CASE("category and name, no window, come from the partials alone") {
        auto fx = build(FIVE_SECONDS_US, "five");
        REQUIRE(partial_count(*fx) > FILES);
        Ask ask;
        const auto r = check(*fx, ask, FIVE_SECONDS_US, "cat+name");
        CHECK(r.stats.chunks_reread == 0);
        CHECK(r.stats.partials_merged == r.stats.partials_read);
        CHECK(r.stats.files_without_partials == 0);
        // The rows hold no quantile stores that were not asked for.
        for (const auto& [k, p] : r.rows) CHECK(p.duration_q.count() == 0);

        Ask with_q;
        with_q.quantiles = true;
        check(*fx, with_q, FIVE_SECONDS_US, "cat+name+quantiles");
    }

    TEST_CASE("the distinct pairs come from the partials without a read") {
        auto fx = build(FIVE_SECONDS_US, "five");
        Ask ask;
        ask.quantiles = true;
        const auto r = check(*fx, ask, FIVE_SECONDS_US, "pairs");
        // check() compared the pair counts of every row with the events'.
        CHECK(r.stats.chunks_reread == 0);
        CHECK(r.stats.partials_merged == r.stats.partials_read);
        std::size_t pairs = 0;
        for (const auto& [k, p] : r.rows) pairs += p.pid_tids.count();
        CHECK(pairs > 0);
    }

    TEST_CASE("the comparator reads its report from the partials alone") {
        // One process and thread per file, every event in one 5 s window: no
        // partial crosses a window or holds a second pid or tid.
        dftu_utils_test::TestEnvironment env{10};
        dstd::Vector<dstd::Path> files;
        for (int f = 0; f < 3; ++f) {
            dstd::Vector<Ev> events;
            for (int i = 0; i < 200; ++i) {
                Ev e;
                e.cat = i % 2 == 0 ? "POSIX" : "STDIO";
                e.name = i % 4 < 2 ? "read" : "write";
                e.pid = 500 + static_cast<std::uint64_t>(f);
                e.tid = e.pid * 10;
                e.ts = BASE_TS + static_cast<std::uint64_t>(i) * 4000;
                e.dur = 10 + static_cast<std::uint64_t>(i % 7);
                e.fhash = "1a2b3c4d";
                e.args.emplace_back("ret", 4096);
                events.push_back(std::move(e));
            }
            files.push_back(write_trace(env.dir(), f, events, false));
        }
        const dstd::Path index_dir = env.dir() / "idx_cmp";
        trace::index::IndexerOptions o;
        o.index_dir = index_dir;
        o.checkpoint_size = CHECKPOINT_SIZE;
        o.parallelism = 2;
        auto ix = dftu_utils_test::ok(
            trace::index::Indexer::open(dftu_utils_test::dstd_paths(files), o));
        dftu_utils_test::ok(ix.build());

        dstd::Vector<domains::analysis::comparator::ComparisonFilter> filters;
        filters.emplace_back();
        dstd::StringIntern strings;
        domains::analysis::comparator::SideAggregate side;
        dstd::String error;
        dftu_utils_test::ok(shared_runtime().block_on(coro::named(
            "comparator-side",
            coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
                auto r = co_await domains::analysis::comparator::aggregate_side(
                    files, index_dir, filters, FIVE_SECONDS_US, 0, strings);
                if (r)
                    side = std::move(*r);
                else
                    error = r.error().format();
                co_return;
            }))));
        REQUIRE_MESSAGE(error.empty(), error);
        CHECK(side.metadata_chunks_reread == 0);
        CHECK(side.group_chunks_reread == 0);
        CHECK(side.meta.process_count == 3);
        CHECK(side.meta.thread_count == 3);
        CHECK(side.groups[0].size() == 4);
    }

    TEST_CASE("dropped parts leave the kept parts of the rows unchanged") {
        auto fx = build(FIVE_SECONDS_US, "five");
        const auto check_keep = [&](const Ask& ask, dstd::StringView what) {
            INFO("case: ", what);
            AggQuery full = make_query(*fx, ask, FIVE_SECONDS_US);
            AggQuery trimmed = full;
            trimmed.keep.tids = false;
            trimmed.keep.files = false;
            trimmed.keep.pid_files = false;
            trimmed.keep.pid_spans = false;
            trimmed.keep.offset = false;
            const AggQueryResult a = run(full);
            const AggQueryResult b = run(trimmed);
            REQUIRE(a.rows.size() == b.rows.size());
            dstd::Map<Key, const trace::index::schemas::dft::agg::AggPartial*>
                by_key;
            for (const auto& [k, p] : a.rows) by_key[row_key(a, k)] = &p;
            for (const auto& [k, p] : b.rows) {
                const auto it = by_key.find(row_key(b, k));
                REQUIRE(it != by_key.end());
                const trace::index::schemas::dft::agg::AggPartial& want =
                    *it->second;
                CHECK(p.count == want.count);
                CHECK(p.ts == want.ts);
                CHECK(p.te == want.te);
                check_same_stat(p.duration, want.duration, "duration");
                check_same_stat(p.size, want.size, "size");
                check_same_quantiles(p.duration_q, want.duration_q);
                check_same_quantiles(p.size_q, want.size_q);
                CHECK(p.pids.count() == want.pids.count());
                CHECK(p.pid_tids.count() == want.pid_tids.count());
                CHECK(p.tids.empty());
                CHECK(p.files.empty());
                CHECK(p.pid_files.empty());
                CHECK(p.pid_spans.empty());
                CHECK(p.offset.n == 0);
                CHECK(p.offset_q.count() == 0);
                CHECK(p.offset_values == 0);
            }
            CHECK(a.stats.chunks_reread == b.stats.chunks_reread);
        };
        SUBCASE("category and name from the stored partials") {
            Ask ask;
            ask.quantiles = true;
            check_keep(ask, "cat+name");
        }
        SUBCASE("pid and tid keys, some rows from a re-read") {
            Ask ask;
            ask.by_pid = true;
            ask.by_tid = true;
            ask.quantiles = true;
            check_keep(ask, "pid+tid");
        }
    }

    TEST_CASE("windows re-read only the chunks that cross a boundary") {
        SUBCASE("5 s windows") {
            auto fx = build(FIVE_SECONDS_US, "five");
            Ask ask;
            ask.window = FIVE_SECONDS_US;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "5 s window");
            CHECK(r.stats.chunks_reread > 0);
            CHECK(r.stats.partials_merged > 0);
            CHECK(r.stats.partials_merged + r.stats.partials_reread ==
                  r.stats.partials_read);
            ask.quantiles = true;
            check(*fx, ask, FIVE_SECONDS_US, "5 s window+quantiles");
        }
        SUBCASE("1 s windows") {
            auto fx = build(ONE_SECOND_US, "one");
            Ask ask;
            ask.window = ONE_SECOND_US;
            const auto r = check(*fx, ask, ONE_SECOND_US, "1 s window");
            CHECK(r.stats.chunks_reread > 0);
            CHECK(r.stats.partials_merged > 0);
        }
    }

    TEST_CASE("sums only splits partials by their time bins") {
        // Rows keep only the count and the n and sum of duration and size.
        const auto check_sums =
            [](const Fixture& fx, const Ask& ask,
               std::uint64_t interval_us) -> AggQueryResult {
            AggQuery q = make_query(fx, ask, interval_us);
            q.sums_only = true;
            AggQueryResult r = run(q);
            const auto truth =
                reference(fx.events, ask, make_config(interval_us));
            CHECK(r.rows.empty());
            REQUIRE(r.sums.size() == truth.size());
            for (const auto& [k, p] : r.sums) {
                const Key key = row_key(r, k);
                const auto t = truth.find(key);
                REQUIRE(t != truth.end());
                const trace::index::schemas::dft::agg::AggregationMetrics& ref =
                    t->second.metrics;
                CHECK(p.count == ref.count);
                CHECK(p.duration.n == ref.duration.stat.n);
                CHECK(p.duration.sum == ref.duration.stat.sum);
                CHECK(p.size.n == ref.size.stat.n);
                CHECK(p.size.sum == ref.size.stat.sum);
            }
            return r;
        };
        SUBCASE("pid, tid and 5 s windows over 1 s bins read no chunk") {
            auto fx = build(ONE_SECOND_US, "one");
            Ask ask;
            ask.by_pid = true;
            ask.by_tid = true;
            ask.window = FIVE_SECONDS_US;
            const auto r = check_sums(*fx, ask, ONE_SECOND_US);
            CHECK(r.stats.partials_binned > 0);
            CHECK(r.stats.chunks_reread == 0);
            CHECK(r.stats.events_read == 0);
        }
        SUBCASE("events out of time order fill the same bins") {
            auto fx = build(ONE_SECOND_US, "reversed", false, true);
            Ask ask;
            ask.by_pid = true;
            ask.by_tid = true;
            ask.window = FIVE_SECONDS_US;
            const auto r = check_sums(*fx, ask, ONE_SECOND_US);
            CHECK(r.stats.partials_binned > 0);
            CHECK(r.stats.chunks_reread == 0);
        }
        SUBCASE("a window that is not a multiple of the bins re-reads") {
            auto fx = build(FIVE_SECONDS_US, "five");
            Ask ask;
            ask.by_tid = true;
            ask.window = 2 * ONE_SECOND_US;
            const auto r = check_sums(*fx, ask, FIVE_SECONDS_US);
            CHECK(r.stats.partials_binned == 0);
            CHECK(r.stats.chunks_reread > 0);
        }
    }

    TEST_CASE("keys finer than category and name re-read their chunks") {
        auto fx = build(FIVE_SECONDS_US, "five");
        const std::size_t partials = partial_count(*fx);
        SUBCASE("pid") {
            Ask ask;
            ask.by_pid = true;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "pid");
            CHECK(r.stats.chunks_reread > 0);
            CHECK(r.stats.partials_read == partials);
        }
        SUBCASE("tid") {
            Ask ask;
            ask.by_tid = true;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "tid");
            CHECK(r.stats.chunks_reread > 0);
        }
        SUBCASE("file") {
            Ask ask;
            ask.by_file = true;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "file");
            CHECK(r.stats.chunks_reread > 0);
            CHECK(r.stats.partials_merged == 0);
        }
        SUBCASE("pid, tid and a window together") {
            Ask ask;
            ask.by_pid = true;
            ask.by_tid = true;
            ask.window = FIVE_SECONDS_US;
            ask.quantiles = true;
            check(*fx, ask, FIVE_SECONDS_US, "pid+tid+window+quantiles");
        }
    }

    TEST_CASE("a group by file is answered from the per-file partials alone") {
        auto fx = build(FIVE_SECONDS_US, "file_partials");
        Ask ask;
        ask.by_file = true;

        const AggQueryResult scan = run(make_query(*fx, ask, FIVE_SECONDS_US));
        REQUIRE(scan.stats.chunks_reread > 0);
        const auto merged = merge_by_file(scan);
        const auto truth =
            reference(fx->events, ask, make_config(FIVE_SECONDS_US));
        dstd::Map<std::uint64_t, std::uint64_t> counts;
        for (const auto& [key, t] : truth)
            counts[std::get<4>(key)] += t.metrics.count;
        REQUIRE(merged.size() == counts.size());
        REQUIRE(merged.count(0) == 1);
        for (const auto& [file, p] : merged) CHECK(p.count == counts.at(file));

        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        q.only_file_keys = true;
        q.reread = false;
        const auto expect_rows = [&](const AggQueryResult& r) {
            CHECK(r.stats.chunks_reread == 0);
            CHECK(r.stats.unanswered == 0);
            CHECK(r.stats.files_without_partials == 0);
            CHECK(r.stats.partials_read > 0);
            CHECK(r.stats.partials_merged == r.stats.partials_read);
            check_file_rows(merged, r);
        };
        expect_rows(run(q));

        for (const auto& f : fx->files) dstd::fs::remove(f).discard();
        expect_rows(run(q));
    }

    TEST_CASE("a per-file query re-reads only the file rows a rule splits") {
        auto fx = build(FIVE_SECONDS_US, "file_partials_reread");
        Ask ask;
        ask.by_file = true;
        SUBCASE("a pid set") { ask.pids = {100, 101}; }
        SUBCASE("a time range") {
            ask.ts_begin = BASE_TS + 3'000'000;
            ask.ts_end = BASE_TS + 9'000'000;
        }
        const AggQueryResult scan = run(make_query(*fx, ask, FIVE_SECONDS_US));
        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        q.only_file_keys = true;
        const AggQueryResult r = run(q);
        CHECK(r.stats.unanswered == 0);
        CHECK(r.stats.partials_reread > 0);
        CHECK(r.stats.partials_merged + r.stats.partials_pruned +
                  r.stats.partials_reread ==
              r.stats.partials_read);
        check_file_rows(merge_by_file(scan), r);
    }

    TEST_CASE("a filter that keeps every record re-reads the same rows") {
        auto fx = dstd::make_unique<Fixture>();
        const dstd::Path pfw = fx->env.dir() / "mixed.pfw";
        {
            dftu_utils_test::FileOut file(pfw);
            file << mixed_trace();
        }
        const dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            pfw, gz, CHECKPOINT_SIZE));
        dstd::fs::remove(pfw).discard();
        fx->files.push_back(gz);
        fx->index_dir = (fx->env.dir() / "idx_mixed").str();
        trace::index::IndexerOptions o;
        o.index_dir = fx->index_dir;
        o.checkpoint_size = CHECKPOINT_SIZE;
        o.aggregation = make_config(FIVE_SECONDS_US);
        dftu_utils_test::ok(
            dftu_utils_test::ok(trace::index::Indexer::open(
                                    dftu_utils_test::dstd_paths(fx->files), o))
                .build());
        fx->index_path =
            trace::internal::determine_index_path(gz, fx->index_dir);

        // Every key finer than category and name, with quantiles: the stored
        // partials answer none of it whole, so every chunk is re-read.
        Ask ask;
        ask.by_pid = true;
        ask.by_tid = true;
        ask.by_file = true;
        ask.window = FIVE_SECONDS_US;
        ask.quantiles = true;

        AggQueryResult unfiltered = run(make_query(*fx, ask, FIVE_SECONDS_US));
        REQUIRE(unfiltered.stats.chunks_reread > 0);
        CHECK(unfiltered.stats.files_without_partials == 0);
        CHECK(unfiltered.stats.max_batch_events > 0);
        CHECK(unfiltered.rows.size() > 20);

        // A filter keeps every record and so parses every re-read chunk.
        AggQuery filtered = make_query(*fx, ask, FIVE_SECONDS_US);
        filtered.filter =
            dftu_utils_test::ok(duql::Query::from_string("ts >= 0"));
        AggQueryResult by_events = run(filtered);
        CHECK(by_events.stats.chunks_reread == unfiltered.stats.chunks_reread);
        CHECK(by_events.stats.max_batch_events > 0);
        CHECK(by_events.stats.events_read == unfiltered.stats.events_read);

        REQUIRE(unfiltered.rows.size() == by_events.rows.size());
        for (const auto& [k, a] : unfiltered.rows) {
            const auto b = by_events.rows.find([&] {
                trace::AggKey key = k;
                key.cat =
                    by_events.strings().get_or_insert(unfiltered.text(k.cat));
                key.name =
                    by_events.strings().get_or_insert(unfiltered.text(k.name));
                return key;
            }());
            REQUIRE_MESSAGE(b != by_events.rows.end(), unfiltered.text(k.cat),
                            " ", unfiltered.text(k.name), " pid ", k.pid,
                            " tid ", k.tid, " file ", k.file, " window ",
                            k.window);
            check_same_partial(a, b->second);
        }
    }

    TEST_CASE("filters on category, name, pid and time") {
        auto fx = build(FIVE_SECONDS_US, "five");
        SUBCASE("category and name") {
            Ask ask;
            ask.categories = {"posix"};
            ask.names = {"read", "write"};
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "cat+name filter");
            CHECK(r.stats.partials_pruned > 0);
            CHECK(r.stats.chunks_reread == 0);
        }
        SUBCASE("pid and time range with windows") {
            Ask ask;
            ask.pids = {100, 102};
            ask.ts_begin = BASE_TS + 3 * ONE_SECOND_US;
            ask.ts_end = BASE_TS + 9 * ONE_SECOND_US;
            ask.window = FIVE_SECONDS_US;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "pid+time+window");
            CHECK(r.stats.chunks_reread > 0);
        }
    }

    TEST_CASE("a file indexed without partials is read whole") {
        auto fx = build(FIVE_SECONDS_US, "five");
        {
            auto opened = trace::index::Index::open(
                trace::index::normalize_index_root(fx->index_path));
            REQUIRE(opened.has_value());
            const auto snapshot = opened->snapshot();
            REQUIRE(snapshot.has_value());
            const auto file =
                snapshot->file(fileio::get_logical_path(fx->files[0]));
            REQUIRE(file.has_value());
            const auto state = trace::index::extension_state(
                *snapshot, *file, trace::index::store::IndexExtension::Agg);
            REQUIRE(state.has_value());
            auto rebuilt = trace::index::rebuild(
                *opened, fileio::get_logical_path(fx->files[0]));
            REQUIRE(rebuilt.has_value());
            rebuilt->finish(trace::index::store::IndexExtension::Agg,
                            state->params_hash);
            REQUIRE(
                default_runtime().submit(rebuilt->commit()).get().has_value());
        }
        SUBCASE("no window") {
            Ask ask;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "no partials");
            CHECK(r.stats.files_without_partials == 1);
            CHECK(r.stats.chunks_reread > 0);
        }
        SUBCASE("windows, pid and quantiles") {
            Ask ask;
            ask.window = FIVE_SECONDS_US;
            ask.by_pid = true;
            ask.quantiles = true;
            const auto r =
                check(*fx, ask, FIVE_SECONDS_US, "no partials+window+pid");
            CHECK(r.stats.files_without_partials == 1);
        }
        SUBCASE("a time range prunes the chunks read") {
            Ask ask;
            ask.ts_begin = BASE_TS + 2 * ONE_SECOND_US;
            ask.ts_end = BASE_TS + 4 * ONE_SECOND_US;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "no partials+time");
            CHECK(r.stats.files_without_partials == 1);
        }
    }

    TEST_CASE("an index built under other params is read whole") {
        auto fx = build(FIVE_SECONDS_US, "five");
        Ask ask;
        // The query asks with another config than the index was built with.
        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        q.config.compute_statistics = false;
        const AggQueryResult r = run(q);
        CHECK(r.stats.files_without_partials == FILES);
        CHECK(r.stats.partials_read == 0);
        CHECK(r.stats.chunks_reread > 0);
        CHECK(r.stats.events_read == fx->events.size());
    }

    TEST_CASE("an index with percentiles serves a query without them") {
        auto fx = build(FIVE_SECONDS_US, "five");
        Ask ask;
        const AggQueryResult full = run(make_query(*fx, ask, FIVE_SECONDS_US));
        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        REQUIRE(q.config.compute_percentiles);
        q.config.compute_percentiles = false;
        const AggQueryResult r = run(q);
        CHECK(r.stats.files_without_partials == 0);
        CHECK(r.stats.partials_read == full.stats.partials_read);
        CHECK(r.stats.events_read == full.stats.events_read);
        CHECK(r.rows.size() == full.rows.size());
    }

    TEST_CASE("a re-index with larger chunks drops the old partials") {
        constexpr int COUNT = 40000;
        auto fx = dstd::make_unique<Fixture>();
        dftu_utils_test::TextOut text;
        text << "[\n";
        for (int i = 0; i < COUNT; ++i)
            text << R"({"id":)" << i << R"(,"name":"r","cat":"c","pid":)"
                 << 1 + i % 3 << R"(,"tid":1,"ph":1,"ts":)"
                 << BASE_TS + std::uint64_t{1000} * i
                 << R"(,"dur":1,"args":{}})"
                 << "\n";
        text << "]\n";
        fx->files.push_back(dftu_utils_test::write_gz_trace(
            fx->env.dir() / "one.pfw.gz", text.str()));
        fx->index_dir = (fx->env.dir() / "idx_one").str();
        build_fixture_index(*fx, std::size_t{64} << 10);

        auto indexer = dstd::make_shared<trace::index::gzip::GzipIndexer>(
            fx->files[0], fx->index_path, std::size_t{512} << 10, true);
        dftu_utils_test::ok(shared_runtime().block_on(coro::named(
            "reindex", coro::with_scope([&](coro::Scope&) {
                return dftu_utils_test::build_indexer_async(*indexer);
            }))));

        Ask ask;
        ask.window = FIVE_SECONDS_US;
        ask.by_pid = true;
        const AggQueryResult r = run(make_query(*fx, ask, FIVE_SECONDS_US));
        std::uint64_t events = 0;
        for (const auto& [k, p] : r.rows) events += p.duration.n;
        CHECK(events == COUNT);
    }

    TEST_CASE("a read of many tiny events decodes them in bounded batches") {
        constexpr int TINY_EVENTS = 40000;
        constexpr std::size_t ONE_CHUNK = std::size_t{64} << 20;
        auto fx = dstd::make_unique<Fixture>();
        dftu_utils_test::TextOut text;
        text << "[\n";
        for (int i = 0; i < TINY_EVENTS; ++i)
            text << R"({"id":)" << i << R"(,"name":"r","cat":"c","pid":1,)"
                 << R"("tid":1,"ph":1,"ts":)" << BASE_TS + i
                 << R"(,"dur":1,"args":{}})" << "\n";
        text << "]\n";
        fx->files.push_back(dftu_utils_test::write_gz_trace(
            fx->env.dir() / "tiny.pfw.gz", text.str()));
        fx->index_dir = (fx->env.dir() / "idx_tiny").str();
        build_fixture_index(*fx, ONE_CHUNK);

        AggQuery q = make_query(*fx, Ask{}, FIVE_SECONDS_US);
        q.config.compute_percentiles = false;
        // A filter keeps every event and so answers from the parse alone.
        q.filter = dftu_utils_test::ok(duql::Query::from_string("ts >= 0"));
        const AggQueryResult r = run(q);
        CHECK(r.stats.events_read == TINY_EVENTS);
        CHECK(r.stats.max_batch_events > 0);
        CHECK(r.stats.max_batch_events <=
              trace::views::detail::FoldEventBuffer::RETAIN_SLOTS);
    }

    TEST_CASE("a re-read keeps the lines the DOM parser refuses") {
        auto fx = dstd::make_unique<Fixture>();
        dftu_utils_test::TextOut text;
        text << "[\n";
        const auto line = [&](int pid, dstd::StringView name,
                              dstd::StringView args, int dur) {
            text << R"({"id":)" << pid << R"(,"name":")" << name
                 << R"(","cat":"app","pid":)" << pid << R"(,"tid":1,)"
                 << R"("ph":1,"ts":)" << BASE_TS + std::uint64_t{1000} * pid
                 << R"(,"dur":)" << dur << R"(,"args":)" << args << "}\n";
        };
        for (int i = 0; i < 90; ++i)
            line(1 + i % 3, "good", R"({"n":)" + dstd::to_string(i) + "}", 10);
        line(11, "odd", R"({"n":1e400})", 101);
        line(12, "odd\\qesc", R"({"n":1})", 102);
        line(13, "odd", R"({"n":123456789012345678901234})", 103);
        line(14, "odd", "{\"s\":\"x\xffy\"}", 104);
        line(15, "odd", "{\"s\":\"a\tb\"}", 105);
        dstd::String deep = R"({"deep":)";
        for (int i = 0; i < 1100; ++i) deep += '[';
        for (int i = 0; i < 1100; ++i) deep += ']';
        deep += "}";
        line(16, "odd", deep, 106);
        text << R"({"id":17,"name":"odd","cat":"app","pid":17,"tid":1,)"
             << R"("ph":1,"ts":)" << BASE_TS << R"(,"dur":107,"args":{"x":)"
             << "\n";
        for (int i = 0; i < 30; ++i)
            line(1 + i % 3, "good", R"({"n":)" + dstd::to_string(i) + "}", 10);
        text << "]\n";
        fx->files.push_back(dftu_utils_test::write_gz_trace(
            fx->env.dir() / "odd.pfw.gz", text.str()));
        fx->index_dir = (fx->env.dir() / "idx_odd").str();
        build_fixture_index(*fx, std::size_t{64} << 20);

        Ask ask;
        ask.by_pid = true;
        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        q.filter = dftu_utils_test::ok(duql::Query::from_string("ts >= 0"));
        const AggQueryResult r = run(q);
        CHECK(r.stats.events_read == 126);
        CHECK(r.stats.dropped_lines == 1);
        dstd::Map<dstd::Pair<dstd::String, std::uint64_t>, double> sums;
        dstd::Map<dstd::Pair<dstd::String, std::uint64_t>, std::uint64_t>
            counts;
        for (const auto& [k, p] : r.rows) {
            const dstd::Pair<dstd::String, std::uint64_t> key(
                dstd::String(r.text(k.name)), k.pid);
            sums[key] += p.duration.sum;
            counts[key] += p.count;
        }
        const auto sum_of = [&](dstd::StringView name, std::uint64_t pid) {
            return sums[dstd::Pair<dstd::String, std::uint64_t>(name, pid)];
        };
        CHECK(counts.size() == 3 + 6);
        for (std::uint64_t pid = 1; pid <= 3; ++pid)
            CHECK(sum_of("good", pid) == 400.0);
        CHECK(sum_of("odd", 11) == 101.0);
        CHECK(sum_of("odd\\qesc", 12) == 102.0);
        CHECK(sum_of("odd", 13) == 103.0);
        CHECK(sum_of("odd", 14) == 104.0);
        CHECK(sum_of("odd", 15) == 105.0);
        CHECK(sum_of("odd", 16) == 106.0);
        CHECK(counts.count(
                  dstd::Pair<dstd::String, std::uint64_t>("odd", 17)) == 0);
    }

    TEST_CASE("a member cut inside a line neither doubles nor drops it") {
        auto fx = build(FIVE_SECONDS_US, "cut", true);
        SUBCASE("5 s windows") {
            Ask ask;
            ask.window = FIVE_SECONDS_US;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "cut 5 s window");
            CHECK(r.stats.partials_merged > 0);
            CHECK(r.stats.chunks_reread > 0);
        }
        SUBCASE("pid and tid") {
            Ask ask;
            ask.by_pid = true;
            ask.by_tid = true;
            const auto r = check(*fx, ask, FIVE_SECONDS_US, "cut pid+tid");
            CHECK(r.stats.chunks_reread > 0);
        }
        SUBCASE("file") {
            Ask ask;
            ask.by_file = true;
            check(*fx, ask, FIVE_SECONDS_US, "cut file");
        }
    }

    TEST_CASE(
        "parallel reads merge in file order, so the sums match bit for bit") {
        auto fx = build(FIVE_SECONDS_US, "five");
        Ask ask;
        ask.quantiles = true;
        AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
        q.ordered = true;
        q.workers = 1;
        const AggQueryResult serial = run(q);
        dstd::Map<Key, const trace::index::schemas::dft::agg::AggPartial*> want;
        for (const auto& [k, p] : serial.rows) want[row_key(serial, k)] = &p;
        q.workers = 0;
        for (int round = 0; round < 8; ++round) {
            const AggQueryResult got = run(q);
            REQUIRE(got.rows.size() == serial.rows.size());
            for (const auto& [k, p] : got.rows) {
                const auto it = want.find(row_key(got, k));
                REQUIRE(it != want.end());
                const dataframe::FieldStat& a = it->second->duration;
                CHECK(p.duration.sum == a.sum);
                CHECK(p.duration.cmean == a.cmean);
                CHECK(p.duration.cm2 == a.cm2);
                CHECK(p.duration.cm3 == a.cm3);
                CHECK(p.size.cm2 == it->second->size.cm2);
            }
        }
    }

    TEST_CASE("parallel reads give the serial result") {
        auto fx = build(FIVE_SECONDS_US, "five");
        Ask ask;
        ask.by_pid = true;
        ask.window = FIVE_SECONDS_US;
        ask.quantiles = true;
        const auto timed = [&](std::size_t workers, AggQueryResult& out) {
            AggQuery q = make_query(*fx, ask, FIVE_SECONDS_US);
            q.workers = workers;
            const auto t0 = dstd::steady_now();
            out = run(q);
            return std::chrono::duration<double, std::milli>(
                       dstd::steady_now() - t0)
                .count();
        };
        AggQueryResult serial, parallel;
        timed(1, serial);  // warm
        const double serial_ms = timed(1, serial);
        const double parallel_ms = timed(0, parallel);
        MESSAGE("serial ", serial_ms, " ms, parallel ", parallel_ms, " ms");
        REQUIRE(serial.rows.size() == parallel.rows.size());
        for (const auto& [k, a] : serial.rows) {
            const auto b = parallel.rows.find([&] {
                trace::AggKey key = k;
                // Ids are per result, so compare through the text.
                key.cat = parallel.strings().get_or_insert(serial.text(k.cat));
                key.name =
                    parallel.strings().get_or_insert(serial.text(k.name));
                return key;
            }());
            REQUIRE(b != parallel.rows.end());
            const trace::index::schemas::dft::agg::AggPartial& c = b->second;
            CHECK(a.count == c.count);
            CHECK(a.ts == c.ts);
            CHECK(a.te == c.te);
            CHECK(a.ts_last_start == c.ts_last_start);
            check_stat(a.duration, c.duration, "duration");
            check_stat(a.size, c.size, "size");
            CHECK(a.pids.count() == c.pids.count());
            CHECK(a.tids.count() == c.tids.count());
            CHECK(a.files.count() == c.files.count());
            CHECK(a.duration_q.count() == c.duration_q.count());
        }
        CHECK(serial.stats.partials_merged == parallel.stats.partials_merged);
        CHECK(serial.stats.partials_reread == parallel.stats.partials_reread);
        CHECK(serial.stats.events_read == parallel.stats.events_read);
    }
}
