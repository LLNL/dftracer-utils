// SPDX-License-Identifier: MIT
// Group-by and stream paths under a memory hard cap: each op spills, folds in
// smaller parts or refuses with OutOfMemory, and never ends the process.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/disk_turns.h>
#include <dataframe/string_view_put.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <small_files.h>
#include <task_result.h>
#include <testing_runtime.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <runtime/cap_wait.h>
#endif

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

struct Backend {
    Backend() { install_runtime_parallel_backend(); }
} backend;

// The heap bytes held now, after a full trim, as the base a cap adds to.
// Workers can still free a finished run's state after its result returns,
// so the base waits for them and is read until three reads in a row agree.
std::size_t heap_base() {
    default_runtime().wait_all();
    constexpr int MOST_READS = 100;
    constexpr int SAME_READS = 3;
    constexpr auto SETTLE = std::chrono::milliseconds(5);
    std::size_t last = 0;
    int same = 0;
    for (int i = 0; i < MOST_READS; ++i) {
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t now = memory::detail::backed_total();
        same = i > 0 && now == last ? same + 1 : 1;
        if (same == SAME_READS) return now;
        last = now;
        std::this_thread::sleep_for(SETTLE);
    }
    WARN_MESSAGE(false, "heap base did not settle, last read " << last);
    return last;
}

std::atomic<int> g_active{0};
std::atomic<int> g_max_active{0};

// A parallel-safe sum that counts the threads inside update at once.
struct CountThreads {
    static constexpr const char* NAME = "cap_count_threads";
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    struct State {
        std::int64_t total = 0;
    };

    static dstd::Result<dstd::UniquePtr<CountThreads>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<CountThreads>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const int now = g_active.fetch_add(1) + 1;
        int seen = g_max_active.load();
        while (now > seen && !g_max_active.compare_exchange_weak(seen, now)) {
        }
        // Long enough that two folds on two threads overlap.
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        const dstd::Span<const std::int64_t> in =
            batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
        g_active.fetch_sub(1);
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total += from.total;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

// A parallel-safe sum of the byte length of each text value.
struct TextBytes {
    static constexpr const char* NAME = "cap_text_bytes";
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    struct State {
        std::int64_t total = 0;
    };

    static dstd::Result<dstd::UniquePtr<TextBytes>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<TextBytes>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const ColumnView in = batch.arg(0);
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += static_cast<std::int64_t>(
                    in.string_at(static_cast<std::int64_t>(i)).size());
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total += from.total;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

GroupAgg udaf_agg(dstd::StringView fn, dstd::StringView column,
                  dstd::StringView out) {
    GroupAgg a;
    a.op = Agg::Udaf;
    a.fn = fn;
    a.column = column;
    a.out = out;
    return a;
}

// The sum of each Int64 or Float64 column, in column order: a check of a
// group-by's output that does not depend on its row order.
dstd::Vector<double> column_sums(const DataFrame& f) {
    dstd::Vector<double> out;
    for (const Series& c : f.columns) {
        const Series m = c.materialize();
        double total = 0;
        for (std::int64_t i = 0; i < m.length(); ++i) {
            if (m.type() == TypeId::Int64)
                total += static_cast<double>(m.data<std::int64_t>()[i]);
            else if (m.type() == TypeId::Float64)
                total += m.data<double>()[i];
        }
        out.push_back(total);
    }
    return out;
}

// Whether the int64 LIST `l` holds `rows` rows, the row `r` of `row_len(r)`
// values `value(r, j)`. Reads the buffers in place, so the check asks no
// memory. A small spill budget may join the output of pieces, so `l` is FLAT
// or CHUNKED of FLAT parts. Each part is a fresh gather, so it must use its
// whole child, from offset 0 to its end.
template <class Len, class Value>
bool list_rows_match(const Series& l, std::int64_t rows, Len&& row_len,
                     Value&& value) {
    const dftu_series* h = l.handle();
    if (h == nullptr || h->type != TypeId::List || rows < 0 ||
        h->length != rows || h->null_count != 0)
        return false;
    std::int64_t r = 0;
    auto part_matches = [&](const dftu_series* p) {
        const dftu_series* c = p ? p->child().get() : nullptr;
        if (p == nullptr || p->type != TypeId::List ||
            p->encoding != Encoding::Flat || p->null_count != 0 ||
            p->length < 0 || p->length > rows - r || c == nullptr ||
            c->type != TypeId::Int64 || c->encoding != Encoding::Flat ||
            c->null_count != 0 || c->length < 0 ||
            p->offsets.size() % sizeof(std::int32_t) != 0 ||
            p->offsets.size() / sizeof(std::int32_t) !=
                static_cast<std::size_t>(p->length) + 1 ||
            c->data.size() % sizeof(std::int64_t) != 0 ||
            c->data.size() / sizeof(std::int64_t) !=
                static_cast<std::size_t>(c->length))
            return false;
        const auto* off =
            reinterpret_cast<const std::int32_t*>(p->offsets.data());
        const auto* got = reinterpret_cast<const std::int64_t*>(c->data.data());
        if (off[0] != 0 || off[p->length] != c->length) return false;
        for (std::int64_t i = 0; i < p->length; ++i, ++r) {
            if (off[i + 1] < off[i] || off[i + 1] > c->length) return false;
            const std::int64_t len = std::int64_t{off[i + 1]} - off[i];
            if (len != row_len(r)) return false;
            for (std::int64_t j = 0; j < len; ++j)
                if (got[off[i] + j] != value(r, j)) return false;
        }
        return true;
    };
    if (h->encoding == Encoding::Flat) {
        if (!part_matches(h)) return false;
    } else if (h->encoding == Encoding::Chunked) {
        for (const dftu_nested& part : h->nested)
            if (!part_matches(part.series.get())) return false;
    } else {
        return false;
    }
    return r == rows;
}

// Runs `op` under caps of the heap base plus `start`, `start + step`, ... up
// to `last`, and stops `folds` folds after the first. Each run folds to the
// output of the run with no cap or refuses with OutOfMemory. It never ends
// the process. Returns the refused and folded counts. An eager group-by that
// went through disk was refused in memory, so it counts as refused.
template <class Op>
dstd::Pair<std::size_t, std::size_t> sweep(Op&& op, std::size_t start,
                                           std::size_t step, std::size_t last,
                                           std::size_t folds = 3) {
    auto free = op();
    REQUIRE(free.has_value());
    const dstd::Vector<double> want = column_sums(*free);
    std::size_t refused = 0;
    std::size_t folded = 0;
    // A base read while threads still hold freed pages is too high, so the
    // first room, which is too small, is tried again when it passes.
    int again = 10;
    for (std::size_t room = start; room <= last && folded < folds;
         room += step) {
        CAPTURE(room);
        const std::size_t base = heap_base();
        const std::uint64_t disk_runs = ops::group_columns_runs();
        dstd::Result<DataFrame> tight = [&] {
            const CapGuard cap(base + room);
            return op();
        }();
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        CHECK(tight->num_rows() == free->num_rows());
        const dstd::Vector<double> got = column_sums(*tight);
        REQUIRE(got.size() == want.size());
        // A sketch merged in another order rounds its last bits apart.
        for (std::size_t c = 0; c < got.size(); ++c)
            CHECK(std::fabs(got[c] - want[c]) <= 1e-9 * std::fabs(want[c]));
        if (ops::group_columns_runs() != disk_runs)
            ++refused;
        else if (refused == 0 && again-- > 0)
            room -= step;
        else
            ++folded;
    }
    return {refused, folded};
}

}  // namespace

TEST_CASE("a lazy group-by folds its partials in turn under a cap") {
    // Each worker that folds a partial takes heap pages of its own, which the
    // room the fold asked does not count, so under a cap one thread folds.
    auto reg = make_udaf<CountThreads>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t N = std::int64_t{1} << 16;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = r % 16;
        v_v[static_cast<std::size_t>(r)] = r;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    auto run = [&] {
        return default_runtime()
            .submit(frame.lazy()
                        .group_by("k", {udaf_agg(CountThreads::NAME, "v", "s"),
                                        GroupAgg{Agg::Sum, "v", "sum"}})
                        .collect(1024))
            .get();
    };

    g_max_active = 0;
    auto free = run();
    REQUIRE(free.has_value());
    // The control: with no cap the partials fold on several threads.
    if (dstd::Thread::hardware_concurrency() > 1)
        CHECK(g_max_active.load() > 1);

    g_max_active = 0;
    {
        const CapGuard cap(heap_base() + (std::size_t{1} << 30));
        auto tight = run();
        REQUIRE(tight.has_value());
        CHECK(tight->num_rows() == free->num_rows());
    }
    CHECK(g_max_active.load() == 1);
}

TEST_CASE("a lazy group-by of many long dyn names admits its name tables") {
    // Each morsel folds into a fresh partial that interns every dyn name of
    // the morsel, twice, beside its cells: with long names the tables, not
    // the groups, are most of what a partial holds.
    constexpr std::int64_t N = std::int64_t{1} << 12;
    constexpr std::size_t NAMES = 512;
    constexpr std::size_t NAME_BYTES = 4096;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_x(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = r % 16;
        v_x[static_cast<std::size_t>(r)] = static_cast<double>(r % 7);
    }
    dstd::Vector<dstd::String> names{"k"};
    for (std::size_t i = 0; i < NAMES; ++i) {
        dstd::String name("arg.");
        name.append(NAME_BYTES, static_cast<char>('a' + i % 26));
        for (std::size_t d = i;; d /= 10) {
            name += static_cast<char>('0' + d % 10);
            if (d < 10) break;
        }
        names.push_back(std::move(name));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings(names);
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    const Series x = Series::flat_f64(v_x.data(), N);
    for (std::size_t i = 0; i < NAMES; ++i) frame.columns.push_back(x.share());
    auto collect = [&] {
        const dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        const dstd::Vector<AggDynSpec> dyn{{AggOp::Sum, 0.0, "s_"}};
        const dstd::Vector<dstd::String> keys{"k"};
        return default_runtime()
            .submit(frame.lazy().group_by(keys, aggs, dyn, "arg.").collect(64))
            .get();
    };
    const auto [refused, folded] =
        sweep(collect, std::size_t{16} << 20, std::size_t{16} << 20,
              std::size_t{512} << 20);
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a fold's bound counts a fresh state and its dyn name table") {
    // A morsel folds into a fresh partial: its empty arrays, and each dyn
    // name it interns twice, are there before its first group.
    const dstd::Vector<AggSpec> specs{{AggOp::Count, -1, "n"}};
    AggStatePtr plain = agg_new(specs);
    CHECK(spill::fold_bytes(*plain, 0, {}, {}, 0, 0) > 0);
    AggStatePtr dyn = agg_new(specs, {{AggOp::Sum, 0.0, "s_"}});
    constexpr std::size_t NAMES = 100;
    constexpr std::size_t NAME_BYTES = NAMES * 1000;
    const std::size_t none = spill::fold_bytes(*dyn, 0, {}, {}, 0, 0);
    const std::size_t named =
        spill::fold_bytes(*dyn, 0, {}, {}, NAMES, NAME_BYTES);
    CHECK(named >= none + 2 * NAME_BYTES);
}

namespace {

// A parallel-safe UDAF whose state is 256 bytes a group: the first slot sums.
struct WideState {
    static constexpr const char* NAME = "cap_wide_state";
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    struct State {
        std::int64_t slots[32] = {};
    };

    static dstd::Result<dstd::UniquePtr<WideState>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<WideState>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const dstd::Span<const std::int64_t> in =
            batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->slots[0] += in[static_cast<std::size_t>(i)];
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.slots[0] += from.slots[0];
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->slots[0]);
        return Column::from_int64(std::move(out));
    }
};

}  // namespace

TEST_CASE("a lazy group-by of a wide UDAF state admits each fold") {
    // Every row is a new group, so each partial holds a 256-byte UDAF state a
    // row beside the built-in sums: a cap spills, folds in parts or refuses.
    auto reg = make_udaf<WideState>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t N = std::int64_t{1} << 17;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = (r * 7919) % N;
        v_v[static_cast<std::size_t>(r)] = r % 13;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    auto collect = [&] {
        return default_runtime()
            .submit(frame.lazy()
                        .group_by("k", {udaf_agg(WideState::NAME, "v", "w"),
                                        GroupAgg{Agg::Sum, "v", "sum"}})
                        .collect(4096))
            .get();
    };
    // The result alone holds 3 MiB, so the first room refuses each run. The
    // next can fit a run whose threads spill early.
    const auto [refused, folded] =
        sweep(collect, std::size_t{2} << 20, std::size_t{2} << 20,
              std::size_t{1} << 30, 6);
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("an eager group-by of a wide UDAF state admits each fold") {
    // Every row is a new group, so the fold holds a 256-byte UDAF state a row
    // beside the built-in sums. A cap folds or refuses.
    auto reg = make_udaf<WideState>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t N = std::int64_t{1} << 17;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = (r * 7919) % N;
        v_v[static_cast<std::size_t>(r)] = r % 13;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    const dstd::Vector<GroupAgg> aggs{udaf_agg(WideState::NAME, "v", "w"),
                                      GroupAgg{Agg::Sum, "v", "sum"}};
    auto group = [&] { return frame.group_by("k", aggs); };
    const auto [refused, folded] =
        sweep(group, std::size_t{4} << 20, std::size_t{4} << 20,
              std::size_t{1} << 30);
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("an eager sketch quantile whose sketches grow admits each fold") {
    // Each late group takes a sketch of 1 and one of 1e15, so its store grows
    // to nearly all its bins: past the one-value sketch the hash route counts.
    constexpr std::int64_t FEW = std::int64_t{1} << 14;
    constexpr std::int64_t LATE_GROUPS = std::int64_t{1} << 15;
    constexpr std::int64_t N = FEW + 2 * LATE_GROUPS;
    auto cell = [](double v) {
        DDSketch sk;
        sk.add(v);
        const auto bytes = sk.serialize();
        return dstd::base64_encode(bytes.data(), bytes.size());
    };
    const dstd::String low = cell(1.0);
    const dstd::String high = cell(1e15);
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<dstd::StringView> v_s(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        const std::int64_t late = r - FEW;
        v_k[i] = r < FEW ? r % 16 : FEW + late % LATE_GROUPS;
        v_s[i] = dstd::StringView(r < FEW || late < LATE_GROUPS ? low : high);
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "s"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::strings(
        dstd::Span<const dstd::StringView>(v_s.data(), v_s.size())));
    const dstd::Vector<GroupAgg> aggs{
        GroupAgg{Agg::SketchQuantile, "s", "q_s", 0.5}};
    auto group = [&] { return frame.group_by("k", aggs); };
    const auto [refused, folded] =
        sweep(group, std::size_t{8} << 20, std::size_t{16} << 20,
              std::size_t{1} << 30);
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a fold reads a dictionary of decimals as their values") {
    // A cast keeps a dictionary a dictionary: its child becomes Float64, and
    // the fold, which reads a Float64 value column as its rows' doubles, must
    // see the rows, not the codes.
    constexpr std::int64_t N = 1000;
    constexpr std::int64_t VALUES = 4;
    auto* d = new dftu_series();
    d->type = TypeId::Decimal128;
    d->set_decimal(38, 2);
    d->length = VALUES;
    d->data = new_buffer(static_cast<std::size_t>(VALUES) * 16);
    std::uint8_t* at = writable(d->data);
    for (std::int64_t v = 0; v < VALUES; ++v) {
        const std::int64_t lo = (v + 1) * 100;
        const std::int64_t hi = 0;
        std::memcpy(at + v * 16, &lo, 8);
        std::memcpy(at + v * 16 + 8, &hi, 8);
    }
    dstd::Vector<std::int32_t> codes(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> want(10, 0.0);
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        codes[i] = static_cast<std::int32_t>(r % VALUES);
        v_k[i] = r % 10;
        want[static_cast<std::size_t>(r % 10)] +=
            static_cast<double>(r % VALUES + 1);
    }
    Series dict = Series::flat(TypeId::Int32, codes.data(), N, nullptr);
    dftu_series* h = dict.handle();
    h->type = TypeId::Decimal128;
    h->set_decimal(38, 2);
    h->encoding = Encoding::Dictionary;
    h->set_child(adopt_series(d));
    const Series k = Series::flat_i64(v_k.data(), N);

    AggStatePtr st = agg_new({{AggOp::Sum, 0, "s"}});
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> values{&dict};
    REQUIRE(agg_accumulate(*st, keys, values).has_value());
    const DataFrame out = agg_finalize(*st, "k");
    REQUIRE(out.num_rows() == 10);
    const Series key = out.column("k").materialize();
    const Series sum = out.column("s").materialize();
    REQUIRE(sum.type() == TypeId::Float64);
    for (std::int64_t g = 0; g < 10; ++g) {
        CAPTURE(g);
        const auto kv = static_cast<std::size_t>(key.data<std::int64_t>()[g]);
        CHECK(sum.data<double>()[g] == doctest::Approx(want[kv]));
    }
}

TEST_CASE("a chunk fold of a decimal value admits its float copy") {
    // collect_group_state feeds each chunk to agg_accumulate_chunk, which
    // casts a Decimal value to a Float64 copy of the chunk before it folds.
    constexpr std::int64_t N = std::int64_t{1} << 21;
    auto* d = new dftu_series();
    d->type = TypeId::Decimal128;
    d->set_decimal(38, 2);
    d->length = N;
    d->data = new_buffer(static_cast<std::size_t>(N) * 16);
    std::uint8_t* at = writable(d->data);
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = r % 1024;
        const std::int64_t lo = r % 1000;
        const std::int64_t hi = 0;
        std::memcpy(at + r * 16, &lo, 8);
        std::memcpy(at + r * 16 + 8, &hi, 8);
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "d"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series{d});
    auto fold = [&]() -> dstd::Result<DataFrame> {
        auto st = default_runtime()
                      .submit(frame.lazy().collect_group_state(
                          {"k"}, {GroupAgg{Agg::Sum, "d", "s"}}, {}, {}, N))
                      .get();
        if (!st) return st.error();
        return agg_finalize(**st, "k");
    };
    const auto [refused, folded] =
        sweep(fold, std::size_t{2} << 20, std::size_t{2} << 20,
              std::size_t{256} << 20);
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a lazy duplicate flag sorts its rows when a fold is refused") {
    // A struct key with long field names is far wider than its values. When
    // the room cannot fold the counts, the flags come from a sort of the
    // spooled rows instead of an OutOfMemory.
    constexpr std::int64_t N = std::int64_t{1} << 17;
    constexpr std::size_t FIELDS = 8;
    constexpr std::size_t NAME_BYTES = 128;
    dstd::Vector<dstd::Vector<std::int64_t>> cols(FIELDS);
    dstd::Vector<dstd::String> names;
    dstd::Vector<Series> children;
    for (std::size_t f = 0; f < FIELDS; ++f) {
        dstd::String name(NAME_BYTES, 'f');
        name[0] = static_cast<char>('a' + f);
        names.push_back(std::move(name));
        cols[f].resize(static_cast<std::size_t>(N));
        for (std::int64_t r = 0; r < N; ++r)
            cols[f][static_cast<std::size_t>(r)] =
                r % 2 == 0 ? r : r - 1 + static_cast<std::int64_t>(f);
        children.push_back(Series::flat_i64(cols[f].data(), N));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"s"});
    frame.columns.push_back(Series::structs(names, std::move(children)));
    for (const bool unique : {false, true}) {
        CAPTURE(unique);
        auto collect = [&] {
            LazyFrame lazy = frame.lazy();
            LazyFrame flags = unique ? lazy.is_unique() : lazy.is_duplicated();
            return default_runtime().submit(flags.collect(16384)).get();
        };
        auto free = collect();
        REQUIRE(free.has_value());
        const Series want = free->columns[0].materialize();
        // A low room refuses, and the last room folds by the sort.
        for (const std::size_t mib : {16, 64, 192}) {
            CAPTURE(mib);
            const std::size_t base = heap_base();
            dstd::Result<DataFrame> tight = [&] {
                const CapGuard cap(base + (mib << 20));
                return collect();
            }();
            if (mib < 192 && !tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                continue;
            }
            REQUIRE(tight.has_value());
            REQUIRE(tight->num_rows() == N);
            const Series got = tight->columns[0].materialize();
            std::int64_t diff = 0;
            const std::uint8_t* a = got.data<std::uint8_t>();
            const std::uint8_t* b = want.data<std::uint8_t>();
            for (std::int64_t r = 0; r < N; ++r)
                diff += got.is_null(r) != want.is_null(r) ||
                        ((a[r >> 3] ^ b[r >> 3]) >> (r & 7) & 1) != 0;
            CHECK(diff == 0);
        }
    }
}

TEST_CASE("a lazy filter over dictionary text asks room for its kept rows") {
    // A filter keeps about half the rows of a dictionary of long values. The
    // kept copy, one value a row, is admitted at the kept rows' size, not at
    // the whole morsel's, so a low room still folds.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t VALUES = 8;
    constexpr std::size_t VALUE_BYTES = 4096;
    dstd::String text(static_cast<std::size_t>(VALUES) * VALUE_BYTES, 'x');
    dstd::Vector<dstd::StringView> v_d;
    for (std::int64_t d = 0; d < VALUES; ++d) {
        text[static_cast<std::size_t>(d) * VALUE_BYTES] =
            static_cast<char>('a' + d);
        v_d.push_back(dstd::StringView(
            text.data() + static_cast<std::size_t>(d) * VALUE_BYTES,
            VALUE_BYTES));
    }
    dstd::Vector<std::int32_t> v_c(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_c[i] = static_cast<std::int32_t>(r % VALUES);
        v_k[i] = r % 64;
        v_w[i] = static_cast<double>(r % 100) / 100.0;
    }
    Series words = Series::flat(TypeId::Int32, v_c.data(), N, nullptr);
    {
        Series dict = Series::strings(
            dstd::Span<const dstd::StringView>(v_d.data(), v_d.size()));
        dftu_series* h = words.handle();
        h->type = TypeId::String;
        h->params = TypeParams{};
        h->encoding = Encoding::Dictionary;
        h->set_child(adopt_series(dict.release()));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "s", "w"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(words.share());
    frame.columns.push_back(Series::flat_f64(v_w.data(), N));
    auto run = [&] {
        const Scalar at{dataframe::detail::expr_scalar_d(0.5)};
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::Last, "s", "last_s"});
        aggs.push_back(GroupAgg{Agg::Sum, "w", "sum_w"});
        const LazyFrame plan = frame.lazy()
                                   .filter(expr_cmp(CmpOp::Lt, col(2), at))
                                   .group_by("k", std::move(aggs));
        return default_runtime().submit(plan.collect(16384)).get();
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{16} << 20, std::size_t{16} << 20,
              std::size_t{3} << 30, 1);
    // Every morsel in flight once asked for its copy, so the first fold
    // came past 2 GiB of room.
    CHECK(folded == 1);
    CHECK(refused <= 16);
}

TEST_CASE("a lazy pivot of long text admits its copies") {
    // The pivot joins, cuts and widens its sorted cells. Under a hard cap
    // each copy is asked first, so a run gives the free run's cells or
    // refuses with OutOfMemory.
    constexpr std::int64_t N = std::int64_t{1} << 13;
    constexpr std::size_t VALUE_BYTES = 16384;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_p(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = r % 1024;
        v_p[i] = dstd::String(1, static_cast<char>('a' + r % 4));
        v_v[i] = dstd::String(VALUE_BYTES, static_cast<char>('a' + r % 26));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "p", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::strings(v_p));
    frame.columns.push_back(Series::strings(v_v));
    for (const char* agg : {"first", "count"}) {
        CAPTURE(agg);
        auto run = [&] {
            return default_runtime()
                .submit(frame.lazy().pivot("k", "p", "v", agg).collect(4096))
                .get();
        };
        auto free = run();
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == 1024);
        std::size_t refused = 0;
        std::size_t folded = 0;
        for (std::size_t room = std::size_t{8} << 20;
             room <= (std::size_t{1} << 30) && folded < 3;
             room += std::size_t{16} << 20) {
            CAPTURE(room);
            const std::size_t base = heap_base();
            dstd::Result<DataFrame> tight = [&] {
                const CapGuard cap(base + room);
                return run();
            }();
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                ++refused;
                continue;
            }
            ++folded;
            REQUIRE(tight->num_rows() == free->num_rows());
            REQUIRE(tight->columns.size() == free->columns.size());
            std::int64_t diff = 0;
            for (std::size_t c = 0; c < free->columns.size(); ++c) {
                const Series a = tight->columns[c].materialize();
                const Series b = free->columns[c].materialize();
                for (std::int64_t r = 0; r < b.length(); ++r) {
                    if (b.type() == TypeId::Int64)
                        diff += a.data<std::int64_t>()[r] !=
                                b.data<std::int64_t>()[r];
                    else
                        diff += a.string_at(r) != b.string_at(r);
                }
            }
            CHECK(diff == 0);
        }
        CHECK(folded > 0);
        CHECK(refused > 0);
    }
}

TEST_CASE("a lazy pivot of sparse fixed lists and long text keys admits it") {
    // Each key has one cell of four, so the pivot builds child indexes for
    // the missing cells of a fixed list. Long text keys fill its key table.
    // Under a hard cap a run gives the free run's cells or refuses with
    // OutOfMemory.
    constexpr std::int64_t N = std::int64_t{1} << 13;
    constexpr std::int64_t WIDTH = 256;
    constexpr std::int64_t PIVOTS = 4;
    constexpr std::size_t KEY_BYTES = 2048;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_text(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_p(static_cast<std::size_t>(N));
    dstd::Vector<dstd::Vector<std::int64_t>> v_list(
        static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = r;
        v_text[i] = dstd::String(KEY_BYTES, 'k');
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            v_text[i][static_cast<std::size_t>(j)] =
                static_cast<char>('0' + d % 10);
        v_p[i] = dstd::String(1, static_cast<char>('a' + r % PIVOTS));
        v_list[i].assign(static_cast<std::size_t>(WIDTH), r);
        v_v[i] = r;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "text", "p", "list", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::strings(v_text));
    frame.columns.push_back(Series::strings(v_p));
    frame.columns.push_back(test_types::make_fixed_size_list_i64(v_list));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    v_text.clear();
    v_list.clear();
    // Whether two columns hold the same cells: nulls, Int64 values, text and
    // the values of each fixed list row.
    auto same = [](const Series& x, const Series& y) {
        const Series a = x.materialize();
        const Series b = y.materialize();
        if (a.type() != b.type() || a.length() != b.length()) return false;
        if (a.type() == TypeId::FixedSizeList) {
            const Series ca = a.child(0).materialize();
            const Series cb = b.child(0).materialize();
            for (std::int64_t r = 0; r < a.length(); ++r) {
                if (a.is_null(r) != b.is_null(r)) return false;
                if (a.is_null(r)) continue;
                for (std::int64_t j = r * WIDTH; j < (r + 1) * WIDTH; ++j)
                    if (ca.data<std::int64_t>()[j] !=
                        cb.data<std::int64_t>()[j])
                        return false;
            }
            return true;
        }
        for (std::int64_t r = 0; r < a.length(); ++r) {
            if (a.is_null(r) != b.is_null(r)) return false;
            if (a.is_null(r)) continue;
            if (a.type() == TypeId::Int64
                    ? a.data<std::int64_t>()[r] != b.data<std::int64_t>()[r]
                    : a.string_at(r) != b.string_at(r))
                return false;
        }
        return true;
    };
    struct Case {
        const char* name;
        const char* index;
        const char* value;
    };
    for (const Case c : {Case{"sparse fixed lists", "k", "list"},
                         Case{"long text keys", "text", "v"}}) {
        CAPTURE(c.name);
        auto run = [&] {
            return default_runtime()
                .submit(frame.lazy()
                            .pivot(c.index, "p", c.value, "first")
                            .collect(4096))
                .get();
        };
        auto free = run();
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == N);
        std::size_t refused = 0;
        std::size_t folded = 0;
        for (std::size_t room = std::size_t{8} << 20;
             room <= (std::size_t{1} << 30) && folded < 3;
             room += std::size_t{16} << 20) {
            CAPTURE(room);
            const std::size_t base = heap_base();
            dstd::Result<DataFrame> tight = [&] {
                const CapGuard cap(base + room);
                return run();
            }();
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                ++refused;
                continue;
            }
            ++folded;
            REQUIRE(tight->num_rows() == free->num_rows());
            REQUIRE(tight->columns.size() == free->columns.size());
            for (std::size_t col = 0; col < free->columns.size(); ++col)
                CHECK(same(tight->columns[col], free->columns[col]));
        }
        CHECK(folded > 0);
        CHECK(refused > 0);
    }
}

TEST_CASE("a lazy group-by of a wide struct admits its slices") {
    // A struct slice is gathered FLAT. A fold that cuts a morsel the room
    // cannot take in halves asks for each half's copy first.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::size_t VALUE_BYTES = 1024;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_w(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_t(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = r % 64;
        v_w[i] = r;
        v_t[i] = dstd::String(VALUE_BYTES, static_cast<char>('a' + r % 26));
    }
    dstd::Vector<Series> fields;
    fields.push_back(Series::strings(v_t));
    fields.push_back(Series::flat_i64(v_w.data(), N));
    const dstd::Vector<dstd::String> names{"t", "w"};
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "s"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::structs(names, std::move(fields)));
    auto run = [&] {
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::First, "s", "first_s"});
        aggs.push_back(GroupAgg{Agg::Count, "k", "n"});
        return default_runtime()
            .submit(frame.lazy().group_by("k", std::move(aggs)).collect(N))
            .get();
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{16} << 20, std::size_t{16} << 20,
              std::size_t{2} << 30, 2);
    CHECK(folded > 0);
    CHECK(refused > 0);
}

TEST_CASE("a lazy UDAF over dictionary text admits its argument copy") {
    // A UDAF reads its arguments FLAT: a dictionary of long values made FLAT
    // takes one value a row, asked first under a hard cap.
    auto reg = make_udaf<TextBytes>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t VALUES = 8;
    constexpr std::size_t VALUE_BYTES = 4096;
    dstd::String text(static_cast<std::size_t>(VALUES) * VALUE_BYTES, 'x');
    dstd::Vector<dstd::StringView> v_d;
    for (std::int64_t d = 0; d < VALUES; ++d)
        v_d.push_back(dstd::StringView(
            text.data() + static_cast<std::size_t>(d) * VALUE_BYTES,
            VALUE_BYTES));
    dstd::Vector<std::int32_t> v_c(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_c[static_cast<std::size_t>(r)] =
            static_cast<std::int32_t>(r % VALUES);
        v_k[static_cast<std::size_t>(r)] = r % 64;
    }
    Series words = Series::flat(TypeId::Int32, v_c.data(), N, nullptr);
    {
        Series dict = Series::strings(
            dstd::Span<const dstd::StringView>(v_d.data(), v_d.size()));
        dftu_series* h = words.handle();
        h->type = TypeId::String;
        h->params = TypeParams{};
        h->encoding = Encoding::Dictionary;
        h->set_child(adopt_series(dict.release()));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "s"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(words.share());
    auto run = [&] {
        return default_runtime()
            .submit(frame.lazy()
                        .group_by("k", {udaf_agg(TextBytes::NAME, "s", "b")})
                        .collect(65536))
            .get();
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{16} << 20, std::size_t{32} << 20,
              std::size_t{3} << 30, 2);
    CHECK(folded > 0);
    // One morsel made FLAT takes 256 MiB. The rows are cut to fit, so the
    // fourth step, with 112 MiB, has the answer.
    CHECK(refused <= 3);
}

TEST_CASE("a named percentile read back fits a small spare room") {
    // A named percentile writes a few bytes a sketch and reads back a whole
    // one. With the cap's spare room cut to 8 MiB, a read back that counts
    // too little of that growth ends the process.
    struct SpareGuard {
        SpareGuard() { memory::detail::set_fallible_reserve_max(8 << 20); }
        ~SpareGuard() { memory::detail::set_fallible_reserve_max(64 << 20); }
    } spare;
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::int64_t KEYS_N = N / 2;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_x(static_cast<std::size_t>(N));
    dstd::Vector<double> v_y(static_cast<std::size_t>(N));
    std::uint64_t s = 5;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = static_cast<std::int64_t>((s >> 20) % KEYS_N);
        v_x[i] = static_cast<double>(s >> 11) * 0x1p-53;
        v_y[i] = static_cast<double>((s >> 7) & 0xffff);
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "arg.x", "arg.y"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_f64(v_x.data(), N));
    frame.columns.push_back(Series::flat_f64(v_y.data(), N));
    auto run = [&] {
        dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        dstd::Vector<AggDynSpec> dyn{{AggOp::Pct, 0.5, "p_"}};
        const dstd::Vector<dstd::String> keys{"k"};
        const LazyFrame plan = frame.lazy().group_by(keys, aggs, dyn, "arg.");
        return default_runtime().submit(plan.collect(16384)).get();
    };
    auto free = run();
    REQUIRE(free.has_value());
    const dstd::Vector<double> want = column_sums(*free);
    std::size_t spilled = 0;
    for (std::size_t room = std::size_t{8} << 20;
         room <= (std::size_t{1} << 30) && spilled == 0;
         room += std::size_t{8} << 20) {
        CAPTURE(room);
        const std::size_t base = heap_base();
        const std::uint64_t spills = lazy_internal::group_by_spills();
        dstd::Result<DataFrame> tight = [&] {
            const CapGuard cap(base + room);
            return run();
        }();
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        const dstd::Vector<double> got = column_sums(*tight);
        REQUIRE(got.size() == want.size());
        for (std::size_t c = 0; c < got.size(); ++c)
            CHECK(std::fabs(got[c] - want[c]) <= 1e-9 * std::fabs(want[c]));
        spilled += lazy_internal::group_by_spills() != spills ? 1 : 0;
    }
    CHECK(spilled > 0);
}

TEST_CASE("a lazy filter that keeps one long value asks room for all of it") {
    // One value holds nearly all of a text column's bytes. The kept rows'
    // copy is asked at the column's whole size, not at a mean row a row.
    constexpr std::int64_t N = std::int64_t{1} << 16;
    constexpr std::size_t LONG_BYTES = std::size_t{96} << 20;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_t(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = r % 64;
        v_w[i] = r % 2 == 0 ? 0.0 : 1.0;
        v_t[i] = dstd::String(8, static_cast<char>('a' + r % 26));
    }
    v_t[0] = dstd::String(LONG_BYTES, 'z');
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "t", "w"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::strings(v_t));
    frame.columns.push_back(Series::flat_f64(v_w.data(), N));
    v_t.clear();
    // Group 0 keeps row 0 first, so its first_t is the long value.
    std::size_t long_kept = 0;
    std::size_t results = 0;
    auto run = [&] {
        const Scalar at{dataframe::detail::expr_scalar_d(0.5)};
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::First, "t", "first_t"});
        aggs.push_back(GroupAgg{Agg::Count, "k", "n"});
        const LazyFrame plan = frame.lazy()
                                   .filter(expr_cmp(CmpOp::Lt, col(2), at))
                                   .group_by("k", std::move(aggs));
        auto out = default_runtime().submit(plan.collect(N)).get();
        if (out) {
            ++results;
            const Series k = out->column("k").materialize();
            const Series t = out->column("first_t");
            for (std::int64_t r = 0; r < k.length(); ++r)
                if (k.data<std::int64_t>()[r] == 0) {
                    const dstd::StringView v = t.string_at(r);
                    long_kept +=
                        v.size() == LONG_BYTES && v.find_first_not_of('z') ==
                                                      dstd::StringView::npos
                            ? 1
                            : 0;
                }
        }
        return out;
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{16} << 20, std::size_t{16} << 20,
              std::size_t{2} << 30, 2);
    CHECK(folded > 0);
    CHECK(refused > 0);
    CHECK(long_kept == results);
}

TEST_CASE("a lazy take that repeats a long list row asks room for each copy") {
    // Row 0 holds a list of 2^22 values. The take repeats it 16 times, so the
    // gather copies 16 times its children.
    constexpr std::int64_t N = 64;
    constexpr std::int32_t LONG_ROW = std::int32_t{1} << 22;
    constexpr std::int64_t REPEATS = 16;
    dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(N) + 1);
    offs[0] = 0;
    for (std::int64_t r = 0; r < N; ++r)
        offs[static_cast<std::size_t>(r) + 1] =
            offs[static_cast<std::size_t>(r)] + (r == 0 ? LONG_ROW : 1);
    const auto children = static_cast<std::size_t>(offs.back());
    dstd::Vector<std::int64_t> vals(children);
    for (std::size_t i = 0; i < children; ++i)
        vals[i] = static_cast<std::int64_t>(i);
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) v_k[static_cast<std::size_t>(r)] = r;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "l"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::list(
        offs,
        Series::flat_i64(vals.data(), static_cast<std::int64_t>(children))));
    vals.clear();
    // Each result holds the long row REPEATS times, then row 1, whole.
    std::size_t whole = 0;
    std::size_t results = 0;
    auto run = [&] {
        dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(REPEATS), 0);
        idx.push_back(1);
        const LazyFrame plan = frame.lazy().take(std::move(idx));
        auto out = default_runtime().submit(plan.collect(N)).get();
        if (out) {
            ++results;
            const bool ok = list_rows_match(
                out->column("l"), REPEATS + 1,
                [&](std::int64_t r) {
                    return r < REPEATS ? std::int64_t{LONG_ROW} : 1;
                },
                [&](std::int64_t r, std::int64_t j) {
                    return r < REPEATS ? j : std::int64_t{LONG_ROW};
                });
            whole += ok ? 1 : 0;
        }
        return out;
    };
    // Two sweeps share the 64 MiB steps, as each run copies half a GiB.
    std::size_t start = 0;
    SUBCASE("rooms from 32 MiB") { start = std::size_t{32} << 20; }
    SUBCASE("rooms from 96 MiB") { start = std::size_t{96} << 20; }
    REQUIRE(start > 0);
    const auto [refused, folded] =
        sweep(run, start, std::size_t{128} << 20, std::size_t{3} << 30, 1);
    CHECK(refused > 0);
    CHECK(folded > 0);
    CHECK(whole == results);
}

TEST_CASE("a lazy take of a list over a constant chunk asks room for it") {
    // Row 0 holds two values, and each later row two values of one CONSTANT
    // chunk of 2^22. Row 0 and the last row taken in turn read both chunks;
    // each copy asks its room or refuses.
    constexpr std::int64_t HEAD = 2;
    constexpr std::int64_t BIG = std::int64_t{1} << 22;
    constexpr std::int64_t N = 1 + BIG / HEAD;
    constexpr std::int64_t REPEATS = 64;
    constexpr std::int64_t FILL = 7;
    dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(N) + 1);
    for (std::int64_t r = 0; r <= N; ++r)
        offs[static_cast<std::size_t>(r)] = static_cast<std::int32_t>(r * HEAD);
    const dstd::Vector<std::int64_t> head{10, 11};
    Series big = Series::flat_i64(&FILL, 1);
    big.handle()->encoding = Encoding::Constant;
    big.handle()->length = BIG;
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    chunks.push_back(
        adopt_series(Series::flat_i64(head.data(), HEAD).release()));
    chunks.push_back(adopt_series(big.release()));
    Series child{make_chunked(std::move(chunks))};
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"l"});
    frame.columns.push_back(Series::list(offs, std::move(child)));
    REQUIRE(frame.columns[0].handle()->child()->encoding == Encoding::Chunked);
    // A gather may join the child whole, the CONSTANT chunk expanded, so the
    // take asks at least that much.
    CHECK(spill::take_bytes(frame.columns[0], REPEATS, N) >=
          static_cast<std::size_t>(BIG) * sizeof(std::int64_t));
    std::size_t whole = 0;
    std::size_t results = 0;
    auto run = [&] {
        dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(REPEATS));
        for (std::size_t i = 0; i < idx.size(); ++i)
            idx[i] = i % 2 == 0 ? 0 : N - 1;
        const LazyFrame plan = frame.lazy().take(std::move(idx));
        auto out = default_runtime().submit(plan.collect(REPEATS)).get();
        if (out) {
            ++results;
            const bool ok = list_rows_match(
                out->column("l"), REPEATS, [&](std::int64_t) { return HEAD; },
                [&](std::int64_t r, std::int64_t j) {
                    return r % 2 == 0 ? head[static_cast<std::size_t>(j)]
                                      : FILL;
                });
            whole += ok ? 1 : 0;
        }
        return out;
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{1} << 20, std::size_t{4} << 20,
              std::size_t{1} << 30, 1);
    CHECK(refused > 0);
    CHECK(folded > 0);
    CHECK(whole == results);
}

TEST_CASE("the list check reads a chunked list part by part") {
    // Rows {0}, {1, 2} in one part and {3} in the next.
    const dstd::Vector<std::int64_t> a{0, 1, 2};
    const dstd::Vector<std::int64_t> b{3};
    const dstd::Vector<std::int32_t> a_offs{0, 1, 3};
    const dstd::Vector<std::int32_t> b_offs{0, 1};
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    parts.push_back(adopt_series(
        Series::list(a_offs, Series::flat_i64(
                                 a.data(), static_cast<std::int64_t>(a.size())))
            .release()));
    parts.push_back(adopt_series(
        Series::list(b_offs, Series::flat_i64(
                                 b.data(), static_cast<std::int64_t>(b.size())))
            .release()));
    const Series l{make_chunked(std::move(parts))};
    REQUIRE(l.handle()->encoding == Encoding::Chunked);
    constexpr std::int64_t ROWS = 3;
    const std::int64_t starts[ROWS + 1] = {0, 1, 3, 4};
    auto len = [&](std::int64_t r) { return starts[r + 1] - starts[r]; };
    auto value = [&](std::int64_t r, std::int64_t j) { return starts[r] + j; };
    CHECK(list_rows_match(l, ROWS, len, value));
    CHECK_FALSE(list_rows_match(l, ROWS - 1, len, value));
    CHECK_FALSE(list_rows_match(
        l, ROWS, len,
        [&](std::int64_t r, std::int64_t j) { return value(r, j) + 1; }));
}

TEST_CASE("a lazy filter of a long bool list asks room for its child index") {
    // Row 0 holds 2^26 bool values in 8 MiB of bits. The filter keeps it, and
    // its gather builds an 8 B index for each child value, 64 times the bits.
    constexpr std::int64_t N = 64;
    constexpr std::int32_t LONG_ROW = std::int32_t{1} << 26;
    constexpr std::int64_t EVERY = 3;
    dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(N) + 1);
    offs[0] = 0;
    for (std::int64_t r = 0; r < N; ++r)
        offs[static_cast<std::size_t>(r) + 1] =
            offs[static_cast<std::size_t>(r)] + (r == 0 ? LONG_ROW : 1);
    const auto children = static_cast<std::int64_t>(offs.back());
    dstd::Vector<std::uint8_t> bits(
        static_cast<std::size_t>((children + 7) / 8), 0);
    for (std::int64_t i = 0; i < children; ++i)
        if (i % EVERY == 0)
            bits[static_cast<std::size_t>(i / 8)] |=
                static_cast<std::uint8_t>(1u << (i % 8));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r)
        v_w[static_cast<std::size_t>(r)] = r % 2 == 0 ? 0.0 : 1.0;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"l", "w"});
    frame.columns.push_back(Series::list(
        offs, Series::flat(TypeId::Bool, bits.data(), children, nullptr)));
    frame.columns.push_back(Series::flat_f64(v_w.data(), N));
    bits.clear();
    std::size_t whole = 0;
    std::size_t results = 0;
    auto run = [&] {
        const Scalar at{dataframe::detail::expr_scalar_d(0.5)};
        const LazyFrame plan =
            frame.lazy().filter(expr_cmp(CmpOp::Lt, col(1), at));
        auto out = default_runtime().submit(plan.collect(N)).get();
        if (out) {
            ++results;
            // Row 0 is the first kept row. Read its bits in place.
            const Series l = out->column("l");
            const dftu_series* h = l.handle();
            const dftu_series* p = h;
            if (h != nullptr && h->encoding == Encoding::Chunked &&
                !h->nested.empty())
                p = h->nested.front().series.get();
            const dftu_series* c = p ? p->child().get() : nullptr;
            bool ok = h != nullptr && h->length == N / 2 && p != nullptr &&
                      p->type == TypeId::List &&
                      p->encoding == Encoding::Flat && p->length > 0 &&
                      c != nullptr && c->type == TypeId::Bool &&
                      c->encoding == Encoding::Flat && c->null_count == 0;
            const auto* off =
                ok ? reinterpret_cast<const std::int32_t*>(p->offsets.data())
                   : nullptr;
            ok = ok && off[0] == 0 && off[1] == LONG_ROW &&
                 c->length >= LONG_ROW &&
                 c->data.size() >= static_cast<std::size_t>(LONG_ROW) / 8;
            const auto* got = ok ? c->data.data() : nullptr;
            for (std::int64_t i = 0; ok && i < LONG_ROW; ++i)
                ok = (((got[i / 8] >> (i % 8)) & 1) != 0) == (i % EVERY == 0);
            whole += ok ? 1 : 0;
        }
        return out;
    };
    const auto [refused, folded] =
        sweep(run, std::size_t{32} << 20, std::size_t{128} << 20,
              std::size_t{3} << 30, 1);
    CHECK(refused > 0);
    CHECK(folded > 0);
    CHECK(whole == results);
}

TEST_CASE("a slice asks room for the bitmaps it copies") {
    // A bool column and a column with nulls slice in place, but a bitmap that
    // does not start on a byte edge is copied, one bit a row.
    constexpr std::int64_t N = 1024;
    constexpr std::int64_t LEN = 512;
    constexpr std::size_t BITMAP = LEN / 8;
    const dstd::Vector<std::uint8_t> bits(N / 8, 0x55);
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(N), 1);
    Morsel bools;
    bools.rows = N;
    bools.columns.push_back(
        Series::flat(TypeId::Bool, bits.data(), N, nullptr));
    CHECK(lazy_internal::slice_copy_bytes(bools, LEN) == BITMAP);
    Morsel nulls;
    nulls.rows = N;
    nulls.columns.push_back(Series::flat_i64(v.data(), N, bits.data()));
    CHECK(lazy_internal::slice_copy_bytes(nulls, LEN) == BITMAP);
    Morsel plain;
    plain.rows = N;
    plain.columns.push_back(Series::flat_i64(v.data(), N));
    CHECK(lazy_internal::slice_copy_bytes(plain, LEN) == 0);
    // A text view stays shared, but its null bitmap is copied too.
    const dstd::String word = "word";
    dstd::Vector<std::uint8_t> views(static_cast<std::size_t>(N) * 16);
    for (std::int64_t i = 0; i < N; ++i)
        put_string_view(views.data() + i * 16, word, 0, 0);
    const void* bufs[1] = {word.data()};
    const std::int64_t sizes[1] = {static_cast<std::int64_t>(word.size())};
    Morsel text;
    text.rows = N;
    text.columns.push_back(Series{dftu_series_new_string_view(
        static_cast<dftu_dtype>(TypeId::String), views.data(), N, bits.data(),
        bufs, sizes, 1, nullptr, nullptr)});
    REQUIRE(text.columns[0].encoding() == Encoding::View);
    CHECK(lazy_internal::slice_copy_bytes(text, LEN) == BITMAP);
}

TEST_CASE("an in-memory slice counts each chunk and label level it repacks") {
    constexpr std::int64_t PART = 64;
    constexpr std::size_t SERIES = sizeof(dftu_series);
    constexpr std::size_t SHARE = lazy_internal::SHARE_BLOCK_BYTES;
    constexpr std::size_t PARTS = 2 * sizeof(dstd::SharedPtr<dftu_series>);
    const dstd::Vector<std::uint8_t> bits(PART / 8, 0x55);
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(PART), 1);
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    for (int k = 0; k < 2; ++k)
        parts.push_back(adopt_series(
            Series::flat(TypeId::Bool, bits.data(), PART, nullptr).release()));
    const Series chunked{make_chunked(std::move(parts))};
    REQUIRE(chunked.encoding() == Encoding::Chunked);
    // Rows 3 to 102 start off a byte in the first chunk and end off a byte in
    // the second, so both repack, and the slice builds a 2-chunk table.
    const std::size_t table =
        2 * sizeof(dftu_nested) + 3 * sizeof(std::int64_t);
    CHECK(lazy_internal::slice_repack_bytes(*chunked.handle(), 3, 100) ==
          PARTS + 3 * SERIES + 2 * SHARE + 8 + 5 + table);
    // A byte-aligned window inside one chunk shares its bits, and the one
    // chunk is copied out.
    CHECK(lazy_internal::slice_repack_bytes(*chunked.handle(), 8, 16) ==
          PARTS + 2 * SERIES + SHARE);
    // A labeled slice builds a new label list, and a label level with nulls
    // repacks its null bitmap with the column.
    Series labeled = Series::flat_i64(v.data(), PART);
    auto labels = dstd::make_shared<dftu_labels>();
    labels->levels.push_back(
        {adopt_series(Series::flat_i64(v.data(), PART, bits.data()).release()),
         dstd::String("level")});
    labeled.handle()->labels = std::move(labels);
    const std::size_t label_list =
        sizeof(dftu_labels) + SHARE + sizeof(dftu_nested) + 5;
    CHECK(lazy_internal::slice_repack_bytes(*labeled.handle(), 3, 16) ==
          2 * SERIES + SHARE + label_list + 2);
    CHECK(lazy_internal::slice_repack_bytes(*labeled.handle(), 8, 16) ==
          2 * SERIES + SHARE + label_list);
    // A slice never slices the labels of a chunk, so they cost nothing.
    dstd::Vector<dstd::SharedPtr<dftu_series>> labeled_parts;
    for (int k = 0; k < 2; ++k) {
        Series part = Series::flat_i64(v.data(), PART);
        auto part_labels = dstd::make_shared<dftu_labels>();
        part_labels->levels.push_back(
            {adopt_series(
                 Series::flat_i64(v.data(), PART, bits.data()).release()),
             dstd::String("level")});
        part.handle()->labels = std::move(part_labels);
        labeled_parts.push_back(adopt_series(part.release()));
    }
    const Series labeled_chunks{make_chunked(std::move(labeled_parts))};
    CHECK(lazy_internal::slice_repack_bytes(*labeled_chunks.handle(), 3, 16) ==
          PARTS + 2 * SERIES + SHARE);
}

TEST_CASE("an in-memory slice counts nothing for a column a take copies") {
    // A list does not slice in place, so its slice allocates nothing. A chunk
    // slice that gives up at a list part holds only the parts before it.
    constexpr std::int64_t PART = 64;
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(PART), 1);
    dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(PART) + 1);
    for (std::int64_t r = 0; r <= PART; ++r)
        offs[static_cast<std::size_t>(r)] = static_cast<std::int32_t>(r);
    const Series list = Series::list(offs, Series::flat_i64(v.data(), PART));
    REQUIRE(list.type() == TypeId::List);
    CHECK(lazy_internal::slice_repack_bytes(*list.handle(), 3, 16) == 0);
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    parts.push_back(adopt_series(Series::flat_i64(v.data(), PART).release()));
    parts.push_back(adopt_series(list.share().release()));
    const Series mixed{make_chunked(std::move(parts))};
    CHECK(lazy_internal::slice_repack_bytes(*mixed.handle(), 3, 100) ==
          2 * sizeof(dstd::SharedPtr<dftu_series>) + sizeof(dftu_series) +
              lazy_internal::SHARE_BLOCK_BYTES);
}

TEST_CASE("a capped in-memory scan asks room for its slices") {
    // Each of many short columns slices into a new series. Their room is
    // asked first, so a pool too small for it refuses the morsel.
    constexpr std::int64_t ROWS = 64;
    constexpr std::size_t COLUMNS = 4096;
    constexpr std::int64_t TAKE = 37;
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ROWS), 1);
    auto frame = dstd::make_shared<DataFrame>();
    dstd::Vector<dstd::String> names;
    for (std::size_t c = 0; c < COLUMNS; ++c) {
        dstd::String name("c");
        for (std::size_t d = c;; d /= 10) {
            name += static_cast<char>('0' + d % 10);
            if (d < 10) break;
        }
        names.push_back(std::move(name));
        frame->columns.push_back(Series::flat_i64(v.data(), ROWS));
    }
    frame->names = dstd::make_shared_strings(names);
    std::size_t need = COLUMNS * sizeof(Series);
    for (const Series& c : frame->columns)
        need += lazy_internal::slice_repack_bytes(*c.handle(), 0, TAKE);
    REQUIRE(need > COLUMNS * sizeof(dftu_series));
    // The rows of the first morsel, or -1 on a refusal. The morsel dies
    // before its pool.
    const auto scan_under = [&](std::size_t room) -> std::int64_t {
        auto pool = memory::detail::current_pool().child(
            "scan", memory::PoolKind::Scratch, memory::Limits{room});
        REQUIRE(pool);
        lazy_internal::InMemoryCursor cursor{
            dstd::SharedPtr<const DataFrame>(frame)};
        const CapGuard cap(heap_base() + (std::size_t{512} << 20));
        memory::detail::Scope scope{*pool};
        auto read = dftu_utils_test::run_here(cursor.next(TAKE));
        if (!read) {
            CHECK(read.error().condition() == dstd::Condition::OutOfMemory);
            return -1;
        }
        REQUIRE(*read);
        return (**read).rows;
    };
    CHECK(scan_under(need / 2) == -1);
    CHECK(scan_under(2 * need + (std::size_t{1} << 20)) == TAKE);
}

TEST_CASE("a join of lists of text views keeps the views shared") {
    // Each child value is a view of one 1 MiB value. A join of two lists made
    // the child FLAT, which copied the value for each view.
    constexpr std::int64_t VIEWS = 64;
    constexpr std::size_t VALUE_BYTES = std::size_t{1} << 20;
    const dstd::String blob(VALUE_BYTES, 'v');
    dstd::Vector<std::uint8_t> views(static_cast<std::size_t>(VIEWS) * 16);
    for (std::int64_t i = 0; i < VIEWS; ++i)
        put_string_view(views.data() + i * 16, blob, 0, 0);
    const void* bufs[1] = {blob.data()};
    const std::int64_t sizes[1] = {static_cast<std::int64_t>(VALUE_BYTES)};
    Series child{dftu_series_new_string_view(
        static_cast<dftu_dtype>(TypeId::String), views.data(), VIEWS, nullptr,
        bufs, sizes, 1, nullptr, nullptr)};
    REQUIRE(child.valid());
    REQUIRE(child.encoding() == Encoding::View);
    dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(VIEWS) + 1);
    for (std::int64_t r = 0; r <= VIEWS; ++r)
        offs[static_cast<std::size_t>(r)] = static_cast<std::int32_t>(r);
    const Series list = Series::list(offs, std::move(child));
    const Series* parts[2] = {&list, &list};
    auto joined = concat_columns(dstd::Span<const Series* const>(parts, 2));
    REQUIRE(joined.has_value());
    const dftu_series* h = joined->handle();
    REQUIRE(h->type == TypeId::List);
    REQUIRE(h->length == 2 * VIEWS);
    const dftu_series* c = h->child().get();
    REQUIRE(c != nullptr);
    CHECK(c->type == TypeId::String);
    CHECK(c->encoding == Encoding::View);
    CHECK(c->length == 2 * VIEWS);
    const Series kids{dftu_series_share(c)};
    for (std::int64_t i = 0; i < 2 * VIEWS; i += VIEWS - 1)
        CHECK(kids.string_at(i) == dstd::StringView(blob));
}

TEST_CASE("a join of lists of text views and of flat text keeps the text") {
    // Only lists whose items are all views keep views. A mix is made FLAT.
    const dstd::String word = "a long word past the inline bytes";
    dstd::Vector<std::uint8_t> views(2 * 16);
    put_string_view(views.data(), word, 0, 0);
    put_string_view(views.data() + 16, word, 0, 0);
    const void* bufs[1] = {word.data()};
    const std::int64_t sizes[1] = {static_cast<std::int64_t>(word.size())};
    Series view_kids{dftu_series_new_string_view(
        static_cast<dftu_dtype>(TypeId::String), views.data(), 2, nullptr, bufs,
        sizes, 1, nullptr, nullptr)};
    REQUIRE(view_kids.encoding() == Encoding::View);
    const dstd::Vector<std::int32_t> offs{0, 2};
    const Series viewed = Series::list(offs, std::move(view_kids));
    const dstd::Vector<dstd::String> flat_values{"x", "yz"};
    const Series flat = Series::list(offs, Series::strings(flat_values));
    const Series* parts[2] = {&viewed, &flat};
    auto joined = concat_columns(dstd::Span<const Series* const>(parts, 2));
    REQUIRE(joined.has_value());
    const dftu_series* c = joined->handle()->child().get();
    REQUIRE(c != nullptr);
    CHECK(c->type == TypeId::String);
    CHECK(c->length == 4);
    const Series kids{dftu_series_share(c)};
    CHECK(kids.string_at(0) == dstd::StringView(word));
    CHECK(kids.string_at(1) == dstd::StringView(word));
    CHECK(kids.string_at(2) == "x");
    CHECK(kids.string_at(3) == "yz");
}

TEST_CASE(
    "a spill writer admits the child indexes of every constant list row") {
    constexpr std::int64_t ROWS = 4096;
    constexpr std::int32_t WIDTH = 256;
    const dstd::Vector<std::uint8_t> bits(WIDTH / 8, 0x55);
    const dstd::Vector<std::int32_t> offsets{0, WIDTH};
    dstd::Vector<Series> columns;
    columns.push_back(Series::list(
        offsets, Series::flat(TypeId::Bool, bits.data(), WIDTH, nullptr)));
    columns.front().handle()->encoding = Encoding::Constant;
    columns.front().handle()->length = ROWS;
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    auto writer = spill::Writer::open((*dir)->run_path(0));
    REQUIRE(writer);
    constexpr std::size_t ROOM = std::size_t{16} << 20;
    auto pool = memory::detail::current_pool().child(
        "writer", memory::PoolKind::Scratch, memory::Limits{ROOM});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{64} << 20));
    memory::detail::Scope scope{*pool};
    auto written = writer->write(columns, ROWS);
    REQUIRE_FALSE(written);
    CHECK(written.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("a spill read asks room for its buffers and decoded columns") {
    // The run holds one wide text morsel. A read under a pool too small for
    // its raw bytes refuses before it grows a buffer.
    constexpr std::int64_t ROWS = 1024;
    constexpr std::size_t VALUE_BYTES = 32768;
    dstd::Vector<dstd::String> values(static_cast<std::size_t>(ROWS),
                                      dstd::String(VALUE_BYTES, 'v'));
    dstd::Vector<Series> columns;
    columns.push_back(Series::strings(values));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    {
        auto writer = spill::Writer::open(path);
        REQUIRE(writer);
        REQUIRE(writer->write(columns, ROWS));
        REQUIRE(writer->close());
    }
    columns.clear();
    values.clear();
    auto reader = spill::Reader::open(
        {path, dftu_utils_test::ok(dstd::fs::file_size(path))});
    REQUIRE(reader);
    constexpr std::size_t ROOM = std::size_t{8} << 20;
    auto pool = memory::detail::current_pool().child(
        "reader", memory::PoolKind::Scratch, memory::Limits{ROOM});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{256} << 20));
    memory::detail::Scope scope{*pool};
    // On this thread, so the read sees the small pool.
    auto read = dftu_utils_test::run_here((*reader)->next(0));
    REQUIRE_FALSE(read);
    CHECK(read.error().condition() == dstd::Condition::OutOfMemory);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a wider spill page fits in the room of the buffer it replaces") {
    // The room holds the buffer and the columns of the second page only once
    // the buffer of the first page is gone.
    constexpr std::size_t FIRST = std::size_t{8} << 20;
    constexpr std::size_t SECOND = std::size_t{12} << 20;
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    {
        auto writer = spill::Writer::open(path);
        REQUIRE(writer);
        for (const std::size_t bytes : {FIRST, SECOND}) {
            dstd::Vector<dstd::String> value(1, dstd::String(bytes, 'v'));
            dstd::Vector<Series> columns;
            columns.push_back(Series::strings(value));
            REQUIRE(writer->write(columns, 1));
        }
        REQUIRE(writer->close());
    }
    auto reader = spill::Reader::open(
        {path, dftu_utils_test::ok(dstd::fs::file_size(path))});
    REQUIRE(reader);
    {
        auto first = dftu_utils_test::run_here((*reader)->next(0));
        REQUIRE(first);
        REQUIRE(*first);
    }
    CAPTURE(heap_base());  // settles the heap before the cap is set
    const cap_wait::CapRoom room(2 * SECOND - FIRST / 2);
    auto second = dftu_utils_test::run_here((*reader)->next(0));
    REQUIRE(second);
    REQUIRE(*second);
    CHECK((**second).rows == 1);
}
#endif

TEST_CASE("a compressed spill read asks room for its larger step") {
    // Half of each value is noise, so zstd keeps about half the bytes. The
    // first step takes the stored bytes and the raw buffer when it grows. The
    // columns are the second step, with the stored bytes gone. The read asks
    // for the larger step at once, so no other query takes the room between.
    constexpr std::int64_t ROWS = 1024;
    constexpr std::size_t VALUE_BYTES = 32768;
    dstd::Vector<dstd::String> values;
    values.reserve(static_cast<std::size_t>(ROWS));
    std::uint64_t seed = dstd::hash::GOLDEN_RATIO;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        dstd::String v(VALUE_BYTES, 'v');
        for (std::size_t i = 0; i < VALUE_BYTES / 2; ++i) {
            seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
            v[i] = static_cast<char>('a' + (seed >> 59));
        }
        values.push_back(std::move(v));
    }
    dstd::Vector<Series> columns;
    columns.push_back(Series::strings(values));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    std::size_t raw = 0;
    std::size_t stored = 0;
    {
        auto writer = [&] {
            const dftu_utils_test::ScopedEnv compress(
                common::constants::SPILL_COMPRESS_ENV, "on");
            return spill::Writer::open(path);
        }();
        REQUIRE(writer);
        for (int k = 0; k < 2; ++k) REQUIRE(writer->write(columns, ROWS));
        raw = writer->max_raw_bytes();
        stored = writer->max_compressed_bytes();
        REQUIRE(writer->close());
    }
    columns.clear();
    values.clear();
    REQUIRE(stored > raw / 4);
    REQUIRE(stored < raw * 3 / 4);
    auto pool = memory::detail::current_pool().child(
        "reader", memory::PoolKind::Scratch, memory::Limits{4 * raw});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{512} << 20));
    memory::detail::Scope scope{*pool};
    auto reader = spill::Reader::open(
        {path, dftu_utils_test::ok(dstd::fs::file_size(path))});
    REQUIRE(reader);
    // The rows of the next morsel with `left` bytes free in the pool, or -1 on
    // a refusal, which leaves the reader in place.
    const auto read_beside = [&](std::size_t left) -> std::int64_t {
        const memory::Reservation held = pool->try_reserve(4 * raw - left);
        REQUIRE(held);
        // On this thread, so the read sees the small pool.
        auto read = dftu_utils_test::run_here((*reader)->next(0));
        if (!read) {
            CHECK(read.error().condition() == dstd::Condition::OutOfMemory);
            return -1;
        }
        REQUIRE(*read);
        return (**read).rows;
    };
    CHECK(read_beside(2 * raw - raw / 8) == -1);
    CHECK(read_beside(2 * raw + raw / 8) == ROWS);
    // The raw buffer is there now.
    CHECK(read_beside(raw - raw / 8) == -1);
    CHECK(read_beside(raw + raw / 8) == ROWS);
}

TEST_CASE("a compressed spill read asks room for its decompressor") {
    // A pool of one MiB. What `held` leaves of it takes the raw buffer and the
    // columns of the small morsel, but not the decompressor.
    constexpr std::int64_t ROWS = 1024;
    constexpr std::size_t KIB = std::size_t{1} << 10;
    const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS), 1);
    dstd::Vector<Series> columns;
    columns.push_back(Series::flat_i64(ones.data(), ROWS));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    auto writer = [&] {
        const dftu_utils_test::ScopedEnv compress(
            common::constants::SPILL_COMPRESS_ENV, "on");
        return spill::Writer::open(path);
    }();
    REQUIRE(writer);
    REQUIRE(writer->write(columns, ROWS));
    REQUIRE(writer->close());
    const std::size_t raw = writer->max_raw_bytes();
    const std::size_t work =
        spill::decompress_bytes(writer->max_compressed_bytes());
    REQUIRE(work > 4 * raw);
    auto pool = memory::detail::current_pool().child(
        "reader", memory::PoolKind::Scratch, memory::Limits{1024 * KIB});
    REQUIRE(pool);
    const CapGuard cap(cap_for(heap_base() + (std::size_t{64} << 20)));
    memory::detail::Scope scope{*pool};
    const auto read_beside = [&](std::size_t left) {
        const memory::Reservation held = pool->try_reserve(1024 * KIB - left);
        REQUIRE(held);
        auto reader = spill::Reader::open({path, writer->bytes()});
        REQUIRE(reader);
        return dftu_utils_test::run_here((*reader)->next(0));
    };
    const auto refused = read_beside(3 * raw);
    REQUIRE_FALSE(refused);
    CHECK(refused.error().condition() == dstd::Condition::OutOfMemory);
    const auto read = read_beside(work + 2 * raw);
    REQUIRE(read);
    REQUIRE(*read);
    CHECK((**read).rows == ROWS);
}

// Sorts zeros and ones in batches of `batch_rows`, with `sort_budget` bytes for
// the sort and `process_budget` bytes for the process.
static void check_sort_in_budgets(Series values, std::int64_t batch_rows,
                                  std::size_t sort_budget,
                                  std::size_t process_budget) {
    const std::int64_t rows = values.length();
    DataFrame df;
    df.columns.push_back(std::move(values));
    const dstd::String names[] = {"ts"};
    df.names = dstd::make_shared_strings(names);
    const dstd::Vector<double> sums = column_sums(df);
    const dftu_utils_test::ScopedEnv compress(
        common::constants::SPILL_COMPRESS_ENV, "off");
    const ConfigGuard cap(
        CapGuard::with(heap_base() + (std::size_t{512} << 20), process_budget));
    const DataFrame got = dftu_utils_test::ok(df.lazy()
                                                  .sort_by("ts")
                                                  .memory_budget(sort_budget)
                                                  .collect(batch_rows)
                                                  .get());
    REQUIRE(got.num_rows() == rows);
    CHECK(got.columns[0].is_sorted());
    CHECK(column_sums(got) == sums);
}

static Series zeros_and_ones(std::int64_t rows) {
    dstd::Vector<std::int64_t> values(static_cast<std::size_t>(rows));
    for (std::size_t i = 0; i < values.size(); ++i)
        values[i] = static_cast<std::int64_t>(i % 2);
    return Series::flat_i64(values.data(), rows);
}

TEST_CASE("a sort in little room merges its runs in smaller batches") {
    // Three runs in a budget of 1 MiB, so two of them merge into a run first.
    // That merge has no room for whole batches.
    constexpr std::int64_t BATCH_ROWS = 8192;
    check_sort_in_budgets(zeros_and_ones(3 * BATCH_ROWS), BATCH_ROWS, 32768,
                          std::size_t{1} << 20);
}

TEST_CASE("a sort with no room to merge three runs merges two") {
    // The sort's own budget takes six or seven runs, and the process budget
    // refuses six and then three. A merge of one run would never end.
    constexpr std::int64_t BATCH_ROWS = 18000;
    constexpr std::size_t RUN_BYTES = 10 * BATCH_ROWS;
    check_sort_in_budgets(zeros_and_ones(16 * BATCH_ROWS).cast(TypeId::Int8),
                          BATCH_ROWS, 6 * RUN_BYTES + RUN_BYTES / 2,
                          std::size_t{2} << 20);
}

TEST_CASE("a compressed merge of wide rows fits a budget of one MiB") {
    // Two runs of wide rows nearly fill a budget of 1 MiB. A run frees its rows
    // before it reads the next ones, so its decompressor asks no room beside
    // them.
    constexpr std::int64_t BATCH_ROWS = 256;
    constexpr std::int64_t ROWS = 2 * BATCH_ROWS;
    constexpr std::size_t MESSAGE_BYTES = 952;
    dstd::Vector<std::int64_t> times(static_cast<std::size_t>(ROWS));
    for (std::size_t i = 0; i < times.size(); ++i)
        times[i] = static_cast<std::int64_t>((i * 7) % times.size());
    const dstd::Vector<dstd::String> messages(times.size(),
                                              dstd::String(MESSAGE_BYTES, 'm'));
    DataFrame df;
    df.columns.push_back(Series::flat_i64(times.data(), ROWS));
    df.columns.push_back(Series::strings(messages));
    const dstd::String names[] = {"ts", "message"};
    df.names = dstd::make_shared_strings(names);
    const dftu_utils_test::ScopedEnv compress(
        common::constants::SPILL_COMPRESS_ENV, "on");
    // A plain run passes this limit.
    const dftu_utils_test::SmallFiles small(BATCH_ROWS * MESSAGE_BYTES / 2);
    const ConfigGuard cap(CapGuard::with(heap_base() + (std::size_t{512} << 20),
                                         std::size_t{1} << 20));
    const DataFrame got = dftu_utils_test::ok(
        df.lazy().sort_by("ts").memory_budget(32768).collect(BATCH_ROWS).get());
    REQUIRE(got.num_rows() == ROWS);
    CHECK(got.columns[0].is_sorted());
    CHECK(column_sums(got) == column_sums(df));
}

TEST_CASE("a spill writer writes plain bytes when the default cap is full") {
    // Under the default cap nothing is reserved, so the heap itself refuses the
    // compressor. The writer keeps the encoded morsel of its first write.
    constexpr std::int64_t ROWS = std::int64_t{1} << 22;
    const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS), 1);
    dstd::Vector<Series> columns;
    columns.push_back(Series::flat_i64(ones.data(), ROWS));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    auto writer = [&] {
        const dftu_utils_test::ScopedEnv compress(
            common::constants::SPILL_COMPRESS_ENV, "on");
        return spill::Writer::open((*dir)->run_path(0));
    }();
    REQUIRE(writer);
    REQUIRE(writer->write(columns, ROWS));
    REQUIRE(writer->max_compressed_bytes() > 0);
    const std::uint64_t before = writer->bytes();
    REQUIRE(before < writer->max_raw_bytes());
    {
        // Less than the work space of the compressor.
        const DefaultCapGuard cap(heap_base() + (std::size_t{256} << 10));
        REQUIRE(writer->write(columns, ROWS));
    }
    CHECK(writer->bytes() - before > writer->max_raw_bytes());
}

TEST_CASE("a compressed read goes on when the default cap is full") {
    constexpr std::int64_t ROWS = 8192;
    const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS), 1);
    dstd::Vector<Series> columns;
    columns.push_back(Series::flat_i64(ones.data(), ROWS));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    auto writer = [&] {
        const dftu_utils_test::ScopedEnv compress(
            common::constants::SPILL_COMPRESS_ENV, "on");
        return spill::Writer::open(path);
    }();
    REQUIRE(writer);
    for (int k = 0; k < 2; ++k) REQUIRE(writer->write(columns, ROWS));
    REQUIRE(writer->max_compressed_bytes() > 0);
    REQUIRE(writer->close());
    auto reader = spill::Reader::open({path, writer->bytes()});
    REQUIRE(reader);
    REQUIRE(dftu_utils_test::run_here((*reader)->next(0)));
    {
        // The raw buffer is there. Only the room that the heap keeps back for
        // requests it cannot refuse is left.
        const DefaultCapGuard cap(cap_for(heap_base()));
        const auto read = dftu_utils_test::run_here((*reader)->next(0));
        REQUIRE(read);
        REQUIRE(*read);
        CHECK((**read).rows == ROWS);
    }
}

TEST_CASE("a spill writer with no room for its compressor writes plain bytes") {
    // The pool grants whole MiB. What `held` leaves of its one takes the
    // encoded morsel but not the compressor and its output.
    constexpr std::int64_t ROWS = 8192;
    constexpr std::size_t KIB = std::size_t{1} << 10;
    const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS), 1);
    dstd::Vector<Series> columns;
    columns.push_back(Series::flat_i64(ones.data(), ROWS));
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    auto writer = [&] {
        const dftu_utils_test::ScopedEnv compress(
            common::constants::SPILL_COMPRESS_ENV, "on");
        return spill::Writer::open(path);
    }();
    REQUIRE(writer);
    {
        auto pool = memory::detail::current_pool().child(
            "writer", memory::PoolKind::Scratch, memory::Limits{1024 * KIB});
        REQUIRE(pool);
        const CapGuard cap(cap_for(heap_base() + (std::size_t{64} << 20)));
        memory::Reservation held = pool->try_reserve(768 * KIB);
        REQUIRE(held);
        memory::detail::Scope scope{*pool};
        REQUIRE(writer->write(columns, ROWS));
        CHECK(writer->max_compressed_bytes() == 0);
        held.release();
        REQUIRE(writer->write(columns, ROWS));
        CHECK(writer->max_compressed_bytes() > 0);
        writer->drop_scratch(0);
    }
    REQUIRE(writer->close());
    auto reader = spill::Reader::open({path, writer->bytes()});
    REQUIRE(reader);
    for (int k = 0; k < 2; ++k) {
        auto read = dftu_utils_test::run_here((*reader)->next(0));
        REQUIRE(read);
        REQUIRE(*read);
        CHECK((**read).rows == ROWS);
        CHECK((**read).columns.front().data<std::int64_t>()[ROWS - 1] == 1);
    }
}

TEST_CASE(
    "a final sort merge halves a batch when its full row indexes refuse") {
    constexpr std::int64_t ROWS = 131072;
    constexpr std::int64_t BATCH = 4096;
    constexpr std::size_t MIB = std::size_t{1} << 20;
    spill::Spool input(4 * MIB);
    for (std::int64_t off = 0; off < ROWS; off += BATCH) {
        dstd::Vector<std::int64_t> keys(BATCH);
        for (std::int64_t i = 0; i < BATCH; ++i)
            keys[static_cast<std::size_t>(i)] = ROWS - off - i;
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(keys.data(), BATCH));
        REQUIRE(input.add(std::move(cols), BATCH));
    }
    bool halved = false;
    for (std::size_t room = 8 * MIB; room <= 80 * MIB && !halved; room += MIB) {
        auto reader = input.reader();
        REQUIRE(reader);
        auto cursor = lazy_internal::make_sort_merge(
            std::move(*reader), {"key"}, {"key"}, {false}, MIB);
        REQUIRE(cursor);
        const CapGuard cap(heap_base() + room);
        auto first = default_runtime().submit((*cursor)->next(ROWS)).get();
        if (!first) {
            CHECK(first.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        REQUIRE(*first);
        halved = (**first).rows == ROWS / 2;
        if (halved) {
            CHECK((**first).columns.front().data<std::int64_t>()[0] == 1);
            // The first block still takes room, so a later one can be smaller.
            std::int64_t rows = ROWS / 2;
            while (rows < ROWS) {
                auto pulling = (*cursor)->next(ROWS);
                auto more = default_runtime().submit(std::move(pulling)).get();
                REQUIRE(more);
                REQUIRE(*more);
                REQUIRE((**more).rows > 0);
                const auto* keys =
                    (**more).columns.front().data<std::int64_t>();
                CHECK(keys[0] == rows + 1);
                rows += (**more).rows;
                CHECK(keys[(**more).rows - 1] == rows);
            }
            CHECK(rows == ROWS);
        }
    }
    CHECK(halved);
}

TEST_CASE("a merge gathers the child indexes from every contributing morsel") {
    constexpr std::int64_t ROWS = 8192;
    constexpr std::int32_t PIECES = 8;
    constexpr std::size_t LIMIT = 384 * 1024;
    const dstd::Vector<std::int32_t> offsets{0, ROWS};
    const dstd::Vector<std::uint8_t> bits(ROWS / 8, 0xff);
    const auto list = Series::list(
        offsets, Series::flat(TypeId::Bool, bits.data(), ROWS, nullptr));
    dstd::Vector<dstd::Vector<Series>> segments;
    dstd::Vector<std::int64_t> order;
    for (int i = 0; i < PIECES; ++i) {
        segments.emplace_back().push_back(list.share());
        order.push_back(PIECES - 1 - i);
    }
    auto pool = memory::detail::current_pool().child(
        "merge", memory::PoolKind::Scratch, memory::Limits{LIMIT});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{64} << 20));
    memory::detail::Scope scope{*pool};
    auto result = lazy_internal::merge_output_column(segments, 0, order);
    REQUIRE_FALSE(result);
    CHECK(result.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("a merge admits the joined column and its reordered copy") {
    constexpr std::int64_t ROWS = 32768;
    constexpr std::size_t LIMIT = 384 * 1024;
    dstd::Vector<std::int64_t> order(ROWS);
    std::iota(order.rbegin(), order.rend(), 0);
    dstd::Vector<dstd::Vector<Series>> segments(2);
    for (auto& segment : segments)
        segment.push_back(Series::flat_i64(order.data(), ROWS / 2));
    auto pool = memory::detail::current_pool().child(
        "merge", memory::PoolKind::Scratch, memory::Limits{LIMIT});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{64} << 20));
    memory::detail::Scope scope{*pool};
    auto result = lazy_internal::merge_output_column(segments, 0, order);
    REQUIRE_FALSE(result);
    CHECK(result.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("merge key caches expand packed bools and keep text views") {
    constexpr std::int64_t ROWS = 256;
    const dstd::Vector<std::uint8_t> bits(ROWS / 8, 0x55);
    const dstd::Vector<dstd::String> words(ROWS, "key");
    dstd::Vector<Series> cols;
    cols.push_back(Series::flat(TypeId::Bool, bits.data(), ROWS, bits.data()));
    cols.push_back(Series::strings(words));
    const dstd::Vector<int> keys{0, 1};
    CHECK(lazy_internal::merge_key_bytes(cols, keys, ROWS) ==
          ROWS * (sizeof(std::int64_t) + sizeof(dstd::StringView) +
                  sizeof(std::uint8_t)));
}

TEST_CASE("an aggregate run reader asks room for each group's state") {
    // A pool with no room for one group's state refuses the first read.
    dstd::Vector<std::int64_t> keys{1, 1, 1};
    dstd::Vector<std::int64_t> vals{4, 5, 6};
    const Series k = Series::flat_i64(keys.data(), 3);
    const Series v = Series::flat_i64(vals.data(), 3);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Count, -1, "n"}};
    AggStatePtr state = agg_new(specs);
    const auto added = agg_accumulate(*state, dstd::Vector<const Series*>{&k},
                                      dstd::Vector<const Series*>{&v});
    REQUIRE(added.has_value());
    auto dir = spill::Dir::create();
    REQUIRE(dir);
    const dstd::Path path = (*dir)->run_path(0);
    const auto run = spill::write_agg_run(*state, path);
    REQUIRE(run);
    const std::size_t fixed = agg_empty_bytes(specs) + agg_group_bytes(specs);
    // Whether the run opens under a pool of `room`.
    const auto open_under = [&](std::size_t room) {
        auto pool = memory::detail::current_pool().child(
            "reader", memory::PoolKind::Scratch, memory::Limits{room});
        REQUIRE(pool);
        const CapGuard cap(heap_base() + (std::size_t{64} << 20));
        memory::detail::Scope scope{*pool};
        auto reader = spill::AggRunReader::open(*run, fixed);
        if (!reader) {
            CHECK(reader.error().condition() == dstd::Condition::OutOfMemory);
            return false;
        }
        CHECK((*reader)->valid());
        return true;
    };
    // The run holds one group, so its one blob is the file less its length.
    const std::size_t len = run->bytes - sizeof(std::uint32_t);
    REQUIRE(len > 0);
    const std::size_t need = len * (1 + DYN_GROWTH) + fixed;
    CHECK_FALSE(open_under(need - 1));
    CHECK(open_under(need));
}

TEST_CASE("a state's group bytes count each UDAF state table") {
    // A UDAF table is made at the first accumulate, so the bytes of its
    // states come from the UDAF's state layout.
    auto reg = make_udaf<WideState>();
    REQUIRE(reg.has_value());
    AggSpec spec{AggOp::Udaf, 0, "w"};
    spec.fn = WideState::NAME;
    const dstd::Vector<AggSpec> specs{spec};
    CHECK(agg_group_bytes(specs) >= sizeof(WideState::State));
    CHECK(agg_empty_bytes(specs) >=
          agg_empty_bytes({}) + UdafStates::table_bytes());
    CHECK(agg_udaf_group_bytes(specs) >= sizeof(WideState::State));
    constexpr std::int64_t N = 1000;
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(N));
    std::iota(keys.begin(), keys.end(), std::int64_t{0});
    const Series k = Series::flat_i64(keys.data(), N);
    AggStatePtr state = agg_new(specs);
    const auto added = agg_accumulate(*state, dstd::Vector<const Series*>{&k},
                                      dstd::Vector<const Series*>{&k});
    REQUIRE(added.has_value());
    CHECK(agg_approx_bytes(*state) <=
          agg_empty_bytes(specs) + AGG_GROWTH_COPIES *
                                       static_cast<std::size_t>(N) *
                                       agg_group_bytes(specs));
}

TEST_CASE("a blob of dyn stat cells read back fits the dyn growth") {
    // A dyn stat cell takes a few bytes in a blob and a whole stat read back.
    constexpr std::int64_t GROUPS = 4096;
    constexpr std::size_t NAMES = 4;
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(GROUPS));
    std::iota(keys.begin(), keys.end(), std::int64_t{0});
    const dstd::Vector<std::int64_t> zeros(static_cast<std::size_t>(GROUPS), 0);
    const Series k = Series::flat_i64(keys.data(), GROUPS);
    const Series v = Series::flat_i64(zeros.data(), GROUPS);
    dstd::Vector<AggDynInput> inputs;
    for (std::size_t i = 0; i < NAMES; ++i)
        inputs.push_back(AggDynInput{dstd::fmt<"a{}">(i), &v});
    AggStatePtr state = agg_new({}, {{AggOp::Sum, 0.0, "s_"}});
    REQUIRE(agg_accumulate(*state, dstd::Vector<const Series*>{&k}, {}, inputs)
                .has_value());
    // A regroup keeps a whole stat a cell, which a blob reads back as one.
    const std::int32_t keep = 0;
    AggStatePtr full =
        agg_regroup(*state, dstd::Span<const std::int32_t>(&keep, 1));
    const dstd::String blob = agg_serialize(*full, true);
    auto back = agg_deserialize(blob, true);
    REQUIRE(back.has_value());
    const std::size_t fixed =
        agg_empty_bytes({}) +
        static_cast<std::size_t>(GROUPS) * agg_group_bytes({});
    const std::size_t live = agg_approx_bytes(**back);
    CHECK(live > blob.size() * DESERIALIZE_GROWTH + fixed);
    CHECK(live <= blob.size() * DYN_GROWTH + fixed);
}

TEST_CASE("an aggregate drain asks room for the reader of each run") {
    // Each spill makes one run, and the drain holds a reader for every run.
    // A pool with room for their buffers but not their readers refuses
    // before any run is opened.
    constexpr std::size_t RUNS = 64;
    dstd::Vector<std::int64_t> keys{1, 2, 3};
    dstd::Vector<std::int64_t> vals{4, 5, 6};
    const Series k = Series::flat_i64(keys.data(), 3);
    const Series v = Series::flat_i64(vals.data(), 3);
    auto fill = [&]() {
        AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
        const auto added =
            agg_accumulate(*state, dstd::Vector<const Series*>{&k},
                           dstd::Vector<const Series*>{&v});
        REQUIRE(added.has_value());
        return state;
    };
    AggSpiller spiller(1);
    for (std::size_t i = 0; i < RUNS; ++i) {
        AggStatePtr state = fill();
        const auto spilled = spiller.maybe_spill(state);
        REQUIRE(spilled.has_value());
        REQUIRE(*spilled);
    }
    REQUIRE(spiller.runs() == RUNS);
    const AggStatePtr live = agg_new({AggSpec{AggOp::Count, -1, "n"}});
    const dstd::Vector<dstd::String> names{"k"};
    static_assert(sizeof(spill::AggRunReader) >
                  spill::AggRunReader::READ_BUFFER_BYTES + 8);
    constexpr std::size_t ROOM =
        RUNS * (spill::AggRunReader::READ_BUFFER_BYTES + 8);
    auto pool = memory::detail::current_pool().child(
        "drain", memory::PoolKind::Scratch, memory::Limits{ROOM});
    REQUIRE(pool);
    const CapGuard cap(heap_base() + (std::size_t{64} << 20));
    {
        memory::detail::Scope scope{*pool};
        auto drained = spiller.drain(*live, names);
        REQUIRE_FALSE(drained);
        CHECK(drained.error().condition() == dstd::Condition::OutOfMemory);
        // The drain refuses, not the first read of a run.
        CHECK(dstd::String(drained.error().message()).find("read the runs") !=
              dstd::String::npos);
    }
    auto drained = spiller.drain(*live, names);
    REQUIRE(drained);
    CHECK(drained->num_rows() == 3);
}

TEST_CASE("an eager group-by of few integer groups admits them, not its rows") {
    // 1M rows of 16 keys: the groups a fold holds follow the keys' range, so
    // a cap far under a state a row folds them, and gives what no cap gives.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = (r * 7919) % 16;
        v_v[static_cast<std::size_t>(r)] = r % 1013;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Min, "v", "lo"},
                                      GroupAgg{Agg::Max, "v", "hi"}};
    auto group = [&] { return frame.group_by("k", aggs); };
    auto free = group();
    REQUIRE(free.has_value());
    const dstd::Vector<double> want = column_sums(*free);
    // A state a row is 176 bytes for these specs, 176 MiB here; the groups
    // and the rows' ids take under 20 MiB.
    const std::size_t base = heap_base();
    const std::uint64_t disk_runs = ops::group_columns_runs();
    dstd::Result<DataFrame> tight = [&] {
        const CapGuard cap(base + (std::size_t{96} << 20));
        return group();
    }();
    if (!tight) MESSAGE("refused: " << tight.error().message());
    REQUIRE(tight.has_value());
    CHECK(ops::group_columns_runs() == disk_runs);
    CHECK(tight->num_rows() == 16);
    CHECK(column_sums(*tight) == want);
}

namespace {

test_types::DiskTurns disk_turns;

dstd::Result<DataFrame> group_in_room(const DataFrame& frame,
                                      dstd::Span<const GroupAgg> aggs) {
    const dstd::String keys[] = {"k"};
    return disk_turns.run([&](bool disk) {
        return disk ? frame.group_by(keys, aggs)
                    : group_by_in_memory(frame, keys, aggs);
    });
}

// Whether `run` passes at `room`, and again after the idle workers had the time
// to give their freed pages back: while they hold them the heap base reads too
// high, and a room that is too small passes.
template <class Run>
bool passes_twice(Run&& run, std::size_t room) {
    if (!run(room)) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    return run(room);
}

// The smallest room past the heap base, in steps of `fine`, at which `op`
// folds in memory: a scan in steps of `coarse` up to `last`, then in steps of
// `fine` over the step that folded first. Every run folds to `want` or refuses
// with OutOfMemory.
template <class Op>
std::size_t first_room(Op&& op, dstd::Span<const double> want,
                       std::size_t coarse, std::size_t fine, std::size_t last) {
    auto folds = [&](std::size_t room) {
        CAPTURE(room);
        const std::size_t base = heap_base();
        const std::uint64_t disk_runs = ops::group_columns_runs();
        dstd::Result<DataFrame> tight = [&] {
            const CapGuard cap(base + room);
            return op();
        }();
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            return false;
        }
        const dstd::Vector<double> got = column_sums(*tight);
        REQUIRE(got.size() == want.size());
        for (std::size_t c = 0; c < got.size(); ++c)
            CHECK(std::fabs(got[c] - want[c]) <= 1e-9 * std::fabs(want[c]));
        return ops::group_columns_runs() == disk_runs;
    };
    std::size_t hi = coarse;
    while (hi <= last && !passes_twice(folds, hi)) hi += coarse;
    REQUIRE(hi <= last);
    std::size_t room = hi - coarse + fine;
    while (room < hi && !passes_twice(folds, room)) room += fine;
    return room;
}

// The smallest room past the heap base, `room` and steps of `step` above it,
// whose fallible part takes `more` bytes past that of `room`: the cap keeps a
// share of itself back from reservations, and the share grows with the cap.
std::size_t room_with(std::size_t room, std::size_t more, std::size_t step) {
    const std::size_t base = heap_base();
    auto fallible = [&](std::size_t r) {
        const CapGuard cap(base + r);
        return memory::detail::fallible_cap();
    };
    const std::size_t want = fallible(room) + more;
    std::size_t r = room + (more + step - 1) / step * step;
    while (fallible(r) < want) r += step;
    return r;
}

// Freed pages that threads can still hold at one run and not at the next: a
// thread that waits long for its turn on a busy machine keeps them meanwhile.
constexpr std::size_t HELD_SLACK = std::size_t{128} << 20;

}  // namespace

TEST_CASE("a packed group-by runs under the cap that admits its pages") {
    // Short text keys over many groups and order-free specs: the packed
    // driver's shape. Below the room it admits, another route folds or the
    // group-by refuses.
    constexpr std::int64_t N = 17 * (std::int64_t{1} << 16);
    constexpr std::int64_t GROUPS = N / 8;
    dstd::Vector<dstd::String> text(static_cast<std::size_t>(N));
    dstd::Vector<dstd::StringView> views(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        text[i] = dstd::fmt<"k{}">((r * 7919) % GROUPS);
        views[i] = text[i];
        v_v[i] = r % 1013;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::StringView>(views)));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    const dstd::Vector<GroupAgg> aggs{
        GroupAgg{Agg::Count, "v", "n"}, GroupAgg{Agg::Sum, "v", "s"},
        GroupAgg{Agg::Min, "v", "lo"}, GroupAgg{Agg::Max, "v", "hi"}};
    auto group = [&] { return group_in_room(frame, aggs); };
    const std::uint64_t before = agg_packed_runs();
    auto free = group();
    REQUIRE(free.has_value());
    REQUIRE(agg_packed_runs() - before == 1U);
    const dstd::Vector<double> want = column_sums(*free);
    // The first room, in steps of 2 MiB, at which the packed driver runs.
    constexpr std::size_t COARSE = std::size_t{32} << 20;
    constexpr std::size_t FINE = std::size_t{2} << 20;
    constexpr std::size_t LAST = std::size_t{3} << 30;
    auto packs = [&](std::size_t room) {
        CAPTURE(room);
        const std::size_t base = heap_base();
        const std::uint64_t runs = agg_packed_runs();
        dstd::Result<DataFrame> tight = [&] {
            const CapGuard cap(base + room);
            return group();
        }();
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            CHECK(agg_packed_runs() == runs);
            return false;
        }
        CHECK(tight->num_rows() == free->num_rows());
        CHECK(column_sums(*tight) == want);
        return agg_packed_runs() != runs;
    };
    std::size_t hi = COARSE;
    while (hi <= LAST && !passes_twice(packs, hi)) hi += COARSE;
    REQUIRE(hi <= LAST);
    std::size_t room = hi - COARSE + FINE;
    while (room < hi && !passes_twice(packs, room)) room += FINE;
    REQUIRE(room > 2 * HELD_SLACK);
    // Below that room the packed driver does not run.
    CHECK_FALSE(packs(room - HELD_SLACK));
}

TEST_CASE("a by-id group-by of a sum and a quantile counts each room once") {
    // The sum folds by the ids first, then the quantile reads the cells by
    // id. Each admits its own room when it runs, so the two together fold
    // under the larger of the rooms each needs alone, with the ids and the
    // sums' output held across.
    constexpr std::int64_t N = std::int64_t{1} << 21;
    constexpr std::int64_t GROUPS = N / 2;
    dstd::Vector<std::int32_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    std::uint64_t state = 7;
    for (std::int64_t r = 0; r < N; ++r) {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        // Each key first shows in its own order, so the ids are the keys.
        v_k[static_cast<std::size_t>(r)] = static_cast<std::int32_t>(
            r < GROUPS ? r : static_cast<std::int64_t>((state >> 33) % GROUPS));
        v_v[static_cast<std::size_t>(r)] = static_cast<double>(r % 1013) / 4;
    }
    const Series k = Series::flat(TypeId::Int32, v_k.data(), N, nullptr);
    const Series v = Series::flat_f64(v_v.data(), N);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> values{&v};
    AggSpec sum{AggOp::Sum, 0, "s"};
    AggSpec q{AggOp::Quantile, 0, "q"};
    q.param = 0.5;
    auto run = [&](dstd::Vector<AggSpec> specs) {
        return [&keys, &values, specs] {
            const dstd::String names[] = {"k"};
            return disk_turns.run([&](bool disk) {
                return disk ? group_agg(keys, values, specs, names)
                            : group_agg_in_memory(keys, values, specs, names);
            });
        };
    };
    auto first = [&](dstd::Vector<AggSpec> specs) {
        auto op = run(std::move(specs));
        auto free = op();
        REQUIRE(free.has_value());
        return first_room(op, column_sums(*free), std::size_t{32} << 20,
                          std::size_t{2} << 20, std::size_t{2} << 30);
    };
    const std::size_t sums = first({sum});
    const std::size_t quantiles = first({q});
    constexpr std::size_t STEP = std::size_t{2} << 20;
    const auto rows = static_cast<std::size_t>(N);
    const auto groups = static_cast<std::size_t>(GROUPS);
    // The slack is still far less than the smaller of the two rooms.
    CHECK(std::min(sums, quantiles) > 2 * HELD_SLACK);
    // The ids, and each group's first row, beside the sums' fold; the sums'
    // output beside the quantile's. A step over, for the heap base's drift.
    const std::size_t predicted =
        std::max(
            room_with(
                sums,
                rows * sizeof(std::int32_t) + groups * 2 * sizeof(std::int64_t),
                STEP),
            room_with(quantiles, groups * 4 * sizeof(std::int64_t), STEP)) +
        STEP + HELD_SLACK;
    CAPTURE(sums);
    CAPTURE(quantiles);
    CAPTURE(predicted);
    auto both = run({sum, q});
    auto free = both();
    REQUIRE(free.has_value());
    const dstd::Vector<double> want = column_sums(*free);
    const std::size_t base = heap_base();
    const std::uint64_t disk_runs = ops::group_columns_runs();
    dstd::Result<DataFrame> tight = [&] {
        const CapGuard cap(base + predicted);
        return both();
    }();
    if (!tight) MESSAGE("refused: " << tight.error().message());
    REQUIRE(tight.has_value());
    CHECK(ops::group_columns_runs() == disk_runs);
    CHECK(column_sums(*tight) == want);
}

TEST_CASE("an eager group-by counts a UDAF state's growth once") {
    // Every row is a new group. Beside a sum alone, each wide UDAF adds the
    // growth copies of its state a group and its output, and nothing more.
    auto reg = make_udaf<WideState>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t N = std::int64_t{1} << 17;
    constexpr std::size_t WIDE = 4;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = (r * 7919) % N;
        v_v[static_cast<std::size_t>(r)] = r % 13;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_i64(v_v.data(), N));
    dstd::Vector<GroupAgg> sum_aggs{GroupAgg{Agg::Sum, "v", "sum"}};
    dstd::Vector<GroupAgg> wide_aggs = sum_aggs;
    const dstd::Vector<AggSpec> alone{AggSpec{AggOp::Sum, 0, "sum"}};
    dstd::Vector<AggSpec> with = alone;
    for (std::size_t w = 0; w < WIDE; ++w) {
        const dstd::String out = dstd::fmt<"w{}">(w);
        wide_aggs.push_back(udaf_agg(WideState::NAME, "v", out));
        AggSpec udaf{AggOp::Udaf, 0, out};
        udaf.fn = WideState::NAME;
        with.push_back(std::move(udaf));
    }
    auto run = [&](dstd::Vector<GroupAgg> aggs) {
        return [&frame, aggs] { return group_in_room(frame, aggs); };
    };
    constexpr std::size_t STEP = std::size_t{1} << 20;
    auto sums_op = run(sum_aggs);
    auto sums_free = sums_op();
    REQUIRE(sums_free.has_value());
    const std::size_t sums =
        first_room(sums_op, column_sums(*sums_free), std::size_t{16} << 20,
                   STEP, std::size_t{1} << 30);
    // The states a route makes, a partition or a lane each, at most this
    // many, and the admissions past the table a lone sum can stop at.
    constexpr std::size_t STATES = 256;
    constexpr std::size_t SLACK = std::size_t{8} << 20;
    const std::size_t more =
        static_cast<std::size_t>(N) *
            (AGG_GROWTH_COPIES *
                 (agg_group_bytes(with) - agg_group_bytes(alone)) +
             2 * sizeof(std::int64_t) * WIDE) +
        STATES * (agg_empty_bytes(with) - agg_empty_bytes(alone));
    const std::size_t predicted = room_with(sums, more, STEP) + SLACK;
    CAPTURE(sums);
    CAPTURE(more);
    CAPTURE(predicted);
    auto wide = run(wide_aggs);
    auto free = wide();
    REQUIRE(free.has_value());
    const dstd::Vector<double> want = column_sums(*free);
    const std::size_t base = heap_base();
    const std::uint64_t disk_runs = ops::group_columns_runs();
    dstd::Result<DataFrame> tight = [&] {
        const CapGuard cap(base + predicted);
        return wide();
    }();
    if (!tight) MESSAGE("refused: " << tight.error().message());
    REQUIRE(tight.has_value());
    CHECK(ops::group_columns_runs() == disk_runs);
    CHECK(column_sums(*tight) == want);
}

TEST_CASE("value_counts of equal values fits a cap with room for its ids") {
    // The ids take 4 bytes a row. A count table of 8 more would not fit, and
    // the cap keeps back at most 64 MiB of the room.
    constexpr std::int64_t N = 20'000'000;
    const dstd::Vector<std::int64_t> v(N, 7);
    const Series s = Series::flat_i64(v.data(), N);
    const std::size_t base = heap_base();
    const dstd::Result<DataFrame> out = [&] {
        const CapGuard cap(base + (std::size_t{184} << 20));
        return s.value_counts();
    }();
    REQUIRE(out.has_value());
    REQUIRE(out->num_rows() == 1);
    CHECK(out->column("count").data<std::int64_t>()[0] == N);
}
