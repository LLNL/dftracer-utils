// SPDX-License-Identifier: MIT
// A lazy group_by_dynamic keeps to its memory budget: windows leave as soon as
// they are final, too many open ones go to disk, and the answer stays the one
// of the whole frame in memory.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::live;
using dftu_utils_test::ok;
using dftu_utils_test::PeakSampler;
using exec::SinkRunProbe;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

struct SpillDir {
    dstd::TempDir dir = dftu_utils_test::make_temp_dir("dftu_group_dynamic_");
    dftu_utils_test::ScopedEnv var{"DFTRACER_UTILS_SPILL_DIR", dir.path()};
    SpillDir() = default;
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
    bool empty() const { return dftu_utils_test::list_dir(dir.path()).empty(); }
};

// A sum with a state of its own, which moves by a combine only.
struct WindowSum {
    static constexpr const char* NAME = "group_dynamic_window_sum";
    static constexpr UdafFlag FLAGS = UdafFlag::None;
    struct State {
        std::int64_t total = 0;
    };
    static dstd::Result<dstd::UniquePtr<WindowSum>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<WindowSum>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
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

GroupAgg agg(Agg op, dstd::StringView column, dstd::StringView out,
             double param = 0.0, dstd::StringView by = {}) {
    GroupAgg a;
    a.op = op;
    a.column = dstd::String(column);
    a.out = dstd::String(out);
    a.param = param;
    a.by = dstd::String(by);
    return a;
}

// ts: ascends with equal times, small steps and, now and then, a gap longer
// than any period of the grid; some are null when `nulls`.
DataFrame make_frame(std::int64_t rows, bool nulls) {
    dstd::Vector<std::int64_t> ts, i;
    dstd::Vector<double> x, d;
    dstd::Vector<dstd::String> t;
    const auto bytes = static_cast<std::size_t>(rows / 8 + 1);
    dstd::Vector<std::uint8_t> timed(bytes, 0xFF), valid(bytes, 0xFF);
    const auto clear = [](dstd::Vector<std::uint8_t>& bits, std::int64_t r) {
        bits[static_cast<std::size_t>(r >> 3)] &=
            static_cast<std::uint8_t>(~(1U << (r & 7)));
    };
    std::int64_t now = -57;
    for (std::int64_t r = 0; r < rows; ++r) {
        now += r % 701 == 700 ? 500 : (r * 7) % 3;
        ts.push_back(now);
        i.push_back((r * 17) % 13);
        x.push_back(static_cast<double>((r * 31) % 1001 - 500));
        d.push_back(1.0 / static_cast<double>(r % 997 + 3));
        t.push_back(dstd::fmt<"a text of row {}">(r * 7919 % rows));
        if (nulls && r % 11 == 0) clear(timed, r);
        if (r % 19 == 0) clear(valid, r);
    }
    return test_types::frame(
        {"ts", "i", "x", "d", "t"},
        Series::flat_i64(ts.data(), rows, timed.data()),
        Series::flat_i64(i.data(), rows),
        Series::flat_f64(x.data(), rows, valid.data()),
        Series::flat_f64(d.data(), rows),
        Series::strings(dstd::Span<const dstd::String>(t)));
}

// Aggregates whose value no order of the merges changes by a bit.
dstd::Vector<GroupAgg> exact_aggs() {
    GroupAgg own = agg(Agg::Udaf, "i", "own");
    own.fn = WindowSum::NAME;
    return {agg(Agg::Count, "", "n"),
            agg(Agg::Sum, "x", "sum"),
            agg(Agg::Mean, "x", "mean"),
            agg(Agg::Min, "d", "min"),
            agg(Agg::Max, "ts", "end"),
            agg(Agg::CountValid, "x", "valid"),
            agg(Agg::First, "t", "first"),
            agg(Agg::Last, "t", "last"),
            agg(Agg::ArgMax, "t", "argmax", 0.0, "i"),
            agg(Agg::ListSorted, "t", "list", 5.0, "i"),
            agg(Agg::SetUnion, "t", "set"),
            agg(Agg::BitOr, "i", "bits"),
            agg(Agg::Quantile, "x", "median", 0.5),
            std::move(own)};
}

dstd::Vector<GroupAgg> rounded_aggs() {
    return {agg(Agg::Sum, "d", "dsum"), agg(Agg::Mean, "d", "dmean"),
            agg(Agg::Var, "d", "dvar"),
            agg(Agg::CovarPop, "d", "dcov", 0.0, "x")};
}

dstd::Result<DataFrame> collected(const LazyFrame& plan,
                                  std::int64_t batch = 0) {
    return default_runtime().submit(plan.collect(batch)).get();
}

// Every byte of every column, so also the order and the types.
void check_same(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        dstd::String a, b;
        REQUIRE(spill::put_series(a, got.columns[c].materialize()).has_value());
        REQUIRE(
            spill::put_series(b, want.columns[c].materialize()).has_value());
        INFO("column " << doctest::String(
                 want.names[c].view().data(),
                 static_cast<unsigned>(want.names[c].size())));
        CHECK(got.names[c].view() == want.names[c].view());
        CHECK(got.columns[c].data_type() == want.columns[c].data_type());
        CHECK(a == b);
    }
}

void check_near(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 1; c < want.columns.size(); ++c) {
        const Series a = got.columns[c].materialize();
        const Series b = want.columns[c].materialize();
        std::int64_t far = 0;
        for (std::int64_t r = 0; r < a.length(); ++r) {
            if (a.is_null(r) != b.is_null(r)) ++far;
            if (a.is_null(r) || b.is_null(r)) continue;
            const double x = a.data<double>()[r], y = b.data<double>()[r];
            far += std::fabs(x - y) > 1e-12 * std::max(1.0, std::fabs(y));
        }
        INFO("column " << doctest::String(
                 want.names[c].view().data(),
                 static_cast<unsigned>(want.names[c].size())));
        CHECK(far == 0);
    }
}

struct Streamed {
    std::size_t peak = 0;
    std::int64_t windows = 0;
    std::int64_t largest = 0;
    bool ascends = true;
    double total = 0.0;
};

// Streams `plan` and drops each piece, so what is held is the operator's own.
// The window start is column 0 and a Float64 is column 1.
coro::CoroTask<dstd::Result<Streamed>> drain(LazyFrame plan,
                                             std::int64_t batch = 0) {
    Streamed out;
    std::int64_t last = INT64_MIN;
    auto stream = plan.stream(batch);
    while (true) {
        auto piece = co_await stream.next();
        if (!piece) break;
        if (!*piece) co_return piece->error();
        const DataFrame& f = **piece;
        const auto starts = f.columns[0].values<std::int64_t>();
        const auto values = f.columns[1].values<double>();
        for (std::size_t r = 0; r < starts.size(); ++r) {
            out.ascends = out.ascends && (out.windows == 0 || starts[r] > last);
            last = starts[r];
            out.total += values[r];
            ++out.windows;
        }
        out.largest = std::max(out.largest, f.num_rows());
    }
    co_return out;
}

Streamed measured(const LazyFrame& plan, std::int64_t batch = 0) {
    // Its start makes the threads, which are not the operator's memory.
    Runtime& runtime = default_runtime();
    const std::size_t before = live();
    PeakSampler sampler;
    Streamed out = ok(runtime.submit(drain(plan, batch)).get());
    out.peak = sampler.stop() - before;
    return out;
}

// Row 1 opens a window at each of the `period` times up to its own.
constexpr std::int64_t WIDE = 1'000'000;
DataFrame two_rows() {
    return test_types::frame({"ts", "x"}, test_types::i64s({0, WIDE}),
                             test_types::i64s({3, 4}).cast(TypeId::Float64));
}

// ts: 0, 1, 2 and so on. x: ts modulo 1000.
DataFrame counted(std::int64_t rows) {
    dstd::Vector<std::int64_t> ts;
    dstd::Vector<double> x;
    for (std::int64_t r = 0; r < rows; ++r) {
        ts.push_back(r);
        x.push_back(static_cast<double>(r % 1000));
    }
    return test_types::frame({"ts", "x"}, Series::flat_i64(ts.data(), rows),
                             Series::flat_f64(x.data(), rows));
}

LazyFrame wide_windows(Agg op) {
    return two_rows().lazy().group_by_dynamic("ts", 1, WIDE,
                                              {agg(op, "x", "v", 0.5)});
}

void check_wide(const Streamed& got) {
    CHECK(got.windows == WIDE + 1);
    CHECK(got.ascends);
    CHECK(got.total == 3.0 + 4.0 * static_cast<double>(WIDE));
}

}  // namespace

TEST_CASE("a budget changes no window, no order, no type and no value") {
    auto own = make_udaf<WindowSum>();
    REQUIRE(own.has_value());
    std::uint64_t spilled = 0;
    bool nulls = false;
    SUBCASE("rows with no nulls") { nulls = false; }
    SUBCASE("rows with nulls") { nulls = true; }
    const DataFrame in = make_frame(1000, nulls);
    for (const std::int64_t every : {1, 7, 40})
        for (const std::int64_t period : {1, 30, 200})
            for (const char* offset : {"0", "3", "min"}) {
                CAPTURE(nulls);
                CAPTURE(every);
                CAPTURE(period);
                CAPTURE(offset);
                const bool from_min = offset[0] == 'm';
                const std::int64_t origin = offset[0] == '3' ? 3 : 0;
                const auto whole = [&](dstd::Vector<GroupAgg> aggs) {
                    return ok(in.group_by_dynamic("ts", every, period,
                                                  std::move(aggs), origin,
                                                  from_min));
                };
                const auto lazy = [&](dstd::Vector<GroupAgg> aggs,
                                      std::uint64_t budget,
                                      std::int64_t batch) {
                    LazyFrame plan = in.lazy().group_by_dynamic(
                        "ts", every, period, std::move(aggs), origin, from_min);
                    if (budget != 0) plan = plan.memory_budget(budget);
                    return ok(collected(plan, batch));
                };
                const DataFrame want = whole(exact_aggs());
                const DataFrame near = whole(rounded_aggs());
                const dstd::Pair<std::uint64_t, std::int64_t> runs[] = {
                    {0, 97}, {250'000, 97}, {1'000'000, 5000}};
                for (const auto& [budget, batch] : runs) {
                    CAPTURE(budget);
                    CAPTURE(batch);
                    const std::uint64_t spills =
                        lazy_internal::group_by_spills();
                    check_same(lazy(exact_aggs(), budget, batch), want);
                    check_near(lazy(rounded_aggs(), budget, batch), near);
                    spilled += lazy_internal::group_by_spills() != spills;
                }
            }
    MESSAGE("runs that spilled " << spilled);
    CHECK(spilled >= 6);
}

TEST_CASE("one row in a million windows stays within its budget") {
    const SpillDir dir;
    for (const std::size_t budget : {MIB, 4 * MIB})
        for (const Agg op : {Agg::Sum, Agg::Quantile}) {
            CAPTURE(budget);
            CAPTURE(static_cast<int>(op));
            const std::uint64_t spills = lazy_internal::group_by_spills();
            const Streamed got =
                measured(wide_windows(op).memory_budget(budget));
            check_wide(got);
            CHECK(lazy_internal::group_by_spills() > spills);
            MESSAGE("peak " << got.peak << " budget " << budget);
            // The rest is for what does not grow with the budget.
            CHECK(got.peak <= 3 * budget + MIB / 4);
            CHECK(got.largest < WIDE / 10);
            CHECK(dir.empty());
        }
}

TEST_CASE("open windows that keep their values stay within the budget") {
    // 50 windows are open at a time, each with 50,000 values.
    constexpr std::int64_t ROWS = 200'000;
    const DataFrame in = counted(ROWS);
    const SpillDir dir;
    const std::uint64_t spills = lazy_internal::group_by_spills();
    const Streamed got =
        measured(in.lazy()
                     .group_by_dynamic("ts", 1000, 50'000,
                                       {agg(Agg::Quantile, "x", "median", 0.5)})
                     .memory_budget(4 * MIB));
    CHECK(got.windows == ROWS / 1000);
    CHECK(got.ascends);
    CHECK(got.total == 499.5 * static_cast<double>(ROWS / 1000));
    CHECK(lazy_internal::group_by_spills() > spills);
    MESSAGE("peak " << got.peak);
    CHECK(got.peak <= 3 * 4 * MIB);
    CHECK(dir.empty());
}

TEST_CASE("short windows of a large batch leave slice by slice") {
    // The windows of one batch take many times the budget, the open ones few
    // bytes.
    constexpr std::int64_t ROWS = 1'000'000;
    const DataFrame in = counted(ROWS);
    const SpillDir dir;
    const std::uint64_t spills = lazy_internal::group_by_spills();
    const Streamed got =
        measured(in.lazy()
                     .group_by_dynamic("ts", 1, 3, {agg(Agg::Sum, "x", "v")})
                     .memory_budget(MIB),
                 200'000);
    CHECK(got.windows == ROWS);
    CHECK(got.ascends);
    // Row 1 is in two windows, as none starts before row 0.
    CHECK(got.total == 3 * 499.5 * static_cast<double>(ROWS) - 1);
    CHECK(lazy_internal::group_by_spills() == spills);
    MESSAGE("peak " << got.peak);
    CHECK(got.peak <= MIB);
    CHECK(dir.empty());
}

TEST_CASE("windows that close leave without a copy of the open ones") {
    // 100 windows are open at a time and keep 5 MB of values. Each batch closes
    // two of them.
    constexpr std::int64_t PERIOD = 12'500;
    constexpr std::size_t STATE = std::size_t{100} * PERIOD / 2 * 8;
    const DataFrame in = counted(3 * PERIOD);
    const std::uint64_t spills = lazy_internal::group_by_spills();
    const Streamed got =
        measured(in.lazy()
                     .group_by_dynamic("ts", PERIOD / 100, PERIOD,
                                       {agg(Agg::Quantile, "x", "v", 0.5)})
                     .memory_budget(512 * MIB),
                 250);
    CHECK(got.ascends);
    CHECK(got.windows == 300);
    CHECK(lazy_internal::group_by_spills() == spills);
    // A copy of the open windows would add STATE and more.
    MESSAGE("peak " << got.peak << " state " << STATE);
    CHECK(got.peak <= STATE * 5 / 2);
}

TEST_CASE("a hard cap gives the windows or a typed error") {
    const auto got = fresh_process::run("hard cap: a million open windows");
    CHECK(got.ok());
}

TEST_CASE("hard cap: a million open windows" * doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    const LazyFrame sum = wide_windows(Agg::Sum);
    const LazyFrame median = wide_windows(Agg::Quantile);
    std::size_t finished = 0;
    for (const LazyFrame* plan : {&sum, &median})
        for (const std::size_t room : {2, 8, 16, 32, 64}) {
            CAPTURE(room);
            const CapGuard cap(cap_with(room * MIB));
            auto got = default_runtime().submit(drain(*plan)).get();
            if (!got) {
                CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
                CHECK(room < 32);
                continue;
            }
            check_wide(*got);
            ++finished;
        }
    CHECK(finished >= 4);
}

TEST_CASE("folds refused under a hard cap change no window") {
    struct Forced {
        ~Forced() {
            exec::sink_run_probe().refuse_at = SinkRunProbe::NONE;
            exec::sink_run_probe().refusals = 0;
        }
    };
    const DataFrame in = make_frame(3000, true);
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.pop_back();
    const DataFrame want = ok(in.group_by_dynamic("ts", 7, 200, aggs));
    const CapGuard cap(cap_with(256 * MIB));
    if (memory::config().backend == memory::Backend::System) return;
    const std::uint64_t splits = exec::sink_run_probe().splits;
    const std::uint64_t spills = lazy_internal::group_by_spills();
    for (const std::int64_t at : {SinkRunProbe::EVERY, std::int64_t{0}})
        for (const std::uint64_t refusals : {1, 3}) {
            // Three refusals of every fold cut the rest of a morsel to one row.
            if (at == SinkRunProbe::EVERY && refusals > 1) continue;
            CAPTURE(at);
            CAPTURE(refusals);
            const Forced forced;
            exec::sink_run_probe().refusals = refusals;
            exec::sink_run_probe().refuse_at = at;
            check_same(ok(collected(in.lazy()
                                        .group_by_dynamic("ts", 7, 200, aggs)
                                        .memory_budget(64 * MIB),
                                    500)),
                       want);
        }
    CHECK(exec::sink_run_probe().splits > splits);
    CHECK(lazy_internal::group_by_spills() > spills);
}

TEST_CASE("a stream dropped half way leaves no file") {
    const SpillDir dir;
    const auto read_one = [](LazyFrame plan,
                             const SpillDir& files) -> coro::CoroTask<bool> {
        auto stream = plan.stream(100);
        auto piece = co_await stream.next();
        // The first window closes in memory; the next piece is read back.
        auto more = co_await stream.next();
        co_return piece&& more && piece->has_value() && more->has_value() &&
            !files.empty();
    };
    auto reading = read_one(wide_windows(Agg::Sum).memory_budget(4 * MIB), dir);
    CHECK(ok(default_runtime().submit(std::move(reading)).get()));
    CHECK(dir.empty());
}

TEST_CASE("a pull of one window reads no more parts than it needs") {
    constexpr std::int64_t WINDOWS = 640;
    const DataFrame in = test_types::frame(
        {"ts", "x"}, test_types::i64s({0, WINDOWS}), test_types::i64s({3, 4}));
    const SpillDir dir;
    // The files with data once two windows are read. The budget lets a part
    // hold one window, so each part read is split into a file per window.
    const auto files_made = [](LazyFrame plan,
                               const SpillDir& files) -> coro::CoroTask<int> {
        auto stream = plan.stream(1);
        for (int i = 0; i < 2; ++i) {
            auto piece = co_await stream.next();
            if (!piece || !piece->has_value()) co_return -1;
        }
        int made = 0;
        for (const auto& e : dftu_utils_test::walk_dir(files.dir.path()))
            made += e.kind == dstd::fs::FileKind::File && e.size > 0 ? 1 : 0;
        co_return made;
    };
    auto counting = files_made(
        in.lazy()
            .group_by_dynamic("ts", 1, WINDOWS, {agg(Agg::Sum, "x", "v")})
            .memory_budget(1),
        dir);
    const int made = ok(default_runtime().submit(std::move(counting)).get());
    CHECK(made > 0);
    CHECK(made < WINDOWS / 4);
}

TEST_CASE("a write that fails gives its error and leaves no file") {
    struct SmallFiles {
        rlimit before{};
        SmallFiles() {
            ::signal(SIGXFSZ, SIG_IGN);
            REQUIRE(::getrlimit(RLIMIT_FSIZE, &before) == 0);
            rlimit small = before;
            small.rlim_cur = 64;
            REQUIRE(::setrlimit(RLIMIT_FSIZE, &small) == 0);
        }
        ~SmallFiles() {
            ::setrlimit(RLIMIT_FSIZE, &before);
            ::signal(SIGXFSZ, SIG_DFL);
        }
    };
    const SpillDir dir;
    const LazyFrame plan = wide_windows(Agg::Sum).memory_budget(4 * MIB);
    const auto got = [&] {
        const SmallFiles guard;
        return default_runtime().submit(drain(plan)).get();
    }();
    dftu_utils_test::expect_error(got, common::ErrorCode::Io);
    CHECK(dir.empty());
    check_wide(ok(default_runtime().submit(drain(plan)).get()));
}

TEST_CASE("an input with no window gives the types of the eager result") {
    const auto text = [] {
        const dstd::Vector<dstd::String> t{"a", "b", "c"};
        return Series::strings(dstd::Span<const dstd::String>(t));
    };
    const dstd::Vector<dstd::String> names{"ts", "i", "t"};
    const DataFrame untimed =
        test_types::frame(names, test_types::i64s({1, 2, 3}, {0}),
                          test_types::i64s({1, 2, 3}), text());
    // Each window ends 3 past a multiple of 10.
    const DataFrame gaps =
        test_types::frame(names, test_types::i64s({7, 17, 29}),
                          test_types::i64s({1, 2, 3}), text());
    const DataFrame none = gaps.slice(0, 0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "i", "s"),
                                      agg(Agg::First, "t", "f")};
    // The window column has the name "ts_" beside an aggregate of "ts".
    const DataFrame twin =
        test_types::frame({"ts", "ts_"}, test_types::i64s({7}),
                          test_types::i64s({1}).cast(TypeId::String));
    const dstd::Vector<GroupAgg> last{agg(Agg::Max, "ts", "last")};
    check_same(
        ok(collected(twin.lazy().group_by_dynamic("ts", 10, 3, last), 2)),
        ok(twin.group_by_dynamic("ts", 10, 3, last)));
    for (const DataFrame* in : {&none, &untimed, &gaps})
        for (const std::uint64_t budget : {std::size_t{0}, MIB}) {
            CAPTURE(in - &none);
            CAPTURE(budget);
            const DataFrame want = ok(in->group_by_dynamic("ts", 10, 3, aggs));
            REQUIRE(want.num_rows() == 0);
            CHECK(want.columns[1].type() == TypeId::Int64);
            CHECK(want.columns[2].type() == TypeId::String);
            LazyFrame plan = in->lazy().group_by_dynamic("ts", 10, 3, aggs);
            if (budget != 0) plan = plan.memory_budget(budget);
            check_same(ok(collected(plan, 2)), want);
        }
}

TEST_CASE("times at the ends of the Int64 range are in their windows") {
    constexpr std::int64_t FAR = 5'000'000'000'000'000'000;
    struct Input {
        dstd::Vector<std::int64_t> ts;
        std::int64_t every;
        std::int64_t period;
        std::int64_t windows;
        // The largest sum of a window, or 0 for no check.
        std::int64_t most = 0;
        std::int64_t origin = 0;
    };
    const Input inputs[] = {
        // The last two times are in one window, 2^64 past the first start.
        {{INT64_MIN + 5, INT64_MAX - 807, INT64_MAX}, 1000, 1000, 2, 6},
        {{INT64_MIN + 5, INT64_MAX - 807, INT64_MAX}, 1000, 3000, 4, 6},
        {{INT64_MIN, INT64_MAX, INT64_MAX}, 1, 1, 2, 6},
        // The first start wraps to that of the last window.
        {{INT64_MIN, INT64_MAX, INT64_MAX}, 1024, 1024, 1, 7, 1},
        {{INT64_MIN + 1, INT64_MIN + 5, INT64_MIN + 2000}, 1, 1, 3},
        {{INT64_MIN + 1, INT64_MIN + 5, INT64_MIN + 2000}, 1, 10, 15},
        {{INT64_MIN + 1, INT64_MIN + 5, INT64_MIN + 9000}, 1, 5000, 5005},
        // The start of the first window is no Int64 and wraps.
        {{INT64_MIN + 5, INT64_MIN + 2000, INT64_MIN + 2001}, 1000, 1000, 2},
        {{INT64_MIN + 5, INT64_MIN + 2000, INT64_MIN + 2001}, 1000, 3000, 3},
        {{-FAR, FAR, FAR + 10}, 1000, 1000, 2},
        {{-FAR, FAR, FAR + 10}, 1000, 3000, 4},
        {{-FAR, FAR, FAR + 10}, 1000, 5'000'000, 5001},
        {{INT64_MIN, INT64_MAX - 1, INT64_MAX}, 1, 3, 5}};
    const SpillDir dir;
    for (const Input& input : inputs) {
        const DataFrame in =
            test_types::frame({"ts", "i"}, test_types::i64s(input.ts),
                              test_types::i64s({1, 2, 4}));
        const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "i", "s"),
                                          agg(Agg::Max, "ts", "last"),
                                          agg(Agg::Quantile, "i", "m", 0.5)};
        CAPTURE(input.ts.front());
        CAPTURE(input.every);
        CAPTURE(input.period);
        const DataFrame want = ok(in.group_by_dynamic(
            "ts", input.every, input.period, aggs, input.origin));
        CHECK(want.num_rows() == input.windows);
        if (input.most != 0) {
            const Series sums = want.columns[1].materialize();
            const std::int64_t* const s = sums.data<std::int64_t>();
            CHECK(*std::max_element(s, s + sums.length()) == input.most);
        }
        const LazyFrame plan = in.lazy().group_by_dynamic(
            "ts", input.every, input.period, aggs, input.origin);
        for (const std::int64_t batch : {1, 100}) {
            CAPTURE(batch);
            check_same(ok(collected(plan, batch)), want);
            const std::uint64_t spills = lazy_internal::group_by_spills();
            check_same(ok(collected(plan.memory_budget(200'000), batch)), want);
            if (input.windows > 5000)
                CHECK(lazy_internal::group_by_spills() > spills);
        }
    }
    CHECK(dir.empty());
}

TEST_CASE("the layout of the columns changes no window") {
    constexpr std::int64_t ROWS = 600;
    // With no null time the rows of a slice follow each other.
    bool nulls = false;
    SUBCASE("null times") { nulls = true; }
    SUBCASE("each row has a time") {}
    DataFrame flat = make_frame(ROWS, nulls);
    flat.names.push_back(dstd::SharedString("l"));
    flat.columns.push_back(flat.columns[4].str_split(" "));
    const auto with = [&](auto&& change) {
        DataFrame out = flat.slice(0, ROWS);
        for (Series& c : out.columns) c = change(c);
        return out;
    };
    DataFrame chunked = flat.slice(0, 250);
    const DataFrame rest = flat.slice(250, ROWS - 250);
    for (std::size_t c = 0; c < flat.columns.size(); ++c) {
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        for (const DataFrame* part :
             {static_cast<const DataFrame*>(&chunked), &rest})
            chunks.push_back(
                dstd::make_shared<dftu_series>(*part->columns[c].handle()));
        chunked.columns[c] = Series{make_chunked(std::move(chunks))};
    }
    dstd::Vector<std::int64_t> kept;
    for (std::int64_t r = 0; r < ROWS; ++r)
        if (r % 5 != 0) kept.push_back(r);
    const DataFrame selected =
        with([&](const Series& c) { return select_rows(c, kept); });
    const std::int64_t one[] = {1};
    const DataFrame constant = with([&](const Series& c) {
        auto* same = new dftu_series(*c.take(one).handle());
        same->encoding = Encoding::Constant;
        same->length = ROWS;
        // Its bit is for one row, which is valid.
        same->validity = {};
        return Series{same};
    });
    const DataFrame coded = with([&](const Series& c) {
        return c.type() == TypeId::String ? c.dictionary_encode() : c.share();
    });
    CHECK(chunked.columns[0].encoding() == Encoding::Chunked);
    CHECK(selected.columns[0].encoding() == Encoding::Selection);
    CHECK(coded.columns[4].encoding() == Encoding::Dictionary);
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.pop_back();
    aggs.push_back(agg(Agg::First, "l", "words"));
    const DataFrame* const inputs[] = {&flat, &chunked, &selected, &constant,
                                       &coded};
    constexpr std::int64_t PERIODS[] = {1, 2, 16};
    dstd::Vector<DataFrame> wants;
    for (const DataFrame* in : inputs)
        for (const std::int64_t period : PERIODS) {
            DataFrame plain = in->slice(0, in->num_rows());
            for (Series& c : plain.columns) c = c.materialize();
            wants.push_back(ok(plain.group_by_dynamic("ts", 1, period, aggs)));
        }
    const auto check_all = [&](std::uint64_t budget) {
        auto want = wants.begin();
        for (const DataFrame* in : inputs)
            for (const std::int64_t period : PERIODS) {
                CAPTURE(wants.end() - want);
                CAPTURE(budget);
                LazyFrame plan =
                    in->lazy().group_by_dynamic("ts", 1, period, aggs);
                if (budget != 0) plan = plan.memory_budget(budget);
                for (const std::int64_t batch : {97, 5000})
                    check_same(ok(collected(plan, batch)), *want);
                ++want;
            }
    };
    check_all(0);
    const std::uint64_t spills = lazy_internal::group_by_spills();
    check_all(50'000);
    CHECK(lazy_internal::group_by_spills() > spills);
    if (memory::config().backend == memory::Backend::System) return;
    const CapGuard cap(cap_with(64 * MIB));
    check_all(16 * MIB);
}

TEST_CASE("a time below the one before is refused after windows were sent") {
    dstd::Vector<std::int64_t> ts;
    for (std::int64_t r = 0; r < 1000; ++r) ts.push_back(r);
    ts[900] = 5;
    const DataFrame in = test_types::frame(
        {"ts", "x"}, Series::flat_i64(ts.data(), 1000),
        Series::flat_i64(ts.data(), 1000).cast(TypeId::Float64));
    const SpillDir dir;
    for (const std::uint64_t budget : {std::size_t{4000}, MIB}) {
        const auto got = collected(
            in.lazy()
                .group_by_dynamic("ts", 1, 50, {agg(Agg::Sum, "x", "s")})
                .memory_budget(budget),
            100);
        REQUIRE_FALSE(got.has_value());
        CHECK(dstd::StringView(got.error().c_str())
                  .find("ts must ascend, 5 follows 899") !=
              dstd::StringView::npos);
        CHECK(dir.empty());
    }
}

TEST_CASE("a hard cap leaves room for each case of its own") {
    for (const char* name :
         {"hard cap: a time far past a full stage",
          "hard cap: the last row of a morsel of long texts",
          "hard cap: a cluster of windows far from the first",
          "hard cap: a result that needs its order after the fold",
          "hard cap: windows at both ends of the Int64 range"}) {
        CAPTURE(name);
        CHECK(fresh_process::run(name).ok());
    }
}

TEST_CASE("hard cap: a time far past a full stage" * doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t PERIOD = 200;
    dstd::Vector<std::int64_t> ts;
    for (std::int64_t r = 0; r <= 10 * PERIOD; ++r) ts.push_back(r);
    ts.push_back(100 * PERIOD);
    const auto rows = static_cast<std::int64_t>(ts.size());
    const DataFrame in = test_types::frame(
        {"ts", "x"}, Series::flat_i64(ts.data(), rows),
        Series::flat_i64(ts.data(), rows).cast(TypeId::Float64));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "x", "q", 0.5)};
    const DataFrame want = ok(in.group_by_dynamic("ts", 1, PERIOD, aggs));
    const LazyFrame plan = in.lazy().group_by_dynamic("ts", 1, PERIOD, aggs);
    // The first run makes the threads and their heaps, which are no part of
    // the room.
    check_same(ok(collected(plan, 5000)), want);
    for (const std::size_t room : {2816, 2944, 3072, 3200, 3328}) {
        CAPTURE(room);
        const std::uint64_t spills = lazy_internal::group_by_spills();
        const CapGuard cap(cap_with(room * 1024));
        const auto got = collected(plan, 5000);
        INFO("error " << doctest::String(got ? ""
                                             : got.error().format().c_str()));
        CHECK(lazy_internal::group_by_spills() > spills);
        CHECK(got.has_value());
        if (got) check_same(*got, want);
    }
}

TEST_CASE("hard cap: the last row of a morsel of long texts" *
          doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t ROWS = 12'000;
    constexpr std::size_t LAST = 200'000;
    const DataFrame flat = [&] {
        const dstd::Vector<dstd::String> t = [&] {
            dstd::Vector<dstd::String> out(ROWS - 1, dstd::String(1024, 'a'));
            out.emplace_back(LAST, 'b');
            return out;
        }();
        return test_types::frame(
            {"ts", "t"}, counted(ROWS).columns[0].share(),
            Series::strings(dstd::Span<const dstd::String>(t)));
    }();
    dstd::Vector<std::int64_t> all;
    for (std::int64_t r = 0; r < ROWS; ++r) all.push_back(r);
    const DataFrame selected =
        test_types::frame({"ts", "t"}, flat.columns[0].share(),
                          select_rows(flat.columns[1], all));
    // An eighth of the cap takes all rows in one slice, the free room does not.
    constexpr std::size_t CAP = 256 * MIB;
    const auto lengths =
        [](LazyFrame plan) -> coro::CoroTask<dstd::Result<std::size_t>> {
        std::size_t bytes = 0;
        auto stream = plan.stream(ROWS);
        while (true) {
            auto piece = co_await stream.next();
            if (!piece) break;
            if (!*piece) co_return piece->error();
            const Series texts = (*piece)->columns[1].materialize();
            for (std::int64_t r = 0; r < texts.length(); ++r)
                bytes += texts.string_at(r).size();
        }
        co_return bytes;
    };
    for (const DataFrame* in : {&flat, &selected})
        for (const std::size_t want : {14, 18, 22, 26}) {
            CAPTURE(in == &selected);
            CAPTURE(want);
            const CapGuard guard(CAP);
            const std::size_t free =
                memory::detail::fallible_cap_for(CAP) - heap_base();
            const dstd::Vector<char> ballast(free - want * MIB, 'x');
            auto reading = lengths(
                in->lazy()
                    .group_by_dynamic("ts", 1, 1, {agg(Agg::First, "t", "f")})
                    .memory_budget(CAP));
            const auto got = default_runtime().submit(std::move(reading)).get();
            INFO("error " << doctest::String(
                     got ? "" : got.error().format().c_str()));
            CHECK(got.has_value());
            if (got) CHECK(*got == (ROWS - 1) * 1024 + LAST);
        }
}

TEST_CASE("hard cap: a cluster of windows far from the first" *
          doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t FAR = 1'000'000'000'000'000;
    constexpr std::int64_t NEAR = 4;
    constexpr std::int64_t PERIOD = 2000;
    dstd::Vector<std::int64_t> ts;
    for (std::int64_t r = 0; r < NEAR; ++r) ts.push_back(r);
    for (std::int64_t r = 0; r < PERIOD; ++r) ts.push_back(FAR + r);
    const auto rows = static_cast<std::int64_t>(ts.size());
    const DataFrame in = test_types::frame(
        {"ts", "x"}, Series::flat_i64(ts.data(), rows),
        Series::flat_i64(ts.data(), rows).cast(TypeId::Float64));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "x", "q", 0.5)};
    const DataFrame want = ok(in.group_by_dynamic("ts", 1, PERIOD, aggs));
    const SpillDir dir;
    const CapGuard cap(cap_with(32 * MIB));
    // The first windows are still held when the far ones are listed, so one
    // range of keys covers both.
    exec::sink_run_probe().refusals = 1;
    exec::sink_run_probe().refuse_at = 1;
    const auto got = collected(in.lazy()
                                   .group_by_dynamic("ts", 1, PERIOD, aggs)
                                   .memory_budget(4 * MIB),
                               NEAR);
    INFO("error " << doctest::String(got ? "" : got.error().format().c_str()));
    REQUIRE(got.has_value());
    check_same(*got, want);
    CHECK(dir.empty());
}

TEST_CASE("hard cap: a result that needs its order after the fold" *
          doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    const auto texts_from = [](std::int64_t first, std::int64_t num_rows) {
        dstd::Vector<std::int64_t> ts;
        dstd::Vector<dstd::String> text;
        const dstd::String pad(100, 'x');
        for (std::int64_t r = 0; r < num_rows; ++r) {
            ts.push_back(first + r);
            text.push_back(dstd::fmt<"{}{:020}">(pad, r));
        }
        return test_types::frame({"ts", "v"},
                                 Series::flat_i64(ts.data(), num_rows),
                                 Series::strings(text));
    };
    const dstd::Vector<GroupAgg> few{agg(Agg::First, "v", "a"),
                                     agg(Agg::Last, "v", "b"),
                                     agg(Agg::ListSorted, "v", "c", 5.0, "ts")};
    dstd::Vector<GroupAgg> all = few;
    all.push_back(agg(Agg::SetUnion, "v", "d"));
    struct Input {
        DataFrame frame;
        const dstd::Vector<GroupAgg>& aggs;
        std::int64_t every;
        std::int64_t period;
        // The first window would start below INT64_MIN, so it starts at the top
        // of the range: the first one of the fold is the last of the result.
        bool is_first_last;
    };
    const Input inputs[] = {{texts_from(0, 40'000), all, 1, 1, false},
                            {texts_from(0, 40'000), all, 1, 2, false},
                            {texts_from(INT64_MIN, 600), few, 5, 700, true}};
    for (const Input& in : inputs) {
        CAPTURE(in.period);
        CAPTURE(in.is_first_last);
        const DataFrame want =
            ok(in.frame.group_by_dynamic("ts", in.every, in.period, in.aggs));
        CHECK((want.columns[0].values<std::int64_t>().back() > INT64_MAX / 2) ==
              in.is_first_last);
        int eager_done_count = 0, spilled_count = 0, held_count = 0;
        // The eager result takes the most room, up to the last one here.
        for (std::size_t room = 8;
             room <= 160 || (eager_done_count == 0 && room <= 1280);
             room += room < 160 ? 8 : room)
            for (const bool is_lazy : {false, true}) {
                CAPTURE(room);
                CAPTURE(is_lazy);
                const std::uint64_t spill_count =
                    lazy_internal::group_by_spills();
                const auto got = [&]() -> dstd::Result<DataFrame> {
                    const CapGuard cap(cap_with(room * MIB));
                    if (!is_lazy)
                        return in.frame.group_by_dynamic("ts", in.every,
                                                         in.period, in.aggs);
                    return collected(in.frame.lazy().group_by_dynamic(
                        "ts", in.every, in.period, in.aggs));
                }();
                if (!got) {
                    CHECK(got.error().condition() ==
                          dstd::Condition::OutOfMemory);
                    continue;
                }
                check_same(*got, want);
                if (!is_lazy)
                    ++eager_done_count;
                else if (lazy_internal::group_by_spills() != spill_count)
                    ++spilled_count;
                else
                    ++held_count;
            }
        CHECK(eager_done_count > 0);
        CHECK(spilled_count + held_count > 0);
        // Parts on disk are in order, so the sort is for a fold in memory.
        if (in.is_first_last) CHECK(held_count > 0);
    }
}

TEST_CASE("hard cap: windows at both ends of the Int64 range" *
          doctest::skip()) {
    fresh_process::announce();
    if (memory::config().backend == memory::Backend::System) return;
    const DataFrame in = test_types::frame(
        {"ts", "x"}, test_types::i64s({INT64_MIN, INT64_MAX, INT64_MAX}),
        test_types::i64s({1, 2, 4}));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    for (const std::int64_t period : {1, 3}) {
        CAPTURE(period);
        const DataFrame want = ok(in.group_by_dynamic("ts", 1, period, aggs));
        const CapGuard cap(cap_with(32 * MIB));
        // The first window is on disk before the last one is folded.
        exec::sink_run_probe().refusals = 1;
        exec::sink_run_probe().refuse_at = 1;
        const auto got = collected(in.lazy()
                                       .group_by_dynamic("ts", 1, period, aggs)
                                       .memory_budget(4 * MIB),
                                   1);
        REQUIRE(got.has_value());
        check_same(*got, want);
    }
}
