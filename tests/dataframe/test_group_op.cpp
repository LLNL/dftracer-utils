// SPDX-License-Identifier: MIT
// The lazy group-by folds on many threads, waits for room under a hard cap and
// sends its groups to disk, and gives the answers of one fold in memory.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/exec/run.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;
using exec::SinkRunProbe;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

thread_local bool t_in_pool = false;

// A pool of `count` threads of its own, so that a fold runs on exactly as many
// threads as the case asks for.
struct Threads {
    explicit Threads(std::size_t threads) : count(threads) {
        set_parallel_backend(
            [](void* self, std::int64_t n, std::int64_t grain,
               void (*body)(void*, std::int64_t, std::int64_t), void* ctx) {
                const std::int64_t step = std::max<std::int64_t>(1, grain);
                const std::size_t want = static_cast<Threads*>(self)->count;
                std::atomic<std::int64_t> next{0};
                auto work = [&] {
                    const bool before = t_in_pool;
                    t_in_pool = true;
                    for (std::int64_t b = next.fetch_add(step); b < n;
                         b = next.fetch_add(step))
                        body(ctx, b, std::min(n, b + step));
                    t_in_pool = before;
                };
                dstd::Vector<dstd::Thread> pool;
                if (!t_in_pool && n > step)
                    for (std::size_t t = 1; t < want; ++t)
                        pool.emplace_back(work);
                work();
                for (dstd::Thread& t : pool) t.join();
            },
            this,
            [](void* self) { return static_cast<Threads*>(self)->count; });
    }
    ~Threads() { install_runtime_parallel_backend(); }
    Threads(const Threads&) = delete;
    Threads& operator=(const Threads&) = delete;
    std::size_t count;
};

struct CapGuard {
    explicit CapGuard(std::size_t cap) {
        memory::Config capped;
        capped.hard_cap = cap;
        capped.budget = cap;
        memory::configure(capped);
    }
    ~CapGuard() { memory::configure(memory::Config{}); }
    CapGuard(const CapGuard&) = delete;
    CapGuard& operator=(const CapGuard&) = delete;
};

// The system heap takes no hard cap, so nothing is refused on it.
bool cap_holds() {
    if (memory::config().backend == memory::Backend::System) return false;
    REQUIRE(memory::explicit_hard_cap() != 0);
    return true;
}

std::size_t heap_base() {
    memory::detail::trim(memory::detail::Mode::All);
    return memory::detail::backed_total();
}

// The hard cap that leaves data `room` bytes past the heap base. The cap keeps
// back more on a machine with more processors, for the heaps of its threads.
std::size_t cap_with(std::size_t room) {
    const std::size_t want = heap_base() + room;
    std::size_t cap = want;
    while (memory::detail::fallible_cap_for(cap) < want)
        cap += want - memory::detail::fallible_cap_for(cap);
    return cap;
}

// What the runs of this guard's life are made to do.
struct Forced {
    Forced() { exec::sink_run_probe().most_asks = 0; }
    ~Forced() {
        SinkRunProbe& probe = exec::sink_run_probe();
        probe.refuse_at = SinkRunProbe::NONE;
        probe.refusals = 0;
        probe.spill_at = SinkRunProbe::NONE;
        ops::group_by_probe().max_depth = -1;
        ops::group_by_probe().sort_bytes = 0;
    }
    Forced(const Forced&) = delete;
    Forced& operator=(const Forced&) = delete;
};

struct Counts {
    std::uint64_t runs = ops::group_by_probe().runs;
    std::uint64_t partials = ops::group_by_probe().partials;
    std::uint64_t written = ops::group_by_probe().states_written;
    std::uint64_t sliced = ops::group_by_probe().sliced_groups;
    std::uint64_t slices = ops::group_by_probe().slices;
    std::uint64_t sorted = ops::group_by_probe().sorted_parts;
    std::uint64_t sort_runs = ops::group_by_probe().sorted_runs;
    std::uint64_t folds = exec::sink_run_probe().folds;
    std::uint64_t rows = exec::sink_run_probe().rows;
    std::uint64_t splits = exec::sink_run_probe().splits;
    std::uint64_t spills = exec::sink_run_probe().spills;

    Counts since() const {
        Counts now;
        now.runs -= runs;
        now.partials -= partials;
        now.written -= written;
        now.sliced -= sliced;
        now.slices -= slices;
        now.sorted -= sorted;
        now.sort_runs -= sort_runs;
        now.folds -= folds;
        now.rows -= rows;
        now.splits -= splits;
        now.spills -= spills;
        return now;
    }
};

// A frame given in morsels of the sizes in `cuts`, the last one again and
// again. `hook` runs before each morsel, and its error ends the read.
class Cut final : public Source {
   public:
    using Hook = dstd::Function<dstd::Result<void>(std::int64_t)>;

    Cut(DataFrame frame, dstd::Vector<std::int64_t> cuts, Hook hook = {})
        : frame_(std::move(frame)),
          cuts_(std::move(cuts)),
          hook_(std::move(hook)) {}

    Schema schema() const override {
        Schema out;
        for (std::size_t c = 0; c < frame_.columns.size(); ++c)
            out.fields.push_back(Field{dstd::String(frame_.names[c].view()),
                                       frame_.columns[c].data_type(), true});
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.filters.assign(req.filters.size(), Pushed::No);
        dstd::Vector<std::size_t> pick;
        for (const dstd::String& name : req.projection)
            for (std::size_t c = 0; c < frame_.names.size(); ++c)
                if (frame_.names[c].view() == name) pick.push_back(c);
        if (req.projection.empty())
            for (std::size_t c = 0; c < frame_.names.size(); ++c)
                pick.push_back(c);
        out.cursor = dstd::make_unique<Rows>(*this, std::move(pick));
        return out;
    }

   private:
    class Rows final : public Cursor {
       public:
        Rows(const Cut& from, dstd::Vector<std::size_t> pick) : from_(from) {
            all_.rows = from.frame_.num_rows();
            for (const std::size_t c : pick)
                all_.columns.push_back(from.frame_.columns[c].share());
        }
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (from_.hook_) {
                auto let = from_.hook_(static_cast<std::int64_t>(morsel_));
                if (!let) co_return let.error();
            }
            if (at_ >= all_.rows) co_return MorselResult(dstd::nullopt);
            const std::int64_t rows = std::min(
                from_.cuts_[std::min(morsel_++, from_.cuts_.size() - 1)],
                all_.rows - at_);
            auto cut = lazy_internal::try_slice_morsel(all_, at_, rows);
            if (!cut) co_return cut.error();
            Morsel out = std::move(*cut);
            out.rows = rows;
            out.batch_index = -1;
            out.numbered = false;
            at_ += rows;
            co_return MorselResult(std::move(out));
        }

       private:
        const Cut& from_;
        Morsel all_;
        std::int64_t at_ = 0;
        std::size_t morsel_ = 0;
    };

    DataFrame frame_;
    dstd::Vector<std::int64_t> cuts_;
    Hook hook_;
};

LazyFrame scan(const DataFrame& frame, dstd::Vector<std::int64_t> cuts,
               Cut::Hook hook = {}) {
    return LazyFrame::scan(dstd::make_shared<Cut>(
        frame.share(), std::move(cuts), std::move(hook)));
}

// k: `groups` keys in no order. x: whole doubles, so each sum of them is exact,
// with a null now and then. d: doubles whose sums round. i, t: many equal
// values in a group, so a tie shows the row order.
DataFrame make_frame(std::int64_t rows, std::int64_t groups) {
    dstd::Vector<std::int64_t> k, i;
    dstd::Vector<double> x, d;
    dstd::Vector<dstd::String> t;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(rows / 8 + 1),
                                     0xFF);
    for (std::int64_t r = 0; r < rows; ++r) {
        k.push_back((r * 7919 + r / 5) % groups);
        i.push_back((r * 17) % 13);
        x.push_back(static_cast<double>((r * 31) % 1001 - 500));
        d.push_back(1.0 / static_cast<double>(r % 9973 + 3));
        t.push_back(dstd::fmt<"a text of row {}">(r));
        if (r % 19 == 0)
            valid[static_cast<std::size_t>(r >> 3)] &=
                static_cast<std::uint8_t>(~(1U << (r & 7)));
    }
    return test_types::frame(
        {"k", "i", "x", "d", "t"}, Series::flat_i64(k.data(), rows),
        Series::flat_i64(i.data(), rows),
        Series::flat_f64(x.data(), rows, valid.data()),
        Series::flat_f64(d.data(), rows),
        Series::strings(dstd::Span<const dstd::String>(t)));
}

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

// Aggregates whose value no order of the merges may change by a bit.
dstd::Vector<GroupAgg> exact_aggs() {
    return {agg(Agg::Count, "", "n"),
            agg(Agg::Sum, "x", "sum"),
            agg(Agg::Mean, "x", "mean"),
            agg(Agg::Min, "d", "min"),
            agg(Agg::Max, "d", "max"),
            agg(Agg::Sum, "i", "isum"),
            agg(Agg::CountValid, "x", "valid"),
            agg(Agg::First, "t", "first"),
            agg(Agg::Last, "t", "last"),
            agg(Agg::ArgMax, "t", "argmax", 0.0, "i"),
            agg(Agg::ListSorted, "t", "list", 5.0, "i"),
            agg(Agg::Quantile, "x", "median", 0.5)};
}

dstd::Vector<GroupAgg> rounded_aggs() {
    return {agg(Agg::Sum, "d", "dsum"), agg(Agg::Mean, "d", "dmean"),
            agg(Agg::Var, "d", "dvar")};
}

const dstd::Vector<dstd::String>& by_k() {
    static const dstd::Vector<dstd::String> KEYS{"k"};
    return KEYS;
}

dstd::Result<DataFrame> collected(const LazyFrame& plan, std::int64_t batch) {
    return default_runtime().submit(plan.collect(batch)).get();
}

DataFrame eager(const DataFrame& frame, dstd::Span<const GroupAgg> aggs) {
    return ok(frame.group_by(by_k(), aggs));
}

DataFrame by_key(const DataFrame& f) { return ok(f.sort_by("k", false)); }

// Every byte of every column, so also the order and the types.
void check_same(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        dstd::String a, b;
        REQUIRE(spill::put_series(a, got.columns[c].materialize()).has_value());
        REQUIRE(
            spill::put_series(b, want.columns[c].materialize()).has_value());
        INFO("column " << want.names[c].view().data());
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
            const double x = a.data<double>()[r], y = b.data<double>()[r];
            far += std::fabs(x - y) > 1e-12 * std::fabs(y) ? 1 : 0;
        }
        INFO("column " << want.names[c].view().data());
        CHECK(far == 0);
    }
}

// The spill directory of this guard's life.
struct SpillDir {
    dstd::TempDir dir;
    explicit SpillDir(dstd::PathView parent = dstd::fs::temp_directory())
        : dir(dftu_utils_test::make_temp_dir("dftu_group_op_", parent)) {
        ::setenv("DFTRACER_UTILS_SPILL_DIR", dir.path().c_str(), 1);
    }
    ~SpillDir() { ::unsetenv("DFTRACER_UTILS_SPILL_DIR"); }
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
    bool empty() const { return dftu_utils_test::list_dir(dir.path()).empty(); }
};

// Cuts each file to `sixteenths` of its size.
void truncate_files(const SpillDir& dir, std::size_t sixteenths) {
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
        if (e.kind == dstd::fs::FileKind::File)
            REQUIRE(::truncate(e.path.c_str(),
                               static_cast<off_t>(e.size / 16 * sixteenths)) ==
                    0);
}

// No file of this process grows past `bytes` until the guard ends.
struct SmallFiles {
    rlimit before{};
    explicit SmallFiles(rlim_t bytes) {
        ::signal(SIGXFSZ, SIG_IGN);
        REQUIRE(::getrlimit(RLIMIT_FSIZE, &before) == 0);
        rlimit small = before;
        small.rlim_cur = bytes;
        REQUIRE(::setrlimit(RLIMIT_FSIZE, &small) == 0);
    }
    ~SmallFiles() {
        ::setrlimit(RLIMIT_FSIZE, &before);
        ::signal(SIGXFSZ, SIG_DFL);
    }
    SmallFiles(const SmallFiles&) = delete;
    SmallFiles& operator=(const SmallFiles&) = delete;
};

// A sum that two threads must not feed at once; `g_most` counts who did.
std::atomic<int> g_active{0};
std::atomic<int> g_most{0};
// Its next combine fails.
std::atomic<bool> g_fail{false};
struct OneThreadSum {
    static constexpr const char* NAME = "group_op_one_thread_sum";
    static constexpr UdafFlag FLAGS = UdafFlag::None;
    struct State {
        std::int64_t total = 0;
    };
    static dstd::Result<dstd::UniquePtr<OneThreadSum>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<OneThreadSum>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        g_most = std::max(g_most.load(), g_active.fetch_add(1) + 1);
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
        g_active.fetch_sub(1);
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        g_most = std::max(g_most.load(), g_active.fetch_add(1) + 1);
        into.total += from.total;
        std::this_thread::yield();
        g_active.fetch_sub(1);
        if (g_fail.exchange(false))
            return dstd::Error::from_format<"the combine failed">(
                dstd::Condition::InvalidArgument);
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

const dstd::Vector<std::size_t>& thread_counts() {
    static const dstd::Vector<std::size_t> COUNTS{
        1, 2, 8, dstd::Thread::hardware_concurrency()};
    return COUNTS;
}

AggStatePtr folded(const DataFrame& f, dstd::Vector<AggSpec> specs) {
    AggStatePtr st = agg_new(std::move(specs));
    dstd::Vector<const Series*> values;
    for (const Series& c : f.columns) values.push_back(&c);
    const Series* key = &f.columns[0];
    ok(agg_accumulate_exact(*st, dstd::Span<const Series* const>(&key, 1),
                            values, {}, f.num_rows()));
    return st;
}

DataFrame keys_only(dstd::Span<const std::int64_t> k, double value) {
    const dstd::Vector<double> v(k.size(), value);
    const auto rows = static_cast<std::int64_t>(k.size());
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), rows),
                             Series::flat_f64(v.data(), rows));
}

}  // namespace

TEST_CASE("the threads and the batches change no order, no type and no value") {
    constexpr std::int64_t ROWS = 60'000;
    for (const std::int64_t groups : {std::int64_t{40}, std::int64_t{9000}}) {
        const DataFrame in = make_frame(ROWS, groups);
        const DataFrame want = eager(in, exact_aggs());
        const DataFrame near = eager(in, rounded_aggs());
        for (const std::size_t threads : thread_counts())
            for (const std::int64_t batch : {700, 4096}) {
                CAPTURE(groups);
                CAPTURE(threads);
                CAPTURE(batch);
                const Threads pool(threads);
                const Counts before;
                const LazyFrame plan = scan(in, {batch});
                check_same(
                    ok(collected(plan.group_by(by_k(), exact_aggs()), batch)),
                    want);
                CHECK(before.since().partials > 8);
                check_near(
                    ok(collected(plan.group_by(by_k(), rounded_aggs()), batch)),
                    near);
            }
    }
}

TEST_CASE("partials with more groups than the base keep the row order") {
    // The first morsels hold 1000 keys and each later one 1500, the most of
    // them the same.
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < 2000; ++r) k.push_back(r % 1000);
    for (std::int64_t r = 0; r < 60'000; ++r) k.push_back(1499 - r % 1500);
    const DataFrame in = keys_only(k, 1.0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const DataFrame want = eager(in, aggs);
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const Counts before;
        check_same(
            ok(collected(scan(in, {1000, 1000, 3000}).group_by(by_k(), aggs),
                         3000)),
            want);
        CHECK(before.since().partials > 4);
    }
}

TEST_CASE("a column that changes its type between morsels folds as in turn") {
    constexpr std::int64_t ROWS = 4096;
    const auto n = static_cast<std::size_t>(ROWS);
    const dstd::Vector<std::int64_t> ones(n, 1), twos(n, 2);
    const dstd::Vector<double> halves(n, 1.5);
    const dstd::Vector<dstd::String> texts(n, dstd::String("a"));
    const dstd::Vector<std::uint8_t> none(n / 8, 0);
    const Series key = Series::flat_i64(ones.data(), ROWS);
    const Series text = Series::strings(dstd::Span<const dstd::String>(texts));
    const Series ints = Series::flat_i64(twos.data(), ROWS);
    const Series nulls = Series::flat_i64(ones.data(), ROWS, none.data());
    const Series floats = Series::flat_f64(halves.data(), ROWS);
    using Rows = dstd::Pair<const Series*, const Series*>;
    const Rows typed{&key, &ints}, blank{&key, &nulls}, wide{&key, &floats};
    const Rows named{&text, &ints};
    const dstd::Vector<dstd::Vector<dstd::Vector<Rows>>> runs{
        {{blank, blank}, {wide, typed}},
        {{blank, blank}, {typed, wide}},
        {{typed, typed}, {named, named}},
        {{named, named}, {typed, typed}},
        {{typed, named, typed, named}},
        {{typed, typed}, {named, typed, named, named}}};
    const auto fold = [&](dstd::Span<const dstd::Vector<Rows>> batches,
                          bool in_turn) {
        ops::GroupBySpec spec;
        spec.columns = {"k", "x"};
        spec.keys = by_k();
        spec.aggs = {agg(Agg::First, "x", "first"), agg(Agg::Last, "x", "last"),
                     agg(Agg::Sum, "x", "sum"), agg(Agg::Count, "", "n")};
        auto op = ok(ops::GroupByOp::bind(std::move(spec), 0, ROWS));
        std::int64_t base = 0;
        for (const dstd::Vector<Rows>& batch : batches) {
            dstd::Vector<Morsel> morsels;
            dstd::Vector<std::int64_t> row_base;
            for (const auto& [k, x] : batch) {
                Morsel m;
                m.rows = ROWS;
                m.columns.push_back(k->share());
                m.columns.push_back(x->share());
                morsels.push_back(std::move(m));
                row_base.push_back(base);
                base += ROWS;
            }
            const std::size_t step = in_turn ? 1 : morsels.size();
            for (std::size_t at = 0; at < morsels.size(); at += step)
                ok(op->sink(dstd::Span<const Morsel>(morsels).subspan(at, step),
                            dstd::Span<const std::int64_t>(row_base).subspan(
                                at, step)));
        }
        auto out = ok(op->finish_next());
        REQUIRE(out.has_value());
        return std::move(*out);
    };
    const Threads pool(8);
    for (std::size_t r = 0; r < runs.size(); ++r) {
        CAPTURE(r);
        const DataFrame want = fold(runs[r], true);
        const Counts before;
        const DataFrame got = fold(runs[r], false);
        CHECK(before.since().partials > 0);
        check_same(got, want);
    }
}

TEST_CASE("a refusal at each fold keeps the answers and loses no row") {
    constexpr std::int64_t ROWS = 6000;
    constexpr std::int64_t MORSEL = 1000;
    const DataFrame in = make_frame(ROWS, 700);
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.push_back(agg(Agg::ArgMaxPos, "i", "hi"));
    aggs.push_back(agg(Agg::ArgMinPos, "x", "lo"));
    const DataFrame want = eager(in, aggs);
    const DataFrame want_by_key = by_key(want);
    const std::size_t cap = heap_base() + 1024 * MIB;
    std::uint64_t splits = 0, spilled = 0;
    for (std::int64_t at = SinkRunProbe::EVERY; at < 8; ++at)
        for (const std::uint64_t refusals : {1, 2, 4}) {
            // Two refusals of every fold cut the rest of a morsel to one row.
            if (at == SinkRunProbe::EVERY && refusals > 1) continue;
            CAPTURE(at);
            CAPTURE(refusals);
            const Forced forced;
            exec::sink_run_probe().refuse_at = at;
            exec::sink_run_probe().refusals = refusals;
            const CapGuard guard(cap);
            const Counts before;
            const DataFrame got = ok(
                collected(scan(in, {MORSEL}).group_by(by_k(), aggs), MORSEL));
            const Counts did = before.since();
            CHECK(did.rows == static_cast<std::uint64_t>(ROWS));
            CHECK(did.partials == 0);
            splits += did.splits;
            spilled += did.written;
            if (did.written == 0) check_same(got, want);
            check_same(by_key(got), want_by_key);
        }
    CHECK(splits > 0);
    CHECK(spilled > 0);
}

TEST_CASE("a fold that is always refused ends in a typed error") {
    // 32 morsels of 4 rows fold at once.
    const DataFrame in = make_frame(512, 50);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const std::size_t cap = heap_base() + 1024 * MIB;
    // 32 morsels cut to 1, 4 rows cut to 1, and the last ask.
    constexpr std::uint64_t CUTS = 5 + 2 + 1;
    for (const std::int64_t at : {0, 1}) {
        CAPTURE(at);
        const Forced forced;
        exec::sink_run_probe().refuse_at = at;
        exec::sink_run_probe().refusals = 1000;
        const CapGuard guard(cap);
        if (!cap_holds()) return;
        const Counts before;
        const dstd::Result<DataFrame> got =
            collected(scan(in, {4}).group_by(by_k(), aggs), 4);
        REQUIRE(!got.has_value());
        CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
        CHECK(dstd::StringView(got.error().format()).find("bytes") !=
              dstd::StringView::npos);
        const Counts did = before.since();
        CHECK(did.folds == static_cast<std::uint64_t>(at));
        // A state in memory goes to disk, one time.
        CHECK(did.written == static_cast<std::uint64_t>(at));
        CHECK(exec::sink_run_probe().most_asks.load() ==
              CUTS + static_cast<std::uint64_t>(at));
    }
}

TEST_CASE("a float sum that passes the largest double on the way is finite") {
    // 1500 keys in each morsel; key 0 alone has the large values.
    constexpr std::int64_t GROUPS = 1500;
    constexpr std::int64_t ROWS = 30'000;
    const dstd::Vector<double> large{1e308, 1e308, -1e308, -1e308};
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s"),
                                      agg(Agg::Mean, "v", "m")};
    // In one morsel, one in each morsel, one in each batch.
    for (const std::int64_t apart : {1, 2, 9}) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> v;
        for (std::int64_t r = 0; r < ROWS; ++r) {
            k.push_back(r % GROUPS);
            v.push_back(k.back() == 0 ? 0.0 : 1.0);
        }
        if (apart == 1)
            for (std::size_t z = 0; z < large.size(); ++z) {
                k[z] = 0;
                v[z] = large[z];
            }
        else
            for (std::size_t z = 0; z < large.size(); ++z)
                v[z * static_cast<std::size_t>(apart / 2 * GROUPS)] = large[z];
        const DataFrame in =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), ROWS),
                              Series::flat_f64(v.data(), ROWS));
        for (const std::size_t threads : thread_counts())
            for (const std::int64_t spill :
                 {SinkRunProbe::NONE, std::int64_t{1}}) {
                CAPTURE(apart);
                CAPTURE(threads);
                CAPTURE(spill);
                const Threads pool(threads);
                const Forced forced;
                exec::sink_run_probe().spill_at = spill;
                const DataFrame got = by_key(ok(collected(
                    scan(in, {GROUPS}).group_by(by_k(), aggs), GROUPS)));
                CHECK(got.columns[1].materialize().data<double>()[0] == 0.0);
                CHECK(got.columns[2].materialize().data<double>()[0] == 0.0);
            }
    }
}

TEST_CASE("partial sums that pass the largest double together are finite") {
    // The base holds 300 keys. Then four morsels of 251 keys each: key 0 sums
    // to 1.05e308 in the first two and to its opposite in the next two.
    constexpr std::int64_t MORSEL = 1500;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    for (std::int64_t r = 0; r < 2000; ++r) {
        k.push_back(r % 300);
        v.push_back(0.0);
    }
    std::int64_t small = 0;
    for (const double sign : {1.0, 1.0, -1.0, -1.0})
        for (std::int64_t r = 0; r < MORSEL; ++r) {
            const bool large = r % 10 < 7;
            k.push_back(large ? 0 : 1 + small++ % 250);
            v.push_back(large ? sign * 1e305 : 0.0);
        }
    const DataFrame in = test_types::frame(
        {"k", "v"},
        Series::flat_i64(k.data(), static_cast<std::int64_t>(k.size())),
        Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size())));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const Counts before;
        const DataFrame got = ok(collected(
            scan(in, {1000, 1000, MORSEL}).group_by(by_k(), aggs), MORSEL));
        CHECK(before.since().partials == 6);
        CHECK(got.columns[1].materialize().data<double>()[0] == 0.0);
    }
}

TEST_CASE("specs that need the row order fold on one thread") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t MORSEL = 500;
    const DataFrame in = make_frame(50 * MORSEL, 60);
    GroupAgg one = agg(Agg::Udaf, "i", "u");
    one.fn = OneThreadSum::NAME;
    const Threads pool(8);
    for (const bool udaf : {false, true}) {
        CAPTURE(udaf);
        const dstd::Vector<GroupAgg> aggs =
            udaf ? dstd::Vector<GroupAgg>{one}
                 : dstd::Vector<GroupAgg>{agg(Agg::ArgMaxPos, "i", "hi"),
                                          agg(Agg::ArgMinPos, "x", "lo")};
        const DataFrame want = eager(
            in, udaf ? dstd::Vector<GroupAgg>{agg(Agg::Sum, "i", "u")} : aggs);
        g_most = 0;
        const Counts before;
        check_same(
            ok(collected(scan(in, {MORSEL}).group_by(by_k(), aggs), MORSEL)),
            want);
        CHECK(before.since().runs == 1);
        CHECK(before.since().partials == 0);
        CHECK(g_most.load() == (udaf ? 1 : 0));
    }
    // The write of a state copies its groups, also on one thread at a time.
    const SpillDir dir;
    const DataFrame many = make_frame(20'000, 10'000);
    g_most = 0;
    const Counts before;
    check_same(
        by_key(ok(collected(
            scan(many, {MORSEL}).group_by(by_k(), {{one}}).memory_budget(MIB),
            MORSEL))),
        by_key(eager(many, {{agg(Agg::Sum, "i", "u")}})));
    CHECK(before.since().written > 0);
    CHECK(g_most.load() == 1);
    // The first combine is the copy of a group for the write.
    const Forced forced;
    exec::sink_run_probe().spill_at = 0;
    g_fail = true;
    const dstd::Result<DataFrame> failed = collected(
        scan(many, {MORSEL}).group_by(by_k(), {{one}}).memory_budget(64 * MIB),
        MORSEL);
    CHECK(!g_fail.exchange(false));
    REQUIRE(!failed.has_value());
    CHECK(dstd::StringView(failed.error().format()).find("combine failed") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
}

TEST_CASE("a spill after any fold keeps the groups and their values") {
    constexpr std::int64_t ROWS = 40'000;
    constexpr std::int64_t MORSEL = 200;
    const DataFrame in = make_frame(ROWS, 3000);
    const DataFrame want = by_key(eager(in, exact_aggs()));
    const DataFrame near = by_key(eager(in, rounded_aggs()));
    const SpillDir dir;
    for (const std::int64_t at : {std::int64_t{0}, std::int64_t{1},
                                  std::int64_t{4}, SinkRunProbe::EVERY}) {
        CAPTURE(at);
        const Forced forced;
        exec::sink_run_probe().spill_at = at;
        const LazyFrame plan = scan(in, {MORSEL});
        const Counts before;
        check_same(
            by_key(ok(collected(plan.group_by(by_k(), exact_aggs()), MORSEL))),
            want);
        const Counts did = before.since();
        CHECK(did.partials > 0);
        CHECK(did.folds > 5);
        // The states of the folds, and of the rows after the last spill.
        CHECK(did.written ==
              (at == SinkRunProbe::EVERY ? did.folds : std::uint64_t{2}));
        check_near(by_key(ok(collected(plan.group_by(by_k(), rounded_aggs()),
                                       MORSEL))),
                   near);
        CHECK(dir.empty());
    }
    CHECK(ops::group_by_probe().most_writing.load() == 1);
}

TEST_CASE("a budget of one byte spills at each fold and gives the answer") {
    const DataFrame in = make_frame(1500, 200);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s"),
                                      agg(Agg::Quantile, "x", "q", 0.5)};
    const DataFrame want = by_key(eager(in, aggs));
    const Counts before;
    check_same(
        by_key(ok(collected(
            scan(in, {100}).group_by(by_k(), aggs).memory_budget(1), 100))),
        want);
    const Counts did = before.since();
    CHECK(did.rows == 1500);
    CHECK(did.folds > 1);
    CHECK(did.spills == did.folds);
    CHECK(did.written >= did.folds);
    CHECK(did.sorted == 0);
}

TEST_CASE("a small hard cap sends the groups to disk and gives the answer") {
    // The state has to leave room to write itself out, at any cap.
    const DataFrame in = make_frame(200'000, 60'000);
    const dstd::Vector<GroupAgg> numbers{agg(Agg::Sum, "x", "s"),
                                         agg(Agg::Quantile, "x", "q", 0.5)};
    const dstd::Vector<GroupAgg> texts{agg(Agg::Sum, "x", "s"),
                                       agg(Agg::First, "t", "f"),
                                       agg(Agg::Max, "i", "m")};
    for (const bool text : {false, true}) {
        const dstd::Vector<GroupAgg>& aggs = text ? texts : numbers;
        const DataFrame want = by_key(eager(in, aggs));
        const std::size_t least = text ? 20 : 8;
        for (std::size_t room = least; room <= 64; room += 4) {
            CAPTURE(text);
            CAPTURE(room);
            const std::size_t cap = cap_with(room * MIB);
            const Counts before;
            const dstd::Result<DataFrame> got = [&] {
                const CapGuard guard(cap);
                return collected(scan(in, {8192}).group_by(by_k(), aggs), 8192);
            }();
            // The first run can live on pages that the eager one freed.
            if (room > least) CHECK(before.since().written > 0);
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (got) check_same(by_key(*got), want);
        }
    }
}

TEST_CASE("a merge that fails before a spill is an error") {
    const dstd::Vector<std::int64_t> k(4096, 1);
    const auto rows = static_cast<std::int64_t>(k.size());
    const dstd::Vector<std::uint8_t> none(k.size() / 8, 0);
    const auto morsel = [&](TimeUnit unit, bool blank = false) {
        Morsel m;
        m.rows = rows;
        m.columns.push_back(Series::flat_i64(k.data(), rows));
        Series t = test_types::make_timestamp(dstd::Span<const std::int64_t>(k),
                                              unit, "");
        if (blank) test_types::set_validity(t.handle(), none.data(), rows);
        m.columns.push_back(std::move(t));
        return m;
    };
    ops::GroupBySpec spec;
    spec.columns = {"k", "t"};
    spec.keys = by_k();
    spec.aggs = {agg(Agg::First, "t", "first")};
    const SpillDir dir;
    const Threads pool(8);
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0, rows));
    SUBCASE("after rows with a time") {}
    SUBCASE("after rows with no time") {
        dstd::Vector<Morsel> blanks;
        blanks.push_back(morsel(TimeUnit::Milli, true));
        blanks.push_back(morsel(TimeUnit::Milli, true));
        ok(op->sink(blanks, dstd::Vector<std::int64_t>{-2 * rows, -rows}));
    }
    dstd::Vector<Morsel> morsels;
    morsels.push_back(morsel(TimeUnit::Second));
    morsels.push_back(morsel(TimeUnit::Milli));
    const dstd::Vector<std::int64_t> row_base{0, rows};
    CHECK_FALSE(op->sink(morsels, row_base).has_value());
}

TEST_CASE("an error of the source comes back and leaves nothing behind") {
    const DataFrame in = make_frame(20'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    for (const std::int64_t bad : {0, 1, 7, 19}) {
        CAPTURE(bad);
        const Forced forced;
        exec::sink_run_probe().spill_at = SinkRunProbe::EVERY;
        const Cursor* cursor = nullptr;
        std::uint64_t held = 0;
        const LazyFrame plan =
            scan(in, {1000}, [&](std::int64_t m) -> dstd::Result<void> {
                if (cursor) held = std::max(held, cursor->resident_bytes());
                if (m < bad) return {};
                return common::make_error<"the source ends at morsel {}">(
                    common::ErrorCode::Io, m);
            }).group_by(by_k(), aggs);
        auto opened = ok(plan.open_cursor());
        cursor = opened.get();
        const Counts before;
        const MorselResult got =
            default_runtime().submit(opened->next(1000)).get();
        dftu_utils_test::expect_error(got, common::ErrorCode::Io);
        CHECK(dstd::StringView(got.error().c_str()).find("the source ends") !=
              dstd::StringView::npos);
        if (bad == 19) {
            CHECK(before.since().written > 0);
            CHECK(held > 0);
        }
        CHECK(opened->resident_bytes() == 0);
        CHECK(dir.empty());
    }
    check_same(
        by_key(ok(collected(scan(in, {1000}).group_by(by_k(), aggs), 1000))),
        want);
}

TEST_CASE("a part file that cannot be written is an error") {
    const DataFrame in = make_frame(20'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    const SpillDir dir;
    const dstd::Result<DataFrame> got = [&] {
        const Forced forced;
        exec::sink_run_probe().spill_at = 1;
        const SmallFiles guard(64);
        return collected(plan, 1000);
    }();
    dftu_utils_test::expect_error(got, common::ErrorCode::Io);
    CHECK(dstd::StringView(got.error().c_str()).find("cannot write") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
    check_same(by_key(ok(collected(plan, 1000))), by_key(eager(in, aggs)));
}

TEST_CASE("a part file cut short and a stream left half read end cleanly") {
    const DataFrame in = make_frame(20'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    const SpillDir dir;
    // 16 is no cut. A file cut to 0 ends where a blob could start.
    for (const std::size_t kept : {16, 8, 0}) {
        CAPTURE(kept);
        const Forced forced;
        exec::sink_run_probe().spill_at = 0;
        {
            auto opened = ok(plan.open_cursor());
            const MorselResult first =
                default_runtime().submit(opened->next(1000)).get();
            REQUIRE(first.has_value());
            REQUIRE(first->has_value());
            CHECK(!dir.empty());
            if (kept == 16) {
                opened.reset();
                CHECK(dir.empty());
                continue;
            }
            truncate_files(dir, kept);
            dstd::Optional<dstd::Error> failed;
            for (bool more = true; more;) {
                MorselResult next =
                    default_runtime().submit(opened->next(1000)).get();
                if (!next) failed = next.error();
                more = next.has_value() && next->has_value();
            }
            REQUIRE(failed.has_value());
            CHECK(common::errorcode_of(*failed) == common::ErrorCode::Io);
            CHECK(dstd::StringView(failed->c_str()).find("part file") !=
                  dstd::StringView::npos);
            CHECK(opened->resident_bytes() == 0);
        }
        CHECK(dir.empty());
    }
    check_same(by_key(ok(collected(plan, 1000))), by_key(eager(in, aggs)));
}

namespace {

// The text 7 for each group, in a column marked JSON at every other finalize.
std::atomic<int> g_finals{0};
std::atomic<bool> g_encoded{false};
struct SometimesJson {
    static constexpr const char* NAME = "group_op_sometimes_json";
    struct State {
        std::int64_t rows = 0;
    };
    static dstd::Result<dstd::UniquePtr<SometimesJson>> bind(UdfBind& bind) {
        bind.result(TypeId::String);
        return dstd::make_unique<SometimesJson>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.rows += from.rows;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        const dstd::Vector<dstd::StringView> words(states.size(), "7");
        Series text = Series::strings(words);
        if (g_encoded) text = text.dictionary_encode();
        if (g_finals++ % 2 != 0) text = text.as_json();
        return Column(text.release());
    }
};

// A group-by of `groups` keys of one row each whose groups are all on disk.
dstd::UniquePtr<ops::GroupByOp> spilled_op(std::int64_t groups,
                                           dstd::Vector<GroupAgg> aggs = {
                                               agg(Agg::Sum, "v", "s")}) {
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < groups; ++r) k.push_back(r);
    Morsel m;
    m.rows = groups;
    m.columns = std::move(keys_only(k, 1.0).columns);
    ops::GroupBySpec spec;
    spec.columns = {"k", "v"};
    spec.keys = by_k();
    spec.aggs = std::move(aggs);
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0, groups));
    dstd::Vector<Morsel> morsels;
    morsels.push_back(std::move(m));
    ok(op->sink(morsels, dstd::Vector<std::int64_t>{0}));
    CHECK(ok(op->spill()));
    return op;
}

}  // namespace

TEST_CASE("the groups read before a part that fails leave before its error") {
    constexpr std::int64_t GROUPS = 640;
    const SpillDir dir;
    const auto op = spilled_op(GROUPS);
    // The parts are read from the last one to the first.
    int cut = 0;
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
        if (dstd::StringView(e.path.c_str()).ends_with("run_0.bin"))
            cut += ::truncate(e.path.c_str(), 10) == 0 ? 1 : 0;
    REQUIRE(cut == 1);
    std::int64_t rows = 0;
    dstd::Result<dstd::Optional<DataFrame>> next = op->finish_next();
    for (; next && *next; next = op->finish_next()) rows += (*next)->num_rows();
    dftu_utils_test::expect_error(next, common::ErrorCode::Io);
    CHECK(rows > GROUPS / 2);
    CHECK(rows < GROUPS);
}

TEST_CASE("a pull of one group reads no more parts than it needs") {
    constexpr std::int64_t GROUPS = 640;
    const SpillDir dir;
    const auto op = spilled_op(GROUPS);
    const DataFrame first = std::move(*ok(op->finish_next(1)));
    CHECK(first.num_rows() < GROUPS / 8);
    std::int64_t rows = first.num_rows();
    while (const auto next = ok(op->finish_next())) rows += next->num_rows();
    CHECK(rows == GROUPS);
}

TEST_CASE("small pieces wait in one page of the heap, their columns counted") {
    // Each part holds one group or none.
    constexpr std::int64_t GROUPS = 64;
    std::int64_t columns = 9;
    std::size_t name_size = 0;
    SUBCASE("many columns") {}
    SUBCASE("a long name") {
        columns = 2;
        name_size = 8192;
    }
    const SpillDir dir;
    ops::GroupBySpec spec;
    spec.columns = {"k", "v"};
    spec.keys = by_k();
    for (std::int64_t c = 1; c < columns; ++c)
        spec.aggs.push_back(
            agg(Agg::Sum, "v",
                dstd::fmt<"s{}{}">(c, dstd::String(name_size, 'x'))));
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0, GROUPS));
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < GROUPS; ++r) k.push_back(r);
    Morsel m;
    m.rows = GROUPS;
    m.columns.push_back(Series::flat_i64(k.data(), GROUPS));
    m.columns.push_back(Series::flat_i64(k.data(), GROUPS));
    dstd::Vector<Morsel> morsels;
    morsels.push_back(std::move(m));
    ok(op->sink(morsels, dstd::Vector<std::int64_t>{0}));
    CHECK(ok(op->spill()));
    std::int64_t rows = 0;
    std::int64_t pieces = 0;
    while (const auto next = ok(op->finish_next())) {
        rows += next->num_rows();
        ++pieces;
    }
    CHECK(rows == GROUPS);
    CHECK(pieces > 1);
}

TEST_CASE("small pieces of plain text and of JSON do not join") {
    constexpr std::int64_t GROUPS = 640;
    auto reg = make_udaf<SometimesJson>();
    REQUIRE(reg.has_value());
    GroupAgg text = agg(Agg::Udaf, "v", "t");
    text.fn = SometimesJson::NAME;
    for (const bool encoded : {false, true}) {
        CAPTURE(encoded);
        g_encoded = encoded;
        const SpillDir dir;
        const auto op = spilled_op(GROUPS, {text});
        std::int64_t rows = 0, other = 0;
        while (const auto next = ok(op->finish_next())) {
            const Series t = next->columns[1].materialize();
            for (std::int64_t r = 0; r < t.length(); ++r, ++rows)
                other += t.string_at(r) == "7" ? 0 : 1;
        }
        CHECK(rows == GROUPS);
        CHECK(other == 0);
    }
}

static coro::CoroTask<std::int64_t> rows_of(
    coro::AsyncGenerator<dstd::Result<DataFrame>>& pieces) {
    std::int64_t rows = 0;
    while (auto piece = co_await pieces.next())
        rows += ok(std::move(*piece)).num_rows();
    co_return rows;
}

TEST_CASE("a stream that ended holds no frame of its plan") {
    constexpr std::int64_t ROWS = 4 * MIB / sizeof(std::int64_t);
    const LazyFrame plan = defer_frame(
        make_frame(10, 2).lazy(), "large",
        [](DataFrame) -> dstd::Result<DataFrame> {
            const dstd::Vector<std::int64_t> k(ROWS, 1);
            return test_types::frame({"k"}, Series::flat_i64(k.data(), ROWS));
        });
    auto pieces = plan.stream(1000);
    const std::size_t start = memory::detail::Manager::get().stats().live;
    CHECK(dftu_utils_test::run_here(rows_of(pieces)) == ROWS);
    CHECK(memory::detail::Manager::get().stats().live < start + 2 * MIB);
}

TEST_CASE("small pieces with no room to join them leave one by one") {
    constexpr std::int64_t GROUPS = 6400;
    const SpillDir dir;
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const CapGuard guard(cap_with(256 * MIB));
    // Room to merge a part, and not for a joined piece of 64 KiB.
    const memory::PoolHandle small = memory::root_pool().child(
        "small", memory::PoolKind::Scratch, {std::size_t{60} << 10});
    const auto op = spilled_op(GROUPS);
    const memory::detail::Scope scope{*small};
    dstd::Vector<bool> seen(GROUPS, false);
    std::int64_t rows = 0, pieces = 0;
    dstd::Result<dstd::Optional<DataFrame>> next = op->finish_next();
    for (; next && *next; next = op->finish_next()) {
        ++pieces;
        const Series& k = (*next)->columns[0];
        const Series& s = (*next)->columns[1];
        for (std::int64_t r = 0; r < k.length(); ++r, ++rows) {
            const auto key =
                static_cast<std::size_t>(k.data<std::int64_t>()[r]);
            CHECK_FALSE(seen[key]);
            seen[key] = true;
            CHECK(s.data<double>()[r] == 1.0);
        }
    }
    const dstd::String why = next ? dstd::String() : next.error().format();
    INFO("error: " << doctest::String(why.data()));
    CHECK(next.has_value());
    CHECK(rows == GROUPS);
    CHECK(pieces > 1);
}

TEST_CASE("a lazy collect and a lazy stream each run one operator") {
    const DataFrame in = make_frame(20'000, 500);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = eager(in, aggs);
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    Counts before;
    check_same(ok(collected(plan, 1000)), want);
    CHECK(before.since().runs == 1);
    CHECK(before.since().rows == 20'000);
    before = Counts{};
    const std::int64_t rows =
        ok(default_runtime()
               .submit([](LazyFrame from) -> coro::CoroTask<std::int64_t> {
                   auto parts = from.stream(100);
                   std::int64_t seen = 0;
                   while (auto part = co_await parts.next())
                       seen += ok(std::move(*part)).num_rows();
                   co_return seen;
               }(plan))
               .get());
    CHECK(rows == want.num_rows());
    CHECK(before.since().runs == 1);
    CHECK(before.since().rows == 20'000);
}

TEST_CASE("the partials of a batch stay within their share of the budget") {
    // Each row is a group, and the first morsels are far shorter than the next.
    constexpr std::int64_t ROWS = 400'000;
    constexpr std::size_t BUDGET = 16 * MIB;
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < ROWS; ++r)
        k.push_back((r * 7919) % ROWS * 1'000'003);
    const DataFrame in = keys_only(k, 1.0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const Threads pool(14);
    ops::group_by_probe().most_partial_bytes = 0;
    const Counts before;
    CHECK(ok(collected(
                 scan(in, {65536}).group_by(by_k(), aggs).memory_budget(BUDGET),
                 65536))
              .num_rows() == ROWS);
    CHECK(before.since().partials >= 4);
    CHECK(ops::group_by_probe().most_partial_bytes.load() <=
          BUDGET / share::CHUNK);
}

static coro::CoroTask<dstd::Result<DataFrame>> first_piece(
    coro::AsyncGenerator<dstd::Result<DataFrame>> pieces) {
    auto piece = co_await pieces.next();
    if (!piece) co_return DataFrame{};
    co_return std::move(*piece);
}

namespace {

// Plans in a process of their own on this thread alone, so that the heap stays
// below the cap without room and the small blocks of a refusal find a page.
struct StartRoom {
    DataFrame in = make_frame(1000, 10);
    LazyFrame rows = in.lazy();
    LazyFrame groups = rows.group_by(by_k(), exact_aggs());
    // This one waits for its input frame, so it runs in two steps.
    LazyFrame wide = rows.pivot("k", "i", "x").head(2);
    std::size_t live = memory::detail::Manager::get().stats().live;

    std::size_t cap(bool room) const {
        return live + (room ? 128 * MIB : 3 * MIB - MIB / 16);
    }
    template <class Task>
    static auto run(Task task) {
        return dftu_utils_test::run_here(std::move(task));
    }
    template <class Got>
    static void check(bool room, const Got& got) {
        if (room)
            CHECK(got.has_value());
        else
            dftu_utils_test::expect_condition(got,
                                              dstd::Condition::OutOfMemory);
    }
};

// Counts the scans of its rows, as a source that gives them once must.
struct CountedScans final : public Source {
    Cut rows;
    mutable int scans = 0;
    explicit CountedScans(DataFrame frame) : rows(std::move(frame), {1000}) {}
    Schema schema() const override { return rows.schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ++scans;
        return rows.scan(req);
    }
};

// Runs made while there is room or not, and started when it is the other way.
void start_with(bool room) {
    fresh_process::announce();
    StartRoom at;
    auto made = [&] {
        const CapGuard guard(at.cap(!room));
        return dstd::make_pair(
            at.groups.collect(),
            dstd::make_pair(at.groups.stream(), at.wide.stream()));
    }();
    const CapGuard guard(at.cap(room));
    if (!cap_holds()) return;
    at.check(room, at.run(std::move(made.first)));
    at.check(room, at.run(first_piece(std::move(made.second.first))));
    at.check(room, at.run(first_piece(std::move(made.second.second))));
}

}  // namespace

TEST_CASE("a run made with no room scenario" * doctest::skip()) {
    start_with(true);
}

TEST_CASE("a run started with no room scenario" * doctest::skip()) {
    start_with(false);
}

TEST_CASE("a run asks for its room when it starts, not when it is made") {
    CHECK(fresh_process::run("a run made with no room scenario").ok());
    CHECK(fresh_process::run("a run started with no room scenario").ok());
}

TEST_CASE("a lazy plan with no room to start scenario" * doctest::skip()) {
    fresh_process::announce();
    StartRoom at;
    for (const bool room : {false, true}) {
        CAPTURE(room);
        const CapGuard guard(at.cap(room));
        if (!cap_holds()) return;
        at.check(room, at.run(at.groups.collect()));
        at.check(room, at.run(collect_all({at.groups, at.rows})));
        dftu_utils_test::expect_error(
            at.run(collect_all(
                {at.groups, at.rows.rename_columns({"k", "v"}, {"c"})})),
            common::ErrorCode::InvalidArgument);
        at.check(room, at.run(at.groups.explain_analyze()));
        at.check(room,
                 at.run(at.rows.collect_group_state(by_k(), exact_aggs())));
        at.check(room, at.groups.open_cursor());
        const auto once = dstd::make_shared<CountedScans>(at.in.share());
        const LazyFrame all = LazyFrame::scan(once);
        at.check(room, all.open_cursor());
        at.check(room, at.run(first_piece(all.stream())));
        at.check(room, at.run(all.collect()));
        CHECK(once->scans == (room ? 3 : 0));
        dftu_utils_test::expect_error(at.wide.open_cursor(),
                                      common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            at.rows.rename_columns({"k", "v"}, {"c"}).open_cursor(),
            common::ErrorCode::InvalidArgument);
        at.check(room, at.run(first_piece(at.groups.stream())));
    }
}

TEST_CASE("a lazy plan with no room to start is a typed error") {
    CHECK(
        fresh_process::run("a lazy plan with no room to start scenario").ok());
}

TEST_CASE("the system heap starts a plan in little room scenario" *
          doctest::skip()) {
    fresh_process::announce();
    StartRoom at;
    const CapGuard guard(at.live + MIB);
    CHECK(at.run(at.rows.collect()).has_value());
    CHECK(at.rows.open_cursor().has_value());
}

TEST_CASE("the system heap starts a plan in little room") {
    const char* name = memory::detail::constants::MEMORY_BACKEND_ENV;
    const auto before = common::Env::get(name);
    const dstd::String old = before ? dstd::String(*before) : dstd::String();
    ::setenv(name, "system", 1);
    CHECK(fresh_process::run(
              "the system heap starts a plan in little room scenario")
              .ok());
    if (before)
        ::setenv(name, old.c_str(), 1);
    else
        ::unsetenv(name);
}

TEST_CASE("the pieces written at once stay within their share of the budget") {
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::size_t BUDGET = 16 * MIB;
    ops::GroupByProbe& probe = ops::group_by_probe();
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < ROWS; ++r)
        k.push_back((r * 7919) % ROWS * 1'000'003);
    const DataFrame each = keys_only(k, 1.0);
    dstd::Vector<dstd::String> names;
    for (std::int64_t r = 0; r < ROWS; ++r)
        names.push_back(dstd::fmt<"{:0100}">(r));
    const dstd::Vector<double> ones(static_cast<std::size_t>(ROWS), 1.0);
    const DataFrame text_keys = test_types::frame(
        {"k", "v"}, Series::strings(dstd::Span<const dstd::String>(names)),
        Series::flat_f64(ones.data(), ROWS));
    // One key in ten rows holds a text of each of its rows.
    for (std::int64_t r = 0; r < ROWS; ++r) {
        if (r % 10 == 0) k[static_cast<std::size_t>(r)] = -1;
        t.push_back(dstd::fmt<"a text that is long enough of row {}">(r));
    }
    const DataFrame heavy =
        test_types::frame({"k", "t"}, Series::flat_i64(k.data(), ROWS),
                          Series::strings(dstd::Span<const dstd::String>(t)));
    const dstd::Vector<GroupAgg> sums{agg(Agg::Sum, "v", "s")};
    const dstd::Vector<GroupAgg> lists{
        agg(Agg::ListSorted, "t", "l", static_cast<double>(ROWS), "t")};
    const DataFrame want_sums = by_key(eager(each, sums));
    const DataFrame want_texts = by_key(eager(text_keys, sums));
    const DataFrame want_lists = by_key(eager(heavy, lists));
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const std::uint64_t batches = probe.piece_batches;
        probe.most_piece_bytes = 0;
        check_same(by_key(ok(collected(scan(each, {65536})
                                           .group_by(by_k(), sums)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_sums);
        CHECK(probe.piece_batches.load() > batches);
        CHECK(probe.most_piece_bytes.load() > 0);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
        check_same(by_key(ok(collected(scan(text_keys, {65536})
                                           .group_by(by_k(), sums)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_texts);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
        check_same(by_key(ok(collected(scan(heavy, {65536})
                                           .group_by(by_k(), lists)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_lists);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
    }
}

TEST_CASE("morsels of one row fold many at a time") {
    constexpr std::int64_t ROWS = 3200;
    const DataFrame in = make_frame(ROWS, 100);
    const Counts before;
    check_same(ok(collected(scan(in, {1}).group_by(by_k(), exact_aggs()), 1)),
               eager(in, exact_aggs()));
    const Counts did = before.since();
    CHECK(did.folds <= static_cast<std::uint64_t>(ROWS) /
                               lazy_internal::MAX_ACCUMULATE_BATCH +
                           1);
    CHECK(did.partials == 2);
}

TEST_CASE("a write asks room for the full cells of its state") {
    const DataFrame in = make_frame(1000, 1000);
    dstd::Vector<GroupAgg> aggs;
    dstd::Vector<AggSpec> specs;
    for (const std::int32_t c : {1, 2, 3}) {
        aggs.push_back(agg(Agg::Sum, in.names[static_cast<std::size_t>(c)],
                           dstd::fmt<"s{}">(c)));
        specs.push_back({AggOp::Sum, c, aggs.back().out});
    }
    const AggStatePtr st = folded(in, specs);
    const std::size_t light = agg_approx_bytes(*st);
    agg_extract_groups(*st, {});
    const std::size_t full = agg_approx_bytes(*st);
    REQUIRE(full > 2 * light);
    const std::size_t cap = heap_base() + 1024 * MIB;
    const Forced forced;
    exec::sink_run_probe().spill_at = 0;
    const CapGuard guard(cap);
    ops::group_by_probe().split_room = 0;
    check_same(
        by_key(ok(collected(scan(in, {1000}).group_by(by_k(), aggs), 1000))),
        by_key(eager(in, aggs)));
    if (!cap_holds()) return;
    // Twice the cells of the groups, at their full size.
    CHECK(ops::group_by_probe().split_room.load() >=
          2 * agg_group_bytes(specs) *
              static_cast<std::size_t>(agg_group_count(*st)));
}

TEST_CASE("a direct key table refused for few rows is made for more") {
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 1, "s"}};
    auto spread = [](std::int64_t rows, std::int64_t span) {
        dstd::Vector<std::int64_t> k;
        for (std::int64_t r = 0; r < rows; ++r)
            k.push_back(r == 1 ? span - 1 : (r * 7919) % span);
        return keys_only(k, 1.0);
    };
    auto fold = [](AggState& st, const DataFrame& f) {
        const Series* key = &f.columns[0];
        const Series* values[] = {&f.columns[0], &f.columns[1]};
        ok(agg_accumulate_exact(st, dstd::Span<const Series* const>(&key, 1),
                                values, {}, f.num_rows()));
    };
    AggStatePtr st = agg_new(specs);
    fold(*st, spread(1024, 20'000));
    CHECK(st->direct_groups.empty());
    CHECK(st->direct_refused == 20'000);
    fold(*st, spread(1024, 20'000));
    CHECK(st->direct_groups.empty());
    fold(*st, spread(65'536, 20'000));
    CHECK(st->direct_groups.size() == 20'000);
    // Keys too wide for any call are refused one time.
    st = agg_new(specs);
    fold(*st, spread(1024, std::int64_t{1} << 40));
    CHECK(st->direct_refused == AggState::NO_DIRECT);
    fold(*st, spread(65'536, 20'000));
    CHECK(st->direct_groups.empty());
}

TEST_CASE("many partials merged at once keep the bound and the arrays") {
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 1, "s"}};
    dstd::Vector<std::int64_t> many, few;
    for (std::int64_t r = 0; r < 1000; ++r) many.push_back(r);
    for (std::int64_t r = 990; r < 1010; ++r) few.push_back(r);
    dstd::Vector<AggStatePtr> parts;
    parts.push_back(folded(keys_only(many, 2.0), specs));
    const std::size_t room = parts[0]->counts.capacity();
    REQUIRE(room >= 1010);
    double bound = parts[0]->float_bound;
    while (1000 + 10 * (parts.size() - 1) <= room) {
        parts.push_back(folded(keys_only(few, 2.0), specs));
        bound += parts.back()->float_bound;
    }
    const AggStatePtr all = agg_merge_many(parts);
    CHECK(agg_group_count(*all) == 1010);
    CHECK(all->counts.capacity() == room);
    CHECK(all->float_bound == bound);
}

namespace {

// `large` rows for each of the keys 0 to `hot` - 1 and 5 rows for each of the
// `small` keys after them. x has a null and a NaN now and then, and only nulls
// in each seventh small key. Each sum of y is exact.
DataFrame hot_frame(std::int64_t hot, std::int64_t large, std::int64_t small) {
    const std::int64_t rows = hot * large + 5 * small;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows)), i(k.size());
    dstd::Vector<double> x(k.size()), y(k.size());
    dstd::Vector<bool> valid(k.size());
    for (std::int64_t r = 0; r < rows; ++r) {
        // The rows of a small group lie apart.
        const std::int64_t past = r - hot * large;
        const auto at = static_cast<std::size_t>(r);
        k[at] = past < 0 ? r % hot : hot + past % small;
        i[at] = r % 13;
        x[at] = r % 97 == 0 ? std::nan("")
                            : static_cast<double>((r * 7919) % 1'000'003);
        y[at] = static_cast<double>((r * 104'729) % 999'983) / 4.0;
        valid[at] = r % 19 != 0 && (past < 0 || k[at] % 7 != 0);
    }
    return test_types::frame({"k", "i", "x", "y"},
                             Series::flat_i64(k.data(), rows),
                             Series::flat_i64(i.data(), rows),
                             test_types::f64s(x, test_types::bits_of(valid)),
                             Series::flat_f64(y.data(), rows));
}

dstd::Vector<GroupAgg> median_aggs() {
    return {agg(Agg::Quantile, "y", "median", 0.5),
            agg(Agg::Quantile, "y", "high", 0.99),
            agg(Agg::Quantile, "y", "least", 0.0)};
}

// Each interpolation over two columns, with aggregates that a value counted
// twice would change.
dstd::Vector<GroupAgg> hot_aggs() {
    dstd::Vector<GroupAgg> out{
        agg(Agg::Count, "", "n"),          agg(Agg::Sum, "y", "sum"),
        agg(Agg::CountValid, "x", "seen"), agg(Agg::First, "i", "first"),
        agg(Agg::Last, "y", "last"),       agg(Agg::Max, "y", "max")};
    for (const Interpolation interp :
         {Interpolation::Linear, Interpolation::Nearest, Interpolation::Lower,
          Interpolation::Higher, Interpolation::Midpoint})
        for (const double q : {0.0, 0.3, 0.5, 0.999, 1.0})
            for (const char* column : {"x", "y"}) {
                out.push_back(agg(Agg::Quantile, column, "", q));
                out.back().interp = interp;
                out.back().out = dstd::fmt<"q{}">(out.size());
            }
    GroupAgg udaf = agg(Agg::Udaf, "i", "u");
    udaf.fn = OneThreadSum::NAME;
    out.push_back(udaf);
    return out;
}

DataFrame collected_in(const DataFrame& in, dstd::Vector<GroupAgg> aggs,
                       std::uint64_t budget) {
    return by_key(ok(collected(scan(in, {4096})
                                   .group_by(by_k(), std::move(aggs))
                                   .memory_budget(budget),
                               4096)));
}

// One key whose y counts 0 to `rows` - 1 in no order, made as it is read, so
// that no input is held.
class OneKey final : public Source {
   public:
    explicit OneKey(std::int64_t rows) : rows_(rows) {}
    Schema schema() const override {
        Schema out;
        for (const char* name : {"k", "y"})
            out.fields.push_back(Field{
                name,
                DataType(name[0] == 'k' ? TypeId::Int64 : TypeId::Float64),
                true});
        return out;
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.filters.assign(req.filters.size(), Pushed::No);
        out.cursor = dstd::make_unique<Rows>(rows_);
        return out;
    }

   private:
    class Rows final : public Cursor {
       public:
        explicit Rows(std::int64_t rows) : rows_(rows) {}
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (at_ >= rows_) co_return MorselResult(dstd::nullopt);
            Morsel out;
            out.rows = std::min<std::int64_t>(8192, rows_ - at_);
            const dstd::Vector<std::int64_t> k(
                static_cast<std::size_t>(out.rows));
            dstd::Vector<double> y(k.size());
            for (double& v : y) v = static_cast<double>(at_++ * 7919 % rows_);
            out.columns.push_back(Series::flat_i64(k.data(), out.rows));
            out.columns.push_back(Series::flat_f64(y.data(), out.rows));
            co_return MorselResult(std::move(out));
        }

       private:
        std::int64_t rows_;
        std::int64_t at_ = 0;
    };
    std::int64_t rows_;
};

void check_one_key(const DataFrame& got, std::int64_t rows) {
    REQUIRE(got.num_rows() == 1);
    const dstd::Vector<GroupAgg> aggs = median_aggs();
    for (std::size_t c = 0; c < aggs.size(); ++c) {
        const QuantileForm form = QuantileForm::PandasGroup;
        const QuantileSlot at =
            quantile_slot(static_cast<std::size_t>(rows), aggs[c].param,
                          Interpolation::Linear, form);
        const auto low = static_cast<double>(at.lo);
        CHECK(got.columns[c + 1].data<double>()[0] ==
              slot_value(at, low, std::min(low + 1, double(rows - 1)),
                         Interpolation::Linear, form));
    }
}

// Takes all of the hard cap but `room` bytes.
dstd::Vector<memory::Reservation> leave_only(std::size_t room) {
    memory::Pool& pool = memory::detail::current_pool();
    auto left = pool.try_reserve(room);
    REQUIRE(static_cast<bool>(left));
    dstd::Vector<memory::Reservation> taken;
    for (std::size_t bytes = 256 * MIB; bytes > MIB / 32;)
        if (auto hold = pool.try_reserve(bytes))
            taken.push_back(std::move(hold));
        else
            bytes /= 2;
    return taken;
}

// Counts rows. Once a group has combined `g_at_rows` of them for the last of
// `g_passes` times, and the merge
// has let go of its room, only 64 KiB of the hard cap are left until that
// group is destroyed.
std::int64_t g_at_rows = -1;
int g_passes = 0;
bool g_take = false;
dstd::Vector<memory::Reservation> g_taken;
struct RoomTaker {
    static constexpr const char* NAME = "group_op_room_taker";
    struct State {
        std::int64_t rows = 0;
        bool holds = false;
        ~State() {
            if (g_take)
                g_taken = leave_only(MIB / 16);
            else if (holds)
                g_taken.clear();
            g_take = false;
        }
    };
    static dstd::Result<dstd::UniquePtr<RoomTaker>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<RoomTaker>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.rows += from.rows;
        if (into.rows == g_at_rows && --g_passes == 0) {
            g_take = into.holds = true;
        }
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->rows);
        return Column::from_int64(std::move(out));
    }
    void serialize(const State& state, dstd::String& out) const {
        out.append(reinterpret_cast<const char*>(&state.rows),
                   sizeof state.rows);
    }
    dstd::Result<void> deserialize(State& state, dstd::StringView in) const {
        std::memcpy(&state.rows, in.data(), sizeof state.rows);
        return {};
    }
};

dstd::UniquePtr<ops::GroupByOp> group_op(const DataFrame& in,
                                         dstd::Vector<GroupAgg> aggs,
                                         std::uint64_t budget) {
    ops::GroupBySpec spec;
    for (const dstd::SharedString& name : in.names)
        spec.columns.emplace_back(name.view());
    spec.keys = by_k();
    spec.aggs = std::move(aggs);
    return ok(ops::GroupByOp::bind(std::move(spec), budget, in.num_rows()));
}

void sink_rows(ops::GroupByOp& op, const DataFrame& in, std::int64_t at,
               std::int64_t count) {
    const Morsel morsel = lazy_internal::morsel_of(in.slice(at, count));
    ok(op.sink({&morsel, 1}, {&at, 1}));
}

struct Merged {
    dstd::Vector<DataFrame> parts;
    dstd::Optional<dstd::Error> failed;
    std::size_t held = 0;
};

// Row k of `want` is the answer of key k. The parts hold each row once.
void check_parts(dstd::Span<const DataFrame> parts, const DataFrame& want) {
    dstd::Vector<int> seen(static_cast<std::size_t>(want.num_rows()));
    for (const DataFrame& part : parts) {
        const Series keys = part.columns[0].materialize();
        const dstd::Span<const std::int64_t> k(
            keys.data<std::int64_t>(), static_cast<std::size_t>(keys.length()));
        for (const std::int64_t key : k)
            ++seen.at(static_cast<std::size_t>(key));
        check_same(part, want.take(k));
    }
    CHECK(std::all_of(seen.begin(), seen.end(), [](int n) { return n == 1; }));
}

// Merges what `op` has on disk with `room` bytes of the hard cap left.
Merged merge_with(ops::GroupByOp& op, std::size_t room) {
    // Pages that the heap gives back later would add to the room.
    memory::detail::trim(memory::detail::Mode::All);
    const auto taken = leave_only(room);
    Merged out;
    const std::size_t start = dftu_utils_test::live();
    dftu_utils_test::PeakSampler peak;
    while (true) {
        auto part = op.finish_next();
        if (!part) out.failed = part.error();
        if (!part || !*part) break;
        out.parts.push_back(std::move(**part));
    }
    out.held = peak.stop() - start;
    return out;
}

}  // namespace

TEST_CASE("one group of 10 times the budget finishes within 3 budgets") {
    constexpr std::size_t BUDGET = 4 * MIB;
    constexpr std::int64_t ROWS = 10 * BUDGET / sizeof(double);
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, thread_counts().back()}) {
        CAPTURE(threads);
        const Threads pool(threads);
        const LazyFrame plan = LazyFrame::scan(dstd::make_shared<OneKey>(ROWS))
                                   .group_by(by_k(), median_aggs())
                                   .memory_budget(BUDGET);
        ops::group_by_probe().longest_blob = 0;
        const Counts before;
        const std::size_t start = dftu_utils_test::live();
        dftu_utils_test::PeakSampler peak;
        const DataFrame got = ok(collected(plan, 8192));
        const std::size_t held = peak.stop() - start;
        const Counts did = before.since();
        CAPTURE(held);
        // A list that grows past the budget holds its old and new values.
        CHECK(held < 3 * BUDGET);
        CHECK(did.sorted == 1);
        CHECK(did.sort_runs > 1);
        CHECK(did.slices > did.sliced);
        CHECK(ops::group_by_probe().longest_blob.load() < BUDGET / 8 + 4096);
        check_one_key(got, ROWS);
        CHECK(dir.empty());
    }
}

TEST_CASE("one group of 10 times a hard cap finishes" * doctest::skip()) {
    fresh_process::announce();
    // The runtime sets the memory configuration when it starts.
    default_runtime();
    // Spill files on tmpfs count in the hard cap, and the system temp directory
    // may be tmpfs.
    const dstd::Path on_disk = ok(dstd::fs::current_path());
    if (common::is_memory_filesystem(common::filesystem_kind(on_disk.str()))) {
        MESSAGE("the working directory is tmpfs; test not run");
        return;
    }
    constexpr std::size_t ROOM = 12 * MIB;
    // Data that the process holds leaves a small part of the cap free.
    for (const std::size_t held : {std::size_t{0}, 96 * MIB}) {
        CAPTURE(held);
        const dstd::Vector<char> data(held);
        const std::size_t cap = cap_with(ROOM);
        // The cap keeps back up to 64 MiB for the heaps of many processors, so
        // 10 times the room is past it, and 10 times the cap takes minutes.
        const auto rows = static_cast<std::int64_t>(10 * ROOM / sizeof(double));
        if (held == 0) CHECK(10 * ROOM > cap);
        const SpillDir dir(on_disk);
        const Counts before;
        {
            const CapGuard guard(cap);
            if (!cap_holds()) return;
            check_one_key(
                ok(collected(LazyFrame::scan(dstd::make_shared<OneKey>(rows))
                                 .group_by(by_k(), median_aggs()),
                             8192)),
                rows);
            CHECK(memory::detail::backed_total() <= cap);
        }
        CHECK(before.since().sorted == 1);
        CHECK(dir.empty());
    }
}

TEST_CASE("a group past a hard cap is sorted on disk in a new process") {
    CHECK(
        fresh_process::run("one group of 10 times a hard cap finishes", 300'000)
            .ok());
}

TEST_CASE("a slice is cut to the room a hard cap leaves") {
    constexpr std::int64_t ROWS = 2 * MIB / sizeof(double);
    const DataFrame in = hot_frame(1, ROWS, 0);
    const DataFrame want = eager(in, median_aggs());
    const SpillDir dir;
    const CapGuard guard(heap_base() + 128 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, median_aggs(), 0);
    sink_rows(*op, in, 0, ROWS);
    const Counts before;
    {
        const auto taken = leave_only(MIB / 2);
        CHECK(ok(op->spill()));
    }
    CHECK(before.since().sliced == 1);
    // The room of 512 KiB takes twice a slice of 256 KiB, not of 512 KiB.
    CHECK(before.since().slices >= 8);
    check_same(*ok(op->finish_next()), want);
    CHECK(!ok(op->finish_next()).has_value());
}

TEST_CASE("a write asks for the texts and lists of one piece at a time") {
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t GROUPS = 40'000;
    const DataFrame in = make_frame(ROWS, GROUPS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "x", "q", 0.5),
                                      agg(Agg::First, "t", "f")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 256 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, aggs, 0);
    sink_rows(*op, in, 0, ROWS);
    {
        // The lists alone hold 40 bytes a group, and a write takes them twice.
        const auto taken = leave_only(2 * MIB);
        CHECK(ok(op->spill()));
    }
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    check_parts(parts, want);
}

TEST_CASE("the groups of many small parts leave in few pieces") {
    const DataFrame in = make_frame(60'000, 30'000);
    const SpillDir dir;
    const auto spilled = [&] {
        auto op = group_op(in, exact_aggs(), 16 << 10);
        sink_rows(*op, in, 0, in.num_rows());
        CHECK(ok(op->spill()));
        return op;
    };
    // A pull of one group reads one part.
    std::size_t singles = 0;
    const auto one = spilled();
    while (ok(one->finish_next(1))) ++singles;
    const Merged got = merge_with(*spilled(), 64 * MIB);
    REQUIRE(!got.failed);
    dstd::Vector<const DataFrame*> parts;
    for (const DataFrame& part : got.parts) parts.push_back(&part);
    CHECK(4 * parts.size() < singles);
    check_same(by_key(ok(concat(parts, ConcatHow::Vertical))),
               by_key(eager(in, exact_aggs())));
}

TEST_CASE("a merge keeps to the room a hard cap leaves") {
    struct Shape {
        std::uint64_t budget, sort_bytes;
        int depth;
        std::size_t room;
        bool fits;
    };
    for (const Shape& s : {
             Shape{4 * MIB, MIB, 0, 5 * MIB / 2, false},
             Shape{16 * MIB, MIB / 4, 0, 4 * MIB, true},
             Shape{16 * MIB, MIB / 4, 3, 4 * MIB, true},
         }) {
        CAPTURE(s.budget);
        CAPTURE(s.depth);
        const Threads pool(1);
        const Forced forced;
        ops::group_by_probe().max_depth = s.depth;
        ops::group_by_probe().sort_bytes = s.sort_bytes;
        const DataFrame in = hot_frame(1, MIB, 0);
        const DataFrame want = eager(in, median_aggs());
        const SpillDir dir;
        const CapGuard guard(heap_base() + 256 * MIB);
        if (!cap_holds()) return;
        auto op = group_op(in, median_aggs(), s.budget);
        sink_rows(*op, in, 0, in.num_rows());
        CHECK(ok(op->spill()));
        const Counts before;
        const Merged got = merge_with(*op, s.room);
        CHECK(got.failed.has_value() == !s.fits);
        // A split also uses what the cap keeps back.
        if (s.depth == 0) CHECK(got.held <= s.room);
        if (got.failed) {
            CHECK(got.failed->is(dstd::Condition::OutOfMemory));
            continue;
        }
        CHECK(before.since().sorted == 1);
        REQUIRE(got.parts.size() == 1);
        check_same(got.parts[0], want);
    }
}

TEST_CASE("a merge whose room goes to others sorts the values on disk") {
    auto reg = make_udaf<RoomTaker>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t K = 1 << 10;
    dstd::Vector<GroupAgg> aggs = median_aggs();
    aggs.push_back(agg(Agg::Udaf, "i", "n"));
    aggs.back().fn = RoomTaker::NAME;
    struct Shape {
        std::int64_t keys, each;
        // The rows of the first of the two spills, and when the room goes.
        std::int64_t first, at_rows;
        int passes;
        std::uint64_t sort_bytes;
        std::size_t room;
        bool fits;
    };
    for (const Shape& s : {
             // The next blob cannot be read.
             Shape{1, 80 * K, 32 * K, 32 * K, 1, 9 * MIB / 32, 2 * MIB, true},
             // The same in the split of a part. One key has a row more in the
             // first spill.
             Shape{4 * K, 768, 896 * K + 1, 225, 2, MIB, 64 * MIB, true},
             // The merged group cannot be made into the output.
             Shape{1, 64 * K, 40 * K, 64 * K, 1, MIB, 8 * MIB, true},
             // The sorted runs cannot be merged.
             Shape{1, 96 * K, 64 * K, 96 * K, 1, MIB / 2, 11 * MIB / 4, false},
         }) {
        CAPTURE(s.first);
        const bool split = s.keys > 1;
        const Threads pool(1);
        const Forced forced;
        ops::group_by_probe().max_depth = split ? 1 : 0;
        ops::group_by_probe().sort_bytes = s.sort_bytes;
        const DataFrame in = hot_frame(s.keys, s.each, 0);
        const DataFrame want = by_key(eager(in, aggs));
        const SpillDir dir;
        const CapGuard guard(heap_base() + 256 * MIB);
        if (!cap_holds()) return;
        auto op = group_op(in, aggs, split ? MIB / 4 : 4 * MIB);
        sink_rows(*op, in, 0, s.first);
        CHECK(ok(op->spill()));
        sink_rows(*op, in, s.first, in.num_rows() - s.first);
        CHECK(ok(op->spill()));
        g_at_rows = s.at_rows;
        g_passes = s.passes;
        const Counts before;
        const Merged got = merge_with(*op, s.room);
        g_taken.clear();
        CHECK(g_passes <= 0);
        CHECK(got.failed.has_value() == !s.fits);
        if (got.failed) {
            CHECK(got.failed->is(dstd::Condition::OutOfMemory));
            continue;
        }
        CHECK(before.since().sorted == (split ? 0 : 1));
        check_parts(got.parts, want);
    }
}

TEST_CASE("large and small groups of one part give the answers in memory") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    const DataFrame in = hot_frame(2, 200'000, 2000);
    const DataFrame want = by_key(eager(in, hot_aggs()));
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, thread_counts().back()})
        for (const int depth : {0, 1, 3}) {
            CAPTURE(threads);
            CAPTURE(depth);
            const Threads pool(threads);
            const Forced forced;
            ops::group_by_probe().max_depth = depth;
            ops::group_by_probe().sort_bytes = 256 << 10;
            const Counts before;
            check_same(collected_in(in, hot_aggs(), MIB), want);
            const Counts did = before.since();
            CHECK(did.sliced > 2);
            CHECK(did.sorted == 2);
            CHECK(did.sort_runs > 2);
            CHECK(dir.empty());
        }
}

TEST_CASE("groups that fit and groups with no exact quantile are not sorted") {
    const DataFrame small = make_frame(60'000, 300);
    const DataFrame large = hot_frame(1, 300'000, 100);
    const dstd::Vector<GroupAgg> medians{agg(Agg::Quantile, "x", "q", 0.5)};
    const dstd::Vector<GroupAgg> sums{agg(Agg::Sum, "y", "s"),
                                      agg(Agg::Pct, "y", "q", 0.5)};
    for (const bool fits : {true, false}) {
        CAPTURE(fits);
        const DataFrame& in = fits ? small : large;
        const dstd::Vector<GroupAgg>& aggs = fits ? medians : sums;
        const Forced forced;
        exec::sink_run_probe().spill_at = SinkRunProbe::EVERY;
        const Counts before;
        check_same(collected_in(in, aggs, 2 * MIB), by_key(eager(in, aggs)));
        const Counts did = before.since();
        CHECK(did.written > 0);
        CHECK(did.sliced == 0);
        CHECK(did.sorted == 0);
    }
}

TEST_CASE("too many sorted runs are an out-of-memory error") {
    const DataFrame in = hot_frame(1, 200'000, 10);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 4096;
    const auto got = collected(
        scan(in, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB),
        4096);
    dftu_utils_test::expect_condition(got, dstd::Condition::OutOfMemory);
    CHECK(dstd::StringView(got.error().c_str()).find("sorted runs") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
}

TEST_CASE("a large group whose disk fails is an error and leaves no file") {
    constexpr std::int64_t ROWS = 200'000;
    const DataFrame in = hot_frame(2, ROWS, 0);
    const LazyFrame plan =
        scan(in, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB);
    const DataFrame want = by_key(eager(in, median_aggs()));
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 64 << 10;
    // A slice does not fit the first limit. The part file fits the second, and
    // the sorted runs, of 16 bytes for each value, do not.
    for (const std::int64_t bytes : {std::int64_t{4096}, 12 * ROWS}) {
        CAPTURE(bytes);
        const Counts before;
        const dstd::Result<DataFrame> got = [&] {
            const SmallFiles guard(static_cast<rlim_t>(bytes));
            return collected(plan, 4096);
        }();
        // The first write that fails ends the run.
        if (bytes == 4096) CHECK(before.since().sliced == 1);
        dftu_utils_test::expect_error(got, common::ErrorCode::Io);
        CHECK(dstd::StringView(got.error().c_str())
                  .find(bytes == 4096 ? "cannot write" : "write failed") !=
              dstd::StringView::npos);
        CHECK(dir.empty());
    }
    // The small groups fill pieces, so the first one leaves large groups on
    // disk.
    const DataFrame many = hot_frame(2, ROWS, 40'000);
    const LazyFrame pieces =
        scan(many, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB);
    for (const bool cut : {false, true}) {
        CAPTURE(cut);
        const Counts before;
        auto opened = ok(pieces.open_cursor());
        const MorselResult first =
            default_runtime().submit(opened->next(4096)).get();
        REQUIRE(first.has_value());
        REQUIRE(first->has_value());
        CHECK(!dir.empty());
        CHECK(before.since().sorted == 0);
        if (cut) {
            // The end is missed after the values pass the budget.
            truncate_files(dir, 15);
            dstd::Optional<dstd::Error> failed;
            for (bool more = true; more;) {
                MorselResult next =
                    default_runtime().submit(opened->next(4096)).get();
                if (!next) failed = next.error();
                more = next.has_value() && next->has_value();
            }
            REQUIRE(failed.has_value());
            CHECK(common::errorcode_of(*failed) == common::ErrorCode::Io);
        }
        opened.reset();
        CHECK(dir.empty());
    }
    check_same(by_key(ok(collected(plan, 4096))), want);
}
