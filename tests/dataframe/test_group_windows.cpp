// SPDX-License-Identifier: MIT
// A group-by over columns that are not flat makes them flat a window at a time
// when their flat copy is large or a hard cap refuses it. Its answers are those
// of the same group-by over a flat copy of the frame.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::int64_t MORSEL = std::int64_t{1} << 16;
// The system heap marks every sanitizer build, also the one for undefined
// behavior, for which GCC has no macro.
const bool SANITIZED =
    memory::detail::active_backend() == memory::Backend::System;
// More than one round of the 16 lanes, and a last chunk that is not whole. A
// sanitizer build runs over ten times slower, so it gets fewer rows.
constexpr std::int64_t MOST_ROWS = 18 * MORSEL + 1234;
const std::int64_t ROWS = SANITIZED ? 3 * MORSEL + 77 : MOST_ROWS;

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

// Counts every copy as large until the guard ends, and with `any_state` takes
// the windows whatever the lanes hold.
struct AlwaysWindows {
    explicit AlwaysWindows(bool any_state = true) {
        agg_window_probe().copy_limit = 1;
        agg_window_probe().any_state = any_state;
    }
    ~AlwaysWindows() {
        agg_window_probe().copy_limit = 0;
        agg_window_probe().any_state = false;
    }
    AlwaysWindows(const AlwaysWindows&) = delete;
    AlwaysWindows& operator=(const AlwaysWindows&) = delete;
};

// A sum that two threads must not feed at once; `g_most` counts who did.
std::atomic<int> g_active{0};
std::atomic<int> g_most{0};
struct OneThreadSum {
    static constexpr const char* NAME = "window_one_thread_sum";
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

enum : std::int32_t { NUM, INT, TEXT, SHORT, LIST, DEC, DICT, SAME, VALUES };

// A group-by's inputs, each of them a view of some layout.
struct Views {
    Series key;
    dstd::Vector<Series> values;
};

// A dictionary of `values`: row i holds value (i * 3) % the value count.
Series dictionary(std::int64_t rows, const Series& values) {
    dstd::Vector<std::int32_t> codes;
    for (std::int64_t i = 0; i < rows; ++i)
        codes.push_back(static_cast<std::int32_t>((i * 3) % values.length()));
    auto* out = new dftu_series();
    out->type = values.type();
    out->encoding = Encoding::Dictionary;
    out->length = rows;
    out->data = new_buffer(codes.size() * sizeof(std::int32_t));
    std::memcpy(writable(out->data), codes.data(), out->data.size());
    out->set_child(dstd::make_shared<dftu_series>(*values.handle()));
    return Series{out};
}

// Rows of a base frame in an order that neither rises nor repeats a run, with
// a null row now and then: the columns share one index buffer.
Views make_views(std::int64_t rows, std::int64_t groups, bool text_key) {
    const std::int64_t base = rows / 2 + 11;
    dstd::Vector<std::int64_t> key, num_i;
    dstd::Vector<double> num;
    dstd::Vector<dstd::String> key_text, text, small;
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> items;
    dstd::Vector<std::int64_t> dec;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(base / 8 + 1),
                                     0xFF);
    for (std::int64_t i = 0; i < base; ++i) {
        key.push_back((i * 7919) % groups);
        key_text.push_back(dstd::fmt<"group number {}">(key.back()));
        num.push_back(static_cast<double>((i * 31) % 1001 - 500));
        num_i.push_back((i * 17) % 4099 - 2000);
        text.push_back(dstd::fmt<"a value of some length {}">((i * 13) % 997));
        small.push_back(dstd::fmt<"s{}">((i * 5) % 61));
        for (std::int64_t v = 0; v < i % 3; ++v) items.push_back((i + v) % 7);
        offsets.push_back(static_cast<std::int32_t>(items.size()));
        dec.push_back((i * 3) % 1000);
        if (i % 19 == 0)
            valid[static_cast<std::size_t>(i >> 3)] &=
                static_cast<std::uint8_t>(~(1U << (i & 7)));
    }
    dstd::Vector<dstd::StringView> views(text.begin(), text.end());
    dstd::Vector<Series> flat;
    flat.push_back(Series::flat_f64(num.data(), base, valid.data()));
    flat.push_back(Series::flat_i64(num_i.data(), base));
    flat.push_back(Series::strings(dstd::Span<const dstd::StringView>(views),
                                   valid.data()));
    flat.push_back(
        text_views(Series::strings(dstd::Span<const dstd::String>(small))));
    flat.push_back(Series::list(
        offsets, Series::flat_i64(items.data(),
                                  static_cast<std::int64_t>(items.size()))));
    flat.push_back(test_types::make_decimal128(dec, 12, 2));
    flat.push_back(
        text_key ? Series::strings(dstd::Span<const dstd::String>(key_text))
                 : Series::flat_i64(key.data(), base));

    dstd::Vector<std::int64_t> at;
    for (std::int64_t i = 0; i < rows; ++i)
        at.push_back(i % 101 == 100 ? -1 : (i * 104729 + i / 3) % base);
    dstd::Vector<Series> picked =
        select_rows(flat, Series::flat_i64(at.data(), rows));

    Views out;
    out.key = std::move(picked.back());
    picked.pop_back();
    out.values = std::move(picked);
    // A dictionary, and a constant.
    out.values.push_back(dictionary(rows, Series::flat_i64(num_i.data(), 41)));
    const std::int64_t seven = 7;
    auto* same = new dftu_series(*Series::flat_i64(&seven, 1).handle());
    same->encoding = Encoding::Constant;
    same->length = rows;
    out.values.emplace_back(same);
    return out;
}

dstd::Vector<AggSpec> all_specs() {
    dstd::Vector<AggSpec> out;
    auto add = [&](AggOp op, std::int32_t col, double param = 0.0,
                   std::int32_t by = -1) {
        AggSpec sp;
        sp.op = op;
        sp.value_col = col;
        sp.param = param;
        sp.by_col = by;
        sp.out = dstd::fmt<"c{}">(out.size());
        out.push_back(std::move(sp));
    };
    add(AggOp::Count, -1);
    for (const AggOp op : {AggOp::Sum, AggOp::Mean, AggOp::Min, AggOp::Max,
                           AggOp::CountValid, AggOp::First, AggOp::Last}) {
        add(op, NUM);
        add(op, INT);
        add(op, DICT);
        add(op, SAME);
    }
    add(AggOp::First, TEXT);
    add(AggOp::Last, TEXT);
    add(AggOp::First, SHORT);
    add(AggOp::SetUnion, SHORT);
    add(AggOp::ListSorted, TEXT, 5, INT);
    add(AggOp::SetUnion, LIST);
    add(AggOp::Quantile, NUM, 0.25);
    add(AggOp::ArgMax, TEXT, 0, INT);
    add(AggOp::Sum, DEC);
    return out;
}

dstd::Result<DataFrame> group(const Views& in, dstd::Vector<AggSpec> specs) {
    dstd::Vector<const Series*> values;
    for (const Series& v : in.values) values.push_back(&v);
    const Series* key = &in.key;
    const dstd::String name("k");
    return group_agg(dstd::Span<const Series* const>(&key, 1), values,
                     std::move(specs),
                     dstd::Span<const dstd::String>(&name, 1));
}

Views flat_copy(const Views& in) {
    Views out;
    out.key = in.key.materialize();
    for (const Series& v : in.values) {
        out.values.push_back(v.materialize());
        REQUIRE(out.values.back().is_flat());
    }
    return out;
}

// Every byte of every output column.
dstd::String bytes_of(const DataFrame& df) {
    dstd::String out;
    for (const Series& c : df.columns)
        REQUIRE(spill::put_series(out, c).has_value());
    return out;
}

void check_same(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        dstd::String a, b;
        REQUIRE(spill::put_series(a, got.columns[c]).has_value());
        REQUIRE(spill::put_series(b, want.columns[c]).has_value());
        INFO("column " << dstd::StringView(want.names[c]).data());
        CHECK(a == b);
    }
}

std::uint64_t runs() { return agg_window_probe().runs.load(); }

// How many group-bys left their routes in memory for the operator that spills.
std::uint64_t left_memory() { return ops::group_columns_runs(); }

// The operator may give the groups in another order.
void check_same_groups(const DataFrame& got, const DataFrame& want) {
    check_same(dftu_utils_test::ok(got.sort_by("k", false)),
               dftu_utils_test::ok(want.sort_by("k", false)));
}

}  // namespace

TEST_CASE("views folded by window equal a flat copy at every thread count") {
    for (const std::int64_t groups : {std::int64_t{40}, ROWS / 8}) {
        for (const bool text_key : {false, true}) {
            CAPTURE(text_key);
            CAPTURE(groups);
            if (text_key && groups > 40) continue;
            const Views in = make_views(ROWS, groups, text_key);
            install_runtime_parallel_backend();
            const std::uint64_t before = runs();
            const DataFrame want =
                dftu_utils_test::ok(group(flat_copy(in), all_specs()));
            CHECK(want.num_rows() > groups / 2);
            // A flat frame, and a copy under the limit, keep their route.
            check_same(dftu_utils_test::ok(group(in, all_specs())), want);
            CHECK(runs() == before);
            const AlwaysWindows windows;
            check_same(dftu_utils_test::ok(group(flat_copy(in), all_specs())),
                       want);
            CHECK(runs() == before);
            for (const std::size_t threads :
                 {std::size_t{1}, std::size_t{2}, std::size_t{8},
                  std::size_t{dstd::Thread::hardware_concurrency()}}) {
                CAPTURE(threads);
                const Threads pool(threads);
                const std::uint64_t at = runs();
                const std::uint64_t takes =
                    agg_window_probe().shared_takes.load();
                const DataFrame got =
                    dftu_utils_test::ok(group(in, all_specs()));
                CHECK(runs() == at + 1);
                // The columns of the frame filter share one scan a window.
                CHECK(agg_window_probe().shared_takes.load() - takes ==
                      static_cast<std::uint64_t>((ROWS + MORSEL - 1) / MORSEL));
                check_same(got, want);
            }
        }
    }
}

TEST_CASE("a float sum by window has the same bits at every thread count") {
    Views in = make_views(ROWS, 40, false);
    dstd::Vector<double> odd;
    for (std::int64_t i = 0; i < ROWS / 2 + 11; ++i)
        odd.push_back(1.0 / static_cast<double>(i % 9973 + 3));
    auto* sel = new dftu_series(*in.values[NUM].handle());
    sel->set_child(dstd::make_shared<dftu_series>(
        *Series::flat_f64(odd.data(), static_cast<std::int64_t>(odd.size()))
             .handle()));
    in.values[NUM] = Series{sel};
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, NUM, "s"},
                                      {AggOp::Var, NUM, "v"},
                                      {AggOp::Skew, NUM, "w"}};
    const AlwaysWindows windows;
    dstd::String first;
    for (const std::size_t threads :
         {std::size_t{1}, std::size_t{2}, std::size_t{8},
          std::size_t{dstd::Thread::hardware_concurrency()}}) {
        CAPTURE(threads);
        const Threads pool(threads);
        const std::uint64_t at = runs();
        const dstd::String got =
            bytes_of(dftu_utils_test::ok(group(in, specs)));
        CHECK(runs() == at + 1);
        if (first.empty()) first = got;
        CHECK(got == first);
    }
}

TEST_CASE("specs that need the row order fold by window on one thread") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    const Views in = make_views(ROWS, 40, true);
    dstd::Vector<AggSpec> specs{{AggOp::ArgMaxPos, INT, "hi"},
                                {AggOp::ArgMinPos, NUM, "lo"}};
    AggSpec one{AggOp::Udaf, INT, "u"};
    one.fn = OneThreadSum::NAME;
    // The UDAF reads no null, so the null rows go first.
    Views full;
    full.key = in.key.share();
    for (const Series& v : in.values) full.values.push_back(v.share());
    full.values[INT] = in.values[DICT].share();
    for (const bool udaf : {false, true}) {
        CAPTURE(udaf);
        const Views& from = udaf ? full : in;
        const dstd::Vector<AggSpec> use =
            udaf ? dstd::Vector<AggSpec>{one} : specs;
        const DataFrame want = dftu_utils_test::ok(group(flat_copy(from), use));
        const AlwaysWindows windows;
        const Threads pool(8);
        g_most = 0;
        const std::uint64_t at = runs();
        check_same(dftu_utils_test::ok(group(from, use)), want);
        CHECK(runs() == at + 1);
        if (udaf) CHECK(g_most.load() == 1);
    }
}

TEST_CASE("a cap that refuses the flat copy still groups the views") {
    // 40 values over one index buffer and one base: the frame is small and its
    // flat copy is 40 columns of 8 bytes a row.
    constexpr std::size_t WIDE = 40;
    Views in = make_views(ROWS, 100, false);
    const Series num = in.values[INT].share();
    in.values.clear();
    dstd::Vector<AggSpec> specs;
    for (std::size_t c = 0; c < WIDE; ++c) {
        in.values.push_back(num.share());
        AggSpec sp;
        sp.op = c % 2 ? AggOp::Sum : AggOp::First;
        sp.value_col = static_cast<std::int32_t>(c);
        sp.out = dstd::fmt<"c{}">(c);
        specs.push_back(std::move(sp));
    }
    install_runtime_parallel_backend();
    const DataFrame want = dftu_utils_test::ok(group(flat_copy(in), specs));
    const std::size_t copy = WIDE * 8 * static_cast<std::size_t>(ROWS);
    AggWindowProbe& probe = agg_window_probe();
    std::uint64_t stopped = 0, halved = 0, refused = 0, finished = 0;
    // Down to two heap pages: the text of an error takes one.
    constexpr std::size_t LEAST = std::size_t{128} << 10;
    for (std::size_t room = copy * 9 / 10; room > LEAST; room = room * 2 / 3) {
        CAPTURE(room);
        const std::uint64_t at = runs();
        const std::uint64_t stops = probe.stopped_lanes.load();
        const std::uint64_t halvings = probe.halvings.load();
        const std::uint64_t left = left_memory();
        const std::size_t cap = heap_base() + room;
        const Threads pool(finished % 2 ? 1 : 8);
        dstd::Result<DataFrame> got = [&] {
            const CapGuard guard(cap);
            dstd::Result<DataFrame> out = group(in, specs);
            CHECK(memory::detail::backed_total() <= cap);
            return out;
        }();
        CHECK(runs() == at + 1);
        stopped += probe.stopped_lanes.load() - stops;
        halved += probe.halvings.load() - halvings;
        if (got) {
            ++finished;
            if (left_memory() == left)
                check_same(*got, want);
            else
                check_same_groups(*got, want);
        } else {
            ++refused;
            CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
            CHECK(dstd::StringView(got.error().format()).find("bytes") !=
                  dstd::StringView::npos);
        }
    }
    MESSAGE("finished " << finished << " refused " << refused << " stopped "
                        << stopped << " halved " << halved);
    // Few rows leave the lanes little room next to their first pages.
    CHECK(finished > (instrumentation::active() ? 0 : 1));
    CHECK(refused > 0);
    CHECK(stopped > 0);
    CHECK(halved > 0);
}

TEST_CASE("one row too large for the cap is a typed error") {
    // The heap keeps up to 64 MiB of a cap for blocks no reservation admits.
    constexpr std::size_t LONG = std::size_t{128} << 20;
    constexpr std::size_t ROOM = std::size_t{80} << 20;
    const dstd::Vector<dstd::String> text{dstd::String(LONG, 'x'), "y"};
    const dstd::Vector<std::int64_t> at{1, 0, 1, 1};
    Views in;
    in.key = select_rows(Series::flat_i64(at.data(), 2), at);
    in.values.push_back(
        select_rows(Series::strings(dstd::Span<const dstd::String>(text)), at));
    const dstd::Vector<AggSpec> specs{{AggOp::Last, 0, "v"}};
    const std::uint64_t before = runs();
    const std::uint64_t halvings = agg_window_probe().halvings.load();
    const std::size_t cap = heap_base() + ROOM;
    const CapGuard guard(cap);
    const dstd::Result<DataFrame> got = group(in, specs);
    REQUIRE_FALSE(got.has_value());
    CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
    CHECK(dstd::StringView(got.error().format()).find("bytes") !=
          dstd::StringView::npos);
    CHECK(runs() == before + 1);
    CHECK(agg_window_probe().halvings.load() > halvings);
}

TEST_CASE("a null row before a long list does not hide it from the cap") {
    constexpr std::int32_t LONG = std::int32_t{1} << 24;
    constexpr std::size_t ROOM = std::size_t{80} << 20;
    const dstd::Vector<std::int64_t> items(static_cast<std::size_t>(LONG), 1);
    const dstd::Vector<std::int32_t> offsets{0, LONG, LONG};
    const dstd::Vector<std::int64_t> at{-1, 0, 1};
    const dstd::Vector<std::int64_t> keys{5, 5};
    Views in;
    in.key = select_rows(Series::flat_i64(keys.data(), 2), at);
    in.values.push_back(select_rows(
        Series::list(offsets, Series::flat_i64(items.data(), LONG)), at));
    const dstd::Vector<AggSpec> specs{{AggOp::SetUnion, 0, "v"}};
    const CapGuard guard(heap_base() + ROOM);
    const dstd::Result<DataFrame> got = group(in, specs);
    REQUIRE_FALSE(got.has_value());
    CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("a window of a flat list is charged for its own rows") {
    constexpr std::int32_t EACH = 128;
    constexpr std::int64_t MANY = 2 * MORSEL;
    constexpr std::size_t ROOM = std::size_t{120} << 20;
    const Views all = make_views(MANY, 40, false);
    dstd::Vector<std::int32_t> offsets;
    for (std::int32_t i = 0; i <= MANY; ++i) offsets.push_back(i * EACH);
    const dstd::Vector<std::int64_t> items(
        static_cast<std::size_t>(MANY * EACH), 1);
    Views in;
    in.key = all.key.share();
    in.values.push_back(all.values[NUM].share());
    in.values.push_back(Series::list(
        offsets, Series::flat_i64(items.data(),
                                  static_cast<std::int64_t>(items.size()))));
    const dstd::Vector<AggSpec> specs{{AggOp::Var, 0, "v"},
                                      {AggOp::CountValid, 1, "n"}};
    const DataFrame want = dftu_utils_test::ok(group(in, specs));
    const CapGuard guard(heap_base() + ROOM);
    const AlwaysWindows windows;
    const std::uint64_t before = runs();
    const std::uint64_t falls = agg_window_probe().fallbacks.load();
    check_same(dftu_utils_test::ok(group(in, specs)), want);
    CHECK(runs() == before + 1);
    CHECK(agg_window_probe().fallbacks.load() == falls);
}

TEST_CASE("a large copy stays when the lanes would hold more") {
    const dstd::Vector<AggSpec> specs{{AggOp::Var, NUM, "v"},
                                      {AggOp::SumSq, INT, "s"}};
    const AlwaysWindows windows(false);
    for (const std::int64_t groups : {std::int64_t{40}, ROWS / 3}) {
        CAPTURE(groups);
        const Views in = make_views(ROWS, groups, false);
        const std::uint64_t before = runs();
        const DataFrame got = dftu_utils_test::ok(group(in, specs));
        CHECK(runs() - before == (groups == 40 ? 1U : 0U));
        CHECK(got.num_rows() > groups / 2);
    }
    // So do exact quantiles, which keep the value of each row.
    const Views all = make_views(ROWS, 40, false);
    Views in;
    in.key = all.key.share();
    dstd::Vector<AggSpec> kept;
    for (const std::int32_t col : {INT, NUM, DICT}) {
        kept.push_back({AggOp::Quantile, static_cast<std::int32_t>(kept.size()),
                        dstd::fmt<"q{}">(col), 0.5});
        in.values.push_back(all.values[static_cast<std::size_t>(col)].share());
    }
    const std::uint64_t before = runs();
    CHECK(dftu_utils_test::ok(group(in, kept)).num_rows() > 20);
    CHECK(runs() == before);
    // One of them beside plain values holds little, but the copy is faster.
    dstd::Vector<AggSpec> one{{AggOp::Var, NUM, "v"}};
    for (std::int32_t col = 0;
         col < static_cast<std::int32_t>(all.values.size()); ++col)
        one.push_back({AggOp::Count, col, dstd::fmt<"c{}">(col)});
    CHECK(dftu_utils_test::ok(group(all, one)).num_rows() > 20);
    CHECK(runs() == before + 1);
    one.push_back({AggOp::Quantile, NUM, "q", 0.5});
    CHECK(dftu_utils_test::ok(group(all, one)).num_rows() > 20);
    CHECK(runs() == before + 1);
}

TEST_CASE("a first run of one group does not hide the many that follow") {
    const dstd::Vector<AggSpec> specs{{AggOp::Var, NUM, "v"},
                                      {AggOp::SumSq, INT, "s"}};
    const Views all = make_views(ROWS, 40, false);
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(ROWS), 0);
    for (std::int64_t i = MORSEL / 8; i < ROWS; ++i)
        keys[static_cast<std::size_t>(i)] = (i * 7919) % (ROWS / 3);
    Views in;
    in.key = Series::flat_i64(keys.data(), ROWS);
    for (const Series& v : all.values) in.values.push_back(v.share());
    const AlwaysWindows windows(false);
    const std::uint64_t before = runs();
    CHECK(dftu_utils_test::ok(group(in, specs)).num_rows() > ROWS / 4);
    CHECK(runs() == before);
}

TEST_CASE("a window holds the text of a key that rows share once") {
    const dstd::Vector<dstd::String> names{"the key that even rows share",
                                           "the key that odd rows share"};
    const Series flat = Series::strings(dstd::Span<const dstd::String>(names));
    dstd::Vector<std::int64_t> at;
    for (std::int64_t i = 0; i < ROWS; ++i) at.push_back(i % 2);
    dstd::Vector<Series> base;
    base.push_back(text_views(flat));
    const dstd::Vector<Series> picked =
        select_rows(base, Series::flat_i64(at.data(), ROWS));
    const Views all = make_views(ROWS, 40, false);
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 0, "s"}};
    for (const bool dict : {false, true}) {
        CAPTURE(dict);
        Views in;
        in.key = dict ? dictionary(ROWS, flat) : picked.front().share();
        in.values.push_back(all.values[INT].share());
        const DataFrame want = dftu_utils_test::ok(group(in, specs));
        const AlwaysWindows windows;
        const std::uint64_t before = runs();
        const std::uint64_t refs = agg_window_probe().ref_keys.load();
        check_same(dftu_utils_test::ok(group(in, specs)), want);
        CHECK(runs() == before + 1);
        CHECK(agg_window_probe().ref_keys.load() - refs ==
              static_cast<std::uint64_t>((ROWS + MORSEL - 1) / MORSEL));
    }
}

TEST_CASE("a key's dictionary longer than a window is not always copied out") {
    const Views all = make_views(ROWS, 40, false);
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 0, "s"}};
    for (const bool wide : {false, true}) {
        CAPTURE(wide);
        // Text far longer than the view of an entry, or shorter.
        dstd::Vector<dstd::String> names;
        const dstd::String lead(wide ? 200 : 1, 'x');
        for (std::int64_t g = 0; g < 2 * MORSEL; ++g)
            names.push_back(lead + dstd::fmt<"{}">(g % 1000));
        Views in;
        in.key = dictionary(
            ROWS, Series::strings(dstd::Span<const dstd::String>(names)));
        in.values.push_back(all.values[INT].share());
        const DataFrame want = dftu_utils_test::ok(group(in, specs));
        const AlwaysWindows windows;
        const std::uint64_t before = runs();
        const std::uint64_t refs = agg_window_probe().ref_keys.load();
        check_same(dftu_utils_test::ok(group(in, specs)), want);
        CHECK(runs() == before + 1);
        CHECK((agg_window_probe().ref_keys.load() > refs) == wide);
    }
}

TEST_CASE("a cap admits the table of a key's long dictionary first") {
    // Many short entries, and one that most rows use, whose text a row is more
    // than the views of the entries.
    const std::size_t entries =
        instrumentation::active() ? 1'000'000 : 6'000'000;
    dstd::Vector<dstd::String> names(entries, "k");
    names[0] = dstd::String(std::size_t{1} << 14, 'x');
    const Series dict = Series::strings(dstd::Span<const dstd::String>(names));
    names = {};
    const Views all = make_views(MORSEL * 2, 40, false);
    Views in;
    dstd::Vector<std::int32_t> codes;
    for (std::int64_t i = 0; i < 2 * MORSEL; ++i)
        codes.push_back(i % 8 == 0 ? static_cast<std::int32_t>(i) : 0);
    auto* key = new dftu_series(*dictionary(2 * MORSEL, dict).handle());
    key->data = new_buffer(codes.size() * sizeof(std::int32_t));
    std::memcpy(writable(key->data), codes.data(), key->data.size());
    in.key = Series{key};
    in.values.push_back(all.values[NUM].share());
    const dstd::Vector<AggSpec> specs{{AggOp::Var, 0, "v"}};
    // Rooms around the size of that table: an answer or a typed error.
    for (std::size_t mib = 64; mib <= 224; mib += 32) {
        CAPTURE(mib);
        const CapGuard guard(heap_base() + (mib << 20));
        const AlwaysWindows windows;
        const dstd::Result<DataFrame> got = group(in, specs);
        CHECK((got.has_value() ||
               got.error().condition() == dstd::Condition::OutOfMemory));
    }
}

TEST_CASE("the text of a key held by reference does not count as its copy") {
    // The mean text of the base, by one long value that no row picks, times the
    // rows is over any budget; the views of the rows are not.
    const dstd::Vector<dstd::String> names{
        "a key past the inline bytes", "another key past the inline bytes",
        dstd::String(std::size_t{1} << 26, 'x')};
    dstd::Vector<Series> base;
    base.push_back(
        text_views(Series::strings(dstd::Span<const dstd::String>(names))));
    dstd::Vector<std::int64_t> at;
    for (std::int64_t i = 0; i < ROWS; ++i) at.push_back(i % 2);
    const dstd::Vector<Series> picked =
        select_rows(base, Series::flat_i64(at.data(), ROWS));
    const Views all = make_views(ROWS, 40, false);
    Views in;
    in.key = picked.front().share();
    in.values.push_back(all.values[NUM].share());
    const dstd::Vector<AggSpec> specs{{AggOp::Var, 0, "v"},
                                      {AggOp::Quantile, 0, "q", 0.5}};
    const AlwaysWindows windows(false);
    const std::uint64_t before = runs();
    CHECK(dftu_utils_test::ok(group(in, specs)).num_rows() == 2);
    CHECK(runs() == before);
}

TEST_CASE("under a cap the windows refuse nothing the copy has room for") {
    // Wide states over keys whose count their dictionary shows: the merge of
    // the lanes asks more than the copy and the tables of those keys.
    Views in = make_views(MOST_ROWS, 40, false);
    in.values.resize(INT + 1);
    dstd::Vector<dstd::String> names;
    for (std::int64_t g = 0; g < (std::int64_t{1} << 13); ++g)
        names.push_back(dstd::fmt<"group {}">(g));
    in.key = dictionary(MOST_ROWS,
                        Series::strings(dstd::Span<const dstd::String>(names)));
    const dstd::Vector<AggSpec> specs{{AggOp::First, INT, "s"},
                                      {AggOp::Last, NUM, "k"}};
    // Two runs take the same memory only on one thread: idle workers keep freed
    // pages for a while, and how many workers overlap moves the peak. So with
    // many threads only a room that the windows refuse each time counts.
    std::size_t threads = 1, pairs = 1;
    SUBCASE("one thread") {}
    SUBCASE("many threads") {
        threads = 8;
        pairs = 6;
    }
    const Threads pool(threads);
    const DataFrame want = dftu_utils_test::ok(group(in, specs));
    std::uint64_t fell_back = 0, finished = 0;
    for (std::size_t room = std::size_t{1} << 30; room >= std::size_t{1} << 26;
         room = room * 5 / 6) {
        CAPTURE(room);
        // A tenth less for the copy, as two runs differ by a few heap pages.
        const auto copy_fits = [&] {
            const CapGuard guard(heap_base() + room / 10 * 9);
            const std::uint64_t left = left_memory();
            return group(in, specs).has_value() && left_memory() == left;
        };
        for (std::size_t pair = 0; pair < pairs; ++pair) {
            const bool fits = copy_fits();
            const std::size_t cap = heap_base() + room;
            const std::uint64_t before = runs();
            const std::uint64_t falls = agg_window_probe().fallbacks.load();
            const std::uint64_t left = left_memory();
            const dstd::Result<DataFrame> got = [&] {
                const CapGuard guard(cap);
                const AlwaysWindows windows;
                return group(in, specs);
            }();
            CHECK(runs() > before);
            if (got.has_value() && left_memory() == left) {
                ++finished;
                check_same(*got, want);
                fell_back += agg_window_probe().fallbacks.load() - falls;
                break;
            }
            if (got) check_same_groups(*got, want);
            if (!fits) break;
            CHECK(pair + 1 < pairs);
        }
    }
    MESSAGE("finished " << finished << " fell back " << fell_back);
    CHECK(fell_back > 0);
}

TEST_CASE("text of each layout folds by window as its plain rows do") {
    constexpr std::int64_t NUM_ROWS = 3 * MORSEL + 77;
    const Views all = make_views(NUM_ROWS, 40, false);
    test_types::Cells names, texts;
    for (std::int64_t g = 0; g < 1000; ++g) {
        names.push_back(g % 2 ? dstd::fmt<"k{}">(g)
                              : dstd::fmt<"a key past 12 bytes {}">(g));
        texts.push_back(g % 7 ? dstd::fmt<"a value past 12 bytes {}">(g % 300)
                              : dstd::fmt<"v{}">(g % 300));
    }
    names[8] = names[13] = texts[9] = texts[16] = dstd::nullopt;
    names[10] = texts[12] = "";
    dstd::Vector<std::int64_t> at, text_at;
    test_types::Cells key_rows, text_rows;
    for (std::int64_t i = 0; i < NUM_ROWS; ++i) {
        at.push_back((i * 104729 + i / 3) % 1000);
        // The text differs between the rows of a key.
        text_at.push_back((at.back() + i / 500) % 1000);
        key_rows.push_back(names[static_cast<std::size_t>(at.back())]);
        text_rows.push_back(texts[static_cast<std::size_t>(text_at.back())]);
    }
    for (const auto* rows : {&key_rows, &text_rows}) {
        CHECK(std::count(rows->begin(), rows->end(), dstd::nullopt) > 0);
        CHECK(std::count(rows->begin(), rows->end(), test_types::S{""}) > 0);
    }
    // The columns of the rows, or a selection of them from fewer rows.
    const auto views = [&](Series (*make)(test_types::CellSpan),
                           bool is_selected) {
        Views out;
        out.values.push_back(all.values[INT].share());
        if (!is_selected) {
            out.key = make(key_rows);
            out.values.insert(out.values.begin(), make(text_rows));
            return out;
        }
        const auto rows_of = [&](test_types::CellSpan cells,
                                 dstd::Span<const std::int64_t> rows) {
            const Series base = make(cells);
            return std::move(select_rows(
                {&base, 1}, Series::flat_i64(rows.data(), NUM_ROWS))[0]);
        };
        out.key = rows_of(names, at);
        out.values.insert(out.values.begin(), rows_of(texts, text_at));
        return out;
    };
    dstd::Vector<AggSpec> specs{{AggOp::First, 0, "first"},
                                {AggOp::Last, 0, "last"},
                                {AggOp::CountValid, 0, "valid"},
                                {AggOp::Sum, 1, "sum"}};
    const dstd::Vector<AggSpec> no_lists = specs;
    specs.push_back({AggOp::ListSorted, 0, "list", 3, 1});
    Views plain;
    plain.key = test_types::make_string(key_rows);
    plain.values.push_back(test_types::make_string(text_rows));
    plain.values.push_back(all.values[INT].materialize());
    const DataFrame want = dftu_utils_test::ok(group(plain, specs));
    const DataFrame want_no_lists = dftu_utils_test::ok(group(plain, no_lists));
    REQUIRE(want.num_rows() > 500);
    const test_types::Cells first = test_types::texts(want.column("first"));
    const test_types::Cells last = test_types::texts(want.column("last"));
    std::size_t differ_count = 0;
    for (std::size_t g = 0; g < first.size(); ++g)
        differ_count += first[g] != last[g];
    CHECK(differ_count > first.size() / 2);
    for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS) {
        for (const bool is_selected : {false, true}) {
            INFO("layout ", dstd::String(layout.name));
            CAPTURE(is_selected);
            const Views in = views(layout.make, is_selected);
            test_types::check_cell_texts(dftu_utils_test::ok(group(in, specs)),
                                         want);
            const AlwaysWindows windows;
            const std::uint64_t run_count = runs();
            const std::uint64_t fallback_count =
                agg_window_probe().fallbacks.load();
            const std::uint64_t column_run_count = left_memory();
            test_types::check_cell_texts(dftu_utils_test::ok(group(in, specs)),
                                         want);
            // A sorted list counts each row that it could hold.
            const CapGuard guard(cap_with(std::size_t{512} << 20));
            test_types::check_cell_texts(
                dftu_utils_test::ok(group(in, no_lists)), want_no_lists);
            CHECK(runs() == run_count + 2);
            // Neither run was refused and then made a flat copy or went to
            // disk.
            CHECK(agg_window_probe().fallbacks.load() == fallback_count);
            CHECK(left_memory() == column_run_count);
        }
    }
}
