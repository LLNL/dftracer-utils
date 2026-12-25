// SPDX-License-Identifier: MIT
// LazyFrame::asof and LazyFrame::interval under a memory budget must give the
// rows of the eager ops, in the same order, from sorted and merged inputs: the
// output leaves in several morsels cut by the budget, which a collect of both
// sides followed by the eager op never does.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <scoped_env.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <random>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::bits_of;
using test_types::frame;
using test_types::morsels;

namespace {

using I = dstd::Optional<std::int64_t>;
using S = dstd::Optional<dstd::String>;

Series i64s(dstd::Vector<I> v) {
    dstd::Vector<std::int64_t> d(v.size());
    dstd::Vector<bool> valid(v.size());
    for (std::size_t i = 0; i < v.size(); ++i) {
        valid[i] = v[i].has_value();
        d[i] = v[i].value_or(0);
    }
    const auto bits = bits_of(valid);
    return Series::flat(TypeId::Int64, d.data(),
                        static_cast<std::int64_t>(d.size()), bits.data());
}

// A null time is a null in half the rows and a NaN in the others.
Series f64s(dstd::Vector<I> v) {
    dstd::Vector<double> d(v.size());
    dstd::Vector<bool> valid(v.size());
    for (std::size_t i = 0; i < v.size(); ++i) {
        valid[i] = v[i].has_value() || i % 2 == 0;
        d[i] = v[i] ? static_cast<double>(*v[i]) * 0.5
                    : (i % 2 == 0 ? std::numeric_limits<double>::quiet_NaN()
                                  : 0.0);
    }
    const auto bits = bits_of(valid);
    return Series::flat(TypeId::Float64, d.data(),
                        static_cast<std::int64_t>(d.size()), bits.data());
}

Series strs(dstd::Vector<S> v) {
    dstd::Vector<dstd::StringView> views;
    dstd::Vector<bool> valid(v.size());
    for (std::size_t i = 0; i < v.size(); ++i) {
        valid[i] = v[i].has_value();
        views.emplace_back(v[i] ? dstd::StringView(*v[i]) : dstd::StringView());
    }
    const auto bits = bits_of(valid);
    return Series::strings(dstd::Span<const dstd::StringView>(views),
                           bits.data());
}

dstd::Vector<dstd::String> row_keys(const DataFrame& d) {
    dstd::Vector<Series> cols;
    for (const Series& c : d.columns) cols.push_back(c.materialize());
    dstd::Vector<dstd::String> keys;
    for (std::int64_t r = 0; r < d.num_rows(); ++r) {
        dataframe::KeyRefusal refusal;
        keys.push_back(dataframe::row_key(cols, r, refusal));
        REQUIRE_FALSE(refusal.refused());
    }
    return keys;
}

dstd::Vector<dstd::String> row_keys(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> keys;
    for (const DataFrame& p : parts)
        for (dstd::String& k : row_keys(p)) keys.push_back(std::move(k));
    return keys;
}

// The lazy rows must equal the eager rows in value and order, and the lazy
// morsels must carry the eager names and types.
void expect_same(dstd::Span<const DataFrame> lazy, const DataFrame& eager) {
    CHECK(row_keys(lazy) == row_keys(eager));
    if (eager.num_rows() == 0) return;
    REQUIRE(!lazy.empty());
    CHECK(lazy.front().names == eager.names);
    for (const DataFrame& p : lazy)
        for (std::size_t c = 0; c < eager.columns.size(); ++c)
            CHECK(p.columns[c].type() == eager.columns[c].type());
}

struct Inputs {
    DataFrame left;
    DataFrame right;
};

enum class TimeKind { Int, Float };

// Left and right frames with times that tie, by keys with nulls, nulls (or NaN
// for a float) in the times, a column both sides name `v`, and an input order
// that is not sorted.
Inputs make_inputs(std::uint32_t seed, std::int64_t nl, std::int64_t nr,
                   TimeKind kind, bool string_key) {
    std::mt19937 rng(seed);
    const auto pick = [&](int n) {
        return static_cast<std::int64_t>(rng() % static_cast<unsigned>(n));
    };
    const auto key = [&](dstd::Vector<I>& g, dstd::Vector<S>& s) {
        const std::int64_t k = pick(8) == 0 ? -1 : pick(4);
        g.push_back(k < 0 ? I{} : I{k});
        s.push_back(k < 0 ? S{} : S{dstd::fmt<"k{}">(k)});
    };
    const auto time = [&](dstd::Vector<I>& t) {
        t.push_back(pick(20) == 0 ? I{} : I{pick(60)});
    };
    dstd::Vector<I> lg, lt, lv, rg, rt, rv, rv2;
    dstd::Vector<S> ls, rs;
    for (std::int64_t i = 0; i < nl; ++i) {
        key(lg, ls);
        time(lt);
        lv.push_back(I{i});
    }
    for (std::int64_t i = 0; i < nr; ++i) {
        key(rg, rs);
        time(rt);
        rv.push_back(I{i});
        rv2.push_back(pick(5) == 0 ? I{} : I{i * 10});
    }
    const bool flt = kind == TimeKind::Float;
    const Series lts = flt ? f64s(lt) : i64s(lt);
    const Series rts = flt ? f64s(rt) : i64s(rt);
    const Series lkey = string_key ? strs(ls) : i64s(lg);
    const Series rkey = string_key ? strs(rs) : i64s(rg);
    return {frame({"g", "ts", "v"}, lkey.share(), lts.share(), i64s(lv)),
            frame({"g", "ts", "v", "w"}, rkey.share(), rts.share(), i64s(rv),
                  i64s(rv2))};
}

constexpr std::uint64_t SMALL_BUDGET = 1 << 14;

LazyFrame budgeted(const DataFrame& d, std::uint64_t budget) {
    return d.lazy().memory_budget(budget);
}

dstd::Vector<DataFrame> run_asof(const Inputs& in, std::uint64_t budget,
                                 dstd::Vector<dstd::String> by,
                                 AsofDirection dir,
                                 dstd::Optional<double> tol) {
    return morsels(
        budgeted(in.left, budget).asof(in.right.lazy(), "ts", by, dir, tol));
}

// What a plan streams, without keeping it: the rows, a hash over the values of
// the integer column `id` in order, the widest morsel, the most heap bytes held
// while a morsel is out, beyond those held before the run, and the null cells.
struct Streamed {
    std::int64_t rows = 0;
    std::uint64_t order = 0;
    std::size_t widest = 0;
    std::size_t held = 0;
    std::int64_t nulls = 0;
};

std::uint64_t mix(std::uint64_t h, std::int64_t v) {
    return (h ^ static_cast<std::uint64_t>(v)) * dstd::hash::FNV1A_PRIME;
}

// `each` runs after each morsel, with the morsel gone, and `ended` after the
// last one or an error. The stream is alive in both.
struct Hooks {
    dstd::Function<void(const Streamed&)> each = [](const Streamed&) {};
    dstd::Function<void()> ended = [] {};
};

coro::CoroTask<dstd::Result<Streamed>> stream_away(LazyFrame lf,
                                                   std::int64_t max_rows,
                                                   std::int64_t stop_after,
                                                   Hooks hooks) {
    memory::Pool& root = memory::detail::Manager::get().root();
    const std::size_t before = root.live();
    Streamed out;
    auto g = lf.stream(max_rows);
    while (stop_after < 0 || out.rows < stop_after) {
        auto df = co_await g.next();
        if (!df || !*df) hooks.ended();
        if (!df) break;
        if (!*df) co_return df->error();
        const DataFrame& d = **df;
        const std::size_t live = root.live();
        out.held = std::max(out.held, live > before ? live - before : 0);
        out.widest = std::max(out.widest, spill::columns_bytes(d.columns));
        out.rows += d.num_rows();
        for (const Series& c : d.columns) out.nulls += c.null_count();
        const int at = lazy_internal::column_index_of(d.names, "id");
        if (at >= 0) {
            const Series flat =
                d.columns[static_cast<std::size_t>(at)].materialize();
            const ColumnReader id(flat);
            for (std::int64_t i = 0; i < flat.length(); ++i)
                out.order = mix(out.order, id.is_null(i) ? -1 : id.get_int(i));
        }
        df.reset();
        hooks.each(out);
    }
    co_return out;
}

dstd::Result<Streamed> stream_all_away(const LazyFrame& lf,
                                       std::int64_t max_rows,
                                       std::int64_t stop_after = -1,
                                       Hooks hooks = {}) {
    return default_runtime()
        .submit(stream_away(lf, max_rows, stop_after, std::move(hooks)))
        .get();
}

// The spill work of the interval joins since the object was made. Zero in a
// build without the test hooks, where only the rows are checked.
struct SpillWork {
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t wrote0 = lazy_internal::g_interval_pages_written.load();
    std::uint64_t read0 = lazy_internal::g_interval_pages_read.load();
    std::uint64_t compacted0 = lazy_internal::g_interval_compactions.load();
#endif
    void expect(bool compacts) const {
#if DFTRACER_UTILS_TEST_PROBES
        CHECK(lazy_internal::g_interval_pages_written.load() > wrote0);
        CHECK(lazy_internal::g_interval_pages_read.load() > read0);
        if (compacts)
            CHECK(lazy_internal::g_interval_compactions.load() > compacted0);
#else
        (void)compacts;
#endif
    }
    void expect_none() const {
#if DFTRACER_UTILS_TEST_PROBES
        CHECK(lazy_internal::g_interval_pages_written.load() == wrote0);
#endif
    }
};

// `n` intervals that all hold every point of `cover_left`, with a text column
// that makes a row about `pad` bytes. Many share a lo, in no order of hi.
DataFrame cover_right(std::int64_t n, std::size_t pad) {
    dstd::Vector<I> lo, hi, id;
    dstd::Vector<S> text;
    for (std::int64_t i = 0; i < n; ++i) {
        lo.push_back(I{(i * 7919) % 50});
        hi.push_back(I{1000 + (i * 31) % 97});
        id.push_back(I{i});
        text.push_back(S{dstd::String(pad, static_cast<char>('a' + i % 26))});
    }
    return frame({"lo", "hi", "id", "text"}, i64s(lo), i64s(hi), i64s(id),
                 strs(text));
}

DataFrame cover_left() {
    return frame({"point"}, i64s({I{100}, I{200}, I{300}}));
}

// The hash of the ids that each of the points of cover_left pairs with.
std::uint64_t cover_order(const DataFrame& right) {
    const std::int64_t* lo = right.columns[0].data<std::int64_t>();
    const std::int64_t* hi = right.columns[1].data<std::int64_t>();
    dstd::Vector<std::int64_t> ids(static_cast<std::size_t>(right.num_rows()));
    for (std::size_t i = 0; i < ids.size(); ++i)
        ids[i] = static_cast<std::int64_t>(i);
    dstd::stable_sort(ids.begin(), ids.end(),
                      [&](std::int64_t a, std::int64_t b) {
                          return lo[a] != lo[b] ? lo[a] < lo[b] : hi[a] < hi[b];
                      });
    std::uint64_t h = 0;
    for (int point = 0; point < 3; ++point)
        for (const std::int64_t id : ids) h = mix(h, id);
    return h;
}

// The heap bytes held now, after a full trim, as the base a cap adds to.
std::size_t heap_base() {
    default_runtime().wait_all();
    memory::detail::trim(memory::detail::Mode::All);
    return memory::detail::backed_total();
}

// The spare room under a cap grows with the threads of the machine, so a test
// that counts the room fixes it.
struct SpareGuard {
    SpareGuard() { memory::detail::set_fallible_reserve_max(8 << 20); }
    ~SpareGuard() { memory::detail::set_fallible_reserve_max(64 << 20); }
    SpareGuard(const SpareGuard&) = delete;
    SpareGuard& operator=(const SpareGuard&) = delete;
};

// A spill directory of its own for the joins that run while it lives.
struct SpillDirGuard {
    explicit SpillDirGuard(dstd::StringView name)
        : temp(dftu_utils_test::ok(
              dstd::TempDir::create(dstd::fmt<"dftu_interval_{}">(name)))) {}
    SpillDirGuard(const SpillDirGuard&) = delete;
    SpillDirGuard& operator=(const SpillDirGuard&) = delete;
    bool empty() const { return dftu_utils_test::list_dir(dir).empty(); }
    dstd::TempDir temp;
    const dstd::Path& dir = temp.path();
    dftu_utils_test::ScopedEnv var{"DFTRACER_UTILS_SPILL_DIR", dir};
};

// Takes all the room left under the hard cap but `keep` bytes.
dstd::Vector<memory::Reservation> leave_room(std::size_t keep) {
    memory::Pool& root = memory::detail::Manager::get().root();
    const memory::Reservation kept = root.try_reserve(keep);
    REQUIRE(kept);
    dstd::Vector<memory::Reservation> taken;
    for (std::size_t step = memory::explicit_hard_cap(); step >= 4096;
         step /= 2)
        if (memory::Reservation more = root.try_reserve(step))
            taken.push_back(std::move(more));
    return taken;
}

// Waits until the other threads gave their idle pages back, which a tighter cap
// would count as room.
void settle_heap() {
    constexpr int MOST_READS = 200;
    constexpr int SAME_READS = 5;
    std::size_t last = 0;
    for (int i = 0, same = 0; i < MOST_READS && same < SAME_READS; ++i) {
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t now = memory::detail::backed_total();
        same = now == last ? same + 1 : 0;
        last = now;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

// A run under a hard cap that is wide but while the rows after `from` up to
// `to` leave. Then a request finds only `room`, and the heap a little more for
// the pages it rounds up to. `grew` is what the join holds more at `to`.
struct Squeezed {
    dstd::Result<Streamed> got;
    std::int64_t grew = 0;
};

Squeezed squeeze(const LazyFrame& plan, std::int64_t max_rows,
                 std::int64_t from, std::int64_t to, std::size_t room) {
    constexpr std::size_t WIDE_ROOM = std::size_t{2} << 30;
    constexpr std::size_t PAGE_ROOM = std::size_t{1} << 20;
    memory::Pool& root = memory::detail::Manager::get().root();
    const SpareGuard spare;
    memory::detail::set_fallible_reserve_max(PAGE_ROOM);
    const std::size_t wide = heap_base() + WIDE_ROOM;
    const CapGuard guard(wide);
    std::int64_t before = 0;
    std::int64_t grew = 0;
    auto got = stream_all_away(
        plan, max_rows, -1,
        {[&](const Streamed& so_far) {
             const auto live = static_cast<std::int64_t>(root.live());
             if (so_far.rows == from) {
                 before = live;
                 settle_heap();
                 memory::detail::set_hard_cap(memory::detail::backed_total() +
                                              PAGE_ROOM + room);
             } else if (so_far.rows >= to &&
                        memory::explicit_hard_cap() != wide) {
                 memory::detail::set_hard_cap(wide);
                 grew = live - before;
             }
         },
         [&] { memory::detail::set_hard_cap(wide); }});
    return {std::move(got), grew};
}

// Right rows of an interval join, in the order they are added.
struct RightRows {
    dstd::Vector<I> lo, hi, id;
    dstd::Vector<S> text;
    void add(std::int64_t count, std::int64_t from, std::int64_t to,
             std::size_t pad = 0) {
        for (std::int64_t i = 0; i < count; ++i) {
            lo.push_back(I{from});
            hi.push_back(I{to});
            id.push_back(I{static_cast<std::int64_t>(id.size())});
            text.push_back(S{dstd::String(pad, 'w')});
        }
    }
    DataFrame frame() const {
        return test_types::frame({"lo", "hi", "id", "text"}, i64s(lo), i64s(hi),
                                 i64s(id), strs(text));
    }
    // The hash of the ids the points pair with, and how many up to each.
    dstd::Pair<std::uint64_t, dstd::Vector<std::int64_t>> pairs(
        dstd::Span<const std::int64_t> points) const {
        std::uint64_t order = 0;
        std::int64_t rows = 0;
        dstd::Vector<std::int64_t> upto;
        for (const std::int64_t p : points) {
            for (std::size_t i = 0; i < id.size(); ++i)
                if (*lo[i] <= p && p <= *hi[i]) {
                    order = mix(order, *id[i]);
                    ++rows;
                }
            upto.push_back(rows);
        }
        return {order, std::move(upto)};
    }
};

}  // namespace

TEST_CASE("asof matches the eager op over groups, ties, nulls and any order") {
    const AsofDirection dirs[] = {AsofDirection::Backward,
                                  AsofDirection::Forward,
                                  AsofDirection::Nearest};
    const dstd::Vector<dstd::Vector<dstd::String>> bys = {{}, {"g"}};
    const dstd::Optional<double> tols[] = {dstd::nullopt, 0.0, 3.0, 6.5};
    std::uint32_t seed = 1;
    for (const TimeKind kind : {TimeKind::Int, TimeKind::Float}) {
        for (const bool string_key : {false, true}) {
            const Inputs in = make_inputs(seed++, 300, 200, kind, string_key);
            for (const auto& by : bys)
                for (const AsofDirection dir : dirs)
                    for (const auto& tol : tols) {
                        INFO("kind=" << static_cast<int>(kind) << " string_key="
                                     << string_key << " by=" << by.size()
                                     << " dir=" << static_cast<int>(dir)
                                     << " tol=" << (tol ? *tol : -1.0));
                        const DataFrame eager =
                            dftu_utils_test::ok(dataframe::asof(
                                in.left, in.right, "ts", by, dir, tol));
                        expect_same(run_asof(in, SMALL_BUDGET, by, dir, tol),
                                    eager);
                        expect_same(run_asof(in, 1, by, dir, tol), eager);
                    }
        }
    }
}

TEST_CASE("asof leaves in several morsels cut by the budget") {
    const Inputs in = make_inputs(99, 4000, 3000, TimeKind::Int, false);
    const dstd::Vector<DataFrame> parts = run_asof(
        in, SMALL_BUDGET, {"g"}, AsofDirection::Backward, dstd::nullopt);
    // Collect-then-eager would hand the whole result over in one morsel.
    CHECK(parts.size() > 4);
    const DataFrame eager = dftu_utils_test::ok(dataframe::asof(
        in.left, in.right, "ts", dftu_utils_test::span_of<dstd::String>({"g"}),
        AsofDirection::Backward, dstd::nullopt));
    CHECK(row_keys(parts) == row_keys(eager));
}

TEST_CASE("asof with an empty side") {
    const Inputs in = make_inputs(5, 40, 30, TimeKind::Int, false);
    const DataFrame none_l = in.left.slice(0, 0);
    const DataFrame none_r = in.right.slice(0, 0);
    for (const AsofDirection dir :
         {AsofDirection::Backward, AsofDirection::Nearest}) {
        expect_same(morsels(budgeted(none_l, SMALL_BUDGET)
                                .asof(in.right.lazy(), "ts", {"g"}, dir,
                                      dstd::nullopt)),
                    dftu_utils_test::ok(dataframe::asof(
                        none_l, in.right, "ts",
                        dftu_utils_test::span_of<dstd::String>({"g"}), dir,
                        dstd::nullopt)));
        expect_same(
            morsels(budgeted(in.left, SMALL_BUDGET)
                        .asof(none_r.lazy(), "ts", {"g"}, dir, dstd::nullopt)),
            dftu_utils_test::ok(
                dataframe::asof(in.left, none_r, "ts",
                                dftu_utils_test::span_of<dstd::String>({"g"}),
                                dir, dstd::nullopt)));
        expect_same(
            morsels(budgeted(none_l, SMALL_BUDGET)
                        .asof(none_r.lazy(), "ts", {}, dir, dstd::nullopt)),
            dftu_utils_test::ok(
                dataframe::asof(none_l, none_r, "ts", {}, dir, dstd::nullopt)));
    }
}

TEST_CASE("asof refuses what the eager op refuses") {
    const Inputs in = make_inputs(3, 10, 10, TimeKind::Int, false);
    const LazyFrame left = budgeted(in.left, SMALL_BUDGET);
    dftu_utils_test::expect_error(
        left.asof(in.right.lazy(), "ts", {}, AsofDirection::Backward, -1.0)
            .status(),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        left.asof(in.right.lazy(), "nope", {}, AsofDirection::Backward)
            .status(),
        dftracer::utils::common::ErrorCode::NotFound);
    const Inputs fl = make_inputs(3, 10, 10, TimeKind::Float, false);
    dftu_utils_test::expect_error(
        left.asof(fl.right.lazy(), "ts", {}, AsofDirection::Backward).status(),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    const Inputs text = make_inputs(3, 10, 10, TimeKind::Int, true);
    dftu_utils_test::expect_error(
        budgeted(text.left, SMALL_BUDGET)
            .asof(text.right.lazy(), "g", {}, AsofDirection::Backward)
            .status(),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("interval matches the eager op with overlaps, nulls and outer") {
    std::uint32_t seed = 40;
    for (const bool string_key : {false, true}) {
        std::mt19937 rng(seed++);
        const auto pick = [&](int n) {
            return static_cast<std::int64_t>(rng() % static_cast<unsigned>(n));
        };
        dstd::Vector<I> lg, lp, lv, rg, rlo, rhi, rv;
        dstd::Vector<S> ls, rs;
        const auto key = [&](dstd::Vector<I>& g, dstd::Vector<S>& s) {
            const std::int64_t k = pick(8) == 0 ? -1 : pick(3);
            g.push_back(k < 0 ? I{} : I{k});
            s.push_back(k < 0 ? S{} : S{dstd::fmt<"k{}">(k)});
        };
        for (std::int64_t i = 0; i < 300; ++i) {
            key(lg, ls);
            lp.push_back(pick(15) == 0 ? I{} : I{pick(80)});
            lv.push_back(I{i});
        }
        for (std::int64_t i = 0; i < 120; ++i) {
            key(rg, rs);
            const std::int64_t lo = pick(80);
            rlo.push_back(pick(20) == 0 ? I{} : I{lo});
            rhi.push_back(pick(20) == 0 ? I{} : I{lo + pick(30) - 3});
            rv.push_back(I{i});
        }
        const DataFrame left =
            frame({"g", "point", "v"}, string_key ? strs(ls) : i64s(lg),
                  i64s(lp), i64s(lv));
        const DataFrame right =
            frame({"g", "lo", "hi", "v"}, string_key ? strs(rs) : i64s(rg),
                  i64s(rlo), i64s(rhi), i64s(rv));
        for (const bool outer : {false, true})
            for (const bool keyed : {false, true}) {
                const dstd::Vector<dstd::String> by =
                    keyed ? dstd::Vector<dstd::String>{"g"}
                          : dstd::Vector<dstd::String>{};
                INFO("string_key=" << string_key << " outer=" << outer
                                   << " keyed=" << keyed);
                const DataFrame eager = dftu_utils_test::ok(dataframe::interval(
                    left, right, "point", "lo", "hi", by, outer));
                for (const std::uint64_t budget :
                     {SMALL_BUDGET, std::uint64_t{1}})
                    expect_same(morsels(budgeted(left, budget)
                                            .interval(right.lazy(), "point",
                                                      "lo", "hi", by, outer)),
                                eager);
            }
    }
}

TEST_CASE("interval cuts the pairs of one point into morsels") {
    dstd::Vector<I> point{I{50}, I{500}};
    dstd::Vector<I> lo, hi, id;
    for (std::int64_t i = 0; i < 6000; ++i) {
        lo.push_back(I{i % 40});
        hi.push_back(I{100 + i % 7});
        id.push_back(I{i});
    }
    const DataFrame left = frame({"point"}, i64s(point));
    const DataFrame right =
        frame({"lo", "hi", "id"}, i64s(lo), i64s(hi), i64s(id));
    const DataFrame eager = dftu_utils_test::ok(
        dataframe::interval(left, right, "point", "lo", "hi", {}, true));
    const dstd::Vector<DataFrame> parts =
        morsels(budgeted(left, SMALL_BUDGET)
                    .interval(right.lazy(), "point", "lo", "hi", {}, true));
    CHECK(eager.num_rows() == 6001);
    CHECK(parts.size() > 3);
    CHECK(row_keys(parts) == row_keys(eager));
}

TEST_CASE("long intervals stay active across many right morsels") {
    dstd::Vector<I> point, lo, hi, id;
    for (std::int64_t i = 0; i < 3000; ++i) point.push_back(I{i});
    for (std::int64_t i = 0; i < 2000; ++i) {
        lo.push_back(I{i / 4});
        hi.push_back(I{i % 97 == 0 ? i / 4 + 2500 : i / 4 + 3});
        id.push_back(I{i});
    }
    const DataFrame left = frame({"point"}, i64s(point));
    const DataFrame right =
        frame({"lo", "hi", "id"}, i64s(lo), i64s(hi), i64s(id));
    for (const bool outer : {false, true}) {
        INFO("outer=" << outer);
        const DataFrame eager = dftu_utils_test::ok(
            dataframe::interval(left, right, "point", "lo", "hi", {}, outer));
        for (const std::uint64_t budget : {SMALL_BUDGET, std::uint64_t{1}})
            expect_same(morsels(budgeted(left, budget)
                                    .interval(budgeted(right, budget), "point",
                                              "lo", "hi", {}, outer)),
                        eager);
        // Small morsels with no budget, so the right side moves several morsels
        // between two flushes.
        expect_same(morsels(left.lazy().interval(right.lazy(), "point", "lo",
                                                 "hi", {}, outer),
                            64),
                    eager);
    }
}

TEST_CASE("the active intervals of a join stay within its budget") {
    const bool small = instrumentation::active();
    const std::int64_t n = small ? 6000 : 300'000;
    const std::uint64_t budget = small ? (1 << 18) : (4 << 20);
    const DataFrame right = cover_right(n, 100);
    const DataFrame left = cover_left();
    const SpillWork work;
    const Streamed got = dftu_utils_test::ok(stream_all_away(
        budgeted(left, budget)
            .interval(right.lazy(), "point", "lo", "hi", {}, false),
        small ? 256 : 4096));
    CHECK(got.rows == 3 * n);
    CHECK(got.order == cover_order(right));
    CHECK(got.widest <= budget / 2);
    work.expect(false);
    if (small) return;
    // Every active row in memory would be about 36 MB.
    INFO("held=" << got.held << " budget=" << budget);
    CHECK(got.held < 2 * budget);
}

TEST_CASE("intervals read back from disk match the eager op") {
    const std::int64_t points = instrumentation::active() ? 150 : 400;
    const std::int64_t rows = instrumentation::active() ? 600 : 2000;
    for (const TimeKind kind : {TimeKind::Int, TimeKind::Float}) {
        std::mt19937 rng(kind == TimeKind::Int ? 71 : 72);
        const auto pick = [&](std::int64_t n) {
            return static_cast<std::int64_t>(rng() % static_cast<unsigned>(n));
        };
        dstd::Vector<I> lg, lp, lv, rg, rlo, rhi, rv;
        dstd::Vector<S> text;
        for (std::int64_t i = 0; i < points; ++i) {
            lg.push_back(pick(9) == 0 ? I{} : I{pick(2)});
            lp.push_back(pick(25) == 0 ? I{} : I{pick(points)});
            lv.push_back(I{i});
        }
        for (std::int64_t i = 0; i < rows; ++i) {
            const std::int64_t lo = pick(points) / 8;
            rg.push_back(pick(9) == 0 ? I{} : I{pick(2)});
            rlo.push_back(pick(30) == 0 ? I{} : I{lo});
            // Many end early, so the rows on disk die and are compacted.
            rhi.push_back(pick(30) == 0  ? I{}
                          : pick(5) == 0 ? I{lo + pick(points)}
                                         : I{lo + pick(points / 6 + 1) - 2});
            rv.push_back(I{i});
            text.push_back(
                pick(10) == 0
                    ? S{}
                    : S{dstd::String(static_cast<std::size_t>(pick(90)),
                                     static_cast<char>('a' + i % 26))});
        }
        const bool flt = kind == TimeKind::Float;
        const DataFrame left = frame({"g", "point", "v"}, i64s(lg),
                                     flt ? f64s(lp) : i64s(lp), i64s(lv));
        const DataFrame right =
            frame({"g", "lo", "hi", "v", "text"}, i64s(rg),
                  flt ? f64s(rlo) : i64s(rlo), flt ? f64s(rhi) : i64s(rhi),
                  i64s(rv), strs(text));
        for (const bool outer : {false, true})
            for (const bool keyed : {false, true})
                for (const std::uint64_t budget :
                     {std::uint64_t{1}, std::uint64_t{1} << 16}) {
                    dstd::Vector<dstd::String> by;
                    if (keyed) by.push_back("g");
                    INFO("float=" << flt << " outer=" << outer << " keyed="
                                  << keyed << " budget=" << budget);
                    const DataFrame eager =
                        dftu_utils_test::ok(dataframe::interval(
                            left, right, "point", "lo", "hi", by, outer));
                    const SpillWork work;
                    expect_same(morsels(budgeted(left, budget)
                                            .interval(right.lazy(), "point",
                                                      "lo", "hi", by, outer),
                                        64),
                                eager);
                    work.expect(true);
                }
    }
}

namespace {

// Runs `plan` again and cuts its sort runs past one page after the first rows:
// the run fails only when it wrote them and still reads them.
void check_reads_sort_runs(const LazyFrame& plan) {
    constexpr std::uint64_t PAGE_BYTES = 4096;
    const SpillDirGuard spill("runs");
    int cut_count = 0;
    const auto got = stream_all_away(
        plan, 64, -1, {.each = [&](const Streamed&) {
            if (cut_count > 0) return;
            for (const auto& e : dftu_utils_test::walk_dir(spill.dir))
                if (e.kind == dstd::fs::FileKind::File && e.size > PAGE_BYTES)
                    cut_count +=
                        dstd::fs::resize_file(e.path, e.size - 1).has_value();
        }});
    CHECK(cut_count > 0);
    dftu_utils_test::expect_error(got, dftracer::utils::common::ErrorCode::Io);
}

}  // namespace

TEST_CASE("asof and interval joins read text of each layout as plain rows") {
    std::mt19937 rng(91);
    const auto pick = [&](std::int64_t n) {
        return static_cast<std::int64_t>(rng() % static_cast<unsigned>(n));
    };
    const auto word = [&](std::int64_t value_count) {
        const std::int64_t v = pick(value_count);
        return v == 0   ? S{}
               : v == 1 ? S{""}
               : v % 2  ? S{dstd::fmt<"g{}">(v)}
                        : S{dstd::fmt<"a text past 12 bytes {}">(v)};
    };
    dstd::Vector<S> lg, ltext, rg, rtext;
    dstd::Vector<I> lp, rlo, rhi, id;
    for (std::int64_t i = 0; i < 600; ++i) {
        lg.push_back(word(5));
        ltext.push_back(word(60));
        lp.push_back(pick(25) == 0 ? I{} : I{pick(400)});
    }
    for (std::int64_t i = 0; i < 600; ++i) {
        const std::int64_t lo = pick(400);
        rg.push_back(word(5));
        rtext.push_back(word(200));
        rlo.push_back(pick(30) == 0 ? I{} : I{lo});
        rhi.push_back(I{lo + pick(80)});
        id.push_back(I{i});
    }
    const DataFrame left =
        frame({"g", "at", "ltext"}, strs(lg), i64s(lp), strs(ltext));
    const DataFrame right = frame({"g", "at", "hi", "id", "text"}, strs(rg),
                                  i64s(rlo), i64s(rhi), i64s(id), strs(rtext));
    dstd::Vector<S> few_g;
    dstd::Vector<I> few_at;
    for (std::int64_t i = 0; i < 200; ++i) {
        few_g.push_back(S{"g3"});
        few_at.push_back(I{2 * i});
    }
    const DataFrame few_left =
        frame({"g", "at", "ltext"}, strs(few_g), i64s(few_at), strs(few_g));
    const DataFrame few_right =
        frame({"g", "at", "hi", "id", "text"}, strs(few_g), i64s(few_at),
              i64s(few_at), i64s(few_at), strs(few_g));
    const auto check = [](dstd::Span<const DataFrame> parts,
                          const DataFrame& want) {
        for (std::size_t c = 0; c < want.columns.size(); ++c) {
            dstd::Vector<dstd::String> got;
            for (const DataFrame& p : parts) {
                REQUIRE(p.names == want.names);
                for (dstd::String& cell : cell_texts(p.columns[c]))
                    got.push_back(std::move(cell));
            }
            CAPTURE(want.names[c]);
            CHECK(got == cell_texts(want.columns[c]));
        }
    };
    const dstd::StringView columns[] = {"g", "ltext", "text"};
    const dstd::Vector<dstd::String> by{"g"};
    const auto joins = [&](const LazyFrame& l, const LazyFrame& r) {
        return dstd::Pair<LazyFrame, LazyFrame>{
            l.asof(r, "at", by, AsofDirection::Nearest, dstd::nullopt),
            l.interval(r, "at", "at", "hi", by, true)};
    };
    const DataFrame nearest = dftu_utils_test::ok(dataframe::asof(
        left, right, "at", by, AsofDirection::Nearest, dstd::nullopt));
    const DataFrame within = dftu_utils_test::ok(
        dataframe::interval(left, right, "at", "at", "hi", by, true));
    for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS) {
        INFO("layout ", dstd::String(layout.name));
        const DataFrame l =
            test_types::make_frame_with_texts(left, columns, layout.make);
        const DataFrame r =
            test_types::make_frame_with_texts(right, columns, layout.make);
        const DataFrame short_left =
            test_types::make_frame_with_texts(few_left, columns, layout.make);
        const DataFrame short_right =
            test_types::make_frame_with_texts(few_right, columns, layout.make);
        for (const std::uint64_t budget : {std::uint64_t{1}, SMALL_BUDGET})
            for (const bool is_capped : {false, true}) {
                CAPTURE(budget);
                CAPTURE(is_capped);
                dstd::Optional<CapGuard> cap;
                if (is_capped)
                    cap.emplace(
                        cap_for(heap_base() + (std::size_t{512} << 20)));
                const auto [asof, interval] =
                    joins(budgeted(l, budget), budgeted(r, budget));
                check(morsels(asof, 64), nearest);
                const SpillWork work;
                check(morsels(interval, 64), within);
                if (budget != 1) continue;
                work.expect(false);
                // The run files of the short side are smaller than a page.
                const auto long_left =
                    joins(budgeted(l, budget), budgeted(short_right, budget));
                const auto long_right =
                    joins(budgeted(short_left, budget), budgeted(r, budget));
                check_reads_sort_runs(long_left.first);
                check_reads_sort_runs(long_left.second);
                check_reads_sort_runs(long_right.first);
                check_reads_sort_runs(long_right.second);
            }
    }
}

TEST_CASE("an interval join that fits its budget writes no active rows") {
    const DataFrame right = cover_right(2000, 20);
    const SpillWork work;
    const Streamed got = dftu_utils_test::ok(stream_all_away(
        budgeted(cover_left(), 64 << 20)
            .interval(right.lazy(), "point", "lo", "hi", {}, false),
        256));
    CHECK(got.rows == 6000);
    CHECK(got.order == cover_order(right));
    work.expect_none();
}

TEST_CASE("one wide cell that repeats is cut by its own bytes") {
    // The mean row is small, so a cut by the mean takes hundreds of rows of
    // the wide cell at once.
    constexpr std::size_t WIDE = 64 << 10;
    constexpr std::int64_t MATCHES = 1500;
    constexpr std::uint64_t BUDGET = 4 << 20;
    dstd::Vector<I> point, lo, hi, id;
    dstd::Vector<S> text;
    for (std::int64_t i = 0; i < 2000; ++i) {
        point.push_back(I{i});
        text.push_back(S{i == 5 ? dstd::String(WIDE, 'w') : dstd::String("t")});
    }
    for (std::int64_t i = 0; i < MATCHES; ++i) {
        lo.push_back(I{5});
        hi.push_back(I{5});
        id.push_back(I{i});
    }
    const DataFrame left = frame({"point", "text"}, i64s(point), strs(text));
    const DataFrame right =
        frame({"lo", "hi", "id"}, i64s(lo), i64s(hi), i64s(id));
    const Streamed got = dftu_utils_test::ok(stream_all_away(
        budgeted(left, BUDGET)
            .interval(right.lazy(), "point", "lo", "hi", {}, false),
        4096));
    CHECK(got.rows == MATCHES);
    CHECK(got.widest <= BUDGET / 4 + 2 * WIDE);

    // The same for asof, where many left rows take one wide right row.
    dstd::Vector<I> ts;
    for (std::int64_t i = 0; i < MATCHES; ++i) ts.push_back(I{5});
    dstd::Vector<I> rts = point;
    const DataFrame aleft = frame({"ts"}, i64s(ts));
    const DataFrame aright = frame({"ts", "text"}, i64s(rts), strs(text));
    const Streamed near = dftu_utils_test::ok(stream_all_away(
        budgeted(aleft, BUDGET)
            .asof(aright.lazy(), "ts", {}, AsofDirection::Backward),
        4096));
    CHECK(near.rows == MATCHES);
    CHECK(near.widest <= BUDGET / 4 + 2 * WIDE);
}

TEST_CASE("an interval join under a hard cap spills or refuses") {
    const bool small = instrumentation::active();
    // Few wide rows or many short ones: the same bytes, which need far more
    // room than the idle pages of other threads can give a small set.
    const std::int64_t n = small ? 3000 : 120'000;
    const DataFrame right = cover_right(n, small ? 5000 : 100);
    const DataFrame left = cover_left();
    const std::uint64_t order = cover_order(right);
    const LazyFrame plan =
        budgeted(left, 2 << 20)
            .interval(right.lazy(), "point", "lo", "hi", {}, false);
    const SpareGuard spare;
    // What a join needs with a set that is on disk, where the whole set in
    // memory needs more than any room here.
    constexpr std::size_t ROOMY = std::size_t{8} << 20;
    int passed = 0;
    int refused = 0;
    const SpillWork work;
    for (std::size_t room = std::size_t{64} << 10; room <= ROOMY; room *= 2) {
        settle_heap();
        const CapGuard guard(cap_for(heap_base() + room));
        const auto got = stream_all_away(plan, small ? 64 : 2048);
        INFO("room=" << room);
        if (got) {
            CHECK(got->rows == 3 * n);
            CHECK(got->order == order);
            ++passed;
        } else {
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            CHECK(room < ROOMY);
            ++refused;
        }
    }
    CHECK(passed > 0);
    CHECK(refused > 0);
    work.expect(false);
}

TEST_CASE("an interval join dropped half way leaves no spill file") {
    const SpillDirGuard spill("drop");
    const DataFrame right = cover_right(6000, 100);
    const SpillWork work;
    const Streamed got = dftu_utils_test::ok(stream_all_away(
        budgeted(cover_left(), 1 << 18)
            .interval(right.lazy(), "point", "lo", "hi", {}, false),
        256, 7000));
    CHECK(got.rows >= 7000);
    CHECK(got.rows < 18000);
    work.expect(false);
    CHECK(spill.empty());
}

TEST_CASE("a join leaves no spill file while the caller keeps its stream") {
    const DataFrame right = cover_right(6000, 100);
    const LazyFrame plan =
        budgeted(cover_left(), 1 << 18)
            .interval(right.lazy(), "point", "lo", "hi", {}, false);
    bool empty = false;
    SUBCASE("at the end") {
        const SpillDirGuard spill("end");
        const SpillWork work;
        bool used = false;
        const Streamed got = dftu_utils_test::ok(stream_all_away(
            plan, 256, -1,
            {[&](const Streamed&) { used = used || !spill.empty(); },
             [&] { empty = spill.empty(); }}));
        CHECK(got.rows == 18000);
        CHECK(got.order == cover_order(right));
        CHECK(used);
        work.expect(false);
    }
    SUBCASE("after a failed read") {
        const SpillDirGuard spill("read");
        const SpillWork work;
        bool cut = false;
        const auto got = stream_all_away(
            plan, 256, -1,
            {[&](const Streamed& so_far) {
                 if (cut || so_far.rows < 7000) return;
                 cut = true;
                 for (const auto& e : dftu_utils_test::walk_dir(spill.dir))
                     if (e.kind == dstd::fs::FileKind::File && e.size > 0)
                         CHECK(dstd::fs::resize_file(e.path, e.size - 1)
                                   .has_value());
             },
             [&] { empty = spill.empty(); }});
        CHECK(cut);
        dftu_utils_test::expect_error(got,
                                      dftracer::utils::common::ErrorCode::Io);
        work.expect(false);
    }
    CHECK(empty);
}

TEST_CASE("a finished asof join lets its last candidate go") {
    constexpr std::size_t WIDE = std::size_t{4} << 20;
    dstd::Vector<S> text;
    for (const char c : {'a', 'b', 'c'})
        text.push_back(S{dstd::String(WIDE, c)});
    const DataFrame right =
        frame({"ts", "text"}, i64s({I{98}, I{97}, I{96}}), strs(text));
    const DataFrame left = frame({"ts"}, i64s({I{99}}));
    memory::Pool& root = memory::detail::Manager::get().root();
    std::size_t before = 0;
    std::size_t after = 0;
    const auto run = [&] {
        before = root.live();
        const Streamed got = dftu_utils_test::ok(
            stream_all_away(budgeted(left, 1 << 20)
                                .asof(right.lazy(), "ts", {},
                                      AsofDirection::Backward, dstd::nullopt),
                            256, -1, {.ended = [&] { after = root.live(); }}));
        CHECK(got.rows == 1);
        CHECK(got.widest >= WIDE);
    };
    run();
    CHECK(after < before + WIDE / 2);
}

TEST_CASE("rows with no match count the nulls they make") {
    // A null row of the fixed-size list makes 4096 null children.
    const bool small = instrumentation::active();
    constexpr std::size_t WIDTH = 4096;
    constexpr std::uint64_t BUDGET = 4 << 20;
    const std::int64_t n = small ? 300 : 4096;
    dstd::Vector<I> time;
    for (std::int64_t i = 0; i < n; ++i) time.push_back(I{i});
    const DataFrame left = frame({"ts", "id"}, i64s(time), i64s(time));
    const dstd::Vector<dstd::Vector<std::int64_t>> cells(
        2, dstd::Vector<std::int64_t>(WIDTH, 7));
    std::uint64_t order = 0;
    for (std::int64_t i = 0; i < n; ++i) order = mix(order, i);
    // One row of the right side matches the last left row.
    const DataFrame ranges =
        frame({"lo", "hi", "list"}, i64s({I{n - 1}, I{2 * n}}),
              i64s({I{n - 1}, I{2 * n}}),
              test_types::make_fixed_size_list_i64(cells));
    const DataFrame times = frame({"ts", "list"}, i64s({I{n - 1}, I{2 * n}}),
                                  test_types::make_fixed_size_list_i64(cells));
    const auto check = [&](const LazyFrame& plan) {
        const Streamed got = dftu_utils_test::ok(stream_all_away(plan, 4096));
        CHECK(got.rows == n);
        CHECK(got.order == order);
        CHECK(got.nulls == n - 1);
        INFO("held=" << got.held << " widest=" << got.widest);
        CHECK(got.widest <= BUDGET / 2);
        CHECK(got.held < 2 * BUDGET);
    };
    check(budgeted(left, BUDGET)
              .interval(ranges.lazy(), "ts", "lo", "hi", {}, true));
    check(budgeted(left, BUDGET)
              .asof(times.lazy(), "ts", {}, AsofDirection::Backward));
}

TEST_CASE("a wide list row that no output takes does not cut the output") {
    // Counted once for each output row, the wide row asks for gigabytes, and
    // the output leaves a few rows at a time. It is small enough to share a
    // morsel with the short rows.
    constexpr std::int32_t WIDE = 1 << 16;
    constexpr std::int32_t ROWS = 4000;
    dstd::Vector<I> time;
    dstd::Vector<std::int32_t> offsets{0};
    std::uint64_t order = 0;
    for (std::int32_t i = 0; i < ROWS; ++i) {
        time.push_back(I{i});
        offsets.push_back(i + 1);
        order = mix(order, i);
    }
    const DataFrame left = frame({"ts", "id"}, i64s(time), i64s(time));
    time.push_back(I{10 * ROWS});
    offsets.push_back(ROWS + WIDE);
    const dstd::Vector<std::int64_t> values(
        static_cast<std::size_t>(ROWS + WIDE), 7);
    const Series lists =
        Series::list(offsets, Series::flat_i64(values.data(), ROWS + WIDE));
    const DataFrame ranges =
        frame({"lo", "hi", "list"}, i64s(time), i64s(time), lists.share());
    const DataFrame times = frame({"ts", "list"}, i64s(time), lists.share());
    const SpareGuard spare;
    const CapGuard cap(heap_base() + (std::size_t{128} << 20));
    const auto check = [&](const LazyFrame& plan) {
        int parts = 0;
        const auto got = stream_all_away(
            plan, 4096, -1, {.each = [&](const Streamed&) { ++parts; }});
        REQUIRE(got);
        CHECK(got->rows == ROWS);
        CHECK(got->order == order);
        CHECK(got->nulls == 0);
        CHECK(parts <= 4);
    };
    SUBCASE("interval") {
        check(budgeted(left, 64 << 20)
                  .interval(ranges.lazy(), "ts", "lo", "hi", {}, true));
    }
    SUBCASE("asof") {
        check(budgeted(left, 64 << 20)
                  .asof(times.lazy(), "ts", {}, AsofDirection::Backward));
    }
}

TEST_CASE("one right morsel with many matches stays within the budget") {
    const bool small = instrumentation::active();
    const std::int64_t n = small ? (1 << 15) : (1 << 20);
    const std::uint64_t budget = small ? (1 << 17) : (4 << 20);
    dstd::Vector<bool> no(static_cast<std::size_t>(n), false);
    dstd::Vector<bool> yes(static_cast<std::size_t>(n), true);
    dstd::Vector<bool> id(static_cast<std::size_t>(n));
    std::uint64_t order = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        id[static_cast<std::size_t>(i)] = i % 7 == 3;
        order = mix(order, i % 7 == 3 ? 1 : 0);
    }
    const auto bools = [](dstd::Vector<bool> v) {
        const auto bits = bits_of(v);
        return Series::flat(TypeId::Bool, bits.data(),
                            static_cast<std::int64_t>(v.size()));
    };
    const DataFrame left = frame({"point"}, bools({true}));
    const DataFrame right = frame({"lo", "hi", "id"}, bools(std::move(no)),
                                  bools(std::move(yes)), bools(std::move(id)));
    // The bits are few bytes, so the sorted side comes as one morsel.
    const SpillWork work;
    const Streamed got = dftu_utils_test::ok(stream_all_away(
        budgeted(left, budget)
            .interval(right.lazy(), "point", "lo", "hi", {}, false),
        1 << 20));
    CHECK(got.rows == n);
    CHECK(got.order == order);
    work.expect(false);
    INFO("held=" << got.held << " budget=" << budget);
    if (!small) CHECK(got.held < 2 * budget);
}

TEST_CASE("a full output leaves before the next page is read") {
    // A row of this width ends the page it is on. At the second point the
    // first page has one live row, its last, and the wide page after it none.
    constexpr std::size_t LIVE = std::size_t{2} << 20;
    constexpr std::size_t DEAD = std::size_t{8} << 20;
    const DataFrame right =
        frame({"lo", "hi", "id", "text"}, i64s({I{1}, I{2}, I{3}, I{4}, I{5}}),
              i64s({I{150}, I{150}, I{900}, I{150}, I{900}}),
              i64s({I{0}, I{1}, I{2}, I{3}, I{4}}),
              strs({S{dstd::String("s")}, S{dstd::String("s")},
                    S{dstd::String(LIVE, 'a')}, S{dstd::String(DEAD, 'b')},
                    S{dstd::String("s")}}));
    const DataFrame left = frame({"point"}, i64s({I{100}, I{200}}));
    const LazyFrame plan =
        budgeted(left, 1 << 20)
            .interval(right.lazy(), "point", "lo", "hi", {}, false);
    std::uint64_t order = 0;
    for (const std::int64_t id : {0, 1, 2, 3, 4, 2, 4}) order = mix(order, id);
    const SpareGuard spare;
    const CapGuard guard(heap_base() + (std::size_t{256} << 20));
    const SpillWork work;
    dstd::Vector<memory::Reservation> taken;
    // After the first point only this much is left: enough to read the wide
    // page, but not beside the page before it.
    const auto got = stream_all_away(plan, 1, -1,
                                     {[&](const Streamed& so_far) {
                                          if (so_far.rows == 5)
                                              taken =
                                                  leave_room(DEAD + LIVE / 2);
                                      },
                                      [&] { taken.clear(); }});
    taken.clear();
    REQUIRE_MESSAGE(got.has_value(), got.error().message());
    CHECK(got->rows == 7);
    CHECK(got->order == order);
    work.expect(false);
}

TEST_CASE("many right morsels of one row spill and stay within the budget") {
    const bool small = instrumentation::active();
    const std::int64_t n = small ? 3000 : 20'000;
    const std::uint64_t budget = small ? (1 << 18) : (4 << 20);
    dstd::Vector<I> lo, hi, id;
    std::uint64_t order = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        lo.push_back(I{0});
        hi.push_back(I{10});
        id.push_back(I{i});
    }
    for (int point = 0; point < 2; ++point)
        for (std::int64_t i = 0; i < n; ++i) order = mix(order, i);
    const DataFrame right =
        frame({"lo", "hi", "id"}, i64s(lo), i64s(hi), i64s(id));
    const DataFrame left = frame({"point"}, i64s({I{5}, I{6}}));
    const auto stream = [&](std::uint64_t of) {
        return stream_all_away(
            budgeted(left, of).interval(right.lazy(), "point", "lo", "hi", {},
                                        false),
            1);
    };
    const auto check = [&] {
        const SpillWork work;
        const Streamed got = dftu_utils_test::ok(stream(budget));
        CHECK(got.rows == 2 * n);
        CHECK(got.order == order);
        work.expect(false);
        INFO("held=" << got.held << " budget=" << budget);
        if (!small) CHECK(got.held < 2 * budget);
    };
    SUBCASE("without a hard cap") { check(); }
    SUBCASE("under a hard cap with ample room") {
        const CapGuard guard(heap_base() + (std::size_t{256} << 20));
        check();
    }
    SUBCASE("when the hard cap asks before the budget does") {
        // The morsels go to disk as they are, so a page has a row of each of
        // thousands of them.
        const SpareGuard spare;
        const std::size_t room = std::size_t{small ? 4u : 24u} << 20;
        const CapGuard guard(cap_for(heap_base() + room));
        const SpillWork work;
        const Streamed got =
            dftu_utils_test::ok(stream(std::uint64_t{256} << 20));
        CHECK(got.rows == 2 * n);
        CHECK(got.order == order);
        work.expect(false);
    }
}

TEST_CASE("a burst of intervals leaves no room that later ones pay for") {
    // The entries of the burst take three quarters of its share, and then the
    // burst ends. The open ranges after it need a third of the share, so none
    // go to disk once that room is given back.
    constexpr std::int64_t ROWS = 1024;
    // Whole morsels, past a power of two so that the entries double.
    constexpr std::int64_t BURST = 9 * ROWS;
    constexpr std::int64_t LATER = 40'000;
    constexpr std::int64_t PER_LO = 20;
    constexpr std::int64_t OPEN = 75;
    constexpr std::uint64_t BUDGET = 4 << 20;
    const dstd::String pad(195, 'x');
    dstd::Vector<I> lo, hi, point;
    dstd::Vector<S> text;
    for (std::int64_t i = 0; i < BURST + LATER; ++i) {
        const bool burst = i < BURST;
        const std::int64_t start = burst ? 0 : 10 + (i - BURST) / PER_LO;
        lo.push_back(I{start});
        hi.push_back(I{burst ? 5 : start + OPEN});
        text.push_back(S{burst ? dstd::String() : dstd::fmt<"{}{}">(i, pad)});
    }
    point.push_back(I{5});
    for (std::int64_t p = 10; p < 10 + LATER / PER_LO; p += 50)
        point.push_back(I{p});
    const DataFrame left = frame({"point"}, i64s(point));
    const DataFrame right =
        frame({"lo", "hi", "text"}, i64s(lo), i64s(hi), strs(text));
    const DataFrame eager = dftu_utils_test::ok(
        dataframe::interval(left, right, "point", "lo", "hi", {}, false));
    const SpillWork work;
    expect_same(
        morsels(budgeted(left, BUDGET)
                    .interval(right.lazy(), "point", "lo", "hi", {}, false),
                ROWS),
        eager);
    work.expect_none();
}

TEST_CASE("a copy of an active list counts the index of a chunked child") {
    // The second morsel has one long bool list, whose index takes 64 times its
    // bits, beside rows that ended.
    constexpr std::int64_t ROWS = 4;
    const std::int32_t LONG_ROW = std::int32_t{1}
                                  << (instrumentation::active() ? 18 : 23);
    const std::size_t INDEX =
        static_cast<std::size_t>(LONG_ROW) * sizeof(std::int64_t);
    const std::int64_t HALF = LONG_ROW / 2;
    constexpr std::int64_t ALL = 3 * ROWS + 1;
    const auto bools = [](std::int64_t n) {
        const dstd::Vector<std::uint8_t> bits(
            static_cast<std::size_t>((n + 7) / 8), 0x55);
        return adopt_series(
            Series::flat(TypeId::Bool, bits.data(), n).release());
    };
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    chunks.push_back(bools(ROWS + HALF));
    chunks.push_back(bools(HALF));
    dstd::Vector<I> lo, hi, id;
    dstd::Vector<std::int32_t> offsets{0};
    for (std::int64_t i = 0; i < ALL; ++i) {
        lo.push_back(I{i < 2 * ROWS ? i : 90});
        hi.push_back(I{i == ROWS + 1 || i == ROWS + 3 ? 20 : 99});
        id.push_back(I{i});
        const std::int32_t count = i < ROWS ? 1 : i == ROWS + 2 ? LONG_ROW : 0;
        offsets.push_back(offsets.back() + count);
    }
    std::uint64_t order = 0;
    for (const std::int64_t i : {0, 1, 2, 3, 0, 1, 2, 3, 4, 6})
        order = mix(order, i);
    const Series lists =
        Series::list(offsets, Series{make_chunked(std::move(chunks))});
    REQUIRE(lists.handle()->child()->encoding == Encoding::Chunked);
    // The stored bytes leave the index out, so an estimate adds it.
    CHECK(spill::part_flat_bytes(lists, 1, ALL) < INDEX);
    CHECK(spill::child_index_bytes(lists) >= INDEX);
    const DataFrame right = frame({"lo", "hi", "id", "list"}, i64s(lo),
                                  i64s(hi), i64s(id), lists.share());
    const LazyFrame plan =
        budgeted(frame({"point"}, i64s({I{3}, I{40}})), std::uint64_t{1} << 30)
            .interval(right.lazy(), "point", "lo", "hi", {}, false);
    for (const std::size_t room : {INDEX / 2, INDEX, 2 * INDEX, 4 * INDEX}) {
        CAPTURE(room);
        const Squeezed run = squeeze(plan, ROWS, ROWS, 2 * ROWS, room);
        REQUIRE_MESSAGE(run.got.has_value(), run.got.error().message());
        CHECK(run.got->rows == 2 * ROWS + 2);
        CHECK(run.got->order == order);
    }
}

TEST_CASE("a copy of active structs with a null counts every copy") {
    // The pieces of the two morsels, their join and the take that makes the
    // null row are held at once.
    constexpr std::int64_t ROWS = 8;
    constexpr std::int32_t WIDE = 256 << 10;
    constexpr std::int64_t REACHED = 3 * ROWS;
    constexpr std::int64_t ALL = REACHED + 2 * ROWS;
    constexpr std::int64_t NULL_ROW = ROWS + 3;
    constexpr std::int64_t COPIED = 2 * (ROWS - 1);
    dstd::Vector<dstd::String> blobs;
    dstd::Vector<bool> valid;
    dstd::Vector<I> lo, hi, id;
    std::uint64_t order = 0;
    for (std::int64_t i = 0; i < ALL; ++i) {
        // A row inside the morsel, as the take of a run of rows copies nothing.
        const bool ended = i > ROWS && i % ROWS == 5;
        blobs.emplace_back(static_cast<std::size_t>(WIDE),
                           static_cast<char>('A' + i));
        valid.push_back(i != NULL_ROW);
        lo.push_back(I{i < REACHED ? i : 90});
        hi.push_back(I{ended ? 30 : 99});
        id.push_back(I{i});
        if (i < ROWS) order = mix(order, i);
    }
    for (std::int64_t i = 0; i < REACHED; ++i)
        if (*hi[static_cast<std::size_t>(i)] == 99) order = mix(order, i);
    dstd::Vector<Series> fields;
    fields.push_back(test_types::make_fixed_size_binary(blobs, WIDE));
    Series structs = Series::structs({"blob"}, std::move(fields));
    const auto bits = bits_of(valid);
    structs.handle()->validity = new_buffer(bits.size());
    std::memcpy(writable(structs.handle()->validity), bits.data(), bits.size());
    structs.handle()->null_count = 1;
    const DataFrame right = frame({"lo", "hi", "id", "s"}, i64s(lo), i64s(hi),
                                  i64s(id), structs.share());
    const LazyFrame plan =
        budgeted(frame({"point"}, i64s({I{ROWS - 1}, I{40}})),
                 std::uint64_t{1} << 30)
            .interval(right.lazy(), "point", "lo", "hi", {}, false);
    bool wrote = false;
    bool copied = false;
    for (std::size_t room = 4; room <= 24; ++room) {
        CAPTURE(room);
        const Squeezed run = squeeze(plan, ROWS, ROWS, 2 * ROWS, room << 20);
        if (!run.got) {
            CHECK(run.got.error().is(dstd::Condition::OutOfMemory));
            continue;
        }
        CHECK(run.got->rows == ROWS + REACHED - 2);
        CHECK(run.got->order == order);
        wrote = wrote || run.grew < 0;
        copied = copied || run.grew >= COPIED * WIDE;
    }
    CHECK(wrote);
    CHECK(copied);
}

TEST_CASE("the room of ended entries is given back under a full hard cap") {
    // More than half of the entries end at the second point, and the wide rows
    // that start there take the set past its share. The rows after them keep
    // the sorted side alive, which would give room back.
    constexpr std::int64_t ROWS = 4096;
    const bool small = instrumentation::active();
    const std::int64_t BURST = std::int64_t{1} << (small ? 16 : 18);
    const std::int64_t STAY = BURST * 9 / 20;
    constexpr std::int64_t FEW = 128;
    const std::size_t WIDE = (small ? 16 : 64) << 10;
    const std::uint64_t BUDGET = std::uint64_t{small ? 24u : 96u} << 20;
    RightRows right;
    right.add(BURST - STAY, 0, 0);
    right.add(STAY, 0, 99);
    right.add(ROWS - FEW, 1, 1);
    right.add(FEW, 1, 99, WIDE);
    right.add(ROWS + 1, 50, 99);
    const dstd::Vector<std::int64_t> points{0, 5};
    const auto [order, upto] = right.pairs(points);
    const DataFrame rows = right.frame();
    const LazyFrame plan =
        budgeted(frame({"point"}, i64s({I{0}, I{5}})), BUDGET)
            .interval(rows.lazy(), "point", "lo", "hi", {}, false);
    // Less than the entries that stay take, or enough for all of it.
    std::size_t room = 0;
    bool spills = false;
    SUBCASE("with no room") {
        room = std::size_t{1} << 19;
        spills = true;
    }
    SUBCASE("with ample room") { room = std::size_t{256} << 20; }
    const SpillWork work;
    const Squeezed run = squeeze(plan, ROWS, upto[0], upto[0] + 1, room);
    REQUIRE_MESSAGE(run.got.has_value(), run.got.error().message());
    CHECK(run.got->rows == upto.back());
    CHECK(run.got->order == order);
    if (spills)
        work.expect(false);
    else
        work.expect_none();
}

TEST_CASE("the point after a shrink needs no room for its entries") {
    // The entries that ended keep the set past its share until the last pair
    // of the second point leaves. The third point then sorts those that stay.
    constexpr std::int64_t ROWS = 4096;
    const bool small = instrumentation::active();
    const std::int64_t BURST = std::int64_t{1} << (small ? 17 : 21);
    constexpr std::int64_t FEW = 128;
    // Whole morsels of pairs, so that no row of the third point joins them.
    const std::int64_t STAY = (small ? 1 : 19) * ROWS - FEW;
    const std::size_t WIDE = (small ? 40 : 638) << 10;
    const std::uint64_t BUDGET = std::uint64_t{small ? 44u : 704u} << 20;
    constexpr std::size_t TIGHT = std::size_t{1} << 18;
    RightRows right;
    right.add(BURST - STAY, 0, 0);
    right.add(STAY, 0, 99);
    right.add(ROWS - FEW, 1, 1);
    right.add(FEW, 1, 99, WIDE);
    const dstd::Vector<std::int64_t> points{0, 5, 6};
    const auto [order, upto] = right.pairs(points);
    const DataFrame rows = right.frame();
    right = RightRows();
    const SpillWork work;
    const Squeezed run =
        squeeze(budgeted(frame({"point"}, i64s({I{0}, I{5}, I{6}})), BUDGET)
                    .interval(rows.lazy(), "point", "lo", "hi", {}, false),
                ROWS, upto[1], upto[1] + 1, TIGHT);
    REQUIRE_MESSAGE(run.got.has_value(), run.got.error().message());
    CHECK(run.got->rows == upto.back());
    CHECK(run.got->order == order);
    work.expect_none();
}

TEST_CASE("intervals that ended before the point are not held") {
    const bool small = instrumentation::active();
    const std::int64_t n = small ? 6000 : 100'000;
    dstd::Vector<I> lo, hi, id;
    dstd::Vector<S> text;
    for (std::int64_t i = 0; i < n; ++i) {
        lo.push_back(I{i % 50});
        // One in a thousand ends at the first point, after it, or has no end.
        hi.push_back(i % 1000 == 7    ? I{100}
                     : i % 1000 == 8  ? I{101}
                     : i % 1000 == 9  ? I{}
                     : i % 1000 == 10 ? I{99}
                                      : I{i % 90});
        id.push_back(I{i});
        text.push_back(S{dstd::String(100, 'x')});
    }
    const DataFrame right = frame({"lo", "hi", "id", "text"}, i64s(lo),
                                  i64s(hi), i64s(id), strs(text));
    const DataFrame left =
        frame({"point"}, i64s({I{100}, I{100}, I{101}, I{102}}));
    const DataFrame eager = dftu_utils_test::ok(
        dataframe::interval(left, right, "point", "lo", "hi", {}, true));
    CHECK(eager.num_rows() == 5 * (n / 1000) + 1);
    const SpillWork work;
    expect_same(
        morsels(budgeted(left, small ? (1 << 18) : (4 << 20))
                    .interval(right.lazy(), "point", "lo", "hi", {}, true),
                256),
        eager);
    work.expect_none();
}

TEST_CASE("an interval end whose type shows late is checked with the rows") {
    // The plan does not know the type a user op gives.
    const auto same =
        +[](const dftu_series* in) { return dftu_series_share(in); };
    const dftu_op_desc desc{"mymod.same_end",
                            DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
                            reinterpret_cast<dftu_op_generic_fn>(same)};
    REQUIRE(dftu_op_register(&desc) == 0);
    const DataFrame right =
        frame({"lo", "hi", "id"}, i64s({I{0}}), f64s({I{9}}), i64s({I{7}}));
    dftu_scalar zero{};
    zero.kind = DFTU_SCALAR_TAG_I64;
    OpArgs args;
    args.str(1, "hi")
        .str(2, "mymod.same_end")
        .str(3, "")
        .scalar(4, Scalar{zero})
        .scalar(5, Scalar{zero})
        .str(6, "");
    const LazyFrame late = right.lazy().frame_op(
        "dftu.frame.column_op", args, {}, dstd::to_strings(right.names));
    REQUIRE(late.status().has_value());
    const auto got =
        stream_all_away(budgeted(cover_left(), SMALL_BUDGET)
                            .interval(late, "point", "lo", "hi", {}, false),
                        256);
    dftu_utils_test::expect_error(
        got, dftracer::utils::common::ErrorCode::InvalidArgument);
    CHECK(dftu_op_unregister("mymod.same_end") == 0);
}

TEST_CASE("interval with an empty side") {
    const DataFrame left = frame({"point"}, i64s({I{1}, I{5}}));
    const DataFrame right =
        frame({"lo", "hi", "x"}, i64s({I{0}}), i64s({I{9}}), i64s({I{7}}));
    const DataFrame none_l = left.slice(0, 0);
    const DataFrame none_r = right.slice(0, 0);
    for (const bool outer : {false, true}) {
        expect_same(morsels(budgeted(left, SMALL_BUDGET)
                                .interval(none_r.lazy(), "point", "lo", "hi",
                                          {}, outer)),
                    dftu_utils_test::ok(dataframe::interval(
                        left, none_r, "point", "lo", "hi", {}, outer)));
        expect_same(morsels(budgeted(none_l, SMALL_BUDGET)
                                .interval(right.lazy(), "point", "lo", "hi", {},
                                          outer)),
                    dftu_utils_test::ok(dataframe::interval(
                        none_l, right, "point", "lo", "hi", {}, outer)));
    }
}

TEST_CASE(
    "without a budget both plans are collected and the rows are the same") {
    const Inputs in = make_inputs(8, 120, 90, TimeKind::Int, false);
    const DataFrame eager = dftu_utils_test::ok(dataframe::asof(
        in.left, in.right, "ts", dftu_utils_test::span_of<dstd::String>({"g"}),
        AsofDirection::Nearest, 4.0));
    expect_same(morsels(in.left.lazy().asof(in.right.lazy(), "ts", {"g"},
                                            AsofDirection::Nearest, 4.0)),
                eager);
}
