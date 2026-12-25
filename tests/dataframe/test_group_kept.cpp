// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/disk_turns.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// Kept rows of four chunks or more at a cut of 0.3, so the kept route runs.
constexpr std::int64_t ROWS = std::int64_t{1} << 21;
constexpr std::int64_t GROUPS = 300;
// Each capped run raises the budget to the cap, so the cap alone refuses: the
// default budget, a third of the available memory, is below the larger caps on
// a small host. A cap adds to backed_total(), the count it is checked against.
// The system backend's stats leave out the header of each block.

// A cap sweep ends this many folds after the first: a larger cap folds the same
// way and only runs the whole op again. Valgrind, many times slower, ends at
// the first fold.
constexpr std::size_t FOLDS_PAST = DFTRACER_UTILS_VALGRIND_SCALE_MIN(3, 3, 1);
// Valgrind runs the sweeps that allocate a lot on an eighth of the rows.
#ifdef DFTRACER_UTILS_VALGRIND_MODE
constexpr std::int64_t SHRINK = 8;
#else
constexpr std::int64_t SHRINK = 1;
#endif

struct Backend {
    Backend() { install_runtime_parallel_backend(); }
} backend;

struct Input {
    Series k, kn, v, w;
};

const Input& input() {
    static const Input in = [] {
        std::mt19937_64 rng(7);
        std::uniform_int_distribution<std::int64_t> key(0, GROUPS - 1);
        std::uniform_real_distribution<double> real(0.0, 1.0);
        dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS));
        dstd::Vector<double> v(static_cast<std::size_t>(ROWS));
        dstd::Vector<double> w(static_cast<std::size_t>(ROWS));
        dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(ROWS + 7) / 8,
                                         0);
        dstd::Vector<std::uint8_t> key_valid(valid.size(), 0);
        for (std::int64_t r = 0; r < ROWS; ++r) {
            const auto i = static_cast<std::size_t>(r);
            k[i] = key(rng);
            v[i] = real(rng) * 1e3 - 500.0;
            w[i] = real(rng);
            // One row in twenty has no value.
            if (r % 20 != 7)
                valid[i >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
            // One key in thirty-one is null, its own group.
            if (r % 31 != 3)
                key_valid[i >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
        }
        return Input{Series::flat_i64(k.data(), ROWS),
                     Series::flat_i64(k.data(), ROWS, key_valid.data()),
                     Series::flat_f64(v.data(), ROWS, valid.data()),
                     Series::flat_f64(w.data(), ROWS)};
    }();
    return in;
}

dstd::Vector<AggSpec> chunked_specs() {
    dstd::Vector<AggSpec> specs(2);
    specs[0].op = AggOp::Sum;
    specs[0].out = "sum_v";
    specs[1].op = AggOp::Mean;
    specs[1].out = "mean_v";
    for (AggSpec& sp : specs) sp.value_col = 0;
    return specs;
}

dstd::Result<dstd::Optional<DataFrame>> try_kept(const Series& key,
                                                 const Series& value,
                                                 dstd::Vector<AggSpec> specs,
                                                 const Series& mask) {
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&value};
    const dstd::Vector<dstd::String> names{"k"};
    return group_agg_kept(keys, values, std::move(specs), names, mask);
}

// The fold of a filtered frame, whose columns are views of the kept rows.
DataFrame filtered_fold(const Series& key, const Series& mask,
                        const Series& value = input().v) {
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(key.share());
    frame.columns.push_back(value.share());
    const DataFrame filtered = frame.filter(mask);
    const dstd::Vector<const Series*> keys{&filtered.columns[0]};
    const dstd::Vector<const Series*> values{&filtered.columns[1]};
    const dstd::Vector<dstd::String> names{"k"};
    return dftu_utils_test::ok(group_agg(keys, values, chunked_specs(), names));
}

// Whether two columns hold the same cells, bit for bit: the same nulls, the
// same text a row, the same list rows, the same fixed-width bytes.
bool same_bits(const Series& x, const Series& y) {
    const Series a = x.materialize();
    const Series b = y.materialize();
    const std::int64_t n = a.length();
    if (a.type() != b.type() || n != b.length() ||
        a.null_count() != b.null_count())
        return false;
    for (std::int64_t r = 0; r < n; ++r)
        if (a.is_null(r) != b.is_null(r)) return false;
    const TypeId t = narrow_varwidth_type(a.type());
    if (t == TypeId::String || t == TypeId::Binary) {
        for (std::int64_t r = 0; r < n; ++r)
            if (!a.is_null(r) && a.string_at(r) != b.string_at(r)) return false;
        return true;
    }
    if (a.type() == TypeId::List) {
        const std::int32_t* oa = dftu_series_offsets(a.handle());
        const std::int32_t* ob = dftu_series_offsets(b.handle());
        if (!oa || !ob) return false;
        for (std::int64_t r = 0; r <= n; ++r)
            if (oa[r] - oa[0] != ob[r] - ob[0]) return false;
        return same_bits(a.child(0).slice(oa[0], oa[n] - oa[0]),
                         b.child(0).slice(ob[0], ob[n] - ob[0]));
    }
    const dstd::Optional<std::size_t> w = byte_width(a.type());
    if (!w || *w == 0) return false;
    return n == 0 || std::memcmp(a.data<std::uint8_t>(), b.data<std::uint8_t>(),
                                 static_cast<std::size_t>(n) * *w) == 0;
}

dstd::String key_text(const Series& k, std::int64_t r) {
    if (k.type() == TypeId::Int64)
        return dstd::to_string(k.data<std::int64_t>()[r]);
    return dstd::String(k.string_at(r));
}

// The items of row r of a list column, in order.
dstd::Vector<dstd::String> list_items(const Series& list, std::int64_t r) {
    const auto at = static_cast<std::size_t>(r);
    const dstd::Span<const std::int32_t> off = list.offsets_span();
    const dstd::Span<const std::int64_t> off64 = list.offsets64_span();
    const std::int64_t begin = off.empty() ? off64[at] : off[at];
    const std::int64_t end = off.empty() ? off64[at + 1] : off[at + 1];
    const Series items = list.child(0).materialize();
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = begin; i < end; ++i)
        out.push_back(key_text(items, i));
    return out;
}

// The row of `want` with the key of each row of `got`, two key readers of `n`
// rows each. None when a key is missing or comes twice, which would hide one
// that is missing.
template <class Got, class Want>
dstd::Optional<dstd::Vector<std::int64_t>> match_rows(std::int64_t n, Got got,
                                                      Want want) {
    dstd::HashMap<decltype(want(n)), std::int64_t> row_of;
    row_of.reserve(static_cast<std::size_t>(n));
    for (std::int64_t r = 0; r < n; ++r) row_of[want(r)] = r;
    dstd::Vector<std::uint8_t> seen(static_cast<std::size_t>(n), 0);
    dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(n));
    for (std::int64_t r = 0; r < n; ++r) {
        const auto at = row_of.find(got(r));
        if (at == row_of.end()) return {};
        const auto q = static_cast<std::size_t>(at->second);
        if (seen[q]) return {};
        seen[q] = 1;
        rows[static_cast<std::size_t>(r)] = at->second;
    }
    return rows;
}

// Whether two Float64 cells are both null, both NaN or equal but for rounding,
// which is measured against `least` when the number is smaller.
bool same_double(const Series& a, std::int64_t r, const Series& b,
                 std::int64_t q, double least) {
    if (a.is_null(r) || b.is_null(q)) return a.is_null(r) && b.is_null(q);
    const double x = a.data<double>()[r];
    const double y = b.data<double>()[q];
    if (!std::isfinite(x) || !std::isfinite(y))
        return x == y || (std::isnan(x) && std::isnan(y));
    return std::fabs(x - y) <= 1e-12 * std::max(least, std::fabs(y));
}

// The groups of `want` (keyed by its first column, Int64 or text) in `got`,
// in any row order, with each Float64 equal to a few units in its last
// place: a plan that spills adds its parts in another order.
bool same_to_rounding(const DataFrame& got, const DataFrame& want) {
    const std::int64_t n = want.num_rows();
    if (got.num_rows() != n || got.columns.size() != want.columns.size())
        return false;
    const Series gk = got.columns[0].materialize();
    const Series wk = want.columns[0].materialize();
    if (gk.type() != wk.type()) return false;
    const auto rows = [&] {
        if (wk.type() == TypeId::Int64)
            return match_rows(
                n,
                [keys = gk.data<std::int64_t>()](std::int64_t r) {
                    return keys[r];
                },
                [keys = wk.data<std::int64_t>()](std::int64_t r) {
                    return keys[r];
                });
        return match_rows(
            n, [&gk](std::int64_t r) { return gk.string_at(r); },
            [&wk](std::int64_t r) { return wk.string_at(r); });
    }();
    if (!rows) return false;
    for (std::size_t c = 1; c < want.columns.size(); ++c) {
        const Series g = got.columns[c].materialize();
        const Series w = want.columns[c].materialize();
        if (g.type() != w.type()) return false;
        for (std::int64_t r = 0; r < n; ++r) {
            const std::int64_t q = (*rows)[static_cast<std::size_t>(r)];
            if (g.is_null(r) != w.is_null(q)) return false;
            if (g.is_null(r)) continue;
            if (g.type() == TypeId::Float64) {
                if (!same_double(g, r, w, q, 1.0)) return false;
            } else if (g.type() == TypeId::Int64) {
                if (g.data<std::int64_t>()[r] != w.data<std::int64_t>()[q])
                    return false;
            } else if (g.type() == TypeId::String) {
                if (g.string_at(r) != w.string_at(q)) return false;
            } else if (g.type() == TypeId::List) {
                if (list_items(g, r) != list_items(w, q)) return false;
            } else {
                return false;
            }
        }
    }
    return true;
}

// The result of an eager group-by, and whether a hard cap refused it in memory,
// so that it went through disk.
struct Tight {
    dstd::Result<DataFrame> result;
    bool on_disk;
};

#if DFTRACER_UTILS_TEST_PROBES
void allow_disk(bool allowed) { ops::group_by_probe().no_disk = !allowed; }
#else
void allow_disk(bool) {}
#endif

test_types::DiskTurns disk_turns;

// `run` groups by computed keys, which only the probe keeps off the disk: a
// build with no probes, such as Valgrind's, takes it at every refusal.
template <class Run>
Tight note_disk(Run run) {
    const std::uint64_t before = ops::group_columns_runs();
    dstd::Result<DataFrame> result = disk_turns.run([&](bool disk) {
        allow_disk(disk);
        dstd::Result<DataFrame> out = run();
        allow_disk(true);
        return out;
    });
    return {std::move(result), ops::group_columns_runs() != before};
}

// The room after `room` in a sweep up to `most` whose runs go through
// `note_disk`. Under Valgrind each refused one takes disk, so the rooms double.
std::size_t next_room(std::size_t room, std::size_t step, std::size_t most) {
    if (SHRINK == 1) return room + step;
    return std::min(2 * room + step, std::max(most, room + step));
}

Tight run_tight(const DataFrame& frame, dstd::Span<const dstd::String> keys,
                dstd::Span<const GroupAgg> aggs) {
    const std::uint64_t before = ops::group_columns_runs();
    dstd::Result<DataFrame> result = disk_turns.run([&](bool disk) {
        return disk ? frame.group_by(keys, aggs)
                    : group_by_in_memory(frame, keys, aggs);
    });
    return {std::move(result), ops::group_columns_runs() != before};
}

Tight run_tight(const DataFrame& frame, dstd::StringView key,
                dstd::Span<const GroupAgg> aggs) {
    const dstd::String keys[] = {dstd::String(key)};
    return run_tight(frame, keys, aggs);
}

// What the routes in memory gave. A result that went through disk has its
// groups checked against `free`, in any order, and then counts as the refusal
// of those routes. Read it when no cap is set.
dstd::Result<DataFrame> in_memory(Tight tight, const DataFrame& free,
                                  std::size_t keys = 1) {
    if (!tight.on_disk || !tight.result) return std::move(tight.result);
    dstd::Vector<dstd::String> by;
    for (std::size_t k = 0; k < keys; ++k)
        by.push_back(dstd::String(free.names[k].view()));
    const DataFrame got = dftu_utils_test::ok(tight.result->sort_by_multi(by));
    const DataFrame want = dftu_utils_test::ok(free.sort_by_multi(by));
    REQUIRE(got.columns.size() == want.columns.size());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        CAPTURE(c);
        const Series a = got.columns[c].materialize();
        const Series b = want.columns[c].materialize();
        REQUIRE(a.type() == b.type());
        REQUIRE(a.length() == b.length());
        if (b.type() != TypeId::Float64) {
            CHECK(same_bits(a, b));
            continue;
        }
        std::int64_t far = 0;
        for (std::int64_t r = 0; r < b.length(); ++r)
            far += same_double(a, r, b, r, 0.0) ? 0 : 1;
        CHECK(far == 0);
    }
    return dstd::Unexpected(dstd::Error::from_format<"it went through disk">(
        dstd::Condition::OutOfMemory));
}

}  // namespace

TEST_CASE("a group fold over kept rows gives way to a filter first") {
    // No route folds over kept rows: a mask and key that once fit take the
    // filter route too. The lazy cases below check its values bit for bit.
    const Input& in = input();
    const Series narrow = in.kn.cast(TypeId::Int32);
    for (const Series* key : {&in.k, &in.kn, &narrow}) {
        for (double cut : {0.3, 0.9}) {
            CAPTURE(cut);
            auto got = dftu_utils_test::ok(
                try_kept(*key, in.v, chunked_specs(), in.w.lt(cut)));
            CHECK_FALSE(got.has_value());
        }
    }
}

TEST_CASE("a mask or a value the route does not fit takes the filter route") {
    const Input& in = input();
    auto refused = [](dstd::Result<dstd::Optional<DataFrame>> r) {
        return !dftu_utils_test::ok(std::move(r)).has_value();
    };
    // A null mask row is dropped by a filter, not read as a set bit.
    const Series nullable = in.v.lt(0.0);
    REQUIRE(nullable.null_count() > 0);
    CHECK(refused(try_kept(in.k, in.v, chunked_specs(), nullable)));
    // No mask, no row kept, a mask that is no Bool, or one of another length.
    CHECK(refused(try_kept(in.k, in.v, chunked_specs(), Series{})));
    CHECK(refused(try_kept(in.k, in.v, chunked_specs(), in.w.lt(-1.0))));
    CHECK(refused(try_kept(in.k, in.v, chunked_specs(), in.w)));
    CHECK(refused(try_kept(in.k, in.v, chunked_specs(),
                           in.w.slice(0, ROWS / 2).lt(0.5))));
    // An integer value column keeps the exact sums of the eager fold.
    CHECK(refused(try_kept(in.k, in.k, chunked_specs(), in.w.lt(0.5))));
}

namespace {

// The lazy plan of a compare filter that a group sum and mean by `key` read
// next, its columns materialized.
DataFrame lazy_where(const Series& key, const Series& value, const Series& x,
                     CmpOp op, Scalar rhs) {
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v", "w"});
    frame.columns.push_back(key.share());
    frame.columns.push_back(value.share());
    frame.columns.push_back(x.share());
    dstd::Vector<GroupAgg> aggs(2);
    aggs[0] = GroupAgg{Agg::Sum, "v", "sum_v"};
    aggs[1] = GroupAgg{Agg::Mean, "v", "mean_v"};
    const LazyFrame plan = frame.lazy()
                               .filter(expr_cmp(op, col(2), rhs))
                               .group_by("k", std::move(aggs));
    DataFrame out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(plan.collect()).get());
    for (Series& c : out.columns) c = c.materialize();
    return out;
}

DataFrame lazy_where(const Series& key, const Series& x, CmpOp op, double rhs) {
    return lazy_where(key, input().v, x, op,
                      Scalar{dataframe::detail::expr_scalar_d(rhs)});
}

}  // namespace

TEST_CASE("a lazy compare filter into a group sum matches a filter first") {
    const Input& in = input();
    struct Case {
        CmpOp op;
        Series mask;
    };
    const Case cases[] = {{CmpOp::Lt, in.w.lt(0.3)},
                          {CmpOp::Le, in.w.le(0.3)},
                          {CmpOp::Gt, in.w.gt(0.3)},
                          {CmpOp::Ge, in.w.ge(0.3)}};
    for (const Series* key : {&in.k, &in.kn})
        for (const Case& cs : cases) {
            CAPTURE(key == &in.kn);
            CAPTURE(static_cast<int>(cs.op));
            const DataFrame got = lazy_where(*key, in.w, cs.op, 0.3);
            const DataFrame want = filtered_fold(*key, cs.mask, in.v);
            REQUIRE(got.num_rows() == want.num_rows());
            for (std::size_t c = 0; c < 3; ++c)
                CHECK(same_bits(got.columns[c], want.columns[c]));
        }
}

TEST_CASE("a lazy compare filter into a group sum gives the same bits") {
    const Input& in = input();
    for (const Series* key : {&in.k, &in.kn}) {
        CAPTURE(key == &in.kn);
        const DataFrame first = lazy_where(*key, in.w, CmpOp::Ge, 0.5);
        for (int run = 0; run < 4; ++run) {
            const DataFrame again = lazy_where(*key, in.w, CmpOp::Ge, 0.5);
            for (std::size_t c = 0; c < 3; ++c)
                CHECK(same_bits(first.columns[c], again.columns[c]));
        }
    }
}

TEST_CASE("a lazy compare filter into a group sum keeps null groups") {
    // Group 49 has no value on any row, group 48 has x on the bound itself,
    // and a NaN or null x fails the compare.
    constexpr std::int64_t KEYS = 50;
    constexpr double BOUND = 0.5;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS));
    dstd::Vector<double> v(static_cast<std::size_t>(ROWS));
    dstd::Vector<double> x(static_cast<std::size_t>(ROWS));
    dstd::Vector<std::uint8_t> v_ok(static_cast<std::size_t>(ROWS + 7) / 8, 0);
    dstd::Vector<std::uint8_t> x_ok(v_ok.size(), 0);
    std::mt19937_64 rng(11);
    std::uniform_real_distribution<double> real(0.0, 1.0);
    for (std::int64_t r = 0; r < ROWS; ++r) {
        const auto i = static_cast<std::size_t>(r);
        k[i] = r % KEYS;
        v[i] = real(rng) - 0.5;
        x[i] = r % 13 == 0        ? std::nan("")
               : k[i] == KEYS - 2 ? BOUND
                                  : real(rng);
        if (k[i] != KEYS - 1)
            v_ok[i >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
        if (r % 17 != 0)
            x_ok[i >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
    }
    const Series key = Series::flat_i64(k.data(), ROWS);
    const Series value = Series::flat_f64(v.data(), ROWS, v_ok.data());
    const Series xs = Series::flat_f64(x.data(), ROWS, x_ok.data());

    struct Case {
        CmpOp op;
        Series mask;
        bool takes_bound;
    };
    const Case cases[] = {{CmpOp::Lt, xs.lt(BOUND), false},
                          {CmpOp::Le, xs.le(BOUND), true},
                          {CmpOp::Gt, xs.gt(BOUND), false},
                          {CmpOp::Ge, xs.ge(BOUND), true}};
    for (const Case& cs : cases) {
        CAPTURE(static_cast<int>(cs.op));
        const DataFrame lazy =
            lazy_where(key, value, xs, cs.op,
                       Scalar{dataframe::detail::expr_scalar_d(BOUND)});
        const DataFrame* got = &lazy;
        const DataFrame want = filtered_fold(key, cs.mask, value);
        const std::int64_t groups = cs.takes_bound ? KEYS : KEYS - 1;
        REQUIRE(got->num_rows() == groups);
        REQUIRE(want.num_rows() == groups);
        std::int64_t last = -1;
        bool bound = false;
        for (std::int64_t r = 0; r < groups; ++r) {
            CAPTURE(r);
            const std::int64_t g = got->columns[0].data<std::int64_t>()[r];
            CHECK(g == want.columns[0].data<std::int64_t>()[r]);
            if (g == KEYS - 1) last = r;
            if (g == KEYS - 2) bound = true;
            for (std::size_t c = 1; c < 3; ++c) {
                CHECK(got->columns[c].is_null(r) == want.columns[c].is_null(r));
                if (want.columns[c].is_null(r)) continue;
                const double gv = got->columns[c].data<double>()[r];
                const double wv = want.columns[c].data<double>()[r];
                CHECK(std::fabs(gv - wv) <= 1e-9 * std::fabs(wv) + 1e-9);
            }
        }
        CHECK(bound == cs.takes_bound);
        // The group with no values is kept: sum 0, mean null.
        REQUIRE(last >= 0);
        CHECK(got->columns[1].data<double>()[last] == 0.0);
        CHECK(got->columns[2].is_null(last));
    }
}

TEST_CASE("a lazy compare filter into a group sum takes keys at Int64 ends") {
    const Input& in = input();
    dstd::Vector<std::int64_t> ends(static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r)
        ends[static_cast<std::size_t>(r)] =
            r % 2 == 0 ? 0 : std::numeric_limits<std::int64_t>::max();
    for (const std::int64_t end : {std::numeric_limits<std::int64_t>::max(),
                                   std::numeric_limits<std::int64_t>::min()}) {
        CAPTURE(end);
        for (std::int64_t r = 1; r < ROWS; r += 2)
            ends[static_cast<std::size_t>(r)] = end;
        const Series edge = Series::flat_i64(ends.data(), ROWS);
        const DataFrame got = lazy_where(edge, in.w, CmpOp::Lt, 0.5);
        const DataFrame want = filtered_fold(edge, in.w.lt(0.5), in.v);
        REQUIRE(got.num_rows() == 2);
        for (std::size_t c = 0; c < 3; ++c)
            CHECK(same_bits(got.columns[c], want.columns[c]));
    }
    // An integer bound takes the rows its Float64 takes, with x on, under
    // and over it.
    dstd::Vector<double> steps(static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r)
        steps[static_cast<std::size_t>(r)] = static_cast<double>(r % 5) * 0.5;
    const Series x = Series::flat_f64(steps.data(), ROWS);
    for (const CmpOp op : {CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge}) {
        CAPTURE(static_cast<int>(op));
        const DataFrame by_int = lazy_where(
            in.k, in.v, x, op, Scalar{dataframe::detail::expr_scalar_i(1)});
        const DataFrame by_double = lazy_where(in.k, x, op, 1.0);
        for (std::size_t c = 0; c < 3; ++c)
            CHECK(same_bits(by_int.columns[c], by_double.columns[c]));
    }
}

TEST_CASE("a lazy compare filter into a group sum has the bits of a filter") {
    const Input& in = input();
    const DataFrame lazy = lazy_where(in.k, in.w, CmpOp::Lt, 0.3);
    const DataFrame first = filtered_fold(in.k, in.w.lt(0.3), in.v);
    REQUIRE(lazy.num_rows() == first.num_rows());
    for (std::size_t c = 0; c < 3; ++c)
        CHECK(same_bits(lazy.columns[c], first.columns[c]));
}

TEST_CASE("a lazy compare filter into a group sum orders groups past 2^22") {
    // The first rows of groups 8 to 11 need the third digit of the order.
    constexpr std::int64_t HEAD = std::int64_t{1} << 22;
    constexpr std::int64_t N = HEAD + (std::int64_t{1} << 20);
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(N));
    dstd::Vector<double> v(static_cast<std::size_t>(N), 1.0);
    for (std::int64_t r = 0; r < N; ++r)
        k[static_cast<std::size_t>(r)] = r < HEAD ? r % 8 : 8 + (r - HEAD) % 4;
    const Series key = Series::flat_i64(k.data(), N);
    const Series value = Series::flat_f64(v.data(), N);
    const DataFrame got =
        lazy_where(key, value, value, CmpOp::Gt,
                   Scalar{dataframe::detail::expr_scalar_d(0.0)});
    REQUIRE(got.num_rows() == 12);
    for (std::int64_t r = 0; r < 12; ++r) {
        CAPTURE(r);
        CHECK(got.columns[0].data<std::int64_t>()[r] == r);
    }
}

TEST_CASE("a lazy compare filter into a group sum of no rows has no groups") {
    const Input& in = input();
    const DataFrame none = lazy_where(in.k, in.w, CmpOp::Gt, 2.0);
    CHECK(none.num_rows() == 0);
    CHECK(none.columns.size() == 3);
    // All keys null: one null group.
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS), 0);
    dstd::Vector<std::uint8_t> no_key(static_cast<std::size_t>(ROWS + 7) / 8,
                                      0);
    const Series nulls = Series::flat_i64(k.data(), ROWS, no_key.data());
    const DataFrame one = lazy_where(nulls, in.w, CmpOp::Lt, 0.5);
    REQUIRE(one.num_rows() == 1);
    CHECK(one.columns[0].is_null(0));
}

TEST_CASE("a lazy compare filter into a group sum keeps a finite overflow") {
    // A filter first gives -DBL_MAX, though the second chunk alone
    // overflows; then the second chunk cancels to zero and a filter first
    // gives +inf. The plan gives the bits of a filter first.
    constexpr std::int64_t N = std::int64_t{2} << 17;
    constexpr std::int64_t CHUNK = std::int64_t{1} << 17;
    constexpr double BIG = std::numeric_limits<double>::max();
    const Input& in = input();
    for (const double second : {-BIG, BIG}) {
        CAPTURE(second);
        dstd::Vector<std::int64_t> k(static_cast<std::size_t>(N), 0);
        dstd::Vector<double> v(static_cast<std::size_t>(N), 0.0);
        v[0] = BIG;
        v[static_cast<std::size_t>(CHUNK)] = second;
        v[static_cast<std::size_t>(CHUNK) + 1] = -BIG;
        const Series key = Series::flat_i64(k.data(), N);
        const Series value = Series::flat_f64(v.data(), N);
        const Series x = in.w.slice(0, N);
        const DataFrame got =
            lazy_where(key, value, x, CmpOp::Lt,
                       Scalar{dataframe::detail::expr_scalar_d(2.0)});
        const DataFrame want = filtered_fold(key, x.lt(2.0), value);
        REQUIRE(got.num_rows() == 1);
        for (std::size_t c = 0; c < 3; ++c)
            CHECK(same_bits(got.columns[c], want.columns[c]));
    }
}

TEST_CASE("a lazy filter into a group by streams under a hard cap") {
    // A filter and the group by that reads it admit their memory first and
    // stream when the whole frame does not fit: under
    // any cap the plan gives the groups of a run with none, to the rounding
    // of a sum in another order, or says it is out of memory, and the
    // process goes on.
    constexpr std::int64_t N = std::int64_t{1} << 22;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    std::uint64_t s = 1;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
        v_w[static_cast<std::size_t>(r)] =
            static_cast<double>((s >> 7) & 0xffff) / 65536.0;
    }
    // Keys spread wide, unique keys, keys of a short range that a mask
    // sends to the fold over kept rows, spread
    // keys over Int64 values, which leave the routes by row ids, a mask
    // with nulls, which copies the kept rows before the group by, and short
    // range keys over Int64 values, whose means alone sum exact integers.
    dstd::Vector<std::int64_t> v_i(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r)
        v_i[static_cast<std::size_t>(r)] = r % 1000;
    dstd::Vector<std::uint8_t> w_valid(static_cast<std::size_t>(N + 7) / 8,
                                       0xff);
    for (std::int64_t r = 0; r < N; r += 7)
        w_valid[static_cast<std::size_t>(r) >> 3] &=
            static_cast<std::uint8_t>(~(1u << (r & 7)));
    // Capped runs whose group by streamed, past the whole-frame gate or
    // after the whole frame ran out of memory, and still gave the groups of
    // the run with no cap.
    std::size_t streamed = 0;
    dstd::Vector<int> shapes;
    SUBCASE("spread and unique keys") { shapes = {0, 1}; }
    SUBCASE("short range and spread integer keys") { shapes = {2, 3}; }
    SUBCASE("null masks and integer means") { shapes = {4, 5}; }
    for (const int shape : shapes) {
        const bool unique = shape == 1;
        const bool short_range = shape == 2 || shape == 5;
        const bool ints = shape == 3 || shape == 5;
        const bool nulls = shape == 4;
        const bool means_only = shape == 5;
        std::uint64_t t = 7;
        for (std::int64_t r = 0; r < N; ++r) {
            t = t * 6364136223846793005ULL + 1442695040888963407ULL;
            const auto g = static_cast<std::int64_t>((t >> 33) % 10000);
            // A range wide enough that its chunk tables pass the margin.
            const auto wide = static_cast<std::int64_t>((t >> 33) % 400000);
            v_k[static_cast<std::size_t>(r)] = unique        ? r * 3
                                               : short_range ? wide
                                                             : g * 1000003;
        }
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v", "w"});
        frame.columns.push_back(Series::flat_i64(v_k.data(), N));
        frame.columns.push_back(ints ? Series::flat_i64(v_i.data(), N)
                                     : Series::flat_f64(v_v.data(), N));
        frame.columns.push_back(
            nulls ? Series::flat_f64(v_w.data(), N, w_valid.data())
                  : Series::flat_f64(v_w.data(), N));
        for (const auto& [both, cut] : {dstd::Pair<bool, double>{false, 0.5},
                                        dstd::Pair<bool, double>{true, 0.5},
                                        dstd::Pair<bool, double>{true, 0.1}}) {
            CAPTURE(shape);
            CAPTURE(both);
            CAPTURE(cut);
            auto collect = [&] {
                dstd::Vector<GroupAgg> aggs;
                if (!means_only)
                    aggs.push_back(GroupAgg{Agg::Sum, "v", "sum_v"});
                if (both || means_only)
                    aggs.push_back(GroupAgg{Agg::Mean, "v", "mean_v"});
                const Scalar at{dataframe::detail::expr_scalar_d(cut)};
                const Expr kept_rows =
                    short_range || nulls
                        ? expr_not(expr_cmp(CmpOp::Ge, col(2), at))
                        : expr_cmp(CmpOp::Lt, col(2), at);
                const LazyFrame plan = frame.lazy().filter(kept_rows).group_by(
                    "k", std::move(aggs));
                return dftracer::utils::default_runtime()
                    .submit(plan.collect())
                    .get();
            };
            auto free = collect();
            REQUIRE(free.has_value());
            for (Series& c : free->columns) c = c.materialize();
            memory::detail::trim(memory::detail::Mode::All);
            const std::size_t base = memory::detail::backed_total();
            std::size_t folded = 0;
            // One collect under `room` more than now: false when out of
            // memory, else checks the groups and counts a run that streamed.
            auto fits = [&](std::size_t room) {
                CAPTURE(room);
                memory::Config capped;
                capped.hard_cap = base + room;
                capped.budget = capped.hard_cap;
                memory::configure(capped);
                const std::uint64_t streams = lazy_internal::group_by_streams();
                auto tight = collect();
                const bool streams_now =
                    lazy_internal::group_by_streams() != streams;
                memory::configure(memory::Config{});
                if (!tight) {
                    CHECK(tight.error().condition() ==
                          dstd::Condition::OutOfMemory);
                    return false;
                }
                ++folded;
                const bool close = same_to_rounding(*tight, *free);
                CHECK(close);
                streamed += close && streams_now ? 1 : 0;
                return true;
            };
            // A finer step for the short range, whose tables come near the
            // margin.
            const std::size_t step = std::size_t{short_range ? 24u : 48u} << 20;
            const std::size_t last = std::size_t{1} << 30;
            std::size_t failed = 0;
            for (std::size_t room = std::size_t{16} << 20; room <= last;
                 room += step) {
                if (folded >= FOLDS_PAST) break;
                if (!fits(room)) {
                    failed = room;
                    continue;
                }
                // The caps where only the stream fits can sit between two
                // steps: until a run streams, halve that gap to a MiB.
                std::size_t lo = failed;
                std::size_t hi = room;
                while (streamed == 0 && lo != 0 &&
                       hi - lo > (std::size_t{1} << 20)) {
                    const std::size_t mid = lo + (hi - lo) / 2;
                    if (fits(mid))
                        hi = mid;
                    else
                        lo = mid;
                }
                failed = 0;
            }
            CHECK(folded > 0);
        }
    }
    CHECK(streamed > 0);
}

TEST_CASE("a lazy group by with more groups than a hard cap holds spills") {
    // Each row its own group, so the merged state outgrows the cap: the
    // group by writes its states to disk where the merge has no room, and
    // gives the groups of a run with no cap.
    constexpr std::int64_t N = std::int64_t{1} << 21;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    std::uint64_t s = 3;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        v_k[static_cast<std::size_t>(r)] = static_cast<std::int64_t>(s >> 1);
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    auto collect = [&] {
        const LazyFrame plan =
            frame.lazy().group_by("k", {GroupAgg{Agg::Sum, "v", "sum_v"},
                                        GroupAgg{Agg::Mean, "v", "mean_v"}});
        return dftracer::utils::default_runtime().submit(plan.collect()).get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t spilled = 0;
    std::size_t folded = 0;
    // Fine steps: under load the caps that spill can span less than 32 MiB.
    const std::size_t step = std::size_t{8} << 20;
    const std::size_t last = std::size_t{1} << 30;
    for (std::size_t room = step; room <= last && spilled == 0; room += step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        const std::uint64_t spills = lazy_internal::group_by_spills();
        auto tight = collect();
        const bool spills_now = lazy_internal::group_by_spills() != spills;
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        const bool close = same_to_rounding(*tight, *free);
        CHECK(close);
        spilled += close && spills_now ? 1 : 0;
    }
    CHECK(folded > 0);
    CHECK(spilled > 0);
}

TEST_CASE("a lazy group by of named percentiles spills and reads back") {
    // A named percentile keeps a sketch for each group and name, a few bytes
    // on disk and a whole sketch read back: the read back admits that growth,
    // so a cap spills or refuses and never ends the process.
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
    auto collect = [&] {
        dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "n", 0.0}};
        dstd::Vector<AggDynSpec> dyn{{AggOp::Pct, 0.5, "p_"}};
        const dstd::Vector<dstd::String> keys{"k"};
        const LazyFrame plan = frame.lazy().group_by(keys, aggs, dyn, "arg.");
        return dftracer::utils::default_runtime()
            .submit(plan.collect(16384))
            .get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->column_index("p_x") >= 0);
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t spilled = 0;
    std::size_t folded = 0;
    const std::size_t step = std::size_t{8} << 20;
    const std::size_t last = std::size_t{1} << 30;
    for (std::size_t room = step; room <= last && spilled == 0; room += step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        const std::uint64_t spills = lazy_internal::group_by_spills();
        auto tight = collect();
        const bool spills_now = lazy_internal::group_by_spills() != spills;
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        const bool close = same_to_rounding(*tight, *free);
        CHECK(close);
        spilled += close && spills_now ? 1 : 0;
    }
    CHECK(folded > 0);
    CHECK(spilled > 0);
}

TEST_CASE("a lazy group by whose groups come late admits each fold") {
    // The first morsels hold a few keys, so the batches grow to many
    // morsels; every later row is a new key, so each morsel's partial holds
    // a sketch a row and, for a text key, a copy of each key. The partials
    // ask for that room before they fold: a cap spills, refuses or folds,
    // and never ends the process.
    constexpr std::int64_t FEW = std::int64_t{1} << 18;
    constexpr std::int64_t N = FEW + (std::int64_t{1} << 19);
    constexpr std::size_t KEY_BYTES = 48;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::String text(static_cast<std::size_t>(N) * KEY_BYTES, 'k');
    dstd::Vector<dstd::StringView> v_s(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = r < FEW ? r % 16 : r;
        v_v[i] = static_cast<double>(r % 1009) * 0.5;
        char* at = text.data() + i * KEY_BYTES;
        for (std::int64_t d = v_k[i], j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_s[i] = dstd::StringView(at, KEY_BYTES);
    }
    for (const bool text_key : {false, true}) {
        CAPTURE(text_key);
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(
            text_key ? Series::strings(dstd::Span<const dstd::StringView>(
                           v_s.data(), v_s.size()))
                     : Series::flat_i64(v_k.data(), N));
        frame.columns.push_back(Series::flat_f64(v_v.data(), N));
        auto collect = [&] {
            const LazyFrame plan = frame.lazy().group_by(
                "k", {GroupAgg{Agg::Sum, "v", "sum_v"},
                      GroupAgg{Agg::Pct, "v", "p_v", 0.5}});
            return dftracer::utils::default_runtime()
                .submit(plan.collect(16384))
                .get();
        };
        auto free = collect();
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == 16 + (N - FEW));
        for (Series& c : free->columns) c = c.materialize();
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t base = memory::detail::backed_total();
        std::size_t folded = 0;
        for (std::size_t room = std::size_t{8} << 20;
             room <= (std::size_t{1} << 30); room += std::size_t{16} << 20) {
            if (folded == FOLDS_PAST) break;
            CAPTURE(room);
            memory::Config capped;
            capped.hard_cap = base + room;
            capped.budget = capped.hard_cap;
            memory::configure(capped);
            auto tight = collect();
            memory::configure(memory::Config{});
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                continue;
            }
            ++folded;
            CHECK(same_to_rounding(*tight, *free));
        }
        CHECK(folded > 0);
    }
}

TEST_CASE(
    "a lazy group by that keeps a dictionary value admits a copy a group") {
    // A dictionary of a few long values costs little in a morsel, but each
    // new group's first value is its own copy: a morsel of new groups asks
    // for a value a row before it folds.
    constexpr std::int64_t FEW = std::int64_t{1} << 16;
    constexpr std::int64_t N = FEW + (std::int64_t{1} << 17);
    constexpr std::int64_t VALUES = 4;
    constexpr std::size_t VALUE_BYTES = 1024;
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
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_c[i] = static_cast<std::int32_t>(r % VALUES);
        v_k[i] = r < FEW ? r % 16 : r;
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
    auto collect = [&] {
        const LazyFrame plan =
            frame.lazy().group_by("k", {GroupAgg{Agg::First, "s", "first_s"}});
        return dftracer::utils::default_runtime()
            .submit(plan.collect(16384))
            .get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == 16 + (N - FEW));
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{8} << 20;
         room <= (std::size_t{3} << 30); room += std::size_t{32} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = collect();
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        CHECK(same_to_rounding(*tight, *free));
    }
    CHECK(folded > 0);
}

TEST_CASE("a lazy duplicate flag over a struct admits its field names") {
    // A struct cell's row key holds each field's name: long names make a
    // key far wider than the values, and the fold asks for that first.
    constexpr std::int64_t N = (std::int64_t{1} << 17) / SHRINK;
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
    auto collect = [&] {
        return dftracer::utils::default_runtime()
            .submit(frame.lazy().is_duplicated().collect(16384))
            .get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t folded = 0;
    constexpr auto SHRUNK = static_cast<std::size_t>(SHRINK);
    for (std::size_t room = (std::size_t{8} << 20) / SHRUNK;
         room <= (std::size_t{1} << 30);
         room += (std::size_t{16} << 20) / SHRUNK) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = collect();
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == N);
        // The same flag a row; the bit buffers can differ past the rows.
        const Series got = tight->columns[0].materialize();
        std::int64_t diff = 0;
        const std::uint8_t* a = got.data<std::uint8_t>();
        const std::uint8_t* b = free->columns[0].data<std::uint8_t>();
        for (std::int64_t r = 0; r < N; ++r)
            diff += got.is_null(r) != free->columns[0].is_null(r) ||
                    ((a[r >> 3] ^ b[r >> 3]) >> (r & 7) & 1) != 0;
        CHECK(diff == 0);
    }
    CHECK(folded > 0);
}

namespace {
// Four sweeps share the steps of a case whose runs are too slow for one test.
// Each ends at its first fold, so together they fold at four rooms.
constexpr std::size_t SWEEPS = 4;

std::size_t first_step() {
    std::size_t first = SWEEPS;
    SUBCASE("rooms from the first step") { first = 0; }
    SUBCASE("rooms from the second step") { first = 1; }
    SUBCASE("rooms from the third step") { first = 2; }
    SUBCASE("rooms from the fourth step") { first = 3; }
    REQUIRE(first < SWEEPS);
    return first;
}
}  // namespace

TEST_CASE("a lazy group by of sets and value lists under a hard cap") {
    // Long text keys, sets, kept values and sketches hold heap bytes the
    // state's size only estimates: under any cap the group by gives the
    // groups of a run with no cap or says it is out of memory, and the
    // process goes on.
    constexpr std::int64_t N = (std::int64_t{1} << 19) / SHRINK;
    constexpr std::size_t KEY_BYTES = 80;
    dstd::Vector<dstd::String> keys;
    dstd::Vector<dstd::String> tags;
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    keys.reserve(static_cast<std::size_t>(N));
    tags.reserve(static_cast<std::size_t>(N));
    std::uint64_t s = 5;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        dstd::String k(KEY_BYTES, 'k');
        for (std::uint64_t d = (s >> 33) % 65536, at = 0; at < 6; d /= 10, ++at)
            k[at] = static_cast<char>('0' + d % 10);
        keys.push_back(std::move(k));
        tags.push_back(dstd::to_string((s >> 13) % 4096));
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "t", "v"});
    frame.columns.push_back(Series::strings(keys));
    frame.columns.push_back(Series::strings(tags));
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    auto collect = [&] {
        GroupAgg quantile{Agg::Quantile, "v", "q_v"};
        quantile.param = 0.5;
        GroupAgg pct{Agg::Pct, "v", "p_v"};
        pct.param = 0.9;
        GroupAgg listed{Agg::ListSorted, "t", "by_v"};
        listed.by = "v";
        GroupAgg distinct{Agg::Distinct, "t", "d_t"};
        distinct.param = 64;
        GroupAgg top{Agg::ApproxTopK, "t", "top_t"};
        top.param = 8;
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::SetUnion, "t", "tags"});
        aggs.push_back(std::move(quantile));
        aggs.push_back(std::move(pct));
        aggs.push_back(std::move(listed));
        aggs.push_back(std::move(distinct));
        aggs.push_back(std::move(top));
        aggs.push_back(GroupAgg{Agg::Count, "v", "n"});
        const LazyFrame plan = frame.lazy().group_by("k", std::move(aggs));
        return dftracer::utils::default_runtime().submit(plan.collect()).get();
    };
    // All but the approximate top k, which may keep other items when the
    // parts merge in another order.
    auto numbers = [](const DataFrame& f) {
        DataFrame out;
        dstd::Vector<dstd::String> names;
        for (const std::size_t c : {0, 1, 2, 3, 4, 5, 7}) {
            names.push_back(dstd::String(f.names[c].view()));
            out.columns.push_back(f.columns[c].materialize());
        }
        out.names = dstd::make_shared_strings(names);
        return out;
    };
    auto free = collect();
    REQUIRE(free.has_value());
    const DataFrame want = numbers(*free);
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t folded = 0;
    std::size_t spilled = 0;
    const std::size_t step = std::size_t{4} << 20;
    const std::size_t last = std::size_t{1} << 30;
    for (std::size_t room = (first_step() + 1) * step;
         room <= last && folded == 0; room += SWEEPS * step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        const std::uint64_t spills = lazy_internal::group_by_spills();
        auto tight = collect();
        const bool spills_now = lazy_internal::group_by_spills() != spills;
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        const bool close = same_to_rounding(numbers(*tight), want);
        CHECK(close);
        spilled += close && spills_now ? 1 : 0;
    }
    CHECK(folded > 0);
    CHECK(spilled > 0);
}

TEST_CASE("a lazy group by dynamic out of memory as one frame streams") {
    // One window per row: the whole frame's windows outgrow the cap, while
    // the stream holds only the open ones, so a run out of memory as one
    // frame streams and gives the windows of a run with no cap.
    constexpr std::int64_t N = std::int64_t{1} << 21;
    dstd::Vector<std::int64_t> v_t(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    // A text value a window keeps, longer than a string holds inline.
    dstd::Vector<dstd::String> v_s;
    v_s.reserve(static_cast<std::size_t>(N));
    std::uint64_t s = 9;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        v_t[static_cast<std::size_t>(r)] = r;
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
        // One long value among short ones: the room asked for the batch
        // must cover it, not the mean.
        dstd::String text(r % 4096 == 0 ? 16384 : 48, 's');
        text[0] = static_cast<char>('a' + (s >> 40) % 26);
        v_s.push_back(std::move(text));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"t", "v", "s"});
    frame.columns.push_back(Series::flat_i64(v_t.data(), N));
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    frame.columns.push_back(Series::strings(v_s));
    auto collect = [&](std::int64_t period) {
        GroupAgg pct{Agg::Pct, "v", "p_v"};
        pct.param = 0.5;
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::Sum, "v", "sum_v"});
        aggs.push_back(std::move(pct));
        aggs.push_back(GroupAgg{Agg::Last, "s", "last_s"});
        const LazyFrame plan =
            frame.lazy().group_by_dynamic("t", 1, period, std::move(aggs));
        return dftracer::utils::default_runtime().submit(plan.collect()).get();
    };
    // The window start, the sum and the percentile; the text is checked
    // apart.
    auto numbers = [](const DataFrame& f) {
        DataFrame out;
        out.names = dstd::make_shared_strings({"t", "sum_v", "p_v"});
        for (std::size_t c = 0; c < 3; ++c)
            out.columns.push_back(f.columns[c].materialize());
        return out;
    };
    std::int64_t period = 0;
    std::size_t first = 0;
    std::size_t sweeps = 1;
    SUBCASE("a tumbling window") { period = 1; }
    // Each row opens 3 windows.
    SUBCASE("sliding windows") {
        period = 3;
        first = first_step();
        sweeps = SWEEPS;
    }
    REQUIRE(period > 0);
    CAPTURE(period);
    auto free = collect(period);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() >= N);
    const DataFrame want = numbers(*free);
    const Series want_text = free->columns[3].materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t streamed = 0;
    std::size_t folded = 0;
    const std::size_t step = std::size_t{32} << 20;
    const std::size_t last = std::size_t{1} << 30;
    for (std::size_t room = (first + 1) * step; room <= last && streamed == 0;
         room += sweeps * step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        const std::uint64_t streams = lazy_internal::group_by_streams();
        auto tight = collect(period);
        const bool streams_now = lazy_internal::group_by_streams() != streams;
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        // Windows leave in time order, so row r is window r on both runs.
        const Series text = tight->columns[3].materialize();
        bool same_text = text.length() == want_text.length();
        for (std::int64_t r = 0; same_text && r < text.length(); ++r)
            same_text = text.string_at(r) == want_text.string_at(r);
        const bool close = same_to_rounding(numbers(*tight), want) && same_text;
        CHECK(close);
        streamed += close && streams_now ? 1 : 0;
    }
    CHECK(folded > 0);
    CHECK(streamed > 0);
}

TEST_CASE("a group by dynamic with gaps or null times admits its pairs") {
    // Windows shorter than their step, and null times, take the pair list
    // path, which lists every (window, row) pair and gathers the values. Under
    // a hard cap the eager run admits them first or refuses, and a lazy run
    // out of memory as one frame streams; neither ends the process.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    dstd::Vector<std::int64_t> v_t(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::Vector<dstd::String> v_s;
    v_s.reserve(static_cast<std::size_t>(N));
    // Every 97th time is null.
    dstd::Vector<std::uint8_t> valid((static_cast<std::size_t>(N) + 7) / 8, 0);
    std::uint64_t s = 11;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        v_t[static_cast<std::size_t>(r)] = 3 * r;
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
        v_s.push_back(dstd::String(40, static_cast<char>('a' + r % 26)));
        if (r % 97 != 0)
            valid[static_cast<std::size_t>(r) / 8] |=
                static_cast<std::uint8_t>(1u << (r % 8));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"t", "v", "s"});
    frame.columns.push_back(Series::flat_i64(v_t.data(), N, valid.data()));
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    frame.columns.push_back(Series::strings(v_s));
    auto aggs = [] {
        dstd::Vector<GroupAgg> out;
        out.push_back(GroupAgg{Agg::Sum, "v", "sum_v"});
        out.push_back(GroupAgg{Agg::Last, "s", "last_s"});
        return out;
    };
    // Every 2 apart, 1 long: a window holds the rows whose time is even.
    auto eager = [&] { return frame.group_by_dynamic("t", 2, 1, aggs()); };
    auto lazy = [&] {
        const LazyFrame plan = frame.lazy().group_by_dynamic("t", 2, 1, aggs());
        return dftracer::utils::default_runtime().submit(plan.collect()).get();
    };
    auto free = eager();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() > 0);
    auto same = [&](const DataFrame& got) {
        if (got.num_rows() != free->num_rows()) return false;
        const Series gt = got.columns[0].materialize();
        const Series wt = free->columns[0].materialize();
        const Series gs = got.columns[1].materialize();
        const Series ws = free->columns[1].materialize();
        const Series gl = got.columns[2].materialize();
        const Series wl = free->columns[2].materialize();
        if (gt.type() != TypeId::Int64 || gs.type() != TypeId::Float64 ||
            gl.type() != TypeId::String)
            return false;
        for (std::int64_t r = 0; r < got.num_rows(); ++r) {
            if (gt.data<std::int64_t>()[r] != wt.data<std::int64_t>()[r])
                return false;
            const double a = gs.data<double>()[r];
            const double b = ws.data<double>()[r];
            if (std::fabs(a - b) > 1e-9 * std::max(1.0, std::fabs(b)))
                return false;
            if (gl.string_at(r) != wl.string_at(r)) return false;
        }
        return true;
    };
    // Streamed with no cap: the last rows open no window, so no state is
    // left at the end, and the windows sent before keep their type.
    {
        const LazyFrame plan = frame.lazy().group_by_dynamic("t", 2, 1, aggs());
        auto streamed = dftracer::utils::default_runtime()
                            .submit(plan.collect(65536))
                            .get();
        REQUIRE(streamed.has_value());
        CHECK(same(*streamed));
    }
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t eager_refused = 0;
    std::size_t eager_done = 0;
    std::size_t lazy_done = 0;
    const std::size_t step = std::size_t{1} << 20;
    const std::size_t last = std::size_t{1} << 30;
    // The room where each run first fits depends on the state of the
    // allocator and on how the run's threads interleave, so the loop goes on
    // until both have fit once, or to the last room, and checks every run.
    // The least room is what the heaps of the pool's threads back with no
    // reservation: an allocation that a cap below it refuses ends the process.
    const std::size_t heaps = (dftracer::utils::default_runtime_threads() + 3) *
                              memory::detail::HEAP_FATAL_PAGES *
                              memory::detail::HEAP_PAGE_SIZE;
    for (std::size_t room = heaps + (first_step() + 1) * step;
         room <= last && (eager_done == 0 || lazy_done == 0);
         room += SWEEPS * step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = eager();
        auto streamed = lazy();
        memory::configure(memory::Config{});
        if (tight) {
            CHECK(same(*tight));
            ++eager_done;
        } else {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++eager_refused;
        }
        if (streamed) {
            CHECK(same(*streamed));
            ++lazy_done;
        } else {
            CHECK(streamed.error().condition() == dstd::Condition::OutOfMemory);
        }
    }
    CHECK(eager_refused > 0);
    CHECK(eager_done > 0);
    CHECK(lazy_done > 0);
}

TEST_CASE("a lazy filter that copies long text admits the copy first") {
    // Nulls in the mask take the copy of the kept rows before a group by,
    // and a filter fused with a new column copies them too; the kept text
    // passes the reserve the cap keeps for plain allocations: with no room
    // asked first the copy would end the process.
    constexpr std::int64_t N = std::int64_t{1} << 21;
    constexpr std::size_t KEYS = 1000;
    constexpr std::size_t KEY_BYTES = 96;
    dstd::Vector<dstd::String> names;
    for (std::size_t g = 0; g < KEYS; ++g) {
        dstd::String s(KEY_BYTES, 'k');
        for (std::size_t d = g, at = 0; at < 4; d /= 10, ++at)
            s[at] = static_cast<char>('0' + d % 10);
        names.push_back(std::move(s));
    }
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    dstd::Vector<std::uint8_t> w_valid(static_cast<std::size_t>(N + 7) / 8,
                                       0xff);
    std::uint64_t s = 3;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = names[(s >> 33) % KEYS];
        v_v[i] = static_cast<double>(s >> 11) * 0x1p-53;
        v_w[i] = static_cast<double>((s >> 7) & 0xffff) / 65536.0;
        if (r % 7 == 0)
            w_valid[i >> 3] &= static_cast<std::uint8_t>(~(1u << (r & 7)));
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v", "w"});
    frame.columns.push_back(Series::strings(
        dstd::Span<const dstd::StringView>(v_k.data(), v_k.size())));
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    frame.columns.push_back(Series::flat_f64(v_w.data(), N, w_valid.data()));
    for (const bool mapped : {false, true}) {
        CAPTURE(mapped);
        auto collect = [&] {
            const Scalar at{dataframe::detail::expr_scalar_d(0.5)};
            if (mapped) {
                const LazyFrame plan =
                    frame.lazy()
                        .filter(expr_cmp(CmpOp::Lt, col(2), at))
                        .with_column("v2", col(1) + col(1))
                        .with_column("k2",
                                     expr_str_map(StrMapOp::Upper, col(0)))
                        .with_column("k3",
                                     expr_str_map(StrMapOp::Lower, col(0)))
                        .with_column("k4",
                                     expr_str_map(StrMapOp::Capitalize, col(0)))
                        .select({"k", "v2", "k2", "k3", "k4"});
                return dftracer::utils::default_runtime()
                    .submit(plan.collect())
                    .get();
            }
            dstd::Vector<GroupAgg> aggs;
            aggs.push_back(GroupAgg{Agg::Sum, "v", "sum_v"});
            const LazyFrame plan =
                frame.lazy()
                    .filter(expr_not(expr_cmp(CmpOp::Ge, col(2), at)))
                    .group_by("k", std::move(aggs));
            return dftracer::utils::default_runtime()
                .submit(plan.collect())
                .get();
        };
        auto free = collect();
        REQUIRE(free.has_value());
        if (!mapped)
            REQUIRE(free->num_rows() == static_cast<std::int64_t>(KEYS));
        for (Series& c : free->columns) c = c.materialize();
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t base = memory::detail::backed_total();
        std::size_t refused = 0;
        std::size_t folded = 0;
        for (std::size_t room = std::size_t{16} << 20;
             room <= (std::size_t{1} << 30); room += std::size_t{32} << 20) {
            if (folded == FOLDS_PAST) break;
            CAPTURE(room);
            memory::Config capped;
            capped.hard_cap = base + room;
            capped.budget = capped.hard_cap;
            memory::configure(capped);
            auto tight = collect();
            memory::configure(memory::Config{});
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                ++refused;
                continue;
            }
            ++folded;
            if (!mapped) {
                CHECK(same_to_rounding(*tight, *free));
                continue;
            }
            REQUIRE(tight->num_rows() == free->num_rows());
            for (std::size_t c = 0; c < free->columns.size(); ++c)
                CHECK(same_bits(tight->columns[c].materialize(),
                                free->columns[c]));
        }
        // The group by streams when the whole frame has no room;
        // the mapped columns are the result itself, which has to fit.
        if (mapped) CHECK(refused > 0);
        CHECK(folded > 0);
    }
}

TEST_CASE("integer means of many groups give way under a hard cap") {
    // The drivers' tables are admitted with the rest of the fold. Narrow
    // columns keep the frame, and so the cap's reserve, small next to those
    // tables.
    constexpr std::int64_t N = std::int64_t{1} << 24;
    constexpr std::int32_t KEYS = 60000;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    {
        dstd::Vector<std::int32_t> v_k(static_cast<std::size_t>(N));
        dstd::Vector<std::int8_t> v_v(static_cast<std::size_t>(N));
        std::uint64_t s = 5;
        for (std::int64_t r = 0; r < N; ++r) {
            s = s * 6364136223846793005ULL + 1442695040888963407ULL;
            const auto i = static_cast<std::size_t>(r);
            v_k[i] = static_cast<std::int32_t>((s >> 33) % KEYS);
            v_v[i] = static_cast<std::int8_t>((s >> 11) % 100);
        }
        frame.columns.push_back(Series::flat(TypeId::Int32, v_k.data(), N));
        frame.columns.push_back(Series::flat(TypeId::Int8, v_v.data(), N));
    }
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Mean, "v", "mean_v"}};
    auto free = frame.group_by("k", aggs);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == KEYS);
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    const std::size_t step = std::size_t{4} << 20;
    for (std::size_t room = (std::size_t{1} << 20) + first_step() * step;
         room <= (std::size_t{256} << 20) && folded == 0;
         room += SWEEPS * step) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, "k", aggs);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), *free);
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(),
                            free->columns[c].materialize()));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a group by of many long text keys admits their copy first") {
    // Each key holds two rows, so the output gathers every other row's
    // text, more than the reserve the cap keeps for plain allocations and
    // more than the routes' bound a row.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::size_t KEY_BYTES = 1024;
    dstd::String text(static_cast<std::size_t>(N) * KEY_BYTES, 'k');
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_i(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = text.data() + i * KEY_BYTES;
        for (std::int64_t d = r / 2, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_k[i] = dstd::StringView(at, KEY_BYTES);
        v_v[i] = static_cast<double>(r % 97);
        v_i[i] = r % 97;
    }
    const Series plain = Series::strings(
        dstd::Span<const dstd::StringView>(v_k.data(), v_k.size()));
    text = dstd::String{};
    // Keys as plain text, as wide-offset text and dictionary coded; a float
    // sum takes the route by group ids, an integer sum the drivers.
    for (const int coding : {0, 1, 2}) {
        CAPTURE(coding);
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v", "i"});
        frame.columns.push_back(coding == 0   ? plain.share()
                                : coding == 1 ? plain.cast(TypeId::LargeString)
                                              : plain.dictionary_encode());
        frame.columns.push_back(Series::flat_f64(v_v.data(), N));
        frame.columns.push_back(Series::flat_i64(v_i.data(), N));
        for (const char* value : {"v", "i"}) {
            CAPTURE(value);
            const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, value, "sum"}};
            auto free = frame.group_by("k", aggs);
            REQUIRE(free.has_value());
            REQUIRE(free->num_rows() == N / 2);
            memory::detail::trim(memory::detail::Mode::All);
            const std::size_t base = memory::detail::backed_total();
            std::size_t refused = 0;
            std::size_t folded = 0;
            for (std::size_t room = std::size_t{16} << 20;
                 room <= (std::size_t{2} << 30);
                 room += std::size_t{64} << 20) {
                if (folded == FOLDS_PAST) break;
                CAPTURE(room);
                memory::Config capped;
                capped.hard_cap = base + room;
                capped.budget = capped.hard_cap;
                memory::configure(capped);
                Tight run = run_tight(frame, "k", aggs);
                memory::configure(memory::Config{});
                auto tight = in_memory(std::move(run), *free);
                if (!tight) {
                    CHECK(tight.error().condition() ==
                          dstd::Condition::OutOfMemory);
                    ++refused;
                    continue;
                }
                ++folded;
                REQUIRE(tight->num_rows() == free->num_rows());
                for (std::size_t c = 0; c < free->columns.size(); ++c)
                    CHECK(same_bits(tight->columns[c].materialize(),
                                    free->columns[c].materialize()));
            }
            CHECK(refused > 0);
            CHECK(folded > 0);
        }
    }
}

TEST_CASE("a group by whose groups come late admits a group a row") {
    // The first rows show each key twice, so a probe foresees a few
    // thousand groups; every later row is a new key. The route is admitted
    // at a group a row and its keys' text, not at what a probe foresees: a
    // cap refuses or the group by folds.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t PAIRED = std::int64_t{1} << 14;
    constexpr std::size_t KEY_BYTES = 48;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::String text(static_cast<std::size_t>(N) * KEY_BYTES, 'k');
    dstd::Vector<dstd::StringView> v_s(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        const std::int64_t key = r < PAIRED ? r / 2 : r;
        v_k[i] = key;
        v_v[i] = static_cast<double>(r % 101) * 0.25;
        char* at = text.data() + i * KEY_BYTES;
        for (std::int64_t d = key, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_s[i] = dstd::StringView(at, KEY_BYTES);
    }
    for (const bool text_key : {false, true}) {
        CAPTURE(text_key);
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(
            text_key ? Series::strings(dstd::Span<const dstd::StringView>(
                           v_s.data(), v_s.size()))
                     : Series::flat_i64(v_k.data(), N));
        frame.columns.push_back(Series::flat_f64(v_v.data(), N));
        const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "v", "sum_v"},
                                          GroupAgg{Agg::Mean, "v", "mean_v"}};
        auto free = frame.group_by("k", aggs);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == N - PAIRED / 2);
        for (Series& c : free->columns) c = c.materialize();
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t base = memory::detail::backed_total();
        std::size_t refused = 0;
        std::size_t folded = 0;
        for (std::size_t room = std::size_t{8} << 20;
             room <= (std::size_t{1} << 30); room += std::size_t{16} << 20) {
            if (folded == FOLDS_PAST) break;
            CAPTURE(room);
            memory::Config capped;
            capped.hard_cap = base + room;
            capped.budget = capped.hard_cap;
            memory::configure(capped);
            Tight run = run_tight(frame, "k", aggs);
            memory::configure(memory::Config{});
            auto tight = in_memory(std::move(run), *free);
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                ++refused;
                continue;
            }
            ++folded;
            REQUIRE(tight->num_rows() == free->num_rows());
            for (std::size_t c = 0; c < free->columns.size(); ++c)
                CHECK(same_bits(tight->columns[c].materialize(),
                                free->columns[c]));
        }
        CHECK(refused > 0);
        CHECK(folded > 0);
    }
}

TEST_CASE("a group by of long text keys under a selection admits the gather") {
    // A null dropped from the keys leaves a selection, which the group by
    // gathers whole before it groups: more text than the reserve the cap
    // keeps for plain allocations.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::size_t KEY_BYTES = 1024;
    dstd::String text(static_cast<std::size_t>(N) * KEY_BYTES, 'k');
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = text.data() + i * KEY_BYTES;
        for (std::int64_t d = r / 2, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_k[i] = dstd::StringView(at, KEY_BYTES);
    }
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(N + 7) / 8, 0xff);
    valid[0] = 0xfe;
    const Series keys = Series::strings(dstd::Span<const dstd::StringView>(
                                            v_k.data(), v_k.size()),
                                        valid.data())
                            .drop_nulls();
    REQUIRE(keys.encoding() == Encoding::Selection);
    text = dstd::String{};
    dstd::Vector<std::int64_t> v_i(static_cast<std::size_t>(N - 1));
    for (std::int64_t r = 0; r < N - 1; ++r)
        v_i[static_cast<std::size_t>(r)] = r % 97;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "i"});
    frame.columns.push_back(keys.share());
    frame.columns.push_back(Series::flat_i64(v_i.data(), N - 1));
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "i", "sum"}};
    auto free = frame.group_by("k", aggs);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N / 2);
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{16} << 20;
         room <= (std::size_t{3} << 30); room += std::size_t{64} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, "k", aggs);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), *free);
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(),
                            free->columns[c].materialize()));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a group by of a large text dictionary admits each row's value") {
    // A LargeString dictionary of a few long values over many rows. As a key
    // the group by keeps it by reference and folds in far less room than its
    // rows' text. As a value it is expanded to one value a row, a window of
    // rows at a time when the whole copy is refused.
    constexpr std::int64_t N = std::int64_t{1} << 16;
    constexpr std::int64_t VALUES = 16;
    constexpr std::size_t KEY_BYTES = std::size_t{4} << 10;
    dstd::String text(static_cast<std::size_t>(VALUES) * KEY_BYTES, 'k');
    for (std::int64_t d = 0; d < VALUES; ++d)
        text[static_cast<std::size_t>(d) * KEY_BYTES] =
            static_cast<char>('a' + d);
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_i(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = dstd::StringView(
            text.data() + static_cast<std::size_t>(r % VALUES) * KEY_BYTES,
            KEY_BYTES);
        v_i[i] = r % 97;
    }
    for (int shape = 0; shape < 2; ++shape) {
        CAPTURE(shape);
        const dstd::Span<const dstd::StringView> rows(v_k.data(), v_k.size());
        const Series dict =
            Series::strings(rows).cast(TypeId::LargeString).dictionary_encode();
        REQUIRE(dict.encoding() == Encoding::Dictionary);
        REQUIRE(dict.type() == TypeId::LargeString);
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "i"});
        frame.columns.push_back(dict.share());
        frame.columns.push_back(Series::flat_i64(v_i.data(), N));
        const dstd::Vector<GroupAgg> aggs =
            shape == 1
                ? dstd::Vector<GroupAgg>{GroupAgg{Agg::Last, "k", "last"}}
                : dstd::Vector<GroupAgg>{GroupAgg{Agg::Sum, "i", "sum"}};
        const char* by = shape == 1 ? "i" : "k";
        auto free = frame.group_by(by, aggs);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == (shape == 1 ? 97 : VALUES));
        {
            // The same groups as the key written out a row at a time.
            DataFrame plain;
            plain.names = frame.names;
            plain.columns.push_back(frame.columns[0].materialize());
            plain.columns.push_back(frame.columns[1].share());
            REQUIRE(plain.columns[0].encoding() == Encoding::Flat);
            auto want = plain.group_by(by, aggs);
            REQUIRE(want.has_value());
            REQUIRE(want->num_rows() == free->num_rows());
            for (std::size_t c = 0; c < free->columns.size(); ++c)
                CHECK(same_bits(want->columns[c].materialize(),
                                free->columns[c].materialize()));
        }
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t base = memory::detail::backed_total();
        std::size_t folded = 0;
        std::size_t first_fold = 0;
        for (std::size_t room = std::size_t{16} << 20;
             room <= (std::size_t{2} << 30); room += std::size_t{64} << 20) {
            if (folded == FOLDS_PAST) break;
            CAPTURE(room);
            memory::Config capped;
            capped.hard_cap = base + room;
            capped.budget = capped.hard_cap;
            memory::configure(capped);
            Tight run = run_tight(frame, by, aggs);
            memory::configure(memory::Config{});
            auto tight = in_memory(std::move(run), *free);
            if (!tight) {
                CHECK(tight.error().condition() ==
                      dstd::Condition::OutOfMemory);
                continue;
            }
            if (first_fold == 0) first_fold = room;
            ++folded;
            REQUIRE(tight->num_rows() == free->num_rows());
            for (std::size_t c = 0; c < free->columns.size(); ++c)
                CHECK(same_bits(tight->columns[c].materialize(),
                                free->columns[c].materialize()));
        }
        // Both fold in far less room than the rows' text.
        CHECK(first_fold != 0);
        CHECK(first_fold < static_cast<std::size_t>(N) * KEY_BYTES / 2);
    }
}

namespace {
// A String key of 8 digits, `groups` distinct over `n` rows.
Series digit_keys(std::int64_t n, std::int64_t groups, dstd::String& text) {
    text.assign(static_cast<std::size_t>(n) * 8, '0');
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(n));
    for (std::int64_t r = 0; r < n; ++r) {
        char* at = text.data() + static_cast<std::size_t>(r) * 8;
        for (std::int64_t d = r % groups, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_k[static_cast<std::size_t>(r)] = dstd::StringView(at, 8);
    }
    return Series::strings(
        dstd::Span<const dstd::StringView>(v_k.data(), v_k.size()));
}

// Groups `frame` by "k" under hard caps from 16 MiB to `most` over the heap
// in use: each run refuses cleanly or matches the uncapped result, and at
// least one of each happens.
void sweep_caps(const DataFrame& frame, dstd::Span<const GroupAgg> aggs,
                const DataFrame& want,
                std::size_t most = std::size_t{2} << 30) {
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{16} << 20; room <= most;
         room += std::size_t{128} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, "k", aggs);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), want);
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == want.num_rows());
        for (std::size_t c = 0; c < want.columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(),
                            want.columns[c].materialize()));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}
}  // namespace

TEST_CASE("a text key over a large text dictionary value admits the value") {
    // Past the lanes' size the group by of a text key takes the packed or the
    // by-key route. Each reads a value FLAT, so the dictionary value is
    // expanded to one value a row, nulls kept, and admitted first; so are
    // the copies a group keeps for first, last and set union, up to one a
    // row when every key is new.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t VALUES = 16;
    constexpr std::size_t VALUE_BYTES = 256;
    dstd::String text(static_cast<std::size_t>(VALUES) * VALUE_BYTES, 'v');
    for (std::int64_t d = 0; d < VALUES; ++d)
        text[static_cast<std::size_t>(d) * VALUE_BYTES] =
            static_cast<char>('a' + d);
    dstd::Vector<dstd::StringView> v_v(static_cast<std::size_t>(N));
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(N + 7) / 8, 0);
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_v[i] = dstd::StringView(
            text.data() +
                static_cast<std::size_t>(r * 7 % VALUES) * VALUE_BYTES,
            VALUE_BYTES);
        if (r % 7 != 3)
            valid[i / 8] |= static_cast<std::uint8_t>(1u << (i % 8));
    }
    const Series narrow = Series::strings(
        dstd::Span<const dstd::StringView>(v_v.data(), v_v.size()),
        valid.data());
    const Series values = narrow.cast(TypeId::LargeString).dictionary_encode();
    // Set union takes String, not LargeString.
    const Series codes = narrow.dictionary_encode();
    REQUIRE(values.encoding() == Encoding::Dictionary);
    REQUIRE(values.type() == TypeId::LargeString);
    const dstd::Vector<GroupAgg> ends{GroupAgg{Agg::First, "v", "first"},
                                      GroupAgg{Agg::Last, "v", "last"}};
    const dstd::Vector<GroupAgg> sets{GroupAgg{Agg::SetUnion, "s", "set"}};
    for (const std::int64_t groups :
         {std::int64_t{1} << 10, std::int64_t{1} << 18, N}) {
        CAPTURE(groups);
        dstd::String key_text;
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v", "s"});
        frame.columns.push_back(digit_keys(N, groups, key_text));
        frame.columns.push_back(values.share());
        frame.columns.push_back(codes.share());
        // Text has no maximum here, LargeString as String.
        const dstd::Vector<GroupAgg> most{GroupAgg{Agg::Max, "v", "max"}};
        auto refused_max = frame.group_by("k", most);
        REQUIRE_FALSE(refused_max.has_value());
        CHECK(refused_max.error().condition() ==
              dstd::Condition::InvalidArgument);
        for (const dstd::Vector<GroupAgg>* aggs : {&ends, &sets}) {
            auto free = frame.group_by("k", *aggs);
            REQUIRE(free.has_value());
            REQUIRE(free->num_rows() == groups);
            // First and last keep the value's own type.
            if (aggs == &ends)
                for (std::size_t c = 1; c < free->columns.size(); ++c)
                    CHECK(free->columns[c].type() == TypeId::LargeString);
            {
                // The same groups as the value written out a row at a time.
                DataFrame plain;
                plain.names = frame.names;
                plain.columns.push_back(frame.columns[0].share());
                plain.columns.push_back(values.materialize());
                plain.columns.push_back(codes.materialize());
                auto want = plain.group_by("k", *aggs);
                REQUIRE(want.has_value());
                for (std::size_t c = 0; c < free->columns.size(); ++c)
                    CHECK(same_bits(want->columns[c].materialize(),
                                    free->columns[c].materialize()));
            }
            sweep_caps(frame, *aggs, *free, std::size_t{3} << 30);
        }
    }
}

TEST_CASE("a set union of large numbers admits their decimal text") {
    // A group keeps each number of a set union or a sorted list as its
    // decimal text, about 300 bytes for a value near 1e300.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r)
        v_v[static_cast<std::size_t>(r)] = 1e300 * static_cast<double>(r + 1);
    const dstd::Vector<GroupAgg> sets{
        GroupAgg{Agg::SetUnion, "v", "set"},
        GroupAgg{Agg::ListSorted, "v", "list", 0.0, "v"}};
    for (const std::int64_t groups : {std::int64_t{1} << 10, N}) {
        CAPTURE(groups);
        dstd::String key_text;
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(digit_keys(N, groups, key_text));
        frame.columns.push_back(Series::flat_f64(v_v.data(), N));
        auto free = frame.group_by("k", sets);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == groups);
        sweep_caps(frame, sets, *free, std::size_t{3} << 30);
    }
}

TEST_CASE("a set union of a list admits each element's text") {
    // A set union of a list keeps each element, not each row: few rows of
    // long lists of long text keep far more than one value a row.
    constexpr std::int64_t N = std::int64_t{1} << 15;
    constexpr std::int64_t ELEMS = 16;
    constexpr std::size_t ELEM_BYTES = 256;
    const auto count = static_cast<std::size_t>(N * ELEMS);
    dstd::String text(count * ELEM_BYTES, 'e');
    dstd::Vector<dstd::StringView> e_v(count);
    for (std::size_t i = 0; i < count; ++i) {
        char* at = text.data() + i * ELEM_BYTES;
        for (std::size_t d = i, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        e_v[i] = dstd::StringView(at, ELEM_BYTES);
    }
    dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(N) + 1);
    for (std::size_t r = 0; r < offsets.size(); ++r)
        offsets[r] = static_cast<std::int32_t>(r * ELEMS);
    const dstd::Vector<GroupAgg> sets{GroupAgg{Agg::SetUnion, "v", "set"}};
    for (const std::int64_t groups : {std::int64_t{1} << 10, N}) {
        CAPTURE(groups);
        dstd::String key_text;
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(digit_keys(N, groups, key_text));
        frame.columns.push_back(Series::list(
            dstd::Span<const std::int32_t>(offsets.data(), offsets.size()),
            Series::strings(
                dstd::Span<const dstd::StringView>(e_v.data(), e_v.size()))));
        auto free = frame.group_by("k", sets);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == groups);
        sweep_caps(frame, sets, *free, std::size_t{3} << 30);
    }
}

TEST_CASE("a chunked text value admits each row window it gathers") {
    // The chunks end inside the fold's row windows, so a window that spans two
    // chunks is gathered into one flat column: a window of long text rows,
    // one a worker at once, each admitted first.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t CHUNK = 40000;
    constexpr std::size_t VALUE_BYTES = 512;
    dstd::String text(static_cast<std::size_t>(N) * VALUE_BYTES, 'v');
    dstd::Vector<dstd::StringView> v_v(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = text.data() + i * VALUE_BYTES;
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_v[i] = dstd::StringView(at, VALUE_BYTES);
        v_k[i] = r % 1000;
    }
    dstd::Vector<Series> parts;
    for (std::int64_t b = 0; b < N; b += CHUNK) {
        const std::int64_t len = std::min(CHUNK, N - b);
        parts.push_back(Series::strings(dstd::Span<const dstd::StringView>(
            v_v.data() + b, static_cast<std::size_t>(len))));
    }
    const Series values = dftu_utils_test::ok(chunked_column(std::move(parts)));
    REQUIRE(values.encoding() == Encoding::Chunked);
    text = dstd::String{};
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(values.share());
    const dstd::Vector<GroupAgg> last{GroupAgg{Agg::Last, "v", "last"}};
    // A count keeps no text, so the windows are most of what a fold holds.
    const dstd::Vector<GroupAgg> count{GroupAgg{Agg::Count, "v", "n"}};
    for (const dstd::Vector<GroupAgg>* aggs : {&last, &count}) {
        auto free = frame.group_by("k", *aggs);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == 1000);
        {
            DataFrame plain;
            plain.names = frame.names;
            plain.columns.push_back(frame.columns[0].share());
            plain.columns.push_back(values.materialize());
            auto want = plain.group_by("k", *aggs);
            REQUIRE(want.has_value());
            for (std::size_t c = 0; c < free->columns.size(); ++c)
                CHECK(same_bits(want->columns[c], free->columns[c]));
        }
        sweep_caps(frame, *aggs, *free, std::size_t{3} << 30);
    }
}

TEST_CASE("binary has no maximum and keeps its type in first and last") {
    const dstd::Vector<dstd::StringView> rows{"b", "a", "c", "d"};
    const std::int64_t keys[] = {0, 0, 1, 1};
    for (const TypeId type : {TypeId::Binary, TypeId::LargeBinary}) {
        CAPTURE(static_cast<int>(type));
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(Series::flat_i64(keys, 4));
        frame.columns.push_back(
            Series::strings(
                dstd::Span<const dstd::StringView>(rows.data(), rows.size()))
                .cast(TypeId::Binary)
                .cast(type));
        REQUIRE(frame.columns[1].valid());
        REQUIRE(frame.columns[1].type() == type);
        const dstd::Vector<GroupAgg> most{GroupAgg{Agg::Max, "v", "max"}};
        auto refused = frame.group_by("k", most);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().condition() == dstd::Condition::InvalidArgument);
        const dstd::Vector<GroupAgg> ends{GroupAgg{Agg::First, "v", "first"},
                                          GroupAgg{Agg::Last, "v", "last"}};
        auto got = frame.group_by("k", ends);
        REQUIRE(got.has_value());
        REQUIRE(got->num_rows() == 2);
        for (std::size_t c = 1; c <= 2; ++c)
            CHECK(got->columns[c].type() == type);
        CHECK(got->columns[1].string_at(0) == "b");
        CHECK(got->columns[1].string_at(1) == "c");
        CHECK(got->columns[2].string_at(0) == "a");
        CHECK(got->columns[2].string_at(1) == "d");
    }
}

TEST_CASE("a large text dictionary next to another key admits each row") {
    // With a second key a dictionary value can head a group a row, so its
    // groups copy a row's text each, not its few values once.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::int64_t VALUES = 16;
    constexpr std::size_t KEY_BYTES = 1024;
    dstd::String text(static_cast<std::size_t>(VALUES) * KEY_BYTES, 'k');
    for (std::int64_t d = 0; d < VALUES; ++d)
        text[static_cast<std::size_t>(d) * KEY_BYTES] =
            static_cast<char>('a' + d);
    dstd::Vector<dstd::StringView> v_k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_j(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_k[i] = dstd::StringView(
            text.data() + static_cast<std::size_t>(r % VALUES) * KEY_BYTES,
            KEY_BYTES);
        v_j[i] = r;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "j"});
    frame.columns.push_back(Series::strings(dstd::Span<const dstd::StringView>(
                                                v_k.data(), v_k.size()))
                                .cast(TypeId::LargeString)
                                .dictionary_encode());
    frame.columns.push_back(Series::flat_i64(v_j.data(), N));
    REQUIRE(frame.columns[0].encoding() == Encoding::Dictionary);
    const dstd::Vector<dstd::String> by{"k", "j"};
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Count, "j", "n"}};
    auto free = frame.group_by(by, aggs);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{16} << 20;
         room <= (std::size_t{2} << 30); room += std::size_t{128} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, by, aggs);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), *free, 2);
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c], free->columns[c]));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a text view key next to another key admits each row's text") {
    // Every view points at one shared kilobyte, so the column holds little,
    // but a group a row writes each row's text out in full.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::int32_t KEY_BYTES = 1024;
    dstd::String blob(static_cast<std::size_t>(KEY_BYTES), 'k');
    dstd::Vector<std::uint8_t> views(static_cast<std::size_t>(N) * 16, 0);
    dstd::Vector<std::int64_t> v_j(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        std::uint8_t* view = views.data() + static_cast<std::size_t>(r) * 16;
        const std::int32_t size = KEY_BYTES;
        const std::int32_t buffer = 0;
        const std::int32_t offset = 0;
        std::memcpy(view, &size, 4);
        std::memcpy(view + 4, blob.data(), 4);
        std::memcpy(view + 8, &buffer, 4);
        std::memcpy(view + 12, &offset, 4);
        v_j[static_cast<std::size_t>(r)] = r;
    }
    const void* buffers[1] = {blob.data()};
    const std::int64_t sizes[1] = {KEY_BYTES};
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "j"});
    frame.columns.push_back(Series{dftu_series_new_string_view(
        static_cast<dftu_dtype>(TypeId::String), views.data(), N, nullptr,
        buffers, sizes, 1, nullptr, nullptr)});
    frame.columns.push_back(Series::flat_i64(v_j.data(), N));
    REQUIRE(frame.columns[0].encoding() == Encoding::View);
    const dstd::Vector<dstd::String> by{"k", "j"};
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Count, "j", "n"}};
    auto free = frame.group_by(by, aggs);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{16} << 20;
         room <= (std::size_t{2} << 30); room += std::size_t{64} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, by, aggs);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), *free, 2);
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c], free->columns[c]));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE("a computed text value or key admits its text") {
    // A concat has no size before it runs: the text a last keeps of it, a
    // group a row, a concat key made whole, a concat that only feeds a length
    // (by an integer and a text key), and a concat whose rows grow past the
    // ones a probe saw, each past the heap's spare room. N rows are past the
    // rows the lanes take, so the by-key driver evaluates first; the first
    // LANE_ROWS rows go to the lanes, which evaluate first there.
    constexpr std::int64_t N = (std::int64_t{1} << 18) + 1000;
    constexpr std::int64_t LANE_ROWS = std::int64_t{1} << 18;
    constexpr std::size_t PART_BYTES = 256;
    constexpr std::int64_t SHORT_ROWS = 4096;
    constexpr std::int64_t LONG_ROWS = std::int64_t{1} << 16;
    constexpr std::size_t SHORT_BYTES = 8;
    constexpr std::size_t LONG_BYTES = 2048;
    dstd::String text(static_cast<std::size_t>(LONG_ROWS) * LONG_BYTES, 't');
    for (std::int64_t r = 0; r < LONG_ROWS; ++r)
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            text[static_cast<std::size_t>(r) * LONG_BYTES +
                 static_cast<std::size_t>(j)] = static_cast<char>('0' + d % 10);
    // a: 256 bytes a row; grows: short, then long rows in the first window
    // only; wide: long rows in the first window only.
    dstd::Vector<dstd::StringView> v_a(static_cast<std::size_t>(N));
    dstd::Vector<dstd::StringView> v_grows(static_cast<std::size_t>(N));
    dstd::Vector<dstd::StringView> v_wide(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    dstd::String small(static_cast<std::size_t>(N) * PART_BYTES, 's');
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = small.data() + i * PART_BYTES;
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_a[i] = dstd::StringView(at, PART_BYTES);
        const char* in_long =
            text.data() + static_cast<std::size_t>(r % LONG_ROWS) * LONG_BYTES;
        const bool long_row = r < LONG_ROWS;
        v_grows[i] = dstd::StringView(
            in_long, long_row && r >= SHORT_ROWS ? LONG_BYTES : SHORT_BYTES);
        v_wide[i] =
            dstd::StringView(in_long, long_row ? LONG_BYTES : SHORT_BYTES);
        v_k[i] = r;
    }
    auto strings = [](dstd::Span<const dstd::StringView> v) {
        return Series::strings(v);
    };
    const Series k = Series::flat_i64(v_k.data(), N);
    const Series a = strings(v_a);
    const Series grows = strings(v_grows);
    const Series wide = strings(v_wide);
    text = dstd::String{};
    small = dstd::String{};

    auto twice = [](std::int32_t c) {
        return expr_concat(dstd::Vector<Expr>{col(c), col(c)});
    };
    const dstd::Vector<dstd::String> names{"k"};
    struct Case {
        const char* name;
        dstd::Vector<Expr> keys;
        dstd::Vector<AggExprSpec> specs;
    };
    const dstd::Vector<Case> cases{
        {"last of a concat",
         {col(0)},
         {AggExprSpec{AggOp::Last, twice(1), "v"}}},
        {"a concat key", {twice(1)}, {agg_count("n")}},
        {"last of a concat that grows",
         {col(0)},
         {AggExprSpec{AggOp::Last, twice(2), "v"}}},
        {"the length of a wide concat",
         {col(0)},
         {agg_sum(expr_str_size(twice(3), false), "n")}},
        {"the length of a wide concat by a text key",
         {col(1)},
         {agg_sum(expr_str_size(twice(3), false), "n")}},
    };
    for (const std::int64_t rows : {N, LANE_ROWS})
        for (const Case& c : cases) {
            CAPTURE(rows);
            CAPTURE(c.name);
            const Series k_rows = k.slice(0, rows);
            const Series a_rows = a.slice(0, rows);
            const Series grows_rows = grows.slice(0, rows);
            const Series wide_rows = wide.slice(0, rows);
            const dstd::Vector<const Series*> inputs{&k_rows, &a_rows,
                                                     &grows_rows, &wide_rows};
            auto run = [&] {
                return group_agg_expr(c.keys, c.specs, inputs, names);
            };
            auto free = run();
            REQUIRE(free.has_value());
            REQUIRE(free->num_rows() == rows);
            memory::detail::trim(memory::detail::Mode::All);
            const std::size_t base = memory::detail::backed_total();
            std::size_t refused = 0;
            std::size_t folded = 0;
            for (std::size_t room = std::size_t{16} << 20;
                 room <= (std::size_t{2} << 30);
                 room = next_room(room, std::size_t{64} << 20,
                                  std::size_t{2} << 30)) {
                if (folded == FOLDS_PAST) break;
                CAPTURE(room);
                memory::Config capped;
                capped.hard_cap = base + room;
                capped.budget = capped.hard_cap;
                memory::configure(capped);
                Tight done = note_disk(run);
                memory::configure(memory::Config{});
                auto tight = in_memory(std::move(done), *free);
                if (!tight) {
                    CHECK(tight.error().condition() ==
                          dstd::Condition::OutOfMemory);
                    ++refused;
                    continue;
                }
                ++folded;
                REQUIRE(tight->num_rows() == free->num_rows());
                for (std::size_t col_at = 0; col_at < free->columns.size();
                     ++col_at)
                    CHECK(same_bits(tight->columns[col_at].materialize(),
                                    free->columns[col_at].materialize()));
            }
            CHECK(refused > 0);
            CHECK(folded > 0);
        }
}

TEST_CASE("a set union of a chunked list admits each element's text") {
    // Each part of a chunked list counts its own elements.
    constexpr std::int64_t N = std::int64_t{1} << 15;
    constexpr std::int64_t ELEMS = 16;
    constexpr std::size_t ELEM_BYTES = 256;
    constexpr std::int64_t PART = 5000;
    const auto count = static_cast<std::size_t>(N * ELEMS);
    dstd::String text(count * ELEM_BYTES, 'e');
    dstd::Vector<dstd::StringView> e_v(count);
    for (std::size_t i = 0; i < count; ++i) {
        char* at = text.data() + i * ELEM_BYTES;
        for (std::size_t d = i, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        e_v[i] = dstd::StringView(at, ELEM_BYTES);
    }
    dstd::Vector<Series> parts;
    for (std::int64_t b = 0; b < N; b += PART) {
        const std::int64_t rows = std::min(PART, N - b);
        dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(rows) + 1);
        for (std::size_t r = 0; r < offsets.size(); ++r)
            offsets[r] = static_cast<std::int32_t>(r * ELEMS);
        parts.push_back(Series::list(
            dstd::Span<const std::int32_t>(offsets.data(), offsets.size()),
            Series::strings(dstd::Span<const dstd::StringView>(
                e_v.data() + b * ELEMS,
                static_cast<std::size_t>(rows * ELEMS)))));
    }
    text = dstd::String{};
    const Series lists = dftu_utils_test::ok(chunked_column(std::move(parts)));
    REQUIRE(lists.encoding() == Encoding::Chunked);
    const dstd::Vector<GroupAgg> sets{GroupAgg{Agg::SetUnion, "v", "set"}};
    for (const std::int64_t groups : {std::int64_t{1} << 10, N}) {
        CAPTURE(groups);
        dstd::String key_text;
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k", "v"});
        frame.columns.push_back(digit_keys(N, groups, key_text));
        frame.columns.push_back(lists.share());
        auto free = frame.group_by("k", sets);
        REQUIRE(free.has_value());
        REQUIRE(free->num_rows() == groups);
        sweep_caps(frame, sets, *free, std::size_t{3} << 30);
    }
}

TEST_CASE("a lazy filter that casts numbers to text admits the text first") {
    // Each float becomes text of a dozen or more bytes, so the new column
    // passes the reserve the cap keeps for plain allocations.
    constexpr std::int64_t N = std::int64_t{1} << 23;
    dstd::Vector<double> v_v(static_cast<std::size_t>(N));
    dstd::Vector<double> v_w(static_cast<std::size_t>(N));
    std::uint64_t s = 9;
    for (std::int64_t r = 0; r < N; ++r) {
        s = s * 6364136223846793005ULL + 1442695040888963407ULL;
        v_v[static_cast<std::size_t>(r)] =
            static_cast<double>(s >> 11) * 0x1p-53;
        v_w[static_cast<std::size_t>(r)] =
            static_cast<double>((s >> 7) & 0xffff) / 65536.0;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"v", "w"});
    frame.columns.push_back(Series::flat_f64(v_v.data(), N));
    frame.columns.push_back(Series::flat_f64(v_w.data(), N));
    auto collect = [&] {
        const Scalar at{dataframe::detail::expr_scalar_d(0.9)};
        const LazyFrame plan =
            frame.lazy()
                .filter(expr_cmp(CmpOp::Lt, col(1), at))
                .with_column("s", expr_cast(TypeId::String, col(0)))
                .select({"s"});
        return dftracer::utils::default_runtime().submit(plan.collect()).get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{16} << 20;
         room <= (std::size_t{1} << 30); room += std::size_t{32} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = collect();
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(), free->columns[c]));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

namespace {
// Groups by computed `keys` under hard caps from 16 MiB to `most` over the
// heap in use, as sweep_caps does. With more `sweeps` than one it takes every
// `sweeps`-th step from step `first` on, up to its first fold.
void sweep_expr_caps(dstd::Span<const Expr> keys,
                     dstd::Span<const AggExprSpec> specs,
                     dstd::Span<const Series* const> inputs,
                     dstd::Span<const dstd::String> names,
                     std::size_t most = std::size_t{2} << 30,
                     std::size_t first = 0, std::size_t sweeps = 1) {
    const std::size_t folds = sweeps == 1 ? FOLDS_PAST : 1;
    constexpr std::size_t STEP = std::size_t{64} << 20;
    // The sweeps that miss the last step up to `most` go on to the next one.
    most += (sweeps - 1) * STEP;
    const auto run = [&] { return group_agg_expr(keys, specs, inputs, names); };
    auto free = run();
    REQUIRE(free.has_value());
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = (std::size_t{16} << 20) + first * STEP;
         room <= most && folded < folds;
         room = sweeps == 1 ? next_room(room, STEP, most)
                            : room + sweeps * STEP) {
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight done = note_disk(run);
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(done), *free, keys.size());
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(),
                            free->columns[c].materialize()));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}
}  // namespace

TEST_CASE("a computed op admits what its parameters make") {
    // A pad to a wide width makes rows far past the input's own: short rows
    // padded to 64 KiB, a quarter GiB in one window.
    constexpr std::int64_t N = 4096;
    constexpr std::int64_t WIDTH = std::int64_t{1} << 16;
    dstd::String text(static_cast<std::size_t>(N) * 8, 's');
    dstd::Vector<dstd::StringView> v_s(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_s[i] = dstd::StringView(text.data() + i * 8, 8);
        v_k[i] = r;
    }
    const Series k = Series::flat_i64(v_k.data(), N);
    const Series s = Series::strings(
        dstd::Span<const dstd::StringView>(v_s.data(), v_s.size()));
    const dstd::Vector<const Series*> inputs{&k, &s};
    const dstd::Vector<dstd::String> names{"k"};
    const Expr pad =
        expr_str_fn(StrFn::PadEnd, col(1), nullptr, "x", {}, WIDTH, 0);
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> specs{
        agg_sum(expr_str_size(pad, false), "n")};
    sweep_expr_caps(keys, specs, inputs, names);
}

TEST_CASE("a computed op over a dictionary admits the whole dictionary") {
    // A dictionary kernel maps every value of the dictionary, which a window
    // keeps whole: the first window's rows are short, but it lowers the long
    // values of the second window too.
    constexpr std::int64_t N = std::int64_t{1} << 17;
    constexpr std::size_t VALUE_BYTES = 4096;
    constexpr std::size_t SHORT_BYTES = 8;
    dstd::String text(static_cast<std::size_t>(N) * VALUE_BYTES, 'V');
    dstd::Vector<dstd::StringView> v_v(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = text.data() + i * VALUE_BYTES;
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_v[i] = dstd::StringView(at, r < N / 2 ? SHORT_BYTES : VALUE_BYTES);
        v_k[i] = r;
    }
    const Series k = Series::flat_i64(v_k.data(), N);
    const Series d = Series::strings(dstd::Span<const dstd::StringView>(
                                         v_v.data(), v_v.size()))
                         .dictionary_encode();
    REQUIRE(d.encoding() == Encoding::Dictionary);
    text = dstd::String{};
    const dstd::Vector<const Series*> inputs{&k, &d};
    const dstd::Vector<dstd::String> names{"k"};
    const dstd::Vector<Expr> keys{col(0)};
    dstd::Vector<AggExprSpec> specs;
    std::size_t first = 0;
    SUBCASE("the length of each value") {
        specs.push_back(agg_sum(expr_str_size(expr_lower(col(1)), false), "n"));
        first = first_step();
    }
    // A dictionary made flat.
    SUBCASE("the last value") {
        specs.push_back(AggExprSpec{AggOp::Last, expr_lower(col(1)), "v"});
        first = first_step();
    }
    REQUIRE(!specs.empty());
    sweep_expr_caps(keys, specs, inputs, names, std::size_t{3} << 30, first,
                    SWEEPS);
}

TEST_CASE("first of one text column under many names admits each output") {
    // Each first writes its own output column: four of one column keep four
    // copies of its text, not one.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::size_t VALUE_BYTES = 512;
    dstd::String text(static_cast<std::size_t>(N) * VALUE_BYTES, 'f');
    dstd::Vector<dstd::StringView> v_v(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        char* at = text.data() + i * VALUE_BYTES;
        for (std::int64_t d = r, j = 0; j < 8; d /= 10, ++j)
            at[j] = static_cast<char>('0' + d % 10);
        v_v[i] = dstd::StringView(at, VALUE_BYTES);
        v_k[i] = r;
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::strings(
        dstd::Span<const dstd::StringView>(v_v.data(), v_v.size())));
    text = dstd::String{};
    const dstd::Vector<GroupAgg> firsts{
        GroupAgg{Agg::First, "v", "f0"}, GroupAgg{Agg::First, "v", "f1"},
        GroupAgg{Agg::First, "v", "f2"}, GroupAgg{Agg::First, "v", "f3"}};
    auto free = frame.group_by("k", firsts);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    sweep_caps(frame, firsts, *free);
}

TEST_CASE("a set union of a list of short floats admits each element") {
    // A short float is a few bytes of text (0 to 31.5 here), but each element
    // a set keeps is its own string in its own slot.
    constexpr std::int64_t N = std::int64_t{1} << 15;
    constexpr std::int64_t ELEMS = 64;
    const auto count = static_cast<std::size_t>(N * ELEMS);
    dstd::Vector<double> e_v(count);
    for (std::size_t i = 0; i < count; ++i)
        e_v[i] = static_cast<double>(i % static_cast<std::size_t>(ELEMS)) / 2;
    dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(N) + 1);
    for (std::size_t r = 0; r < offsets.size(); ++r)
        offsets[r] = static_cast<std::int32_t>(r * ELEMS);
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) v_k[static_cast<std::size_t>(r)] = r;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "v"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series::list(
        dstd::Span<const std::int32_t>(offsets.data(), offsets.size()),
        Series::flat_f64(e_v.data(), static_cast<std::int64_t>(count))));
    const dstd::Vector<GroupAgg> sets{GroupAgg{Agg::SetUnion, "v", "set"}};
    auto free = frame.group_by("k", sets);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == N);
    sweep_caps(frame, sets, *free, std::size_t{3} << 30);
}

TEST_CASE("a computed op admits what each kernel makes") {
    // Each op makes far more than its rows' text, or reads far more: JSON
    // escapes a control byte as six, a list sum casts the whole list child
    // to eight bytes, a wrap expands a tab to eight spaces, and a list window
    // well above the column's average is copied whole.
    constexpr std::int64_t N = 4096;
    constexpr std::size_t ROW_BYTES = std::size_t{1} << 14;
    const dstd::Vector<std::int64_t> v_k = [&] {
        dstd::Vector<std::int64_t> v(static_cast<std::size_t>(N));
        for (std::int64_t r = 0; r < N; ++r) v[static_cast<std::size_t>(r)] = r;
        return v;
    }();
    const Series k = Series::flat_i64(v_k.data(), N);
    const dstd::Vector<dstd::String> names{"k"};
    const dstd::Vector<Expr> keys{col(0)};
    auto rows_of = [&](char fill, std::int64_t rows) {
        dstd::String text(static_cast<std::size_t>(rows) * ROW_BYTES, fill);
        dstd::Vector<dstd::StringView> v(static_cast<std::size_t>(rows));
        for (std::size_t i = 0; i < v.size(); ++i)
            v[i] = dstd::StringView(text.data() + i * ROW_BYTES, ROW_BYTES);
        return Series::strings(
            dstd::Span<const dstd::StringView>(v.data(), v.size()));
    };
    auto length_of = [](const Expr& e) {
        return dstd::Vector<AggExprSpec>{agg_sum(expr_str_size(e, false), "n")};
    };
    SUBCASE("json of control bytes") {
        const Series s = rows_of('\x01', N);
        const dstd::Vector<const Series*> inputs{&k, &s};
        sweep_expr_caps(keys, length_of(expr_convert(ConvertOp::Json, col(1))),
                        inputs, names, std::size_t{3} << 30);
    }
    SUBCASE("wrap of tabs") {
        // Each run writes eight times its input, which Valgrind runs too slowly
        // at the full size.
        const auto rows = static_cast<std::int64_t>(
            DFTRACER_UTILS_VALGRIND_SCALE_MIN(N, 8, 1));
        const Series s = rows_of('\t', rows);
        const Series some = k.slice(0, rows);
        const dstd::Vector<const Series*> inputs{&some, &s};
        const Expr wrap = expr_str_fn(StrFn::Wrap, col(1), nullptr, {}, {}, 80,
                                      DFTU_WRAP_EXPAND_TABS);
        const std::size_t first = first_step();
        // The bound allows a line a codepoint, as at width one.
        sweep_expr_caps(keys, length_of(wrap), inputs, names,
                        std::size_t{4} << 30, first, SWEEPS);
    }
    SUBCASE("translate by a table of one-character values") {
        // The table's size does not bound the output: each codepoint becomes
        // one value at most.
        const Series s = rows_of('a', N);
        const dstd::Vector<const Series*> inputs{&k, &s};
        dstd::String from;
        dstd::String to;
        for (char c = 'a'; c <= 'z'; ++c) {
            from.push_back(c);
            to.push_back('\x02');
            to.push_back(static_cast<char>(c - 'a' + 'A'));
        }
        const Expr tr =
            expr_str_fn(StrFn::Translate, col(1), nullptr, from, to, 0, 0);
        sweep_expr_caps(keys, length_of(tr), inputs, names);
    }
    SUBCASE("split and an empty replace") {
        // A long separator makes fewer parts, and an empty pattern replaces
        // nothing: both fit where their text does.
        const Series s = rows_of('a', N);
        const dstd::Vector<const Series*> inputs{&k, &s};
        const dstd::String sep(64, ',');
        const dstd::Vector<AggExprSpec> parts{
            agg_sum(expr_list_size(expr_str_fn(StrFn::Split, col(1), nullptr,
                                               sep, {}, -1, 0)),
                    "n")};
        sweep_expr_caps(keys, parts, inputs, names);
        // A one-byte separator at every byte: a part a byte, sized in two
        // passes, not a string each.
        // Just past a power of two of hits, so the hit vector doubles once
        // more than the parts need.
        constexpr std::size_t COMMA_ROW = ROW_BYTES + 1;
        dstd::String comma_text(static_cast<std::size_t>(N) * COMMA_ROW, ',');
        dstd::Vector<dstd::StringView> comma_rows(static_cast<std::size_t>(N));
        for (std::size_t i = 0; i < comma_rows.size(); ++i)
            comma_rows[i] =
                dstd::StringView(comma_text.data() + i * COMMA_ROW, COMMA_ROW);
        const Series commas =
            Series::strings(dstd::Span<const dstd::StringView>(
                comma_rows.data(), comma_rows.size()));
        const dstd::Vector<const Series*> comma_inputs{&k, &commas};
        const dstd::Vector<AggExprSpec> pieces{
            agg_sum(expr_list_size(expr_str_fn(StrFn::Split, col(1), nullptr,
                                               ",", {}, -1, 0)),
                    "n")};
        sweep_expr_caps(keys, pieces, comma_inputs, names,
                        std::size_t{3} << 30);
        sweep_expr_caps(keys,
                        length_of(expr_str_replace(
                            col(1), "", dstd::String(64, 'b'), true)),
                        inputs, names);
    }
    SUBCASE("findall of a pattern that matches at every byte") {
        constexpr std::size_t SHORT_ROW = 2048;
        dstd::String text(static_cast<std::size_t>(N) * SHORT_ROW, 'a');
        dstd::Vector<dstd::StringView> v(static_cast<std::size_t>(N));
        for (std::size_t i = 0; i < v.size(); ++i)
            v[i] = dstd::StringView(text.data() + i * SHORT_ROW, SHORT_ROW);
        const Series s = Series::strings(
            dstd::Span<const dstd::StringView>(v.data(), v.size()));
        const dstd::Vector<const Series*> inputs{&k, &s};
        const dstd::Vector<AggExprSpec> found{
            agg_sum(expr_list_size(expr_str_fn(StrFn::Findall, col(1), nullptr,
                                               "z*", {}, 0, 0)),
                    "n")};
        sweep_expr_caps(keys, found, inputs, names, std::size_t{3} << 30);
    }
    SUBCASE("is_in a large needle set") {
        constexpr std::size_t NEEDLES = std::size_t{1} << 23;
        constexpr std::size_t NEEDLE_BYTES = 32;
        dstd::String text(NEEDLES * NEEDLE_BYTES, 'n');
        dstd::Vector<dstd::StringView> v(NEEDLES);
        for (std::size_t i = 0; i < NEEDLES; ++i) {
            char* at = text.data() + i * NEEDLE_BYTES;
            for (std::size_t d = i, j = 0; j < 8; d /= 10, ++j)
                at[j] = static_cast<char>('0' + d % 10);
            v[i] = dstd::StringView(at, NEEDLE_BYTES);
        }
        const Series needles = Series::strings(
            dstd::Span<const dstd::StringView>(v.data(), v.size()));
        const Series s = rows_of('a', N);
        const dstd::Vector<const Series*> inputs{&k, &s};
        const dstd::Vector<AggExprSpec> hits{agg_sum(
            expr_cast(TypeId::Int64, expr_is_in(col(1), needles.share())),
            "n")};
        sweep_expr_caps(keys, hits, inputs, names, std::size_t{3} << 30);
    }
    // The gather of a window of lists builds an index of eight bytes an
    // element.
    enum class Rows { Flat, Picked, Repeated, Chunked };
    auto fold_lists = [&](Rows layout, const Expr& value) {
        constexpr std::int64_t ELEMS = 16384;
        const dstd::Vector<std::int8_t> e_v(static_cast<std::size_t>(N * ELEMS),
                                            1);
        dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(N) + 1);
        for (std::size_t r = 0; r < offsets.size(); ++r)
            offsets[r] = static_cast<std::int32_t>(r * ELEMS);
        Series l = Series::list(
            dstd::Span<const std::int32_t>(offsets.data(), offsets.size()),
            Series::flat(TypeId::Int8, e_v.data(), N * ELEMS));
        if (layout == Rows::Picked) {
            const dstd::Vector<std::int64_t> back(v_k.rbegin(), v_k.rend());
            l = select_rows(l, back);
        } else if (layout == Rows::Repeated) {
            const dstd::Vector<std::int64_t> first(1, 0);
            const dstd::Vector<std::int64_t> same(v_k.size(), 0);
            l = select_rows(l.take(first), same);
        } else if (layout == Rows::Chunked) {
            constexpr std::int64_t CHUNK = 1500;
            dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
            for (std::int64_t at = 0; at < N; at += CHUNK) {
                const dstd::Vector<std::int64_t> part(
                    v_k.begin() + at, v_k.begin() + std::min(at + CHUNK, N));
                chunks.push_back(adopt_series(l.take(part).release()));
            }
            l = Series{make_chunked(std::move(chunks))};
        }
        const dstd::Vector<const Series*> inputs{&k, &l};
        const dstd::Vector<AggExprSpec> specs{agg_sum(value, "n")};
        sweep_expr_caps(keys, specs, inputs, names);
    };
    SUBCASE("list sum of short integers") {
        fold_lists(Rows::Flat, expr_list_sum(col(1)));
    }
    SUBCASE("list size of short integers") {
        fold_lists(Rows::Flat, expr_list_size(col(1)));
    }
    SUBCASE("list size of picked rows") {
        fold_lists(Rows::Picked, expr_list_size(col(1)));
    }
    SUBCASE("list size of one row picked many times") {
        fold_lists(Rows::Repeated, expr_list_size(col(1)));
    }
    SUBCASE("list size of chunked rows") {
        fold_lists(Rows::Chunked, expr_list_size(col(1)));
    }
}

TEST_CASE("a null check of picked lists asks for no gather of them") {
    constexpr std::int32_t LONG = 32 << 20;
    const dstd::Vector<std::int8_t> e_v(static_cast<std::size_t>(LONG), 1);
    const dstd::Vector<std::int32_t> offsets{0, LONG, LONG, LONG};
    const Series l = select_rows(
        Series::list(offsets, Series::flat(TypeId::Int8, e_v.data(), LONG)),
        dstd::Vector<std::int64_t>{2, 0, -1});
    const dstd::Vector<std::int64_t> v_k{0, 1, 2};
    const Series k = Series::flat_i64(v_k.data(), 3);
    const dstd::Vector<const Series*> inputs{&k, &l};
    const dstd::Vector<dstd::String> names{"k"};
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> specs{
        agg_sum(expr_cast(TypeId::Int64, expr_is_null(col(1))), "n")};
    (void)default_runtime();
    memory::detail::trim(memory::detail::Mode::All);
    memory::Config capped;
    // Room for a copy of the long row, and none for the index of its elements.
    capped.hard_cap = memory::detail::backed_total() + (std::size_t{96} << 20);
    capped.budget = capped.hard_cap;
    memory::configure(capped);
    const auto got = group_agg_expr(keys, specs, inputs, names);
    memory::configure(memory::Config{});
    REQUIRE(got.has_value());
    CHECK(got->num_rows() == 3);
}

TEST_CASE("a computed op over a skewed list admits its window's rows") {
    // The lists of the first three windows are empty and the last's long, so
    // the last window holds four times the column's average a row.
    constexpr std::int64_t N = std::int64_t{1} << 18;
    constexpr std::int64_t LONG_FROM = N / 4 * 3;
    constexpr std::int64_t ELEMS = 16;
    constexpr std::size_t ELEM_BYTES = 512;
    const auto count = static_cast<std::size_t>((N - LONG_FROM) * ELEMS);
    dstd::String text(count * ELEM_BYTES, 'e');
    dstd::Vector<dstd::StringView> e_v(count);
    for (std::size_t i = 0; i < count; ++i)
        e_v[i] = dstd::StringView(text.data() + i * ELEM_BYTES, ELEM_BYTES);
    dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(N) + 1);
    for (std::int64_t r = 0; r <= N; ++r)
        offsets[static_cast<std::size_t>(r)] = static_cast<std::int32_t>(
            r <= LONG_FROM ? 0 : (r - LONG_FROM) * ELEMS);
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) v_k[static_cast<std::size_t>(r)] = r;
    const Series k = Series::flat_i64(v_k.data(), N);
    const Series l = Series::list(
        dstd::Span<const std::int32_t>(offsets.data(), offsets.size()),
        Series::strings(
            dstd::Span<const dstd::StringView>(e_v.data(), e_v.size())));
    text = dstd::String{};
    const dstd::Vector<const Series*> inputs{&k, &l};
    const dstd::Vector<dstd::String> names{"k"};
    const dstd::Vector<Expr> keys{col(0)};
    // A join writes every element's text back, the whole last window.
    const dstd::Vector<AggExprSpec> specs{agg_sum(
        expr_str_size(expr_str_fn(StrFn::Join, col(1), nullptr, ","), false),
        "n")};
    sweep_expr_caps(keys, specs, inputs, names, std::size_t{3} << 30);
}

namespace {
// Counts the chunks of a UDF's parallel loop that ran off the UDF's thread.
std::atomic<std::int64_t> NESTED_AWAY{0};

struct NestedLoop {
    static constexpr const char* NAME = "kept_nested_loop";
    static dstd::Result<dstd::UniquePtr<NestedLoop>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<NestedLoop>();
    }
    dstd::Result<Column> exec(UdfBatch& batch) const {
        const dstd::Thread::Id here = dstd::Thread::current_id();
        // Chunks that take a while, so idle workers join in; the loop runs
        // through our parallel_for and the runtime's own.
        auto chunk = [&](std::int64_t, std::int64_t) {
            std::this_thread::sleep_for(std::chrono::microseconds(200));
            if (dstd::Thread::current_id() != here) NESTED_AWAY.fetch_add(1);
        };
        parallel_for(64, 1, chunk);
        if (!dftracer::utils::default_runtime().parallel_for(64, 1, chunk))
            NESTED_AWAY.fetch_add(1000);
        return Column::from_int64(dstd::Vector<std::int64_t>(
            static_cast<std::size_t>(batch.rows()), 0));
    }
};
}  // namespace

TEST_CASE("a UDF inside an admitted window keeps its work on its thread") {
    // A group the UDF runs would fan its windows out to workers, which then
    // wait on the gate the UDF's own window holds.
    auto reg = make_udf<NestedLoop>();
    REQUIRE(reg.has_value());
    const std::int64_t rows[] = {1, 2, 3, 4};
    const Series outer = Series::flat_i64(rows, 4);
    const dstd::Vector<const Series*> inputs{&outer};
    const dstd::Vector<AggExprSpec> counts{agg_count("c")};
    // With no cap the loop fans out when a worker exists, so the check
    // below can fail.
    NESTED_AWAY = 0;
    REQUIRE(group_agg_expr((*reg)(col(0)), counts, inputs, "g").has_value());
    if (dftracer::utils::default_runtime().threads() > 1)
        CHECK(NESTED_AWAY.load() > 0);
    memory::Config capped;
    capped.hard_cap = memory::detail::backed_total() + (std::size_t{256} << 20);
    memory::configure(capped);
    NESTED_AWAY = 0;
    auto got = group_agg_expr((*reg)(col(0)), counts, inputs, "g");
    memory::configure(memory::Config{});
    REQUIRE(got.has_value());
    CHECK(NESTED_AWAY.load() == 0);
}

namespace {
// The rows of a group a UDF runs on a thread of its own: short text padded
// past the cap, in one window.
const Series* AWAY_KEYS = nullptr;
const Series* AWAY_TEXT = nullptr;
std::atomic<bool> AWAY_REFUSED{false};

struct AwayGroup {
    static constexpr const char* NAME = "kept_away_group";
    static dstd::Result<dstd::UniquePtr<AwayGroup>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<AwayGroup>();
    }
    dstd::Result<Column> exec(UdfBatch& batch) const {
        dstd::Thread away([] {
            const dstd::Vector<const Series*> inputs{AWAY_KEYS, AWAY_TEXT};
            const dstd::Vector<Expr> keys{col(0)};
            const dstd::Vector<AggExprSpec> specs{agg_sum(
                expr_str_size(expr_str_fn(StrFn::PadEnd, col(1), nullptr, "x",
                                          {}, std::int64_t{1} << 16, 0),
                              false),
                "n")};
            const dstd::Vector<dstd::String> names{"k"};
            const Tight inner = note_disk(
                [&] { return group_agg_expr(keys, specs, inputs, names); });
            AWAY_REFUSED = inner.result ? inner.on_disk
                                        : inner.result.error().condition() ==
                                              dstd::Condition::OutOfMemory;
        });
        away.join();
        return Column::from_int64(dstd::Vector<std::int64_t>(
            static_cast<std::size_t>(batch.rows()), 0));
    }
};
}  // namespace

TEST_CASE("a group a UDF runs on its own thread ends with a clean refusal") {
    // The thread does not carry the window's mark, so its refused window
    // waits for the outer window, which waits for the thread: the wait ends
    // after a while and the refusal stands, so the group goes to disk.
    constexpr std::int64_t N = 4096;
    dstd::String text(static_cast<std::size_t>(N) * 8, 's');
    dstd::Vector<dstd::StringView> v_s(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    for (std::int64_t r = 0; r < N; ++r) {
        const auto i = static_cast<std::size_t>(r);
        v_s[i] = dstd::StringView(text.data() + i * 8, 8);
        v_k[i] = r;
    }
    const Series k = Series::flat_i64(v_k.data(), N);
    const Series s = Series::strings(
        dstd::Span<const dstd::StringView>(v_s.data(), v_s.size()));
    AWAY_KEYS = &k;
    AWAY_TEXT = &s;
    AWAY_REFUSED = false;
    auto reg = make_udf<AwayGroup>();
    REQUIRE(reg.has_value());
    const std::int64_t rows[] = {1, 2, 3, 4};
    const Series outer = Series::flat_i64(rows, 4);
    const dstd::Vector<const Series*> inputs{&outer};
    const dstd::Vector<AggExprSpec> counts{agg_count("c")};
    memory::detail::trim(memory::detail::Mode::All);
    memory::Config capped;
    capped.hard_cap = memory::detail::backed_total() + (std::size_t{128} << 20);
    memory::configure(capped);
    auto got = group_agg_expr((*reg)(col(0)), counts, inputs, "g");
    memory::configure(memory::Config{});
    CHECK(got.has_value());
    CHECK(AWAY_REFUSED.load());
    AWAY_KEYS = nullptr;
    AWAY_TEXT = nullptr;
}

TEST_CASE("a lazy filter over dictionary text admits each value a row") {
    // A dictionary of a few long values costs little until the filter's kept
    // rows are made FLAT, one value a row: under a hard cap that copy is
    // admitted at its flat size, so a cap refuses or the plan folds.
    constexpr std::int64_t N = std::int64_t{1} << 20;
    constexpr std::int64_t VALUES = 8;
    // A kept morsel made FLAT passes the reserve the cap keeps for plain
    // allocations.
    constexpr std::size_t VALUE_BYTES = 4096;
    dstd::String text(static_cast<std::size_t>(VALUES) * VALUE_BYTES, 'x');
    for (std::int64_t d = 0; d < VALUES; ++d)
        text[static_cast<std::size_t>(d) * VALUE_BYTES] =
            static_cast<char>('a' + d);
    // The dictionary is built from its codes: its rows written out flat
    // would pass a String column's size.
    dstd::Vector<dstd::StringView> v_d;
    for (std::int64_t d = 0; d < VALUES; ++d)
        v_d.push_back(dstd::StringView(
            text.data() + static_cast<std::size_t>(d) * VALUE_BYTES,
            VALUE_BYTES));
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
    REQUIRE(words.encoding() == Encoding::Dictionary);
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "s", "w"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(words.share());
    frame.columns.push_back(Series::flat_f64(v_w.data(), N));
    auto collect = [&] {
        const Scalar at{dataframe::detail::expr_scalar_d(0.5)};
        dstd::Vector<GroupAgg> aggs;
        aggs.push_back(GroupAgg{Agg::Last, "s", "last_s"});
        const LazyFrame plan = frame.lazy()
                                   .filter(expr_cmp(CmpOp::Lt, col(2), at))
                                   .group_by("k", std::move(aggs));
        return dftracer::utils::default_runtime()
            .submit(plan.collect(16384))
            .get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == 64);
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{8} << 20;
         room <= (std::size_t{3} << 30); room += std::size_t{64} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = collect();
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        // A spilled run gives the groups in another order.
        CHECK(same_to_rounding(*tight, *free));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
}

TEST_CASE(
    "a lazy sketch quantile whose groups come late admits full sketches") {
    // Each late group takes a sketch of 1, then far later one of 1e15, so
    // its store grows to nearly all its bins when the two partials merge.
    // The folds and the merges ask for a full sketch a group first, and a
    // morsel the room cannot take folds in halves.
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
    auto collect = [&] {
        const LazyFrame plan = frame.lazy().group_by(
            "k", {GroupAgg{Agg::SketchQuantile, "s", "q_s", 0.5}});
        return dftracer::utils::default_runtime()
            .submit(plan.collect(16384))
            .get();
    };
    auto free = collect();
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == 16 + LATE_GROUPS);
    for (Series& c : free->columns) c = c.materialize();
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t folded = 0;
    for (std::size_t room = std::size_t{8} << 20;
         room <= (std::size_t{1} << 30); room += std::size_t{16} << 20) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        auto tight = collect();
        memory::configure(memory::Config{});
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            continue;
        }
        ++folded;
        CHECK(same_to_rounding(*tight, *free));
    }
    CHECK(folded > 0);
}

TEST_CASE("a group by of a decimal value admits its float copy") {
    // A decimal value read as a number is cast to Float64 before the fold
    // reads it: a copy of the whole column, which a cap admits first.
    constexpr std::int64_t N = (std::int64_t{1} << 21) / SHRINK;
    dstd::Vector<std::int64_t> v_k(static_cast<std::size_t>(N));
    auto* d = new dftu_series();
    d->type = TypeId::Decimal128;
    d->set_decimal(38, 2);
    d->length = N;
    d->data = new_buffer(static_cast<std::size_t>(N) * 16);
    std::uint8_t* at = writable(d->data);
    for (std::int64_t r = 0; r < N; ++r) {
        v_k[static_cast<std::size_t>(r)] = r % 1024;
        const std::int64_t lo = r % 100000;
        const std::int64_t hi = 0;
        std::memcpy(at + r * 16, &lo, 8);
        std::memcpy(at + r * 16 + 8, &hi, 8);
    }
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"k", "d"});
    frame.columns.push_back(Series::flat_i64(v_k.data(), N));
    frame.columns.push_back(Series{d});
    const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "d", "sum_d"},
                                      GroupAgg{Agg::Mean, "d", "mean_d"}};
    auto lazy = [&] {
        return dftracer::utils::default_runtime()
            .submit(frame.lazy().group_by("k", aggs).collect())
            .get();
    };
    auto free = frame.group_by("k", aggs);
    REQUIRE(free.has_value());
    REQUIRE(free->num_rows() == 1024);
    auto free_lazy = lazy();
    REQUIRE(free_lazy.has_value());
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t base = memory::detail::backed_total();
    std::size_t refused = 0;
    std::size_t folded = 0;
    std::size_t lazy_folded = 0;
    // The other sweeps' first room: the plain allocations of a run need it.
    const std::size_t step =
        (std::size_t{2} << 20) / static_cast<std::size_t>(SHRINK);
    for (std::size_t room = std::size_t{8} << 20;
         room <= (std::size_t{1} << 30); room += step) {
        if (folded == FOLDS_PAST) break;
        CAPTURE(room);
        memory::Config capped;
        capped.hard_cap = base + room;
        capped.budget = capped.hard_cap;
        memory::configure(capped);
        Tight run = run_tight(frame, "k", aggs);
        auto tight_lazy = lazy();
        memory::configure(memory::Config{});
        auto tight = in_memory(std::move(run), *free);
        if (tight_lazy) {
            ++lazy_folded;
            CHECK(same_to_rounding(*tight_lazy, *free_lazy));
        } else {
            CHECK(tight_lazy.error().condition() ==
                  dstd::Condition::OutOfMemory);
        }
        if (!tight) {
            CHECK(tight.error().condition() == dstd::Condition::OutOfMemory);
            ++refused;
            continue;
        }
        ++folded;
        REQUIRE(tight->num_rows() == free->num_rows());
        for (std::size_t c = 0; c < free->columns.size(); ++c)
            CHECK(same_bits(tight->columns[c].materialize(),
                            free->columns[c].materialize()));
    }
    CHECK(refused > 0);
    CHECK(folded > 0);
    CHECK(lazy_folded > 0);
}

TEST_CASE("a NaN on disk is no match for a number" * doctest::should_fail()) {
    const std::int64_t k[] = {1, 2};
    const double nan[] = {1.0, std::nan("")};
    const double one[] = {1.0, 2.0};
    const auto frame = [&](const double* v) {
        DataFrame f;
        f.names = dstd::make_shared_strings({"k", "v"});
        f.columns.push_back(Series::flat_i64(k, 2));
        f.columns.push_back(Series::flat_f64(v, 2));
        return f;
    };
    CHECK_FALSE(in_memory({frame(nan), true}, frame(one)).has_value());
}
