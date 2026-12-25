// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>  // agg_lane_starts, agg_packed_runs
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <random>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// The library folds a frame in morsels of this many rows (AGG_GRAIN in
// agg/group.cpp). The by-key and batched drivers take more than four morsels,
// the partitioned driver more than sixteen. The cases that reach it use
// PACKED_ROWS and the rest stop a sixteenth of a morsel past four.
constexpr std::int64_t MORSEL = std::int64_t{1} << 16;
// Not scaled down under Valgrind. Each is the smallest size that crosses its
// driver's threshold, so a smaller input would test another path.
constexpr std::int64_t ROWS = 4 * MORSEL + MORSEL / 16;
constexpr std::int64_t PACKED_ROWS = 17 * MORSEL;
// Eight rows per group, so nearly every row opens or extends a small group.
constexpr std::int64_t ROWS_PER_GROUP = 8;
// Repeats of one group-by that must give the same bits, to look for a race.
// Valgrind does not check scheduling, so it runs two. A coverage build reaches
// the same lines with two and runs the kernels many times slower.
#if defined(DFTRACER_UTILS_COVERAGE_BUILD)
const int REPEATS =
    static_cast<int>(DFTRACER_UTILS_VALGRIND_SCALE_MIN(2, 10, 2));
#else
const int REPEATS =
    static_cast<int>(DFTRACER_UTILS_VALGRIND_SCALE_MIN(4, 10, 2));
#endif

// Value columns, by index in `values`.
enum : std::int32_t { X = 0, Y = 1, S = 2, U = 3 };

struct Input {
    std::int64_t rows;
    std::int64_t groups;
    dstd::Vector<dstd::String> key_text;
    dstd::Vector<dstd::StringView> key_views;
    dstd::Vector<std::uint8_t> key_valid;
    dstd::Vector<std::int64_t> time;
    dstd::Vector<std::int64_t> bigkey;
    dstd::Vector<double> x, u;
    dstd::Vector<std::uint8_t> x_valid;
    dstd::Vector<std::int64_t> y;
    dstd::Vector<dstd::String> sval;
    dstd::Vector<dstd::StringView> sval_views;
    dstd::Vector<dstd::String> short_text;
    dstd::Vector<dstd::StringView> short_views;
    Series skey, nkey, tkey, bkey, xs, ys, ss, us, shortkey;

    // A string key longer than 16 bytes (the packed driver's limit) once with
    // no nulls (skey) and once with nulls (nkey), a short string key, a small
    // integer key, and four value columns: a float with nulls, an integer, a
    // string, and a float no two rows share (for ArgMax).
    explicit Input(std::int64_t row_count)
        : rows(row_count), groups(row_count / ROWS_PER_GROUP) {
        std::mt19937_64 rng(7);
        const std::int64_t procs = groups / 10;
        key_text.resize(rows);
        short_text.resize(rows);
        time.resize(rows);
        bigkey.resize(rows);
        x.resize(rows);
        u.resize(rows);
        y.resize(rows);
        sval.resize(rows);
        x_valid.assign(static_cast<std::size_t>((rows + 7) / 8), 0);
        key_valid.assign(static_cast<std::size_t>((rows + 7) / 8), 0);
        for (std::int64_t i = 0; i < rows; ++i) {
            const auto p = static_cast<std::int64_t>(rng() % procs);
            key_text[i] = dstd::fmt<"app#host#{}#{}">(p, p);
            short_text[i] = dstd::fmt<"k{}">((i * 7919) % groups);
            time[i] = static_cast<std::int64_t>(rng() % 10);
            bigkey[i] = static_cast<std::int64_t>(rng() % groups) * 1000003;
            x[i] = static_cast<double>(rng() % 100000) / 7.0;
            if (rng() % 20 != 0)
                x_valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
            u[i] = static_cast<double>(i);
            y[i] = static_cast<std::int64_t>(rng() % 1000) - 500;
            sval[i] = dstd::fmt<"v{}">(rng() % 50);
            if (rng() % 20 != 0)
                key_valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        }
        for (const auto& s : key_text) key_views.push_back(s);
        for (const auto& s : short_text) short_views.push_back(s);
        for (const auto& s : sval) sval_views.push_back(s);
        skey = Series::strings(dstd::Span<const dstd::StringView>(key_views));
        nkey = Series::strings(dstd::Span<const dstd::StringView>(key_views),
                               key_valid.data());
        shortkey =
            Series::strings(dstd::Span<const dstd::StringView>(short_views));
        tkey = Series::flat(TypeId::Int64, time.data(), rows);
        bkey = Series::flat(TypeId::Int64, bigkey.data(), rows);
        xs = Series::flat_f64(x.data(), rows, x_valid.data());
        ys = Series::flat_i64(y.data(), rows);
        ss = Series::strings(dstd::Span<const dstd::StringView>(sval_views));
        us = Series::flat_f64(u.data(), rows);
    }

    dstd::Vector<const Series*> values() const { return {&xs, &ys, &ss, &us}; }
};

// Built once for the binary. A case reads them and changes nothing.
const Input& input() {
    static const Input in(ROWS);
    return in;
}

const Input& packed_input() {
    static const Input in(PACKED_ROWS);
    return in;
}

// The aggregates every many-group driver takes. arg_max is not here: its
// result depends on the order rows reach a group, and the driver that streams
// blocks refuses it (specs_with_arg_max).
dstd::Vector<AggSpec> specs() {
    auto s = [](AggOp op, std::int32_t col, dstd::StringView out,
                double param = 0.0, std::int32_t by = -1) {
        AggSpec sp;
        sp.op = op;
        sp.value_col = col;
        sp.out = out;
        sp.param = param;
        sp.by_col = by;
        return sp;
    };
    return {s(AggOp::Count, -1, "n"),
            s(AggOp::CountValid, X, "nx"),
            s(AggOp::Sum, X, "sum_x"),
            s(AggOp::Mean, X, "mean_x"),
            s(AggOp::Var, X, "var_x"),
            s(AggOp::Std, X, "std_x"),
            s(AggOp::Min, X, "min_x"),
            s(AggOp::Max, X, "max_x"),
            s(AggOp::First, X, "first_x"),
            s(AggOp::Last, X, "last_x"),
            s(AggOp::SumSq, X, "sq_x"),
            s(AggOp::Pct, X, "p50_x", 0.5),
            s(AggOp::Sum, Y, "sum_y"),
            s(AggOp::Min, Y, "min_y"),
            s(AggOp::Max, Y, "max_y"),
            s(AggOp::SetUnion, S, "set_s"),
            s(AggOp::Distinct, S, "distinct_s", 1024.0)};
}

dstd::Vector<AggSpec> specs_with_arg_max() {
    dstd::Vector<AggSpec> all = specs();
    AggSpec sp;
    sp.op = AggOp::ArgMax;
    sp.value_col = X;
    sp.out = "argmax_x";
    sp.by_col = U;
    all.push_back(sp);
    return all;
}

// A single-threaded fold of the whole frame: the reference every driver must
// equal.
DataFrame reference(dstd::Span<const Series* const> keys, const Input& in,
                    dstd::Span<const dstd::String> key_names,
                    dstd::Vector<AggSpec> with = specs()) {
    dataframe::AggStatePtr st = dataframe::agg_new(std::move(with));
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, in.values()));
    return dataframe::agg_finalize(*st, key_names);
}

// Every column equal to the fold (floats to 1e-9 relative, the order of float
// additions may differ), except the names in `skip`. The quantile sketch
// (p50_x) is skipped by the many-group cases: its 128 collapsing bins make a
// sketch built from rows in another order differ from the fold in the tail
// bins.
void expect_equal(const DataFrame& a, const DataFrame& b,
                  dstd::Span<const dstd::String> skip = {}) {
    REQUIRE(a.num_rows() == b.num_rows());
    REQUIRE(a.columns.size() == b.columns.size());
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        if (std::find(skip.begin(), skip.end(), a.names[c]) != skip.end())
            continue;
        const Series& p = a.columns[c];
        const Series& q = b.columns[c];
        INFO("column " << a.names[c]);
        REQUIRE(p.type() == q.type());
        std::int64_t bad = 0;
        for (std::int64_t i = 0; i < p.length() && bad < 3; ++i) {
            if (p.is_null(i) != q.is_null(i)) {
                ++bad;
                continue;
            }
            if (p.is_null(i)) continue;
            switch (p.type()) {
                case TypeId::Float64: {
                    const double u = p.data<double>()[i],
                                 v = q.data<double>()[i];
                    const double tol =
                        1e-9 * std::max({1.0, std::fabs(u), std::fabs(v)});
                    if (!(std::fabs(u - v) <= tol ||
                          (std::isnan(u) && std::isnan(v))))
                        ++bad;
                    break;
                }
                case TypeId::Int64:
                    if (p.data<std::int64_t>()[i] != q.data<std::int64_t>()[i])
                        ++bad;
                    break;
                case TypeId::Uint64:
                    if (p.data<std::uint64_t>()[i] !=
                        q.data<std::uint64_t>()[i])
                        ++bad;
                    break;
                case TypeId::Int32:
                    if (p.data<std::int32_t>()[i] != q.data<std::int32_t>()[i])
                        ++bad;
                    break;
                case TypeId::String:
                case TypeId::LargeString:
                    if (p.string_at(i) != q.string_at(i)) ++bad;
                    break;
                default:
                    FAIL("unexpected output type in " << a.names[c]);
            }
        }
        CHECK(bad == 0);
    }
}

// group_agg over `keys` equals the one-thread fold, but for the quantile
// sketch (see expect_equal). Returns the grouped frame.
DataFrame group_equals_fold(const Input& in,
                            dstd::Span<const Series* const> keys,
                            dstd::Vector<dstd::String> key_names,
                            dstd::Vector<AggSpec> with = specs()) {
    DataFrame got = dftu_utils_test::ok(
        dataframe::group_agg(keys, in.values(), with, key_names));
    expect_equal(got, reference(keys, in, key_names, with),
                 dftu_utils_test::span_of<dstd::String>({"p50_x"}));
    return got;
}

// Bits, not tolerances: every output column of two frames identical, the float
// sums and the sketch included.
bool bit_equal(const DataFrame& a, const DataFrame& b, dstd::String* why) {
    if (a.num_rows() != b.num_rows() || a.columns.size() != b.columns.size()) {
        *why = "shape";
        return false;
    }
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        const Series& p = a.columns[c];
        const Series& q = b.columns[c];
        if (p.type() != q.type()) {
            *why = dstd::fmt<"{} type">(a.names[c]);
            return false;
        }
        for (std::int64_t i = 0; i < p.length(); ++i) {
            if (p.is_null(i) != q.is_null(i)) {
                *why = dstd::fmt<"{} validity at {}">(a.names[c], i);
                return false;
            }
            if (p.is_null(i)) continue;
            bool same = true;
            switch (p.type()) {
                case TypeId::Float64:
                    same = std::memcmp(&p.data<double>()[i],
                                       &q.data<double>()[i], 8) == 0;
                    break;
                case TypeId::Int64:
                case TypeId::Uint64:
                    same =
                        p.data<std::int64_t>()[i] == q.data<std::int64_t>()[i];
                    break;
                case TypeId::Int32:
                    same =
                        p.data<std::int32_t>()[i] == q.data<std::int32_t>()[i];
                    break;
                case TypeId::String:
                case TypeId::LargeString:
                    same = p.string_at(i) == q.string_at(i);
                    break;
                default:
                    break;
            }
            if (!same) {
                *why = dstd::fmt<"{} at row {}">(a.names[c], i);
                return false;
            }
        }
    }
    return true;
}

// The same group-by REPEATS times on the thread pool: the bits must not change
// with the scheduling. Once more with no thread pool, which folds the rows in
// one state in another order: equal to rounding, as the drivers are to the
// fold.
void expect_deterministic(dstd::Span<const Series* const> keys, const Input& in,
                          dstd::Span<const AggSpec> with,
                          dstd::Span<const dstd::String> names) {
    const DataFrame first = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    dstd::String why;
    for (int run = 0; run < REPEATS; ++run) {
        const DataFrame again = dftu_utils_test::ok(dataframe::group_agg(
            keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
            names));
        INFO("run " << run << ": " << why);
        REQUIRE(bit_equal(first, again, &why));
    }
    dataframe::set_parallel_backend(nullptr, nullptr);  // serial
    const DataFrame serial = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    dataframe::install_runtime_parallel_backend();
    expect_equal(first, serial,
                 dftu_utils_test::span_of<dstd::String>({"p50_x"}));
}

struct Backend {
    Backend() { dataframe::install_runtime_parallel_backend(); }
} backend;

}  // namespace

TEST_CASE("many groups on a long string key equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.skey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"proc", "t"});
    REQUIRE(dataframe::parallel_backend_installed());
    CHECK(got.num_rows() > in.groups * 2 / 3);
}

TEST_CASE("many groups on large_string keys equal the one-thread fold") {
    const Input& in = input();
    for (const Series* key : {&in.skey, &in.nkey}) {
        const Series flat = key->cast(TypeId::LargeString);
        const Series* parts[] = {&flat};
        const Series views = dftu_utils_test::ok(concat_columns(parts));
        REQUIRE(views.encoding() == Encoding::View);
        for (const Series* wide : {&flat, &views}) {
            const dstd::Vector<const Series*> keys{wide, &in.tkey};
            const DataFrame got = group_equals_fold(in, keys, {"proc", "t"});
            CHECK(got.columns[0].type() == TypeId::LargeString);
        }
    }
}

TEST_CASE("many groups on an integer key equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.bkey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"big", "t"});
    CHECK(got.num_rows() > in.groups * 2 / 3);
}

TEST_CASE("null keys form one group and equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.nkey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"proc", "t"});
    // the null string key is one group per time bucket, not one per partition
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < got.columns[0].length(); ++i)
        nulls += got.columns[0].is_null(i);
    CHECK(nulls <= 10);
}

TEST_CASE("a float key keeps the existing path and still equals the fold") {
    const Input& in = input();
    dstd::Vector<double> fk(in.rows);
    for (std::int64_t i = 0; i < in.rows; ++i)
        fk[i] = static_cast<double>(i % (in.groups / 3)) * 0.25;
    Series fkey = Series::flat_f64(fk.data(), in.rows);
    const dstd::Vector<const Series*> keys{&fkey};
    DataFrame got = group_equals_fold(in, keys, {"f"});
    // The quantile sketch is left out: its 128 collapsing bins make a merge of
    // per-thread partial sketches differ from one sketch run to run (a
    // separate, existing limitation).
}

TEST_CASE("arg_max over many groups equals the fold, the first row on a tie") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.skey, &in.tkey};
    // The sketch quantile is left out for the reason given above.
    group_equals_fold(in, keys, {"proc", "t"}, specs_with_arg_max());
}

TEST_CASE("many groups give the same bits on every run") {
    const Input& in = input();
    SUBCASE("long string key") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.nkey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}));
    }
    SUBCASE("integer key") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.bkey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"big", "t"}));
    }
    SUBCASE("short string key, float sums") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.shortkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"k"}));
    }
    SUBCASE("short string key, order-free aggregates (the packed driver)") {
        const Input& big = packed_input();
        dstd::Vector<AggSpec> sp;
        for (const AggSpec& a : specs())
            if (a.op == AggOp::Count || a.op == AggOp::Min ||
                a.op == AggOp::Max || (a.op == AggOp::Sum && a.value_col == Y))
                sp.push_back(a);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&big.shortkey}), big, sp,
            dftu_utils_test::span_of<dstd::String>({"k"}));
    }
}

TEST_CASE("few groups give the same bits on every run") {
    const Input& in = input();
    expect_deterministic(dftu_utils_test::span_of<const Series*>({&in.tkey}),
                         in, specs(),
                         dftu_utils_test::span_of<dstd::String>({"t"}));
}

TEST_CASE("a few thousand groups over a long frame keep their bits") {
    // Past 4 * AGG_GRAIN rows, a few thousand groups take a route on every
    // thread of the pool: the bits hold on every run, and the values equal
    // the one-thread fold to rounding.
    const Input& in = input();
    dstd::Vector<std::int64_t> mid(static_cast<std::size_t>(in.rows));
    for (std::int64_t i = 0; i < in.rows; ++i)
        mid[static_cast<std::size_t>(i)] = (i * 7919) % 5000;
    const Series key = Series::flat_i64(mid.data(), in.rows);
    const dstd::Vector<const Series*> keys{&key};
    DataFrame got = group_equals_fold(in, keys, {"mid"});
    CHECK(got.num_rows() == 5000);
    expect_deterministic(dftu_utils_test::span_of<const Series*>({&key}), in,
                         specs(),
                         dftu_utils_test::span_of<dstd::String>({"mid"}));
    // Half the rows on one key, the rest over 3,000 others: the key with a
    // thread's share of the rows stays out of the by-key partitions.
    dstd::Vector<std::int64_t> heavy(static_cast<std::size_t>(in.rows));
    for (std::int64_t i = 0; i < in.rows; ++i)
        heavy[static_cast<std::size_t>(i)] =
            i % 2 == 0 ? 0 : 1 + (i / 2 * 7919) % 3000;
    const Series hkey = Series::flat_i64(heavy.data(), in.rows);
    const dstd::Vector<const Series*> hkeys{&hkey};
    got = group_equals_fold(in, hkeys, {"heavy"});
    CHECK(got.num_rows() == 3001);
    expect_deterministic(dftu_utils_test::span_of<const Series*>({&hkey}), in,
                         specs(),
                         dftu_utils_test::span_of<dstd::String>({"heavy"}));
}

namespace {

// The aggregates the fixed lanes take: counts, sums, means, minima and maxima
// of the float and the integer column.
dstd::Vector<AggSpec> lane_specs() {
    dstd::Vector<AggSpec> out;
    for (const AggSpec& a : specs()) {
        switch (a.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Sum:
            case AggOp::Mean:
            case AggOp::Min:
            case AggOp::Max:
                // A float sum or mean goes to the ids route first, so no
                // lane folds it alone.
                if ((a.op == AggOp::Sum || a.op == AggOp::Mean) &&
                    a.value_col == X)
                    break;
                if (a.value_col < 0 || a.value_col == X || a.value_col == Y)
                    out.push_back(a);
                break;
            default:
                break;
        }
    }
    return out;
}

// Integer keys with few groups: one of a small range, one whose range grows
// along the rows (so a lane widens its table as it goes), a quarter of the
// first as Int32, one of two values, one of values far apart and the pair key
// with nulls.
struct LaneKeys {
    dstd::Vector<std::int64_t> small, grow, pair, far, step;
    dstd::Vector<dstd::String> long_text;
    dstd::Vector<dstd::StringView> long_views;
    dstd::Vector<std::int32_t> small32;
    dstd::Vector<std::uint8_t> valid;
    Series ks, kg, kp, k32, kf, kn, kstep, klong;
    explicit LaneKeys(std::int64_t rows) {
        std::mt19937_64 rng(11);
        const auto n = static_cast<std::size_t>(rows);
        small.resize(n);
        grow.resize(n);
        pair.resize(n);
        far.resize(n);
        step.resize(n);
        long_text.resize(n);
        small32.resize(n);
        valid.assign((n + 7) / 8, 0);
        for (std::size_t i = 0; i < n; ++i) {
            small[i] = static_cast<std::int64_t>(rng() % 200) - 100;
            small32[i] = static_cast<std::int32_t>(small[i] / 4);
            grow[i] = static_cast<std::int64_t>(i) / (rows / 10) * 3;
            pair[i] = static_cast<std::int64_t>(rng() % 2) - 7;
            far[i] = static_cast<std::int64_t>(rng() % 100) * 1000003 - 5;
            step[i] = static_cast<std::int64_t>(i) / (rows / 27) * 1000003;
            long_text[i] =
                dstd::fmt<"a_rather_long_function_name_{}">(rng() % 20);
            if (rng() % 9 != 0)
                valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        }
        ks = Series::flat_i64(small.data(), rows);
        kg = Series::flat_i64(grow.data(), rows);
        kp = Series::flat_i64(pair.data(), rows);
        k32 = Series::flat(TypeId::Int32, small32.data(), rows);
        kf = Series::flat_i64(far.data(), rows);
        kn = Series::flat_i64(pair.data(), rows, valid.data());
        kstep = Series::flat_i64(step.data(), rows);
        for (const dstd::String& t : long_text) long_views.push_back(t);
        klong = Series::strings(dstd::Span<const dstd::StringView>(long_views));
    }
};

}  // namespace

TEST_CASE("few groups fold on the drivers as a plain fold does") {
    const Input& in = input();
    const LaneKeys lk(in.rows);
    const dstd::Vector<AggSpec> with = lane_specs();
    REQUIRE(with.size() >= 6);
    SUBCASE("integer keys of a short range") {
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}),
            {"s", "g"}, with);
        group_equals_fold(
            in,
            dftu_utils_test::span_of<const Series*>({&lk.k32, &lk.kg, &lk.kp}),
            {"s", "g", "p"}, with);
        group_equals_fold(in,
                          dftu_utils_test::span_of<const Series*>({&in.tkey}),
                          {"t"}, with);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.k32, &lk.kg, &lk.kp}),
            in, with, dftu_utils_test::span_of<dstd::String>({"s", "g", "p"}));
    }
    SUBCASE("text keys and far-apart integers") {
        group_equals_fold(in, dftu_utils_test::span_of<const Series*>({&in.ss}),
                          {"v"}, with);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&in.ss, &in.tkey}),
            {"v", "t"}, with);
        group_equals_fold(in, dftu_utils_test::span_of<const Series*>({&lk.kf}),
                          {"f"}, with);
        // A key far apart that takes new values along the rows.
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.kstep, &in.ss}),
            {"st", "v"}, with);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.kstep, &in.ss}), in,
            with, dftu_utils_test::span_of<dstd::String>({"st", "v"}));
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.ss, &in.tkey}), in,
            with, dftu_utils_test::span_of<dstd::String>({"v", "t"}));
    }
    SUBCASE("a key with nulls, long text and a float sum") {
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.kn, &in.ss}),
            {"kn", "kv"}, with);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.klong, &in.tkey}),
            {"lt", "t"}, with);
        group_equals_fold(
            in,
            dftu_utils_test::span_of<const Series*>({&lk.kf, &lk.kp, &in.ss}),
            {"f", "p", "v"}, with);
        dstd::Vector<AggSpec> float_sum = with;
        AggSpec sx;
        sx.op = AggOp::Sum;
        sx.value_col = X;
        sx.out = "sum_x";
        float_sum.push_back(sx);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}),
            {"s", "g"}, float_sum);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}),
            {"s", "g"}, dstd::Vector<AggSpec>{sx});
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}), in,
            float_sum, dftu_utils_test::span_of<dstd::String>({"s", "g"}));
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.kn, &in.ss}), in, with,
            dftu_utils_test::span_of<dstd::String>({"kn", "kv"}));
    }
    SUBCASE("tumbling time windows fold by window number") {
        // Window starts far apart; their numbers are dense from 0 and rise
        // with the rows, so the key is in long runs.
        dstd::Vector<std::int64_t> ts(static_cast<std::size_t>(in.rows));
        for (std::size_t i = 0; i < ts.size(); ++i)
            ts[i] = 1'000'003 + static_cast<std::int64_t>(i) * 3;
        DataFrame df;
        df.names.push_back(dstd::SharedString{"ts"});
        df.columns.push_back(Series::flat_i64(ts.data(), in.rows));
        const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Count, "ts", "n"}};
        const DataFrame out = dftu_utils_test::ok(df.group_by_dynamic(
            "ts", 1000, 0, dstd::Span<const GroupAgg>(aggs.data(), 1)));
        const std::int64_t windows = out.columns[0].length();
        REQUIRE(windows > 1);
        const std::int64_t* starts = out.columns[0].data<std::int64_t>();
        CHECK(starts[0] == 1'000'000);
        CHECK(starts[windows - 1] - starts[0] == (windows - 1) * 1000);
        const std::int64_t* counts = out.columns[1].data<std::int64_t>();
        std::int64_t total = 0;
        for (std::int64_t w = 0; w < windows; ++w) total += counts[w];
        CHECK(total == in.rows);
    }
    SUBCASE("an integer key of a few weighty groups and a far tail") {
        for (const std::int64_t hot : {2, 3, 8, 24}) {
            CAPTURE(hot);
            dstd::Vector<std::int64_t> k(static_cast<std::size_t>(in.rows));
            for (std::size_t i = 0; i < k.size(); ++i)
                k[i] = static_cast<std::int64_t>(i) % hot;
            for (std::int64_t i = 0; i < 900; ++i)
                k[static_cast<std::size_t>((i * 7919 + 13) % in.rows)] =
                    (i + 1) * 1000003;
            const Series key = Series::flat_i64(k.data(), in.rows);
            group_equals_fold(in,
                              dftu_utils_test::span_of<const Series*>({&key}),
                              {"hot"}, with);
        }
    }
    SUBCASE("a tail of distinct keys after hot ones") {
        for (const std::int64_t hot : {4, 8}) {
            for (const std::int64_t tail : {3000, 6000, 9000, 12000}) {
                CAPTURE(hot);
                CAPTURE(tail);
                dstd::Vector<std::int64_t> k(static_cast<std::size_t>(in.rows));
                for (std::int64_t i = 0; i < in.rows; ++i)
                    k[static_cast<std::size_t>(i)] =
                        i < in.rows - tail ? i % hot : (i + 1) * 1000003;
                const Series key = Series::flat_i64(k.data(), in.rows);
                group_equals_fold(
                    in, dftu_utils_test::span_of<const Series*>({&key}),
                    {"tail"}, with);
            }
        }
    }
    SUBCASE("a text cell past 16 bytes late in the frame") {
        const std::int64_t rows = in.rows;
        for (const std::int64_t late : {std::int64_t{-1}, rows - 2, rows / 2}) {
            CAPTURE(late);
            dstd::Vector<dstd::String> text(static_cast<std::size_t>(rows));
            for (std::int64_t i = 0; i < rows; ++i)
                text[static_cast<std::size_t>(i)] =
                    dstd::fmt<"k{}">((i * 7919) % 3000);
            if (late >= 0)
                text[static_cast<std::size_t>(late)] =
                    "a_cell_of_more_than_sixteen_bytes_x";
            dstd::Vector<dstd::StringView> views;
            for (const dstd::String& t : text) views.push_back(t);
            const Series key =
                Series::strings(dstd::Span<const dstd::StringView>(views));
            group_equals_fold(in,
                              dftu_utils_test::span_of<const Series*>({&key}),
                              {"late"}, with);
        }
    }
    SUBCASE("sorted keys and many groups") {
        dstd::Vector<std::int64_t> sorted(static_cast<std::size_t>(in.rows));
        for (std::size_t i = 0; i < sorted.size(); ++i)
            sorted[i] = static_cast<std::int64_t>(i / 700);
        const Series key = Series::flat_i64(sorted.data(), in.rows);
        group_equals_fold(in, dftu_utils_test::span_of<const Series*>({&key}),
                          {"sorted"}, with);
        group_equals_fold(in,
                          dftu_utils_test::span_of<const Series*>({&in.bkey}),
                          {"b"}, with);
    }
    SUBCASE("a float sum and mean") {
        AggSpec sx;
        sx.op = AggOp::Sum;
        sx.value_col = X;
        sx.out = "sum_x";
        AggSpec mx;
        mx.op = AggOp::Mean;
        mx.value_col = X;
        mx.out = "mean_x";
        const dstd::Vector<AggSpec> floats{sx, mx};
        for (const Series* key : {&lk.kf, &lk.kstep, &lk.ks})
            group_equals_fold(in,
                              dftu_utils_test::span_of<const Series*>({key}),
                              {"f"}, floats);
        group_equals_fold(in,
                          dftu_utils_test::span_of<const Series*>({&lk.klong}),
                          {"lt"}, floats);
    }
    SUBCASE("no group-by folds in the id lanes") {
        CHECK(dataframe::agg_lane_folds(LaneRoute::Value) == 0);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Hash) == 0);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Ids) == 0);
    }
}

TEST_CASE("the group-by of many groups equals the serial one-pass sum") {
    // The columns that do not depend on how partials merge (the counts, the
    // integer sum, the extremes, the first and last cells) are the serial
    // fold's bits.
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.bkey};
    DataFrame got = dftu_utils_test::ok(
        dataframe::group_agg(keys, in.values(), specs(),
                             dftu_utils_test::span_of<dstd::String>({"big"})));
    DataFrame ref =
        reference(keys, in, dftu_utils_test::span_of<dstd::String>({"big"}));
    dstd::String why;
    // Only the columns whose bits do not depend on how partials merge.
    const dstd::Vector<dstd::String> same{"n",     "nx",      "sum_y",
                                          "min_x", "max_x",   "min_y",
                                          "max_y", "first_x", "last_x"};
    for (const dstd::String& name : same) {
        std::size_t c = 0;
        while (got.names[c] != name) ++c;
        DataFrame a, b;
        a.names = dstd::make_shared_strings({got.names[0], name});
        a.columns.push_back(got.columns[0].share());
        a.columns.push_back(got.columns[c].share());
        b.names = dstd::make_shared_strings({ref.names[0], name});
        b.columns.push_back(ref.columns[0].share());
        b.columns.push_back(ref.columns[c].share());
        INFO(name << ": " << why);
        CHECK(bit_equal(a, b, &why));
    }
}

namespace {

// The aggregates the in-place finalize writes: light cells over a float with
// nulls and an integer, the row count and the count of present values.
dstd::Vector<AggSpec> light_specs() {
    dstd::Vector<AggSpec> out;
    for (const AggSpec& a : specs()) {
        switch (a.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Sum:
            case AggOp::Mean:
            case AggOp::Var:
            case AggOp::Std:
            case AggOp::Min:
            case AggOp::Max:
                if (a.value_col == X || a.value_col == Y || a.value_col < 0)
                    out.push_back(a);
                break;
            default:
                break;
        }
    }
    return out;
}

// The group-by once in place and once with the stitch path forced (the test
// switch), bit for bit: values, null masks, key columns, group order.
void expect_in_place_equals_stitch(dstd::Span<const Series* const> keys,
                                   const Input& in,
                                   dstd::Span<const AggSpec> with,
                                   dstd::Span<const dstd::String> names,
                                   bool in_place) {
    const std::uint64_t before = dataframe::agg_in_place_finalizes();
    const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    CHECK((dataframe::agg_in_place_finalizes() > before) == in_place);
    REQUIRE(setenv("DFTRACER_UTILS_GROUPBY_STITCH", "1", 1) == 0);
    const std::uint64_t mid = dataframe::agg_in_place_finalizes();
    const DataFrame ref = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    unsetenv("DFTRACER_UTILS_GROUPBY_STITCH");
    CHECK(dataframe::agg_in_place_finalizes() == mid);
    CHECK(got.num_rows() > 1000);
    dstd::String why;
    INFO(why);
    REQUIRE(bit_equal(got, ref, &why));
    REQUIRE(got.names == ref.names);
    for (std::size_t c = 0; c < got.columns.size(); ++c)
        CHECK(got.columns[c].null_count() == ref.columns[c].null_count());
    for (std::size_t k = 0; k < keys.size(); ++k)
        CHECK(got.columns[k].type() == keys[k]->type());
}

}  // namespace

TEST_CASE("the in-place finalize writes the bits of the stitch path") {
    const Input& in = input();
    SUBCASE("long string key and an integer key") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            light_specs(),
            dftu_utils_test::span_of<dstd::String>({"proc", "t"}), true);
    }
    SUBCASE("integer keys") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.bkey, &in.tkey}), in,
            light_specs(), dftu_utils_test::span_of<dstd::String>({"big", "t"}),
            true);
    }
    SUBCASE("a single long string key") {
        // More groups than the lanes take, so the by-key driver runs.
        dstd::Vector<dstd::String> text(static_cast<std::size_t>(in.rows));
        dstd::Vector<dstd::StringView> views(text.size());
        for (std::int64_t i = 0; i < in.rows; ++i) {
            const auto at = static_cast<std::size_t>(i);
            text[at] =
                dstd::fmt<"app#host#{}#{}">(i % in.groups, i % in.groups);
            views[at] = text[at];
        }
        const Series wide =
            Series::strings(dstd::Span<const dstd::StringView>(views));
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&wide}), in, light_specs(),
            dftu_utils_test::span_of<dstd::String>({"proc"}), true);
    }
    SUBCASE("large_string keys, one with null keys") {
        for (const Series* key : {&in.skey, &in.nkey}) {
            const Series wide = key->cast(TypeId::LargeString);
            expect_in_place_equals_stitch(
                dftu_utils_test::span_of<const Series*>({&wide, &in.tkey}), in,
                light_specs(),
                dftu_utils_test::span_of<dstd::String>({"proc", "t"}), true);
        }
    }
    SUBCASE("every aggregate, text and list columns included, falls back") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}),
            false);
    }
    SUBCASE("arg_max is order-dependent state and falls back") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            specs_with_arg_max(),
            dftu_utils_test::span_of<dstd::String>({"proc", "t"}), false);
    }
}

TEST_CASE(
    "the in-place finalize keeps the null key groups and the null cells") {
    const Input& in = input();
    expect_in_place_equals_stitch(
        dftu_utils_test::span_of<const Series*>({&in.nkey, &in.tkey}), in,
        light_specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}),
        true);
}

TEST_CASE("the in-place finalize handles the packed driver's short keys") {
    const Input& in = packed_input();
    dstd::Vector<AggSpec> order_free;  // count, min, max, an integer sum
    for (const AggSpec& a : specs())
        if (a.op == AggOp::Count || a.op == AggOp::Min || a.op == AggOp::Max ||
            (a.op == AggOp::Sum && a.value_col == Y))
            order_free.push_back(a);
    expect_in_place_equals_stitch(
        dftu_utils_test::span_of<const Series*>({&in.shortkey}), in, order_free,
        dftu_utils_test::span_of<dstd::String>({"k"}), true);
}

namespace {

// A frame of `rows` rows over `groups` keys that each turn up, with an
// integer and a float value, and what a plain fold gives each group.
struct LaneFrame {
    dstd::Vector<std::int64_t> key, iv;
    dstd::Vector<double> fv;
    dstd::Vector<dstd::String> text;
    dstd::Vector<dstd::StringView> views;
    dstd::Vector<std::uint8_t> all_valid;
    dstd::Vector<std::int64_t> sum;
    dstd::Vector<double> lo, hi;
    dstd::Vector<std::int64_t> count;
    Series ks, ivs, fvs;

    LaneFrame(std::int64_t rows, std::int64_t groups, bool as_text,
              bool bitmap) {
        std::mt19937_64 rng(23);
        const auto n = static_cast<std::size_t>(rows);
        const auto g = static_cast<std::size_t>(groups);
        key.resize(n);
        iv.resize(n);
        fv.resize(n);
        sum.assign(g, 0);
        count.assign(g, 0);
        lo.assign(g, std::numeric_limits<double>::infinity());
        hi.assign(g, -std::numeric_limits<double>::infinity());
        for (std::size_t i = 0; i < n; ++i) {
            const auto k = static_cast<std::size_t>(rng() % g);
            key[i] = static_cast<std::int64_t>(k);
            iv[i] = static_cast<std::int64_t>(rng() % 2001) - 1000;
            fv[i] = static_cast<double>(rng() % 100000) / 7.0;
            sum[k] += iv[i];
            ++count[k];
            lo[k] = std::min(lo[k], fv[i]);
            hi[k] = std::max(hi[k], fv[i]);
        }
        if (as_text) {
            text.resize(n);
            views.resize(n);
            for (std::size_t i = 0; i < n; ++i) {
                text[i] = dstd::fmt<"key_{}">(key[i]);
                views[i] = text[i];
            }
            all_valid.assign((n + 7) / 8, 0xFF);
            ks = Series::strings(dstd::Span<const dstd::StringView>(views),
                                 bitmap ? all_valid.data() : nullptr);
        } else {
            ks = Series::flat_i64(key.data(), rows);
        }
        ivs = Series::flat_i64(iv.data(), rows);
        fvs = Series::flat_f64(fv.data(), rows);
    }

    // The group-by of a sum, a minimum and a maximum, and whether its groups
    // hold what the fold gave them.
    void check() const {
        dstd::Vector<AggSpec> specs;
        auto add = [&](AggOp op, std::int32_t col, dstd::StringView out) {
            AggSpec sp;
            sp.op = op;
            sp.value_col = col;
            sp.out = dstd::String(out);
            specs.push_back(sp);
        };
        add(AggOp::Sum, 0, "s");
        add(AggOp::Min, 1, "lo");
        add(AggOp::Max, 1, "hi");
        const dstd::Vector<const Series*> keys{&ks};
        const dstd::Vector<const Series*> values{&ivs, &fvs};
        const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
            keys, values, specs,
            dftu_utils_test::span_of<dstd::String>({"k"})));
        // A key with no null gives keys with no bitmap on every route, so
        // the buffers do not depend on the route the pool picks.
        CHECK_FALSE(
            static_cast<bool>(got.columns[0].handle()->validity.block()));
        std::int64_t groups = 0;
        dstd::Vector<std::int64_t> want_sum;
        dstd::Vector<double> want_lo, want_hi;
        for (std::size_t k = 0; k < count.size(); ++k) {
            if (count[k] == 0) continue;
            ++groups;
            want_sum.push_back(sum[k]);
            want_lo.push_back(lo[k]);
            want_hi.push_back(hi[k]);
        }
        REQUIRE(got.num_rows() == groups);
        REQUIRE(got.columns.size() == 4);
        REQUIRE(got.columns[1].type() == TypeId::Int64);
        REQUIRE(got.columns[2].type() == TypeId::Float64);
        REQUIRE(got.columns[3].type() == TypeId::Float64);
        dstd::Vector<std::int64_t> got_sum(
            got.columns[1].data<std::int64_t>(),
            got.columns[1].data<std::int64_t>() + groups);
        dstd::Vector<double> got_lo(got.columns[2].data<double>(),
                                    got.columns[2].data<double>() + groups);
        dstd::Vector<double> got_hi(got.columns[3].data<double>(),
                                    got.columns[3].data<double>() + groups);
        std::sort(got_sum.begin(), got_sum.end());
        std::sort(got_lo.begin(), got_lo.end());
        std::sort(got_hi.begin(), got_hi.end());
        std::sort(want_sum.begin(), want_sum.end());
        std::sort(want_lo.begin(), want_lo.end());
        std::sort(want_hi.begin(), want_hi.end());
        CHECK(got_sum == want_sum);
        CHECK(got_lo == want_lo);
        CHECK(got_hi == want_hi);
    }
};

// A pool of `threads` as the routes see it, run inline, so a case chooses as
// on that pool on any machine. The runtime's pool comes back after.
struct PoolOf {
    explicit PoolOf(std::size_t threads) : count(threads) {
        set_parallel_backend(
            [](void*, std::int64_t n, std::int64_t grain,
               void (*body)(void*, std::int64_t, std::int64_t), void* ctx) {
                const std::int64_t step = std::max<std::int64_t>(1, grain);
                for (std::int64_t b = 0; b < n; b += step)
                    body(ctx, b, std::min(n, b + step));
            },
            this, [](void* self) { return static_cast<PoolOf*>(self)->count; });
    }
    ~PoolOf() { install_runtime_parallel_backend(); }
    PoolOf(const PoolOf&) = delete;
    PoolOf& operator=(const PoolOf&) = delete;
    std::size_t count;
};

}  // namespace

TEST_CASE(
    "a million rows of a few hot keys and a sparse tail of distinct keys stay "
    "with the drivers") {
    // The tail is in the last rows, where no sample of the frame's first part
    // finds it. A lane route that tried it would number or fold the whole
    // frame on the few lanes the hot keys give, and then the drivers would
    // fold it again. With 16 or more hot keys, pools of 2 to 5 threads give
    // too few lanes to hash the rows, and the lanes would number the
    // far-apart keys by row first, a pass the drivers do not need.
    constexpr std::int64_t FRAME_ROWS = 999423;
    constexpr std::int64_t TAIL_ROWS = 9000;
    struct Case {
        std::int64_t hot;
        std::size_t threads;  // the pool's threads, or 0 for the runtime's
    };
    for (const Case cs : {Case{4, 0}, Case{8, 0}, Case{16, 2}, Case{16, 4},
                          Case{16, 5}, Case{32, 2}, Case{32, 3}, Case{32, 5}}) {
        const std::int64_t hot = cs.hot;
        CAPTURE(hot);
        CAPTURE(cs.threads);
        dstd::Vector<std::int64_t> key(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<std::int64_t> iv(static_cast<std::size_t>(FRAME_ROWS));
        std::mt19937_64 rng(31);
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            key[static_cast<std::size_t>(i)] =
                i < FRAME_ROWS - TAIL_ROWS ? i % hot : (i + 1) * 1000003;
            iv[static_cast<std::size_t>(i)] =
                static_cast<std::int64_t>(rng() % 2001) - 1000;
        }
        const Series ks = Series::flat_i64(key.data(), FRAME_ROWS);
        const Series ivs = Series::flat_i64(iv.data(), FRAME_ROWS);
        AggSpec sum;
        sum.op = AggOp::Sum;
        sum.value_col = 0;
        sum.out = "s";
        AggSpec count;
        count.op = AggOp::Count;
        count.value_col = -1;
        count.out = "c";
        const dstd::Vector<AggSpec> specs{sum, count};
        const dstd::Vector<const Series*> keys{&ks};
        const dstd::Vector<const Series*> values{&ivs};
        const auto run = [&] {
            return dftu_utils_test::ok(dataframe::group_agg(
                keys, values, specs,
                dftu_utils_test::span_of<dstd::String>({"k"})));
        };
        const DataFrame got = [&] {
            if (cs.threads == 0) return run();
            const PoolOf pool(cs.threads);
            return run();
        }();
        REQUIRE(got.num_rows() == hot + TAIL_ROWS);
        dstd::Vector<std::int64_t> want(static_cast<std::size_t>(hot), 0);
        for (std::int64_t i = 0; i < FRAME_ROWS - TAIL_ROWS; ++i)
            want[static_cast<std::size_t>(i % hot)] +=
                iv[static_cast<std::size_t>(i)];
        const std::int64_t* got_sum = got.columns[1].data<std::int64_t>();
        const std::int64_t* got_count = got.columns[2].data<std::int64_t>();
        for (std::int64_t g = 0; g < hot; ++g)
            CHECK(got_sum[g] == want[static_cast<std::size_t>(g)]);
        for (std::int64_t g = hot; g < hot + TAIL_ROWS; ++g) {
            const std::int64_t row = FRAME_ROWS - TAIL_ROWS + (g - hot);
            CHECK(got_sum[g] == iv[static_cast<std::size_t>(row)]);
            CHECK(got_count[g] == 1);
        }
    }
}

TEST_CASE("far-apart integers with a burst of new keys give every row's sum") {
    // 16 hot keys, then a burst of 9000 far-apart keys after the third block
    // of rows, on a pool of two threads.
    constexpr std::int64_t FRAME_ROWS = 999423;
    constexpr std::int64_t BURST_AT = 3 * 65536;
    constexpr std::int64_t BURST_ROWS = 9000;
    constexpr std::int64_t HOT = 16;
    dstd::Vector<std::int64_t> key(static_cast<std::size_t>(FRAME_ROWS));
    dstd::Vector<std::int64_t> iv(static_cast<std::size_t>(FRAME_ROWS));
    std::mt19937_64 rng(37);
    for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
        const bool burst = i >= BURST_AT && i < BURST_AT + BURST_ROWS;
        key[static_cast<std::size_t>(i)] =
            burst ? (i + 1) * 1000003 : (i % HOT) * 1000003;
        iv[static_cast<std::size_t>(i)] =
            static_cast<std::int64_t>(rng() % 2001) - 1000;
    }
    const Series ks = Series::flat_i64(key.data(), FRAME_ROWS);
    const Series ivs = Series::flat_i64(iv.data(), FRAME_ROWS);
    AggSpec sum;
    sum.op = AggOp::Sum;
    sum.value_col = 0;
    sum.out = "s";
    const dstd::Vector<AggSpec> specs{sum};
    const dstd::Vector<const Series*> keys{&ks};
    const dstd::Vector<const Series*> values{&ivs};
    const DataFrame got = [&] {
        const PoolOf pool(2);
        return dftu_utils_test::ok(dataframe::group_agg(
            keys, values, specs,
            dftu_utils_test::span_of<dstd::String>({"k"})));
    }();
    REQUIRE(got.num_rows() == HOT + BURST_ROWS);
    std::int64_t total = 0;
    for (const std::int64_t x : iv) total += x;
    const std::int64_t* got_sum = got.columns[1].data<std::int64_t>();
    std::int64_t got_total = 0;
    for (std::int64_t g = 0; g < HOT + BURST_ROWS; ++g) got_total += got_sum[g];
    CHECK(got_total == total);
}

TEST_CASE("keys new to each block of rows give every row's sum") {
    // 16 hot keys, and each block of rows starts with 400 far-apart keys of
    // its own: 12816 groups, on a pool of two threads.
    constexpr std::int64_t BLOCK = 65536;
    constexpr std::int64_t BLOCKS = 32;
    constexpr std::int64_t FRAME_ROWS = BLOCK * BLOCKS;
    constexpr std::int64_t HOT = 16;
    constexpr std::int64_t RARE = 400;
    constexpr std::int64_t groups = HOT + BLOCKS * RARE;
    dstd::Vector<std::int64_t> key(static_cast<std::size_t>(FRAME_ROWS));
    dstd::Vector<std::int64_t> iv(static_cast<std::size_t>(FRAME_ROWS));
    std::mt19937_64 rng(41);
    for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
        const std::int64_t at = i % BLOCK;
        key[static_cast<std::size_t>(i)] =
            at < RARE ? (HOT + i / BLOCK * RARE + at) * 1000003
                      : (i % HOT) * 1000003;
        iv[static_cast<std::size_t>(i)] =
            static_cast<std::int64_t>(rng() % 2001) - 1000;
    }
    const Series ks = Series::flat_i64(key.data(), FRAME_ROWS);
    const Series ivs = Series::flat_i64(iv.data(), FRAME_ROWS);
    AggSpec sum;
    sum.op = AggOp::Sum;
    sum.value_col = 0;
    sum.out = "s";
    const dstd::Vector<AggSpec> specs{sum};
    const dstd::Vector<const Series*> keys{&ks};
    const dstd::Vector<const Series*> values{&ivs};
    const DataFrame got = [&] {
        const PoolOf pool(2);
        return dftu_utils_test::ok(dataframe::group_agg(
            keys, values, specs,
            dftu_utils_test::span_of<dstd::String>({"k"})));
    }();
    REQUIRE(got.num_rows() == groups);
    std::int64_t total = 0;
    for (const std::int64_t x : iv) total += x;
    const std::int64_t* got_sum = got.columns[1].data<std::int64_t>();
    std::int64_t got_total = 0;
    for (std::int64_t g = 0; g < groups; ++g) got_total += got_sum[g];
    CHECK(got_total == total);
}

TEST_CASE(
    "a million rows of thousands of groups give a plain fold's groups on "
    "pools of a few threads") {
    // 17,500 integer keys or 10,000 short text keys over a million rows, on
    // pools of `threads_from - 1` and `threads_from` threads. The text keys
    // put half the rows on 32 hot keys.
    constexpr std::int64_t FRAME_ROWS = 999423;
    struct Case {
        std::int64_t groups;
        bool text;
        std::size_t threads_from;
        std::uint64_t hot;  // the keys that half the rows go to, or 0
    };
    for (const Case cs : {Case{17500, false, 4, 0}, Case{10000, true, 7, 32}}) {
        CAPTURE(cs.groups);
        CAPTURE(cs.text);
        dstd::Vector<std::int64_t> key(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<std::int64_t> iv(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<dstd::String> text;
        dstd::Vector<dstd::StringView> views;
        std::mt19937_64 rng(41);
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            const bool to_hot = cs.hot != 0 && (rng() & 1) != 0;
            key[static_cast<std::size_t>(i)] = static_cast<std::int64_t>(
                to_hot ? rng() % cs.hot
                       : rng() % static_cast<std::uint64_t>(cs.groups));
            iv[static_cast<std::size_t>(i)] =
                static_cast<std::int64_t>(rng() % 2001) - 1000;
        }
        if (cs.text) {
            text.reserve(static_cast<std::size_t>(FRAME_ROWS));
            for (const std::int64_t k : key)
                text.push_back(dstd::fmt<"k{:07}">(k));
            for (const dstd::String& t : text) views.push_back(t);
        }
        const Series ks =
            cs.text ? Series::strings(dstd::Span<const dstd::StringView>(views))
                    : Series::flat_i64(key.data(), FRAME_ROWS);
        const Series ivs = Series::flat_i64(iv.data(), FRAME_ROWS);
        AggSpec sum;
        sum.op = AggOp::Sum;
        sum.value_col = 0;
        sum.out = "s";
        AggSpec count;
        count.op = AggOp::Count;
        count.value_col = -1;
        count.out = "c";
        const dstd::Vector<AggSpec> specs{sum, count};
        const dstd::Vector<const Series*> keys{&ks};
        const dstd::Vector<const Series*> values{&ivs};
        const auto groups = static_cast<std::size_t>(cs.groups);
        dstd::Vector<std::int64_t> want(groups, 0);
        dstd::Vector<std::int64_t> rows(groups, 0);
        dstd::Vector<std::int64_t> order;
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            const std::int64_t k = key[static_cast<std::size_t>(i)];
            const auto g = static_cast<std::size_t>(k);
            if (rows[g]++ == 0) order.push_back(k);
            want[g] += iv[static_cast<std::size_t>(i)];
        }
        for (const std::size_t threads :
             {cs.threads_from - 1, cs.threads_from}) {
            CAPTURE(threads);
            const PoolOf pool(threads);
            const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
                keys, values, specs,
                dftu_utils_test::span_of<dstd::String>({"k"})));
            REQUIRE(got.num_rows() == static_cast<std::int64_t>(order.size()));
            const std::int64_t* got_sum = got.columns[1].data<std::int64_t>();
            const std::int64_t* got_count = got.columns[2].data<std::int64_t>();
            bool same = true;
            for (std::size_t r = 0; same && r < order.size(); ++r) {
                const auto at = static_cast<std::int64_t>(r);
                const auto g = static_cast<std::size_t>(order[r]);
                same = (cs.text ? got.columns[0].string_at(at) ==
                                      dstd::fmt<"k{:07}">(order[r])
                                : got.columns[0].data<std::int64_t>()[r] ==
                                      order[r]) &&
                       got_sum[r] == want[g] && got_count[r] == rows[g];
            }
            CHECK(same);
        }
    }
}

TEST_CASE(
    "a sum and a mean over short text keys give a plain fold's groups whether "
    "the values come late or in every chunk") {
    // The numbering of short text counts the distinct values over all chunks:
    // a few hundred of them in each chunk, or thousands in the last rows, are
    // merged from the chunks' tables, and values in every chunk past one for
    // 16 rows are split by hash instead. A null key is one group of its own,
    // opened by its first null row.
    constexpr std::int64_t FRAME_ROWS = 999423;
    struct Shape {
        const char* name;
        std::int64_t hot;
        std::int64_t tail;        // distinct keys in the last rows, 0 for none
        std::int64_t every;       // distinct keys over all rows, 0 for none
        std::int64_t null_every;  // every this row a null key, 0 for none
    };
    for (const Shape& shape :
         {Shape{"late", 4, 9000, 0, 0}, Shape{"everywhere", 4, 0, 30000, 0},
          Shape{"few", 3, 0, 0, 0}, Shape{"few with nulls", 3, 0, 0, 11},
          Shape{"everywhere with nulls", 4, 0, 30000, 11}}) {
        CAPTURE(shape.name);
        std::mt19937_64 rng(41);
        dstd::Vector<std::int64_t> id(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<double> fv(static_cast<std::size_t>(FRAME_ROWS));
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            std::int64_t k = i % shape.hot;
            if (shape.tail > 0 && i >= FRAME_ROWS - shape.tail)
                k = shape.hot + (i - (FRAME_ROWS - shape.tail));
            if (shape.every > 0)
                k = static_cast<std::int64_t>(rng() % shape.every);
            if (shape.null_every > 0 &&
                i % shape.null_every == shape.null_every - 1)
                k = -1;
            id[static_cast<std::size_t>(i)] = k;
            fv[static_cast<std::size_t>(i)] =
                static_cast<double>(rng() % 100000) / 8.0;
        }
        dstd::Vector<dstd::String> text(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<dstd::StringView> views;
        dstd::Vector<std::uint8_t> present(
            static_cast<std::size_t>((FRAME_ROWS + 7) / 8), 0);
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            const std::int64_t k = id[static_cast<std::size_t>(i)];
            if (k >= 0) {
                text[static_cast<std::size_t>(i)] = dstd::fmt<"k{}">(k);
                present[static_cast<std::size_t>(i >> 3)] |=
                    static_cast<std::uint8_t>(1U << (i & 7));
            }
            views.push_back(text[static_cast<std::size_t>(i)]);
        }
        const Series ks =
            shape.null_every > 0
                ? Series::strings(dstd::Span<const dstd::StringView>(views),
                                  present.data())
                : Series::strings(dstd::Span<const dstd::StringView>(views));
        const Series fvs = Series::flat_f64(fv.data(), FRAME_ROWS);
        AggSpec sum;
        sum.op = AggOp::Sum;
        sum.value_col = 0;
        sum.out = "s";
        AggSpec mean;
        mean.op = AggOp::Mean;
        mean.value_col = 0;
        mean.out = "m";
        const dstd::Vector<AggSpec> specs{sum, mean};
        const dstd::Vector<const Series*> keys{&ks};
        const dstd::Vector<const Series*> values{&fvs};
        const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
            keys, values, specs,
            dftu_utils_test::span_of<dstd::String>({"k"})));
        // Slot 0 is the null key, slot k + 1 the key k.
        std::int64_t groups = 0;
        for (const std::int64_t k : id) groups = std::max(groups, k + 2);
        dstd::Vector<double> want_sum(static_cast<std::size_t>(groups), 0.0);
        dstd::Vector<std::int64_t> want_count(static_cast<std::size_t>(groups),
                                              0);
        dstd::Vector<std::int64_t> first_row(static_cast<std::size_t>(groups),
                                             -1);
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            const auto k =
                static_cast<std::size_t>(id[static_cast<std::size_t>(i)] + 1);
            want_sum[k] += fv[static_cast<std::size_t>(i)];
            ++want_count[k];
            if (first_row[k] < 0) first_row[k] = i;
        }
        dstd::Vector<std::int64_t> order;
        for (std::int64_t k = 0; k < groups; ++k)
            if (first_row[static_cast<std::size_t>(k)] >= 0) order.push_back(k);
        std::sort(order.begin(), order.end(),
                  [&](std::int64_t a, std::int64_t b) {
                      return first_row[static_cast<std::size_t>(a)] <
                             first_row[static_cast<std::size_t>(b)];
                  });
        REQUIRE(got.num_rows() == static_cast<std::int64_t>(order.size()));
        const double* got_sum = got.columns[1].data<double>();
        const double* got_mean = got.columns[2].data<double>();
        for (std::size_t g = 0; g < order.size(); ++g) {
            const auto k = static_cast<std::size_t>(order[g]);
            const double want = want_sum[k];
            CHECK(std::abs(got_sum[g] - want) <= 1e-9 * std::abs(want) + 1e-9);
            const double want_m = want / static_cast<double>(want_count[k]);
            CHECK(std::abs(got_mean[g] - want_m) <=
                  1e-9 * std::abs(want_m) + 1e-9);
        }
    }
}

TEST_CASE(
    "an integer key with one far value between the rows a sample reads keeps "
    "a plain fold's groups") {
    // The span of an integer key is first read from 512 rows spread over the
    // column. A key that spans little there but wide in all must not take the
    // short-range route, with or without nulls.
    const Input& in = input();
    const std::int64_t stride = in.rows / 512;
    AggSpec sum;
    sum.op = AggOp::Sum;
    sum.value_col = X;
    sum.out = "sum_x";
    AggSpec mean;
    mean.op = AggOp::Mean;
    mean.value_col = X;
    mean.out = "mean_x";
    const dstd::Vector<AggSpec> sums{sum, mean};
    for (const bool with_nulls : {false, true}) {
        CAPTURE(with_nulls);
        dstd::Vector<std::int64_t> v(static_cast<std::size_t>(in.rows));
        dstd::Vector<std::uint8_t> valid(
            static_cast<std::size_t>((in.rows + 7) / 8), 0);
        for (std::int64_t i = 0; i < in.rows; ++i) {
            v[static_cast<std::size_t>(i)] = i % 7;
            if (i % 9 != 8)
                valid[static_cast<std::size_t>(i >> 3)] |=
                    static_cast<std::uint8_t>(1U << (i & 7));
        }
        v[static_cast<std::size_t>(stride * 100 + 3)] = 5'000'000'000;
        const Series key =
            with_nulls ? Series::flat_i64(v.data(), in.rows, valid.data())
                       : Series::flat_i64(v.data(), in.rows);
        const DataFrame got = group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&key}), {"k"}, sums);
        CHECK(got.num_rows() == (with_nulls ? 9 : 8));
    }
}

TEST_CASE(
    "a sum and a mean over short text keys give a plain fold's groups whether "
    "the values come late or in every chunk") {
    // The numbering of short text counts the distinct values over all chunks:
    // a few hundred of them in each chunk, or thousands in the last rows, are
    // merged from the chunks' tables, and values in every chunk past one for
    // 16 rows are split by hash instead.
    constexpr std::int64_t FRAME_ROWS = 999423;
    struct Shape {
        const char* name;
        std::int64_t hot;
        std::int64_t tail;   // distinct keys in the last rows, 0 for none
        std::int64_t every;  // distinct keys over all rows, 0 for none
    };
    for (const Shape& shape :
         {Shape{"late", 4, 9000, 0}, Shape{"everywhere", 4, 0, 30000},
          Shape{"few", 3, 0, 0}}) {
        CAPTURE(shape.name);
        std::mt19937_64 rng(41);
        dstd::Vector<std::int64_t> id(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<double> fv(static_cast<std::size_t>(FRAME_ROWS));
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            std::int64_t k = i % shape.hot;
            if (shape.tail > 0 && i >= FRAME_ROWS - shape.tail)
                k = shape.hot + (i - (FRAME_ROWS - shape.tail));
            if (shape.every > 0)
                k = static_cast<std::int64_t>(rng() % shape.every);
            id[static_cast<std::size_t>(i)] = k;
            fv[static_cast<std::size_t>(i)] =
                static_cast<double>(rng() % 100000) / 8.0;
        }
        dstd::Vector<dstd::String> text(static_cast<std::size_t>(FRAME_ROWS));
        dstd::Vector<dstd::StringView> views;
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            text[static_cast<std::size_t>(i)] =
                dstd::fmt<"k{}">(id[static_cast<std::size_t>(i)]);
            views.push_back(text[static_cast<std::size_t>(i)]);
        }
        const Series ks =
            Series::strings(dstd::Span<const dstd::StringView>(views));
        const Series fvs = Series::flat_f64(fv.data(), FRAME_ROWS);
        AggSpec sum;
        sum.op = AggOp::Sum;
        sum.value_col = 0;
        sum.out = "s";
        AggSpec mean;
        mean.op = AggOp::Mean;
        mean.value_col = 0;
        mean.out = "m";
        const dstd::Vector<AggSpec> specs{sum, mean};
        const dstd::Vector<const Series*> keys{&ks};
        const dstd::Vector<const Series*> values{&fvs};
        const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
            keys, values, specs,
            dftu_utils_test::span_of<dstd::String>({"k"})));
        std::int64_t groups = 0;
        for (const std::int64_t k : id) groups = std::max(groups, k + 1);
        dstd::Vector<double> want_sum(static_cast<std::size_t>(groups), 0.0);
        dstd::Vector<std::int64_t> want_count(static_cast<std::size_t>(groups),
                                              0);
        dstd::Vector<std::int64_t> first_row(static_cast<std::size_t>(groups),
                                             -1);
        for (std::int64_t i = 0; i < FRAME_ROWS; ++i) {
            const auto k =
                static_cast<std::size_t>(id[static_cast<std::size_t>(i)]);
            want_sum[k] += fv[static_cast<std::size_t>(i)];
            ++want_count[k];
            if (first_row[k] < 0) first_row[k] = i;
        }
        dstd::Vector<std::int64_t> order;
        for (std::int64_t k = 0; k < groups; ++k)
            if (first_row[static_cast<std::size_t>(k)] >= 0) order.push_back(k);
        std::sort(order.begin(), order.end(),
                  [&](std::int64_t a, std::int64_t b) {
                      return first_row[static_cast<std::size_t>(a)] <
                             first_row[static_cast<std::size_t>(b)];
                  });
        REQUIRE(got.num_rows() == static_cast<std::int64_t>(order.size()));
        const double* got_sum = got.columns[1].data<double>();
        const double* got_mean = got.columns[2].data<double>();
        for (std::size_t g = 0; g < order.size(); ++g) {
            const auto k = static_cast<std::size_t>(order[g]);
            const double want = want_sum[k];
            CHECK(std::abs(got_sum[g] - want) <= 1e-9 * std::abs(want) + 1e-9);
            const double want_m = want / static_cast<double>(want_count[k]);
            CHECK(std::abs(got_mean[g] - want_m) <=
                  1e-9 * std::abs(want_m) + 1e-9);
        }
    }
}

TEST_CASE("a frame of a few morsels picks its route before any fold") {
    // The keys of its first rows alone choose the lanes or the by-key driver,
    // so no lane folds rows that are then dropped, and both give the fold.
    for (const bool as_text : {false, true}) {
        for (const std::int64_t groups : {100, 60000}) {
            CAPTURE(as_text);
            CAPTURE(groups);
            const LaneFrame f(200000, groups, as_text, false);
            for (const std::size_t threads : {1, 8}) {
                CAPTURE(threads);
                PoolOf pool(threads);
                const std::uint64_t before = agg_lane_starts();
                f.check();
                CHECK(agg_lane_starts() - before == (groups < 8000 ? 1U : 0U));
            }
        }
    }
}

TEST_CASE("a packed group-by holds at most 768 pages at any thread count") {
    // Each packer fills a page for each partition, so the pages in flight are
    // the packers times the partitions, whatever the pool's size.
    const Input& in = packed_input();
    dstd::Vector<AggSpec> sp;
    for (const AggSpec& a : specs())
        if (a.op == AggOp::Count || a.op == AggOp::Min || a.op == AggOp::Max ||
            (a.op == AggOp::Sum && a.value_col == Y))
            sp.push_back(a);
    const dstd::Vector<const Series*> keys{&in.shortkey};
    const dstd::Vector<dstd::String> names{"k"};
    const DataFrame want = reference(keys, in, names, sp);
    for (const std::size_t threads : {1, 2, 8, 24, 32}) {
        CAPTURE(threads);
        const PoolOf pool(threads);
        const std::uint64_t before = agg_packed_runs();
        const DataFrame got = dftu_utils_test::ok(
            dataframe::group_agg(keys, in.values(), sp, names));
        REQUIRE(agg_packed_runs() - before == 1U);
        CHECK(agg_packed_pages() > 0U);
        CHECK(agg_packed_pages() <= 768U);
        expect_equal(got, want);
    }
}

TEST_CASE(
    "frames of a few to many rows a group give the sums, minima and maxima "
    "of a fold") {
    SUBCASE("integer keys with 20 rows a group") {
        const LaneFrame f(140000, 7000, false, false);
        PoolOf one(1);
        f.check();
        PoolOf eight(8);
        f.check();
    }
    SUBCASE("integer keys with 18 rows a group") {
        const LaneFrame f(250000, 14000, false, false);
        PoolOf one(1);
        f.check();
        PoolOf eight(8);
        f.check();
    }
    SUBCASE("integer keys with 14 rows a group") {
        PoolOf one(1);
        LaneFrame(140000, 10000, false, false).check();
    }
    SUBCASE("integer keys with 15.6 rows a group") {
        PoolOf one(1);
        LaneFrame(250000, 16000, false, false).check();
    }
    SUBCASE("integer keys with 20000 groups and 20 rows each") {
        PoolOf one(1);
        LaneFrame(400000, 20000, false, false).check();
    }
    SUBCASE("text keys of two lanes up to 380000 rows are hashed") {
        PoolOf eight(8);
        LaneFrame(131072, 2000, true, false).check();
    }
    SUBCASE("text keys with an all-ones bitmap are the same keys") {
        PoolOf eight(8);
        LaneFrame(131072, 2000, true, true).check();
    }
    SUBCASE(
        "text keys of 400000 rows and 5000 groups, with and without a bitmap") {
        // Four lanes of 100,000 rows each hash their text.
        const LaneFrame f(400000, 5000, true, false);
        const LaneFrame bitmap(400000, 5000, true, true);
        PoolOf two(2);
        f.check();
        bitmap.check();
        PoolOf four(4);
        f.check();
        PoolOf eight(8);
        f.check();
    }
    SUBCASE("text keys stay with the drivers on a pool of one thread") {
        // Two or four lanes on one thread run one after the other, so the
        // pass that hashes or numbers the keys first never pays back.
        PoolOf one(1);
        LaneFrame(131072, 2000, true, false).check();
        LaneFrame(400000, 5000, true, false).check();
    }
    SUBCASE("text keys of a single lane stay with the drivers") {
        for (const std::size_t threads : {1, 8}) {
            CAPTURE(threads);
            PoolOf pool(threads);
            LaneFrame(131072, 5000, true, false).check();
            LaneFrame(300000, 5000, true, false).check();
        }
    }
}
