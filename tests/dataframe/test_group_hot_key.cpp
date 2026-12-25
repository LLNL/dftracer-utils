// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <mmix_lcg.h>
#include <task_result.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>

// One group whose exact-quantile values pass the memory limit: it goes out in
// slices, and its quantiles are read from a sorted stream.

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;

namespace {

constexpr double NANF = std::numeric_limits<double>::quiet_NaN();
constexpr double INF = std::numeric_limits<double>::infinity();

std::uint64_t bits(double v) { return std::bit_cast<std::uint64_t>(v); }

// Ascending, NaN last; equal values by their bits.
bool ranks_before(double a, double b) {
    if (std::isnan(a) != std::isnan(b)) return std::isnan(b);
    if (a < b || b < a) return a < b;
    return bits(a) < bits(b);
}

AggSpec quantile_of_col(std::int32_t col, double q, Interpolation interp,
                        QuantileForm form = QuantileForm::PandasGroup) {
    AggSpec s{AggOp::Quantile, col, "q", q};
    s.interp = interp;
    s.form = form;
    return s;
}

AggStatePtr folded(dstd::Vector<AggSpec> specs, const Series& key,
                   dstd::Span<const Series* const> values) {
    AggStatePtr st = agg_new(std::move(specs));
    ok(agg_accumulate(*st, key, values));
    return st;
}

AggStatePtr over_the_wire(const AggState& st) {
    return ok(agg_deserialize(agg_serialize(st, true), true));
}

// The content of `st` with the kept values in one order.
dstd::String content(AggState& st) {
    for (auto& values : st.qv)
        std::sort(values.begin(), values.end(), ranks_before);
    return agg_serialize(st);
}

struct Total {
    static constexpr const char* NAME = "hot_key_total";
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    struct State {
        std::int64_t total = 0;
    };
    static dstd::Result<dstd::UniquePtr<Total>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<Total>();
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

// The most heap bytes held above the start, at the points that call note().
class Held {
   public:
    void note() { peak_ = std::max(peak_, live() - start_); }
    std::ptrdiff_t peak() const { return peak_; }

   private:
    static std::ptrdiff_t live() {
        return static_cast<std::ptrdiff_t>(
            memory::detail::Manager::get().root().live());
    }
    std::ptrdiff_t start_ = live();
    std::ptrdiff_t peak_ = 0;
};

struct KeptValue {
    std::uint32_t group;
    std::uint32_t slot;
    std::uint64_t bits;
};
struct KeptOrder {
    bool operator()(const KeptValue& x, const KeptValue& y) const {
        if (x.group != y.group) return x.group < y.group;
        if (x.slot != y.slot) return x.slot < y.slot;
        return ranks_before(std::bit_cast<double>(x.bits),
                            std::bit_cast<double>(y.bits));
    }
};

}  // namespace

TEST_CASE("the slices of a group merge in any order to the whole group") {
    auto reg = make_udaf<Total>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 60;
    dstd::Vector<std::int64_t> k, whole;
    dstd::Vector<double> num;
    dstd::Vector<dstd::String> text;
    dstd::Vector<bool> valid;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % 3);
        whole.push_back(i * 37 % 41);
        num.push_back(i % 13 == 0 ? NANF : static_cast<double>(i * 7 % 29) / 3);
        text.emplace_back(1, static_cast<char>('a' + i * 5 % 17));
        valid.push_back(i % 7 != 0);
    }
    const Series key = test_types::i64s(k), ints = test_types::i64s(whole),
                 texts = Series::strings(text),
                 nums = test_types::f64s(num, test_types::bits_of(valid));
    const dstd::Vector<const Series*> values{&nums, &ints, &texts};
    dstd::Vector<AggSpec> specs{
        quantile_of_col(0, 0.5, Interpolation::Midpoint),
        quantile_of_col(1, 0.9, Interpolation::Linear)};
    for (const AggOp op :
         {AggOp::Count, AggOp::Mean, AggOp::Var, AggOp::Min, AggOp::First,
          AggOp::Last, AggOp::Prod, AggOp::BitOr, AggOp::Pct, AggOp::ArgMaxPos,
          AggOp::BitwiseXor, AggOp::Distinct, AggOp::SetUnion})
        specs.push_back({op, 1, "x", 0.5});
    for (const AggOp op : {AggOp::ArgMax, AggOp::ListSorted, AggOp::TopK})
        specs.push_back({op, 2, "y", 3.0, 1});
    specs.push_back({AggOp::Corr, 1, "c", 0.0, 1});
    AggSpec udaf{AggOp::Udaf, 1, "u"};
    udaf.fn = Total::NAME;
    specs.push_back(udaf);
    const AggStatePtr st = folded(specs, key, values);

    constexpr std::int64_t G = 1;
    const std::size_t n0 = st->qv[G * 2].size(), n1 = st->qv[G * 2 + 1].size();
    REQUIRE(n0 > 3);
    REQUIRE(n1 == 20);
    dstd::Vector<AggStatePtr> slices;
    slices.push_back(agg_extract_slice(*st, G, 0, 0, 3, false));
    slices.push_back(agg_extract_slice(*st, G, 0, 3, n0, false));
    slices.push_back(agg_extract_slice(*st, G, 1, 0, 5, true));
    slices.push_back(agg_extract_slice(*st, G, 1, 5, n1, false));
    CHECK(slices[1]->qv[0].size() == n0 - 3);
    CHECK(slices[2]->qv[0].empty());

    // A piece with no list leaves the list as it is, and does not sort it.
    const AggStatePtr held = folded(specs, key, values);
    const auto lists = held->lst;
    agg_merge(*held, *slices[0]);
    CHECK(held->lst == lists);

    AggStatePtr want = agg_new(specs);
    agg_merge(*want, *over_the_wire(*agg_extract_group(*st, G)));
    const dstd::String wanted = content(*want);
    std::array<std::size_t, 4> order{0, 1, 2, 3};
    do {
        CAPTURE(order[0] * 1000 + order[1] * 100 + order[2] * 10 + order[3]);
        AggStatePtr got = agg_new(specs);
        for (const std::size_t i : order)
            agg_merge(*got, *over_the_wire(*slices[i]));
        REQUIRE(agg_group_count(*got) == 1);
        CHECK(content(*got) == wanted);
        ok(agg_check(*got));
    } while (std::next_permutation(order.begin(), order.end()));
}

TEST_CASE("quantiles of a sorted stream have the bits of the in-memory ones") {
    dstd::Vector<dstd::Vector<double>> groups{{},
                                              {5.0},
                                              {2.0, 1.0},
                                              {3.0, NANF, 1.0, 2.0},
                                              {NANF},
                                              {NANF, -NANF, 1.0},
                                              {0.0, -0.0},
                                              {-0.0, 0.0, -1.0},
                                              {-INF, 5.0},
                                              {95.7, INF},
                                              {INF, -INF, 1.0}};
    std::uint64_t seed = 5;
    for (const std::size_t n : {100u, 1001u}) {
        groups.emplace_back();
        for (std::size_t i = 0; i < n; ++i) {
            seed = mmix_lcg_step(seed);
            groups.back().push_back(
                i % 97 == 0 ? NANF : static_cast<double>(seed >> 40) / 7.0);
        }
    }
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> num, other;
    dstd::Vector<bool> valid;
    for (std::size_t g = 0; g < groups.size(); ++g) {
        // A null row too, which is the only row of the first group.
        k.push_back(static_cast<std::int64_t>(g));
        num.push_back(1.0);
        valid.push_back(false);
        for (const double v : groups[g]) {
            k.push_back(static_cast<std::int64_t>(g));
            num.push_back(v);
            valid.push_back(true);
        }
    }
    for (const double v : num) other.push_back(v * -3.0);
    const auto present = test_types::bits_of(valid);
    const Series key = test_types::i64s(k), a = test_types::f64s(num, present),
                 b = test_types::f64s(other, present);
    // The fold refuses a NaN level, so it is set after the fold.
    constexpr double NO_LEVEL = 0.125;
    dstd::Vector<AggSpec> specs{{AggOp::Mean, 0, "mean"}};
    for (const std::int32_t col : {0, 1})
        for (const QuantileForm form :
             {QuantileForm::PandasGroup, QuantileForm::Numpy})
            for (const Interpolation interp :
                 {Interpolation::Linear, Interpolation::Nearest,
                  Interpolation::Lower, Interpolation::Higher,
                  Interpolation::Midpoint})
                for (const double q : {0.0, 0.25, 0.5, 0.95, 1.0, NO_LEVEL})
                    specs.push_back(quantile_of_col(col, q, interp, form));
    const dstd::Vector<const Series*> values{&a, &b};
    const AggStatePtr st = folded(specs, key, values);
    for (AggSpec& s : st->specs)
        if (s.param == NO_LEVEL) s.param = NANF;
    const DataFrame want = agg_finalize_values(*st);
    REQUIRE(st->ngroups() == static_cast<std::int64_t>(groups.size()));

    for (std::size_t g = 0; g < groups.size(); ++g)
        for (const std::size_t step : {1u, 64u}) {
            dstd::Vector<dstd::Optional<double>> row(specs.size(), -7.0);
            for (const std::size_t slot : {0u, 1u}) {
                dstd::Vector<double> sorted = st->qv[g * st->n_qv + slot];
                std::sort(sorted.begin(), sorted.end(), ranks_before);
                std::size_t at = 0;
                auto next = [&]() -> dstd::Result<dstd::Span<const double>> {
                    const std::size_t from = at;
                    at = std::min(at + step, sorted.size());
                    return dstd::Span<const double>(sorted.data() + from,
                                                    at - from);
                };
                ok(agg_finalize_sorted(*st, slot, sorted.size(), next, row));
            }
            CHECK(row[0] == -7.0);
            for (std::size_t s = 1; s < specs.size(); ++s) {
                CAPTURE(g);
                CAPTURE(s);
                const Series& cell = want.columns[s];
                const auto r = static_cast<std::int64_t>(g);
                REQUIRE(row[s].has_value() == !cell.is_null(r));
                if (row[s])
                    CHECK(bits(*row[s]) == bits(cell.data<double>()[r]));
            }
        }
}

TEST_CASE("a sorted stream that fails or has another length is an error") {
    const Series key = test_types::i64s({1, 1, 1}),
                 num = test_types::f64s({1.0, 2.0, 3.0});
    const dstd::Vector<const Series*> values{&num};
    const AggStatePtr st =
        folded({quantile_of_col(0, 0.5, Interpolation::Linear)}, key, values);
    dstd::Vector<dstd::Optional<double>> row(1);
    for (const std::size_t count : {2u, 4u}) {
        std::size_t calls = 0;
        auto once = [&]() -> dstd::Result<dstd::Span<const double>> {
            return calls++ == 0 ? num.values<double>()
                                : dstd::Span<const double>{};
        };
        dftu_utils_test::expect_condition(
            agg_finalize_sorted(*st, 0, count, once, row),
            dstd::Condition::Internal);
    }
    auto fails = []() -> dstd::Result<dstd::Span<const double>> {
        return dstd::Unexpected(
            dstd::Error::from_format<"no {}">(dstd::Condition::Io, "disk"));
    };
    dftu_utils_test::expect_condition(
        agg_finalize_sorted(*st, 0, 3, fails, row), dstd::Condition::Io);
}

TEST_CASE("one group of 10 times the limit finishes under the limit") {
    constexpr std::size_t LIMIT = std::size_t{1} << 20;
    constexpr std::size_t VALUES = 10 * LIMIT / sizeof(double);
    constexpr std::size_t CUT = LIMIT / 8 / sizeof(double);
    constexpr std::size_t BLOCK = 4096;
    const dstd::Vector<AggSpec> specs{
        quantile_of_col(0, 0.5, Interpolation::Midpoint),
        quantile_of_col(0, 0.99, Interpolation::Linear),
        {AggOp::Mean, 0, "mean"}};
    auto blobs = ok(common::SpillFile::create());
    dstd::Vector<dstd::Pair<std::uint64_t, std::size_t>> pieces;
    DataFrame want;
    {
        dstd::Vector<double> num(VALUES);
        std::uint64_t seed = 11;
        for (double& v : num) {
            seed = mmix_lcg_step(seed);
            v = static_cast<double>(seed >> 30) / 3.0;
        }
        const Series key = test_types::i64s(dstd::Vector<std::int64_t>(VALUES)),
                     a = test_types::f64s(std::move(num));
        const dstd::Vector<const Series*> values{&a};
        const AggStatePtr st = folded(specs, key, values);
        want = agg_finalize_values(*st);
        Held held;
        for (std::size_t at = 0; at < VALUES; at += CUT) {
            const AggStatePtr piece = agg_extract_slice(
                *st, 0, 0, at, std::min(at + CUT, VALUES), at == 0);
            const dstd::String blob = agg_serialize(*piece, true);
            held.note();
            pieces.emplace_back(ok(blobs->append(blob.data(), blob.size())),
                                blob.size());
        }
        CHECK(held.peak() < static_cast<std::ptrdiff_t>(LIMIT));
    }
    REQUIRE(pieces.size() > 10);

    Held held;
    AggStatePtr rest = agg_new(specs);
    common::ExternalSorter<KeptValue, KeptOrder> sorter({}, LIMIT / 4);
    std::size_t count = 0;
    for (const auto& [offset, size] : pieces) {
        dstd::String blob(size, '\0');
        ok(blobs->read(offset, blob.data(), size));
        const AggStatePtr piece = ok(agg_deserialize(blob, true));
        for (const double v : piece->qv[0]) ok(sorter.add({0, 0, bits(v)}));
        count += piece->qv[0].size();
        held.note();
        piece->qv[0].clear();
        agg_merge(*rest, *piece);
    }
    REQUIRE(count == VALUES);
    CHECK(sorter.runs() > 0);
    dstd::Vector<KeptValue> records(BLOCK);
    dstd::Vector<double> block(BLOCK);
    auto next = [&]() -> dstd::Result<dstd::Span<const double>> {
        const std::size_t got = ok(sorter.next(records));
        for (std::size_t i = 0; i < got; ++i)
            block[i] = std::bit_cast<double>(records[i].bits);
        held.note();
        return dstd::Span<const double>(block.data(), got);
    };
    dstd::Vector<dstd::Optional<double>> row(specs.size());
    ok(agg_finalize_sorted(*rest, 0, count, next, row));
    CHECK(held.peak() > 0);
    CHECK(held.peak() < static_cast<std::ptrdiff_t>(LIMIT));

    for (const std::size_t s : {0u, 1u}) {
        REQUIRE(row[s].has_value());
        CHECK(bits(*row[s]) == bits(want.columns[s].data<double>()[0]));
    }
    CHECK(agg_finalize_values(*rest).columns[2].data<double>()[0] ==
          want.columns[2].data<double>()[0]);
}
