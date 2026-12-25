// SPDX-License-Identifier: MIT
// The lazy is_duplicated and is_unique stay near their budget for keys of any
// length, answer under a hard cap with less room than the keys take, and flag
// the same rows from disk as from memory.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/nullable_strings.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/series_bit.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::int64_t MORSEL = 1024;

// `rows` rows of one text column `s`, made as they are read: row r holds the
// number r % distinct, padded to `width` bytes.
class TextRows final : public Source {
   public:
    TextRows(std::int64_t rows, std::int64_t distinct, std::size_t width)
        : rows_(rows), distinct_(distinct), width_(width) {}

    Schema schema() const override {
        const dstd::Vector<dstd::String> blank{""};
        Schema out;
        out.fields = {Field{"s", Series::strings(blank).data_type(), true}};
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Rows>(*this);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    class Rows final : public Cursor {
       public:
        explicit Rows(const TextRows& of)
            : rows_(of.rows_), distinct_(of.distinct_), width_(of.width_) {}

        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (at_ >= rows_) co_return MorselResult(dstd::nullopt);
            Morsel m;
            m.rows = std::min(MORSEL, rows_ - at_);
            dstd::Vector<dstd::String> text;
            text.reserve(static_cast<std::size_t>(m.rows));
            for (std::int64_t i = 0; i < m.rows; ++i) {
                dstd::String cell = dstd::to_string((at_ + i) % distinct_);
                cell.resize(std::max(cell.size(), width_), '.');
                text.push_back(std::move(cell));
            }
            m.columns.push_back(Series::strings(text));
            at_ += m.rows;
            co_return MorselResult(std::move(m));
        }

       private:
        std::int64_t rows_, distinct_;
        std::size_t width_;
        std::int64_t at_ = 0;
    };

    std::int64_t rows_, distinct_;
    std::size_t width_;
};

LazyFrame text_rows(std::int64_t rows, std::int64_t distinct,
                    std::size_t width) {
    return LazyFrame::scan(dstd::make_shared<TextRows>(rows, distinct, width));
}

// The rows of `f` whose flag is not want(row).
template <class Want>
std::int64_t wrong_flags(const DataFrame& f, Want want) {
    const Series c = f.columns[0].materialize();
    std::int64_t wrong = 0;
    for (std::int64_t i = 0; i < c.length(); ++i)
        wrong += c.is_null(i) || (bit(c, i) != 0) != want(i);
    return wrong;
}

struct Streamed {
    dstd::Vector<bool> flags;
    bool sorted = false;  // a sort ran under the first output morsel
};

coro::CoroTask<Streamed> stream_flags(LazyFrame lf) {
    Streamed out;
    auto g = lf.stream(MORSEL);
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        const DataFrame part = dftu_utils_test::ok(std::move(*df));
        if (out.flags.empty())
            for (const auto& p : memory::detail::pool_stats())
                out.sorted = out.sorted || p.path.ends_with("/sort");
        const Series c = part.columns[0].materialize();
        for (std::int64_t i = 0; i < c.length(); ++i)
            out.flags.push_back(bit(c, i));
    }
    co_return out;
}

Streamed streamed(const LazyFrame& lf) {
    return dftu_utils_test::ok(
        default_runtime().submit(stream_flags(lf)).get());
}

// The most live bytes past the first of the two morsels of `lf`.
coro::CoroTask<std::size_t> second_morsel_peak(LazyFrame lf,
                                               std::int64_t rows) {
    auto g = lf.stream(rows);
    auto first = co_await g.next();
    CHECK(dftu_utils_test::ok(std::move(*first)).num_rows() == rows);
    const std::size_t before = dftu_utils_test::live();
    dftu_utils_test::PeakSampler sampler;
    auto second = co_await g.next();
    const std::size_t peak = sampler.stop() - before;
    const DataFrame flags = dftu_utils_test::ok(std::move(*second));
    CHECK(flags.num_rows() == rows);
    CHECK(wrong_flags(flags, [](std::int64_t) { return true; }) == 0);
    co_return peak;
}

}  // namespace

TEST_CASE("very long keys are held one at a time") {
    constexpr std::int64_t ROWS = 8;
    constexpr std::size_t KEY = 8 * MIB;
    dstd::Vector<dstd::String> text;
    for (std::int64_t r = 0; r < ROWS; ++r) text.push_back(dstd::to_string(r));
    for (std::int64_t r = 0; r < ROWS; ++r) text.emplace_back(KEY, 'x');
    const DataFrame frame = test_types::frame({"s"}, Series::strings(text));
    const std::size_t peak = dftu_utils_test::ok(
        default_runtime()
            .submit(second_morsel_peak(frame.lazy().is_duplicated(), ROWS))
            .get());
    // A key and what it grows from.
    CHECK(peak <= 3 * KEY);
}

TEST_CASE("peak of long keys" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t BUDGET = 16 * MIB;
    // Half the budget for the counts, a quarter for the spooled rows, and the
    // rows in flight. The external sorts take two budgets at most.
    constexpr std::size_t COUNTED = BUDGET + BUDGET / 4;
    constexpr std::size_t SORTED = 2 * BUDGET;
    // The first plan starts the runtime, which keeps memory for each processor.
    CHECK(streamed(text_rows(1, 1, 1).is_duplicated()).flags.size() == 1);
    for (const std::size_t width : {std::size_t{100}, std::size_t{1000}}) {
        for (const std::size_t keys_mib :
             {std::size_t{2}, std::size_t{4}, std::size_t{6}, std::size_t{7},
              std::size_t{12}, std::size_t{48}}) {
            CAPTURE(width);
            CAPTURE(keys_mib);
            const auto rows = static_cast<std::int64_t>(keys_mib * MIB / width);
            const LazyFrame plan = text_rows(rows, rows, width)
                                       .memory_budget(BUDGET)
                                       .is_duplicated();
            const std::size_t before = dftu_utils_test::live();
            dftu_utils_test::PeakSampler sampler;
            const Streamed got = streamed(plan);
            const std::size_t peak = sampler.stop() - before;
            std::fprintf(stderr, "width %zu keys %zu MiB peak %zu KiB %s\n",
                         width, keys_mib, peak >> 10,
                         got.sorted ? "sorted" : "counted");
            CHECK(static_cast<std::int64_t>(got.flags.size()) == rows);
            CHECK(std::count(got.flags.begin(), got.flags.end(), true) == 0);
            CHECK(peak <= (got.sorted ? SORTED : COUNTED));
        }
    }
}

TEST_CASE("duplicate flags of long keys stay near their budget") {
    CHECK(fresh_process::run("peak of long keys", 300000).ok());
}

TEST_CASE("long keys under a sweep of hard caps" * doctest::skip()) {
    fresh_process::announce();
    // Keys of 1000 bytes: the first and the last third of the rows share
    // theirs.
    constexpr std::int64_t THIRD = 20'000;
    constexpr std::int64_t ROWS = 3 * THIRD;
    const LazyFrame rows = text_rows(ROWS, 2 * THIRD, 1000);
    if (memory::config().backend == memory::Backend::System) return;
    // The room is below the bytes of the keys in the first runs.
    for (const std::size_t room : {16, 32, 48, 64, 96, 160}) {
        for (const bool unique : {false, true}) {
            CAPTURE(room);
            CAPTURE(unique);
            const auto got = [&] {
                const CapGuard cap(cap_with(room * MIB));
                return default_runtime()
                    .submit((unique ? rows.is_unique() : rows.is_duplicated())
                                .collect(MORSEL))
                    .get();
            }();
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.c_str()));
            REQUIRE(got.has_value());
            CHECK(got->num_rows() == ROWS);
            CHECK(wrong_flags(*got, [&](std::int64_t r) {
                      return (r < THIRD || r >= 2 * THIRD) != unique;
                  }) == 0);
        }
    }
}

TEST_CASE("duplicate flags of long keys fit under a low hard cap") {
    CHECK(fresh_process::run("long keys under a sweep of hard caps", 300000)
              .ok());
}

TEST_CASE("duplicate flags from sorted rows equal those from counts") {
    constexpr std::int64_t ROWS = 6000;
    constexpr std::size_t LONG_TEXT = 5000;
    dstd::Vector<test_types::I> number(ROWS);
    dstd::Vector<test_types::S> text(ROWS);
    for (std::int64_t r = 0; r < ROWS; ++r) {
        const auto i = static_cast<std::size_t>(r);
        // The last row of each three repeats the one before it.
        if (r % 3 == 2) {
            number[i] = number[i - 1];
            text[i] = text[i - 1];
            continue;
        }
        if (r % 1999 != 0) number[i] = r * 7919 % 4001;
        if (r % 1501 == 0) continue;
        text[i] = r % 1000 == 0 ? dstd::String() : dstd::to_string(r % 4999);
        // Long texts that differ in their last byte only.
        if (r % 500 == 1) {
            text[i]->assign(LONG_TEXT, 'x');
            text[i]->back() = static_cast<char>('a' + r / 500 % 7);
        }
    }
    const auto numbers = [&] {
        dstd::Vector<std::int64_t> values;
        for (const test_types::I& v : number) values.push_back(v.value_or(0));
        return test_types::i64s(values, test_types::validity_of(number));
    };
    const auto texts = [&] { return strings_with_nulls(text); };
    for (const DataFrame& frame :
         {test_types::frame({"n"}, numbers()),
          test_types::frame({"t"}, texts()),
          test_types::frame({"n", "t"}, numbers(), texts())}) {
        CAPTURE(frame.columns.size());
        for (const bool unique : {false, true}) {
            CAPTURE(unique);
            const LazyFrame lazy = frame.lazy();
            const LazyFrame plan =
                unique ? lazy.is_unique() : lazy.is_duplicated();
            const Streamed counted = streamed(plan);
            const Streamed sorted = streamed(plan.memory_budget(1));
            CHECK_FALSE(counted.sorted);
            CHECK(sorted.sorted);
            CHECK(counted.flags.size() == static_cast<std::size_t>(ROWS));
            CHECK(std::count(counted.flags.begin(), counted.flags.end(), true) >
                  0);
            CHECK(sorted.flags == counted.flags);

            const DataFrame a = test_types::run(plan.collect(1000));
            const DataFrame b =
                test_types::run(plan.memory_budget(1).collect(1000));
            CHECK(a.names == b.names);
            CHECK(a.columns[0].type() == TypeId::Bool);
            CHECK(b.columns[0].type() == TypeId::Bool);
        }
    }
}
