// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/hooked_source.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::uint64_t ROOMY = std::uint64_t{1} << 30;
constexpr std::uint64_t SMALL = std::uint64_t{1} << 17;
constexpr std::int64_t MORSELS = 12;
constexpr std::int64_t ROWS = 1024;
constexpr std::int64_t NO_FAILURE = -1;

MorselResult pull(Cursor& cursor, std::int64_t max_rows = ROWS) {
    coro::RunLoop loop;
    coro::CurrentScope bind{loop};
    return cursor.next(max_rows).get();
}

// What the scans of a source did: the sources and the cursors that are alive,
// and the reads so far.
struct Scans {
    int sources = 0;
    int open = 0;
    std::int64_t reads = 0;
    // The source answers try_next() with a read that only next() ends, as a
    // plugin does.
    bool waits = false;
    bool waiting = false;
    // The try_next() calls made with such a read under way.
    int repeated = 0;
    // The first morsel has no rows.
    bool empty_first = false;
};

// k is a scrambled distinct key, v the row number, p a key of 512 values.
std::int64_t cell_of(std::int64_t column, std::int64_t row) {
    constexpr std::int64_t SCRAMBLE = 7919;
    constexpr std::int64_t GROUPS = 512;
    return column == 0   ? row * SCRAMBLE % (MORSELS * ROWS)
           : column == 1 ? row
                         : row % GROUPS;
}

// A HookedSource whose cursor counts itself in `scans` and gives an error in
// place of morsel `fail_at`. It answers try_next() too.
class CountedSource : public test_types::HookedSource {
   public:
    CountedSource(Scans& scans, std::initializer_list<dstd::StringView> names,
                  std::int64_t fail_at, std::int64_t morsels, bool typed)
        : HookedSource(morsels, ROWS, names, cell_of, nullptr, typed),
          scans_(scans),
          fail_at_(fail_at) {
        ++scans_.sources;
    }
    ~CountedSource() override { --scans_.sources; }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        auto r = HookedSource::scan(req);
        if (!r) return r;
        r->cursor =
            dstd::make_unique<Counted>(std::move(r->cursor), scans_, fail_at_);
        return r;
    }

   private:
    class Counted : public Cursor {
       public:
        Counted(dstd::UniquePtr<Cursor> in, Scans& scans, std::int64_t fail_at)
            : in_(std::move(in)), scans_(scans), fail_at_(fail_at) {
            ++scans_.open;
        }
        ~Counted() override { --scans_.open; }

        coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
            ++scans_.reads;
            if (at_++ == fail_at_)
                co_return common::make_error<"the scan broke at morsel {}">(
                    common::ErrorCode::Io, fail_at_);
            scans_.waiting = false;
            auto reading = in_->next(max_rows);
            auto m = co_await std::move(reading).or_fail();
            if (m && scans_.empty_first && at_ == 1) {
                m->rows = 0;
                for (Series& c : m->columns) c = c.slice(0, 0);
            }
            co_return MorselResult(std::move(m));
        }

        bool try_next(std::int64_t max_rows, MorselResult& out) override {
            if (scans_.waits) {
                if (std::exchange(scans_.waiting, true)) ++scans_.repeated;
                return false;
            }
            out = pull(*this, max_rows);
            return true;
        }

       private:
        dstd::UniquePtr<Cursor> in_;
        Scans& scans_;
        std::int64_t fail_at_;
        std::int64_t at_ = 0;
    };

    Scans& scans_;
    std::int64_t fail_at_;
};

// The two inputs of a step. A step of one input reads the left one.
struct Inputs {
    Scans left;
    Scans right;
    std::int64_t left_fails = NO_FAILURE;
    std::int64_t right_fails = NO_FAILURE;
    // Whether the plans know their column types before they run.
    bool typed = true;

    LazyFrame left_plan(std::int64_t morsels = MORSELS) {
        return LazyFrame::scan(dstd::make_shared<CountedSource>(
            left, std::initializer_list<dstd::StringView>{"k", "v", "p"},
            left_fails, morsels, typed));
    }
    LazyFrame right_plan(std::int64_t morsels = MORSELS) {
        return LazyFrame::scan(dstd::make_shared<CountedSource>(
            right, std::initializer_list<dstd::StringView>{"k", "w"},
            right_fails, morsels, typed));
    }
    int open() const { return left.open + right.open; }
    std::int64_t reads() const { return left.reads + right.reads; }
};

struct Step {
    dstd::String name;
    dstd::Function<LazyFrame(Inputs&)> plan;
    std::uint64_t budget;
    // Whether the step reads its right input too.
    bool has_right = false;
    // Whether the step gives rows before its input ends.
    bool streams = false;
};

LazyFrame joined(Inputs& in, JoinHow how, std::int64_t left = MORSELS,
                 std::int64_t right = MORSELS) {
    return in.left_plan(left).join(in.right_plan(right), {"k"}, how);
}

// The left input with g, a key of 4 values.
LazyFrame with_groups(const LazyFrame& lf) {
    constexpr std::int64_t GROUPS = 4;
    return lf.with_column(
        "g", expr_arith(ArithOp::Mod, expr_col(1), expr_lit(GROUPS)));
}

// The registry column op `op` over v.
LazyFrame column_op(const LazyFrame& lf, dstd::StringView op,
                    std::int64_t first = 0, std::int64_t second = 0) {
    dftu_scalar a{};
    a.kind = DFTU_SCALAR_TAG_I64;
    a.value.i = first;
    dftu_scalar b = a;
    b.value.i = second;
    OpArgs args;
    args.str(1, "v").str(2, op).str(3, "").scalar(4, a).scalar(5, b).str(6, "");
    return lf.frame_op("dftu.frame.column_op", args, {}, lf.schema());
}

// `lf` with `column` as its last column, c.
LazyFrame with_column(const LazyFrame& lf, const Series& column) {
    OpArgs args;
    args.str(1, "c").series(2, column.handle());
    dstd::Vector<dstd::String> names = lf.schema();
    names.emplace_back("c");
    return lf.frame_op("dftu.frame.with_column", args, {}, std::move(names));
}

// `rows` lists of 4 numbers.
Series lists(std::int64_t rows) {
    constexpr std::int64_t CELLS = 4;
    const dstd::Vector<std::int64_t> cells(
        static_cast<std::size_t>(rows * CELLS), 1);
    dstd::Vector<std::int32_t> offsets;
    for (std::int64_t i = 0; i <= rows; ++i)
        offsets.push_back(static_cast<std::int32_t>(i * CELLS));
    return Series::list(offsets, Series::flat_i64(cells.data(), rows * CELLS));
}

// The window function `func` over v, by p and in the order of v.
LazyFrame window(const LazyFrame& lf, dftu_window_func func) {
    const char* part[] = {"p"};
    const char* order[] = {"v"};
    dstd::Vector<dftu_window_spec> specs(1);
    specs[0] = dftu_window_spec{};
    specs[0].func = func;
    specs[0].value = "v";
    specs[0].out = "w";
    if (func == DFTU_WINDOW_LAG)
        specs[0].param.offset = 1;
    else
        specs[0].param.frame = {
            0, 0, DFTU_WINDOW_UNBOUNDED, DFTU_WINDOW_FRAME_ROWS, 0.5, nullptr};
    OpArgs args;
    args.strlist(1, {part, 1}).strlist(2, {order, 1}).winlist(3, specs);
    dstd::Vector<dstd::String> names = lf.schema();
    names.emplace_back("w");
    return lf.frame_op("dftu.frame.window", args, {}, std::move(names));
}

dstd::Vector<Step> steps() {
    dstd::Vector<Step> out;
    const auto one = [&](dstd::StringView name, std::uint64_t budget,
                         dstd::Function<LazyFrame(LazyFrame)> op) {
        out.push_back(
            {dstd::String(name),
             [op = std::move(op)](Inputs& in) { return op(in.left_plan()); },
             budget});
    };
    const auto both = [&](dstd::StringView name, auto op) {
        one(name, ROOMY, op);
        one(dstd::fmt<"{} on disk">(name), SMALL, op);
    };
    const auto two = [&](dstd::StringView name, std::uint64_t budget,
                         dstd::Function<LazyFrame(Inputs&)> plan) {
        out.push_back({dstd::String(name), std::move(plan), budget, true});
    };
    both("unique", [](LazyFrame lf) { return lf.unique({"k"}); });
    both("head_by", [](LazyFrame lf) { return lf.head_by({"k"}, 1); });
    one("slice past the end", ROOMY,
        [](LazyFrame lf) { return lf.slice(ROWS, MORSELS * ROWS); });
    one("head", ROOMY, [](LazyFrame lf) { return lf.head(3 * ROWS / 2); });
    one("unpivot", ROOMY,
        [](LazyFrame lf) { return lf.unpivot({"k"}, {"v", "p"}); });
    one("column op by row", ROOMY,
        [](LazyFrame lf) { return column_op(lf, "dftu.series.abs"); });
    one("running column op", ROOMY,
        [](LazyFrame lf) { return column_op(lf, "dftu.series.cumsum"); });
    one("with a held column", ROOMY, [](LazyFrame lf) {
        const dstd::Vector<std::int64_t> cells(MORSELS * ROWS, 1);
        const Series column = Series::flat_i64(cells.data(), MORSELS * ROWS);
        return with_column(lf, column);
    });
    two("concat", ROOMY, [](Inputs& in) {
        return in.left_plan().select({"k"}).concat(
            in.right_plan().select({"k"}));
    });
    for (const std::uint64_t budget : {ROOMY, SMALL})
        one(budget == ROOMY ? "group_by_dynamic" : "group_by_dynamic on disk",
            budget, [](LazyFrame lf) {
                return lf.group_by_dynamic(
                    "v", 4 * ROWS, 4 * ROWS,
                    {GroupAgg{Agg::ListSorted, "k", "l", 0.0, "v"},
                     GroupAgg{Agg::Sum, "p", "s"}});
            });
    // The explode keeps a flat copy of a filtered list column.
    one("explode", ROOMY, [](LazyFrame lf) {
        const dstd::Vector<std::uint8_t> bits(MORSELS * ROWS / 8, 0xff);
        const Series all =
            Series::flat(TypeId::Bool, bits.data(), MORSELS * ROWS);
        return with_column(lf, lists(MORSELS * ROWS).filter(all)).explode("c");
    });
    for (Step& step : out) step.streams = true;
    both("sort", [](LazyFrame lf) { return lf.sort_by("k"); });
    both("group_by", [](LazyFrame lf) {
        return lf.group_by(dstd::String("k"), {GroupAgg{Agg::Sum, "v", "s"}});
    });
    one("topk", ROOMY,
        [](LazyFrame lf) { return lf.topk("k", MORSELS * ROWS / 2); });
    one("topk by a sort", SMALL,
        [](LazyFrame lf) { return lf.topk("k", MORSELS * ROWS / 2); });
    both("is_duplicated",
         [](LazyFrame lf) { return lf.select({"k"}).is_duplicated(); });
    both("to_dummies",
         [](LazyFrame lf) { return with_groups(lf).to_dummies("g"); });
    both("pivot", [](LazyFrame lf) {
        return with_groups(lf).pivot("k", "g", "v", "first");
    });
    both("pivot of sums", [](LazyFrame lf) {
        return with_groups(lf).pivot("k", "g", "v", "sum");
    });
    one("take", ROOMY, [](LazyFrame lf) {
        dstd::Vector<std::int64_t> rows;
        for (std::int64_t i = MORSELS * ROWS - 1; i >= 0; i -= 2)
            rows.push_back(i);
        return lf.take(std::move(rows));
    });
    one("tail", ROOMY,
        [](LazyFrame lf) { return lf.tail(MORSELS * ROWS / 2 + 1); });
    one("sample", ROOMY,
        [](LazyFrame lf) { return lf.sample(MORSELS * ROWS / 2); });
    one("null_count", ROOMY, [](LazyFrame lf) { return lf.null_count(); });
    one("describe", ROOMY, [](LazyFrame lf) { return lf.describe(); });
    one("whole column op", ROOMY, [](LazyFrame lf) {
        return column_op(lf, "dftu.series.rolling", 2, 1);
    });
    both("group transform", [](LazyFrame lf) {
        return dftu_utils_test::ok(lf.group_by({"k"}).cumsum());
    });
    both("window", [](LazyFrame lf) { return window(lf, DFTU_WINDOW_LAG); });
    both("window by figures",
         [](LazyFrame lf) { return window(lf, DFTU_WINDOW_FRAME_MIN); });
    for (const std::uint64_t budget : {ROOMY, SMALL})
        two(budget == ROOMY ? "compare_agg" : "compare_agg on disk", budget,
            [](Inputs& in) {
                in.typed = false;
                return in.left_plan()
                    .select({"k", "v"})
                    .compare_agg(in.right_plan().rename({"k", "v"}), 1);
            });
    two("inner join", ROOMY,
        [](Inputs& in) { return joined(in, JoinHow::Inner); });
    two("inner join on disk", SMALL,
        [](Inputs& in) { return joined(in, JoinHow::Inner); });
    two("outer join", ROOMY, [](Inputs& in) {
        return joined(in, JoinHow::Outer, MORSELS / 2, MORSELS);
    });
    two("outer join on disk", SMALL, [](Inputs& in) {
        return joined(in, JoinHow::Outer, MORSELS / 2, MORSELS);
    });
    const auto both_joins = [&](dstd::StringView name, auto plan) {
        two(name, ROOMY, plan);
        two(dstd::fmt<"{} on disk">(name), SMALL, plan);
    };
    both_joins("inner join in order", [](Inputs& in) {
        return joined(in, JoinHow::Inner).with_row_index("i");
    });
    both_joins("nest join",
               [](Inputs& in) { return joined(in, JoinHow::Nest); });
    both_joins("join of repeated keys", [](Inputs& in) {
        constexpr std::int64_t KEYS = MORSELS * ROWS / 4;
        return in.left_plan().join(
            in.right_plan().with_column(
                "k", expr_arith(ArithOp::Mod, expr_col(0), expr_lit(KEYS))),
            {"k"});
    });
    both_joins("asof", [](Inputs& in) {
        return in.left_plan().asof(in.right_plan(), "k", {},
                                   AsofDirection::Nearest);
    });
    both_joins("interval", [](Inputs& in) {
        constexpr std::int64_t WIDTH = 4;
        const LazyFrame ranges = in.right_plan().with_column(
            "hi", expr_arith(ArithOp::Add, expr_col(0), expr_lit(WIDTH)));
        return in.left_plan().interval(ranges, "k", "k", "hi", {}, true);
    });
    two("cross join on disk", SMALL / 8, [](Inputs& in) {
        return in.left_plan(1).slice(0, 8).join(in.right_plan(4), {}, {},
                                                JoinHow::Cross);
    });
    return out;
}

struct Gauges {
    std::size_t live = 0;
    std::size_t reserved = 0;
    std::size_t spilled = 0;

    static Gauges read() {
        const memory::Pool& root = memory::detail::Manager::get().root();
        Gauges out{root.live(), root.reserved()};
        for (const auto& e : memory::detail::external_stats())
            if (e.name == "spill") out.spilled += e.bytes;
        return out;
    }
    // What is held beyond `base`.
    Gauges past(const Gauges& base) const {
        return {live > base.live ? live - base.live : 0,
                reserved > base.reserved ? reserved - base.reserved : 0,
                spilled > base.spilled ? spilled - base.spilled : 0};
    }
    void raise(const Gauges& other) {
        live = std::max(live, other.live);
        reserved = std::max(reserved, other.reserved);
        spilled = std::max(spilled, other.spilled);
    }
};

dstd::String cells_of(const Morsel& m) {
    dstd::String out;
    for (std::int64_t i = 0; i < m.rows; ++i)
        for (const Series& c : m.columns)
            dstd::fmt_append<"{}|">(out, c.is_null(i) ? dstd::String("null")
                                                      : cell_to_string(c, i));
    return out;
}

bool is_join(const Step& step) {
    return step.name.find("join") != dstd::String::npos;
}

dstd::UniquePtr<Cursor> open(const Step& step, Inputs& in) {
    return dftu_utils_test::ok(
        step.plan(in).memory_budget(step.budget).open_cursor());
}

// Reads `step` to its end the first time, so what the runtime makes once is
// made.
void warm(const Step& step) {
    static dstd::Set<dstd::String> done;
    if (!done.insert(step.name).second) return;
    Inputs in;
    auto cursor = open(step, in);
    while (dftu_utils_test::ok(pull(*cursor))) {
    }
}

// What the fixed parts of a cursor and its plan may take after its end.
constexpr std::size_t FIXED_BYTES = std::size_t{16} << 10;

}  // namespace

TEST_CASE("a step gives its state back at its end") {
    for (const Step& step : steps()) {
        CAPTURE(step.name);
        warm(step);
        Inputs in;
        const Gauges base = Gauges::read();
        auto cursor = open(step, in);
        Gauges most;
        std::int64_t rows = 0;
        for (;;) {
            auto m = dftu_utils_test::ok(pull(*cursor));
            if (!m) break;
            rows += m->rows;
            m.reset();
            most.raise(Gauges::read().past(base));
        }
        const Gauges left = Gauges::read().past(base);
        CAPTURE(most.live);
        CAPTURE(left.live);
        CAPTURE(most.reserved);
        CHECK(rows > 0);
        CHECK(left.live < FIXED_BYTES);
        CHECK(left.reserved == 0);
        CHECK((most.spilled > 0) == (step.budget != ROOMY));
        CHECK(left.spilled == 0);
        CHECK(in.open() == 0);
        CHECK(in.right.sources == 0);
        const std::int64_t reads = in.reads();
        for (int again = 0; again < 2; ++again)
            CHECK_FALSE(dftu_utils_test::ok(pull(*cursor)).has_value());
        CHECK(in.reads() == reads);
    }
}

TEST_CASE("a step gives its state back on an error and gives the error again") {
    for (const Step& step : steps()) {
        for (const bool right : {false, true}) {
            if (right && !step.has_right) continue;
            CAPTURE(step.name);
            CAPTURE(right);
            warm(step);
            Inputs in;
            // The cross join reads one left morsel and four right ones, and the
            // head two.
            const bool cross = step.name.starts_with("cross");
            const std::int64_t at = cross                 ? (right ? 3 : 0)
                                    : step.name == "head" ? 1
                                                          : MORSELS / 2 - 1;
            (right ? in.right_fails : in.left_fails) = at;
            const Gauges base = Gauges::read();
            auto cursor = open(step, in);
            MorselResult last = dstd::Optional<Morsel>{};
            for (;;) {
                last = pull(*cursor);
                if (!last || !*last) break;
            }
            REQUIRE_FALSE(last.has_value());
            const dstd::String text(last.error().c_str());
            const Gauges left = Gauges::read().past(base);
            CAPTURE(left.live);
            CHECK(left.live < FIXED_BYTES);
            CHECK(left.reserved == 0);
            CHECK(left.spilled == 0);
            CHECK(in.open() == 0);
            const std::int64_t reads = in.reads();
            for (int again = 0; again < 2; ++again) {
                const MorselResult r = pull(*cursor);
                CHECK_FALSE(r.has_value());
                if (!r) CHECK(dstd::String(r.error().c_str()) == text);
            }
            CHECK(in.reads() == reads);
        }
    }
}

TEST_CASE("the rows a step gave stay valid after it freed its state") {
    for (const Step& step : steps()) {
        CAPTURE(step.name);
        Inputs in;
        auto cursor = open(step, in);
        dstd::Vector<Morsel> kept;
        dstd::Vector<dstd::String> want;
        for (;;) {
            auto m = dftu_utils_test::ok(pull(*cursor));
            if (!m) break;
            want.push_back(cells_of(*m));
            kept.push_back(std::move(*m));
        }
        REQUIRE_FALSE(kept.empty());
        bool same = true;
        for (std::size_t i = 0; i < kept.size(); ++i)
            same = same && cells_of(kept[i]) == want[i];
        CHECK(same);
        cursor.reset();
        same = true;
        for (std::size_t i = 0; i < kept.size(); ++i)
            same = same && cells_of(kept[i]) == want[i];
        CHECK(same);
    }
}

TEST_CASE("a step drops its input once it has read the last row") {
    for (const Step& step : steps()) {
        if (step.streams || is_join(step)) continue;
        CAPTURE(step.name);
        Inputs in;
        auto cursor = open(step, in);
        CHECK(in.left.open == 1);
        REQUIRE(dftu_utils_test::ok(pull(*cursor)).has_value());
        CHECK(in.open() == 0);
    }
}

TEST_CASE("a join drops its right plan once it has read it") {
    for (const Step& step : steps()) {
        if (!is_join(step)) continue;
        CAPTURE(step.name);
        Inputs in;
        auto cursor = open(step, in);
        CHECK(in.right.sources == 1);
        REQUIRE(dftu_utils_test::ok(pull(*cursor)).has_value());
        CHECK(in.right.open == 0);
        CHECK(in.right.sources == 0);
    }
}

TEST_CASE("unique and head_by drop their keys before they replay a spool") {
    // The keys outgrow half of the budget, and then hold far more than the read
    // buffers of the replay.
    constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
    for (const bool unique : {true, false}) {
        CAPTURE(unique);
        Inputs in;
        const LazyFrame rows = in.left_plan(8 * MORSELS);
        const LazyFrame plan =
            unique ? rows.unique({"v"}) : rows.head_by({"v"}, 1);
        const Gauges base = Gauges::read();
        auto cursor =
            dftu_utils_test::ok(plan.memory_budget(8 * MIB).open_cursor());
        std::size_t most = 0;
        std::size_t last = 0;
        while (dftu_utils_test::ok(pull(*cursor))) {
            last = Gauges::read().past(base).live;
            most = std::max(most, last);
        }
        CAPTURE(most);
        CHECK(most > 2 * MIB);
        CHECK(last < most / 2);
    }
}

TEST_CASE("a step drops its spooled rows once its sort has read them") {
    // Both spool the input in memory and read it back through a sort, which
    // holds a copy of the rows.
    constexpr std::uint64_t BUDGET = std::uint64_t{8} << 20;
    constexpr std::size_t COPY = MORSELS * ROWS * 3 * sizeof(std::int64_t);
    for (const bool pivots : {true, false}) {
        CAPTURE(pivots);
        Inputs in;
        const LazyFrame rows = in.left_plan();
        const LazyFrame plan =
            pivots ? with_groups(rows).pivot("k", "g", "v", "first")
                   : dftu_utils_test::ok(rows.group_by({"k"}).cumsum());
        const Gauges base = Gauges::read();
        auto cursor =
            dftu_utils_test::ok(plan.memory_budget(BUDGET).open_cursor());
        REQUIRE(dftu_utils_test::ok(pull(*cursor)).has_value());
        const Gauges held = Gauges::read().past(base);
        CAPTURE(held.live);
        CHECK(held.live > COPY / 2);
        CHECK(held.live < COPY * 3 / 2);
        CHECK(held.spilled == 0);
    }
}

TEST_CASE("a sort holds nothing of the join below it") {
    Inputs in;
    auto cursor = dftu_utils_test::ok(joined(in, JoinHow::Inner)
                                          .sort_by("v")
                                          .memory_budget(ROOMY)
                                          .open_cursor());
    REQUIRE(dftu_utils_test::ok(pull(*cursor)).has_value());
    CHECK(in.open() == 0);
    std::size_t joins = 0;
    for (const memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.path.ends_with("/join")) ++joins;
    CHECK(joins == 0);
}

TEST_CASE("a step that is read with try_next ends in the same way") {
    for (Step& step : steps()) {
        if (step.name != "tail" && step.name != "slice past the end" &&
            step.name != "unpivot")
            continue;
        // A step under a budget can leave the reading to next().
        step.budget = memory::NO_SPILL_BUDGET;
        for (const bool fails : {false, true}) {
            CAPTURE(step.name);
            CAPTURE(fails);
            Inputs in;
            if (fails) in.left_fails = MORSELS / 2;
            const Gauges base = Gauges::read();
            auto cursor = open(step, in);
            std::int64_t rows = 0;
            MorselResult last = dstd::Optional<Morsel>{};
            for (;;) {
                REQUIRE(cursor->try_next(ROWS, last));
                if (!last || !*last) break;
                rows += (*last)->rows;
            }
            CHECK(last.has_value() != fails);
            CHECK((rows > 0 || fails));
            const Gauges left = Gauges::read().past(base);
            CAPTURE(left.live);
            CHECK(left.live < FIXED_BYTES);
            CHECK(in.open() == 0);
            const std::int64_t reads = in.reads();
            MorselResult again = dstd::Optional<Morsel>{};
            REQUIRE(cursor->try_next(ROWS, again));
            CHECK(again.has_value() != fails);
            if (again) CHECK_FALSE(again->has_value());
            again = pull(*cursor);
            CHECK(again.has_value() != fails);
            if (again) CHECK_FALSE(again->has_value());
            CHECK(in.reads() == reads);
        }
    }
}

TEST_CASE("a step asks a source that has to wait only once") {
    for (const Step& step : steps()) {
        CAPTURE(step.name);
        Inputs in;
        in.left.waits = in.right.waits = true;
        auto cursor = open(step, in);
        std::int64_t rows = 0;
        for (;;) {
            MorselResult m = dstd::Optional<Morsel>{};
            if (!cursor->try_next(ROWS, m)) m = pull(*cursor);
            const auto got = dftu_utils_test::ok(std::move(m));
            if (!got) break;
            rows += got->rows;
        }
        CHECK(rows > 0);
        CHECK(in.left.repeated == 0);
        CHECK(in.right.repeated == 0);
    }
}

TEST_CASE("a reshape gives no morsel for an input morsel without rows") {
    for (const Step& step : steps()) {
        if (step.name != "unpivot") continue;
        for (const std::uint64_t budget : {ROOMY, memory::NO_SPILL_BUDGET}) {
            CAPTURE(budget);
            Inputs in;
            in.left.empty_first = true;
            auto cursor = dftu_utils_test::ok(
                step.plan(in).memory_budget(budget).open_cursor());
            std::int64_t morsels = 0;
            while (auto m = dftu_utils_test::ok(pull(*cursor))) {
                ++morsels;
                CHECK(m->rows > 0);
            }
            CHECK(morsels > 0);
        }
    }
}
