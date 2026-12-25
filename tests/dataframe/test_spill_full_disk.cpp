// SPDX-License-Identifier: MIT
// Each step that writes temporary files, on a disk that fills up at any point
// and with files that something else cut: the caller gets the reason and never
// a result with rows missing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;

namespace {

constexpr std::int64_t ROWS = 8'000;
constexpr std::int64_t MORSEL = 200;
constexpr std::uint64_t BUDGET = 32 << 10;

// The writes of this guard's life take `bytes` in all.
struct DiskRoom {
    explicit DiskRoom(std::int64_t bytes) {
        dstd::detail::set_disk_room(bytes);
    }
    ~DiskRoom() { dstd::detail::set_disk_room(-1); }
    DiskRoom(const DiskRoom&) = delete;
    DiskRoom& operator=(const DiskRoom&) = delete;
};

struct SpillDir {
    dstd::TempDir dir;
    dftu_utils_test::ScopedEnv var;
    SpillDir()
        : dir(dftu_utils_test::make_temp_dir("dftu_full_disk_",
                                             dstd::fs::temp_directory())),
          var(common::constants::SPILL_DIR_ENV, dir.path()) {}
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
};

DataFrame input() {
    dstd::Vector<std::int64_t> ts;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<std::int64_t> part;
    dstd::Vector<std::int64_t> end;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> text;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        ts.push_back(i);
        k.push_back(i * 7919 % ROWS);
        part.push_back(0);
        end.push_back(i + 1000);
        v.push_back(static_cast<double>(i % 997) * 0.5);
        text.push_back(dstd::fmt<"name-{}">(i));
    }
    return test_types::frame(
        {"ts", "k", "part", "end", "v", "text"},
        Series::flat_i64(ts.data(), ROWS), Series::flat_i64(k.data(), ROWS),
        Series::flat_i64(part.data(), ROWS), Series::flat_i64(end.data(), ROWS),
        Series::flat_f64(v.data(), ROWS), Series::strings(text));
}

LazyFrame running_median(const LazyFrame& in) {
    const char* part[] = {"part"};
    const char* order[] = {"ts"};
    dftu_window_spec median{};
    median.func = DFTU_WINDOW_FRAME_QUANTILE;
    median.value = "v";
    median.out = "median";
    median.param.frame = {
        1, DFTU_WINDOW_UNBOUNDED, 0, DFTU_WINDOW_FRAME_ROWS, 0.5, nullptr};
    OpArgs args;
    args.strlist(1, part).strlist(2, order).winlist(3, {&median, 1});
    return in.frame_op("dftu.frame.window", args, {},
                       {"ts", "k", "part", "end", "v", "text", "median"});
}

struct Step {
    dstd::StringView name;
    LazyFrame (*plan)(const DataFrame&, std::uint64_t budget);
};

LazyFrame scan(const DataFrame& df, std::uint64_t budget) {
    return df.lazy().memory_budget(budget);
}

const Step STEPS[] = {
    {"sort",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).sort_by("k");
     }},
    {"join",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).join(df.lazy().select({"k", "text"}), {"k"});
     }},
    {"group by",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).group_by("k", {GroupAgg{Agg::Sum, "v", "s"}});
     }},
    {"sliding windows",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget)
             .slice(0, ROWS / 4)
             .group_by_dynamic("ts", 1, 200, {GroupAgg{Agg::Sum, "v", "s"}});
     }},
    {"unique",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).unique({"text"});
     }},
    {"large window partition",
     [](const DataFrame& df, std::uint64_t budget) {
         return running_median(scan(df, budget));
     }},
    {"interval join",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget)
             .slice(ROWS / 2, 16)
             .interval(df.lazy().select({"v", "ts", "end"}), "ts", "ts", "end",
                       {}, false);
     }},
};

dstd::Vector<dstd::String> sorted_rows(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> rows;
    for (const DataFrame& part : parts) {
        dstd::Vector<Series> cols;
        for (const Series& c : part.columns) cols.push_back(c.materialize());
        for (std::int64_t r = 0; r < part.num_rows(); ++r) {
            KeyRefusal refusal;
            rows.push_back(row_key(cols, r, refusal));
        }
    }
    std::sort(rows.begin(), rows.end());
    return rows;
}

using Morsels = dstd::Vector<DataFrame>;

void cut_files(const SpillDir& dir) {
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
        if (e.kind == dstd::fs::FileKind::File)
            REQUIRE(dstd::fs::resize_file(e.path, 0).has_value());
}

// The morsels of `plan`. With `cut`, each file in it is emptied once `after`
// of them came out.
coro::CoroTask<dstd::Result<Morsels>> drain(LazyFrame plan,
                                            const SpillDir* cut = nullptr,
                                            std::size_t after = 0) {
    Morsels out;
    auto stream = plan.stream(MORSEL);
    while (true) {
        auto part = co_await stream.next();
        if (!part) break;
        if (!*part) co_return part->error();
        out.push_back(std::move(**part));
        if (cut != nullptr && out.size() == after) cut_files(*cut);
    }
    co_return out;
}

template <class T>
dstd::Result<T> run(coro::CoroTask<dstd::Result<T>> task) {
    return default_runtime().submit(std::move(task)).get();
}

void check_full(const dstd::Error& error, const SpillDir& dir) {
    const dstd::String text(error.message());
    INFO("error " << dstd::StringView(text));
    CHECK(error.is(dstd::Condition::NoSpace));
    CHECK(text.find("No space left on device") != dstd::String::npos);
    CHECK(text.find(dir.dir.path().str()) != dstd::String::npos);
    CHECK(text.find(common::constants::SPILL_DIR_ENV) != dstd::String::npos);
}

// Gives `read` a little more room until it works, and returns how often the
// disk was full.
template <class Read>
int fill_disk(const SpillDir& dir, Read&& read) {
    int full_count = 0;
    for (std::int64_t room = 0;; room = room == 0 ? 512 : room * 4) {
        CAPTURE(room);
        REQUIRE(room < std::int64_t{1} << 32);
        const auto got = [&] {
            const DiskRoom guard(room);
            return read();
        }();
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
        if (got) return full_count;
        check_full(got.error(), dir);
        ++full_count;
    }
}

}  // namespace

TEST_CASE("a full disk is the error of each step that spills") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const int full_count = fill_disk(dir, [&] { return run(drain(plan)); });
        CHECK(full_count > 1);
        // The same plan has every row once there is room.
        const auto want =
            sorted_rows(ok(run(drain(step.plan(df, memory::NO_SPILL_BUDGET)))));
        CHECK(sorted_rows(ok(run(drain(plan)))) == want);
    }
}

TEST_CASE("a full disk is the error of a collect past its budget") {
    const DataFrame df = input();
    const SpillDir dir;
    const LazyFrame plan = scan(df, BUDGET);
    CHECK(fill_disk(dir, [&] { return run(plan.collect(MORSEL)); }) > 1);
    CHECK(ok(run(plan.collect(MORSEL))).num_rows() == ROWS);
}

TEST_CASE("a failed write names the directory of its file after a change") {
    const DataFrame df = input();
    const SpillDir used;
    auto run_dir = ok(spill::Dir::create());
    auto writer = ok(spill::Writer::open(run_dir->run_path(0)));
    auto parts = ok(spill::PartFile::create());
    const SpillDir later;
    const DiskRoom none(0);
    const auto wrote = writer.write(df.columns, ROWS);
    REQUIRE_FALSE(wrote.has_value());
    check_full(wrote.error(), used);
    const auto added = parts->append(df.columns);
    REQUIRE_FALSE(added.has_value());
    check_full(added.error(), used);
}

TEST_CASE("files emptied by something else never lose rows without an error") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const auto want = sorted_rows(ok(run(drain(plan))));
        int error_count = 0;
        // A cut that comes too late to matter leaves every row.
        for (const std::size_t after : {1, 4, 16, 28}) {
            CAPTURE(after);
            const auto got = run(drain(plan, &dir, after));
            CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
            if (got) {
                CHECK(sorted_rows(*got) == want);
            } else {
                // A file emptied while it is written gets a hole of zeros.
                const auto code = common::errorcode_of(got.error());
                CHECK((code == common::ErrorCode::Io ||
                       code == common::ErrorCode::Parse));
                ++error_count;
            }
        }
        CHECK(error_count > 0);
    }
}
