// SPDX-License-Identifier: MIT
// A join whose right side outgrows the memory budget runs partitioned on disk
// and gives the rows of the in-memory join, checked against a nested loop.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/hooked_source.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/selection_over.h>
#include <dataframe/series_reprs.h>
#include <dataframe/spill_slot.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/internal/node_registry.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <mmix_lcg.h>
#include <task_result.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <runtime/cap_wait.h>
#endif

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

struct Rng {
    std::uint64_t x;
    std::uint64_t next(std::uint64_t m) {
        x = mmix_lcg_step(x);
        return (x >> 33) % m;
    }
};

using Cell = dstd::Optional<std::int64_t>;

struct Table {
    dstd::Vector<Cell> key;
    dstd::Vector<std::int64_t> value;
};

// Ten percent null keys, and one key that holds `skew` percent of the rows.
Table random_table(Rng& rng, int n, int keys, int skew, std::int64_t scale) {
    Table t;
    for (int i = 0; i < n; ++i) {
        if (rng.next(10) == 0)
            t.key.push_back(dstd::nullopt);
        else if (static_cast<int>(rng.next(100)) < skew)
            t.key.push_back(3);
        else
            t.key.push_back(static_cast<std::int64_t>(rng.next(keys)));
        t.value.push_back(i * scale);
    }
    return t;
}

DataFrame frame_of(const Table& t, dstd::StringView key,
                   dstd::StringView value) {
    dstd::Vector<std::int64_t> k;
    dstd::Vector<std::uint8_t> bits((t.key.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < t.key.size(); ++i) {
        k.push_back(t.key[i].value_or(0));
        if (t.key[i]) bits[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    }
    DataFrame f = test_types::frame(
        {dstd::String(key), dstd::String(value)},
        Series::flat_i64(k.data(), static_cast<std::int64_t>(k.size()),
                         bits.data()),
        Series::flat_i64(t.value.data(),
                         static_cast<std::int64_t>(t.value.size())));
    return f;
}

dstd::String text(const Cell& c) { return c ? dstd::to_string(*c) : "n"; }

dstd::Vector<dstd::String> rows_of(const DataFrame& f) {
    dstd::Vector<dstd::String> out;
    dstd::Vector<Series> cols;
    for (const Series& c : f.columns) cols.push_back(c.materialize());
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        dstd::String row;
        for (const Series& c : cols)
            row += dstd::fmt<"{},">(
                (c.is_null(r) ? dstd::String("n")
                              : dstd::to_string(c.data<std::int64_t>()[r])));
        out.push_back(row);
    }
    std::sort(out.begin(), out.end());
    return out;
}

// The sorted rows of a join of the row texts `left` and `right`, by a loop over
// each pair. `none` is the text of a side with no row.
template <class Matches>
dstd::Vector<dstd::String> nested_loop(dstd::Span<const dstd::String> left,
                                       dstd::Span<const dstd::String> right,
                                       dstd::StringView none, JoinHow how,
                                       Matches&& matches) {
    dstd::Vector<dstd::String> out;
    const auto add = [&](dstd::StringView l, dstd::StringView r) {
        out.push_back(dstd::fmt<"{}{}">(l, r));
    };
    dstd::Vector<char> matched(right.size(), 0);
    for (std::size_t i = 0; i < left.size(); ++i) {
        bool has_match = false;
        for (std::size_t j = 0; j < right.size(); ++j) {
            if (!matches(i, j)) continue;
            has_match = true;
            matched[j] = 1;
            if (how != JoinHow::Semi && how != JoinHow::Anti)
                add(left[i], right[j]);
        }
        if (how == JoinHow::Semi ? has_match
                                 : how == JoinHow::Anti && !has_match)
            add(left[i], "");
        if (!has_match && (how == JoinHow::Left || how == JoinHow::Outer))
            add(left[i], none);
    }
    if (how == JoinHow::Right || how == JoinHow::Outer)
        for (std::size_t j = 0; j < right.size(); ++j)
            if (!matched[j]) add(none, right[j]);
    std::sort(out.begin(), out.end());
    return out;
}

// The nested-loop join of left(lk, lv) and right(rk, rv) on lk == rk.
dstd::Vector<dstd::String> reference(const Table& l, const Table& r,
                                     JoinHow how) {
    const auto rows = [](const Table& t) {
        dstd::Vector<dstd::String> out;
        for (std::size_t i = 0; i < t.key.size(); ++i)
            out.push_back(dstd::fmt<"{},{},">(text(t.key[i]), t.value[i]));
        return out;
    };
    return nested_loop(
        rows(l), rows(r), "n,n,", how, [&](std::size_t i, std::size_t j) {
            return l.key[i] && r.key[j] && *l.key[i] == *r.key[j];
        });
}

LazyFrame make_join_plan(const DataFrame& l, const DataFrame& r, JoinHow how,
                         std::uint64_t budget, dstd::StringView suffix) {
    const LazyFrame left =
        LazyFrame::scan(dstd::make_shared<InMemorySource>(
                            DataFrame{l.names,
                                      [&] {
                                          dstd::Vector<Series> c;
                                          for (const auto& s : l.columns)
                                              c.push_back(s.share());
                                          return c;
                                      }()}))
            .memory_budget(budget);
    const LazyFrame right = LazyFrame::scan(dstd::make_shared<InMemorySource>(
        DataFrame{r.names, [&] {
                      dstd::Vector<Series> c;
                      for (const auto& s : r.columns) c.push_back(s.share());
                      return c;
                  }()}));
    return left.join(right, {"lk"}, {"rk"}, how, dstd::String(suffix));
}

dstd::Result<DataFrame> join_result(const DataFrame& l, const DataFrame& r,
                                    JoinHow how, std::uint64_t budget,
                                    dstd::StringView suffix = "") {
    return dftracer::utils::default_runtime()
        .submit(make_join_plan(l, r, how, budget, suffix).collect(200))
        .get();
}

// Streams the join, since a collect would write its rows to disk again under
// the budget of the join. The morsels are few rows each, because a partition
// keeps its first ones in memory.
DataFrame streamed_join(const DataFrame& l, const DataFrame& r, JoinHow how,
                        std::uint64_t budget, dstd::StringView suffix = "") {
    constexpr std::int64_t NUM_ROWS = 16;
    const std::size_t before = test_types::spill_slot_bytes();
    std::size_t most = before;
    dstd::Vector<DataFrame> parts = test_types::morsels(
        make_join_plan(l, r, how, budget, suffix), NUM_ROWS,
        [&] { most = std::max(most, test_types::spill_slot_bytes()); });
    CHECK((most > before) ==
          (budget != memory::NO_SPILL_BUDGET && !parts.empty()));
    if (!parts.empty())
        return dftu_utils_test::ok(exec::join_parts_now(std::move(parts)));
    // No part names no column, which a collect of no rows does.
    DataFrame none =
        dftu_utils_test::ok(join_result(l, r, how, budget, suffix));
    CHECK(none.num_rows() == 0);
    return none;
}

DataFrame join(const DataFrame& l, const DataFrame& r, JoinHow how,
               std::uint64_t budget, dstd::StringView suffix = "") {
    return dftu_utils_test::ok(join_result(l, r, how, budget, suffix));
}

// One row per left row: its two columns and the list of (rk, rv) cells, in
// the list's order; the rows sorted.
dstd::Vector<dstd::String> nest_rows_of(const DataFrame& f) {
    const Series lk = f.column("lk").materialize();
    const Series lv = f.column("lv").materialize();
    const Series m = f.column("m").materialize();
    const Series rows = m.child(0);
    const Series rk = rows.child(0).materialize();
    const Series rv = rows.child(1).materialize();
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = 0; i < f.num_rows(); ++i) {
        dstd::String row = dstd::fmt<"{},{}:">(
            (lk.is_null(i) ? dstd::String("n")
                           : dstd::to_string(lk.data<std::int64_t>()[i])),
            lv.data<std::int64_t>()[i]);
        for (std::int32_t j = m.offsets()[i]; j < m.offsets()[i + 1]; ++j)
            row += dstd::fmt<"{}={};">(rk.data<std::int64_t>()[j],
                                       rv.data<std::int64_t>()[j]);
        out.push_back(row);
    }
    std::sort(out.begin(), out.end());
    return out;
}

// The right side of a spilled join must outgrow the budget, at three times the
// largest budget below, at 16 bytes a row.
constexpr int LARGEST_BUDGET = 4096;
constexpr int RIGHT_ROWS = 3 * LARGEST_BUDGET / 16;
constexpr int LEFT_ROWS = RIGHT_ROWS / 4;

// Left rows over null keys, key 3 and a few others, and right keys of the same
// kind with key 3 holding most. The right values are left to the caller.
void block_keys(Table& l, Table& r) {
    for (int i = 0; i < LEFT_ROWS; ++i) {
        l.key.push_back(i % 7 == 0   ? Cell()
                        : i % 3 == 0 ? Cell(i % 11)
                                     : Cell(3));
        l.value.push_back(i);
    }
    for (int i = 0; i < RIGHT_ROWS; ++i)
        r.key.push_back(i % 13 == 0  ? Cell()
                        : i % 9 == 0 ? Cell(i % 17)
                                     : Cell(3));
}

// As block_keys, with right values that are a function of the key (a lookup
// needs that).
void block_tables(Table& l, Table& r) {
    block_keys(l, r);
    for (int i = 0; i < RIGHT_ROWS; ++i)
        r.value.push_back(r.key[i] ? *r.key[i] * 10 : i);
}

dstd::String error_of(const DataFrame& l, const DataFrame& r, JoinHow how,
                      std::uint64_t budget) {
    const auto result = join_result(l, r, how, budget);
    if (result.has_value()) return "";
    dftu_utils_test::expect_error(
        result, dftracer::utils::common::ErrorCode::InvalidArgument);
    return result.error().c_str();
}

// Every row of `parts` as text, in the order they came.
dstd::Vector<dstd::String> texts_of(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> out;
    for (const DataFrame& f : parts) {
        dstd::Vector<dstd::Vector<dstd::String>> columns;
        for (const Series& c : f.columns) columns.push_back(cell_texts(c));
        for (std::int64_t r = 0; r < f.num_rows(); ++r) {
            dstd::String row;
            for (const auto& c : columns)
                dstd::fmt_append<"{}|">(row, c[static_cast<std::size_t>(r)]);
            out.push_back(std::move(row));
        }
    }
    return out;
}

dstd::Vector<dstd::String> sorted_texts_of(const DataFrame& f) {
    auto out = texts_of({&f, 1});
    std::sort(out.begin(), out.end());
    return out;
}

// The nested-loop join of `l` and `r` on the text of their first columns, as
// sorted_texts_of gives it.
dstd::Vector<dstd::String> text_reference(const DataFrame& l,
                                          const DataFrame& r, JoinHow how) {
    const auto lk = cell_texts(l.columns[0]), rk = cell_texts(r.columns[0]);
    return nested_loop(texts_of({&l, 1}), texts_of({&r, 1}), "<null>|<null>|",
                       how, [&](std::size_t i, std::size_t j) {
                           return lk[i] == rk[j] && lk[i] != "<null>";
                       });
}

std::int64_t most_rows(dstd::Span<const DataFrame> parts) {
    std::int64_t most = 0;
    for (const DataFrame& f : parts) most = std::max(most, f.num_rows());
    return most;
}

// The outputs of a probe of `left` cut at `bytes`, and of the flush after it.
dstd::Vector<DataFrame> probe_in_parts(HashJoin& join, const DataFrame& left,
                                       std::uint64_t bytes) {
    dstd::Vector<DataFrame> out;
    ProbePlace at;
    do {
        out.push_back(dftu_utils_test::ok(join.probe_some(left, at, bytes)));
    } while (at.left < left.num_rows());
    FlushPlace rest;
    for (;;) {
        DataFrame part = dftu_utils_test::ok(
            join.flush_some(left.names, left.columns, rest, bytes));
        if (part.num_rows() == 0) return out;
        out.push_back(std::move(part));
    }
}

// `rows` keys in [0, keys), one row in seven null.
Series key_column(Rng& rng, int rows, std::uint64_t keys, TypeId type) {
    dstd::Vector<std::int64_t> v;
    dstd::Vector<double> d;
    dstd::Vector<dstd::String> s;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(rows + 7) / 8, 0);
    for (int i = 0; i < rows; ++i) {
        // Wide steps, so an integer key is hashed when there are many.
        const std::uint64_t k = rng.next(keys);
        v.push_back(static_cast<std::int64_t>(k * (keys > 20 ? 100'003 : 1)));
        d.push_back(static_cast<double>(k) / 2);
        s.push_back(dstd::fmt<"key {}">(k));
        if (i % 7 != 0)
            valid[static_cast<std::size_t>(i) >> 3] |=
                static_cast<std::uint8_t>(1U << (i & 7));
    }
    if (type == TypeId::Float64)
        return Series::flat_f64(d.data(), rows, valid.data());
    if (type == TypeId::String) return Series::strings(s);
    return Series::flat_i64(v.data(), rows, valid.data());
}

// `rows` rows whose text is a few bytes, and `wide` bytes in one row of ten.
Series text_column(int rows, int wide, char fill) {
    dstd::Vector<dstd::String> s;
    for (int i = 0; i < rows; ++i)
        s.push_back(dstd::String(
            static_cast<std::size_t>(i % 10 == 3 ? wide : i % 5), fill));
    return Series::strings(s);
}

Series row_numbers(std::int64_t rows, std::int64_t from) {
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < rows; ++i) v.push_back(from + i);
    return Series::flat_i64(v.data(), rows);
}

// Gives each frame as one morsel, and declares only the first column, and the
// last one when `declares_last`.
class UndeclaredParts : public Source {
   public:
    explicit UndeclaredParts(dstd::Vector<DataFrame> parts,
                             bool declares_last = false)
        : parts_(dstd::make_shared<const dstd::Vector<DataFrame>>(
              std::move(parts))),
          declares_last_(declares_last) {}
    Schema schema() const override {
        const DataFrame& f = parts_->front();
        Schema s;
        const auto declare = [&](std::size_t c) {
            s.fields.push_back(Field{dstd::String(f.names[c].view()),
                                     f.columns[c].data_type(), true});
        };
        declare(0);
        if (declares_last_) declare(f.columns.size() - 1);
        return s;
    }
    bool undeclared_columns() const override { return true; }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<test_types::FramePartsCursor>(parts_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    bool declares_last_;
};

// Gives each frame as one morsel, and declares its columns with no type.
class UntypedParts : public UndeclaredParts {
   public:
    using UndeclaredParts::UndeclaredParts;
    Schema schema() const override {
        Schema s = UndeclaredParts::schema();
        for (Field& f : s.fields) f.type = DataType{};
        return s;
    }
    bool undeclared_columns() const override { return false; }
};

// `parts` morsels of 16 keys, each with a list of 8 KiB.
class ListParts : public UndeclaredParts {
   public:
    explicit ListParts(std::int64_t parts)
        : UndeclaredParts(first(), true), parts_(parts) {}
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Rows>(parts_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    static dstd::Vector<DataFrame> first() {
        dstd::Vector<DataFrame> out;
        out.push_back(part(0));
        return out;
    }
    static DataFrame part(std::int64_t at) {
        constexpr std::int32_t ROWS = 16;
        constexpr std::int32_t ITEMS = 1024;
        dstd::Vector<std::int32_t> offsets;
        for (std::int32_t i = 0; i <= ROWS; ++i) offsets.push_back(i * ITEMS);
        return test_types::frame(
            {"k", "v"}, row_numbers(ROWS, at * ROWS),
            Series::list(offsets, row_numbers(ROWS * ITEMS, at)));
    }
    class Rows : public Cursor {
       public:
        explicit Rows(std::int64_t parts) : parts_(parts) {}
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (at_ >= parts_) co_return MorselResult(dstd::nullopt);
            Morsel m;
            m.columns = part(at_++).columns;
            m.rows = m.columns.front().length();
            co_return MorselResult(std::move(m));
        }

       private:
        std::int64_t parts_;
        std::int64_t at_ = 0;
    };

    std::int64_t parts_;
};

// Gives each frame as one morsel, its row id from `ids`, or none for -1. A
// scan that asks for the order gets the frames by their ids when each has one,
// and raises `ordered`.
class PartsWithIds : public Source {
   public:
    PartsWithIds(dstd::Vector<DataFrame> parts, dstd::Vector<std::int64_t> ids,
                 dstd::SharedPtr<std::atomic<int>> ordered = nullptr)
        : parts_(dstd::make_shared<const dstd::Vector<DataFrame>>(
              std::move(parts))),
          ids_(std::move(ids)),
          ordered_(std::move(ordered)) {}
    Schema schema() const override {
        const DataFrame& f = parts_->front();
        Schema s;
        for (std::size_t c = 0; c < f.columns.size(); ++c)
            s.fields.push_back(Field{dstd::String(f.names[c].view()),
                                     f.columns[c].data_type(), true});
        return s;
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Rows>(parts_, ids_);
        if (req.ordered && ordered_) ++*ordered_;
        if (req.ordered && *std::min_element(ids_.begin(), ids_.end()) >= 0) {
            dstd::Vector<std::size_t> at(ids_.size());
            std::iota(at.begin(), at.end(), std::size_t{0});
            std::sort(at.begin(), at.end(), [&](std::size_t a, std::size_t b) {
                return ids_[a] < ids_[b];
            });
            dstd::Vector<DataFrame> parts;
            dstd::Vector<std::int64_t> ids;
            for (const std::size_t i : at) {
                parts.push_back((*parts_)[i].slice(0, (*parts_)[i].num_rows()));
                ids.push_back(ids_[i]);
            }
            r.cursor = dstd::make_unique<Rows>(
                dstd::make_shared<const dstd::Vector<DataFrame>>(
                    std::move(parts)),
                std::move(ids));
        }
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    class Rows : public Cursor {
       public:
        Rows(dstd::SharedPtr<const dstd::Vector<DataFrame>> parts,
             dstd::Vector<std::int64_t> ids)
            : parts_(std::move(parts)), ids_(std::move(ids)) {}
        coro::CoroTask<MorselResult> next(std::int64_t rows) override {
            auto m = co_await parts_.next(rows);
            if (m && *m && ids_[at_++] >= 0) (*m)->set_row_id(ids_[at_ - 1]);
            co_return m;
        }

       private:
        test_types::FramePartsCursor parts_;
        dstd::Vector<std::int64_t> ids_;
        std::size_t at_ = 0;
    };

    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    dstd::Vector<std::int64_t> ids_;
    dstd::SharedPtr<std::atomic<int>> ordered_;
};

// The rows of `f` in parts of `size` rows that arrive from the last one to the
// first, two at a time, each with the id of its place in `f`.
LazyFrame out_of_order(const DataFrame& f, std::int64_t size,
                       dstd::SharedPtr<std::atomic<int>> ordered = nullptr) {
    dstd::Vector<std::int64_t> ids;
    for (std::int64_t at = 0; at < f.num_rows(); at += size) ids.push_back(at);
    std::reverse(ids.begin(), ids.end());
    for (std::size_t i = 0; i + 1 < ids.size(); i += 2)
        std::swap(ids[i], ids[i + 1]);
    dstd::Vector<DataFrame> parts;
    for (const std::int64_t at : ids) parts.push_back(f.slice(at, size));
    return LazyFrame::scan(dstd::make_shared<PartsWithIds>(
        std::move(parts), std::move(ids), std::move(ordered)));
}

// `rows` rows of `key`, a small group `group` and the place `at` of the row.
DataFrame placed_rows(std::int64_t rows, dstd::StringView group,
                      dstd::StringView at,
                      const dstd::Function<std::int64_t(std::int64_t)>& key) {
    dstd::Vector<std::int64_t> k, g;
    for (std::int64_t i = 0; i < rows; ++i) {
        k.push_back(key(i));
        g.push_back(i * 3 % 5);
    }
    return test_types::frame({"k", dstd::String(group), dstd::String(at)},
                             Series::flat_i64(k.data(), rows),
                             Series::flat_i64(g.data(), rows),
                             row_numbers(rows, 0));
}

// The two sides of a join. Each has rows with no match, and key 3 of the right
// side outgrows SPILLING_BUDGET alone. `by_place` gives a side as one frame,
// else its parts arrive out of order.
struct JoinSides {
    static constexpr std::int64_t LEFTS = 72;
    static constexpr std::int64_t RIGHTS = 56;
    DataFrame left =
        placed_rows(LEFTS, "g", "l", [](std::int64_t i) { return i * 7 % 23; });
    DataFrame right = placed_rows(RIGHTS, "h", "r", [](std::int64_t i) {
        return i % 2 ? 3 : i * 5 % 19 * 2;
    });
    dstd::SharedPtr<std::atomic<int>> left_ordered =
        dstd::make_shared<std::atomic<int>>(0);
    dstd::SharedPtr<std::atomic<int>> right_ordered =
        dstd::make_shared<std::atomic<int>>(0);

    LazyFrame l(bool by_place) const {
        return by_place ? left.slice(0, LEFTS).lazy()
                        : out_of_order(left, 12, left_ordered);
    }
    LazyFrame r(bool by_place) const {
        return by_place ? right.slice(0, RIGHTS).lazy()
                        : out_of_order(right, 8, right_ordered);
    }
};

// `rows` keys from `from` on, and a text of `width` bytes a row.
DataFrame wide_rows(std::int64_t rows, std::int64_t from, std::int64_t step,
                    std::size_t width, dstd::StringView name) {
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> t;
    for (std::int64_t i = 0; i < rows; ++i) {
        k.push_back(from + i * step);
        t.push_back(dstd::String(width, static_cast<char>('a' + i % 26)));
    }
    return test_types::frame({"k", dstd::String(name)},
                             Series::flat_i64(k.data(), rows),
                             Series::strings(t));
}

HashJoin make_join(const DataFrame& right, JoinHow how) {
    return dftu_utils_test::ok(HashJoin::make(right.slice(0, right.num_rows()),
                                              {"k"}, {"k"}, how, "_r"));
}

DataFrame collected(const LazyFrame& plan, std::int64_t rows = 1000) {
    return dftu_utils_test::ok(
        default_runtime().submit(plan.collect(rows)).get());
}

constexpr std::uint64_t SPILLING_BUDGET = 512;

// Checks that `plan` gives the same rows in the same order over parts that
// arrive out of order as over the frames, with and without a budget, on one
// thread and on eight.
void check_by_place(
    const JoinSides& sides,
    const dstd::Function<LazyFrame(LazyFrame, LazyFrame)>& plan) {
    constexpr std::uint64_t NO_BUDGET =
        dftracer::utils::memory::NO_SPILL_BUDGET;
    const DataFrame whole =
        collected(plan(sides.l(true).memory_budget(NO_BUDGET), sides.r(true)));
    const auto want = texts_of({&whole, 1});
    REQUIRE_FALSE(want.empty());
    for (const std::size_t threads : {1, 8}) {
        dftracer::utils::Runtime rt(threads);
        for (const std::uint64_t budget :
             {NO_BUDGET, std::uint64_t{0}, SPILLING_BUDGET, std::uint64_t{1}}) {
            CAPTURE(threads);
            CAPTURE(budget);
            const LazyFrame lf =
                plan(sides.l(false).memory_budget(budget), sides.r(false));
            const DataFrame got =
                dftu_utils_test::ok(rt.submit(lf.collect(1000)).get());
            CHECK(texts_of({&got, 1}) == want);
        }
    }
}

// A node whose answer depends on the order of its input: it drops each frame
// that starts before a row it has seen, by the last column.
class RisingNode final : public NodeImpl {
   public:
    dstd::Result<Schema> output_schema(const Schema& in,
                                       const OpArgs&) const override {
        return in;
    }

    dstd::Result<dstd::UniquePtr<Cursor>> open(
        dstd::UniquePtr<Cursor> input, dstd::Span<const dstd::String>,
        const OpArgs&, std::uint64_t,
        dstd::SharedPtr<RunCounters>) const override {
        return dstd::UniquePtr<Cursor>(
            dstd::make_unique<Rising>(std::move(input)));
    }

   private:
    class Rising final : public Cursor {
       public:
        explicit Rising(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}

        coro::CoroTask<MorselResult> next(std::int64_t rows) override {
            for (;;) {
                auto reading = in_->next(rows);
                MorselResult m = co_await std::move(reading);
                if (!m || !*m) co_return m;
                if ((*m)->rows == 0) continue;
                const Series at = (*m)->columns.back().materialize();
                const std::int64_t first = at.data<std::int64_t>()[0];
                if (first < seen_) continue;
                seen_ = first;
                Morsel out;
                out.rows = (*m)->rows;
                out.columns = std::move((*m)->columns);
                co_return MorselResult(std::move(out));
            }
        }

       private:
        dstd::UniquePtr<Cursor> in_;
        std::int64_t seen_ = -1;
    };
};

dstd::Vector<dstd::String> join_keys(JoinHow how) {
    return how == JoinHow::Cross ? dstd::Vector<dstd::String>{}
                                 : dstd::Vector<dstd::String>{"k"};
}

// Integer keys that every split of a GraceJoin into at most `parts` parts
// leaves together, so that their partition is joined block by block.
dstd::Vector<std::int64_t> keys_no_split_cuts(std::size_t count,
                                              std::size_t parts) {
    constexpr std::int64_t BATCH = 4096;
    constexpr std::size_t FIRST_PARTS = 32;
    dstd::Vector<std::int64_t> out;
    dstd::String key;
    for (std::int64_t from = 0; out.size() < count; from += BATCH) {
        const Series batch = row_numbers(BATCH, from);
        for (std::int64_t i = 0; i < BATCH && out.size() < count; ++i) {
            key.clear();
            query::append_cell_key(key, batch, i);
            const std::uint64_t hash = dstd::hash::xxh3_64(key);
            if (dstd::hash::partition_of(hash, FIRST_PARTS, 0) == 0 &&
                dstd::hash::partition_of(hash, parts, 1) == 0)
                out.push_back(from + i);
        }
    }
    return out;
}

// A nest of left(k) and `right` on k under `budget`, ready to give its rows.
dstd::UniquePtr<GraceJoin> spilled_nest(const DataFrame& left,
                                        const DataFrame& right,
                                        std::uint64_t budget,
                                        std::int64_t morsel) {
    auto join = dftu_utils_test::ok(GraceJoin::make(
        dstd::to_strings(left.names), dstd::to_strings(right.names), {"k"},
        {"k"}, JoinHow::Nest, "m", budget));
    for (std::int64_t at = 0; at < right.num_rows(); at += morsel)
        dftu_utils_test::ok(join->add_right(
            right.slice(at, std::min(morsel, right.num_rows() - at))));
    for (std::int64_t at = 0; at < left.num_rows(); at += morsel)
        dftu_utils_test::ok(join->add_left(
            left.slice(at, std::min(morsel, left.num_rows() - at))));
    dstd::Vector<Series> templates;
    for (const Series& c : left.columns) templates.push_back(c.share());
    join->start(std::move(templates));
    return join;
}

// `bytes` of rows of 16 fixed-width columns. The first `large` of `keys` share
// the rows, and each of the others has one row.
DataFrame fixed_rows(dstd::Span<const std::int64_t> keys, std::size_t large,
                     std::size_t bytes) {
    constexpr std::size_t COLUMNS = 16;
    const std::size_t rows = bytes / (COLUMNS * sizeof(std::int64_t));
    dstd::Vector<std::int64_t> k;
    for (std::size_t i = 0; i < rows; ++i) k.push_back(keys[i % large]);
    for (std::size_t i = large; i < keys.size(); ++i) k[i * 500] = keys[i];
    DataFrame f = test_types::frame(
        {"k"}, Series::flat_i64(k.data(), static_cast<std::int64_t>(rows)));
    for (std::size_t c = 1; c < COLUMNS; ++c) {
        f.names.emplace_back(dstd::StringView(dstd::fmt<"v{}">(c)));
        f.columns.push_back(row_numbers(static_cast<std::int64_t>(rows),
                                        static_cast<std::int64_t>(c)));
    }
    return f;
}

struct NestCount {
    std::int64_t rows = 0;
    std::int64_t listed = 0;
};

// Counts the rows and the list values of `join`, and drops each output.
dstd::Result<NestCount> drained(GraceJoin& join) {
    const auto run =
        [](GraceJoin& j) -> coro::CoroTask<dstd::Result<NestCount>> {
        NestCount seen;
        for (;;) {
            auto task = j.next(1 << 16);
            auto out = co_await std::move(task);
            if (!out) co_return out.error();
            if (!*out) co_return seen;
            const DataFrame& f = **out;
            seen.rows += f.num_rows();
            const Series& lists = f.columns.back();
            seen.listed += lists.offsets()[f.num_rows()] - lists.offsets()[0];
        }
    };
    return default_runtime().submit(run(join)).get();
}

#if DFTRACER_UTILS_TEST_PROBES
// The hard cap that leaves a reservation `room` beside the bytes held now.
std::size_t asked_cap(std::size_t room) {
    memory::detail::trim(memory::detail::Mode::All);
    return cap_for(memory::detail::backed_total() + room);
}
#endif

constexpr std::size_t MIB = std::size_t{1} << 20;

// Checks that `rows_at(budget)` gives `want` with no budget and, read from
// disk, with `budget`, once more under a hard cap when `is_capped`.
template <class RowsAt>
void check_spilled(dstd::Span<const dstd::String> want, std::uint64_t budget,
                   bool is_capped, RowsAt rows_at) {
    const auto same = [&](std::uint64_t bytes) {
        const dstd::Vector<dstd::String> got = rows_at(bytes);
        CHECK(std::equal(got.begin(), got.end(), want.begin(), want.end()));
    };
    same(memory::NO_SPILL_BUDGET);
    const auto spills = [&] {
        const std::uint64_t block_count = grace_join_blocks();
        same(budget);
        CHECK(grace_join_blocks() > block_count);
    };
    spills();
#if DFTRACER_UTILS_TEST_PROBES
    if (!is_capped) return;
    const CapGuard cap(asked_cap(512 * MIB));
    spills();
#else
    (void)is_capped;
#endif
}

const JoinHow HOWS[] = {JoinHow::Inner, JoinHow::Left, JoinHow::Right,
                        JoinHow::Outer, JoinHow::Semi, JoinHow::Anti};

#if DFTRACER_UTILS_TEST_PROBES
// A group-by sorts the values of its parts on disk and splits none.
struct SortedParts {
    SortedParts() {
        ops::group_by_probe().max_depth = 0;
        ops::group_by_probe().sort_bytes = 64 << 10;
    }
    ~SortedParts() {
        ops::group_by_probe().max_depth = -1;
        ops::group_by_probe().sort_bytes = 0;
    }
    SortedParts(const SortedParts&) = delete;
    SortedParts& operator=(const SortedParts&) = delete;
};
#endif

}  // namespace

// The rows of a plan whose join must write parts to disk.
static DataFrame collected_from_disk(const LazyFrame& plan) {
#if DFTRACER_UTILS_TEST_PROBES
    const auto before = g_grace_disk_part_count.load();
#endif
    DataFrame got = collected(plan);
#if DFTRACER_UTILS_TEST_PROBES
    CHECK(g_grace_disk_part_count.load() > before);
#endif
    return got;
}

TEST_SUITE("join spill") {
    TEST_CASE("a spill stores a repeated text view once per part") {
        dstd::Vector<DataFrame> parts;
        for (const char fill : {'a', 'b'}) {
            const dstd::Vector<dstd::String> text(16, dstd::String(952, fill));
            parts.push_back(test_types::frame({"v"}, Series::strings(text)));
        }
        const auto views = dftu_utils_test::ok(merge_morsels(parts));
        REQUIRE(views.columns[0].encoding() == Encoding::View);
        const auto before = test_types::spill_slot_bytes();
        exec::PartHolder held(1);
        for (int i : {0, 0, 16})
            dftu_utils_test::ok(held.add(views.slice(i, 16)));
        const auto bytes = test_types::spill_slot_bytes() - before;
        CHECK(bytes >= 952);
        // Three parts at most, each with its text and 16 bytes a row.
        CHECK(bytes < 3 * 2 * 952);
        const auto got = dftu_utils_test::ok(exec::join_parts_now(held.take()));
        REQUIRE(got.num_rows() == 48);
        const auto twice = dftu_utils_test::ok(
            concat(dstd::Vector<const DataFrame*>{&got, &got}));
        REQUIRE(twice.num_rows() == 96);
        const Series piece = got.columns[0].slice(20, 20);
        for (int i = 0; i < 48; ++i) {
            const auto want = views.columns[0].string_at(i < 16 ? i : i - 16);
            CHECK(got.columns[0].string_at(i) == want);
            CHECK(twice.columns[0].string_at(i) == want);
            CHECK(twice.columns[0].string_at(i + 48) == want);
            if (i >= 20 && i < 40) CHECK(piece.string_at(i - 20) == want);
        }
    }

    TEST_CASE("a join that spills gives its right keys one number type") {
        constexpr std::int64_t ROWS = 1024;
        dstd::Vector<DataFrame> parts;
        for (std::int64_t from : {std::int64_t{0}, ROWS / 2})
            parts.push_back(
                test_types::frame({"k"}, row_numbers(ROWS / 2, from)));
        // One row, so most partitions hold Int64 keys only.
        parts.push_back(test_types::frame(
            {"k"}, row_numbers(1, ROWS).cast(TypeId::Float64)));
        const LazyFrame right =
            LazyFrame::scan(dstd::make_shared<UntypedParts>(std::move(parts)));
        const DataFrame left = test_types::frame(
            {"k"}, row_numbers(ROWS, ROWS / 2).cast(TypeId::Float64));
        for (const JoinHow how : HOWS) {
            CAPTURE(static_cast<int>(how));
            const LazyFrame plan = left.lazy().join(right, {"k"}, how);
            const auto want =
                collected(plan.memory_budget(memory::NO_SPILL_BUDGET));
            const auto got = collected_from_disk(plan.memory_budget(32 << 10));
            CHECK(sorted_texts_of(got) == sorted_texts_of(want));
        }
    }

    TEST_CASE("a join counts a dictionary that its right parts share once") {
        constexpr std::int64_t ROWS = 4096;
        dstd::Vector<dstd::String> values;
        for (std::int64_t i = 0; i < ROWS; ++i)
            values.push_back(
                dstd::fmt<"{}{}">(dstd::String(1024, 'x'), i % 256));
        const DataFrame right =
            test_types::frame({"k", "v"}, row_numbers(ROWS, 0),
                              Series::strings(values).dictionary_encode());
        REQUIRE(right.columns[1].encoding() == Encoding::Dictionary);
        const DataFrame left = test_types::frame({"k"}, row_numbers(64, 0));
        const auto before = test_types::spill_slot_bytes();
        auto parts = test_types::morsels(
            left.lazy().memory_budget(MIB).join(right.lazy(), {"k"},
                                                JoinHow::Inner),
            128, [&] { CHECK(test_types::spill_slot_bytes() == before); });
        const auto got =
            dftu_utils_test::ok(exec::join_parts_now(std::move(parts)));
        CHECK(rows_of(got) == rows_of(right.slice(0, 64)));
    }

    TEST_CASE("a join counts the picked rows of a selection, not its column") {
        constexpr std::int64_t ROWS = 8192;
        dstd::Vector<std::int64_t> down(ROWS);
        std::iota(down.rbegin(), down.rend(), std::int64_t{0});
        const DataFrame right = test_types::frame(
            {"k"}, selection_over(row_numbers(ROWS, 0), down));
        const DataFrame left = test_types::frame({"k"}, row_numbers(64, 0));
        const auto before = test_types::spill_slot_bytes();
        std::int64_t rows = 0;
        for (const auto& part : test_types::morsels(
                 left.lazy().memory_budget(2 * MIB).join(right.lazy(), {"k"},
                                                         JoinHow::Inner),
                 128, [&] { CHECK(test_types::spill_slot_bytes() == before); }))
            rows += part.num_rows();
        CHECK(rows == 64);
    }

    TEST_CASE("a spilled semi or anti join matches a null key when asked") {
        constexpr std::int64_t N = 4096;
        Series with_nulls = row_numbers(N, 0);
        const dstd::Vector<std::uint8_t> valid(N / 8, 0x7F);
        test_types::set_validity(with_nulls.handle(), valid.data(), N);
        const auto many = dstd::Vector<std::int64_t>(4 * N, N - 1);
        const DataFrame right = test_types::frame({"k"}, with_nulls.take(many));
        const DataFrame left = test_types::frame({"k"}, with_nulls.share());
        for (const JoinHow how : {JoinHow::Semi, JoinHow::Anti})
            for (const bool nulls_equal : {false, true}) {
                CAPTURE(static_cast<int>(how));
                CAPTURE(nulls_equal);
                const auto plan = left.lazy().join(right.lazy(), {"k"}, how,
                                                   "_right", nulls_equal);
                const auto want =
                    collected(plan.memory_budget(memory::NO_SPILL_BUDGET));
                const auto got = collected_from_disk(plan.memory_budget(16384));
                CHECK(sorted_texts_of(got) == sorted_texts_of(want));
                const std::int64_t found = nulls_equal ? N / 8 : 0;
                CHECK(got.num_rows() ==
                      (how == JoinHow::Semi ? found : N - found));
            }
    }

    TEST_CASE("a spilled anti join splits keys that have a null part") {
        constexpr std::int64_t N = 32768;
        const dstd::Vector<std::uint8_t> none(N / 8, 0);
        Series tenant = row_numbers(N, 0);
        test_types::set_validity(tenant.handle(), none.data(), N);
        const DataFrame right = test_types::frame(
            {"tenant", "id"}, std::move(tenant), row_numbers(N, 0));
        const DataFrame left = right.slice(0, 1);
        const auto plan = left.lazy().memory_budget(64 << 10).join(
            right.lazy(), {"tenant", "id"}, JoinHow::Anti, "_right", true);
        const std::uint64_t blocks = grace_join_blocks();
        CHECK(collected_from_disk(plan).num_rows() == 0);
        // A part that no split cuts goes block by block.
        CHECK(grace_join_blocks() == blocks);
    }

    TEST_CASE("a spilled join matches plain text to JSON of the same text") {
        constexpr std::int64_t N = 8192;
        test_types::Cells ids;
        for (std::int64_t i = 0; i < N; ++i)
            ids.push_back(dstd::to_string(1000 + i));
        const Series id = test_types::make_string(ids);
        const auto side = [&](Series key) {
            const dstd::Vector<std::uint8_t> none(N / 8, 0);
            Series tenant = row_numbers(N, 0);
            test_types::set_validity(tenant.handle(), none.data(), N);
            return test_types::frame({"tenant", "id"}, std::move(tenant),
                                     std::move(key));
        };
        const DataFrame plain = side(id.share());
        const DataFrame json = side(id.as_json());
        for (const bool with_null : {false, true})
            for (const bool json_right : {false, true})
                for (const JoinHow how :
                     {JoinHow::Inner, JoinHow::Semi, JoinHow::Anti}) {
                    CAPTURE(with_null);
                    CAPTURE(json_right);
                    CAPTURE(static_cast<int>(how));
                    const DataFrame& left = json_right ? plain : json;
                    const DataFrame& right = json_right ? json : plain;
                    dstd::Vector<dstd::String> keys;
                    if (with_null) keys.emplace_back("tenant");
                    keys.emplace_back("id");
                    const auto plan = left.lazy().memory_budget(64 << 10).join(
                        right.lazy(), std::move(keys), how, "_right",
                        with_null);
                    CHECK(collected_from_disk(plan).num_rows() ==
                          (how == JoinHow::Anti ? 0 : N));
                }
    }

    TEST_CASE("a spilled lookup or nest compares keys as in memory") {
        constexpr std::int64_t N = 8192;
        const auto check = [](const DataFrame& left, const LazyFrame& right) {
            for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
                CAPTURE(static_cast<int>(how));
                const auto plan = left.lazy().join(right, {"k"}, how, "m");
                const auto run = [&](std::uint64_t budget) {
                    return default_runtime()
                        .submit(plan.memory_budget(budget).collect(1024))
                        .get();
                };
                const auto want = run(memory::NO_SPILL_BUDGET);
                const auto got = run(32 << 10);
                REQUIRE(got.has_value() == want.has_value());
                if (!want) {
                    CHECK(got.error().message() == want.error().message());
                    continue;
                }
                CHECK(sorted_texts_of(*got) == sorted_texts_of(*want));
            }
        };
        const auto keyed = [](test_types::Cells keys, auto value_of) {
            dstd::Vector<std::int64_t> values(keys.size());
            for (std::size_t i = 0; i < values.size(); ++i)
                values[i] = value_of(static_cast<std::int64_t>(i));
            return test_types::frame(
                {"k", "v"}, test_types::make_string(keys).as_json(),
                Series::flat_i64(values.data(),
                                 static_cast<std::int64_t>(values.size())));
        };
        SUBCASE("ids as text, JSON and numbers") {
            test_types::Cells ids;
            for (std::int64_t i = 0; i < N; ++i)
                ids.push_back(dstd::to_string(1000 + i));
            const DataFrame json = keyed(ids, [](std::int64_t i) { return i; });
            const Series plain = test_types::make_string(ids);
            check(test_types::frame({"k"}, plain.share()), json.lazy());
            check(test_types::frame({"k"}, row_numbers(N, 1000)), json.lazy());
            check(
                test_types::frame({"k"}, json.columns[0].share()),
                test_types::frame({"k", "v"}, plain.share(), row_numbers(N, 0))
                    .lazy());
        }
        SUBCASE("one number in two texts") {
            test_types::Cells keys;
            for (std::int64_t i = 0; i < N; ++i)
                keys.push_back(i % 2 ? "1.0" : "1");
            const DataFrame right =
                keyed(keys, [](std::int64_t i) { return i % 2; });
            check(test_types::frame(
                      {"k"}, test_types::make_string({"1", "1.0"}).as_json()),
                  right.lazy());
            // By value the two texts are one key, and their values differ.
            check(test_types::frame({"k"}, row_numbers(2, 1)), right.lazy());
        }
        SUBCASE("a plain key before the same key as JSON") {
            dstd::Vector<DataFrame> parts;
            const auto fives = [](std::int64_t) { return std::int64_t{5}; };
            parts.push_back(test_types::frame(
                {"k", "v"}, test_types::make_string(test_types::Cells(N, "a")),
                keyed(test_types::Cells(N, "1"), fives).columns[1].share()));
            parts.push_back(keyed(test_types::Cells(N, "\"a\""), fives));
            parts.push_back(
                keyed(test_types::Cells(N, "\"a\""),
                      [](std::int64_t) { return std::int64_t{6}; }));
            check(test_types::frame(
                      {"k"}, test_types::make_string({"\"a\""}).as_json()),
                  LazyFrame::scan(
                      dstd::make_shared<UntypedParts>(std::move(parts))));
        }
    }

    TEST_CASE("a nest of undeclared columns holds its lists within a budget") {
        constexpr std::int64_t PARTS = 128;
        const LazyFrame right =
            LazyFrame::scan(dstd::make_shared<ListParts>(PARTS));
        const DataFrame left = test_types::frame({"k"}, row_numbers(4, 0));
        const auto plan = left.lazy().memory_budget(MIB).join(
            right, {"k"}, JoinHow::Nest, "m");
        DataFrame got;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { got = collected(plan); });
        CAPTURE(peak);
        CHECK(peak < 8 * MIB);
        const auto want =
            collected(plan.memory_budget(memory::NO_SPILL_BUDGET));
        CHECK(sorted_texts_of(got) == sorted_texts_of(want));
    }

    TEST_CASE("a skewed anti join keeps no state for each left row") {
        constexpr std::int64_t MORSELS = 512;
        constexpr std::int64_t ROWS = 8192;
        LazyFrame left =
            LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
                MORSELS, ROWS, std::initializer_list<dstd::StringView>{"k"},
                [](std::int64_t, std::int64_t) { return std::int64_t{3}; },
                test_types::HookedSource::Hook{}));
        const dstd::Vector<std::int64_t> threes(16384, 3);
        DataFrame right =
            test_types::frame({"k"}, Series::flat_i64(threes.data(), 16384));
        bool nulls_equal = false;
        SUBCASE("nulls differ") {}
        SUBCASE("nulls match") { nulls_equal = true; }
        SUBCASE("JSON keys") {
            const auto json = [](std::int64_t rows) {
                return test_types::frame(
                    {"k"}, test_types::make_string(test_types::Cells(rows, "3"))
                               .as_json());
            };
            const DataFrame part = json(ROWS);
            dstd::Vector<DataFrame> parts;
            for (std::int64_t i = 0; i < MORSELS; ++i)
                parts.push_back(part.slice(0, ROWS));
            left = LazyFrame::scan(
                dstd::make_shared<UntypedParts>(std::move(parts)));
            right = json(16384);
        }
        const auto plan = left.memory_budget(64 << 10).join(
            right.lazy(), {"k"}, JoinHow::Anti, "_right", nulls_equal);
        const std::uint64_t blocks = grace_join_blocks();
        DataFrame got;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { got = collected(plan); });
        CAPTURE(peak);
        CHECK(got.num_rows() == 0);
        CHECK(grace_join_blocks() > blocks);
        CHECK(peak < MORSELS * ROWS / 2);
    }

    TEST_CASE("a spilled join keeps no state for left rows with a null key") {
        constexpr std::int64_t MORSELS = 512;
        constexpr std::int64_t ROWS = 8192;
        constexpr std::int64_t MATCHED = 1024;
        const auto keys = [](std::int64_t rows) {
            Series out = row_numbers(rows, 0);
            dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(rows / 8),
                                             0);
            std::fill_n(valid.begin(), MATCHED / 8, 0xFF);
            test_types::set_validity(out.handle(), valid.data(), rows);
            return out;
        };
        const DataFrame right =
            test_types::frame({"k", "v"}, keys(5 * MATCHED),
                              row_numbers(5 * MATCHED, 0).cast(TypeId::Int32));
        const DataFrame part = test_types::frame({"k"}, keys(ROWS));
        dstd::Vector<DataFrame> parts;
        for (std::int64_t i = 0; i < MORSELS; ++i)
            parts.push_back(part.slice(0, ROWS));
        JoinHow how = JoinHow::Left;
        std::int64_t unmatched_right = 0;
        SUBCASE("left") {}
        SUBCASE("outer") {
            how = JoinHow::Outer;
            unmatched_right = 4 * MATCHED;
        }
        const auto plan =
            LazyFrame::scan(dstd::make_shared<UntypedParts>(std::move(parts)))
                .memory_budget(64 << 10)
                .join(right.lazy(), {"k"}, how)
                .group_by(dstd::Vector<dstd::String>{},
                          {GroupAgg{Agg::Count, "", "rows"},
                           GroupAgg{Agg::CountValid, "v", "with_v"}});
        DataFrame got;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { got = collected(plan); });
        CAPTURE(peak);
        CHECK(test_types::ints(got.column("rows").materialize()) ==
              dstd::Vector<std::int64_t>{MORSELS * ROWS + unmatched_right});
        CHECK(test_types::ints(got.column("with_v").materialize()) ==
              dstd::Vector<std::int64_t>{MORSELS * MATCHED + unmatched_right});
        CHECK(peak < 3 * MIB);
    }

    TEST_CASE("a spilled join refuses a list key when no left row is there") {
        constexpr std::int64_t N = 4096;
        dstd::Vector<std::int32_t> offsets(N + 1);
        std::iota(offsets.begin(), offsets.end(), 0);
        const DataFrame right =
            test_types::frame({"k"}, Series::list(offsets, row_numbers(N, 0)));
        const DataFrame left = right.slice(0, 0);
        const auto plan = left.lazy().join(right.lazy(), {"k"}, JoinHow::Left);
        for (const std::uint64_t budget :
             {memory::NO_SPILL_BUDGET, std::uint64_t{16 << 10}}) {
            CAPTURE(budget);
            const auto got = plan.memory_budget(budget).collect().get();
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().is(dstd::Condition::InvalidArgument));
        }
    }

    TEST_CASE("a spilled join refuses a list key in a later right batch") {
        constexpr std::int64_t N = 4096;
        dstd::Vector<DataFrame> parts;
        parts.push_back(test_types::frame({"k"}, row_numbers(N, 0)));
        const std::int32_t offsets[] = {0, 1};
        parts.push_back(
            test_types::frame({"k"}, Series::list(offsets, row_numbers(1, 7))));
        const DataFrame left = test_types::frame({"k"}, row_numbers(1, 7));
        const auto got =
            left.lazy()
                .join(LazyFrame::scan(
                          dstd::make_shared<UntypedParts>(std::move(parts))),
                      {"k"}, JoinHow::Left)
                .memory_budget(16 << 10)
                .collect()
                .get();
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().is(dstd::Condition::InvalidArgument));
    }

    TEST_CASE(
        "a join accepts changing undeclared right fields under a budget") {
        dstd::Vector<DataFrame> parts;
        for (int p = 0; p < 2; ++p)
            parts.push_back(test_types::frame({"k", p ? "y" : "x"},
                                              row_numbers(128, 0),
                                              row_numbers(128, 1000 * p)));
        parts.push_back(
            test_types::frame({"k", "x"}, row_numbers(128, 0),
                              row_numbers(128, 2000).cast(TypeId::Float64)));
        const LazyFrame right = LazyFrame::scan(
            dstd::make_shared<UndeclaredParts>(std::move(parts)));
        const DataFrame left = test_types::frame({"k"}, row_numbers(3, -1));
        for (const JoinHow how :
             {JoinHow::Semi, JoinHow::Anti, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            const LazyFrame plan = left.lazy().join(right, {"k"}, how);
            const auto want =
                collected(plan.memory_budget(memory::NO_SPILL_BUDGET));
            for (const std::uint64_t budget : {8192, 512}) {
                CAPTURE(budget);
                const auto result = collected(plan.memory_budget(budget));
                CHECK(sorted_texts_of(result) == sorted_texts_of(want));
            }
        }
    }

    TEST_CASE("a spilled join lines up right batches of other column types") {
        constexpr std::int64_t N = 512;
        dstd::Vector<DataFrame> parts;
        const auto same_as_in_memory = [&](const LazyFrame& plan,
                                           std::uint64_t budget = 8192) {
            const auto want =
                collected(plan.memory_budget(memory::NO_SPILL_BUDGET));
            const auto got = collected_from_disk(plan.memory_budget(budget));
            CHECK(sorted_texts_of(got) == sorted_texts_of(want));
        };
        const auto nested = [&] {
            const DataFrame left = test_types::frame({"k"}, row_numbers(4, -1));
            same_as_in_memory(left.lazy().join(
                LazyFrame::scan(
                    dstd::make_shared<UndeclaredParts>(std::move(parts))),
                {"k"}, JoinHow::Nest));
        };
        SUBCASE("a list that only a later batch has") {
            dstd::Vector<std::int32_t> offsets(N + 1);
            std::iota(offsets.begin(), offsets.end(), 0);
            parts.push_back(test_types::frame({"k"}, row_numbers(N, 0)));
            parts.push_back(
                test_types::frame({"k", "items"}, row_numbers(N, 0),
                                  Series::list(offsets, row_numbers(N, 0))));
            nested();
        }
        SUBCASE("a key and text with no value before a time") {
            Series no_key = row_numbers(N, 0);
            const dstd::Vector<std::uint8_t> all_null(N / 8, 0);
            test_types::set_validity(no_key.handle(), all_null.data(), N);
            parts.push_back(test_types::frame(
                {"k", "v"}, std::move(no_key),
                test_types::make_string(test_types::Cells(N, dstd::nullopt))));
            // Two batches of one key, so that the partition goes to disk.
            const dstd::Vector<std::int64_t> ones(N, 1);
            for (int i = 0; i < 2; ++i)
                parts.push_back(test_types::frame(
                    {"k", "v"}, Series::flat_i64(ones.data(), N),
                    test_types::make_timestamp(
                        dstd::Vector<std::int64_t>(N, 7))));
            nested();
        }
        SUBCASE("a plain key before a JSON key") {
            parts.push_back(test_types::frame(
                {"k"}, test_types::make_string(test_types::Cells(N, "a"))));
            parts.push_back(test_types::frame(
                {"k"}, test_types::make_string(test_types::Cells(N, "\"a\""))
                           .as_json()));
            const DataFrame left = test_types::frame(
                {"k"}, test_types::make_string({"\"a\"", "\"b\""}).as_json());
            const LazyFrame plan = left.lazy().join(
                LazyFrame::scan(
                    dstd::make_shared<UntypedParts>(std::move(parts))),
                {"k"}, JoinHow::Anti);
            same_as_in_memory(plan);
            // The first batch spills alone.
            same_as_in_memory(plan, 2048);
        }
        SUBCASE("null keys of two number types") {
            const auto nulls = [](Series c) {
                const dstd::Vector<std::uint8_t> none(N / 8, 0);
                test_types::set_validity(c.handle(), none.data(), c.length());
                return test_types::frame({"k"}, std::move(c));
            };
            parts.push_back(nulls(row_numbers(N, 0)));
            parts.push_back(nulls(row_numbers(N, 0).cast(TypeId::Float64)));
            DataFrame left = nulls(row_numbers(8, 0).cast(TypeId::Float64));
            std::uint64_t budget = 8192;
            // The last batch gives the type.
            SUBCASE("two batches") {}
            SUBCASE("three batches") {
                budget = 16384;
                parts.push_back(nulls(row_numbers(N, 0)));
                left = nulls(row_numbers(8, 0));
            }
            same_as_in_memory(
                left.lazy().join(
                    LazyFrame::scan(
                        dstd::make_shared<UntypedParts>(std::move(parts))),
                    {"k"}, JoinHow::Anti, "_right", true),
                budget);
        }
    }

    TEST_CASE(
        "a join counts each retained text buffer up to its largest extent") {
        const DataFrame left = test_types::frame({"k"}, row_numbers(1, 1));
        const auto check = [&](const LazyFrame& right, std::uint64_t budget,
                               std::int64_t rows, bool should_spill) {
            const auto before = test_types::spill_slot_bytes();
            std::size_t most = before;
            auto out = test_types::morsels(
                left.lazy().memory_budget(budget).join(right, {"k"},
                                                       JoinHow::Left),
                rows,
                [&] { most = std::max(most, test_types::spill_slot_bytes()); });
            CHECK((most > before) == should_spill);
            REQUIRE(out.size() == 1);
            CHECK(out.front().column("v").string_at(0).size() == 1024);
        };
        const DataFrame text = wide_rows(8192, 0, 1, 1024, "v");
        check(text.lazy(), 4 * MIB, 128, true);
        dstd::Vector<DataFrame> parts;
        for (int i : {0, 4096})
            parts.push_back(wide_rows(4096, i, 1, 1024, "v"));
        const DataFrame views = dftu_utils_test::ok(merge_morsels(parts));
        REQUIRE(views.columns[1].encoding() == Encoding::View);
        check(views.lazy(), 4 * MIB, 128, true);
        check(views.lazy(), 12 * MIB, 128, false);
        for (const DataFrame* frame : {&text, &views}) {
            const auto before = test_types::spill_slot_bytes();
            exec::PartHolder held(4 * MIB);
            for (int i = 0; i < 8192; i += 1024)
                dftu_utils_test::ok(held.add(frame->slice(i, 1024)));
            CHECK(test_types::spill_slot_bytes() > before);
        }
        check(LazyFrame::scan(
                  dstd::make_shared<UndeclaredParts>(std::move(parts), true)),
              12 * MIB, 4096, false);
    }

    TEST_CASE("a join keeps filtered text views when the strings fit once") {
        const DataFrame base = wide_rows(30'000, 0, 1, 200, "v");
        dstd::Vector<DataFrame> parts;
        for (int i = 0; i < 2; ++i)
            parts.push_back(
                test_types::frame({"rk"}, base.column("v").share()));
        const DataFrame views = dftu_utils_test::ok(merge_morsels(parts));
        DataFrame right;
        right.names = views.names;
        right.columns = select_rows(views.columns, row_numbers(60'000, 0));
        REQUIRE(views.columns[0].encoding() == Encoding::View);
        REQUIRE(right.columns[0].encoding() == Encoding::Selection);
        const DataFrame left =
            test_types::frame({"lk"}, text_column(1, 1, 'z'));
        const auto before = test_types::spill_slot_bytes();
        auto got = test_types::morsels(
            make_join_plan(left, right, JoinHow::Left, 16 * MIB, ""), 4096,
            [&] { CHECK(test_types::spill_slot_bytes() == before); });
        REQUIRE(got.size() == 1);
        CHECK(got.front().column("rk").is_null(0));
    }

    TEST_CASE(
        "a join counts the build index of one repeated key and the optional "
        "filter") {
        constexpr std::int64_t ROWS = 1 << 20;
        const DataFrame left = test_types::frame({"lk"}, row_numbers(2, 0));
        const dstd::Vector<std::int64_t> zeros(ROWS, 0);
        for (const bool is_skewed : {true, false}) {
            CAPTURE(is_skewed);
            const DataFrame right = test_types::frame(
                {"rk"}, is_skewed ? Series::flat_i64(zeros.data(), ROWS)
                                  : row_numbers(ROWS, 0));
            // The build takes 34 MiB, and a quarter of the budget stays free
            // for the output.
            const std::size_t budget = (is_skewed ? 16 : 48) * MIB;
            const auto plan =
                make_join_plan(left, right, JoinHow::Semi, budget, "");
            dstd::Vector<DataFrame> out;
            const auto before = test_types::spill_slot_bytes();
            std::size_t most = before;
            const auto peak = dftu_utils_test::peak_of([&] {
                out = test_types::morsels(plan, 1 << 14, [&] {
                    most = std::max(most, test_types::spill_slot_bytes());
                });
            });
            CAPTURE(peak);
            CHECK((most > before) == is_skewed);
            CHECK(peak < (is_skewed ? 16 : 36) * MIB);
            const auto got =
                dftu_utils_test::ok(exec::join_parts_now(std::move(out)));
            CHECK(rows_of(got) == rows_of(left.slice(0, is_skewed ? 1 : 2)));
        }
    }

    TEST_CASE("a join counts the build index against its memory budget") {
        constexpr std::size_t BUDGET = 16 * MIB;
        constexpr std::int64_t ROWS = 1 << 20;
        const DataFrame left = test_types::frame({"lk"}, row_numbers(64, 0));
        const DataFrame right =
            test_types::frame({"rk"}, row_numbers(ROWS, -1));
        REQUIRE(spill::columns_bytes(right.columns) < BUDGET);
        const LazyFrame plan =
            make_join_plan(left, right, JoinHow::Inner, BUDGET, "");
        const std::size_t before = test_types::spill_slot_bytes();
        std::size_t most = before;
        dstd::Vector<DataFrame> parts;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            parts = test_types::morsels(plan, 1 << 14, [&] {
                most = std::max(most, test_types::spill_slot_bytes());
            });
        });
        CAPTURE(peak);
        CHECK(most > before);
        CHECK(peak < BUDGET);
        const auto got =
            dftu_utils_test::ok(exec::join_parts_now(std::move(parts)));
        CHECK(rows_of(got) == rows_of(join(left, right, JoinHow::Inner,
                                           memory::NO_SPILL_BUDGET)));
    }

    TEST_CASE("a join spills only when the right rows and index do not fit") {
        constexpr std::int64_t ROWS = 2048;
        constexpr std::size_t BUDGET = 36 * ROWS;
        const DataFrame left = test_types::frame(
            {"lk", "lv"}, row_numbers(128, -64), row_numbers(128, 1));
        const DataFrame right = test_types::frame(
            {"rk", "rv"}, row_numbers(ROWS, 0), row_numbers(ROWS, 1));
        REQUIRE(spill::columns_bytes(right.columns) < BUDGET);
        for (const JoinHow how : HOWS) {
            CAPTURE(static_cast<int>(how));
            const auto want =
                rows_of(join(left, right, how, memory::NO_SPILL_BUDGET));
            const bool is_keys_only =
                how == JoinHow::Semi || how == JoinHow::Anti;
            const auto below = is_keys_only ? 32 * ROWS : BUDGET;
            const auto above = is_keys_only ? BUDGET : 44 * ROWS;
            CHECK(rows_of(streamed_join(left, right, how, below)) == want);
            const std::size_t before = test_types::spill_slot_bytes();
            auto parts = test_types::morsels(
                make_join_plan(left, right, how, above, ""), 128,
                [&] { CHECK(test_types::spill_slot_bytes() == before); });
            CHECK(rows_of(dftu_utils_test::ok(
                      exec::join_parts_now(std::move(parts)))) == want);
        }
    }

    TEST_CASE("a join counts the expanded keys of a text dictionary") {
        constexpr std::size_t BUDGET = 160 << 10;
        dstd::Vector<dstd::String> keys;
        for (int i = 0; i < 2048; ++i)
            keys.push_back(dstd::fmt<"{}{}">(dstd::String(64, 'x'), i % 64));
        const Series text = Series::strings(keys);
        const DataFrame left = test_types::frame({"lk"}, text.slice(0, 64));
        const DataFrame right =
            test_types::frame({"rk"}, text.dictionary_encode());
        REQUIRE(right.columns[0].encoding() == Encoding::Dictionary);
        REQUIRE(spill::columns_bytes(right.columns) < BUDGET);
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            const auto want =
                join(left, right, how, memory::NO_SPILL_BUDGET, "m");
            const auto got = streamed_join(left, right, how, BUDGET, "m");
            CHECK(sorted_texts_of(got) == sorted_texts_of(want));
        }
    }

    TEST_CASE("a spilled join equals the nested loop and the in-memory join") {
        Rng rng{11};
        const Table l = random_table(rng, RIGHT_ROWS * 4 / 3, 60, 8, 1);
        const Table r = random_table(rng, RIGHT_ROWS, 60, 8, 10);
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        for (const JoinHow how : HOWS) {
            CAPTURE(static_cast<int>(how));
            const auto want = reference(l, r, how);
            CHECK(rows_of(join(lf, rf, how,
                               dftracer::utils::memory::NO_SPILL_BUDGET)) ==
                  want);
            CHECK(rows_of(join(lf, rf, how, 4096)) == want);
            CHECK(rows_of(join(lf, rf, how, 1)) == want);
        }
    }

    TEST_CASE("a spilled join reads text of each layout as plain rows") {
        const auto texts = [](int num_rows, int value_count, int skew) {
            test_types::Cells out;
            for (int i = 0; i < num_rows; ++i) {
                const int v = i % skew == 0 ? 6 : i * 7919 % value_count;
                out.push_back(v == 3   ? test_types::S{}
                              : v == 4 ? test_types::S{""}
                              : v % 2  ? dstd::fmt<"k{}">(v)
                                       : dstd::fmt<"a text past 12 {}">(v));
            }
            return test_types::make_string(out);
        };
        const DataFrame left = test_types::frame(
            {"lk", "lv"}, texts(150, 40, 9), texts(150, 90, 200));
        const DataFrame right = test_types::frame(
            {"rk", "rv"}, texts(240, 55, 4), texts(240, 170, 300));
        // The list of each left row, by a loop over the right rows.
        dstd::Vector<dstd::String> lists;
        {
            const auto lk = cell_texts(left.columns[0]);
            const auto rk = cell_texts(right.columns[0]);
            const auto rv = cell_texts(right.columns[1]);
            lists = texts_of({&left, 1});
            for (std::size_t i = 0; i < lk.size(); ++i) {
                for (std::size_t j = 0; j < rk.size(); ++j)
                    if (lk[i] != "<null>" && lk[i] == rk[j])
                        dstd::fmt_append<"[{};{};]">(lists[i], rk[j], rv[j]);
                lists[i] += "|";
            }
            std::sort(lists.begin(), lists.end());
        }
        const dstd::StringView columns[] = {"lk", "lv", "rk", "rv"};
        for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS) {
            INFO("layout ", dstd::String(layout.name));
            const DataFrame l =
                test_types::make_frame_with_texts(left, columns, layout.make);
            const DataFrame r =
                test_types::make_frame_with_texts(right, columns, layout.make);
            for (const JoinHow how : HOWS) {
                CAPTURE(static_cast<int>(how));
                const auto want = text_reference(left, right, how);
                check_spilled(want, 1024, how == JoinHow::Outer,
                              [&](std::uint64_t budget) {
                                  return sorted_texts_of(
                                      streamed_join(l, r, how, budget));
                              });
            }
            check_spilled(lists, 1024, false, [&](std::uint64_t budget) {
                return sorted_texts_of(
                    streamed_join(l, r, JoinHow::Nest, budget, "m"));
            });
        }
    }

    TEST_CASE("a spilled join matches integer keys at both ends of a type") {
        // Each key of `T` that a key table or a hash could take for a mark.
        const auto keys = []<class T>(TypeId type, T, int num_rows, int skew) {
            using Limits = std::numeric_limits<T>;
            const T edges[] = {Limits::min(),
                               static_cast<T>(Limits::min() + 1),
                               static_cast<T>(-1),
                               0,
                               1,
                               static_cast<T>(Limits::max() - 1),
                               Limits::max(),
                               42};
            dstd::Vector<T> out;
            dstd::Vector<bool> valid;
            for (int i = 0; i < num_rows; ++i) {
                out.push_back(edges[i % skew == 0 ? 2 : i * 5 % 8]);
                valid.push_back(i % 11 != 3);
            }
            const auto bits = test_types::bits_of(valid);
            return test_types::make_fixed<T>(type, out, bits.data());
        };
        const auto check = [&](TypeId type, auto zero) {
            const DataFrame l = test_types::frame(
                {"lk", "lv"}, keys(type, zero, 60, 7), row_numbers(60, 0));
            const DataFrame r = test_types::frame(
                {"rk", "rv"}, keys(type, zero, 120, 3), row_numbers(120, 1000));
            CAPTURE(static_cast<int>(type));
            for (const JoinHow how :
                 {JoinHow::Inner, JoinHow::Outer, JoinHow::Anti}) {
                CAPTURE(static_cast<int>(how));
                const auto want = text_reference(l, r, how);
                check_spilled(want, 128, how == JoinHow::Outer,
                              [&](std::uint64_t budget) {
                                  return sorted_texts_of(
                                      streamed_join(l, r, how, budget));
                              });
            }
        };
        check(TypeId::Int8, std::int8_t{});
        check(TypeId::Uint8, std::uint8_t{});
        check(TypeId::Int16, std::int16_t{});
        check(TypeId::Uint16, std::uint16_t{});
        check(TypeId::Int32, std::int32_t{});
        check(TypeId::Uint32, std::uint32_t{});
        check(TypeId::Int64, std::int64_t{});
        check(TypeId::Uint64, std::uint64_t{});
    }

    TEST_CASE("one key that fills the right side splits to the depth limit") {
        Rng rng{5};
        Table r;
        Table l = random_table(rng, LEFT_ROWS, 4, 0, 1);
        for (int i = 0; i < RIGHT_ROWS; ++i) {
            r.key.push_back(i % 50 == 0 ? Cell(i) : Cell(3));
            r.value.push_back(i);
        }
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer})
            CHECK(rows_of(join(lf, rf, how, 512)) == reference(l, r, how));
    }

    TEST_CASE(
        "one key that most rows of both sides hold joins block by block") {
        Table l, r;
        block_keys(l, r);
        for (int i = 0; i < RIGHT_ROWS; ++i) r.value.push_back(i * 10);
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        for (const JoinHow how : HOWS)
            for (const std::uint64_t budget :
                 {std::uint64_t{512}, std::uint64_t{4096}}) {
                CAPTURE(static_cast<int>(how));
                CAPTURE(budget);
                const std::uint64_t before =
                    dftracer::utils::dataframe::grace_join_blocks();
                CHECK(rows_of(join(lf, rf, how, budget)) ==
                      reference(l, r, how));
                CHECK(dftracer::utils::dataframe::grace_join_blocks() >
                      before + 1);
            }
    }

    TEST_CASE("a lookup joins a partition that one key fills block by block") {
        Table l, r;
        block_tables(l, r);
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        const auto want = rows_of(join(
            lf, rf, JoinHow::Lookup, dftracer::utils::memory::NO_SPILL_BUDGET));
        REQUIRE(want.size() == l.key.size());
        for (const std::uint64_t budget :
             {std::uint64_t{512}, std::uint64_t{4096}}) {
            CAPTURE(budget);
            const std::uint64_t before =
                dftracer::utils::dataframe::grace_join_blocks();
            CHECK(rows_of(join(lf, rf, JoinHow::Lookup, budget)) == want);
            CHECK(dftracer::utils::dataframe::grace_join_blocks() > before + 1);
        }
    }

    TEST_CASE("a lookup block by block refuses the conflict the join refuses") {
        Table l, r;
        block_tables(l, r);
        r.value[RIGHT_ROWS - 100] += 1;
        r.key[RIGHT_ROWS - 100] = 3;
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        const dstd::String want = error_of(
            lf, rf, JoinHow::Lookup, dftracer::utils::memory::NO_SPILL_BUDGET);
        REQUIRE_FALSE(want.empty());
        for (const std::uint64_t budget :
             {std::uint64_t{512}, std::uint64_t{4096}})
            CHECK(error_of(lf, rf, JoinHow::Lookup, budget) == want);
    }

    TEST_CASE("a nest joins a partition that one key fills block by block") {
        Table l, r;
        block_tables(l, r);
        for (std::size_t i = 0; i < r.value.size(); ++i)
            r.value[i] = static_cast<std::int64_t>(i);
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        const auto want =
            nest_rows_of(join(lf, rf, JoinHow::Nest,
                              dftracer::utils::memory::NO_SPILL_BUDGET, "m"));
        REQUIRE(want.size() == l.key.size());
        for (const std::uint64_t budget :
             {std::uint64_t{512}, std::uint64_t{4096}}) {
            CAPTURE(budget);
            const std::uint64_t before =
                dftracer::utils::dataframe::grace_join_blocks();
            CHECK(nest_rows_of(join(lf, rf, JoinHow::Nest, budget, "m")) ==
                  want);
            CHECK(dftracer::utils::dataframe::grace_join_blocks() > before);
        }
    }

    TEST_CASE("a nest over a partition of null keys gives empty lists") {
        Table l, r;
        for (int i = 0; i < 100; ++i) {
            l.key.push_back(i % 2 ? Cell() : Cell(i));
            l.value.push_back(i);
        }
        for (int i = 0; i < 600; ++i) {
            r.key.push_back(Cell());
            r.value.push_back(i);
        }
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        CHECK(
            nest_rows_of(join(lf, rf, JoinHow::Nest, 256, "m")) ==
            nest_rows_of(join(lf, rf, JoinHow::Nest,
                              dftracer::utils::memory::NO_SPILL_BUDGET, "m")));
    }

    TEST_CASE("a nest over very many keys that no split cuts") {
        constexpr std::int64_t KEYS = 120'000;
        constexpr std::uint64_t BUDGET = MIB;
        // 16 bytes a row make 1.8 MiB, which splits into 4 parts.
        const dstd::Vector<std::int64_t> keys = keys_no_split_cuts(KEYS, 4);
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_i64(keys.data(), KEYS),
                              row_numbers(KEYS, 0));
        // Every tenth key, and as many with no match.
        dstd::Vector<std::int64_t> some;
        for (std::size_t i = 0; i < keys.size(); i += 10) {
            some.push_back(keys[i]);
            some.push_back(-1 - keys[i]);
        }
        const auto lefts = static_cast<std::int64_t>(some.size());
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(some.data(), lefts));
        auto join = spilled_nest(left, right, BUDGET, 16384);
        const std::uint64_t blocks = grace_join_blocks();
#if DFTRACER_UTILS_TEST_PROBES
        const std::uint64_t read = g_grace_rows_read.load();
#endif
        NestCount seen;
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { seen = dftu_utils_test::ok(drained(*join)); });
        CHECK(seen.rows == lefts);
        CHECK(seen.listed == KEYS / 10);
        CHECK(grace_join_blocks() - blocks > 8);
        CAPTURE(peak);
        CHECK(peak < 3 * BUDGET);
#if DFTRACER_UTILS_TEST_PROBES
        // A split of both sides, then the right rows are sized, written to
        // their groups and read once more.
        CHECK(g_grace_rows_read.load() - read <=
              static_cast<std::uint64_t>(4 * KEYS + lefts));
#endif
    }

    TEST_CASE("a nest sizes the rows of each key and not the average row") {
        // One key of many small rows hides the size of 20 keys whose rows are
        // over a thousand times larger.
        constexpr std::uint64_t BUDGET = MIB;
        constexpr std::int64_t WIDE_KEYS = 20;
        constexpr std::int64_t WIDE_ROWS = 10;
        constexpr std::int64_t SMALL_ROWS = 60'000;
        const dstd::Vector<std::int64_t> keys =
            keys_no_split_cuts(static_cast<std::size_t>(WIDE_KEYS) + 1, 32);
        dstd::Vector<std::int64_t> rk;
        dstd::Vector<dstd::String> text;
        constexpr std::int64_t ROWS = SMALL_ROWS + WIDE_KEYS * WIDE_ROWS;
        for (std::int64_t i = 0; i < ROWS; ++i) {
            const bool is_wide =
                i % 300 == 0 && i / 300 < WIDE_KEYS * WIDE_ROWS;
            rk.push_back(
                is_wide
                    ? keys[static_cast<std::size_t>(1 + i / 300 % WIDE_KEYS)]
                    : keys[0]);
            text.push_back(dstd::String(is_wide ? 50'000 : 8, 'x'));
        }
        const DataFrame right =
            test_types::frame({"k", "t"}, Series::flat_i64(rk.data(), ROWS),
                              Series::strings(text));
        const DataFrame left = test_types::frame(
            {"k"}, Series::flat_i64(keys.data(), WIDE_KEYS + 1));
        text.clear();
        auto join = spilled_nest(left, right, BUDGET, 4096);
        const std::uint64_t blocks = grace_join_blocks();
        NestCount seen;
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { seen = dftu_utils_test::ok(drained(*join)); });
        CHECK(seen.rows == WIDE_KEYS + 1);
        CHECK(seen.listed == ROWS);
        CHECK(grace_join_blocks() - blocks == WIDE_KEYS + 1);
        CAPTURE(peak);
        CHECK(peak < 5 * BUDGET);
    }

    TEST_CASE("a nest holds a list that passes its budget once and alone") {
        // Two keys of 16 MiB in fixed-width columns, and 200 small ones.
        constexpr std::uint64_t BUDGET = MIB;
        constexpr std::int64_t KEYS = 202;
        const dstd::Vector<std::int64_t> keys = keys_no_split_cuts(KEYS, 32);
        const DataFrame right = fixed_rows(keys, 2, 32 * MIB);
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys.data(), KEYS));
        auto join = spilled_nest(left, right, BUDGET, 16'000);
        NestCount seen;
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { seen = dftu_utils_test::ok(drained(*join)); });
        CHECK(seen.rows == KEYS);
        CHECK(seen.listed == right.num_rows());
        CAPTURE(peak);
        CHECK(peak < 16 * MIB + 6 * BUDGET);
    }

    TEST_CASE("a nest splits the keys of a bucket that is over a block") {
        // A block holds one row of 18 counted bytes, and a bucket by key hash
        // holds some, so its keys are split again until each is alone.
        constexpr std::int64_t KEYS = 2000;
        const dstd::Vector<std::int64_t> keys = keys_no_split_cuts(KEYS, 32);
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_i64(keys.data(), KEYS),
                              row_numbers(KEYS, 0));
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys.data(), KEYS));
        auto join = spilled_nest(left, right, 256, 1000);
        const std::uint64_t blocks = grace_join_blocks();
        const auto run = [](GraceJoin& j)
            -> coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> {
            dstd::Vector<DataFrame> parts;
            for (;;) {
                auto task = j.next(1000);
                auto out = co_await std::move(task);
                if (!out) co_return out.error();
                if (!*out) co_return parts;
                parts.push_back(std::move(**out));
            }
        };
        dstd::Vector<DataFrame> parts =
            dftu_utils_test::ok(default_runtime().submit(run(*join)).get());
        dstd::Vector<dstd::String> got = texts_of(parts);
        std::sort(got.begin(), got.end());
        HashJoin once = make_join(right, JoinHow::Nest);
        dstd::Vector<DataFrame> whole;
        whole.push_back(dftu_utils_test::ok(once.probe(left)));
        dstd::Vector<dstd::String> want = texts_of(whole);
        std::sort(want.begin(), want.end());
        CHECK(got == want);
        CHECK(grace_join_blocks() - blocks == KEYS);
    }

    TEST_CASE("a spilled nest equals the nest in memory at any skew") {
        Rng rng{11};
        for (const int skew : {0, 40, 95})
            for (const int keys : {5, 300}) {
                CAPTURE(skew);
                CAPTURE(keys);
                const Table l = random_table(rng, 300, keys, skew, 1);
                const Table r = random_table(rng, 1500, keys, skew, 1);
                const Table none;
                for (const Table* left : {&l, &none})
                    for (const Table* right : {&r, &none}) {
                        const DataFrame lf = frame_of(*left, "lk", "lv");
                        const DataFrame rf = frame_of(*right, "rk", "rv");
                        const auto want =
                            nest_rows_of(join(lf, rf, JoinHow::Nest,
                                              memory::NO_SPILL_BUDGET, "m"));
                        for (const std::uint64_t budget :
                             {std::uint64_t{256}, std::uint64_t{1024},
                              std::uint64_t{4096}, std::uint64_t{16384}})
                            CHECK(nest_rows_of(join(lf, rf, JoinHow::Nest,
                                                    budget, "m")) == want);
                    }
            }
    }

    TEST_CASE("a spilled join matches keys that have no value key") {
        constexpr std::int64_t KEYS = 60;
        constexpr std::int64_t ROWS = 1800;
        const auto check = [&](dstd::StringView what, auto keys_of) {
            CAPTURE(what);
            dstd::Vector<std::int64_t> lk, rk;
            for (std::int64_t i = 0; i < KEYS; ++i) lk.push_back(i);
            for (std::int64_t i = 0; i < ROWS; ++i) rk.push_back(i % KEYS);
            const DataFrame left = test_types::frame({"k"}, keys_of(lk));
            const DataFrame right = test_types::frame({"k", "r"}, keys_of(rk),
                                                      row_numbers(ROWS, 0));
            for (const std::uint64_t budget :
                 {std::uint64_t{256}, std::uint64_t{4096},
                  std::uint64_t{MIB}}) {
                CAPTURE(budget);
                auto join = spilled_nest(left, right, budget, 100);
                const NestCount seen = dftu_utils_test::ok(drained(*join));
                CHECK(seen.rows == KEYS);
                CHECK(seen.listed == ROWS);
                const auto plain = [&](JoinHow how, const DataFrame& of) {
                    return collected(left.lazy().memory_budget(budget).join(
                        of.lazy(), {"k"}, how));
                };
                CHECK(plain(JoinHow::Inner, right).num_rows() == ROWS);
                // A lookup wants one value for each key.
                const DataFrame looked =
                    plain(JoinHow::Lookup,
                          test_types::frame({"k", "r"}, keys_of(rk),
                                            Series::flat_i64(rk.data(), ROWS)));
                CHECK(looked.num_rows() == KEYS);
                CHECK(looked.columns[1].null_count() == 0);
            }
        };
        const auto text = [](dstd::Span<const std::int64_t> keys) {
            dstd::Vector<dstd::String> out;
            for (const std::int64_t i : keys)
                out.push_back(i % 3 == 0   ? dstd::fmt<"[{}]">(i)
                              : i % 3 == 1 ? dstd::fmt<"{{\"a\":{}}}">(i)
                                           : dstd::to_string(i));
            return Series::strings(out);
        };
        check("json", [&](const auto& keys) { return text(keys).as_json(); });
        check("binary", [&](const auto& keys) {
            return text(keys).cast(TypeId::Binary);
        });
        check("wide binary", [&](const auto& keys) {
            return text(keys).cast(TypeId::Binary).cast(TypeId::LargeBinary);
        });
        check("wide text", [&](const auto& keys) {
            return text(keys).cast(TypeId::LargeString);
        });
        check("time", [](const auto& keys) {
            Series s = Series::flat_i64(keys.data(),
                                        static_cast<std::int64_t>(keys.size()));
            s.handle()->type = TypeId::Timestamp;
            return s;
        });
    }

    TEST_CASE("a nest refuses equal nulls with and without a budget") {
        const DataFrame f = test_types::frame({"k", "v"}, row_numbers(3000, 0),
                                              row_numbers(3000, 0));
        for (const std::uint64_t budget :
             {std::uint64_t{4096}, memory::NO_SPILL_BUDGET}) {
            const auto out =
                default_runtime()
                    .submit(f.lazy()
                                .memory_budget(budget)
                                .join(f.lazy(), dstd::Vector<dstd::String>{"k"},
                                      dstd::Vector<dstd::String>{"k"},
                                      JoinHow::Nest, "m", true)
                                .collect(200))
                    .get();
            dftu_utils_test::expect_error(out,
                                          common::ErrorCode::InvalidArgument);
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a split shares a morsel that goes to one part whole") {
        // A copy of the 32 MiB would not fit in the room.
        const dstd::Vector<std::int64_t> one{7};
        const DataFrame right = fixed_rows(one, 1, 32 * MIB);
        auto join = dftu_utils_test::ok(
            GraceJoin::make({"k"}, dstd::to_strings(right.names), {"k"}, {"k"},
                            JoinHow::Inner, "m", 1024 * MIB));
        const CapGuard cap(asked_cap(16 * MIB));
        dftu_utils_test::ok(join->add_right(right));
    }

    TEST_CASE("a nest of mostly null text under a hard cap never aborts") {
        constexpr std::int64_t ROWS = 2'000'000;
        const dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(ROWS),
                                              7);
        const dstd::Vector<dstd::StringView> none(
            static_cast<std::size_t>(ROWS));
        const dstd::Vector<std::uint8_t> bits(ROWS / 8, 0x01);
        const Series plain = Series::strings(none, bits.data());
        REQUIRE(plain.null_count() == ROWS / 8 * 7);
        for (const Series& text : {plain.share(), plain.as_json(),
                                   plain.cast(TypeId::LargeString)}) {
            const DataFrame right = test_types::frame(
                {"k", "t"}, Series::flat_i64(keys.data(), ROWS), text.share());
            const DataFrame left =
                test_types::frame({"k"}, Series::flat_i64(keys.data(), 1));
            int fitted = 0;
            for (std::size_t mib = 16; mib < 160; mib += 12) {
                CAPTURE(mib);
                auto join = spilled_nest(left, right, MIB, 50'000);
                const CapGuard cap(asked_cap(mib * MIB));
                const auto seen = drained(*join);
                if (seen.has_value()) {
                    ++fitted;
                    CHECK(seen->listed == ROWS);
                } else {
                    dftu_utils_test::expect_condition(
                        seen, dstd::Condition::OutOfMemory);
                }
            }
            CHECK(fitted > 0);
        }
    }

    TEST_CASE("a nest block by block under a tight hard cap never aborts") {
        // The copies of a 16 MiB key are larger than what the engine keeps
        // free for allocations that ask for no room, joined out of small
        // morsels or taken out of a large one. The groups of one such key are
        // read out of the right side, those of three are written first.
        constexpr std::int64_t KEYS = 203;
        constexpr std::size_t STEP = 2 * MIB;
        constexpr int RUNS = 30;
        const dstd::Vector<std::int64_t> keys = keys_no_split_cuts(KEYS, 32);
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys.data(), KEYS));
        DataFrame right;
        const auto check = [&](std::int64_t morsel) {
            int fitted = 0;
            int refused = 0;
            for (int run = 0; run < RUNS; ++run) {
                CAPTURE(morsel);
                CAPTURE(run);
                auto join = spilled_nest(left, right, MIB, morsel);
                const CapGuard cap(
                    asked_cap(static_cast<std::size_t>(run) * STEP));
                const auto seen = drained(*join);
                if (seen.has_value()) {
                    ++fitted;
                    CHECK(seen->rows == KEYS);
                    CHECK(seen->listed == right.num_rows());
                } else {
                    ++refused;
                    dftu_utils_test::expect_condition(
                        seen, dstd::Condition::OutOfMemory);
                    // With 40 MiB of room nothing is refused.
                    CHECK(run * STEP < 40 * MIB);
                }
            }
            CHECK(fitted > 0);
            CHECK(refused > 0);
        };
        for (const std::size_t large : {1, 3}) {
            CAPTURE(large);
            right = fixed_rows(keys, large, large * 16 * MIB);
            check(16'000);
            check(large == 1 ? right.num_rows() : 32'768);
        }
    }

    TEST_CASE("a spilled join in order under a tight hard cap never aborts") {
        constexpr std::int64_t ROWS = 1'000'000;
        constexpr std::size_t STEP = 8 * MIB;
        constexpr int RUNS = 12;
        const DataFrame rows = test_types::frame(
            {"k", "v"}, row_numbers(ROWS, 0), row_numbers(ROWS, 0));
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            CAPTURE(static_cast<int>(how));
            const LazyFrame plan = rows.lazy()
                                       .memory_budget(MIB)
                                       .join(rows.lazy(), {"k"}, how)
                                       .select({"v"})
                                       .head(1);
            int fitted = 0;
            int refused = 0;
            for (int run = 0; run < RUNS; ++run) {
                CAPTURE(run);
                const CapGuard cap(
                    asked_cap(static_cast<std::size_t>(run) * STEP));
                const auto out =
                    default_runtime().submit(plan.collect(ROWS)).get();
                if (out.has_value()) {
                    ++fitted;
                    CHECK(out->num_rows() == 1);
                } else {
                    ++refused;
                    dftu_utils_test::expect_condition(
                        out, dstd::Condition::OutOfMemory);
                }
            }
            CHECK(fitted > 0);
            CHECK(refused > 0);
        }
    }
#endif

    TEST_CASE("a spilled join in order shares its budget with its sort") {
        // Each part of the right side takes most of the budget, and each left
        // row meets 4 rows.
        constexpr std::uint64_t BUDGET = 2 * MIB;
        constexpr std::int64_t LEFTS = 900'000;
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < 4 * LEFTS; ++i) keys.push_back(i / 4);
        const DataFrame right = test_types::frame(
            {"k", "v"}, Series::flat_i64(keys.data(), 4 * LEFTS),
            row_numbers(4 * LEFTS, 0));
        const DataFrame left = test_types::frame({"k"}, row_numbers(LEFTS, 0));
        const LazyFrame plan = left.lazy()
                                   .memory_budget(BUDGET)
                                   .join(right.lazy(), {"k"})
                                   .head(10);
        const DataFrame first = right.slice(0, 10);
        DataFrame out;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { out = collected(plan, 1 << 14); });
        CHECK(texts_of({&out, 1}) == texts_of({&first, 1}));
        CAPTURE(peak);
        CHECK(peak < 3 * BUDGET);
    }

    TEST_CASE("an empty side and no matching key") {
        Rng rng{2};
        const Table l = random_table(rng, 400, 5, 0, 1);
        Table r;
        for (int i = 0; i < 300; ++i) {
            r.key.push_back(1000 + i);
            r.value.push_back(i);
        }
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        for (const JoinHow how : HOWS)
            CHECK(rows_of(join(lf, rf, how, 256)) == reference(l, r, how));
    }

    TEST_CASE("a right side of no rows keeps its columns under a budget") {
        Rng rng{3};
        const Table l = random_table(rng, 50, 5, 0, 1);
        const Table r;
        const DataFrame lf = frame_of(l, "lk", "lv");
        const DataFrame rf = frame_of(r, "rk", "rv");
        for (const JoinHow how : HOWS) {
            CAPTURE(static_cast<int>(how));
            const DataFrame out = join(lf, rf, how, 256);
            CHECK(rows_of(out) == reference(l, r, how));
        }
    }

    TEST_CASE("a lookup matches keys of different number types") {
        dstd::Vector<std::int64_t> lk;
        dstd::Vector<double> rk;
        dstd::Vector<std::int64_t> rv;
        for (int i = 0; i < 600; ++i) lk.push_back(i % 200);
        for (int j = 0; j < 400; ++j) {
            rk.push_back(static_cast<double>(j));
            rv.push_back(j * 7);
        }
        DataFrame l =
            test_types::frame({"lk"}, Series::flat_i64(lk.data(), 600));
        DataFrame r =
            test_types::frame({"rk", "rv"}, Series::flat_f64(rk.data(), 400),
                              Series::flat_i64(rv.data(), 400));
        const auto plain = [&](std::uint64_t budget) {
            return rows_of(join(l, r, JoinHow::Lookup, budget));
        };
        const auto want = plain(dftracer::utils::memory::NO_SPILL_BUDGET);
        CHECK(want.size() == 600);
        CHECK(rows_of(streamed_join(l, r, JoinHow::Lookup, 32 << 10)) == want);
        CHECK(plain(300) == want);
    }

    TEST_CASE("a partition without right rows keeps a text column") {
        dstd::Vector<std::int64_t> lk;
        for (int i = 0; i < 1000; ++i) lk.push_back(i);
        dstd::Vector<std::int64_t> rk;
        dstd::Vector<dstd::String> rv;
        for (int j = 0; j < 40; ++j) {
            rk.push_back(j);
            rv.push_back(dstd::fmt<"v{}">(j));
        }
        DataFrame l =
            test_types::frame({"lk"}, Series::flat_i64(lk.data(), 1000));
        DataFrame r = test_types::frame(
            {"rk", "rv"}, Series::flat_i64(rk.data(), 40), Series::strings(rv));
        const DataFrame out = join(l, r, JoinHow::Lookup, 64);
        REQUIRE(out.num_rows() == 1000);
        const Series k = out.column("lk").materialize();
        const Series v = out.column("rv").materialize();
        for (std::int64_t i = 0; i < out.num_rows(); ++i) {
            const std::int64_t key = k.data<std::int64_t>()[i];
            CHECK(v.is_null(i) == (key >= 40));
            if (key < 40) CHECK(v.string_at(i) == dstd::fmt<"v{}">(key));
        }
    }

    TEST_CASE("a list column spills with the join") {
        Rng rng{9};
        const Table l = random_table(rng, 500, 20, 0, 1);
        const Table r = random_table(rng, 500, 20, 0, 10);
        const DataFrame lf = frame_of(l, "lk", "lv");
        DataFrame rf = frame_of(r, "rk", "rv");
        dstd::Vector<std::int32_t> off;
        for (int i = 0; i <= 500; ++i) off.push_back(i);
        rf.names.push_back(dstd::SharedString{"tags"});
        rf.columns.push_back(Series::list(off, rf.columns[1].share()));
        const DataFrame spilled = join(lf, rf, JoinHow::Inner, 256);
        const DataFrame whole = join(lf, rf, JoinHow::Inner,
                                     dftracer::utils::memory::NO_SPILL_BUDGET);
        CHECK(spilled.num_rows() == whole.num_rows());
        CHECK(spilled.names == whole.names);
        DataFrame plain_spilled, plain_whole;
        for (std::size_t c = 0; c < spilled.names.size(); ++c) {
            if (spilled.names[c] == "tags") continue;
            plain_spilled.names.push_back(spilled.names[c]);
            plain_spilled.columns.push_back(spilled.columns[c].share());
            plain_whole.names.push_back(whole.names[c]);
            plain_whole.columns.push_back(whole.columns[c].share());
        }
        CHECK(rows_of(plain_spilled) == rows_of(plain_whole));
        // The list of a row is the value column's own row: tags[i] == [rv].
        const Series tags = spilled.column("tags").materialize();
        const Series rv = spilled.column("rv").materialize();
        REQUIRE(tags.length() == rv.length());
        for (std::int64_t i = 0; i < tags.length(); ++i)
            CHECK(tags.child(0).data<std::int64_t>()[tags.offsets()[i]] ==
                  rv.data<std::int64_t>()[i]);
    }

    TEST_CASE("a probe that stops when it is full goes on in the same order") {
        Rng rng{17};
        const int rows = instrumentation::active() ? 60 : 200;
        const JoinHow hows[] = {JoinHow::Inner, JoinHow::Left,   JoinHow::Right,
                                JoinHow::Outer, JoinHow::Semi,   JoinHow::Anti,
                                JoinHow::Cross, JoinHow::Lookup, JoinHow::Nest};
        struct Keys {
            TypeId type;
            std::uint64_t count;
            bool two;
            bool nulls_equal;
        };
        const Keys cases[] = {{TypeId::Int64, 6, false, false},
                              {TypeId::Int64, 40, false, false},
                              {TypeId::Float64, 6, false, false},
                              {TypeId::String, 6, false, false},
                              {TypeId::Int64, 3, true, false},
                              {TypeId::Int64, 6, false, true}};
        for (const Keys& keys : cases) {
            // Some left keys have no match, so an anti join has rows too.
            DataFrame left = test_types::frame(
                {"k", "j", "lt"},
                key_column(rng, rows, keys.count + 2, keys.type),
                key_column(rng, rows, 3, TypeId::Int64),
                text_column(rows, 300, 'l'));
            // A list column, as the left side of a second nest has.
            dstd::Vector<std::int32_t> ends{0};
            for (int i = 0; i < rows; ++i) ends.push_back(ends.back() + i % 3);
            left.names.push_back(dstd::SharedString{"ll"});
            left.columns.push_back(
                Series::list(ends, row_numbers(ends.back(), 0)));
            DataFrame right = test_types::frame(
                {"k", "j", "rt"}, key_column(rng, rows, keys.count, keys.type),
                key_column(rng, rows, 3, TypeId::Int64),
                text_column(rows, 300, 'r'));
            dstd::Vector<dstd::String> on{"k"};
            if (keys.two) on.push_back("j");
            for (const JoinHow how : hows) {
                CAPTURE(static_cast<int>(how));
                CAPTURE(static_cast<int>(keys.type));
                CAPTURE(keys.count);
                if (keys.nulls_equal &&
                    (how == JoinHow::Cross || how == JoinHow::Lookup ||
                     how == JoinHow::Nest))
                    continue;
                // A lookup needs one set of values a key.
                dstd::Vector<dstd::String> names = on;
                names.push_back("rt");
                const DataFrame side =
                    how == JoinHow::Lookup
                        ? dftu_utils_test::ok(
                              dftu_utils_test::ok(right.unique(on))
                                  .select(names))
                        : right.slice(0, rows);
                auto make = [&] {
                    return dftu_utils_test::ok(
                        HashJoin::make(side.slice(0, side.num_rows()), on, on,
                                       how, "_r", keys.nulls_equal));
                };
                HashJoin whole_join = make();
                dstd::Vector<DataFrame> whole;
                whole.push_back(dftu_utils_test::ok(whole_join.probe(left)));
                DataFrame rest = dftu_utils_test::ok(
                    whole_join.flush(left.names, left.columns));
                if (rest.num_rows() > 0) whole.push_back(std::move(rest));
                const auto want = texts_of(whole);
                for (const std::uint64_t bytes :
                     {std::uint64_t{1}, std::uint64_t{700},
                      std::uint64_t{20'000}}) {
                    CAPTURE(bytes);
                    HashJoin join = make();
                    const std::uint64_t before = join_probe_pauses();
                    const auto got = probe_in_parts(join, left, bytes);
                    CHECK(texts_of(got) == want);
                    CHECK(got.front().names == whole.front().names);
                    if (bytes == 1) {
                        CHECK(join_probe_pauses() > before);
                        CHECK(most_rows(got) == 1);
                    }
                }
            }
        }
    }

    TEST_CASE("a join of a few left rows with very many matches is cut") {
        // Every left row meets every right row, in memory and block by block.
        const std::int64_t right_rows =
            instrumentation::active() ? 2000 : 50'000;
        constexpr std::int64_t LEFT_ROWS_HELD = 8;
        const std::uint64_t right_bytes =
            static_cast<std::uint64_t>(right_rows) * 16;
        const dstd::Vector<std::int64_t> zeros(
            static_cast<std::size_t>(right_rows), 0);
        const DataFrame left = test_types::frame(
            {"k", "l"}, Series::flat_i64(zeros.data(), LEFT_ROWS_HELD),
            row_numbers(LEFT_ROWS_HELD, 0));
        const DataFrame right = test_types::frame(
            {"k", "r"}, Series::flat_i64(zeros.data(), right_rows),
            row_numbers(right_rows, 0));
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            CAPTURE(static_cast<int>(how));
            const std::uint64_t budget = 2 * right_bytes;
            const std::uint64_t blocks = grace_join_blocks();
            const std::uint64_t pauses = join_probe_pauses();
            const auto cut =
                test_types::morsels(left.lazy().memory_budget(budget).join(
                    right.lazy(), {"k"}, how));
            CHECK(grace_join_blocks() == blocks);
            CHECK(join_probe_pauses() > pauses);
            // An output row is 24 bytes, and the share a quarter of the budget.
            CHECK(static_cast<std::uint64_t>(most_rows(cut)) * 24 <=
                  budget / 4);
            std::int64_t at = 0;
            bool same = true;
            for (const DataFrame& f : cut) {
                const Series l = f.column("l").materialize();
                const Series r = f.column("r").materialize();
                for (std::int64_t i = 0; i < f.num_rows(); ++i, ++at)
                    same = same &&
                           l.data<std::int64_t>()[i] == at / right_rows &&
                           r.data<std::int64_t>()[i] == at % right_rows;
            }
            CHECK(at == LEFT_ROWS_HELD * right_rows);
            CHECK(same);
        }
    }

    TEST_CASE(
        "a wide left row that meets a spilled block is cut by its bytes") {
        // One left row in four is 4 KiB of text, and the last left rows meet
        // many right rows, so the rows seen before say little of their size.
        constexpr std::int64_t LEFTS = 40;
        constexpr std::int64_t RIGHTS = 2000;
        constexpr std::size_t WIDE = 4096;
        constexpr std::uint64_t BUDGET = 16 << 10;
        dstd::Vector<std::int64_t> lk, rk(RIGHTS, 7);
        dstd::Vector<dstd::String> text;
        for (std::int64_t i = 0; i < LEFTS; ++i) {
            lk.push_back(i < LEFTS - 4 ? 1000 + i : 7);
            text.push_back(
                dstd::String(i % 4 == 3 ? WIDE : std::size_t{3}, 'x'));
        }
        const DataFrame left =
            test_types::frame({"k", "t"}, Series::flat_i64(lk.data(), LEFTS),
                              Series::strings(text));
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_i64(rk.data(), RIGHTS),
                              row_numbers(RIGHTS, 0));
        const std::uint64_t blocks = grace_join_blocks();
        const std::uint64_t pauses = join_probe_pauses();
        const auto cut = test_types::morsels(
            left.lazy().memory_budget(BUDGET).join(right.lazy(), {"k"}));
        CHECK(grace_join_blocks() > blocks);
        CHECK(join_probe_pauses() > pauses);
        std::uint64_t most = 0;
        std::int64_t rows = 0;
        for (const DataFrame& f : cut) {
            std::uint64_t bytes = 0;
            const Series t = f.column("t").materialize();
            for (std::int64_t i = 0; i < f.num_rows(); ++i)
                bytes += t.string_at(i).size();
            if (f.num_rows() > 1) most = std::max(most, bytes);
            rows += f.num_rows();
        }
        CHECK(rows == 4 * RIGHTS);
        CHECK(most <= BUDGET / 4);
    }

    TEST_CASE("the first row of a group is the first output row of the join") {
        // The first left rows make many rows each, the later ones one each.
        constexpr std::int64_t LEFTS = 400;
        constexpr std::int64_t HOT = 100;
        dstd::Vector<std::int64_t> lk, rk, g;
        for (std::int64_t i = 0; i < LEFTS; ++i) lk.push_back(i < 8 ? 0 : i);
        for (std::int64_t i = 0; i < HOT; ++i) rk.push_back(0);
        for (std::int64_t i = 8; i < LEFTS; ++i) rk.push_back(i);
        const auto rights = static_cast<std::int64_t>(rk.size());
        // Groups 0 to 49 hold rows of the first left rows only, and the others
        // meet a later left row whose place is below that of their first row.
        for (std::int64_t i = 0; i < rights; ++i)
            g.push_back(i < HOT ? i : 99 - (i - HOT) % 50);
        const DataFrame left =
            test_types::frame({"k", "l"}, Series::flat_i64(lk.data(), LEFTS),
                              row_numbers(LEFTS, 0));
        const DataFrame right = test_types::frame(
            {"k", "g", "r"}, Series::flat_i64(rk.data(), rights),
            Series::flat_i64(g.data(), rights), row_numbers(rights, 0));
        const auto firsts = [&](std::uint64_t budget) {
            const DataFrame f =
                collected(left.slice(0, 200)
                              .lazy()
                              // A concat gives each morsel its place.
                              .concat(left.slice(200, LEFTS - 200).lazy())
                              .memory_budget(budget)
                              .join(right.lazy(), {"k"})
                              .group_by("g", {GroupAgg{Agg::First, "l", "fl"},
                                              GroupAgg{Agg::First, "r", "fr"},
                                              GroupAgg{Agg::Last, "r", "lr"}}));
            return rows_of(f);
        };
        const std::uint64_t pauses = join_probe_pauses();
        const auto cut = firsts(32 << 10);
        CHECK(join_probe_pauses() > pauses);
        CHECK(cut == firsts(dftracer::utils::memory::NO_SPILL_BUDGET));
    }

    TEST_CASE("a cross join with undeclared right columns spools them") {
        const std::int64_t rows = instrumentation::active() ? 300 : 1500;
        dstd::Vector<DataFrame> parts;
        for (int p = 0; p < 4; ++p) {
            // Parts 0 and 2 hold `x`, parts 1 and 3 hold `y`.
            parts.push_back(test_types::frame(
                {"c", p % 2 ? "y" : "x"}, row_numbers(rows / 4, p * rows),
                row_numbers(rows / 4, p * rows + 7)));
        }
        const LazyFrame right = LazyFrame::scan(
            dstd::make_shared<UndeclaredParts>(std::move(parts)));
        const DataFrame left = test_types::frame({"a"}, row_numbers(20, 100));
        const std::uint64_t budget = static_cast<std::uint64_t>(rows) * 16;
        const LazyFrame whole = left.lazy().join(right, {}, JoinHow::Cross);
        const DataFrame want = collected(
            whole.memory_budget(dftracer::utils::memory::NO_SPILL_BUDGET));
        const std::uint64_t before = cross_join_spooled_rows();
        const auto cut = test_types::morsels(whole.memory_budget(budget), 1000);
        CHECK(cross_join_spooled_rows() - before ==
              static_cast<std::uint64_t>(rows));
        CHECK(most_rows(cut) < rows);
        const DataFrame got = collected(whole.memory_budget(budget));
        CHECK(got.names == want.names);
        CHECK(got.num_rows() == 20 * rows);
        CHECK(texts_of({&got, 1}) == texts_of({&want, 1}));
        // A right side that fits is not spooled.
        const std::uint64_t mid = cross_join_spooled_rows();
        const DataFrame held = collected(whole.memory_budget(budget * 64));
        CHECK(cross_join_spooled_rows() == mid);
        CHECK(texts_of({&held, 1}) == texts_of({&want, 1}));
    }

    TEST_CASE("a join types a declared column by its name, not its place") {
        const auto text = [](TypeId type) {
            const Series s = text_column(40, 9, 't');
            return type == TypeId::String ? s.share() : s.cast(type);
        };
        dstd::Vector<DataFrame> parts;
        parts.push_back(
            test_types::frame({"k", "found", "said"}, row_numbers(40, 0),
                              text(TypeId::String), text(TypeId::LargeString)));
        const LazyFrame right = LazyFrame::scan(
            dstd::make_shared<UndeclaredParts>(std::move(parts), true));
        const DataFrame left = test_types::frame({"k"}, row_numbers(40, 0));
        const DataFrame nested = collected(
            left.lazy().join(right, {"k"}, {"k"}, JoinHow::Nest, "n"));
        const Series list = nested.columns[1].materialize();
        const Series rows = list.child(0);
        REQUIRE(rows.num_children() == 3);
        for (std::int64_t c = 0; c < 3; ++c) {
            const dstd::String name{rows.field_name(c)};
            CAPTURE(name);
            CHECK(rows.child(c).type() == (name == "k" ? TypeId::Int64
                                           : name == "said"
                                               ? TypeId::LargeString
                                               : TypeId::String));
        }
        const DataFrame flat =
            collected(left.lazy().join(right, {"k"}, {"k"}, JoinHow::Inner));
        std::size_t text_columns = 0;
        for (std::size_t c = 0; c < flat.columns.size(); ++c) {
            const dstd::StringView name = flat.names[c].view();
            if (name == "k") continue;
            ++text_columns;
            CHECK(flat.columns[c].type() ==
                  (name == "said" ? TypeId::LargeString : TypeId::String));
        }
        CHECK(text_columns == 2);
    }

    TEST_CASE("a side whose columns come from the data joins") {
        const std::int64_t rows = 400;
        const DataFrame wide =
            test_types::frame({"k", "c", "v"}, row_numbers(rows, 0),
                              text_column(rows, 3, 'c'), row_numbers(rows, 7));
        const DataFrame other = test_types::frame(
            {"k", "o"}, row_numbers(50, 9), text_column(50, 30, 'o'));
        const LazyFrame plan = wide.lazy().pivot("k", "c", "v");
        REQUIRE(plan.output_schema().fields.empty());
        const DataFrame found = collected(plan);
        const dstd::Vector<dstd::String> on{"k"};
        for (const std::uint64_t budget :
             {dftracer::utils::memory::NO_SPILL_BUDGET,
              std::uint64_t{64} << 10}) {
            CAPTURE(budget);
            const auto check = [&](const LazyFrame& l, const LazyFrame& r,
                                   const DataFrame& le, const DataFrame& re) {
                const DataFrame got = collected(
                    l.memory_budget(budget).join(r, on, JoinHow::Inner));
                const DataFrame want =
                    dftu_utils_test::ok(le.join(re, on, JoinHow::Inner));
                CHECK(got.names == want.names);
                CHECK(got.num_rows() == 50);
                CHECK(texts_of({&got, 1}) == texts_of({&want, 1}));
            };
            check(plan, other.lazy(), found, other);
            check(other.lazy(), plan, other, found);
        }
    }

    TEST_CASE("a slice of a spooled cross join takes the rows it takes whole") {
        const DataFrame left = test_types::frame({"a"}, row_numbers(30, 0));
        const DataFrame right = test_types::frame(
            {"c", "d"}, row_numbers(1500, 0), row_numbers(1500, 9));
        const auto part = [&](std::uint64_t budget) {
            return collected(left.lazy()
                                 .memory_budget(budget)
                                 .join(right.lazy(), {}, JoinHow::Cross)
                                 .slice(1000, 1200));
        };
        const std::uint64_t before = cross_join_spooled_rows();
        const DataFrame got = part(16 << 10);
        CHECK(cross_join_spooled_rows() > before);
        const DataFrame want = part(dftracer::utils::memory::NO_SPILL_BUDGET);
        CHECK(texts_of({&got, 1}) == texts_of({&want, 1}));
    }

    TEST_CASE("a cut counts the left rows that it copies") {
        constexpr std::size_t WIDE = 64 << 10;
        const DataFrame left = wide_rows(3, 1, 1, WIDE, "lt");
        // In another order than the left rows, so both sides are copied.
        const DataFrame right = wide_rows(3, 3, -1, 1000, "rt");
        HashJoin join = make_join(right, JoinHow::Inner);
        const auto cut = probe_in_parts(join, left, 2400);
        CHECK(cut.size() == 3);
        CHECK(most_rows(cut) == 1);
        // A filter copies the rows it keeps too.
        HashJoin semi = make_join(wide_rows(2, 1, 2, 1, "rt"), JoinHow::Semi);
        CHECK(most_rows(probe_in_parts(semi, left, 2400)) == 1);
    }

    TEST_CASE("sides that leave whole are shared and count nothing") {
        const DataFrame left = wide_rows(3, 1, 1, 4096, "lt");
        const DataFrame right = wide_rows(3, 1, 1, 4096, "rt");
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Outer, JoinHow::Lookup, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            HashJoin join = make_join(right, how);
            CHECK(probe_in_parts(join, left, 2400).size() == 1);
        }
    }

    TEST_CASE("the right rows with no match leave in pieces, in right order") {
        constexpr std::int64_t RIGHTS = 1000;
        constexpr std::uint64_t SHARE = 4096;
        const auto left_rows = [](std::int64_t rows, std::int64_t from) {
            return test_types::frame({"k", "l"}, row_numbers(rows, from),
                                     row_numbers(rows, 0));
        };
        // Two right rows match, or none does.
        const DataFrame lefts[] = {left_rows(2, 499), left_rows(2, RIGHTS),
                                   left_rows(0, 0)};
        const DataFrame narrow = test_types::frame(
            {"k", "r"}, row_numbers(RIGHTS, 0), row_numbers(RIGHTS, 7));
        const DataFrame texts =
            test_types::frame({"k", "r"}, row_numbers(RIGHTS, 0),
                              text_column(static_cast<int>(RIGHTS), 9000, 'w'));
        const auto check = [&](const DataFrame& left, const DataFrame& right,
                               JoinHow how) {
            HashJoin once = make_join(right, how);
            dstd::Vector<DataFrame> whole;
            whole.push_back(dftu_utils_test::ok(once.probe(left)));
            whole.push_back(
                dftu_utils_test::ok(once.flush(left.names, left.columns)));
            CHECK(whole[1].num_rows() == RIGHTS - (&left == lefts ? 2 : 0));
            HashJoin join = make_join(right, how);
            const auto cut = probe_in_parts(join, left, SHARE);
            CHECK(texts_of(cut) == texts_of(whole));
            CHECK(cut.size() > 4);
            for (const DataFrame& f : cut)
                CHECK((f.num_rows() <= 1 ||
                       spill::columns_bytes(f.columns) <= SHARE));
        };
        for (const DataFrame& left : lefts)
            for (const DataFrame* right : {&narrow, &texts})
                for (const JoinHow how : {JoinHow::Right, JoinHow::Outer}) {
                    CAPTURE(&left - lefts);
                    CAPTURE(static_cast<int>(how));
                    check(left, *right, how);
                }
    }

    TEST_CASE("the right rows with no match keep their order across pieces") {
        // The budget holds the right side, and a piece holds a part of it.
        constexpr std::int64_t RIGHTS = 500'000;
        dstd::Vector<DataFrame> left;
        left.push_back(test_types::frame({"k"}, row_numbers(1, 0)));
        const DataFrame right = test_types::frame(
            {"k", "g", "r"}, row_numbers(RIGHTS, 0),
            Series::flat_i64(dstd::Vector<std::int64_t>(RIGHTS, 0).data(),
                             RIGHTS),
            row_numbers(RIGHTS, 0));
        const LazyFrame plan =
            LazyFrame::scan(dstd::make_shared<PartsWithIds>(
                                std::move(left), dstd::Vector<std::int64_t>{7}))
                .memory_budget(32 << 20)
                .join(right.lazy(), {"k"}, JoinHow::Outer);
        CHECK(test_types::morsels(plan).size() > 2);
        // This fold reads the row ids of the pieces.
        const auto state = dftu_utils_test::ok(
            default_runtime()
                .submit(plan.collect_group_state(
                    {"g"}, {GroupAgg{Agg::First, "r", "first"},
                            GroupAgg{Agg::Last, "r", "last"}}))
                .get());
        CHECK(rows_of(agg_finalize(*state, "g")) ==
              dstd::Vector<dstd::String>{"0,0,499999,"});
    }

    TEST_CASE("nest lists in right order that do not all fit are cut") {
        // The lists are right rows 0, 1, 2 ... in order until the last left
        // row lists the first key again, so no output can share them.
        constexpr std::int64_t KEYS = 40;
        dstd::Vector<std::int64_t> lk;
        dstd::Vector<std::int64_t> rk;
        for (std::int64_t k = 0; k < KEYS; ++k) {
            lk.push_back(k);
            for (int i = 0; i < 3; ++i) rk.push_back(k);
        }
        lk.push_back(0);
        const auto lefts = static_cast<std::int64_t>(lk.size());
        const auto rights = static_cast<std::int64_t>(rk.size());
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(lk.data(), lefts));
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_i64(rk.data(), rights),
                              row_numbers(rights, 0));
        HashJoin once = make_join(right, JoinHow::Nest);
        dstd::Vector<DataFrame> whole;
        whole.push_back(dftu_utils_test::ok(once.probe(left)));
        // 18 bytes a right row, so ten lists of three rows.
        HashJoin join = make_join(right, JoinHow::Nest);
        const auto cut = probe_in_parts(join, left, 540);
        CHECK(texts_of(cut) == texts_of(whole));
        CHECK(most_rows(cut) == 10);
        // With no such left row the lists are the right side, which is shared.
        HashJoin shared = make_join(right, JoinHow::Nest);
        CHECK(probe_in_parts(shared, left.slice(0, KEYS), 1000).size() == 1);
    }

    TEST_CASE("a null fixed-size list counts the child rows it fills") {
        constexpr std::size_t WIDTH = 1024;
        const dstd::Vector<std::int64_t> zeros[] = {
            dstd::Vector<std::int64_t>(WIDTH, 0)};
        const std::int64_t other = 9;
        const DataFrame right =
            test_types::frame({"k", "f"}, Series::flat_i64(&other, 1),
                              test_types::make_fixed_size_list_i64(zeros));
        const DataFrame left = test_types::frame({"k"}, row_numbers(8, 0));
        for (const JoinHow how : {JoinHow::Left, JoinHow::Lookup}) {
            CAPTURE(static_cast<int>(how));
            HashJoin join = make_join(right, how);
            CHECK(most_rows(probe_in_parts(join, left, 4096)) == 1);
            // A null list holds 1024 values with a validity bit and an index.
            HashJoin more = make_join(right, how);
            CHECK(most_rows(probe_in_parts(more, left, 4 * WIDTH * 17)) == 3);
        }
    }

    TEST_CASE(
        "rows keep the order of the stream when some morsels have no id") {
        const auto part = [](std::int64_t k) {
            return test_types::frame({"k"}, row_numbers(1, k));
        };
        // Key 1 meets one right row, or two so that its morsel grows.
        const std::int64_t rk[] = {1, 1, 2, 3, 4};
        const std::int64_t same[] = {0, 0, 0, 0, 0};
        const auto check = [&](std::int64_t twice, JoinHow how) {
            // An outer join gives the right row of key 4 after every left row.
            const std::int64_t rows = 3 + twice + (how == JoinHow::Outer);
            const DataFrame right = test_types::frame(
                {"k", "g"}, Series::flat_i64(rk + 1 - twice, rows),
                Series::flat_i64(same, rows));
            for (const dstd::Vector<std::int64_t>& ids :
                 {dstd::Vector<std::int64_t>{100, -1, -1},
                  dstd::Vector<std::int64_t>{100, -1, 200},
                  dstd::Vector<std::int64_t>{100, 101, -1},
                  dstd::Vector<std::int64_t>{-1, 0, 1},
                  dstd::Vector<std::int64_t>{-1, -1, 0}}) {
                CAPTURE(twice);
                CAPTURE(ids[0]);
                CAPTURE(ids[1]);
                CAPTURE(ids[2]);
                dstd::Vector<DataFrame> parts;
                for (std::int64_t k = 1; k <= 3; ++k) parts.push_back(part(k));
                const DataFrame f = collected(
                    LazyFrame::scan(
                        dstd::make_shared<PartsWithIds>(std::move(parts), ids))
                        .join(right.lazy(), {"k"}, how)
                        .group_by("g", {GroupAgg{Agg::First, "k", "first"},
                                        GroupAgg{Agg::Last, "k", "last"}}));
                CHECK(rows_of(f) ==
                      dstd::Vector<dstd::String>{
                          how == JoinHow::Outer ? "0,1,4," : "0,1,3,"});
            }
        };
        for (const std::int64_t twice : {0, 1})
            for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer})
                check(twice, how);
    }

    TEST_CASE("parts 3, 1, 2 of a join give first 1 and last 3") {
        const std::int64_t rk[] = {1, 1, 2, 2, 3, 3};
        const std::int64_t same[] = {0, 0, 0, 0, 0, 0};
        const DataFrame right = test_types::frame(
            {"k", "g"}, Series::flat_i64(rk, 6), Series::flat_i64(same, 6));
        dstd::Vector<DataFrame> parts;
        for (const std::int64_t k : {3, 1, 2})
            parts.push_back(test_types::frame({"k"}, row_numbers(1, k)));
        const DataFrame f =
            collected(LazyFrame::scan(dstd::make_shared<PartsWithIds>(
                                          std::move(parts),
                                          dstd::Vector<std::int64_t>{2, 0, 1}))
                          .join(right.lazy(), {"k"})
                          .group_by("g", {GroupAgg{Agg::First, "k", "first"},
                                          GroupAgg{Agg::Last, "k", "last"}}));
        CHECK(rows_of(f) == dstd::Vector<dstd::String>{"0,1,3,"});
    }

    TEST_CASE("a group by after a join picks rows by their place") {
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
              JoinHow::Cross, JoinHow::Semi, JoinHow::Anti, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            const bool pairs = how != JoinHow::Semi && how != JoinHow::Anti &&
                               how != JoinHow::Nest;
            dstd::Vector<GroupAgg> aggs{
                GroupAgg{Agg::First, "l", "first_l"},
                GroupAgg{Agg::Last, "l", "last_l"},
                GroupAgg{Agg::ArgMaxPos, "l", "at"},
                GroupAgg{Agg::ArgMax, "l", "tie", 0, "g"}};
            if (pairs)
                for (const auto& [op, out] :
                     {dstd::Pair<Agg, dstd::String>{Agg::First, "first_r"},
                      dstd::Pair<Agg, dstd::String>{Agg::Last, "last_r"}})
                    aggs.push_back(GroupAgg{op, "r", out});
            const JoinSides sides;
            const std::uint64_t blocks = grace_join_blocks();
            const std::uint64_t spooled = cross_join_spooled_rows();
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return l.join(std::move(r), join_keys(how), how)
                    .group_by("g", aggs)
                    .sort_by("g");
            });
            CHECK((how == JoinHow::Cross ? cross_join_spooled_rows() > spooled
                                         : grace_join_blocks() > blocks));
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("groups of a spilled join that spill keep the source order") {
        // Group 0 has most of the rows, and each value repeats, so a tie or a
        // first row shows the order.
        JoinSides sides;
        sides.left = placed_rows(600, "g", "l", [](std::int64_t i) {
            return i % 3 ? 3 : i * 7 % 41;
        });
        sides.right = placed_rows(200, "h", "r", [](std::int64_t i) {
            return i % 4 ? i * 5 % 19 * 2 : 3;
        });
        dstd::Vector<std::int64_t> group, tie;
        dstd::Vector<double> x;
        test_types::Cells t;
        for (std::int64_t i = 0; i < 600; ++i) {
            t.push_back(i % 9 ? test_types::S{dstd::fmt<"a text of row {}">(i)}
                              : test_types::S{});
            group.push_back(i % 5 ? 0 : i % 7);
            tie.push_back(i * 3 % 4);
            x.push_back(static_cast<double>(i * 7919 % 601) / 4.0);
        }
        sides.left.columns[1] = Series::flat_i64(group.data(), 600);
        for (auto& [name, column] :
             {dstd::Pair<dstd::StringView, Series>{
                  "tie", Series::flat_i64(tie.data(), 600)},
              dstd::Pair<dstd::StringView, Series>{
                  "x", Series::flat_f64(x.data(), 600)},
              dstd::Pair<dstd::StringView, Series>{
                  "t",
                  test_types::make_joined_views<TypeId::LargeString>(t)}}) {
            sides.left.names.emplace_back(name);
            sides.left.columns.push_back(column.share());
        }
        const dstd::Vector<GroupAgg> aggs{
            GroupAgg{Agg::First, "l", "first_l"},
            GroupAgg{Agg::Last, "l", "last_l"},
            GroupAgg{Agg::First, "r", "first_r"},
            GroupAgg{Agg::Last, "r", "last_r"},
            GroupAgg{Agg::ArgMin, "l", "low_l", 0, "tie"},
            GroupAgg{Agg::ArgMax, "r", "high_r", 0, "tie"},
            GroupAgg{Agg::First, "t", "first_t"},
            GroupAgg{Agg::ArgMax, "t", "high_t", 0, "tie"},
            GroupAgg{Agg::Quantile, "x", "median", 0.5},
            GroupAgg{Agg::Quantile, "x", "high", 0.9}};
        const auto plan = [&](LazyFrame l, LazyFrame r, JoinHow how) {
            return l.join(std::move(r), {"k"}, how)
                .group_by("g", aggs)
                .sort_by("g");
        };
        auto& probe = ops::group_by_probe();
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            CAPTURE(static_cast<int>(how));
            const DataFrame whole = collected(
                plan(sides.left.lazy().memory_budget(memory::NO_SPILL_BUDGET),
                     sides.right.lazy(), how));
            const auto want = texts_of({&whole, 1});
            const auto check = [&](std::uint64_t budget) {
                CAPTURE(budget);
                const std::uint64_t state_count = probe.states_written;
                const std::uint64_t block_count = grace_join_blocks();
                const std::uint64_t disk_part_count =
                    g_grace_disk_part_count.load();
                const DataFrame got = collected(
                    plan(out_of_order(sides.left, 25).memory_budget(budget),
                         out_of_order(sides.right, 16), how));
                CHECK(texts_of({&got, 1}) == want);
                CHECK(probe.states_written > state_count);
                CHECK(grace_join_blocks() > block_count);
                CHECK(g_grace_disk_part_count.load() > disk_part_count);
            };
            // The large group is cut in slices, whose values are sorted on
            // disk where a part takes no split.
            const std::uint64_t slice_count = probe.sliced_groups;
            {
                const CapGuard cap(asked_cap(512 * MIB));
                check(2048);
            }
            CHECK(probe.sliced_groups > slice_count);
            const std::uint64_t run_count = probe.sorted_runs;
            {
                const SortedParts sorted;
                check(2048);
            }
            CHECK(probe.sorted_runs > run_count);
        }
    }
#endif

    TEST_CASE("first and last alone ask a scan for its order after a join") {
        const auto asks = [](JoinHow how, Agg op) {
            const JoinSides sides;
            (void)collected(sides.l(false)
                                .join(sides.r(false), join_keys(how), how)
                                .group_by("g", {GroupAgg{op, "l", "out"}}));
            return dstd::Pair<int, int>{*sides.left_ordered,
                                        *sides.right_ordered};
        };
        using Asked = dstd::Pair<int, int>;
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Left, JoinHow::Right,
                                  JoinHow::Outer, JoinHow::Cross}) {
            CAPTURE(static_cast<int>(how));
            CHECK(asks(how, Agg::First) == Asked{1, 1});
            CHECK(asks(how, Agg::Last) == Asked{1, 1});
            CHECK(asks(how, Agg::Sum) == Asked{0, 0});
        }
        // Each left row gives at most one row, so the row ids stay right.
        for (const JoinHow how : {JoinHow::Semi, JoinHow::Anti}) {
            CAPTURE(static_cast<int>(how));
            CHECK(asks(how, Agg::First) == Asked{0, 0});
        }
        CHECK(asks(JoinHow::Nest, Agg::First) == Asked{0, 1});
        // The list of a row holds the right rows in order, whoever reads it.
        CHECK(asks(JoinHow::Nest, Agg::Sum) == Asked{0, 1});
        const JoinSides sides;
        (void)collected(
            sides.l(false)
                .join(sides.r(false).select({"k"}), {"k"}, JoinHow::Lookup)
                .head(3));
        CHECK(*sides.left_ordered == 1);
        // Duplicates that compare equal can still differ, such as 0.0 and -0.0.
        CHECK(*sides.right_ordered == 1);
        // A group-by without keys has one row, so its place says nothing.
        const JoinSides whole;
        (void)collected(whole.l(false)
                            .join(whole.r(false), {"k"})
                            .group_by(dstd::Vector<dstd::String>{},
                                      {GroupAgg{Agg::Sum, "l", "out"}})
                            .head(1));
        CHECK(*whole.left_ordered == 0);
    }

    TEST_CASE("a head, a tail and a slice after a join take the same rows") {
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
              JoinHow::Cross, JoinHow::Semi, JoinHow::Anti}) {
            CAPTURE(static_cast<int>(how));
            const JoinSides sides;
            const auto joined = [&](LazyFrame l, LazyFrame r) {
                return l.join(std::move(r), join_keys(how), how);
            };
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return joined(std::move(l), std::move(r)).head(7);
            });
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return joined(std::move(l), std::move(r)).tail(7);
            });
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return joined(std::move(l), std::move(r)).slice(3, 5);
            });
        }
    }

    TEST_CASE("a head reads the groups of a join in their first order") {
        const JoinSides sides;
        for (const std::size_t threads : {1, 8}) {
            dftracer::utils::Runtime rt(threads);
            const auto groups = [&](bool by_place, std::uint64_t budget) {
                const DataFrame out = dftu_utils_test::ok(
                    rt.submit(sides.l(by_place)
                                  .memory_budget(budget)
                                  .join(sides.r(by_place), {"k"})
                                  .group_by("l", {GroupAgg{Agg::Sum, "r", "s"}})
                                  .head(3)
                                  .collect(1000))
                        .get());
                return texts_of({&out, 1});
            };
            const auto want =
                groups(true, dftracer::utils::memory::NO_SPILL_BUDGET);
            CHECK(groups(false, dftracer::utils::memory::NO_SPILL_BUDGET) ==
                  want);
            CHECK(groups(false, 0) == want);
        }
    }

    TEST_CASE("a reader of groups by place gets them in their first order") {
        const JoinSides sides;
        using Step = LazyFrame (*)(const LazyFrame&);
        // No group-by here spills: the groups of one that does have no order.
        const auto check = [&](dstd::StringView what, Step step) {
            CAPTURE(what);
            const auto rows = [&](dftracer::utils::Runtime& rt,
                                  LazyFrame input) {
                const LazyFrame groups =
                    std::move(input)
                        .memory_budget(dftracer::utils::memory::NO_SPILL_BUDGET)
                        .group_by("k", {GroupAgg{Agg::Sum, "l", "s"}});
                const DataFrame out = dftu_utils_test::ok(
                    rt.submit(step(groups).collect(1000)).get());
                return texts_of({&out, 1});
            };
            for (const std::size_t threads : {1, 8}) {
                CAPTURE(threads);
                dftracer::utils::Runtime rt(threads);
                const auto want = rows(rt, sides.l(true));
                REQUIRE_FALSE(want.empty());
                CHECK(rows(rt, sides.l(false)) == want);
                CHECK(rows(rt, sides.l(false).drop_nulls()) == want);
                const auto semi = [&](bool by_place) {
                    return rows(rt,
                                sides.l(by_place).join(sides.r(by_place), {"k"},
                                                       JoinHow::Semi));
                };
                CHECK(semi(false) == semi(true));
            }
        };
        check("head", [](const LazyFrame& f) { return f.head(3); });
        check("tail", [](const LazyFrame& f) { return f.tail(3); });
        check("slice", [](const LazyFrame& f) { return f.slice(2, 4); });
        check("take", [](const LazyFrame& f) { return f.take({4, 0}); });
        check("reverse", [](const LazyFrame& f) { return f.reverse(); });
        check("row index", [](const LazyFrame& f) {
            return f.with_row_index("i").sort_by("k");
        });
        check("filter and head", [](const LazyFrame& f) {
            return f
                .filter(dftracer::utils::dataframe::col(0) > std::int64_t{4})
                .head(3);
        });
        check("first of the groups", [](const LazyFrame& f) {
            return f
                .with_column("p",
                             dftracer::utils::dataframe::lit(std::int64_t{1}))
                .group_by("p", {GroupAgg{Agg::First, "k", "first"},
                                GroupAgg{Agg::Last, "k", "last"}});
        });
    }

    TEST_CASE("groups folded on many threads keep their first order") {
        constexpr std::int64_t ROWS = 60000;
        const DataFrame rows = placed_rows(
            ROWS, "g", "l", [](std::int64_t i) { return i * 7919 % 5003; });
        const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "l", "s"}};
        const DataFrame want =
            dftu_utils_test::ok(rows.group_by("k", aggs)).slice(0, 4000);
        dftracer::utils::Runtime rt(8);
        const DataFrame got = dftu_utils_test::ok(
            rt.submit(
                  out_of_order(rows, 512)
                      .memory_budget(dftracer::utils::memory::NO_SPILL_BUDGET)
                      .group_by("k", aggs)
                      .head(4000)
                      .collect(1000))
                .get());
        CHECK(texts_of({&got, 1}) == texts_of({&want, 1}));
    }

    TEST_CASE("the list of a nest join holds the right rows in order") {
        const JoinSides sides;
        const std::uint64_t blocks = grace_join_blocks();
        check_by_place(sides, [](LazyFrame l, LazyFrame r) {
            return l.join(std::move(r), {"k"}, JoinHow::Nest).sort_by("l");
        });
        CHECK(grace_join_blocks() > blocks);
        // The right plan is a join that spills.
        check_by_place(sides, [](LazyFrame l, LazyFrame r) {
            const LazyFrame other = l.select({"k"});
            return l.join(r.join(other, {"k"}), {"k"}, JoinHow::Nest)
                .sort_by("l");
        });
    }

    TEST_CASE("a node reads its input in source order") {
        REQUIRE(register_node("test.rising", dstd::make_shared<RisingNode>()));
        const JoinSides sides;
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.op("test.rising", OpArgs()).sort_by("l");
        });
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.op("test.rising", OpArgs())
                .group_by("g", {GroupAgg{Agg::Sum, "l", "s"}})
                .sort_by("g");
        });
        CHECK(unregister_node("test.rising"));
    }

    TEST_CASE("the ops that make new rows keep the place of the old ones") {
        const JoinSides sides;
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.unpivot({"g"}, {"k", "l"})
                .group_by("g", {GroupAgg{Agg::First, "value", "first"},
                                GroupAgg{Agg::Last, "value", "last"}})
                .sort_by("g");
        });
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.unpivot({"g"}, {"l"}).head(7);
        });
        // A slice of columns that the data names needs its whole input.
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.memory_budget(dftracer::utils::memory::NO_SPILL_BUDGET)
                .to_dummies("g")
                .head(7);
        });
        using Step = LazyFrame (*)(const LazyFrame&);
        for (const Step step :
             {Step{[](const LazyFrame& f) { return f.explode("r"); }},
              Step{[](const LazyFrame& f) { return f.unnest("r"); }}})
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return step(l.join(r.select({"k", "r"}), {"k"}, JoinHow::Nest,
                                   "r"))
                    .head(9);
            });
    }

    TEST_CASE("an op whose rows have a set order asks a scan for none") {
        using Step = LazyFrame (*)(const LazyFrame&);
        const auto asked = [](dstd::StringView what, Step step) {
            CAPTURE(what);
            const JoinSides sides;
            (void)collected(step(sides.l(false)).head(3));
            CHECK(*sides.left_ordered == 0);
        };
        asked("sort", [](const LazyFrame& f) { return f.sort_by("l"); });
        asked("topk", [](const LazyFrame& f) { return f.topk("l", 5); });
        asked("describe", [](const LazyFrame& f) { return f.describe(); });
        asked("null count", [](const LazyFrame& f) { return f.null_count(); });
        asked("a pivot of sums",
              [](const LazyFrame& f) { return f.pivot("k", "g", "l", "sum"); });
        asked("sorted groups", [](const LazyFrame& f) {
            return f.group_by("k", {GroupAgg{Agg::Sum, "l", "s"}}).sort_by("k");
        });
    }

    TEST_CASE("a pivot of sums has the order of its index") {
        const JoinSides sides;
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.memory_budget(dftracer::utils::memory::NO_SPILL_BUDGET)
                .pivot("k", "g", "l", "sum")
                .head(6);
        });
    }

    TEST_CASE(
        "a spilled join in order keeps columns named as its row numbers") {
        const JoinSides sides;
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            CAPTURE(static_cast<int>(how));
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return l
                    .rename_columns({"l", "g"},
                                    {"__join_right_row", "__join_left_row"})
                    .join(r.rename_columns({"r", "h"}, {"__join_right_row",
                                                        "__join_left_row"}),
                          {"k"}, how)
                    .head(9);
            });
        }
    }

    TEST_CASE("a spilled join keeps the stream order of parts with mixed ids") {
        const JoinSides sides;
        const auto one = [&] {
            dstd::Vector<DataFrame> parts;
            parts.push_back(sides.left.slice(0, 1));
            parts.push_back(sides.left.slice(1, 20));
            return LazyFrame::scan(dstd::make_shared<PartsWithIds>(
                std::move(parts), dstd::Vector<std::int64_t>{100, -1}));
        };
        const auto left = [&] { return one().concat(one()); };
        const auto same = [&](auto plan) {
            const auto taken = [&](std::uint64_t budget) {
                const DataFrame out = collected(
                    plan(left().memory_budget(budget), sides.r(true)));
                return texts_of({&out, 1});
            };
            CHECK(taken(SPILLING_BUDGET) ==
                  taken(dftracer::utils::memory::NO_SPILL_BUDGET));
        };
        for (const LazyFrame& rows : {one(), left()}) {
            const DataFrame ends = collected(
                rows.with_column(
                        "p", dftracer::utils::dataframe::lit(std::int64_t{1}))
                    .group_by("p", {GroupAgg{Agg::First, "l", "first"},
                                    GroupAgg{Agg::Last, "l", "last"}}));
            CHECK(texts_of({&ends, 1}) ==
                  dstd::Vector<dstd::String>{"1|0|20|"});
        }
        same([](LazyFrame l, LazyFrame r) {
            return l.join(std::move(r), {"k"}, JoinHow::Semi).head(4);
        });
        same([](LazyFrame l, LazyFrame r) {
            return l.join(std::move(r), {"k"})
                .group_by("h", {GroupAgg{Agg::First, "l", "first"},
                                GroupAgg{Agg::Last, "l", "last"}})
                .sort_by("h");
        });
    }

    TEST_CASE(
        "each op that reads rows by their number reads the source order") {
        const JoinSides sides;
        // Every second row.
        const dstd::Vector<std::uint8_t> bits(JoinSides::LEFTS / 8, 0xAA);
        using Step = LazyFrame (*)(const LazyFrame&);
        const auto check = [&](dstd::StringView what, Step step) {
            CAPTURE(what);
            check_by_place(sides,
                           [&](LazyFrame l, LazyFrame) { return step(l); });
            // Each left row meets one right row, so the join adds none but the
            // plan cannot know.
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return step(l.join(r.select({"k"}).unique({"k"}), {"k"},
                                   JoinHow::Left));
            });
        };
        check("take", [](const LazyFrame& f) { return f.take({5, 0, 33}); });
        check("reverse", [](const LazyFrame& f) { return f.reverse(); });
        check("sample", [](const LazyFrame& f) { return f.sample(7, 3); });
        check("row index", [](const LazyFrame& f) {
            return f.with_row_index("i").sort_by("l");
        });
        check("pivot",
              [](const LazyFrame& f) { return f.pivot("g", "k", "l"); });
        check("time window", [](const LazyFrame& f) {
            return f.group_by_dynamic("l", 10, 10,
                                      {GroupAgg{Agg::First, "k", "first"},
                                       GroupAgg{Agg::Sum, "k", "sum"}});
        });
        // `g` holds 5 values, so each has many rows with equal times or keys.
        using dftracer::utils::dataframe::AsofDirection;
        check("the right row of an as-of join", [](const LazyFrame& f) {
            return f.select({"g"}).unique({"g"}).asof(f, "g", {},
                                                      AsofDirection::Backward);
        });
        check("the left rows of an as-of join", [](const LazyFrame& f) {
            return f.asof(f.select({"g"}).unique({"g"}), "g", {},
                          AsofDirection::Backward);
        });
        check("an interval join", [](const LazyFrame& f) {
            return f
                .filter(dftracer::utils::dataframe::col(2) < std::int64_t{20})
                .interval(
                    f.rename_columns({"g", "k", "l"}, {"lo", "k2", "l2"})
                        .with_column("hi", dftracer::utils::dataframe::col(1)),
                    "g", "lo", "hi", {});
        });
        // Of the first 30 keys, 7 are there twice.
        check("a mask of the rows that are there twice",
              [](const LazyFrame& f) {
                  return f
                      .filter(dftracer::utils::dataframe::col(2) <
                              std::int64_t{30})
                      .select({"k"})
                      .is_duplicated();
              });
        check("a window with order keys", [](const LazyFrame& f) {
            const char* order[] = {"g"};
            dftu_window_spec number{};
            number.func = DFTU_WINDOW_ROW_NUMBER;
            number.out = "n";
            dftracer::utils::dataframe::OpArgs args;
            args.strlist(1, {}).strlist(2, {order, 1}).winlist(3, {&number, 1});
            dstd::Vector<dstd::String> names = f.schema();
            names.emplace_back("n");
            return f.frame_op("dftu.frame.window", args, {}, std::move(names))
                .sort_by("l");
        });
        check("the position of a pivot's largest value",
              [](const LazyFrame& f) {
                  return f
                      .with_column(
                          "p", dftracer::utils::dataframe::lit(std::int64_t{1}))
                      .pivot("g", "p", "l", "arg_max");
              });
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.filter_mask(
                Series::flat(TypeId::Bool, bits.data(), JoinSides::LEFTS));
        });
    }

    TEST_CASE("a step that waits for its frame gets it in source order") {
        // The frame has to fit the budget, so only the scan is out of order.
        const JoinSides sides;
        const auto first_rows = [](const LazyFrame& f) {
            return dftracer::utils::dataframe::defer_frame(
                f, "first rows", [](DataFrame d) -> dstd::Result<DataFrame> {
                    return d.slice(0, 5);
                });
        };
        const auto keys = [&] {
            return sides.l(true).unique({"g"}).select({"g"});
        };
        const auto check = [&](auto plan) {
            const DataFrame whole = collected(plan(sides.l(true)));
            const DataFrame got = collected(plan(sides.l(false)));
            CHECK(whole.num_rows() == 5);
            CHECK(texts_of({&got, 1}) == texts_of({&whole, 1}));
        };
        check([&](LazyFrame l) { return first_rows(l); });
        check([&](LazyFrame l) {
            return keys().join(first_rows(l), {"g"}).sort_by("l");
        });
        check([&](LazyFrame l) {
            return keys().asof(
                first_rows(l), "g", {},
                dftracer::utils::dataframe::AsofDirection::Backward);
        });
    }

    TEST_CASE("a unique before a join keeps the first rows of the source") {
        const JoinSides sides;
        check_by_place(sides, [](LazyFrame l, LazyFrame) {
            return l.unique({"g"}).sort_by("g");
        });
        check_by_place(sides, [](LazyFrame l, LazyFrame r) {
            return l.unique({"k"}).join(std::move(r), {"k"}).head(5);
        });
    }

    TEST_CASE("a spilled join in order keeps a column that its suffix names") {
        const JoinSides sides;
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer})
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return l.rename_columns({"l"}, {"__join_left"})
                    .join(r.rename_columns({"r"}, {"__join_left"}), {"k"}, how,
                          "_row")
                    .head(9);
            });
        check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
            return l.join(std::move(r), {"k"}, JoinHow::Nest, "__join_left_row")
                .select({"k", "l"})
                .head(9);
        });
    }

    TEST_CASE("the first rows of each group after a join keep their place") {
        const JoinSides sides;
        check_by_place(sides, [](LazyFrame l, LazyFrame r) {
            return l.join(std::move(r), {"k"}).head_by({"g"}, 3);
        });
        using Grouped = dstd::Result<LazyFrame> (*)(const LazyGroupBy&);
        for (const Grouped pick :
             {Grouped{[](const LazyGroupBy& g) { return g.head(3); }},
              Grouped{[](const LazyGroupBy& g) { return g.tail(3); }},
              Grouped{[](const LazyGroupBy& g) { return g.nth(2); }},
              Grouped{[](const LazyGroupBy& g) { return g.cumcount(); }}})
            check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
                return dftu_utils_test::ok(
                    pick(l.join(std::move(r), {"k"}).group_by({"g"})));
            });
    }

    TEST_CASE("first and last read through two joins and a concat") {
        const JoinSides sides;
        const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::First, "l", "first_l"},
                                          GroupAgg{Agg::Last, "l", "last_l"},
                                          GroupAgg{Agg::First, "r", "first_r"},
                                          GroupAgg{Agg::Last, "r", "last_r"}};
        check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
            const LazyFrame other = r.select({"k"});
            return l.join(std::move(r), {"k"})
                .join(other, {"k"}, JoinHow::Left)
                .group_by("g", aggs)
                .sort_by("g");
        });
        check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
            const LazyFrame small = r.head_by({"k"}, 1);
            return l.join(std::move(r).join(small.select({"k"}), {"k"}), {"k"})
                .group_by("g", aggs)
                .sort_by("g");
        });
        // The join is in the plan the concat reads.
        check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
            const LazyFrame joined = l.join(std::move(r), {"k"});
            return joined.head(1).concat(joined).group_by("g", aggs).sort_by(
                "g");
        });
    }

    TEST_CASE("a group by reads its rows by place through ops that keep them") {
        const JoinSides sides;
        const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::First, "l", "first"},
                                          GroupAgg{Agg::Last, "l", "last"},
                                          GroupAgg{Agg::ArgMaxPos, "l", "at"}};
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.drop_nulls().group_by("g", aggs).sort_by("g");
        });
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.drop_nans().group_by("g", aggs).sort_by("g");
        });
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.fill_null(std::int64_t{0})
                .fill_nan(0.0)
                .group_by("g", aggs)
                .sort_by("g");
        });
        OpArgs args;
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        args.str(1, "k")
            .str(2, "dftu.series.add_scalar")
            .str(3, "")
            .scalar(4, zero)
            .scalar(5, zero)
            .str(6, "");
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.frame_op("dftu.frame.column_op", args, {}, l.schema())
                .group_by("g", {aggs[0], aggs[1]})
                .sort_by("g");
        });
        check_by_place(sides, [&](LazyFrame l, LazyFrame) {
            return l.concat(l).group_by("g", aggs).sort_by("g");
        });
        const auto seen = dstd::make_shared<dataframe::detail::Tap>();
        seen->open = [] { return dataframe::detail::TapRun{}; };
        check_by_place(sides, [&](LazyFrame l, LazyFrame r) {
            return dataframe::detail::tap(l.join(r, {"k"}), seen)
                .group_by("g", {aggs[0], aggs[1]})
                .sort_by("g");
        });
    }

    TEST_CASE("a group state of a spilled join picks rows by their place") {
        for (const JoinHow how : {JoinHow::Semi, JoinHow::Inner}) {
            CAPTURE(static_cast<int>(how));
            const JoinSides sides;
            const auto state_of = [&](bool by_place, std::uint64_t budget) {
                const auto state = dftu_utils_test::ok(
                    default_runtime()
                        .submit(sides.l(by_place)
                                    .memory_budget(budget)
                                    .join(sides.r(by_place), {"k"}, how)
                                    .collect_group_state(
                                        {"g"},
                                        {GroupAgg{Agg::First, "l", "first"},
                                         GroupAgg{Agg::Last, "l", "last"}},
                                        {}, {}, 1000))
                        .get());
                return rows_of(agg_finalize(*state, "g"));
            };
            const std::uint64_t blocks = grace_join_blocks();
            CHECK(state_of(false, SPILLING_BUDGET) ==
                  state_of(true, dftracer::utils::memory::NO_SPILL_BUDGET));
            CHECK(grace_join_blocks() > blocks);
        }
    }

    TEST_CASE("a spilled join with undeclared columns keeps its place too") {
        // Key 3 of the right side outgrows the budget alone.
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < 12; ++i) keys.push_back(i % 2 ? 3 : i);
        dstd::Vector<DataFrame> parts;
        for (int p = 0; p < 6; ++p)
            parts.push_back(test_types::frame({"k", p % 2 ? "y" : "x"},
                                              Series::flat_i64(keys.data(), 12),
                                              row_numbers(12, 100 * p)));
        const LazyFrame right = LazyFrame::scan(
            dstd::make_shared<UndeclaredParts>(std::move(parts)));
        const DataFrame left = test_types::frame({"k"}, row_numbers(15, 0));
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Left, JoinHow::Outer}) {
            CAPTURE(static_cast<int>(how));
            const auto part = [&](std::uint64_t budget) {
                return collected(left.lazy()
                                     .memory_budget(budget)
                                     .join(right, {"k"}, how)
                                     .slice(5, 40));
            };
            const std::uint64_t blocks = grace_join_blocks();
            const DataFrame got = part(SPILLING_BUDGET);
            CHECK(grace_join_blocks() > blocks);
            const DataFrame want =
                part(dftracer::utils::memory::NO_SPILL_BUDGET);
            CHECK(got.names == want.names);
            CHECK(texts_of({&got, 1}) == texts_of({&want, 1}));
        }
    }

    TEST_CASE("the left rows of a chunk are sized once") {
        const DataFrame left = wide_rows(4, 1, 0, 4096, "lt");
        const DataFrame right = wide_rows(4, 1, 0, 1, "rt");
        HashJoin join = make_join(right, JoinHow::Inner);
        ProbePlace at;
        CHECK(dftu_utils_test::ok(join.probe_some(left, at, 1000)).num_rows() ==
              1);
        REQUIRE(at.kept.widest.has_value());
        // A probe that reads the kept size lets both pairs through.
        at.kept.widest = 1;
        CHECK(dftu_utils_test::ok(join.probe_some(left, at, 1000)).num_rows() ==
              2);
        while (at.left < left.num_rows())
            (void)dftu_utils_test::ok(join.probe_some(left, at, 1 << 20));
        // Nothing of the chunk stays alive once it is through.
        CHECK(at.kept.keys.columns.empty());
    }

    TEST_CASE("left rows join the same after some of another key type") {
        const double floats[] = {3, 20};
        const DataFrame ints = test_types::frame(
            {"lk", "lv"}, row_numbers(3, 7), row_numbers(3, 0));
        const DataFrame others = test_types::frame(
            {"lk", "lv"}, Series::flat_f64(floats, 2), row_numbers(2, 0));
        for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            HashJoin join = dftu_utils_test::ok(HashJoin::make(
                test_types::frame({"rk", "rv"}, row_numbers(9, 0),
                                  row_numbers(9, 5)),
                {"lk"}, {"rk"}, how, "m"));
            const auto rows = [&] {
                const DataFrame out = dftu_utils_test::ok(join.probe(ints));
                return how == JoinHow::Nest ? nest_rows_of(out) : rows_of(out);
            };
            const auto before = rows();
            CHECK(before.size() == 3);
            const DataFrame out = dftu_utils_test::ok(join.probe(others));
            CHECK(out.num_rows() == 2);
            CHECK(rows() == before);
        }
    }

    TEST_CASE("half precision keys match by value") {
        const double at[] = {0.5, 2, 30};
        const std::int64_t twos[] = {2, 3, 30};
        const Series wide = Series::flat_f64(at, 3);
        const Series half = wide.cast(TypeId::Float16);
        for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            HashJoin join = dftu_utils_test::ok(
                HashJoin::make(test_types::frame({"rk", "rv"}, half.share(),
                                                 row_numbers(3, 5)),
                               {"lk"}, {"rk"}, how, "m"));
            const auto matched = [&](const Series& key) {
                const DataFrame out =
                    dftu_utils_test::ok(join.probe(test_types::frame(
                        {"lk", "lv"}, key.share(), row_numbers(3, 0))));
                const Series v = out.columns.back().materialize();
                if (how == JoinHow::Nest) return v.child(0).length();
                return v.length() - v.null_count();
            };
            CHECK(matched(half) == 3);
            CHECK(matched(wide) == 3);
            CHECK(matched(Series::flat_i64(twos, 3)) == 2);
        }
    }

    TEST_CASE("left rows of a key type with no value key keep their matches") {
        const std::int64_t at[] = {10, 20, 30};
        const DataFrame ints = test_types::frame(
            {"lk", "lv"}, row_numbers(2, 10), row_numbers(2, 0));
        const Series keys[] = {
            test_types::make_timestamp(at),
            test_types::make_string({"1", "[1,2]", "1.0"}).as_json()};
        for (const Series& key : keys) {
            CAPTURE(static_cast<int>(key.type()));
            const DataFrame left =
                test_types::frame({"lk", "lv"}, key.share(), row_numbers(3, 0));
            for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
                CAPTURE(static_cast<int>(how));
                HashJoin join = dftu_utils_test::ok(
                    HashJoin::make(test_types::frame({"rk", "rv"}, key.share(),
                                                     row_numbers(3, 5)),
                                   {"lk"}, {"rk"}, how, "m"));
                // The right value of each left row.
                const auto values = [&] {
                    const DataFrame out = dftu_utils_test::ok(join.probe(left));
                    Series v = out.columns.back().materialize();
                    if (how == JoinHow::Nest)
                        v = v.child(0).child(1).materialize();
                    const std::int64_t* data = v.data<std::int64_t>();
                    return dstd::Vector<std::int64_t>(data, data + v.length());
                };
                const dstd::Vector<std::int64_t> all{5, 6, 7};
                CHECK(values() == all);
                CHECK(dftu_utils_test::ok(join.probe(ints)).num_rows() == 2);
                CHECK(values() == all);
            }
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a side that is shared asks for no room") {
        // The one value is twice the room, and no copy of it is made.
        constexpr std::size_t VALUE = 16 << 20;
        const DataFrame one = wide_rows(1, 1, 1, 8, "lt");
        const DataFrame text = wide_rows(1, 1, 1, VALUE, "rt");
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Lookup, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            HashJoin join = make_join(text, how);
            const cap_wait::CapRoom cap(VALUE / 2);
            ProbePlace at;
            const auto out = join.probe_some(one, at, 1 << 20);
            CHECK(out.has_value());
            CHECK(at.left == 1);
        }
        // Two left rows would copy the value twice, and one shares it. The
        // first left row meets no match, so the left side is never whole.
        const std::int64_t keys[] = {5, 1, 1};
        const DataFrame some =
            test_types::frame({"k"}, Series::flat_i64(keys, 3));
        HashJoin join = make_join(text, JoinHow::Inner);
        const cap_wait::CapRoom cap(VALUE / 2);
        ProbePlace at;
        for (int row = 1; row < 3; ++row) {
            CAPTURE(row);
            const auto out = join.probe_some(some, at, 1 << 20);
            REQUIRE(out.has_value());
            CHECK(out->num_rows() == 1);
        }
        CHECK(at.left == 3);
    }

    TEST_CASE("a key that takes the width of the left key asks for offsets") {
        // The one right key is twice the room, and only its offsets are new.
        constexpr std::size_t VALUE = 16 << 20;
        const dstd::Vector<dstd::String> a{"a"};
        const dstd::Vector<dstd::String> big{dstd::String(VALUE, 'b')};
        const Series narrow = Series::strings(big).materialize();
        const dstd::Pair<TypeId, TypeId> widths[] = {
            {TypeId::LargeString, TypeId::String},
            {TypeId::String, TypeId::LargeString}};
        for (const auto& [left_type, right_type] : widths) {
            CAPTURE(dstd::StringView(type_name(left_type)));
            const DataFrame left =
                test_types::frame({"k"}, Series::strings(a).cast(left_type));
            const DataFrame right =
                test_types::frame({"k"}, narrow.cast(right_type));
            const LazyFrame plan =
                left.lazy()
                    .memory_budget(memory::NO_SPILL_BUDGET)
                    .join(right.lazy(), dstd::Vector<dstd::String>{"k"},
                          JoinHow::Right);
            const cap_wait::CapRoom cap(VALUE / 2);
            const auto out = test_types::morsels(plan);
            REQUIRE(out.size() == 1);
            CHECK(out[0].columns[0].type() == left_type);
            CHECK(out[0].columns[0].string_at(0).size() == VALUE);
        }
    }

    TEST_CASE("right rows that all have no match are shared") {
        constexpr std::size_t VALUE = 16 << 20;
        const DataFrame text = wide_rows(1, 1, 1, VALUE, "rt");
        for (const std::int64_t rows : {0, 1}) {
            for (const JoinHow how : {JoinHow::Right, JoinHow::Outer}) {
                CAPTURE(rows);
                CAPTURE(static_cast<int>(how));
                const DataFrame left =
                    test_types::frame({"k"}, row_numbers(rows, 7));
                HashJoin join = make_join(text, how);
                const cap_wait::CapRoom cap(VALUE / 2);
                FlushPlace at;
                const auto out =
                    join.flush_some(left.names, left.columns, at, 1 << 30);
                REQUIRE(out.has_value());
                CHECK(out->num_rows() == 1);
            }
        }
    }

    TEST_CASE("the index by value has its room before the left rows do") {
        constexpr std::int64_t RIGHTS = 200'000;
        constexpr std::int64_t LEFTS = 1'000'000;
        dstd::Vector<double> keys;
        for (std::int64_t i = 0; i < LEFTS; ++i)
            keys.push_back(static_cast<double>(i));
        const auto left = [&](std::int64_t rows) {
            return test_types::frame({"k"},
                                     Series::flat_f64(keys.data(), rows));
        };
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_f64(keys.data(), RIGHTS),
                              row_numbers(RIGHTS, 0));
        // The table grows by a copy, and each key has a row list.
        const auto table = [](std::size_t entries) {
            return dstd::hash_map_bytes<dstd::String,
                                        dstd::Vector<std::int64_t>>(entries);
        };
        const std::size_t index =
            table(1 << 17) + table(RIGHTS) + std::size_t{16} * RIGHTS;
        const std::size_t typed =
            dstd::hash_map_bytes<std::uint64_t, std::int64_t>(RIGHTS);
        const auto check = [&](JoinHow how, std::int64_t rows,
                               std::size_t room) {
            CAPTURE(static_cast<int>(how));
            CAPTURE(rows);
            const DataFrame some = left(rows);
            HashJoin join = make_join(right, how);
            const cap_wait::CapRoom cap(room);
            ProbePlace at;
            const auto out = join.probe_some(some, at, 256 << 20);
            REQUIRE(out.has_value());
            CHECK(out->num_rows() == at.left);
            CHECK(at.left > 0);
        };
        for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
            check(how, LEFTS, index);
            // The index by type that it replaces gives its bytes back.
            check(how, 3, index - typed);
        }
    }

    TEST_CASE("the index by value grows by less when twice has no room") {
        // One key more than a table of FULL entries holds, and each key twice,
        // so that the row count does not bound the step.
        constexpr std::size_t FULL = 1 << 17;
        constexpr std::size_t ROWS = 2 * (FULL + 1);
        using RowList = dstd::Vector<std::int64_t>;
        RowList keys;
        for (std::size_t i = 0; i < ROWS; ++i)
            keys.push_back(static_cast<std::int64_t>(i % (FULL + 1)));
        const DataFrame right = test_types::frame(
            {"k"}, Series::flat_i64(keys.data(), std::int64_t{ROWS}));
        const double floats[] = {0, 1, -1};
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_f64(floats, 3));
        const std::size_t held =
            dstd::hash_map_bytes<dstd::String, RowList>(FULL) + 16 * FULL;
        const std::size_t half =
            sizeof(dstd::Pair<dstd::String, RowList>) * (FULL / 2);
        // The index by type, a slot a key and a link a row, gives its bytes.
        const std::size_t typed = 8 * (FULL + 1 + ROWS);
        HashJoin join = make_join(right, JoinHow::Nest);
        const cap_wait::CapRoom cap(held + 3 * half + half / 2 - typed);
        ProbePlace at;
        const auto out = join.probe_some(left, at, 1 << 20);
        REQUIRE(out.has_value());
        CHECK(out->num_rows() == 3);
    }

    TEST_CASE("a nest that goes on shares a right side it takes whole") {
        constexpr std::size_t VALUE = 16 << 20;
        const DataFrame text = wide_rows(1, 1, 1, VALUE, "rt");
        const std::int64_t keys[] = {0, 1};
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys, 2));
        HashJoin join = make_join(text, JoinHow::Nest);
        const cap_wait::CapRoom cap(VALUE / 2);
        ProbePlace at;
        // The empty list of key 0 fills the share.
        REQUIRE(join.probe_some(left, at, 1).has_value());
        REQUIRE(at.left == 1);
        CHECK(join.probe_some(left, at, 1).has_value());
        CHECK(at.left == 2);
    }

    TEST_CASE(
        "a few rows of a chunked column with a constant chunk ask first") {
        // A gather out of order joins the chunks when one is not FLAT.
        constexpr std::int64_t SAME = std::int64_t{2} << 20;
        constexpr std::int64_t ROWS = SAME + 1;
        Series same = Series::flat_i64(&SAME, 1);
        same.handle()->encoding = Encoding::Constant;
        same.handle()->length = SAME;
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        chunks.push_back(adopt_series(same.release()));
        chunks.push_back(adopt_series(Series::flat_i64(&ROWS, 1).release()));
        const DataFrame right =
            test_types::frame({"k", "r"}, row_numbers(ROWS, 0),
                              Series{make_chunked(std::move(chunks))});
        const std::int64_t keys[] = {SAME, 0};
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys, 2));
        HashJoin join = make_join(right, JoinHow::Inner);
        HashJoin left_join = make_join(right, JoinHow::Left);
        const cap_wait::CapRoom cap(8 << 20);
        ProbePlace at;
        // One row at a time is in order and joins nothing.
        for (const std::int64_t value : {ROWS, SAME}) {
            const auto out = join.probe_some(left, at, 1 << 20);
            REQUIRE(out.has_value());
            REQUIRE(out->num_rows() == 1);
            CHECK(out->columns[1].data<std::int64_t>()[0] == value);
        }
        CHECK(at.left == 2);
        // A left row with no match reads no chunk.
        const std::int64_t missing[] = {-5, 0, -5};
        const DataFrame some =
            test_types::frame({"k"}, Series::flat_i64(missing, 3));
        ProbePlace from;
        const auto out = left_join.probe_some(some, from, 1 << 20);
        REQUIRE(out.has_value());
        CHECK(out->num_rows() == 3);
        CHECK(out->columns[1].null_count() == 2);
    }

    TEST_CASE("text chunks that a gather joins ask for their room") {
        constexpr std::int64_t PART = 1'000'000;
        constexpr std::int64_t LEFTS = 1000;
        const dstd::Vector<dstd::String> same(static_cast<std::size_t>(PART),
                                              dstd::String("x"));
        const Series text = Series::strings(same);
        const auto constant = [&] {
            Series one = text.slice(0, 1).materialize();
            one.handle()->encoding = Encoding::Constant;
            one.handle()->length = PART;
            return one;
        };
        // Right rows from the last one down.
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < LEFTS; ++i)
            keys.push_back((2 * PART - 1) - i * 1999);
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys.data(), LEFTS));
        const auto check = [&](Series a, Series b, std::size_t room,
                               JoinHow how, bool joins) {
            CAPTURE(room);
            CAPTURE(static_cast<int>(how));
            dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
            chunks.push_back(adopt_series(a.release()));
            chunks.push_back(adopt_series(b.release()));
            const DataFrame right =
                test_types::frame({"k", "r"}, row_numbers(2 * PART, 0),
                                  Series{make_chunked(std::move(chunks))});
            HashJoin join = make_join(right, how);
            const cap_wait::CapRoom cap(room);
            ProbePlace at;
            std::int64_t rows = 0;
            std::int64_t morsels = 0;
            std::int64_t wrong = 0;
            while (at.left < LEFTS) {
                const auto out = join.probe_some(left, at, 1 << 20);
                REQUIRE(out.has_value());
                const auto* k = out->columns[0].data<std::int64_t>();
                for (std::int64_t r = 0; r < out->num_rows(); ++r)
                    wrong += k[r] != keys[static_cast<std::size_t>(rows + r)];
                if (how != JoinHow::Nest) wrong += out->columns[1].null_count();
                rows += out->num_rows();
                ++morsels;
            }
            CHECK(wrong == 0);
            CHECK(rows == LEFTS);
            CHECK(morsels <= (joins ? 4 : LEFTS));
            CHECK((joins || morsels == LEFTS));
        };
        const Series binary = text.cast(TypeId::Binary);
        for (const std::size_t mib : {4, 12, 400}) {
            const std::size_t room = mib << 20;
            for (const JoinHow how :
                 {JoinHow::Inner, JoinHow::Lookup, JoinHow::Nest}) {
                const bool joins = mib == 400;
                check(text.dictionary_encode(), text.dictionary_encode(), room,
                      how, joins);
                check(binary.dictionary_encode(), binary.dictionary_encode(),
                      room, how, joins);
                check(text.share(), constant(), room, how, joins);
            }
        }
        // Chunks over one dictionary keep it: only their codes are copied.
        dstd::Vector<dstd::String> names;
        for (std::int64_t i = 0; i < PART; ++i)
            names.push_back(dstd::fmt<"name-{}">(i));
        const Series shared = Series::strings(names).dictionary_encode();
        const Series shared_wide = Series::strings(names)
                                       .cast(TypeId::LargeString)
                                       .dictionary_encode();
        REQUIRE(shared_wide.type() == TypeId::LargeString);
        REQUIRE(shared_wide.encoding() == Encoding::Dictionary);
        // A list behind a code is copied for each row, here one long list and
        // many short ones that no row picks.
        const dstd::Vector<std::int64_t> wide(128, 7);
        dstd::Vector<std::int32_t> ends{0, 512};
        while (ends.size() < 1025) ends.push_back(ends.back() + 1);
        const Series uneven = Series::list(ends, row_numbers(ends.back(), 0));
        const dstd::Vector<std::int32_t> zeros(static_cast<std::size_t>(PART),
                                               0);
        const Series even = test_types::make_fixed_size_list_i64(
            dstd::Span<const dstd::Vector<std::int64_t>>(&wide, 1));
        const auto lists = [&](const Series& entries) {
            auto out = dictionary_of(
                Series::flat(TypeId::Int32, zeros.data(), PART, nullptr),
                entries);
            REQUIRE(out.has_value());
            return std::move(*out);
        };
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Lookup, JoinHow::Nest}) {
            check(shared.share(), shared.share(), std::size_t{100} << 20, how,
                  true);
            check(shared_wide.share(), shared_wide.share(),
                  std::size_t{100} << 20, how, true);
            check(lists(even), lists(even), std::size_t{100} << 20, how, false);
            check(lists(uneven), lists(uneven), std::size_t{400} << 20, how,
                  false);
        }
    }

    TEST_CASE("a join whose dense index has no room uses the hash table") {
        // The hash table holds as many entries as its buckets can, so the
        // index by value, 8 bytes for each of 4 values a row, is larger.
        constexpr std::int64_t ROWS = 419'430;
        dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(ROWS), 0);
        keys.back() = 4 * ROWS;
        const DataFrame right =
            test_types::frame({"k", "r"}, Series::flat_i64(keys.data(), ROWS),
                              Series::flat_i64(keys.data(), ROWS));
        const std::int64_t probes[] = {0, 5, 4 * ROWS};
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(probes, 3));
        const std::size_t table =
            dstd::hash_map_bytes<std::uint64_t, std::int64_t>(
                static_cast<std::size_t>(ROWS));
        const std::size_t dense = static_cast<std::size_t>(4 * ROWS + 1) * 8;
        REQUIRE(dense > table + (2 << 20));
        // A hash, a null flag and a link a row stay beside the index.
        const std::size_t rest = static_cast<std::size_t>(ROWS) * 17;
        const cap_wait::CapRoom cap(rest + (table + dense) / 2);
        auto join = HashJoin::make(right.slice(0, ROWS), {"k"}, {"k"},
                                   JoinHow::Semi, "_r");
        REQUIRE(join.has_value());
        CHECK(dftu_utils_test::ok(join->probe(left)).num_rows() == 2);
    }

    TEST_CASE("a probe lists about as many pairs as it gives") {
        // The first left row is wider than the share and meets every right
        // row, so a probe gives one pair. The second one is narrow and meets
        // them too, and the other left rows meet none.
        constexpr std::int64_t MATCHES = 500;
        constexpr std::int64_t LEFTS = 4096;
        constexpr std::uint64_t SHARE = 16 << 10;
        dstd::Vector<std::int64_t> lk;
        dstd::Vector<dstd::String> text;
        for (std::int64_t i = 0; i < LEFTS; ++i) {
            lk.push_back(i < 2 ? 0 : 7);
            text.push_back(dstd::String(i == 0 ? 2 * SHARE : 1, 'x'));
        }
        const DataFrame left =
            test_types::frame({"k", "lt"}, Series::flat_i64(lk.data(), LEFTS),
                              Series::strings(text));
        const dstd::Vector<std::int64_t> zeros(MATCHES, 0);
        const DataFrame right = test_types::frame(
            {"k", "r"}, Series::flat_i64(zeros.data(), MATCHES),
            row_numbers(MATCHES, 0));
        const std::uint64_t before = g_join_pairs_listed.load();
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            HashJoin join = make_join(right, how);
            ProbePlace at;
            std::int64_t rows = 0;
            std::int64_t narrow = 0;
            while (at.left < LEFTS) {
                narrow += at.left == 1;
                rows += dftu_utils_test::ok(join.probe_some(left, at, SHARE))
                            .num_rows();
            }
            CHECK(rows ==
                  2 * MATCHES + (how == JoinHow::Outer ? LEFTS - 2 : 0));
            // The list grows again once the pairs fit.
            CHECK(narrow < 12);
        }
        // The first probe of each join lists a full share.
        const std::uint64_t given = 4 * MATCHES + LEFTS;
        CHECK(g_join_pairs_listed.load() - before <=
              3 * given + 2 * SHARE / 16);
    }

    TEST_CASE("the pair lists of a probe stay within its share") {
        install_runtime_parallel_backend();
        constexpr std::int64_t LEFTS = std::int64_t{4} << 15;
        constexpr std::int64_t RIGHTS = 100'000;
        constexpr std::uint64_t SHARE = 4'800'000;
        const dstd::Vector<std::int64_t> ones(LEFTS, 1);
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(ones.data(), LEFTS));
        const DataFrame right =
            test_types::frame({"k"}, Series::flat_i64(ones.data(), RIGHTS));
        HashJoin join = make_join(right, JoinHow::Inner);
        ProbePlace at;
        g_join_list_bytes.store(0);
        const DataFrame out =
            dftu_utils_test::ok(join.probe_some(left, at, SHARE));
        CHECK(out.num_rows() > 0);
        CHECK(g_join_list_bytes.load() > 0);
        CHECK(g_join_list_bytes.load() <= SHARE);
        set_parallel_backend(nullptr, nullptr);
    }
#endif
}
