// SPDX-License-Identifier: MIT
// concat accepts string and large_string columns, alone or mixed: the result is
// a view column, large_string when any part is, nulls and order are kept, and a
// string next to an integer still fails.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <runtime/cap_wait.h>
#endif

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <stdexcept>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

Cells cells_of(const Series& s) {
    const Series m = s.materialize();
    Cells out;
    for (std::int64_t i = 0; i < m.length(); ++i)
        out.push_back(m.is_null(i) ? dstd::nullopt
                                   : dstd::Optional<dstd::String>(
                                         dstd::String(m.string_at(i))));
    return out;
}

// Gives one batch that names its columns and can lack some of `fields`.
class NamedBatchSource : public Source {
   public:
    NamedBatchSource(dstd::Vector<Field> fields, DataFrame batch)
        : fields_(std::move(fields)),
          parts_(dstd::make_shared<dstd::Vector<DataFrame>>()) {
        parts_->push_back(std::move(batch));
    }

    Schema schema() const override { return {fields_}; }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<FramePartsCursor>(parts_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    dstd::Vector<Field> fields_;
    dstd::SharedPtr<dstd::Vector<DataFrame>> parts_;
};

}  // namespace

TEST_SUITE("concat string and large_string") {
    TEST_CASE("two large_string parts concatenate into large_string views") {
        Series a = make_large_utf8({"a", "bb"});
        Series b = make_large_utf8({"ccc", "dddd"});
        REQUIRE(a.type() == TypeId::LargeString);
        Series out = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        REQUIRE(out.valid());
        CHECK(out.type() == TypeId::LargeString);
        CHECK(out.encoding() == dftracer::utils::dataframe::Encoding::View);
        CHECK(cells_of(out) == Cells{"a", "bb", "ccc", "dddd"});
    }

    TEST_CASE("a string part and a large_string part, in either order") {
        Series s = make_string({"x", "yy"});
        Series l = make_large_utf8({"zzz"});
        Series sl = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&s, &l})));
        Series ls = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&l, &s})));
        CHECK(sl.type() == TypeId::LargeString);
        CHECK(ls.type() == TypeId::LargeString);
        CHECK(cells_of(sl) == Cells{"x", "yy", "zzz"});
        CHECK(cells_of(ls) == Cells{"zzz", "x", "yy"});
    }

    TEST_CASE("nulls are kept at the same rows") {
        Series a = make_large_utf8({"a", dstd::nullopt, "c"});
        Series b = make_string({dstd::nullopt, "e"});
        Series out = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        CHECK(out.null_count() == 2);
        CHECK(cells_of(out) ==
              Cells{"a", dstd::nullopt, "c", dstd::nullopt, "e"});
    }

    TEST_CASE("empty values and an empty part") {
        Series a = make_large_utf8({"", "x"});
        Series e = make_large_utf8({});
        Series out = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &e, &a})));
        CHECK(cells_of(out) == Cells{"", "x", "", "x"});
    }

    TEST_CASE("string parts alone stay string") {
        Series a = make_string({"a"});
        Series b = make_string({"b", dstd::nullopt});
        Series out = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        CHECK(out.type() == TypeId::String);
        CHECK(cells_of(out) == Cells{"a", "b", dstd::nullopt});
    }

    TEST_CASE("a string next to an integer still fails") {
        Series a = make_large_utf8({"a"});
        const dstd::Vector<std::int64_t> v{1};
        Series i = Series::flat_i64(v.data(), 1);
        dftu_utils_test::expect_error(
            dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&a, &i})),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            dataframe::concat_columns(
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&i, &a})),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("a frame concat keeps every column") {
        DataFrame x, y;
        x.names = dstd::make_shared_strings({"s", "v"});
        y.names = dstd::make_shared_strings({"s", "v"});
        const dstd::Vector<std::int64_t> v0{1, 2}, v1{3};
        x.columns.push_back(make_large_utf8({"a", "b"}));
        x.columns.push_back(Series::flat_i64(v0.data(), 2));
        y.columns.push_back(make_string({"c"}));
        y.columns.push_back(Series::flat_i64(v1.data(), 1));
        DataFrame out = dftu_utils_test::ok(dataframe::concat(
            dftu_utils_test::span_of<
                const dftracer::utils::dataframe::DataFrame*>({&x, &y})));
        REQUIRE(out.num_rows() == 3);
        CHECK(cells_of(out.column("s")) == Cells{"a", "b", "c"});
    }

    TEST_CASE("a lazy concat of a string and a large_string plan collects") {
        DataFrame x, y;
        x.names = dstd::make_shared_strings({"s"});
        y.names = dstd::make_shared_strings({"s"});
        x.columns.push_back(make_string({"a", "b"}));
        y.columns.push_back(make_large_utf8({"c"}));
        LazyFrame lx =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(x)));
        LazyFrame ly =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(y)));
        DataFrame out = dftu_utils_test::ok(dftracer::utils::default_runtime()
                                                .submit(lx.concat(ly).collect())
                                                .get());
        CHECK(cells_of(out.column("s")) == Cells{"a", "b", "c"});
    }

    TEST_CASE("large_string views cast to string and back on the same views") {
        Series a = make_large_utf8({"a", "a value longer than twelve"});
        Series b = make_large_utf8({dstd::nullopt, "another long value here"});
        Series wide = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        REQUIRE(wide.encoding() == Encoding::View);
        const Cells want{"a", "a value longer than twelve", dstd::nullopt,
                         "another long value here"};
        Series narrow = wide.cast(TypeId::String);
        CHECK(narrow.type() == TypeId::String);
        CHECK(narrow.encoding() == Encoding::View);
        CHECK(narrow.handle()->data.data() == wide.handle()->data.data());
        CHECK(cells_of(narrow) == want);
        Series back = narrow.cast(TypeId::LargeString);
        CHECK(back.type() == TypeId::LargeString);
        CHECK(back.handle()->data.data() == wide.handle()->data.data());
        CHECK(cells_of(back) == want);

        const std::int64_t rows[] = {1, 3};
        const Series kept = std::move(select_rows(
            dstd::Span<const Series>(&wide, 1), Series::flat_i64(rows, 2))[0]);
        REQUIRE(kept.encoding() == Encoding::Selection);
        Series picked = kept.cast(TypeId::String);
        CHECK(picked.type() == TypeId::String);
        REQUIRE(picked.encoding() == Encoding::Selection);
        CHECK(picked.handle()->child()->type == TypeId::String);
        CHECK(kept.handle()->child()->type == TypeId::LargeString);
        CHECK(cells_of(picked) ==
              Cells{"a value longer than twelve", "another long value here"});
    }

    TEST_CASE("large_string views past 2 GiB do not cast to string") {
        // Every row is a view of the same bytes.
        constexpr std::int64_t MIB = std::int64_t{1} << 20;
        constexpr std::int64_t ROWS = 2048;
        const Series one =
            make_large_utf8({dstd::String(static_cast<std::size_t>(MIB), 'x')});
        const dstd::Vector<const Series*> parts(ROWS, &one);
        const Series wide =
            dftu_utils_test::ok(dataframe::concat_columns(parts));
        REQUIRE(wide.encoding() == Encoding::View);
        CHECK_FALSE(wide.cast(TypeId::String).valid());

        const auto picked = [&](std::int64_t rows, std::int64_t nulls) {
            dstd::Vector<std::int64_t> at(static_cast<std::size_t>(rows), 0);
            for (std::int64_t i = 0; i < nulls; ++i)
                at[static_cast<std::size_t>(i)] = -1;
            return std::move(select_rows(dstd::Span<const Series>(&wide, 1),
                                         Series::flat_i64(at.data(), rows))[0]);
        };
        for (const std::int64_t nulls : {0, 1}) {
            CAPTURE(nulls);
            const Series kept = picked(ROWS, nulls);
            REQUIRE(kept.encoding() == Encoding::Selection);
            // One row less is the most that 32-bit offsets hold.
            CHECK(kept.cast(TypeId::String).valid() == (nulls == 1));
        }
        CHECK(picked(3, 0).cast(TypeId::String).type() == TypeId::String);
    }

    TEST_CASE("an index under a null row is not read") {
        // As an Arrow dictionary with int64 indices and its own bitmap.
        const auto with_null = [](const Series& base) {
            Series picked = selection_over(base, {0, std::int64_t{1} << 40, 0});
            dftu_series* h = picked.handle();
            h->validity = new_buffer(1);
            *writable(h->validity) = 0b101;
            h->null_count = 1;
            return picked;
        };
        const Series one = make_large_utf8({"a value longer than twelve"});
        const Series views = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&one, &one})));
        const Series narrow = with_null(views).cast(TypeId::String);
        REQUIRE(narrow.valid());
        CHECK(narrow.type() == TypeId::String);
        CHECK(cells_of(narrow) == Cells{"a value longer than twelve",
                                        dstd::nullopt,
                                        "a value longer than twelve"});

        // The index of a null row may name a row that has text.
        Series zero = selection_over(views, {0, 0});
        zero.handle()->validity = new_buffer(1);
        *writable(zero.handle()->validity) = 0b01;
        zero.handle()->null_count = 1;
        const Series kept = zero.cast(TypeId::String);
        REQUIRE(kept.encoding() == Encoding::Selection);
        CHECK(kept.is_null(1));
        CHECK(kept.string_at(0) == "a value longer than twelve");
        CHECK(kept.string_at(1).empty());

        // Only the picked rows are made FLAT, so 2 GiB of others do not widen
        // the type.
        const Series big =
            make_string({dstd::String(std::size_t{1} << 20, 'x')});
        const dstd::Vector<const Series*> parts(2048, &big);
        const Series wide =
            dftu_utils_test::ok(dataframe::concat_columns(parts));
        const Series flat = with_null(wide).materialize();
        REQUIRE(flat.valid());
        CHECK(flat.type() == TypeId::String);
        CHECK(flat.null_count() == 1);
        CHECK(flat.string_at(2) == big.string_at(0));

        // As an Arrow dictionary with int32 codes.
        Series codes = selection_over(wide, {0, 0});
        dftu_series* h = codes.handle();
        h->encoding = Encoding::Dictionary;
        h->data = new_buffer(2 * sizeof(std::int32_t));
        const std::int32_t rows[] = {2047, 0};
        std::memcpy(writable(h->data), rows, sizeof(rows));
        const Series picked = codes.materialize();
        REQUIRE(picked.valid());
        CHECK(picked.type() == TypeId::String);
        CHECK(picked.string_at(1) == big.string_at(0));
    }

    TEST_CASE("a lazy concat widens the right one of two columns of a name") {
        const auto plan = [](const Series& a, const Series& b) {
            DataFrame f;
            f.names = dstd::make_shared_strings({"x", "x"});
            f.columns.push_back(a.share());
            f.columns.push_back(b.share());
            return LazyFrame::scan(
                dstd::make_shared<InMemorySource>(std::move(f)));
        };
        const LazyFrame narrow = plan(make_string({"a"}), make_string({"b"}));
        const LazyFrame wide = plan(make_string({"c"}), make_large_utf8({"d"}));
        for (const bool narrow_first : {true, false}) {
            CAPTURE(narrow_first);
            const LazyFrame both =
                narrow_first ? narrow.concat(wide) : wide.concat(narrow);
            CHECK(both.schema() == dstd::Vector<dstd::String>{"x", "x"});
            const DataFrame out =
                dftu_utils_test::ok(dftracer::utils::default_runtime()
                                        .submit(both.collect())
                                        .get());
            REQUIRE(out.columns.size() == 2);
            CHECK(out.columns[0].type() == TypeId::String);
            CHECK(out.columns[1].type() == TypeId::LargeString);
            CHECK(cells_of(out.columns[0]) ==
                  (narrow_first ? Cells{"a", "c"} : Cells{"c", "a"}));
            CHECK(cells_of(out.columns[1]) ==
                  (narrow_first ? Cells{"b", "d"} : Cells{"d", "b"}));
        }
    }

    TEST_CASE("a lazy concat of a JSON and a text plan has a JSON column") {
        const auto plan = [](const Series& column) {
            DataFrame f;
            f.names = dstd::make_shared_strings({"s"});
            f.columns.push_back(column.share());
            return LazyFrame::scan(
                dstd::make_shared<InMemorySource>(std::move(f)));
        };
        const auto collected = [](const LazyFrame& lf) {
            return dftu_utils_test::ok(dftracer::utils::default_runtime()
                                           .submit(lf.collect())
                                           .get())
                .column("s");
        };
        const LazyFrame json = plan(make_string({"[1]"}).as_json());
        const Cells cells{"a", dstd::nullopt};
        for (const Series& text : {make_string(cells), make_large_utf8(cells)})
            for (const bool json_first : {true, false}) {
                CAPTURE(text.type());
                CAPTURE(json_first);
                const LazyFrame both = json_first ? json.concat(plan(text))
                                                  : plan(text).concat(json);
                const Series s = collected(both);
                REQUIRE(s.valid());
                CHECK(s.is_json());
                CHECK(cells_of(s) ==
                      (json_first ? Cells{"[1]", "\"a\"", dstd::nullopt}
                                  : Cells{"\"a\"", dstd::nullopt, "[1]"}));
                if (json_first) CHECK(collected(both.slice(0, 0)).is_json());
            }
    }

    TEST_CASE("text that is past 2 GiB as JSON is an error") {
        // Each of these bytes takes six as JSON.
        const Series wide = make_large_utf8(
            {dstd::String(std::size_t{360} << 20, static_cast<char>(1))});
        const Series json = make_string({"[1]"}).as_json();
        const auto parts = dftu_utils_test::span_of<const Series*>;
        CHECK_FALSE(dataframe::concat_columns(parts({&wide, &json})));
        const DataFrame a = frame({"s"}, wide.share());
        const DataFrame b = frame({"s"}, json.share());
        const DataFrame* const both[] = {&a, &b};
        CHECK_FALSE(dataframe::concat(both, dataframe::ConcatHow::Diagonal));
        const auto scan = [](const DataFrame& f) {
            return LazyFrame::scan(
                dstd::make_shared<InMemorySource>(f.share()));
        };
        CHECK_FALSE(dftracer::utils::default_runtime()
                        .submit(scan(a).concat(scan(b)).collect())
                        .get());
    }
    TEST_CASE("text and JSON that pass 2 GiB together are an error") {
        const Series text = make_string({"a"});
        const Series json =
            make_string({dstd::String(std::size_t{1} << 20, '1')}).as_json();
        dstd::Vector<const Series*> parts(2048, &json);
        parts.push_back(&text);
        CHECK_FALSE(dataframe::concat_columns(parts));
    }
#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a lazy concat asks for room to write text as JSON") {
        constexpr std::size_t VALUE = 16 << 20;
        // Each of these bytes takes six as JSON.
        constexpr std::size_t WRITTEN = 6 * VALUE + 2;
        auto& runtime = dftracer::utils::default_runtime();
        const auto scan = [](Series column) {
            return LazyFrame::scan(dstd::make_shared<InMemorySource>(
                frame({"s"}, std::move(column))));
        };
        const LazyFrame both =
            scan(make_large_utf8({dstd::String(VALUE, static_cast<char>(1))}))
                .concat(scan(make_string({"[1]"}).as_json()));
        for (const bool fits : {false, true}) {
            CAPTURE(fits);
            const cap_wait::CapRoom cap(fits ? WRITTEN + WRITTEN / 4
                                             : VALUE / 2);
            memory::Config set;
            set.hard_cap = memory::detail::hard_cap();
            // Only the hard cap refuses the text.
            set.budget = VALUE;
            memory::configure(set);
            const auto out = runtime.submit(both.collect()).get();
            REQUIRE(out.has_value() == fits);
            if (fits)
                CHECK(out->column("s").string_at(0).size() == WRITTEN);
            else
                CHECK(out.error().condition() == dstd::Condition::OutOfMemory);
        }
    }
    TEST_CASE("a concat asks for room to join text and JSON") {
        constexpr std::size_t VALUE = 16 << 20;
        constexpr std::size_t WRITTEN = 6 * VALUE + 2;
        dftracer::utils::default_runtime();
        const Series text =
            make_large_utf8({dstd::String(VALUE, static_cast<char>(1))});
        const Series json = make_string({"[1]"}).as_json();
        const auto parts = dftu_utils_test::span_of<const Series*>;
        // The text as JSON fits twice, or once.
        for (const std::size_t half_rooms : {5, 3}) {
            CAPTURE(half_rooms);
            const cap_wait::CapRoom cap(WRITTEN / 2 * half_rooms);
            const auto out = dataframe::concat_columns(parts({&text, &json}));
            REQUIRE(out.has_value() == (half_rooms == 5));
            if (out)
                CHECK(out->string_at(0).size() == WRITTEN);
            else
                CHECK(out.error().condition() == dstd::Condition::OutOfMemory);
        }
    }
#endif
    TEST_CASE("text of every layout becomes the same JSON") {
        const Series flat = make_string(
            Cells{dstd::String("a\"\n"), dstd::nullopt, dstd::String(""),
                  dstd::String("a text past the twelve inline bytes")});
        const Series json = make_string({"[1]"}).as_json();
        const Cells want{
            dstd::String("\"a\\\"\\n\""), dstd::nullopt, dstd::String("\"\""),
            dstd::String("\"a text past the twelve inline bytes\""),
            dstd::String("[1]")};
        const auto parts = dftu_utils_test::span_of<const Series*>;
        const Series views =
            dftu_utils_test::ok(dataframe::concat_columns(parts({&flat})));
        REQUIRE(views.encoding() == Encoding::View);
        const Series coded = flat.dictionary_encode();
        const Series picked = selection_over(flat, {0, 1, 2, 3});
        const Series wide = flat.cast(TypeId::LargeString);
        for (const Series* text : {&flat, &views, &coded, &picked, &wide}) {
            const Series out = dftu_utils_test::ok(
                dataframe::concat_columns(parts({text, &json})));
            CHECK(out.is_json());
            CHECK(cells_of(out) == want);
        }
    }
#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a cast of a dictionary over views asks for room for its text") {
        constexpr std::size_t VALUE = 16 << 20;
        auto& runtime = dftracer::utils::default_runtime();
        const Series flat = make_string({dstd::String(VALUE, 'x')});
        const auto parts = dftu_utils_test::span_of<const Series*>;
        Series views =
            dftu_utils_test::ok(dataframe::concat_columns(parts({&flat})));
        REQUIRE(views.encoding() == Encoding::View);
        const LazyFrame plan =
            LazyFrame::scan(
                dstd::make_shared<InMemorySource>(frame(
                    {"s"}, dictionary_from_codes(dstd::Vector<std::int32_t>{0},
                                                 std::move(views), nullptr))))
                .with_column("s", expr_cast(TypeId::LargeString, expr_col(0)));
        const cap_wait::CapRoom cap(VALUE / 2);
        memory::Config set;
        set.hard_cap = memory::detail::hard_cap();
        memory::configure(set);
        const auto out = runtime.submit(plan.collect()).get();
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error().condition() == dstd::Condition::OutOfMemory);
    }

    TEST_CASE("a lazy concat widens text without room for a copy of it") {
        constexpr std::size_t VALUE = 16 << 20;
        // Its start sets the memory config, so it comes before the cap.
        auto& runtime = dftracer::utils::default_runtime();
        const auto plan = [](Series text) {
            return LazyFrame::scan(dstd::make_shared<InMemorySource>(
                frame({"id", "s"}, make_string({"1"}), std::move(text))));
        };
        const LazyFrame both =
            plan(make_string({dstd::String(VALUE, 'x')}))
                .concat(plan(make_large_utf8({dstd::String("y")})));
        const cap_wait::CapRoom cap(VALUE / 2);
        // An expression asks for room only under a cap that the user set.
        memory::Config set;
        set.hard_cap = memory::detail::hard_cap();
        memory::configure(set);
        const auto out = runtime.submit(both.collect()).get();
        REQUIRE(out.has_value());
        CHECK(cells_of(out->column("id")) == Cells{"1", "1"});
        const Series text = out->column("s");
        CHECK(text.type() == TypeId::LargeString);
        CHECK(text.string_at(0).size() == VALUE);
        CHECK(text.string_at(1) == "y");
    }
#endif

    TEST_CASE("a lazy concat takes a batch that lacks a wide column") {
        const auto frame = [](Series a, Series b) {
            DataFrame f;
            f.names = dstd::make_shared_strings({"text", "extra"});
            f.columns.push_back(std::move(a));
            f.columns.push_back(std::move(b));
            return f;
        };
        const LazyFrame left =
            LazyFrame::scan(dstd::make_shared<InMemorySource>(
                frame(make_large_utf8({"a"}), make_large_utf8({"b"}))));
        DataFrame batch;
        batch.names = dstd::make_shared_strings({"text"});
        batch.columns.push_back(make_string({"c"}));
        const LazyFrame right =
            LazyFrame::scan(dstd::make_shared<NamedBatchSource>(
                dstd::Vector<Field>{
                    Field{"text", scalar(TypeId::String), true},
                    Field{"extra", scalar(TypeId::LargeString), true}},
                std::move(batch)));
        const DataFrame out =
            dftu_utils_test::ok(dftracer::utils::default_runtime()
                                    .submit(left.concat(right).collect())
                                    .get());
        CHECK(cells_of(out.column("text")) == Cells{"a", "c"});
        CHECK(cells_of(out.column("extra")) == Cells{"b", dstd::nullopt});
        CHECK(out.column("extra").type() == TypeId::LargeString);
    }

    TEST_CASE("a large_string part keeps its text next to a JSON part") {
        Series wide = make_large_utf8({"a", dstd::nullopt});
        Series json = make_string({"[1]"}).as_json();
        Series out = dftu_utils_test::ok(dataframe::concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&wide, &json})));
        CHECK(out.is_json());
        CHECK(cells_of(out) == Cells{"\"a\"", dstd::nullopt, "[1]"});
    }

    TEST_CASE("a chunked large_string column joins as large_string") {
        dstd::Vector<Series> parts;
        parts.push_back(make_large_utf8({"a", "bb"}));
        parts.push_back(make_large_utf8({"ccc", dstd::nullopt}));
        Series chunked =
            dftu_utils_test::ok(dataframe::chunked_column(std::move(parts)));
        REQUIRE(chunked.encoding() == Encoding::Chunked);
        REQUIRE(chunked.type() == TypeId::LargeString);
        Series joined{dftu_series_materialize(chunked.handle())};
        REQUIRE(joined.valid());
        CHECK(joined.encoding() == Encoding::Flat);
        CHECK(joined.type() == TypeId::LargeString);
        CHECK(joined.handle()->wide_offsets());
        CHECK(cells_of(joined) == Cells{"a", "bb", "ccc", dstd::nullopt});
    }

    TEST_CASE("rows taken from a chunked large_string column keep its type") {
        dstd::Vector<Series> parts;
        parts.push_back(make_large_utf8({"a", "bb"}));
        parts.push_back(make_large_utf8({"ccc", dstd::nullopt}));
        const Series chunked =
            dftu_utils_test::ok(dataframe::chunked_column(std::move(parts)));
        REQUIRE(chunked.encoding() == Encoding::Chunked);
        for (const bool rising : {false, true}) {
            CAPTURE(rising);
            const dstd::Vector<std::int64_t> rows =
                rising ? dstd::Vector<std::int64_t>{0, 2, 3}
                       : dstd::Vector<std::int64_t>{3, 2, 0};
            const Series taken{
                dftu_series_take(chunked.handle(), rows.data(),
                                 static_cast<std::int64_t>(rows.size()))};
            REQUIRE(taken.valid());
            CHECK(taken.type() == TypeId::LargeString);
            CHECK(taken.materialize().type() == TypeId::LargeString);
            CHECK(cells_of(taken) == (rising
                                          ? Cells{"a", "ccc", dstd::nullopt}
                                          : Cells{dstd::nullopt, "ccc", "a"}));
        }
    }

    TEST_CASE("one part is the column itself, not joined") {
        dstd::Vector<Series> parts;
        parts.push_back(make_large_utf8({"a", "b"}));
        const dftu_series* before = parts.front().handle();
        Series one =
            dftu_utils_test::ok(dataframe::chunked_column(std::move(parts)));
        CHECK(one.handle() == before);
    }

    TEST_CASE(
        "string and large_string cast into each other on the same bytes") {
        Series s = make_string({"a", dstd::nullopt, "ccc"});
        Series wide = s.cast(TypeId::LargeString);
        REQUIRE(wide.valid());
        CHECK(wide.type() == TypeId::LargeString);
        CHECK(wide.handle()->data.data() == s.handle()->data.data());
        CHECK(cells_of(wide) == Cells{"a", dstd::nullopt, "ccc"});
        Series back = wide.cast(TypeId::String);
        REQUIRE(back.valid());
        CHECK(back.type() == TypeId::String);
        CHECK(back.handle()->data.data() == s.handle()->data.data());
        CHECK(cells_of(back) == Cells{"a", dstd::nullopt, "ccc"});
    }

    TEST_CASE("text and bytes of different widths cast into each other") {
        const Cells want{"a", dstd::nullopt, "longer than twelve"};
        for (TypeId from : {TypeId::String, TypeId::LargeString, TypeId::Binary,
                            TypeId::LargeBinary}) {
            const Series part = make_varwidth(from, want);
            const Series both = dftu_utils_test::ok(dataframe::concat_columns(
                dftu_utils_test::span_of<const Series*>({&part, &part})));
            for (TypeId to : {TypeId::String, TypeId::LargeString,
                              TypeId::Binary, TypeId::LargeBinary}) {
                CAPTURE(type_name(from));
                CAPTURE(type_name(to));
                const Series flat = part.cast(to);
                // Narrow text casts to wide bytes in two steps only.
                const bool text = narrow_varwidth_type(from) == TypeId::String;
                const TypeId other =
                    text ? TypeId::LargeBinary : TypeId::LargeString;
                if (to == other && !is_wide_offset_type(from)) {
                    CHECK_FALSE(flat.valid());
                    continue;
                }
                REQUIRE(flat.valid());
                CHECK(flat.type() == to);
                CHECK(cells_of(flat) == want);
                const Series twice = both.cast(to);
                REQUIRE(twice.valid());
                CHECK(twice.type() == to);
                CHECK(cells_of(twice.slice(3, 3)) == want);
            }
        }
    }

    TEST_CASE("a key goes to the same partition in either width") {
        Cells values;
        for (int i = 0; i < 64; ++i)
            values.push_back(dstd::fmt<"a key of some length {}">(i));
        const dstd::String key("k");
        auto ids = [&](TypeId type) {
            DataFrame f;
            f.names = dstd::make_shared_strings({"k"});
            f.columns.push_back(make_varwidth(type, values));
            const Series out = dftu_utils_test::ok(dataframe::partition_id(
                f, dstd::Span<const dstd::String>(&key, 1), 4));
            return dstd::Vector<std::int32_t>(
                out.data<std::int32_t>(),
                out.data<std::int32_t>() + out.length());
        };
        const dstd::Vector<std::int32_t> want = ids(TypeId::String);
        CHECK(*std::max_element(want.begin(), want.end()) > 0);
        for (TypeId type :
             {TypeId::LargeString, TypeId::Binary, TypeId::LargeBinary})
            CHECK(ids(type) == want);
    }

    TEST_CASE("a chunked large_string column casts chunk by chunk") {
        dstd::Vector<Series> parts;
        parts.push_back(make_large_utf8({"a"}));
        parts.push_back(make_large_utf8({"bb", "c"}));
        Series chunked =
            dftu_utils_test::ok(dataframe::chunked_column(std::move(parts)));
        Series narrow = chunked.cast(TypeId::String);
        REQUIRE(narrow.valid());
        CHECK(narrow.encoding() == Encoding::Chunked);
        CHECK(narrow.type() == TypeId::String);
        CHECK(cells_of(narrow) == Cells{"a", "bb", "c"});
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a join reads a joined wide key in place") {
        // A flat copy of the key would be four times the room.
        constexpr std::size_t VALUE = 16 << 20;
        const dstd::Vector<dstd::String> on{"k"};
        for (const TypeId type : {TypeId::LargeString, TypeId::LargeBinary}) {
            CAPTURE(dstd::StringView(type_name(type)));
            const Series a =
                make_varwidth(type, Cells{dstd::String(VALUE, 'a')});
            const Series b =
                make_varwidth(type, Cells{dstd::String(VALUE, 'b')});
            const DataFrame left = frame(
                {"k"}, dftu_utils_test::ok(dataframe::concat_columns(
                           dftu_utils_test::span_of<const Series*>({&a, &b}))));
            REQUIRE(left.columns[0].encoding() == Encoding::View);
            const DataFrame right =
                frame({"k"}, make_varwidth(type, Cells{"c"}));
            const cap_wait::CapRoom cap(VALUE / 2);
            const auto none = left.join(right, on, JoinHow::Semi);
            REQUIRE(none.has_value());
            CHECK(none->num_rows() == 0);
        }
    }
#endif
}
