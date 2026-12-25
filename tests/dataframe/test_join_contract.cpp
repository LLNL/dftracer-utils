// SPDX-License-Identifier: MIT
// The join build side ends the process when it is used against its contract,
// and refuses text that its output type cannot hold.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

DataFrame keyed_frame() {
    const std::int64_t keys[] = {1, 2, 3};
    const std::int64_t values[] = {10, 20, 30};
    DataFrame df = test_types::frame({"k", "v"}, Series::flat_i64(keys, 3),
                                     Series::flat_i64(values, 3));
    return df;
}

HashJoin make_join(JoinHow how) {
    return dftu_utils_test::ok(
        HashJoin::make(keyed_frame(), {"k"}, {"k"}, how, "_r"));
}

// A null row over 2 GiB that are never read, and a "b" after them.
Series text_past_narrow_offsets() {
    constexpr std::int64_t GAP = std::int64_t{1} << 31;
    const std::int64_t offsets[] = {0, GAP, GAP + 1};
    auto* out = new dftu_series();
    out->type = TypeId::LargeString;
    out->encoding = Encoding::Flat;
    out->length = 2;
    out->null_count = 1;
    out->validity = new_buffer(1);
    *writable(out->validity) = 0b10;
    out->offsets = new_buffer(sizeof(offsets));
    std::memcpy(writable(out->offsets), offsets, sizeof(offsets));
    out->data = new_buffer(static_cast<std::size_t>(GAP) + 1);
    writable(out->data)[GAP] = 'b';
    return Series{out};
}

}  // namespace

TEST_SUITE("join contract") {
    TEST_CASE("right text too long for the left key type is an error") {
        const dstd::Vector<dstd::String> a{"a"};
        const dstd::Vector<dstd::String> on{"k"};
        const auto joined = [&](TypeId left) {
            return test_types::frame({"k"}, Series::strings(a).cast(left))
                .join(test_types::frame({"k"}, text_past_narrow_offsets()), on,
                      JoinHow::Right);
        };
        dftu_utils_test::expect_error(
            joined(TypeId::String), common::ErrorCode::InvalidArgument,
            "join: the text of column 'k' is too large for its string type; "
            "cast that column to large_string");
        const DataFrame wide = dftu_utils_test::ok(joined(TypeId::LargeString));
        CHECK(wide.num_rows() == 2);
        CHECK(wide.columns[0].string_at(1) == "b");
    }

    TEST_CASE("a cross join ignores the keys the caller names") {
        const std::int64_t left_keys[] = {1, 2};
        const std::int64_t right_values[] = {7, 8};
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(left_keys, 2));
        // By place, the types of the two text columns would be swapped.
        const DataFrame right = test_types::frame(
            {"k", "narrow", "wide"}, Series::flat_i64(right_values, 2),
            Series::strings(dstd::Vector<dstd::String>{"a", "b"}),
            Series::strings(dstd::Vector<dstd::String>{"c", "d"})
                .cast(TypeId::LargeString));
        const dstd::Vector<dstd::String> none;
        const DataFrame want =
            dftu_utils_test::ok(left.join(right, none, none, JoinHow::Cross));
        for (const char* key : {"k", "absent"}) {
            const dstd::Vector<dstd::String> keys{key};
            CAPTURE(key);
            const DataFrame got = dftu_utils_test::ok(
                left.join(right, keys, keys, JoinHow::Cross));
            REQUIRE(got.names == want.names);
            CHECK(got.names[1].view() == "k_right");
            CHECK(got.columns[2].type() == TypeId::String);
            CHECK(got.columns[3].type() == TypeId::LargeString);
            for (std::size_t c = 0; c < got.columns.size(); ++c)
                CHECK(reprs(got.columns[c]) == reprs(want.columns[c]));
        }
    }

    TEST_CASE("two columns of one name keep their own types") {
        const auto text = [] {
            return Series::strings(dstd::Vector<dstd::String>{"a"});
        };
        const dstd::Vector<Field> fields{
            Field{"k", scalar(TypeId::String), true},
            Field{"v", scalar(TypeId::String), true},
            Field{"v", scalar(TypeId::LargeString), true}};
        // The column "extra" is not declared.
        DataFrame frame = test_types::frame({"k", "extra", "v", "v"}, text(),
                                            text(), text(), text());
        dftu_utils_test::ok(match_offsets(frame, fields));
        CHECK(frame.columns[2].type() == TypeId::String);
        CHECK(frame.columns[3].type() == TypeId::LargeString);
    }

    TEST_CASE("a name that is there twice takes each field once") {
        const auto text = [] {
            return Series::strings(dstd::Vector<dstd::String>{"a"});
        };
        const dstd::Vector<Field> fields{
            Field{"v", scalar(TypeId::String), true},
            Field{"v", scalar(TypeId::LargeString), true},
            Field{"z", scalar(TypeId::String), true}};
        // Not in the order of the fields, with one "v" more than declared.
        DataFrame frame = test_types::frame({"z", "v", "v", "v"}, text(),
                                            text(), text(), text());
        dftu_utils_test::ok(match_offsets(frame, fields));
        CHECK(frame.columns[1].type() == TypeId::String);
        CHECK(frame.columns[2].type() == TypeId::LargeString);
        CHECK(frame.columns[3].type() == TypeId::String);

        // A source may give its columns in another order than its schema.
        frame = test_types::frame({"v", "z", "v"}, text(), text(), text());
        dftu_utils_test::ok(match_offsets(frame, fields));
        CHECK(frame.columns[0].type() == TypeId::String);
        CHECK(frame.columns[2].type() == TypeId::LargeString);
    }

    TEST_CASE("the entries of a map take their types by place") {
        using Entry = dstd::Pair<dstd::String, std::int64_t>;
        const dstd::Vector<dstd::Vector<Entry>> rows{{{"a", 1}}, {{"b", 2}}};
        Series map = test_types::make_map_string_i64(rows);
        // As an Arrow producer may name them.
        dftu_series& entries = *map.handle()->nested[0].series;
        entries.nested[0].name = "k";
        entries.nested[1].name = "v";
        const dstd::Vector<Field> fields{Field{
            "m", map_of(scalar(TypeId::LargeString), scalar(TypeId::Int64)),
            true}};
        DataFrame frame = test_types::frame({"m"}, std::move(map));
        dftu_utils_test::ok(match_offsets(frame, fields));
        const Series keys = frame.columns[0].child(0).child(0);
        CHECK(keys.type() == TypeId::LargeString);
        CHECK(keys.string_at(1) == "b");
    }

    TEST_CASE("a lookup probed block by block ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        HashJoin join = make_join(JoinHow::Lookup);
        dstd::Vector<std::uint8_t> matched(3, 0);
        (void)join.probe(keyed_frame(), &matched, 0);
    }

    TEST_CASE("a lookup probed block by block is fatal") {
        auto result = fresh_process::run(
            "a lookup probed block by block ends the process");
        CHECK(result.aborted_with(
            "join: a lookup join cannot be probed block by block"));
    }

    TEST_CASE("lookup conflicts for the wrong row count end the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        HashJoin join = make_join(JoinHow::Lookup);
        join.set_lookup_conflicts(dstd::Vector<std::int64_t>{-1});
    }

    TEST_CASE("lookup conflicts for the wrong row count are fatal") {
        auto result = fresh_process::run(
            "lookup conflicts for the wrong row count end the process");
        CHECK(result.aborted_with(
            "join: lookup conflicts do not match the right rows"));
    }

    TEST_CASE("left templates of the wrong count end the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        HashJoin join = make_join(JoinHow::Right);
        (void)join.flush(dstd::Vector<dstd::String>{"k", "v"},
                         dstd::Vector<Series>{});
    }

    TEST_CASE("left templates of the wrong count are fatal") {
        auto result = fresh_process::run(
            "left templates of the wrong count end the process");
        CHECK(result.aborted_with(
            "join: left templates do not match the left column count"));
    }
}
