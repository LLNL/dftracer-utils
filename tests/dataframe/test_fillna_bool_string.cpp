// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/series_bit.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

dftu_scalar str_scalar(dstd::CStringView t) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_STR;
    s.len = static_cast<std::uint32_t>(t.size());
    s.value.s = t.c_str();
    return s;
}

dftu_scalar i64_scalar(std::int64_t v) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = v;
    return s;
}

}  // namespace

TEST_CASE("fillna fills a bool column") {
    // False, null, True
    std::uint8_t bits = 0b100;
    std::uint8_t valid = 0b101;
    Series b = Series::flat(dftracer::utils::dataframe::TypeId::Bool, &bits, 3,
                            &valid);
    Series t = b.fillna(i64_scalar(1));
    REQUIRE(t.valid());
    CHECK(t.null_count() == 0);
    CHECK_FALSE(bit(t, 0));
    CHECK(bit(t, 1));
    CHECK(bit(t, 2));
    Series f = b.fillna(i64_scalar(0));
    REQUIRE(f.valid());
    CHECK_FALSE(bit(f, 1));
    CHECK(bit(f, 2));
}

TEST_CASE("fillna fills a string column") {
    const dstd::Vector<dstd::StringView> rows = {"a", "", "c"};
    const std::uint8_t valid = 0b101;
    Series s =
        Series::strings(dstd::Span<const dstd::StringView>(rows), &valid);
    Series r = s.fillna(str_scalar("x"));
    REQUIRE(r.valid());
    CHECK(r.null_count() == 0);
    CHECK(r.string_at(0) == "a");
    CHECK(r.string_at(1) == "x");
    CHECK(r.string_at(2) == "c");
}

TEST_CASE("fillna keeps large_string, flat and joined") {
    const Series part =
        make_large_utf8({"a", dstd::nullopt, "longer than twelve"});
    const Series* parts[] = {&part, &part};
    const Series both = dftu_utils_test::ok(concat_columns(parts));
    for (const Series* s : {&part, &both}) {
        const Series r = s->fillna(str_scalar("a fill longer than twelve"));
        REQUIRE(r.valid());
        CHECK(r.type() == TypeId::LargeString);
        CHECK(r.length() == s->length());
        CHECK(r.null_count() == 0);
        for (std::int64_t i = 0; i < r.length(); i += 3) {
            CHECK(r.string_at(i) == "a");
            CHECK(r.string_at(i + 1) == "a fill longer than twelve");
            CHECK(r.string_at(i + 2) == "longer than twelve");
        }
    }
    CHECK_FALSE(part.fillna(i64_scalar(1)).valid());
}

TEST_CASE("a fill of the wrong kind is refused") {
    const dstd::Vector<dstd::StringView> rows = {"a"};
    Series s = Series::strings(dstd::Span<const dstd::StringView>(rows));
    CHECK_FALSE(s.fillna(i64_scalar(1)).valid());
    std::uint8_t bits = 0;
    Series b = Series::flat(dftracer::utils::dataframe::TypeId::Bool, &bits, 1);
    CHECK_FALSE(b.fillna(str_scalar("x")).valid());
}
