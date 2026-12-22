// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstddef>

using namespace dftracer::utils;

namespace {

dstd::String name_of(dstd::StringView key) {
    dstd::String out;
    common::append_column_key(out, key);
    return out;
}

}  // namespace

TEST_CASE("every short key round trips through its column name") {
    constexpr char ALPHABET[] = {'\\', '[', ']', 'u', '0', 'a', '\0', '.'};
    constexpr std::size_t LETTERS = sizeof(ALPHABET);
    dstd::Vector<dstd::String> names;
    for (std::size_t len = 0; len <= 5; ++len) {
        std::size_t count = 1;
        for (std::size_t i = 0; i < len; ++i) count *= LETTERS;
        for (std::size_t code = 0; code < count; ++code) {
            dstd::String key;
            for (std::size_t i = 0, c = code; i < len; ++i, c /= LETTERS)
                key += ALPHABET[c % LETTERS];
            const dstd::String name = name_of(key);
            CHECK(name.find('\0') == dstd::String::npos);
            CHECK(common::decode_column_key(name, false) == key);
            const std::size_t dot = name.find('.');
            CHECK(common::column_key_end(name) ==
                  (dot == dstd::String::npos ? name.size() : dot));
            names.push_back(name);
        }
    }
    std::sort(names.begin(), names.end());
    CHECK(std::unique(names.begin(), names.end()) == names.end());
}

TEST_CASE("an index step after a key that ends in a backslash keeps it") {
    dstd::String path = name_of("e\\");
    common::append_column_index(path, 0);
    CHECK(path == "e\\\\[0]");
    CHECK(common::decode_column_key(path, true) == "e\\.0");
    CHECK(common::column_key_end(path) == 3);
    dstd::String scratch;
    CHECK(common::column_key_view(path, 3, scratch) == "e\\");
    CHECK(common::column_key_view("a\\[0\\]b", scratch) == "a[0]b");
    CHECK(common::column_key_view("plain", scratch).data() != scratch.data());
}

TEST_CASE("a bare bracket ends a key and an escaped one does not") {
    CHECK(common::column_key_end("a\\[0\\]b.c") == 7);
    CHECK(common::column_key_end("a[0].b") == 1);
    CHECK(common::column_key_end("a\\\\[0]") == 3);
    CHECK(common::decode_column_key("a[0].b", true) == "a.0.b");
    CHECK(common::decode_column_key("a[0].b", false) == "a[0].b");
}
