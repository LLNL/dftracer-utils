// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstddef>

using namespace dftracer::utils;

namespace {

// Bytes 2k and 2k + 1 of `text` make pair k.
dstd::Vector<dstd::simd::BytePair> pairs_of(dstd::StringView text) {
    dstd::Vector<dstd::simd::BytePair> out;
    for (std::size_t i = 0; i + 1 < text.size(); i += 2)
        out.push_back({text[i], text[i + 1]});
    return out;
}

// The plain loop the SIMD search must agree with.
std::size_t naive(dstd::StringView s, std::size_t from,
                  dstd::StringView pairs) {
    const auto all = pairs_of(pairs);
    for (std::size_t i = from; i < s.size(); ++i) {
        if (i == 0) continue;
        for (const auto& p : all)
            if (s[i - 1] == p.first && s[i] == p.second) return i;
        if ((s[i] == 'e' || s[i] == 'E' || s[i] == '.') && s[i - 1] >= '0' &&
            s[i - 1] <= '9')
            return i;
    }
    return s.size();
}

std::size_t naive_pair_or_byte(dstd::StringView s, std::size_t from,
                               dstd::StringView pairs, char byte) {
    const auto all = pairs_of(pairs);
    for (std::size_t i = from; i < s.size(); ++i) {
        if (s[i] == byte) return i;
        if (i == 0) continue;
        for (const auto& p : all)
            if (s[i - 1] == p.first && s[i] == p.second) return i;
    }
    return s.size();
}

std::size_t naive_pair_mark_or_byte(dstd::StringView s, std::size_t from,
                                    dstd::StringView pairs, char byte) {
    const std::size_t at = naive(s, from, pairs);
    for (std::size_t i = from; i < at; ++i)
        if (s[i] == byte) return i;
    return at;
}

std::size_t naive_either(dstd::StringView s, std::size_t from, char a, char b) {
    for (std::size_t i = from; i < s.size(); ++i)
        if (s[i] == a || s[i] == b) return i;
    return s.size();
}

std::size_t found(dstd::StringView s, std::size_t from = 0,
                  dstd::StringView pairs = {}) {
    const auto p = pairs_of(pairs);
    return dstd::simd::find_pair_or_number_mark(s, from, p);
}

// The loops compare tens of millions of results, and a CHECK that passes costs
// more than the search it checks, so only a mismatch reaches doctest.
template <class T>
void check_same(const T& got, const T& want) {
    if (!(got == want)) CHECK(got == want);
}

}  // namespace

TEST_CASE("find_pair_or_number_mark finds a mark after a digit") {
    CHECK(found("") == 0);
    CHECK(found("e") == 1);
    CHECK(found("abc") == 3);
    CHECK(found("1E") == 1);
    CHECK(found("{\"name\":\"r\",\"ts\":1e2}") == 18);
    CHECK(found("{\"name\":\"read\",\"size\":5,\"x\":\"9e\"}") == 30);
    CHECK(found("{\"n\":99.5}") == 7);
    CHECK(found(".5a.-.") == 6);
    // 0x45 and 0x65 fold to 'e', and no other byte does.
    CHECK(found("1\x05"
                "1\x25"
                "1\x85"
                "1\xc5"
                "1\xe5") == 10);
    // 0x0e folds to '.', and a '.' is never folded.
    CHECK(found("1\x0e"
                "1\xae") == 4);
    // '/' and ':' are next to the digits and are not digits.
    CHECK(found("/e:e") == 4);
}

TEST_CASE("find_pair_or_number_mark finds the given pairs") {
    CHECK(found("abc", 0, "bc") == 2);
    CHECK(found("abc", 0, "ac") == 3);
    CHECK(found("a7e", 0, "a7") == 1);
    CHECK(found("a7e", 2, "a7") == 2);
    CHECK(found("x-12", 0, "12-1") == 2);
    CHECK(found("xxxxxxxxxxxxxxxxxxxxxxx79", 0, "79") == 24);
    // The byte before the start is the byte before the start's byte.
    CHECK(found("1e", 1) == 1);
    CHECK(found("ae", 1) == 2);
    CHECK(found("77", 1, "77") == 1);
    CHECK(found("xxxxxxxxxxxxxxxxxxxxxx77", 23, "77") == 23);
}

TEST_CASE("find_pair_or_number_mark agrees with a plain loop") {
    const char fill[] = {'x', '5'};
    for (const dstd::StringView bytes :
         {"", "x#", "x#5!", "x#5!7#", "x#5!7#a!"})
        for (const char f : fill)
            for (std::size_t n = 0; n < 70; ++n)
                for (std::size_t at = 0; at <= n; ++at)
                    for (const char mark : {'e', 'E', '.', '#', '!'})
                        for (const char before : {'7', 'a'}) {
                            dstd::String s(n, f);
                            if (at < n) s[at] = mark;
                            if (at > 0 && at < n) s[at - 1] = before;
                            for (std::size_t from = 0; from <= n; ++from) {
                                check_same(found(s, from, bytes),
                                           naive(s, from, bytes));
                                const dstd::StringView tail =
                                    dstd::StringView(s).substr(from);
                                check_same(found(tail, 0, bytes),
                                           naive(tail, 0, bytes));
                            }
                        }
}

TEST_CASE("find_pair_or_number_mark reads only its text") {
    // A digit just before the text does not count, and a match just after it
    // is not found.
    const dstd::String s = "1" + dstd::String(40, 'E') + "1E";
    for (std::size_t len = 0; len <= 40; ++len)
        CHECK(found(dstd::StringView(s).substr(1, len)) == len);
    const dstd::String d = "1" + dstd::String(40, '.') + "1.";
    for (std::size_t len = 0; len <= 40; ++len)
        CHECK(found(dstd::StringView(d).substr(1, len)) == len);
    const dstd::String t = dstd::String(40, 'x') + "1E";
    for (std::size_t len = 0; len <= 41; ++len)
        CHECK(found(dstd::StringView(t.data(), len)) == len);
    const dstd::String u = "#" + dstd::String(40, 'x') + "x#";
    for (std::size_t len = 0; len <= 41; ++len)
        CHECK(found(dstd::StringView(u).substr(1, len), 0, "#x") == len);
    for (std::size_t len = 0; len <= 41; ++len)
        CHECK(found(dstd::StringView(u.data(), len), 0, "x#") == len);
}

TEST_CASE("find_pair_or_byte agrees with a plain loop") {
    // 0 to 16 pairs, so each padded width is used, the last pair at the end.
    const dstd::StringView sets[] = {"",
                                     "x#",
                                     "x#5!",
                                     "x#5!7#",
                                     "x#5!7#a!b!",
                                     "x#5!7#a!b!c!d!e!f!",
                                     "x#5!7#a!b!c!d!e!f!g!h!i!j!k!l!m!"};
    for (const dstd::StringView bytes : sets)
        for (std::size_t n = 0; n < 70; ++n)
            for (std::size_t at = 0; at <= n; ++at)
                for (const char mark : {'%', '#', '!', 'y'})
                    for (const char before : {'7', 'm', 'z'}) {
                        dstd::String s(n, 'y');
                        if (at < n) s[at] = mark;
                        if (at > 0 && at < n) s[at - 1] = before;
                        const auto p = pairs_of(bytes);
                        for (std::size_t from = 0; from <= n; ++from)
                            check_same(
                                dstd::simd::find_pair_or_byte(s, from, p, '%'),
                                naive_pair_or_byte(s, from, bytes, '%'));
                    }
}

TEST_CASE("find_pair_number_mark_or_byte agrees with a plain loop") {
    const dstd::StringView sets[] = {"", "x#", "x#5!7#a!b!",
                                     "x#5!7#a!b!c!d!e!f!g!h!i!j!k!l!m!"};
    for (const dstd::StringView bytes : sets)
        for (std::size_t n = 0; n < 70; ++n)
            for (std::size_t at = 0; at <= n; ++at)
                for (const char mark : {'%', '#', 'e', 'E', '.', 'y'})
                    for (const char before : {'7', 'x', 'm'}) {
                        dstd::String s(n, 'y');
                        if (at < n) s[at] = mark;
                        if (at > 0 && at < n) s[at - 1] = before;
                        if (n > 3 && at + 2 < n) s[n - 1] = '%';
                        const auto p = pairs_of(bytes);
                        for (std::size_t from = 0; from <= n; ++from)
                            check_same(
                                dstd::simd::find_pair_number_mark_or_byte(
                                    s, from, p, '%'),
                                naive_pair_mark_or_byte(s, from, bytes, '%'));
                    }
    const dstd::String u = "1" + dstd::String(40, 'x') + "%1e";
    for (std::size_t len = 0; len <= 40; ++len)
        CHECK(dstd::simd::find_pair_number_mark_or_byte(
                  dstd::StringView(u).substr(1, len), 0, {}, '%') == len);
}

TEST_CASE("find_either_byte agrees with a plain loop") {
    CHECK(dstd::simd::find_either_byte("", 0, 'a', 'b') == 0);
    CHECK(dstd::simd::find_either_byte("xxb", 0, 'a', 'b') == 2);
    CHECK(dstd::simd::find_either_byte("axb", 1, 'a', 'b') == 2);
    for (std::size_t n = 0; n < 70; ++n)
        for (std::size_t at = 0; at <= n; ++at)
            for (const char mark : {'a', 'b', 'y'})
                for (std::size_t second = 0; second <= n; second += 7) {
                    dstd::String s(n, 'y');
                    if (at < n) s[at] = mark;
                    if (second < n) s[second] = 'b';
                    for (std::size_t from = 0; from <= n; ++from)
                        check_same(
                            dstd::simd::find_either_byte(s, from, 'a', 'b'),
                            naive_either(s, from, 'a', 'b'));
                }
}

TEST_CASE("find_pair_or_byte and find_either_byte read only their text") {
    const auto xh = pairs_of("x#");
    const dstd::String u = "#" + dstd::String(40, 'x') + "x#%";
    for (std::size_t len = 0; len <= 41; ++len) {
        const dstd::StringView in = dstd::StringView(u).substr(1, len);
        CHECK(dstd::simd::find_pair_or_byte(in, 0, xh, '%') == len);
        CHECK(dstd::simd::find_either_byte(in, 0, '#', '%') == len);
    }
    // A pair needs its first byte inside the text.
    const auto hx = pairs_of("#x");
    for (std::size_t len = 0; len <= 41; ++len)
        CHECK(dstd::simd::find_pair_or_byte(dstd::StringView(u).substr(1, len),
                                            0, hx, '%') == len);
}

namespace {

// The plain loop find_line_end must agree with.
std::size_t naive_line_end(dstd::StringView s, std::size_t from,
                           bool& backslash) {
    backslash = false;
    for (std::size_t i = from; i < s.size(); ++i) {
        if (s[i] == '\n') return i;
        if (s[i] == '\\') backslash = true;
    }
    return s.size();
}

}  // namespace

TEST_CASE(
    "find_line_end finds the newline and tells of a backslash before it") {
    bool bs = true;
    CHECK(dstd::simd::find_line_end("", 0, bs) == 0);
    CHECK_FALSE(bs);
    CHECK(dstd::simd::find_line_end("ab\ncd", 0, bs) == 2);
    CHECK_FALSE(bs);
    CHECK(dstd::simd::find_line_end("a\\b\ncd", 0, bs) == 3);
    CHECK(bs);
    // A backslash after the newline is the next line's.
    CHECK(dstd::simd::find_line_end("ab\nc\\d", 0, bs) == 2);
    CHECK_FALSE(bs);
    CHECK(dstd::simd::find_line_end("ab\nc\\d\n", 3, bs) == 6);
    CHECK(bs);
    for (std::size_t n = 0; n < 200; n += 3)
        for (std::size_t nl = 0; nl <= n; nl += 5)
            for (std::size_t esc = 0; esc <= n; esc += 11) {
                dstd::String s(n, 'y');
                if (nl < n) s[nl] = '\n';
                if (esc < n && esc != nl) s[esc] = '\\';
                for (std::size_t from = 0; from <= n; from += 2) {
                    bool want_bs;
                    const std::size_t want = naive_line_end(s, from, want_bs);
                    bool got_bs = !want_bs;
                    check_same(dstd::simd::find_line_end(s, from, got_bs),
                               want);
                    check_same(got_bs, want_bs);
                }
            }
}
