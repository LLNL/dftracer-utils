// SPDX-License-Identifier: MIT
// The per-line code of Prefilter. CMake compiles this file twice: once as
// `plain`, and once, through prefilter_kernel_jcc.cpp, as `jcc` with the
// branch-padding flag against the Intel JCC erratum. The flag acts on the
// assembler, so it needs a second copy of the code and cannot be a
// per-function attribute.
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/literal_set.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/index/plan/prefilter_kernel.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>

#ifndef DFTRACER_UTILS_KERNEL_NS
#define DFTRACER_UTILS_KERNEL_NS plain
#endif

namespace dftracer::utils::trace::index::plan::DFTRACER_UTILS_KERNEL_NS {

namespace {

bool holds(duql::CompareOp op, int cmp) {
    switch (op) {
        case duql::CompareOp::Gt:
            return cmp > 0;
        case duql::CompareOp::Ge:
            return cmp >= 0;
        case duql::CompareOp::Lt:
            return cmp < 0;
        case duql::CompareOp::Le:
            return cmp <= 0;
        default:
            return true;
    }
}

// Doubles past this may round across the bound; such a value keeps the line.
constexpr double EXACT_DOUBLE = 9007199254740992.0;

bool is_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

// Whether the number from `p` (just after a key's colon) satisfies every bound
// of `r` and is one of its integers when it has some; true when it cannot be
// read exactly, since only a certain failure may drop the line.
bool number_holds(dstd::StringView rest, const Prefilter::Range& r) {
    const char* p = rest.data();
    const char* const end = p + rest.size();
    while (p < end && is_space(*p)) ++p;
    const char* tok = p;
    bool integer = true;
    while (p < end && ((*p >= '0' && *p <= '9') || *p == '-' || *p == '+' ||
                       *p == '.' || *p == 'e' || *p == 'E')) {
        if (*p == '.' || *p == 'e' || *p == 'E') integer = false;
        ++p;
    }
    if (p == tok) return false;
    std::int64_t iv = 0;
    double dv = 0;
    if (integer) {
        auto [q, ec] =
            dstd::from_chars({tok, static_cast<std::size_t>(p - tok)}, iv);
        if (ec != std::errc() || q != p) return true;
    } else {
        auto [q, ec] = dstd::from_chars_double(
            {tok, static_cast<std::size_t>(p - tok)}, dv);
        if (ec != std::errc() || q != p || std::fabs(dv) >= EXACT_DOUBLE)
            return true;
    }
    for (const auto& b : r.bounds) {
        int cmp = 0;
        if (integer && b.integral) {
            cmp = iv < b.ibound ? -1 : (iv > b.ibound ? 1 : 0);
        } else {
            const double v = integer ? static_cast<double>(iv) : dv;
            const double x =
                b.integral ? static_cast<double>(b.ibound) : b.dbound;
            if (std::fabs(v) >= EXACT_DOUBLE || std::fabs(x) >= EXACT_DOUBLE)
                continue;
            cmp = v < x ? -1 : (v > x ? 1 : 0);
        }
        if (!holds(b.op, cmp)) return false;
    }
    if (r.integers.empty()) return true;
    if (integer) {
        const std::uint64_t h =
            dstd::hash::splitmix64(static_cast<std::uint64_t>(iv)) >>
            Prefilter::filter_shift(r.filter.size());
        if (((r.filter[h >> 6] >> (h & 63)) & 1) == 0) return false;
        return std::binary_search(r.integers.begin(), r.integers.end(), iv);
    }
    return r.numbers.front() <= -EXACT_DOUBLE ||
           r.numbers.back() >= EXACT_DOUBLE ||
           std::binary_search(r.numbers.begin(), r.numbers.end(), dv);
}

// A key ending in the segment of `r` sits at `start`, preceded by its opening
// quote or a dot, followed by the closing quote, spaces and a colon. JSON may
// spell a key in escapes, which the search does not see, so a line with a
// backslash may hold.
template <class Find>
bool key_may_hold(dstd::StringView line, const Prefilter::Range& r, Find find) {
    const dstd::String& seg = r.segment;
    const char* const begin = line.data();
    const char* const end = begin + line.size();
    const std::size_t p = r.pivot;
    for (std::size_t at = 0;; ++at) {
        at = find(at);
        if (at == line.size()) return false;
        if (line[at] == '\\') return true;
        // The key starts at `at - p`, after its quote or dot.
        if (at < p + 1) continue;
        const char* start = begin + at - p;
        if (static_cast<std::size_t>(end - start) < seg.size() ||
            (start[-1] != '"' && start[-1] != '.') ||
            std::memcmp(start, seg.data(), seg.size()) != 0)
            continue;
        const char* q = start + seg.size();
        while (q < end && is_space(*q)) ++q;
        if (q < end && *q == ':' &&
            number_holds(
                dstd::StringView(q + 1, static_cast<std::size_t>(end - q - 1)),
                r))
            return true;
    }
}

bool range_may_hold(dstd::StringView line, const Prefilter::Range& r) {
    const char pivot = r.segment[r.pivot];
    if (!r.pair)
        return key_may_hold(line, r, [&](std::size_t at) {
            return dstd::simd::find_either_byte(line, at, pivot, '\\');
        });
    const dstd::simd::BytePair pair{r.segment[r.pivot - 1], pivot};
    return key_may_hold(line, r, [&](std::size_t at) {
        return dstd::simd::find_pair_or_byte(line, at, {&pair, 1}, '\\');
    });
}

// memchr on the pivot byte, then compare: several times faster than memmem
// or string_view::find, which cost more per line than parsing it.
bool contains(dstd::StringView line, dstd::StringView n, std::size_t p) {
    if (line.size() < n.size()) return false;
    const char* begin = line.data();
    const char* last = begin + (line.size() - n.size()) + p;
    for (const char* cur = begin + p; cur <= last;) {
        const char* hit = static_cast<const char*>(
            std::memchr(cur, n[p], static_cast<std::size_t>(last - cur) + 1));
        if (!hit) return false;
        if (std::memcmp(hit - p, n.data(), n.size()) == 0) return true;
        cur = hit + 1;
    }
    return false;
}

// JSON may spell any byte of a key or a string as an escape, which neither a
// needle nor a key test sees, so a line with a backslash is never dropped.
bool has_escape(dstd::StringView line) {
    return std::memchr(line.data(), '\\', line.size()) != nullptr;
}

bool is_digit(char c) { return c >= '0' && c <= '9'; }

// Whether a JSON value may start right after `c`.
bool is_value_start(char c) {
    return c == ':' || c == ',' || c == '[' || is_space(c);
}

// The length of the exponent that starts `s`, or 0 when none does.
std::size_t exponent_size(dstd::StringView s) {
    if (s.empty() || (s[0] | 0x20) != 'e') return 0;
    std::size_t q = 1;
    if (q < s.size() && (s[q] == '+' || s[q] == '-')) ++q;
    if (q == s.size() || !is_digit(s[q])) return 0;
    while (q < s.size() && is_digit(s[q])) ++q;
    return q;
}

// Whether the number around the fraction or exponent mark at `mark` equals
// one of `numbers`, or cannot be read exactly, as 99.99999999999999999, which
// a double rounds to 100. Only a number at a value start counts, so the digits
// inside a string are not one.
bool mark_holds(dstd::StringView line, std::size_t mark,
                dstd::Span<const double> numbers) {
    const char* const begin = line.data();
    const char* const end = begin + line.size();
    const char* first = begin + mark - 1;
    while (first > begin && (is_digit(first[-1]) || first[-1] == '.')) --first;
    if (first > begin && first[-1] == '-') --first;
    if (first > begin && !is_value_start(first[-1])) return false;
    const char* last = begin + mark + 1;
    if (line[mark] == '.') {
        if (last == end || !is_digit(*last)) return false;
        while (last < end && is_digit(*last)) ++last;
        last += exponent_size({last, static_cast<std::size_t>(end - last)});
    } else {
        if (last < end && (*last == '+' || *last == '-')) ++last;
        if (last == end || !is_digit(*last)) return false;
        while (last < end && is_digit(*last)) ++last;
    }
    double v = 0;
    auto [q, ec] = dstd::from_chars_double(
        {first, static_cast<std::size_t>(last - first)}, v);
    if (ec != std::errc() || q != last || std::fabs(v) >= EXACT_DOUBLE)
        return true;
    for (const double n : numbers)
        if (v == n || std::fabs(n) >= EXACT_DOUBLE) return true;
    return false;
}

// For a search of number marks alone.
constexpr dstd::Span<const dstd::simd::BytePair> NO_PAIRS;

// Whether `hit` takes a place of `line` that the search FIND(line, from,
// what...) stops at.
template <auto FIND, class Hit, class... What>
bool any_stop(dstd::StringView line, const Hit& hit, const What&... what) {
    for (std::size_t at = 0;; ++at) {
        at = FIND(line, at, what...);
        if (at == line.size()) return false;
        if (hit(at)) return true;
    }
}

// Whether `line` holds a number written with a fraction or an exponent that
// equals one of `numbers`.
bool marked_value_in(dstd::StringView line, dstd::Span<const double> numbers) {
    return any_stop<dstd::simd::find_pair_or_number_mark>(
        line, [&](std::size_t at) { return mark_holds(line, at, numbers); },
        NO_PAIRS);
}

// Whether the search stopped at `at` on a fraction or exponent mark.
bool is_number_mark(dstd::StringView line, std::size_t at) {
    return (line[at] == '.' || (line[at] | 0x20) == 'e') && at > 0 &&
           is_digit(line[at - 1]);
}

// Whether a needle of the Test::Pairs clause `c` sits with its pair ending at
// `at`.
bool needle_ends_at(const Prefilter::Parts& parts, std::size_t c,
                    dstd::StringView line, std::size_t at) {
    if (at == 0) return false;
    const auto& pairs = parts.pairs[c];
    std::size_t j = 0;
    while (j < pairs.size() &&
           (pairs[j].first != line[at - 1] || pairs[j].second != line[at]))
        ++j;
    if (j == pairs.size()) return false;
    if (at + 1 < line.size()) {
        const auto b = static_cast<unsigned char>(line[at + 1]);
        if (((parts.pair_next[c][4 * j + (b >> 6)] >> (b & 63)) & 1) == 0)
            return false;
    }
    const auto& needles = parts.clauses[c];
    const auto& order = parts.by_pair[c];
    const auto& first = parts.pair_first[c];
    for (std::size_t i = first[j]; i < first[j + 1]; ++i) {
        const std::uint32_t k = order[i];
        const dstd::String& n = needles[k];
        const std::size_t p = parts.pivots[c][k] + 1;
        if (at < p || line.size() - (at - p) < n.size()) continue;
        if (p + 1 < n.size() && line[at + 1] != n[p + 1]) continue;
        if (std::memcmp(line.data() + at - p, n.data(), n.size()) == 0)
            return true;
    }
    return false;
}

// Whether `line` holds a needle of the Test::Pairs clause `c` of integer
// needles, or a number with a fraction or an exponent equal to one of its
// values. A needle holds only digits and '-', so a '.' or a letter the search
// stops on is the mark.
bool numbers_in(const Prefilter::Parts& parts, std::size_t c,
                dstd::StringView line) {
    return any_stop<dstd::simd::find_pair_or_number_mark>(
        line,
        [&](std::size_t at) {
            if (line[at] == '.' || (line[at] | 0x20) == 'e')
                return mark_holds(line, at, parts.numbers[c]);
            return needle_ends_at(parts, c, line, at);
        },
        parts.pairs[c]);
}

// Whether `line` holds a needle of the Test::Pairs clause `c` of strings, or
// an escape, which may spell one.
bool strings_in(const Prefilter::Parts& parts, std::size_t c,
                dstd::StringView line) {
    return any_stop<dstd::simd::find_pair_or_byte>(
        line,
        [&](std::size_t at) {
            return line[at] == '\\' || needle_ends_at(parts, c, line, at);
        },
        parts.pairs[c], '\\');
}

// Whether `line` holds a needle of the Test::Pairs clause `c` of numbers and
// strings, a number with a fraction or an exponent equal to one of its
// values, or an escape.
bool mixed_in(const Prefilter::Parts& parts, std::size_t c,
              dstd::StringView line) {
    return any_stop<dstd::simd::find_pair_number_mark_or_byte>(
        line,
        [&](std::size_t at) {
            return line[at] == '\\' ||
                   (is_number_mark(line, at) &&
                    mark_holds(line, at, parts.numbers[c])) ||
                   needle_ends_at(parts, c, line, at);
        },
        parts.pairs[c], '\\');
}

// Whether the Test::Needles clause `c`, whose needles are not in `line`, may
// still hold: one of its integers written with a fraction or an exponent, or
// an escape for a clause with a string needle. A clause of integer needles
// needs no escape test, since a number holds no escape.
bool clause_misses_hold(const Prefilter::Parts& parts, std::size_t c,
                        dstd::StringView line) {
    const auto& numbers = parts.numbers[c];
    if (numbers.empty()) return has_escape(line);
    if (numbers.size() == parts.clauses[c].size())
        return marked_value_in(line, numbers);
    return any_stop<dstd::simd::find_pair_number_mark_or_byte>(
        line,
        [&](std::size_t at) {
            return line[at] == '\\' || mark_holds(line, at, numbers);
        },
        NO_PAIRS, '\\');
}

// Whether `line` may hold the clause `c`; `bits` are the hits of
// `parts.literals`, or null to look for each needle.
bool clause_may_hold(const Prefilter::Parts& parts, std::size_t c,
                     dstd::StringView line, const std::uint64_t* bits) {
    switch (parts.tests[c]) {
        case Prefilter::Test::Pairs:
            if (parts.numbers[c].empty()) return strings_in(parts, c, line);
            if (parts.numbers[c].size() == parts.clauses[c].size())
                return numbers_in(parts, c, line);
            return mixed_in(parts, c, line);
        case Prefilter::Test::Needles:
            break;
    }
    if (bits) {
        const auto& mask = parts.masks[c];
        for (std::size_t w = 0; w < mask.size(); ++w)
            if ((bits[w] & mask[w]) != 0) return true;
    } else {
        for (std::size_t k = 0; k < parts.clauses[c].size(); ++k)
            if (contains(line, parts.clauses[c][k], parts.pivots[c][k]))
                return true;
    }
    return clause_misses_hold(parts, c, line);
}

bool may_match_with(const Prefilter::Parts& parts, dstd::StringView line,
                    const std::uint64_t* bits) {
    for (std::size_t c = 0; c < parts.clauses.size(); ++c)
        if (!clause_may_hold(parts, c, line, bits)) return false;
    for (const auto& r : parts.ranges)
        if (!range_may_hold(line, r)) return false;
    return true;
}

bool may_match_per_needle(const Prefilter::Parts& parts,
                          dstd::StringView line) {
    return may_match_with(parts, line, nullptr);
}

bool may_match(const Prefilter::Parts& parts, dstd::StringView line) {
    if (!parts.literals) return may_match_with(parts, line, nullptr);
    return may_match_with(parts, line, parts.literals.scan(line));
}

bool gate_may_match(const Prefilter::Parts& parts, Prefilter::GateState& state,
                    dstd::StringView line) {
    if (!state.on) return true;
    const bool pass = may_match(parts, line);
    state.passed += pass ? 1 : 0;
    if (++state.checked == Prefilter::CHECK_WINDOW &&
        static_cast<double>(state.passed) >
            Prefilter::MAX_PASS_RATE * static_cast<double>(state.checked))
        state.on = false;
    return pass;
}

}  // namespace

const PrefilterKernel& kernel() {
    static constexpr PrefilterKernel TABLE{may_match, may_match_per_needle,
                                           gate_may_match};
    return TABLE;
}

}  // namespace dftracer::utils::trace::index::plan::DFTRACER_UTILS_KERNEL_NS
