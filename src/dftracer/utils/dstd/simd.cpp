// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/simd.h>

#include <cstddef>
#include <cstdint>

#if defined(__aarch64__)
#include <arm_neon.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#endif

#if defined(_MSC_VER)
#define DFTRACER_UTILS_DSTD_SIMD_NOINLINE __declspec(noinline)
#else
#define DFTRACER_UTILS_DSTD_SIMD_NOINLINE __attribute__((noinline))
#endif

namespace dftracer::utils::dstd::simd {

namespace {

#if defined(__aarch64__)
#define DFTRACER_UTILS_DSTD_SIMD_VECTOR 1
constexpr std::size_t BITS = 4;
using Vec = uint8x16_t;

Vec splat(char c) { return vdupq_n_u8(static_cast<std::uint8_t>(c)); }
Vec load(const void* p) {
    return vld1q_u8(static_cast<const std::uint8_t*>(p));
}
// On masks of 0 and 0xFF, max is or and min is and; LLVM keeps these as one
// instruction where it widens or and and of compares to a shift pair.
Vec either(Vec a, Vec b) { return vmaxq_u8(a, b); }
Vec both(Vec a, Vec b) { return vminq_u8(a, b); }
Vec equal(Vec a, Vec b) { return vceqq_u8(a, b); }
Vec digit(Vec v) { return vcltq_u8(vsubq_u8(v, splat('0')), splat(10)); }
// `cur` moved one byte up, with the last byte of `prev` in front.
Vec before(Vec prev, Vec cur) { return vextq_u8(prev, cur, 15); }
std::uint64_t mask(Vec v) {
    return vget_lane_u64(
        vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(v), 4)), 0);
}
#elif defined(__SSE2__)
#define DFTRACER_UTILS_DSTD_SIMD_VECTOR 1
constexpr std::size_t BITS = 1;
using Vec = __m128i;

Vec splat(char c) { return _mm_set1_epi8(c); }
Vec load(const void* p) {
    return _mm_loadu_si128(static_cast<const __m128i*>(p));
}
Vec either(Vec a, Vec b) { return _mm_or_si128(a, b); }
Vec both(Vec a, Vec b) { return _mm_and_si128(a, b); }
Vec equal(Vec a, Vec b) { return _mm_cmpeq_epi8(a, b); }
// Unsigned: min(a, b) is a exactly when a <= b.
Vec at_most(Vec a, Vec b) { return _mm_cmpeq_epi8(_mm_min_epu8(a, b), a); }
Vec digit(Vec v) { return at_most(_mm_sub_epi8(v, splat('0')), splat(9)); }
Vec before(Vec prev, Vec cur) {
    return _mm_or_si128(_mm_slli_si128(cur, 1), _mm_srli_si128(prev, 15));
}
std::uint64_t mask(Vec v) {
    return static_cast<std::uint32_t>(_mm_movemask_epi8(v));
}
#else
#define DFTRACER_UTILS_DSTD_SIMD_VECTOR 0
#endif

#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
Vec lower(Vec v) { return v | splat(0x20); }

// Four vectors in a row, which one step of a loop tests at once.
struct Blocks {
    Vec v0, v1, v2, v3;
};
Blocks equal(const Blocks& b, Vec c) {
    return {equal(b.v0, c), equal(b.v1, c), equal(b.v2, c), equal(b.v3, c)};
}
Vec any(const Blocks& b) {
    return either(either(b.v0, b.v1), either(b.v2, b.v3));
}
#endif

bool is_digit(char c) { return c >= '0' && c <= '9'; }

// The pairs of a search, padded to NP by repeating the last one.
template <std::size_t NP>
struct Pairs {
    explicit Pairs(Span<const BytePair> p) : pairs(p) {
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
        for (std::size_t k = 0; k < NP; ++k) {
            const BytePair& q = p[k < p.size() ? k : p.size() - 1];
            firsts[k] = splat(q.first);
            seconds[k] = splat(q.second);
        }
#endif
    }
    bool scalar(char b, char c) const {
        for (const BytePair& q : pairs)
            if (b == q.first && c == q.second) return true;
        return false;
    }
    Span<const BytePair> pairs;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec vector(Vec b, Vec c, Vec hit) const {
        for (std::size_t k = 0; k < NP; ++k)
            hit = either(hit, both(equal(b, firsts[k]), equal(c, seconds[k])));
        return hit;
    }
    Vec firsts[NP > 0 ? NP : 1];
    Vec seconds[NP > 0 ? NP : 1];
#endif
};

// A pair, or a '.', 'e' or 'E' after a digit.
template <std::size_t NP>
struct PairOrNumberMark {
    PairOrNumberMark(Span<const BytePair> p, char)
        : pairs(p)
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
          ,
          es(splat('e')),
          dots(splat('.'))
#endif
    {
    }
    bool scalar(char b, char c) const {
        return pairs.scalar(b, c) ||
               ((c == '.' || (c | 0x20) == 'e') && is_digit(b));
    }
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec vector(Vec b, Vec c) const {
        return pairs.vector(
            b, c, both(either(equal(lower(c), es), equal(c, dots)), digit(b)));
    }
#endif
    Pairs<NP> pairs;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec es;
    Vec dots;
#endif
};

template <std::size_t NP>
struct PairOrByte {
    PairOrByte(Span<const BytePair> p, char y)
        : pairs(p),
          byte(y)
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
          ,
          bytes(splat(y))
#endif
    {
    }
    bool scalar(char b, char c) const {
        return pairs.scalar(b, c) || c == byte;
    }
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec vector(Vec b, Vec c) const {
        return pairs.vector(b, c, equal(c, bytes));
    }
#endif
    Pairs<NP> pairs;
    char byte;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec bytes;
#endif
};

// A pair, a number mark, or one byte.
template <std::size_t NP>
struct PairMarkOrByte {
    PairMarkOrByte(Span<const BytePair> p, char y)
        : test(p, y),
          byte(y)
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
          ,
          bytes(splat(y))
#endif
    {
    }
    bool scalar(char b, char c) const { return c == byte || test.scalar(b, c); }
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec vector(Vec b, Vec c) const {
        return either(test.vector(b, c), equal(c, bytes));
    }
#endif
    PairOrNumberMark<NP> test;
    char byte;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec bytes;
#endif
};

// Either of two bytes; the byte before is not read.
template <std::size_t>
struct EitherByte {
    EitherByte(Span<const BytePair>, BytePair either_of)
        : a(either_of.first),
          b(either_of.second)
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
          ,
          as(splat(either_of.first)),
          bs(splat(either_of.second))
#endif
    {
    }
    bool scalar(char, char c) const { return c == a || c == b; }
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec vector(Vec, Vec c) const { return either(equal(c, as), equal(c, bs)); }
#endif
    char a;
    char b;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    Vec as;
    Vec bs;
#endif
};

template <class Test>
std::size_t find_scalar(StringView text, std::size_t from, const Test& test) {
    for (std::size_t at = from; at < text.size(); ++at)
        if (test.scalar(at > 0 ? text[at - 1] : '\0', text[at])) return at;
    return text.size();
}

// Not inlined and building its own test, so each search keeps a small frame
// and the dispatch is a tail call.
template <template <std::size_t> class Of, std::size_t NP, class Arg>
DFTRACER_UTILS_DSTD_SIMD_NOINLINE std::size_t find(StringView text,
                                                   std::size_t from,
                                                   Span<const BytePair> pairs,
                                                   Arg arg) {
    const Of<NP> test(pairs, arg);
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    constexpr std::size_t STEP = 16;
    const std::size_t n = text.size();
    if (n < STEP) return find_scalar(text, from, test);
    const char* const data = text.data();
    const auto first_bit = [](std::uint64_t m) {
        return static_cast<std::size_t>(bits::ctz_u64(m)) / BITS;
    };
    // Only the last byte of `prev` is read, as the byte before `cur`.
    Vec prev = splat(from > 0 ? data[from - 1] : '\0');
    const char* cursor = data + from;
    // Two blocks a step, with one branch for both; the bound is a pointer so
    // the loop keeps one counter.
    if (n >= 2 * STEP) {
        const char* const stop = data + n - 2 * STEP;
        for (; cursor <= stop; cursor += 2 * STEP) {
            const Vec cur = load(cursor);
            const Vec next = load(cursor + STEP);
            const Vec h = test.vector(before(prev, cur), cur);
            const Vec g = test.vector(before(cur, next), next);
            if (mask(either(h, g)) != 0) {
                const auto base = static_cast<std::size_t>(cursor - data);
                if (const std::uint64_t m = mask(h)) return base + first_bit(m);
                return base + STEP + first_bit(mask(g));
            }
            prev = next;
        }
    }
    std::size_t at = static_cast<std::size_t>(cursor - data);
    if (n - at >= STEP) {
        const Vec cur = load(data + at);
        if (const std::uint64_t m = mask(test.vector(before(prev, cur), cur)))
            return at + first_bit(m);
        at += STEP;
    }
    if (at == n) return n;
    // The last block overlaps bytes already read, whose bits are dropped.
    const std::size_t seen = STEP - (n - at);
    const Vec last = load(data + n - STEP);
    const std::uint64_t m =
        mask(test.vector(before(splat('\0'), last), last)) >> (seen * BITS);
    return m != 0 ? at + first_bit(m) : n;
#else
    return find_scalar(text, from, test);
#endif
}

template <template <std::size_t> class Of, class Arg>
std::size_t find_pairs(StringView text, std::size_t from,
                       Span<const BytePair> pairs, Arg arg) {
    if (pairs.empty()) return find<Of, 0>(text, from, pairs, arg);
    if (pairs.size() == 1) return find<Of, 1>(text, from, pairs, arg);
    if (pairs.size() == 2) return find<Of, 2>(text, from, pairs, arg);
    if (pairs.size() <= 4) return find<Of, 4>(text, from, pairs, arg);
    if (pairs.size() <= 8) return find<Of, 8>(text, from, pairs, arg);
    return find<Of, MAX_PAIRS>(text, from, pairs, arg);
}

}  // namespace

std::size_t find_pair_or_number_mark(StringView text, std::size_t from,
                                     Span<const BytePair> pairs) noexcept {
    return find_pairs<PairOrNumberMark>(text, from, pairs, '\0');
}

std::size_t find_pair_number_mark_or_byte(StringView text, std::size_t from,
                                          Span<const BytePair> pairs,
                                          char byte) noexcept {
    return find_pairs<PairMarkOrByte>(text, from, pairs, byte);
}

std::size_t find_either_byte(StringView text, std::size_t from, char a,
                             char b) noexcept {
    return find<EitherByte, 0>(text, from, {}, BytePair{a, b});
}

std::size_t find_pair_or_byte(StringView text, std::size_t from,
                              Span<const BytePair> pairs, char byte) noexcept {
    return find_pairs<PairOrByte>(text, from, pairs, byte);
}

std::size_t find_line_end(StringView text, std::size_t from,
                          bool& backslash) noexcept {
    const std::size_t n = text.size();
    std::size_t at = from;
    bool seen = false;
#if DFTRACER_UTILS_DSTD_SIMD_VECTOR
    constexpr std::size_t STEP = 16;
    const char* const data = text.data();
    const Vec newline = splat('\n');
    const Vec slash = splat('\\');
    Vec esc = splat('\0');
    // Four blocks a step: one branch tells whether the newline is in them, and
    // the backslashes of the blocks before it gather in `esc`.
    for (; at + 4 * STEP <= n; at += 4 * STEP) {
        const Blocks text_at{load(data + at), load(data + at + STEP),
                             load(data + at + 2 * STEP),
                             load(data + at + 3 * STEP)};
        const Blocks ends = equal(text_at, newline);
        const Blocks slashes = equal(text_at, slash);
        if (mask(any(ends)) == 0) {
            esc = either(esc, any(slashes));
            continue;
        }
        std::uint64_t m;
        Vec in_block;
        std::size_t base;
        if ((m = mask(ends.v0)) != 0) {
            in_block = slashes.v0;
            base = 0;
        } else if ((m = mask(ends.v1)) != 0) {
            esc = either(esc, slashes.v0);
            in_block = slashes.v1;
            base = STEP;
        } else if ((m = mask(ends.v2)) != 0) {
            esc = either(esc, either(slashes.v0, slashes.v1));
            in_block = slashes.v2;
            base = 2 * STEP;
        } else {
            m = mask(ends.v3);
            esc =
                either(esc, either(either(slashes.v0, slashes.v1), slashes.v2));
            in_block = slashes.v3;
            base = 3 * STEP;
        }
        const std::size_t offset =
            static_cast<std::size_t>(bits::ctz_u64(m)) / BITS;
        const std::uint64_t before = (std::uint64_t{1} << (offset * BITS)) - 1;
        backslash = (mask(in_block) & before) != 0 || mask(esc) != 0;
        return at + base + offset;
    }
    seen = mask(esc) != 0;
#endif
    for (; at < n; ++at) {
        if (text[at] == '\n') {
            backslash = seen;
            return at;
        }
        if (text[at] == '\\') seen = true;
    }
    backslash = seen;
    return n;
}

}  // namespace dftracer::utils::dstd::simd
