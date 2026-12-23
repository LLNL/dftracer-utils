// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SIMD_H
#define DFTRACER_UTILS_DSTD_SIMD_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>

/// Byte searches that read 16 bytes at a time with NEON or SSE2 and never
/// read outside their text. Each takes the offset `from` to start at; the
/// byte before it counts as the byte before the byte at `from`.
namespace dftracer::utils::dstd::simd {

/// Two adjacent bytes, neither of them NUL.
struct BytePair {
    char first;
    char second;
};

/// Most pairs one search takes.
inline constexpr std::size_t MAX_PAIRS = 16;

/// @brief The offset of the first byte of @p text from @p from on that ends
/// one of @p pairs, or that marks a fraction or an exponent of a number: '.',
/// 'e' or 'E' right after an ASCII digit; `text.size()` when there is none.
///
/// @p pairs holds at most @ref MAX_PAIRS pairs.
std::size_t find_pair_or_number_mark(StringView text, std::size_t from,
                                     Span<const BytePair> pairs) noexcept;

/// @brief @ref find_pair_or_number_mark, stopping also on @p byte.
std::size_t find_pair_number_mark_or_byte(StringView text, std::size_t from,
                                          Span<const BytePair> pairs,
                                          char byte) noexcept;

/// @brief The offset of the first byte of @p text from @p from on that is
/// @p a or @p b; `text.size()` when there is none.
std::size_t find_either_byte(StringView text, std::size_t from, char a,
                             char b) noexcept;

/// @brief The offset of the first byte of @p text from @p from on that ends
/// one of @p pairs or is @p byte; `text.size()` when there is none.
///
/// @p pairs holds at most @ref MAX_PAIRS pairs.
std::size_t find_pair_or_byte(StringView text, std::size_t from,
                              Span<const BytePair> pairs, char byte) noexcept;

/// @brief The offset of the first '\n' of @p text from @p from on, or
/// `text.size()` when there is none. @p backslash tells whether a '\\' lies
/// between @p from and that offset: a line that holds none has no name that
/// is written with an escape.
std::size_t find_line_end(StringView text, std::size_t from,
                          bool& backslash) noexcept;

}  // namespace dftracer::utils::dstd::simd

#endif  // DFTRACER_UTILS_DSTD_SIMD_H
