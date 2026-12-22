// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_COLUMN_NAME_H
#define DFTRACER_UTILS_COMMON_COLUMN_NAME_H

#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::common {

/// @brief Append `key` to `out` as a column name spells it.
///
/// A NUL is written as its JSON escape and a bracket as `\[` or `\]`, so the
/// name passes a C string and never reads as a list index. The backslashes
/// before a NUL, a bracket or the text of a NUL escape are doubled, so two
/// keys never share a name.
void append_column_key(dstd::String& out, dstd::StringView key);

/// @brief The key a column name spells: the inverse of @ref append_column_key.
///
/// With `index`, a bare `a[0].b` is also read as the flattened key `a.0.b`
/// events store a list item under; without it a bare bracket stays.
dstd::String decode_column_key(dstd::StringView name, bool index);

/// @brief @ref decode_column_key appended to `out`.
void append_decoded_key(dstd::String& out, dstd::StringView name, bool index);

/// @brief The flattened key events store column `name` under (`a[0]` as
/// `a.0`), with no copy when the name holds no backslash or bracket; else
/// decoded into `scratch`.
dstd::StringView flat_key_view(dstd::StringView name, dstd::String& scratch);

/// @brief The column name of `key`, with no copy when the key holds no NUL,
/// bracket or backslash; else encoded into `scratch`.
dstd::StringView column_name_view(dstd::StringView key, dstd::String& scratch);

/// @brief The key one key of a column path spells, with no copy when the
/// key holds no backslash; else decoded into `scratch`.
dstd::StringView column_key_view(dstd::StringView name, dstd::String& scratch);

/// @brief The key the first `end` bytes of column path `path` spell, where
/// `end` comes from @ref column_key_end; a backslash run before a list index
/// step is read with that step.
dstd::StringView column_key_view(dstd::StringView path, std::size_t end,
                                 dstd::String& scratch);

/// @brief Append the list index step `[index]` to a column name.
///
/// A key that ends in a backslash gets that run doubled first, so the step
/// does not read as an escaped bracket.
void append_column_index(dstd::String& out, std::size_t index);

/// @brief The size of the first key of a column path: up to its first `.` or
/// bare `[`, with an escaped bracket kept inside the key.
std::size_t column_key_end(dstd::StringView path);

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_COLUMN_NAME_H
