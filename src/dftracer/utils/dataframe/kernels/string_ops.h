// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::duql {
struct CompiledPattern;
struct Substitution;
}  // namespace dftracer::utils::duql

namespace dftracer::utils::dataframe {

/// String predicates over a String/Binary column, each returning a Bool column.
/// A DICTIONARY input evaluates the predicate once per dictionary entry then
/// maps codes (O(dict + n)). Invalid (empty) for non-string inputs.
Series str_eq(const Series& v, dstd::StringView rhs);
Series str_contains(const Series& v, dstd::StringView needle);
Series str_starts_with(const Series& v, dstd::StringView prefix);

/// Bool mask of the duql pattern `p` over a String/Binary column; a row whose
/// match reaches the pattern's work limit is null.
Series str_pattern(const Series& v, const duql::CompiledPattern& p);

/// String column of `s` with every match of `p` replaced per `sub`; null rows
/// and rows whose match reaches the work limit are null.
Series str_regex_replace(const Series& v, const duql::CompiledPattern& p,
                         const duql::Substitution& sub);

/// Whether `pattern` is a regex with at least `group` capture groups, as
/// dftu_series_str_extract needs; the op returns no column for any other.
bool str_extract_accepts(dstd::StringView pattern, std::int64_t group);

/// Each row of a String column with @p piece before it (@p before) or after
/// it; a null row stays null. Invalid for a column that is not a string.
Series str_affix(const Series& v, dstd::StringView piece, bool before);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H
