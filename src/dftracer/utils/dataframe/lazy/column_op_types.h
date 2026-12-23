// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_COLUMN_OP_TYPES_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_COLUMN_OP_TYPES_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::dataframe::lazy_internal {

/// The type of the column that the built-in column op `op` writes, found
/// before the plan runs: from the op's name, the type of its column (`first`),
/// the type of its second column (`second`, null when it has none or its type
/// is not known) and its arguments `a`, `b` and `text`.
///
/// None where the library has no rule: an op that a user or a plugin
/// registered, or a built-in op that is not listed here. The caller then types
/// the column Unknown, and the plan waits until it runs. The call runs no op,
/// reads no data and never logs. Its cost does not grow with the rows or with a
/// count in `a`; a time zone name costs one lookup in the zone database.
///
/// Every rule is exact: it gives none exactly where the op refuses before it
/// reads a row, and the type that the op writes otherwise. Each op lists the
/// kinds of column type it reads, and a column of another kind has no type. The
/// rules also refuse an option that the executor reads as an error (see
/// dftu_dataframe_column_op), a cast the kernel does not support, a
/// `str_extract` pattern or group that does not compile, a format the calendar
/// does not parse, and a zone name that the zone database does not hold. The
/// one op that reads a scalar of any kind is `mul_scalar`: its kernel reads a
/// text or null scalar as zero. No call keeps a copy of `text` that the
/// database does not hold.
dstd::Optional<DataType> column_op_type(
    dstd::StringView op, const DataType& first, const DataType* second,
    const dftu_scalar& a, const dftu_scalar& b, dstd::StringView text);

/// The number of ops that have a rule, and the name of the op at `index` in
/// table order, for a test that every rule has a case.
std::size_t column_op_rule_count() noexcept;
dstd::StringView column_op_rule_name(std::size_t index) noexcept;

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_COLUMN_OP_TYPES_H
