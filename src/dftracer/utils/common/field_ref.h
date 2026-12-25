// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_FIELD_REF_H
#define DFTRACER_UTILS_COMMON_FIELD_REF_H

#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::common {

/// The explicit prefix that addresses a value inside the event's "args" object.
inline constexpr dstd::StringView ARGS_PREFIX = "args.";

/// Strip a leading "args." so a flat arg key is matched by its stored name.
/// Trace args are stored flat: a key that itself contains dots (e.g.
/// "cqe.raw_ns") is one member, not a nested object. Callers resolving a field
/// against the args map use this to reach such a key whether the query wrote it
/// bare ("cqe.raw_ns") or prefixed ("args.cqe.raw_ns"). A field that is exactly
/// "args." (no remainder) is left unchanged.
inline dstd::StringView strip_args_prefix(dstd::StringView field) {
    if (field.size() > ARGS_PREFIX.size() && field.starts_with(ARGS_PREFIX))
        return field.substr(ARGS_PREFIX.size());
    return field;
}

/// True when the path `field` names a value below "args": `args.x`, or
/// `args[0]` of args that are a list. Its flattened key starts with "args.".
inline bool has_args_prefix(dstd::StringView field) {
    return field.size() > ARGS_PREFIX.size() && field.starts_with("args") &&
           (field[4] == '.' || field[4] == '[');
}

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_FIELD_REF_H
