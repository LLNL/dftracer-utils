// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_PATH_JOIN_H
#define DFTRACER_UTILS_DUQL_PATH_JOIN_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/detail/ast.h>
#include <dftracer/utils/json/path_walk.h>

namespace dftracer::utils::duql {

/// The keys a field path names, joined once when a query is built so that a
/// record joins none. `args` holds the same for "args.<path>", the name a
/// bare field falls back to.
struct PathJoin {
    /// One joined form, as json::detail::join_path makes it for a column.
    struct Keys {
        dstd::String joined;
        dstd::Vector<json::detail::PathKey> keys;
        /// False when the path names no key (a bracket without a digit).
        bool valid = false;
        /// The path is one key as written: see json::detail::plain_key.
        bool plain = false;
        /// No key holds a quote, so a name compares as written.
        bool quote_free = false;
    };
    dstd::String source;
    Keys path;
    Keys args;
};

/// Joins `path` and its "args." form into `out`.
void fill_path_join(dstd::StringView path, PathJoin& out);

/// The @ref PathJoin of `path`.
dstd::SharedPtr<const PathJoin> make_path_join(dstd::StringView path);

/// Sets the join of every field of the leaves under `node` that has none.
void join_field_paths(detail::QueryNode& node);

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_PATH_JOIN_H
