// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_VALUE_PATH_H
#define DFTRACER_UTILS_JSON_VALUE_PATH_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/path_index.h>
#include <dftracer/utils/json/value.h>

#include <cstddef>
#include <utility>

namespace dftracer::utils::json {

namespace detail {

// Whether the member `name` starts the raw key path `rest`: the whole of it,
// or the keys before one of its dots.
inline bool starts_raw_path(dstd::StringView rest, dstd::StringView name) {
    return rest.starts_with(name) &&
           (name.size() == rest.size() || rest[name.size()] == '.');
}

template <typename Fn>
auto walk_raw_path(Value& node, dstd::StringView rest, bool more, Fn& fn)
    -> dstd::Optional<decltype(fn(node))> {
    if (!more) return fn(node);
    dstd::Optional<decltype(fn(node))> best;
    const Value::Type type = node.type();
    if (type == Value::Type::Object) {
        // No member beats the first one of the shortest name.
        const std::size_t dot = rest.find('.');
        const std::size_t shortest =
            dot == dstd::StringView::npos ? rest.size() : dot;
        std::size_t best_size = dstd::StringView::npos;
        node.for_each_member_while([&](dstd::StringView name, Value value) {
            if (name.size() >= best_size || !starts_raw_path(rest, name))
                return true;
            const bool deeper = name.size() < rest.size();
            auto got = walk_raw_path(
                value,
                deeper ? rest.substr(name.size() + 1) : dstd::StringView(),
                deeper, fn);
            if (!got) return true;
            best = std::move(got);
            best_size = name.size();
            return best_size != shortest;
        });
        return best;
    }
    if (type != Value::Type::Array) return best;
    const std::size_t end = rest.find('.');
    std::size_t want = 0;
    if (!read_digit_key(rest.substr(0, end), want)) return best;
    const bool deeper = end != dstd::StringView::npos;
    const dstd::StringView tail =
        deeper ? rest.substr(end + 1) : dstd::StringView();
    std::size_t index = 0;
    node.for_each_element_while([&](Value item) {
        if (index++ < want) return true;
        best = walk_raw_path(item, tail, deeper, fn);
        return false;
    });
    return best;
}

}  // namespace detail

/// What `fn` reads of the value the raw keys of `path` reach below `node`;
/// empty when no value is reached. `path` splits at each dot, so a leading
/// dot is an empty key. Shorter member names win, then line order, as in
/// JsonValue::at_column. An array takes a canonical decimal key as an index.
/// The first value reached settles the walk. `fn` may run on a value that a
/// shorter name beats later, so it keeps no state; its argument is valid only
/// inside that call.
template <typename Fn>
auto at_raw_path(Value& node, dstd::StringView path, Fn&& fn)
    -> dstd::Optional<decltype(fn(node))> {
    return detail::walk_raw_path(node, path, true, fn);
}

}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_VALUE_PATH_H
