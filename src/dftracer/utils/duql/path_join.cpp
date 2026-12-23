// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/path_join.h>
#include <dftracer/utils/json/path_walk.h>

#include <type_traits>
#include <variant>

namespace dftracer::utils::duql {

namespace {

void join_keys(dstd::StringView path, PathJoin::Keys& out,
               dstd::String& scratch) {
    out.plain = json::detail::plain_key(path);
    out.valid = json::detail::join_path(path, true, false, out.joined, out.keys,
                                        scratch);
    out.quote_free =
        out.plain || out.joined.find('"') == dstd::StringView::npos;
}

}  // namespace

void fill_path_join(dstd::StringView path, PathJoin& out) {
    // A read of a field built without a join fills its own on each record.
    static thread_local dstd::String scratch;
    static thread_local dstd::String args;
    out.source.assign(path);
    join_keys(path, out.path, scratch);
    args.assign("args.");
    args.append(path);
    join_keys(args, out.args, scratch);
}

dstd::SharedPtr<const PathJoin> make_path_join(dstd::StringView path) {
    auto join = dstd::make_shared<PathJoin>();
    fill_path_join(path, *join);
    return join;
}

void join_field_paths(detail::QueryNode& node) {
    std::visit(
        [](auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, detail::AndNode> ||
                          std::is_same_v<T, detail::OrNode>) {
                join_field_paths(*n.left);
                join_field_paths(*n.right);
            } else if constexpr (std::is_same_v<T, detail::NotNode>) {
                join_field_paths(*n.operand);
            } else if constexpr (!std::is_same_v<T, detail::ExprLeaf>) {
                if (!n.field.join || n.field.join->source != n.field.path)
                    n.field.join = make_path_join(n.field.path);
            }
        },
        node.data);
}

}  // namespace dftracer::utils::duql
