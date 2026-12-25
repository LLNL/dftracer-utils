// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/plan/chunk_pruner.h>
#include <dftracer/utils/trace/index/plan/condition.h>
#include <dftracer/utils/trace/index/plan/file_index_data.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>

namespace dftracer::utils::trace::index::plan {

using fileio::get_logical_path;

namespace {

// Chunk i is gzip member i; every member is a candidate until a Condition
// rules it out, whether or not the index holds data for it.
dstd::Result<void> load_chunks(FileIndexData& ctx) {
    const auto loaded = trace::index::spans(*ctx.snapshot, *ctx.file);
    if (!loaded) return loaded.error();
    const auto& spans = *loaded;
    ctx.total_chunks = spans.size();
    for (std::uint64_t i = 0; i < spans.size(); ++i) {
        ctx.all_chunks.insert(ctx.all_chunks.end(), i);
        if (spans[i].first_line_num > 0 &&
            spans[i].last_line_num >= spans[i].first_line_num)
            ctx.chunk_lines[i] =
                spans[i].last_line_num - spans[i].first_line_num + 1;
    }
    return {};
}

// Array positions an any() leaf is expanded over, per file; wider arrays keep
// the leaf as is, which prunes nothing, to bound the work per chunk.
constexpr std::size_t MAX_ANY_POSITIONS = 256;

bool is_position(dstd::StringView digits) {
    return !digits.empty() &&
           std::all_of(digits.begin(), digits.end(), dstd::is_ascii_digit);
}

using Positions = dstd::HashMap<dstd::String, dstd::Vector<dstd::String>>;

// For each any() path, the catalog paths `<path>.<k>` in position order
// (`args.<path>.<k>` for a dftracer arg written without the prefix). A path
// that a record may hold elsewhere or as one text has no entry.
Positions any_positions(FileIndexData& ctx, const Query& query) {
    Positions out;
    dstd::Vector<dstd::Pair<std::uint64_t, dstd::String>> found;
    using trace::index::store::PathType;
    for (const dstd::String& path : query.any_paths()) {
        const bool bare = !path.starts_with("args.");
        // A type declared for the list is not that of its positions.
        const auto name =
            ctx.by_path ? ctx.written_name(path) : ctx.evidence_name(path);
        if (bare && (ctx.fixed_field(path) || !name)) continue;
        found.clear();
        const dstd::String base = !bare ? common::decode_column_key(path, true)
                                  : ctx.by_path ? *name
                                                : dstd::fmt<"args.{}">(*name);
        // A long list can be stored as one value, with no path per position.
        const auto& stat = ctx.path_stat(base);
        if (stat && stat->type != PathType::Object && stat->may_hide_paths())
            continue;
        ctx.for_each_below(base, [&](dstd::StringView p, const auto&) {
            const dstd::StringView k = p.substr(base.size() + 1);
            if (!is_position(k)) return true;
            if (const auto position = dstd::from_chars<std::uint64_t>(k)) {
                dstd::String key;
                common::append_column_key(key, p);
                found.emplace_back(*position, std::move(key));
            }
            return true;
        });
        std::sort(found.begin(), found.end());
        auto& paths = out[path];
        for (auto& [k, p] : found) paths.push_back(std::move(p));
    }
    return out;
}

template <class Leaf>
duql::detail::QueryNodePtr expand_field_leaf(const Leaf& leaf,
                                             const Positions& positions) {
    if (!leaf.field.any) return duql::detail::make_node(Leaf(leaf));
    const auto known = positions.find(leaf.field.path);
    if (known == positions.end() || known->second.size() > MAX_ANY_POSITIONS)
        return duql::detail::make_node(Leaf(leaf));
    const auto& paths = known->second;
    auto at = [&](dstd::StringView path) {
        Leaf copy(leaf);
        copy.field = duql::detail::FieldNode{dstd::String(path)};
        return duql::detail::make_node(std::move(copy));
    };
    // No position: the plain path, which the catalog check rules out.
    if (paths.empty()) return at(leaf.field.path);
    duql::detail::QueryNodePtr out = at(paths.front());
    for (std::size_t i = 1; i < paths.size(); ++i)
        out = duql::detail::make_node(
            duql::detail::OrNode{std::move(out), at(paths[i])});
    return out;
}

template <class Leaf>
duql::detail::QueryNodePtr expand_leaf(const Leaf& leaf,
                                       const Positions& positions) {
    if constexpr (std::is_same_v<Leaf, duql::detail::ExprLeaf>) {
        return duql::detail::make_node(Leaf(leaf));
    } else {
        return expand_field_leaf(leaf, positions);
    }
}

duql::detail::QueryNodePtr expand(const duql::detail::QueryNode& node,
                                  const Positions& positions) {
    return std::visit(
        [&](auto&& n) -> duql::detail::QueryNodePtr {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, duql::detail::AndNode> ||
                          std::is_same_v<T, duql::detail::OrNode>) {
                return duql::detail::make_node(
                    T{expand(*n.left, positions), expand(*n.right, positions)});
            } else if constexpr (std::is_same_v<T, duql::detail::NotNode>) {
                return duql::detail::make_node(
                    duql::detail::NotNode{expand(*n.operand, positions)});
            } else {
                return expand_leaf(n, positions);
            }
        },
        node.data);
}

// The query with every any() leaf replaced by the OR of the leaf on each
// array position the file's catalog holds, which matches exactly the same
// records; nullopt when the query has no any() leaf or the file has no
// current catalog, whose positions may miss some the members hold.
dstd::Optional<Query> expand_any(FileIndexData& ctx, const Query& query) {
    if (query.any_paths().empty() || !ctx.has_catalog()) return dstd::nullopt;
    duql::detail::QueryNodePtr root = expand(
        duql::detail::QueryAccess::root(query), any_positions(ctx, query));
    return duql::detail::QueryAccess::from_node(std::move(root));
}

// Points `ctx` at `file` and at how its fields are indexed and named.
void bind_file(FileIndexData& ctx, const Snapshot& snapshot,
               const FileRef& file, const RecordSchema& schema) {
    ctx.snapshot = &snapshot;
    ctx.file = &file;
    ctx.by_path = schema.decoder == Decoder::Path;
    ctx.args_fallback = schema.args_fallback;
    ctx.converted_by = ctx.by_path ? &schema : nullptr;
}

// As above, with the schema that the evidence of the file is made with. False
// when this process does not know it, so the evidence answers nothing.
dstd::Result<bool> bind_file(FileIndexData& ctx, const Snapshot& snapshot,
                             const FileRef& file) {
    ctx.snapshot = &snapshot;
    ctx.file = &file;
    if (!trace::index::extension_state(snapshot, file, IndexExtension::Profile))
        return true;
    const auto made = trace::index::made_schema(snapshot, file);
    if (!made.has_value()) return made.error();
    if (!*made) return false;
    bind_file(ctx, snapshot, file, **made);
    return true;
}

dstd::Result<ChunkPrunerOutput> prune_file_chunks(
    const Snapshot& snapshot, dstd::PathView file_path, const Query& query_in,
    const RecordSchema* schema = nullptr, bool reads_raw = false,
    bool reads_args = false) {
    ChunkPrunerOutput out;
    const auto file = snapshot.file(get_logical_path(file_path));
    out.success = true;
    out.file_may_match = true;
    if (!file) return out;

    FileIndexData ctx;
    if (schema) {
        bind_file(ctx, snapshot, *file, *schema);
    } else {
        const auto bound = bind_file(ctx, snapshot, *file);
        if (!bound.has_value()) return bound.error();
        if (!*bound) return out;
    }
    if (reads_args) ctx.args_fallback = true;
    if (!reads_raw) ctx.converted_by = nullptr;
    const auto expanded = expand_any(ctx, query_in);
    const Query& query = expanded ? *expanded : query_in;
    auto conds = make_query_conditions(ctx);
    if (!file_may_match(duql::detail::QueryAccess::root(query), conds)) {
        if (ctx.error) return std::move(*ctx.error);
        out.file_may_match = false;
        return out;
    }

    if (auto loaded = load_chunks(ctx); !loaded) return loaded.error();
    out.total_checkpoints = ctx.total_chunks;
    if (ctx.all_chunks.empty()) {
        if (ctx.error) return std::move(*ctx.error);
        return out;
    }

    auto candidates =
        evaluate(duql::detail::QueryAccess::root(query), conds, ctx.all_chunks);
    if (ctx.error) return std::move(*ctx.error);
    out.candidate_checkpoints.assign(candidates.begin(), candidates.end());
    out.file_may_match = !out.candidate_checkpoints.empty();
    return out;
}

}  // namespace

namespace {

// What `own`, one extension's Conditions, rules out on its own.
ChunkExplanation::ByExtension explain_alone(const Query& query,
                                            dstd::String name, Conditions own,
                                            const FileIndexData& ctx) {
    ChunkExplanation::ByExtension by{std::move(name), false, {}};
    by.file_ruled_out =
        !file_may_match(duql::detail::QueryAccess::root(query), own);
    if (!by.file_ruled_out) {
        auto kept = evaluate(duql::detail::QueryAccess::root(query), own,
                             ctx.all_chunks);
        for (auto c : ctx.all_chunks)
            if (!kept.contains(c)) by.removed.push_back(c);
    }
    return by;
}

}  // namespace

dstd::Result<ChunkExplanation> explain_file_chunks(const Snapshot& snapshot,
                                                   dstd::PathView file_path,
                                                   const Query& query_in) {
    ChunkExplanation out;
    const auto file = snapshot.file(get_logical_path(file_path));
    if (!file) return out;
    out.indexed = true;
    FileIndexData ctx;
    const auto bound = bind_file(ctx, snapshot, *file);
    if (!bound.has_value()) return bound.error();
    const auto expanded = expand_any(ctx, query_in);
    const Query& query = expanded ? *expanded : query_in;
    auto conds = make_query_conditions(ctx);
    if (auto loaded = load_chunks(ctx); !loaded) return loaded.error();
    out.total_chunks = ctx.total_chunks;
    if (!*bound) {
        out.read.assign(ctx.all_chunks.begin(), ctx.all_chunks.end());
        return out;
    }

    out.file_may_match =
        file_may_match(duql::detail::QueryAccess::root(query), conds);
    if (out.file_may_match) {
        auto read = evaluate(duql::detail::QueryAccess::root(query), conds,
                             ctx.all_chunks);
        out.read.assign(read.begin(), read.end());
        out.file_may_match = ctx.all_chunks.empty() || !out.read.empty();
    }
    if (ctx.error) return std::move(*ctx.error);

    for (auto ext : trace::index::store::ALL_EXTENSIONS) {
        if (!trace::index::store::PRUNING_EXTENSIONS.has(ext) ||
            !trace::index::extension_current(snapshot, *file, ext))
            continue;
        Conditions own;
        for (auto& c : conds)
            if (c && c->extension() == ext) own.push_back(std::move(c));
        out.by_extension.push_back(explain_alone(
            query, dstd::String(trace::index::store::extension_name(ext)),
            std::move(own), ctx));
    }
    for (auto& c : conds) {
        if (!c || c->extension() != trace::index::store::IndexExtension::Plugin)
            continue;
        dstd::String name = c->name();
        Conditions own;
        own.push_back(std::move(c));
        out.by_extension.push_back(
            explain_alone(query, std::move(name), std::move(own), ctx));
    }
    out.by_summary = summary_skips(duql::detail::QueryAccess::root(query), ctx,
                                   ctx.all_chunks);
    if (ctx.error) return std::move(*ctx.error);
    return out;
}

coro::CoroTask<dstd::Result<ChunkPrunerOutput>> ChunkPruner::operator()(
    const ChunkPrunerInput& input) {
    DFTRACER_UTILS_TRACE_SCOPE("prune chunks");
    dstd::Optional<Snapshot> owned;
    const Snapshot* snapshot = input.snapshot;
    if (!snapshot) {
        auto opened = open_snapshot(input.index_path);
        if (!opened) co_return opened.error();
        owned.emplace(std::move(*opened));
        snapshot = &*owned;
    }
    co_return prune_file_chunks(*snapshot, input.file_path, input.query,
                                input.schema, input.reads_raw,
                                input.reads_args);
}

dstd::Result<ChunkPrunerBatchOutput> ChunkPruner::process_batch(
    const ChunkPrunerBatchInput& input) {
    ChunkPrunerBatchOutput batch_out;
    dstd::Optional<Snapshot> owned;
    const Snapshot* snapshot = input.snapshot;
    auto failed = [](const dstd::Error& e) {
        return common::make_error<"ChunkPruner: batch failed: {}">(
            common::ErrorCode::Indexer, e.message());
    };
    if (!snapshot) {
        auto opened = open_snapshot(input.index_path);
        if (!opened) return failed(opened.error());
        owned.emplace(std::move(*opened));
        snapshot = &*owned;
    }
    batch_out.outputs.reserve(input.items.size());
    for (const auto& item : input.items) {
        auto pruned = prune_file_chunks(*snapshot, item.file_path, item.query);
        if (!pruned) return failed(pruned.error());
        batch_out.outputs.push_back(std::move(*pruned));
    }
    return batch_out;
}

}  // namespace dftracer::utils::trace::index::plan
