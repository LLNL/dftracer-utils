// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/internal/file_format_registry.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/extensions/extension_registry.h>
#include <dftracer/utils/trace/index/format_index.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/chunk_pruner.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/plan/rowsets.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/index/write_feed.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/table/table_source.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::trace::index {

namespace {

/// A file a plugin file format claims, with the format.
struct FormatEntry {
    runtime::fs::FoundFile entry;
    dstd::SharedPtr<dataframe::FileFormatFactory> factory;
};

}  // namespace

static build::ChunkIndexerConfig make_bloom_config(
    const IndexerOptions& options, const store::ExtensionMask& extensions) {
    const BloomOptions bloom = options.bloom.value_or(BloomOptions{});
    build::ChunkIndexerConfig c;
    for (const auto& field : bloom.fields)
        c.extra_dimensions.push_back(build::extra_dimension_name(field));
    c.false_positive_rate = bloom.false_positive_rate;
    c.path_budget = bloom.path_budget;
    c.stats_share = bloom.stats_share;
    c.auto_max_distinct = bloom.auto_max_distinct;
    c.expected_entries_per_chunk = bloom.expected_entries_per_chunk;
    c.extensions = extensions;
    for (const SummaryChoice& choice : options.summaries) {
        build::PathSummaries p;
        p.path = build::extra_dimension_name(choice.path);
        p.written = build::flat_dimension(choice.path);
        for (const dstd::String& name : choice.summaries)
            if (const auto ext = store::parse_extension(name);
                ext && store::PRUNING_EXTENSIONS.has(*ext))
                p.kinds.add(*ext);
        if (!p.kinds.empty() && !build::is_fixed_dimension(p.path) &&
            std::find(c.extra_dimensions.begin(), c.extra_dimensions.end(),
                      p.path) == c.extra_dimensions.end())
            c.extra_dimensions.push_back(p.path);
        c.path_summaries.push_back(std::move(p));
    }
    std::sort(c.path_summaries.begin(), c.path_summaries.end(),
              [](const build::PathSummaries& a, const build::PathSummaries& b) {
                  return a.path < b.path;
              });
    return c;
}

struct Indexer::Impl {
    dstd::Vector<dstd::Path> paths;
    /// The scan from open_scanned(), used by the first call that needs sizes
    /// and mtimes. Empty for open(), whose calls stat the files.
    mutable std::mutex opened_mutex;
    mutable dstd::Vector<runtime::fs::FoundFile> opened;
    IndexerOptions options;
    store::ExtensionMask extensions;

    Runtime& runtime() const {
        return options.runtime ? *options.runtime : default_runtime();
    }

    build::ChunkIndexerConfig bloom_config() const {
        return make_bloom_config(options, extensions);
    }

    // The traces grouped by index root, roots in first-seen order and traces in
    // open order within a root.
    dstd::HashMap<dstd::Path, dstd::Vector<const dstd::Path*>> by_index()
        const {
        dstd::HashMap<dstd::Path, dstd::Vector<const dstd::Path*>> out;
        for (const auto& p : paths)
            out[trace::internal::determine_index_path(p, options.index_dir)]
                .push_back(&p);
        return out;
    }

    dstd::Vector<runtime::fs::FoundFile> take_entries() const {
        {
            std::lock_guard<std::mutex> lock(opened_mutex);
            if (!opened.empty()) return std::move(opened);
        }
        dstd::Vector<runtime::fs::FoundFile> out;
        out.reserve(paths.size());
        for (const auto& p : paths) {
            runtime::fs::FoundFile entry;
            entry.path = p;
            common::InputFileStat stat;
            if (common::stat_input(entry.path, stat) && stat.is_regular_file) {
                entry.size = stat.size;
                entry.mtime_ns = static_cast<std::uint64_t>(stat.mtime_ns);
            }
            out.push_back(std::move(entry));
        }
        return out;
    }

    /// Drops the table files from `paths` (and `opened`) when they sit
    /// among traces, so every call reads the same files.
    dstd::Result<void> drop_tables() {
        dstd::Vector<dstd::PathView> names;
        names.reserve(paths.size());
        for (const auto& p : paths) names.push_back(p);
        auto skip = table::tables_among_traces(
            dstd::Span<const dstd::PathView>(names.data(), names.size()));
        if (!skip) return skip.error();
        const bool scanned = !opened.empty();
        std::size_t kept = 0;
        for (std::size_t i = 0; i < paths.size(); ++i) {
            if ((*skip)[i] != 0) continue;
            if (kept != i) {
                paths[kept] = std::move(paths[i]);
                if (scanned) opened[kept] = std::move(opened[i]);
            }
            ++kept;
        }
        paths.erase(paths.begin() + kept, paths.end());
        if (scanned) opened.erase(opened.begin() + kept, opened.end());
        return {};
    }

    /// `entries` split by reader: the files a registered plugin file format
    /// claims (by the probe a scan uses, or the format `options.format`
    /// names), and every other file, which the built-in trace reader indexes.
    /// An error when two readers tie on a file, none claims it, or the format
    /// name is unknown.
    struct Readers {
        dstd::Vector<runtime::fs::FoundFile> trace;
        dstd::Vector<FormatEntry> formats;
    };
    dstd::Result<Readers> split_readers(
        dstd::Vector<runtime::fs::FoundFile> entries) const {
        Readers out;
        for (auto& entry : entries) {
            auto reader = dataframe::claim_trace_reader(
                entry.path.str(), dstd::StringView(options.format));
            if (!reader) return reader.error();
            if (reader->is_builtin())
                out.trace.push_back(std::move(entry));
            else
                out.formats.push_back(
                    {std::move(entry), std::move(reader->plugin)});
        }
        return out;
    }

    /// The settings a plugin-format file's summaries are built with: the
    /// pruning extensions of the options, none when the bloom tier is off.
    FormatIndexSettings format_settings() const {
        FormatIndexSettings settings;
        settings.config = bloom_config();
        if (!options.bloom) settings.config.extensions = {};
        return settings;
    }

    template <class Input>
    void fill_common(Input& in,
                     dstd::Vector<runtime::fs::FoundFile> entries) const {
        in.files.reserve(entries.size());
        for (const auto& e : entries) in.files.emplace_back(e.path.str());
        in.entries = std::move(entries);
        in.index_dir = options.index_dir;
        in.require_checkpoints = options.checkpoints;
        in.require_bloom = options.bloom && options.bloom->required;
        if (options.bloom) in.bloom_config = bloom_config();
    }

    build::ResolverInput resolver_input(
        dstd::Vector<runtime::fs::FoundFile> entries) const {
        build::ResolverInput in;
        fill_common(in, std::move(entries));
        in.checkpoint_size = options.checkpoint_size;
        in.aggregation_config = options.aggregation;
        in.schema = options.schema;
        return in;
    }

    build::ResolveAndBuildInput build_input(
        bool force, dstd::Vector<runtime::fs::FoundFile> entries) const {
        build::ResolveAndBuildInput in;
        fill_common(in, std::move(entries));
        in.checkpoint_size = options.checkpoint_size;
        in.parallelism = options.parallelism;
        in.force_rebuild = force;
        in.build_bloom = options.bloom.has_value();
        in.aggregation_config = options.aggregation;
        in.memory_budget = options.memory_budget;
        in.schema = options.schema;
        return in;
    }
};

namespace {

IndexStatus to_status(const build::ResolverResult& r) {
    IndexStatus s;
    s.total = r.all_files.size();
    s.index_path = r.index_path;
    s.aggregation_interval_us = r.stored_time_interval_us;
    s.aggregation_needs_rebuild = !r.stale_aggregation_roots.empty();
    s.ready.reserve(r.cached.size());
    for (const auto& f : r.cached) s.ready.push_back(f.file_path);
    dstd::HashSet<dstd::StringView> seen;
    for (const auto* list :
         {&r.needs_checkpoint, &r.needs_bloom, &r.needs_aggregation}) {
        for (const auto& item : *list) {
            if (seen.insert(item.file_path.str()).second)
                s.needs_work.push_back(item.file_path);
        }
    }
    return s;
}

dstd::Result<void> check_failures(const build::ResolverResult& r) {
    if (r.failures.empty()) return {};
    const auto& f = r.failures.front();
    return common::make_error<"failed to index {}: {}">(common::ErrorCode::Io,
                                                        f.file_path, f.message);
}

dstd::Unexpected<dstd::Error> failed(dstd::StringView what,
                                     const dstd::Error& error) {
    return common::make_error<"{}: {}">(common::ErrorCode::Io, what,
                                        error.message());
}

/// The logical paths of some traces, and views of them.
class LogicalPaths {
   public:
    explicit LogicalPaths(dstd::Span<const dstd::Path* const> traces) {
        paths_.reserve(traces.size());
        for (const auto* p : traces)
            paths_.push_back(fileio::get_logical_path(*p));
        views_.reserve(paths_.size());
        for (const auto& path : paths_) views_.emplace_back(path);
    }

    dstd::Span<const dstd::StringView> views() const {
        return dstd::Span<const dstd::StringView>(views_.data(), views_.size());
    }

   private:
    dstd::Vector<dstd::String> paths_;
    dstd::Vector<dstd::StringView> views_;
};

/// Clears plugin extension `name` of every file in `traces`.
coro::CoroTask<dstd::Result<void>> drop_plugin_extension(
    dstd::PathView index_path, dstd::String name,
    dstd::Vector<const dstd::Path*> traces) {
    auto opened = Index::open(normalize_index_root(index_path));
    if (!opened)
        co_return failed(dstd::fmt<"drop extension {}">(name), opened.error());
    const LogicalPaths logical(traces);
    auto removing =
        remove_plugin(*opened, dstd::StringView(name), logical.views());
    auto dropped = co_await removing;
    if (!dropped)
        co_return failed(dstd::fmt<"drop extension {}">(name), dropped.error());
    co_return dstd::Result<void>{};
}

dstd::Result<store::IndexExtension> tier_extension(dstd::StringView name) {
    if (extensions::find_extension(name)) return store::IndexExtension::Plugin;
    auto ext = store::parse_extension(name);
    if (!ext || !(store::PRUNING_EXTENSIONS.has(*ext) ||
                  *ext == store::IndexExtension::Stats ||
                  *ext == store::IndexExtension::Metadata))
        return common::make_error<
            "not a tier extension: {} (expected zonemap, bloom, counts, "
            "postings, dft.stats, dft.metadata or a registered plugin "
            "extension)">(common::ErrorCode::InvalidArgument, name);
    return *ext;
}

template <class T, class Fn>
dstd::Result<T> block_on(Runtime& rt, dstd::StringView name, Fn fn) {
    return rt.block_on(coro::named(
        name, coro::with_scope([&](coro::Scope& scope) { return fn(scope); })));
}

/// Builds the trace files of `in`, failing when any of them failed.
coro::CoroTask<dstd::Result<void>> build_traces(
    build::ResolveAndBuildInput in) {
    auto building = build::resolve_and_build_index(std::move(in));
    auto built = co_await building;
    if (!built) co_return built.error();
    co_return check_failures(*built);
}

coro::CoroTask<dstd::Result<bool>> has_store(dstd::PathView index_path) {
    const dstd::Path store_path = store_of(index_path);
    auto checking = runtime::fs::exists(store_path);
    co_return co_await std::move(checking);
}

/// The snapshot of the index at `index_path`; nullopt when it has no store.
coro::CoroTask<dstd::Result<dstd::Optional<Snapshot>>> present_snapshot(
    dstd::PathView index_path) {
    auto checking = has_store(index_path);
    const auto store_present = co_await std::move(checking);
    if (!store_present.has_value()) co_return store_present.error();
    if (!*store_present) co_return dstd::Optional<Snapshot>{};
    auto opened = plan::open_snapshot(index_path);
    if (!opened) co_return opened.error();
    co_return dstd::Optional<Snapshot>(std::move(*opened));
}

/// The size and mtime the index records for the file at `path`; nullopt when
/// it cannot be stat'ed.
dstd::Optional<SourceStat> source_stat(dstd::PathView path) {
    common::InputFileStat stat;
    if (!common::stat_input(path, stat)) return dstd::nullopt;
    return SourceStat{static_cast<std::uint64_t>(stat.mtime), stat.size, 0};
}

/// Whether each file of `formats` has a current index of its format, in order.
dstd::Result<dstd::Vector<bool>> format_files_current(
    dstd::Span<const FormatEntry> formats, const IndexerOptions& options,
    const FormatIndexSettings& settings) {
    dstd::Vector<bool> current(formats.size(), false);
    dstd::Map<dstd::Path, dstd::Vector<std::size_t>> by_root;
    for (std::size_t i = 0; i < formats.size(); ++i)
        by_root[trace::internal::determine_index_path(formats[i].entry.path,
                                                      options.index_dir)]
            .push_back(i);
    for (const auto& [root, at] : by_root) {
        const auto present = dstd::fs::exists(store_of(root));
        if (!present.has_value()) return present.error();
        if (!*present) continue;
        const auto opened = plan::open_snapshot(root);
        if (!opened) return opened.error();
        for (const std::size_t i : at) {
            const auto& f = formats[i];
            const SourceStat now{f.entry.mtime_seconds(), f.entry.size, 0};
            const auto fresh = format_file_current(
                *opened, fileio::get_logical_path(f.entry.path), now,
                f.factory->name(), f.factory->version(), settings);
            if (!fresh.has_value()) return fresh.error();
            current[i] = *fresh;
        }
    }
    return current;
}

/// Indexes the files of `formats` that lack a current index, or all of them
/// when `force`. Each file replaces only its own copy of the index.
coro::CoroTask<dstd::Result<void>> build_format_files(
    dstd::Vector<FormatEntry> formats, IndexerOptions options,
    FormatIndexSettings settings, bool force) {
    dstd::Vector<bool> current(formats.size(), false);
    if (!force) {
        auto checked = format_files_current(formats, options, settings);
        if (!checked) co_return checked.error();
        current = std::move(*checked);
    }
    for (std::size_t i = 0; i < formats.size(); ++i) {
        if (current[i]) continue;
        const dstd::PathView path = formats[i].entry.path;
        const auto stat = source_stat(path);
        if (!stat)
            co_return common::make_error<"failed to index {}: cannot stat it">(
                common::ErrorCode::Io, path.str());
        auto opened = formats[i].factory->open(path, "");
        if (!opened)
            co_return common::make_error<"failed to index {}: {}">(
                common::ErrorCode::Io, path.str(), opened.error().message());
        const dstd::Path root =
            trace::internal::determine_index_path(path, options.index_dir);
        auto index = Index::open(normalize_index_root(root));
        if (!index)
            co_return common::make_error<"failed to index {}: {}">(
                common::ErrorCode::Io, path.str(), index.error().message());
        SourceStat recorded = *stat;
        recorded.hash = fileio::calculate_file_hash(path);
        auto building =
            build_format_index(*index, fileio::get_logical_path(path), recorded,
                               **opened, settings);
        auto built = co_await std::move(building);
        if (!built)
            co_return common::make_error<"failed to index {}: {}">(
                common::ErrorCode::Io, path.str(), built.error().message());
    }
    co_return dstd::Result<void>{};
}

/// Indexes the format files, then reports `status()` with `indexed` files
/// counted as indexed.
template <class Status>
coro::CoroTask<dstd::Result<IndexStatus>> build_formats_then(
    dstd::Vector<FormatEntry> formats, IndexerOptions options,
    FormatIndexSettings settings, bool force, std::size_t indexed,
    Status status) {
    auto forming = build_format_files(std::move(formats), std::move(options),
                                      std::move(settings), force);
    const auto formed = co_await std::move(forming);
    if (!formed) co_return formed.error();
    auto counting = status();
    auto after = co_await std::move(counting);
    if (!after) co_return after.error();
    after->indexed = indexed;
    co_return after;
}

}  // namespace

Indexer::Indexer(dstd::SharedPtr<Impl> impl) : impl_(std::move(impl)) {}

namespace {

// Whether index extension `ext` takes the column of `path`, the path as
// filters name it with or without "args.".
bool takes_path(const extensions::Extension& ext, dstd::StringView path) {
    const auto bare = [](dstd::StringView p) {
        return p.starts_with("args.") ? p.substr(5) : p;
    };
    for (const dstd::String& column : ext.columns())
        if (column == "*" || bare(column) == bare(path)) return true;
    return false;
}

// The summaries of a choice must name zonemap, bloom or counts, once each,
// among the extensions the build makes; a path is listed once.
dstd::Result<void> validate_summaries(const IndexerOptions& options,
                                      store::ExtensionMask extensions) {
    dstd::Vector<dstd::String> seen;
    for (const SummaryChoice& choice : options.summaries) {
        const dstd::String path = build::extra_dimension_name(choice.path);
        if (path.empty())
            return common::make_error<
                "Indexer::open: summaries has an empty path">(
                common::ErrorCode::InvalidArgument);
        if (std::find(seen.begin(), seen.end(), path) != seen.end())
            return common::make_error<
                "Indexer::open: summaries lists path {} twice">(
                common::ErrorCode::InvalidArgument, choice.path);
        seen.push_back(path);
        if (choice.summaries.empty())
            return common::make_error<
                "Indexer::open: summaries of path {} is empty">(
                common::ErrorCode::InvalidArgument, choice.path);
        store::ExtensionMask chosen;
        dstd::Vector<dstd::String> plugins;
        for (const dstd::String& name : choice.summaries) {
            if (const auto registered = extensions::find_extension(name)) {
                if (std::find(plugins.begin(), plugins.end(), name) !=
                    plugins.end())
                    return common::make_error<
                        "Indexer::open: summary {} listed twice for path {}">(
                        common::ErrorCode::InvalidArgument, name, choice.path);
                plugins.push_back(name);
                if (!takes_path(*registered, path))
                    return common::make_error<
                        "Indexer::open: summary {} does not take path {}">(
                        common::ErrorCode::InvalidArgument, name, choice.path);
                continue;
            }
            const auto ext = store::parse_extension(name);
            if (!ext || !(*ext == store::IndexExtension::Zonemap ||
                          *ext == store::IndexExtension::Bloom ||
                          *ext == store::IndexExtension::Counts))
                return common::make_error<
                    "Indexer::open: unknown summary {} for path {} (expected "
                    "zonemap, bloom, counts or a registered index extension)">(
                    common::ErrorCode::InvalidArgument, name, choice.path);
            if (chosen.has(*ext))
                return common::make_error<
                    "Indexer::open: summary {} listed twice for path {}">(
                    common::ErrorCode::InvalidArgument, name, choice.path);
            if (!extensions.has(*ext))
                return common::make_error<
                    "Indexer::open: summary {} for path {} is not in "
                    "extensions">(common::ErrorCode::InvalidArgument, name,
                                  choice.path);
            chosen.add(*ext);
        }
    }
    return {};
}

}  // namespace

dstd::Result<void> Indexer::validate_options(Impl& impl) {
    if (!impl.options.format.empty())
        if (auto named = dataframe::claim_reader(
                {}, dstd::StringView(impl.options.format));
            !named)
            return named.error();
    for (const auto& name : impl.options.extensions) {
        auto ext = store::parse_extension(name);
        if (!ext || !store::PRUNING_EXTENSIONS.has(*ext))
            return common::make_error<
                "Indexer::open: not a pruning extension: {} (expected "
                "zonemap, bloom, counts or postings)">(
                common::ErrorCode::InvalidArgument, name);
        impl.extensions.add(*ext);
    }
    if (auto chosen = validate_summaries(impl.options, impl.extensions);
        !chosen)
        return chosen;
    if (impl.options.bloom) return impl.bloom_config().validate();
    return {};
}

dstd::Result<build::ChunkIndexerConfig> index_chunk_config(
    const IndexerOptions& options) {
    store::ExtensionMask extensions;
    for (const auto& name : options.extensions) {
        auto ext = store::parse_extension(name);
        if (!ext || !store::PRUNING_EXTENSIONS.has(*ext))
            return common::make_error<
                "not a pruning extension: {} (expected zonemap, bloom, counts "
                "or postings)">(common::ErrorCode::InvalidArgument, name);
        extensions.add(*ext);
    }
    if (auto chosen = validate_summaries(options, extensions); !chosen)
        return chosen.error();
    auto config = make_bloom_config(options, extensions);
    if (options.bloom) {
        if (auto valid = config.validate(); !valid) return valid.error();
    }
    return config;
}

dstd::Result<Indexer> Indexer::finish_open(dstd::SharedPtr<Impl> impl) {
    if (auto dropped = impl->drop_tables(); !dropped) return dropped.error();
    for (const auto& [index_path, traces] : impl->by_index())
        if (auto loaded = load_index_schemas(index_path); !loaded)
            return loaded.error();
    if (!impl->options.schema.empty()) {
        const auto found = get_schema(impl->options.schema);
        if (!found) return found.error();
    }
    return Indexer(std::move(impl));
}

dstd::Result<Indexer> Indexer::open(dstd::Vector<dstd::String> paths,
                                    IndexerOptions options) {
    if (paths.empty())
        return common::make_error<"Indexer::open: no trace paths given">(
            common::ErrorCode::InvalidArgument);
    auto impl = dstd::make_shared<Impl>();
    impl->options = std::move(options);
    const auto valid = validate_options(*impl);
    if (!valid) return valid.error();
    auto expanded = impl->runtime().block_on(coro::named(
        "indexer-open", coro::with_scope([&](coro::Scope& scope) {
            return runtime::fs::expand_inputs(
                scope,
                dstd::Span<const dstd::String>(paths.data(), paths.size()));
        })));
    if (!expanded) return expanded.error();
    if (!expanded->missing.empty())
        return common::make_error<"Indexer::open: no such path: {}">(
            common::ErrorCode::NotFound, expanded->missing.front().str());
    impl->paths = std::move(expanded->files);
    return finish_open(std::move(impl));
}

dstd::Result<Indexer> detail::open_scanned(
    dstd::Vector<runtime::fs::FoundFile> files, IndexerOptions options) {
    if (files.empty())
        return common::make_error<"open_scanned: no trace files given">(
            common::ErrorCode::InvalidArgument);
    auto impl = dstd::make_shared<Indexer::Impl>();
    impl->options = std::move(options);
    const auto valid = Indexer::validate_options(*impl);
    if (!valid) return valid.error();
    for (auto& e : files) {
        impl->paths.push_back(e.path);
        impl->opened.push_back(std::move(e));
    }
    return Indexer::finish_open(std::move(impl));
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::status(
    coro::Scope& scope) const {
    auto taken = impl_->take_entries();
    auto reading = status_of(scope, std::move(taken));
    co_return co_await reading;
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::status_of(
    coro::Scope& scope, dstd::Vector<runtime::fs::FoundFile> entries) const {
    auto readers = impl_->split_readers(std::move(entries));
    if (!readers) co_return readers.error();
    build::ResolverResult result;
    if (!readers->trace.empty()) {
        build::Resolver resolver;
        auto input = impl_->resolver_input(std::move(readers->trace));
        auto resolving = resolver(scope, std::move(input));
        auto resolved = co_await resolving;
        if (!resolved) co_return resolved.error();
        result = std::move(*resolved);
    }
    auto status = to_status(result);
    if (!readers->formats.empty()) {
        const auto current = format_files_current(
            readers->formats, impl_->options, impl_->format_settings());
        if (!current) co_return current.error();
        status.total += readers->formats.size();
        for (std::size_t i = 0; i < readers->formats.size(); ++i) {
            dstd::Path path = readers->formats[i].entry.path;
            if (status.index_path.empty())
                status.index_path = trace::internal::determine_index_path(
                    path, impl_->options.index_dir);
            if ((*current)[i])
                status.ready.push_back(std::move(path));
            else
                status.needs_work.push_back(std::move(path));
        }
    }
    dstd::HashMap<dstd::Path, dstd::Vector<const build::ResolvedFile*>>
        by_index;
    for (const auto& f : result.cached)
        by_index[trace::internal::determine_index_path(
                     f.file_path, impl_->options.index_dir)]
            .push_back(&f);
    for (const auto& [index_path, ready] : by_index) {
        const auto opened = plan::open_snapshot(index_path);
        if (!opened) co_return opened.error();
        const auto& snapshot = *opened;
        for (const auto* f : ready) {
            const auto file =
                snapshot.file(fileio::get_logical_path(f->file_path));
            if (!file) continue;
            const auto meta = file_metadata(snapshot, *file);
            if (!meta) co_return meta.error();
            if (*meta && (*meta)->truncated)
                status.truncated.push_back(f->file_path);
        }
    }
    co_return status;
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::build(coro::Scope& scope) {
    auto entries = impl_->take_entries();
    auto counting_entries = entries;
    auto counting = status_of(scope, std::move(counting_entries));
    auto before = co_await counting;
    if (!before) co_return before.error();
    if (before->needs_work.empty() && !before->aggregation_needs_rebuild)
        co_return before;
    const std::size_t indexed = before->aggregation_needs_rebuild
                                    ? before->total
                                    : before->needs_work.size();
    auto readers = impl_->split_readers(entries);
    if (!readers) co_return readers.error();
    if (!readers->trace.empty()) {
        auto building =
            build_traces(impl_->build_input(false, std::move(readers->trace)));
        auto built = co_await building;
        if (!built) co_return built.error();
    }
    auto finishing = build_formats_then(
        std::move(readers->formats), impl_->options, impl_->format_settings(),
        false, indexed, [&] { return status_of(scope, std::move(entries)); });
    co_return co_await std::move(finishing);
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::rebuild(coro::Scope& scope) {
    auto entries = impl_->take_entries();
    auto readers = impl_->split_readers(entries);
    if (!readers) co_return readers.error();
    if (!readers->trace.empty()) {
        auto building =
            build_traces(impl_->build_input(true, std::move(readers->trace)));
        auto built = co_await building;
        if (!built) co_return built.error();
    }
    auto finishing = build_formats_then(
        std::move(readers->formats), impl_->options, impl_->format_settings(),
        true, impl_->paths.size(),
        [&] { return status_of(scope, std::move(entries)); });
    co_return co_await std::move(finishing);
}

coro::CoroTask<dstd::Result<dstd::Vector<IndexedFile>>> Indexer::files(
    coro::Scope&) const {
    dstd::Vector<IndexedFile> out;
    for (const auto& [index_path, traces] : impl_->by_index()) {
        auto presenting = present_snapshot(index_path);
        auto present = co_await presenting;
        if (!present) co_return present.error();
        if (!*present) continue;
        const auto& snapshot = **present;
        for (const auto* p : traces) {
            const auto logical = fileio::get_logical_path(*p);
            const auto file = snapshot.file(logical);
            if (!file) continue;
            IndexedFile f;
            f.path = *p;
            f.index_path = index_path;
            f.size_bytes = file->stat().size;
            f.mtime = file->stat().mtime;
            const auto meta = file_metadata(snapshot, *file);
            if (!meta) co_return meta.error();
            f.truncated = *meta && (*meta)->truncated;
            const auto recorded = schema(snapshot, *file);
            if (!recorded) co_return recorded.error();
            if (*recorded)
                f.schema.assign((*recorded)->data(), (*recorded)->size());
            out.push_back(std::move(f));
        }
    }
    co_return out;
}

coro::CoroTask<dstd::Result<dstd::Vector<FileManifest>>> Indexer::manifest(
    coro::Scope&) const {
    const auto config = impl_->bloom_config();
    dstd::Vector<FileManifest> out;
    for (const auto& [index_path, traces] : impl_->by_index()) {
        auto presenting = present_snapshot(index_path);
        auto present = co_await presenting;
        if (!present) co_return present.error();
        if (!*present) continue;
        const auto& snapshot = **present;
        const auto serving = schemas::dft::agg::tier::serving_config(
            snapshot, impl_->options.aggregation);
        if (!serving) co_return serving.error();
        const std::uint64_t agg_params = serving->params_hash();
        for (const auto* p : traces) {
            const auto file = snapshot.file(fileio::get_logical_path(*p));
            if (!file) continue;
            FileManifest m{*p, index_path, {}};
            const auto recorded = schema(snapshot, *file);
            if (!recorded) co_return recorded.error();
            const dstd::String id =
                *recorded
                    ? dstd::String((*recorded)->data(), (*recorded)->size())
                    : dstd::String{};
            const RecordSchema* rec_schema = nullptr;
            if (*recorded) {
                const auto found = get_schema(id);
                if (!found) co_return found.error();
                rec_schema = *found;
            }
            const auto format = format_record(snapshot, *file);
            if (!format) co_return format.error();
            const auto file_config =
                rec_schema ? build::for_schema(config, *rec_schema) : config;
            for (auto ext : store::ALL_EXTENSIONS) {
                const auto state = extension_state(snapshot, *file, ext);
                if (!state) continue;
                std::uint64_t want = file_config.params_hash(ext);
                if (ext == store::IndexExtension::Format)
                    want = format ? format_params_hash((*format)->format,
                                                       (*format)->feeder)
                                  : 0;
                else if (ext == store::IndexExtension::Profile)
                    want = rec_schema ? rec_schema->params_hash() : 0;
                else if (ext == store::IndexExtension::Agg)
                    want = agg_params;
                m.extensions.push_back(
                    {dstd::String(store::extension_name(ext)), state->version,
                     state->params_hash, state->ready,
                     extension_current(snapshot, *file, ext) &&
                         state->params_hash == want});
            }
            const auto copies = plugins(snapshot, *file);
            if (!copies) co_return copies.error();
            for (const auto& copy : *copies) {
                const dstd::String name(copy.name.data(), copy.name.size());
                const auto ext = extensions::find_extension(name);
                const bool current =
                    ext && ext->current(store::ExtensionState{
                               copy.version, copy.params_hash, copy.ready});
                m.extensions.push_back({name, copy.version, copy.params_hash,
                                        copy.ready, current});
            }
            out.push_back(std::move(m));
        }
    }
    co_return out;
}

coro::CoroTask<dstd::Result<dstd::Vector<FileExplain>>> Indexer::explain(
    coro::Scope&, dstd::String query) const {
    auto parsed = duql::Query::from_string(query);
    if (!parsed)
        co_return common::make_error<"Indexer::explain: {}">(
            common::ErrorCode::InvalidArgument, parsed.error().format());
    dstd::Vector<FileExplain> out;
    for (const auto& [index_path, traces] : impl_->by_index()) {
        auto checking = has_store(index_path);
        const auto store_present = co_await std::move(checking);
        if (!store_present.has_value()) co_return store_present.error();
        if (!*store_present) {
            for (const auto* p : traces) {
                FileExplain f;
                f.path = *p;
                out.push_back(std::move(f));
            }
            continue;
        }
        const auto opened = plan::open_snapshot(index_path);
        if (!opened) co_return opened.error();
        const auto& snapshot = *opened;
        const duql::Query& q = *parsed;
        for (const auto* p : traces) {
            const auto indexed_file =
                snapshot.file(fileio::get_logical_path(*p));
            if (indexed_file) {
                const auto format = format_record(snapshot, *indexed_file);
                if (!format) co_return format.error();
                if (*format) {
                    FileExplain f;
                    f.path = *p;
                    f.indexed = true;
                    f.chunks = (*format)->tokens.empty()
                                   ? 1
                                   : (*format)->tokens.size();
                    for (std::uint64_t c = 0; c < f.chunks; ++c)
                        f.read.push_back(c);
                    out.push_back(std::move(f));
                    continue;
                }
            }
            auto explained = plan::explain_file_chunks(snapshot, *p, q);
            if (!explained) co_return explained.error();
            auto& e = *explained;
            FileExplain f{*p,
                          e.indexed,
                          e.file_may_match,
                          e.total_chunks,
                          std::move(e.read),
                          {},
                          {}};
            for (auto& by : e.by_extension)
                f.extensions.push_back({std::move(by.name), by.file_ruled_out,
                                        std::move(by.removed)});
            for (auto& by : e.by_summary)
                f.summaries.push_back({std::move(by.path),
                                       std::move(by.summary), by.skipped,
                                       by.chunks});
            out.push_back(std::move(f));
        }
    }
    co_return out;
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::rebuild_extension(
    coro::Scope& scope, dstd::String extension) {
    const auto named = tier_extension(extension);
    if (!named) co_return named.error();
    const auto ext = *named;
    auto entries = impl_->take_entries();
    auto readers = impl_->split_readers(entries);
    if (!readers) co_return readers.error();
    if (!readers->trace.empty()) {
        auto in = impl_->build_input(false, std::move(readers->trace));
        in.build_bloom = true;
        in.require_bloom = true;
        in.bloom_config = impl_->bloom_config();
        in.bloom_config.extensions.add(ext);
        in.rebuild_extensions.add(ext);
        auto building = build_traces(std::move(in));
        auto built = co_await building;
        if (!built) co_return built.error();
    }
    // A plugin-format file has one build for all its summaries, so it is
    // indexed again whole, with `ext` among them.
    auto settings = impl_->format_settings();
    if (impl_->options.bloom && store::PRUNING_EXTENSIONS.has(ext))
        settings.config.extensions.add(ext);
    auto finishing = build_formats_then(
        std::move(readers->formats), impl_->options, settings, true,
        impl_->paths.size(),
        [&] { return status_of(scope, std::move(entries)); });
    co_return co_await std::move(finishing);
}

coro::CoroTask<dstd::Result<IndexStatus>> Indexer::drop_extension(
    coro::Scope& scope, dstd::String extension) {
    const auto named = tier_extension(extension);
    if (!named) co_return named.error();
    const auto ext = *named;
    for (const auto& [index_path, traces] : impl_->by_index()) {
        auto checking = has_store(index_path);
        const auto store_present = co_await std::move(checking);
        if (!store_present.has_value()) co_return store_present.error();
        if (!*store_present) continue;
        if (ext == store::IndexExtension::Plugin) {
            auto dropping =
                drop_plugin_extension(index_path, extension, traces);
            const auto plugin_dropped = co_await std::move(dropping);
            if (!plugin_dropped) co_return plugin_dropped.error();
            continue;
        }
        auto opened = Index::open(index_path);
        if (!opened)
            co_return failed(dstd::fmt<"drop extension {}">(extension),
                             opened.error());
        const LogicalPaths logical(traces);
        auto removing = remove_extension(*opened, ext, logical.views());
        auto dropped = co_await removing;
        if (!dropped)
            co_return failed(dstd::fmt<"drop extension {}">(extension),
                             dropped.error());
    }
    co_return co_await status(scope);
}

dstd::Result<IndexStatus> Indexer::status() const {
    return block_on<IndexStatus>(impl_->runtime(), "indexer-status",
                                 [this](coro::Scope& s) { return status(s); });
}

dstd::Result<IndexStatus> Indexer::build() {
    return block_on<IndexStatus>(impl_->runtime(), "indexer-build",
                                 [this](coro::Scope& s) { return build(s); });
}

dstd::Result<IndexStatus> Indexer::rebuild() {
    return block_on<IndexStatus>(impl_->runtime(), "indexer-rebuild",
                                 [this](coro::Scope& s) { return rebuild(s); });
}

dstd::Result<dstd::Vector<IndexedFile>> Indexer::files() const {
    return block_on<dstd::Vector<IndexedFile>>(
        impl_->runtime(), "indexer-files",
        [this](coro::Scope& s) { return files(s); });
}

dstd::Result<dstd::Vector<FileManifest>> Indexer::manifest() const {
    return block_on<dstd::Vector<FileManifest>>(
        impl_->runtime(), "indexer-manifest",
        [this](coro::Scope& s) { return manifest(s); });
}

dstd::Result<dstd::Vector<FileExplain>> Indexer::explain(
    dstd::StringView query) const {
    const dstd::String text(query);
    return block_on<dstd::Vector<FileExplain>>(
        impl_->runtime(), "indexer-explain",
        [this, &text](coro::Scope& s) { return explain(s, text); });
}

dstd::Result<IndexStatus> Indexer::rebuild_extension(
    dstd::StringView extension) {
    const dstd::String name(extension);
    return block_on<IndexStatus>(
        impl_->runtime(), "indexer-rebuild-extension",
        [this, &name](coro::Scope& s) { return rebuild_extension(s, name); });
}

dstd::Result<dataframe::DataFrame> Indexer::rowset(dstd::String name) const {
    dstd::Vector<plan::RowSetFile> rowset_files;
    const auto listed = this->files();
    if (!listed) return listed.error();
    for (const auto& f : *listed)
        rowset_files.push_back({f.path, f.index_path});
    auto frame = plan::stored_rowset(rowset_files, name);
    if (!frame)
        return common::make_error<
            "Indexer::rowset: the index holds no rows for row set '{}'; read "
            "it with View::duql(\"from {}\")">(
            common::ErrorCode::InvalidArgument, name, name);
    return std::move(*frame);
}

dstd::Result<IndexStatus> Indexer::drop_extension(dstd::StringView extension) {
    const dstd::String name(extension);
    return block_on<IndexStatus>(
        impl_->runtime(), "indexer-drop-extension",
        [this, &name](coro::Scope& s) { return drop_extension(s, name); });
}

namespace {

void append_string(dstd::String& out, dstd::StringView s) {
    out.push_back('"');
    json::append_json_escaped(out, s);
    out.push_back('"');
}

void append_chunks(dstd::String& out, dstd::Span<const std::uint64_t> v) {
    out.push_back('[');
    dstd::fmt_append_join<",">(out, v);
    out.push_back(']');
}

const char* json_bool(bool b) { return b ? "true" : "false"; }

template <class Items, class Write>
void append_array(dstd::String& out, const Items& items, Write&& write) {
    out.push_back('[');
    bool first = true;
    for (const auto& item : items) {
        if (!first) out.push_back(',');
        first = false;
        write(item);
    }
    out.push_back(']');
}

}  // namespace

dstd::String to_json(dstd::Span<const FileManifest> manifest) {
    dstd::String out;
    append_array(out, manifest, [&](const FileManifest& m) {
        out.append("{\"path\":");
        append_string(out, m.path.str());
        out.append(",\"index_dir\":");
        append_string(out, m.index_path.str());
        out.append(",\"extensions\":");
        append_array(out, m.extensions, [&](const auto& e) {
            out.append("{\"name\":");
            append_string(out, e.name);
            out.append(",\"version\":" + dstd::to_string(e.version));
            out.append(",\"params_hash\":\"")
                .append(dstd::fmt<"{:016x}">(
                    static_cast<std::uint64_t>(e.params_hash)))
                .push_back('"');
            out.append(",\"ready\":").append(json_bool(e.ready));
            out.append(",\"current\":").append(json_bool(e.current));
            out.push_back('}');
        });
        out.push_back('}');
    });
    return out;
}

dstd::String to_json(dstd::Span<const FileExplain> explain) {
    dstd::String out;
    append_array(out, explain, [&](const FileExplain& f) {
        out.append("{\"path\":");
        append_string(out, f.path.str());
        out.append(",\"indexed\":").append(json_bool(f.indexed));
        out.append(",\"may_match\":").append(json_bool(f.may_match));
        out.append(",\"chunks\":" + dstd::to_string(f.chunks));
        out.append(",\"read\":");
        append_chunks(out, f.read);
        out.append(",\"extensions\":");
        append_array(out, f.extensions, [&](const auto& e) {
            out.append("{\"name\":");
            append_string(out, e.name);
            out.append(",\"file_ruled_out\":")
                .append(json_bool(e.file_ruled_out));
            out.append(",\"removed\":");
            append_chunks(out, e.removed);
            out.push_back('}');
        });
        out.append(",\"summaries\":");
        append_array(out, f.summaries, [&](const auto& e) {
            out.append("{\"path\":");
            append_string(out, e.path);
            out.append(",\"summary\":");
            append_string(out, e.summary);
            out.append(",\"skipped\":" + dstd::to_string(e.skipped));
            out.append(",\"chunks\":" + dstd::to_string(e.chunks) + "}");
        });
        out.push_back('}');
    });
    return out;
}

dstd::String to_text(dstd::Span<const FileExplain> explain) {
    dstd::String out;
    for (const FileExplain& f : explain) {
        dstd::fmt_append<"{}: read {} of {} chunks\n">(out, f.path,
                                                       f.read.size(), f.chunks);
        for (const SummarySkipped& s : f.summaries)
            dstd::fmt_append<"  summary {} {}: skipped {} of {} chunks\n">(
                out, s.path, s.summary, s.skipped, s.chunks);
    }
    return out;
}

dstd::Span<const dstd::Path> Indexer::paths() const {
    return dstd::Span<const dstd::Path>(impl_->paths.data(),
                                        impl_->paths.size());
}

const IndexerOptions& Indexer::options() const { return impl_->options; }

}  // namespace dftracer::utils::trace::index
