// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/internal/file_format_registry.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/parser.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/cache/mv_store.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/table/table_source.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <dftracer/utils/trace/views/containment_fold.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_source.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <mutex>
#include <new>
#include <tuple>
#include <utility>

namespace dftracer::utils::trace::views::detail {

ExportStats counted(const ViewPlan& plan, ExportStats st) {
    if (plan.scan_counter) plan.scan_counter->add(st);
    return st;
}

}  // namespace dftracer::utils::trace::views::detail

namespace dftracer::utils::trace::views::detail {

bool has_pin(const ViewPlan& plan) {
    for (const auto& f : plan.files)
        if (f.pinned_c_end > 0) return true;
    return false;
}

dstd::Result<void> require_uncut(const ViewPlan& plan,
                                 dstd::StringView method) {
    const dstd::StringView op = !plan.select.empty() ? "select"
                                : plan.limit         ? "limit"
                                : plan.offset        ? "offset"
                                                     : "";
    if (op.empty()) return {};
    return common::make_error<"View::{} cannot follow '{}'">(
        common::ErrorCode::InvalidArgument, method, op);
}

dstd::Result<trace::index::Snapshot> snapshot_of(const ViewPlan& plan,
                                                 dstd::PathView index_path) {
    for (const auto& [path, snapshot] : plan.index_snapshots)
        if (path.str() == index_path.str()) return *snapshot;
    return trace::index::plan::open_snapshot(index_path);
}

dstd::Result<const trace::index::Snapshot*> held_snapshot(
    const ViewPlan& plan,
    dstd::Map<dstd::String, trace::index::Snapshot>& snapshots,
    dstd::PathView index_path) {
    auto at = snapshots.find(index_path.str());
    if (at == snapshots.end()) {
        auto taken = snapshot_of(plan, index_path);
        if (!taken) return taken.error();
        at =
            snapshots.emplace(dstd::String(index_path.str()), std::move(*taken))
                .first;
    }
    return &at->second;
}

dstd::Result<bool> is_past_pin(const ViewPlan& plan) {
    for (const auto& f : plan.files) {
        if (f.pinned_c_end == 0) continue;
        if (f.pinned_uc_begin > 0) return true;
        const auto snapshot = snapshot_of(plan, f.index_path);
        if (!snapshot) return snapshot.error();
        const auto file = snapshot->file(fileio::get_logical_path(f.file_path));
        if (file && file->stat().size != f.pinned_c_end) return true;
    }
    return false;
}

}  // namespace dftracer::utils::trace::views::detail

namespace dftracer::utils::trace::views::detail::scan {

namespace {
// A mutable copy of a plan (or a fresh one), ready for one op to mutate.
dstd::SharedPtr<detail::ViewPlan> clone(
    const dstd::SharedPtr<const detail::ViewPlan>& base) {
    return base ? dstd::make_shared<detail::ViewPlan>(*base)
                : dstd::make_shared<detail::ViewPlan>();
}

// time_bucket() adds the bucket as an implicit leading group key, so listing
// "time_bucket" in group_by would double it (and the extra key resolves to a
// missing event field - an empty column). Drop the redundant key.
void strip_redundant_time_bucket(detail::ViewPlan& p) {
    if (p.time_bucket_us == 0) return;
    auto& g = p.group_by;
    g.erase(std::remove_if(g.begin(), g.end(),
                           [](const GroupKey& k) {
                               return k.kind == GroupKey::Kind::Field &&
                                      k.arg == "time_bucket";
                           }),
            g.end());
}
// Whether `schema`'s source indexes row set `rowset` with columns `key` and
// `value`.
bool has_rowset(const dftracer::utils::trace::index::RecordSchema& schema,
                dstd::StringView rowset, dstd::StringView key,
                dstd::StringView value) {
    for (const auto& r :
         dftracer::utils::trace::index::indexed_rowsets(schema)) {
        if (r.name != rowset) continue;
        auto has = [&](dstd::StringView c) {
            return std::any_of(r.columns.begin(), r.columns.end(),
                               [&](const auto& col) { return col.first == c; });
        };
        return has(key) && has(value);
    }
    return false;
}

// Path-decoded records carry every field under its path: a named field key
// groups on that path, name/pid/tid on the name/entity/lane role (else the
// like-named field), file and host keys on the `fhash` and `hhash` fields,
// rank on the entity role, and the keys only dftracer events have are
// rejected. A key relabeled through a row set needs the source to define it.
dstd::Result<void> check_keys(const detail::ViewPlan& p,
                              dstd::Vector<GroupKey>& keys) {
    if (!detail::plan_by_path(p)) return {};
    const auto& schema = detail::plan_record_schema(p);
    const auto& roles = schema.roles;
    auto role = [](dstd::StringView path, dstd::StringView field) {
        return path.empty() ? dstd::String(field.data(), field.size())
                            : dstd::String(path.data(), path.size());
    };
    for (auto& k : keys) {
        bool field = true;
        switch (k.kind) {
            case GroupKey::Kind::Name:
                k.arg = role(roles.name, "name");
                break;
            case GroupKey::Kind::Cat:
                k.arg = "cat";
                break;
            case GroupKey::Kind::Pid:
                k.arg = role(roles.entity, "pid");
                break;
            case GroupKey::Kind::Tid:
                k.arg = role(roles.lane, "tid");
                break;
            case GroupKey::Kind::Arg: {
                // The raw key, as the column name that reads it.
                dstd::String name;
                common::append_column_key(name, k.arg);
                k.arg = std::move(name);
                break;
            }
            case GroupKey::Kind::Field:
                break;
            case GroupKey::Kind::Expr:
                field = false;
                break;
            case GroupKey::Kind::Fhash:
            case GroupKey::Kind::FilePath:
            case GroupKey::Kind::FileName:
                k.arg = "fhash";
                field = false;
                break;
            case GroupKey::Kind::Hhash:
            case GroupKey::Kind::HostName:
                k.arg = "hhash";
                field = false;
                break;
            case GroupKey::Kind::Rank:
                k.arg = role(roles.entity, "pid");
                field = false;
                break;
            case GroupKey::Kind::IoCat:
            case GroupKey::Kind::AccPat:
                return common::make_error<
                    "group key {} needs dftracer events; schema {} records "
                    "have paths only">(common::ErrorCode::InvalidArgument,
                                       detail::group_col_name(k), schema.id);
        }
        if (auto c = detail::resolver_column(k.kind);
            c && !has_rowset(schema, c->rowset, c->key, c->value))
            return common::make_error<
                "group key {} needs row set {} ({}, {}); schema {} defines "
                "none">(common::ErrorCode::InvalidArgument,
                        detail::group_col_name(k), c->rowset, c->key, c->value,
                        schema.id);
        if (field) k.kind = GroupKey::Kind::Field;
    }
    return {};
}

// `plan` with `error`, which every terminal on it returns.
ScanPlan failed_plan(const ScanPlan& plan, dstd::Error error) {
    auto next = clone(plan);
    if (!next->error)
        next->error = dstd::make_shared<const dstd::Error>(std::move(error));
    return next;
}

// A dftracer event names a root value `a.b` and the arg `args.a.b` with one
// column, which can hold only one of them.
dstd::Optional<dstd::Error> shared_column(
    const detail::ViewPlan& plan, dstd::Span<const dstd::String> reads) {
    if (detail::plan_by_path(plan) || reads.size() < 2) return dstd::nullopt;
    dstd::Vector<dstd::String> names;
    names.reserve(reads.size());
    for (const auto& r : reads)
        names.push_back(detail::canonical_row_column_name(r, false));
    for (std::size_t i = 0; i < reads.size(); ++i)
        for (std::size_t j = 0; j < i; ++j)
            if (names[i] == names[j] && reads[i] != reads[j])
                return dstd::Error::from_format<
                    "the query reads `{}` and `{}`, which share one column "
                    "{}; read one of them">(common::ErrorCode::InvalidArgument,
                                            reads[j], reads[i], names[i]);
    return dstd::nullopt;
}

// The fields the group keys and the aggregates of `plan` read.
dstd::Vector<dstd::String> group_reads(dstd::Span<const GroupKey> keys,
                                       dstd::Span<const AggSpec> specs) {
    dstd::Vector<dstd::String> out;
    for (const auto& k : keys) {
        if (k.kind == GroupKey::Kind::Field) out.push_back(k.arg);
        if (k.kind == GroupKey::Kind::Arg)
            out.push_back(dstd::String(common::ARGS_PREFIX) + k.arg);
    }
    for (const auto& s : specs)
        for (const dstd::String* f : {&s.field, &s.by})
            if (!f->empty()) out.push_back(*f);
    return out;
}

}  // namespace

namespace {

using Snapshots =
    dstd::HashMap<dstd::String, dftracer::utils::trace::index::Snapshot>;

struct FileIndex {
    const dftracer::utils::trace::index::Snapshot* snapshot = nullptr;
    dstd::Optional<dftracer::utils::trace::index::FileRef> file;
};

// One snapshot per index root. A root with no store opens empty and holds no
// file, so the file is read whole. A damaged index is an error.
dstd::Result<FileIndex> find_file_index(const ViewPlan* plan,
                                        Snapshots& snapshots,
                                        const ViewFile& f) {
    auto at = snapshots.find(f.index_path.str());
    if (at == snapshots.end()) {
        auto opened = plan ? snapshot_of(*plan, f.index_path)
                           : trace::index::plan::open_snapshot(f.index_path);
        if (!opened) return opened.error();
        at = snapshots
                 .emplace(dstd::String(f.index_path.str()), std::move(*opened))
                 .first;
    }
    return FileIndex{&at->second,
                     at->second.file(fileio::get_logical_path(f.file_path))};
}

struct ConfirmedFiles {
    std::mutex mu;
    dstd::Optional<dstd::HashSet<dstd::String>> slot;

    dstd::HashSet<dstd::String>& keys() {
        if (!slot) slot.emplace();
        return *slot;
    }
    void renew_in_child() noexcept {
        if (!dstd::is_idle_in_child(mu)) new (this) ConfirmedFiles();
    }
};

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_singleton_in_child<ConfirmedFiles>();

void drop_confirmed(ConfirmedFiles& confirmed) {
    const std::lock_guard<std::mutex> lock(confirmed.mu);
    confirmed.slot.reset();
}

ConfirmedFiles& confirmed_files() {
    return dstd::singleton_cleared_at_shutdown<ConfirmedFiles,
                                               &drop_confirmed>();
}

// The aggregation settings a root was built with, so a rebuild of one file
// keeps the tier of every other file of the root. A root with no config record
// holds no tier, so it takes the standard settings. A record that cannot be
// read back exactly is an error: clearing the tier would drop the data of the
// other trace folders that share the root.
dstd::Result<trace::index::schemas::dft::agg::AggregationConfig>
stored_aggregation_config(const trace::index::Snapshot& snapshot,
                          dstd::PathView root) {
    const auto stored =
        trace::index::schemas::dft::agg::tier::read_config(snapshot);
    if (!stored) return stored.error();
    if (*stored) {
        auto config =
            trace::index::schemas::dft::agg::tier::aggregation_config_of(
                **stored);
        if (config.params_hash() == (*stored)->params_hash) return config;
    } else {
        const auto present =
            trace::index::schemas::dft::agg::tier::has_config_record(snapshot);
        if (!present.has_value()) return present.error();
        if (!*present)
            return trace::index::schemas::dft::agg::
                standard_aggregation_config();
    }
    return common::make_error<
        "the aggregation config of the index root {} cannot be read back, so "
        "a changed trace file cannot be rebuilt without clearing the tier of "
        "every folder that shares the root; index that root again explicitly">(
        common::ErrorCode::Aggregation, root);
}

// Brings every index the files read fresh through the resolver, which clears
// a changed file's whole record. Only a file whose size, time, checkpoint size
// or index format changed is rebuilt, with the schema it was indexed with, so
// an unregistered schema stays an error instead of a silent re-index. A root
// that does not exist yet holds no evidence, so its first build is left to
// the first read. Concurrent callers may both rebuild one file; the index
// writes serialize.
dstd::Result<void> ensure_indexes_fresh(dstd::Span<const ViewFile> files) {
    struct Pending {
        dstd::String key;
        dstd::Path file;
    };
    struct Group {
        dstd::Path root;
        std::size_t checkpoint_size;
        dstd::String schema;
        bool operator<(const Group& o) const {
            return std::tie(root, checkpoint_size, schema) <
                   std::tie(o.root, o.checkpoint_size, o.schema);
        }
    };
    dstd::Map<Group, dstd::Vector<Pending>> groups;
    dstd::Map<dstd::Path, trace::index::schemas::dft::agg::AggregationConfig>
        aggregation;
    dstd::Vector<dstd::String> confirmed;
    {
        Snapshots snapshots;
        dstd::HashSet<dstd::String> missing_roots;
        std::lock_guard<std::mutex> lock(confirmed_files().mu);
        DFTRACER_UTILS_TABLE_PROBE("confirmed");
        for (const auto& f : files) {
            if (f.index_path.empty() || f.pinned_c_end > 0) continue;
            dftracer::utils::common::InputFileStat file_stat;
            if (!dftracer::utils::common::stat_input(f.file_path, file_stat))
                continue;
            const dstd::String logical = fileio::get_logical_path(f.file_path);
            dstd::String key(logical.data(), logical.size());
            key += '\n';
            key += dstd::to_string(static_cast<long long>(file_stat.mtime_ns));
            key += '\n';
            key += dstd::to_string(file_stat.size);
            key += '\n';
            key += f.index_path.str();
            key += '\n';
            key += dstd::to_string(f.checkpoint_size);
            if (confirmed_files().keys().contains(key)) continue;

            if (missing_roots.contains(f.index_path.str())) continue;
            if (!snapshots.contains(f.index_path.str()) &&
                !common::input_exists(trace::index::store_of(f.index_path))) {
                missing_roots.insert(dstd::String(f.index_path.str()));
                continue;
            }
            const auto opened = find_file_index(nullptr, snapshots, f);
            if (!opened) continue;
            const FileIndex& found = *opened;
            dstd::String schema;
            if (found.file) {
                const auto described =
                    trace::index::file_metadata(*found.snapshot, *found.file);
                if (!described) return described.error();
                const auto& meta = *described;
                const std::uint64_t recorded = meta ? meta->checkpoint_size : 0;
                const bool same_ckpt = f.checkpoint_size == 0 ||
                                       recorded == 0 ||
                                       recorded == f.checkpoint_size;
                if (same_ckpt &&
                    found.snapshot->freshness(
                        logical,
                        trace::index::SourceStat{
                            static_cast<std::uint64_t>(file_stat.mtime),
                            file_stat.size}) ==
                        trace::index::Freshness::Current) {
                    confirmed.push_back(std::move(key));
                    continue;
                }
                const auto named =
                    trace::index::schema(*found.snapshot, *found.file);
                if (!named) return named.error();
                if (const auto& recorded_schema = *named) {
                    const auto registered =
                        trace::index::get_schema(*recorded_schema);
                    if (!registered) return registered.error();
                    schema.assign(recorded_schema->data(),
                                  recorded_schema->size());
                }
            }
            if (!aggregation.contains(f.index_path)) {
                auto kept =
                    stored_aggregation_config(*found.snapshot, f.index_path);
                if (!kept) return kept.error();
                aggregation.emplace(f.index_path, std::move(*kept));
            }
            groups[{f.index_path, f.checkpoint_size, std::move(schema)}]
                .push_back({std::move(key), f.file_path});
        }
        for (auto& k : confirmed) confirmed_files().keys().insert(std::move(k));
    }
    for (auto& [group, pending] : groups) {
        trace::index::build::ResolveAndBuildInput in;
        in.index_dir = group.root;
        in.checkpoint_size = group.checkpoint_size;
        in.schema = group.schema;
        in.require_checkpoints = true;
        in.aggregation_config = aggregation.at(group.root);
        for (const auto& p : pending) in.files.push_back(p.file);
        auto built = default_runtime().block_on(coro::named(
            "view_index_freshness",
            trace::index::build::resolve_and_build_index(std::move(in))));
        if (!built) return built.error();
        const trace::index::build::ResolverResult& result = *built;
        if (!result.failures.empty())
            return common::make_error<
                "index of {} is stale and its rebuild failed: {}">(
                common::ErrorCode::Io, result.failures.front().file_path.str(),
                result.failures.front().message);
        std::lock_guard<std::mutex> lock(confirmed_files().mu);
        for (auto& p : pending)
            confirmed_files().keys().insert(std::move(p.key));
    }
    return {};
}

}  // namespace

namespace {

/// The error of the first file that the built-in reader does not read: another
/// format claims it or `format` names one.
dstd::Result<void> check_readers(dstd::Span<const ViewFile> files) {
    for (const ViewFile& f : files) {
        auto reader = dataframe::claim_trace_reader(f.file_path, f.format);
        if (!reader) return reader.error();
        if (!reader->is_builtin())
            return common::make_error<
                "{} is read by the format '{}'; a View reads trace files "
                "only, so open it with scan_file">(
                common::ErrorCode::InvalidArgument, f.file_path, reader->name);
    }
    return {};
}

}  // namespace

ScanPlan from_files(dstd::Vector<ViewFile> files) {
    for (auto& f : files)
        if (f.index_path.empty())
            f.index_path = internal::determine_index_path(f.file_path);
    {
        dstd::Vector<dstd::PathView> paths;
        paths.reserve(files.size());
        for (const auto& f : files) paths.push_back(f.file_path);
        auto flags = table::table_flags(
            dstd::Span<const dstd::PathView>(paths.data(), paths.size()));
        if (!flags)
            return failed_plan(dstd::make_shared<detail::ViewPlan>(),
                               flags.error());
        std::size_t tables = 0;
        for (const std::uint8_t t : *flags) tables += t;
        if (tables != 0 && tables == files.size()) {
            dstd::Vector<table::TableInput> inputs;
            inputs.reserve(files.size());
            for (const auto& f : files)
                inputs.push_back(table::TableInput{f.file_path, f.index_path});
            auto opened =
                table::open_table_inputs(dstd::Span<const table::TableInput>(
                    inputs.data(), inputs.size()));
            if (!opened)
                return failed_plan(dstd::make_shared<detail::ViewPlan>(),
                                   opened.error());
            if (*opened) {
                auto plan = dstd::make_shared<detail::ViewPlan>();
                plan->files = std::move(files);
                plan->table = std::move(**opened);
                return plan;
            }
        }
        // A folder may hold traces and the tables written next to them.
        std::size_t kept = 0;
        for (std::size_t i = 0; i < files.size(); ++i)
            if ((*flags)[i] == 0) {
                if (kept != i) files[kept] = std::move(files[i]);
                ++kept;
            }
        files.resize(kept);
    }
    if (auto checked = check_readers(
            dstd::Span<const ViewFile>(files.data(), files.size()));
        !checked)
        return failed_plan(dstd::make_shared<detail::ViewPlan>(),
                           checked.error());
    auto fresh = ensure_indexes_fresh(files);
    auto plan = dstd::make_shared<detail::ViewPlan>();
    plan->files = std::move(files);
    if (!fresh) return failed_plan(plan, fresh.error());
    return plan;
}

ScanPlan from_file(dstd::Path file_path, dstd::Path index_path) {
    dstd::Vector<ViewFile> files;
    files.push_back(ViewFile{std::move(file_path), std::move(index_path)});
    return from_files(std::move(files));
}

coro::CoroTask<ScanPlan> from_inputs(dstd::Vector<dstd::String> inputs,
                                     dstd::Path index_dir,
                                     dstd::String format) {
    auto scoped = coro::with_scope([&](coro::Scope& scope) {
        return runtime::fs::expand_inputs(
            scope,
            dstd::Span<const dstd::String>(inputs.data(), inputs.size()));
    });
    auto expanded = co_await std::move(scoped);
    if (!expanded)
        co_return failed_plan(dstd::make_shared<detail::ViewPlan>(),
                              expanded.error());

    // A folder input holds one index at its root for the files below it,
    // such as the parts of a partitioned output; a nearer folder with its own
    // index store keeps its files.
    dstd::Vector<dstd::Path> folders;
    if (index_dir.empty()) {
        for (const auto& in : inputs) {
            dstd::StringView trimmed(in);
            while (trimmed.size() > 1 &&
                   dstd::path_detail::is_separator(trimmed.back(),
                                                   dstd::HOST_PATH_STYLE))
                trimmed.remove_suffix(1);
            common::InputFileStat st;
            if (common::stat_input(dstd::PathView(trimmed), st) &&
                !st.is_regular_file)
                folders.emplace_back(trimmed);
        }
    }
    const auto index_root = [&](dstd::PathView path) -> dstd::Path {
        const dstd::StringView text = path.str();
        for (const dstd::Path& folder : folders) {
            const dstd::StringView base = folder.str();
            if (!text.starts_with(base) || text.size() <= base.size() ||
                !dstd::path_detail::is_separator(text[base.size()],
                                                 dstd::HOST_PATH_STYLE))
                continue;
            dstd::PathView at = path.parent();
            while (at.str().size() >= base.size()) {
                if (common::input_exists(trace::index::store_of(at)))
                    return dstd::Path(at);
                const dstd::PathView up = at.parent();
                if (up.str().size() >= at.str().size()) break;
                at = up;
            }
        }
        return internal::determine_index_path(path, index_dir);
    };

    dstd::Vector<ViewFile> files;
    files.reserve(expanded->files.size());
    for (auto& path : expanded->files) {
        dstd::Path index = index_root(path);
        ViewFile vf{std::move(path), std::move(index)};
        vf.format = format;
        files.push_back(std::move(vf));
    }
    co_return from_files(std::move(files));
}

coro::CoroTask<ScanPlan> from_directory(dstd::Path dir, dstd::Path index_dir,
                                        dstd::String format) {
    dstd::Vector<dstd::String> inputs;
    inputs.emplace_back(dir.str());
    auto planning =
        from_inputs(std::move(inputs), std::move(index_dir), std::move(format));
    co_return co_await std::move(planning);
}

dstd::Result<dstd::Vector<TraceConfig>> config(const ScanPlan& plan) {
    if (plan->error) return *plan->error;
    dstd::Vector<TraceConfig> out;
    for (const auto& f : plan->files) {
        auto tail = read_trace_config(f.file_path);
        if (!tail.empty()) {
            for (auto& c : tail) out.push_back(std::move(c));
            continue;
        }
        if (f.index_path.empty()) continue;

        struct Sink : ExportSink {
            dstd::String buf;
            void write(dstd::StringView d) override { buf.append(d); }
        } sink;
        auto end_query = duql::Query::from_string(R"(name == "end")");
        if (!end_query) dstd::fatal("the end-event query does not parse");
        auto exported = export_json(filter(from_file(f.file_path, f.index_path),
                                           std::move(*end_query)),
                                    sink)
                            .get();
        if (!exported) return exported.error();
        std::size_t pos = 0;
        while (pos < sink.buf.size()) {
            std::size_t nl = sink.buf.find('\n', pos);
            if (nl == dstd::String::npos) nl = sink.buf.size();
            if (auto c = parse_end_event(
                    dstd::StringView(sink.buf).substr(pos, nl - pos)))
                out.push_back(std::move(*c));
            pos = nl + 1;
        }
    }
    return out;
}

namespace {

using ColTypeMap = dftracer::utils::dstd::StringViewMap<
    dftracer::utils::trace::index::store::ColumnType>;

void fold_col_map(ColTypeMap& into, const ColTypeMap& from) {
    for (const auto& [name, t] : from) {
        auto [pos, inserted] = into.emplace(name, t);
        if (!inserted)
            pos->second =
                dftracer::utils::trace::index::store::merge_column_type(
                    pos->second, t);
    }
}

using FileTypes = dstd::Vector<
    dstd::Pair<dstd::String, dftracer::utils::trace::index::store::ColumnType>>;

// The plan's scanned catalog of `f` holds the paths of the members the index
// holds for it as `file`.
const ScannedCatalog* scanned_of(const ScannedCatalogs* scanned,
                                 const ViewFile& f,
                                 const trace::index::Snapshot& snapshot,
                                 const trace::index::FileRef& file) {
    if (scanned == nullptr) return nullptr;
    const auto it = scanned->find(f.file_path.str());
    if (it == scanned->end() ||
        !snapshot.holds_members(file.path(), it->second.revision))
        return nullptr;
    return &it->second;
}

// Calls `each(path, stat)` for each path of the catalog of `f` that a schema
// call reads: the index's when current, else the one the plan scanned for
// the members the index holds. Neither gives no path.
template <class Each>
dstd::Result<void> for_each_catalog_path(const ScannedCatalogs* scanned,
                                         const ViewFile& f,
                                         const trace::index::Snapshot& snapshot,
                                         const trace::index::FileRef& file,
                                         Each&& each) {
    if (trace::index::extension_current(
            snapshot, file, trace::index::store::IndexExtension::Catalog)) {
        auto listed = trace::index::catalog(snapshot, file);
        if (!listed) return listed.error();
        for (const auto& [path, stat] : *listed) each(path, stat);
        return {};
    }
    if (const auto* entry = scanned_of(scanned, f, snapshot, file))
        for (const auto& [path, stat] : entry->paths) each(path, stat);
    return {};
}

// The column types of the catalog of `f` that a schema call reads.
dstd::Result<FileTypes> file_types(const ScannedCatalogs* scanned,
                                   const ViewFile& f,
                                   const trace::index::Snapshot& snapshot,
                                   const trace::index::FileRef& file) {
    FileTypes out;
    auto listed = for_each_catalog_path(
        scanned, f, snapshot, file,
        [&](dstd::StringView path, const trace::index::store::PathStat& stat) {
            const auto type = trace::index::store::seen_column_type(stat.seen);
            if (type != trace::index::store::ColumnType::Unknown)
                out.emplace_back(dstd::String(path), type);
        });
    if (!listed) return listed.error();
    return out;
}

bool has_read_catalog(const ScannedCatalogs* scanned, const ViewFile& f,
                      const trace::index::Snapshot& snapshot,
                      const trace::index::FileRef& file) {
    return trace::index::extension_current(
               snapshot, file, trace::index::store::IndexExtension::Catalog) ||
           scanned_of(scanned, f, snapshot, file) != nullptr;
}

// Path-decoded files: the union of each file's catalog paths as written.
dstd::Result<ColTypeMap> harvest_path_types(const ViewPlan& plan) {
    ColTypeMap merged;
    Snapshots snapshots;
    const auto scanned = plan.scanned_catalogs->get();
    for (const auto& f : plan.files) {
        if (f.index_path.empty()) continue;
        const auto found = find_file_index(&plan, snapshots, f);
        if (!found) return found.error();
        if (!found->file) continue;
        auto types =
            file_types(scanned.get(), f, *found->snapshot, *found->file);
        if (!types) return types.error();
        ColTypeMap one;
        for (auto& [path, t] : *types)
            one.emplace(dstd::String(path.data(), path.size()), t);
        fold_col_map(merged, one);
    }
    return merged;
}

// Union the column types of the view's own files, reading each distinct index
// root in parallel. An index root also holds files the view does not read, so
// only the view's files contribute. Seeds the base axis fields.
dstd::Result<ColTypeMap> harvest_column_types(const ViewPlan& plan) {
    const dstd::Vector<ViewFile>& files = plan.files;
    // Distinct index roots (many files often share one index), each with the
    // view's files in it.
    dstd::Vector<dstd::Path> roots;
    dstd::Vector<dstd::Vector<const ViewFile*>> root_files;
    for (const auto& f : files) {
        if (f.index_path.empty()) continue;
        auto pos = std::find(roots.begin(), roots.end(), f.index_path);
        if (pos == roots.end()) {
            roots.push_back(f.index_path);
            root_files.emplace_back();
            pos = roots.end() - 1;
        }
        root_files[static_cast<std::size_t>(pos - roots.begin())].push_back(&f);
    }
    const auto scanned = plan.scanned_catalogs->get();

    ColTypeMap merged;
    // Base axis fields are always present and not harvested as columns.
    merged.emplace("pid",
                   dftracer::utils::trace::index::store::ColumnType::Int64);
    merged.emplace("tid",
                   dftracer::utils::trace::index::store::ColumnType::Int64);
    merged.emplace("ts",
                   dftracer::utils::trace::index::store::ColumnType::Int64);
    merged.emplace("dur",
                   dftracer::utils::trace::index::store::ColumnType::Int64);

    if (!roots.empty()) {
        const auto n = static_cast<std::int64_t>(roots.size());
        std::mutex failure_mu;
        dstd::Optional<dstd::Error> failure;
        ColTypeMap twins;
        auto reduced = default_runtime().parallel_reduce<ColTypeMap>(
            n, 1, ColTypeMap{},
            [&](std::int64_t begin, std::int64_t end) {
                ColTypeMap local;
                auto fail = [&](dstd::Error error) {
                    std::lock_guard<std::mutex> lock(failure_mu);
                    if (!failure) failure = std::move(error);
                };
                for (std::int64_t i = begin; i < end; ++i) {
                    const auto snapshot =
                        snapshot_of(plan, roots[static_cast<std::size_t>(i)]);
                    if (!snapshot) {
                        fail(snapshot.error());
                        return local;
                    }
                    for (const ViewFile* f :
                         root_files[static_cast<std::size_t>(i)]) {
                        const auto file = snapshot->file(
                            fileio::get_logical_path(f->file_path));
                        if (!file) continue;
                        auto types =
                            file_types(scanned.get(), *f, *snapshot, *file);
                        if (!types) {
                            fail(types.error());
                            return local;
                        }
                        ColTypeMap one;
                        ColTypeMap root_types;
                        for (auto& [path, t] : *types) {
                            dstd::StringView name(path.data(), path.size());
                            const bool arg = name.starts_with("args.");
                            if (arg) name.remove_prefix(5);
                            if (!arg) root_types.emplace(dstd::String(name), t);
                            auto [at, fresh] =
                                one.emplace(dstd::String(name), t);
                            if (!fresh)
                                at->second =
                                    trace::index::store::merge_column_type(
                                        at->second, t);
                        }
                        // A root value and its args twin of another kind
                        // share a name, so the data decides its type.
                        using CT = trace::index::store::ColumnType;
                        for (const auto& [name, t] : root_types)
                            if (const auto it = one.find(name);
                                it != one.end() && it->second == CT::Json &&
                                t != CT::Json) {
                                std::lock_guard<std::mutex> lock(failure_mu);
                                twins.emplace(name, t);
                            }
                        fold_col_map(local, one);
                    }
                }
                return local;
            },
            [](ColTypeMap a, ColTypeMap b) {
                fold_col_map(a, b);
                return a;
            });
        if (failure) return *failure;
        if (!reduced) return reduced.error();
        fold_col_map(merged, *reduced);
        for (const auto& [name, t] : twins)
            merged.insert_or_assign(name,
                                    trace::index::store::ColumnType::Unknown);
    }
    return merged;
}

// Declared fields override the observed types of their paths and are columns
// even before an index has seen them; an ISO-8601 time is its microseconds.
void overlay_declared(
    ColTypeMap& m, const dftracer::utils::trace::index::RecordSchema& schema) {
    using CT = trace::index::store::ColumnType;
    for (const auto& f : schema.fields) {
        CT t = CT::String;
        switch (f.type) {
            case trace::index::FieldType::Bool:
            case trace::index::FieldType::Int:
                t = CT::Int64;
                break;
            case trace::index::FieldType::Float:
                t = CT::Float64;
                break;
            case trace::index::FieldType::String:
                t = f.role == trace::index::Role::Time ? CT::Int64 : CT::String;
                break;
            case trace::index::FieldType::Json:
                t = CT::Json;
                break;
        }
        m.insert_or_assign(f.path, t);
    }
}

// Every schema call reads the columns here, so they all list the same
// columns: from the path catalog, which an Indexer build writes. A file whose
// index has none is scanned for it first; a file with no index yet is left to
// its first query.
dstd::Result<ColTypeMap> harvest_plan_types(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    if (auto ensured = ensure_catalog(plan, CatalogFiles::Indexed); !ensured)
        return ensured.error();
    if (!detail::plan_by_path(*plan)) return harvest_column_types(*plan);
    auto m = harvest_path_types(*plan);
    if (!m) return m;
    overlay_declared(*m, detail::plan_record_schema(*plan));
    return m;
}

}  // namespace

dstd::Result<dstd::Vector<dstd::String>> columns(const ScanPlan& plan) {
    auto m = harvest_plan_types(plan);
    if (!m) return m.error();
    dstd::Vector<dstd::String> out;
    out.reserve(m->size());
    for (auto& [name, t] : *m) out.emplace_back(name);
    std::sort(out.begin(), out.end());
    return out;
}

namespace {

const char* path_type_name(dftracer::utils::trace::index::store::PathType t) {
    using PT = dftracer::utils::trace::index::store::PathType;
    switch (t) {
        case PT::NullValue:
            return "null";
        case PT::Bool:
            return "bool";
        case PT::Int:
            return "int";
        case PT::Uint:
            return "uint";
        case PT::Double:
            return "float";
        case PT::String:
            return "string";
        case PT::Mixed:
            return "mixed";
        case PT::Object:
            return "object";
        case PT::Array:
            return "array";
    }
    return "mixed";
}

}  // namespace

dstd::Result<dstd::Optional<dstd::Path>> file_without_catalog(
    const ScanPlan& plan) {
    Snapshots snapshots;
    const auto scanned = plan->scanned_catalogs->get();
    for (const auto& f : plan->files) {
        if (f.index_path.empty())
            return dstd::Optional<dstd::Path>(f.file_path);
        const auto found = find_file_index(plan.get(), snapshots, f);
        if (!found) return found.error();
        if (!found->file ||
            !has_read_catalog(scanned.get(), f, *found->snapshot, *found->file))
            return dstd::Optional<dstd::Path>(f.file_path);
    }
    return dstd::Optional<dstd::Path>();
}

namespace {

// The plan of a scan that reads only records and no ops of `plan`.
dstd::SharedPtr<detail::ViewPlan> catalog_scan_plan(const ScanPlan& plan) {
    auto only = dstd::make_shared<detail::ViewPlan>();
    only->record_schema = plan->record_schema;
    only->names_schema = plan->names_schema;
    only->all_records = true;
    only->rollup_root = plan->rollup_root;
    only->views_root = plan->views_root;
    only->memory_budget = plan->memory_budget;
    only->cancelled = plan->cancelled;
    only->scan_counter = plan->scan_counter;
    return only;
}

bool is_file_past_pin(const ViewFile& f, const trace::index::FileRef& file) {
    return f.pinned_c_end > 0 &&
           (f.pinned_uc_begin > 0 || file.stat().size != f.pinned_c_end);
}

}  // namespace

dstd::Result<void> ensure_catalog(const ScanPlan& plan, CatalogFiles files) {
    if (plan->error) return *plan->error;
    // Before the scan starts its workers, so that their heaps take small pages
    // under a small budget.
    const memory::JobBudgetScope idle_budget(plan->memory_budget);
    Snapshots snapshots;
    auto only = catalog_scan_plan(plan);
    const auto scanned = plan->scanned_catalogs->get();
    // The members stat of each indexed file, for one no scan unit reads; a
    // file with no index yet gets one from its scan, which builds the index.
    dstd::Vector<dstd::Optional<trace::index::SourceStat>> members;
    for (const auto& f : plan->files) {
        if (f.index_path.empty()) continue;
        const auto found = find_file_index(plan.get(), snapshots, f);
        if (!found) return found.error();
        if (found->file) {
            if (is_file_past_pin(f, *found->file) ||
                has_read_catalog(scanned.get(), f, *found->snapshot,
                                 *found->file))
                continue;
            members.emplace_back(found->file->stat());
        } else {
            if (files == CatalogFiles::Indexed) continue;
            members.emplace_back();
        }
        only->files.push_back(f);
    }
    snapshots.clear();
    if (only->files.empty()) return {};
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    // A cancel stays seen once the scan saw it: a file it read whole before
    // then is neither published nor kept.
    auto cancel_seen = dstd::make_shared<std::atomic<bool>>(false);
    if (plan->cancelled) {
        only->cancelled = dstd::make_shared<dstd::Function<bool()>>(
            [cancel_seen, asked = plan->cancelled] {
                if (cancel_seen->load(std::memory_order_acquire)) return true;
                if (!(*asked)()) return false;
                cancel_seen->store(true, std::memory_order_release);
                return true;
            });
    }
    dftracer::utils::dstd::StringIntern intern;
    // The write is best effort: a read-only or locked index keeps none, so
    // the plan keeps what the scan saw of the members it read.
    trace::index::extensions::CatalogFold fold(
        intern,
        trace::index::build::for_schema({}, detail::plan_record_schema(*plan))
            .params_hash(trace::index::store::IndexExtension::Catalog));
    fold.read_with(detail::plan_record_schema(*plan), detail::OwnSchema(*plan));
    for (std::size_t i = 0; i < only->files.size(); ++i)
        if (members[i])
            fold.expect_file(only->files[i].file_path.str(),
                             only->files[i].index_path, *members[i]);
    fold.stop_when(only->cancelled);
    const dstd::Vector<detail::Fold*> folds{&fold};
    auto ran = default_runtime().block_on(
        coro::named("view_ensure_catalog",
                    [&]() -> coro::CoroTask<dstd::Result<ExportStats>> {
                        co_return co_await detail::run_folds(
                            *only, folds, intern, nullptr, nullptr, false);
                    }()));
    if (cancel_seen->load(std::memory_order_acquire))
        return dstd::Error{dstd::Condition::Cancelled,
                           "the catalog scan was cancelled"};
    if (!ran) return ran.error();
    // The index is the truth: keep only what it still lacks, for the members
    // it still holds.
    ScannedCatalogs kept;
    for (const ViewFile& f : only->files) {
        const dstd::StringView file = f.file_path.str();
        const auto read = fold.members(file);
        if (!read || !fold.read_whole(file)) continue;
        const auto found = find_file_index(plan.get(), snapshots, f);
        if (!found) return found.error();
        if (!found->file ||
            trace::index::extension_current(
                *found->snapshot, *found->file,
                trace::index::store::IndexExtension::Catalog) ||
            !found->snapshot->holds_members(found->file->path(), *read))
            continue;
        kept.insert_or_assign(dstd::String(file),
                              ScannedCatalog{*read, fold.file_paths(file)});
    }
    return keep_scanned_catalogs(plan, std::move(kept));
}

dstd::Result<void> keep_scanned_catalogs(const ScanPlan& plan,
                                         ScannedCatalogs kept) {
    if (kept.empty()) return {};
    dstd::Optional<dstd::Error> failed;
    plan->scanned_catalogs->update(
        [&](const dstd::SharedPtr<const ScannedCatalogs>& current)
            -> dstd::SharedPtr<const ScannedCatalogs> {
            auto next = current ? dstd::make_shared<ScannedCatalogs>(*current)
                                : dstd::make_shared<ScannedCatalogs>();
            // Read under the lock, so no other update lands in between.
            Snapshots fresh;
            for (auto& [file, entry] : kept) {
                const auto held = next->find(file);
                const auto f =
                    std::find_if(plan->files.begin(), plan->files.end(),
                                 [&](const ViewFile& known) {
                                     return known.file_path.str() == file;
                                 });
                if (held != next->end() && f != plan->files.end()) {
                    const auto found = find_file_index(nullptr, fresh, *f);
                    if (!found) {
                        failed = found.error();
                        return current;
                    }
                    const auto is_current =
                        [&](const trace::index::SourceStat& revision) {
                            return found->file &&
                                   found->snapshot->holds_members(
                                       found->file->path(), revision);
                        };
                    if (is_current(held->second.revision) &&
                        !is_current(entry.revision))
                        continue;
                }
                next->insert_or_assign(file, std::move(entry));
            }
            return dstd::SharedPtr<const ScannedCatalogs>(std::move(next));
        });
    if (failed) return *failed;
    return {};
}

dstd::Result<dstd::Vector<SchemaLeaf>> schema_tree(const ScanPlan& plan) {
    if (auto ensured = ensure_catalog(plan); !ensured) return ensured.error();
    return catalog_tree(plan);
}

dstd::Result<dstd::Vector<SchemaLeaf>> catalog_tree(const ScanPlan& plan,
                                                    bool has_containers) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    dstd::HashMap<dstd::String, trace::index::store::PathStat> merged;
    Snapshots snapshots;
    auto past_pin = catalog_scan_plan(plan);
    const auto scanned = plan->scanned_catalogs->get();
    for (const auto& f : plan->files) {
        if (f.index_path.empty()) continue;
        const auto found = find_file_index(plan.get(), snapshots, f);
        if (!found) return found.error();
        if (!found->file) continue;
        if (is_file_past_pin(f, *found->file)) {
            past_pin->files.push_back(f);
            continue;
        }
        auto listed = for_each_catalog_path(
            scanned.get(), f, *found->snapshot, *found->file,
            [&](dstd::StringView path,
                const trace::index::store::PathStat& stat) {
                trace::index::extensions::add_path_stat(merged, path, stat);
            });
        if (!listed) return listed.error();
    }
    if (!past_pin->files.empty()) {
        // The stored catalog also counts the rows after the pin.
        dftracer::utils::dstd::StringIntern intern;
        trace::index::extensions::CatalogFold fold(intern, 0, false);
        const dstd::Vector<detail::Fold*> folds{&fold};
        auto ran = default_runtime().block_on(
            coro::named("view_scan_catalog",
                        [&]() -> coro::CoroTask<dstd::Result<ExportStats>> {
                            co_return co_await detail::run_folds(
                                *past_pin, folds, intern, nullptr, nullptr);
                        }()));
        if (!ran) return ran.error();
        for (const auto& [path, stat] : fold.paths())
            trace::index::extensions::add_path_stat(merged, path, stat);
    }
    dstd::Map<dstd::String, SchemaLeaf> leaves;
    for (auto& [path, stat] : merged)
        if (has_containers ||
            (stat.type != trace::index::store::PathType::Object &&
             stat.type != trace::index::store::PathType::Array))
            leaves[path] =
                SchemaLeaf{path, path_type_name(stat.type), stat.count, {}, {}};
    const trace::index::RecordSchema& schema =
        detail::plan_record_schema(*plan);
    for (const auto& f : schema.fields) {
        auto [pos, inserted] =
            leaves.try_emplace(dstd::String(f.path.data(), f.path.size()));
        SchemaLeaf& leaf = pos->second;
        if (inserted) {
            leaf.path = f.path;
            const dstd::String below = f.path + ".";
            const bool has_leaves =
                f.type == trace::index::FieldType::Json &&
                std::any_of(merged.begin(), merged.end(), [&](const auto& kv) {
                    return kv.first.starts_with(below);
                });
            if (!has_leaves) leaf.count = 0;
        }
        leaf.field = f.name;
        leaf.declared_type =
            dstd::String(trace::index::field_type_name(f.type));
    }
    dstd::Vector<SchemaLeaf> out;
    out.reserve(leaves.size());
    for (auto& [path, leaf] : leaves) out.push_back(std::move(leaf));
    return out;
}

dstd::Result<dstd::Vector<ColumnInfo>> schema(const ScanPlan& plan) {
    auto harvested = harvest_plan_types(plan);
    if (!harvested) return harvested.error();
    dstd::Vector<ColumnInfo> out;
    out.reserve(harvested->size());
    for (auto& [name, t] : *harvested)
        out.push_back(ColumnInfo{
            dstd::String(name),
            dstd::String(
                dftracer::utils::trace::index::store::column_type_name(t))});
    std::sort(out.begin(), out.end(),
              [](const ColumnInfo& a, const ColumnInfo& b) {
                  return a.name < b.name;
              });
    return out;
}

dstd::Result<dstd::SharedPtr<const detail::JsonColumns>> json_columns(
    const detail::ViewPlan& plan) {
    using CT = dftracer::utils::trace::index::store::ColumnType;
    if (auto resolved = detail::resolve_record_schema(plan); !resolved)
        return resolved.error();
    const bool by_path = detail::plan_by_path(plan);
    const auto& schema = detail::plan_record_schema(plan);
    auto harvested =
        by_path ? harvest_path_types(plan) : harvest_column_types(plan);
    if (!harvested) return harvested.error();
    ColTypeMap& m = *harvested;
    if (by_path) overlay_declared(m, schema);
    auto out = dstd::make_shared<detail::JsonColumns>();
    for (const auto& [name, t] : m) {
        if (t != CT::Json) continue;
        const auto* field = schema.field_at(name);
        const bool text =
            field &&
            field->type == dftracer::utils::trace::index::FieldType::Json;
        // A dftracer catalog names args bare, so a top-level field of the
        // same name merges in; only the args column is JSON.
        if (by_path)
            out->emplace(detail::column_name_of(name), text);
        else
            out->emplace(detail::arg_column_name(name), text);
    }
    if (out->empty()) return dstd::SharedPtr<const detail::JsonColumns>();
    return dstd::SharedPtr<const detail::JsonColumns>(std::move(out));
}

dstd::Result<dstd::HashMap<dstd::String, dataframe::DataType>> column_types(
    const ScanPlan& plan) {
    using CT = dftracer::utils::trace::index::store::ColumnType;
    auto harvested = harvest_plan_types(plan);
    if (!harvested) return harvested.error();
    dstd::HashMap<dstd::String, dataframe::DataType> out;
    out.reserve(harvested->size());
    for (auto& [name, t] : *harvested) {
        dataframe::DataType type =
            dataframe::scalar(dataframe::TypeId::Unknown);
        switch (t) {
            case CT::Int64:
                type.id = dataframe::TypeId::Int64;
                break;
            case CT::Float64:
                type.id = dataframe::TypeId::Float64;
                break;
            case CT::String:
                type.id = dataframe::TypeId::String;
                break;
            case CT::Json:
                type.id = dataframe::TypeId::String;
                type.set_json(true);
                break;
            case CT::Unknown:
                break;
        }
        out.emplace(name, std::move(type));
    }
    return out;
}

TimeMetric time_metric(const ScanPlan& plan) {
    if (plan->files.empty()) return TimeMetric::Us;
    return trace::read_time_metric(plan->files.front().file_path);
}

ScanPlan filter(const ScanPlan& plan, Query q) {
    auto next = clone(plan);
    if (next->query) {
        next->query = duql::conjoin(*next->query, q);
    } else {
        next->query = std::move(q);
    }
    return next;
}

ScanPlan phase(const ScanPlan& plan, Phase p) {
    auto next = clone(plan);
    next->phase = p;
    next->all_records = p == Phase::Any;
    return next;
}

ScanPlan time_range(const ScanPlan& plan, double begin, double end) {
    if (auto role = detail::require_role(*plan, "time_range"); !role)
        return failed_plan(plan, role.error());
    auto next = clone(plan);
    next->timed = true;
    next->time_range = dstd::make_pair(begin, end);
    return next;
}

ScanPlan time_bucket(const ScanPlan& plan, std::uint64_t interval_us) {
    if (auto role = detail::require_role(*plan, "time_bucket"); !role)
        return failed_plan(plan, role.error());
    auto next = clone(plan);
    next->timed = true;
    next->time_bucket_us = interval_us;
    strip_redundant_time_bucket(*next);
    return next;
}

ScanPlan time_bucket(const ScanPlan& plan, std::uint64_t interval_us,
                     std::uint64_t origin_us) {
    if (auto role = detail::require_role(*plan, "time_bucket"); !role)
        return failed_plan(plan, role.error());
    auto next = clone(plan);
    next->timed = true;
    next->time_bucket_us = interval_us;
    next->bucket_origin_us = origin_us;
    next->bucket_origin_min = false;
    strip_redundant_time_bucket(*next);
    return next;
}

ScanPlan time_bucket_min(const ScanPlan& plan, std::uint64_t interval_us) {
    if (auto role = detail::require_role(*plan, "time_bucket"); !role)
        return failed_plan(plan, role.error());
    auto next = clone(plan);
    next->timed = true;
    next->time_bucket_us = interval_us;
    next->bucket_origin_min = true;
    strip_redundant_time_bucket(*next);
    return next;
}

ScanPlan occ_cell(const ScanPlan& plan, std::uint64_t cell_us) {
    auto next = clone(plan);
    next->occ_cell_us = cell_us;
    return next;
}

ScanPlan time_scale(const ScanPlan& plan, double ns_ratio) {
    if (ns_ratio != 1.0 && detail::plan_by_path(*plan))
        return failed_plan(
            plan,
            dstd::Error::from_format<
                "time_scale scales dftracer ts and dur; schema {} gives its "
                "time units on its time and duration fields">(
                common::ErrorCode::InvalidArgument,
                detail::plan_record_schema(*plan).id));
    auto next = clone(plan);
    next->time_scale = ns_ratio;
    return next;
}

ScanPlan group_by(const ScanPlan& plan, dstd::Vector<GroupKey> keys) {
    if (auto checked = check_keys(*plan, keys); !checked)
        return failed_plan(plan, checked.error());
    if (auto shared = shared_column(*plan, group_reads(keys, plan->agg)))
        return failed_plan(plan, std::move(*shared));
    auto next = clone(plan);
    next->group_by = std::move(keys);
    strip_redundant_time_bucket(*next);
    return next;
}

ScanPlan agg(const ScanPlan& plan, dstd::Vector<AggSpec> specs) {
    bool timed = plan->timed;
    for (const AggSpec& s : specs)
        if (is_occupancy_op(s.op)) {
            if (auto role =
                    detail::require_role(*plan, "an occupancy aggregate",
                                         detail::TraceRole::Duration);
                !role)
                return failed_plan(plan, role.error());
            timed = true;
        }
    if (auto shared = shared_column(*plan, group_reads(plan->group_by, specs)))
        return failed_plan(plan, std::move(*shared));
    auto next = clone(plan);
    next->timed = timed;
    next->agg = std::move(specs);
    return next;
}

namespace {

dstd::Optional<AggOp> plain_agg_op(
    dftracer::utils::dataframe::field::AggFn fn) {
    using dftracer::utils::dataframe::field::AggFn;
    switch (fn) {
        case AggFn::Count:
            return AggOp::Count;
        case AggFn::Sum:
            return AggOp::Sum;
        case AggFn::Min:
            return AggOp::Min;
        case AggFn::Max:
            return AggOp::Max;
        case AggFn::Mean:
            return AggOp::Mean;
        case AggFn::Var:
            return AggOp::Var;
        case AggFn::Std:
            return AggOp::Std;
        case AggFn::Skew:
            return AggOp::Skew;
        case AggFn::Kurt:
            return AggOp::Kurt;
        case AggFn::ArgMax:
            return dstd::nullopt;
    }
    dstd::fatal("unhandled aggregate function");
}

// Lower a named (non-wildcard) field aggregate to an AggSpec. The field is
// carried through verbatim, so dotted args.* names resolve exactly like the
// string / AggSpec forms.
AggSpec lower_field_agg(const FieldAggExpr& e) {
    using dftracer::utils::dataframe::field::AggFn;
    if (e.fn() == AggFn::ArgMax)
        return AggSpec(AggOp::ArgMax, dstd::String(e.field()), "",
                       dstd::String(e.by()));
    const auto op = plain_agg_op(e.fn());
    if (!op) dstd::fatal("unhandled aggregate function");
    return AggSpec(*op, dstd::String(e.field()));
}

}  // namespace

ScanPlan agg(const ScanPlan& plan, dstd::Vector<FieldAggExpr> exprs) {
    using dftracer::utils::dataframe::field::AggFn;
    dstd::Vector<AggSpec> specs;
    specs.reserve(exprs.size());
    // Wildcard (F.any) reductions run over every discovered numeric arg. Mean
    // alone keeps the legacy bare column; other reductions (and mean alongside
    // them) emit `<op>_<arg>` columns via numeric_arg_aggs.
    dstd::Vector<AggSpec> num_args;
    bool wildcard_mean = false;
    for (const auto& e : exprs) {
        if (e.wildcard()) {
            const auto op = plain_agg_op(e.fn());
            if (e.fn() == AggFn::Mean) {
                wildcard_mean = true;
            } else if (e.fn() == AggFn::Count) {
                specs.push_back(AggSpec(AggOp::Count));
            } else if (op) {
                num_args.push_back(AggSpec(*op));
            } else {
                return failed_plan(
                    plan,
                    dstd::Error{common::ErrorCode::InvalidArgument,
                                "F.any supports .count()/.mean()/.sum()/.min()/"
                                ".max()/.var()/.std()/.skew()/.kurt(); name a "
                                "field for argmax or percentile, e.g. "
                                "F(\"args.level\").pct(0.9)"});
            }
            continue;
        }
        specs.push_back(lower_field_agg(e));
    }
    ScanPlan v = plan;
    if (!specs.empty()) v = agg(v, std::move(specs));
    if (wildcard_mean && num_args.empty()) {
        v = agg_numeric_args(v);
    } else {
        if (wildcard_mean) num_args.push_back(AggSpec(AggOp::Mean));
        if (!num_args.empty()) v = agg_numeric_args(v, std::move(num_args));
    }
    return v;
}

ScanPlan agg_numeric_args(const ScanPlan& plan) {
    auto next = clone(plan);
    next->auto_numeric_metrics = true;
    return next;
}

ScanPlan agg_numeric_args(const ScanPlan& plan,
                          dstd::Vector<AggSpec> reductions) {
    for (const auto& s : reductions)
        if (!is_dyn_reduction(s.op))
            return failed_plan(
                plan, dstd::Error{common::ErrorCode::InvalidArgument,
                                  "agg_numeric_args supports only "
                                  "Count/Sum/Min/Max/SumSq/Mean/Var/Std/Skew/"
                                  "Kurt over numeric args; Pct/Hist/ArgMax "
                                  "need a named field"});
    auto next = clone(plan);
    next->auto_numeric_metrics = true;
    next->numeric_arg_aggs = std::move(reductions);
    return next;
}

ScanPlan memory_budget(const ScanPlan& plan, std::uint64_t bytes) {
    auto next = clone(plan);
    next->memory_budget = bytes;
    return next;
}

ScanPlan count_scans(const ScanPlan& plan,
                     dstd::SharedPtr<ScanCounter> counter) {
    auto next = clone(plan);
    next->scan_counter = std::move(counter);
    return next;
}

ScanPlan auto_spill(const ScanPlan& plan) {
    // ~1/3 of available memory, floored so tiny machines still get a workable
    // in-core window before spilling.
    std::uint64_t budget =
        static_cast<std::uint64_t>(memory::detect_available_memory() / 3);
    if (budget < memory::MIN_MEMORY_BUDGET_BYTES)
        budget = memory::MIN_MEMORY_BUDGET_BYTES;
    return memory_budget(plan, budget);
}

ScanPlan select(const ScanPlan& plan, dstd::Vector<dstd::String> cols) {
    if (auto shared = shared_column(*plan, cols))
        return failed_plan(plan, std::move(*shared));
    auto next = clone(plan);
    next->select = std::move(cols);
    return next;
}

ScanPlan name_columns(const ScanPlan& plan,
                      dstd::Vector<dataframe::Field> columns,
                      dstd::Vector<dstd::String> scalar) {
    dstd::Vector<dstd::String> reads;
    reads.reserve(columns.size());
    for (const auto& c : columns) reads.push_back(c.name);
    if (auto shared = shared_column(*plan, reads))
        return failed_plan(plan, std::move(*shared));
    auto next = clone(plan);
    next->named_columns = std::move(columns);
    next->scalar_columns = std::move(scalar);
    return next;
}

ScanPlan limit(const ScanPlan& plan, std::uint64_t n) {
    auto next = clone(plan);
    next->limit = n;
    return next;
}

ScanPlan offset(const ScanPlan& plan, std::uint64_t n) {
    auto next = clone(plan);
    next->offset = n;
    return next;
}

ScanPlan sort_by(const ScanPlan& plan, dstd::String column, bool descending) {
    auto next = clone(plan);
    next->sort_col = std::move(column);
    next->sort_desc = descending;
    return next;
}

ScanPlan topk(const ScanPlan& plan, dstd::String column, std::int64_t k,
              bool largest) {
    auto next = clone(plan);
    next->topk_col = std::move(column);
    next->topk_k = k;
    next->topk_largest = largest;
    return next;
}

ScanPlan materialize(const ScanPlan& plan, std::uint64_t checkpoint_size,
                     std::uint64_t part_size) {
    auto next = clone(plan);
    next->materialize = true;
    next->mv_checkpoint_size = checkpoint_size;
    next->mv_part_size = part_size;
    return next;
}

ScanPlan timed(const ScanPlan& plan) {
    auto next = clone(plan);
    next->timed = true;
    return next;
}

ScanPlan record_schema(const ScanPlan& plan, dstd::StringView id) {
    const auto found = dftracer::utils::trace::index::get_schema(id);
    if (!found) return failed_plan(plan, found.error());
    const auto& p = **found;
    auto next = clone(plan);
    // Registered record_schemas live until the process exits.
    next->record_schema.set(
        dstd::SharedPtr<const dftracer::utils::trace::index::RecordSchema>(
            dstd::SharedPtr<void>(), &p));
    next->names_schema = true;
    next->record_schema_error.reset();
    next->schema.reset();
    next->resolver.reset();
    // A catalog lists the fields as the schema it was scanned under reads them.
    next->scanned_catalogs =
        dstd::make_shared<detail::LockedSharedPtr<const ScannedCatalogs>>();
    return next;
}

ScanPlan cancel_when(const ScanPlan& plan, dstd::Function<bool()> pred) {
    auto next = clone(plan);
    next->cancelled =
        dstd::make_shared<dstd::Function<bool()>>(std::move(pred));
    return next;
}

ScanPlan ordered(const ScanPlan& plan) {
    auto next = clone(plan);
    next->ordered = true;
    return next;
}

ScanPlan rollup_root(const ScanPlan& plan, dstd::Path dir) {
    auto next = clone(plan);
    next->rollup_root = std::move(dir);
    return next;
}

ScanPlan views_root(const ScanPlan& plan, dstd::Path dir) {
    auto next = clone(plan);
    next->views_root = std::move(dir);
    return next;
}

coro::CoroTask<dstd::Result<ExportStats>> for_each_batch(
    ScanPlan plan,
    dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>
        on_batch,
    std::size_t slot_count, std::uint64_t limit) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_scan_batches(plan, slot_count, limit,
                                                on_batch);
}

dstd::Result<bool> export_would_bootstrap(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    return detail::export_bootstrap_eligible(*plan);
}

dstd::Result<bool> collect_would_bootstrap(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    return detail::collect_bootstrap_eligible(*plan);
}

coro::CoroTask<dstd::Result<ExportStats>> export_json(ScanPlan plan,
                                                      ExportSink& sink) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_export(*plan, sink);
}

coro::CoroTask<dstd::Result<ExportStats>> export_trace(ScanPlan plan,
                                                       TraceWriteOptions opts) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_export_trace(*plan, opts);
}

dstd::Optional<ScanPlan> line_export_plan(const dataframe::LazyFrame& plan) {
    if (!plan.status()) return {};
    const dataframe::LazyFrame planned = dataframe::detail::optimize_plan(plan);
    if (dataframe::detail::first_op(planned)) return {};
    const auto* src = dynamic_cast<const ViewSource*>(
        dataframe::detail::plan_source(planned).get());
    if (src == nullptr || src->output() != TraceOutput::Events) return {};
    const ScanPlan& v = src->scan_plan();
    if (!detail::is_row_query(*v) || !v->select.empty() || v->offset != 0 ||
        v->limit != 0)
        return {};
    return v;
}

coro::CoroTask<dstd::Result<trace::writer::OutputSummary>> export_lines(
    ScanPlan plan, trace::writer::OutputOptions options) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    if (options.memory_budget != 0 &&
        (plan->memory_budget == 0 ||
         options.memory_budget < plan->memory_budget))
        plan = memory_budget(plan, options.memory_budget);
    auto exporting = detail::run_export_lines(*plan, std::move(options));
    auto exported = co_await std::move(exporting);
    if (!exported) co_return exported.error();
    co_return std::move(exported->summary);
}

dataframe::LazyFrame collect(const ScanPlan& plan) {
    // A row-query select is built by the scan producer itself (NativeRowFold /
    // StreamRowFold, via build_row_frame's select branch), which emits exactly
    // the selected columns. Keep it in the scan plan rather than stripping it
    // and re-projecting with LazyFrame::select: a streaming morsel's schema is
    // data-dependent (its arg columns are discovered at scan time), so a
    // LazyFrame projection resolved against the source's index-derived schema
    // would miss an un-indexed arg column and index the morsel out of bounds.
    const bool row_query = detail::is_row_query(*plan);
    const bool select_in_scan = row_query && !plan->select.empty();

    dstd::SharedPtr<detail::ViewPlan> stripped = clone(plan);
    if (!select_in_scan) stripped->select.clear();
    stripped->sort_col.clear();
    stripped->sort_desc = false;
    stripped->topk_col.clear();
    stripped->topk_k = -1;
    stripped->topk_largest = true;
    stripped->offset = 0;
    stripped->limit = 0;

    dataframe::LazyFrame lf =
        dataframe::LazyFrame::scan(
            dstd::make_shared<ViewSource>(ScanPlan(std::move(stripped))))
            .memory_budget(plan->memory_budget);
    if (plan->error) return dataframe::detail::fail_plan(lf, *plan->error);

    // A row query's scan producer canonicalizes arg column names to
    // "args.<key>" (see build_row_frame); sort/topk on a bare arg name must
    // resolve to that same column.
    if (!plan->sort_col.empty())
        lf = lf.sort_by(row_query
                            ? detail::canonical_row_column_name(
                                  plan->sort_col, detail::plan_by_path(*plan))
                            : dstd::String(plan->sort_col),
                        plan->sort_desc);
    if (!plan->topk_col.empty())
        lf =
            lf.topk(row_query ? detail::canonical_row_column_name(
                                    plan->topk_col, detail::plan_by_path(*plan))
                              : dstd::String(plan->topk_col),
                    plan->topk_k, plan->topk_largest);
    if (plan->offset || plan->limit) {
        const std::int64_t off = static_cast<std::int64_t>(plan->offset);
        const std::int64_t len = plan->limit
                                     ? static_cast<std::int64_t>(plan->limit)
                                     : std::numeric_limits<std::int64_t>::max();
        lf = lf.slice(off, len);
    }
    if (!select_in_scan && !plan->select.empty())
        lf = lf.select(dstd::Vector<dstd::String>(plan->select.begin(),
                                                  plan->select.end()));
    return lf;
}

coro::AsyncGenerator<dstd::Result<dataframe::DataFrame>> stream(
    ScanPlan plan, std::int64_t batch_size) {
    dataframe::LazyFrame lf = collect(plan);
    auto gen = lf.stream(batch_size);
    for (;;) {
        auto df = co_await gen.next();
        if (!df) break;
        co_yield std::move(*df);
    }
}

coro::CoroTask<dstd::Result<dataframe::DataFrame>> collect_frame(
    ScanPlan plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    // A row query (no group_by/agg) returns the matching events, not a count.
    if (detail::is_row_query(*plan))
        co_return co_await detail::run_collect_rows(*plan);
    // Every aggregation runs through the dataframe engine; materialize() opts
    // in to persisting its AggState partials as the rollup in the same pass.
    auto engine = detail::run_collect_via_engine(*plan);
    auto collected = co_await std::move(engine);
    if (!collected) co_return collected.error();
    co_return detail::apply_agg_post_ops(std::move(*collected), *plan);
}

bool is_row_query(const ScanPlan& plan) { return detail::is_row_query(*plan); }

namespace {

template <class R, class Run>
coro::CoroTask<dstd::Result<R>> run_scan_containment(ScanPlan plan,
                                                     ContainmentArgs args,
                                                     Run run) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    auto running = run(*plan, std::move(args));
    co_return co_await running;
}

}  // namespace

coro::CoroTask<dstd::Result<dataframe::DataFrame>> call_tree(
    ScanPlan plan, dstd::Vector<dstd::String> partition, dstd::String ts,
    dstd::String dur, dstd::String name) {
    return run_scan_containment<dataframe::DataFrame>(
        std::move(plan),
        ContainmentArgs{std::move(partition),
                        std::move(ts),
                        std::move(dur),
                        std::move(name),
                        {}},
        detail::run_call_tree);
}

coro::CoroTask<dstd::Result<dataframe::DataFrame>> flamegraph(
    ScanPlan plan, dstd::Vector<dstd::String> partition, dstd::String ts,
    dstd::String dur, dstd::String name, dstd::Vector<dstd::String> group) {
    return run_scan_containment<dataframe::DataFrame>(
        std::move(plan),
        ContainmentArgs{std::move(partition), std::move(ts), std::move(dur),
                        std::move(name), std::move(group)},
        detail::run_flamegraph);
}

coro::CoroTask<
    dstd::Result<dstd::Pair<dataframe::DataFrame, dataframe::DataFrame>>>
containment(ScanPlan plan, dstd::Vector<dstd::String> partition,
            dstd::String ts, dstd::String dur, dstd::String name,
            dstd::Vector<dstd::String> group) {
    return run_scan_containment<
        dstd::Pair<dataframe::DataFrame, dataframe::DataFrame>>(
        std::move(plan),
        ContainmentArgs{std::move(partition), std::move(ts), std::move(dur),
                        std::move(name), std::move(group)},
        detail::run_containment);
}

coro::CoroTask<dstd::Result<dstd::String>> flamegraph_partial(
    ScanPlan plan, dstd::Vector<dstd::String> partition, dstd::String ts,
    dstd::String dur, dstd::String name, dstd::Vector<dstd::String> group) {
    return run_scan_containment<dstd::String>(
        std::move(plan),
        ContainmentArgs{std::move(partition), std::move(ts), std::move(dur),
                        std::move(name), std::move(group)},
        detail::run_flamegraph_partial);
}

dataframe::DataFrame merge_flamegraph_partials(
    dstd::Span<const dstd::StringView> partials) {
    return detail::merge_flamegraph_partials(partials);
}

coro::CoroTask<dstd::Result<ExportStats>> run_folds(
    ScanPlan plan, dstd::Span<detail::Fold* const> folds,
    dftracer::utils::dstd::StringIntern& intern,
    detail::DynamicPrune* dyn_prune, coro::AsyncSemaphore* gate) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_folds(*plan, folds, intern, dyn_prune, gate);
}

coro::CoroTask<dstd::Result<ExportStats>> run(ScanPlan plan,
                                              const ProgressFn* progress) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_materialize(*plan, progress);
}

ScanPlan saved_records(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return failed_plan(plan, resolved.error());
    auto next = clone(plan);
    detail::widen_to_saved(*next);
    return next;
}

dstd::Result<dstd::Path> materialize_dir(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    if (auto uncut = detail::require_uncut(*plan, "materialize_dir"); !uncut)
        return uncut.error();
    return dftracer::utils::trace::index::cache::materialize_view_dir(*plan);
}

dstd::Result<SavedView> saved_view(const ScanPlan& plan) {
    const ScanPlan stored = saved_records(plan);
    if (auto resolved = detail::resolve_record_schema(*stored); !resolved)
        return resolved.error();
    return dftracer::utils::trace::index::cache::saved_view(*stored, *plan);
}

dstd::Result<void> register_materialized(const ScanPlan& plan,
                                         dstd::PathView dir) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    if (auto uncut = detail::require_uncut(*plan, "register_materialized");
        !uncut)
        return uncut.error();
    return dftracer::utils::trace::index::cache::register_view(dir, *plan);
}

dstd::Result<dstd::Vector<dstd::Path>> mv_source(const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    dstd::Vector<dstd::Path> out;
    if (auto mv =
            dftracer::utils::trace::index::cache::find_subsuming_view(*plan))
        for (const auto& f : *mv) out.push_back(f.file_path);
    return out;
}

coro::CoroTask<dstd::Result<IndexRecords>> collect_index_records(
    ScanPlan plan, int shard_begin, int shard_end,
    dstd::SharedPtr<ProgressFn> progress, ProducerAggregates producers) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_collect_index_records(
        *plan, shard_begin, shard_end, progress.get(), producers);
}

coro::CoroTask<dstd::Result<ExportStats>> export_counters(ScanPlan plan,
                                                          ExportSink& sink) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_export_counters(*plan, sink);
}

coro::CoroTask<dstd::Result<void>> materialize_partials(
    ScanPlan plan, dstd::Vector<dstd::StringView> partials) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_materialize_partials(*plan, partials);
}

dstd::Result<dstd::Optional<dataframe::DataFrame>> reconstruct_if_cached(
    const ScanPlan& plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    return detail::run_reconstruct_if_cached(*plan);
}

coro::CoroTask<dstd::Result<dstd::String>> aggregate_partial(ScanPlan plan) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        co_return resolved.error();
    co_return co_await detail::run_aggregate_partial(*plan);
}

dstd::Result<dataframe::DataFrame> merge_partials_to_table(
    const ScanPlan& plan, dstd::Span<const dstd::StringView> partials) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    return detail::merge_partials_to_table(*plan, partials);
}

dstd::Result<ExportStats> merge_counter_partials(
    const ScanPlan& plan, dstd::Span<const dstd::StringView> partials,
    ExportSink& sink) {
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return resolved.error();
    return detail::merge_counters_partials(*plan, partials, sink);
}

}  // namespace dftracer::utils::trace::views::detail::scan
