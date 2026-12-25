// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/fold_finalize.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

#include <exception>

namespace dftracer::utils::trace::index::extensions {

void ScanMembers::read(
    const dstd::Optional<trace::index::SourceStat>& members) {
    if (!any_) {
        read_ = members;
        any_ = true;
    } else if (read_.has_value() != members.has_value() ||
               (members && !trace::index::same_source(*read_, *members))) {
        mixed_ = true;
    }
}

void ScanMembers::merge(const ScanMembers& other) {
    if (!other.any_) return;
    read(other.read_);
    mixed_ |= other.mixed_;
}

void ScanMembers::expect(const trace::index::SourceStat& members) {
    expected_ = members;
}

dstd::Optional<trace::index::SourceStat> ScanMembers::stat() const {
    if (!any_) return expected_;
    if (mixed_) return dstd::nullopt;
    return read_;
}

dstd::Expected<Rebuild, dstd::Error> rebuild_from(
    dstd::PathView index_path, dstd::StringView logical,
    const trace::index::SourceStat& members,
    trace::index::store::IndexExtension ext, const RecordSchema* schema,
    dstd::FunctionRef<bool()> is_own_schema) {
    auto opened = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    auto snapshot = opened->snapshot();
    if (!snapshot) return dstd::Unexpected<dstd::Error>(snapshot.error());
    if (!snapshot->holds_members(logical, members))
        return Rebuild{dstd::nullopt, false};
    using trace::index::ScanEvidence;
    ScanEvidence evidence = ScanEvidence::Same;
    if (const auto file = snapshot->file(logical); file && schema) {
        const auto asked = trace::index::scan_evidence(*snapshot, *file, ext,
                                                       *schema, is_own_schema);
        if (!asked.has_value())
            return dstd::Unexpected<dstd::Error>(asked.error());
        evidence = *asked;
    }
    if (evidence == ScanEvidence::Refused) return Rebuild{};
    auto build = opened->build(logical, members);
    if (!build) return dstd::Unexpected<dstd::Error>(build.error());
    if (schema) build->refuse_changed(*snapshot);
    if (evidence == ScanEvidence::First)
        trace::index::put_evidence_schema(*build, *schema);
    return Rebuild{std::move(*build)};
}

void observe_catalog_path(trace::index::store::PathStat& stat,
                          std::uint8_t tag) {
    using trace::index::store::LISTED_WHOLE;
    using trace::index::store::PathType;
    const auto type = static_cast<PathType>(tag & (LISTED_WHOLE - 1));
    std::uint8_t seen = tag & LISTED_WHOLE;
    if (type <= PathType::Mixed)
        seen |= static_cast<std::uint8_t>(1U << static_cast<unsigned>(type));
    trace::index::store::merge(stat, {type, seen, type != PathType::NullValue});
}

void add_path_stat(
    dstd::HashMap<dstd::String, trace::index::store::PathStat>& paths,
    dstd::StringView path, const trace::index::store::PathStat& stat) {
    auto [pos, inserted] = paths.try_emplace(dstd::String(path), stat);
    if (inserted) return;
    trace::index::store::merge(pos->second, stat);
}

dstd::Result<void> join_catalog_paths(
    CatalogPaths& paths, const dftracer::utils::dstd::StringIntern& intern,
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file) {
    return trace::index::for_each_catalog_path(
        snapshot, file,
        [&](dstd::StringView path, const trace::index::store::PathStat& old) {
            const auto known = paths.find(intern.find(path));
            if (known == paths.end()) return;
            trace::index::store::merge(known->second, old);
        });
}

void put_catalog_paths(trace::index::FileBuild& build,
                       const CatalogPaths& paths,
                       const dftracer::utils::dstd::StringIntern& intern) {
    for (const auto& [id, stat] : paths)
        trace::index::put_catalog_path(build, intern.resolve(id), stat);
}

coro::CoroTask<dstd::Result<void>> put_catalog_paths(
    trace::index::FileBuild& build, const CatalogPaths& paths,
    const dftracer::utils::dstd::StringIntern& intern,
    trace::index::FileCharge* charge, trace::index::Claim* held) {
    std::uint64_t most =
        common::constants::file_admission::FINAL_WRITE_STEP_BYTES;
    auto next = paths.begin();
    for (std::size_t left = paths.size(); left > 0;) {
        {
            std::size_t count = 0;
            auto measure = [&](std::uint64_t bytes) {
                auto it = next;
                const auto step =
                    trace::index::put_portion(0, left, bytes, [&](std::size_t) {
                        return intern.resolve((it++)->first).size();
                    });
                count = step.end;
                return step.bytes;
            };
            auto room = co_await trace::index::step_room(
                charge, most, measure, "the catalog of a file", held);
            if (!room) co_return room.error();
            left -= count;
            for (; count > 0; --count, ++next)
                trace::index::put_catalog_path(
                    build, intern.resolve(next->first), next->second);
        }
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    co_return dstd::Result<void>{};
}

dstd::Result<void> CatalogFold::step(
    const trace::views::detail::FoldBatch& batch) {
    const dstd::StringView file = batch.unit.file_path.str();
    auto it = files_.find(file);
    if (it == files_.end()) it = files_.try_emplace(dstd::String(file)).first;
    FileState& fs = it->second;
    if (fs.index_path.empty()) fs.index_path = batch.unit.index_path;
    fs.members.read(batch.unit.members);
    for (const auto& e : batch.events) {
        if (e.phase == trace::RecordPhase::Metadata) continue;
        for (const auto& [leaf_id, tag] : e.schema_leaves)
            observe_catalog_path(fs.paths[leaf_id], tag);
    }
    return {};
}

void CatalogFold::expect_file(dstd::StringView file, dstd::PathView index_path,
                              const trace::index::SourceStat& members) {
    auto it = files_.find(file);
    if (it == files_.end()) it = files_.try_emplace(dstd::String(file)).first;
    if (it->second.index_path.empty())
        it->second.index_path = dstd::Path(index_path);
    it->second.members.expect(members);
}

dstd::Optional<trace::index::SourceStat> CatalogFold::members(
    dstd::StringView file) const {
    const auto it = files_.find(file);
    if (it == files_.end()) return dstd::nullopt;
    return it->second.members.stat();
}

void CatalogFold::stop_when(dstd::SharedPtr<dstd::Function<bool()>> stop) {
    stop_ = std::move(stop);
}

void CatalogFold::continue_file(const trace::index::Snapshot* snapshot,
                                const trace::index::FileRef* file) {
    continue_snapshot_ = snapshot;
    continue_file_ = file;
}

bool CatalogFold::read_whole(dstd::StringView file) const {
    const auto it = files_.find(file);
    return it != files_.end() && it->second.whole;
}

dstd::Result<void> CatalogFold::merge(trace::views::detail::Fold& slice) {
    auto& other = static_cast<CatalogFold&>(slice);
    for (auto& [file, ofs] : other.files_) {
        FileState& fs = files_[file];
        if (fs.index_path.empty()) fs.index_path = ofs.index_path;
        fs.members.merge(ofs.members);
        for (const auto& [path, o] : ofs.paths)
            trace::index::store::merge(fs.paths[path], o);
    }
    return {};
}

dstd::HashMap<dstd::String, trace::index::store::PathStat> CatalogFold::paths()
    const {
    dstd::HashMap<dstd::String, trace::index::store::PathStat> out;
    for (const auto& [file, fs] : files_) {
        for (const auto& [id, stat] : fs.paths)
            add_path_stat(out, intern_->resolve(id), stat);
    }
    return out;
}

dstd::HashMap<dstd::String, trace::index::store::PathStat>
CatalogFold::file_paths(dstd::StringView file) const {
    dstd::HashMap<dstd::String, trace::index::store::PathStat> out;
    const auto it = files_.find(file);
    if (it == files_.end()) return out;
    for (const auto& [id, stat] : it->second.paths)
        add_path_stat(out, intern_->resolve(id), stat);
    return out;
}

void CatalogFold::put_file(trace::index::FileBuild& build,
                           const FileState& fs) const {
    put_catalog_paths(build, fs.paths, *intern_);
    build.finish(trace::index::store::IndexExtension::Catalog, params_hash_);
}

bool CatalogFold::writes() const {
    return continue_snapshot_ == nullptr ||
           trace::index::extension_current(
               *continue_snapshot_, *continue_file_,
               trace::index::store::IndexExtension::Catalog);
}

dstd::Result<const CatalogPaths*> CatalogFold::written_paths() {
    if (files_.empty()) return nullptr;
    CatalogPaths& paths = files_.begin()->second.paths;
    if (continue_snapshot_ != nullptr && !joined_) {
        auto joined = join_catalog_paths(paths, *intern_, *continue_snapshot_,
                                         *continue_file_);
        if (!joined) return joined.error();
        joined_ = true;
    }
    return &paths;
}

dstd::Result<void> CatalogFold::write(trace::index::FileBuild& build) {
    using trace::index::store::IndexExtension;
    if (written_) return *written_;
    if (!writes()) {
        // A scan may have written one for the old members since the snapshot.
        build.clear(IndexExtension::Catalog);
        return {};
    }
    const auto paths = written_paths();
    if (!paths) return paths.error();
    if (*paths != nullptr) put_catalog_paths(build, **paths, *intern_);
    // A file with no data record has an empty catalog, current all the same.
    build.finish(IndexExtension::Catalog, params_hash_);
    return {};
}

coro::CoroTask<dstd::Result<void>> CatalogFold::write_on_claim(
    trace::index::Claim& held, trace::index::FileCharge* charge) {
    using trace::index::store::IndexExtension;
    if (!writes()) {
        held.build().clear(IndexExtension::Catalog);
        written_.emplace();
        co_return *written_;
    }
    const auto paths = written_paths();
    if (!paths) co_return *(written_ = paths.error());
    if (*paths != nullptr) {
        auto put = co_await put_catalog_paths(held.build(), **paths, *intern_,
                                              charge, &held);
        if (!put) co_return *(written_ = put);
    }
    held.build().finish(IndexExtension::Catalog, params_hash_);
    written_.emplace();
    co_return *written_;
}

coro::CoroTask<dstd::Result<bool>> CatalogFold::finalize(
    const trace::views::detail::CoverageSet& covered) {
    using trace::index::store::IndexExtension;
    bool wrote = false;
    if (!should_write_) co_return false;
    if (stop_ && *stop_ && (*stop_)()) co_return false;
    dstd::HashMap<dstd::String, trace::index::Snapshot> snapshots;
    for (auto& [file, fs] : files_) {
        const auto members = fs.members.stat();
        fs.whole = members && covered.covers_file(file);
        const auto pending =
            pending_extension(snapshots, fs.whole, file, fs.index_path, true,
                              "catalog", IndexExtension::Catalog);
        if (!pending) continue;
        const dstd::String& logical = *pending;

        auto rebuild =
            rebuild_from(fs.index_path, logical, *members,
                         IndexExtension::Catalog, schema_, is_own_schema_);
        if (rebuild && !rebuild->build) {
            fs.whole = rebuild->holds_members;
            continue;
        }
        dstd::String failure;
        if (rebuild) {
            put_file(*rebuild->build, fs);
            auto committed = co_await rebuild->build->commit();
            if (!committed && trace::index::is_conflict(committed.error()))
                continue;
            if (!committed) failure = dstd::String(committed.error().message());
        } else {
            failure = dstd::String(rebuild.error().message());
        }
        if (!failure.empty()) {
            DFTRACER_UTILS_LOG_WARN("catalog write skipped for {}: {}",
                                    fs.index_path, failure);
            continue;
        }
        wrote = true;
    }
    co_return wrote;
}

}  // namespace dftracer::utils::trace::index::extensions
