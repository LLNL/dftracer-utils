// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/fold_finalize.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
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

dstd::Expected<dstd::Optional<trace::index::FileBuild>, dstd::Error>
rebuild_from(dstd::PathView index_path, dstd::StringView logical,
             const trace::index::SourceStat& members) {
    auto opened = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    auto snapshot = opened->snapshot();
    if (!snapshot) return dstd::Unexpected<dstd::Error>(snapshot.error());
    if (!snapshot->holds_members(logical, members))
        return dstd::Optional<trace::index::FileBuild>();
    auto build = opened->build(logical, members);
    if (!build) return dstd::Unexpected<dstd::Error>(build.error());
    return dstd::Optional<trace::index::FileBuild>(std::move(*build));
}

void observe_catalog_path(trace::index::store::PathStat& stat,
                          std::uint8_t tag) {
    const auto t = static_cast<trace::index::store::PathType>(tag);
    stat.type = trace::index::store::join(stat.type, t);
    if (t <= trace::index::store::PathType::Mixed)
        stat.seen |= static_cast<std::uint8_t>(1U << tag);
    if (t != trace::index::store::PathType::NullValue) ++stat.count;
}

void add_path_stat(
    dstd::HashMap<dstd::String, trace::index::store::PathStat>& paths,
    dstd::StringView path, const trace::index::store::PathStat& stat) {
    auto [pos, inserted] = paths.try_emplace(dstd::String(path), stat);
    if (inserted) return;
    pos->second.type = trace::index::store::join(pos->second.type, stat.type);
    pos->second.seen |= stat.seen;
    pos->second.count += stat.count;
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
        for (const auto& [path, o] : ofs.paths) {
            auto& st = fs.paths[path];
            st.type = trace::index::store::join(st.type, o.type);
            st.seen |= o.seen;
            st.count += o.count;
        }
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
    for (const auto& [id, stat] : fs.paths)
        trace::index::put_catalog_path(build, intern_->resolve(id), stat);
    build.finish(trace::index::store::IndexExtension::Catalog, params_hash_);
}

dstd::Result<void> CatalogFold::write(trace::index::FileBuild& build) const {
    using trace::index::store::IndexExtension;
    if (continue_snapshot_ == nullptr) {
        // A file with no data record has an empty catalog, current all the
        // same.
        if (files_.empty()) build.finish(IndexExtension::Catalog, params_hash_);
        for (const auto& [file, fs] : files_) put_file(build, fs);
        return {};
    }
    if (!trace::index::extension_current(*continue_snapshot_, *continue_file_,
                                         IndexExtension::Catalog)) {
        // A scan may have written one for the old members since the snapshot.
        build.clear(IndexExtension::Catalog);
        return {};
    }
    const auto stored =
        trace::index::catalog(*continue_snapshot_, *continue_file_);
    if (!stored) return stored.error();
    // The build keeps the older copies, so a stored path the new members
    // lack keeps its entry; a path they hold gets the sum of both.
    for (const auto& [file, fs] : files_) {
        for (const auto& [id, stat] : fs.paths) {
            const dstd::StringView path = intern_->resolve(id);
            trace::index::store::PathStat sum = stat;
            const auto known = std::lower_bound(
                stored->begin(), stored->end(), path,
                [](const auto& entry, dstd::StringView wanted) {
                    return dstd::StringView(entry.first) < wanted;
                });
            if (known != stored->end() &&
                dstd::StringView(known->first) == path) {
                sum.type =
                    trace::index::store::join(sum.type, known->second.type);
                sum.seen |= known->second.seen;
                sum.count += known->second.count;
            }
            trace::index::put_catalog_path(build, path, sum);
        }
    }
    build.finish(IndexExtension::Catalog, params_hash_);
    return {};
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

        auto build = rebuild_from(fs.index_path, logical, *members);
        if (build && !*build) {
            // The index holds other members than the scan read.
            fs.whole = false;
            continue;
        }
        dstd::String failure;
        if (build) {
            put_file(**build, fs);
            auto committed = co_await (*build)->commit();
            if (!committed) failure = dstd::String(committed.error().message());
        } else {
            failure = dstd::String(build.error().message());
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
