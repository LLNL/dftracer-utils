// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_CATALOG_FOLD_H
#define DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_CATALOG_FOLD_H

#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/types.h>
#include <dftracer/utils/trace/views/fold.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::index {
class Claim;
class FileCharge;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::extensions {

/// Folds one occurrence of a path, with the PathType `tag` it held in a
/// record, into the path's catalog entry. The one rule behind every catalog
/// the build and the scans write.
void observe_catalog_path(trace::index::store::PathStat& stat,
                          std::uint8_t tag);

/// Adds `stat` to the entry of `path` in `paths`.
void add_path_stat(
    dstd::HashMap<dstd::String, trace::index::store::PathStat>& paths,
    dstd::StringView path, const trace::index::store::PathStat& stat);

/// The stats of the paths of one file, by the id of the path in its table.
using CatalogPaths =
    dstd::HashMap<std::uint32_t, trace::index::store::PathStat>;

/// Adds what the stored catalog of `file` holds to the entries of `paths` it
/// names too. The build keeps the older copies, so a stored path that `paths`
/// lacks keeps its entry.
dstd::Result<void> join_catalog_paths(
    CatalogPaths& paths, const dftracer::utils::dstd::StringIntern& intern,
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file);

/// Puts the catalog entries of `paths` into `build`. The caller finishes the
/// Catalog extension.
void put_catalog_paths(trace::index::FileBuild& build,
                       const CatalogPaths& paths,
                       const dftracer::utils::dstd::StringIntern& intern);
/// The same in steps of a bounded sum of path bytes. Each opens its room on
/// `charge`, the file's meter or null, and the build `held` claims, if any,
/// stages between them once it is due.
coro::CoroTask<dstd::Result<void>> put_catalog_paths(
    trace::index::FileBuild& build, const CatalogPaths& paths,
    const dftracer::utils::dstd::StringIntern& intern,
    trace::index::FileCharge* charge, trace::index::Claim* held);

/// The members stat of the scan units a fold read for one file, which its
/// data is built from.
class ScanMembers {
   public:
    /// Notes the stat of one unit read; none when the unit does not know it.
    void read(const dstd::Optional<trace::index::SourceStat>& members);
    void merge(const ScanMembers& other);
    /// The stat for a file no unit read.
    void expect(const trace::index::SourceStat& members);
    /// None when the units read do not know the stat or disagree.
    dstd::Optional<trace::index::SourceStat> stat() const;

   private:
    dstd::Optional<trace::index::SourceStat> read_;
    dstd::Optional<trace::index::SourceStat> expected_;
    bool any_ = false;
    bool mixed_ = false;
};

/// What @ref rebuild_from gives. No build when the index holds other members
/// than the scan read, or evidence of another schema.
struct Rebuild {
    dstd::Optional<trace::index::FileBuild> build;
    bool holds_members = true;
};

/// A build of @p logical stamped with @p members, the stat of the members a
/// scan read. A copy that lands for old members anyway is not current: readers
/// compare its stamp with the members. @p ext is what the caller writes, Stats
/// for all evidence. @p schema is the one the scan read the records with. An
/// index with no schema for its evidence takes it when @p is_own_schema, and no
/// evidence otherwise; the file itself still names none. The commit fails with
/// a conflict error when another build changes the evidence or its schema
/// before it. With @p schema null the schema is neither checked nor recorded. A
/// locked or read-only index gives an error, so the caller can skip the write
/// instead of failing the query.
dstd::Expected<Rebuild, dstd::Error> rebuild_from(
    dstd::PathView index_path, dstd::StringView logical,
    const trace::index::SourceStat& members,
    trace::index::store::IndexExtension ext, const RecordSchema* schema,
    dstd::FunctionRef<bool()> is_own_schema);

/// Writes each file's path catalog from the schema leaves of a full scan, so
/// the first query on a trace leaves the catalog a full index build would.
/// Needs no metadata records: they never enter the catalog.
class CatalogFold : public trace::views::detail::UnitlessFold {
   public:
    /// `params_hash` is the CATALOG hash of the config a full build uses.
    /// With `should_write` false, @ref finalize writes nothing and only
    /// @ref paths holds the result, for a scan that does not cover a whole
    /// file.
    CatalogFold(dftracer::utils::dstd::StringIntern& intern,
                std::uint64_t params_hash, bool should_write = true)
        : intern_(&intern),
          params_hash_(params_hash),
          should_write_(should_write) {}

    /// A filtered or windowed scan misses records, so its catalog would
    /// differ from the build's.
    static bool fits(const trace::views::detail::ScanShape& shape) {
        return !shape.filtered && !shape.windowed;
    }
    bool accepts(const trace::views::detail::ScanShape& shape) const override {
        return fits(shape);
    }
    bool wants_schema() const override { return true; }
    bool reads_never_indexed() const override { return false; }
    bool wants_metadata() const override { return false; }

    /// The schema the scan reads the records with, which @ref finalize checks
    /// against the index. @p is_own says whether it is the schema of the
    /// files themselves, so an index with no evidence yet may take it; asked by
    /// @ref finalize, only for such an index. Borrows @p schema.
    void read_with(const RecordSchema& schema, dstd::Function<bool()> is_own) {
        schema_ = &schema;
        is_own_schema_ = std::move(is_own);
    }

    dstd::UniquePtr<trace::views::detail::Fold> slice() const override {
        return dstd::make_unique<CatalogFold>(*intern_, params_hash_,
                                              should_write_);
    }

    dstd::Result<void> step(
        const trace::views::detail::FoldBatch& batch) override;
    dstd::Result<void> merge(trace::views::detail::Fold& slice) override;
    /// Writes the catalog of each covered file whose index has none current,
    /// built from the members the scan read: a file whose index now holds
    /// other members, or whose members the scan does not know, gets none, as
    /// does every file once the stop predicate said so. A locked index logs a
    /// warning and writes nothing.
    coro::CoroTask<dstd::Result<bool>> finalize(
        const trace::views::detail::CoverageSet& covered) override;

    /// The stats of every path the scan saw, summed over its files.
    dstd::HashMap<dstd::String, trace::index::store::PathStat> paths() const;
    /// The stats of the paths the scan saw in `file`; empty if it saw none.
    dstd::HashMap<dstd::String, trace::index::store::PathStat> file_paths(
        dstd::StringView file) const;

    /// Expects a whole scan of `file`, whose index at `index_path` holds the
    /// members of stat `members`: a file with no data record then gets an
    /// empty catalog, not none. The stat the scan units carry wins over it.
    void expect_file(dstd::StringView file, dstd::PathView index_path,
                     const trace::index::SourceStat& members);

    /// After @ref finalize: the scan read every unit of `file`, of members it
    /// knows, and its index held them when the fold went to write.
    bool read_whole(dstd::StringView file) const;

    /// The stat of the members of `file` the scan read; none when the scan
    /// units do not know it or disagree.
    dstd::Optional<trace::index::SourceStat> members(
        dstd::StringView file) const;

    /// @ref finalize publishes nothing once `stop` returned true, as the scan
    /// stops reading then.
    void stop_when(dstd::SharedPtr<dstd::Function<bool()>> stop);

    /// The fold steps only the members appended to `file`, which `snapshot`
    /// holds: @ref write adds the stored catalog to the new paths.
    void continue_file(const trace::index::Snapshot* snapshot,
                       const trace::index::FileRef* file);

    /// Writes the catalog into `build`, the build of the one file the fold
    /// stepped, and marks it current: an index build with no bloom tier
    /// lists the file's paths as the bloom tier does. An appended file whose
    /// stored catalog is not current gets none, and loses one a scan wrote
    /// for the old members meanwhile: the new members alone would miss the
    /// old ones, so the first schema call scans the whole file.
    dstd::Result<void> write(trace::index::FileBuild& build);
    /// write() into the build `held` claims, as the stepped put_catalog_paths()
    /// puts the paths. A later write() writes nothing and returns this result.
    coro::CoroTask<dstd::Result<void>> write_on_claim(
        trace::index::Claim& held, trace::index::FileCharge* charge);

   private:
    struct FileState {
        dstd::Path index_path;
        CatalogPaths paths;
        ScanMembers members;
        bool whole = false;
    };

    /// Puts the paths of `fs` into `build` and marks its catalog current.
    void put_file(trace::index::FileBuild& build, const FileState& fs) const;
    /// Whether write() writes a catalog: an appended file needs a current one
    /// to add to.
    bool writes() const;
    /// The paths of the file write() puts, null when it stepped none. The
    /// first call adds the stored catalog of an appended file to them.
    dstd::Result<const CatalogPaths*> written_paths();

    dftracer::utils::dstd::StringIntern* intern_;
    std::uint64_t params_hash_;
    bool should_write_;
    const RecordSchema* schema_ = nullptr;
    dstd::Function<bool()> is_own_schema_;
    const trace::index::Snapshot* continue_snapshot_ = nullptr;
    const trace::index::FileRef* continue_file_ = nullptr;
    dstd::SharedPtr<dstd::Function<bool()>> stop_;
    /// The paths hold what the stored catalog adds to them.
    bool joined_ = false;
    /// Set once write_on_claim() ran.
    dstd::Optional<dstd::Result<void>> written_;
    dstd::Map<dstd::String, FileState> files_;
};

}  // namespace dftracer::utils::trace::index::extensions

#endif
