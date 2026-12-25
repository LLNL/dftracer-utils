// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_TABLES_H
#define DFTRACER_UTILS_TRACE_INDEX_TABLES_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_record.h>
#include <dftracer/utils/trace/index/gzip/member.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/chunk_columns.h>
#include <dftracer/utils/trace/index/schemas/dft/chunk_statistics.h>
#include <dftracer/utils/trace/index/schemas/dft/statistics.h>
#include <dftracer/utils/trace/index/store/file.h>
#include <dftracer/utils/trace/index/store/types.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

// The typed tables of the index: one reader per record kind on a Snapshot and
// a FileRef, and one writer per record kind on a FileBuild. A reader returns
// owned values. A later step can return views into the snapshot for the hot
// readers. Only index/ uses this header.
namespace dftracer::utils::trace::index {

struct RecordSchema;

namespace store {

/// The type a column reports in a schema, derived from the path catalog.
enum class ColumnType : std::uint8_t {
    Unknown = 0,
    Int64 = 1,
    Float64 = 2,
    String = 3,
    /// Text in some records and numbers or bools in others.
    Json = 4,
};

/// Folds two observations of one column's type. Unknown yields to the other,
/// Int64 and Float64 widen to Float64 and any other mix is Json. Commutative
/// and associative, so it merges across files.
ColumnType merge_column_type(ColumnType a, ColumnType b);

/// The type of a catalog path from the bitmask of PathType values seen for
/// it. Unknown when only nulls, objects or arrays were seen.
ColumnType seen_column_type(std::uint8_t seen);

/// The lowercase name of a ColumnType, such as "int64". Empty for Unknown.
const char* column_type_name(ColumnType t);

}  // namespace store

/// (granule, payload) in granule order.
using GranuleList = dstd::Vector<dstd::Pair<std::uint64_t, dstd::String>>;

/// The data of a plugin extension of one file.
struct PluginData {
    GranuleList granules;
    dstd::Optional<dstd::String> file;
};

/// One plugin extension built for a file.
struct PluginCopy {
    dstd::String name;
    std::uint32_t version = 0;
    std::uint64_t params_hash = 0;
    /// Ready and current for the file's members, as extension_current.
    bool ready = false;
};

/// The store namespace of a built-in extension.
dftracer::utils::store::NamespaceSpec ext_spec(store::IndexExtension ext);
/// The store namespace of plugin extension `name` at `version`.
dftracer::utils::store::NamespaceSpec plugin_spec(dstd::StringView name,
                                                  std::uint32_t version);

// Readers. An absent record is an empty result or nullopt, never an error.

dstd::Result<dstd::Vector<gzip::GzipMemberRecord>> members(
    const Snapshot& snapshot, const FileRef& file);
/// `[i]` describes pruner chunk `i`. Empty when the file has no ready members.
dstd::Result<dstd::Vector<gzip::ChunkSpan>> spans(const Snapshot& snapshot,
                                                  const FileRef& file);
dstd::Result<dstd::Optional<dstd::String>> restart_window(
    const Snapshot& snapshot, const FileRef& file, std::uint64_t member_idx);
dstd::Result<dstd::Optional<store::FileMetadataResult>> file_metadata(
    const Snapshot& snapshot, const FileRef& file);

// The readers of scan-built data below give empty or nullopt when the copy
// is not current for the file, as @ref extension_current, so a caller scans.

dstd::Result<dstd::Vector<schemas::dft::ChunkStatisticsResult>> chunk_stats(
    const Snapshot& snapshot, const FileRef& file);
dstd::Result<dstd::Optional<schemas::dft::MergedStatisticsResult>> scalar_stats(
    const Snapshot& snapshot, const FileRef& file);
dstd::Result<dstd::Optional<dstd::StringViewMap<std::uint64_t>>> pid_tid_counts(
    const Snapshot& snapshot, const FileRef& file);
dstd::Result<dstd::Optional<dstd::HashMap<std::uint64_t, store::ChunkMetadata>>>
chunk_meta(const Snapshot& snapshot, const FileRef& file);

/// The file's path catalog, sorted by path; empty when it is not current, as
/// @ref extension_current.
dstd::Result<dstd::Vector<dstd::Pair<dstd::String, store::PathStat>>> catalog(
    const Snapshot& snapshot, const FileRef& file);
/// The entry of @p path in the file's catalog.
dstd::Result<dstd::Optional<store::PathStat>> catalog_path(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView path);
/// Calls @p fn for each catalog path below @p base, or for each one when it is
/// empty, in path order, until it returns false.
dstd::Result<void> for_each_catalog_path_below(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView base,
    dstd::FunctionRef<bool(dstd::StringView path, const store::PathStat& stat)>
        fn);
/// Calls @p fn for each path of the file's catalog, in path order, holding one
/// at a time.
dstd::Result<void> for_each_catalog_path(
    const Snapshot& snapshot, const FileRef& file,
    dstd::FunctionRef<void(dstd::StringView path, const store::PathStat& stat)>
        fn);
/// The id of the schema the file was indexed with.
dstd::Result<dstd::Optional<dstd::String>> schema(const Snapshot& snapshot,
                                                  const FileRef& file);
/// Records @p schema as the one the evidence in @p build is made with. The file
/// keeps no id, so the next build detects its schema.
void put_evidence_schema(FileBuild& build, const RecordSchema& schema);
/// Whether the evidence of the file was made with @p schema, in the form it has
/// now. False when the index does not say.
dstd::Result<bool> made_with(const Snapshot& snapshot, const FileRef& file,
                             const RecordSchema& schema);
/// The registered schema that made the evidence of the file, or null when the
/// index does not say or this process does not know it.
dstd::Result<const RecordSchema*> made_schema(const Snapshot& snapshot,
                                              const FileRef& file);
/// Whether the evidence of the metadata records of the file is that of
/// @p schema too. The dftracer decoder makes it from the records as written, so
/// the fields of a schema do not matter. False without a made_schema().
dstd::Result<bool> shares_metadata(const Snapshot& snapshot,
                                   const FileRef& file,
                                   const RecordSchema& schema);
/// Whether the time bounds of the chunks are those of @p schema too: both
/// schemas read the same records and the same times. False without a
/// made_schema().
dstd::Result<bool> shares_times(const Snapshot& snapshot, const FileRef& file,
                                const RecordSchema& schema);
/// Whether the evidence of @p fields is that of @p schema too: both schemas
/// read the same records and times and declare these fields alike. False
/// without a made_schema().
dstd::Result<bool> shares_fields(const Snapshot& snapshot, const FileRef& file,
                                 const RecordSchema& schema,
                                 const dstd::StringViewSet& fields);
dstd::Result<dstd::Optional<dstd::String>> rowset(const Snapshot& snapshot,
                                                  const FileRef& file,
                                                  dstd::StringView name);
/// The record of the plugin file format that read the file; nullopt when the
/// file was not read by one.
dstd::Result<dstd::Optional<store::FormatRecord>> format_record(
    const Snapshot& snapshot, const FileRef& file);

/// The paths a path-keyed extension indexed for the file.
dstd::Result<dstd::Vector<dstd::String>> paths(const Snapshot& snapshot,
                                               const FileRef& file,
                                               store::IndexExtension ext);
dstd::Result<GranuleList> granules(const Snapshot& snapshot,
                                   const FileRef& file,
                                   store::IndexExtension ext,
                                   dstd::StringView path);
/// The file-level payload of `path`.
dstd::Result<dstd::Optional<dstd::String>> path_file(const Snapshot& snapshot,
                                                     const FileRef& file,
                                                     store::IndexExtension ext,
                                                     dstd::StringView path);

/// One stored summary of one chunk of a file.
struct SummaryRow {
    dstd::String path;
    std::uint64_t chunk = 0;
    /// "zonemap", "bloom", "counts" or "postings".
    dstd::String summary;
    /// The payload bytes; for postings, the hashes of the chunk at 8 bytes
    /// each.
    std::uint64_t bytes = 0;
    /// The value hash version of a bloom filter or a posting list; nullopt for
    /// a summary that holds no hash.
    dstd::Optional<std::uint32_t> hash_version;
};

/// Every stored summary of every chunk of the file: zonemap, bloom, counts and
/// postings, ordered by summary in that order, then by path, then by chunk.
dstd::Result<dstd::Vector<SummaryRow>> summary_rows(const Snapshot& snapshot,
                                                    const FileRef& file);

/// The rows as a frame of columns `path`, `chunk`, `summary`, `bytes` and
/// `hash_version`, in the order of @ref summary_rows; a null `hash_version` is
/// a summary that holds no hash.
dataframe::DataFrame summary_frame(dstd::Span<const SummaryRow> rows);

/// Whether the file holds postings of `path` keyed by the current value hash
/// version. Postings of another version answer false, so no query prunes by
/// them. @ref put_path stores the version in the marker of a postings path.
dstd::Result<bool> has_postings(const Snapshot& snapshot, const FileRef& file,
                                dstd::StringView path);
dstd::Result<bool> has_posting(const Snapshot& snapshot, const FileRef& file,
                               dstd::StringView path, std::uint64_t value_hash);
dstd::Result<dstd::Vector<std::uint64_t>> posting_granules(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView path,
    std::uint64_t value_hash);

/// Every plugin extension built for the file, by name.
dstd::Result<dstd::Vector<PluginCopy>> plugins(const Snapshot& snapshot,
                                               const FileRef& file);
/// Nullopt when no copy of plugin `name` exists for the file.
dstd::Result<dstd::Optional<PluginData>> plugin(const Snapshot& snapshot,
                                                const FileRef& file,
                                                dstd::StringView name);
/// The granules alone, in granule order. Nullopt when no copy of plugin `name`
/// exists for the file.
dstd::Result<dstd::Optional<GranuleList>> plugin_granules(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView name);
/// The file payload alone. Nullopt when the file has none, or holds no copy of
/// plugin `name`.
dstd::Result<dstd::Optional<dstd::String>> plugin_file(const Snapshot& snapshot,
                                                       const FileRef& file,
                                                       dstd::StringView name);

/// The aggregation tier of one file. `bytes` is the serialized AggPartial and
/// stays valid during the call.
using AggPartialFn = dstd::Function<bool(
    std::uint64_t chunk, std::uint32_t cat_id, std::uint32_t name_id,
    std::uint32_t host_id, std::uint32_t extra_id,
    schemas::dft::agg::PartialKind kind, dstd::Span<const std::uint8_t> bytes)>;
/// `file_id` is a dictionary id, or store::layout::agg_kind::NO_FILE for the
/// events with no file hash.
using AggFilePartialFn = dstd::Function<bool(
    std::uint64_t chunk, std::uint32_t file_id,
    schemas::dft::agg::PartialKind kind, dstd::Span<const std::uint8_t> bytes)>;
using AggChunkColumnsFn = dstd::Function<bool(
    std::uint64_t chunk, const schemas::dft::agg::ChunkColumns& block)>;

/// Calls fn for each partial of the file until fn returns false. A malformed
/// record is an error.
dstd::Result<void> for_each_agg_partial(const Snapshot& snapshot,
                                        const FileRef& file,
                                        const AggPartialFn& fn);
/// Calls fn for each per-file partial of the file until fn returns false. A
/// malformed record is an error.
dstd::Result<void> for_each_agg_file_partial(const Snapshot& snapshot,
                                             const FileRef& file,
                                             const AggFilePartialFn& fn);
/// `block.texts` holds the text of each id of `block.ids`, empty where the file
/// holds none.
dstd::Result<void> for_each_agg_chunk_columns(const Snapshot& snapshot,
                                              const FileRef& file,
                                              const AggChunkColumnsFn& fn);
dstd::Result<dstd::Optional<schemas::dft::agg::ChunkColumns>> agg_chunk_columns(
    const Snapshot& snapshot, const FileRef& file, std::uint64_t chunk);
/// Adds the text of each dictionary id of the file to `texts`. The ids of the
/// file's rows mean nothing in another file.
dstd::Result<void> agg_file_texts(
    const Snapshot& snapshot, const FileRef& file,
    dstd::HashMap<std::uint32_t, dstd::String>& texts);
/// The namespace of the index-wide aggregation record `name`, whose one row at
/// the root scope has the key agg_meta_key().
dftracer::utils::store::NamespaceSpec agg_meta_spec(dstd::StringView name);
dstd::String agg_meta_key(dstd::StringView name);
/// The index-wide aggregation record `name`.
dstd::Result<dstd::Optional<dstd::String>> agg_meta(const Snapshot& snapshot,
                                                    dstd::StringView name);

/// The hash the file was indexed with.
dstd::Optional<std::uint64_t> file_hash(const Snapshot& snapshot,
                                        const FileRef& file);
/// The file's copy of built-in extension `ext`: the version its build recorded,
/// its params hash and whether it finished. Nullopt when the file holds no
/// copy, and for a plugin extension.
dstd::Optional<store::ExtensionState> extension_state(
    const Snapshot& snapshot, const FileRef& file, store::IndexExtension ext);
/// The copy is ready and was built from the members @p snapshot holds for the
/// file, by the source it recorded (mtime, size and hash). A copy that
/// recorded none is current by the older rule, except a catalog, which is
/// not. Every reader that trusts a copy of the file's data decides by this, so
/// a copy of older members never prunes or describes the file. False for a
/// plugin extension, which is current only for its params hash.
bool extension_current(const Snapshot& snapshot, const FileRef& file,
                       store::IndexExtension ext);
/// Whether a scan is to write @p ext of the file: it is not current, or it is
/// the statistics of evidence that names no schema, which prunes nothing. False
/// when the schema of the evidence cannot be read.
bool lacks_scan_copy(const Snapshot& snapshot, const FileRef& file,
                     store::IndexExtension ext);
/// How a scan may write evidence of the file.
enum class ScanEvidence : std::uint8_t {
    Refused,  ///< The index has evidence of another schema.
    First,    ///< No evidence names a schema, so the scan records its own.
    Same      ///< The evidence is of the schema of the scan.
};
/// How a scan that read the file with @p schema may write @p ext, where Stats
/// stands for all evidence. @p is_own_schema gives false for a schema that the
/// caller of the scan named and the file does not have; it is asked only when
/// the index names no schema.
dstd::Result<ScanEvidence> scan_evidence(
    const Snapshot& snapshot, const FileRef& file, store::IndexExtension ext,
    const RecordSchema& schema, dstd::FunctionRef<bool()> is_own_schema);
/// The type of each catalog path, in path order, without the paths whose
/// observed values have none; empty when the catalog is not current.
dstd::Result<dstd::Vector<dstd::Pair<dstd::String, store::ColumnType>>>
file_column_types(const Snapshot& snapshot, const FileRef& file);

// Writers. Each writes the keys and values of the current format into the
// building copy of the extension. A failed put is reported by commit().

void put_file_metadata(FileBuild& build, std::uint64_t checkpoint_size,
                       std::uint64_t total_lines, std::uint64_t total_uc_size,
                       bool truncated, bool has_open_line = false,
                       std::uint64_t next_member_idx = 0,
                       bool has_mid_line_chunk = false,
                       bool table_rows_complete = false);
void put_gzip_member(FileBuild& build, const gzip::GzipMemberRecord& member);
void put_restart_window(FileBuild& build, std::uint64_t member_idx,
                        dstd::StringView window);

void put_chunk_statistics(FileBuild& build, std::uint64_t checkpoint_idx,
                          const schemas::dft::ChunkStatistics& stats);
void put_chunk_metadata(FileBuild& build, std::uint64_t checkpoint_idx,
                        const store::ChunkMetadata& metadata);
void put_file_scalar_stats(FileBuild& build,
                           const schemas::dft::ChunkStatistics& stats,
                           std::uint64_t chunk_count);
void put_file_pid_tid_counts(FileBuild& build,
                             const dstd::StringViewMap<std::uint64_t>& counts);

void put_profile(FileBuild& build, dstd::StringView profile_id);
void put_catalog_path(FileBuild& build, dstd::StringView path,
                      const store::PathStat& stat);
void put_rowset(FileBuild& build, dstd::StringView name,
                dstd::StringView frame);
void put_format_record(FileBuild& build, const store::FormatRecord& record);

/// Path-keyed data of the pruning extensions, not of a plugin.
void put_path(FileBuild& build, store::IndexExtension ext,
              dstd::StringView path);
void put_path_granule(FileBuild& build, store::IndexExtension ext,
                      dstd::StringView path, std::uint64_t granule,
                      dstd::StringView payload);

/// Erases every record of one path of `ext`, so a run that wrote a path the
/// file's selection did not keep leaves nothing of it.
void erase_path(FileBuild& build, store::IndexExtension ext,
                dstd::StringView path);
void put_path_file(FileBuild& build, store::IndexExtension ext,
                   dstd::StringView path, dstd::StringView payload);
void put_posting(FileBuild& build, dstd::StringView path,
                 std::uint64_t value_hash);
void put_posting_granule(FileBuild& build, dstd::StringView path,
                         std::uint64_t value_hash, std::uint64_t granule);

/// Puts of built-in extensions kept in call order off any build, so a worker
/// can encode a chunk's records while the task that owns the build puts them.
class PutLog {
   public:
    void put(store::IndexExtension ext, dstd::StringView key,
             dstd::StringView value);
    /// Puts every record into `build` in the order it was logged and frees
    /// each block once its last record is put, so the puts take the room the
    /// log gives back.
    void replay(FileBuild& build);
    /// Bytes the log holds: its blocks and its entries.
    std::uint64_t held() const { return held_; }

   private:
    struct Entry {
        store::IndexExtension ext;
        std::uint32_t key_size = 0;
        std::uint32_t value_size = 0;
        std::uint32_t block = 0;
        std::size_t at = 0;
    };
    dstd::Vector<Entry> entries_;
    // Fixed blocks, not one doubling buffer, so the log holds its records and
    // at most one block more, and a grow copies nothing.
    dstd::Vector<dstd::String> blocks_;
    // The block that takes records smaller than a block; a larger record has
    // a block of its own.
    std::size_t open_ = std::numeric_limits<std::size_t>::max();
    std::uint64_t held_ = 0;
};

/// The puts above of one chunk's tier records, into a log.
void put_chunk_statistics(PutLog& log, std::uint64_t checkpoint_idx,
                          const schemas::dft::ChunkStatistics& stats);
void put_chunk_metadata(PutLog& log, std::uint64_t checkpoint_idx,
                        const store::ChunkMetadata& metadata);
void put_path_granule(PutLog& log, store::IndexExtension ext,
                      dstd::StringView path, std::uint64_t granule,
                      dstd::StringView payload);
void put_posting_granule(PutLog& log, dstd::StringView path,
                         std::uint64_t value_hash, std::uint64_t granule);

/// `payload` is the serialized AggPartial. The ids are dictionary ids.
void put_agg_partial(FileBuild& build, std::uint64_t chunk,
                     std::uint32_t cat_id, std::uint32_t name_id,
                     std::uint32_t host_id, std::uint32_t extra_id,
                     std::uint8_t kind, dstd::StringView payload);
void put_agg_chunk_columns(FileBuild& build, std::uint64_t chunk,
                           dstd::StringView payload);
void put_agg_dictionary_entry(FileBuild& build, std::uint32_t id,
                              dstd::StringView text);

/// As put_agg_partial, with `value` the stored value, so it is stored without a
/// copy.
void put_agg_partial_value(FileBuild& build, std::uint64_t chunk,
                           std::uint32_t cat_id, std::uint32_t name_id,
                           std::uint32_t host_id, std::uint32_t extra_id,
                           std::uint8_t kind, dstd::StringView value);
/// As put_agg_partial for the per-file partial of (`chunk`, `file_id`,
/// `kind`).
void put_agg_file_partial(FileBuild& build, std::uint64_t chunk,
                          std::uint32_t file_id, std::uint8_t kind,
                          dstd::StringView payload);
/// As put_agg_file_partial, with `value` the stored value.
void put_agg_file_partial_value(FileBuild& build, std::uint64_t chunk,
                                std::uint32_t file_id, std::uint8_t kind,
                                dstd::StringView value);
/// As put_agg_chunk_columns, with `value` the stored value.
void put_agg_chunk_columns_value(FileBuild& build, std::uint64_t chunk,
                                 dstd::StringView value);

/// Writes and finishes plugin extension `name` in one call.
void put_plugin(FileBuild& build, dstd::StringView name, std::uint32_t version,
                std::uint64_t params_hash, const GranuleList& granules,
                const dstd::Optional<dstd::String>& file);

/// As above, with views, which are stored as they are, without a copy.
using GranuleViews = dstd::Vector<dstd::Pair<std::uint64_t, dstd::StringView>>;
void put_plugin_views(FileBuild& build, dstd::StringView name,
                      std::uint32_t version, std::uint64_t params_hash,
                      const GranuleViews& granules,
                      const dstd::Optional<dstd::StringView>& file);

/// Marks plugin extension `name` failed for `params_hash`.
void fail_plugin(FileBuild& build, dstd::StringView name, std::uint32_t version,
                 std::uint64_t params_hash);

/// Makes the commit drop every copy of the file the build does not write,
/// plugin copies included, except the built-in extensions in `keep`. For a
/// full rebuild, whose new members renumber the chunks the old copies describe.
void clear_unwritten(FileBuild& build,
                     dstd::Span<const store::IndexExtension> keep = {});

/// @ref clear_unwritten that keeps the per-file copies (catalog, profile, row
/// sets), for a build that writes new members and not every chunk extension.
void clear_chunk_copies(FileBuild& build);

/// Starts a build of a file the index holds, with the stat it was indexed
/// with, to add or replace extensions at query time.
dstd::Result<FileBuild> rebuild(const Index& index, dstd::StringView path);

/// Marks the extension failed for `params_hash`. The failure lands after the
/// publish of the finished extensions, not in the same record.
void fail_extension(FileBuild& build, store::IndexExtension ext,
                    std::uint64_t params_hash);

#if DFTRACER_UTILS_TEST_PROBES
/// Fails every stage of a build, as a failed store commit does. For tests.
inline std::atomic<bool> g_fail_stage{false};
/// When not 0, a build past its mark stages at each put once this many bytes
/// wait, in place of MIN_SPILL_RUN_BYTES at each few puts. For tests.
inline std::atomic<std::uint64_t> g_stage_line_bytes{0};
#endif

/// One task writes a spilled run into a build at a time: it holds the claim
/// while it puts the run and stages it. The build must stay alive until the
/// task ends.
class Claim {
   public:
    Claim(FileBuild& build, coro::AsyncMutexGuard held)
        : build_(&build), held_(std::move(held)) {}

    FileBuild& build() const { return *build_; }

    /// Commits the building batches the claim's task put so far, so their
    /// memory is released, and publishes nothing. Later puts join the same
    /// building copies, and commit() publishes all of them. The build keeps
    /// the error of a failed stage, so its commit fails.
    coro::CoroTask<dstd::Result<void>> stage();

   private:
    FileBuild* build_;
    coro::AsyncMutexGuard held_;
};

/// Publishes the builds in one record. The result has one slot per build: its
/// error or empty. A build that failed a put or is unfinished is skipped, and
/// a failed publish errors every published build. The builds must come from
/// one Index and stay alive until the task ends.
coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>> commit_group(
    dstd::Span<FileBuild* const> builds);

/// True for the error of a commit that another build of the file came before,
/// as FileBuild::keep_older_copies(base) says.
bool is_conflict(const dstd::Error& error);

/// Waits for the build's current writer, if any, to give it up. A build whose
/// puts went past their file's charge is staged before the claim is given.
coro::CoroTask<dstd::UniquePtr<Claim>> claim(FileBuild& build);

/// Gives the build its file's meter. Past the mark the next claim stages the
/// batches the puts made.
void charge_to(FileBuild& build, dstd::SharedPtr<FileCharge> charge);
/// Puts and stages the build's batches in @p pool, which outlives the build.
void stage_in(FileBuild& build, memory::Pool* pool);
/// Whether the puts found the file past its mark, so the task that claims the
/// build stages it before it puts more.
bool stage_due(const FileBuild& build);
/// @p held when its build must stage now, else null. A long stream of puts
/// asks after each put, so it holds a bounded batch.
Claim* due_claim(Claim* held);

/// The puts of one step of a last write: up to item `end`, whose copies take
/// `bytes`.
struct PutPortion {
    std::size_t end = 0;
    std::uint64_t bytes = 0;
};
/// The items from @p at on whose keys take at most @p most bytes in all, and
/// at least one. @p key_bytes gives the length of the key of an item.
template <class KeyBytes>
PutPortion put_portion(std::size_t at, std::size_t count, std::uint64_t most,
                       KeyBytes&& key_bytes) {
    // A record's key and value past its text.
    constexpr std::uint64_t RECORD_BYTES = 64;
    std::uint64_t sum = 0;
    std::uint64_t longest = 0;
    std::size_t end = at;
    for (; end < count; ++end) {
        const std::uint64_t bytes = RECORD_BYTES + key_bytes(end);
        if (end != at && sum + bytes > most) break;
        sum += bytes;
        longest = std::max(longest, bytes);
    }
    // Each key is copied into the batch, one at a time through a key buffer.
    return {end, sum + longest};
}

/// Opens the room of a unit of @p bytes on @p charge when it fits now, or once
/// the build's idle bytes go and the build @p held claims is staged. Empty when
/// it does not. With no charge the room is empty and open.
coro::CoroTask<dstd::Result<dstd::Optional<FileCharge::Allowance>>> spare_room(
    FileCharge* charge, std::uint64_t bytes, Claim* held);
/// The one way a unit that may wait gets its room: spare_room(), else once the
/// charge's relief released what the file can give, else alone past the file's
/// cap with the build's token. An error names @p unit when not even the build
/// has room then, or is the one a release met.
coro::CoroTask<dstd::Result<FileCharge::Allowance>> unit_room(
    FileCharge* charge, std::uint64_t bytes, dstd::StringView unit,
    Claim* held);

/// unit_room() for a step whose size @p measure gives for the most bytes it may
/// take. A refused step asks again for a smaller one, down to one item, so only
/// that can fail for its size. Any other error ends the step. @p most is what
/// the step that got its room was measured with.
template <class Measure>
coro::CoroTask<dstd::Result<FileCharge::Allowance>> step_room(
    FileCharge* charge, std::uint64_t& most, Measure measure,
    dstd::StringView unit, Claim* held) {
    constexpr std::uint64_t SHRINK = 8;
    std::uint64_t bytes = measure(most);
    for (;;) {
        auto room = co_await unit_room(charge, bytes, unit, held);
        if (room ||
            !room.error().is_code(common::ErrorCode::MemoryBudgetExceeded))
            co_return room;
        std::uint64_t less = bytes;
        std::uint64_t fewer = most;
        while (less >= bytes && fewer > 1) {
            fewer /= SHRINK;
            less = measure(fewer);
        }
        if (less >= bytes) co_return room;
        most = fewer;
        bytes = less;
    }
}

// Writes that are not about one file. Each commits in one record, and its
// arguments must stay alive until the task ends.

/// Replaces the index-wide aggregation record `name` with `payload`.
coro::CoroTask<dstd::Result<void>> put_agg_meta(const Index& index,
                                                dstd::StringView name,
                                                dstd::StringView payload);
/// Deletes the index-wide aggregation record `name`. A missing record is not an
/// error.
coro::CoroTask<dstd::Result<void>> delete_agg_meta(const Index& index,
                                                   dstd::StringView name);
/// Drops the copy of one built-in extension of every file in `paths`. A file
/// without a copy is skipped.
coro::CoroTask<dstd::Result<void>> remove_extension(
    const Index& index, store::IndexExtension ext,
    dstd::Span<const dstd::StringView> paths);

/// Drops the copy of plugin extension `name` of every file in `paths`. A file
/// without a copy, and a name the index holds no copy of, are skipped.
coro::CoroTask<dstd::Result<void>> remove_plugin(
    const Index& index, dstd::StringView name,
    dstd::Span<const dstd::StringView> paths);

}  // namespace dftracer::utils::trace::index

#endif  // DFTRACER_UTILS_TRACE_INDEX_TABLES_H
