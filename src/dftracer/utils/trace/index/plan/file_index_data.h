// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H
#define DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/file.h>
#include <dftracer/utils/trace/index/tables.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::index::plan {

using trace::index::store::IndexExtension;

/// One granule's value counts; the map is decompressed on first use.
struct GranuleCounts {
    std::uint64_t observed = 0;
    dstd::Vector<std::uint8_t> compressed;
    mutable dstd::Optional<dstd::StringViewMap<std::uint64_t>> values;

    const dstd::StringViewMap<std::uint64_t>* get() const;
};

/// Whether a dftracer path is a field every record carries at its top level
/// (pid, tid, ts, dur, ph, id, or below one), which the catalog leaves out.
bool unrecorded(dstd::StringView path);

/// Whether `path` lies below `base`.
bool under(dstd::StringView path, dstd::StringView base);

/// One file's index data for pruning, shared by the Conditions built for one
/// query. Each kind's data for a path is read the first time a leaf needs it,
/// and only when that kind is current for the file.
struct FileIndexData {
    /// Borrowed; both outlive the FileIndexData.
    const trace::index::Snapshot* snapshot = nullptr;
    const trace::index::FileRef* file = nullptr;
    /// The file was indexed by path, so no field is a dftracer fixed field.
    bool by_path = false;
    /// Whether a query reads a bare name that a record lacks under args.
    bool args_fallback = false;
    /// For a query on the records as they are written: the schema that made the
    /// evidence, which may have stored a declared field as another value.
    /// Borrowed.
    const trace::index::RecordSchema* converted_by = nullptr;
    std::uint64_t total_chunks = 0;
    dstd::Set<std::uint64_t> all_chunks;
    /// Lines per chunk from the member table: a chunk whose lines are not all
    /// observed records holds records the kinds never saw.
    dstd::HashMap<std::uint64_t, std::uint64_t> chunk_lines;
    /// The first index read error, or corrupt evidence, met while answering.
    /// A failed read finds no evidence, which only keeps more chunks, so the
    /// caller of the Conditions reads this after it evaluates them.
    dstd::Optional<dstd::Error> error;

    /// Keeps `e` as @ref error unless an earlier one is held.
    void fail(dstd::Error e) {
        if (!error) error = std::move(e);
    }

    using Zones =
        dstd::HashMap<std::uint64_t, trace::index::extensions::kinds::Zone>;
    using Counts = dstd::HashMap<std::uint64_t, GranuleCounts>;
    using Blooms = dstd::HashMap<std::uint64_t,
                                 trace::index::extensions::ScalableBloomFilter>;

    /// Whether `path` is a dftracer fixed dimension, built from the record's
    /// top-level field.
    bool fixed_field(dstd::StringView path) const;
    /// The name the evidence answering a query on `path` is stored under, or
    /// nullopt when no evidence answers it: `args.<k>` reads the args key
    /// `k` unless `k` is a fixed dimension, and a bare dftracer path has
    /// evidence only when the catalog shows that no record holds it where the
    /// evidence did not look. A bare path of another schema whose source falls
    /// back to args is answered by `args.<path>` when no record holds it at the
    /// top, and by nothing when both places may have it. The accessors below
    /// take query paths and map them through this.
    const dstd::Optional<dstd::String>& evidence_name(dstd::StringView path);

    /// For a file indexed by path, the one key that holds the values of `path`
    /// as the records write them, or nullopt when there may be two.
    dstd::Optional<dstd::String> written_name(dstd::StringView path);

    const Zones& zones(dstd::StringView path);
    const Counts& counts(dstd::StringView path);
    const Blooms& blooms(dstd::StringView path);

    using PathStat = trace::index::store::PathStat;
    /// Whether the file has a current path catalog. The three below find
    /// nothing without one.
    bool has_catalog();
    /// The catalog entry of `path`.
    const dstd::Optional<PathStat>& path_stat(dstd::StringView path);
    /// Whether the catalog lists a path below `path`.
    bool has_below(dstd::StringView path);
    /// Calls `fn` for each catalog path below `path`, in path order, until it
    /// returns false.
    void for_each_below(
        dstd::StringView path,
        dstd::FunctionRef<bool(dstd::StringView, const PathStat&)> fn);

    /// Whether `path` is a fixed dimension that the index computes from other
    /// fields.
    bool is_computed(dstd::StringView path) const;

    /// Whether an extension that takes `columns` may get one with values of
    /// `path` from this file, at the top or under args.
    bool has_column(dstd::StringView path,
                    dstd::Span<const dstd::String> columns);
    /// Whether `path` is the hash of a dftracer arg that a fixed dimension
    /// holds.
    bool is_hash_arg(dstd::StringView path) const;
    /// Whether every value of `path` is text or null, and none is below it.
    bool holds_text(dstd::StringView path);
    /// Whether `path` is `args.<k>` where `k` is the name of a fixed dimension.
    /// The kinds store no evidence for it, but the catalog lists it and an
    /// extension that reads columns gets it. False for a hash, which those
    /// columns leave out.
    bool is_shadowed_arg(dstd::StringView path) const;

    /// Whether `path` may hold strings, so a number literal on it is also
    /// probed by its text. True when the catalog does not say.
    bool may_hold_strings(dstd::StringView path);

    /// The type of the column `path` is in the file's catalog (an integer
    /// path is Int64, one with unsigned values above int64 Uint64), or
    /// Unknown when the catalog does not say or the values have several types.
    /// A fixed dimension has the type of its column unless the catalog lists a
    /// value of another one.
    dataframe::TypeId path_type(dstd::StringView path);

    /// The file-level bloom of `path`; nullptr when there is none.
    const trace::index::extensions::ScalableBloomFilter* file_bloom(
        dstd::StringView path);

    /// Chunks holding the value of canonical hash `value_hash` (see
    /// @ref dstd::hash::value_hash_int64) of `path` per its postings; empty
    /// when the postings name none.
    const dstd::Set<std::uint64_t>& posting_chunks(dstd::StringView path,
                                                   std::uint64_t value_hash);
    /// Whether the file holds that value of `path` per its postings; nullopt
    /// when the file has no postings for the path, or postings of another
    /// hash version.
    dstd::Optional<bool> posting_contains(dstd::StringView path,
                                          std::uint64_t value_hash);

   private:
    /// Whether @ref converted_by may have changed a value of the key `name`.
    bool is_converted(dstd::StringView name);
    /// Whether the zones of `name` hold all of its @p count values.
    bool holds_all(dstd::StringView name, std::uint64_t count);
    /// Whether the zones of `name` show that its @p count numbers are the same
    /// as doubles.
    bool holds_exact_doubles(dstd::StringView name, std::uint64_t count);
    /// Whether each data event of the file has a top-level text in the fixed
    /// dimension `name`.
    bool fills_events(dstd::StringView name);
    bool current(IndexExtension ext);

    /// Whether a record may hold `key` or a path below it.
    bool may_hold(dstd::StringView key);
    /// Whether a record may hold `key` in an object or array that the catalog
    /// lists as one value.
    bool is_hidden(dstd::StringView key);

    /// The keys that may hold values of `path`, which is not a fixed
    /// dimension: under args, at the top, both or none.
    dstd::Vector<dstd::String> sources(dstd::StringView path);

    /// Whether the evidence of the fixed dimension `path` saw every value the
    /// evaluator reads for it.
    bool covers_fixed(dstd::StringView path);

    /// The zones stored under the name `name`.
    const Zones& zones_of(dstd::StringView name);

    /// The granules of `ext` stored under `name`, decoded by
    /// `fill(out, granule, bytes)`. A failed read adds none and is kept as
    /// @ref error.
    template <class Entry, class Fill>
    void read_granules(Entry& out, dstd::StringView name, IndexExtension ext,
                       Fill fill);
    /// @ref read_granules of the evidence for `path`, into its entry of
    /// `cache`.
    template <class Cache, class Fill>
    const auto& evidence(Cache& cache, dstd::StringView path,
                         IndexExtension ext, Fill fill);

    dstd::HashMap<std::uint16_t, bool> current_;
    // Their entries are held while a later look adds others, so they stay put.
    dstd::Map<dstd::String, dstd::Optional<PathStat>> path_stats_;
    dstd::Map<dstd::String, dstd::Optional<dstd::String>> evidence_names_;
    dstd::StringViewMap<bool> has_below_;
    dstd::StringViewMap<Zones> zones_;  // by stored name
    const Zones no_zones_;
    dstd::StringViewMap<Counts> counts_;
    dstd::StringViewMap<Blooms> blooms_;
    dstd::StringViewMap<
        dstd::Optional<trace::index::extensions::ScalableBloomFilter>>
        file_blooms_;
    dstd::StringViewMap<dstd::Set<std::uint64_t>> posting_chunks_;
    dstd::StringViewMap<bool> posting_membership_;
    dstd::StringViewMap<bool> has_postings_;
};

}  // namespace dftracer::utils::trace::index::plan

#endif  // DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H
