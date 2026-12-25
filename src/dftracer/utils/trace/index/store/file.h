// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_STORE_FILE_H
#define DFTRACER_UTILS_TRACE_INDEX_STORE_FILE_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <initializer_list>

namespace dftracer::utils::trace::index::store {

struct FileMetadataResult {
    std::uint64_t checkpoint_size = 0;
    std::uint64_t line_count = 0;
    std::uint64_t max_bytes = 0;
    /// The trace's last gzip member was cut short when it was indexed.
    bool truncated = false;
    /// The last member ended inside a line when the file was indexed.
    bool has_open_line = false;
    /// A chunk of the file starts inside a line.
    bool has_mid_line_chunk = false;
    /// The file is a dftu.table whose rows all read clean when it was indexed.
    /// An index built before this fact existed has none.
    bool table_rows_complete = false;
    /// The index the next appended member takes. 0 means the record cannot be
    /// appended to.
    std::uint64_t next_member_idx = 0;
};

/// Owners of index data. The manifest records, per file, which of them are
/// built and with which configuration.
enum class IndexExtension : std::uint16_t {
    /// Gzip members and file metadata.
    Members = 1,
    /// Per chunk and path: value range, type, record counts.
    Zonemap = 4,
    /// Per chunk and path, and per file: a bloom of the path's values.
    Bloom = 5,
    /// Per chunk and path: value counts up to a cap.
    Counts = 6,
    /// Per file and path: value to chunks.
    Postings = 7,
    /// dftracer statistics no pruning source reads: chunk and file summaries
    /// and pid:tid counts.
    Stats = 8,
    /// Per file: every JSON path, its type and its non-null record count.
    Catalog = 9,
    /// Per file: the id of the schema its records were decoded with.
    Profile = 10,
    /// Per chunk: how many metadata records, with their names and paths.
    Metadata = 11,
    /// Plugin extensions (the plugin index ABI), each keyed by its name, with
    /// one manifest entry per name.
    Plugin = 12,
    /// The dftracer pre-aggregation tier. Its manifest entry marks a file's
    /// records as current.
    Agg = 13,
    /// Per file and row set: the rows of each row set of the schema's source
    /// that the build evaluates, as an Arrow IPC frame keyed by its name.
    Rowset = 14,
    /// Per file: the plugin file format that read the file, the feeder that
    /// summarized it and the token of each of its chunks. Its manifest entry
    /// holds the hash of the format name, the feeder and the summaries'
    /// settings.
    Format = 15,
};

/// What read a file's records into the summaries.
enum class FeederKind : std::uint8_t {
    /// The dftracer JSON lines of a gzip or plain trace.
    Json = 0,
    /// One typed frame per chunk of a plugin file format.
    Column = 1,
};

/// The record of a file a plugin file format read: which format, with which
/// feeder and settings, and how its chunks are named. Chunk `i` of the file is
/// granule `i` of every summary.
struct FormatRecord {
    FeederKind feeder = FeederKind::Column;
    /// The registered name of the format.
    dstd::String format;
    /// The version text of the plugin that registered it, empty when it
    /// declared none. A plugin of the same name at another version is another
    /// reader.
    dstd::String plugin_version;
    /// The hash of the summaries' settings the file was indexed with.
    std::uint64_t params_hash = 0;
    /// The format's chunk tokens, one per chunk, in order; empty when the
    /// format gives none, and then the whole file is the one granule 0.
    dstd::Vector<std::uint64_t> tokens;
    /// How many chunks the format reported.
    std::uint64_t chunk_count = 0;
};

/// The type of a JSON path. A number is INT when it fits in int64 and UINT
/// only when it does not. MIXED is a join of incompatible types. OBJECT and
/// ARRAY mark an empty object or array, recorded so a path that holds one is
/// known to exist.
enum class PathType : std::uint8_t {
    NullValue = 0,
    Bool = 1,
    Int = 2,
    Uint = 3,
    Double = 4,
    String = 5,
    Mixed = 6,
    Object = 7,
    Array = 8,
};

/// The least type both `a` and `b` promote to: NULL_VALUE yields to the
/// other, INT and UINT join to UINT, numbers join with DOUBLE to DOUBLE, and
/// anything else is MIXED. Commutative and associative.
constexpr PathType join(PathType a, PathType b) {
    if (a == b || b == PathType::NullValue) return a;
    if (a == PathType::NullValue) return b;
    auto number = [](PathType t) {
        return t == PathType::Int || t == PathType::Uint ||
               t == PathType::Double;
    };
    if (!number(a) || !number(b)) return PathType::Mixed;
    if (a == PathType::Double || b == PathType::Double) return PathType::Double;
    return PathType::Uint;
}

/// Added to the tag of an empty object or array, whose keys the catalog does
/// not miss, and kept in @ref PathStat::seen.
inline constexpr std::uint8_t LISTED_WHOLE = 0x80;

/// One path of a file's catalog.
struct PathStat {
    PathType type = PathType::NullValue;
    /// Bit (1 << PathType) for every scalar type seen, MIXED included; an
    /// empty object or array sets none. LISTED_WHOLE when the type is past
    /// STRING and no record held an object or array here that the build kept
    /// as one value.
    std::uint8_t seen = 0;
    /// Records in which the path is present and not null.
    std::uint64_t count = 0;

    /// Whether a record may hold a path below this one that the catalog does
    /// not list. An older index does not say, so its containers may.
    constexpr bool may_hide_paths() const {
        return type >= PathType::Mixed && (seen & LISTED_WHOLE) == 0;
    }
};

/// Adds the records of `from` to `into`. Commutative and associative.
constexpr void merge(PathStat& into, const PathStat& from) {
    const bool hides = into.may_hide_paths() || from.may_hide_paths();
    into.type = join(into.type, from.type);
    into.seen =
        static_cast<std::uint8_t>((into.seen | from.seen) & (LISTED_WHOLE - 1));
    if (into.type >= PathType::Mixed && !hides) into.seen |= LISTED_WHOLE;
    into.count += from.count;
}

/// One chunk's metadata (`ph=4`) records. Context records are those other
/// than the FH, HH and SH hash definitions: thread and process names, PR, CM.
struct ChunkMetadata {
    std::uint64_t records = 0;
    /// The records' distinct names and field paths ("pid", "args.name"),
    /// sorted; nullopt when there were more than METADATA_VALUES_CAP.
    dstd::Optional<dstd::Vector<dstd::String>> names =
        dstd::Vector<dstd::String>{};
    dstd::Optional<dstd::Vector<dstd::String>> paths =
        dstd::Vector<dstd::String>{};
};

inline constexpr std::size_t METADATA_VALUES_CAP = 64;

/// Adds `value` to a sorted @ref ChunkMetadata list, which becomes nullopt past
/// METADATA_VALUES_CAP.
void add_metadata_value(dstd::Optional<dstd::Vector<dstd::String>>& list,
                        dstd::StringView value);

/// A set of extensions.
class ExtensionMask {
   public:
    constexpr ExtensionMask() = default;
    constexpr ExtensionMask(std::initializer_list<IndexExtension> exts) {
        for (auto ext : exts) add(ext);
    }
    constexpr bool has(IndexExtension ext) const {
        return (bits_ >> static_cast<std::uint16_t>(ext)) & 1U;
    }
    constexpr void add(IndexExtension ext) {
        bits_ |= static_cast<std::uint32_t>(1U << static_cast<unsigned>(ext));
    }
    constexpr void add(ExtensionMask other) { bits_ |= other.bits_; }
    constexpr bool empty() const { return bits_ == 0; }
    constexpr bool operator==(const ExtensionMask&) const = default;

   private:
    std::uint32_t bits_ = 0;
};

/// The pruning extensions; a build makes these unless told otherwise.
inline constexpr ExtensionMask PRUNING_EXTENSIONS = {
    IndexExtension::Zonemap, IndexExtension::Bloom, IndexExtension::Counts,
    IndexExtension::Postings};

/// Every extension a build writes, in manifest order.
inline constexpr IndexExtension ALL_EXTENSIONS[] = {
    IndexExtension::Members, IndexExtension::Zonemap,  IndexExtension::Bloom,
    IndexExtension::Counts,  IndexExtension::Postings, IndexExtension::Stats,
    IndexExtension::Catalog, IndexExtension::Profile,  IndexExtension::Metadata,
    IndexExtension::Agg,     IndexExtension::Rowset,   IndexExtension::Format};

/// The extension's name, such as "zonemap" or "core.members".
dstd::StringView extension_name(IndexExtension ext);
/// The extension named `name`; nullopt for an unknown name.
dstd::Optional<IndexExtension> parse_extension(dstd::StringView name);

/// A manifest entry: the extension was built for the file at `version` with
/// configuration `params_hash`; `ready` is false when the build failed.
struct ExtensionState {
    std::uint32_t version = 0;
    std::uint64_t params_hash = 0;
    bool ready = false;
};

}  // namespace dftracer::utils::trace::index::store

#endif  // DFTRACER_UTILS_TRACE_INDEX_STORE_FILE_H
